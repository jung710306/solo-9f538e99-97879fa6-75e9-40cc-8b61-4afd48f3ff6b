"""多管理器依赖声明端到端测试。

覆盖：共同管理、同名同配置合并、只撤归属、最后方撤回删除、
同名不同配置整份拒绝、UID 过期、清单内重名、生效配置变更即 PENDING、
在途探测留档且不回写 gate、只改归属不打扰 gate 与在途轮次。
"""
from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[1]
PORT = 8124
BASE = f"http://127.0.0.1:{PORT}"


@pytest.fixture(scope="session")
def server():
    env = os.environ | {
        "APP_BASE_URL": BASE,
        "MAX_PROBE_CONCURRENCY": "4",
        "PYTHONPATH": str(ROOT),
    }
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(PORT), "--log-level", "warning"],
        cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        for _ in range(100):
            try:
                httpx.get(f"{BASE}/healthz", timeout=1)
                break
            except Exception:
                if proc.poll() is not None:
                    raise RuntimeError("uvicorn 提前退出:\n" + proc.stdout.read())
                time.sleep(0.1)
        else:
            proc.terminate()
            raise RuntimeError("server did not start")
        yield
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


@pytest.fixture(autouse=True)
def reset(server):
    httpx.post(f"{BASE}/admin/reset", timeout=5)
    yield


class Client:
    def __init__(self):
        self.c = httpx.Client(base_url=BASE, timeout=30)

    def cfg_dep(self, name, delay_ms=0, status=200):
        return self.c.post(f"/mock/deps/{name}/config",
                           json={"delay_ms": delay_ms, "status": status}).json()

    def reg(self, name, deps=None, timeout=2.0, ready=True, uid=None):
        body = {"name": name, "dependencies": deps or [],
                "timeout_seconds": timeout, "container_ready": ready}
        if uid:
            body["uid"] = uid
        return self.c.post("/pods", json=body).json()

    def declare(self, name, manager, uid, deps):
        return self.c.post(f"/pods/{name}/declarations",
                           json={"manager": manager, "uid": uid,
                                 "dependencies": deps})

    def pod(self, name):
        return self.c.get(f"/pods/{name}").json()

    def probe(self, name):
        return self.c.post(f"/pods/{name}/probe").json()

    def rounds(self, name=None):
        return self.c.get("/rounds", params={"pod": name} if name else {}).json()


@pytest.fixture
def cl():
    return Client()


def owners(pod, dep_name):
    for d in pod["effective"]:
        if d["name"] == dep_name:
            return d["owners"]
    return None


def dep_names(pod):
    return [d["name"] for d in pod["effective"]]


# --------------------------------------------------------------------------- #
def test_shared_same_config_co_managed(cl):
    """同名同配置可共同管理：owners 含两个管理器，依赖只出现一次。"""
    pod = cl.reg("p", [{"name": "redis"}])
    uid = pod["uid"]
    r1 = cl.declare("p", "platform", uid, [{"name": "redis"}])
    assert r1.status_code == 200, r1.text
    assert owners(cl.pod("p"), "redis") == ["manual", "platform"]
    r2 = cl.declare("p", "application", uid, [{"name": "redis"}])
    assert r2.status_code == 200, r2.text
    assert owners(cl.pod("p"), "redis") == ["application", "manual", "platform"]
    assert dep_names(cl.pod("p")) == ["redis"]


def test_withdraw_only_own_claim_then_delete(cl):
    """一方移除只撤自己的归属；最后一方撤回才删除该项。"""
    cl.cfg_dep("redis", 0, 200)
    pod = cl.reg("p", [{"name": "redis"}])
    uid = pod["uid"]
    cl.declare("p", "platform", uid, [{"name": "redis"}])
    cl.declare("p", "application", uid, [{"name": "redis"}])
    # platform 撤回：仍归 application + manual
    cl.declare("p", "platform", uid, [])
    assert owners(cl.pod("p"), "redis") == ["application", "manual"]
    # application 也撤回：仍归 manual（登记时的旧项）
    cl.declare("p", "application", uid, [])
    assert owners(cl.pod("p"), "redis") == ["manual"]
    # manual 也撤回：依赖删除
    cl.declare("p", "manual", uid, [])
    assert dep_names(cl.pod("p")) == []


def test_same_name_different_config_rejected_atomically(cl):
    """同名依赖配置不同：整份提交拒绝，原配置和归属不变，返回冲突项与管理器。"""
    pod = cl.reg("p", [])
    uid = pod["uid"]
    cl.declare("p", "platform",
               uid, [{"name": "redis", "timeout_seconds": 1.0},
                     {"name": "db"}])
    before = cl.pod("p")
    # application 想以不同配置登记 redis，并附带一个新依赖 cache
    r = cl.declare("p", "application", uid,
                   [{"name": "redis", "timeout_seconds": 2.0},
                    {"name": "cache"}])
    assert r.status_code == 409, r.text
    detail = r.json()["detail"]
    assert detail["error"] == "DEPENDENCY_CONFLICT"
    assert [c["name"] for c in detail["conflicts"]] == ["redis"]
    assert detail["conflicts"][0]["managers"] == ["platform"]
    # 整份拒绝：cache 没有被写入，原配置和归属照旧
    after = cl.pod("p")
    assert after["effective"] == before["effective"]
    assert "cache" not in dep_names(after)

    # 同配置则接受，成为共同管理
    r2 = cl.declare("p", "application", uid,
                    [{"name": "redis", "timeout_seconds": 1.0}])
    assert r2.status_code == 200
    assert owners(cl.pod("p"), "redis") == ["application", "platform"]


def test_stale_uid_rejected(cl):
    pod = cl.reg("p", [])
    old_uid = pod["uid"]
    cl.c.post("/pods/p/replace", json={
        "name": "p", "dependencies": [], "timeout_seconds": 2.0,
        "container_ready": True})
    r = cl.declare("p", "platform", old_uid, [{"name": "redis"}])
    assert r.status_code == 409
    assert r.json()["detail"]["error"] == "STALE_UID"
    assert dep_names(cl.pod("p")) == []


def test_duplicate_within_manifest_rejected(cl):
    pod = cl.reg("p", [])
    r = cl.declare("p", "platform", pod["uid"],
                   [{"name": "redis"}, {"name": "redis"}])
    assert r.status_code == 422
    assert r.json()["detail"]["error"] == "DUPLICATE_DEPENDENCY"


def test_registration_with_duplicate_dep_rejected(cl):
    """本接口只处理登记清单无重名的 Pod：登记时重名直接拒绝。"""
    r = cl.c.post("/pods", json={
        "name": "dup", "dependencies": [{"name": "redis"}, {"name": "redis"}],
        "timeout_seconds": 2.0, "container_ready": True})
    assert r.status_code == 422


def test_single_manager_redeclare_own_config(cl):
    """独占的依赖允许本管理器改配置；有他人共管时改配置须先取得同配置。"""
    pod = cl.reg("p", [])
    uid = pod["uid"]
    cl.declare("p", "platform", uid, [{"name": "redis", "timeout_seconds": 1.0}])
    # 独占时可自由改配置
    r = cl.declare("p", "platform", uid,
                   [{"name": "redis", "timeout_seconds": 3.0}])
    assert r.status_code == 200
    assert cl.pod("p")["effective"][0]["config"]["timeout_seconds"] == 3.0
    # application 以 3.0 共管后，platform 再改 1.0 会与 application 冲突被拒
    cl.declare("p", "application", uid,
               [{"name": "redis", "timeout_seconds": 3.0}])
    r2 = cl.declare("p", "platform", uid,
                    [{"name": "redis", "timeout_seconds": 1.0}])
    assert r2.status_code == 409
    assert r2.json()["detail"]["conflicts"][0]["managers"] == ["application"]
    assert cl.pod("p")["effective"][0]["config"]["timeout_seconds"] == 3.0


def test_config_change_resets_gate_and_stale_inflight_never_writes(cl):
    """生效配置一变 gate 立即 PENDING；变更前发起的在途探测只按快照留档。"""
    cl.cfg_dep("redis", delay_ms=800, status=200)
    pod = cl.reg("p", [{"name": "redis"}], timeout=2.0)
    uid = pod["uid"]
    # 先探测一次打开 gate
    rnd = cl.probe("p")
    assert rnd["passed"] and cl.pod("p")["gate"] == "OPEN"

    async def change_while_probing():
        async with httpx.AsyncClient(base_url=BASE, timeout=30) as ac:
            probe_task = asyncio.create_task(ac.post("/pods/p/probe"))
            await asyncio.sleep(0.15)  # 让在途探测真正发出去
            # 变更生效配置：新增 db（配置变化）-> gate 立即 PENDING
            r = await ac.post("/pods/p/declarations", json={
                "manager": "platform", "uid": uid,
                "dependencies": [{"name": "db"}]})
            gate_right_after = (await ac.get("/pods/p")).json()["gate"]
            stale = await probe_task
            return r.json(), gate_right_after, stale.json()

    decl, gate_right_after, stale = asyncio.run(change_while_probing())
    assert decl["gate_reset"] is True
    assert gate_right_after == "PENDING", "配置变更后 gate 必须立即 PENDING"
    # 在途轮次只归档，不回写 gate（即使它最终通过）
    assert stale["passed"] is True
    assert stale["applied"] is False
    assert stale["gate_applied"] is False
    assert [d["name"] for d in stale["dep_snapshot"]] == ["redis"]
    assert "变化" in stale["note"]
    # 变更后 gate 仍是 PENDING，没有被旧轮改成 OPEN
    assert cl.pod("p")["gate"] == "PENDING"

    # 旧轮快照固定：此刻再改回原清单，也不能改写那轮的档案
    cl.declare("p", "platform", uid, [])
    archived = [r for r in cl.rounds("p") if r["id"] == stale["id"]][0]
    assert [d["name"] for d in archived["dep_snapshot"]] == ["redis"]
    assert archived["applied"] is False


def test_ownership_only_change_keeps_gate_and_inflight(cl):
    """只改归属（同配置）时 gate 与在途轮次仍有效，轮次结果照常回写。"""
    cl.cfg_dep("redis", delay_ms=500, status=200)
    pod = cl.reg("p", [{"name": "redis"}], timeout=2.0)
    uid = pod["uid"]
    assert cl.probe("p")["passed"] and cl.pod("p")["gate"] == "OPEN"

    async def claim_while_probing():
        async with httpx.AsyncClient(base_url=BASE, timeout=30) as ac:
            probe_task = asyncio.create_task(ac.post("/pods/p/probe"))
            await asyncio.sleep(0.1)
            # 以完全相同的配置登记 redis：只增加归属，配置未变
            r = await ac.post("/pods/p/declarations", json={
                "manager": "application", "uid": uid,
                "dependencies": [{"name": "redis"}]})
            gate_right_after = (await ac.get("/pods/p")).json()["gate"]
            rnd = await probe_task
            return r.json(), gate_right_after, rnd.json()

    decl, gate_right_after, rnd = asyncio.run(claim_while_probing())
    assert decl["signature_changed"] is False
    assert decl["gate_reset"] is False
    assert gate_right_after == "OPEN", "只改归属不得复位 gate"
    # 在途轮次仍然有效，正常回写 gate
    assert rnd["applied"] is True and rnd["gate_applied"] is True
    assert cl.pod("p")["gate"] == "OPEN"
    assert owners(cl.pod("p"), "redis") == ["application", "manual"]


def test_change_then_revert_before_round_finishes_never_writes_gate(cl):
    """变更后又改回原清单：变更前发起的在途探测仍不能回写 gate。"""
    cl.cfg_dep("redis", delay_ms=900, status=200)
    pod = cl.reg("p", [{"name": "redis"}], timeout=2.0)
    uid = pod["uid"]

    async def change_and_revert():
        async with httpx.AsyncClient(base_url=BASE, timeout=30) as ac:
            probe_task = asyncio.create_task(ac.post("/pods/p/probe"))
            await asyncio.sleep(0.1)
            # 改配置 -> PENDING；随即改回原清单（依赖仍是 redis 且同配置）
            await ac.post("/pods/p/declarations", json={
                "manager": "platform", "uid": uid,
                "dependencies": [{"name": "db"}]})
            await ac.post("/pods/p/declarations", json={
                "manager": "platform", "uid": uid,
                "dependencies": [{"name": "redis"}]})
            # 此刻生效清单与探测启动时一致，但期间已变过
            gate_mid = (await ac.get("/pods/p")).json()["gate"]
            rnd = await probe_task
            return gate_mid, rnd.json()

    gate_mid, rnd = asyncio.run(change_and_revert())
    assert gate_mid == "PENDING"
    assert rnd["passed"] is True
    assert rnd["applied"] is False and rnd["gate_applied"] is False
    # 改回原清单也不能让那轮改写 gate
    assert cl.pod("p")["gate"] == "PENDING"


def test_gate_closed_after_config_change_until_reprobe(cl):
    """配置变更 -> PENDING -> 重新探测通过才 OPEN；生效清单含全部依赖。"""
    cl.cfg_dep("redis", 0, 200)
    cl.cfg_dep("db", 0, 200)
    pod = cl.reg("p", [{"name": "redis"}])
    uid = pod["uid"]
    assert cl.probe("p")["passed"] and cl.pod("p")["gate"] == "OPEN"
    cl.declare("p", "application", uid, [{"name": "db"}])
    p = cl.pod("p")
    assert p["gate"] == "PENDING"
    assert dep_names(p) == ["db", "redis"]
    rnd = cl.probe("p")
    assert rnd["passed"] is True
    assert {d["name"] for d in rnd["dep_snapshot"]} == {"db", "redis"}
    assert cl.pod("p")["gate"] == "OPEN"
