"""进程内集中注册表：Pod、轮次、发包记录、模拟依赖配置。"""
from __future__ import annotations

import threading
import time

from .models import (
    BusinessRecord,
    DepMockConfigRequest,
    DepSpec,
    GateStatus,
    Pod,
    ProbeRecord,
    Round,
)


class DeclarationConflict(Exception):
    """同名依赖已被其他管理器以不同配置登记：整份提交拒绝。"""

    def __init__(self, conflicts: list[dict]):
        self.conflicts = conflicts
        super().__init__("dependency conflicts")


def _conflict_entry(name: str, incoming: DepSpec,
                    existing_spec: DepSpec, existing_owners: list[str]) -> dict:
    return {
        "name": name,
        "incoming": incoming.model_dump(),
        "existing": existing_spec.model_dump(),
        "managers": existing_owners,
        "reason": ("同名依赖已由其他管理器以不同配置登记；"
                   "本次提交整份拒绝，原配置与归属保持不变"),
    }


def reconcile_declarations(pod: Pod, manager: str,
                           incoming: dict[str, DepSpec]) -> dict:
    """原子地合并一份管理器声明。

    规则：
    - 提交是「该管理器的完整清单」，整体替换它此前的声明；
    - 依赖按名称合并；库中原本登记、尚无提交方认领的依赖归 manual 管理器；
    - 同名同配置可共同管理；
    - 同名依赖另有管理器但配置不同 -> 抛 DeclarationConflict，不做任何修改；
    - 移除某项只撤掉本管理器的归属，仍有其他管理器持有时该依赖保留。

    返回：
        {"effective": [...], "signature_changed": bool, "gate_reset": bool}
    其中 signature_changed 只比较「名称 -> 配置」，只改归属时为 False，
    此时 gate 与在途轮次保持不变；配置变化时 gate 立即 PENDING 且
    declaration_epoch 前进，使变更前启动的轮次结束时不回写 gate。
    """
    before_sig = pod.effective_signature()
    before_owners = {e.name: e.owners for e in pod.effective()}
    current_by_name = {e.name: e.spec for e in pod.effective()}

    # 1) 预检冲突：与各同名依赖现有的其他管理器配置逐一比较，期间不修改状态
    conflicts: list[dict] = []
    for name, spec in incoming.items():
        existing = current_by_name.get(name)
        if existing is None:
            continue
        existing_owners = before_owners.get(name, [])
        if manager in existing_owners:
            # 自己既有的项允许重定义；但若同时被他人共同管理，必须保持同配置
            other_owners = sorted(o for o in existing_owners if o != manager)
            if other_owners and existing.canonical() != spec.canonical():
                conflicts.append(_conflict_entry(name, spec, existing, other_owners))
        elif existing.canonical() != spec.canonical():
            conflicts.append(_conflict_entry(
                name, spec, existing, sorted(existing_owners)))
    if conflicts:
        raise DeclarationConflict(conflicts)

    # 2) 整体替换该管理器的声明（提交即该管理器的完整清单）
    pod.declarations[manager] = dict(incoming)
    for mgr in [m for m, deps in pod.declarations.items() if not deps]:
        pod.declarations.pop(mgr)

    # 3) 生效配置变了才复位 gate；只改归属保持 gate 与在途轮次有效
    after_sig = pod.effective_signature()
    changed = after_sig != before_sig
    if changed:
        pod.gate = GateStatus.PENDING
        # 单调计数：即使稍后改回原配置，变更前启动的轮次也不能再回写 gate
        pod.declaration_epoch += 1
    pod.updated_at = time.time()
    return {
        "effective": [e.to_dict() for e in pod.effective()],
        "signature_changed": changed,
        "gate_reset": changed,
    }


class Store:
    def __init__(self):
        # 锁只保护内存结构的短临界区；网络 IO 在锁外执行
        self.lock = threading.RLock()
        self.pods: dict[str, Pod] = {}
        self.rounds: list[Round] = []
        self.probe_records: list[ProbeRecord] = []
        self.business_records: list[BusinessRecord] = []
        # name -> 模拟依赖配置（延迟毫秒、状态码）
        self.dep_mocks: dict[str, DepMockConfigRequest] = {}
        self._round_seq = 0
        self._probe_seq = 0
        self._business_seq = 0

    # ------------------------------------------------------------------ #
    def next_round_id(self) -> int:
        with self.lock:
            self._round_seq += 1
            return self._round_seq

    def next_probe_seq(self) -> int:
        with self.lock:
            self._probe_seq += 1
            return self._probe_seq

    def next_business_seq(self) -> int:
        with self.lock:
            self._business_seq += 1
            return self._business_seq

    def new_round(self, pod: Pod, dep_snapshot: list[dict] | None = None,
                  declaration_signature: dict | None = None,
                  declaration_epoch: int = 0) -> Round:
        rid = self.next_round_id()
        rnd = Round(rid, pod.name, pod.uid, pod.timeout_seconds,
                    dep_snapshot=dep_snapshot,
                    declaration_signature=declaration_signature,
                    declaration_epoch=declaration_epoch)
        with self.lock:
            self.rounds.append(rnd)
            pod.current_round_id = rid
        return rnd

    def get_pod(self, name: str) -> Pod | None:
        with self.lock:
            return self.pods.get(name)

    def require_pod(self, name: str) -> Pod:
        pod = self.get_pod(name)
        if pod is None:
            raise KeyError(name)
        return pod

    def list_rounds(self, pod_name: str | None = None) -> list[Round]:
        with self.lock:
            if pod_name is None:
                return list(self.rounds)
            return [r for r in self.rounds if r.pod_name == pod_name]

    def list_probe_records(self) -> list[ProbeRecord]:
        with self.lock:
            return list(self.probe_records)

    def list_business_records(self, pod_name: str | None = None) -> list[BusinessRecord]:
        with self.lock:
            if pod_name is None:
                return list(self.business_records)
            return [r for r in self.business_records if r.pod_name == pod_name]

    def reset(self) -> None:
        with self.lock:
            self.pods.clear()
            self.rounds.clear()
            self.probe_records.clear()
            self.business_records.clear()
            self.dep_mocks.clear()
            self._round_seq = 0
            self._probe_seq = 0
            self._business_seq = 0


# 单例
store = Store()
