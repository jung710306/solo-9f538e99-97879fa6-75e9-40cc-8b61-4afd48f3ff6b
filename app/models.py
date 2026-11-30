"""内存数据模型与请求/响应结构。

所有状态只保存在进程内存中，重启即清空，符合本地演练定位。
"""
from __future__ import annotations

import time
import uuid
from enum import Enum
from typing import Optional

from pydantic import BaseModel, Field, model_validator


def now_ts() -> float:
    """墙钟时间戳，仅用于展示。"""
    return time.time()


def new_uid() -> str:
    return uuid.uuid4().hex


class GateStatus(str, Enum):
    PENDING = "PENDING"  # 从未探测
    OPEN = "OPEN"        # 最近一轮（当前 UID）全部依赖在时限内通过
    CLOSED = "CLOSED"    # 最近一轮存在失败/超时


class DepState(str, Enum):
    PENDING = "PENDING"
    OK = "OK"
    TIMEOUT = "TIMEOUT"
    UNEXPECTED_STATUS = "UNEXPECTED_STATUS"
    ERROR = "ERROR"


# --------------------------------------------------------------------------- #
# 依赖描述
# --------------------------------------------------------------------------- #
class DepSpec(BaseModel):
    name: str = Field(..., min_length=1, description="依赖名称，对应 /mock/deps/{name}")
    url: Optional[str] = Field(
        None, description="完整 URL；留空时使用本服务的 /mock/deps/{name}"
    )
    method: str = Field("GET", description="HTTP 方法")
    expect_status: int = Field(200, description="判定通过的 HTTP 状态码")
    timeout_seconds: Optional[float] = Field(
        None, gt=0, description="单依赖等待时限；留空使用 Pod 级时限"
    )

    def resolved_url(self) -> str:
        return self.url or f"/mock/deps/{self.name}"

    def key(self) -> str:
        """同一端点（方法+URL）的归并键。"""
        return f"{self.method.upper()} {self.normalized_url()}"

    def normalized_url(self) -> str:
        url = self.resolved_url()
        if url.startswith(("http://", "https://")):
            return url
        return url if url.startswith("/") else "/" + url

    def canonical(self) -> dict:
        """用于「同名依赖配置是否相同」比较的规范化配置。"""
        return {
            "url": self.normalized_url(),
            "method": self.method.upper(),
            "expect_status": self.expect_status,
            "timeout_seconds": self.timeout_seconds,
        }


class EffectiveDep:
    """合并后的一个生效依赖：配置 + 共同管理它的管理器集合。"""

    def __init__(self, name: str, spec: DepSpec, owners: list[str]):
        self.name = name
        self.spec = spec
        self.owners = owners

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "config": self.spec.model_dump(),
            "owners": list(self.owners),
        }


def build_effective(declarations: dict[str, dict[str, DepSpec]]) -> list[EffectiveDep]:
    """按名称合并各管理器声明；共同管理的同名依赖配置由 reconcile 保证一致。"""
    names = sorted({n for deps in declarations.values() for n in deps})
    effective: list[EffectiveDep] = []
    for name in names:
        owners: list[str] = []
        specs: dict[str, DepSpec] = {}
        for manager, deps in declarations.items():
            dep = deps.get(name)
            if dep is not None:
                owners.append(manager)
                specs[manager] = dep
        # 共享同名依赖的 canonical 配置由 reconcile 保证一致；按管理器名取首份即可
        spec = specs[sorted(specs)[0]]
        effective.append(EffectiveDep(name, spec, sorted(owners)))
    return effective


def effective_signature(effective: list[EffectiveDep]) -> dict[str, dict]:
    """只看「名称 -> 配置」；归属变化不影响该签名。"""
    return {e.name: e.spec.canonical() for e in effective}


# --------------------------------------------------------------------------- #
# Pod / 轮次 / 发包记录
# --------------------------------------------------------------------------- #
class Pod:
    def __init__(self, name: str, dependencies: list[DepSpec],
                 timeout_seconds: float, container_ready: bool,
                 uid: Optional[str] = None):
        self.name = name
        self.uid = uid or new_uid()
        self.dependencies = dependencies
        self.timeout_seconds = timeout_seconds
        self.container_ready = container_ready
        self.gate: GateStatus = GateStatus.PENDING
        self.current_round_id: Optional[int] = None
        self.registered_at = now_ts()
        self.updated_at = now_ts()
        # 历史 UID 档案（同名替换产生）
        self.history: list[dict] = []
        # 管理器 -> {依赖名: DepSpec}；名称唯一在提交时校验
        self.declarations: dict[str, dict[str, DepSpec]] = {}
        if dependencies:
            # 既有 Pod 登记写入的依赖项归 manual 管理器
            self.declarations["manual"] = {d.name: d for d in dependencies}
        # 生效配置（名称->配置）每变化一次加一；轮次在启动时记录该值。
        # 轮次结束时 epoch 不同就说明期间变过（哪怕改回原清单），不得回写 gate。
        self.declaration_epoch = 0

    # -------------------------------------------------------------- #
    def effective(self) -> list[EffectiveDep]:
        return build_effective(self.declarations)

    def effective_signature(self) -> dict[str, dict]:
        return effective_signature(self.effective())

    def effective_deps(self) -> list[DepSpec]:
        return [e.spec for e in self.effective()]

    def effective_snapshot(self) -> list[dict]:
        return [
            {"name": e.name, "config": e.spec.canonical(), "owners": e.owners}
            for e in self.effective()
        ]

    def to_dict(self) -> dict:
        effective = [e.to_dict() for e in self.effective()]
        return {
            "name": self.name,
            "uid": self.uid,
            "container_ready": self.container_ready,
            "gate": self.gate.value,
            "current_round_id": self.current_round_id,
            "timeout_seconds": self.timeout_seconds,
            "dependencies": effective,
            "effective": effective,
            "managers": {
                m: {"dependencies": [d.model_dump() for d in deps.values()]}
                for m, deps in sorted(self.declarations.items())
            },
            "registered_at": self.registered_at,
            "updated_at": self.updated_at,
            "history": self.history,
        }


class DepResult:
    def __init__(self, name: str, key: str, state: DepState,
                 elapsed_ms: float, http_status: Optional[int] = None,
                 detail: str = "", timeout_seconds: float = 0.0):
        self.name = name
        self.key = key
        self.state = state
        self.elapsed_ms = round(elapsed_ms, 3)
        self.http_status = http_status
        self.detail = detail
        self.timeout_seconds = timeout_seconds

    def to_dict(self) -> dict:
        return self.__dict__ | {"state": self.state.value}


class Round:
    """一轮探测的不可变档案。

    dep_snapshot 与 declaration_signature 在轮次启动时冻结：之后任何清单变更
    都不会改写这轮档案，也不会让这轮结果回写 gate（见 gate_applied）。
    """

    def __init__(self, round_id: int, pod_name: str, pod_uid: str,
                 timeout_seconds: float,
                 dep_snapshot: Optional[list[dict]] = None,
                 declaration_signature: Optional[dict] = None,
                 declaration_epoch: int = 0):
        self.id = round_id
        self.pod_name = pod_name
        self.pod_uid = pod_uid
        self.timeout_seconds = timeout_seconds
        self.started_at = now_ts()
        self.deadline = self.started_at + timeout_seconds
        self.dep_snapshot: list[dict] = dep_snapshot or []
        self.declaration_signature: dict = declaration_signature or {}
        self.declaration_epoch = declaration_epoch
        self.dep_results: list[DepResult] = []
        self.passed = False
        self.gate_after: Optional[GateStatus] = None
        # 轮次结束时该 UID 是否仍为当前 UID；旧轮结果不得改写当前条件
        self.applied = False
        # 生效清单在轮次期间是否被改过；改过则结果只归档、不回写 gate
        self.gate_applied = False
        self.note = ""
        self.finished_at: Optional[float] = None

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "pod_name": self.pod_name,
            "pod_uid": self.pod_uid,
            "timeout_seconds": self.timeout_seconds,
            "started_at": self.started_at,
            "deadline": self.deadline,
            "finished_at": self.finished_at,
            "duration_ms": round((self.finished_at - self.started_at) * 1000, 3)
            if self.finished_at else None,
            "declaration_epoch": self.declaration_epoch,
            "dep_snapshot": self.dep_snapshot,
            "declaration_signature": self.declaration_signature,
            "dep_results": [r.to_dict() for r in self.dep_results],
            "passed": self.passed,
            "gate_after": self.gate_after.value if self.gate_after else None,
            "applied": self.applied,
            "gate_applied": self.gate_applied,
            "note": self.note,
        }


class Waiter:
    """一次实发请求的等待者（某个 Pod 的某一轮）。"""

    def __init__(self, pod_name: str, pod_uid: str, round_id: int,
                 dep_name: str, timeout_seconds: float):
        self.pod_name = pod_name
        self.pod_uid = pod_uid
        self.round_id = round_id
        self.dep_name = dep_name
        self.timeout_seconds = timeout_seconds

    def to_dict(self) -> dict:
        return self.__dict__


class ProbeRecord:
    """一次实际发出的 HTTP 探测包；被归并的等待不会产生新记录。"""

    def __init__(self, seq: int, key: str, method: str, url: str,
                 first_waiter: Waiter):
        self.seq = seq
        self.key = key
        self.method = method
        self.url = url
        self.created_at = now_ts()  # 入队（登记记录）时间
        self.started_at: Optional[float] = None  # 拿到并发名额、真正发包的时间
        self.finished_at: Optional[float] = None
        self.elapsed_ms: Optional[float] = None
        self.http_status: Optional[int] = None
        self.error: Optional[str] = None
        self.waiters: list[Waiter] = [first_waiter]
        self.coalesced = False  # 是否有后来的等待者搭车

    def to_dict(self) -> dict:
        return {
            "seq": self.seq,
            "key": self.key,
            "method": self.method,
            "url": self.url,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "wait_before_send_ms": round((self.started_at - self.created_at) * 1000, 3)
            if self.started_at else None,
            "elapsed_ms": self.elapsed_ms,
            "http_status": self.http_status,
            "error": self.error,
            "coalesced": self.coalesced,
            "waiter_count": len(self.waiters),
            "waiters": [w.to_dict() for w in self.waiters],
        }


class BusinessRecord:
    def __init__(self, seq: int, pod_name: str, pod_uid: str,
                 accepted: bool, detail: str, elapsed_ms: float):
        self.seq = seq
        self.pod_name = pod_name
        self.pod_uid = pod_uid
        self.accepted = accepted
        self.detail = detail
        self.elapsed_ms = round(elapsed_ms, 3)
        self.at = now_ts()

    def to_dict(self) -> dict:
        return self.__dict__


# --------------------------------------------------------------------------- #
# API 请求体
# --------------------------------------------------------------------------- #
class PodRegisterRequest(BaseModel):
    name: str = Field(..., min_length=1)
    dependencies: list[DepSpec] = Field(default_factory=list)
    timeout_seconds: float = Field(2.0, gt=0, description="本轮探测等待时限")
    container_ready: bool = False
    uid: Optional[str] = Field(None, description="可选，外部指定 UID")

    @model_validator(mode="after")
    def _unique_dep_names(self):
        names = [d.name for d in self.dependencies]
        dupes = sorted({n for n in names if names.count(n) > 1})
        if dupes:
            raise ValueError(f"依赖名重复：{', '.join(dupes)}")
        return self


class ContainerReadyRequest(BaseModel):
    ready: bool


class DepMockConfigRequest(BaseModel):
    delay_ms: int = Field(0, ge=0, description="响应前固定延迟")
    status: int = Field(200, ge=100, le=599, description="返回的 HTTP 状态码")


class ProbeRequest(BaseModel):
    pass


# --------------------------------------------------------------------------- #
# 多管理器依赖声明
# --------------------------------------------------------------------------- #
class DeclarationSubmitRequest(BaseModel):
    manager: str = Field(..., min_length=1,
                         description="提交方管理器名（如 platform / application）")
    uid: str = Field(..., min_length=1,
                     description="该提交对应的 Pod 当前 UID；过期 UID 会被拒绝")
    dependencies: list[DepSpec] = Field(
        default_factory=list,
        description="该管理器的完整清单（全量替换；同份清单内依赖名必须唯一）",
    )

    def unique_dependencies(self) -> dict[str, DepSpec] | None:
        """清单内重名时返回 None（由路由转成 422）。"""
        by_name: dict[str, DepSpec] = {}
        for dep in self.dependencies:
            if dep.name in by_name:
                return None
            by_name[dep.name] = dep
        return by_name
