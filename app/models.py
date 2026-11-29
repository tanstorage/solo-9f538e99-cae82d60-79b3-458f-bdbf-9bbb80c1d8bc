"""Pydantic 请求/响应模型与常量。"""

from __future__ import annotations

import re
from typing import Literal

from pydantic import BaseModel, Field, field_validator

#: 最多 4 个节点，节点 ID 形如 node-0 .. node-3
MAX_NODES = 4
#: 单次预热最多 5 层
MAX_LAYERS = 5
#: 合法 SHA-256 摘要：64 位十六进制（允许 sha256: 前缀）
DIGEST_RE = re.compile(r"^(?:sha256:)?[0-9a-f]{64}$")

Direction = Literal["registry_to_node", "node_to_node", "both"]
NodeId = str


def normalize_digest(value: str) -> str:
    """去掉可选的 ``sha256:`` 前缀，统一为 64 位十六进制。"""
    value = value.strip().lower()
    if not DIGEST_RE.match(value):
        raise ValueError("layer digest 必须是 64 位十六进制 SHA-256（可带 sha256: 前缀）")
    return value.removeprefix("sha256:")


def check_caps_dict(v: dict[str, int]) -> dict[str, int]:
    """校验各来源发送额度字典（预热轮次与回退单共用）。"""
    if not v:
        raise ValueError("caps 至少要包含 registry")
    for key, cap in v.items():
        if not re.fullmatch(r"registry|node-[0-3]", key):
            raise ValueError(f"caps 键非法: {key!r}，应为 registry 或 node-0..node-3")
        if cap < 0:
            raise ValueError(f"{key} 的 cap 不能为负")
    if "registry" not in v:
        raise ValueError("caps 必须包含 registry 的发送上限")
    return v


def check_blocked_links(v: list[list[str]] | None) -> list[list[str]] | None:
    """校验链路黑名单（预热轮次与回退单共用）。"""
    if v is None:
        return None
    for link in v:
        if len(link) != 2:
            raise ValueError("blocked_links 每项必须是 [source, destination]")
        source, destination = link
        if not re.fullmatch(r"registry|node-[0-3]", source):
            raise ValueError(f"blocked_links 来源非法: {source!r}")
        if not re.fullmatch(r"node-[0-3]", destination):
            raise ValueError(f"blocked_links 目标非法: {destination!r}（仓库不能作为目标）")
    return v


class LayerSpec(BaseModel):
    """待预热的一个镜像层。"""

    digest: str = Field(..., description="SHA-256 摘要，可带 sha256: 前缀", examples=["sha256:9f2d..."])
    size: int = Field(..., strict=True, ge=1, description="层字节数（必须与仓库实际文件一致）")

    @field_validator("digest")
    @classmethod
    def _check_digest(cls, v: str) -> str:
        return normalize_digest(v)


class InterruptSpec(BaseModel):
    """让某一笔传输在发出若干字节后中断（用于演练断流重试）。

    二选一定位传输：``transfer_index``（计划中的第几笔，0 起）或
    ``(source, destination)``。仅对本次提交生效，不写入轮次。
    """

    fail_after_bytes: int = Field(..., ge=0, description="发出该字节数后中断；0 表示一笔字节都没发出去")
    transfer_index: int | None = Field(None, ge=0, description="计划传输序号（0 起）")
    source: str | None = Field(None, description="来源 ID：registry 或 node-x")
    destination: str | None = Field(None, description="目标节点 ID：node-x")

    def matches(self, index: int, source: str, destination: str) -> bool:
        if self.transfer_index is not None:
            return self.transfer_index == index
        if self.source is not None or self.destination is not None:
            return self.source == source and self.destination == destination
        # 什么定位信息都没给：默认打断第一笔
        return index == 0


class RoundRequest(BaseModel):
    """开启/重试一轮预热的请求体。"""

    layers: list[LayerSpec] = Field(..., min_length=1, max_length=MAX_LAYERS, description="至多 5 层")
    target_node: NodeId = Field(..., description="最终要备齐层的目标节点，如 node-0")
    direction: Direction = Field(
        "both", description="允许的传输方向：registry_to_node / node_to_node / both"
    )
    caps: dict[str, int] = Field(
        ...,
        description="本轮各来源发送字节上限，键为 registry 或 node-x，值 >= 0；registry 与每个节点可分别设置",
    )
    blocked_links: list[list[str]] | None = Field(
        None,
        description="可选链路黑名单，每项为 [source, destination]（如 [\"registry\",\"node-0\"]），"
        "命中的链路不参与规划，可用于强制走中转节点",
    )
    interrupt: InterruptSpec | None = Field(None, description="可选：模拟某笔传输中途断流")

    @field_validator("caps")
    @classmethod
    def _check_caps(cls, v: dict[str, int]) -> dict[str, int]:
        return check_caps_dict(v)

    @field_validator("blocked_links")
    @classmethod
    def _check_links(cls, v: list[list[str]] | None) -> list[list[str]] | None:
        return check_blocked_links(v)


class LayerInfo(BaseModel):
    digest: str
    size: int
    present: bool = Field(..., description="节点上是否已存在并通过校验")
    missing_reason: str | None = None


class SourceUsage(BaseModel):
    cap: int = Field(..., description="本轮发送字节上限（重试时沿用首次提交的值）")
    sent: int = Field(..., description="本轮（含历史尝试）实际已发送字节")
    remaining: int


class NodeStatus(BaseModel):
    node_id: str
    ready: bool = Field(..., description="请求的全部层是否都已在该节点备齐并通过校验")
    layers: list[LayerInfo]
    sent_bytes: int = Field(..., description="该节点作为来源本轮实发字节（转发）")
    remaining_cap: int


class PlanTransferView(BaseModel):
    index: int
    source: str
    destination: str
    digest: str
    size: int


class AttemptReport(BaseModel):
    attempt: int
    status: Literal["completed", "interrupted"]
    transfers: list[dict]
    interrupted_transfer: dict | None = None


class RoundResponse(BaseModel):
    """一轮（或一次重试）的结果。"""

    round_id: int
    feasible: bool
    status: Literal["completed", "interrupted", "infeasible"]
    target_node: str
    missing_layers: list[str] = Field(..., description="无解或中断后目标节点仍缺的层摘要")
    plan: list[PlanTransferView] = Field(..., description="本次求解得到的传输计划（实际按序执行）")
    attempts: list[AttemptReport] = Field(..., description="各次尝试（含中断）的实际执行记录")
    nodes: list[NodeStatus]
    sources: dict[str, SourceUsage]
    note: str | None = None


class StatusResponse(BaseModel):
    round_id: int | None
    active: bool
    target_node: str | None
    direction: Direction | None
    layers: list[LayerSpec]
    feasible: bool | None
    status: Literal["completed", "interrupted", "infeasible"] | None
    nodes: list[NodeStatus]
    sources: dict[str, SourceUsage]
    attempts: list[AttemptReport]


# ---------------------------------------------------------------------------
# 磁盘回收 + 回退单（旧版层清理）
# ---------------------------------------------------------------------------


class ReclaimRequest(BaseModel):
    """为部署新版镜像腾磁盘，同时保证旧版仍可回退。

    提交目标节点、旧版层清单、至少需要腾出的字节数，以及回退（旧版重新备齐）
    允许的传输方向、链路限制与各来源发送额度。服务只在**目标节点已通过校验的旧层**
    中挑选待删文件；删除后既腾够空间、剩余副本又能在额度内把旧版层全部重新备到
    目标节点时，才会开一张有效回退单并执行删除。
    """

    target_node: NodeId = Field(..., description="要腾磁盘的节点，如 node-0")
    old_layers: list[LayerSpec] = Field(
        ..., min_length=1, max_length=MAX_LAYERS, description="旧版镜像的层清单（至多 5 层）"
    )
    required_free_bytes: int = Field(
        ..., ge=1, description="至少要腾出的磁盘字节数"
    )
    rollback_direction: Direction = Field(
        "both",
        description="回退时的传输方向：registry_to_node / node_to_node / both",
    )
    rollback_caps: dict[str, int] = Field(
        ...,
        description="回退时各来源可发送的字节上限，键为 registry 或 node-x，值 >= 0",
    )
    rollback_blocked_links: list[list[str]] | None = Field(
        None, description="回退时的链路黑名单，每项为 [source, destination]"
    )
    dry_run: bool = Field(
        False, description="仅试算，不落单也不删除；用于预览能否腾够且可回退"
    )

    @field_validator("old_layers")
    @classmethod
    def _unique_layers(cls, v: list[LayerSpec]) -> list[LayerSpec]:
        digests = [layer.digest for layer in v]
        if len(set(digests)) != len(digests):
            raise ValueError("old_layers 中存在重复 digest")
        return v

    @field_validator("rollback_caps")
    @classmethod
    def _check_caps(cls, v: dict[str, int]) -> dict[str, int]:
        return check_caps_dict(v)

    @field_validator("rollback_blocked_links")
    @classmethod
    def _check_links(cls, v: list[list[str]] | None) -> list[list[str]] | None:
        return check_blocked_links(v)


class CandidateLayer(BaseModel):
    """目标节点上一个通过校验的旧层（回退单的候选删除对象）。"""

    digest: str
    size: int
    deleted: bool = Field(..., description="当前是否已从目标节点实际删除")
    required_by_rollback: bool = Field(
        ..., description="删掉后是否仍需靠回退补回（目标是回退目的地时为 True）"
    )
    deletable: bool = Field(..., description="是否仍在待删列表内")
    reason: str | None = Field(None, description="不可删或未选中的原因")


class ReclaimPlanView(BaseModel):
    """删除后旧版重新备齐所需的回退传输序列（不实际执行）。"""

    transfers: list[PlanTransferView]
    sources: dict[str, SourceUsage] = Field(
        ..., description="按回退额度试算的各来源用量（尚未真正发送）"
    )
    feasible: bool = Field(..., description="删除后剩余副本与额度是否仍能备齐旧版")
    reason: str | None = None


class ReclaimOrderView(BaseModel):
    """一张回退单的完整视图。"""

    order_id: int
    status: Literal["open", "rolled_back", "cancelled"]
    target_node: str
    old_layers: list[LayerSpec]
    required_free_bytes: int
    deleted_bytes: int = Field(..., description="已实际删除的层文件字节数")
    remaining_free_bytes: int = Field(..., description="还差多少字节才达到 required_free_bytes")
    rollback_direction: Direction
    rollback_caps: dict[str, int]
    rollback_blocked_links: list[list[str]] | None = None
    candidates: list[CandidateLayer]
    pending_digests: list[str] = Field(..., description="尚未删除的层摘要")
    plan: ReclaimPlanView
    created_at: str
    updated_at: str
    note: str | None = None


class ReclaimOrderResponse(BaseModel):
    """开单结果：dry_run 时不落单；开单成功或幂等返回既有单。"""

    accepted: bool
    dry_run: bool
    order: ReclaimOrderView | None = None
    blocked_reason: str | None = Field(None, description="不能开单（无解/已被现有单占用等）的原因")


class ReclaimCleanupResponse(BaseModel):
    order: ReclaimOrderView
    deleted_digests: list[str]
    deleted_bytes: int


class RollbackTransferView(BaseModel):
    index: int
    source: str
    destination: str
    digest: str
    size: int
    bytes_sent: int
    status: Literal["completed", "interrupted"]


class RollbackResult(BaseModel):
    """凭回退单恢复旧层的结果。成功即结单，回退单不再可清理。"""

    order_id: int
    status: Literal["completed", "interrupted", "infeasible"]
    feasible: bool
    target_node: str
    transfers: list[RollbackTransferView]
    sources: dict[str, SourceUsage] = Field(
        ..., description="各来源本次实发字节（含中断已发字节）"
    )
    sent_this_call: dict[str, int] = Field(
        ..., description="本次回退调用各来源新发出的字节（中断时含半成品）"
    )
    missing_layers: list[str] = Field(..., description="目标节点仍未备齐的旧层摘要")
    order: ReclaimOrderView
    note: str | None = None
