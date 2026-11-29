"""磁盘回收 + 回退单。

场景：给新版镜像腾磁盘，但必须留一条回退到旧版的路。

流程
----
1. 提交目标节点、旧版层清单、至少要腾出的字节数，以及回退时的传输方向、
   链路限制与各来源发送额度（``POST /api/v1/reclaim/orders``）。
2. 只在**目标节点已通过校验的旧层**里挑待删文件：枚举删除子集，要求
   ``删除字节数 >= required_free_bytes``，且删除后剩余副本仍能在回退额度内把
   旧版层全部重新备到目标节点（复用预热规划器求解）。任一条件不满足就不开单、
   不删文件。
3. 开单后按“腾出字节最少”的子集真实删除，逐层落盘记账；一张回退单可查、
   可继续清理。
4. 凭回退单恢复旧层（``/rollback``）复用预热传输与额度记账；目标节点备齐旧版
   即结单，并停止该单的清理。
5. 任何时刻至多一张有效（open）单；结单后保留最近一张供查询。

持久化
------
订单写入 ``<data_dir>/reclaim/order.json``（临时文件 + 原子改名 + fsync）。
每次删除/每次回退传输后都落盘，因此进程重启后原单仍可查询、继续清理或恢复。
已删字节以订单里的 ``deleted`` 映射为准（单调累计）。若进程恰在“删除文件”
与“记账落盘”之间崩溃，启动时按候选层文件缺失补记，避免漏记。
"""

from __future__ import annotations

import asyncio
import itertools
import json
import os
import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timezone

from .errors import PreheatError
from .models import (
    CandidateLayer,
    InterruptSpec,
    LayerSpec,
    PlanTransferView,
    ReclaimCleanupResponse,
    ReclaimOrderResponse,
    ReclaimOrderView,
    ReclaimPlanView,
    ReclaimRequest,
    RollbackResult,
    RollbackTransferView,
    SourceUsage,
)
from .planner import Infeasible, PlannedTransfer, plan_round
from .store import REGISTRY, LocalStore

ORDER_VERSION = 1
STATUS_OPEN = "open"
STATUS_ROLLED_BACK = "rolled_back"
STATUS_CANCELLED = "cancelled"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@dataclass
class Candidate:
    digest: str
    size: int
    selected: bool = False
    reason: str | None = None

    def to_dict(self) -> dict:
        return {
            "digest": self.digest,
            "size": self.size,
            "selected": self.selected,
            "reason": self.reason,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "Candidate":
        return cls(
            digest=data["digest"],
            size=int(data["size"]),
            selected=bool(data.get("selected", False)),
            reason=data.get("reason"),
        )


@dataclass
class ReclaimOrder:
    order_id: int
    target_node: str
    old_layers: list[LayerSpec]
    required_free_bytes: int
    rollback_direction: str
    rollback_caps: dict[str, int]
    rollback_blocked_links: list[list[str]] | None = None
    status: str = STATUS_OPEN
    candidates: list[Candidate] = field(default_factory=list)
    #: 已选中、尚未删除的层摘要（按删除顺序）
    pending: list[str] = field(default_factory=list)
    #: 实际已删除的层 -> 计账字节（单调累计）
    deleted: dict[str, int] = field(default_factory=dict)
    #: 回退已实发字节（中断续传时累计）
    rollback_sent: dict[str, int] = field(default_factory=dict)
    created_at: str = field(default_factory=_now)
    updated_at: str = field(default_factory=_now)
    note: str | None = None

    # ---------- 序列化 ----------

    def to_dict(self) -> dict:
        return {
            "order_id": self.order_id,
            "target_node": self.target_node,
            "old_layers": [{"digest": x.digest, "size": x.size} for x in self.old_layers],
            "required_free_bytes": self.required_free_bytes,
            "rollback_direction": self.rollback_direction,
            "rollback_caps": dict(self.rollback_caps),
            "rollback_blocked_links": self.rollback_blocked_links,
            "status": self.status,
            "candidates": [c.to_dict() for c in self.candidates],
            "pending": list(self.pending),
            "deleted": dict(self.deleted),
            "rollback_sent": dict(self.rollback_sent),
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "note": self.note,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "ReclaimOrder":
        return cls(
            order_id=int(data["order_id"]),
            target_node=data["target_node"],
            old_layers=[
                LayerSpec(digest=x["digest"], size=int(x["size"]))
                for x in data["old_layers"]
            ],
            required_free_bytes=int(data["required_free_bytes"]),
            rollback_direction=data["rollback_direction"],
            rollback_caps={k: int(v) for k, v in data["rollback_caps"].items()},
            rollback_blocked_links=data.get("rollback_blocked_links"),
            status=data.get("status", STATUS_OPEN),
            candidates=[Candidate.from_dict(c) for c in data.get("candidates", [])],
            pending=list(data.get("pending", [])),
            deleted={k: int(v) for k, v in data.get("deleted", {}).items()},
            rollback_sent={
                k: int(v) for k, v in data.get("rollback_sent", {}).items()
            },
            created_at=data.get("created_at", _now()),
            updated_at=data.get("updated_at", _now()),
            note=data.get("note"),
        )

    # ---------- 便捷属性 ----------

    @property
    def freed_bytes(self) -> int:
        return sum(self.deleted.values())

    def sizes(self) -> dict[str, int]:
        return {layer.digest: layer.size for layer in self.old_layers}

    def candidate(self, digest: str) -> Candidate | None:
        for candidate in self.candidates:
            if candidate.digest == digest:
                return candidate
        return None

    def signature(self) -> tuple:
        """用于判断重复提交是否为同一张单。"""
        return (
            self.target_node,
            tuple(sorted((x.digest, x.size) for x in self.old_layers)),
            self.required_free_bytes,
            self.rollback_direction,
            tuple(sorted(self.rollback_caps.items())),
            tuple(sorted(tuple(x) for x in (self.rollback_blocked_links or []))),
        )


class ReclaimManager:
    def __init__(self, store: LocalStore):
        self.store = store
        self._lock = asyncio.Lock()
        self._order: ReclaimOrder | None = None
        self._next_id = 1
        self._last_infeasible_reason = ""
        self.order_path = os.path.join(store.data_dir, "reclaim", "order.json")
        self._load()

    # ---------- 持久化 ----------

    def _load(self) -> None:
        if not os.path.isfile(self.order_path):
            return
        try:
            with open(self.order_path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            self._next_id = int(data.get("next_id", 1))
            raw = data.get("order")
            if raw:
                self._order = ReclaimOrder.from_dict(raw)
                self._reconcile()
        except (OSError, ValueError, KeyError, TypeError):
            # 持久化损坏时宁可丢单，也不能凭坏数据误删文件
            self._order = None
            self._next_id = 1

    def _save(self) -> None:
        directory = os.path.dirname(self.order_path)
        os.makedirs(directory, exist_ok=True)
        payload = {
            "version": ORDER_VERSION,
            "next_id": self._next_id,
            "order": self._order.to_dict() if self._order else None,
        }
        fd, tmp = tempfile.mkstemp(dir=directory, prefix=".order-", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(payload, fh, ensure_ascii=False, indent=2)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, self.order_path)
        except BaseException:
            if os.path.exists(tmp):
                os.remove(tmp)
            raise

    def _reconcile(self) -> None:
        """重启后核对：已选中但文件缺失且尚未记账的，按候选大小补记。

        覆盖“删了文件、还没记账就崩溃”的窗口；文件仍在但账上有删的，属不可逆
        的外部改动，保留账面值不去伪造恢复。
        """
        order = self._order
        if order is None or order.status != STATUS_OPEN:
            return
        changed = False
        for digest in list(order.pending):
            if self.store.blob_size(order.target_node, digest) is None:
                candidate = order.candidate(digest)
                if digest not in order.deleted and candidate is not None:
                    order.deleted[digest] = candidate.size
                order.pending.remove(digest)
                changed = True
        if changed:
            order.updated_at = _now()
            self._save()

    # ---------- 对外入口 ----------

    async def create(self, request: ReclaimRequest) -> ReclaimOrderResponse:
        async with self._lock:
            self.store.require_node(request.target_node)
            caps = self._normalize_caps(request.rollback_caps)
            self._validate_links(request.rollback_blocked_links)

            existing = self._order
            if existing is not None and existing.status == STATUS_OPEN:
                request_sig = self._signature(request, caps)
                if existing.signature() == request_sig and not request.dry_run:
                    # 幂等：同一张单重复提交，直接返回现有单
                    return ReclaimOrderResponse(
                        accepted=True, dry_run=False, order=self._view(existing)
                    )
                if existing.signature() != request_sig and not request.dry_run:
                    raise PreheatError(
                        f"已存在有效回退单 #{existing.order_id}"
                        f"（目标 {existing.target_node}），一次只允许一张有效单；"
                        "请先完成回退、取消该单，或让新请求与现有单完全一致",
                        code="order_conflict",
                        status_code=409,
                    )

            preview = self._build_order(request, caps)
            if preview is None:
                return ReclaimOrderResponse(
                    accepted=False,
                    dry_run=request.dry_run,
                    order=None,
                    blocked_reason=self._last_infeasible_reason,
                )

            if request.dry_run:
                preview.note = "dry_run：仅试算，未落单、未删除任何文件"
                return ReclaimOrderResponse(
                    accepted=True, dry_run=True, order=self._preview_view(preview)
                )

            preview.order_id = self._next_id
            self._next_id += 1
            self._order = preview
            # 先落盘再删除：即使删除中途崩溃，重启也能凭单继续
            self._save()
            self._delete_pending(preview)
            if preview.freed_bytes < preview.required_free_bytes and not preview.note:
                preview.note = (
                    f"已删尽候选层仍未达到要求：已腾 {preview.freed_bytes} 字节，"
                    f"要求 {preview.required_free_bytes} 字节"
                )
            preview.updated_at = _now()
            self._save()
            return ReclaimOrderResponse(
                accepted=True, dry_run=False, order=self._view(preview)
            )

    async def current(self) -> ReclaimOrderView | None:
        async with self._lock:
            if self._order is None:
                return None
            return self._view(self._order)

    async def get(self, order_id: int) -> ReclaimOrderView:
        async with self._lock:
            return self._view(self._require(order_id))

    async def cleanup(self, order_id: int) -> ReclaimCleanupResponse:
        async with self._lock:
            order = self._require(order_id)
            self._require_open(order, "清理")
            deleted, freed = self._delete_pending(order)
            order.updated_at = _now()
            if freed and order.note and "仍未达到要求" in order.note:
                order.note = None
            self._save()
            return ReclaimCleanupResponse(
                order=self._view(order),
                deleted_digests=deleted,
                deleted_bytes=freed,
            )

    async def rollback(
        self, order_id: int, interrupt: InterruptSpec | None = None
    ) -> RollbackResult:
        async with self._lock:
            order = self._require(order_id)
            self._require_open(order, "回退")

            plan = self._plan(order, self._holders(), self._remaining_caps(order))
            if plan is None:
                order.note = (
                    "回退无解：剩余副本在当前方向/链路/剩余额度内无法备齐旧版；"
                    "未传输任何文件，回退单保持有效"
                )
                order.updated_at = _now()
                self._save()
                return RollbackResult(
                    order_id=order.order_id,
                    status="infeasible",
                    feasible=False,
                    target_node=order.target_node,
                    transfers=[],
                    sources=self._usage(order),
                    sent_this_call={k: 0 for k in order.rollback_caps},
                    missing_layers=self._missing_at_target(order),
                    order=self._view(order),
                    note=order.note,
                )

            sent_this_call: dict[str, int] = {k: 0 for k in order.rollback_caps}
            transfers: list[RollbackTransferView] = []
            interrupted = False
            for index, transfer in enumerate(plan):
                fail_after = None
                if interrupt is not None and interrupt.matches(
                    index, transfer.source, transfer.destination
                ):
                    fail_after = interrupt.fail_after_bytes
                result = self.store.transfer(
                    source=transfer.source,
                    destination=transfer.destination,
                    digest=transfer.digest,
                    size=transfer.size,
                    fail_after=fail_after,
                )
                order.rollback_sent[transfer.source] = (
                    order.rollback_sent.get(transfer.source, 0) + result.bytes_sent
                )
                sent_this_call[transfer.source] = (
                    sent_this_call.get(transfer.source, 0) + result.bytes_sent
                )
                # 每笔落盘，重启后额度记账不丢
                order.updated_at = _now()
                self._save()
                transfers.append(
                    RollbackTransferView(
                        index=index,
                        source=transfer.source,
                        destination=transfer.destination,
                        digest=transfer.digest,
                        size=transfer.size,
                        bytes_sent=result.bytes_sent,
                        status="interrupted" if result.interrupted else "completed",
                    )
                )
                if result.interrupted:
                    interrupted = True
                    break

            missing = self._missing_at_target(order)
            if not interrupted and not missing:
                # 恢复成功即结单，停止该单的清理
                order.status = STATUS_ROLLED_BACK
                order.pending.clear()
                order.note = "旧版已备齐，回退单结单；该单不再允许清理"
            elif interrupted:
                order.note = "回退传输中断，已发字节计入额度；可再次调用回退续传"
            else:
                order.note = "回退未完成，目标节点仍有缺层；回退单保持有效"
            order.updated_at = _now()
            self._save()

            if order.status == STATUS_ROLLED_BACK:
                status = "completed"
            elif interrupted:
                status = "interrupted"
            else:
                status = "infeasible"
            return RollbackResult(
                order_id=order.order_id,
                status=status,
                feasible=status == "completed",
                target_node=order.target_node,
                transfers=transfers,
                sources=self._usage(order),
                sent_this_call=sent_this_call,
                missing_layers=missing,
                order=self._view(order),
                note=order.note,
            )

    async def cancel(self, order_id: int) -> ReclaimOrderView:
        async with self._lock:
            order = self._require(order_id)
            self._require_open(order, "取消")
            order.status = STATUS_CANCELLED
            order.pending.clear()
            order.note = "回退单已取消；已删除的层不会自动恢复"
            order.updated_at = _now()
            self._save()
            return self._view(order)

    # ---------- 管理接口保护 ----------

    async def assert_reset_safe(self, wipe_registry: bool) -> None:
        """清空节点/仓库前检查：不能让有效单失去回退可能，否则整次拒绝。"""
        async with self._lock:
            order = self._order
            if order is None or order.status != STATUS_OPEN:
                return
            # 模拟清空后的持有者：节点全空；wipe_registry 时仓库会被重建为样例层，
            # 其余仓库层清空后确实会丢，因此只保留样例层。
            registry_holders = self.store.list_validated(REGISTRY)
            if wipe_registry:
                registry_holders = {
                    layer.digest
                    for layer in order.old_layers
                    if layer.digest in registry_holders and self._is_sample(layer)
                }
            holders: dict[str, frozenset[str]] = {
                REGISTRY: frozenset(registry_holders)
            }
            for node_id in self.store.node_ids:
                holders[node_id] = frozenset()
            # 节点副本会被清掉，回退只能依赖仓库 + 剩余额度，因此这里宁可保守。
            if self._plan(order, holders, self._remaining_caps(order)) is None:
                raise PreheatError(
                    f"拒绝清空：有效回退单 #{order.order_id} 将无法在剩余额度内回退"
                    f"（{self._last_infeasible_reason}）。请先完成回退或取消该单",
                    code="reset_blocked_by_order",
                    status_code=409,
                )

    @staticmethod
    def _is_sample(layer: LayerSpec) -> bool:
        from .samples import build_payloads

        return any(
            layer.digest == digest and layer.size == len(payload)
            for digest, payload in build_payloads()
        )

    async def after_reset(self) -> None:
        """清空确实执行后，同步有效单：被清空的待删文件不再计入本单释放量。"""
        async with self._lock:
            order = self._order
            if order is None:
                return
            order.pending = [
                digest
                for digest in order.pending
                if self.store.blob_size(order.target_node, digest) is not None
            ]
            order.updated_at = _now()
            self._save()

    # ---------- 选层 / 规划 ----------

    def _build_order(
        self, request: ReclaimRequest, caps: dict[str, int]
    ) -> ReclaimOrder | None:
        """挑候选层并求删除子集；无解返回 None 并设置 _last_infeasible_reason。"""
        target = request.target_node
        old_layers = list(request.old_layers)
        holders = self._holders()
        remaining = dict(caps)

        candidates: list[Candidate] = []
        for layer in old_layers:
            ok, reason = self.store.verify_blob(target, layer.digest, layer.size)
            candidates.append(
                Candidate(
                    digest=layer.digest,
                    size=layer.size,
                    selected=False,
                    reason=None if ok else f"目标节点无此已验层: {reason}",
                )
            )
        deletable = [c for c in candidates if c.reason is None]

        available = sum(c.size for c in deletable)
        if available < request.required_free_bytes:
            self._last_infeasible_reason = (
                f"目标节点可删的已验旧层合计 {available} 字节，"
                f"不足要求腾出的 {request.required_free_bytes} 字节；保留全部文件"
            )
            return None

        if request.required_free_bytes <= 0:
            self._last_infeasible_reason = "required_free_bytes 必须为正"
            return None

        # 枚举删除子集（<=31 个），按“腾出字节最少、层数最少”取第一个可回退方案
        subsets: list[tuple[int, int, tuple[str, ...], list[Candidate]]] = []
        for size in range(1, len(deletable) + 1):
            for subset in itertools.combinations(deletable, size):
                total = sum(c.size for c in subset)
                if total < request.required_free_bytes:
                    continue
                subsets.append(
                    (total, size, tuple(sorted(c.digest for c in subset)), list(subset))
                )
        subsets.sort(key=lambda item: (item[0], item[1], item[2]))

        selected: list[Candidate] | None = None
        infeasible_detail = ""
        for total, _, _, subset in subsets:
            after = dict(holders)
            removed = {c.digest for c in subset}
            after[target] = after[target] - removed
            plan = self._plan_request(request, after, remaining)
            if plan is not None:
                selected = subset
                break
            infeasible_detail = infeasible_detail or self._last_infeasible_reason

        if selected is None:
            self._last_infeasible_reason = (
                f"任何满足腾出 {request.required_free_bytes} 字节的删除方案都会让回退无解"
                f"（{infeasible_detail or '剩余副本不足'}）；保留全部文件"
            )
            return None

        selected_digests = {c.digest for c in selected}
        for candidate in candidates:
            if candidate.digest in selected_digests:
                candidate.selected = True
                candidate.reason = None
            elif candidate.reason is None:
                candidate.reason = "未选中：删除更少的字节即可满足腾出要求"

        return ReclaimOrder(
            order_id=0,
            target_node=target,
            old_layers=old_layers,
            required_free_bytes=request.required_free_bytes,
            rollback_direction=request.rollback_direction,
            rollback_caps=dict(caps),
            rollback_blocked_links=request.rollback_blocked_links,
            status=STATUS_OPEN,
            candidates=candidates,
            pending=[c.digest for c in selected],
        )

    def _plan_request(
        self,
        request: ReclaimRequest,
        holders: dict[str, frozenset[str]],
        remaining: dict[str, int],
    ) -> list[PlannedTransfer] | None:
        return self._run_planner(
            layers=request.old_layers,
            target_node=request.target_node,
            direction=request.rollback_direction,
            blocked_links=request.rollback_blocked_links,
            holders=holders,
            remaining=remaining,
        )

    def _plan(
        self,
        order: ReclaimOrder,
        holders: dict[str, frozenset[str]],
        remaining: dict[str, int],
    ) -> list[PlannedTransfer] | None:
        return self._run_planner(
            layers=order.old_layers,
            target_node=order.target_node,
            direction=order.rollback_direction,
            blocked_links=order.rollback_blocked_links,
            holders=holders,
            remaining=remaining,
        )

    def _run_planner(
        self,
        *,
        layers: list[LayerSpec],
        target_node: str,
        direction: str,
        blocked_links: list[list[str]] | None,
        holders: dict[str, frozenset[str]],
        remaining: dict[str, int],
    ) -> list[PlannedTransfer] | None:
        blocked = frozenset(tuple(link) for link in (blocked_links or []))
        try:
            return plan_round(
                layers=list(layers),
                target_node=target_node,
                node_ids=self.store.node_ids,
                holders=holders,
                remaining_caps=remaining,
                sizes={layer.digest: layer.size for layer in layers},
                direction=direction,
                blocked_links=blocked,
            )
        except Infeasible as exc:
            self._last_infeasible_reason = exc.reason
            return None

    # ---------- 删除 ----------

    def _delete_pending(self, order: ReclaimOrder) -> tuple[list[str], int]:
        """按待删顺序删除，直到腾够或删尽；逐层落盘记账。

        单层删除失败（如权限问题）时记录原因并跳过该层，不影响已经删除的记账；
        失败层仍留在待删列表里，后续可再次清理。
        """
        deleted: list[str] = []
        freed = 0
        while order.pending and order.freed_bytes < order.required_free_bytes:
            digest = order.pending[0]
            if digest in order.deleted:
                order.pending.pop(0)
                continue
            try:
                actual = self.store.delete_blob(order.target_node, digest)
            except OSError as exc:
                order.note = f"删除层 {digest[:12]}… 失败：{exc}；该层仍在待删列表"
                order.updated_at = _now()
                self._save()
                order.pending.pop(0)
                order.pending.append(digest)
                break
            if actual <= 0:
                # 文件已不在了（例如被外部清空），不虚增本单释放量
                order.pending.pop(0)
                order.updated_at = _now()
                self._save()
                continue
            order.pending.pop(0)
            order.deleted[digest] = actual
            freed += actual
            deleted.append(digest)
            order.updated_at = _now()
            self._save()
        return deleted, freed

    # ---------- 视图 ----------

    def _holders(self) -> dict[str, frozenset[str]]:
        holders: dict[str, frozenset[str]] = {
            REGISTRY: frozenset(self.store.list_validated(REGISTRY))
        }
        for node_id in self.store.node_ids:
            holders[node_id] = frozenset(self.store.list_validated(node_id))
        return holders

    def _signature(self, request: ReclaimRequest, caps: dict[str, int]) -> tuple:
        return (
            request.target_node,
            tuple(sorted((x.digest, x.size) for x in request.old_layers)),
            request.required_free_bytes,
            request.rollback_direction,
            tuple(sorted(caps.items())),
            tuple(sorted(tuple(x) for x in (request.rollback_blocked_links or []))),
        )

    def _remaining_caps(self, order: ReclaimOrder) -> dict[str, int]:
        return {
            source: max(0, cap - order.rollback_sent.get(source, 0))
            for source, cap in order.rollback_caps.items()
        }

    def _usage(self, order: ReclaimOrder) -> dict[str, SourceUsage]:
        usage: dict[str, SourceUsage] = {}
        for source, cap in order.rollback_caps.items():
            sent = order.rollback_sent.get(source, 0)
            usage[source] = SourceUsage(cap=cap, sent=sent, remaining=cap - sent)
        return usage

    def _missing_at_target(self, order: ReclaimOrder) -> list[str]:
        missing: list[str] = []
        for layer in order.old_layers:
            ok, _ = self.store.verify_blob(order.target_node, layer.digest, layer.size)
            if not ok:
                missing.append(layer.digest)
        return missing

    def _preview_view(self, order: ReclaimOrder) -> ReclaimOrderView:
        """dry_run 视图：按“待删层已删除”计算剩余候选与回退计划，不落盘。"""
        pending_size = {
            digest: order.candidate(digest).size
            for digest in order.pending
            if order.candidate(digest) is not None
        }
        pending_size = {
            digest: order.candidate(digest).size
            for digest in order.pending
            if order.candidate(digest) is not None
        }
        if sum(pending_size.values()) < order.required_free_bytes:
            # 理论上 _build_order 已保证够，这里兜底
            order.note = (
                f"待删层合计 {sum(pending_size.values())} 字节，"
                f"不足要求腾出的 {order.required_free_bytes} 字节"
            )
        simulated = ReclaimOrder(
            order_id=order.order_id,
            target_node=order.target_node,
            old_layers=order.old_layers,
            required_free_bytes=order.required_free_bytes,
            rollback_direction=order.rollback_direction,
            rollback_caps=dict(order.rollback_caps),
            rollback_blocked_links=order.rollback_blocked_links,
            status=order.status,
            candidates=list(order.candidates),
            pending=[],
            deleted=dict(pending_size),
            rollback_sent=dict(order.rollback_sent),
            created_at=order.created_at,
            updated_at=order.updated_at,
            note=order.note,
        )
        # 模拟删除后的持有者：目标节点上先移除待删层
        holders = self._holders()
        holders[order.target_node] = holders[order.target_node] - set(pending_size)
        return self._view(simulated, holders=holders)

    def _view(
        self,
        order: ReclaimOrder,
        holders: dict[str, frozenset[str]] | None = None,
    ) -> ReclaimOrderView:
        holders = holders if holders is not None else self._holders()
        remaining = self._remaining_caps(order)
        plan = self._plan(order, holders, remaining)
        preview_sent: dict[str, int] = {
            source: order.rollback_sent.get(source, 0)
            for source in order.rollback_caps
        }
        transfers: list[PlanTransferView] = []
        if plan is not None:
            for index, transfer in enumerate(plan):
                transfers.append(
                    PlanTransferView(
                        index=index,
                        source=transfer.source,
                        destination=transfer.destination,
                        digest=transfer.digest,
                        size=transfer.size,
                    )
                )
                preview_sent[transfer.source] = (
                    preview_sent.get(transfer.source, 0) + transfer.size
                )
        preview_usage = {
            source: SourceUsage(
                cap=cap,
                sent=preview_sent.get(source, 0),
                remaining=cap - preview_sent.get(source, 0),
            )
            for source, cap in order.rollback_caps.items()
        }

        pending_set = set(order.pending)
        candidate_views: list[CandidateLayer] = []
        for candidate in order.candidates:
            is_deleted = candidate.digest in order.deleted
            candidate_views.append(
                CandidateLayer(
                    digest=candidate.digest,
                    size=candidate.size,
                    deleted=is_deleted,
                    required_by_rollback=candidate.selected,
                    deletable=(
                        order.status == STATUS_OPEN
                        and candidate.digest in pending_set
                        and not is_deleted
                    ),
                    reason=candidate.reason,
                )
            )

        return ReclaimOrderView(
            order_id=order.order_id,
            status=order.status,  # type: ignore[arg-type]
            target_node=order.target_node,
            old_layers=order.old_layers,
            required_free_bytes=order.required_free_bytes,
            deleted_bytes=order.freed_bytes,
            remaining_free_bytes=max(
                0, order.required_free_bytes - order.freed_bytes
            ),
            rollback_direction=order.rollback_direction,  # type: ignore[arg-type]
            rollback_caps=dict(order.rollback_caps),
            rollback_blocked_links=order.rollback_blocked_links,
            candidates=candidate_views,
            pending_digests=list(order.pending),
            plan=ReclaimPlanView(
                transfers=transfers,
                sources=preview_usage,
                feasible=plan is not None,
                reason=None if plan is not None else self._last_infeasible_reason,
            ),
            created_at=order.created_at,
            updated_at=order.updated_at,
            note=order.note,
        )

    # ---------- 校验 ----------

    def _normalize_caps(self, caps: dict[str, int]) -> dict[str, int]:
        normalized = {REGISTRY: caps.get(REGISTRY, 0)}
        for node_id in self.store.node_ids:
            normalized[node_id] = caps.get(node_id, 0)
        for key in caps:
            if key not in normalized:
                raise PreheatError(
                    f"rollback_caps 含未知来源 {key!r}，可用: {', '.join(normalized)}"
                )
        return normalized

    def _validate_links(self, links: list[list[str]] | None) -> None:
        for link in links or []:
            source, destination = link
            if source != REGISTRY and source not in self.store.node_ids:
                raise PreheatError(f"rollback_blocked_links 含未知来源 {source!r}")
            if destination not in self.store.node_ids:
                raise PreheatError(f"rollback_blocked_links 含未知目标 {destination!r}")

    def _require(self, order_id: int) -> ReclaimOrder:
        if self._order is None or self._order.order_id != order_id:
            raise PreheatError(
                f"回退单 #{order_id} 不存在", code="order_not_found", status_code=404
            )
        return self._order

    @staticmethod
    def _require_open(order: ReclaimOrder, action: str) -> None:
        if order.status != STATUS_OPEN:
            raise PreheatError(
                f"回退单 #{order.order_id} 已结单（{order.status}），不能再{action}",
                code="order_closed",
                status_code=409,
            )
