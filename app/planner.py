"""传输规划：在方向与各来源剩余额度约束内，寻找把全部层送达目标节点的传输序列。

规模很小（<=5 层、<=4 节点），用带备忘的深度优先搜索即可精确求解：

* 状态 = (各节点已校验持有层集合, 各来源剩余额度)；
* 动作 = 选一个来源持有的层，发给一个还没有该层、且额度够整层的节点；
* 目标 = 目标节点持有全部层；
* 非目标节点可以只当中转：层先发给它，再由它转发给目标/下一跳；
* 额度按“整层”预留（TCP 断流场景由执行层另行模拟，已发字节在重试时照扣）。
"""

from __future__ import annotations

from dataclasses import dataclass

from .models import LayerSpec
from .store import REGISTRY

#: 单次规划的节点展开上限，防止极端组合下搜索过久
MAX_EXPANSIONS = 200_000


@dataclass(frozen=True)
class PlannedTransfer:
    source: str
    destination: str
    digest: str
    size: int


class Infeasible(Exception):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def plan_round(
    layers: list[LayerSpec],
    target_node: str,
    node_ids: list[str],
    holders: dict[str, frozenset[str]],
    remaining_caps: dict[str, int],
    sizes: dict[str, int],
    direction: str,
    blocked_links: frozenset[tuple[str, str]] | None = None,
) -> list[PlannedTransfer]:
    """返回一个可行的传输计划；无解时抛 :class:`Infeasible`。

    holders / remaining_caps 的键包含 ``registry`` 与全部节点。
    ``blocked_links`` 为 (source, destination) 二元组集合，命中的链路不可用。
    """
    blocked_links = blocked_links or frozenset()
    if target_node not in node_ids:
        raise Infeasible(f"未知目标节点 {target_node!r}")

    required = frozenset(layer.digest for layer in layers)
    if not required - holders[target_node]:
        return []

    # 前置可行性：仓库与任何节点都没有的层，永远到不了目标
    available: set[str] = set()
    for held in holders.values():
        available |= held
    unreachable = required - available
    if unreachable:
        raise Infeasible("以下层在仓库和所有节点上均不存在: " + ", ".join(sorted(unreachable)))

    registry_may_send = direction in ("registry_to_node", "both")
    node_may_send = direction in ("node_to_node", "both")

    expansions = 0
    memo: set[tuple] = set()
    best: list[PlannedTransfer] | None = None

    def state_key(held: dict[str, frozenset[str]], caps: dict[str, int]) -> tuple:
        return (
            tuple(sorted(held.items())),
            tuple(sorted(caps.items())),
        )

    def dfs(
        held: dict[str, frozenset[str]],
        caps: dict[str, int],
        path: list[PlannedTransfer],
    ) -> list[PlannedTransfer] | None:
        nonlocal expansions, best
        expansions += 1
        if expansions > MAX_EXPANSIONS:
            raise Infeasible("搜索展开次数超限，判定为无解（可缩小层/节点规模重试）")

        if required <= held[target_node]:
            return list(path)

        if state_key(held, caps) in memo:
            return None
        # 已有更短方案就不用再展开了（迭代加深式剪枝）
        if best is not None and len(path) >= len(best):
            return None

        actions = sorted(
            _iter_actions(held, caps, required, target_node, node_ids,
                          sizes, registry_may_send, node_may_send, blocked_links),
            key=lambda t: (
                0 if t.destination == target_node else 1,  # 直达目标优先
                0 if t.source == REGISTRY else 1,          # 仓库直发优先
                t.digest,
                t.destination,
            ),
        )

        for transfer in actions:
            new_held = dict(held)
            new_held[transfer.destination] = held[transfer.destination] | {transfer.digest}
            new_caps = dict(caps)
            new_caps[transfer.source] = caps[transfer.source] - transfer.size

            path.append(transfer)
            result = dfs(new_held, new_caps, path)
            path.pop()
            if result is not None:
                if best is None or len(result) < len(best):
                    best = result
                return result

        memo.add(state_key(held, caps))
        return None

    result = dfs(dict(holders), dict(remaining_caps), [])
    if result is None:
        if best is not None:
            return best
        raise Infeasible("在当前方向约束与各来源剩余额度内无法把全部层送达目标节点")
    return result


def _iter_actions(
    held: dict[str, frozenset[str]],
    caps: dict[str, int],
    required: frozenset[str],
    target_node: str,
    node_ids: list[str],
    sizes: dict[str, int],
    registry_may_send: bool,
    node_may_send: bool,
    blocked_links: frozenset[tuple[str, str]],
):
    # 候选来源
    sources: list[str] = []
    if registry_may_send:
        sources.append(REGISTRY)
    if node_may_send:
        sources.extend(node_ids)

    for source in sources:
        cap = caps.get(source, 0)
        if cap <= 0:
            continue
        for digest in held[source] & required:
            size = sizes[digest]
            if cap < size:
                continue
            # 目标节点优先接收；非目标节点接收仅用于中转
            destinations = [target_node] + [n for n in node_ids if n != target_node]
            for destination in destinations:
                if digest in held[destination]:
                    continue
                # 禁止节点转发时，发给非目标没有意义
                if destination != target_node and not node_may_send:
                    continue
                if (source, destination) in blocked_links:
                    continue
                yield PlannedTransfer(source, destination, digest, size)
