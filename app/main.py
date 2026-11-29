"""FastAPI 入口：镜像层预热服务。

路由：
* POST /api/v1/rounds        提交一轮预热（至多 5 层；无解不传文件）
* POST /api/v1/rounds/retry  中断后重试（保留已校验层，按剩余额度重新规划）
* GET  /api/v1/status        查询各节点备齐情况、缺层与各来源实发字节
* POST /api/v1/admin/reset   清空节点（可选连仓库一起清；会破坏有效回退单时拒绝）
* GET  /api/v1/samples       查看样例层与四组可直接试传的请求体

磁盘回收 / 回退单：
* POST /api/v1/reclaim/orders                 提交目标节点/旧层/腾出字节/回退额度，开单并删层
* GET  /api/v1/reclaim/orders/current         查看当前（最近一张）回退单
* GET  /api/v1/reclaim/orders/{order_id}      按 ID 查看回退单
* POST /api/v1/reclaim/orders/{order_id}/cleanup  继续删除剩余候选层
* POST /api/v1/reclaim/orders/{order_id}/rollback 凭单恢复旧层（成功即结单）
* POST /api/v1/reclaim/orders/{order_id}/cancel   取消有效单
"""

from __future__ import annotations

import json
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .errors import PreheatError
from .models import (
    InterruptSpec,
    ReclaimCleanupResponse,
    ReclaimOrderResponse,
    ReclaimOrderView,
    ReclaimRequest,
    RollbackResult,
    RoundRequest,
    RoundResponse,
    StatusResponse,
)
from .reclaim import ReclaimManager
from .samples import ensure_samples, sample_requests, write_sample_catalog
from .state import RoundManager
from .store import LocalStore


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 在 lifespan 内读取环境变量，便于测试通过 monkeypatch 切换数据目录
    data_dir = os.environ.get("PREHEAT_DATA_DIR", "/data")
    node_count = int(os.environ.get("PREHEAT_NODE_COUNT", "4"))
    store = LocalStore(data_dir, node_count=node_count)
    manifest = ensure_samples(store)
    write_sample_catalog(os.path.join(data_dir, "samples.json"), manifest)
    app.state.data_dir = data_dir
    app.state.store = store
    app.state.manifest = manifest
    app.state.manager = RoundManager(store)
    app.state.reclaim = ReclaimManager(store)
    yield


app = FastAPI(
    title="镜像层预热服务",
    description=(
        "用本地目录模拟镜像仓库与最多 4 个节点。提交至多 5 个层的 SHA-256 与字节数、"
        "目标节点、允许的传输方向，以及仓库和各节点的本轮发送字节上限；"
        "服务在额度内规划并执行真实文件传输，支持断流中断与按剩余额度重试。"
    ),
    version="1.0.0",
    lifespan=lifespan,
)


@app.exception_handler(PreheatError)
async def preheat_error_handler(request: Request, exc: PreheatError) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": exc.code, "detail": str(exc)},
    )


@app.post("/api/v1/rounds", response_model=RoundResponse, tags=["预热轮次"])
async def submit_round(body: RoundRequest) -> RoundResponse:
    """开启一轮预热。校验通过且额度内可解时实际传文件；无解时报告缺层且不传文件。"""
    manager: RoundManager = app.state.manager
    return await manager.submit(body)


@app.post("/api/v1/rounds/retry", response_model=RoundResponse, tags=["预热轮次"])
async def retry_round(request: Request) -> RoundResponse:
    """重试当前轮：保留已校验层，按各来源剩余额度重新规划；已发字节照计。

    请求体可省略（表示普通重试），也可再带一个 interrupt 模拟再次断流。
    """
    raw = await request.body()
    payload = raw.strip()
    if not payload or payload == b"{}":
        interrupt = None
    else:
        interrupt = InterruptSpec.model_validate_json(payload)
    manager: RoundManager = app.state.manager
    return await manager.retry(interrupt)


@app.get("/api/v1/status", response_model=StatusResponse, tags=["查询"])
async def get_status() -> StatusResponse:
    """返回各节点是否备齐、缺哪些层，以及各来源本轮实发字节与剩余额度。"""
    manager: RoundManager = app.state.manager
    return await manager.status()


@app.get("/api/v1/samples", tags=["样例"])
async def get_samples() -> dict:
    """样例层清单与四组可直接复制到 /api/v1/rounds 的请求体。"""
    manifest: list[dict] = app.state.manifest
    return {
        "layers": manifest,
        "requests": sample_requests(manifest),
        "hint": "把 requests.<name> 的内容作为 POST /api/v1/rounds 的请求体即可",
    }


@app.post("/api/v1/admin/reset", tags=["管理"])
async def reset(wipe_registry: bool = False) -> dict:
    """清空所有节点上的层；wipe_registry=true 时连仓库样例一起清（随后自动重建样例）。

    若清空会让当前有效回退单无法回退，则整次拒绝（409），不删除任何文件。
    """
    manager: RoundManager = app.state.manager
    reclaim: ReclaimManager = app.state.reclaim
    await reclaim.assert_reset_safe(wipe_registry)
    result = await manager.reset(wipe_registry)
    if wipe_registry:
        # 仓库被清空后重新灌入样例，保证服务始终可演示
        app.state.manifest = ensure_samples(app.state.store)
    await reclaim.after_reset()
    return result


# ---------------------------------------------------------------------------
# 磁盘回收 / 回退单
# ---------------------------------------------------------------------------


@app.post("/api/v1/reclaim/orders", response_model=ReclaimOrderResponse, tags=["磁盘回收"])
async def create_reclaim_order(body: ReclaimRequest) -> ReclaimOrderResponse:
    """提交目标节点、旧版层清单、至少腾出的字节数与回退额度。

    仅在目标节点已验旧层中挑选待删文件；删后必须腾够空间且剩余副本仍能在额度内
    备齐旧版，才会开单并真实删除。无解时返回 ``accepted=false`` 且不删任何文件。
    ``dry_run=true`` 只试算不落单。同一时刻至多一张有效单。
    """
    reclaim: ReclaimManager = app.state.reclaim
    return await reclaim.create(body)


@app.get("/api/v1/reclaim/orders/current", response_model=ReclaimOrderView | None, tags=["磁盘回收"])
async def get_current_reclaim_order() -> ReclaimOrderView | None:
    """返回当前（最近一张）回退单，含实际已删除的层文件字节数。"""
    reclaim: ReclaimManager = app.state.reclaim
    return await reclaim.current()


@app.get("/api/v1/reclaim/orders/{order_id}", response_model=ReclaimOrderView, tags=["磁盘回收"])
async def get_reclaim_order(order_id: int) -> ReclaimOrderView:
    """按 ID 查询回退单；重启后仍可查。"""
    reclaim: ReclaimManager = app.state.reclaim
    return await reclaim.get(order_id)


@app.post(
    "/api/v1/reclaim/orders/{order_id}/cleanup",
    response_model=ReclaimCleanupResponse,
    tags=["磁盘回收"],
)
async def cleanup_reclaim_order(order_id: int) -> ReclaimCleanupResponse:
    """继续清理该单剩余候选层（直到腾够或删尽）。结单后拒绝。"""
    reclaim: ReclaimManager = app.state.reclaim
    return await reclaim.cleanup(order_id)


@app.post(
    "/api/v1/reclaim/orders/{order_id}/rollback",
    response_model=RollbackResult,
    tags=["磁盘回收"],
)
async def rollback_reclaim_order(order_id: int, request: Request) -> RollbackResult:
    """凭回退单恢复旧层，返回各来源本次实发字节。

    请求体可省略；也可直接传一个 ``InterruptSpec``（如
    ``{"transfer_index": 0, "fail_after_bytes": 50}``）演练回退途中断流（可再次
    调用续传）；为方便，也接受包一层 ``{"interrupt": {...}}`` 的写法。
    """
    raw = await request.body()
    payload = raw.strip()
    interrupt = None
    if payload and payload != b"{}":
        try:
            parsed = json.loads(payload)
        except ValueError as exc:
            raise PreheatError(f"回退请求体不是合法 JSON: {exc}") from exc
        if isinstance(parsed, dict) and set(parsed) == {"interrupt"}:
            parsed = parsed["interrupt"]
        interrupt = InterruptSpec.model_validate(parsed)
    reclaim: ReclaimManager = app.state.reclaim
    return await reclaim.rollback(order_id, interrupt)


@app.post(
    "/api/v1/reclaim/orders/{order_id}/cancel",
    response_model=ReclaimOrderView,
    tags=["磁盘回收"],
)
async def cancel_reclaim_order(order_id: int) -> ReclaimOrderView:
    """取消有效回退单（已删除的层不会自动恢复）。"""
    reclaim: ReclaimManager = app.state.reclaim
    return await reclaim.cancel(order_id)


@app.get("/health", tags=["运维"])
async def health() -> dict:
    return {"status": "ok"}
