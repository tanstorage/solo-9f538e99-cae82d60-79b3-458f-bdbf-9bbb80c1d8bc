"""磁盘回收 + 回退单的端到端测试（走 /api/v1/reclaim/* 与 /api/v1/admin/reset）。"""

from __future__ import annotations

import json
import os

import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def env(monkeypatch):
    import tempfile

    tmpdir = tempfile.mkdtemp(prefix="preheat-reclaim-")
    monkeypatch.setenv("PREHEAT_DATA_DIR", tmpdir)
    monkeypatch.setenv("PREHEAT_NODE_COUNT", "4")
    from app.main import app

    return app, tmpdir


@pytest.fixture()
def client(env):
    app, _ = env
    with TestClient(app) as c:
        yield c


def _layers(c):
    return c.get("/api/v1/samples").json()["layers"]


def _seed(c, node, layers, caps=None):
    total = sum(x["size"] for x in layers)
    body = {
        "layers": layers,
        "target_node": node,
        "direction": "both",
        "caps": caps or {"registry": total, node: 0},
    }
    resp = c.post("/api/v1/rounds", json=body)
    assert resp.status_code == 200, resp.text
    assert resp.json()["status"] == "completed"
    return total


def _blobs(data_dir, node):
    return sorted(os.listdir(os.path.join(data_dir, "nodes", node, "blobs")))


def _order_body(layers, required, rollback_caps, direction="node_to_node"):
    return {
        "target_node": "node-0",
        "old_layers": layers,
        "required_free_bytes": required,
        "rollback_direction": direction,
        "rollback_caps": rollback_caps,
    }


def test_reclaim_creates_order_and_only_deletes_validated_old_layers(env, client):
    app, data_dir = env
    layers = _layers(client)
    total = _seed(client, "node-0", layers)
    _seed(client, "node-1", layers)
    # 目标节点上放一个“非旧版”的额外层，证明不会被误删
    extra = layers[0]["digest"]

    resp = client.post(
        "/api/v1/reclaim/orders",
        json=_order_body(
            layers,
            512,
            {"registry": 0, "node-0": 0, "node-1": total, "node-2": 0, "node-3": 0},
        ),
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["accepted"] is True
    order = body["order"]
    assert order["status"] == "open"
    assert order["deleted_bytes"] == 512
    assert order["remaining_free_bytes"] == 0
    # 只删了 512 那一层，其余仍在
    remaining = _blobs(data_dir, "node-0")
    assert len(remaining) == 4
    assert layers[4]["digest"] not in remaining
    assert order["plan"]["feasible"] is True
    assert order["plan"]["transfers"][0]["source"] == "node-1"
    # 候选里标出已删的那一层
    deleted_candidates = [c for c in order["candidates"] if c["deleted"]]
    assert [c["digest"] for c in deleted_candidates] == [layers[4]["digest"]]
    assert extra in remaining


def test_no_order_when_rollback_impossible_and_files_kept(env, client):
    app, data_dir = env
    layers = _layers(client)
    _seed(client, "node-0", layers)
    before = _blobs(data_dir, "node-0")
    # 仓库额度不足以补回任何删掉的层，且其它节点没有副本 -> 无解
    resp = client.post(
        "/api/v1/reclaim/orders",
        json=_order_body(
            layers,
            128,
            {"registry": 0, "node-0": 0, "node-1": 0, "node-2": 0, "node-3": 0},
        ),
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["accepted"] is False
    assert body["order"] is None
    assert "保留全部文件" in body["blocked_reason"]
    assert _blobs(data_dir, "node-0") == before
    # 没有落任何单
    assert client.get("/api/v1/reclaim/orders/current").json() is None


def test_no_order_when_required_exceeds_deletable_bytes(env, client):
    app, data_dir = env
    layers = _layers(client)
    total = _seed(client, "node-0", layers)
    before = _blobs(data_dir, "node-0")
    resp = client.post(
        "/api/v1/reclaim/orders",
        json=_order_body(
            layers,
            total + 1,
            {"registry": total, "node-0": 0, "node-1": 0, "node-2": 0, "node-3": 0},
        ),
    )
    body = resp.json()
    assert body["accepted"] is False
    assert "不足要求腾出" in body["blocked_reason"]
    assert _blobs(data_dir, "node-0") == before


def test_dry_run_never_deletes_or_persists(env, client):
    app, data_dir = env
    layers = _layers(client)
    total = _seed(client, "node-0", layers)
    _seed(client, "node-1", layers)
    before = _blobs(data_dir, "node-0")
    body = _order_body(
        layers,
        512,
        {"registry": 0, "node-0": 0, "node-1": total, "node-2": 0, "node-3": 0},
    )
    body["dry_run"] = True
    resp = client.post("/api/v1/reclaim/orders", json=body)
    assert resp.status_code == 200
    result = resp.json()
    assert result["accepted"] is True and result["dry_run"] is True
    assert result["order"]["deleted_bytes"] == 512  # 试算结果
    assert _blobs(data_dir, "node-0") == before
    assert client.get("/api/v1/reclaim/orders/current").json() is None


def test_only_one_open_order_and_conflict_returns_409(env, client):
    app, data_dir = env
    layers = _layers(client)
    total = _seed(client, "node-0", layers)
    _seed(client, "node-1", layers)
    caps = {"registry": 0, "node-0": 0, "node-1": total, "node-2": 0, "node-3": 0}
    first = client.post("/api/v1/reclaim/orders", json=_order_body(layers, 512, caps))
    assert first.json()["accepted"] is True
    order_id = first.json()["order"]["order_id"]

    # 同一请求重复提交 -> 幂等返回原单
    again = client.post("/api/v1/reclaim/orders", json=_order_body(layers, 512, caps))
    assert again.json()["order"]["order_id"] == order_id

    # 不同请求 -> 409
    other = client.post("/api/v1/reclaim/orders", json=_order_body(layers, 128, caps))
    assert other.status_code == 409
    assert other.json()["error"] == "order_conflict"

    # 查询按 ID / current
    assert client.get(f"/api/v1/reclaim/orders/{order_id}").json()["order_id"] == order_id
    assert client.get("/api/v1/reclaim/orders/current").json()["order_id"] == order_id
    assert client.get("/api/v1/reclaim/orders/999").status_code == 404


def test_rollback_restores_layers_reports_bytes_and_closes_order(env, client):
    app, data_dir = env
    layers = _layers(client)
    total = _seed(client, "node-0", layers)
    _seed(client, "node-1", layers)
    caps = {"registry": 0, "node-0": 0, "node-1": total, "node-2": 0, "node-3": 0}
    order = client.post(
        "/api/v1/reclaim/orders", json=_order_body(layers, 512, caps)
    ).json()["order"]
    order_id = order["order_id"]
    assert layers[4]["digest"] not in _blobs(data_dir, "node-0")

    resp = client.post(f"/api/v1/reclaim/orders/{order_id}/rollback", json={})
    assert resp.status_code == 200, resp.text
    result = resp.json()
    assert result["status"] == "completed"
    assert result["feasible"] is True
    # 各来源实发字节
    assert result["sources"]["node-1"]["sent"] == 512
    assert result["sent_this_call"]["node-1"] == 512
    assert result["sources"]["registry"]["sent"] == 0
    # 旧层回到目标节点，内容寻址仍校验通过
    assert _blobs(data_dir, "node-0") == sorted(x["digest"] for x in layers)
    # 结单
    assert result["order"]["status"] == "rolled_back"
    # 结单后不能再清理 / 回退
    assert client.post(f"/api/v1/reclaim/orders/{order_id}/cleanup").status_code == 409
    assert client.post(f"/api/v1/reclaim/orders/{order_id}/rollback", json={}).status_code == 409


def test_cleanup_continues_remaining_candidates(env, client, monkeypatch):
    app, data_dir = env
    layers = _layers(client)
    total = _seed(client, "node-0", layers)
    _seed(client, "node-1", layers)
    caps = {"registry": 0, "node-0": 0, "node-1": total, "node-2": 0, "node-3": 0}
    # 模拟“删到一半中断”：让删除只完成第一层就抛错
    from app.store import LocalStore

    real_delete = LocalStore.delete_blob
    calls = {"n": 0}

    def flaky_delete(self, holder, digest):
        calls["n"] += 1
        if calls["n"] > 1:
            raise OSError("模拟磁盘忙")
        return real_delete(self, holder, digest)

    monkeypatch.setattr(LocalStore, "delete_blob", flaky_delete)
    resp = client.post(
        "/api/v1/reclaim/orders",
        json=_order_body(layers, 900, caps),  # 需要删多层
    )
    body = resp.json()
    assert body["accepted"] is True
    order = body["order"]
    assert order["deleted_bytes"] < 900
    assert order["pending_digests"]  # 还有没删完的
    assert "失败" in (order["note"] or "")

    # 恢复正常后继续清理
    monkeypatch.setattr(LocalStore, "delete_blob", real_delete)
    order_id = order["order_id"]
    cleaned = client.post(f"/api/v1/reclaim/orders/{order_id}/cleanup")
    assert cleaned.status_code == 200
    cleaned_body = cleaned.json()
    assert cleaned_body["deleted_bytes"] > 0
    after = cleaned_body["order"]
    assert after["deleted_bytes"] >= 900
    assert after["remaining_free_bytes"] == 0
    assert after["pending_digests"] == []


def test_reset_rejected_when_it_breaks_rollback(env, client):
    app, data_dir = env
    layers = _layers(client)
    total = _seed(client, "node-0", layers)
    _seed(client, "node-1", layers)
    caps = {"registry": 0, "node-0": 0, "node-1": total, "node-2": 0, "node-3": 0}
    order = client.post(
        "/api/v1/reclaim/orders", json=_order_body(layers, 512, caps)
    ).json()["order"]
    before = _blobs(data_dir, "node-0")

    # 清空所有节点会让回退副本消失且仓库额度为 0 -> 拒绝整次清空
    resp = client.post("/api/v1/admin/reset")
    assert resp.status_code == 409
    assert resp.json()["error"] == "reset_blocked_by_order"
    assert _blobs(data_dir, "node-0") == before
    assert client.get(f"/api/v1/reclaim/orders/{order['order_id']}").json()["status"] == "open"


def test_reset_allowed_when_registry_can_still_rollback(env, client):
    app, data_dir = env
    layers = _layers(client)
    total = _seed(client, "node-0", layers)
    # 回退只靠仓库额度
    caps = {"registry": total, "node-0": 0, "node-1": 0, "node-2": 0, "node-3": 0}
    # 确保 rollback_direction 允许 registry 直发
    body = _order_body(layers, 512, caps, direction="registry_to_node")
    order = client.post("/api/v1/reclaim/orders", json=body).json()["order"]
    assert order["accepted"] if "accepted" in order else True
    # 节点清空后仓库仍有样例层，额度足够 -> 允许
    resp = client.post("/api/v1/admin/reset")
    assert resp.status_code == 200
    assert _blobs(data_dir, "node-0") == []


def test_rollback_interrupt_then_resume(env, client):
    app, data_dir = env
    layers = _layers(client)
    total = _seed(client, "node-0", layers)
    _seed(client, "node-1", layers)
    caps = {"registry": 0, "node-0": 0, "node-1": total, "node-2": 0, "node-3": 0}
    order = client.post(
        "/api/v1/reclaim/orders", json=_order_body(layers, 512, caps)
    ).json()["order"]
    order_id = order["order_id"]

    first = client.post(
        f"/api/v1/reclaim/orders/{order_id}/rollback",
        json={"transfer_index": 0, "fail_after_bytes": 50},
    ).json()
    assert first["status"] == "interrupted"
    assert first["sent_this_call"]["node-1"] == 50
    assert first["sources"]["node-1"]["sent"] == 50
    assert first["missing_layers"] == [layers[4]["digest"]]
    assert first["order"]["status"] == "open"

    second = client.post(f"/api/v1/reclaim/orders/{order_id}/rollback", json={}).json()
    assert second["status"] == "completed"
    # 累计 50 + 512，剩余额度正确扣减
    assert second["sources"]["node-1"]["sent"] == 50 + 512
    assert second["sources"]["node-1"]["remaining"] == total - 562


def test_cancel_allows_new_order(env, client):
    app, data_dir = env
    layers = _layers(client)
    total = _seed(client, "node-0", layers)
    _seed(client, "node-1", layers)
    caps = {"registry": 0, "node-0": 0, "node-1": total, "node-2": 0, "node-3": 0}
    order = client.post(
        "/api/v1/reclaim/orders", json=_order_body(layers, 512, caps)
    ).json()["order"]
    assert client.post(f"/api/v1/reclaim/orders/{order['order_id']}/cancel").json()[
        "status"
    ] == "cancelled"
    # 取消后可开新单
    fresh = client.post("/api/v1/reclaim/orders", json=_order_body(layers, 128, caps))
    assert fresh.status_code == 200
    assert fresh.json()["order"]["status"] == "open"


def test_order_survives_restart_and_reconcile(env):
    """删到一半“重启”：持久化文件在，新进程仍能查询并继续清理/回退。"""
    app, data_dir = env
    with TestClient(app) as c:
        layers = _layers(c)
        total = _seed(c, "node-0", layers)
        _seed(c, "node-1", layers)
        caps = {"registry": 0, "node-0": 0, "node-1": total, "node-2": 0, "node-3": 0}
        order = c.post(
            "/api/v1/reclaim/orders", json=_order_body(layers, 512, caps)
        ).json()["order"]
        order_id = order["order_id"]
        assert order["deleted_bytes"] == 512

    # 新进程：同一 data_dir 重新启动
    from app.main import app as fresh_app

    with TestClient(fresh_app) as c2:
        fetched = c2.get(f"/api/v1/reclaim/orders/{order_id}")
        assert fetched.status_code == 200
        assert fetched.json()["deleted_bytes"] == 512
        assert fetched.json()["status"] == "open"
        # 原单可继续回退
        rolled = c2.post(f"/api/v1/reclaim/orders/{order_id}/rollback", json={})
        assert rolled.status_code == 200
        assert rolled.json()["status"] == "completed"
        assert _blobs(data_dir, "node-0") == sorted(x["digest"] for x in layers)


def test_crash_between_delete_and_bookkeeping_is_reconciled(env):
    """模拟进程在删除文件后、记账落盘前崩溃：重启按文件缺失补记，不漏账。"""
    app, data_dir = env
    with TestClient(app) as c:
        layers = _layers(c)
        total = _seed(c, "node-0", layers)
        _seed(c, "node-1", layers)
        caps = {"registry": 0, "node-0": 0, "node-1": total, "node-2": 0, "node-3": 0}
        order = c.post(
            "/api/v1/reclaim/orders", json=_order_body(layers, 900, caps)
        ).json()["order"]
        order_id = order["order_id"]
        assert order["deleted_bytes"] >= 900

    # 手工回滚持久化状态到“第二层已删但未记账”，同时把对应文件删掉
    path = os.path.join(data_dir, "reclaim", "order.json")
    with open(path, encoding="utf-8") as fh:
        saved = json.load(fh)
    deleted_digests = list(saved["order"]["deleted"])
    victim = deleted_digests[-1]
    victim_size = saved["order"]["deleted"].pop(victim)
    saved["order"]["pending"] = [victim]
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(saved, fh, ensure_ascii=False)
    # 文件确实已经不在了（模拟“删完没来得及记账”）
    assert not os.path.exists(
        os.path.join(data_dir, "nodes", "node-0", "blobs", victim)
    )

    from app.main import app as fresh_app

    with TestClient(fresh_app) as c2:
        fetched = c2.get(f"/api/v1/reclaim/orders/{order_id}").json()
        # 启动核对把已缺失文件补记为已删
        assert fetched["deleted_bytes"] >= 900
        assert victim in [
            c["digest"] for c in fetched["candidates"] if c["deleted"]
        ]
        assert fetched["pending_digests"] == []
        assert fetched["remaining_free_bytes"] == 0


def test_validation_errors(env, client):
    layers = _layers(client)
    total = _seed(client, "node-0", layers)
    # 重复 digest -> 422
    dup = _order_body(
        [layers[0], layers[0]],
        128,
        {"registry": total, "node-0": 0, "node-1": 0, "node-2": 0, "node-3": 0},
    )
    assert client.post("/api/v1/reclaim/orders", json=dup).status_code == 422
    # required 非正 -> 422
    bad_req = _order_body(
        layers, 0, {"registry": total, "node-0": 0, "node-1": 0, "node-2": 0, "node-3": 0}
    )
    assert client.post("/api/v1/reclaim/orders", json=bad_req).status_code == 422
    # 未知目标节点 -> 400
    body = _order_body(
        layers, 128, {"registry": total, "node-0": 0, "node-1": 0, "node-2": 0, "node-3": 0}
    )
    body["target_node"] = "node-9"
    assert client.post("/api/v1/reclaim/orders", json=body).status_code == 400
    # caps 里 node-5 不满足 node-0..node-3 结构约束 -> 422
    body = _order_body(layers, 128, {"registry": total, "node-5": 0})
    assert client.post("/api/v1/reclaim/orders", json=body).status_code == 422


def test_unknown_source_rejected_when_node_count_smaller(monkeypatch):
    """节点数 < 4 时，caps 里出现本实例不存在的 node-x 应 400。"""
    import tempfile

    monkeypatch.setenv("PREHEAT_DATA_DIR", tempfile.mkdtemp(prefix="preheat-n2-"))
    monkeypatch.setenv("PREHEAT_NODE_COUNT", "2")
    from app.main import app

    with TestClient(app) as c:
        layers = _layers(c)
        total = sum(x["size"] for x in layers)
        body = _order_body(layers, 128, {"registry": total, "node-3": 0})
        resp = c.post("/api/v1/reclaim/orders", json=body)
        assert resp.status_code == 400
        assert "未知来源" in resp.json()["detail"]


def test_dry_run_allowed_while_open_order_exists(env, client):
    """已有有效单时，dry_run 仍可试算，不落单、不删除、不冲突。"""
    app, data_dir = env
    layers = _layers(client)
    total = _seed(client, "node-0", layers)
    _seed(client, "node-1", layers)
    caps = {"registry": 0, "node-0": 0, "node-1": total, "node-2": 0, "node-3": 0}
    order = client.post(
        "/api/v1/reclaim/orders", json=_order_body(layers, 512, caps)
    ).json()["order"]
    before = _blobs(data_dir, "node-0")
    body = _order_body(layers, 128, caps)
    body["dry_run"] = True
    resp = client.post("/api/v1/reclaim/orders", json=body)
    assert resp.status_code == 200
    assert resp.json()["dry_run"] is True
    assert resp.json()["order"]["deleted_bytes"] == 128
    # 真实单与磁盘均未变化
    assert client.get(f"/api/v1/reclaim/orders/{order['order_id']}").json()[
        "deleted_bytes"
    ] == 512
    assert _blobs(data_dir, "node-0") == before


def test_new_order_allowed_after_rollback_close(env, client):
    app, data_dir = env
    layers = _layers(client)
    total = _seed(client, "node-0", layers)
    _seed(client, "node-1", layers)
    caps = {"registry": 0, "node-0": 0, "node-1": total, "node-2": 0, "node-3": 0}
    first = client.post(
        "/api/v1/reclaim/orders", json=_order_body(layers, 512, caps)
    ).json()["order"]
    client.post(f"/api/v1/reclaim/orders/{first['order_id']}/rollback", json={})
    # 结单后可再开一张新单
    second = client.post("/api/v1/reclaim/orders", json=_order_body(layers, 128, caps))
    assert second.status_code == 200
    assert second.json()["order"]["order_id"] != first["order_id"]
    assert second.json()["order"]["status"] == "open"
