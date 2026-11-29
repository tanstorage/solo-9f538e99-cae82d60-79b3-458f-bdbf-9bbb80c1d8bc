"""预热服务端到端测试：通过 ASGI 测试客户端走完整 HTTP 流程。"""

from __future__ import annotations

import os
import tempfile

import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def client(monkeypatch):
    tmpdir = tempfile.mkdtemp(prefix="preheat-test-")
    monkeypatch.setenv("PREHEAT_DATA_DIR", tmpdir)
    monkeypatch.setenv("PREHEAT_NODE_COUNT", "4")

    # 延迟导入，确保环境变量生效
    from app.main import app

    with TestClient(app) as c:
        yield c, tmpdir


def _layers(client):
    resp = client.get("/api/v1/samples")
    assert resp.status_code == 200
    return resp.json()["layers"], resp.json()["requests"]


def test_samples_are_validated_and_listed(client):
    c, data_dir = client
    manifest, _ = _layers(c)
    assert len(manifest) == 5
    for item in manifest:
        path = os.path.join(data_dir, "registry", "blobs", item["digest"])
        assert os.path.getsize(path) == item["size"]


def test_direct_happy_path_transfers_and_charges(client):
    c, _ = client
    _, requests = _layers(c)
    resp = c.post("/api/v1/rounds", json=requests["1_direct"])
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["feasible"] is True
    assert body["status"] == "completed"
    assert body["missing_layers"] == []
    assert len(body["plan"]) == 5
    assert all(t["source"] == "registry" and t["destination"] == "node-0" for t in body["plan"])

    node0 = next(n for n in body["nodes"] if n["node_id"] == "node-0")
    assert node0["ready"] is True
    assert all(layer["present"] for layer in node0["layers"])

    total = sum(item["size"] for item in _layers(c)[0])
    assert body["sources"]["registry"]["sent"] == total
    assert body["sources"]["registry"]["remaining"] == 100
    # 节点没有转发，实发为 0
    assert all(body["sources"][f"node-{i}"]["sent"] == 0 for i in range(4))


def test_relay_uses_non_target_node_as_intermediate(client):
    c, data_dir = client
    layers, requests = _layers(c)
    resp = c.post("/api/v1/rounds", json=requests["2_relay"])
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["feasible"] is True
    # node-1 必须实际参与中转，且 registry 不能直达 node-0
    assert all(not (t["source"] == "registry" and t["destination"] == "node-0") for t in body["plan"])
    assert any(t["source"] == "node-1" and t["destination"] == "node-0" for t in body["plan"])
    # 仓库把五层送到中转节点 node-1（一跳 total），node-1 再转发五层（又一跳 total）
    total_size = sum(item["size"] for item in layers)
    assert body["sources"]["registry"]["sent"] == total_size
    assert body["sources"]["node-1"]["sent"] == total_size
    node0 = next(n for n in body["nodes"] if n["node_id"] == "node-0")
    assert node0["ready"] is True

    # 落盘核对：node-1 与 node-0 上的 blob 文件都存在
    for item in layers:
        assert os.path.isfile(os.path.join(data_dir, "nodes/node-0/blobs", item["digest"]))
        assert os.path.isfile(os.path.join(data_dir, "nodes/node-1/blobs", item["digest"]))


def test_infeasible_reports_missing_and_transfers_nothing(client):
    c, data_dir = client
    _, requests = _layers(c)
    before = {
        n: sorted(os.listdir(os.path.join(data_dir, "nodes", n, "blobs")))
        for n in ("node-0", "node-1", "node-2", "node-3")
    }
    resp = c.post("/api/v1/rounds", json=requests["3_infeasible"])
    assert resp.status_code == 200
    body = resp.json()
    assert body["feasible"] is False
    assert body["status"] == "infeasible"
    assert body["plan"] == []
    assert set(body["missing_layers"]) == {layer["digest"] for layer in _layers(c)[0]}
    assert all(usage["sent"] == 0 for usage in body["sources"].values())
    # 确实没传任何文件
    for n in ("node-0", "node-1", "node-2", "node-3"):
        after = sorted(os.listdir(os.path.join(data_dir, "nodes", n, "blobs")))
        assert after == before[n]


def test_interrupt_discards_partial_and_retry_succeeds(client):
    c, data_dir = client
    layers, requests = _layers(c)
    first_layer = layers[0]

    resp = c.post("/api/v1/rounds", json=requests["4_interrupt"])
    body = resp.json()
    assert body["status"] == "interrupted"
    interrupted = body["attempts"][0]["interrupted_transfer"]
    assert interrupted["bytes_sent"] == 50
    assert interrupted["status"] == "interrupted"

    # 半成品被丢弃：node-0 上没有任何 .part，也没有完整层
    node0_dir = os.path.join(data_dir, "nodes/node-0/blobs")
    assert os.listdir(node0_dir) == []
    # 已发字节照计
    assert body["sources"]["registry"]["sent"] == 50

    # 重试：无新中断，按剩余额度重新规划
    retry = c.post("/api/v1/rounds/retry", json={})
    assert retry.status_code == 200, retry.text
    rbody = retry.json()
    assert rbody["status"] == "completed"
    assert rbody["feasible"] is True
    total = sum(item["size"] for item in layers)
    # 中断的 50 字节 + 重试成功的完整五层
    assert rbody["sources"]["registry"]["sent"] == 50 + total
    assert len(rbody["attempts"]) == 2
    node0 = next(n for n in rbody["nodes"] if n["node_id"] == "node-0")
    assert node0["ready"] is True


def test_retry_without_active_round_rejected(client):
    c, _ = client
    resp = c.post("/api/v1/rounds/retry", json={})
    assert resp.status_code == 400


def test_rejects_bad_digest_and_unknown_node(client):
    c, _ = client
    layers, _ = _layers(c)
    bad = {
        "layers": [{"digest": "not-a-sha256", "size": 10}],
        "target_node": "node-0",
        "direction": "both",
        "caps": {"registry": 9999},
    }
    assert c.post("/api/v1/rounds", json=bad).status_code == 422

    unknown = {
        "layers": [{"digest": layers[0]["digest"], "size": layers[0]["size"]}],
        "target_node": "node-9",
        "direction": "both",
        "caps": {"registry": 9999},
    }
    assert c.post("/api/v1/rounds", json=unknown).status_code == 400

    wrong_size = {
        "layers": [{"digest": layers[0]["digest"], "size": layers[0]["size"] + 1}],
        "target_node": "node-0",
        "direction": "both",
        "caps": {"registry": 9999},
    }
    assert c.post("/api/v1/rounds", json=wrong_size).status_code == 400


def test_direction_registry_only_blocks_node_relay(client):
    c, _ = client
    layers, _ = _layers(c)
    total = sum(item["size"] for item in layers)
    # 仓库额度只够两层，又禁止节点转发 -> 无解
    body_req = {
        "layers": [{"digest": x["digest"], "size": x["size"]} for x in layers],
        "target_node": "node-0",
        "direction": "registry_to_node",
        "caps": {
            "registry": layers[0]["size"] + layers[1]["size"],
            "node-0": 0,
            "node-1": total,
            "node-2": 0,
            "node-3": 0,
        },
    }
    resp = c.post("/api/v1/rounds", json=body_req)
    assert resp.json()["status"] == "infeasible"


def test_status_endpoint_tracks_ready_and_missing(client):
    c, _ = client
    layers, requests = _layers(c)
    c.post("/api/v1/rounds", json=requests["1_direct"])
    status = c.get("/api/v1/status").json()
    assert status["active"] is False
    node0 = next(n for n in status["nodes"] if n["node_id"] == "node-0")
    assert node0["ready"] is True
    node1 = next(n for n in status["nodes"] if n["node_id"] == "node-1")
    assert node1["ready"] is False
    assert all(not layer["present"] for layer in node1["layers"])
    assert status["sources"]["registry"]["sent"] == sum(x["size"] for x in layers)


def test_retry_with_depleted_quota_reports_infeasible_without_double_charge(client):
    c, _ = client
    layers, _ = _layers(c)
    total = sum(item["size"] for item in layers)
    body = {
        "layers": [{"digest": x["digest"], "size": x["size"]} for x in layers],
        "target_node": "node-0",
        "direction": "both",
        # 总额度只比五层总量多 30，第一笔发 50 字节断流后，剩余额度差 20 无法补齐
        "caps": {"registry": total + 30, "node-0": 0, "node-1": 0, "node-2": 0, "node-3": 0},
        "interrupt": {"transfer_index": 0, "fail_after_bytes": 50},
    }
    first = c.post("/api/v1/rounds", json=body).json()
    assert first["status"] == "interrupted"
    assert first["sources"]["registry"]["sent"] == 50

    retry = c.post("/api/v1/rounds/retry", json={}).json()
    assert retry["status"] == "infeasible"
    assert retry["feasible"] is False
    assert retry["plan"] == []
    # 无解不传文件，已发 50 字节照计且不重复扣账
    assert retry["sources"]["registry"]["sent"] == 50
    assert len(retry["missing_layers"]) == 5


def test_repeated_submit_is_idempotent_for_existing_layers(client):
    c, _ = client
    _, requests = _layers(c)
    first = c.post("/api/v1/rounds", json=requests["1_direct"]).json()
    total = sum(usage["sent"] for usage in first["sources"].values())
    # 再开一轮相同请求：层已在 node-0 且校验通过，计划为空、不重复扣账
    second = c.post("/api/v1/rounds", json=requests["1_direct"]).json()
    assert second["plan"] == []
    assert all(usage["sent"] == 0 for usage in second["sources"].values())
    assert total > 0


def test_reset_clears_nodes(client):
    c, data_dir = client
    _, requests = _layers(c)
    c.post("/api/v1/rounds", json=requests["1_direct"])
    assert os.listdir(os.path.join(data_dir, "nodes/node-0/blobs"))
    resp = c.post("/api/v1/admin/reset")
    assert resp.status_code == 200
    for n in ("node-0", "node-1", "node-2", "node-3"):
        assert os.listdir(os.path.join(data_dir, "nodes", n, "blobs")) == []
    # 仓库样例仍在
    assert len(os.listdir(os.path.join(data_dir, "registry/blobs"))) == 5
