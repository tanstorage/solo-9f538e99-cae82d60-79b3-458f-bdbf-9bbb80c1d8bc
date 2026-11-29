#!/usr/bin/env bash
# 磁盘回收 + 回退单演示：需要服务已在 http://127.0.0.1:8000 运行
set -euo pipefail

BASE="${BASE:-http://127.0.0.1:8000}"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

# 取样例层，生成 seed / 试算 / 开单三份请求体
python3 - "$BASE" "$TMP" <<'PY'
import json, sys, urllib.request
base, tmp = sys.argv[1], sys.argv[2]
layers = json.load(urllib.request.urlopen(base + "/api/v1/samples"))["layers"]
total = sum(x["size"] for x in layers)
json.dump({"layers": layers, "target_node": "node-0", "direction": "both",
           "caps": {"registry": total, "node-0": 0}}, open(f"{tmp}/seed0.json", "w"))
json.dump({"layers": layers, "target_node": "node-1", "direction": "both",
           "caps": {"registry": total, "node-1": 0}}, open(f"{tmp}/seed1.json", "w"))
order = {
    "target_node": "node-0",
    "old_layers": layers,
    "required_free_bytes": 512,
    "rollback_direction": "node_to_node",
    "rollback_caps": {"registry": 0, "node-0": 0, "node-1": total, "node-2": 0, "node-3": 0},
}
json.dump(dict(order, dry_run=True), open(f"{tmp}/dry.json", "w"))
json.dump(dict(order, dry_run=False), open(f"{tmp}/real.json", "w"))
json.dump(dict(order, dry_run=False, required_free_bytes=128), open(f"{tmp}/other.json", "w"))
PY

show() { python3 -c "import json,sys; d=json.load(sys.stdin); print($1)"; }

echo "== 0. 把旧版 5 层预热到 node-0 与 node-1 =="
for spec in "seed0:node-0" "seed1:node-1"; do
  file="${spec%%:*}"; name="${spec##*:}"
  curl -sS -X POST "$BASE/api/v1/rounds" -H 'Content-Type: application/json' \
    --data-binary "@$TMP/$file.json" | show '"  '"$name"' -> status=" + d["status"]'
done

echo
echo "== 1. 试算（dry_run）：腾 512 字节，回退靠 node-1 转发 =="
curl -sS -X POST "$BASE/api/v1/reclaim/orders" -H 'Content-Type: application/json' \
  --data-binary "@$TMP/dry.json" | show 'json.dumps({"accepted": d["accepted"], "dry_run": d["dry_run"], "order_deleted": d["order"]["deleted_bytes"], "plan": [t["source"]+"->"+t["destination"] for t in d["order"]["plan"]["transfers"]]}, ensure_ascii=False)'

echo
echo "== 2. 真实开单并删除 =="
ORDER="$(curl -sS -X POST "$BASE/api/v1/reclaim/orders" -H 'Content-Type: application/json' \
  --data-binary "@$TMP/real.json")"
echo "$ORDER" | show 'json.dumps({"accepted": d["accepted"], "order_id": d["order"]["order_id"], "deleted_bytes": d["order"]["deleted_bytes"], "remaining_free_bytes": d["order"]["remaining_free_bytes"]}, ensure_ascii=False)'
OID="$(echo "$ORDER" | show 'd["order"]["order_id"]')"

echo
echo "== 3. 开第二张不同的单 -> 409（一次只保留一张有效单）=="
curl -sS -o "$TMP/c.out" -w "HTTP %{http_code}  " -X POST "$BASE/api/v1/reclaim/orders" \
  -H 'Content-Type: application/json' --data-binary "@$TMP/other.json"
cat "$TMP/c.out"; echo

echo
echo "== 4. 清空会被拒绝（会让有效单无法回退）=="
curl -sS -o "$TMP/r.out" -w "HTTP %{http_code}  " -X POST "$BASE/api/v1/admin/reset"
cat "$TMP/r.out"; echo

echo
echo "== 5. 凭单回退：node-1 -> node-0，报告各来源本次实发字节 =="
curl -sS -X POST "$BASE/api/v1/reclaim/orders/$OID/rollback" -H 'Content-Type: application/json' \
  -d '{}' | show 'json.dumps({"status": d["status"], "sent_this_call": d["sent_this_call"], "sources": d["sources"], "missing": d["missing_layers"]}, ensure_ascii=False)'

echo
echo "== 6. 结单后查询与清理（清理应 409）=="
curl -sS "$BASE/api/v1/reclaim/orders/$OID" | show 'json.dumps({"status": d["status"], "deleted_bytes": d["deleted_bytes"]}, ensure_ascii=False)'
curl -sS -o "$TMP/x.out" -w "cleanup HTTP %{http_code}  " -X POST "$BASE/api/v1/reclaim/orders/$OID/cleanup"
cat "$TMP/x.out"; echo
