#!/usr/bin/env bash
# 端到端演示：需要服务已在 http://127.0.0.1:8000 运行
set -euo pipefail

BASE="${BASE:-http://127.0.0.1:8000}"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

req() { # req <name>  -> 从 /samples 取出某组请求体存为文件
  local out="$TMP/$1.json"
  curl -sS "$BASE/api/v1/samples" | python3 -c "
import json,sys
data=json.load(sys.stdin)
open('$out','w',encoding='utf-8').write(json.dumps(data['requests']['$1'], ensure_ascii=False))
"
  echo "$out"
}

echo "== 0. 健康检查与样例层 =="
curl -sS "$BASE/health"; echo
curl -sS "$BASE/api/v1/samples" | python3 -m json.tool | head -30

echo
echo "== 1. 直达场景：5 层 registry -> node-0 =="
F="$(req 1_direct)"
curl -sS -X POST "$BASE/api/v1/rounds" -H 'Content-Type: application/json' --data-binary "@$F" \
  | python3 -m json.tool

echo
echo "== 重置节点 =="
curl -sS -X POST "$BASE/api/v1/admin/reset"; echo

echo
echo "== 2. 中转场景：registry -> node-1 -> node-0 =="
F="$(req 2_relay)"
curl -sS -X POST "$BASE/api/v1/rounds" -H 'Content-Type: application/json' --data-binary "@$F" \
  | python3 -m json.tool

echo
curl -sS -X POST "$BASE/api/v1/admin/reset" >/dev/null

echo
echo "== 3. 无解场景：额度不足，不传文件 =="
F="$(req 3_infeasible)"
curl -sS -X POST "$BASE/api/v1/rounds" -H 'Content-Type: application/json' --data-binary "@$F" \
  | python3 -m json.tool

echo
curl -sS -X POST "$BASE/api/v1/admin/reset" >/dev/null

echo
echo "== 4. 中断 + 重试：第一笔发 50 字节断流，再 retry 成功 =="
F="$(req 4_interrupt)"
echo "-- 4a. 首次提交（带中断）--"
curl -sS -X POST "$BASE/api/v1/rounds" -H 'Content-Type: application/json' --data-binary "@$F" \
  | python3 -m json.tool
echo "-- 4b. 重试（空体，按剩余额度重新规划）--"
curl -sS -X POST "$BASE/api/v1/rounds/retry" -H 'Content-Type: application/json' --data '{}' \
  | python3 -m json.tool

echo
echo "== 5. 最终状态查询 =="
curl -sS "$BASE/api/v1/status" | python3 -m json.tool
