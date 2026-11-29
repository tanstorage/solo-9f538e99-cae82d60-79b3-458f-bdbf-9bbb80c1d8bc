# 镜像层预热服务（FastAPI）

值班员在部署新镜像前，用本服务给指定节点**预先备齐镜像层**。服务用本地目录模拟一个镜像仓库
和最多 4 个节点，提供 FastAPI + Swagger UI（`/docs`），支持真实文件传输、分来源额度记账、
非目标节点中转、断流中断与按剩余额度重试。

## 1. 模型与目录

```
<data_dir>/
├── registry/blobs/<sha256>      # 模拟镜像仓库，只出不进
├── nodes/
│   ├── node-0/blobs/<sha256>    # 4 个模拟节点（PREHEAT_NODE_COUNT 可调，1..4）
│   ├── node-1/blobs/...
│   └── ...
└── samples.json                 # 启动时生成的样例目录（层清单 + 可直接提交的请求体）
```

* 每个 blob 以 **SHA-256 内容摘要寻址**，文件名即摘要。
* 层写入节点后重新计算 SHA-256 并核对字节数；**只有校验通过的层才能被使用或转发**。
* 传输先写 `*.part` 临时文件，校验通过后原子改名；断流时临时文件直接删除（未收齐的层丢弃）。

## 2. 核心规则

| 规则 | 实现 |
| --- | --- |
| 单次至多 5 层 | pydantic `max_length=5`，摘要须为 64 位十六进制（可带 `sha256:` 前缀） |
| 目标节点 / 方向 | `target_node` + `direction`：`registry_to_node` / `node_to_node` / `both` |
| 分来源额度 | `caps` 为仓库和每个节点分别设置**本轮发送字节上限**；转发也消耗来源额度 |
| 只有校验通过的层可用 | 传输后校验字节数 + SHA-256，失败不留文件 |
| 非目标节点可中转 | 规划器允许把层先发给其他节点，再由其转发；可用 `blocked_links` 强制走中转 |
| 额度内有解才传文件 | 先 DFS 规划，无解时 `plan=[]`、所有来源 `sent=0`，报告缺层 |
| 中断模拟 | `interrupt` 指定某笔传输发出 N 字节后断流，半成品丢弃，已发字节照计 |
| 重试 | 保留节点上已校验的层，按**各来源剩余额度**重新规划；已发字节不退回 |
| 状态查询 | 各节点是否备齐、每层缺失原因、各来源 cap/sent/remaining、全部尝试记录 |

规划器（`app/planner.py`）是带备忘的 DFS：状态 = 各节点持有层集合 + 各来源剩余额度，
动作 = 把来源持有的某层发给尚缺该层且额度够整层的节点，直达目标优先、仓库直发优先。
规模 ≤5 层 ×4 节点时为精确求解，并设 20 万次展开上限兜底。

## 3. API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/v1/rounds` | 提交一轮预热（请求体见下） |
| POST | `/api/v1/rounds/retry` | 重试当前轮；空体 `{}` 表示普通重试，也可再带 `interrupt` |
| GET | `/api/v1/status` | 各节点备齐/缺层情况、各来源实发与剩余额度、尝试记录 |
| GET | `/api/v1/samples` | 样例层清单与 4 组可直接复制提交的请求体 |
| POST | `/api/v1/admin/reset?wipe_registry=false` | 清空节点（加参数连仓库一起清并自动重建样例） |
| GET | `/health` | 健康检查；交互式文档在 `/docs` |

提交请求体示例：

```json
{
  "layers": [
    {"digest": "sha256:96ec823f…（64 位）", "size": 128}
  ],
  "target_node": "node-0",
  "direction": "both",
  "caps": {"registry": 1496, "node-0": 0, "node-1": 0, "node-2": 0, "node-3": 0},
  "blocked_links": [["registry", "node-0"]],
  "interrupt": {"transfer_index": 0, "fail_after_bytes": 50}
}
```

`blocked_links` 与 `interrupt` 均可省略。中断定位支持 `transfer_index`，或
`source` + `destination` 组合；都不给时默认打断第一笔。

## 4. docker compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8000/docs ，数据落在命名卷 preheat-data
```

## 5. 本地直接运行（无 Docker 时）

```bash
# 依赖装到独立目录，不污染系统 Python
python3 -m pip install --target=.pylibs -r requirements.txt
PYTHONPATH=.pylibs:. PREHEAT_DATA_DIR=./run-data \
  python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000

# 一键演示四个场景（直达 / 中转 / 无解 / 中断重试）
bash scripts/demo.sh

# 测试
PYTHONPATH=.pylibs:. python3 -m pytest
```

## 6. 实测结果（scripts/demo.sh 实跑）

样例层固定为 128 / 200 / 256 / 300 / 512 字节，合计 **1396 字节**。

1. **直达**：`registry → node-0` 五笔全部完成，node-0 `ready=true`；
   仓库实发 1396、剩余 100，四个节点转发均为 0。
2. **中转**（`blocked_links=[["registry","node-0"]]`，仓库与 node-1 额度各 1396）：
   计划为 10 笔（每层两跳 `registry→node-1→node-0`）；仓库实发 1396、node-1 转发实发 1396，
   node-0 与 node-1 均备齐，磁盘上两节点各 5 个 blob，文件名与 SHA-256 完全一致。
3. **无解**：仓库 cap=511（小于最大层 512），返回 `status=infeasible`、`plan=[]`、
   五个来源 `sent=0`，节点目录无任何新增文件，`missing_layers` 列出全部 5 层。
4. **中断 + 重试**：第一笔发 50 字节断流 → node-0 目录为空、无 `.part` 残留，
   仓库记账 50；`POST /retry` 空体重试成功，计划重新求解为 5 笔直达，
   仓库累计实发 **50 + 1396 = 1446**，剩余 50，attempts 记录两次尝试。
5. **重试时额度耗尽**（附加边界）：总 cap=1426、中断 50 字节后剩余 1376 < 1396，
   重试返回 `infeasible`、不传文件、记账保持 50 不重复扣。
6. **校验类错误**：非法摘要 / 超过 5 层 → 422；未知节点、字节数与仓库不符、无活动轮次重试 → 400。

## 7. 已实现行为清单

- [x] 本地目录模拟 1 个仓库 + 最多 4 节点，内容寻址 blob
- [x] 启动自动生成 5 个确定性样例层与 4 组可直接试传的请求体（`/api/v1/samples`）
- [x] 摘要/字节数/节点/方向/额度的结构与语义校验（422 与 400 区分）
- [x] 分来源发送额度（仓库与节点独立），转发同样扣来源额度
- [x] DFS 精确规划：方向约束、额度约束、链路黑名单、非目标节点中转
- [x] 真实文件传输（分块 64B、fsync、临时文件 + 原子改名 + 落盘 SHA-256 复核）
- [x] 无解不传文件并报告缺层；幂等：目标已持有的层不重复传输、不扣额度
- [x] 任意一笔传输可模拟发 N 字节后中断，半成品丢弃、已发字节照计
- [x] 重试保留已校验层、按剩余额度重新规划，尝试历史完整保留
- [x] 状态查询：备齐情况、逐层 present/缺失原因、各来源 cap/sent/remaining
- [x] `/docs` Swagger 交互、`/health`、管理重置、docker compose、12 条 pytest 用例

## 8. 待补项 / 已知简化

- [ ] 传输在请求线程内同步执行，未做异步队列与并发传输；大文件场景需引入后台 worker
- [ ] 状态保存在内存 + 文件系统，单实例有效；多副本需换数据库/分布式锁（当前仅进程内 `asyncio.Lock`）
- [ ] 未实现真实 Registry HTTP API（manifest、Bearer token、Range 续传），blob 仅本地文件模拟
- [ ] 中断是确定性模拟（按字节阈值），未模拟网络抖动、校验和错误、磁盘满等故障注入
- [ ] 规划器为通用 DFS，未做最小化总字节/最短完成时间等优化目标（当前优先最短传输数）
- [ ] 无鉴权与多租户隔离，`/api/v1/admin/reset` 目前裸露，生产需加认证
- [ ] 节点数、层数量超过当前上限（4 节点 / 5 层）时需重新评估搜索复杂度
