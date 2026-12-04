# Redis Cluster 扩槽迁槽 · 双节点演练（FastAPI + 双 SQLite）

值班视角的迁槽清点演练：模拟 Redis Cluster 扩容时把槽从**源节点 `node-a`** 迁到
**目标节点 `node-b`**。两个逻辑节点各用一个独立的 SQLite 库存存放“已归槽的样例键”。
复制与删源是两个独立步骤，**目标端有键才允许删源**；清点时每个槽返回三份同点名单：

| 名单 | 含义 | 迁槽中的典型时刻 |
|---|---|---|
| `source_only` | 只在源端 node-a | 已归槽但**还没复制** |
| `both` | 两边都有 | **已复制、仍留在源节点**（值班最关心的状态） |
| `target_only` | 只在目标端 node-b | 源键已删、槽已切到目标 |

无法核实的槽返回 `status: "pending_check"`（待查），三份名单为 `null`，其余槽照常返回。

**批量写键**：订单服务一次更新同一订单的多个缓存键（用 `{order-id}` hash tag 保证同槽）时，
`POST /api/slots/{slot}/batch-write` 接收一组 `{key,value}`，整批在**同一个节点的一个事务**内
一次生效，响应返回实际写入节点：

- 迁槽前（台账 `source_owned`）→ 整批写源 `node-a`；切槽后（`target_owned`）→ 整批写目标 `node-b`；
- 迁移中（`migrating`）→ 逐键按源端存留路由：**源端还留着的键归源，其余归目标**；
- 键跨槽（`422 batch_slot_mismatch`）、整批需写不同节点（`409 batch_cross_node`）或提交失败
  （`500 batch_commit_failed`）时，**整批键值保持原样**并返回结构化原因；
- 被批量写改过的**源键**，单键删源与整槽删源都会强制确认目标端已有同值最新值：
  目标缺失 / sha 不一致 / 读故障无法核实 → 拒绝删除、保留该键并说明（整槽时进入 `blocked`）。

另有不依赖路径槽的订单服务入口 `POST /api/batch-write`（槽由同批键推导）。

## 快速开始（Docker Compose，推荐）

```bash
docker compose up --build
# 打开交互式文档： http://localhost:8000/docs
# 首页清点面板：     http://localhost:8000/
# 健康检查：         http://localhost:8000/health
```

数据保存在命名卷 `redis-slot-drill-data`（容器内 `/app/data`，含
`node-a.sqlite3`、`node-b.sqlite3`、`control.sqlite3`）。复位演练：

```bash
curl -X POST http://localhost:8000/api/drill/reset -H 'Content-Type: application/json' -d '{}'
```

停止：`docker compose down`（保留数据）；彻底清空：`docker compose down -v`。

## 本地直接运行（无 Docker）

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export DRILL_DATA_DIR=./data          # 可选，默认 ./data
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

> 本仓库在 Python 3.11 上开发与自测；Docker 镜像使用 `python:3.12-slim`。
> 注意：容器 CMD 为单 uvicorn worker，这是“同点快照”进程内锁成立的前提。

## 在 /docs 试跑（推荐顺序）

打开 <http://localhost:8000/docs>，按标签分组操作；或直接用脚本：

```bash
bash scripts/smoke.sh                 # 自动等待服务并跑 52 项端到端断言（含批量写）
# 或： python3 scripts/smoke.py
```

手工 curl 主线（样例键 `order:{batch-001}:meta` 用 Redis CRC16 算法落在槽 **4877**，
同 tag 的 4 个键同槽）：

```bash
B=http://localhost:8000
curl -s -X POST $B/api/drill/reset -H 'Content-Type: application/json' -d '{}'
curl -s $B/api/inventory/slots/4877 | python3 -m json.tool      # 初始：4 键全在 source_only

# 步骤一：复制（不删源）
curl -s -X POST $B/api/migration/replicate \
  -H 'Content-Type: application/json' -d '{"key":"order:{batch-001}:meta"}'
curl -s $B/api/inventory/slots/4877 | python3 -m json.tool      # meta 出现在 both

# 守卫：目标端没有 items 键，删源被 409 拒绝，源键不动
curl -s -i -X POST $B/api/migration/delete-source \
  -H 'Content-Type: application/json' -d '{"key":"order:{batch-001}:items"}'

# 步骤二：目标已有 meta，删源成功 -> meta 进入 target_only
curl -s -X POST $B/api/migration/delete-source \
  -H 'Content-Type: application/json' -d '{"key":"order:{batch-001}:meta"}'

# 整槽批量：先整槽复制，再逐键守卫删源（未复制的键进 blocked）
curl -s -X POST $B/api/slots/4877/replicate
curl -s -X POST $B/api/slots/4877/delete-source

# 待查演练：把槽 1425 在 node-b 上注入读故障 -> 该槽 pending_check，其余槽正常
curl -s -X POST $B/api/drill/faults -H 'Content-Type: application/json' \
  -d '{"scope":"slot","slot":1425,"node":"node-b","mode":"block_read"}'
curl -s $B/api/inventory | python3 -m json.tool
curl -s -X DELETE $B/api/drill/faults
```

## 批量写键主线（订单 batch-001，槽 4877）

```bash
B=http://localhost:8000
curl -s -X POST $B/api/drill/reset -H 'Content-Type: application/json' -d '{}'

# 1) 迁槽前：4 个同 tag 键整批写源 node-a，单事务一次生效，响应返回写入节点
curl -s -X POST $B/api/slots/4877/batch-write -H 'Content-Type: application/json' -d '{
  "items":[
    {"key":"order:{batch-001}:meta","value":"{\"status\":\"paid\",\"seq\":1}"},
    {"key":"order:{batch-001}:items","value":"[{\"sku\":\"SKU-A1\"}]"},
    {"key":"order:{batch-001}:payment","value":"{\"channel\":\"alipay\"}"},
    {"key":"order:{batch-001}:shipping","value":"{\"carrier\":\"sf\"}"}]}' | python3 -m json.tool
# -> 200 {"slot":4877,"node":"node-a","nodes":["node-a"],"phase":"source_owned",
#         "batch_id":"batch-...","cluster_version":1,"items":[...4 个 updated...]}

# 2) 键跨槽 -> 422 batch_slot_mismatch，整批原样（cart:user:1001 实际在槽 3725）
curl -s -i -X POST $B/api/slots/4877/batch-write -H 'Content-Type: application/json' -d '{
  "items":[{"key":"order:{batch-001}:meta","value":"x"},{"key":"cart:user:1001","value":"y"}]}'

# 3) 同槽键分属两端：meta 已删源归 node-b，items 仍在 node-a -> 409 batch_cross_node 整批拒绝
curl -s -X POST $B/api/migration/replicate -H 'Content-Type: application/json' \
  -d '{"key":"order:{batch-001}:meta"}'
curl -s -X POST $B/api/migration/delete-source -H 'Content-Type: application/json' \
  -d '{"key":"order:{batch-001}:meta"}'
curl -s -X POST $B/api/migration/replicate -H 'Content-Type: application/json' \
  -d '{"key":"order:{batch-001}:items"}'
curl -s -i -X POST $B/api/slots/4877/batch-write -H 'Content-Type: application/json' -d '{
  "items":[{"key":"order:{batch-001}:meta","value":"{\"seq\":9}"},
           {"key":"order:{batch-001}:items","value":"[{\"sku\":\"X\"}]"}]}'

# 4) 复制后改值再删源：批量改 payment 后目标仍是旧值 -> 删源被强制 409 拦截；
#    重新复制最新值后删源成功（单键与 /api/slots/4877/delete-source 整槽同规则）
curl -s -X POST $B/api/migration/replicate -H 'Content-Type: application/json' \
  -d '{"key":"order:{batch-001}:payment"}'
curl -s -X POST $B/api/slots/4877/batch-write -H 'Content-Type: application/json' \
  -d '{"items":[{"key":"order:{batch-001}:payment","value":"{\"seq\":42}"}]}'
curl -s -i -X POST $B/api/migration/delete-source -H 'Content-Type: application/json' \
  -d '{"key":"order:{batch-001}:payment"}'   # -> 409 target_value_mismatch batch_modified=true
curl -s -X POST $B/api/migration/replicate -H 'Content-Type: application/json' \
  -d '{"key":"order:{batch-001}:payment"}'
curl -s -X POST $B/api/migration/delete-source -H 'Content-Type: application/json' \
  -d '{"key":"order:{batch-001}:payment"}'   # -> 200 deleted batch_write_confirmed=true
```

打开 <http://localhost:8000/docs>，在 **`05-批量写键`** 分组下可直接试跑上述接口；
首页 `/` 也有“批量写键演示”三个一键按钮（整批写、跨节点拒绝、复制后改值再删源）。

## API 一览

| 方法与路径 | 作用 |
|---|---|
| `GET /health` | 健康检查、版本、数据目录、台账版本 |
| `GET /` | 内置清点面板（三份名单 + 一键迁移/故障演示，原生 JS） |
| `GET /docs` / `/redoc` / `/openapi.json` | Swagger / ReDoc / OpenAPI |
| `GET /api/overview` | 双节点键数、槽数、故障、跟踪槽数 |
| `GET /api/slots` / `GET /api/slots/{slot}` | 槽位阶段与计数摘要/详情（详情含台账登记与 `batch_marks` 批量写标记） |
| `GET /api/keys?node=node-a\|node-b&slot=&key=` | 直接查看某节点 SQLite 库存 |
| `GET /api/inventory[?slot=N]` | **同点清点全部（或单个）已跟踪槽**，返回快照信封 |
| `GET /api/inventory/slots/{slot}` | 单槽同点清点 |
| `POST /api/migration/replicate` | 复制单键 源→目标（不删源，幂等） |
| `POST /api/migration/delete-source` | 删源单键；目标无键 → `409 target_key_missing`；可选 `require_value_match`；**批量写改过的键强制同值确认** |
| `POST /api/slots/{slot}/replicate` | 整槽复制源端全部键 |
| `POST /api/slots/{slot}/delete-source` | 整槽逐键守卫删源，未满足者列入 `blocked`（含批量写确认失败） |
| `POST /api/slots/{slot}/batch-write` | **批量写键**：同槽一组键值单事务整批生效，返回写入节点；跨槽 422 / 跨节点 409 / 提交失败 500 整批回滚 |
| `POST /api/batch-write` | 顶层批量写，槽由同批键（共享 hash tag）推导，规则同上 |
| `POST /api/drill/reset` | 清空库存/台账/故障并重新灌入 21 个样例键（17 个槽） |
| `POST /api/drill/seed` | 幂等补齐样例键 |
| `POST /api/drill/keys` | 追加自定义样例键（自动 CRC16 算槽并登记） |
| `GET/POST/DELETE /api/drill/faults` | 查看/注入/解除“库存无法核实”故障（待查） |
| `GET /api/audit/events` | 复制、删源、守卫拦截、故障注入的审计流水 |

## 同点时点是怎么保证的

1. **进程内可重入锁**：所有迁槽写步骤与每次清点都在同一把 `threading.RLock` 内，
   清点计算三份名单期间不会有任何复制/删源插入（线性化时点）。
2. **跨库单读事务**：清点用一条 SQLite 连接 `ATTACH` 两个节点库，显式 `BEGIN` 后
   在同一读事务里读取同槽两边数据（WAL + busy_timeout）。
3. **快照信封**：每次清点返回唯一 `snapshot_id`、UTC `taken_at` 和台账单调
   `cluster_version`，便于核对与审计。
4. **待查不编造**：任一边读取被故障开关阻断或抛出 SQLite 错误时，该槽
   `status=pending_check`、三份名单与计数为 `null`；逐槽捕获，不影响其他槽。

槽位号使用与 Redis 一致的 CRC16（`CRC16(key) % 16384`，支持 `{hash tag}`），
已用 `crc16("123456789")==0x31C3`、`KEYSLOT foo==12182`、`KEYSLOT hello==866` 核对。

## 测试

```bash
pip install -r requirements-dev.txt
pytest tests/ -v          # 42 个用例：算法、流程、守卫、待查、批量写、并发交错、冒烟子进程
bash scripts/smoke.sh     # 对已启动服务的 52 项端到端断言（含批量写 25 项）
ruff check app tests scripts/smoke.py   # lint（B008 为 FastAPI Depends 惯用法，已配置忽略）
```

批量写语义的专项测试在 `tests/test_batch_write.py`（15 个用例，含真实 uvicorn 交错收敛与多形态请求兼容）；
完整实现说明、实测结果与未完成项见 **[DELIVERY.md](DELIVERY.md)**。
