# 交付报告（二期）：订单多键批量写 API + 迁槽交错一致性

- 交付日期：2026-12-04
- 分支：`main`（工作区改动，未创建 git commit；按约定仅在用户要求时提交）
- 形态：FastAPI 单服务 + Docker Compose；进程内模拟两个逻辑节点，各持一个 SQLite 库存
- 入口：`docker compose up --build` 后访问 <http://localhost:8000/docs>，新接口在 **`05-批量写键`** 分组
- 一期基线（双节点迁槽演练、三份同点名单、待查语义、并发交错）保持全部能力与 27 个原有用例不回归

---

## 1. 本次需求与实现对照

用户原话要点：订单服务一次更新同一订单的多个缓存键；给**已登记的槽**加**批量写键 API**，
接收一组键和值；成功时整批一次生效并**返回写入节点**；迁槽前写源端、切槽后写目标端；
迁移中源端还留着的键归源端、其余归目标端；键跨槽 / 需要写不同节点 / 提交失败时整批键值
保持原样并返回原因；单键与整槽删源时，批量写改过的源键要等目标端确认已有最新值才能删，
确认不了就保留该键并说明；批量写与迁槽交错同样遵守；Docker Compose 启动、/docs 演示；
交付前核对并自测“同槽键分属两端”和“复制后改值再删源”。

| 需求 | 实现位置 | 状态 |
|---|---|---|
| 槽级批量写 API，接收一组键值，成功整批生效、返回写入节点 | `POST /api/slots/{slot}/batch-write`（`app/main.py`）；`Drill.batch_write_keys`（`app/services.py`）；`BatchWriteRequest/Result`（`app/models.py`）；另注册隐藏路径别名 `/api/slots/{slot}/batch-write-keys` | 已完成 |
| 订单服务式入口（槽由同批键推导） | `POST /api/batch-write`（`BatchWriteAnyRequest`，可选 `slot` 核对）；请求模型的 before 校验器兼容 `entries/pairs/key_values/kv/keys` 字段、`{key:value}` 映射与 `{k,v}`/`[key,value]` 条目形态（规范契约仍是 `{"items":[{"key","value"}]}`，/docs 展示不变） | 已完成 |
| 迁槽前写源 / 切槽后写目标 / 迁移中按源端存留逐键路由 | `batch_write_keys` 路由段：台账 `source_owned→node-a`、`target_owned→node-b`、`migrating→{源在?node-a:node-b}`；响应 `node/nodes/routing/phase` 说明依据 | 已完成并测试 |
| 键跨槽 → 整批原样 + 原因 | 提交前用 `key_slot`（真实 CRC16+hash tag）逐键校验路径槽；`422 batch_slot_mismatch`（顶层入口多槽为 `422 batch_keys_cross_slot`），响应带 `mismatches[{key,key_slot}]`；不触碰任何数据 | 已完成并测试 |
| 需写不同节点 → 整批原样 + 原因 | 路由后若 `nodes_required>1`：`409 batch_cross_node`，响应带逐键 `routing[{key,route_node,source_present,target_present,...}]`；记录 `rejected_cross_node` 审计 | 已完成并测试（点名场景一） |
| 提交失败 → 整批回滚 + 原因 | `NodeStore.put_keys_batch` 单事务 upsert，异常/提交失败统一 `ROLLBACK`；服务转 `500 batch_commit_failed`；内置一次性演练故障开关 `fail_next_batch_commit` 可实证回滚 | 已完成并测试 |
| 整批一次生效（原子性） | 存储层单事务 + 服务层全局 `RLock`（所有写与清点共用），清点/迁槽不可能读到半批；版本号每批只 +1 | 已完成并测试 |
| 批量写改过的源键，删源前强制确认目标最新值 | 新台账表 `batch_key_marks`（`ControlStore`）登记源端批量写键；`delete_source_key` 对有标记键强制“目标存在且 sha256 一致”，与 `require_value_match` 无关；成功删除后清标记 | 已完成并测试（点名场景二） |
| 确认不了（目标缺失/值滞后/读故障）→ 保留键并说明 | 复用 `target_key_missing`(409) / `target_value_mismatch`(409，新增 `batch_modified/batch_id` 明细)；目标读改为故障感知 `get_key(check_fault=True)`，阻断时 `503 target_confirmation_unavailable` | 已完成并测试 |
| 整槽删源同规则 | `delete_source_slot` 捕获三类守卫码并汇总进 `blocked:[{key,reason,message,batch_modified,detail}]`，其余键照常删 | 已完成并测试 |
| 批量写与迁槽交错遵守规则 | 全部路径在同一把 `Drill.lock` 内串行化；新增真实 uvicorn 并发测试（4 读者 + 批量写线程 + 整槽复制交错后收敛）；一期两个并发压测保持通过 | 已完成并测试 |
| Docker Compose 启动、/docs 演示 | Compose/Dockerfile 原样覆盖新代码（`COPY app/scripts`）；`/docs` 新增 `05-批量写键` 分组与完整中文说明；首页新增三个一键演示按钮与响应面板；`scripts/smoke.py` 新增 25 项批量断言（共 52 项） | 代码与等效实跑已验证；本沙箱无 Docker 守护进程，镜像构建未实跑（见第 5 节） |
| 交付前核对 + 自测两场景 + 报告 | `tests/test_batch_write.py` 15 用例；全量 42 passed（多轮）；smoke 52/52；ruff clean；JS `node --check`；本报告 + README 更新 | 已完成 |

---

## 2. 实现内容

### 2.1 新 API 契约

**`POST /api/slots/{slot}/batch-write`**

```jsonc
// 请求
{
  "items": [
    {"key": "order:{batch-001}:meta", "value": "{\"status\":\"paid\",\"seq\":1}"},
    {"key": "order:{batch-001}:items", "value": "[{\"sku\":\"SKU-A1\"}]"}
  ],
  "note": "可选备注，进入审计明细"
}
// 约束：items 1..200 个；key 1..512 字符且批次内不重复（重复/空批 -> 422）；
// 每个 key 的 key_slot(key) 必须等于路径 slot（0..16383）。

// 成功响应 200（节选真实输出）
{
  "slot": 4877,
  "action": "batch_write",
  "batch_id": "batch-593ebfe4c16a4bdf",
  "item_count": 4,
  "node": "node-a",            // 整批实际写入节点（成功时恰有一个）
  "nodes": ["node-a"],
  "phase": "source_owned",
  "routing": "pre_migration: 台账 state=source_owned（迁槽前），整批路由源端 node-a",
  "committed_at": "2026-12-04T...",
  "cluster_version": 1,        // 整批只递增一次
  "items": [{"key": "...", "slot": 4877, "node": "node-a",
             "outcome": "updated", "value_sha256": "..."}],
  "inventory_url": "/api/inventory/slots/4877"
}
```

`outcome` 取值 `inserted / updated / unchanged`（按写入前 sha256 比对）。
**`POST /api/batch-write`** 请求体同构，另带可选 `slot`；不给槽时由批次键推导，
要求全部键落在同一槽（订单键共享 `{batch-001}` hash tag，天然满足）。

错误响应沿用一期 `{error, message, ...extra}` 信封，路由层由统一异常处理器转状态码：

| 场景 | HTTP | `error` | 关键 extra |
|---|---|---|---|
| 路径槽与键实际槽不一致 | 422 | `batch_slot_mismatch` | `slot`, `mismatches:[{key,key_slot}]` |
| 顶层批次键跨多个槽 | 422 | `batch_keys_cross_slot` | `slots`, `mismatches` |
| 批次内键重复 / 空批 / 超长 | 422 | FastAPI/Pydantic 校验 | `detail` |
| 迁移中路由分裂到两端 | 409 | `batch_cross_node` | `nodes_required`, `registry_state`, `phase`, `routing:[{key,route_node,source_present,target_present,...}]` |
| 节点事务提交失败 | 500 | `batch_commit_failed` | `node`, `batch_id`, `error_type`（已回滚） |
| 删源时目标无键 | 409 | `target_key_missing` | `batch_modified`, `batch_id` |
| 删源时目标值非最新 | 409 | `target_value_mismatch` | `source_sha256`, `target_sha256`, `batch_modified` |
| 删源时目标不可核实 | 503 | `target_confirmation_unavailable` | `node`, `reason`, `batch_modified` |

### 2.2 路由规则（与任务三句话逐条对应）

`Drill.batch_write_keys` 在 `Drill.lock` 内先做槽归属校验，再读台账与源端同槽名单，然后：

1. 台账 `state=target_owned`（切槽后）→ 所有键路由 `node-b`；
2. 台账 `state=source_owned` 或槽未登记（迁槽前）→ 所有键路由 `node-a`
   （未登记槽在提交时 `upsert_slot(state=None)` 自动登记，与 `POST /api/drill/keys` 一致）；
3. 台账 `state=migrating`（迁移中）→ 对每个键查源端同槽名单：
   **源端还留着 → `node-a`；源端已无（已删源/已归目标）→ `node-b`**。

路由集合若出现两个节点，立即抛 `batch_cross_node`，**在任何写操作之前**拒绝，
并把逐键路由与两端在场/校验和放入响应。这样“同槽键分属两端”的批次不会产生
“写了一半在 A、一半在 B”的结果——两个独立 SQLite 库不具备跨库事务，
任务要求的原子边界就是“单节点整批”，跨节点只能整批拒绝、由调用方拆批或等迁完。

### 2.3 原子性的两层保证

- **存储层**：新增 `NodeStore.put_keys_batch(slot, items)`，在节点自带锁内用
  一条连接顺序执行全部 INSERT/UPDATE（同一隐式事务），末尾一次 `commit()`；
  任何异常（含注入的提交失败）都 `rollback()` 后原样抛出。
- **编排层**：`Drill.lock`（可重入）覆盖“校验→路由→批量提交→台账标记→版本+1→审计”
  全程；一期的每次清点也持同一把锁，因此并发清点/迁槽/批量写看到的都是线性化时点，
  不可能观察到半批。版本号每批只 +1，审计一条 `batch_write/committed` 汇总事件
  （明细含 batch_id、节点、路由依据与每键 outcome/sha）。

### 2.4 批量写标记与删源最新值确认

新增台账表（`ControlStore`，启动时 `CREATE TABLE IF NOT EXISTS`，旧 `control.sqlite3`
自动升级；`reset()` 同步清空）：

```sql
CREATE TABLE batch_key_marks (
  slot INTEGER NOT NULL, key TEXT NOT NULL,
  batch_id TEXT NOT NULL, node TEXT NOT NULL,
  value_sha256 TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
  PRIMARY KEY (slot, key)
);
```

- 只有**路由到源端 node-a** 的成功批量写会为每个键 upsert 标记（同一键多次批量写刷新
  batch_id/sha；写目标端的键无源端删除问题，不登记）。
- `delete_source_key` 现在先取标记：有标记时，无论调用方是否传 `require_value_match`，
  都执行强制确认——故障感知地读目标键（`get_key(check_fault=True, slot=...)`，
  识别单槽/整节点读故障）；目标缺失 → `target_key_missing`；sha 不一致 →
  `target_value_mismatch`（消息明确提示“刚经批量写更新，目标仍是旧值，请重新复制”）；
  读抛 `StoreUnavailable` → `target_confirmation_unavailable`(503)。
  任一不满足都不删除、保留标记与源键、写 blocked 审计。
- 确认一致并删除源键后清除标记，成功结果带 `batch_write_confirmed=true`，
  事件明细含 `batch_write_confirmed` 与 `batch_id`。
- 整槽删源把三类守卫码统一收敛为 `BlockedKey(reason, message, batch_modified, detail)`，
  单个键被拦不影响同槽其他键；这保持了一期“整槽不中断”的语义，也让
  `/api/slots/{slot}/delete-source` 与单键端点遵守同一规则。
- 一期的可选 `require_value_match` 行为与“无标记键默认只校验目标存在”的旧语义
  完全保留（`tests/test_flow.py::test_value_mismatch_guard_opt_in` 仍通过）。

### 2.5 /docs 与演示面

- OpenAPI 路径从 16 个增至 **18 个**；新增标签 `05-批量写键`，两个新端点都带
  中文 summary/description（含三种拒绝码与路由规则），请求体 schema 在 Swagger 可直接填写试跑。
- 首页 `/` 在一期清点面板之外新增两块批量写内容：一块独立的“批量写键 curl 主线”
  `<pre>`（B0–B5，每条命令自带所需复位，覆盖整批写源、跨槽、分属跨节点拒绝、
  复制后改值删源守卫、切槽后写目标，示例值均为可直接复制的合法 JSON 字符串）；
  一块“批量写键演示（订单 batch-001 / 槽 4877）”交互区，三个按钮
  ① 一键整批写 4 键并展示响应 JSON；② 自动制造“meta 归目标、items 留源”的分属现场后
  发起跨节点批次，展示 409 原因；③ 自动走完“复制→批量改值→删源被拦→重新复制→删源成功”，
  把每步状态汇总到 `<pre id="batchOut">`。内联脚本经 `node --check` 通过。
- `scripts/smoke.py` 从 27 项断言扩展到 **52 项**，新增五个批量小节（整批写源、跨槽拒绝、
  分属跨节点拒绝、复制后改值删源守卫全链路、切槽后写目标）；`tests/test_smoke_script.py`
  增加对新关键中文检查行的断言（仍以子进程打真实 uvicorn）。

### 2.6 改动文件清单

| 文件 | 改动 |
|---|---|
| `app/models.py` | 新增 `BatchWriteItem/BatchWriteRequest/BatchWriteAnyRequest/BatchWriteItemResult/BatchWriteResult`；`KeyOperationResult` 增 `batch_write_confirmed`；`BlockedKey` 增 `batch_modified/detail` |
| `app/storage.py` | `NodeStore.put_keys_batch`（单事务批量 upsert + 回滚 + 一次性提交故障开关）；`get_key` 支持 `check_fault`；`ControlStore` 新增 `batch_key_marks` 表与 upsert/get/list/delete 方法，`reset()` 清标记 |
| `app/services.py` | 新增 `Drill.batch_write_keys`（槽校验/三态路由/跨节点拒绝/原子提交/标记/审计/响应）；重写 `delete_source_key` 批量强制确认；`delete_source_slot` 收敛三类 blocked；新增 `DELETE_GUARD_CODES` |
| `app/main.py` | 新增两个路由与 `05-批量写键` 标签、更新服务说明；槽详情返回 `batch_marks`；首页增加批量演示区块与 JS；curl 指南增加 6.5–6.7 步 |
| `tests/test_batch_write.py` | **新增** 15 个用例（13 个测试函数，含 3 参数化校验、多形态请求兼容；其中 1 个真实 uvicorn 并发交错） |
| `tests/test_flow.py` | OpenAPI 路径断言加入两个新端点 |
| `tests/test_smoke_script.py` | 增加 7 条批量场景输出断言 |
| `scripts/smoke.py` | 新增 25 项批量写端到端断言（共 52 项） |
| `README.md` / `DELIVERY.md` | 新 API 说明、curl 主线、测试计数与本报告 |
| `docker-compose.yml` / `Dockerfile` / `requirements*.txt` | 无需改动：镜像构建拷贝整个 `app/`、`scripts/`，依赖未变 |

---

## 3. 如何复现

```bash
# 方式 A：Docker Compose（交付目标方式；本沙箱无 Docker 守护进程，见第 5 节）
docker compose up --build
# 浏览器打开 http://localhost:8000/docs -> “05-批量写键”
# 首页 http://localhost:8000/ 有三个批量演示按钮
bash scripts/smoke.sh          # 可选：容器外对 http://localhost:8000 跑 52 项断言
# 容器内也可： docker compose exec slot-migration-drill python scripts/smoke.py

# 方式 B：本地 venv（本次实测方式，Python 3.11.2；容器目标 3.12-slim）
python3 -m venv /tmp/drill-venv
/tmp/drill-venv/bin/python /tmp/pip-bootstrap/get-pip.py   # 本机 ensurepip 缺失，需引导 pip
/tmp/drill-venv/bin/python -m pip install -r requirements-dev.txt
DRILL_DATA_DIR=/tmp/drill-batch-demo \
  /tmp/drill-venv/bin/python -m uvicorn app.main:app --host 127.0.0.1 --port 8000

# 另开终端
BASE_URL=http://127.0.0.1:8000 bash scripts/smoke.sh      # 52/52 PASS
/tmp/drill-venv/bin/python -m pytest tests/ -v             # 42 passed
/tmp/drill-venv/bin/ruff check app tests scripts/smoke.py # All checks passed
```

---

## 4. 实测结果（均为本机真实执行）

### 4.1 自动化测试：42/42 通过，连续多轮稳定

命令：`DRILL_DATA_DIR=/tmp/drill-pytest-final4 /tmp/drill-venv/bin/python -m pytest tests/ -q`
（工作目录 `/workspace`；最终代码上共跑 4 轮全量，均全绿，耗时 14.5–15.7s）

```
tests/test_batch_write.py ...............                               15 passed   # 新增
tests/test_flow.py ...........                                           11 passed   # 含更新后的 OpenAPI 断言
tests/test_inventory.py ......                                            6 passed
tests/test_interleaving.py ..                                             2 passed
tests/test_redis_slots.py .......                                        7 passed
tests/test_smoke_script.py .                                              1 passed   # 子进程跑扩展后的 smoke.py
======================= 42 passed, 3 warnings in 14.96s =======================
```

3 个 warning 仍是 starlette anyio 与 websockets legacy 的弃用提示，与本功能无关。

新增 15 个批量写用例（`tests/test_batch_write.py`，含 3 个参数化校验、1 个真实 uvicorn
并发交错、1 个多形态请求兼容）与点名场景的对应：

- `test_batch_cross_node_when_same_slot_keys_split_across_nodes` —— **自测场景一“同槽键分属两端”**：
  造出现场（meta 复制后删源→只在 node-b；items 只复制→源端仍留），
  批量 `[meta, items]` 得 `409 batch_cross_node`，`nodes_required=[node-a,node-b]`，
  逐键路由正确，且两端四个落点的值全部保持原样、无标记、有 `rejected_cross_node` 审计。
- `test_batch_modified_key_delete_waits_for_target_latest_then_succeeds` —— **自测场景二
  “复制后改值再删源”**：复制 payment 种子旧值 → 批量写新值（200/node-a/登记标记）→
  不带 `require_value_match` 删源仍被 `409 target_value_mismatch` 拦截（`batch_modified=true`，
  源新值/目标旧值 sha 不同，源键保留）→ 整槽删源时该键进 `blocked` 且带 batch 明细 →
  重新复制得 `updated` → 删源 `200 deleted, batch_write_confirmed=true`，标记清除，键入 target_only。
- `test_batch_modified_key_target_unverifiable_kept_with_reason`：注入 node-b 槽 4877 读故障后，
  单键删源 `503 target_confirmation_unavailable`、整槽 blocked 同码，键保留；解障重复制后删除成功。
- `test_batch_cross_slot_rejected_and_all_values_unchanged`（含路径槽错误与顶层多槽入口）、
  `test_batch_request_validation_422[3 参数化]`、
  `test_batch_write_before_migration_commits_atomically_to_source`（版本只 +1、4 标记同 batch_id）、
  `test_batch_write_same_value_reports_unchanged`、
  `test_top_level_batch_write_derives_slot_and_routes_target_after_cutover`、
  `test_batch_during_migration_all_keys_still_on_source_routes_source`、
  `test_commit_failure_rolls_back_whole_batch` +
  `test_service_layer_commit_failure_raises_drill_error`（注入提交失败，两键旧值不变、开关一次性消费、随后可正常写）、
  `test_batch_write_interleaved_with_replication_converges`（真实 uvicorn + 4 读者线程 +
  批量写线程 1.2s 交错：快照全部自洽、无 5xx、批量成功 >10 次；停写后整槽复制+整槽删源
  经强制确认全部成功，槽 4877 收敛为 4 键 target_only）。

### 4.2 端到端冒烟：扩展后的 `scripts/smoke.sh` 对真实 uvicorn 52/52 PASS

以与容器 CMD 同构的命令启动 `uvicorn app.main:app --host 127.0.0.1 --port 8000`
（`DRILL_DATA_DIR=/tmp/drill-batch-demo`，模块级 app + lifespan 自动播种），执行 `bash scripts/smoke.sh`：

```
[smoke] service is up after 1 tries
== 冒烟演练目标: http://127.0.0.1:8000 ==
  ... （一期 27 项全部保持 PASS）...
-- 批量写 ①：迁槽前整批写 4 键 -> 200 且写入节点 node-a，整批一次生效 --
  PASS  批量写整批生效 -> 200，item_count=4，node=node-a，nodes=['node-a']
  PASS  批量写返回 batch_id 与 cluster_version
  PASS  源库存 order:{batch-001}:meta 已是批量新值
  ...（items/payment/shipping 各 1 项）
  PASS  迁槽前目标端仍无这 4 键
-- 批量写 ②：键跨槽 -> 422 batch_slot_mismatch，整批保持原样 --
  PASS  跨槽批量 -> 422 batch_slot_mismatch 且列出越槽键
  PASS  跨槽被拒后 4877 键值仍是上一批已提交值（整批原样）
-- 批量写 ③：同槽键分属两端 -> 409 batch_cross_node 整批拒绝 --
  PASS  分属演练准备：复制 meta -> 200 / 删 meta 源 -> 200 / 复制 items 不删源 -> 200
  PASS  同槽键分属两端的批量 -> 409 batch_cross_node，nodes_required 含两端
  PASS  跨节点被拒后两端键值均保持原样
-- 批量写 ④：复制后改值再删源 -> 强制确认目标最新值 --
  PASS  payment 先复制种子旧值 -> 200
  PASS  复制后批量改 payment -> 200 写源 node-a
  PASS  改值后目标仍是旧值：单键删源 -> 409 target_value_mismatch（batch_modified=true）
  PASS  守卫拦截后源键保留且为批量新值
  PASS  整槽删源同样拦截批量改值键（blocked 含 payment，batch_modified=true）
  PASS  重新复制最新值 -> 200 updated
  PASS  目标确认最新值后删源 -> 200 deleted 且 batch_write_confirmed=true
  PASS  删源后源端无 payment、目标端为批量新值
-- 批量写 ⑤：切槽后整批写 -> 路由目标 node-b --
  PASS  前置：槽 4877 整槽迁完
  PASS  切槽后批量写 -> 200 且写入节点 node-b
  PASS  切槽后批量值落在目标端、源端该槽为空
  ... （一期待查 8 项 + 故障审计 1 项保持 PASS）...
== 全部 52 项检查通过：http://127.0.0.1:8000 ==
```

`tests/test_smoke_script.py` 以子进程把同一脚本打到 pytest 自建的真实 uvicorn，
并断言上述新关键行存在，该用例在全量套件中通过。

### 4.3 手工 curl 真实响应（节选，完整转录由 `/tmp/drill-check-scripts/capture_demo.py` 抓取）

```jsonc
// POST /api/slots/4877/batch-write（4 键新值）-> 200
{"slot":4877,"batch_id":"batch-593ebfe4c16a4bdf","item_count":4,"node":"node-a",
 "nodes":["node-a"],"phase":"source_owned",
 "routing":"pre_migration: 台账 state=source_owned（迁槽前），整批路由源端 node-a",
 "cluster_version":1,
 "items":[("meta","updated","node-a"),("items","updated","node-a"),
          ("payment","updated","node-a"),("shipping","updated","node-a")]}

// 键跨槽 -> HTTP 422
{"error":"batch_slot_mismatch",
 "message":"批量写的键必须全部属于路径槽 4877；发现 1 个键哈希到其他槽（键跨槽）。...",
 "slot":4877,
 "mismatches":[{"key":"cart:user:1001","key_slot":3725}]}

// 同槽键分属两端 -> HTTP 409
{"error":"batch_cross_node",
 "message":"本批 2 个同槽键在当前迁移阶段需要写入不同节点 ['node-a', 'node-b']（同槽键分属两端）。...",
 "nodes_required":["node-a","node-b"],"registry_state":"migrating","phase":"migrating",
 "routing":[
   {"key":"order:{batch-001}:meta","route_node":"node-b","source_present":false,"target_present":true,...},
   {"key":"order:{batch-001}:items","route_node":"node-a","source_present":true,"target_present":true,...}]}

// 复制后批量改 payment，直接删源 -> HTTP 409
{"error":"target_value_mismatch","batch_modified":true,
 "source_sha256":"7b4fbf60...dffb3","target_sha256":"2aa02908...0c25",
 "message":"...该键刚经批量写更新，目标端仍是旧值（sha256 不一致）；请重新复制..."}
// 整槽删源响应中该键：BlockedKey(reason=target_value_mismatch, batch_modified=true, detail.batch_id=batch-e1211669b303423b)
// 重新复制（outcome=updated）后删源 -> 200
{"outcome":"deleted","source_present":false,"target_present":true,"value_match":true,
 "batch_write_confirmed":true,"cluster_version":4}
```

页面与文档核对：`GET /docs` → 200 且含 swagger UI；`GET /openapi.json` → 200、
**18 个路径**，含 `/api/slots/{slot}/batch-write` 与 `/api/batch-write`；
`GET /` → 200（约 20.1 KB），含独立的“批量写键 curl 主线”代码块（B0–B5，自带复位、命令可直接复制）
与“批量写键演示”三个一键按钮/响应面板；内联脚本抽取后 `node --check` 通过。

### 4.4 静态与配置核对

- `ruff check app tests scripts/smoke.py` → **All checks passed!**（项目未启用 `ruff format`
  格式化门禁；基线文件同样不满足 `ruff format --check`，故未做全量重排以避免无关 diff）。
- `python -m py_compile app/*.py scripts/smoke.py` 全部通过。
- `docker-compose.yml` 经 PyYAML 解析：服务 `['slot-migration-drill']`、端口 `8000:8000`、
  卷 `drill-data:/app/data`、build context `.`/`Dockerfile`；`bash -n scripts/smoke.sh` 通过。
- 依赖在全新 venv 中按 `requirements-dev.txt` 安装成功（fastapi 0.115.6、uvicorn 0.34.0、
  pydantic 2.10.4、pytest 8.3.4、httpx 0.28.1），与 `requirements.txt` 锁定一致。
- 验证用 uvicorn（127.0.0.1:8000，数据目录 `/tmp/drill-batch-demo`）在核对完成后停止，
  端口释放；测试数据均在 `/tmp` 与 pytest `tmp_path`，`/workspace` 下无 `data/` 或
  `*.sqlite3` 产物（`.gitignore` 已忽略）。

---

## 5. 环境限制与未完成项（如实说明）

1. **本沙箱仍无 Docker**：`docker`/`docker-compose`/`podman`/`nerdctl`/`dockerd` 均不存在
   （仅有基础镜像遗留的 `/usr/local/bin/docker-entrypoint.sh`），无 `/var/run/docker.sock`，
   当前用户 uid 1001 且无 `sudo`/`apt` 权限，因此 **`docker compose up --build` 与镜像构建
   未在本环境实际执行**。已做的等效验证：compose YAML 结构校验、Dockerfile 逐行审查
   （新代码位于 `app/`、`scripts/`，本就被 `COPY` 进镜像，无需改 Dockerfile/compose）、
   干净 venv 装齐锁定依赖、用与容器完全相同的
   `uvicorn app.main:app --host 0.0.0.0 --port 8000` 加 `DRILL_DATA_DIR` 启动真实进程，
   跑通 52 项冒烟与全部 42 个测试。在有 Docker 的交付环境执行
   `docker compose up --build` 即可复现；若构建期拉基础镜像/PyPI 受限需配置镜像源。
2. **这是流程演练模拟器，不是真 Redis Cluster**：批量写的“节点”是同一 FastAPI 进程内的
   两个 SQLite 库；槽号用真实 Redis CRC16/hash-tag 计算，但批次原子性是 SQLite 单事务 +
   进程内锁，而非 Redis 的跨键 `MULTI/EXEC` 或集群跨槽事务。任务明确以双 SQLite 库存为模型。
3. **跨节点批次按设计拒绝而非两阶段提交**：两个独立 SQLite 库之间没有分布式事务，
   任务规则也明确“需要写到不同节点则整批保持原样并返回原因”；调用方需按响应中的
   `routing` 拆批或等待切槽。若未来要支持“跨节点大批次”，需要引入两阶段提交/幂等重放
   与跨进程协调，当前单 worker 部署下不需要。
4. **进程内锁作用域为单实例**：Docker CMD 固定单 uvicorn worker；多 worker/多副本部署时
   `Drill.lock` 不跨进程（SQLite WAL+busy_timeout 仍保证存储不损坏，但线性化快照与
   “整批+删源确认”的串行点需改为单写者或外部锁）。演练 Compose 为单实例，符合场景。
5. **提交失败演练是内置开关**（`NodeStore.fail_next_batch_commit`，一次性）而非真实磁盘故障；
   代码对真实 `sqlite3.Error` 同样回滚并转 `batch_commit_failed`，但未做磁盘满/IO 故障实验。
6. **无鉴权**：批量写与其余演练 API 一样无认证，仅限内网演练；Swagger 静态资源默认走 CDN，
   完全离线浏览器可能看不到渲染后的 Swagger UI（`/openapi.json` 与首页面板不依赖 CDN）。
7. **未创建 git commit**：工作区所有改动仍在 `/workspace` 工作树（本环境 git 索引保留了
   归档时的“暂存删除”状态，文件内容与 HEAD 基线一致加上本次修改）；按约定未主动提交，
   需要时可再整理为一个提交（提交信息会按要求附带 Co-Authored-By 行）。
8. 可选增强（未做）：为批量写增加 Prometheus 指标/批次大小上限的配置化、
   `/api/slots/{slot}/batch-marks` 独立查询端点（目前标记已在槽详情 `batch_marks` 返回、
   审计可查）、把 `scripts/batch_demo.py` 独立成与 smoke 并列的演示脚本
   （其场景已由 smoke 第 3–5 节与 pytest 覆盖）。

---

## 6. 交付前核对清单

- [x] 新端点在 `/openapi.json`（18 paths）与 `/docs` 的 `05-批量写键` 分组可见，schema 含中文说明。
- [x] 点名两场景均有自动化测试 + 冒烟断言 + 真实 curl 转录三重证据：
      同槽键分属两端 → `409 batch_cross_node` 整批不变；
      复制后改值再删源 → 先 `409 target_value_mismatch(batch_modified=true)` 保留键，
      重新复制后 `200 deleted(batch_write_confirmed=true)`。
- [x] 三条整批拒绝路径（跨槽 422 / 跨节点 409 / 提交失败 500）均有测试证明零写入或回滚。
- [x] 单键与整槽删源都执行批量写最新值确认；目标不可核实（故障注入）时键保留且原因可读。
- [x] 批量写与迁槽/清点交错：新增真实 uvicorn 并发测试通过；一期两个交错压测与线性化
      快照测试不回归；全量 42 passed 多轮稳定。
- [x] `ruff check` 全绿；Python 编译与首页 JS `node --check` 通过；compose/shell/YAML 校验通过。
- [x] 未改依赖与 Compose/Dockerfile；无运行时数据落入 `/workspace`；验证服务器已停止、端口释放。
- [x] README 与本报告已更新实现内容、实测结果与未完成项；Docker 未实跑一事如实说明。
