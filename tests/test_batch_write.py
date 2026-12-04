"""批量写键 API 的语义测试。

覆盖任务点名的两类自测场景：
1. 同槽键分属两端（迁移中路由分裂）→ 跨节点批次 409 整批拒绝、键值原样；
2. 复制后改值再删源 → 批量写改过的源键强制确认目标最新值，拦截后重新复制才可删。

另含：迁槽前写源/切槽后写目标的路由、跨槽拒绝、重复/空批校验、
提交失败事务回滚、目标不可核实保留键、与并发清点/迁移交错的收敛性。
"""
from __future__ import annotations

import json
import threading
import time

import httpx
import pytest
from fastapi.testclient import TestClient

from app.models import BatchWriteItem
from app.services import Drill, DrillError
from app.storage import sha256_text

SLOT = 4877
ORDER_KEYS = [
    "order:{batch-001}:meta",
    "order:{batch-001}:items",
    "order:{batch-001}:payment",
    "order:{batch-001}:shipping",
]
OTHER_SLOT_KEY = "cart:user:1001"  # CRC16 -> 槽 3725，不属于 4877


def _batch(client: TestClient, keys_values: list[tuple[str, str]], slot: int = SLOT, path_slot: int | None = None):
    target_slot = slot if path_slot is None else path_slot
    return client.post(
        f"/api/slots/{target_slot}/batch-write",
        json={"items": [{"key": k, "value": v} for k, v in keys_values]},
    )


def _seed_value(drill: Drill, key: str, node: str = "node-a") -> str:
    store = drill.node_a if node == "node-a" else drill.node_b
    row = store.get_key(key)
    assert row is not None
    return row.value


# ------------------------------------------------------------- happy routing
def test_batch_write_before_migration_commits_atomically_to_source(
    client: TestClient, drill: Drill
) -> None:
    client.post("/api/drill/reset", json={})
    new_values = [json.dumps({"seq": i + 1, "batch": "batch-001"}) for i in range(4)]

    r = _batch(client, list(zip(ORDER_KEYS, new_values)))
    assert r.status_code == 200, r.text
    body = r.json()

    assert body["slot"] == SLOT
    assert body["item_count"] == 4
    assert body["node"] == "node-a"          # 迁槽前：写源端
    assert body["nodes"] == ["node-a"]
    assert body["phase"] == "source_owned"
    assert "source" in body["routing"]
    assert body["batch_id"].startswith("batch-")
    assert body["cluster_version"] == 1      # 整批只递增一次版本
    assert len(body["items"]) == 4
    assert {it["key"] for it in body["items"]} == set(ORDER_KEYS)
    assert all(it["node"] == "node-a" for it in body["items"])
    assert {it["outcome"] for it in body["items"]} == {"updated"}

    # 源库 4 键全部是新值；目标库仍为空（迁槽前）
    for key, value in zip(ORDER_KEYS, new_values):
        assert drill.node_a.get_key(key).value == value
        assert drill.node_b.get_key(key) is None

    # 4 个源键都登记了批量写待确认标记，且指向同一 batch_id
    marks = drill.control.list_batch_marks(SLOT)
    assert {m["key"] for m in marks} == set(ORDER_KEYS)
    assert len({m["batch_id"] for m in marks}) == 1
    assert marks[0]["batch_id"] == body["batch_id"]

    # 审计有一条 committed 批次事件
    events = client.get(f"/api/audit/events?slot={SLOT}&limit=20").json()["events"]
    batch_events = [e for e in events if e["action"] == "batch_write"]
    assert batch_events and batch_events[0]["result"] == "committed"
    assert batch_events[0]["detail"]["node"] == "node-a"


def test_batch_write_same_value_reports_unchanged(client: TestClient, drill: Drill) -> None:
    client.post("/api/drill/reset", json={})
    seed_pairs = [
        (key, _seed_value(drill, key)) for key in ORDER_KEYS[:2]
    ]
    r = _batch(client, seed_pairs)
    assert r.status_code == 200, r.text
    assert all(it["outcome"] == "unchanged" for it in r.json()["items"])
    assert drill.node_a.get_key(ORDER_KEYS[0]).value == seed_pairs[0][1]


def test_top_level_batch_write_derives_slot_and_routes_target_after_cutover(
    client: TestClient, drill: Drill
) -> None:
    client.post("/api/drill/reset", json={})
    # 先把槽 4877 完整迁到目标
    assert client.post(f"/api/slots/{SLOT}/replicate").status_code == 200
    rd = client.post(f"/api/slots/{SLOT}/delete-source")
    assert rd.status_code == 200 and rd.json()["blocked"] == []

    r = client.post(
        "/api/batch-write",
        json={"items": [
            {"key": ORDER_KEYS[0], "value": '{"after":"cutover-meta"}'},
            {"key": ORDER_KEYS[1], "value": '{"after":"cutover-items"}'},
        ]},
    )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["slot"] == SLOT and body["node"] == "node-b"   # 切槽后：写目标端
    assert body["phase"] == "target_owned"
    assert drill.node_a.count_slot(SLOT) == 0
    assert drill.node_b.get_key(ORDER_KEYS[0]).value == '{"after":"cutover-meta"}'
    # 写目标端不产生“源键待确认”标记
    assert drill.control.list_batch_marks(SLOT) == []

    # 显式 slot 与推导槽不一致 -> 422
    r2 = client.post(
        "/api/batch-write",
        json={"slot": 123, "items": [{"key": ORDER_KEYS[2], "value": "x"}]},
    )
    assert r2.status_code == 422 and r2.json()["error"] == "batch_slot_mismatch"


# ------------------------------------------------------------- rejection rules
def test_batch_cross_slot_rejected_and_all_values_unchanged(
    client: TestClient, drill: Drill
) -> None:
    client.post("/api/drill/reset", json={})
    meta_old = _seed_value(drill, ORDER_KEYS[0])
    cart_old = _seed_value(drill, OTHER_SLOT_KEY)

    r = _batch(client, [
        (ORDER_KEYS[0], '{"cross":"should-not-land"}'),
        (OTHER_SLOT_KEY, '{"cross":"cart"}'),
    ])
    assert r.status_code == 422
    body = r.json()
    assert body["error"] == "batch_slot_mismatch"
    mismatches = body["mismatches"]
    assert any(m["key"] == OTHER_SLOT_KEY and m["key_slot"] == 3725 for m in mismatches)

    # 整批保持原样：两个键的旧值都没变，也没有批量标记
    assert drill.node_a.get_key(ORDER_KEYS[0]).value == meta_old
    assert drill.node_a.get_key(OTHER_SLOT_KEY).value == cart_old
    assert drill.control.get_batch_mark(ORDER_KEYS[0]) is None
    assert drill.control.get_batch_mark(OTHER_SLOT_KEY) is None

    # 路径槽本身错误（4877 的键发到槽 123）
    r2 = _batch(client, [(ORDER_KEYS[0], "x")], slot=SLOT, path_slot=123)
    assert r2.status_code == 422 and r2.json()["error"] == "batch_slot_mismatch"

    # 顶层入口里键跨多个槽 -> 422 batch_keys_cross_slot
    r3 = client.post("/api/batch-write", json={"items": [
        {"key": ORDER_KEYS[0], "value": "x"},
        {"key": OTHER_SLOT_KEY, "value": "y"},
    ]})
    assert r3.status_code == 422 and r3.json()["error"] == "batch_keys_cross_slot"
    assert drill.node_a.get_key(ORDER_KEYS[0]).value == meta_old


def test_batch_request_accepts_common_alternative_shapes(client: TestClient, drill: Drill) -> None:
    """规范契约是 {"items":[{key,value}]}；同时兼容 MSET 式映射与常见别名/数组条目。"""
    client.post("/api/drill/reset", json={})

    # items 直接是 {key: value} 映射
    r = client.post(
        f"/api/slots/{SLOT}/batch-write",
        json={"items": {ORDER_KEYS[0]: '{"a":1}'}},
    )
    assert r.status_code == 200, r.text
    assert drill.node_a.get_key(ORDER_KEYS[0]).value == '{"a":1}'

    # entries 别名 + {k,v} 与 [key,value] 两种条目形态
    r2 = client.post(
        f"/api/slots/{SLOT}/batch-write",
        json={"entries": [
            {"k": ORDER_KEYS[1], "v": '{"b":2}'},
            [ORDER_KEYS[2], '{"c":3}'],
        ]},
    )
    assert r2.status_code == 200, r2.text
    assert drill.node_a.get_key(ORDER_KEYS[1]).value == '{"b":2}'
    assert drill.node_a.get_key(ORDER_KEYS[2]).value == '{"c":3}'

    # 路径别名 batch-write-keys + pairs 别名
    r3 = client.post(
        f"/api/slots/{SLOT}/batch-write-keys",
        json={"pairs": [{"key": ORDER_KEYS[3], "value": '{"d":4}'}]},
    )
    assert r3.status_code == 200, r3.text
    assert r3.json()["node"] == "node-a"
    assert drill.node_a.get_key(ORDER_KEYS[3]).value == '{"d":4}'

    # 顶层入口 + 非字符串 value 自动 JSON 序列化
    r4 = client.post(
        "/api/batch-write",
        json={"items": [{"key": ORDER_KEYS[0], "value": {"nested": True}}]},
    )
    assert r4.status_code == 200, r4.text
    assert json.loads(drill.node_a.get_key(ORDER_KEYS[0]).value) == {"nested": True}


@pytest.mark.parametrize(
    "payload",
    [
        {"items": []},
        {"items": [{"key": ORDER_KEYS[0], "value": "a"},
                   {"key": ORDER_KEYS[0], "value": "b"}]},
        {"items": [{"key": "", "value": "a"}]},
    ],
)
def test_batch_request_validation_422(client: TestClient, payload: dict) -> None:
    r = client.post(f"/api/slots/{SLOT}/batch-write", json=payload)
    assert r.status_code == 422


def test_batch_cross_node_when_same_slot_keys_split_across_nodes(
    client: TestClient, drill: Drill
) -> None:
    """点名场景一：同槽键分属两端 -> 一批需要写两个节点 -> 409 整批拒绝。"""
    client.post("/api/drill/reset", json={})
    # meta：复制后删源 -> 只在目标 node-b
    assert client.post("/api/migration/replicate", json={"key": ORDER_KEYS[0]}).status_code == 200
    assert client.post("/api/migration/delete-source", json={"key": ORDER_KEYS[0]}).status_code == 200
    # items：只复制不删 -> 两边都有，源端仍存留
    assert client.post("/api/migration/replicate", json={"key": ORDER_KEYS[1]}).status_code == 200

    meta_target_old = drill.node_b.get_key(ORDER_KEYS[0]).value
    items_source_old = drill.node_a.get_key(ORDER_KEYS[1]).value
    items_target_old = drill.node_b.get_key(ORDER_KEYS[1]).value

    r = _batch(client, [
        (ORDER_KEYS[0], '{"batch":"to-target"}'),
        (ORDER_KEYS[1], '{"batch":"to-source"}'),
    ])
    assert r.status_code == 409, r.text
    body = r.json()
    assert body["error"] == "batch_cross_node"
    assert body["nodes_required"] == ["node-a", "node-b"]
    routing = {d["key"]: d for d in body["routing"]}
    assert routing[ORDER_KEYS[0]]["route_node"] == "node-b"
    assert routing[ORDER_KEYS[0]]["source_present"] is False
    assert routing[ORDER_KEYS[1]]["route_node"] == "node-a"
    assert routing[ORDER_KEYS[1]]["source_present"] is True

    # 整批原样：四个落点值全部未变
    assert drill.node_b.get_key(ORDER_KEYS[0]).value == meta_target_old
    assert drill.node_a.get_key(ORDER_KEYS[1]).value == items_source_old
    assert drill.node_b.get_key(ORDER_KEYS[1]).value == items_target_old
    assert drill.node_a.get_key(ORDER_KEYS[0]) is None
    assert drill.control.get_batch_mark(ORDER_KEYS[1]) is None

    events = client.get(f"/api/audit/events?slot={SLOT}&limit=20").json()["events"]
    assert any(e["action"] == "batch_write" and e["result"] == "rejected_cross_node" for e in events)


def test_batch_during_migration_all_keys_still_on_source_routes_source(
    client: TestClient, drill: Drill
) -> None:
    """迁移中但整组键源端都还留着（整槽已复制未删源）-> 整批仍写源端。"""
    client.post("/api/drill/reset", json={})
    assert client.post(f"/api/slots/{SLOT}/replicate").status_code == 200

    r = _batch(client, [(k, f'{{"seq":"new-{i}"}}') for i, k in enumerate(ORDER_KEYS)])
    assert r.status_code == 200, r.text
    assert r.json()["node"] == "node-a"
    assert "migrating" in r.json()["routing"]

    # 源端是最新值；目标端仍是复制时的旧值（等待删源守卫发现滞后）
    for i, key in enumerate(ORDER_KEYS):
        assert drill.node_a.get_key(key).value == f'{{"seq":"new-{i}"}}'
        assert drill.node_b.get_key(key).value != f'{{"seq":"new-{i}"}}'


# ------------------------------------------- batch-modified delete guard (scenario 2)
def test_batch_modified_key_delete_waits_for_target_latest_then_succeeds(
    client: TestClient, drill: Drill
) -> None:
    """点名场景二：复制后用批量写改值，删源必须等目标确认最新值。"""
    client.post("/api/drill/reset", json={})
    key = ORDER_KEYS[2]  # payment
    seed_value = _seed_value(drill, key)

    # 1) 先复制种子旧值到目标
    assert client.post("/api/migration/replicate", json={"key": key}).status_code == 200
    assert drill.node_b.get_key(key).value == seed_value

    # 2) 批量写把源键改成新值（迁移中、源端仍在 -> 写 node-a 并登记标记）
    new_value = '{"payment":"batch-updated","seq":42}'
    rw = _batch(client, [(key, new_value)])
    assert rw.status_code == 200 and rw.json()["node"] == "node-a"
    mark = drill.control.get_batch_mark(key)
    assert mark is not None and mark["value_sha256"] == sha256_text(new_value)

    # 3) 单键删源（即使不带 require_value_match）也必须被强制守卫拦截
    rd = client.post("/api/migration/delete-source", json={"key": key})
    assert rd.status_code == 409
    err = rd.json()
    assert err["error"] == "target_value_mismatch"
    assert err["batch_modified"] is True
    assert err["source_sha256"] != err["target_sha256"]
    # 源键保留、值仍是批量写的新值；目标仍是旧值
    assert drill.node_a.get_key(key).value == new_value
    assert drill.node_b.get_key(key).value == seed_value
    assert drill.control.get_batch_mark(key) is not None  # 标记保留以便重试

    # 4) 整槽删源：该键进 blocked（reason=target_value_mismatch, batch_modified=true），
    #    其余 3 个从未复制的键进 blocked(target_key_missing)，没有键被误删
    rs = client.post(f"/api/slots/{SLOT}/delete-source")
    assert rs.status_code == 200
    bulk = rs.json()
    blocked_by_key = {b["key"]: b for b in bulk["blocked"]}
    assert key in blocked_by_key
    assert blocked_by_key[key]["reason"] == "target_value_mismatch"
    assert blocked_by_key[key]["batch_modified"] is True
    assert blocked_by_key[key]["detail"]["batch_id"] == mark["batch_id"]
    assert len(bulk["succeeded"]) == 0
    assert drill.node_a.get_key(key) is not None

    # 5) 重新复制把最新值推到目标（outcome=updated），再删源 -> 成功并清除标记
    rr = client.post("/api/migration/replicate", json={"key": key})
    assert rr.status_code == 200 and rr.json()["outcome"] == "updated"
    assert drill.node_b.get_key(key).value == new_value

    rd2 = client.post("/api/migration/delete-source", json={"key": key})
    assert rd2.status_code == 200, rd2.text
    out = rd2.json()
    assert out["outcome"] == "deleted"
    assert out["batch_write_confirmed"] is True
    assert out["value_match"] is True
    assert drill.node_a.get_key(key) is None
    assert drill.node_b.get_key(key).value == new_value
    assert drill.control.get_batch_mark(key) is None

    inv = client.get(f"/api/inventory/slots/{SLOT}").json()["slots"][0]
    assert key in [k["key"] for k in inv["target_only"]]


def test_batch_modified_key_target_unverifiable_kept_with_reason(
    client: TestClient, drill: Drill
) -> None:
    """目标端读故障导致“确认不了最新值”：单键 503、整槽 blocked，源键保留。"""
    client.post("/api/drill/reset", json={})
    key = ORDER_KEYS[3]  # shipping
    assert client.post("/api/migration/replicate", json={"key": key}).status_code == 200
    new_value = '{"shipping":"batch-new"}'
    assert _batch(client, [(key, new_value)]).status_code == 200

    # 在目标端该槽注入读阻断
    rf = client.post("/api/drill/faults", json={
        "scope": "slot", "slot": SLOT, "node": "node-b", "mode": "block_read"})
    assert rf.status_code == 200

    rd = client.post("/api/migration/delete-source", json={"key": key})
    assert rd.status_code == 503
    err = rd.json()
    assert err["error"] == "target_confirmation_unavailable"
    assert "无法核实" in err["message"] and err["batch_modified"] is True
    assert drill.node_a.get_key(key) is not None  # 保留该键

    rs = client.post(f"/api/slots/{SLOT}/delete-source")
    assert rs.status_code == 200
    blocked = {b["key"]: b for b in rs.json()["blocked"]}
    assert key in blocked and blocked[key]["reason"] == "target_confirmation_unavailable"
    assert blocked[key]["batch_modified"] is True

    # 解除故障 -> 重新复制最新值 -> 删源成功
    assert client.delete("/api/drill/faults").status_code == 200
    assert client.post("/api/migration/replicate", json={"key": key}).status_code == 200
    rd2 = client.post("/api/migration/delete-source", json={"key": key})
    assert rd2.status_code == 200, rd2.text
    assert drill.node_a.get_key(key) is None


def test_commit_failure_rolls_back_whole_batch(client: TestClient, drill: Drill) -> None:
    """存储提交失败：事务回滚，整批键值保持原样，并返回 batch_commit_failed。"""
    client.post("/api/drill/reset", json={})
    k1, k2 = ORDER_KEYS[0], ORDER_KEYS[1]
    old1, old2 = _seed_value(drill, k1), _seed_value(drill, k2)

    drill.node_a.fail_next_batch_commit = True
    r = _batch(client, [(k1, '{"x":1}'), (k2, '{"x":2}')])
    assert r.status_code == 500
    assert r.json()["error"] == "batch_commit_failed"
    assert "回滚" in r.json()["message"]

    # 两个键都保持批次前的值；一次性故障开关已被消费
    assert drill.node_a.get_key(k1).value == old1
    assert drill.node_a.get_key(k2).value == old2
    assert drill.node_a.fail_next_batch_commit is False
    assert drill.control.get_batch_mark(k1) is None

    # 回滚后服务仍可正常写
    r2 = _batch(client, [(k1, '{"x":"after-failure"}')])
    assert r2.status_code == 200, r2.text
    assert drill.node_a.get_key(k1).value == '{"x":"after-failure"}'


def test_service_layer_commit_failure_raises_drill_error(drill: Drill) -> None:
    """直接调用服务层：提交失败抛 DrillError(500)，且不产生部分标记。"""
    drill.seed_if_empty()
    drill.node_a.fail_next_batch_commit = True
    with pytest.raises(DrillError) as exc_info:
        drill.batch_write_keys(
            [BatchWriteItem(key=ORDER_KEYS[0], value="v"), BatchWriteItem(key=ORDER_KEYS[1], value="w")],
            slot=SLOT,
        )
    assert exc_info.value.code == "batch_commit_failed"
    assert exc_info.value.status_code == 500
    assert drill.node_a.get_key(ORDER_KEYS[0]).value != "v"


# ------------------------------------------------------------- concurrency
def _assert_coherent(body: dict) -> None:
    for slot in body.get("slots", []):
        if slot["status"] == "pending_check":
            assert slot["source_only"] is None and slot["both"] is None and slot["target_only"] is None
            continue
        so = [k["key"] for k in slot["source_only"]]
        bo = [k["key"] for k in slot["both"]]
        to = [k["key"] for k in slot["target_only"]]
        assert not (set(so) & set(bo)) and not (set(so) & set(to)) and not (set(bo) & set(to))
        c = slot["counts"]
        assert c["source_total"] == len(so) + len(bo)
        assert c["target_total"] == len(to) + len(bo)


def test_batch_write_interleaved_with_replication_converges(live_server: str) -> None:
    """真实 uvicorn：读者持续清点；批量写与整槽复制交错；停写后同步+删源收敛。

    交错期间批量只可能成功（4 键在收敛前都留在源端）；任何 409 cross_node
    也是合法的整批拒绝。最终槽 4877 四键全部 target_only，且强化守卫放行。
    """
    base = live_server
    stop_readers = threading.Event()
    errors: list[str] = []
    snapshots: list[dict] = []
    snap_lock = threading.Lock()
    batch_ok = {"count": 0}
    batch_lock = threading.Lock()

    def reader() -> None:
        c = httpx.Client(base_url=base, timeout=10)
        try:
            while not stop_readers.is_set():
                try:
                    r = c.get("/api/inventory")
                    if r.status_code != 200:
                        errors.append(f"reader status {r.status_code}")
                        continue
                    body = r.json()
                    _assert_coherent(body)
                    with snap_lock:
                        snapshots.append(body)
                except Exception as exc:
                    errors.append(f"reader: {type(exc).__name__}: {exc}")
                time.sleep(0.002)
        finally:
            c.close()

    readers = [threading.Thread(target=reader, daemon=True) for _ in range(4)]
    for t in readers:
        t.start()

    with httpx.Client(base_url=base, timeout=10) as mig:
        assert mig.post("/api/drill/reset", json={}).status_code == 200

        bw_stop = threading.Event()
        seq = {"n": 0}

        def batch_writer() -> None:
            c = httpx.Client(base_url=base, timeout=10)
            try:
                while not bw_stop.is_set():
                    seq["n"] += 1
                    n = seq["n"]
                    payload = {"items": [
                        {"key": k, "value": json.dumps({"seq": n, "part": i})}
                        for i, k in enumerate(ORDER_KEYS)
                    ]}
                    try:
                        r = c.post(f"/api/slots/{SLOT}/batch-write", json=payload)
                    except Exception as exc:
                        errors.append(f"batch http: {type(exc).__name__}: {exc}")
                        continue
                    if r.status_code == 200:
                        b = r.json()
                        assert b["item_count"] == 4 and b["node"] in {"node-a", "node-b"}
                        with batch_lock:
                            batch_ok["count"] += 1
                    elif r.status_code == 409 and r.json().get("error") == "batch_cross_node":
                        pass  # 交错路由分裂的合法整批拒绝
                    else:
                        errors.append(f"batch status {r.status_code}: {r.text[:200]}")
                    time.sleep(0.002)
            finally:
                c.close()

        bw = threading.Thread(target=batch_writer, daemon=True)
        bw.start()

        # 整槽复制一次，随后在“已复制未删源”窗口与批量写交错约 1.2s
        assert mig.post(f"/api/slots/{SLOT}/replicate").status_code == 200
        time.sleep(1.2)

        bw_stop.set()
        bw.join(timeout=10)
        assert not bw.is_alive()
        assert batch_ok["count"] > 10, f"批量写成功次数过少: {batch_ok['count']}"

        # 收敛：把源端最新批量值整槽复制到目标，再整槽删源（批量标记强制同值确认）
        rr = mig.post(f"/api/slots/{SLOT}/replicate")
        assert rr.status_code == 200, rr.text
        rd = mig.post(f"/api/slots/{SLOT}/delete-source")
        assert rd.status_code == 200, rd.text
        bulk = rd.json()
        assert bulk["blocked"] == [], f"收敛删源被拦截: {bulk['blocked']}"
        assert len(bulk["succeeded"]) == 4

        final = mig.get(f"/api/inventory/slots/{SLOT}").json()["slots"][0]
        assert final["phase"] == "target_owned"
        assert final["counts"]["source_total"] == 0
        assert len(final["target_only"]) == 4

    stop_readers.set()
    for t in readers:
        t.join(timeout=10)
        assert not t.is_alive()

    assert not errors, "交错过程出现错误:\n" + "\n".join(errors[:10])
    assert len(snapshots) > 20
