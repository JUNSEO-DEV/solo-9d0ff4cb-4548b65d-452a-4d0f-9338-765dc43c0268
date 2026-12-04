"""演练编排层：把两个节点的 SQLite 库存组织成迁槽流程与同点清点。

一致性模型（“三份名单须来自同一时点”）：

1. :attr:`Drill.lock` 是进程内一把可重入锁，**所有迁槽写步骤**与
   **每一次清点快照**都在同一把锁内完成 —— 清点期间不可能有任何
   复制/删源步骤插进来，三份名单对应一个线性化时点。
2. 清点读取走 :class:`~app.storage.PairSnapshot`：一条 SQLite 连接
   ATTACH 两个节点库，显式 ``BEGIN`` 后在同一读事务内读取两边同槽数据。
3. 每个快照携带台账单调版本 ``cluster_version`` 与唯一 ``snapshot_id``，
   可在测试/审计中核对时点。
4. 任一槽位的任一边库存读取被演练故障阻断或抛出 SQLite 错误时，
   该槽返回 ``status=pending_check`` 且三份名单为 ``null``（不编造），
   其余槽位照常返回。
"""
from __future__ import annotations

import json
import sqlite3
import threading
import uuid
from pathlib import Path
from typing import Any

from . import __version__
from .config import NODE_ROLES, NODE_SOURCE, NODE_TARGET
from .models import (
    BatchWriteItem,
    BatchWriteItemResult,
    BatchWriteResult,
    BlockedKey,
    Health,
    InventoryEnvelope,
    KeyItem,
    KeyOperationResult,
    NodeStatus,
    Overview,
    SlotBulkResult,
    SlotCounts,
    SlotInventory,
    SlotSummary,
)
from .redis_slots import key_slot, validate_slot
from .seed import SEED_KEYS, seed_slot_plan
from .storage import (
    ControlStore,
    NodeStore,
    PairSnapshot,
    StoreUnavailable,
    now_iso,
    sha256_text,
)


class DrillError(Exception):
    """可预期的演练业务错误，路由层转成对应 HTTP 状态。"""

    def __init__(self, code: str, message: str, status_code: int = 400, extra: dict[str, Any] | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code
        self.extra = extra or {}


# 整槽删源时可逐键收敛为 blocked 的守卫类错误（其余错误直接上抛为 5xx）。
DELETE_GUARD_CODES = {
    "target_key_missing",
    "target_value_mismatch",
    "target_confirmation_unavailable",
}


class Drill:
    """双节点迁槽演练的门面（Facade）。一个实例对应一个数据目录。"""

    def __init__(self, data_dir: str | Path):
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.node_a = NodeStore(NODE_SOURCE, self.data_dir / "node-a.sqlite3")
        self.node_b = NodeStore(NODE_TARGET, self.data_dir / "node-b.sqlite3")
        self.control = ControlStore(self.data_dir / "control.sqlite3")
        self.lock = threading.RLock()
        # 测试用：在快照构建中插入延时（秒），默认关闭。
        self.debug_snapshot_delay = 0.0

    # ------------------------------------------------------------------ lifecycle
    def close(self) -> None:
        self.node_a.close()
        self.node_b.close()
        self.control.close()

    def _store(self, node: str) -> NodeStore:
        if node == NODE_SOURCE:
            return self.node_a
        if node == NODE_TARGET:
            return self.node_b
        raise DrillError("unknown_node", f"未知节点 {node!r}，只支持 node-a / node-b", 422)

    def _seed_locked(self) -> dict[str, int]:
        for key, value in SEED_KEYS:
            slot = key_slot(key)
            self.node_a.put_key(slot, key, value, origin_node=NODE_SOURCE)
            self.control.upsert_slot(slot, state="source_owned")
        plan = seed_slot_plan()
        return {"seeded_keys": len(SEED_KEYS), "tracked_slots": len(plan)}

    def seed_if_empty(self) -> dict[str, int] | None:
        """启动时调用：两个库存都为空才灌种子（幂等）。"""
        with self.lock:
            if self.node_a.count_all() == 0 and self.node_b.count_all() == 0:
                return self._seed_locked()
            return None

    def seed(self) -> dict[str, int]:
        """幂等灌入/补齐样例键（不删除已有数据）。"""
        with self.lock:
            return self._seed_locked()

    def reset(self) -> dict[str, Any]:
        """清空两个节点库存与台账、解除故障、重新灌样例。"""
        with self.lock:
            self.node_a.reset_data()
            self.node_b.reset_data()
            self.control.reset()
            self.node_a.clear_faults()
            self.node_b.clear_faults()
            summary = self._seed_locked()
            return {"reset": True, **summary, "cluster_version": self.control.get_version()}

    # ------------------------------------------------------------------ admin data
    def add_key(self, key: str, value: str | None = None, node: str = NODE_SOURCE) -> dict[str, Any]:
        slot = key_slot(key)
        validate_slot(slot)
        if value is None:
            value = json.dumps(
                {"sample_key": key, "generated_at": now_iso()}, ensure_ascii=False, sort_keys=True
            )
        with self.lock:
            store = self._store(node)
            _inserted, changed = store.put_key(slot, key, value, origin_node=node)
            self.control.upsert_slot(slot, state=None)
            version = self.control.bump_version()
            event_id = self.control.record_event(
                action="add_key",
                result="inserted" if _inserted else ("updated" if changed else "unchanged"),
                version=version,
                slot=slot,
                key=key,
                detail={"node": node, "value_sha256": sha256_text(value)},
            )
            return {
                "event_id": event_id,
                "slot": slot,
                "key": key,
                "node": node,
                "inserted": _inserted,
                "cluster_version": version,
                "inventory_url": f"/api/inventory/slots/{slot}",
            }

    # ------------------------------------------------------------- migration steps
    def _op_result(
        self,
        slot: int,
        key: str,
        action: str,
        outcome: str,
        source_present: bool,
        target_present: bool,
        version: int,
        value_match: bool | None = None,
        batch_confirmed: bool | None = None,
    ) -> KeyOperationResult:
        return KeyOperationResult(
            slot=slot,
            key=key,
            action=action,  # type: ignore[arg-type]
            outcome=outcome,
            source_present=source_present,
            target_present=target_present,
            value_match=value_match,
            batch_write_confirmed=batch_confirmed,
            cluster_version=version,
            inventory_url=f"/api/inventory/slots/{slot}",
        )

    def replicate_key(self, key: str) -> KeyOperationResult:
        """第一步：把键从源节点复制到目标节点。**不删源**，可重复执行。"""
        slot = key_slot(key)
        with self.lock:
            src = self.node_a.get_key(key)
            if src is None:
                tgt = self.node_b.get_key(key)
                self.control.record_event(
                    action="replicate",
                    result="blocked_source_missing",
                    version=self.control.get_version(),
                    slot=slot,
                    key=key,
                    detail={"target_present": tgt is not None},
                )
                raise DrillError(
                    "source_key_missing",
                    f"源节点 node-a 中不存在键 {key!r}；若已删源迁完，请直接清点目标槽位",
                    404,
                    {"key": key, "slot": slot, "target_present": tgt is not None},
                )

            tgt = self.node_b.get_key(key)
            value_match = tgt is not None and tgt.value_sha256 == src.value_sha256
            if tgt is not None and value_match:
                outcome = "already_replicated"
                version = self.control.get_version()
            else:
                self.node_b.put_key(slot, key, src.value, origin_node=NODE_SOURCE)
                outcome = "replicated" if tgt is None else "updated"
                self.control.mark_migration_started(slot)
                version = self.control.bump_version()

            self.control.record_event(
                action="replicate",
                result=outcome,
                version=version,
                slot=slot,
                key=key,
                detail={"value_sha256": src.value_sha256, "value_match": value_match},
            )
            result = self._op_result(
                slot,
                key,
                "replicate",
                outcome,
                source_present=True,  # 复制绝不删源
                target_present=True,
                version=version,
                value_match=value_match if tgt is not None else True,
            )
            return result

    def delete_source_key(self, key: str, require_value_match: bool = False) -> KeyOperationResult:
        """第二步：删除源节点上的键。守卫：目标端必须已有该键。

        额外规则（批量写一致性）：凡被 :meth:`batch_write_keys` 改过的源键
        （台账 ``batch_key_marks`` 有标记），删源前**强制**确认目标端已持有与
        源端当前值 sha256 一致的最新值；目标不可核实/缺失/值滞后都拒绝删除，
        源键原样保留并在原因中说明。
        """
        slot = key_slot(key)
        with self.lock:
            src = self.node_a.get_key(key)
            if src is None:
                raise DrillError(
                    "source_key_missing",
                    f"源节点 node-a 中不存在键 {key!r}（可能已经删源）",
                    404,
                    {"key": key, "slot": slot},
                )

            mark = self.control.get_batch_mark(key)
            batch_modified = mark is not None

            # 目标端确认读：批量写改过的键必须能核实目标最新值，读故障同样视为“确认不了”。
            try:
                tgt = self.node_b.get_key(key, check_fault=True, slot=slot)
            except StoreUnavailable as exc:
                self.control.record_event(
                    action="delete_source",
                    result="blocked_target_unverifiable",
                    version=self.control.get_version(),
                    slot=slot,
                    key=key,
                    detail={
                        "reason": exc.reason,
                        "node": NODE_TARGET,
                        "batch_modified": batch_modified,
                        "batch_id": (mark or {}).get("batch_id"),
                    },
                )
                raise DrillError(
                    "target_confirmation_unavailable",
                    f"无法核实目标节点 node-b 上键 {key!r} 的最新值（{exc.reason}）。"
                    "按演练规则，批量写改过的源键须确认目标端已有最新值才能删源；"
                    "本次保留源键，请解除故障并重新复制最新值后再删。",
                    503,
                    {
                        "key": key,
                        "slot": slot,
                        "node": NODE_TARGET,
                        "reason": exc.reason,
                        "batch_modified": batch_modified,
                        "batch_id": (mark or {}).get("batch_id"),
                    },
                ) from exc

            if tgt is None:
                version = self.control.get_version()
                self.control.record_event(
                    action="delete_source",
                    result="blocked_target_missing",
                    version=version,
                    slot=slot,
                    key=key,
                    detail={"reason": "target has no key", "batch_modified": batch_modified,
                            "batch_id": (mark or {}).get("batch_id")},
                )
                hint = (
                    "该键被批量写改过，必须先把最新值复制到目标端"
                    if batch_modified
                    else "按演练规则“目标端有键才能删源”"
                )
                raise DrillError(
                    "target_key_missing",
                    f"目标节点 node-b 尚无键 {key!r}：{hint}，本次删源被拒绝，源键保持不变。"
                    "请先调用复制步骤（批量写后的新值需重新复制）。",
                    409,
                    {"key": key, "slot": slot, "code": "target_key_missing",
                     "batch_modified": batch_modified, "batch_id": (mark or {}).get("batch_id")},
                )

            value_match = tgt.value_sha256 == src.value_sha256
            # 批量写改过的源键：即使调用方没有显式 require_value_match，也强制最新值一致。
            strict_match = require_value_match or batch_modified
            if strict_match and not value_match:
                self.control.record_event(
                    action="delete_source",
                    result="blocked_value_mismatch",
                    version=self.control.get_version(),
                    slot=slot,
                    key=key,
                    detail={"source_sha256": src.value_sha256, "target_sha256": tgt.value_sha256,
                            "require_value_match": require_value_match,
                            "batch_modified": batch_modified,
                            "batch_id": (mark or {}).get("batch_id")},
                )
                why = (
                    "该键刚经批量写更新，目标端仍是旧值（sha256 不一致）；"
                    "请重新复制把批量写的最新值同步到目标端后再删源"
                    if batch_modified
                    else "已拒绝删源，请重新复制后再试"
                )
                raise DrillError(
                    "target_value_mismatch",
                    f"目标端虽有键 {key!r}，但 value 校验和与源端不一致；{why}。"
                    "本次删源被拒绝，源键保持不变。",
                    409,
                    {
                        "key": key,
                        "slot": slot,
                        "source_sha256": src.value_sha256,
                        "target_sha256": tgt.value_sha256,
                        "batch_modified": batch_modified,
                        "batch_id": (mark or {}).get("batch_id"),
                    },
                )

            self.node_a.delete_key(key)
            if mark is not None:
                # 已确认目标持有同一最新值且源键已删：清除批量写待确认标记。
                self.control.delete_batch_mark(key)
            version = self.control.bump_version()
            remaining_source = self.node_a.count_slot(slot)
            if remaining_source == 0:
                self.control.mark_cutover(slot)
            self.control.record_event(
                action="delete_source",
                result="deleted",
                version=version,
                slot=slot,
                key=key,
                detail={
                    "value_match": value_match,
                    "source_keys_remaining_in_slot": remaining_source,
                    "batch_write_confirmed": batch_modified,
                    "batch_id": (mark or {}).get("batch_id"),
                },
            )
            return self._op_result(
                slot,
                key,
                "delete_source",
                "deleted",
                source_present=False,
                target_present=True,
                version=version,
                value_match=value_match,
                batch_confirmed=batch_modified if batch_modified else None,
            )

    def replicate_slot(self, slot: int) -> SlotBulkResult:
        """整槽复制：把源端该槽的全部键逐个复制到目标（分步操作的批量入口）。"""
        validate_slot(slot)
        with self.lock:
            keys = [row.key for row in self.node_a.list_slot(slot)]
            results = [self.replicate_key(key) for key in keys]
            return SlotBulkResult(
                slot=slot,
                action="replicate_slot",
                attempted=len(keys),
                succeeded=results,
            )

    def delete_source_slot(self, slot: int) -> SlotBulkResult:
        """整槽删源：逐键执行“目标有键且（批量写改过的键）最新值已确认”守卫；

        未满足的键列入 blocked（含拦截原因与是否批量写改过），其余键照常删除，
        不会因一个键被拦而中断整槽。
        """
        validate_slot(slot)
        with self.lock:
            keys = [row.key for row in self.node_a.list_slot(slot)]
            succeeded: list[KeyOperationResult] = []
            blocked: list[BlockedKey] = []
            for key in keys:
                try:
                    succeeded.append(self.delete_source_key(key))
                except DrillError as exc:
                    if exc.code in DELETE_GUARD_CODES:
                        blocked.append(
                            BlockedKey(
                                key=key,
                                reason=exc.code,
                                message=exc.message,
                                batch_modified=bool(exc.extra.get("batch_modified")),
                                detail=exc.extra or None,
                            )
                        )
                    else:
                        raise
            return SlotBulkResult(
                slot=slot,
                action="delete_source_slot",
                attempted=len(keys),
                succeeded=succeeded,
                blocked=blocked,
            )

    # ----------------------------------------------------------- batch write
    def batch_write_keys(
        self,
        items: list[BatchWriteItem],
        slot: int | None = None,
        note: str | None = None,
    ) -> BatchWriteResult:
        """同槽批量写：一组键值**整批原子生效**，并按迁槽阶段路由到唯一写入节点。

        ``slot`` 由路径给出时（``POST /api/slots/{slot}/batch-write``），每个键
        都必须哈希到该槽；``slot=None`` 时（顶层 ``POST /api/batch-write``），
        批次键必须全部落在同一个槽，槽由键推导。

        路由规则（与任务约定一致，全部在 :attr:`Drill.lock` 内线性化）：

        - 槽台账为 ``source_owned``/未登记（迁槽前）→ 整批写源端 ``node-a``；
        - 槽台账为 ``target_owned``（切槽后）→ 整批写目标端 ``node-b``；
        - 槽台账为 ``migrating``（迁移中）→ 逐键按源端存留路由：
          源端还留着的键写 ``node-a``，其余（已删源/已归目标）写 ``node-b``。

        任一键不属于本槽（键跨槽）、路由结果需要落在两个节点、或存储提交失败时，
        整批不产生任何效果并抛出 :class:`DrillError`（422/409/500），附结构化原因。
        """
        requested_slot = validate_slot(slot) if slot is not None else None

        # 1) 键槽归属校验：批次内每个键都必须哈希到同一个槽（或路径指定槽）。
        normalized: list[tuple[str, str]] = []
        mismatches: list[dict[str, Any]] = []
        derived_slots: set[int] = set()
        for item in items:
            try:
                key_slot_value = key_slot(item.key)
            except ValueError as exc:  # pragma: no cover - pydantic 已保证非空
                raise DrillError("invalid_key", f"非法键名 {item.key!r}: {exc}", 422) from exc
            derived_slots.add(key_slot_value)
            if requested_slot is not None and key_slot_value != requested_slot:
                mismatches.append({"key": item.key, "key_slot": key_slot_value})
            normalized.append((item.key, item.value))

        if requested_slot is None:
            if len(derived_slots) != 1:
                self._record_batch_rejection(
                    None, None, "rejected_cross_slot",
                    {"slots": sorted(derived_slots),
                     "mismatches": [{"key": k, "key_slot": key_slot(k)} for k, _ in normalized]},
                )
                raise DrillError(
                    "batch_keys_cross_slot",
                    f"批量写的 {len(normalized)} 个键哈希到 {len(derived_slots)} 个不同槽 "
                    f"{sorted(derived_slots)}；同一订单的多个缓存键应共享 hash tag 以同槽。"
                    "整批键值保持原样，请按槽拆分批次。",
                    422,
                    {"slots": sorted(derived_slots),
                     "mismatches": [{"key": k, "key_slot": key_slot(k)} for k, _ in normalized]},
                )
            effective_slot = next(iter(derived_slots))
        else:
            effective_slot = requested_slot
            if mismatches:
                self._record_batch_rejection(
                    effective_slot, None, "rejected_slot_mismatch",
                    {"mismatches": mismatches, "item_count": len(normalized)},
                )
                raise DrillError(
                    "batch_slot_mismatch",
                    f"批量写的键必须全部属于路径槽 {effective_slot}；发现 {len(mismatches)} 个键"
                    "哈希到其他槽（键跨槽）。按规则整批键值保持原样，请把跨槽键拆到对应槽的批次。",
                    422,
                    {"slot": effective_slot, "mismatches": mismatches},
                )

        batch_id = "batch-" + uuid.uuid4().hex[:16]
        with self.lock:
            registry = self.control.get_slot(effective_slot)
            registry_state = (registry or {}).get("state") or "source_owned"

            # 源端同槽名单（故障开关生效时会抛 StoreUnavailable → 503，无法路由则不写）。
            source_rows = self.node_a.list_slot(effective_slot)
            source_map = {row.key: row for row in source_rows}
            target_count = self.node_b.count_slot(effective_slot)

            # 2) 逐键路由。
            routes: dict[str, str] = {}
            if registry_state == "target_owned":
                routing_basis = (
                    "post_cutover: 台账 state=target_owned（切槽后），整批路由目标端 node-b"
                )
                for key, _value in normalized:
                    routes[key] = NODE_TARGET
            elif registry_state == "migrating":
                routing_basis = (
                    "migrating: 台账 state=migrating（迁移中），源端仍存留的键归 node-a，"
                    "其余归 node-b"
                )
                for key, _value in normalized:
                    routes[key] = NODE_SOURCE if key in source_map else NODE_TARGET
            else:
                routing_basis = (
                    f"pre_migration: 台账 state={registry_state}（迁槽前），整批路由源端 node-a"
                )
                for key, _value in normalized:
                    routes[key] = NODE_SOURCE

            nodes_required = sorted(set(routes.values()))
            if len(nodes_required) > 1:
                routing_detail = []
                for key, _value in normalized:
                    tgt_row = self.node_b.get_key(key)
                    routing_detail.append(
                        {
                            "key": key,
                            "route_node": routes[key],
                            "source_present": key in source_map,
                            "target_present": tgt_row is not None,
                            "target_value_sha256": tgt_row.value_sha256 if tgt_row else None,
                        }
                    )
                self.control.record_event(
                    action="batch_write",
                    result="rejected_cross_node",
                    version=self.control.get_version(),
                    slot=effective_slot,
                    key=None,
                    detail={"batch_id": batch_id, "nodes_required": nodes_required,
                            "routing_basis": routing_basis, "routing": routing_detail,
                            "note": note},
                )
                raise DrillError(
                    "batch_cross_node",
                    f"本批 {len(normalized)} 个同槽键在当前迁移阶段需要写入不同节点 "
                    f"{nodes_required}（同槽键分属两端）。两个节点是独立 SQLite 库，"
                    "无法把跨节点批次做成一次原子提交；按规则整批键值保持原样。"
                    "请按目标节点把本批拆成多批（例如源端存留键一批、已归目标键一批），"
                    "或等该槽迁槽/切槽完成后整批写同一端。",
                    409,
                    {
                        "slot": effective_slot,
                        "batch_id": batch_id,
                        "phase": self._derive_phase(len(source_rows), target_count, registry),
                        "registry_state": registry_state,
                        "nodes_required": nodes_required,
                        "routing": routing_detail,
                    },
                )

            node_id = nodes_required[0]
            store = self._store(node_id)

            # 3) 单节点单事务原子提交；提交失败则存储层已回滚，整批原样。
            #    origin_node 记为实际写入节点，与响应 node 保持一致。
            try:
                write_results = store.put_keys_batch(
                    effective_slot, normalized, origin_node=node_id
                )
            except sqlite3.Error as exc:
                self.control.record_event(
                    action="batch_write",
                    result="rejected_commit_failed",
                    version=self.control.get_version(),
                    slot=effective_slot,
                    key=None,
                    detail={"batch_id": batch_id, "node": node_id, "error": f"{type(exc).__name__}: {exc}",
                            "note": note},
                )
                raise DrillError(
                    "batch_commit_failed",
                    f"批量写在节点 {node_id} 提交失败（{type(exc).__name__}: {exc}）；"
                    "事务已回滚，整批键值保持调用前原样。",
                    500,
                    {"slot": effective_slot, "batch_id": batch_id, "node": node_id,
                     "error_type": type(exc).__name__},
                ) from exc

            # 4) 台账登记（保持既有 state）、版本 +1；写源端的键登记“批量写待确认”标记。
            self.control.upsert_slot(effective_slot, state=None)
            if node_id == NODE_SOURCE:
                for wr in write_results:
                    self.control.upsert_batch_mark(
                        effective_slot, wr["key"], batch_id, wr["value_sha256"], node_id
                    )
            version = self.control.bump_version()
            committed_at = now_iso()

            item_results = [
                BatchWriteItemResult(
                    key=wr["key"],
                    slot=effective_slot,
                    node=node_id,  # type: ignore[arg-type]
                    outcome="inserted" if wr["inserted"] else ("updated" if wr["changed"] else "unchanged"),
                    value_sha256=wr["value_sha256"],
                )
                for wr in write_results
            ]
            self.control.record_event(
                action="batch_write",
                result="committed",
                version=version,
                slot=effective_slot,
                key=None,
                detail={
                    "batch_id": batch_id,
                    "node": node_id,
                    "nodes": nodes_required,
                    "routing_basis": routing_basis,
                    "item_count": len(item_results),
                    "items": [
                        {"key": it.key, "outcome": it.outcome, "value_sha256": it.value_sha256}
                        for it in item_results
                    ],
                    "note": note,
                },
            )
            phase = self._derive_phase(
                len(self.node_a.list_slot(effective_slot)),
                self.node_b.count_slot(effective_slot),
                self.control.get_slot(effective_slot),
            )
            return BatchWriteResult(
                slot=effective_slot,
                batch_id=batch_id,
                item_count=len(item_results),
                node=node_id,  # type: ignore[arg-type]
                nodes=[node_id],  # type: ignore[list-item]
                phase=phase,
                routing=routing_basis,
                committed_at=committed_at,
                cluster_version=version,
                items=item_results,
                inventory_url=f"/api/inventory/slots/{effective_slot}",
            )

    def _record_batch_rejection(
        self, slot: int | None, batch_id: str | None, result: str, detail: dict[str, Any]
    ) -> None:
        """在不持业务锁的校验分支里补一条审计（自行取锁由 ControlStore 保证）。"""
        try:
            self.control.record_event(
                action="batch_write",
                result=result,
                version=self.control.get_version(),
                slot=slot,
                key=None,
                detail={"batch_id": batch_id, **detail},
            )
        except sqlite3.Error:  # 审计失败不应掩盖原始业务拒绝
            pass

    # ------------------------------------------------------------- fault injection
    def _block_reason(self, slot: int) -> str | None:
        if self.node_a.node_read_fault:
            return "node_read_fault:node-a（演练注入：源节点库存读取不可核实）"
        if self.node_b.node_read_fault:
            return "node_read_fault:node-b（演练注入：目标节点库存读取不可核实）"
        if slot in self.node_a.slot_faults:
            return "slot_read_fault:node-a（演练注入：源端该槽库存无法核实）"
        if slot in self.node_b.slot_faults:
            return "slot_read_fault:node-b（演练注入：目标端该槽库存无法核实）"
        return None

    def apply_fault(
        self,
        scope: str,
        mode: str,
        slot: int | None = None,
        node: str | None = None,
        reason: str | None = None,
    ) -> dict[str, Any]:
        with self.lock:
            if mode == "clear":
                if scope == "node" and node is not None:
                    self._store(node).set_node_read_fault(False)
                elif scope == "slot" and slot is not None:
                    s = validate_slot(slot)
                    targets = [node] if node else [NODE_SOURCE, NODE_TARGET]
                    for n in targets:
                        self._store(n).unblock_slot(s)
                else:
                    self.node_a.clear_faults()
                    self.node_b.clear_faults()
                result = "cleared"
            else:
                if scope == "node":
                    n = node or NODE_TARGET
                    self._store(n).set_node_read_fault(True)
                else:
                    if slot is None:
                        raise DrillError(
                            "invalid_fault_request",
                            "scope='slot' 的故障注入必须指定 slot",
                            422,
                        )
                    s = validate_slot(slot)
                    n = node or NODE_TARGET
                    self._store(n).block_slot(s)
                result = "blocked"
            self.control.record_event(
                action="drill_fault",
                result=result,
                version=self.control.get_version(),
                slot=slot,
                key=None,
                detail={"scope": scope, "node": node, "reason": reason},
            )
            return self.fault_state()

    def fault_state(self) -> dict[str, Any]:
        return {
            "node-a": self.node_a.fault_state(),
            "node-b": self.node_b.fault_state(),
            "active_faults": self.active_faults(),
        }

    def active_faults(self) -> list[dict[str, Any]]:
        faults: list[dict[str, Any]] = []
        for store in (self.node_a, self.node_b):
            if store.node_read_fault:
                faults.append(
                    {"scope": "node", "node": store.node_id, "slot": None,
                     "reason": "simulated node read fault"}
                )
            for slot in sorted(store.slot_faults):
                faults.append(
                    {"scope": "slot", "node": store.node_id, "slot": slot,
                     "reason": "simulated per-slot read fault"}
                )
        return faults

    # ------------------------------------------------------------------ inventory
    def _tracked_slots_locked(self, snap: PairSnapshot) -> list[int]:
        slots: set[int] = {row["slot"] for row in self.control.all_slots()}
        slots.update(snap.read_slots(NODE_SOURCE))
        slots.update(snap.read_slots(NODE_TARGET))
        return sorted(s for s in slots if 0 <= s < 16384)

    @staticmethod
    def _derive_phase(source_total: int, target_total: int, registry: dict[str, Any] | None) -> str:
        if source_total == 0 and target_total == 0:
            return "empty"
        if source_total > 0 and target_total == 0:
            return "source_owned"
        if source_total == 0 and target_total > 0:
            return "target_owned"
        return "migrating"

    def _build_slot_inventory_locked(self, slot: int, snap: PairSnapshot) -> SlotInventory:
        registry = self.control.get_slot(slot)
        blocked_reason = self._block_reason(slot)
        if blocked_reason is not None:
            return SlotInventory(
                slot=slot,
                status="pending_check",
                phase=(registry or {}).get("state") if (registry or {}).get("state") in
                {"source_owned", "migrating", "target_owned"} else None,
                reason=blocked_reason,
            )

        try:
            source_rows = snap.read_slot(NODE_SOURCE, slot)
            target_rows = snap.read_slot(NODE_TARGET, slot)
        except sqlite3.Error as exc:  # 真实读库异常同样落到“待查”
            return SlotInventory(
                slot=slot,
                status="pending_check",
                phase=None,
                reason=f"sqlite_error:{type(exc).__name__}: {exc}",
            )
        except StoreUnavailable as exc:
            return SlotInventory(slot=slot, status="pending_check", phase=None, reason=str(exc))

        source_map = {row.key: row for row in source_rows}
        target_map = {row.key: row for row in target_rows}
        source_keys = set(source_map)
        target_keys = set(target_map)

        only_source = sorted(source_keys - target_keys)
        only_target = sorted(target_keys - source_keys)
        both = sorted(source_keys & target_keys)

        phase = self._derive_phase(len(source_rows), len(target_rows), registry)
        if self.debug_snapshot_delay:
            import time

            time.sleep(self.debug_snapshot_delay)

        return SlotInventory(
            slot=slot,
            status="ok",
            phase=phase,
            counts=SlotCounts(
                source_only=len(only_source),
                target_only=len(only_target),
                both=len(both),
                source_total=len(source_rows),
                target_total=len(target_rows),
            ),
            source_only=[KeyItem(**source_map[k].to_dict()) for k in only_source],
            target_only=[KeyItem(**target_map[k].to_dict()) for k in only_target],
            both=[KeyItem(**source_map[k].to_dict()) for k in both],
        )

    def inventory(self, slot: int | None = None) -> InventoryEnvelope:
        """同点清点：slot=None 清点全部已跟踪槽，否则只清点指定槽。"""
        with self.lock:
            if slot is not None:
                validate_slot(slot)
                requested_slots = [slot]
            else:
                requested_slots = None

            version = self.control.get_version()
            snapshot_id = "snap-" + uuid.uuid4().hex[:12]
            taken_at = now_iso()

            with PairSnapshot(self.node_a.path, self.node_b.path) as snap:
                snap.begin()
                if requested_slots is None:
                    slots = self._tracked_slots_locked(snap)
                else:
                    slots = requested_slots
                entries = [self._build_slot_inventory_locked(s, snap) for s in slots]
                snap.commit()

            return InventoryEnvelope(
                snapshot_id=snapshot_id,
                taken_at=taken_at,
                cluster_version=version,
                consistency="global_reentrant_lock + ATTACH dual-DB single read transaction",
                cluster_slots=16384,
                tracked_slot_count=len(entries),
                slots=entries,
            )

    # ------------------------------------------------------------------ views
    def slot_summaries(self) -> list[SlotSummary]:
        with self.lock:
            slots: set[int] = {r["slot"] for r in self.control.all_slots()}
            slots.update(self.node_a.list_slots())
            slots.update(self.node_b.list_slots())
            result: list[SlotSummary] = []
            for slot in sorted(slots):
                registry = self.control.get_slot(slot)
                reason = self._block_reason(slot)
                source_total = self.node_a.count_slot(slot)
                target_total = self.node_b.count_slot(slot)
                if reason is not None:
                    result.append(
                        SlotSummary(
                            slot=slot,
                            status="pending_check",
                            phase="empty",
                            reason=reason,
                            source_total=source_total,
                            target_total=target_total,
                            registry_state=(registry or {}).get("state"),
                            migration_started_at=(registry or {}).get("migration_started_at"),
                            cutover_at=(registry or {}).get("cutover_at"),
                        )
                    )
                else:
                    result.append(
                        SlotSummary(
                            slot=slot,
                            status="ok",
                            phase=self._derive_phase(source_total, target_total, registry),
                            source_total=source_total,
                            target_total=target_total,
                            registry_state=(registry or {}).get("state"),
                            migration_started_at=(registry or {}).get("migration_started_at"),
                            cutover_at=(registry or {}).get("cutover_at"),
                        )
                    )
            return result

    def list_keys(self, node: str, slot: int | None = None, key: str | None = None) -> list[dict[str, Any]]:
        store = self._store(node)
        if slot is not None:
            validate_slot(slot)
        return [row.to_dict() for row in store.list_keys(slot=slot, key=key)]

    def list_events(self, slot: int | None = None, key: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        return self.control.list_events(slot=slot, key=key, limit=limit)

    def health(self) -> Health:
        return Health(
            status="ok",
            service="redis-slot-migration-drill",
            version=__version__,
            data_dir=str(self.data_dir),
            cluster_version=self.control.get_version(),
        )

    def overview(self) -> Overview:
        with self.lock:
            nodes = {
                NODE_SOURCE: NodeStatus(
                    node=NODE_SOURCE,
                    role=NODE_ROLES[NODE_SOURCE],
                    db_path=str(self.node_a.path),
                    key_count=self.node_a.count_all(),
                    slot_count=len(self.node_a.list_slots()),
                    node_read_fault=self.node_a.node_read_fault,
                    blocked_slots=sorted(self.node_a.slot_faults),
                ),
                NODE_TARGET: NodeStatus(
                    node=NODE_TARGET,
                    role=NODE_ROLES[NODE_TARGET],
                    db_path=str(self.node_b.path),
                    key_count=self.node_b.count_all(),
                    slot_count=len(self.node_b.list_slots()),
                    node_read_fault=self.node_b.node_read_fault,
                    blocked_slots=sorted(self.node_b.slot_faults),
                ),
            }
            tracked = {r["slot"] for r in self.control.all_slots()}
            tracked.update(self.node_a.list_slots())
            tracked.update(self.node_b.list_slots())
            return Overview(
                service="redis-slot-migration-drill",
                version=__version__,
                cluster_slots=16384,
                data_dir=str(self.data_dir),
                cluster_version=self.control.get_version(),
                tracked_slot_count=len(tracked),
                nodes=nodes,
                active_faults=self.active_faults(),
            )
