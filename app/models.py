"""Pydantic 请求/响应模型（同时用于 /docs 的 OpenAPI 展示）。"""
from __future__ import annotations

import json
from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator

SlotStatus = Literal["ok", "pending_check"]
SlotPhase = Literal["source_owned", "migrating", "target_owned", "empty"]


def _coerce_batch_item(raw: Any) -> dict[str, Any]:
    """把常见的批量条目形态归一为 ``{"key": str, "value": str}``。

    支持规范的 ``{key, value}``、别名 ``{k/v}``/``{name/val}``、
    二元数组 ``[key, value]``；非字符串 value（如 JSON 对象）序列化为字符串。
    """
    if isinstance(raw, BaseModel):
        return raw.model_dump()
    if isinstance(raw, (list, tuple)):
        if len(raw) != 2:
            raise ValueError("批量写条目必须是 {key, value} 或 [key, value]")
        key, value = raw[0], raw[1]
    elif isinstance(raw, dict):
        key = raw.get("key", raw.get("k", raw.get("name")))
        value = raw.get("value", raw.get("v", raw.get("val")))
        if value is None:
            value = raw.get("value_str", "")
    else:
        # Pydantic 校验器中统一用 ValueError 以产出 422 校验错误（同 redis_slots 约定）
        raise ValueError("批量写条目必须是对象或 [key, value] 数组")  # noqa: TRY004
    if key is None or not isinstance(key, str) or not key:
        raise ValueError("批量写条目缺少非空 key")
    if not isinstance(value, str):
        value = json.dumps(value, ensure_ascii=False)
    return {"key": key, "value": value}



# ---------------------------------------------------------------- request bodies
class KeyRequest(BaseModel):
    key: str = Field(..., min_length=1, max_length=512, description="样例键名（可含 Redis hash tag）")


class DeleteSourceRequest(KeyRequest):
    require_value_match: bool = Field(
        default=False,
        description="为 true 时，除目标端存在键外，还要求两端 value 的 sha256 一致才允许删源",
    )


class AddKeyRequest(BaseModel):
    key: str = Field(..., min_length=1, max_length=512)
    value: str | None = Field(default=None, description="缺省生成一个样例 JSON 值")
    node: Literal["node-a", "node-b"] = Field(default="node-a", description="写入哪个节点库存")


class FaultRequest(BaseModel):
    scope: Literal["slot", "node"] = Field(..., description="故障注入范围：单槽或整个节点")
    mode: Literal["block_read", "clear"] = Field(..., description="block_read=制造无法核实；clear=解除")
    slot: int | None = Field(default=None, ge=0, le=16383, description="scope=slot 时必填")
    node: Literal["node-a", "node-b"] | None = Field(
        default=None, description="scope=node 时必填；scope=slot 时指定在哪个节点上模拟读故障（默认 node-b）"
    )
    reason: str | None = Field(default=None, max_length=200)

    @model_validator(mode="after")
    def _check_scope_fields(self) -> FaultRequest:
        if self.scope == "slot" and self.slot is None:
            raise ValueError("scope='slot' 时必须提供 slot（0..16383）")
        return self


class ResetRequest(BaseModel):
    reseed: bool = Field(default=True, description="清空两个节点库存与台账后重新灌入样例数据")


# ---------------------------------------------------------------- batch write
class BatchWriteItem(BaseModel):
    """批量写中的一个键值对；键所属槽由 CRC16/hash-tag 计算，必须与路径槽一致。"""

    key: str = Field(..., min_length=1, max_length=512, description="缓存键名（同一订单的键建议共享 hash tag 以同槽）")
    value: str = Field(..., min_length=0, max_length=1_000_000, description="写入的字符串值（演练中按不透明载荷处理，另算 sha256）")


class BatchWriteRequest(BaseModel):
    """同槽批量写请求：整批在同一个节点的一个 SQLite 事务内一次生效。"""

    items: list[BatchWriteItem] = Field(
        ..., min_length=1, max_length=200, description="一组键值对（1..200 个）；批次内键不得重复"
    )
    note: str | None = Field(default=None, max_length=200, description="可选备注，写入审计事件明细")

    @model_validator(mode="before")
    @classmethod
    def _normalize_payload(cls, data: Any) -> Any:
        """兼容多种“一组键和值”的请求形态，规范形态仍是 ``{"items":[{"key","value"}]}``。

        可接受：顶层字段别名 ``entries/pairs/key_values/kv/keys``；
        ``items`` 或别名为 ``{key: value}`` 映射；条目为 ``{k,v}`` 或 ``[key,value]``。
        """
        if not isinstance(data, dict):
            return data
        payload = dict(data)
        raw_items = payload.get("items")
        if raw_items is None:
            for alias in ("entries", "pairs", "key_values", "kv", "keys"):
                if alias in payload:
                    raw_items = payload[alias]
                    break
        if isinstance(raw_items, dict):
            raw_items = [{"key": k, "value": v} for k, v in raw_items.items()]
        if isinstance(raw_items, list):
            payload["items"] = [_coerce_batch_item(it) for it in raw_items]
        return payload

    @model_validator(mode="after")
    def _check_unique_keys(self) -> BatchWriteRequest:
        seen: set[str] = set()
        duplicates: list[str] = []
        for item in self.items:
            if item.key in seen and item.key not in duplicates:
                duplicates.append(item.key)
            seen.add(item.key)
        if duplicates:
            raise ValueError(f"同一批次内键重复，整批拒绝：{duplicates}")
        return self


class BatchWriteAnyRequest(BatchWriteRequest):
    """顶层批量写（不把槽放在路径里）：所有键必须哈希到同一个槽，槽由键推导。"""

    slot: int | None = Field(default=None, ge=0, le=16383, description="可选：显式指定期望槽；不给则由批次键推导")


class BatchWriteItemResult(BaseModel):
    key: str
    slot: int
    node: Literal["node-a", "node-b"] = Field(..., description="该键实际写入的节点")
    outcome: Literal["inserted", "updated", "unchanged"] = Field(
        ..., description="inserted=新键插入；updated=值发生变化；unchanged=值与既有一致"
    )
    value_sha256: str


class BatchWriteResult(BaseModel):
    slot: int = Field(..., description="本批归属的 Redis 槽（路径槽或由键推导的共同槽）")
    action: Literal["batch_write"] = "batch_write"
    batch_id: str = Field(..., description="本批唯一 ID（同时记入台账标记与审计）")
    item_count: int
    node: Literal["node-a", "node-b"] = Field(..., description="整批实际写入的节点（成功批次必然只写一个节点）")
    nodes: list[Literal["node-a", "node-b"]] = Field(..., description="本批涉及的写入节点列表；成功时只有一个")
    phase: SlotPhase = Field(..., description="提交时点该槽的实际阶段")
    routing: str = Field(..., description="路由依据：迁槽前→源端；切槽后→目标端；迁移中按源端存留逐键路由")
    committed_at: str
    cluster_version: int
    items: list[BatchWriteItemResult]
    inventory_url: str = Field(..., description="提交后该槽三份名单的清点入口")


# ---------------------------------------------------------------- inventory items
class KeyItem(BaseModel):
    key: str
    slot: int
    value: str
    value_sha256: str
    origin_node: str
    updated_at: str


class SlotCounts(BaseModel):
    source_only: int
    target_only: int
    both: int
    source_total: int
    target_total: int


class SlotInventory(BaseModel):
    slot: int = Field(..., description="Redis Cluster 槽号 0..16383")
    status: SlotStatus = Field(
        ...,
        description="ok=三份名单已在同一时点核实；pending_check=该槽无法核实，名单为 null",
    )
    phase: SlotPhase | None = Field(default=None, description="按两边实际存在情况推导的迁槽阶段")
    reason: str | None = Field(default=None, description="status=pending_check 时的原因")
    counts: SlotCounts | None = None
    source_only: list[KeyItem] | None = Field(
        default=None, description="只在源节点 node-a 的键（尚未复制到目标）"
    )
    target_only: list[KeyItem] | None = Field(
        default=None, description="只在目标节点 node-b 的键（已删源/已归目标）"
    )
    both: list[KeyItem] | None = Field(
        default=None, description="两边都有的键（已复制、尚未删源）"
    )


class InventoryEnvelope(BaseModel):
    snapshot_id: str = Field(..., description="本次清点快照 ID")
    taken_at: str = Field(..., description="快照生成时间（UTC ISO8601）")
    cluster_version: int = Field(..., description="快照观察到的台账单调版本号")
    consistency: str = Field(
        ...,
        description="时点保证机制：全局迁移锁 + 跨库 ATTACH 单读事务",
    )
    cluster_slots: int = 16384
    tracked_slot_count: int
    slots: list[SlotInventory]


# ---------------------------------------------------------------- operation results
class KeyOperationResult(BaseModel):
    slot: int
    key: str
    action: Literal["replicate", "delete_source"]
    outcome: str = Field(..., description="replicated/already_replicated/updated/deleted")
    source_present: bool
    target_present: bool
    value_match: bool | None = None
    batch_write_confirmed: bool | None = Field(
        default=None,
        description="该源键曾被批量写改过；为 true 表示删源前已确认目标端持有与源端一致的最新值",
    )
    cluster_version: int
    inventory_url: str


class BlockedKey(BaseModel):
    key: str
    reason: str
    message: str
    batch_modified: bool = Field(
        default=False, description="是否为“批量写改过的源键”触发的强制最新值确认守卫"
    )
    detail: dict[str, Any] | None = Field(default=None, description="拦截原因的结构化明细（sha、节点、故障原因等）")


class SlotBulkResult(BaseModel):
    slot: int
    action: Literal["replicate_slot", "delete_source_slot"]
    attempted: int
    succeeded: list[KeyOperationResult] = []
    blocked: list[BlockedKey] = []


# ---------------------------------------------------------------- overview / meta
class NodeStatus(BaseModel):
    node: str
    role: Literal["source", "target"]
    db_path: str
    key_count: int
    slot_count: int
    node_read_fault: bool
    blocked_slots: list[int]


class Overview(BaseModel):
    service: str
    version: str
    cluster_slots: int
    data_dir: str
    cluster_version: int
    tracked_slot_count: int
    nodes: dict[str, NodeStatus]
    active_faults: list[dict[str, Any]]


class SlotSummary(BaseModel):
    slot: int
    phase: SlotPhase
    status: SlotStatus
    reason: str | None = None
    source_total: int
    target_total: int
    registry_state: str | None = None
    migration_started_at: str | None = None
    cutover_at: str | None = None


class Health(BaseModel):
    status: Literal["ok"]
    service: str
    version: str
    data_dir: str
    cluster_version: int
