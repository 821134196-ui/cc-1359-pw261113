"""核心数据模型：设备、事件、规则规格、输出记录、检查点。"""
from __future__ import annotations

import json
from dataclasses import dataclass, field, asdict
from typing import Any, Optional

# 场景时间均为相对秒（从回放数据集的 t=0 起），窗口按 10s 对齐。
WINDOW_SECONDS = 10
GRACE_SECONDS = 8

RULE_GROUP_V1 = "group-v1"   # 旧规则：按设备组聚合
RULE_LOC_V2 = "loc-v2"       # 新规则：按地点聚合

STATUS_DRAFT = "draft"
STATUS_PUBLISHED = "published"
STATUS_WITHDRAWN = "withdrawn"

KIND_OPEN = "window_open"
KIND_UPDATE = "window_update"
KIND_FINAL = "window_final"
KIND_CORRECTION = "window_correction"
KIND_RULE_PUBLISHED = "rule_published"
KIND_RULE_WITHDRAWN = "rule_withdrawn"
KIND_STREAM_END = "stream_end"


@dataclass(frozen=True)
class Device:
    device_id: str
    group_id: str        # 设备组维度（旧规则聚合键）
    group_name: str
    location_id: str     # 地点维度（新规则聚合键）
    location_name: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class Event:
    """源事件。

    offset 是追加日志中的摄入序号（从 1 开始），即源游标；
    ts 是事件时间（相对场景起点的秒）；arrival 是模拟到达/处理时钟（秒，随 offset 单调不减）。
    """

    offset: int
    event_id: str
    device_id: str
    ts: int
    arrival: int
    group_id: str
    location_id: str
    metric: int

    def to_row(self) -> tuple:
        return (
            self.offset, self.event_id, self.ts, self.arrival, self.device_id,
            self.group_id, self.location_id, self.metric,
        )

    @classmethod
    def from_row(cls, row: Any) -> "Event":
        return cls(
            offset=row["offset"], event_id=row["event_id"], ts=row["ts"],
            arrival=row["arrival"], device_id=row["device_id"],
            group_id=row["group_id"], location_id=row["location_id"],
            metric=row["metric"],
        )


@dataclass(frozen=True)
class RuleSpec:
    """一条规则版本的不可变规格。"""

    version: str
    name: str
    key_field: str            # "group_id" 或 "location_id"
    key_label: str
    window_seconds: int = 10
    grace_seconds: int = 8
    accept_late_after_close: bool = True
    description: str = ""

    def window_bounds(self, ts: int) -> tuple[int, int]:
        w = ts // self.window_seconds
        return w * self.window_seconds, (w + 1) * self.window_seconds

    def key_of(self, event: Event) -> str:
        return getattr(event, self.key_field)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "RuleSpec":
        return cls(**d)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False, sort_keys=True)


@dataclass
class OutputRecord:
    """输出日志中的一条记录（转发给消费者的聚合结果 / 控制信号）。

    idem_key 是幂等键：同一 (规则版本, 窗口键, 窗口起点, 修订号, 类型) 只允许一条，
    回放/旧游标重读时靠它去重，保证输出日志不出现重复结果。
    """

    rule_version: str
    kind: str
    revision: int = 0
    window_key: Optional[str] = None
    window_start: Optional[int] = None
    window_end: Optional[int] = None
    agg: Optional[dict[str, Any]] = None
    event_count: int = 0
    offsets: list[int] = field(default_factory=list)
    watermark: int = 0
    emitted_at: int = 0
    latency_to_end: Optional[float] = None
    idem_key: str = ""
    note: str = ""
    seq: Optional[int] = None
    checkpoint_id: Optional[str] = None

    @staticmethod
    def window_idem_key(rule_version: str, window_key: str, ws: int,
                        revision: int, kind: str) -> str:
        return f"{rule_version}|w|{window_key}|{ws}|r{revision}|{kind}"

    @staticmethod
    def control_idem_key(rule_version: str, kind: str) -> str:
        return f"{rule_version}|ctl|{kind}"

    def to_row(self) -> tuple:
        return (
            self.rule_version, self.kind, self.window_key, self.window_start,
            self.window_end, self.revision,
            json.dumps(self.agg, ensure_ascii=False, sort_keys=True) if self.agg is not None else None,
            self.event_count,
            json.dumps(self.offsets, sort_keys=True),
            self.watermark, self.emitted_at, self.latency_to_end,
            self.idem_key, self.note, self.checkpoint_id,
        )

    @classmethod
    def from_row(cls, row: Any) -> "OutputRecord":
        agg = json.loads(row["agg_json"]) if row["agg_json"] else None
        offsets = json.loads(row["offsets_json"]) if row["offsets_json"] else []
        return cls(
            seq=row["seq"], rule_version=row["rule_version"], kind=row["kind"],
            revision=row["revision"], window_key=row["window_key"],
            window_start=row["window_start"], window_end=row["window_end"],
            agg=agg, event_count=row["event_count"] or 0, offsets=offsets,
            watermark=row["watermark"] or 0, emitted_at=row["emitted_at"] or 0,
            latency_to_end=row["latency_to_end"], idem_key=row["idem_key"],
            note=row["note"] or "", checkpoint_id=row["checkpoint_id"],
        )

    def logical_tuple(self) -> tuple:
        """用于跨运行比对的逻辑内容（忽略自增 seq 与落库细节）。"""
        return (
            self.rule_version, self.kind, self.window_key, self.window_start,
            self.window_end, self.revision,
            json.dumps(self.agg, ensure_ascii=False, sort_keys=True),
            self.event_count, tuple(self.offsets), self.watermark,
            self.emitted_at, self.latency_to_end, self.note,
        )


@dataclass
class Checkpoint:
    """检查点：规则版本 + 源游标 + 输出日志高水位 + 完整聚合状态，原子落库。"""

    id: str
    rule_version: str
    source_offset: int
    output_hwm: int
    clock: int
    max_ts: int
    state_json: str
    created_at: str

    def to_row(self) -> tuple:
        return (
            self.id, self.rule_version, self.source_offset, self.output_hwm,
            self.clock, self.max_ts, self.state_json, self.created_at,
        )


class RuleWithdrawnError(RuntimeError):
    """对已撤回规则继续处理 / 启动新引擎时抛出。"""
