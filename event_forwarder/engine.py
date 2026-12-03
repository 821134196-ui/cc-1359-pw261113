"""流式聚合引擎：事件时间滚动窗口 + 处理时钟驱动的宽限关闭 + 晚到修正。

时间模型（确定性回放）：
  * 事件带 event-time ``ts`` 与模拟到达时钟 ``arrival``（随日志 offset 单调）；
  * 窗口为 [ws, we) 的等宽滚动窗口；
  * 处理时钟 clock = 已处理事件的最大 arrival；
  * 当 ``clock >= we + grace`` 时窗口自然关闭，发 window_final；
  * 关闭后到达的同窗口事件视为晚到，折叠进状态并发 window_correction（修订号 +1）；
  * 关闭前到达的乱序/晚到事件直接并入，发 window_update。

检查点：snapshot() 把全部窗口状态、时钟、源游标、规则版本交给 Store 原子落库；
用 Checkpoint 重建 Engine 即可从同一状态续跑。
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Optional

from .model import (
    Checkpoint, Event, OutputRecord, RuleSpec, RuleWithdrawnError,
    STATUS_WITHDRAWN, KIND_OPEN, KIND_UPDATE, KIND_FINAL, KIND_CORRECTION,
    KIND_STREAM_END, KIND_RULE_PUBLISHED, KIND_RULE_WITHDRAWN,
)
from .store import Store, now_iso


@dataclass
class WindowState:
    key: str
    ws: int
    we: int
    total: int = 0
    count: int = 0
    peak: int = 0
    offsets: list[int] = field(default_factory=list)
    per_device: dict[str, dict[str, int]] = field(default_factory=dict)
    closed: bool = False
    revision: int = 0
    finalized_at: Optional[int] = None
    last_emitted_at: Optional[int] = None
    last_kind: Optional[str] = None

    def add(self, ev: Event) -> None:
        self.total += ev.metric
        self.count += 1
        self.peak = max(self.peak, ev.metric)
        self.offsets.append(ev.offset)
        d = self.per_device.setdefault(ev.device_id, {"sum": 0, "count": 0})
        d["sum"] += ev.metric
        d["count"] += 1

    def agg(self) -> dict[str, Any]:
        return {
            "sum": self.total,
            "count": self.count,
            "max": self.peak,
            "devices": {did: dict(v) for did, v in sorted(self.per_device.items())},
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "key": self.key, "ws": self.ws, "we": self.we,
            "total": self.total, "count": self.count, "peak": self.peak,
            "offsets": list(self.offsets),
            "per_device": {k: dict(v) for k, v in self.per_device.items()},
            "closed": self.closed, "revision": self.revision,
            "finalized_at": self.finalized_at,
            "last_emitted_at": self.last_emitted_at, "last_kind": self.last_kind,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "WindowState":
        return cls(
            key=d["key"], ws=d["ws"], we=d["we"], total=d["total"], count=d["count"],
            peak=d["peak"], offsets=list(d.get("offsets", [])),
            per_device={k: dict(v) for k, v in d.get("per_device", {}).items()},
            closed=d.get("closed", False), revision=d.get("revision", 0),
            finalized_at=d.get("finalized_at"), last_emitted_at=d.get("last_emitted_at"),
            last_kind=d.get("last_kind"),
        )


def emit_control(store: Store, rule_version: str, kind: str, *,
                 emitted_at: int = 0, note: str = "",
                 idem_key: Optional[str] = None) -> OutputRecord:
    """写入规则级控制记录（发布 / 撤回 / 流结束）。"""
    rec = OutputRecord(
        rule_version=rule_version, kind=kind, revision=0,
        emitted_at=emitted_at, note=note,
        idem_key=idem_key or OutputRecord.control_idem_key(rule_version, kind),
    )
    store.insert_output(rec)
    return rec


class Engine:
    def __init__(self, store: Store, rule: RuleSpec, *,
                 checkpoint: Optional[Checkpoint] = None):
        self.store = store
        self.rule = rule
        self.windows: dict[tuple[str, int], WindowState] = {}
        self.clock = 0
        self.max_ts = 0
        self.max_arrival = 0
        self.source_offset = 0
        self.events_read = 0
        self.events_applied = 0
        self.reread_skipped = 0
        self.outputs_emitted = 0
        self.checkpoint_id: Optional[str] = None
        if checkpoint is not None:
            self._restore(checkpoint)

    # ---------- 检查点 ----------

    def _restore(self, cp: Checkpoint) -> None:
        if cp.rule_version != self.rule.version:
            raise ValueError(
                f"检查点属于规则 {cp.rule_version}，不能用于规则 {self.rule.version}")
        data = json.loads(cp.state_json)
        self.clock = cp.clock
        self.max_ts = cp.max_ts
        self.source_offset = cp.source_offset
        self.max_arrival = data.get("max_arrival", cp.clock)
        self.checkpoint_id = cp.id
        for wd in data.get("windows", {}).values():
            w = WindowState.from_dict(wd)
            self.windows[(w.key, w.ws)] = w

    def snapshot(self, checkpoint_id: str) -> Checkpoint:
        """把当前全部状态原子写入存储，并把已产出的输出前缀绑定到该检查点。"""
        hwm = self.store.max_output_seq(self.rule.version)
        state = {
            "max_arrival": self.max_arrival,
            "windows": {
                f"{w.key}|{w.ws}": w.to_dict() for w in self.windows.values()
            },
        }
        cp = Checkpoint(
            id=checkpoint_id, rule_version=self.rule.version,
            source_offset=self.source_offset, output_hwm=hwm,
            clock=self.clock, max_ts=self.max_ts,
            state_json=json.dumps(state, ensure_ascii=False, sort_keys=True),
            created_at=now_iso(),
        )
        window_rows = [
            {"key": w.key, "ws": w.ws, "closed": w.closed,
             "revision": w.revision,
             "state_json": json.dumps(w.to_dict(), ensure_ascii=False, sort_keys=True)}
            for w in self.windows.values()
        ]
        self.store.save_checkpoint(cp, window_rows)
        self.checkpoint_id = checkpoint_id
        return cp

    # ---------- 输出 ----------

    def _emit(self, w: WindowState, kind: str, note: str = "") -> OutputRecord:
        w.revision += 1
        rec = OutputRecord(
            rule_version=self.rule.version, kind=kind, revision=w.revision,
            window_key=w.key, window_start=w.ws, window_end=w.we,
            agg=w.agg(), event_count=w.count, offsets=list(w.offsets),
            watermark=self.max_ts, emitted_at=self.clock,
            latency_to_end=float(self.clock - w.we),
            idem_key=OutputRecord.window_idem_key(
                self.rule.version, w.key, w.ws, w.revision, kind),
            note=note, checkpoint_id=self.checkpoint_id,
        )
        _, inserted = self.store.insert_output(rec)
        if inserted:
            self.outputs_emitted += 1
        w.last_emitted_at = self.clock
        w.last_kind = kind
        return rec

    def _close_due_windows(self) -> list[tuple[str, int]]:
        due = [w for w in self.windows.values()
               if not w.closed and self.clock >= w.we + self.rule.grace_seconds]
        due.sort(key=lambda w: (w.ws, w.key))
        closed: list[tuple[str, int]] = []
        for w in due:
            w.closed = True
            w.finalized_at = self.clock
            self._emit(w, KIND_FINAL, note="水位+宽限到期，窗口自然结束")
            closed.append((w.key, w.ws))
        return closed

    # ---------- 主处理 ----------

    def ingest(self, ev: Event) -> str:
        """摄入一个事件，返回动作标签。

        旧游标续读时，offset <= 检查点源游标的事件会被物理重读但跳过聚合
        （状态已包含它们），从而保证不重复计数。
        """
        self.events_read += 1
        if ev.offset <= self.source_offset:
            self.reread_skipped += 1
            return "skipped_already_applied"

        if self.store.rule_status(self.rule.version) == STATUS_WITHDRAWN:
            raise RuleWithdrawnError(
                f"规则 {self.rule.version} 已撤回，拒绝处理 offset={ev.offset}")

        self.events_applied += 1
        self.source_offset = ev.offset
        self.max_arrival = max(self.max_arrival, ev.arrival)
        self.clock = max(self.clock, ev.arrival)
        self.max_ts = max(self.max_ts, ev.ts)

        key = self.rule.key_of(ev)
        ws, we = self.rule.window_bounds(ev.ts)
        w = self.windows.get((key, ws))
        if w is None:
            w = WindowState(key=key, ws=ws, we=we)
            self.windows[(key, ws)] = w
        w.add(ev)

        if w.closed:
            if self.rule.accept_late_after_close:
                self._emit(
                    w, KIND_CORRECTION,
                    note=f"晚到事件 {ev.event_id}(ts={ev.ts}) 在窗口关闭后到达(arrival={ev.arrival})",
                )
                return "correction"
            return "late_dropped"

        closed_here = self._close_due_windows()
        if w.closed:
            # 目标窗口在本次时钟推进中随到期扫描关闭，FINAL 已发出
            return "final"

        if w.revision == 0:
            self._emit(w, KIND_OPEN, note="窗口首事件，开启聚合")
            return "open"

        # 事件时间落在本窗口内，但到达时钟已越过窗口结束点（且窗口尚未被宽限关闭），
        # 属于宽限内到达的晚到/乱序事件。
        is_late_within_grace = ev.arrival >= we
        self._emit(
            w, KIND_UPDATE,
            note=("晚到事件在宽限内并入已开窗口" if is_late_within_grace
                  else "窗口内增量更新"),
        )
        return "update"

    def run(self, events: list[Event]) -> list[str]:
        actions = [self.ingest(e) for e in events]
        self.finish()
        return actions

    def finish(self) -> None:
        """流结束排水：关闭所有仍开窗口，并写 stream_end 屏障控制记录。"""
        self.clock = max(self.clock, self.max_arrival)
        remaining = [w for w in self.windows.values() if not w.closed]
        remaining.sort(key=lambda w: (w.ws, w.key))
        for w in remaining:
            w.closed = True
            w.finalized_at = self.clock
            self._emit(w, KIND_FINAL, note="回放结束 drain，强制关闭剩余窗口")
        emit_control(
            self.store, self.rule.version, KIND_STREAM_END,
            emitted_at=self.clock,
            note=f"流结束屏障 source_offset={self.source_offset}",
        )
