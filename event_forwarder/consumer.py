"""输出日志消费者：支持持久化游标、旧游标续读、幂等应用与撤回信号感知。"""
from __future__ import annotations

from typing import Optional

from .model import OutputRecord, KIND_RULE_WITHDRAWN, KIND_RULE_PUBLISHED, KIND_STREAM_END
from .store import Store


class OutputConsumer:
    """按输出 seq 游标读取某规则（或全部规则）的输出记录。

    游标持久化在 consumer_cursors 表；用旧游标 seek() 后再 poll()
    即模拟「消费者拿旧游标续读」，会重新拿到一段输出记录。
    """

    def __init__(self, store: Store, consumer_id: str,
                 rule_version: Optional[str] = None, start_seq: Optional[int] = None):
        self.store = store
        self.consumer_id = consumer_id
        self.rule_version = rule_version
        if start_seq is not None:
            self.cursor = start_seq
            store.set_cursor(consumer_id, start_seq)
        else:
            self.cursor = store.get_cursor(consumer_id)

    def seek(self, seq: int, persist: bool = True) -> None:
        self.cursor = seq
        if persist:
            self.store.set_cursor(self.consumer_id, seq)

    def poll(self) -> list[OutputRecord]:
        return self.store.list_outputs(since_seq=self.cursor, rule_version=self.rule_version)

    def commit(self, seq: Optional[int] = None) -> int:
        if seq is None:
            seq = self.store.max_output_seq(self.rule_version) if self.rule_version else \
                self.store.max_output_seq()
        self.cursor = seq
        self.store.set_cursor(self.consumer_id, seq)
        return seq

    def read_new(self) -> list[OutputRecord]:
        """读取并把游标推进到本次最后一条记录的 seq。"""
        recs = self.poll()
        if recs:
            self.commit(recs[-1].seq)
        return recs


class WindowInbox:
    """消费者侧的物化视图：按幂等键去重，按修订号保留每个窗口最新结果。"""

    def __init__(self) -> None:
        self.windows: dict[tuple[str, str, int], dict] = {}
        self.withdrawn_versions: set[str] = set()
        self.published_versions: set[str] = set()
        self.stream_ends: set[str] = set()
        self._seen_idem: set[str] = set()
        self.duplicate_deliveries = 0
        self.applied_records = 0

    def apply(self, rec: OutputRecord) -> bool:
        """应用一条记录；重复幂等键返回 False（不计入状态）。"""
        if rec.idem_key in self._seen_idem:
            self.duplicate_deliveries += 1
            return False
        self._seen_idem.add(rec.idem_key)
        self.applied_records += 1

        if rec.kind == KIND_RULE_WITHDRAWN:
            self.withdrawn_versions.add(rec.rule_version)
            return True
        if rec.kind == KIND_RULE_PUBLISHED:
            self.published_versions.add(rec.rule_version)
            return True
        if rec.kind == KIND_STREAM_END:
            self.stream_ends.add(rec.rule_version)
            return True

        key = (rec.rule_version, rec.window_key, rec.window_start)
        cur = self.windows.get(key)
        if cur is None or rec.revision >= cur["revision"]:
            self.windows[key] = {
                "rule_version": rec.rule_version,
                "window_key": rec.window_key,
                "window_start": rec.window_start,
                "window_end": rec.window_end,
                "revision": rec.revision,
                "kind": rec.kind,
                "agg": rec.agg,
                "event_count": rec.event_count,
                "offsets": list(rec.offsets),
                "emitted_at": rec.emitted_at,
                "latency_to_end": rec.latency_to_end,
            }
        return True

    def apply_batch(self, records: list[OutputRecord]) -> None:
        for r in records:
            self.apply(r)

    def final_window(self, rule_version: str, window_key: str, ws: int) -> Optional[dict]:
        return self.windows.get((rule_version, window_key, ws))

    def all_finals(self, rule_version: Optional[str] = None) -> dict[tuple, dict]:
        if rule_version is None:
            return dict(self.windows)
        return {k: v for k, v in self.windows.items() if k[0] == rule_version}
