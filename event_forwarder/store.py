"""SQLite 持久化：把事件日志、规则版本、聚合检查点、输出日志、消费者游标放在同一个库。

检查点写入是单事务：checkpoints 主行 + window_states 明细，
并记录当时输出日志的 seq 高水位 output_hwm，从而把
「规则版本 / 聚合状态 / 输出日志」三者绑定在同一恢复点上。
"""
from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from .model import (
    Checkpoint, Device, Event, OutputRecord, RuleSpec,
    STATUS_DRAFT, STATUS_PUBLISHED, STATUS_WITHDRAWN,
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS devices (
    device_id      TEXT PRIMARY KEY,
    group_id       TEXT NOT NULL,
    group_name     TEXT NOT NULL,
    location_id    TEXT NOT NULL,
    location_name  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS source_events (
    offset     INTEGER PRIMARY KEY,
    event_id   TEXT UNIQUE NOT NULL,
    ts         INTEGER NOT NULL,
    arrival    INTEGER NOT NULL,
    device_id  TEXT NOT NULL,
    group_id   TEXT NOT NULL,
    location_id TEXT NOT NULL,
    metric     INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_arrival ON source_events(arrival, offset);

CREATE TABLE IF NOT EXISTS rules (
    version         TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    key_field       TEXT NOT NULL,
    key_label       TEXT NOT NULL,
    window_seconds  INTEGER NOT NULL,
    grace_seconds   INTEGER NOT NULL,
    accept_late     INTEGER NOT NULL,
    description     TEXT NOT NULL DEFAULT '',
    status          TEXT NOT NULL,
    spec_json       TEXT NOT NULL,
    created_at      TEXT NOT NULL,
    published_at    TEXT,
    withdrawn_at    TEXT,
    withdraw_reason TEXT
);
CREATE TABLE IF NOT EXISTS rule_audit (
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    version TEXT NOT NULL,
    action  TEXT NOT NULL,
    at      TEXT NOT NULL,
    detail  TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS outputs (
    seq            INTEGER PRIMARY KEY AUTOINCREMENT,
    rule_version   TEXT NOT NULL,
    kind           TEXT NOT NULL,
    window_key     TEXT,
    window_start   INTEGER,
    window_end     INTEGER,
    revision       INTEGER NOT NULL DEFAULT 0,
    agg_json       TEXT,
    event_count    INTEGER NOT NULL DEFAULT 0,
    offsets_json   TEXT,
    watermark      INTEGER NOT NULL DEFAULT 0,
    emitted_at     INTEGER NOT NULL DEFAULT 0,
    latency_to_end REAL,
    idem_key       TEXT UNIQUE NOT NULL,
    note           TEXT NOT NULL DEFAULT '',
    checkpoint_id  TEXT
);
CREATE INDEX IF NOT EXISTS idx_outputs_rule_seq ON outputs(rule_version, seq);
CREATE INDEX IF NOT EXISTS idx_outputs_window ON outputs(rule_version, window_key, window_start);

CREATE TABLE IF NOT EXISTS checkpoints (
    id            TEXT PRIMARY KEY,
    rule_version  TEXT NOT NULL,
    source_offset INTEGER NOT NULL,
    output_hwm    INTEGER NOT NULL,
    clock         INTEGER NOT NULL,
    max_ts        INTEGER NOT NULL,
    state_json    TEXT NOT NULL,
    created_at    TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS window_states (
    checkpoint_id TEXT NOT NULL,
    rule_version  TEXT NOT NULL,
    window_key    TEXT NOT NULL,
    window_start  INTEGER NOT NULL,
    closed        INTEGER NOT NULL,
    revision      INTEGER NOT NULL,
    state_json    TEXT NOT NULL,
    PRIMARY KEY (checkpoint_id, rule_version, window_key, window_start)
);

CREATE TABLE IF NOT EXISTS consumer_cursors (
    consumer_id TEXT PRIMARY KEY,
    seq         INTEGER NOT NULL,
    updated_at  TEXT NOT NULL
);
"""


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class Store:
    def __init__(self, path: str = ":memory:"):
        if path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self.conn = sqlite3.connect(path)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.executescript(SCHEMA)
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()

    # ---------- 设备与源事件日志 ----------

    def load_devices(self, devices: list[Device]) -> None:
        rows = [
            (d.device_id, d.group_id, d.group_name, d.location_id, d.location_name)
            for d in devices
        ]
        self.conn.executemany(
            "INSERT OR REPLACE INTO devices(device_id,group_id,group_name,location_id,location_name)"
            " VALUES (?,?,?,?,?)",
            rows,
        )
        self.conn.commit()

    def list_devices(self) -> list[Device]:
        rows = self.conn.execute("SELECT * FROM devices ORDER BY device_id").fetchall()
        return [Device(**dict(r)) for r in rows]

    def insert_events(self, events: list[Event]) -> None:
        self.conn.executemany(
            "INSERT OR REPLACE INTO source_events"
            "(offset,event_id,ts,arrival,device_id,group_id,location_id,metric)"
            " VALUES (?,?,?,?,?,?,?,?)",
            [e.to_row() for e in events],
        )
        self.conn.commit()

    def iter_events(self, after_offset: int = 0, limit: Optional[int] = None) -> list[Event]:
        sql = "SELECT * FROM source_events WHERE offset > ? ORDER BY offset"
        params: list[Any] = [after_offset]
        if limit is not None:
            sql += " LIMIT ?"
            params.append(limit)
        return [Event.from_row(r) for r in self.conn.execute(sql, params).fetchall()]

    def count_events(self) -> int:
        return self.conn.execute("SELECT COUNT(*) c FROM source_events").fetchone()["c"]

    def max_offset(self) -> int:
        row = self.conn.execute("SELECT COALESCE(MAX(offset),0) m FROM source_events").fetchone()
        return row["m"]

    # ---------- 规则版本注册表 ----------

    def register_rule(self, spec: RuleSpec, status: str = STATUS_DRAFT) -> None:
        self.conn.execute(
            "INSERT OR REPLACE INTO rules(version,name,key_field,key_label,window_seconds,"
            "grace_seconds,accept_late,description,status,spec_json,created_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (spec.version, spec.name, spec.key_field, spec.key_label,
             spec.window_seconds, spec.grace_seconds, 1 if spec.accept_late_after_close else 0,
             spec.description, status, spec.to_json(), now_iso()),
        )
        self.conn.execute(
            "INSERT INTO rule_audit(version,action,at,detail) VALUES (?,?,?,?)",
            (spec.version, f"register_{status}", now_iso(), spec.description),
        )
        self.conn.commit()

    def publish_rule(self, version: str) -> RuleSpec:
        row = self.conn.execute("SELECT * FROM rules WHERE version=?", (version,)).fetchone()
        if row is None:
            raise KeyError(f"未知规则版本: {version}")
        if row["status"] == STATUS_WITHDRAWN:
            raise RuntimeError(f"规则 {version} 已撤回，不能再次发布")
        self.conn.execute(
            "UPDATE rules SET status=?, published_at=? WHERE version=?",
            (STATUS_PUBLISHED, now_iso(), version),
        )
        self.conn.execute(
            "INSERT INTO rule_audit(version,action,at,detail) VALUES (?,?,?,?)",
            (version, "publish", now_iso(), "规则版本发布生效"),
        )
        self.conn.commit()
        return self.get_rule(version)

    def withdraw_rule(self, version: str, reason: str = "") -> tuple[bool, RuleSpec]:
        """撤回规则版本。幂等：已撤回时返回 (False, spec)，不重复写审计/控制记录。"""
        row = self.conn.execute("SELECT * FROM rules WHERE version=?", (version,)).fetchone()
        if row is None:
            raise KeyError(f"未知规则版本: {version}")
        if row["status"] == STATUS_WITHDRAWN:
            return False, self.get_rule(version)
        ts = now_iso()
        self.conn.execute(
            "UPDATE rules SET status=?, withdrawn_at=?, withdraw_reason=? WHERE version=?",
            (STATUS_WITHDRAWN, ts, reason, version),
        )
        self.conn.execute(
            "INSERT INTO rule_audit(version,action,at,detail) VALUES (?,?,?,?)",
            (version, "withdraw", ts, reason),
        )
        self.conn.commit()
        return True, self.get_rule(version)

    def get_rule(self, version: str) -> RuleSpec:
        row = self.conn.execute("SELECT spec_json FROM rules WHERE version=?", (version,)).fetchone()
        if row is None:
            raise KeyError(f"未知规则版本: {version}")
        return RuleSpec.from_dict(__import__("json").loads(row["spec_json"]))

    def rule_status(self, version: str) -> Optional[str]:
        row = self.conn.execute("SELECT status FROM rules WHERE version=?", (version,)).fetchone()
        return row["status"] if row else None

    def list_rules(self) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT version,name,key_field,key_label,status,published_at,withdrawn_at,withdraw_reason "
            "FROM rules ORDER BY rowid"
        ).fetchall()
        return [dict(r) for r in rows]

    def rule_audit(self, version: Optional[str] = None) -> list[dict[str, Any]]:
        if version:
            rows = self.conn.execute(
                "SELECT * FROM rule_audit WHERE version=? ORDER BY id", (version,)).fetchall()
        else:
            rows = self.conn.execute("SELECT * FROM rule_audit ORDER BY id").fetchall()
        return [dict(r) for r in rows]

    # ---------- 输出日志 ----------

    def insert_output(self, rec: OutputRecord) -> tuple[int, bool]:
        """追加一条输出。幂等键冲突时返回已有 seq 与 inserted=False。"""
        try:
            cur = self.conn.execute(
                "INSERT INTO outputs(rule_version,kind,window_key,window_start,window_end,"
                "revision,agg_json,event_count,offsets_json,watermark,emitted_at,latency_to_end,"
                "idem_key,note,checkpoint_id) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                rec.to_row(),
            )
            self.conn.commit()
            rec.seq = cur.lastrowid
            return cur.lastrowid, True
        except sqlite3.IntegrityError:
            row = self.conn.execute(
                "SELECT seq FROM outputs WHERE idem_key=?", (rec.idem_key,)).fetchone()
            rec.seq = row["seq"] if row else None
            return (row["seq"] if row else -1), False

    def list_outputs(self, since_seq: int = 0, rule_version: Optional[str] = None,
                     kinds: Optional[list[str]] = None) -> list[OutputRecord]:
        sql = "SELECT * FROM outputs WHERE seq > ?"
        params: list[Any] = [since_seq]
        if rule_version is not None:
            sql += " AND rule_version=?"
            params.append(rule_version)
        if kinds:
            sql += f" AND kind IN ({','.join('?' * len(kinds))})"
            params.extend(kinds)
        sql += " ORDER BY seq"
        return [OutputRecord.from_row(r) for r in self.conn.execute(sql, params).fetchall()]

    def max_output_seq(self, rule_version: Optional[str] = None) -> int:
        if rule_version is None:
            row = self.conn.execute("SELECT COALESCE(MAX(seq),0) m FROM outputs").fetchone()
        else:
            row = self.conn.execute(
                "SELECT COALESCE(MAX(seq),0) m FROM outputs WHERE rule_version=?",
                (rule_version,)).fetchone()
        return row["m"]

    def count_outputs(self, rule_version: Optional[str] = None) -> int:
        if rule_version is None:
            return self.conn.execute("SELECT COUNT(*) c FROM outputs").fetchone()["c"]
        return self.conn.execute(
            "SELECT COUNT(*) c FROM outputs WHERE rule_version=?", (rule_version,)).fetchone()["c"]

    def duplicate_idem_keys(self) -> int:
        row = self.conn.execute(
            "SELECT COUNT(*) c FROM (SELECT idem_key FROM outputs GROUP BY idem_key HAVING COUNT(*)>1)"
        ).fetchone()
        return row["c"]

    # ---------- 检查点 / 聚合状态 ----------

    def save_checkpoint(self, cp: Checkpoint, window_states: list[dict[str, Any]]) -> None:
        """单事务写入检查点与窗口状态明细。"""
        with self.conn:  # 事务：任一失败整体回滚
            self.conn.execute(
                "INSERT OR REPLACE INTO checkpoints(id,rule_version,source_offset,output_hwm,"
                "clock,max_ts,state_json,created_at) VALUES (?,?,?,?,?,?,?,?)",
                cp.to_row(),
            )
            self.conn.execute("DELETE FROM window_states WHERE checkpoint_id=?", (cp.id,))
            self.conn.executemany(
                "INSERT INTO window_states(checkpoint_id,rule_version,window_key,window_start,"
                "closed,revision,state_json) VALUES (?,?,?,?,?,?,?)",
                [
                    (cp.id, cp.rule_version, w["key"], w["ws"],
                     1 if w["closed"] else 0, w["revision"], w["state_json"])
                    for w in window_states
                ],
            )
            # 把该规则在高水位之前（含）已落库的输出记录绑定到本检查点，
            # 形成「检查点状态 ↔ 输出日志前缀」的显式对应。
            self.conn.execute(
                "UPDATE outputs SET checkpoint_id=? "
                "WHERE rule_version=? AND seq<=? AND checkpoint_id IS NULL",
                (cp.id, cp.rule_version, cp.output_hwm),
            )

    def load_checkpoint(self, checkpoint_id: Optional[str] = None,
                        rule_version: Optional[str] = None) -> Optional[Checkpoint]:
        if checkpoint_id is not None:
            row = self.conn.execute(
                "SELECT * FROM checkpoints WHERE id=?", (checkpoint_id,)).fetchone()
        elif rule_version is not None:
            row = self.conn.execute(
                "SELECT * FROM checkpoints WHERE rule_version=? ORDER BY rowid DESC LIMIT 1",
                (rule_version,)).fetchone()
        else:
            row = self.conn.execute(
                "SELECT * FROM checkpoints ORDER BY rowid DESC LIMIT 1").fetchone()
        if row is None:
            return None
        return Checkpoint(
            id=row["id"], rule_version=row["rule_version"],
            source_offset=row["source_offset"], output_hwm=row["output_hwm"],
            clock=row["clock"], max_ts=row["max_ts"], state_json=row["state_json"],
            created_at=row["created_at"],
        )

    def list_checkpoints(self) -> list[dict[str, Any]]:
        return [dict(r) for r in self.conn.execute(
            "SELECT id,rule_version,source_offset,output_hwm,clock,max_ts,created_at "
            "FROM checkpoints ORDER BY rowid").fetchall()]

    # ---------- 消费者游标 ----------

    def get_cursor(self, consumer_id: str) -> int:
        row = self.conn.execute(
            "SELECT seq FROM consumer_cursors WHERE consumer_id=?", (consumer_id,)).fetchone()
        return row["seq"] if row else 0

    def set_cursor(self, consumer_id: str, seq: int) -> None:
        self.conn.execute(
            "INSERT INTO consumer_cursors(consumer_id,seq,updated_at) VALUES (?,?,?) "
            "ON CONFLICT(consumer_id) DO UPDATE SET seq=excluded.seq, updated_at=excluded.updated_at",
            (consumer_id, seq, now_iso()),
        )
        self.conn.commit()

    # ---------- 一致性核对 ----------

    def sync_check(self, cp: Checkpoint) -> dict[str, Any]:
        """核对检查点把规则版本、聚合状态、输出日志高水位对齐。"""
        rule_status = self.rule_status(cp.rule_version)
        max_off = self.max_offset()
        max_seq = self.max_output_seq(cp.rule_version)
        cp_row = self.conn.execute(
            "SELECT COUNT(*) c FROM window_states WHERE checkpoint_id=?", (cp.id,)).fetchone()["c"]
        state_windows = __import__("json").loads(cp.state_json).get("windows", {})
        hwm_row = self.conn.execute(
            "SELECT rule_version FROM outputs WHERE seq=?", (cp.output_hwm,)).fetchone()
        hwm_owner = hwm_row["rule_version"] if hwm_row else None
        return {
            "checkpoint_id": cp.id,
            "rule_exists": rule_status is not None,
            "rule_status_now": rule_status,
            "source_offset_le_log": cp.source_offset <= max_off,
            "output_hwm_row_present": hwm_row is not None,
            "output_hwm_owner_matches": hwm_owner == cp.rule_version,
            "output_hwm_le_current_max": cp.output_hwm <= max_seq,
            "window_state_rows": cp_row,
            "window_state_in_blob": len(state_windows),
            "state_rows_match_blob": cp_row == len(state_windows),
            "duplicate_idem_keys": self.duplicate_idem_keys(),
        }
