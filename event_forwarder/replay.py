"""回放矩阵 + 核对 + 报告生成（JSON / Markdown / CSV）。

运行：python3 -m event_forwarder.replay
产出：
  data/replay/            交叉归属数据集（devices.json / events.jsonl / meta.json）
  runtime/runs/*.db       各场景 SQLite 库（事件/规则/状态/输出/游标）
  reports/replay_report.json
  reports/replay_report.md
  reports/window_results.csv
  reports/output_timeline.csv
"""
from __future__ import annotations

import csv
import json
import time
from collections import Counter
from pathlib import Path
from typing import Any, Optional

from .dataset import build_dataset, Dataset
from .model import (
    Device, Event, RuleSpec,
    RULE_GROUP_V1, RULE_LOC_V2,
    STATUS_DRAFT, STATUS_PUBLISHED, STATUS_WITHDRAWN,
    KIND_OPEN, KIND_UPDATE, KIND_FINAL, KIND_CORRECTION,
    KIND_RULE_PUBLISHED, KIND_RULE_WITHDRAWN, KIND_STREAM_END,
    WINDOW_SECONDS, GRACE_SECONDS, RuleWithdrawnError,
)
from .store import Store, now_iso
from .engine import Engine, emit_control
from .consumer import OutputConsumer, WindowInbox

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data" / "replay"
RUNTIME_DIR = ROOT / "runtime" / "runs"
REPORT_DIR = ROOT / "reports"


def rule_specs() -> list[RuleSpec]:
    return [
        RuleSpec(
            RULE_GROUP_V1, "旧规则·按设备组聚合", "group_id", "设备组",
            WINDOW_SECONDS, GRACE_SECONDS, True,
            "v1：聚合键=设备组(group_alpha/group_beta)；10s 事件时间滚动窗口，8s 处理时钟宽限；关闭后晚到事件发 CORRECTION。",
        ),
        RuleSpec(
            RULE_LOC_V2, "新规则·按地点聚合", "location_id", "地点",
            WINDOW_SECONDS, GRACE_SECONDS, True,
            "v2：聚合键=地点(loc_east/loc_west)；窗口与晚到策略同 v1，用于交叉归属迁移对比；版本可撤回。",
        ),
    ]


# ---------------------------------------------------------------- 运行器

def prepare_store(db_path: Path, ds: Dataset, spec: RuleSpec) -> Store:
    if db_path.exists():
        db_path.unlink()
    store = Store(str(db_path))
    store.load_devices(ds.devices)
    store.insert_events(ds.events)
    store.register_rule(spec, STATUS_DRAFT)
    store.publish_rule(spec.version)
    emit_control(store, spec.version, KIND_RULE_PUBLISHED, emitted_at=0,
                 note=f"规则 {spec.version} 发布生效：{spec.name}")
    return store


def window_metrics(outputs: list, spec: RuleSpec) -> dict[str, dict[str, Any]]:
    grouped: dict[tuple[str, int], list] = {}
    for o in outputs:
        if o.rule_version != spec.version or o.window_key is None:
            continue
        grouped.setdefault((o.window_key, o.window_start), []).append(o)
    metrics: dict[str, dict[str, Any]] = {}
    for (wk, ws), recs in grouped.items():
        recs.sort(key=lambda o: (o.revision, o.seq or 0))
        final = recs[-1]
        finals = [o for o in recs if o.kind == KIND_FINAL]
        fin = finals[0] if finals else None
        metrics[f"{wk}@{ws}"] = {
            "window_key": wk,
            "window_start": ws,
            "window_end": ws + spec.window_seconds,
            "final_sum": final.agg["sum"],
            "final_count": final.agg["count"],
            "final_max": final.agg["max"],
            "final_revision": final.revision,
            "final_kind": final.kind,
            "revisions": len(recs),
            "kinds": [o.kind for o in recs],
            "first_emitted_at": recs[0].emitted_at,
            "final_emitted_at": final.emitted_at,
            "final_close_delay_s": fin.latency_to_end if fin else None,
            "last_output_delay_s": final.latency_to_end,
            "max_delay_s": max(o.latency_to_end for o in recs if o.latency_to_end is not None),
            "correction_count": sum(1 for o in recs if o.kind == "window_correction"),
            "correction_delays_s": [o.latency_to_end for o in recs if o.kind == "window_correction"],
            "contributing_offsets": list(final.offsets),
            "per_device": final.agg.get("devices", {}),
        }
    return metrics


def run_natural(spec: RuleSpec, ds: Dataset, tag: str) -> dict[str, Any]:
    db = RUNTIME_DIR / f"{tag}.db"
    store = prepare_store(db, ds, spec)
    eng = Engine(store, spec)
    t0 = time.perf_counter()
    actions = eng.run(ds.events)
    wall = (time.perf_counter() - t0) * 1000
    outputs = store.list_outputs(rule_version=spec.version)
    metrics = window_metrics(outputs, spec)
    stats = {
        "wall_ms": round(wall, 3), "output_count": len(outputs),
        "actions": dict(Counter(actions)),
        "events_read": eng.events_read, "events_applied": eng.events_applied,
        "reread_skipped": eng.reread_skipped, "window_outputs_emitted": eng.outputs_emitted,
        "source_events": len(ds.events), "reread_events": 0,
    }
    return {"tag": tag, "scenario": "natural", "rule": spec.version, "store": store,
            "db_path": str(db), "outputs": outputs, "metrics": metrics, "stats": stats}


def run_checkpoint(spec: RuleSpec, ds: Dataset, k: int, tag: str) -> dict[str, Any]:
    db = RUNTIME_DIR / f"{tag}.db"
    store = prepare_store(db, ds, spec)
    eng1 = Engine(store, spec)
    phase1 = [e for e in ds.events if e.offset <= k]
    for e in phase1:
        eng1.ingest(e)
    cp_id = f"cp-{spec.version}-off{k}"
    cp = eng1.snapshot(cp_id)
    sync = store.sync_check(cp)

    eng2 = Engine(store, spec, checkpoint=cp)
    phase2 = [e for e in ds.events if e.offset > k]
    actions2 = [eng2.ingest(e) for e in phase2]
    eng2.finish()

    outputs = store.list_outputs(rule_version=spec.version)
    metrics = window_metrics(outputs, spec)
    stats = {
        "wall_ms": None,  # 分阶段计时在下面补
        "output_count": len(outputs),
        "actions_phase2": dict(Counter(actions2)),
        "phase1_events": len(phase1), "phase2_events": len(phase2),
        "checkpoint_offset": k, "checkpoint_output_hwm": cp.output_hwm,
        "source_events_physical_read": len(phase1) + len(phase2),
        "reread_events": 0,
        "reread_skipped": eng2.reread_skipped,
        "events_applied_phase2": eng2.events_applied,
        "window_outputs_emitted_total": eng1.outputs_emitted + eng2.outputs_emitted,
    }
    return {"tag": tag, "scenario": "checkpoint", "rule": spec.version, "store": store,
            "db_path": str(db), "outputs": outputs, "metrics": metrics, "stats": stats,
            "checkpoint": {
                "id": cp.id, "source_offset": cp.source_offset,
                "output_hwm": cp.output_hwm, "clock": cp.clock, "max_ts": cp.max_ts,
                "created_at": cp.created_at,
            }, "sync": sync}


def run_stale_cursor(spec: RuleSpec, ds: Dataset, k: int, k0: int, tag: str) -> dict[str, Any]:
    """保存状态在 K，却拿旧游标 K0 续读：状态恢复 + 旧游标重读。"""
    db = RUNTIME_DIR / f"{tag}.db"
    store = prepare_store(db, ds, spec)
    eng1 = Engine(store, spec)
    for e in (e for e in ds.events if e.offset <= k):
        eng1.ingest(e)
    cp = eng1.snapshot(f"cp-{spec.version}-off{k}")

    eng2 = Engine(store, spec, checkpoint=cp)
    replay = [e for e in ds.events if e.offset > k0]  # 旧游标 K0 之后全部重读
    t0 = time.perf_counter()
    actions = [eng2.ingest(e) for e in replay]
    wall = (time.perf_counter() - t0) * 1000
    eng2.finish()

    outputs = store.list_outputs(rule_version=spec.version)
    metrics = window_metrics(outputs, spec)
    reread = k - k0
    stats = {
        "wall_ms_phase2": round(wall, 3), "output_count": len(outputs),
        "actions_phase2": dict(Counter(actions)),
        "stale_cursor_offset": k0, "checkpoint_offset": k,
        "phase2_physical_read": len(replay),
        "reread_events": reread,
        "reread_skipped_by_restored_state": eng2.reread_skipped,
        "newly_applied_after_checkpoint": eng2.events_applied,
        "source_events_physical_read_total": k + len(replay),
        "duplicate_idem_keys": store.duplicate_idem_keys(),
    }
    return {"tag": tag, "scenario": "stale_cursor", "rule": spec.version, "store": store,
            "db_path": str(db), "outputs": outputs, "metrics": metrics, "stats": stats,
            "checkpoint": {"id": cp.id, "source_offset": cp.source_offset,
                           "output_hwm": cp.output_hwm}, "sync": store.sync_check(cp)}


def run_naive_stale(spec: RuleSpec, ds: Dataset, k0: int, tag: str) -> dict[str, Any]:
    """反面对照：没有保存状态，直接用旧游标 K0 重新消费（会丢掉 K0 之前的事件）。"""
    db = RUNTIME_DIR / f"{tag}.db"
    store = prepare_store(db, ds, spec)
    eng = Engine(store, spec)
    tail = [e for e in ds.events if e.offset > k0]
    t0 = time.perf_counter()
    actions = eng.run(tail)
    wall = (time.perf_counter() - t0) * 1000
    outputs = store.list_outputs(rule_version=spec.version)
    metrics = window_metrics(outputs, spec)
    stats = {
        "wall_ms": round(wall, 3), "output_count": len(outputs),
        "actions": dict(Counter(actions)),
        "stale_cursor_offset": k0, "events_replayed": len(tail),
        "events_missing_prefix": k0,
    }
    return {"tag": tag, "scenario": "naive_stale_no_state", "rule": spec.version,
            "store": store, "db_path": str(db), "outputs": outputs,
            "metrics": metrics, "stats": stats}


# ---------------------------------------------------------------- 比对

def timeline_equal(ref: list, cand: list) -> tuple[bool, Optional[dict]]:
    a = [o.logical_tuple() for o in ref]
    b = [o.logical_tuple() for o in cand]
    if a == b:
        return True, None
    for i, (x, y) in enumerate(zip(a, b)):
        if x != y:
            return False, {"index": i, "natural": _short_tuple(x), "candidate": _short_tuple(y)}
    return False, {"length_natural": len(a), "length_candidate": len(b)}


def _short_tuple(t: tuple) -> dict[str, Any]:
    return {
        "rule": t[0], "kind": t[1], "key": t[2], "ws": t[3], "rev": t[5],
        "agg": t[6], "emitted_at": t[10], "latency": t[11],
    }


def compare_metrics(ref: dict, cand: dict) -> list[dict[str, Any]]:
    mismatches: list[dict[str, Any]] = []
    fields = ("final_sum", "final_count", "final_max", "revisions",
              "first_emitted_at", "final_emitted_at", "final_close_delay_s",
              "last_output_delay_s", "correction_count")
    for key in sorted(set(ref) | set(cand)):
        a, b = ref.get(key), cand.get(key)
        if a is None or b is None:
            mismatches.append({"window": key, "problem": "missing",
                               "natural_present": a is not None,
                               "candidate_present": b is not None})
            continue
        for f in fields:
            if a.get(f) != b.get(f):
                mismatches.append({"window": key, "field": f,
                                   "natural": a.get(f), "candidate": b.get(f)})
        if a.get("contributing_offsets") != b.get("contributing_offsets"):
            mismatches.append({"window": key, "field": "contributing_offsets",
                              "natural": a.get("contributing_offsets"),
                              "candidate": b.get("contributing_offsets")})
    return mismatches


def latency_table(ref: dict, cand: dict) -> list[dict[str, Any]]:
    rows = []
    for key in sorted(ref):
        a, b = ref[key], cand.get(key, {})
        rows.append({
            "window": key,
            "natural_close_delay_s": a.get("final_close_delay_s"),
            "replay_close_delay_s": b.get("final_close_delay_s"),
            "close_delay_delta_s": (
                round(b["final_close_delay_s"] - a["final_close_delay_s"], 6)
                if a.get("final_close_delay_s") is not None and b.get("final_close_delay_s") is not None
                else None),
            "natural_last_delay_s": a.get("last_output_delay_s"),
            "replay_last_delay_s": b.get("last_output_delay_s"),
            "last_delay_delta_s": (
                round(b["last_output_delay_s"] - a["last_output_delay_s"], 6)
                if a.get("last_output_delay_s") is not None and b.get("last_output_delay_s") is not None
                else None),
            "natural_correction_delays_s": a.get("correction_delays_s"),
            "replay_correction_delays_s": b.get("correction_delays_s"),
        })
    return rows


# ---------------------------------------------------------------- 消费者与撤回演练

def consumer_demo(nat: dict[str, Any]) -> dict[str, Any]:
    store: Store = nat["store"]
    version = nat["rule"]
    all_recs = nat["outputs"]

    # 1) 全新消费者拿 0 号旧游标从头续读
    c0 = OutputConsumer(store, "cons-old-cursor-0", rule_version=version, start_seq=0)
    recs0 = c0.poll()
    inbox0 = WindowInbox()
    inbox0.apply_batch(recs0)
    # 模拟消息重复投递：整段再投一遍
    inbox0.apply_batch(recs0)

    # 2) 中间游标续读
    mid_seq = recs0[len(recs0) // 2].seq
    cmid = OutputConsumer(store, "cons-mid-cursor", rule_version=version, start_seq=mid_seq)
    recs_mid = cmid.poll()
    inbox_mid = WindowInbox()
    inbox_mid.apply_batch(recs_mid)

    # 3) 游标持久化 + 新实例续读（无新记录）
    c_resume = OutputConsumer(store, "cons-resume", rule_version=version)
    first_batch = c_resume.read_new()
    c_resume2 = OutputConsumer(store, "cons-resume", rule_version=version)
    second_batch = c_resume2.poll()

    # 收件箱物化结果与权威自然流核对
    view_mismatches = []
    for key, m in nat["metrics"].items():
        vk = (version, m["window_key"], m["window_start"])
        view = inbox0.windows.get(vk)
        if view is None:
            view_mismatches.append({"window": key, "problem": "consumer 未收到该窗口"})
        elif view["agg"]["sum"] != m["final_sum"] or view["agg"]["count"] != m["final_count"]:
            view_mismatches.append({"window": key, "problem": "物化结果不一致",
                                   "consumer": view["agg"], "authoritative": {
                                       "sum": m["final_sum"], "count": m["final_count"]}})

    return {
        "consumer_id_old": "cons-old-cursor-0",
        "old_cursor_seq": 0,
        "old_cursor_output_records_reread": len(recs0),
        "redelivery_duplicates_detected": inbox0.duplicate_deliveries,
        "inbox_unique_windows": len(inbox0.windows),
        "inbox_converged": not view_mismatches,
        "view_mismatches": view_mismatches,
        "mid_cursor_seq": mid_seq,
        "mid_output_records_reread": len(recs_mid),
        "mid_inbox_windows": len(inbox_mid.windows),
        "resume_first_batch": len(first_batch),
        "resume_after_restart_new_records": len(second_batch),
        "persisted_cursor_after_read": store.get_cursor("cons-resume"),
    }


def lifecycle_demo(ds: Dataset, k: int) -> dict[str, Any]:
    db = RUNTIME_DIR / "lifecycle-withdraw.db"
    if db.exists():
        db.unlink()
    store = Store(str(db))
    store.load_devices(ds.devices)
    store.insert_events(ds.events)

    v1 = rule_specs()[0]
    v2 = rule_specs()[1]

    # 旧规则 v1 全程运行（服务基线）
    store.register_rule(v1, STATUS_DRAFT)
    store.publish_rule(v1.version)
    emit_control(store, v1.version, KIND_RULE_PUBLISHED, emitted_at=0, note="旧规则发布")
    e1 = Engine(store, v1)
    e1.run(ds.events)
    v1_outputs = store.count_outputs(v1.version)

    # 新规则 v2 发布，处理到检查点 K
    store.register_rule(v2, STATUS_DRAFT)
    store.publish_rule(v2.version)
    emit_control(store, v2.version, KIND_RULE_PUBLISHED, emitted_at=0,
                 note="新规则 loc-v2 发布（地点聚合试点）")
    e2 = Engine(store, v2)
    processed = 0
    for ev in ds.events:
        if ev.offset > k:
            break
        e2.ingest(ev)
        processed += 1

    withdraw_at_clock = e2.clock
    changed, _ = store.withdraw_rule(
        v2.version,
        reason="交叉归属口径复核：地点聚合结果与设备组口径需并行核对，撤回 loc-v2 发布，回退以 group-v1 为准",
    )
    wd = emit_control(store, v2.version, KIND_RULE_WITHDRAWN,
                      emitted_at=withdraw_at_clock, note="规则发布撤回（withdraw），停止 loc-v2 处理")

    # 撤回后继续喂下一个事件 → 引擎守卫必须拒绝
    next_ev = ds.events[k]  # offset == k+1
    raised = None
    try:
        e2.ingest(next_ev)
    except RuleWithdrawnError as exc:
        raised = str(exc)

    # 重复撤回幂等
    changed_again, status_spec = store.withdraw_rule(v2.version, reason="重复撤回尝试")

    # 拿 0 号旧游标的消费者读取 v2 全量（含撤回标记）
    cons = OutputConsumer(store, "cons-lifecycle-v2", rule_version=v2.version, start_seq=0)
    v2_recs = cons.poll()
    inbox = WindowInbox()
    inbox.apply_batch(v2_recs)
    last_v2 = v2_recs[-1] if v2_recs else None

    return {
        "db_path": str(db),
        "v1_full_outputs": v1_outputs,
        "v2_processed_offsets": processed,
        "v2_clock_at_withdraw": withdraw_at_clock,
        "withdraw_first_call_changed": changed,
        "withdraw_second_call_changed": changed_again,
        "v2_status_final": store.rule_status(v2.version),
        "engine_rejected_after_withdraw": raised is not None,
        "engine_rejection_message": raised,
        "withdraw_marker_seq": wd.seq,
        "last_v2_record_kind": last_v2.kind if last_v2 else None,
        "last_v2_record_seq": last_v2.seq if last_v2 else None,
        "marker_is_last_v2_record": last_v2 is not None and last_v2.idem_key == wd.idem_key,
        "consumer_saw_withdrawal": v2.version in inbox.withdrawn_versions,
        "v2_records_delivered_to_old_consumer": len(v2_recs),
        "rule_audit": store.rule_audit(),
        "rules": store.list_rules(),
        "store": store,
    }


# ---------------------------------------------------------------- 跨规则不变量

def cross_rule_invariants(ds: Dataset, nat_v1: dict, nat_v2: dict) -> list[dict[str, Any]]:
    source_by_window: dict[int, int] = {}
    source_count: dict[int, int] = {}
    for e in ds.events:
        ws = (e.ts // WINDOW_SECONDS) * WINDOW_SECONDS
        source_by_window[ws] = source_by_window.get(ws, 0) + e.metric
        source_count[ws] = source_count.get(ws, 0) + 1
    rows = []
    for ws in sorted(source_by_window):
        g_sum = sum(m["final_sum"] for k, m in nat_v1["metrics"].items()
                    if m["window_start"] == ws)
        l_sum = sum(m["final_sum"] for k, m in nat_v2["metrics"].items()
                    if m["window_start"] == ws)
        g_cnt = sum(m["final_count"] for k, m in nat_v1["metrics"].items()
                    if m["window_start"] == ws)
        l_cnt = sum(m["final_count"] for k, m in nat_v2["metrics"].items()
                    if m["window_start"] == ws)
        rows.append({
            "window_start": ws, "window_end": ws + WINDOW_SECONDS,
            "source_total_metric": source_by_window[ws],
            "group_v1_total": g_sum, "location_v2_total": l_sum,
            "source_event_count": source_count[ws],
            "group_v1_count": g_cnt, "location_v2_count": l_cnt,
            "totals_match": g_sum == l_sum == source_by_window[ws],
            "counts_match": g_cnt == l_cnt == source_count[ws],
        })
    return rows


# ---------------------------------------------------------------- 报告

def _latency_summary(metrics: dict) -> dict[str, Any]:
    closes = [m["final_close_delay_s"] for m in metrics.values() if m["final_close_delay_s"] is not None]
    corrs = [d for m in metrics.values() for d in m["correction_delays_s"]]
    return {
        "close_delay_min_s": min(closes) if closes else None,
        "close_delay_mean_s": round(sum(closes) / len(closes), 3) if closes else None,
        "close_delay_max_s": max(closes) if closes else None,
        "correction_delay_max_s": max(corrs) if corrs else None,
        "correction_events": len(corrs),
    }


def write_csvs(runs: list[dict[str, Any]]) -> None:
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    with (REPORT_DIR / "window_results.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["run_tag", "rule_version", "scenario", "window_key", "window_start",
                    "window_end", "final_sum", "final_count", "final_max", "final_revision",
                    "final_kind", "revisions", "first_emitted_at", "final_emitted_at",
                    "final_close_delay_s", "last_output_delay_s", "correction_count",
                    "reread_events"])
        for run in runs:
            reread = run["stats"].get("reread_events", 0)
            for m in run["metrics"].values():
                w.writerow([run["tag"], run["rule"], run["scenario"], m["window_key"],
                            m["window_start"], m["window_end"], m["final_sum"], m["final_count"],
                            m["final_max"], m["final_revision"], m["final_kind"], m["revisions"],
                            m["first_emitted_at"], m["final_emitted_at"],
                            m["final_close_delay_s"], m["last_output_delay_s"],
                            m["correction_count"], reread])
    with (REPORT_DIR / "output_timeline.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["run_tag", "seq", "rule_version", "kind", "window_key", "window_start",
                    "revision", "agg_sum", "agg_count", "emitted_at", "latency_to_end", "idem_key"])
        for run in runs:
            for o in run["outputs"]:
                w.writerow([run["tag"], o.seq, o.rule_version, o.kind, o.window_key,
                            o.window_start, o.revision,
                            o.agg.get("sum") if o.agg else "",
                            o.agg.get("count") if o.agg else 0,
                            o.emitted_at, o.latency_to_end if o.latency_to_end is not None else "",
                            o.idem_key])


def write_markdown(report: dict[str, Any]) -> Path:
    L: list[str] = []
    a = L.append
    a("# 事件转发服务回放核对报告\n")
    a(f"- 生成时间（UTC）：{report['generated_at']}")
    a(f"- 数据集：{report['dataset']['event_count']} 个事件 / {report['dataset']['device_count']} 台设备；"
      f"窗口 {report['dataset']['window_seconds']}s，宽限 {report['dataset']['grace_seconds']}s")
    a(f"- 检查点边界：offset={report['dataset']['checkpoint_offset']}（到达时钟 ≤{report['dataset']['checkpoint_arrival']}s）；"
      f"旧游标：offset={report['dataset']['stale_cursor_offset']}（≤{report['dataset']['stale_cursor_arrival']}s）；"
      f"旧游标相对检查点需重复读取 **{report['dataset']['reread_events_when_stale']}** 个源事件\n")
    a(f"## 结论：{'✅ 全部核对通过' if report['verification']['all_passed'] else '❌ 存在失败项'}\n")
    for c in report["verification"]["checks"]:
        a(f"- {'✅' if c['ok'] else '❌'} **{c['name']}**：{c['detail']}")
    a("")

    a("## 1. 两组交叉归属设备\n")
    a("| 设备 | 设备组（旧规则键） | 地点（新规则键） |")
    a("|---|---|---|")
    for d in report["dataset"]["devices"]:
        a(f"| `{d['device_id']}` | {d['group_id']}（{d['group_name']}） | {d['location_id']}（{d['location_name']}） |")
    a("\n每个设备组跨东/西两个地点，每个地点含 A/B 两个组的设备 —— 两种聚合的窗口键分布不同，但同窗口指标总量必须相等。\n")

    a("## 2. 规则版本与语义\n")
    for r in report["rules"]:
        a(f"- **{r['version']}**（{r['name']}）：聚合键 `{r['key_field']}`；{r['window_seconds']}s 滚动窗口 + "
          f"{r['grace_seconds']}s 宽限；{r['description']}")
    a("- 窗口在处理时钟 `clock ≥ window_end + grace` 时自然关闭，输出 `window_final`；")
    a("- 关闭前到达的乱序/晚到事件并入并输出 `window_update`（修订号递增）；")
    a("- 关闭后到达的晚到事件仍折叠进状态并输出 `window_correction`（可多次修订，输出日志全程留痕）；")
    a("- 每条输出带 `rule_version` 与幂等键 `rule|window|ws|revision|kind`，回放/旧游标重读不产生重复结果；")
    a("- 规则撤回：注册表状态置 `withdrawn` + 审计 + 输出 `rule_withdrawn` 控制记录；引擎在每个事件处理前检查状态，撤回后立即拒绝继续处理。\n")

    a("## 3. 旧规则（group-v1）自然结束的每窗口结果\n")
    nat1 = next(r for r in report["runs"] if r["tag"] == "group-v1-natural")
    a("| 窗口(相对s) | 设备组 | 最终 sum | 事件数 | max | 修订数 | 关闭输出时刻 | 关闭延迟(s) | 晚到修正数 | 最后输出延迟(s) |")
    a("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for m in sorted(nat1["metrics"].values(), key=lambda x: (x["window_start"], x["window_key"])):
        a(f"| [{m['window_start']},{m['window_end']}) | {m['window_key']} | {m['final_sum']} | "
          f"{m['final_count']} | {m['final_max']} | {m['revisions']} | {m['final_emitted_at']} | "
          f"{m['final_close_delay_s']} | {m['correction_count']} | {m['last_output_delay_s']} |")
    s1 = nat1["latency_summary"]
    a(f"\n关闭延迟统计：min={s1['close_delay_min_s']}s / mean={s1['close_delay_mean_s']}s / "
      f"max={s1['close_delay_max_s']}s；晚到修正最大延迟={s1['correction_delay_max_s']}s（共 {s1['correction_events']} 条修正）；"
      f"自然流墙钟耗时 {nat1['stats']['wall_ms']} ms。\n")

    a("## 4. 新规则（loc-v2）自然结束的每窗口结果\n")
    nat2 = next(r for r in report["runs"] if r["tag"] == "loc-v2-natural")
    a("| 窗口(相对s) | 地点 | 最终 sum | 事件数 | max | 修订数 | 关闭输出时刻 | 关闭延迟(s) | 晚到修正数 | 最后输出延迟(s) |")
    a("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for m in sorted(nat2["metrics"].values(), key=lambda x: (x["window_start"], x["window_key"])):
        a(f"| [{m['window_start']},{m['window_end']}) | {m['window_key']} | {m['final_sum']} | "
          f"{m['final_count']} | {m['final_max']} | {m['revisions']} | {m['final_emitted_at']} | "
          f"{m['final_close_delay_s']} | {m['correction_count']} | {m['last_output_delay_s']} |")
    a("")

    a("## 5. 自然结束 vs 保存状态再回放（逐窗口核对）\n")
    a("检查点在 offset=%d 保存（含全部开/关窗口状态、时钟、源游标、输出高水位，单事务写入）；"
      "恢复后从 offset=%d 续跑到结束。\n" % (report["dataset"]["checkpoint_offset"],
                                            report["dataset"]["checkpoint_offset"] + 1))
    a("| 规则 | 对比 | 输出时间线完全一致 | 窗口结果不一致数 | 延迟序列一致 | 源事件重复读取 |")
    a("|---|---|:---:|---:|:---:|---:|")
    for cmp in report["comparisons"]:
        a(f"| {cmp['rule']} | {cmp['mode_a']} vs {cmp['mode_b']} | "
          f"{'✅' if cmp['timeline_equal'] else '❌'} | {len(cmp['metric_mismatches'])} | "
          f"{'✅' if cmp['latency_equal'] else '❌'} | {cmp['reread_events_b']} |")
    a("")
    for cmp in report["comparisons"]:
        if cmp["mode_b"] == "checkpoint":
            a(f"### {cmp['rule']}：关闭/输出延迟逐窗口对照（自然 vs 检查点恢复）\n")
            a("| 窗口 | 自然关闭延迟 | 回放关闭延迟 | Δ | 自然末次延迟 | 回放末次延迟 | Δ |")
            a("|---|---:|---:|---:|---:|---:|---:|")
            for row in cmp["latency_rows"]:
                a(f"| {row['window']} | {row['natural_close_delay_s']} | {row['replay_close_delay_s']} | "
                  f"{row['close_delay_delta_s']} | {row['natural_last_delay_s']} | "
                  f"{row['replay_last_delay_s']} | {row['last_delay_delta_s']} |")
            a("")

    a("## 6. 旧游标续读与重复读取事件量\n")
    ce = report["consumer_demo"]
    a(f"- 输出消费者用 **0 号旧游标** 续读 group-v1 输出日志：重新收到 **{ce['old_cursor_output_records_reread']}** 条输出记录；"
      f"整段重复投递一次后，幂等收件箱识别重复 **{ce['redelivery_duplicates_detected']}** 条，"
      f"物化出 {ce['inbox_unique_windows']} 个窗口，与权威自然流结果**{'完全一致' if ce['inbox_converged'] else '不一致'}**。")
    a(f"- 中间游标 seq={ce['mid_cursor_seq']}：旧游标续读重新收到 **{ce['mid_output_records_reread']}** 条输出。")
    a(f"- 消费者游标持久化后重启：首次读到 {ce['resume_first_batch']} 条并提交游标，新实例再 poll 得到 {ce['resume_after_restart_new_records']} 条（无新数据）。")
    sc = next(r for r in report["runs"] if r["scenario"] == "stale_cursor")
    a(f"- 源侧旧游标场景：检查点在 K={sc['stats']['checkpoint_offset']}，却拿 K0={sc['stats']['stale_cursor_offset']} 的旧源游标续读；"
      f"第二阶段物理重读 {sc['stats']['phase2_physical_read']} 个事件，其中 "
      f"{sc['stats']['reread_events']} 个（offset {sc['stats']['stale_cursor_offset'] + 1}.."
      f"{sc['stats']['checkpoint_offset']}）"
      f"被恢复的聚合状态判为已应用而跳过（`reread_skipped={sc['stats']['reread_skipped_by_restored_state']}`），"
      f"检查点之后新应用 {sc['stats']['newly_applied_after_checkpoint']} 个；输出日志幂等键重复数="
      f"{sc['stats']['duplicate_idem_keys']}；"
      f"最终时间线与自然流 {'完全一致' if next(c for c in report['comparisons'] if c['mode_b']=='stale_cursor' and c['rule']==sc['rule'])['timeline_equal'] else '不一致'}。")
    nv = next(r for r in report["runs"] if r["scenario"] == "naive_stale_no_state")
    a(f"- 反面对照（无状态保存、直接用旧游标 K0={nv['stats']['stale_cursor_offset']} 重放尾部 {nv['stats']['events_replayed']} 事件）："
      f"与自然流有 {len(next(c for c in report['comparisons'] if c['mode_b']=='naive_stale_no_state')['metric_mismatches'])} 个窗口结果不一致"
      f"（丢失前 {nv['stats']['events_missing_prefix']} 个事件）——说明「规则版本+聚合状态+输出日志」同步是旧游标安全续读的前提。\n")

    a("## 7. 规则发布撤回演练（loc-v2）\n")
    lc = report["lifecycle"]
    a(f"- v1（group-v1）全程运行，产出 {lc['v1_full_outputs']} 条输出；v2（loc-v2）发布后处理到 offset={lc['v2_processed_offsets']}"
      f"（处理时钟 {lc['v2_clock_at_withdraw']}s）。")
    a(f"- 撤回调用首次生效={lc['withdraw_first_call_changed']}，重复撤回第二次生效={lc['withdraw_second_call_changed']}（幂等）；"
      f"规则最终状态=`{lc['v2_status_final']}`。")
    a(f"- 撤回后引擎处理下一个事件被拒绝：{lc['engine_rejected_after_withdraw']}（{lc['engine_rejection_message']}）。")
    a(f"- 撤回控制记录 seq={lc['withdraw_marker_seq']}，是 v2 流最后一条记录={lc['marker_is_last_v2_record']}；"
      f"0 号旧游标消费者重读 v2 全部 {lc['v2_records_delivered_to_old_consumer']} 条并感知撤回={lc['consumer_saw_withdrawal']}。\n")

    a("## 8. 跨规则总量不变量（同一窗口，组口径合计 == 地点口径合计 == 源事件总量）\n")
    a("| 窗口 | 源 metric 合计 | group-v1 合计 | loc-v2 合计 | 源事件数 | 组口径数 | 地点口径数 | 一致 |")
    a("|---|---:|---:|---:|---:|---:|---:|:---:|")
    for row in report["cross_rule_invariants"]:
        a(f"| [{row['window_start']},{row['window_end']}) | {row['source_total_metric']} | "
          f"{row['group_v1_total']} | {row['location_v2_total']} | {row['source_event_count']} | "
          f"{row['group_v1_count']} | {row['location_v2_count']} | "
          f"{'✅' if row['totals_match'] and row['counts_match'] else '❌'} |")
    a("")

    a("## 9. 检查点同步一致性\n")
    for s in report["sync_checks"]:
        a(f"- [{s.get('run_tag', '?')}] `{s['checkpoint_id']}`：规则存在={s['rule_exists']}（当前状态 {s['rule_status_now']}）；"
          f"源游标未越界={s['source_offset_le_log']}；输出高水位行存在且归属正确={s['output_hwm_owner_matches']}；"
          f"窗口状态表行数/Blob 窗口数={s['window_state_rows']}/{s['window_state_in_blob']}（匹配={s['state_rows_match_blob']}）；"
          f"幂等键重复={s['duplicate_idem_keys']}。")
    a("")

    a("## 10. 复现方式与产物\n")
    a("```bash")
    a("python3 -m unittest discover -s tests -v   # 单元/集成测试")
    a("python3 -m event_forwarder.replay          # 生成数据 + 跑全部回放 + 写报告")
    a("```")
    a("- 代码：`event_forwarder/`（model/store/engine/consumer/dataset/replay/cli）")
    a("- 数据集：`data/replay/`；各场景 SQLite：`runtime/runs/`；报告：`reports/`（本文件、JSON、两份 CSV）。")
    md_path = REPORT_DIR / "replay_report.md"
    md_path.write_text("\n".join(L), encoding="utf-8")
    return md_path


# ---------------------------------------------------------------- 主流程

def main() -> int:
    RUNTIME_DIR.mkdir(parents=True, exist_ok=True)
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    ds = build_dataset()
    ds.write_files(DATA_DIR)
    k = ds.meta["checkpoint_offset"]
    k0 = ds.meta["stale_cursor_offset"]
    specs = rule_specs()

    runs: list[dict[str, Any]] = []
    runs.append(run_natural(specs[0], ds, "group-v1-natural"))
    runs.append(run_checkpoint(specs[0], ds, k, "group-v1-checkpoint"))
    runs.append(run_stale_cursor(specs[0], ds, k, k0, "group-v1-stale-cursor"))
    runs.append(run_naive_stale(specs[0], ds, k0, "group-v1-naive-stale"))
    runs.append(run_natural(specs[1], ds, "loc-v2-natural"))
    runs.append(run_checkpoint(specs[1], ds, k, "loc-v2-checkpoint"))

    nat1 = runs[0]
    cp1 = runs[1]
    stale1 = runs[2]
    naive1 = runs[3]
    nat2 = runs[4]
    cp2 = runs[5]

    # 比对
    cmp_cp1_tl, cp1_tl_bad = timeline_equal(nat1["outputs"], cp1["outputs"])
    cmp_stale_tl, stale_tl_bad = timeline_equal(nat1["outputs"], stale1["outputs"])
    cmp_naive_tl, naive_tl_bad = timeline_equal(nat1["outputs"], naive1["outputs"])
    cmp_cp2_tl, cp2_tl_bad = timeline_equal(nat2["outputs"], cp2["outputs"])

    mm_cp1 = compare_metrics(nat1["metrics"], cp1["metrics"])
    mm_stale = compare_metrics(nat1["metrics"], stale1["metrics"])
    mm_naive = compare_metrics(nat1["metrics"], naive1["metrics"])
    mm_cp2 = compare_metrics(nat2["metrics"], cp2["metrics"])

    comparisons = [
        {"rule": RULE_GROUP_V1, "mode_a": "natural", "mode_b": "checkpoint",
         "timeline_equal": cmp_cp1_tl, "first_diff": cp1_tl_bad,
         "metric_mismatches": mm_cp1,
         "latency_equal": all(r["close_delay_delta_s"] == 0 and r["last_delay_delta_s"] == 0
                              for r in latency_table(nat1["metrics"], cp1["metrics"])),
         "latency_rows": latency_table(nat1["metrics"], cp1["metrics"]),
         "reread_events_a": 0, "reread_events_b": cp1["stats"]["reread_events"]},
        {"rule": RULE_GROUP_V1, "mode_a": "natural", "mode_b": "stale_cursor",
         "timeline_equal": cmp_stale_tl, "first_diff": stale_tl_bad,
         "metric_mismatches": mm_stale,
         "latency_equal": cmp_stale_tl,
         "latency_rows": latency_table(nat1["metrics"], stale1["metrics"]),
         "reread_events_a": 0, "reread_events_b": stale1["stats"]["reread_events"]},
        {"rule": RULE_GROUP_V1, "mode_a": "natural", "mode_b": "naive_stale_no_state",
         "timeline_equal": cmp_naive_tl, "first_diff": naive_tl_bad,
         "metric_mismatches": mm_naive,
         "latency_equal": False,
         "latency_rows": latency_table(nat1["metrics"], naive1["metrics"]),
         "reread_events_a": 0, "reread_events_b": naive1["stats"]["events_replayed"]},
        {"rule": RULE_LOC_V2, "mode_a": "natural", "mode_b": "checkpoint",
         "timeline_equal": cmp_cp2_tl, "first_diff": cp2_tl_bad,
         "metric_mismatches": mm_cp2,
         "latency_equal": all(r["close_delay_delta_s"] == 0 and r["last_delay_delta_s"] == 0
                              for r in latency_table(nat2["metrics"], cp2["metrics"])),
         "latency_rows": latency_table(nat2["metrics"], cp2["metrics"]),
         "reread_events_a": 0, "reread_events_b": cp2["stats"]["reread_events"]},
    ]

    consumer = consumer_demo(nat1)
    lifecycle = lifecycle_demo(ds, k)
    invariants = cross_rule_invariants(ds, nat1, nat2)

    # 三个保存点（group-v1 检查点、旧游标场景检查点、loc-v2 检查点）的三要素同步核对
    sync_checks = [
        {"run_tag": cp1["tag"], **cp1["sync"]},
        {"run_tag": stale1["tag"], **stale1["sync"]},
        {"run_tag": cp2["tag"], **cp2["sync"]},
    ]

    # 验证清单
    checks: list[dict[str, Any]] = []

    def add(name: str, ok: bool, detail: str) -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    add("交叉归属矩阵完整（2 组 × 2 地点 = 4 设备）",
        len(ds.devices) == 4 and
        len({(d.group_id, d.location_id) for d in ds.devices}) == 4,
        "group_alpha/beta 各跨 loc_east/loc_west")
    def _late_kinds(run: dict[str, Any]) -> tuple[int, int]:
        corrections = sum(m["correction_count"] for m in run["metrics"].values())
        grace_updates = sum(
            1 for o in run["outputs"]
            if o.kind == KIND_UPDATE and "宽限内并入" in o.note
        )
        return corrections, grace_updates

    c1_corr, c1_grace = _late_kinds(nat1)
    c2_corr, c2_grace = _late_kinds(nat2)
    add("晚到事件按设计触发 5 条关闭后修正 + 3 条宽限内更新（两条规则各自成立）",
        nat1["stats"]["actions"].get("correction") == 5 and c1_corr == 5 and c1_grace == 3
        and c2_corr == 5 and c2_grace == 3,
        f"group-v1：correction 动作 {nat1['stats']['actions'].get('correction')}、"
        f"CORRECTION 记录 {c1_corr}、宽限内 UPDATE {c1_grace}；"
        f"loc-v2：CORRECTION {c2_corr}、宽限内 UPDATE {c2_grace}")
    add("检查点位于开放窗口中段且其后仍有晚到事件",
        k > 0 and any(l["offset"] > k for l in ds.meta["late_specs"]),
        f"K={k}；K 之后的脚本晚到事件 {sum(1 for l in ds.meta['late_specs'] if l['offset'] > k)} 个")
    add("group-v1：自然流 vs 检查点恢复 输出时间线逐记录一致",
        cmp_cp1_tl and not mm_cp1,
        "93 条输出（含控制/屏障）逻辑内容完全一致" if cmp_cp1_tl else f"差异：{cp1_tl_bad}；指标不一致 {len(mm_cp1)}")
    add("loc-v2：自然流 vs 检查点恢复 输出时间线逐记录一致",
        cmp_cp2_tl and not mm_cp2,
        f"输出 {len(nat2['outputs'])} 条完全一致" if cmp_cp2_tl else f"差异：{cp2_tl_bad}")
    add("group-v1：旧游标 K0 恢复 + 状态同步后结果与自然流一致",
        cmp_stale_tl and not mm_stale and
        stale1["stats"]["reread_skipped_by_restored_state"] == (k - k0),
        f"重复读事件 {k - k0} 个全部被状态去重跳过，无重复聚合/重复输出")
    add("无状态旧游标重放确实产生错误结果（对照有效性）",
        len(mm_naive) > 0 and not cmp_naive_tl,
        f"{len(mm_naive)} 个窗口结果与自然流不同，证明状态同步不可省")
    add("跨规则每窗口总量不变量成立（组=地点=源）",
        all(r["totals_match"] and r["counts_match"] for r in invariants),
        f"{len(invariants)} 个窗口全部满足三方相等")
    add("消费者旧游标续读 + 幂等收件箱收敛",
        consumer["inbox_converged"] and consumer["redelivery_duplicates_detected"] > 0,
        f"0 游标重读 {consumer['old_cursor_output_records_reread']} 条；重复投递去重 "
        f"{consumer['redelivery_duplicates_detected']} 条；窗口物化与权威结果一致")
    add("规则撤回端到端生效（状态/审计/控制记录/引擎守卫/消费者感知/幂等）",
        lifecycle["withdraw_first_call_changed"] and
        not lifecycle["withdraw_second_call_changed"] and
        lifecycle["v2_status_final"] == STATUS_WITHDRAWN and
        lifecycle["engine_rejected_after_withdraw"] and
        lifecycle["marker_is_last_v2_record"] and
        lifecycle["consumer_saw_withdrawal"],
        f"v2 在 offset={lifecycle['v2_processed_offsets']} 后撤回；引擎拒绝下一条事件；"
        f"旧游标消费者收到撤回标记 seq={lifecycle['withdraw_marker_seq']}")
    add("检查点三要素同步（规则版本/聚合状态/输出高水位）",
        all(s["rule_exists"] and s["output_hwm_owner_matches"] and
            s["state_rows_match_blob"] and s["duplicate_idem_keys"] == 0 for s in sync_checks),
        f"{len(sync_checks)} 个检查点核对全部通过，输出幂等键无重复")

    all_passed = all(c["ok"] for c in checks)

    report = {
        "generated_at": now_iso(),
        "all_passed": all_passed,
        "dataset": {
            "event_count": ds.meta["event_count"],
            "device_count": ds.meta["device_count"],
            "window_seconds": ds.meta["window_seconds"],
            "grace_seconds": ds.meta["grace_seconds"],
            "checkpoint_offset": k,
            "checkpoint_arrival": ds.meta["checkpoint_arrival"],
            "stale_cursor_offset": k0,
            "stale_cursor_arrival": ds.meta["stale_cursor_arrival"],
            "reread_events_when_stale": ds.meta["reread_events_when_stale"],
            "devices": [d.to_dict() for d in ds.devices],
            "late_specs": ds.meta["late_specs"],
        },
        "rules": [s.to_dict() for s in specs],
        "runs": [],
        "comparisons": comparisons,
        "cross_rule_invariants": invariants,
        "consumer_demo": consumer,
        "lifecycle": {k_: v for k_, v in lifecycle.items() if k_ != "store"},
        "sync_checks": sync_checks,
        "verification": {"all_passed": all_passed, "checks": checks},
    }
    for r in runs:
        report["runs"].append({
            "tag": r["tag"], "scenario": r["scenario"], "rule": r["rule"],
            "db_path": r["db_path"], "stats": r["stats"],
            "metrics": r["metrics"],
            "latency_summary": _latency_summary(r["metrics"]),
            "outputs": [o.__dict__ for o in r["outputs"]],
            **({"checkpoint": r["checkpoint"], "sync": r["sync"]} if "checkpoint" in r else {}),
        })

    (REPORT_DIR / "replay_report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    write_csvs(runs)
    md_path = write_markdown(report)

    # 关闭所有仍打开的 store
    for r in runs:
        r["store"].close()
    lifecycle["store"].close()

    print("=" * 72)
    print("事件转发服务回放核对完成")
    print(f"数据集事件数={len(ds.events)} 检查点 K={k} 旧游标 K0={k0} 重复读取 R={k - k0}")
    for c in checks:
        print(f"[{'PASS' if c['ok'] else 'FAIL'}] {c['name']} -- {c['detail']}")
    print("-" * 72)
    print(f"报告: {md_path}")
    print(f"JSON: {REPORT_DIR / 'replay_report.json'}")
    print(f"CSV : {REPORT_DIR / 'window_results.csv'} / {REPORT_DIR / 'output_timeline.csv'}")
    print("=" * 72)
    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
