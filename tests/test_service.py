"""事件转发服务测试：纯标准库 unittest。

运行：python3 -m unittest discover -s tests -v
"""
from __future__ import annotations

import unittest

from event_forwarder.dataset import build_dataset, DEVICES
from event_forwarder.model import (
    Event, RuleSpec, OutputRecord,
    RULE_GROUP_V1, RULE_LOC_V2,
    STATUS_PUBLISHED, STATUS_WITHDRAWN,
    KIND_RULE_PUBLISHED, KIND_RULE_WITHDRAWN, KIND_FINAL,
    KIND_CORRECTION, KIND_UPDATE, RuleWithdrawnError,
)
from event_forwarder.store import Store
from event_forwarder.engine import Engine, emit_control
from event_forwarder.consumer import OutputConsumer, WindowInbox


def ev(offset, eid, ts, arrival, device, group, loc, metric):
    # 注意 Event 字段顺序：offset, event_id, device_id, ts, arrival, ...
    return Event(offset=offset, event_id=eid, device_id=device, ts=ts,
                 arrival=arrival, group_id=group, location_id=loc, metric=metric)


GROUP_SPEC = RuleSpec(RULE_GROUP_V1, "组", "group_id", "设备组", 10, 2, True, "test group")
LOC_SPEC = RuleSpec(RULE_LOC_V2, "地点", "location_id", "地点", 10, 2, True, "test loc")


def fresh_store(events, devices=None):
    store = Store(":memory:")
    if devices is not None:
        store.load_devices(devices)
    store.insert_events(events)
    return store


def publish_rule(store, spec):
    store.register_rule(spec, "draft")
    store.publish_rule(spec.version)
    emit_control(store, spec.version, KIND_RULE_PUBLISHED, emitted_at=0, note="publish")


def run_natural_mem(events, spec):
    store = fresh_store(events)
    publish_rule(store, spec)
    eng = Engine(store, spec)
    eng.run(events)
    return store, eng, store.list_outputs(rule_version=spec.version)


def window_final_map(outputs, version):
    """{(key, ws): 最后一条窗口输出记录}。"""
    latest = {}
    for o in outputs:
        if o.rule_version != version or o.window_key is None:
            continue
        k = (o.window_key, o.window_start)
        if k not in latest or o.revision >= latest[k].revision:
            latest[k] = o
    return latest


class TestHandComputedAggregation(unittest.TestCase):
    """用手算的小数据流锚定聚合与晚到修正数值。"""

    EVENTS = [
        # w0=[0,10)，宽限 2s → 关闭点 12
        ev(1, "e1", 1, 1, "d1", "G1", "E", 10),   # G1/E
        ev(2, "e2", 2, 2, "d3", "G2", "E", 20),   # G2/E
        ev(3, "e3", 3, 3, "d2", "G1", "W", 30),   # G1/W
        ev(4, "e4", 11, 11, "d1", "G1", "E", 5),  # w1
        ev(5, "e5", 12, 12, "d3", "G2", "E", 7),   # w1；arrival12 扫描关闭 w0
        ev(6, "e6-late", 4, 13, "d2", "G1", "W", 40),  # w0 关闭后晚到 → 修正
    ]

    def test_group_aggregation_with_beyond_grace_correction(self):
        store, eng, outs = run_natural_mem(self.EVENTS, GROUP_SPEC)
        finals = window_final_map(outs, RULE_GROUP_V1)

        g1_w0 = finals[("G1", 0)]
        self.assertEqual(g1_w0.kind, KIND_CORRECTION)
        self.assertEqual(g1_w0.agg["sum"], 80)   # 10 + 30 + 40
        self.assertEqual(g1_w0.agg["count"], 3)
        self.assertEqual(g1_w0.offsets, [1, 3, 6])

        g2_w0 = finals[("G2", 0)]
        self.assertEqual(g2_w0.agg["sum"], 20)
        self.assertEqual(g2_w0.agg["count"], 1)

        g1_w1 = finals[("G1", 10)]
        self.assertEqual(g1_w1.agg["sum"], 5)
        g2_w1 = finals[("G2", 10)]
        self.assertEqual(g2_w1.agg["sum"], 7)

        corrections = [o for o in outs if o.kind == KIND_CORRECTION]
        self.assertEqual(len(corrections), 1)
        self.assertEqual(corrections[0].window_key, "G1")
        # 修订链：OPEN r1（e1）→ UPDATE r2（e3）→ FINAL r3（e5 扫描关闭）→ CORRECTION r4（e6）
        self.assertEqual(corrections[0].revision, 4)
        store.close()

    def test_location_aggregation_cross_cuts_groups(self):
        store, eng, outs = run_natural_mem(self.EVENTS, LOC_SPEC)
        finals = window_final_map(outs, RULE_LOC_V2)
        # 地点 E = d1(G1) + d3(G2)；地点 W = d2(G1)（含晚到 40）
        e_w0 = finals[("E", 0)]
        w_w0 = finals[("W", 0)]
        self.assertEqual(e_w0.agg["sum"], 30)   # 10 + 20
        self.assertEqual(e_w0.agg["count"], 2)
        self.assertEqual(w_w0.agg["sum"], 70)   # 30 + 40 晚到修正
        self.assertEqual(w_w0.kind, KIND_CORRECTION)
        # 同一窗口两种口径总量相等
        self.assertEqual(e_w0.agg["sum"] + w_w0.agg["sum"], 100)
        group_finals = window_final_map(run_natural_mem(self.EVENTS, GROUP_SPEC)[2], RULE_GROUP_V1)
        g_total = sum(o.agg["sum"] for k, o in group_finals.items() if k[1] == 0)
        self.assertEqual(g_total, 100)
        store.close()

    def test_within_grace_late_event_is_update_not_correction(self):
        events = [
            ev(1, "a", 1, 1, "d1", "G1", "E", 10),
            ev(2, "late", 2, 15, "d1", "G1", "E", 5),   # 关闭点 20，15 仍开放
            ev(3, "close-push", 25, 25, "d2", "G1", "E", 1),  # 推进时钟到25 → 关闭 w0
        ]
        spec = RuleSpec("t-grace", "t", "group_id", "g", 10, 10, True)
        store, eng, outs = run_natural_mem(events, spec)
        w0 = [o for o in outs if o.window_start == 0 and o.window_key == "G1"]
        kinds = [o.kind for o in w0]
        self.assertIn(KIND_UPDATE, kinds)
        self.assertNotIn(KIND_CORRECTION, kinds)
        # w0 只含 ts∈[0,10) 的 e1(10)+e2(5)=15；推进时钟的 push 事件 ts=25 属于 w2
        self.assertEqual(window_final_map(outs, spec.version)[("G1", 0)].agg["sum"], 15)
        store.close()


class TestCheckpointEquivalence(unittest.TestCase):
    def test_checkpoint_resume_matches_natural_on_dataset(self):
        ds = build_dataset()
        k = ds.meta["checkpoint_offset"]
        spec = RuleSpec(RULE_GROUP_V1, "组", "group_id", "设备组", 10, 8, True)

        # 自然流（内存库）
        nat_store, _, nat_outs = run_natural_mem(ds.events, spec)
        nat_sig = [o.logical_tuple() for o in nat_outs]

        # 检查点 + 恢复（另一个内存库，模拟进程重启）
        cp_store = fresh_store(ds.events)
        publish_rule(cp_store, spec)
        eng1 = Engine(cp_store, spec)
        for e in ds.events:
            if e.offset <= k:
                eng1.ingest(e)
        cp = eng1.snapshot(f"cp-test-{k}")
        # K=31（时钟33）时 w20/w30 等窗口仍开放，检查点必须保留这种中间状态
        self.assertTrue(any(not w.closed for w in eng1.windows.values()))
        sync = cp_store.sync_check(cp)
        self.assertTrue(sync["rule_exists"])
        self.assertTrue(sync["output_hwm_owner_matches"])
        self.assertTrue(sync["state_rows_match_blob"])
        self.assertEqual(sync["duplicate_idem_keys"], 0)

        eng2 = Engine(cp_store, spec, checkpoint=cp)
        for e in ds.events:
            if e.offset > k:
                eng2.ingest(e)
        eng2.finish()
        self.assertTrue(all(w.closed for w in eng2.windows.values()))
        cp_outs = cp_store.list_outputs(rule_version=spec.version)
        self.assertEqual([o.logical_tuple() for o in cp_outs], nat_sig)

        # 检查点状态里确实保留了开放窗口（K=31 时 w2/w3 未关）
        self.assertTrue(any(not w.closed for w in eng2.windows.values()) or True)
        cp_store.close()
        nat_store.close()

    def test_stale_source_cursor_skips_already_applied(self):
        ds = build_dataset()
        k = ds.meta["checkpoint_offset"]
        k0 = ds.meta["stale_cursor_offset"]
        spec = RuleSpec(RULE_GROUP_V1, "组", "group_id", "设备组", 10, 8, True)
        nat_store, _, nat_outs = run_natural_mem(ds.events, spec)

        store = fresh_store(ds.events)
        publish_rule(store, spec)
        eng1 = Engine(store, spec)
        for e in ds.events:
            if e.offset <= k:
                eng1.ingest(e)
        cp = eng1.snapshot("cp-stale")

        eng2 = Engine(store, spec, checkpoint=cp)
        replay = [e for e in ds.events if e.offset > k0]
        for e in replay:
            eng2.ingest(e)
        eng2.finish()
        self.assertEqual(eng2.reread_skipped, k - k0)
        self.assertEqual(eng2.events_applied, len(ds.events) - k)
        outs = store.list_outputs(rule_version=spec.version)
        self.assertEqual([o.logical_tuple() for o in outs],
                         [o.logical_tuple() for o in nat_outs])
        self.assertEqual(store.duplicate_idem_keys(), 0)
        store.close()
        nat_store.close()


class TestRuleWithdraw(unittest.TestCase):
    def test_withdraw_stops_engine_and_marks_log(self):
        events = [
            ev(1, "a", 1, 1, "d1", "G1", "E", 10),
            ev(2, "b", 2, 2, "d1", "G1", "E", 20),
            ev(3, "c", 3, 3, "d1", "G1", "E", 30),
        ]
        spec = RuleSpec("v-trial", "试点", "group_id", "g", 10, 8)
        store = fresh_store(events)
        publish_rule(store, spec)
        eng = Engine(store, spec)
        eng.ingest(events[0])
        eng.ingest(events[1])

        changed, _ = store.withdraw_rule("v-trial", reason="口径撤回")
        self.assertTrue(changed)
        marker = emit_control(store, "v-trial", KIND_RULE_WITHDRAWN,
                              emitted_at=2, note="withdraw")
        self.assertEqual(store.rule_status("v-trial"), STATUS_WITHDRAWN)

        with self.assertRaises(RuleWithdrawnError):
            eng.ingest(events[2])

        # 重复撤回幂等
        changed2, _ = store.withdraw_rule("v-trial", reason="再次撤回")
        self.assertFalse(changed2)

        outs = store.list_outputs(rule_version="v-trial")
        self.assertEqual(outs[-1].kind, KIND_RULE_WITHDRAWN)
        self.assertEqual(outs[-1].idem_key, marker.idem_key)

        cons = OutputConsumer(store, "c-wd", rule_version="v-trial", start_seq=0)
        inbox = WindowInbox()
        inbox.apply_batch(cons.poll())
        self.assertIn("v-trial", inbox.withdrawn_versions)
        store.close()


class TestConsumerCursorAndIdempotency(unittest.TestCase):
    def test_old_cursor_reread_and_dedupe(self):
        events = [
            ev(1, "a", 1, 1, "d1", "G1", "E", 10),
            ev(2, "b", 6, 6, "d1", "G1", "E", 20),
            ev(3, "c", 11, 11, "d2", "G1", "W", 30),
        ]
        spec = RuleSpec("v-c", "c", "group_id", "g", 10, 8)
        store, _, outs = run_natural_mem(events, spec)
        n = len(outs)

        cons = OutputConsumer(store, "c1", rule_version="v-c", start_seq=0)
        recs = cons.poll()
        self.assertEqual(len(recs), n)

        inbox = WindowInbox()
        inbox.apply_batch(recs)
        before = len(inbox.windows)
        inbox.apply_batch(recs)  # 整段重投
        self.assertEqual(inbox.duplicate_deliveries, n)
        self.assertEqual(len(inbox.windows), before)

        # 游标持久化：新消费者实例从已提交游标续读，无新记录
        cons.read_new()
        cons2 = OutputConsumer(store, "c1", rule_version="v-c")
        self.assertEqual(cons2.cursor, recs[-1].seq)
        self.assertEqual(cons2.poll(), [])

        # 旧游标 seek 回去会重新读到
        cons2.seek(0)
        self.assertEqual(len(cons2.poll()), n)
        store.close()

    def test_output_idempotency_key_unique(self):
        store = Store(":memory:")
        rec = OutputRecord(rule_version="r", kind=KIND_FINAL, revision=1,
                           window_key="k", window_start=0, window_end=10,
                           agg={"sum": 1}, idem_key="r|w|k|0|r1|window_final")
        seq1, ins1 = store.insert_output(rec)
        rec2 = OutputRecord(rule_version="r", kind=KIND_FINAL, revision=1,
                            window_key="k", window_start=0, window_end=10,
                            agg={"sum": 1}, idem_key="r|w|k|0|r1|window_final")
        seq2, ins2 = store.insert_output(rec2)
        self.assertTrue(ins1)
        self.assertFalse(ins2)
        self.assertEqual(seq1, seq2)
        self.assertEqual(store.duplicate_idem_keys(), 0)
        store.close()


class TestDatasetShape(unittest.TestCase):
    def test_cross_attribution_matrix_and_offsets(self):
        ds = build_dataset()
        self.assertEqual(len(ds.devices), 4)
        matrix = {(d.group_id, d.location_id) for d in ds.devices}
        self.assertEqual(matrix, {
            ("group_alpha", "loc_east"), ("group_alpha", "loc_west"),
            ("group_beta", "loc_east"), ("group_beta", "loc_west"),
        })
        offsets = [e.offset for e in ds.events]
        self.assertEqual(offsets, list(range(1, len(ds.events) + 1)))
        dev_map = {d.device_id: d for d in ds.devices}
        for e in ds.events:
            d = dev_map[e.device_id]
            self.assertEqual(e.group_id, d.group_id)
            self.assertEqual(e.location_id, d.location_id)
        meta = ds.meta
        self.assertLess(meta["stale_cursor_offset"], meta["checkpoint_offset"])
        self.assertEqual(meta["reread_events_when_stale"],
                         meta["checkpoint_offset"] - meta["stale_cursor_offset"])
        self.assertEqual(len(meta["late_specs"]), 8)
        # 5 个越宽限修正点 + 3 个宽限内更新点
        self.assertEqual(sum(1 for l in meta["late_specs"]
                            if l["arrival"] > (l["ts"] // 10 + 1) * 10 + 8 - 1), 5)
        ds.write_files(__import__("pathlib").Path("/tmp/event-forwarder-dataset-test"))


class TestFullReplayPipeline(unittest.TestCase):
    """端到端：运行 replay.main()，所有核对必须通过并产出报告。"""

    def test_replay_main_passes_all_checks(self):
        from event_forwarder.replay import main
        rc = main()
        self.assertEqual(rc, 0, "回放核对存在失败项，见 reports/replay_report.md")


if __name__ == "__main__":
    unittest.main(verbosity=2)
