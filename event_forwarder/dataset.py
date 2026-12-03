"""确定性回放数据集。

设备归属是「两组 × 两地点」的交叉矩阵：
                     loc_east(华东·上海)   loc_west(华西·成都)
  group_alpha(设备组A)  dev-gA-lE          dev-gA-lW
  group_beta (设备组B)  dev-gB-lE          dev-gB-lW
即每个设备组跨两个地点、每个地点含两个设备组的设备 —— 旧规则按组聚合与
新规则按地点聚合会得到不同的窗口键分布，但同一窗口的全量合计相等。

事件流按 (arrival, ts, device_id) 排序后分配 offset（摄入顺序），
事件时间 ts 与到达时钟 arrival 分离，以便制造乱序/晚到。
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .model import Device, Event, WINDOW_SECONDS, GRACE_SECONDS
# (device_id, 事件时间 ts, 到达时钟 arrival, metric, 标签)
LateSpec = tuple[str, int, int, int, str]

DEVICES: list[Device] = [
    Device("dev-gA-lE", "group_alpha", "设备组A", "loc_east", "华东·上海"),
    Device("dev-gA-lW", "group_alpha", "设备组A", "loc_west", "华西·成都"),
    Device("dev-gB-lE", "group_beta", "设备组B", "loc_east", "华东·上海"),
    Device("dev-gB-lW", "group_beta", "设备组B", "loc_west", "华西·成都"),
]

DEVICE_INDEX = {d.device_id: i for i, d in enumerate(DEVICES)}

# 常规心跳：每台设备 15 个点，t = 1,6,11,...,71（每 10s 窗口约 2 个/设备）。
# 到达延迟 0..3s，由 (设备序, k) 确定性决定。
REGULAR_K = 15

# 额外尾部事件（w7 内 t=76，四台各一）。
TAIL_T = 76

# 显式「关闭推送」事件：在目标窗口宽限到期点上推进处理时钟，
# 保证对应窗口在脚本化晚到事件之前自然关闭。
PUSHERS: list[LateSpec] = [
    ("dev-gA-lE", 16, 18, 7, "pusher-w0-close@18"),   # w0 end10+grace8=18
    ("dev-gA-lE", 36, 38, 7, "pusher-w2-close@38"),   # w2 end30+8=38
    ("dev-gA-lE", 56, 58, 7, "pusher-w4-close@58"),   # w4 end50+8=58
    ("dev-gA-lE", 68, 78, 14, "pusher-w6-close@78"),  # w6 end70+8=78（事件本身属 w6）
    ("dev-gA-lE", 78, 90, 12, "pusher-w7-close@90"),   # w7 end80+8=88
]

# 脚本化晚到/乱序事件：
#  arrival 超过窗口关闭点 => 窗口已 FINAL，到达后产生 CORRECTION；
#  arrival 在关闭点之前     => 窗口仍 OPEN，宽限内并入产生 UPDATE。
LATE_EVENTS: list[LateSpec] = [
    ("dev-gA-lW", 3, 20, 50, "L1-w0-after-close-correction"),   # 关闭点18，到达20
    ("dev-gB-lW", 13, 27, 40, "L2-w1-within-grace-update"),   # 关闭点28，到达27
    ("dev-gA-lE", 23, 40, 60, "L3-w2-after-close-correction"),  # 关闭点38，到达40
    ("dev-gB-lE", 33, 45, 35, "L4-w3-within-grace-update"),   # 关闭点48，到达45
    ("dev-gA-lW", 43, 60, 70, "L5-w4-after-close-correction"),  # 关闭点58，到达60
    ("dev-gB-lW", 53, 63, 45, "L6-w5-within-grace-update"),   # 关闭点68，到达63
    ("dev-gA-lE", 63, 80, 55, "L7-w6-after-close-correction"),  # 关闭点78，到达80
    ("dev-gB-lE", 73, 95, 80, "L8-w7-after-close-correction"),  # 关闭点88，到达95
]

# 检查点与旧游标按「到达时钟」选边界（在 build_dataset 中换算成 offset）。
CHECKPOINT_ARRIVAL = 35   # K：处理到 arrival<=35 的最后一个事件（w2/w3 仍开）
STALE_CURSOR_ARRIVAL = 15  # K0：旧游标，明显早于检查点


@dataclass
class Dataset:
    devices: list[Device]
    events: list[Event]
    meta: dict[str, Any]

    def write_files(self, out_dir: str | Path) -> Path:
        out = Path(out_dir)
        out.mkdir(parents=True, exist_ok=True)
        (out / "devices.json").write_text(
            json.dumps([d.to_dict() for d in self.devices], ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        with (out / "events.jsonl").open("w", encoding="utf-8") as f:
            for e in self.events:
                f.write(json.dumps({
                    "offset": e.offset, "event_id": e.event_id, "ts": e.ts,
                    "arrival": e.arrival, "device_id": e.device_id,
                    "group_id": e.group_id, "location_id": e.location_id,
                    "metric": e.metric,
                }, ensure_ascii=False) + "\n")
        (out / "meta.json").write_text(
            json.dumps(self.meta, ensure_ascii=False, indent=2), encoding="utf-8")
        return out


def _raw_records() -> list[dict[str, Any]]:
    raw: list[dict[str, Any]] = []
    for di, d in enumerate(DEVICES):
        for k in range(REGULAR_K):
            t = 1 + 5 * k
            delay = (2 * di + k) % 4
            raw.append({
                "device_id": d.device_id, "ts": t, "arrival": t + delay,
                "metric": 10 + di * 5 + (k % 3), "tag": f"regular-{d.device_id}-k{k}",
            })
        # 尾部 t=76 事件
        raw.append({
            "device_id": d.device_id, "ts": TAIL_T,
            "arrival": TAIL_T + (di % 3), "metric": 11 + di,
            "tag": f"tail-{d.device_id}",
        })
    for device_id, t, arr, metric, tag in PUSHERS + LATE_EVENTS:
        raw.append({
            "device_id": device_id, "ts": t, "arrival": arr,
            "metric": metric, "tag": tag,
        })
    raw.sort(key=lambda r: (r["arrival"], r["ts"], r["device_id"], r["tag"]))
    return raw


def build_dataset() -> Dataset:
    raw = _raw_records()
    dev_map = {d.device_id: d for d in DEVICES}
    events: list[Event] = []
    for idx, r in enumerate(raw, start=1):
        d = dev_map[r["device_id"]]
        events.append(Event(
            offset=idx,
            event_id=f"evt-{idx:04d}",
            ts=r["ts"], arrival=r["arrival"],
            device_id=d.device_id, group_id=d.group_id, location_id=d.location_id,
            metric=r["metric"],
        ))

    def offset_at_arrival(arrival_bound: int) -> int:
        offsets = [e.offset for e in events if e.arrival <= arrival_bound]
        return max(offsets) if offsets else 0

    k_cp = offset_at_arrival(CHECKPOINT_ARRIVAL)
    k0_stale = offset_at_arrival(STALE_CURSOR_ARRIVAL)

    # 记录脚本事件最终落在哪个 offset，便于报告核对。
    tag_to_offset: dict[str, int] = {}
    for r, e in zip(raw, events):
        tag_to_offset[r["tag"]] = e.offset

    meta = {
        "window_seconds": WINDOW_SECONDS,
        "grace_seconds": GRACE_SECONDS,
        "event_count": len(events),
        "device_count": len(DEVICES),
        "checkpoint_arrival": CHECKPOINT_ARRIVAL,
        "checkpoint_offset": k_cp,
        "stale_cursor_arrival": STALE_CURSOR_ARRIVAL,
        "stale_cursor_offset": k0_stale,
        "reread_events_when_stale": k_cp - k0_stale,
        "late_specs": [
            {"tag": tag, "device_id": did, "ts": t, "arrival": a, "metric": m,
             "offset": tag_to_offset[tag]}
            for did, t, a, m, tag in LATE_EVENTS
        ],
        "pusher_specs": [
            {"tag": tag, "device_id": did, "ts": t, "arrival": a, "metric": m,
             "offset": tag_to_offset[tag]}
            for did, t, a, m, tag in PUSHERS
        ],
        "attribution_matrix": [
            {"device_id": d.device_id, "group_id": d.group_id, "location_id": d.location_id}
            for d in DEVICES
        ],
    }
    return Dataset(devices=DEVICES, events=events, meta=meta)


if __name__ == "__main__":
    ds = build_dataset()
    print(json.dumps(ds.meta, ensure_ascii=False, indent=2))
