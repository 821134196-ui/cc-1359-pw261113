"""命令行入口：

  python -m event_forwarder.cli generate   # 只生成交叉归属数据集
  python -m event_forwarder.cli replay     # 生成数据并运行完整回放核对
"""
from __future__ import annotations

import argparse
import sys

from .dataset import build_dataset
from . import replay as replay_mod


def cmd_generate(_args: argparse.Namespace) -> int:
    ds = build_dataset()
    path = ds.write_files(replay_mod.DATA_DIR)
    print(f"数据集已写入 {path}：{len(ds.events)} 事件 / {len(ds.devices)} 设备")
    print(f"检查点 offset={ds.meta['checkpoint_offset']}，旧游标 offset={ds.meta['stale_cursor_offset']}，"
          f"重复读取量={ds.meta['reread_events_when_stale']}")
    return 0


def cmd_replay(_args: argparse.Namespace) -> int:
    return replay_mod.main()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="event-forwarder",
                                     description="事件转发服务：组/地点双规则、晚到修正、撤回、检查点回放核对")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("generate", help="生成交叉归属回放数据集到 data/replay/")
    sub.add_parser("replay", help="运行自然结束 vs 检查点回放对比并写报告")
    args = parser.parse_args(argv)
    if args.cmd == "generate":
        return cmd_generate(args)
    if args.cmd == "replay":
        return cmd_replay(args)
    parser.error(f"未知命令: {args.cmd}")
    return 2


if __name__ == "__main__":
    sys.exit(main())
