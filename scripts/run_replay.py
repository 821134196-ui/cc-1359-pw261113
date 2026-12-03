#!/usr/bin/env python3
"""便捷入口：从仓库根目录运行完整回放核对。"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from event_forwarder.replay import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
