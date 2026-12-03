"""事件转发服务（event-forwarder）。

旧规则按设备组聚合（group-v1），新规则按地点聚合（loc-v2）。
核心能力：
  * 追加式事件日志（offset 游标）；
  * 事件时间滚动窗口 + 宽限 + 晚到事件修正（CORRECTION）；
  * 规则版本注册 / 发布 / 撤回（withdraw），版本与输出记录逐条绑定；
  * 聚合状态检查点与恢复回放，检查点把规则版本、状态游标、输出日志高水位放在同一事务；
  * 输出日志消费者支持旧游标续读 + 幂等去重；
  * 两组交叉归属设备（组 A/B × 地点东/西）的回放对比与核对报告。

仅依赖 Python 标准库。
"""

__version__ = "1.0.0"

from .model import (  # noqa: F401
    RULE_GROUP_V1, RULE_LOC_V2,
    STATUS_DRAFT, STATUS_PUBLISHED, STATUS_WITHDRAWN,
    KIND_OPEN, KIND_UPDATE, KIND_FINAL, KIND_CORRECTION,
    KIND_RULE_PUBLISHED, KIND_RULE_WITHDRAWN, KIND_STREAM_END,
    WINDOW_SECONDS, GRACE_SECONDS,
)
