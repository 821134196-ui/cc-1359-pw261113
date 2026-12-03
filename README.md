# 事件转发服务：设备组 → 地点的规则迁移与回放核对

一套纯 Python 标准库实现的事件转发/聚合服务，针对同一批**交叉归属**设备，
对比旧规则（按设备组聚合 `group-v1`）与新规则（按地点聚合 `loc-v2`），
并覆盖：开放窗口的晚到事件、规则发布撤回、消费者旧游标续读、
规则版本 / 聚合状态 / 输出日志的事务化同步，以及
「旧窗口自然结束」与「保存状态再回放」的逐窗口核对。

## 快速运行

```bash
# 全部单元/集成测试（10 个，含端到端回放核对）
python3 -m unittest discover -s tests -v

# 生成数据集 + 运行全部回放场景 + 写出报告（退出码 0 表示 11 项核对全过）
python3 -m event_forwarder.replay
# 等价入口：python3 scripts/run_replay.py
# 只重新生成数据集：python3 -m event_forwarder.cli generate
```

产物：

- `reports/replay_report.md` — 人读核对报告（每窗口结果、延迟对照、重复读取量、撤回演练）
- `reports/replay_report.json` — 机读完整结果（含每条输出逻辑签名）
- `reports/window_results.csv` — 6 个运行 × 每窗口最终指标
- `reports/output_timeline.csv` — 全部输出记录时间线（544 行）
- `data/replay/` — 确定性数据集（`devices.json` / `events.jsonl` / `meta.json`）
- `runtime/runs/*.db` — 各场景 SQLite 库（事件日志、规则表、输出日志、检查点、消费者游标）

## 目录结构

```
event_forwarder/
  model.py     # Device/Event/RuleSpec/OutputRecord/Checkpoint 与全部常量、幂等键
  store.py     # SQLite 存储：源事件日志、规则注册表+审计、输出日志、检查点、消费者游标
  engine.py    # 窗口聚合引擎：水位/宽限关闭、晚到修正、修订链、检查点快照与恢复、撤回守卫
  consumer.py  # OutputConsumer（持久化游标/旧游标 seek）+ WindowInbox（幂等物化）
  dataset.py   # 交叉归属设备 + 脚本化晚到/推送事件的确定性生成器
  replay.py    # 回放矩阵、比对、指标、JSON/MD/CSV 报告、11 项核对
  cli.py       # generate / replay 命令
tests/test_service.py  # 手写锚定数值 + 检查点等价 + 撤回 + 游标幂等 + 全量回放
scripts/run_replay.py  # 仓库根便捷入口
```

## 领域模型与时间语义

- 事件带两个时钟：`ts`（事件时间，相对场景起点秒）与 `arrival`（模拟到达/处理时钟，
  随日志 offset 单调不减）。源日志是追加表 `source_events(offset PK)`，offset 即源游标。
- 窗口：`[ws, we)` 等宽 10s 滚动窗口，按事件时间对齐；宽限 `grace=8s`。
- 关闭策略（确定性、可回放）：每处理一个事件后推进处理时钟 `clock=max(clock, arrival)`，
  所有满足 `clock >= we + grace` 的开放窗口自然关闭，发 `window_final`。
- 晚到事件分两种：
  - **宽限内**（到达已越过 `we` 但窗口尚未到关闭点）：并入状态，发 `window_update`，修订号 +1；
  - **关闭后**（窗口已 `final`）：仍折叠进累加器，发 `window_correction`，修订号继续 +1，
    输出日志保留完整修订链，下游可 upsert 到最新值。
- 每条窗口输出的幂等键为 `{rule_version}|w|{window_key}|{ws}|r{revision}|{kind}`，
  落库 `UNIQUE` + `INSERT OR IGNORE`；回放、旧游标重读、重复投递都不会产生重复结果。
- 输出延迟指标：`latency_to_end = emitted_at - we`（相对窗口结束点）。
  关闭记录的该值即「窗口结束后多久发出最终结果」（本数据集中为 8–10s，等于宽限+到达 skew）；
  修正记录另有自己的延迟（最大 15s）。真实墙钟耗时也按运行记录（受 SQLite 逐记录提交影响，
  仅作开销参考，不作为逻辑延迟）。

## 规则版本、撤回与三方同步

- `rules` 表保存不可变 `RuleSpec`（版本、聚合键、窗口/宽限参数、状态），
  `rule_audit` 记录 `register/publish/withdraw` 审计。
- 预置两版规则：`group-v1`（键 `group_id`：`group_alpha`/`group_beta`，旧规则）、
  `loc-v2`（键 `location_id`：`loc_east`/`loc_west`，新规则）。
- **撤回**：`Store.withdraw_rule(version, reason)` 把状态置 `withdrawn`（幂等，重复调用返回
  `changed=False` 且不重复写标记），随后向输出日志写 `rule_withdrawn` 控制记录；
  `Engine.ingest` 在处理每个事件前检查规则状态，撤回后立即抛 `RuleWithdrawnError` 拒绝继续。
  旧游标消费者读输出流时会收到该标记并在 `WindowInbox.withdrawn_versions` 中感知。
- **检查点同步**：`Engine.snapshot(cp_id)` 在**一个 SQLite 事务**内写
  `checkpoints` 主行（规则版本、`source_offset`、输出日志 seq 高水位 `output_hwm`、
  clock/max_ts、完整窗口状态 Blob）与 `window_states` 明细，并把高水位之前的输出前缀
  `checkpoint_id` 绑定到该检查点。用 `Checkpoint` 重建 `Engine` 即从同一状态续跑。
  `Store.sync_check(cp)` 校验：规则存在、高水位行归属该规则、状态表行数与 Blob 窗口数一致、
  幂等键无重复。

## 交叉归属数据集（两组 × 两地点）

| 设备 | 设备组（v1 键） | 地点（v2 键） |
|---|---|---|
| `dev-gA-lE` | group_alpha（设备组A） | loc_east（华东·上海） |
| `dev-gA-lW` | group_alpha（设备组A） | loc_west（华西·成都） |
| `dev-gB-lE` | group_beta（设备组B） | loc_east（华东·上海） |
| `dev-gB-lW` | group_beta（设备组B） | loc_west（华西·成都） |

每台设备 15 个常规心跳 + 尾部事件，外加 5 个显式「关闭推送」事件和 8 个脚本晚到事件，
共 **77** 个事件、8 个窗口。晚到脚本故意覆盖两种路径：

- 5 个越宽限修正：L1(w0→group_alpha/loc_west)、L3(w20→alpha/east)、
  L5(w40→alpha/west)、L7(w60→alpha/east)、L8(w70→beta/east)；
- 3 个宽限内更新：L2(w10→beta/west)、L4(w30→beta/east)、L6(w50→beta/west)。

检查点边界 K=offset **31**（到达时钟 ≤35s，此时 w20/w30 仍开放、其后还有 6 个脚本晚到事件）；
旧游标 K0=offset **12**（到达时钟 ≤15s）；K0..K 之间共 **19** 个事件。

## 回放矩阵与核对结论（本次实测）

| 运行 | 说明 | 输出数 | 与自然流时间线 | 窗口结果不一致 | 源事件重复读取 |
|---|---|---:|---|---:|---:|
| `group-v1-natural` | 旧规则单遍自然结束（基线） | 93 | — | — | 0 |
| `group-v1-checkpoint` | K=31 保存状态→新引擎恢复→续跑 | 93 | **逐记录完全一致** | 0 | 0（精确从 32 续读） |
| `group-v1-stale-cursor` | 恢复 K 状态但拿 K0=12 旧源游标续读 | 93 | **完全一致** | 0 | **19**（offset 13..31 物理重读，被状态判重跳过 `reread_skipped=19`） |
| `group-v1-naive-stale` | 反面对照：无状态、直接用 K0 重放尾部 65 事件 | 79 | 不一致 | **19 个窗口项**（含整窗 `group_beta@0` 缺失） | 65 |
| `loc-v2-natural` | 新规则地点聚合自然结束 | 93 | — | — | 0 |
| `loc-v2-checkpoint` | 新规则同样的检查点恢复 | 93 | **逐记录完全一致** | 0 | 0 |

其他核对结果（`reports/replay_report.json` 中 11 项检查全部 `PASS`）：

- 每条规则各产生 5 条 `window_correction` 与 3 条宽限内 `window_update`；
- 两条规则的逐窗口关闭延迟与末次输出延迟在自然/检查点运行间 **Δ 全为 0**
  （逻辑发射时刻由相同数据与状态决定，检查点/恢复不引入额外逻辑延迟）；
- 8 个窗口全部满足不变量：`group-v1 合计 == loc-v2 合计 == 源事件 metric 合计`
  （事件数同样相等），而组口径与地点口径的键分布明显不同（交叉归属的直接体现）；
- 输出消费者用 0 号旧游标重读 group-v1 全量 **93** 条；整段重复投递后幂等收件箱
  识别 **93** 条重复，物化的 16 个窗口与权威结果完全一致；中间游标 seq=47 重读 46 条；
  游标持久化后新实例续读为 0 条新记录；
- 撤回演练：loc-v2 处理到 offset=31 后撤回，首次撤回生效、重复撤回幂等；
  引擎拒绝 offset=32；`rule_withdrawn` 标记（seq=130）是 v2 流最后一条；
  0 号旧游标消费者重读 v2 的 37 条记录并感知撤回；
- 3 个检查点的 `sync_check` 全部通过（规则版本/高水位归属/状态行数/幂等键）。

## 作为库使用（最小示例）

```python
from event_forwarder.dataset import build_dataset
from event_forwarder.model import RuleSpec, RULE_GROUP_V1, KIND_RULE_PUBLISHED
from event_forwarder.store import Store
from event_forwarder.engine import Engine, emit_control
from event_forwarder.consumer import OutputConsumer, WindowInbox

ds = build_dataset()
store = Store("runtime/service.db")          # 或 ":memory:"
store.load_devices(ds.devices)
store.insert_events(ds.events)

rule = RuleSpec(RULE_GROUP_V1, "旧规则·按设备组聚合", "group_id", "设备组")
store.register_rule(rule, "draft")
store.publish_rule(rule.version)
emit_control(store, rule.version, "rule_published", emitted_at=0)

engine = Engine(store, rule)
engine.run(ds.events)                        # 或逐事件 ingest + 中途 snapshot()
cp = engine.snapshot("cp-off31")             # 原子保存 版本+状态+游标+输出高水位

# 消费者从旧游标续读，幂等物化
consumer = OutputConsumer(store, "my-consumer", rule_version=rule.version, start_seq=0)
inbox = WindowInbox()
inbox.apply_batch(consumer.poll())
```

## 设计取舍与边界

- 时间推进使用**模拟到达时钟 + 宽限**而非完整 watermark/allowed-lateness 框架，
  目的是让回放完全确定、边界可脚本化核对；引擎的关闭/修正/修订语义与真实
  watermark + allowed lateness 等价可迁移。
- 聚合函数为 `sum/count/max` 并保留每设备分项与全部贡献 offset（用于结果指纹核对）；
  扩展其他聚合可在 `WindowState.agg()` 中增加。
- 存储用 SQLite 单库保证三类数据的事务一致性；输出日志为追加表 + 幂等键，
  适合作为转发下游的重放源；消费者游标按 `(consumer_id)` 持久化。
- 本仓库不依赖第三方包，Python 3.11 标准库即可运行。
