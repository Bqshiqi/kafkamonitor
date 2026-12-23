# ADR 0031：告警目标键与指标元数据统一（AlertTargetKey / AlertMetricCatalog）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`AlertEngineService` 内联了两组重复策略：一是 `aggKey`（`|` 拼接，落库 `alert_event.agg_key`）
与 `breachKey`（`:` 拼接，仅内存 `breachStart`）逐字段拼接，且静默清理在 :158 另硬编码
`rule.getId() + ":"` 前缀；二是 `resolveValue` 与 `metricLabel` 各有一份 8 case 字符串 `switch`
（6 个读 `metricsSnapshotStore`、2 个读 `brokerNodeRepository`）。键格式与取数/文案均无法脱离
Spring Service 直接单测，新增指标需同步改两处 switch。

## 决定

1. 新建 `service/alert/AlertTargetKey` 纯 Java `record (ruleId, cluster, String topic, String group)`：
   - `of(...)` 与紧凑构造器将 null 字段规范化为 `""`；
   - `aggKey()` 返回 `ruleId|cluster|topic|group`，`breachKey()` 返回 `ruleId:cluster:topic:group`，
     与旧实现逐字节一致；
   - `silencePrefix(ruleId)` 统一静默清理使用的 `ruleId + ":"` 前缀。
2. 新建 `service/alert/AlertMetricCatalog` 纯元数据枚举：8 个大写 `metricType` →
   `(label, DataSource, metricKey)`，`DataSource` 为 `SNAPSHOT` / `BROKER`；提供静态
   `label(type)`（未知原样返回 type）、`source(type)`（未知返回 null）、`metricKey(type)`。
   `CONSUMPTION_DROP` 不进 catalog。
3. `AlertEngineService` 改调 typed 键与 catalog：目标循环中一次构造 `AlertTargetKey` 供
   `breachKey`/`aggKey`/`handleFiring` 使用；静默清理改调 `silencePrefix`；`metricLabel`
   改调 `AlertMetricCatalog.label`；`resolveValue` 按 `source` 分支通用读取（SNAPSHOT 按
   `metricKey` 读快照，BROKER 走 `brokerNodeRepository` 的两个 typed enum 聚合特例），
   未知返回 null；移除 Engine 的两个私有双键拼接方法与双 8-case 字符串 switch。
4. 新增 `AlertTargetKeyTest` 与 `AlertMetricCatalogTest` 纯单测，覆盖格式、null→""、
   静默前缀、8 case 元数据与未知/CONSUMPTION_DROP 回退。

## 为什么

把键拼接与指标元数据沉淀为无 IO、无 Spring 依赖的值对象/目录，消除双 switch 与硬编码前缀，
使新增指标只改一处元数据，并让键与文案可脱离容器回归断言。

## 边界

- **DB 契约不变**：`aggKey` 格式、`alert_event.agg_key VARCHAR(320)` 索引与 FIRING 聚合/
  恢复判定完全保持；`breachKey` 仍只作内存键；静默前缀输出与旧 `rule.getId() + ":"` 一致。
- **CONSUMPTION_DROP 分派保留**：仍由 `resolveTargets`/`resolveDropTargets` 按 `DeclineHit`
  处理，其文案常量留在 Engine 的 drop 分支，不进 catalog。
- **文案漂移不修**：`REBALANCE_ACTIVE` / `DISK_USAGE` 与前端 `alerts.html` 的文案差异保持原样。
- **MetricsCatalog 不复用**：`metrics/MetricsCatalog` 是写端与 Store 的小写快照指标目录
  （ADR 0003），与告警的大写 `metricType` 不同命名空间；本目录仅以字面量记录快照读取 key，
  Engine 不再静态导入 `MetricsCatalog` 的指标常量（仅沿用维度键 `clusterKey()`）。
- **不改** `AlertEvaluator` 契约、HTTP/DB schema、ADR 0001-0030、GLOSSARY.md、
  第六轮 #1-#6 已有改动、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
