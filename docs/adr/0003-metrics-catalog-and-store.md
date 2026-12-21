# 0003 指标名称与读取收敛为单一 MetricsCatalog / MetricsSnapshotStore

- 状态：已接受
- 日期：2026-12-21

## 上下文

metricType 字符串与维度键前缀（`cluster` / `topic-` / `group-` / `broker-`）散落在写入端
`MetricsCollectorService` 与四个读取端（Overview、AlertEngine、Inspection、Telemetry）中。
每个 reader 各自手写 latest / range / windowMax 聚合，既有重复代码，也容易在前缀与类型名上漂移。
`TelemetryModule` 还残留一处对从未写入的 `end_offset` 的读取，使 `estimatedMsgRate` 恒为 0。
实体注释与 V6 迁移 SQL 注释则列着 `bytes_in/bytes_out/tcp_connections` 这类从未落库的字段。

## 决定

1. 新建 `MetricsCatalog`：作为 metricType 常量的唯一权威来源，并提供 `clusterKey()` /
   `topicKey()` / `groupKey()` / `brokerKey()` / `topicNameFromKey()`。前缀格式保持原样。
2. 新建 `MetricsSnapshotStore`（`@Service`）：统一 `latestLong` / `latestDouble` / `latestInt`
   / `latestDoubleOrNull` / `range` / `windowMax` / `greaterThanRange`。聚合算法集中在 Store，
   不引入 `Clock` / `now`，时间窗口由调用方传入；不做进程内缓存。
3. 四个 reader 删除手写 helper，改用 Catalog 常量与 Store getter；public 方法签名与返回 Map 的 key 不变。
   Telemetry 的 `end_offset` 孤儿读取改为 `topic_msg_rate`。
4. 写入端所有 `saveMetric` 的 type/key 改用 Catalog 常量与方法，行为不变。
5. 只清理实体注释与 V6 SQL 注释中的文档漂移；不改 DB schema，不删 `isr_ratio` 写入。

## 为什么

同一个字符串在写端与多个读端各写一遍，任何一处改动都会造成静默的「写无从读」。
把名称、键构造与聚合集中后，读端只表达「取哪个指标、哪个窗口」，不再重复实现查询与归并。
`latestDoubleOrNull` 保留「无数据」语义，供巡检区分「采集失败」与「值为 0」。

## 考虑过的方案

- **只在 reader 内抽公共 helper**：无法约束 writer，常量仍会漂移，否决。
- **Store 自带 `now` 与缓存**：会让时间窗口不可注入、测试依赖时钟，且与 Telemetry 既有缓存职责重叠，否决。
- **删除 `isr_ratio` 写入或改 schema**：超出本次收敛范围，且会破坏现有数据，否决。
- **按 `topic-` 前缀重新生成所有历史 key**：需要数据迁移且风险高，本次保持前缀不变。
