# ADR 0075：Topic 分区消息数下界钳制

- 状态：已接受
- 日期：2026-12-24

## 上下文

`BatchPlanner.projectTopic` 逐分区累加 `p.getLatestOffset() - p.getEarliestOffset()` 得到
`totalMessages`，无下界保护。日志压缩、保留期清理或 offset 重置后可能出现
`earliestOffset > latestOffset`，导致合计为负并向 Topic 列表/CSV 导出输出负数消息量。

此项此前以「仅搬不改」为由列为放弃项，但属于数据正确性问题而非架构风格取舍。

## 决定

`BatchPlanner.java:190` 改为 `totalMsg += Math.max(0L, p.getLatestOffset() - p.getEarliestOffset())`：
单个分区的异常逆序视为 0 条消息，其余分区正常累加；正常数据（`latest >= earliest`）
输出逐字不变。补 `BatchPlannerTest.projectTopicClampsNegativePartitionMessageCountToZero`。

## 边界

- 不改返回 Map 键序、CSV 格式、Controller/HTTP 契约与 `TopicInfo` 实体。
- 不扩大到 `projectConsumerGroup` 等其它投影（其 `totalMessages` 另有来源，无此算式）。
