# ADR 0035：Topic 详情批量快照与分区投影收敛（TopicPartitionProjection）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`TopicModule.getTopicDetail` 在 `describeTopics` 后对每个分区分别调用两次 `listOffsets`
（earliest / latest），P 个分区产生 2N 额外 Admin 往返；而 `PartitionSnapshotReader.describe`
已提供 1 次 `describeTopics` + 2 次批量 `listOffsets` 的 3 次往返快照。同时分区 → 副本因子 /
消息总量在 `TopicModule`（持久化与位点快照）、`TopologyAssembler`（拓扑与概览）、
`TelemetryModule`（生产者概览）多处重复手写，公式与 null 防护容易漂移。

## 决定

1. `PartitionSnapshotReader` 新增 `describeTopic(clusterName, topicName)`，与 `describe`
   共用 `describeInternal`，在同一组 3 次 Admin 往返内带出 `TopicDescription.isInternal()`
   的 `TopicSnapshot(internal, partitions)`；保留 7 字段 `PartitionSnapshot` 与无超时语义
   （严守 ADR-0011 / ADR-0002 的 Admin 等待边界）。
2. 新建纯投影器 `service/admin/TopicPartitionProjection`（仅依赖 typed DTO 与 Java 标准库）：
   `toPartitionInfos` 适配批量快照，`partitionCount` / `replicationFactor` / `totalMessages`
   / `partitionMessages` / `totalAvailableMessages` 收敛 rf 与消息总量公式，null 安全降级。
3. `TopicModule.getTopicDetail` 改调 `describeTopic` + `toPartitionInfos`，删除逐分区 2N
   `listOffsets`；配置读取、未知 Topic 清理与空 `TopicInfo` 降级语义不变。
   `persistTopicRecords`、`getTopicPartitionOffsets`、`TopologyAssembler.toTopology` /
   `toTopicsOverview`、`TelemetryModule.getProducerOverview` 改调投影器，逐行保留原公式。
4. **保留 TopologyAssembler 双 lag 语义**：拓扑按 group 的 groupLag 累加，概览按匹配 link 的
   `ta.lag` 累加，不合并；不与 ADR-0038 的 `ConsumerGroupSummary` 口径冲突。
5. 新增 `TopicPartitionProjectionTest` 纯单测（投影值、快照适配、null 口径、双 lag 保留），
   并更新 `TopicModuleTest` 覆盖 3 次往返与未知 Topic 降级。

## 为什么

把 2N 往返收敛为固定 3 次批量往返，并把重复的分区投影沉淀为唯一纯函数定义，
既降低 Kafka Admin 压力，又使公式与 null 口径只需维护一处且可纯单测。

## 边界

- **不改** HTTP/DB 契约、Controller 签名、DB schema/entity、行为语义（仅搬不改）、
  GLOSSARY.md、ADR 0001-0034/0036/0038、组 A/B 改动、docs/agents、CLAUDE.md 与两份 docx。
- 不写真实密码；`BatchPlanner.projectTopic` 的 `latest - earliest` 无 max 保护公式属组 A/B
  改动范围，保留原样不触碰。
