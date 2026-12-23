# ADR 0038：消费者组汇总口径收敛（ConsumerGroupSummary）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`ConsumerGroupInfo` 的 group 级汇总在 6 处独立手写：`KafkaClusterManager` 的
`getConsumerLagForChart` / `getConsumerGroupStats` / `getConsumerGroupRebalanceSummary`、
`DefaultClusterReadPort.readGroupLag`、`BatchPlanner.projectConsumerGroup` 与
`TopologyAssembler.aggregateByGroupAndTopic`。各处的 null 防护、topic 去重与 assignment 计数
口径易漂移，其中 `BatchPlanner.projectConsumerGroup` 直接遍历 `g.getOffsets()`，在 offsets 为
null 时会抛 NPE。

## 决定

1. 新建纯投影器 `dto/ConsumerGroupSummary`（record，`from(ConsumerGroupInfo)` 静态工厂，
   仅依赖 typed DTO 与 Java 标准库）：一次计算 `totalLag`、`memberCount`、`topicCount`、
   `partitionCount`、`totalMessages`、`totalCommitted`、`assignmentCount`；null group /
   null offsets / null members / 列表内 null 元素均安全降级，topic 去重保留原口径
   （null topic 计为一个）。
2. 上述 6 处全部改调 `ConsumerGroupSummary.from(...)` 取 group 级字段，返回 Map 的键名、
   顺序与值类型保持不变（如 `BatchPlanner.projectConsumerGroup` 的 `topicCount` 仍为 `long`）。
   `BatchPlanner:182` 的空 offsets 脆弱假设随投影收敛一并消除。
3. **保留 TopologyAssembler 双 lag 语义**：`toTopology` 的 `stats.totalLag` / `groups[].lag`
   仍按 group 的 groupLag 累加（来自 `ConsumerGroupSummary.totalLag`，含未匹配 Topic 的连线），
   `toTopicsOverview` 的 `stats.totalLag` / `topics[].totalLag` 仍按匹配 link 的 `ta.lag` 累加，
   两条口径不合并；per-topic 明细与排序分区列表继续由 byTopic 聚合负责。
4. 新增 `ConsumerGroupSummaryTest` 纯单测，覆盖投影值、null 防护、CSV 行投影空 offsets
   与 TopologyAssembler 双 lag 语义。

## 为什么

把 group 级聚合的唯一定义沉淀为无 Spring / Admin / DB 依赖的纯投影器，6 处只消费 typed 字段，
口径与 null 防护只需维护一处；同时保留拓扑与概览两个视图各自的历史 lag 含义，不影响前端图表。

## 边界

- **不改** HTTP/DB 契约、Controller 签名、DB schema/entity、GLOSSARY.md、ADR 0001-0031、
  docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
- 不改返回 Map 的字段类型与顺序；不与 `OpsRequestCodec`（ADR 0032）共享不必要的抽象。
