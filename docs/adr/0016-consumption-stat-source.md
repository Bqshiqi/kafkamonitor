# ADR 0016：消费统计的 typed 取数 seam 与纯规划器

- 状态：已接受
- 日期：2026-12-22

## 上下文

`ConsumptionStatService` 与 `ConsumptionStatCollectorService` 直接注入 `KafkaClusterManager`（facade）
取数：Service 调 `listTopics` / `getTopicPartitionOffsets`，Collector 调 `listConsumerGroupsWithOffsets` /
`getTopicEndOffsetsForTopics` / `getTopicProducers`。其中 `getTopicProducers` 返回裸 `Map<String,Object>`，
Collector 内用 `instanceof List<?>` / `instanceof Map<?,?>` 与 `m.get("producerId")` 逐处弱拆包；
时间桶生成、序列聚合、骤降判定与增量计算混在业务方法里，且依赖 `LocalDateTime.now()`，
无法脱离 Kafka / DB / 时钟单测。

## 决定

1. 新建 `service/consumption/ConsumptionStatSource` 窄接口与 `@Service DefaultConsumptionStatSource`：
   注入 `ConsumerGroupModule` / `TopicModule` / `TelemetryModule` / `PartitionSnapshotReader`，
   **不注入 `KafkaClusterManager`**。Source 覆盖两个服务的全部取数；producers 的 Map 拆包
   集中在此转为 typed `ProducerCount`，消费者组位点展平为 `OffsetSample`，分区快照复用
   `PartitionSnapshotReader.PartitionSnapshot`（7 字段 record）。
2. 新建 `service/consumption/ConsumptionStatPlanner`（无状态静态工具类）：承接时间桶生成、
   序列组装/排序（含 `sumNonNull`、组过滤后重算）、骤降判定（小时聚合/均值/降幅/状态/HIT 过滤）
   与 `delta` 负置 0。仅依赖 `java.util` / `java.time` 与同包 typed DTO，时间由参数传入。
3. 新增同包 typed DTO：`OffsetSample` / `ProducerCount` / `DeclineHit` / `CompareResult` /
   `DeclineReport`；后两者与各 item 的 `toMap()` 是唯一对外投影点。
4. 两个服务改注入 Source 替代 KCM 取数；`query` / `compare` / `declineReport` 与采集的
   增量计算改调 Planner，注入 `Clock`（默认 `Clock.systemDefaultZone()`，另留测试构造器）。
   `compare` / `declineReport` 内部产出 typed，再由 Controller 侧投影回原 Map。
5. 新增 `ConsumptionStatPlannerTest`：固定 `NOW` 单测桶边界与截断、序列聚合与 null/排序/过滤、
   骤降三态与覆盖小时、参数裁剪、delta 负置 0；不连 DB / Kafka，不启动 Spring Context。

## 为什么

- typed seam 把「取数 + 解码 + 降级」与「判定 + 计算」分离，规划逻辑可用构造数据直接断言。
- 固定 `Clock` 后，时间桶与检测点可断言，消除统计对真实时钟的依赖。
- producers 拆包收口一处，消除散落在 Collector 的弱类型判断，KCM 原方法保留给其它调用方。

## 边界

- **Map 契约不变**：`compare` 的 11 个字段、`declineReport` 外层 10 字段与 item 8 字段名/值
  均逐项保留；`ConsumptionStatController`、前端 `consumption-stat.html` 与告警引擎
  `AlertEngineService` 仅读 Map，本次零改动。
- **不改告警引擎**（候选 2 独立后续）、不改前端契约、不依赖 KCM 取数。
- **分区拆解的 Map 透传**：原 `getTopicPartitionOffsets` 的 Map 含 `committedOffset` / `lag`，
  7 字段快照无法覆盖；Source 同时暴露 typed 快照与 Map 透传，约定 `partitionBreakdown` 继续走
  透传以保 HTTP 契约，与 ADR-0013「有意重复」权衡一致。
- **与 ADR-0012 同构**：本 ADR 是消费统计视角的 typed `ClusterReadPort`，上层服务不再依赖 facade；
  KCM 原方法原样保留，故意允许少量重复委托，避免 port → facade 反向依赖。
- **GLOSSARY.md 不在本次范围**，不改动。
