# ADR 0011：为写路径建立可测试 WriteGateway seam

- 状态：已接受
- 日期：2026-12-22

## 上下文

ADR 0002 为读路径建立了 `AdminCall` 窄 seam，并明确把 11 个写操作列为延期项：它们语义各异（预览/执行/校验），等待方式不同，且异常处理散落在 KCM、局部 catch 与 controller 逐项结果中，强改风险高。

随之而来的问题是：写路径无法在不连真实 Kafka 的前提下单测。每个写方法都内联 `adminService.getAdminClient(cluster)` 与 `.all().get()`，测试只能 mock `Admin`、`KafkaFuture` 和各类 Result 对象，无法验证 KCM 自身的校验与降级逻辑。

## 决定

1. 新建 typed 接口 `service/admin/WriteGateway`，按原生 Admin 写方法命名，暴露创建/删除 Topic、增加分区、增量改配置、重置位点、删除消费组、截断消息、副本重分配、Leader 选举等方法；`@Service DefaultWriteGateway` 注入 `KafkaAdminService`，取 Admin、调用原生方法、**在 gateway 内完成 Future 等待**并返回已解包结果。
2. createTopic / createTopicsBatch 共用 `createTopics`；updateBrokerConfig / updateTopicsConfig 共用 `incrementalAlterConfigs`，调用点各自构造 `ConfigResource` / `ConfigEntry`。后者以带超时的重载保留 15 秒等待。
3. KCM 构造器新增第 11 个依赖 `WriteGateway`；11 个写操作改走 gateway，去掉写方法内重复的 `getAdminClient` 行。仍被读调用（如 `describePartitionSnapshots`、`listConsumerGroupOffsets`、`describeConsumerGroups`）使用的 adminService 注入与私有 helper 保持不动。
4. 新增 `WriteGatewayTest`（mock Admin/Future，验证参数、等待方式与异常传播）与 `KafkaClusterManagerWriteTest`（注入 mock gateway，验证 KCM 校验/降级逻辑）。

## 为什么

- 写路径与 ADR 0002 的读路径 seam 对称：机械调用收拢到一处，业务策略留在调用点。
- gateway 是注入依赖，KCM 测试无需 mock Kafka 基础设施即可覆盖校验与降级。
- 按原生方法命名并保持 typed 参数，测试可直接断言 topic 名、ConfigResource、offsets 等。

## 边界

- **不改超时**：10 个操作维持裸 `.all().get()`；批量修改 Topic 配置维持 `.get(15, TimeUnit.SECONDS)`。gateway 不引入统一超时，也不改等待语义（严守 ADR 0002 第 2 条）。
- **不改降级**：gateway 纯转发、不捕获/转换异常；KCM 的直抛、局部 catch（位点重置转 IllegalArgumentException、Leader 选举转 IllegalStateException、重分配吞异常仅 debug）与 controller 逐项结果逻辑全部保持原样。
- **不改数据结构**：私有 helper `describePartitionSnapshots`、DB/Repository 内联副作用、缓存失效均不迁移。
- Speculative（投机执行/回退）不属于本 seam 职责，保持现状；如未来需要可单独引入，不影响本接口。

## 考虑过的方案

- **复用 `AdminCall` 承载写路径**：会把降级与等待耦合，且写操作 timeout 不统一，已否。
- **写操作也统一超时**：11 个操作语义各异，强改风险高，违反 ADR 0002 已否结论，已否。
- **把校验/降级一并搬进 gateway**：会让 gateway 承担业务语义，KCM 测试仍无法覆盖策略，已否。
