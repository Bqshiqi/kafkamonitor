# ADR 0012：为巡检取数建立 typed ClusterReadPort seam

- 状态：已接受
- 日期：2026-12-22

## 上下文

`InspectionService` 直接注入 `KafkaClusterManager`（facade），在 `collect()` 内发起 6 次取数，
对返回的 `Map<String,Object>` / `List<Map<String,Object>>` 逐处判 `success`、强转与弱解码，
且 6 处 `LocalDateTime.now()` 使时间窗与评分不可测。巡检只关心集群实时健康，却与 facade 的
Map 契约和 Kafka 基础设施强耦合，无法在不连 Kafka 的前提下单测评分逻辑。

## 决定

1. 新建 typed 值对象 `dto/ClusterInspectionSnapshot`：6 个 typed 字段
   `health` / `topics` / `partitionIssues` / `groupLag` / `topicConfigs` / `reassignments`，
   嵌套类覆盖各消费字段，均提供默认构造与空集合/默认值。
2. 新建 `service/admin/ClusterReadPort`（`ClusterInspectionSnapshot read(String clusterName)`）
   与 `@Service DefaultClusterReadPort`：**不注入 `KafkaClusterManager`**。
   health / topics / partitionIssues / topicConfigs 分别委托 `TelemetryModule`、`TopicModule`，
   并把原 facade 内联的 groupLag（复用 `ConsumerGroupModule.listConsumerGroupsWithOffsets`）
   与 reassignments（`KafkaAdminService` + `AdminCall` 等待，仅取数量）下沉到读侧。
3. 降级语义收口在 port 实现：任一份取数失败时填空集合 / `health.success=false` / `reassignments=0`，
   不向调用方抛异常；弱转换 + 默认值替代裸 Map 强转。
4. `InspectionService` 注入 `ClusterReadPort` 替代 KCM 的 6 处取数，`collect()` 一次 `port.read()`，
   `InspectionContext` 持有 typed Snapshot；注入 `Clock` 并把 6 处 `LocalDateTime.now()` 改为
   `LocalDateTime.now(clock)`（Spring 构造器默认 `Clock.systemDefaultZone()`，另留测试构造器）。
5. `metricsSnapshotStore`（指标值）、`alertEventRepository`（活跃告警数）、`configService`（阈值配置）
   保持独立输入，不塞进 Snapshot；评分/阈值/权重/封顶逻辑不变。
6. 新增 `InspectionServiceTest`（mock port + 固定 Clock，覆盖全健康高分、严重项封顶、阈值边界）
   与 `DefaultClusterReadPortTest`（typed 解码与降级）。

## 为什么

- typed seam 把「取数 + 解码 + 降级」与「判定 + 评分」分离，巡检评分可脱离 Kafka/DB 单测。
- 固定 `Clock` 后，时间窗查询与报告编号/起止时间可断言，消除评分对真实时钟的依赖。
- 读 module 与 port 分层清晰：模块继续负责缓存、熔断与 Admin 等待，port 负责巡检视角的聚合投影。

## 边界

- **port 不依赖 facade**：`DefaultClusterReadPort` 只注入 `KafkaAdminService`、`AdminCall` 与
  三个读 module；KCM 原 `getConsumerLagForChart` / `listPartitionReassignments` 保留原样，
  故意允许少量重复代码，以避免 port→facade 反向依赖与循环依赖（与 ADR 0002 第 6 条同权衡）。
- **controller 契约不变**：`OverviewController` / `KafkaController` 继续读 KCM 原来的 Map 接口，
  不切换到 port，HTTP 响应结构不变。
- **与 ADR 0002 的关系**：本 ADR 不改动 `AdminCall` 窄 seam 与读 module 的降级/超时策略，
  只在读 module 之上加一层巡检专用的 typed 投影；机械等待仍走 `AdminCall`。
- **配置级检查上限**：port 最多读取 50 个业务 Topic 的配置，与 `InspectionService.MAX_RF_CONFIG_CHECK` 对齐，
  不改变巡检耗时上限。
