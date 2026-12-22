# ADR 0018：指标采集 typed 样本 seam

- 状态：已接受
- 日期：2026-12-22

## 上下文

健康 / 性能两份 Map 此前在两处各自解码：`MetricsCollectorService` 用裸 `((Number) ...)` 强转并逐键落库，`DefaultClusterReadPort` 用 `intVal/str/intMap/intList` 弱转投影为巡检快照；两者对缺键、null、`success!=true` 的降级并不一致。两份 Map 的产出都在 `TelemetryModule`（724 行，含时序 / 生产者等有状态逻辑）。采集侧的 offset 速率又与 `Duration` / `now()` 纠缠，难以单测。

## 决定

1. 新增中性包 `service/telemetry`：`TelemetrySamplePort`（`readHealthSample` / `readPerformanceSample`）、typed DTO `HealthSample` / `PerformanceSample`、纯工具 `OffsetRateCalculator`（`delta` / `normalizeRate`）。DTO 自带统一弱转解码：缺键 → 0（`controllerId` 为 -1）、null 或 `success!=true` → 空样本（`isEmpty()`）。
2. `TelemetryModule implements TelemetrySamplePort`，两个 typed 方法复用现有 `getClusterHealth` / `getPerformanceMetrics` 的 Admin 调用与缓存，仅把结果解码为 typed，**不新增 Admin 往返**；原 Map 方法保持不变。
3. `MetricsCollectorService` 与 `DefaultClusterReadPort` 注入 port 改读 typed；collector 保留 KCM 供节点 / 消费组 / 磁盘 / offset 取数，健康 / 性能样本不再经 facade 取数。collector 与 `TelemetryModule` 的 `now()` 统一改为注入 `Clock`（沿用「`@Autowired` 构造器 + 测试入口构造器」的项目惯例）。
4. offsetCache 读写清理仍留在 collector；速率计算改调 `OffsetRateCalculator`，语义与原实现逐行一致。新增 `OffsetRateCalculatorTest`、`TelemetrySamplePortTest`，更新 `DefaultClusterReadPortTest` stub。

## 为什么

- 把「同一份 Map 如何弱转降级」收敛到 typed DTO 一处，消除两消费者的重复解码与语义漂移；纯函数使速率计算可脱离 Spring / Kafka 单测。
- port 位于中性包，不依赖 facade：collector 不再为了取健康样本而依赖 `KafkaClusterManager`，同时避免 `TelemetryModule` 回指 facade 形成环。
- 不拆 `TelemetryModule`：时序缓存、事件失效、生产者状态都内聚在该模块，拆出纯解码会牵动大量状态，收益不足。

## 边界

- **HTTP 契约与 clusterId 缓存副作用保留**：KCM / controller 仍读原 untyped Map；`KafkaClusterManager.getClusterHealth` 从 Map 取 `clusterId` 填缓存的副作用原样保留，typed 接口仅限 collector 与巡检读端口两个消费者。
- **不拆 TelemetryModule**：仅抽 typed 样本接口，时序 / 生产者逻辑与缓存策略不动。
- **指标目录与落库不变**：`MetricsCatalog` / `MetricsSnapshotStore` / `saveMetric` / `metricType` / `metricKey` / `metricValue` 及前端均不改；健康样本的 `totalPartitions` 随 typed DTO 保留，确保 `TOTAL_PARTITIONS` 指标不丢。
- 不改 GLOSSARY.md，也不触碰同工作区的第四轮候选改动（ADR 0016/0017、alert/、consumption/ 等）。
