# ADR 0079：定时集群扫描失败隔离骨架

- 状态：已接受
- 日期：2026-12-24

## 上下文

4 个定时服务共 7 处「遍历启用集群 → 逐集群 try/catch → 失败日志」循环重复出现，
异常降级与日志文案各自内联，缺少统一的失败隔离骨架。

## 决定

1. 新增 `service/ScheduledClusterScan.run(List<KafkaCluster>, Consumer<String>,
   BiConsumer<String, Exception>)`：纯 Java 本地执行器（仅标准库与 `KafkaCluster` 类型，
   无 Spring / DB / 事务依赖），统一逐集群 try/catch 隔离并将 `(集群名, 异常)` 交给失败回调。
2. 7 处循环改调该骨架，全部 `@Scheduled` 注解、日志文案与降级语义保持原样：
   - `MetricsCollectorService.collectMetrics` / `collectMessageRate`（两次 run 保持生产速率与
     消费速率两段独立 try/catch 及各自文案）/ `collectClusterHealthMetrics`；
   - `ConsumptionStatCollectorService.collect` / `cleanupExpired` 的基线清理；
   - `InspectionScheduleService.runScheduledInspection`；
   - `MonitorWebSocketService.pushMonitorData`。
3. 事务与异步边界维持原位：`ConsumptionStatCollectorService.collectCluster` 内的
   `TransactionTemplate` 仍在每次单集群 action 内执行；`InspectionScheduleService.tick`
   的单飞 `AtomicBoolean` 与 `@Transactional` 的 `cleanupExpiredReports` 均未改动。
   `MonitorWebSocketService` 中 Jackson 的 checked `JsonProcessingException` 由 action 包装为
   保留原 `getMessage()` 的 `IllegalStateException`，使失败回调日志逐字不变。
4. 新增 `ScheduledClusterScanTest`：全成功、部分失败隔离、失败回调、空列表。

## 边界

- 集群列表读取（含读取失败时的 return/warn）仍留在各调用方；不改采集纯核与契约。
- **不改** GLOSSARY.md、ADR 0001-0075 与 0078、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
