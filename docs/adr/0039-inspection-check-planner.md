# ADR 0039：巡检项推导纯核下沉（InspectionCheckPlanner）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`InspectionService` 原 905 行中，`:423-847` 的四个 `inspect*` 方法与 60 处 `ItemCtx` 调用
承担了 29 项巡检的全部推导、文案与状态判定，与采集、事务落库、报告查询混在一个 Spring Bean 中，
难以独立于 DB / Kafka / 时钟对推导规则做纯单测；指标窗口归约与配置覆盖合并也散落在同一文件与
`InspectionConfigService` 中（见 ADR 0041 / 0044）。

## 决定

1. 新增 typed 输入 `service/inspection/InspectionObservation`（纯 Java record，仅含 cluster、
   brokerStatuses、Snapshot、activeAlerts、latestMetrics、metricWindow、configs；不持有 JPA 实体、Spring
   或时钟），由 `InspectionService.collect` 一次性采集并组装。
2. 新增纯核 `service/inspection/InspectionCheckPlanner.plan(InspectionObservation)`，迁入原四个
   `inspect*` 方法、`ItemCtx`、`build` 及工具方法，覆盖全部 29 项（CLUSTER 10 / TOPIC 6 / GROUP 6 /
   PERF 7）与全部 `ItemCtx` 调用；返回 `List<InspectionItemResult>`，顺序与迁入前一致。
3. `InspectionService` 仅保留入口、采集组装、报告评分组装（`InspectionScorer`）、事务落库与查询；
   `runInspection` 的公共签名、持久化字段与报告结构均不变。
4. 新增 `InspectionCheckPlannerTest` 纯单测，覆盖 29 项目录、阈值边界、采集失败、配置禁用、
   窗口驱动项与 Topic 配置风险上限。

## 为什么

把「采集/落库」与「纯推导」分离后，29 项规则的唯一定义沉淀为无 Spring / DB / 时钟依赖的纯核，
测试无需 mock 仓储与时钟即可验证文案与状态；评分、阈值、权重与封顶逻辑继续由 `InspectionScorer`
与 `InspectionThreshold` 负责，本 ADR 只搬不改。

## 边界

- **不改** HTTP/DB 契约、评分/阈值/权重/封顶（ADR-0012/0025）、状态文案与落库字段；
  不动取数侧 `ClusterReadPort` 与 `MetricsSnapshotStore` 对外契约。
- **不改** GLOSSARY.md、ADR 0001-0038、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
