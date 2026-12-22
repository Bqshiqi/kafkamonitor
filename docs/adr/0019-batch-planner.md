# ADR 0019：Controller 批量编排下沉为纯 planner

- 状态：已接受
- 日期：2026-12-22

## 上下文

`KafkaController.deleteTopicsBatch` / `increasePartitionsBatch` 与 `ExportController` 的三个导出投影，把参数归一化、内部 Topic 判断、缩容 / 不存在跳过、行表构建和 CSV 扁平化等纯计算，与 Admin 读写交织在 Controller 方法体内（约 140 行），无法脱离 Spring / Kafka 单测。前序 ADR-0011 已建立 `WriteGateway` 边界，ADR-0013 的 `OpsPlanner` 已验证「纯计算 planner + typed 行 + `toMap()` 投影」这一形态可行。

## 决定

1. 新增 `service/admin/BatchPlanner`：无状态纯静态工具，仅依赖 `java.util` 与 typed DTO。纳入 `toStringList` / `toInt` / `isInternalTopic` / `normalizeMode`、`planDeleteTopics` / `planIncreasePartitions`（typed 计划行 + `toMap()` 投影）、`snapshotPartitions`、两个导出投影与 `toCsv` / `escapeCsv`。
2. Controller 保留「取数 → 调 planner → 写」编排骨架：Admin 读（`listTopics`）与写（`deleteTopic` / `increasePartitions`）仍在 Controller；planner 不调 Admin / DB / 时钟，行表由 `toMap(success, message)` 在写入结果出来后定稿。
3. 行表字段逐字段照搬原实现（含字段顺序）：删除行 `topic/success/message`；扩分区行 `topic/[fromPartitions]/success/[skipped]/[toPartitions]/message`；CSV 表头取首行 keySet，空列表仍返回「无数据\r\n」。
4. 新增 `BatchPlannerTest`（8 个纯单测，不启动 Spring、不 mock Admin/DB），逐字段断言行表 key/value 与字段顺序。

## 为什么

- 与 `OpsPlanner` 同构：把「同一份请求如何归一化、同一份行表如何投影」收敛到一处纯函数，消除 Controller 中的重复与语义漂移，且可脱离容器回归。
- 只抽纯计算，不动写边界：权限 / Audit 注解、端点路径、`ApiResult` 结构与成功消息文案均在 Controller 原样保留，变更面收敛到可测的纯逻辑。

## 边界

- **KCM 6 处 Map 装配本轮不收口**：`getMonitorOverview`、`getConsumerLagForChart`、`getConsumerGroupStats`、`getConsumerGroupRebalanceSummary`、`getTopology`、`exportMessages` 的 Map 组装受 ADR-0012 `ClusterReadPort` 契约锁定，且前端 / WebSocket / 默认读端口多处消费同一 Map 结构；改动签名或字段会破坏既有契约，收益低于风险，故放弃 (B)，仅做 (A) 批量编排 planner。
- HTTP 契约不变：不改端点、不改 `ApiResult` 返回结构、不改行表字段名 / 值、不改前端、不配置化内部 Topic 前缀（仍为 `__`）。
- 不改 `KafkaClusterManager` 签名；`exportMessages` 仍委托 KCM 产出消息 Map，仅 `toCsv` 与 consumer-groups / topics 两个投影下沉。
- 不改 GLOSSARY.md，也不触碰同工作区的第四轮候选改动（ADR 0016/0017/0018、alert/、consumption/、telemetry/ 等）。
