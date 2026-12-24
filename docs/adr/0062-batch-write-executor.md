# ADR 0062：BatchWriteExecutor 收口批量写执行与汇总骨架

- 状态：已接受
- 日期：2026-12-24

## 上下文

`KafkaController.deleteTopicsBatch` 与 `increasePartitionsBatch` 各有近乎同构的逐行写循环：
`write()/skipped()` 分流、异常转失败消息、success/fail/skipped 计数与 `results` Map 装配。
`BatchPlanner`（ADR-0019）已承担纯计划，但执行与汇总骨架仍重复在 Controller。

## 决定

1. 新增纯 Java `service/admin/BatchWriteExecutor`（仅标准库，可本地替换）：
   - `Row` 暴露 `write()/skipped()/toMap(Boolean, String)`；`WriteAction<R>` 为行写入 lambda；
   - `execute(rows, action, defaultFailureMessage[, includeSkippedCount])` 统一逐行写、异常消息兜底、
     `success/fail/skipped` 计数与响应 `data` Map 装配，返回 typed `Summary`。
2. `KafkaController` 两个批量端点把 `BatchPlanner` 的 `DeleteRow` / `IncreaseRow` 包装为私有适配器，
   仅传行写入 lambda；响应文案与 `ApiResult.ok` 形状留在 Controller。
   - 删除适配器的 `skipped()` 恒为 false，保留「内部 Topic 计入失败且无 skippedCount」语义；
   - 扩分区适配器委托 `IncreaseRow.skipped()` 并输出 `skippedCount`。
3. `BatchPlanner` 纯计划不动。新增 `BatchWriteExecutorTest`：全成功、部分失败（含 null 异常消息兜底）、
   跳过与内部 Topic 失败计数、响应 Map 形状断言。

## 边界

- **不改** HTTP/DB 契约、响应 Map 形状与文案、内部 Topic 失败语义、Controller API 签名；仅搬不改。
- **不改** GLOSSARY.md、ADR 0001-0061、前十轮 62 个候选、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
