# ADR 0070：MessageProjection / PollBudget 下沉消息消费轮询与记录投影纯核

- 状态：已接受
- 日期：2026-12-24

## 上下文

`KafkaMessageService` 的 `consumeMessages` 与 `consumeFromOffset` 各自内联 poll 剩余预算计算
（`Duration.ofMillis(timeoutMs - (System.currentTimeMillis() - startTime))`）与
`ConsumerRecord -> MessageInfo` 逐字段投影（headers 解码、timestamp 转 `Date#toString`、
`compressionType = "none"`）；两段完全同构，且依赖真实 broker 才能覆盖字段映射。

## 决定

1. 新增纯 Java `service/consumption/MessageProjection.from(ConsumerRecord<String, String>)`：
   逐字段原样构造 `MessageInfo`，无 Spring / broker 依赖，可用真实 `ConsumerRecord` 零 broker 单测。
2. 新增纯 Java `service/consumption/PollBudget.remaining(startMs, timeoutMs)`：
   与内联表达式等价；额外提供 `remaining(startMs, timeoutMs, nowMs)` 纯函数重载供确定性测试。
3. `KafkaMessageService` 两处消费循环统一改调 `PollBudget.remaining` 与 `MessageProjection.from`，
   poll 预算循环、`maxMessages` 截断、Kafka/HTTP 契约与消息字段映射完全不变。
4. 新增 `MessageProjectionTest` / `PollBudgetTest` 纯单测：真实 `ConsumerRecord` 全字段与
   空头/空负载映射、超时预算零值与负值边界。

## 边界

- **不改** HTTP/DB/Kafka 契约、业务函数签名、消息字段映射与文案；仅搬不改。
- **不改** GLOSSARY.md、ADR 0001-0069、前十一轮 69 个候选、第十二轮组 A 改动、
  docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
