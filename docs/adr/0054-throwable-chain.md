# ADR 0054：Throwable cause 链统一 seam（ThrowableChain）

- 状态：已接受
- 日期：2026-12-23

## 上下文

5 处代码各自手写 `while (getCause() != null)` 遍历：`GlobalExceptionHandler`、
`ClusterOpsModule`、`ConsumerGroupModule`、`TopicModule`、`KafkaAclService`。
自环保护不一致（仅部分点判断 `getCause() == self`），fallback 策略也逐点不同
（根因简单类名 / `t.getMessage()` / 空白回退 / `String.valueOf(null)`），难以统一测试与维护。

## 决定

1. 新增纯 Java `common/ThrowableChain`（无 Spring / DB 依赖）：
   - `root(Throwable)`：沿 cause 链取最底层异常，统一 `getCause() == self` 自环保护；
   - `rootMessage(Throwable, String fallback)` 与 `rootMessage(t, fallback, boolean fallbackOnBlank)`：
     取根因消息，null（或按需空白）时返回调用点显式传入的 fallback；
   - `contains(Throwable, Class<? extends Throwable>)`：沿链判断指定异常类型，带同一自环保护。
2. 5 处手写遍历改调 seam，**逐点保留**原 fallback 与异常文案：
   - `GlobalExceptionHandler`：null/空白 → 根因简单类名（开启 `fallbackOnBlank`），HTTP 响应不变；
   - `ClusterOpsModule` / `ConsumerGroupModule`：null → `String.valueOf(t.getMessage())`；
   - `TopicModule.isUnknownTopic`：`contains(e, UnknownTopicOrPartitionException.class)`；
   - `KafkaAclService.friendly`：`root(e)` 保留用于 `instanceof` 与 `IllegalStateException(msg, root)`，
     null → `root.getClass().getSimpleName()`。
3. 新增 `ThrowableChainTest` 纯单测：根因消息、自环 cause、contains 与各 fallback 分支。

## 边界

- **不改** HTTP/DB 契约、Controller 签名、异常文案与错误响应内容（仅搬不改）；
- **不改** GLOSSARY.md、ADR 0001-0053、前九轮 55 个候选、docs/agents、CLAUDE.md 与两份 docx；
  不写真实密码。
