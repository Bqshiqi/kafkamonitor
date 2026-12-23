# ADR 0051：通知渠道 configJson typed codec（NotificationChannelConfigCodec）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`NotificationService` 在 `sendWebhook` / `sendEmail` 内各自调用 `parseConfig`，并直接使用
`(String) conf.get(...)` 裸强转、`Integer.parseInt(String.valueOf(portObj))` 与
`Boolean.parseBoolean(String.valueOf(sslObj))` 等脆弱转换；字段校验、缺省端口与非法值回退规则
随发送逻辑散落，难以脱离 Spring/邮件/Webhook 外部 IO 单测。

## 决定

1. 新增纯 Java `service/alert/NotificationChannelConfigCodec`（仅依赖 Gson 保持既有 JSON 形状，
   无 Spring / DB / 外部发送依赖）：
   - sealed `ChannelConfig` 下产出 `WebhookConfig(url)` / `EmailConfig(smtpHost, smtpPort, username,
     password, from, to, useSsl)` typed record，必填字段校验与异常文案保持不变；
   - `decode(channelType, configJson)` 按渠道类型解析；WEBHOOK/EMAIL 分别产出 typed config，
     IN_APP 与未知渠道返回 null；`parseConfig` 对 null/空白/坏 JSON 回退空 Map；
   - `smtpPort` 缺省或非法（非数字/非 Number-String）回退 465，`useSsl` 仅布尔 true 或
     字符串 "true"（忽略大小写）为 true，其余回退 false；字符串字段仅接受 String，消除裸强转。
2. `NotificationService.send`（`NotificationPort` 实现边界）按 typed config 分派
   `sendWebhook` / `sendEmail`，外部 HTTP/JavaMail 发送仍留在 Port 之后；删除私有 `parseConfig`。
3. 新增 `NotificationChannelConfigCodecTest` 纯单测：缺省端口、非数字端口、非法 JSON、
   SSL 标志、WEBHOOK/EMAIL 分派与异常文案不变。

## 边界

- **不改** HTTP/DB 契约、DB schema/entity、Controller 签名、异常文案与外部发送行为语义
  （仅搬不改；缺省端口与非法值回退语义不变）。
- 与 ADR-0029（Connect 响应解码）、ADR-0032（运维写请求解码）、ADR-0044（阈值 JSON codec）
  边界不同，不重做上述 seam；**不改** GLOSSARY.md、ADR 0001-0050/0052、前八轮 48 个候选、
  第九轮组 A/B 改动、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
