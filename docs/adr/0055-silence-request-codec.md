# ADR 0055：告警静默请求 typed 解码 seam（SilenceRequestCodec）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`AlertController.silenceRule` 内联解析 `@RequestBody Map<String, Object>`：对 `minutes` 做
`Long.parseLong(String.valueOf(...).trim())` 与 `NumberFormatException` 回退，对 `reason` 做
空白判断与 trim，随后调用 `AlertEventLifecycle` 校验并写库。字段解码与弱转混在 Controller 中，
无法脱离 Spring Web / 仓储上下文回归测试，与 ADR-0032、ADR-0051 的 typed 解码 seam 不一致。

## 决定

1. 新增纯 Java `service/alert/SilenceRequestCodec`（无 Spring / DB 依赖）：
   - typed request record `SilenceRequest(long minutes, String reason)` 与缺省常量 `DEFAULT_MINUTES = 60`；
   - 静态 `decode(Map<String, Object>)` 逐字段搬运原解码：`minutes` 缺失或非数字回退 60，
     `reason` 为 null/空白时返回 null，否则 `String.valueOf(...).trim()`；
   - 时长范围校验不在 codec 内完成，仍由 `AlertEventLifecycle.isValidSilenceMinutes`（ADR-0045）负责。
2. `AlertController.silenceRule` 改调 `SilenceRequestCodec.decode(body)`；Controller 只保留
   仓储查找、时长校验、写入与响应，方法签名、注解与 HTTP/响应文案均不变。
3. 新增 `SilenceRequestCodecTest` 纯单测：缺省 60、非法/负数/超大 minutes、reason 边界与生命周期校验委托。

## 边界

- **不改** HTTP/DB 契约、Controller 签名、DB schema/entity、行为与文案语义（仅搬不改）；
  缺省 60 与非法 minutes 回退、reason 处理及错误/响应文案完全不变。
- **不改** GLOSSARY.md、ADR 0001-0054、前九轮 55 个候选、第十轮组 A 改动、docs/agents、CLAUDE.md
  与两份 docx；不写真实密码。
