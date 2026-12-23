# ADR 0030：审计脱敏与客户端 IP 纯策略（AuditSanitizer）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`AuditAspect` 内联了 `SENSITIVE_KEYS`、`isSensitive` 与 `summarize`（脱敏 + 单值/整串截断），
`AuditService` 内联了 `clientIp`（四头取值）。两段策略与 AOP / Spring Service 耦合，
无法脱离容器直接单测，且缺少独立的可复用实现与测试基线。

## 决定

1. 新建纯静态 final 类 `security/AuditSanitizer`：
   - `public static final List<String> SENSITIVE_KEYS` 七关键字（password、secret、jaas、
     ssl、token、config、key）与 `isSensitive(String)` 子串匹配；
   - `truncateValue`（单值 >200 截前 200 + `"..."`）、`truncateSummary`（整串 >1500 硬截）；
   - `summarize(String[] names, Object[] args)`：字段名缺失回退 `arg+i`、跳过
     `null` / `byte[]` / `InputStream`、敏感字段置 `"***"`、拼 `name=value, ...`；
   - `clientIp(HttpServletRequest)`：按 X-Forwarded-For → X-Real-IP → Proxy-Client-IP →
     WL-Proxy-Client-IP 顺序取首个非 null/非 blank/非 `unknown`（忽略大小写）头，
     取首个逗号前并 trim，全无则 `getRemoteAddr()`。
2. `AuditAspect` 删除本地常量与脱敏实现，改调 `AuditSanitizer.summarize(...)`；
   `AuditService` 删除本地 `clientIp`，改调 `AuditSanitizer.clientIp(request)`。
3. 新增 `security/AuditSanitizerTest` 纯单测，覆盖关键字/子串/大小写、两档截断边界、
   摘要格式与跳过规则、四头顺序与 remoteAddr 回退。

## 为什么

把审计脱敏和 IP 提取沉淀为无状态、无 Spring bean 依赖的纯策略，便于直接单测与复用；
同时为后续独立的安全改进（精确字段名匹配、请求体脱敏）建立行为不变的回归基线。

## 边界

- **只搬不改行为**：子串误伤（如 `configs`、`monkey`）、body/request 内明文密码漏脱敏
  均保持原样，作为独立安全候选另行处理；`AuditAspect` 切点、SUCCESS/FAIL、异常原样重抛、
  资源键与集群名提取，`AuditService` 的 RequestContextHolder、写库截断、异常吞掉与
  `@Scheduled` 清理均不变。
- `AuthController.java:171-178` 的简化 `clientIp` 副本（仅 X-Forwarded-For）保留不动。
- 引入 `jakarta.servlet.http.HttpServletRequest` 仅用于 `clientIp` 读取头与 remoteAddr，
  属 Spring Boot API 依赖，但类本身无 Spring bean / 容器注入；单测用 Mockito mock request，
  零 Spring 上下文。
- 不改 ADR 0001-0029、GLOSSARY.md、第六轮 #1-#5 未提交改动、docs/agents、CLAUDE.md
  与两份 docx；不写真实凭据。
