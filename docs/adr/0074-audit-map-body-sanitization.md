# ADR 0074：审计请求体 Map 递归脱敏

- 状态：已接受
- 日期：2026-12-24

## 上下文

`AuditAspect` 拦截 `@Audit` 方法后调用 `AuditSanitizer.summarize(paramNames, args)`，
原实现仅对**参数名**做 `isSensitive` 子串匹配，命中则整个值替换为 `***`，否则直接
`truncateValue(String.valueOf(val))`。

多个 `@Audit` 端点以 `@RequestBody Map<String, Object> body/updates` 入参
（`KafkaClusterController:90`、`KafkaConnectController:64`、`AlertController:115`、
`KafkaAclController:62`）。这些参数名不含 `SENSITIVE_KEYS` 任何关键字，因此 Map 内的
`saslJaasConfig`、`sslTruststorePassword`、`apiToken` 等明文凭据会被整体字符串化写入
`audit_log.detail`——这是真实的凭据泄漏路径，而非风格问题。

此前放弃「审计 body 漏脱敏」是因为扩大 `SENSITIVE_KEYS` 子串列表会误伤 `partitionKey`、
`configName` 等正常字段；因此本决策不扩大关键字集合，而是改变值渲染方式。

## 决定

1. `AuditSanitizer.summarize` 对非敏感参数名的值先经 `renderValue(val, 0)`，再 `truncateValue`：
   - 非 `Map` 值与原实现逐字等价；
   - `Map` 值递归渲染为 `{key=value, ...}`，entry key 命中 `isSensitive` 时该值替换为 `***`；
   - 深度上限 4、entry 上限 50，超限追加 `{...}` / `, ...`；`null`/`byte[]`/`InputStream` entry 跳过。
2. 参数名命中 `isSensitive` 时仍将整个值替换为 `***`（既有契约不变）。
3. `SENSITIVE_KEYS` 保持 7 项不变，避免子串误伤扩大。

## 边界

- 既有 8 个 `AuditSanitizerTest` 用例全部不变；新增 3 个用例覆盖 Map 敏感 entry、
  嵌套 Map、深度/上限/畸形 entry。
- 不改 `audit_log` 表结构、审计响应契约与审计切面调用点；只补 Map 内部脱敏。
