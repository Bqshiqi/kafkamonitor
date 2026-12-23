# ADR 0026：ACL 规范解码 seam（AclSpecCodec）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`KafkaAclService` 内嵌 7 字段读取、4 处 Kafka enum `valueOf` 解析、ANY/UNKNOWN 守卫、
`User:` 前缀补齐与 `kafka-cluster` 资源名补齐，`createAcl` 与 `buildFilter` 两处口径容易漂移。
其中 `buildFilter` 漏补 `User:` 前缀，导致按短名查询/删除 ACL 时匹配不到 `User:alice`；
前端 `acl.html` 只能在查询侧手工补前缀规避。此外 4 处 enum 解析 catch 后丢失原始 cause，
不利于排查非法输入。

## 决定

1. 新建纯 Java 包 `service/acl`（仅依赖 Kafka 客户端 enum，无 Spring/DB 依赖）：
   - `AclSpec` record：7 字段 typed 规格，承载 `ResourceType`/`PatternType`/`AclOperation`/`AclPermissionType`。
   - `AclFilter` record：同 7 字段（可空）+ `anyAllowed`，承载 filter 语义。
   - `AclSpecCodec` 纯静态类：统一 4 个 `valueOf(v.toUpperCase(ROOT))` 解析与中文异常文案
     （**保留原始 cause**）；`normalizePrincipal`（空抛异常、无 `:` 补 `User:`）；
     `normalizeResourceName`（CLUSTER 空补 `kafka-cluster`）；`decodeCreate`（严格守卫）
     与 `decodeFilter`（允许 ANY、空 principal 保持 null）。
2. `KafkaAclService.createAcl` / `buildFilter` 改调 `decodeCreate` / `decodeFilter`，用 typed record
   构造 `AclBinding` / `ResourcePatternFilter` / `AccessControlEntryFilter`；`rt==ANY` 时的
   `ResourcePatternFilter.ANY`、4 项皆空时的 `AccessControlEntryFilter.ANY` 与 `host` 默认 `"*"`
   保留在 Service。3 处 `friendly()` Future 等待、`toMap`、`SecurityDisabled` 提示文案与
   HTTP 200 业务错误契约完全不动。
3. 新增 `AclSpecCodecTest`（纯单测，零 Spring/DB 依赖）。

## 为什么

- **放弃 AdminCall 复用**：`KafkaAclService` 不走 AdminCall seam，若强行复用会丢失
  `friendly()` 的 `SecurityDisabledException` / `No Authorizer is configured` 友好文案
  与 `GlobalExceptionHandler` 的 HTTP 200 业务错误契约；只抽 typed 解码 seam 即可消除重复解析。
- **principal 归一化 bug 修复**：create 与 filter 统一走 `normalizePrincipal`，短名查询/删除可正确匹配。
- **异常保留 cause**：`IllegalArgumentException("不支持的…: " + value, e)` 保留 `valueOf` cause，
  属于安全改进，对外中文文案不变。
- **Kafka enum 边界**：4 个 enum 来自 Kafka 客户端，新版本可能增删值；create 拒绝
  `ANY`/`UNKNOWN`，限制 `LITERAL`/`PREFIXED` 与 `ALLOW`/`DENY`，filter 允许 ANY/UNKNOWN。

## 边界

- Controller 路径、参数名、body 7 键、返回 Map 7 键、权限/审计注解均不变；不改 `acl.html`、
  GLOSSARY.md、ADR 0001-0025、第六轮 #1 未提交改动、docs/agents、CLAUDE.md 与两份 docx；不写真实凭据。
