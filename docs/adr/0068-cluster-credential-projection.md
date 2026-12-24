# ADR 0068：ClusterCredentialProjection 下沉集群凭据脱敏投影

- 状态：已接受
- 日期：2026-12-24

## 上下文

`KafkaClusterController.getAllEnabledClusters()` 内联 `copyWithoutCredentials` 私有静态方法，
负责构造不含 SASL / SSL 凭据的展示副本；脱敏字段集合与 `AuditSanitizer.isSensitive`
敏感键之间缺少回归契约，新增敏感字段时容易漏改投影。

## 决定

1. 将 `copyWithoutCredentials` 原样搬迁为 `security/ClusterCredentialProjection.publicView(KafkaCluster)`
   （纯 Java，无 Spring / DB 依赖，仅引用实体作为 DTO），Controller 改调该方法并删除私有副本。
2. 新增 `ClusterCredentialProjectionTest` 反射契约测试：遍历 `KafkaCluster` 声明字段，
   凡 `AuditSanitizer.isSensitive` 命中的字段在投影中必为 null（同时校验源字段非空以防空跑）；
   其余展示字段齐全且与源值一致；返回非托管副本。
3. `/enabled` 响应字段与脱敏语义完全不变；ADR-0030 不动。

## 边界

- **不改** HTTP/DB 契约、Controller API 签名与响应形状、文案与 ADR-0030；仅搬不改。
- **不改** GLOSSARY.md、ADR 0001-0067、前十一轮 69 个候选、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
