# ADR 0060：ClusterUpdateCodec 收口集群更新 Map 解码

- 状态：已接受
- 日期：2026-12-24

## 上下文

`KafkaClusterService.updateCluster` 直接对 `Map<String, Object>` 做 15 段 `containsKey` 与未检查强转，
并把 `clearSaslJaasConfig` / `normalizeJaasConfig` 与 apply 逻辑混在一起，无法脱离 Spring/DB 单测解码语义。

## 决定

1. 新增纯 Java `service/ClusterUpdateCodec`：
   - `decode(Map<String, Object>)` 产出 typed `ClusterUpdate`，其中每个字段用 `Patch<T>(present, value)` 区分「键未传」与「键存在且为 null」；
   - `clearSaslJaasConfig` 与 `normalizeJaasConfig` 逻辑收敛在 codec：`clear=true` 置 `Patch.of(null)` 优先，否则空白/纯前缀 JAAS 归一化后为 null 时不生成 patch；
   - 所有强转与 `saslMechanism` 去空白在解码期完成，未知键忽略。
2. `KafkaClusterService.updateCluster` 改为 `decode` + 逐字段 apply + 发布 `ClusterConfigChangedEvent`；`createCluster` 复用 `ClusterUpdateCodec.normalizeJaasConfig`。
3. 新增 `ClusterUpdateCodecTest` 纯单测：全字段绑定、absent/null、强转异常、未知键、清空优先与 JAAS 规范化。

## 边界

- **不改** HTTP/DB 契约、Controller API 签名与响应形状、清空/空白/未知键语义与文案（仅搬不改）；codec 无 Spring/DB 依赖。
- **不改** GLOSSARY.md、ADR 0001-0059、前十轮 62 个候选、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
