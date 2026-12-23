# ADR 0047：ConfigEntry ↔ Config 编解码收口（ConfigCodec）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`Config` / `ConfigEntry` 与配置 Map、`AlterConfigOp` 的手写转换散落在 5 处：
`TopicModule` 的详情配置、批量配置、配置明细 3 处，以及 `ClusterOpsModule` 的
Broker 配置更新与 Topic 批量配置更新 2 处。两处写路径语义不同（Broker 一律 SET，
Topic 空值=DELETE），明细行另有敏感脱敏与排序，口径分散且难以脱离 Admin 单测。

## 决定

1. 新增纯 Java `service/admin/ConfigCodec`（无 Spring / DB 依赖，仅依赖 kafka-clients 的
   `Config` / `ConfigEntry` / `AlterConfigOp`）：
   - `toValueMap(Config)`：逐条 `name → value`，不脱敏、保留 null value；null config 返回空 Map；
   - `toEntryRows(Config)`：产出 `name/value/source/isDefault/isReadOnly/isSensitive` 明细行，
     敏感项 `value=null`，按 `name` 升序；null config 返回空列表；
   - `toAlterOps(Map)`（等价 `OpMode.SET`）与 `toAlterOps(Map, OpMode)`：
     `SET` 原样 SET（含 null / 空串），`SET_OR_DELETE` 对 null / 空串产出 `DELETE` 且 `ConfigEntry` 值为 null，
     均保持 Map 迭代顺序。
2. 5 处手写循环全部改调 `ConfigCodec`：
   - `TopicModule.getTopicDetail` → `toValueMap`；`getTopicsConfigs` → `toValueMap`（保留 `Config == null` 跳过）；
   - `getTopicConfigEntries` → `toEntryRows`；
   - `ClusterOpsModule.updateBrokerConfig` → `toAlterOps(configs)`；
   - `updateTopicsConfig` → `toAlterOps(effective, SET_OR_DELETE)`（trim / 空值校验仍留调用点）。
3. 新增纯单测 `ConfigCodecTest`：覆盖脱敏、默认值与 null source、排序、两模式 AlterOp、null 处理。

## 边界

- **不改** HTTP/DB 契约、Controller 签名、DB schema/entity 与文案语义（仅搬不改）；
- **保持**各调用点现有超时与 `includeSynonyms` 参数完全不变（5s / 20s / 10s+15s，不统一口径）；
- **不改** GLOSSARY.md、ADR 0001-0046/0048、前八轮 48 个候选、第九轮组 A 改动、
  docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
