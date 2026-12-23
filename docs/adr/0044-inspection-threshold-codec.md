# ADR 0044：阈值 JSON codec 与配置覆盖合并（InspectionThresholdCodec / InspectionConfigOverlay）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`InspectionConfigService` 同时承担阈值 JSON 解析/序列化（`parseThreshold` / `toJson`）与
`DefaultItem + InspectionItemConfig → InspectionItemConfigView` 合并（`toView`），既混入了
Gson 细节与 JPA 实体读取，又无法独立测试坏 JSON、非法 dir 与配置覆盖优先级。

## 决定

1. 新增纯 `service/inspection/InspectionThresholdCodec`（仅依赖 Gson 与 typed DTO，无 Spring/DB
   依赖；Gson 用于保持既有 DB/HTTP JSON 形状不变）：`parse` / `normalize` / `serialize`，
   支持可选的 error 回调以保留 Service 的 warn 日志；坏 JSON 回退 `InspectionThreshold.none()`，
   非法 dir 静默归一为 `upper`，序列化失败返回 null。
2. 新增纯 `service/inspection/InspectionConfigOverlay`（仅标准库 + typed DTO）：`Override` record
   承接 DB 实体字段投影，`view(DefaultItem, Override)` 按原 `toView` 优先级合并启用/严重级别/建议/
   权重/阈值，并用 `InspectionCatalog.describe` 生成阈值描述。
3. `InspectionConfigService` 保留全部公共方法与事务/降级行为，改调 codec 与 overlay；JPA 实体到
   `Override` 的投影留在 Service 层，维护纯核无 DB 依赖。
4. 新增 `InspectionThresholdCodecTest` 与 `InspectionConfigOverlayTest` 纯单测，覆盖坏 JSON、
   非法 dir、覆盖合并、空白字段默认回退与坏阈值降级。

## 为什么

把 JSON 编解码与默认/覆盖合并沉淀为两个纯 seam，使配置降级行为可独立验证；DB/HTTP 形状与
`InspectionThreshold.evaluate` 判定逻辑保持不变（pass=null 时恒 PASS，evaluate(null) 仍为
COLLECT_FAILED）。

## 边界

- **不改** DB/HTTP 契约、表结构、Controller 签名、`InspectionThreshold.java:57-69` evaluate 逻辑
  与评分/阈值/封顶语义（ADR-0012/0025）。
- **不改** GLOSSARY.md、ADR 0001-0038、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
