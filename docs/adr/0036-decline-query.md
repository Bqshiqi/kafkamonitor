# ADR 0036：骤降查询单一 seam

- 状态：已接受
- 日期：2026-12-23

## 上下文

ADR-0017 已在 `ConsumptionStatSource` 增加 `declineHits` typed 出口供告警引擎使用，但
`ConsumptionStatService.declineReport` 仍独立保留一份重复管线：groupFilter → declineWindow →
仓储查询 → HourlyRow 映射 → `analyzeDecline` → `toMap()`。Controller 与 AlertEngine 因此各走
一条查询链路，过滤与映射口径存在漂移风险。

## 决定

1. `ConsumptionStatSource` 增加 `DeclineReport declineReport(...)` 作为骤降查询的单一 typed
   出口；`declineHits` 保留为接口 `default` 方法，委托 `declineReport(...).items()`，
   告警引擎调用点不变。
2. `DefaultConsumptionStatSource.declineReport` 承接原 Service 侧全部管线（过滤、窗口、仓储查询、
   HourlyRow 映射与 `analyzeDecline`）；`ConsumptionStatService.declineReport` 删除重复管线，
   仅委托 `statSource.declineReport(...).toMap()`。
3. 新增 `DeclineQueryTest` 纯单测：窗口与 topic/group 过滤、HourlyRow 映射、Service 委托 Map
   契约一致性与告警 HIT 出口同源。

## 为什么

- Controller（经 Service 投影 Map）与 AlertEngine（HIT 列表）共用 Source 同一 typed 出口，
  消除重复实现与口径漂移；HTTP 响应结构与告警语义不变。
- 保留 `declineHits` 默认方法，兼容 ADR-0017 的告警 typed 契约，避免改动 AlertEngineService。

## 边界

- **保留** `ConsumptionStatService.declineReport` 的 `Map<String,Object>` 返回契约与外层字段顺序，
  **不改** HTTP 响应结构、DB schema/entity、Controller 与前端契约。
- 本 ADR 收口 ADR-0016/0017 中 `declineReport` 的查询实现位置（从 Service 移至 Source），
  不修改既有 ADR；不改 GLOSSARY.md、ADR 0001-0032、0038 与组 A 改动。
