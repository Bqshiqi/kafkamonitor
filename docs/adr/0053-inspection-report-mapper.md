# ADR 0053：巡检报告 DTO↔Entity 往返映射下沉为纯 Mapper（InspectionReportMapper）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`InspectionService` 在 `persist` / `getReportDetail` / `toSummary` 中内联了 5 组
`InspectionReportResult` ↔ `InspectionReport` / `InspectionItem` ↔ `InspectionItemResult` /
`InspectionReport` → `InspectionReportSummary` 的字段逐个拷贝，并重复 `nvl(Integer)`、
`durationMs == null ? 0L : ...`、`Boolean.TRUE.equals(capped)` 等 null 归一逻辑。
映射与仓储/事务 IO 混在一起，无法脱离 Spring/DB 做往返纯单测。

## 决定

1. 新增纯 Java `service/inspection/InspectionReportMapper`（无 Spring / DB 依赖，仅依赖
   DTO/Entity POJO 与纯 `InspectionScorer.aggregateDimensions`；`createdBy` / `createdAt`
   由调用方传入，时间仍由 `Clock` 决定）：
   - `toEntity(r, createdBy, createdAt)` / `toItemEntities(r, reportId)`：报告结果与维度明细 → 实体；
   - `toItemResults(rows)` / `toResult(r, items)` / `toSummary(r)`：实体 → 结果/摘要 DTO，
     收口全部 `nvl`、durationMs 与 capped 归一。
2. `InspectionService` 仅保留事务与仓储调用（5 组映射改调 mapper），删除私有 `toSummary` 与 `nvl`；
   所有公共方法签名不变。
3. 新增 `InspectionReportMapperTest` 纯单测：往返映射、null 归一、空维度、摘要投影与 capped 语义。

## 边界

- **不改** HTTP/DB 契约、DB schema/entity、Controller 签名、字段语义与异常/日志文案（仅搬不改）；
- **不改** GLOSSARY.md、ADR 0001-0052、前九轮 55 个候选、docs/agents、CLAUDE.md 与两份 docx；
  不写真实密码。
