# ADR 0025：巡检目录与评分/展示策略下沉

- 状态：已接受
- 日期：2026-12-23

## 上下文

29 条巡检项默认元数据（`DefaultItem` + `DEFAULTS`）内嵌在 `InspectionConfigService`，评分/封顶/评级
（`DIMENSIONS`、`CAP_SCORE`、`aggregateDimensions`、`gradeCode`/`gradeName`）内嵌在 `InspectionService`，
状态文案与风险筛选文案又散落在 `InspectionPdfService` 与 `InspectionThreshold`。目录、评分与展示三件事
互相缠绕，既无法脱离 Service/Spring 单测目录与评分策略，也容易在未来改动中出现文案与阈值口径漂移。

## 决定

1. 新建纯 Java 包 `service/inspection`（无 Spring/DB 依赖）：
   - `InspectionStatus`：4 个状态常量（PASS/WARN/FAIL/COLLECT_FAILED）与 `statusText`、`messageFor`、
     `orEmpty` 文案同源；`EMPTY_TEXT = "-"` 保留哨兵语义。
   - `InspectionCatalog`：迁入 29 条默认元数据（8 字段 `DefaultItem`），提供 `defaults()`（不可变保序）、
     `defaultOf(code)`、`describe(threshold, unit)` / `DefaultItem.describe(unit)`；`Code` 常量类收 29 个
     String code，**不引入 enum**，保留 String 边界兼容 DB/JSON。
   - `InspectionScorer`：纯静态策略，**只搬不改**，收口 `aggregateDimensions`、`weightedScore`、
     `evaluate`（含严重级 FAIL 封顶 74 与四态计数）、`gradeCode`/`gradeName`、`statusText`、
     `hasSuggestion`、`riskLines`；`EMPTY_TEXT` 委托 `InspectionStatus`。
2. `InspectionConfigService` 删除本地 `DefaultItem`/`DEFAULTS`，改调 Catalog；`parseThreshold`、
   `toView` 合并逻辑、`listConfigs` 读库异常降级与顺序保持不变。
3. `InspectionService` 删除本地状态字面量、`DIMENSIONS`/`SEV_CRITICAL`/`CAP_SCORE` 与评分/评级方法；
   `ItemCtx.add` 8 参数签名与 59 处调用点不动，评分与结论文案改调 Scorer/Status。
4. `InspectionPdfService` 改调 `InspectionScorer.statusText`/`riskLines`/`hasSuggestion`，删除重复状态映射与
   `"-"` 哨兵判断；`InspectionThreshold` 的 4 个 `STATUS_*` 引用 `InspectionStatus` 常量。
5. 新增 `InspectionCatalogTest`（29 条完整性、4 维度覆盖、顺序、defaultOf、describe 边界）与
   `InspectionScorerTest`（全健康 100、严重 FAIL 封顶 74、COLLECT_FAILED 不计分、评级/文案/风险筛选边界）。

## 为什么

- 目录元数据与评分/展示策略成为可独立复用的纯 Java seam，可脱离 Spring Context、DB 与 Kafka 单测。
- 状态值、文案与 `"-"` 哨兵各只有一处定义，避免 Service/PDF/Threshold 三方漂移；PDF 仅保留排版职责。
- 严守 ADR-0012「评分/阈值/权重/封顶逻辑不变」：不调整分数、封顶、评级、排序或任何输出文案。

## 边界

- **不引入 enum**：29 个 code 保持 String 常量，兼容 DAO、JSON 与历史报告数据。
- **保留 `"-"` 哨兵**：`EMPTY_TEXT` 与既有 DB / JSON / PDF 输出语义一致。
- **不动取数侧、Controller API 契约、DB schema、评分/封顶/评级语义**；不改 ADR 0001-0024、
  GLOSSARY.md、前五轮 27 个候选、docs/agents、CLAUDE.md 与两份 docx；不写真实凭据。
