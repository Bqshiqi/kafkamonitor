# ADR 0063：巡检项编码/单位与 Catalog 单向绑定

- 状态：已接受
- 日期：2026-12-24

## 上下文

`InspectionCatalog`（ADR 0025）已是 29 项默认元数据的唯一权威，但 `InspectionCheckPlanner`（ADR 0039）
仍内联 50 处裸编码字符串、17 处 `addNum` 单位字面量与 4 处维度 category 常量，且 `ItemCtx.add/addNum/addDirect`
分别接收 `category/code/unit` 三个自由字符串。编码、单位、分类与目录之间无编译期或运行期绑定，
后续调整目录元数据容易与推导侧产生漂移。

## 决定

1. `InspectionCheckPlanner.ItemCtx` 的三个入口统一改收 `InspectionCatalog.Code` 常量（String 边界，
   仍不引入 enum），经私有 `catalogDef(code)` → `InspectionCatalog.defaultOf(code)` 派生 `DefaultItem`
   （unit / category / name）：
   - `add(code, metric, value, ...)`、`addDirect(code, metric, status, ...)` 用 `def.category()` 装配结果分类；
   - `addNum(code, value, ...)` 删除 unit 参数，实测值单位取 `def.unit()`；
   - `build(def, cfg, ...)` 的 itemName 保持 cfg 优先、catalog `def.name()` 兜底，维持 DB 覆盖与既有测试语义。
   - 未知 code 快速失败（抛 `IllegalArgumentException`），避免静默产出错误分类/单位。
2. 四个 `inspect*` 方法、`checkTopicConfigRisks` 与 `addRateDrop` 的 50 处裸编码改为 `Code.*` 常量，
   删除 `CAT_*` 与 `String cat` 局部变量；实测值中直接拼接单位的 6 处改用 `catalogDef(code).unit()`。
   结论/建议文案中的单位属于文案语义，原样保留。
3. `InspectionCheckPlannerTest` 扩充两条纯单测：`catalogCodeConstantsCoverAll29DefaultsWithConsistentCategoriesAndUnits`
   断言反射枚举的 `Code` 常量与 `defaults()` 一一对应、分类前缀一致；
   `planKeepsAll29OutputsEquivalentToCatalogMetadataAndUnits` 断言 29 项输出字段、阈值描述与实测值/单位等价。

## 边界

- **不改** HTTP/DB 契约、29 项输出字段/单位/文案与评估语义；仅搬不改。
- 新 seam 仍为纯 Java（仅标准库 + typed DTO），无 Spring / DB / 时钟依赖。
- **不改** GLOSSARY.md、ADR 0001-0062、0064、前十轮 62 个候选、第十一轮组 A 改动、
  docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
