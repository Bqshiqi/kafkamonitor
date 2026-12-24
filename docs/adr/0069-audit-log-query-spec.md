# ADR 0069：AuditLogQuerySpec 下沉审计日志查询规格纯核

- 状态：已接受
- 日期：2026-12-24

## 上下文

`AuditLogController` 内联 `parseStart` / `parseEnd` / `clampPage` / `clampLimit` / 导出 limit 钳制、
`buildSpec` JPA Criteria 条件组装与 10 列 CSV 行格式化，查询规格与 HTTP 层耦合、难以单独回归。

## 决定

1. 新增 `security/AuditLogQuerySpec`：`parseStart`、`parseEnd`、`clampPage`、`clampLimit`、
   `clampExportLimit`、`buildSpec`、`csv`、`csvRow`，从 Controller 原样搬迁，保留全部语义与 CSV 字节格式。
   - 除 `buildSpec` 因 JPA Criteria 需要 Spring Data JPA 的 `Specification` / `Predicate` 类型外，
     其余方法均为纯 Java（无 Spring / DB 依赖）。
2. `AuditLogController` 的 `search` 与 `export` 改调 `AuditLogQuerySpec`；BOM、表头、响应头、
   分页 `Sort` 与导出换行仍留在 Controller，输出字节逐字不变。
3. 新增 `AuditLogQuerySpecTest` 纯单测：日期/日期时间边界解析、分页与导出钳制、
   Criteria 条件顺序与 conjunction 回退、CSV 转义与列顺序。
4. `AuditLogQuerySpec.csv` 将 `\r` / `\n` 替换为空格（不额外加引号），与 `BatchPlanner.escapeCsv`
   对换行加引号的做法存在分歧；该分歧仅记录不统一，不改导出 CSV 字节格式。

## 边界

- **不改** HTTP/DB 契约、Controller API 签名与响应形状、CSV 字节格式与文案；仅搬不改。
- **不改** GLOSSARY.md、ADR 0001-0068、前十一轮 69 个候选、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
