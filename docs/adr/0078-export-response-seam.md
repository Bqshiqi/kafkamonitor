# ADR 0078：CSV/附件响应策略化 seam

- 状态：已接受
- 日期：2026-12-24

## 上下文

项目存在两套互不相容的 CSV 字节格式：审计日志导出带 UTF-8 BOM、`\n` 行尾、
CR/LF 折叠为空格（ADR-0069 记录其分歧仅记录不统一）；数据导出无 BOM、`\r\n` 行尾、
含换行/逗号/引号时整体加引号。此外 3 处下载响应头（审计 CSV、导出 CSV/JSON、巡检 PDF）
各自内联构造，文件名编码方式各不相同（裸 `filename`、`setContentDispositionFormData`、
`ContentDisposition.filename(name, UTF_8)`）。

## 决定

1. 新增 `common/CsvWriter`（纯 Java，仅标准库 + `Map`）：以 `Policy.AUDIT_LOG` 与
   `Policy.EXPORT` 两套显式 policy 分别承载上述两套格式，提供 `escape` / `row` /
   `auditLogCsv` / `tabularCsv`。两套 policy 绝不合并。
2. `AuditLogQuerySpec.csv` / `csvRow` 委托 `Policy.AUDIT_LOG`（新增 `csvFields` 供
   Controller 复用时间戳与列序），`BatchPlanner.toCsv` / `escapeCsv` 委托 `Policy.EXPORT`；
   两处现有方法签名与 `BatchPlannerTest`、`AuditLogQuerySpecTest` 保持不变。
   `AuditLogController.export` 改调 `CsvWriter.auditLogCsv`。
3. 新增 `common/DownloadResponse`：收口 3 处响应头构造——
   `auditLogCsv`、`export`（CSV/JSON）、`inspectionPdf`。仅依赖 spring-web HTTP 类型，
   不触碰 DB / Service；Content-Type、Content-Disposition 与文件名编码逐字不变。
4. 新增 `CsvWriterTest` / `DownloadResponseTest`：两套 policy 字节格式逐字保真、
   分歧显式断言、3 处响应头与原构造等价。

## 边界

- **不改** HTTP/DB/Kafka 契约、Controller API 签名与响应形状、CSV 字节格式与文案。
- **不改** GLOSSARY.md、ADR 0001-0075、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
