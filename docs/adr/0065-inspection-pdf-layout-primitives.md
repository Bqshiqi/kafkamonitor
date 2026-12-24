# ADR 0065：InspectionPdfService 排版原语收口

- 状态：已接受
- 日期：2026-12-24

## 上下文

`InspectionPdfService` 概览/维度/明细三处表格重复 `new PdfPTable` + `setWidthPercentage(100)` +
`setSpacingAfter(...)`；维度表与明细表头两处重复构造居中灰底 `PdfPCell`；`labelCell`、`valueCell`、
`bodyCell` 各自重复 `new PdfPCell(new Phrase(...))`、padding、边框与垂直居中设置；
`labelCell` 还重复 `new Font(font, 9.5f, Font.BOLD)`，而调用方已持有同规格 `boldFont`。

## 决定

1. 抽出三个私有排版原语：
   - `table(widths, spacingAfter)`：统一 `PdfPTable` 宽度百分比与段后距；
   - `headerCell(text, boldFont, padding)`：统一灰底、边框、水平居中表头（不设垂直对齐，保留原 TOP 默认）；
   - `cell(text, font, padding, align)`：统一单元格构造、padding、边框、水平对齐与垂直居中。
2. `labelCell(text, boldFont)` 复用调用方传入的 `boldFont`（消除重复 `new Font`）并委托 `cell`；
   `valueCell(text, valueFont)`、`bodyCell(text, font, align)` 均委托 `cell`；
   `buildOverviewTable` 的 label/value 调用去掉多余的 `BaseFont` 实参，
   `buildDimensionTable` / `buildDetailSection` 删除不再使用的 `BaseFont` 形参。
3. 保持跨页拆分 `setSplitLate(false)`、`setHeaderRows(1)` 与封顶提示单元格不变；
   字体候选策略属于已放弃项，本 ADR 不涉及。

## 边界

- **不改** PDF 视觉输出（逐页内容流与改动前一致，仅测试输入的当前时间秒数导致时间戳字节差异）、
  冒烟测试断言与字体解析行为；不涉及 HTTP/DB 契约。
- **不改** GLOSSARY.md、ADR 0001-0064、前十轮 62 个候选、第十一轮组 A 改动、
  docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
