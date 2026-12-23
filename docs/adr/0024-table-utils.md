# ADR 0024：表格分页与列排序纯函数 seam

- 状态：已接受
- 日期：2026-12-22

## 上下文

全站 28 张静态 table + 1 处 JS 生成表全部是字符串拼接 + `innerHTML`，没有统一渲染函数。前端零客户端分页/排序：唯一分页是 `audit.html` 的服务端分页（30 条），topics / consumers / alerts events 等大表都是全量渲染，inspection 后端固定 `size=100`。空态文案散落在各处 `innerHTML='暂无…'`，行数提示稀少。直接在各页铺开分页/排序 UI 控件改动面太大，且与已建立的「单 module + window 桥」契约冲突。

## 决定

1. 新建 `js/shared/table-utils.js`（ES module，纯函数），导出三个函数：
   - `paginate(rows, page, size)` → `{ rows, page, size, total, totalPages, start, end }`。`page<1` 归 1、`page>totalPages` 归末页、空数组 `totalPages=0`；`size` 非正整数退化为全部行；`start/end` 为 0 基切片下标（`end` 不含）；返回新数组，不改入参。
   - `sortRows(rows, key, dir)` → 稳定排序（相等 key 按原下标），`dir` 为 `'asc'`/`'desc'`，支持嵌套 key（`a.b`）与缺失值（`null`/`undefined` 恒排末尾、保持原相对序），返回新数组。
   - `renderState(container, kind, count, options)` → 用 DOM API（`createElement` + `textContent`）渲染 `'empty'`（默认「暂无数据」）或 `'count'`（默认「共 N 条」）提示；`kind='none'` 不渲染。仅读 `globalThis.document`。
2. 仅接入两个已 module 化的大表：`consumption-stat.html` 分区表（`renderCsPartitions`）与 `inspection-report.html` 历史表（`loadInspectionHistory`）。两页顶层 `import` table-utils，渲染前先 `sortRows` + `paginate`（`page=1`、`size=全部`），再用 `renderState` 输出「共 N 条」提示，渲染使用处理后的切片。
3. 新增 `table-utils.test.js`（node --test + document stub），覆盖分页切片/越界/空数组/不改性、排序 asc/desc/稳定性/缺失值/嵌套 key/不改性、三种 state 渲染；并更新 `page-registry.test.js` 契约测试的 shared 模块映射以纳入新模块。

## 为什么

- 纯函数 seam 把「分页/排序的数据变换」与「UI 控件」解耦：先验证数据层正确，再决定控件形态，避免一次性改动 28 张表。
- 不改原数组、稳定排序、缺失值规则明确，便于在任意表复用且结果可预测；`textContent` 渲染不引入 HTML 注入面。
- 仅依赖 `globalThis.document`，可在 Node 用 stub 直接测，无需浏览器或后端。

## 边界

- **仅两个样本表接入**，且只做纯函数处理 + 「共 N 条」提示；**不新增分页/排序 UI 控件**，控件留后续轮次。
- 与 `feedback.state` 的分工：`feedback.state` 管 loading/empty/error 三态（含重试按钮），`renderState` 只管表格内的空态/行数提示，二者并存不互相替代；inspection 历史表仍是 `state()` 空态 + `renderState` 计数叠加。
- 不动后端与 API 契约；不改 ADR 0001-0023、GLOSSARY.md、前四轮候选与第五轮既有改动、docs/agents、CLAUDE.md、两份 docx；不写真实凭据。
