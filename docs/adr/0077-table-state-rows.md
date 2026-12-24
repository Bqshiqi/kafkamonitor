# ADR 0077：表格空/错误态行渲染 seam

- 状态：已接受
- 日期：2026-12-24

## 上下文

10 个页面模板中散落 15 处手写 `<tr><td colspan="..." class="...">…</td></tr>` 空/加载/错误态行，
其中错误态直接把 `e.message` 拼进 `innerHTML`，存在注入风险且样式类名难以统一维护。

## 决定

- `shared/table-utils.js` 新增 `renderTableState(tbody, colspan, kind, message)`：清空 `tbody` 后以 DOM API
  创建 `<tr><td colspan="..." class="...">`，`message` 通过 `textContent` 写入；`kind` 取
  `empty` → `text-center text-muted py-3`、`muted` → `text-muted`、`error` → `text-danger`（亦支持直接传 class）。
  `tbody`/`document` 缺失时优雅返回，与 `renderState` 风格一致。
- `shared/compat.js` 通过 `Object.assign(window.kafkamonitor, ..., tableUtils)` 暴露给经典脚本，
  不覆盖任何全局符号；module 页直接 import。
- 替换 15 处模板行（`acl`3、`alerts`2、`audit`1、`broker-health`1、`consumption-stat`1、
  `inspection-report`3、`rebalance`1、`roles`1、`topics`1、`users`1）：仅搬不改，保留原有 class、文案、
  colspan 与 DOM 结构；原 `escapeHtml(data.error/e.message)` 改为传原文，由 `textContent` 安全渲染避免双重转义。
  3 处静态初始 `<tbody>` 行改由页面初始化/打开弹窗时调用 `renderTableState` 渲染。
- `table-utils.test.js` 扩充 DOM 结构、class 映射、清空旧行、`e.message` HTML 注入防护与空容器用例；
  `page-registry.test.js` 扩充 compat 命名空间对 `renderTableState` 的断言。

## 边界

- 不改 HTTP/DB 契约、不改业务函数签名与页面 DOM 契约；`app.js` 内的 `colspan=` 行不属本次收口范围。
