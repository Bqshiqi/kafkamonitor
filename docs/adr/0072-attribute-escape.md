# ADR 0072：属性位 escapeHtml 残留收口到 escapeAttr / actionAttrs

- 状态：已接受
- 日期：2026-12-24

## 上下文

ADR 0022 / 0043 / 0066 已将动态 `onclick` 收口到 `data-action` + `escapeAttr` / `actionAttrs`，
但 `app.js` 仍有 9 处 `data-action` 按钮的 `data-name` / `data-group-id` 采用 `escapeHtml`
插值，另有 `topicConfigRowHtml` 的 `<tr data-name/data-original>` 与消费者组行的
`row.setAttribute('data-group-id', ...)`；`rebalance.html` 也有 1 处 `data-group-id`。
`escapeHtml` 基于 `div.textContent -> innerHTML`，在真实浏览器中不保证转义引号，
用于双引号包裹的 HTML 属性存在截断风险。

## 决定

1. 上述 12 处 `app.js` 属性位与 1 处 `rebalance.html` 属性位统一改用 `escapeAttr`
   （与 `actionAttrs` 同转义器，同时处理 `& < > " '`）；DOM 结构、按钮 class、文案与
   `ACTION_PARAMS` 传参完全不变。
2. 文本节点（`<span class="topic-name">`、`<span class="group-id">`、表格单元格等）
   继续使用 `escapeHtml`。
3. `action-delegate.test.js` 扩充契约断言：`app.js` 与 `rebalance.html` 无
   `data-* = ... escapeHtml` 残留（`setAttribute` 属性位同样检查）、10 个动作的属性位
   均使用 `escapeAttr` 且 `ACTION_PARAMS` 齐备、文本节点仍用 `escapeHtml`、
   `escapeAttr` 对 5 类特殊字符的转义与防属性截断。

## 边界

- **不改** HTTP/DB 契约、DOM 结构、动作传参与文案；仅搬不改。
- **不改** GLOSSARY.md、ADR 0001-0071、前十一轮 69 个候选、第十二轮组 A 改动、
  docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
