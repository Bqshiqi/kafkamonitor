# ADR 0059：app.js 遗留四全局工具委托 shared

- 状态：已接受
- 日期：2026-12-23

## 上下文

沿用 ADR 0042/0043 的兼容范式，`app.js` 已把 `escapeAttr`、`actionAttrs`、`mutate` 改为 `window.kafkamonitor.*` 薄委托；但 `formatNumber`、`escapeHtml`、`fmtTime`、`fetchWithTimeout` 四个全局工具仍保留与 `shared/dom-utils.js`、`shared/http-request.js` 重复的旧实现，存在语义漂移风险。大量内联 `onclick` 与经典脚本仍依赖这四个全局名，不能直接删除。

## 决定

1. 保留四个全局函数名与默认参数（`fetchWithTimeout(url, options = {}, timeoutMs = 15000)`），函数体改为薄委托：
   - `formatNumber(num)` → `window.kafkamonitor.formatNumber(num)`
   - `escapeHtml(str)` → `window.kafkamonitor.escapeHtml(str)`
   - `fmtTime(t)` → `window.kafkamonitor.fmtTime(t)`
   - `fetchWithTimeout(url, options, timeoutMs)` → `window.kafkamonitor.fetchWithTimeout(url, options, timeoutMs)`
2. `compat.js:28` 已通过 `Object.assign(window.kafkamonitor, ..., domUtils, ...)` 与 `httpRequest` 暴露四者，无需改动 compat 挂载；`shared/http-request.js` 的 `DEFAULT_TIMEOUT_MS = 15000` 与原默认值一致。
3. `page-registry.test.js` 扩充契约断言：四全局函数体均为 `window.kafkamonitor.*` 单行委托且无旧实现残留，compat 命名空间包含 `formatCompact`/`fetchWithTimeout`；既有「compat 不覆盖全局符号」与「app.js 旧函数暂不删除」断言保持不变。

## 为什么

在零破坏现有页面全局符号的前提下，将实现收敛到 shared 层，与 ADR 0042/0043 同一范式，避免重复实现导致行为分叉。

## 边界

- **不改**全局符号名、函数签名、返回契约、错误/403 Toast 与超时语义；不改 HTTP/DB 契约与页面 DOM 契约。
- **不改** GLOSSARY.md、ADR 0001-0058、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
