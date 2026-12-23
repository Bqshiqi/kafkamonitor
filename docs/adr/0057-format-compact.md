# ADR 0057：紧凑数字格式化七处收口 formatCompact

- 状态：已接受
- 日期：2026-12-23

## 上下文

`app.js`、`overview.html`、`rebalance.html` 共 7 处调用点（app.js 3 处、overview.html 3 处、rebalance.html 1 处）各自手写 `>=1000000 → toFixed(1)+'M'`、`>=1000 → toFixed(1)+'K'` 的紧凑数字格式化，阈值、小数位与后缀完全一致却分散维护，容易出现更新漂移。

## 决定

1. `shared/dom-utils.js` 新增纯函数 `formatCompact(n)`：`n = n || 0`；`>=1000000` 返回 `(n/1000000).toFixed(1)+'M'`，`>=1000` 返回 `(n/1000).toFixed(1)+'K'`，其余原样返回。`compat.js:28` 的 `Object.assign(window.kafkamonitor, ..., domUtils, ...)` 自动暴露 `window.kafkamonitor.formatCompact`。
2. `app.js` 新增薄委托 `formatCompact(n)`，替换 `loadMonitorCharts` 与 `updateMonitorFromSnapshot` 的 `statTotalLag` 赋值以及 `renderConsumerLagChart` 的 y 轴 ticks 回调共 3 处。
3. `overview.html` 的 `formatRate` 保留 `Math.round` 小值取整与「 条/分」后缀拼接，仅把紧凑分支委托 `window.kafkamonitor.formatCompact(v)`；`formatNum` 与 `rebalance.html` 的 `formatNum` 直接委托 `formatCompact`。页面经典脚本在 DOMContentLoaded 后才调用，`compat.js` 此时已就绪。
4. `dom-utils.test.js` 增补阈值边界用例与 7 处原逻辑等价性对照（含空值、字符串、NaN、负数），并断言三文件不再残留手写紧凑格式化。

## 为什么

阈值、小数位与后缀由单一纯函数保证，页面侧仅剩后缀与取整等展示语义；`formatCompact` 为纯函数，可在 Node 中无 DOM stub 直接单测。

## 边界

- **不改** HTTP/DB 契约、业务函数签名、页面 DOM 契约与任何输出文案；数值取整与「 条/分」后缀语义逐点保真（仅搬不改）。
- **不改** GLOSSARY.md、ADR 0001-0056、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
