# ADR 0071：lineChartConfig / lineDataset 折线图 config/dataset 工厂

- 状态：已接受
- 日期：2026-12-24

## 上下文

`app.js` 4 处与 `templates/pages/consumption-stat.html` 2 处折线图各自内联完整的
`{ type: 'line', data, options }` 与 dataset 字面量，共用 `responsive` / `maintainAspectRatio` /
`animation: false` / 线宽等默认样式，而双 Y 轴、字号、legend 位置、interaction、空状态占位等
差异散落各处，难以统一回归。

## 决定

1. `shared/chart-utils.js` 新增纯函数：
   - `lineDataset(label, data, color, overrides)`：默认 `backgroundColor: color + '20'`、
     `tension: 0.3`、`borderWidth: 2`、`pointRadius: 1`，差异由 overrides 浅合并覆盖；
   - `lineChartConfig(labels, datasets, overrides)`：默认 `type: 'line'`、
     `data: { labels, datasets }` 与 `options`（`responsive` / `maintainAspectRatio: false` /
     `animation: false` / legend bottom 12/10 / `y.beginAtZero: true`），差异由 overrides 深合并保真
     （函数型值如 `ticks.callback` 直接透传，不污染默认配置）。
2. 6 处调用点全部改调工厂：`app.js` 的 `renderLineChart`、`renderPerfTimeseriesChart`、
   `renderTrendLineChart`、`renderPerfEfficiencyChart` 与 `consumption-stat.html` 的
   `renderCompareChart`、`renderCsChart`；双 Y 轴（`y`/`y1`）、字号（9/10/11）、legend 位置
   （top/bottom）与 `elements` / `interaction` 全部通过显式 overrides 逐项还原。
   经典脚本经 `compat.js` 的 `window.kafkamonitor.lineChartConfig/lineDataset` 接入；
   `consumption-stat.html` 直接 import，并保留原 `import { upsertChart }` 行与
   `upsertChart(canvas, { ... })` 调用形态以维持既有契约断言。
3. `chart-utils.test.js` 扩充工厂默认值、overrides 深合并/函数透传/不污染默认值与 6 处接入契约断言。

## 边界

- **不改** HTTP/DB 契约、业务函数签名、图表 config 内容与视觉效果；仅搬不改。
- **不改** GLOSSARY.md、ADR 0001-0070、前十一轮 69 个候选、第十二轮组 A 改动、
  docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
