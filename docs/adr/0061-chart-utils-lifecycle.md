# ADR 0061：chart-utils 生命周期收尾（destroy+new 全量接入 upsertChart）

- 状态：已接受
- 日期：2026-12-24

## 上下文

`shared/chart-utils.js` 的 `upsertChart(canvasOrId, config, registry, keyOpt)` 已在性能链路的两处
20s 刷新图接入，但 `app.js` 与 4 个页面 module 仍有 14 处 `destroy()+new Chart()`：
`app.js` 的概览三图、`renderLineChart`、`renderPerfTimeseriesChart` / `renderTrendLineChart`
的兼容桥兜底、`renderPerfEfficiencyChart`、`renderProducerRankChart`、`renderEmptyChart` 兜底，
以及 `broker-health.html` / `consumption-stat.html`（两处）/ `inspection-report.html`。
高频刷新反复重建画布与事件监听，与 ADR 0059 建立的共享层 seam 不一致。

## 决定

1. `app.js` 8 个真实图表创建点统一走 `kmChartUtils().upsertChart(...)`，registry 沿用原有
   `chartInstances` / `perfChartInstances` / `producerChartInstances`，显式 key 与原实例键一致
   （`brokerStatus` / `topicPartition` / `consumerLag` / `line_<canvasId>` / `perf_<canvasId>` /
   `<canvasId>`）；config 内容与视觉效果逐字保留，仅替换创建方式。
2. 3 处「兼容桥未就绪兜底」的原 `destroy+new` 一并删除：`compat.js` 是 layout 中的 deferred
   module，`DOMContentLoaded` 前已挂载 `window.kafkamonitor`，兜底属死代码；`renderEmptyChart`
   收敛为 `renderChartState`。
3. 4 个页面 module 直接 `import { upsertChart }`，以模块内 registry 常量
   （`bhChartInstances` / `csChartInstances` / `insChartInstances`）替换旧的单例 chart 变量；
   `consumption-stat.html` 两处渲染共用 `csChart` key，天然复用同一实例。
4. **保留**两处空数据伪造 Chart（`renderLineChart` 与 `renderProducerRankChart` 的空状态分支）：
   不引入 `renderChartState` 行为变更，占位图与正常图 `type` 不同（bar vs line），不能原地
   `update()`，故这两处仍按原语义 `destroy()+new Chart()`；`renderLineChart` 用实例标记
   `__emptyStateChart` 在切回折线数据前销毁占位实例，保证视觉等价。
5. `chart-utils.test.js` 增补缺省 key（`canvasOrId` 字符串 / `canvas.id`）与显式 key 的匹配、
   隔离、复用断言，以及「8 处接入 + 4 模板 import + 仅两处占位 Chart」契约断言；
   `page-registry.test.js` 最小增补 `chart-utils.js` 的 data-URL 映射以维持模块求值契约。

## 为什么

统一走 `upsertChart` 后，刷新只替换 `data`/`options` 并 `update()`，不再重建画布；
registry key 显式对齐原有实例键，行为、文案与视觉完全不变。

## 边界

- **不改** HTTP/DB 契约、业务函数签名、页面 DOM 契约与图表 config / 视觉效果；仅搬不改。
- **不改** GLOSSARY.md、ADR 0001-0060 / 0062-0065、前十轮 62 个候选、组 A/B 改动、
  docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
- 例外：两处空状态伪造 Chart 及其必要的 `destroy()` 按决定 4 原样保留。
