# ADR 0023：统一轮询调度与 Chart 原地更新

- 状态：已接受
- 日期：2026-12-22

## 上下文

全站有 5 个自动刷新定时器各自裸用 `setInterval`（`app.js` 的告警 30s / 性能 20s / 生产者 20s、`broker-health.html` 60s、`overview.html` 30s），页面切到后台后仍持续发请求，失败时只 `console.warn`/Toast 而无退避，容易在后端抖动时形成请求风暴。性能页 20s 链路每次刷新都 `destroy()` 后 `new Chart(...)`，高频重建画布与事件监听、造成 GC 抖动；同时 `chart.umd.min.js` 在 `layout.html` 全局引入，20 个页面（含无图表的表单页）都要下载这份 UMD 包。

## 决定

1. 新建 `js/shared/poller.js`（ES module），导出 `poll(key, fn, intervalMs, opts = {})`，返回 `{ start(), stop(), isRunning(), failureCount, intervalMs }`；另导出 `stop(key)` / `stopAll()` / `get(key)`。
   - 递归 `setTimeout` 驱动，依赖 `globalThis.document` / `globalThis.setTimeout`，便于 Node stub。
   - `document.hidden` / `visibilityState === 'hidden'` 时清掉定时器暂停，可见时立即补一次并恢复常规节奏。
   - 连续失败按 `base × 2^failures` 退避，上限 `opts.maxInterval`（默认 5 分钟）；成功立即归零。
   - 同 key 重复 `poll` 先 `stop()` 旧控制器（幂等）；`opts.autoStart === false` 可手动启动。
2. 新建 `js/shared/chart-utils.js`（ES module），导出 `upsertChart(canvasOrId, config, registry, keyOpt)`、`renderChartState(canvasOrId, kind, message)`、`clearChartState(canvasOrId)`。已有实例直接替换 `data`/`options` 并 `update()`，绝不 `destroy`；空/错误用 DOM 占位（隐藏 canvas + 提示文本）并写 `aria-label`。依赖 `globalThis.Chart`，不依赖 app.js。
3. `compat.js` 把 `poller` 与 chart-utils 三个函数挂到 `window.kafkamonitor`，供经典脚本 `app.js` 使用；module 页（`broker-health.html`）直接 `import`。
4. 5 个定时器全部接入：告警 `poll('alerts', ...)`、性能 `poll('perf', ...)`、生产者 `poll('producers', ...)`、`broker-health`、`overview-cluster-tab`。原业务函数（`pollAlerts` / `loadPerformanceMetrics` / `loadProducers` 等）实现不变，只换调度方式；开关型定时器用控制器的 `stop()` 配合；`beforeunload` 统一调用 `poller.stopAll()`。
5. Chart 按需加载：从 `layout.html` 移除全局引入，由图表页各自加载。`performance.html` / `monitor.html` / `producers.html` / `overview.html` / `broker-health.html` / `rebalance.html` 用局部脚本标签（先于页面脚本执行）；`inspection-report.html` / `consumption-stat.html` 因既有「单 module 顶层注册」契约不允许经典脚本标签，改在 module 内 `await import('/js/chart.umd.min.js')`（UMD 挂到 `globalThis.Chart`）。
6. 新增 `poller.test.js`（document stub + 假时钟）与 `chart-utils.test.js`（伪 Chart 构造器），覆盖可见性门控、退避/重置、幂等、stopAll、原地 update、占位与 aria-label。

## 为什么

- 后台标签页无意义轮询与失败风暴是稳定性和资源浪费的主要来源；统一调度让 5 处定时器共享同一套可见性门控与退避策略，业务函数零改动。
- 原地 `update()` 保留画布与事件监听，避免 20s 高频下反复重建；DOM 占位比「伪造一张空 Chart」更语义化，且 `aria-label` 让辅助技术能读出状态。
- 按需加载让无图表页不再下载 Chart UMD 包；两页采用模块内动态导入是为了不破坏前几轮建立的「单 module + window 桥」契约与对应测试。

## 边界

- chart-utils **仅接入性能页 20s 链路**的 `renderPerfTimeseriesChart`、`renderTrendLineChart` 与 `renderEmptyChart` 三个代表函数；概览三图、生产者图、模板页图表仍保留原 `destroy + new`，不在本轮改造范围。
- `compat.js` 未就绪时，`app.js` 与 `overview.html` 回退到原 `setInterval`；相应 Chart 渲染回退到 `destroy + new`，保证零破坏兼容。
- 不修改 GLOSSARY.md、不修改 ADR 0001-0022、不动前几轮候选与两份 docx；不改业务函数实现、后端与任何凭据。
