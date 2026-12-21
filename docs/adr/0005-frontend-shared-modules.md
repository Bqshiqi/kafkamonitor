# ADR 0005：前端脚本重组为共享层 + 按页面 module

- 状态：已接受
- 日期：2026-12-21

## 上下文

`app.js` 约 4887 行、202 个顶层函数，承载约 156 处模板/JS 生成的 `onclick`，并被 10 个页面的内联脚本双向依赖（`initPage()` 反向调用页面内联函数，内联脚本正向调用 `API_BASE/currentCluster/fetchWithTimeout` 等全局符号）。仓库无 `package.json`、无前端插件，不能引入 npm 或打包器。需要改善可维护性，但必须零破坏现有页面。

## 决定

1. 采用**原生 ES modules**（`<script type="module">` + `export/import`），不引入 npm/打包器。
2. **渐进迁移**：先抽共享层，再按页面逐个迁成独立 module，不一次性重写 `app.js`。
3. 共享层两个实现层 module（不写入 GLOSSARY.md）：
   - `cluster-context.js`：`getStoredCluster/setStoredCluster/clearStoredCluster/CLUSTER_STORAGE_KEY/currentCluster()/requireCluster()`，从 `app.js:33-43` 抽取，行为一致。
   - `http-request.js`：`API_BASE/httpGet/httpPost/httpPut/httpDelete/fetchWithTimeout`，统一 15s 超时、403 Toast，返回 `{success, data, error}`，不抛异常；401 不处理，沿用现有拦截逻辑。
4. **兼容桥零破坏**：`compat.js` 仅把共享层导出挂到新命名空间 `window.kafkamonitor`，**不覆盖** `app.js` 任何全局符号；`app.js` 保持完全不动，未迁移页面继续用原全局函数。每迁完一个页面再逐步删除 `app.js` 对应旧函数。
5. `layout.html` 在 `app.js` 之后新增一个 `type="module"` 的 `compat.js` 入口（module 默认 deferred，不阻塞渲染）。
6. 首个迁移页面为 `broker-health.html`（内联脚本约 88 行）：改为 `type="module"`，import 共享层，并把 `loadBrokerHealth/toggleBrokerHealthAuto` 挂到 `window`，兼容 `initPage()` 全局调用与模板 `onclick/onchange`。
7. 测试用 Node 内置 `node --test`，放 `src/test/javascript/`，用 `data:` URL 加载 ESM 并 stub 浏览器全局，不引入 npm 依赖。

## 为什么

- 原生 ESM 与浏览器/Thymeleaf 静态资源天然兼容，避免引入构建链与额外运维成本。
- 渐进迁移 + 兼容桥把风险限制在单页面范围，任一时刻未迁移页面行为完全不变。
- 共享层只做抽取与封装，不改变现有 `{success,data,error}` 前端契约，也不改 401/403 语义。

## 考虑过的方案

- **打包器（webpack/vite）**：需引入 `package.json` 与构建步骤，违背仓库现状与零依赖约束，拒绝。
- **一次性重写 `app.js` 为 module**：需同时改写 156 处 `onclick` 与所有内联脚本，风险与工作量过大，拒绝。
- **共享层覆盖 `window` 全局符号**：会与 `app.js` 原函数冲突，破坏未迁移页面，拒绝；改为仅挂载新命名空间。
