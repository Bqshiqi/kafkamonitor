# ADR 0008：页面注册 seam，终止 initPage 全局名 dispatch

- 状态：已接受
- 日期：2026-12-21

## 上下文

ADR 0005 建立了共享层与 `compat.js`（`window.kafkamonitor`），但 `app.js` 的 `initPage()` 仍按 URL 把 9 个页面硬编码成全局函数名直接调用（`loadAcls/loadAlerts/loadBrokerHealth/loadRebalance/initInspectionPage/initConsumptionStatPage/loadUsers/loadRoles/loadAuditLogs`）。新增页面必须改 `app.js`，且模块迁移后初始化入口仍依赖全局名，违背"按页面 module 自治"的方向。这些页面同时被模板约 129 处静态 `onclick` 依赖，其中 7 个初始化函数还兼作刷新按钮的 onclick，无法一并把全局清零。

## 决定

1. 新增共享层 `page-registry.js`（ES module），导出 `registerPageInitializer(pageKey, fn)`（存函数引用，后注册覆盖前者，非法入参仅告警不抛）、`runPageInitializer(pageKey)`（同步调用，try/catch 隔离异常并 console.error）、`getPageInitializer`。
2. 内置过渡期 `FALLBACK_GLOBAL_NAMES` 映射表（pageKey→全局函数名），未迁页面按全局名回退；**在调用时**读取 `window[name]`（不缓存），以兼容经典脚本解析期定义的全局函数。每迁完一个页面删除一条，9 个页面全部迁移后表已清空。
3. `compat.js` import 该 module 并挂到 `window.kafkamonitor.pageRegistry`（保留已有字段，不覆盖全局），供经典脚本 `app.js` 访问。
4. `app.js` 的 `initPage()` 计算 `pageKey = pathname.split('/').filter(Boolean).pop()`，把这 9 个页面函数分支统一改为 `runPageInit()`（内部调用 `registry.runPageInitializer(pageKey)`）；app.js 自身初始化函数（topics/consumers/performance/producers/monitor/connect/overview/cluster-config 等）与门户分支保持直接调用，告警轮询不变。
5. 页面迁移：
   - `broker-health.html` 已是 module，作样板——顶层 import 并 `registerPageInitializer('broker-health', loadBrokerHealth)`，保留 window 桥。
   - 其余 8 页内联脚本与 app.js 双向耦合深（大量 onclick 全局函数 + `fetchWithTimeout/escapeHtml/fmtTime` 等全局符号），改为 module 风险过高：**保留经典 script 不动**，各自追加一个极小 module 脚本，顶层 import 并 `registerPageInitializer('<key>', window.<fn>)`。module deferred 在 DOMContentLoaded 前执行，此时经典脚本已定义好全局函数。
   - 不追求零全局：所有 window 桥与 onclick 全局函数原样保留，seam 只接管初始化入口。
6. 测试：`src/test/javascript/page-registry.test.js`（注册/覆盖/回退/异常隔离/非法入参 + 契约断言），`node --test` 全绿。

## 为什么

- 把"initPage 该调谁"从 app.js 的 if/else 硬编码，下移到各页面在自己的脚本里显式声明，新增页面不再改 app.js。
- 注册表存函数引用而非全局名，彻底终止按全局名 dispatch；同时保留 window 桥，使约 129 处 onclick 与 7 个兼作刷新按钮的初始化函数零破坏。
- 降级路径（经典 script + 独立注册脚本）把风险限制在最小改动，避免大页面转 module 时遗漏 window 桥导致 onclick 失效。

## 考虑过的方案

- **8 个大页面整体改 `type="module"`**：需为每个 onclick 函数补 `window.x = x` 并处理全局符号引用，遗漏即破坏功能，风险过高，本期采用降级路径。
- **改 app.js 直接 `window[name]()` 查表**：仍是按全局名 dispatch，且无法隔离异常，拒绝。
- **删除所有 window 桥追求零全局**：需改写约 129 处 onclick，超出本 seam 范围，拒绝。
