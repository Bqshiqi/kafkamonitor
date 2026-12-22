# ADR 0020：页面 module 自包含深化（inspection-report 首例）

- 状态：已接受
- 日期：2026-12-22

## 上下文

ADR 0008 通过 `page-registry.js` 终止了 `app.js` initPage 的全局名 dispatch，但除 `broker-health` 外，其余页面仍以经典内联脚本定义渲染逻辑，依赖 `app.js` 的全局工具（`currentCluster` / `fetchWithTimeout` / `escapeHtml` / `fmtTime` / `showToast`）。`inspection-report` 已具备单脚本、初始化函数短小的条件，适合作为首个整体转 `type="module"` 的样本；`consumption-stat` 与 `app.js` 耦合更深，本期不动。

## 决定

1. 新建共享层 `js/shared/dom-utils.js`（ES module），逐行迁入 `app.js` 的 `formatNumber` / `escapeHtml` / `fmtTime` / `showToast`，保持行为一致（`showToast` 仍依赖 `#toastContainer`，`escapeHtml` 仍用 `document.createElement`）。`compat.js` import 后并入 `window.kafkamonitor`，不覆盖 `app.js` 全局符号。
2. `templates/pages/inspection-report.html` 的内联经典脚本整体改为 `<script type="module">`：顶层 import `currentCluster` / `fetchWithTimeout` / `registerPageInitializer` / dom-utils；渲染函数与 `initInspectionPage` 模块内私有；顶层 `registerPageInitializer('inspection-report', initInspectionPage)`，删除尾部旧的注册脚本。`currentCluster` 按函数语义以 `currentCluster()` 调用，与 `app.js` 中由 `getStoredCluster()` 落地的变量等价。
3. 保留 window 桥：10 处内联 `onclick`/`onchange` 所需的 9 个函数逐一挂到 `window`；`bootstrap` / `Chart` 继续使用全局引用（未纳入 shared）。
4. 测试：新增 `dom-utils.test.js`（纯函数边界），`page-registry.test.js` 增加契约断言（单 module、顶层注册、window 桥齐全、compat 挂载与 app.js 旧函数保留）。

## 为什么

- 把页面渲染逻辑从全局作用域收进 module，同时通过共享层 import 显式声明依赖，为后续逐页迁移建立可复制样板。
- 与 ADR 0008 的关系：0008 解决"初始化入口如何分发"，本 ADR 在其基础上深化"页面脚本自身如何组织与获取依赖"，注册 seam 与 window 桥的约定保持一致。

## 边界

- 只迁 `inspection-report` 一页；`consumption-stat`、其它页面、`layout.html` 加载顺序与后端均不变。
- `app.js` 原工具函数暂不删除，未迁页面仍依赖这些全局符号。
- 不追求零全局：内联事件处理所需的 window 桥保留，`bootstrap` / `Chart` 仍走全局。
