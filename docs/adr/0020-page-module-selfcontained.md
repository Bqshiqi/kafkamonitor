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

## 追加章节：consumption-stat 迁为自洽 ES module（第二例）

- 状态：已接受
- 日期：2026-12-22

### 背景

正文记「consumption-stat 与 app.js 耦合更深，本期不动」。本轮按同一 seam 将其整体迁移，作为第二个样本，验证样板可复制到耦合更深的页面。

### 决定与实现

1. `templates/pages/consumption-stat.html` 整段脚本（原 :325-1014）改为 `<script type="module">`，删除尾部独立注册脚本（原 :1016-1019）。顶层 import：`currentCluster`（cluster-context.js）、`fetchWithTimeout`（http-request.js）、`escapeHtml`/`formatNumber`（dom-utils.js）、`showToast`（feedback.js）、`registerPageInitializer`（page-registry.js）。
2. 7 处 `currentCluster` 裸变量（原 :338/381/472/742/816/885/976）改为 `currentCluster()` 调用，与 `app.js` 中由 `getStoredCluster()` 落地的变量语义等价；`bootstrap` / `Chart` 仍保持全局引用不动。
3. `initConsumptionStatPage` 改为模块内函数，顶层 `registerPageInitializer('consumption-stat', initConsumptionStatPage)`，不再挂 `window.initConsumptionStatPage`。25 处内联 `onclick`/`onchange`/`oninput`（含 :166 的 `renderCsTopicPicker`）所需的 17 个唯一函数逐一挂 window 桥，逐个核对无遗漏。
4. 引号转义修复（原 :636/:940）：原先 `escapeHtml(name).replace(/'/g, "\\'")` 只转义单引号，name 含 `"` 会截断双引号 HTML 属性、含 `\` 会破坏 JS 字面量。改为 `csJsArg(s) = escapeHtml(JSON.stringify(s)).replace(/"/g, '&quot;')`：`JSON.stringify` 生成带完整转义的 JS 字符串字面量，再将其中的双引号转成 `&quot;`，避免截断属性。
5. 测试：`page-registry.test.js` 新增 consumption-stat 专属契约测试（单 module、顶层注册、init 不在 window、25 处 handler / 17 个 window 桥、`currentCluster` 必为调用形式、`JSON.stringify` 取代脆弱转义）；handler 计数正则补 `input`，否则漏掉 `renderCsTopicPicker`（只数到 24/16）。

### 边界

不改后端与 API 契约、不动其它页面模板、不改 GLOSSARY.md；保持页面功能、DOM 结构与文案不变。未落实项：无。
