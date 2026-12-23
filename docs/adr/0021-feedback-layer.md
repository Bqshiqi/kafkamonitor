# ADR 0021：统一界面反馈层（Toast / 确认模态 / 状态容器）

- 状态：已接受
- 日期：2026-12-22

## 上下文

界面反馈此前分散在三处：`app.js` 的全局 `showToast`、`shared/dom-utils.js` 逐行复制版、`login.html` 独立实现，均用 `innerHTML` 拼接消息，存在注入面；`#toastContainer` 缺少 `aria-live`。危险操作使用 22 处原生 `confirm`，样式与文案风格不统一；空态/错误态由各页手写。403 反馈经 `http-request.js` 调用全局 `showToast`，必须保持可用。

## 决定

1. 新建 `js/shared/feedback.js`（ES module），导出 `showToast` / `confirmAction` / `state`，仅依赖 `globalThis.document` 与 `globalThis.setTimeout`。
   - `showToast`：消息用 `textContent` 设置，图标走受控 class 映射（success/error/info/warn），`#toastContainer` 在 `layout.html` 增加 `aria-live="polite"`；info/success 3s、error/warn 5s 自动移除，附关闭按钮；容器缺失时优雅降级返回 `null`。
   - `confirmAction(message, options)`：返回 `Promise<boolean>` 的 Bootstrap 风格模态（`role="dialog"`、`aria-modal="true"`），标题/消息用 `textContent`，`level`（danger/warning/info）决定确认按钮颜色，支持 Esc 与取消/关闭 resolve(false)，打开聚焦确认按钮、关闭清理 DOM 与监听。
   - `state(container, kind, options)`：统一 loading/empty/error 三态（图标+文案），仅 error 且提供 `onRetry` 时渲染重试按钮。
2. 收敛旧实现：`dom-utils.js` 改为 `export { showToast } from './feedback.js'`；`login.html` 删除独立实现，底部 module 将 `feedback.showToast` 挂到 `window.showToast`；`compat.js` 并入 `feedback` 并显式挂载 `window.showToast`；`app.js` 的 `showToast` 委托 `window.kafkamonitor.showToast`，仅在 compat 未加载时保留 legacy fallback 给未迁页面。
3. 改造 4 处危险操作为 `async/await` + `confirmAction`：`app.js` 的删 Topic、删集群、删 Connect 实例，以及 `inspection-report.html` 的删报告；其余 18 处保留原生 `confirm`（兼容包装，无需同步别名）。
4. `state` 工具先行、示范接入：`inspection-report.html` 历史报告列表三态与重试，`alerts.html` 空告警态（经 compat 访问）。
5. 新增 `feedback.test.js`（document stub + 虚拟时钟），更新 `dom-utils.test.js` 与 `page-registry.test.js` 契约。

## 为什么

- 消息不再进入 `innerHTML`，从源头消除 Toast 注入面；受控图标映射与 `aria-live` 提升可访问性。
- 兼容包装策略让未迁页面与 403 全局反馈零破坏，同时为后续统一确认模态提供渐进迁移路径。
- 容器缺失时由抛错改为优雅降级，避免反馈层自身成为页面故障点。

## 边界

- 不动后端、不改 API 契约、不改业务逻辑；不修改 GLOSSARY.md 及既有 ADR。
- 与 ADR 0020 的关系：0020 建立 `dom-utils.js` 与页面 module 自包含，本 ADR 把其中的 Toast 抽为独立反馈层并由 `dom-utils.js` re-export，保持既有 import 路径不变；`compat.js` 仅新增 `window.showToast` 这一处全局挂载。
- 仅示范接入 `state` 与部分 `confirmAction`，其余页面与原生 `confirm` 留待后续逐页迁移。

## 补充章节：shared 层补齐（feedback 层延续）

本轮在既有反馈层上继续收口，不新建 ADR-0022，范围如下。

1. `feedback.js` 新增导出 `showLoading` / `hideLoading` / `showDetailModal`。
   - `showLoading`：用 `globalThis.document` 幂等创建 `div#loadingOverlay.spinner-overlay`（内嵌 `.spinner`）并 append 到 `body`；`hideLoading` 移除 `#loadingOverlay`。纯 DOM 操作，与页面模板无关。
   - 抽取内部 `createModal({ title, bodyHtml, bodyText, buttons, onClose, modalId, large })` 骨架（deep module），供 `confirmAction` 与 `showDetailModal` 复用：统一 `role="dialog"` / `aria-modal="true"`、标题+内容+关闭按钮、Esc / 点遮罩关闭、打开聚焦、关闭后清理 DOM 与监听并恢复焦点。`confirmAction` 的 `bodyText` 走 `textContent`（保留 `pre-line`），`showDetailModal` 的 `content` 走 `innerHTML`。
   - `showDetailModal(title, content, options)`：`title` 用 `textContent`，`content` 用受控 `div.innerHTML = content` 保留传入 HTML 能力（调用方拼接的图标/表格），`options.modalId` 默认 `detailModal`，返回模态元素。
   - **content 来源可信边界**：`showDetailModal` 的 `content` 是 HTML 注入点，必须由调用方保证可信——只允许传入本系统内拼接并对动态值做过 `escapeHtml` 的片段（如 `app.js` 的 `showTopicDetail` 已对 topic 名/配置项转义），禁止直接透传用户输入或外部接口原文。与 `showToast` 的 `textContent` 策略形成互补：纯消息走纯文本，富内容走受控 HTML + 调用方担保。
2. `http-request.js` 的 403 反馈改为顶部显式 `import { showToast } from './feedback.js'`，`toast()` 直接调用，删除 `globalThis.showToast` 判断。消除对 compat 全局挂载的隐式依赖，使 Node 测试与浏览器环境采用同一条调用路径。
3. `app.js` 的 `showDetailModal` / `showLoading` / `hideLoading` 三个全局函数体开头加入 `window.kafkamonitor` 委托判断（compat 加载后走 shared，未加载时保留 legacy fallback），函数名与签名不变，78 处既有调用点零改动。
4. 权限工具 `can` / `canAny` / `applyPermissionUI` **暂留 app.js**：三者强耦合闭包变量 `USER_AUTH.permissions` 与 `#portalAdminActions` / `[data-perm]` 的页面级 DOM 状态，迁入 shared 需要额外引入状态注入契约，超出本轮"零破坏"范围，留待后续单独评审。
5. 测试与文档：`feedback.test.js` 覆盖 loading 创建/幂等/移除、detail modal 结构与纯 DOM 模态（含 Esc / 替换同 id 模态）；`http-request.test.js` 403 用例改为断言真实 toast（stub document + 检查 `#toastContainer`，不再 stub 全局）；`page-registry.test.js` compat 挂载断言加入三个工具。未改 GLOSSARY.md，未改 ADR 0001-0020。
