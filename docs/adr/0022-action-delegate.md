# ADR 0022：事件委托 seam 取代高风险内联 onclick

- 状态：已接受
- 日期：2026-12-22

## 上下文

全站有 167 处模板内联 handler、28 处 `app.js` 动态拼接 handler（共 163 个唯一函数）。真正的注入面集中在把不可信的 `topic.name` / `group.groupId` 拼进 `onclick="fn('${escapeHtml(name)}')"` 的 10 处：`escapeHtml`（`dom-utils.js:13-18`、`app.js:1979-1984`）只转义 `&<>`、不转义引号，含单引号的名字会截断 JS 字符串字面量，甚至逃逸出事件属性。shared 层此前无事件委托设施，全仓库无 `data-action` 用法；`layout.html:433-436` 的 `compat.js`（module deferred）在用户交互之前执行，具备安装 document 监听的时机。

## 决定

1. 新建 `js/shared/action-delegate.js`（ES module），导出 `registerAction(name, fn)`、`resolveAction(name)`、`installActionDelegate()`，仿 `page-registry.js` 的注册表范式。
   - `installActionDelegate()` 在 `globalThis.document` 上幂等安装单一分发函数，处理 `click` / `change` / `input`；从 `event.target.closest('[data-action]')` 定位最近的带 `data-action` 元素。
   - `resolveAction(name)` 优先显式注册表，其次从 `globalThis.window[name]` **懒解析且不缓存**，使运行时替换 window 函数立即生效；找不到时 `console.warn` 不抛错，动作异常被隔离。
   - `compat.js` 顶层 `import { installActionDelegate } from './action-delegate.js'` 并调用一次，其余挂载保持不变。
2. 只迁移 10 处高风险动态传参（`app.js` 9 处 + `rebalance.html` 1 处）：`viewTopicDetail`、`openTopicConfigModal`、`openPartitionModal`、`deleteTopic`、`editConfigFromDetail`、`viewGroupStats`、`toggleConsumerGroupDetail`、`openResetOffsetModal`、`deleteConsumerGroup`、`selectGroup`。统一改为 `data-action="fn" data-name|data-group-id="${escapeHtml(x)}"` 并去掉 `onclick`；`toggleConsumerGroupDetail` 的第一形参 `this` 由 `closest('[data-action]')` 得到的 button 元素替代（点击内部 `<i>` 时仍为 button，与原内联等价）。
3. 参数只从 `data-*` 属性读取，由浏览器按 HTML 属性规则解码，不构造 JS 源码字面量；`data-action` 与 dataset 键映射由 `ACTION_PARAMS` 声明：
   - `data-name` / `data-group-id` → 字符串；`data-count` / `data-id` → `Number()`；`data-flag` → `=== '1'` 布尔；`element` → 最近 `data-action` 元素（等价 `this`）；末参恒为原生 `event`。
   - 例如 `data-action="openPartitionModal" data-name="orders" data-count="12"` 调用 `openPartitionModal('orders', 12, event)`。
4. 新增 `action-delegate.test.js`（document stub + data: URL ESM），覆盖幂等安装、懒解析/替换生效、引号 name 原样传递、多参 `Number`、`this→元素`、change/input、未注册告警与静态契约；`page-registry.test.js` 契约无需调整。

## 为什么

- 不可信名称从 **JS 执行上下文**退回到 **普通 HTML 属性值**，不再靠 JS 字符串转义对抗注入；`data-action` 只解析已存在的函数，不 eval、不生成代码。
- document 级单一监听避免在 10 处动态生成的按钮上逐一绑定，也不必修改 10 个业务函数实现；其余内联 handler 与全局函数保持原样，零破坏兼容。
- window 不缓存保证与经典脚本的全局函数覆盖行为一致，代价是每次触发多一次属性查找，对本规模可忽略。

## 边界

- 仅迁移上述 10 处；其余 185 处内联 handler 保留，旧 `window` 函数保留供兼容；不改业务函数实现、不动后端、不修改 GLOSSARY.md 与既有 ADR。
- `escapeHtml` 仍按原约定用于属性值（转义 `&<>`，可防止闭合标签）；它不转义 `"`，因此包含双引号的名称仍可能在同一标签内截断 `data-*` 属性。本轮严格遵循既有 `escapeHtml` 约定，不修改共享转义函数；后续如需彻底加固，应引入统一的 `escapeAttr`（同时转义 `"`/`'`）并替换所有动态属性拼接点。
