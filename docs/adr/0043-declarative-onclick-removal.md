# ADR 0043：残留动态 onclick 的 JS 字面量脆弱转换清除

- 状态：已接受
- 日期：2026-12-23

## 上下文

ADR 0022 已迁移 10 处 topic/group 名称的高风险内联 `onclick`，但 `app.js` 仍有 10 处把集群名、Topic 名、Connector 名、Connect 实例名经 `escapeHtml()` 拼进 `onclick="fn('...')"` 的 JS 字符串字面量（`app.js:2333,4231,4551-4564,4630,4846`，迁移前行号）。`escapeHtml` 仅转义 `&<>`，含单引号或反斜杠的名称会截断 JS 字面量甚至逃逸出事件属性；ADR 0022 边界明确后续需引入 `escapeAttr` 加固动态属性拼接点。

## 决定

1. `shared/dom-utils.js` 新增 `escapeAttr(str)`（转义 `& < > " '`）与 `actionAttrs(action, data)`（生成 `data-action="fn" data-*="..."`，键名转 kebab-case、跳过 null/undefined、值统一走 `escapeAttr`）。兼容桥 `compat.js` 因 `Object.assign(window.kafkamonitor, domUtils)` 自动暴露两者。
2. `shared/action-delegate.js` 的 `ACTION_PARAMS` 增补 10 个动作的参数表：`deleteCluster:['id','name']`、`viewTopicProducers:['name']`、`toggleConnectorDetail:['element','name']`、`openUpdateConfigModal/resumeConnector/pauseConnector/restartConnector/deleteConnector/testConnectInstance:['name']`、`restartConnectorTask:['name','count']`。
3. `app.js` 新增薄委托 `escapeAttr`/`actionAttrs`，将上述 10 处内联 `onclick` 改为 `actionAttrs(...)` 构造的 `data-action` + `data-*`；数值参数仍由 `readParam` 按 `id`/`count` 转 `Number()`，`toggleConnectorDetail` 第一形参仍为最近的按钮元素；所有业务函数签名与实现不变。其余仅传数字 ID 的静态内联 `onclick` 无注入面，保持不变。
4. 扩充 `dom-utils.test.js`（转义/属性构造）与 `action-delegate.test.js`（10 处声明式分派、单引号/反斜杠完整透传、无 `escapeHtml` 动态 onclick 残留契约）。

## 为什么

- 不可信名称不再进入 JS 源码字面量，而是由浏览器按 HTML 属性规则解码后经 `dataset` 透传，单引号、反斜杠、双引号均不造成截断；`escapeAttr` 额外确保双引号不会闭合属性。
- 复用既有 document 级单一委托，无需为动态按钮逐一绑定监听，也无需改动业务函数。

## 边界

- **不改**业务函数签名、HTTP/DB 契约与 ADR 0022 已迁移的 10 处；`GLOSSARY.md`、ADR 0001-0041/0044-0045、docs/agents、CLAUDE.md 与两份 docx 不动；不写真实密码。
