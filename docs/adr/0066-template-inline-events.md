# ADR 0066：模板剩余动态内联事件收口到 action-delegate

- 状态：已接受
- 日期：2026-12-24

## 上下文

ADR 0022 / 0043 已把 `app.js` 与 `rebalance.html` 的高风险动态 `onclick` 收口到
`data-action` + `ACTION_PARAMS`，但 6 个模板仍把后端 id / 名称拼进 HTML 字符串中的
`onclick` / `onchange` JS 字面量：`consumption-stat.html` 自建 `csJsArg` 做 JSON.stringify
转义，`alerts.html` / `roles.html` / `users.html` / `acl.html` / `inspection-report.html`
直接拼接数值 id，`inspection-report.html:599` 与 consumption-stat 的两处 `onchange`
还需要 `this` 语义。静态内联 handler（无动态值）不在本轮范围。

## 决定

1. 23 个动作改走 `data-action` + `data-*`：`actionAttrs(action, data)` 生成属性串（值统一
   `escapeAttr`），`ACTION_PARAMS` 显式声明签名：
   - 18 个数值 id 动作用 `['id']`（`Number()` 还原原内联数字实参）；
   - `openRoleModal: ['id','flag']` 还原 `(r.id, true)` 的查看态（`data-flag="1"`）；
   - `csToggleGroup` / `toggleCsTopic: ['element','name']`，`insToggleDir: ['element']`
     还原内联 `onchange` 的 `this`，`csGroupSelectAll: ['flag']` 还原布尔实参；
     末参恒为原生 event，函数体不感知。
   - `change` 事件由 `installActionDelegate` 的 document 级委托分发（change 冒泡），
     与原生 `onchange` 语义一致，无需保留任何原生内联 change。`ACTION_EVENTS` 为
     `csToggleGroup` / `toggleCsTopic` / `insToggleDir` 三个 change 语义动作限定事件类型，
     避免委托同时监听 click 造成一次点击分派两次（重复请求）。
2. 删除 `consumption-stat.html` 自建 `csJsArg`；`data-name` 由浏览器按 HTML 属性规则解码，
   处理函数签名 `csToggleGroup(el, name)` / `toggleCsTopic(el, name)` 不动，传参等价。
3. 模板 module（`consumption-stat.html` / `inspection-report.html`）从 `dom-utils.js`
   直接 import `actionAttrs`；经典脚本模板复用 app.js 已有的全局 `actionAttrs` 薄委托。
   window 桥与 9 个经典脚本全局函数原样保留，供 `resolveAction` 懒解析。
4. `action-delegate.test.js` 增补 23 个新参数签名的分派断言与「6 模板无动态内联拼接、
   ACTION_PARAMS 齐备、csJsArg 已移除」契约断言；`page-registry.test.js` 最小调整
   handler 计数并把迁移掉的 4 / 3 个动作并入 window 桥检查（不删既有覆盖）。

## 为什么

动态值不再进入 JS 源码字面量，特殊字符（单引号、双引号、`<`、`&`）由 HTML 属性解码完整透传；
`data-action` 与 `ACTION_PARAMS` 让参数顺序显式可测，避免字符串拼接逃逸与委托参数猜测。

## 边界

- **不改** HTTP/DB 契约、业务函数签名、页面 DOM 契约、文案与按钮视觉；静态内联 handler 保留。
- **不改** GLOSSARY.md、ADR 0001-0060 / 0062-0065、前十轮 62 个候选、组 A/B 改动、
  docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
