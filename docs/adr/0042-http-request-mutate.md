# ADR 0042：写请求响应解码与反馈样板深化 http-request（mutate）

- 状态：已接受
- 日期：2026-12-23

## 上下文

前端写点长期重复 `fetchWithTimeout/fetch → res.json → try/catch → hideLoading → showToast` 样板，分布在 `app.js` 与 `acl/alerts/consumption-stat/inspection-report/roles/users.html` 约 50 处，成功/失败文案、403 提示、loading 收尾与刷新逻辑逐处手写，容易遗漏 `hideLoading()` 或破坏统一 `{success,data,error}` 解码契约。`shared/http-request.js` 已有 `fetchWithTimeout`（15s 超时 + 403 Toast）与 `normalizeResponse`，但只提供 `httpGet/httpPost/httpPut/httpDelete` 纯解码接口，不含写请求反馈样板。

## 决定

1. 在 `shared/http-request.js` 新增导出 `mutate(method, url, body, options)`：复用 `fetchWithTimeout` 与 `normalizeResponse`，返回 `Promise<{success, data, error, message, raw}>`（业务失败不抛异常，网络异常收敛为 `success:false`）；`normalizeResponse` 附加 `message`/`raw` 以保留后端顶层消息与字段，不改动既有 `{success,data,error}` 契约。
2. `options` 支持 `{loading, okText, okType, failPrefix, errorPrefix, failText, errorText, onSuccess, timeoutMs, silent}`：`loading` 经 `feedback.showLoading/hideLoading` 保证异常路径也收尾；`okText`/`failText`/`errorText` 可为函数以精确还原逐点文案；403 仍走 `fetchWithTimeout` 的统一 Toast。
3. `compat.js` 原样 re-export `httpRequest` 命名空间，故 `window.kafkamonitor.mutate` 自动可用；`app.js` 定义薄委托 `mutate(...)`，页面经典脚本调用 `window.kafkamonitor.mutate`，页面 module（consumption-stat、inspection-report）直接 `import { mutate }`。
4. 全量替换 `app.js` 30 处与模板 23 处写点反馈样板；保留 `consumeMessages`（消费读取渲染）、`logout`（fire-and-forget）与 `loadInspectionReport`（POST 读取）三处非反馈写点原样。
5. 扩充 `http-request.test.js`（fetch stub）覆盖成功/业务失败/403/loading 收尾/异常契约/silent/timeoutMs。

## 为什么

- 把响应解码、403 Toast、loading 收尾与成功/失败反馈收敛到单一 seam，消除逐点手写 try/catch 造成的遮罩残留与文案漂移；`options` 允许逐点保真，属于仅搬不改。
- `mutate` 与既有 `httpGet/httpPost` 共用 `sendRequest`，超时、JSON 序列化与错误收敛语义完全一致。

## 边界

- **不改** HTTP/DB 契约、后端接口、业务函数签名与各写点成功/失败文案、跳转/刷新行为；`broker-health.html:49` 的 `httpGet` 不动。
- **不改** GLOSSARY.md、ADR 0001-0041/0044-0045、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
