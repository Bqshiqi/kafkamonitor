# ADR 0076：httpGet 读请求样板收口

- 状态：已接受
- 日期：2026-12-24

## 上下文

`shared/http-request.js` 已提供 `fetchWithTimeout` 与归一化 `request()`，但页面与 `app.js` 中仍散落大量
`fetchWithTimeout → res.json()` 手写读样板；`httpGet` 缺少 `timeoutMs` 第 3 参，无法承接 20000/30000ms 等
自定义超时读点，超时、403 Toast 与网络异常收敛难以统一演进。

## 决定

- `shared/http-request.js:73` 将 `httpGet(url, opts = {}, timeoutMs = DEFAULT_TIMEOUT_MS)` 透传至
  `request('GET', url, undefined, opts, timeoutMs)`。
- 将 60 处 GET 读点迁移到 `httpGet`（`app.js` 30、经典模板 `acl`1/`alerts`6/`audit`2/`overview`1/
  `rebalance`3/`roles`3/`users`3、ES module 页 `consumption-stat`5/`inspection-report`4）；
  经典脚本经 `window.kafkamonitor.httpGet` 调用，module 页直接 import `httpGet`。
- 逐点保真：`request()` 保留响应 `raw` 供调用点读取根级字段（`rules`/`channels`/`count`/`actions`/
  `total`/`cronValid` 等）；超时值以第 3 参原样透传；403 Toast 由 `fetchWithTimeout` 保持不变；
  网络异常/JSON 解析失败被归一化为 `raw === null`，调用点显式 `throw new Error(res.error)` 回到原有
  catch 分支，从而保持原 Toast 文案、Promise.all 多请求隔离与错误语义；不改 URL 与 UI 文案。
- `http-request.test.js` 扩充 `httpGet` 的 `timeoutMs` 透传、`raw` 根级字段与超时归一化用例。

## 边界与例外

- `inspection-report.html:223` 的 `/api/inspection/run` 为 `POST`（60000ms），非 GET 读点，保留
  `fetchWithTimeout(url, { method: 'POST' }, 60000)`；改用 `mutate` 会改变成功/失败 Toast 语义。
- 不改 HTTP/DB 契约、不改页面 DOM 契约；`app.js` 全局 `fetchWithTimeout` 委托保持原样（兼容层契约）。
