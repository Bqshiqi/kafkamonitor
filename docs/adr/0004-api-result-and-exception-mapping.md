# 0004 Controller 响应封套与异常映射收敛为 ApiResult / GlobalExceptionHandler

- 状态：已接受
- 日期：2026-12-21

## 上下文

12 个 `@RestController` 各自手写 `Map<String, Object>` 封套（`success/data/error/message`），
HTTP 状态与 `success:false` 的约定散落在约 142 个端点、105 处 catch 中。少数端点显式返回
400/500/404，业务错误则统一 HTTP 200 + `success:false`。前端强依赖这些字段与顶层自定义键
（`count`、`rules`、`channels`、`events`、`total` 等），`fetchWithTimeout` 的 403 toast 与
`LoginInterceptor` 的 401 写死在前端/拦截器里。缺少统一的异常到状态映射，新增端点容易漂移。

## 决定

1. 新建 `common.ApiResult`：固定 `success/data/error/message` 四个字段，静态工厂
   `ok(data)` / `ok(data, message)` / `fail(error)` / `fail(error, data)`（另含无参与三参重载）。
   加 `@JsonInclude(NON_NULL)`，null 字段不输出，与「有 key 才 put」的手写 Map 行为一致。
   通过 `with(key, value)` + `@JsonAnyGetter` 平铺历史顶层字段，保证前端零改动。
2. 新建 `common.GlobalExceptionHandler`（`@RestControllerAdvice`）：`IllegalArgumentException` → 400，
   `ResponseStatusException` → 保留其状态码，`Exception` → 500（递归取最底层 cause 的 message）；
   body 均为 `ApiResult.fail(...)`。拦截器直接写 response，不抛异常，Advice 天然不介入。
3. 12 个 JSON controller 全部改用 `ApiResult` / `ResponseEntity<ApiResult>`；保留每个端点原有
   HTTP 状态语义与就地 catch 的业务异常转换，业务错误仍 200 + `success:false`。
4. 不迁移：`PageController`（返回视图名）、`ExportController` 与 `InspectionController` 的
   PDF/CSV 二进制下载、`LoginInterceptor` / `PermissionInterceptor`、前端 JS/模板。
5. 新增 MockMvc 独立测试覆盖 400/404/500 映射与正常响应；新增 ApiResult 工厂与序列化测试。

## 为什么

把封套结构与异常映射集中到一处，新增端点不再重复手写 Map 与 catch 模板，也不会改变既有
HTTP 状态语义。`with()` 是为兼容而奋斗的折中：它让统一封套与「前端零改动」同时成立，而不是
要求前端改用 `data` 取值。Advice 只处理 controller 抛出的异常，避免覆盖拦截器预写的 401/403。

## 考虑过的方案

- **ApiResult 只允许四个字段、丢弃顶层自定义键**：会破坏前端 `r.rules` / `data.count` 等读取，否决。
- **把顶层字段塞进 `data`**：前端取值路径变化，需改前端，否决。
- **由全局 Advice 把业务异常也转成 500**：会改变「业务错误 200 + success:false」的既有语义，否决。
- **让 Advice 接管 401/403**：拦截器直接写 response 不抛异常，且会破坏前端 403 toast / 401 跳转，否决。
- **连真实 Kafka/MySQL 做集成测试**：本次只验证映射层，standalone MockMvc 已足够且更稳定，否决。
