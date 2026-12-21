# 0007 业务异常统一 200 + success:false，仅 ResponseStatusException 保留状态

- 状态：已接受
- 日期：2026-12-21
- 修订：ADR-0004（原文保留，不删除）

## 上下文

0004 落地后，Controller 的就地 catch 把业务异常转成了两种结果：多数是 HTTP 200 +
`ApiResult.fail(...)`，少数映射成 400/500，另有 `ResponseStatusException` 保留 404/400。
同一类「业务失败」在不同端点得到不同 HTTP 状态，异常映射规则散落在各 controller 的
try/catch 中，新增端点容易漂移。

## 决定

1. `GlobalExceptionHandler` 统一：`IllegalArgumentException` / `RuntimeException` /
   `Exception` 一律 HTTP 200 + `ApiResult.fail(rootMessage(e))`。
2. 仅 `ResponseStatusException` 保留其状态码（400/404/500 等），body 仍为
   `ApiResult.fail(e.getReason())`。
3. 删除 11 个 JSON controller 中所有顶层就地 catch，让异常冒泡到 Advice；保留批量
   删除/扩分区里 `item.put("success", false)` 这类逐项结果（属于 data 载荷），以及
   解析失败降级、资源清理等业务逻辑 catch。
4. 少数显式返回 400 的端点（`bad()` 校验助手、Kafka Connect 实例 CRUD）改用
   `throw new ResponseStatusException(...)` 表达；Advice 保留状态，body 契约不变。
5. 不迁移：`PageController`、`ExportController` 与 `InspectionController` 的 PDF/CSV
   二进制下载、`LoginInterceptor` / `PermissionInterceptor`、前端 JS/模板。

## 为什么

前端只读 `success` / `error` / `message` 并按顶层自定义键取值，不依赖业务失败的 HTTP 状态；
统一 200 后前端零改动，`fetchWithTimeout` 的 403 toast 与拦截器的 401 逻辑也不受影响。
把异常映射收口到 Advice 后，新增端点不再重复手写 catch 模板，消息统一走 `rootMessage`
取最底层 cause，避免把包装异常信息暴露给前端。

## 与 0004 的关系

0004 确立的 `ApiResult` 封套、顶层自定义键平铺、拦截器边界与前端零改动约束全部保留；
本 ADR 仅修订其「决定 2」中的异常映射：`IllegalArgumentException` 由 400 改为 200，
`Exception` 由 500 改为 200，并否决 0004 中「保留就地 catch 的业务异常转换」的做法。
0004 原文保留不删，作为封套与兼容性决策的历史记录。

## 考虑过的方案

- **继续保留就地 catch，只把 500 改成 200**：映射规则仍散落在各 controller，新增端点继续漂移，否决。
- **业务异常全部走 500/400**：改变前端既有契约（错误 toast 与状态判断），否决。
- **让 Advice 接管 401/403**：拦截器直接写 response 不抛异常，且会破坏前端 403 toast / 401 跳转，否决。
- **连真实 Kafka/MySQL 做集成测试**：本次只验证映射层，standalone MockMvc 已足够且更稳定，否决。
