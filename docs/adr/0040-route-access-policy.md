# ADR 0040：路径准入规则与 401/403 载荷收口（RouteAccessPolicy）

- 状态：已接受
- 日期：2026-12-23

## 上下文

路径准入判定分散在三处：`WebMvcConfig` 声明两组拦截路径与排除模式；`LoginInterceptor` 重复判定公开登录路径、静态资源前缀与 `/api/` 分类，并手写未转义的 401 JSON 字符串；`PermissionInterceptor` 再次判定 `/api/` 与写方法默认拒绝，手写 403 JSON 字符串；`PageController` 的 7 个受保护页面各自硬编码权限码。三处清单一旦漂移，会出现漏保护或误拒绝。

## 决定

1. 新增纯 Java `security/RouteAccessPolicy`（仅依赖 JDK 与 `PermCodes` 常量，无 Spring 依赖）：
   - 公开路径判定（`isPublicLoginPath` / `isStaticResource`）、API 分类（`isApi` / `isAuthApi`）、写方法默认拒绝（`isWriteMethod`）；
   - 拦截器路径模式（`loginExcludedPatterns` / `permissionPathPatterns` / `permissionExcludedPatterns`）与受保护页面权限码（`requiredPagePermission` 及 7 个 `PAGE_PERM_*` 常量）；
   - `errorJson` 以逐字符转义构造 `{"success":false,"error":"..."}`，`Denial` 记录统一表达 401/403 的 JSON 状态码与页面重定向（`/login`、`/page/overview?forbidden=1`）。
2. `WebMvcConfig`、`LoginInterceptor`、`PermissionInterceptor`、`PageController` 改调 policy；两个拦截器退为 servlet 写入 adapter，日志与 HTTP 状态码/JSON 字段/文案逐字节不变。
3. **授权等价性优先**：权限拦截器路径仍保持原 `/api/**` + 7 个页面，**不扩张到 `/**`**，不依赖"补注解即可删清单"的假设；`PageController` 7 处 `@RequirePermission` 引用 policy 常量，与 `permissionPathPatterns` 一一对应。
4. 新增纯单测 `RouteAccessPolicyTest`：公开路径/API 分类、写方法真值表、401/403 载荷逐字节与转义、路径模式清单，并以反射校验 7 个页面 `@RequirePermission` 与 policy 映射一致。

## 边界

- **不改** HTTP/DB 契约、行为与文案语义（仅搬不改）、GLOSSARY.md、ADR 0001-0039/0041/0044、前七轮 41 个候选、第八轮组 A 改动、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
