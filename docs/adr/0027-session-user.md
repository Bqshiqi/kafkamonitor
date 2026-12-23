# ADR 0027：Session 用户 typed seam（SessionUser）

- 状态：已接受
- 日期：2026-12-23

## 上下文

登录时 `AuthController` 把 `id/username/nickname` 以 `HashMap<String,Object>` 写入 session 属性 `"user"`，
其余 6 处解码各自 `instanceof Map` 并重复提取字段；其中 id 解析口径不一致：
仅 `PermissionInterceptor` 支持字符串 id，其余只认 `Number`。Session 采用 JDBC 持久化，
旧会话反序列化后仍是 `HashMap`，因此不能简单替换为新类型而不做兼容。

## 决定

1. 新建纯 Java record `security/SessionUser(Long id, String username, String nickname) implements Serializable`
   （带 `serialVersionUID`）：
   - `from(Object)` 宽容解码：兼容 `SessionUser`（原样返回）与旧 `Map` 形状；
     `id` 优先 `Number.longValue()`，其次 `String` 走 `Long.parseLong`（失败按 null）；
     `username/nickname` 用 `String.valueOf`（null→""），nickname 空回退 username；
     null / 非 Map 非 SessionUser / 任何异常 → `empty()`（id=null, username="", nickname=""），永不抛异常。
   - `isEmpty()`：id 为空且 username、nickname 均为空。
2. 写入点 `AuthController.login` 改为构造 typed `SessionUser`（保留 nickname 回退 username）。
3. 6 处解码改调 `SessionUser.from(...)`：`AuthController`（`/api/auth/user`、`change-password`）、
   `ConsumptionStatController`、`InspectionController`、`UserController`、`AuditService`、`PermissionInterceptor`。
   `LoginInterceptor` 仅做属性存在性校验，不动。

## 为什么

- 用 typed record 收敛 session 用户形状，消除 6 处重复 Map 拆箱与 `SuppressWarnings` 噪音。
- `from()` 统一宽容 id 解析，字符串 id 与历史 Number id 在各调用点行为一致；旧 JDBC 会话无需失效。
- 保留各调用点原有失败行为：`/api/auth/user` 与 `change-password` 的"未登录"、
  `PermissionInterceptor` 的 403、`AuditService` 的匿名审计、`UserController` 删除时跳过"不能删除当前用户"保护，
  以及 `ConsumptionStatController`/`InspectionController` 的昵称优先与空值回退。

## 边界

- 不改 HTTP 契约、controller 返回结构与 session 属性名 `"user"`；不动权限实时查库（`PermissionService`）
  与 `LoginInterceptor`。
- 不将 `User` 实体（含 password）直接放入 session；`SessionUser` 仅携带展示与身份所需 3 字段。
- 不改 GLOSSARY.md、ADR 0001-0026、第六轮 #1/#2 未提交改动、docs/agents、CLAUDE.md 与两份 docx；不写真实凭据。
