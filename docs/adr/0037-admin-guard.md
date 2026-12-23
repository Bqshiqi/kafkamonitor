# ADR 0037：管理端不变量与请求解码收口（AdminGuard）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`UserController` 中 `isLastAdmin` 与 `guardLastAdmin` 各自拼接「ADMIN 角色 id + 当前角色集 +
变更后角色集 + 是否启用 + `countByRoleId`」的守卫判定；`parseIds` / `str` 在
`UserController` 与 `RoleController` 各复制一份；`currentUsername` 的 Session 解码在
`InspectionController` 与 `ConsumptionStatController` 重复。重复实现易导致最后管理员规则漂移。

## 决定

1. 新建纯函数 `security/AdminGuard`（仅依赖 JDK 与 typed `SessionUser`，无 Spring / DB 依赖）：
   - `canRemoveAdmin(currentRoleIds, newRoleIds, adminRoleId, newEnabled, adminCount)`：
     typed 角色集 + ADMIN 角色关联数判定；提供 `LongSupplier` 重载以按需查询 `adminCount`。
     无 ADMIN 角色或非管理员返回 true（允许），最后一个管理员被移除角色/禁用/删除返回 false；
   - `parseIds(Object)`、`str(Object)`、`currentUsername(Object rawSessionUser)` 收口请求解码，
     兼容 `SessionUser` 与旧 Map 会话，nickname 优先、空返回 null。
2. `UserController` 的 `isLastAdmin` / `guardLastAdmin` 改调 `canRemoveAdmin`，保留原错误文案与
   「最后管理员」规则语义；`UserController` / `RoleController` 改调 `AdminGuard.parseIds` / `str`；
   `InspectionController` / `ConsumptionStatController` 改调 `AdminGuard.currentUsername`。
3. 新增 `AdminGuardTest` 纯单测：canRemoveAdmin 真值表（最后管理员不可删、非管理员可删、
   人数 > 1 可删、adminCount 惰性求值）及 parseIds / str / currentUsername 边界。

## 为什么

把「最后管理员」唯一不变量与请求解码逻辑下沉为纯函数，消除四处重复，使规则可脱离
Spring / DB 直接以真值表单测；Controller 仅负责取数与错误响应，HTTP 签名与语义不变。

## 边界

- **不改** HTTP/DB 契约、Controller 签名、DB schema/entity、行为语义（仅搬不改）、
  GLOSSARY.md、ADR 0001-0036/0038、组 A/B 改动、docs/agents、CLAUDE.md 与两份 docx。
- 不写真实密码。
