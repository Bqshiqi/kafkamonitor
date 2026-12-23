# ADR 0056：PermissionService 缓存 clock seam 与测试

- 状态：已接受
- 日期：2026-12-23

## 上下文

`PermissionService.permissionsOf` 用手搓 `ConcurrentHashMap` 缓存权限集合（TTL 60 秒），
过期判定直接读 `System.currentTimeMillis()`，`expireAt = nowMs + PERM_CACHE_MS`。
由于时钟不可控，TTL 命中/过期边界与 `setUserRoles` / `setRolePermissions` 的失效行为
无法脱离系统时间确定地单测；而 ADR-0009 的 `ClusterScopedCache` 已确立 `LongSupplier clock`
假时钟模式。

## 决定

1. `PermissionService` 增加 `private final LongSupplier clock` 字段：
   - 主构造器标注 `@Autowired`，默认 `System::currentTimeMillis`，保持 Spring 注入行为不变；
   - 新增包级测试构造器接受 `LongSupplier clock`，测试不启动 Spring Context。
2. `permissionsOf` 的 `nowMs` 改为 `clock.getAsLong()`；缓存 map、`CachedPerms` 记录、
   `PERM_CACHE_MS = 60_000L`、`expireAt > nowMs` 判定与失效策略均保持不变。
3. 新增 `PermissionServiceTest`：Mockito 注入四个 Repository + 假时钟，覆盖 TTL 命中与
   `expireAt == now` 过期边界、`setUserRoles` 单用户失效、`setRolePermissions` 全量失效、
   `userId == null` 与主构造器默认系统时钟。

## 边界

- **不改**缓存策略、TTL 值、HTTP/DB 契约、Controller 签名与行为语义（仅注入时钟）；
  与 ADR-0009 `ClusterScopedCache` 假时钟模式一致，不替换既有手搓缓存实现。
- **不改** GLOSSARY.md、ADR 0001-0055、前九轮 55 个候选、第十轮组 A 改动、docs/agents、CLAUDE.md
  与两份 docx；不写真实密码。
