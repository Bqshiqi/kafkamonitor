# ADR 0064：LoginPolicy 下沉登录锁定状态机

- 状态：已接受
- 日期：2026-12-24

## 上下文

`AuthController.login` 内联锁定校验、禁用校验、失败计数与第 5 次锁定，
并在同一次请求中多次调用 `LocalDateTime.now()`；`UserController.toDto` 重复锁定判定。
状态机与时钟耦合，难以确定性单测边界与文案。

## 决定

1. 新增纯 Java `security/LoginPolicy`（无 Spring / DB 依赖）：
   - `State(failedAttempts, lockedUntil, enabled)` 状态快照，不依赖 JPA 实体；
   - `evaluate(State, BooleanSupplier passwordMatches, now)` 惰性求值密码匹配，保持「先锁定/禁用、再密码校验」顺序；
   - typed sealed `Outcome`：`Locked(remainingMinutes)` / `Disabled` / `Failed(failedAttempts, remainingAttempts)` /
     `NewlyLocked(failedAttempts, lockMinutes, lockUntil)` / `Success`；
   - `isLocked` / `remainingMinutes` 沿用原 `Duration` 向上取整且至少 1 分钟算法，
     `MAX_FAILED_ATTEMPTS = 5`、`LOCK_MINUTES = 15`。
2. `AuthController` 注入 `Clock`：主构造器（`@Autowired`）默认 `Clock.systemDefaultZone()`，
   新增 4 参测试构造器；`login` 取单一 `now = LocalDateTime.now(clock)` 并改调 policy，
   Controller 仅负责 User 状态写回、审计与 HTTP 响应文案。
3. `UserController.toDto` 的 `locked` 投影复用 `LoginPolicy.isLocked`。
4. 新增 `LoginPolicyTest` 纯单测：固定 now 覆盖第 5 次锁定/剩余分钟、失败计数、禁用、
   成功可清零、锁定期内拒绝及密码匹配短路。

## 边界

- **不改**审计动作/详情/文案、HTTP 响应文案与形状、DB 字段更新语义与 Controller API 签名；仅搬不改。
- **不改** GLOSSARY.md、ADR 0001-0063、前十轮 62 个候选、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
