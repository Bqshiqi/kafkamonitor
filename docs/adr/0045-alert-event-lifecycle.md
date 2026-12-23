# ADR 0045：告警事件生命周期与静默/保留时钟收口（AlertEventLifecycle）

- 状态：已接受
- 日期：2026-12-23

## 上下文

告警状态字面量 `"FIRING"` / `"RESOLVED"`、恢复写入 `setStatus("RESOLVED") + setResolvedAt(...)`、静默判定 `silenceUntil.isAfter(now)`、静默时长上限 `7 * 24 * 60`、已恢复事件 7 天保留水位分散在 `AlertController` 与 `AlertEngineService`；两处时间来源分别是 `LocalDateTime.now()` 与注入的 `Clock`。规则漂移会导致手动恢复与自动恢复口径不一致、清理水位不一致。

## 决定

1. 新增纯 Java `service/alert/AlertEventLifecycle`（无 Spring / DB 调用，时间全部由参数传入）：
   - 状态常量 `FIRING` / `RESOLVED`；
   - `resolve(event, now)`：把事件置为 `RESOLVED` 并写入 `resolvedAt = now`；
   - `isSilenced(silenceUntil, now)`：严格 `isAfter(now)`，到期即不静默；
   - `isValidSilenceMinutes` / `silenceUntil`：`1 ~ 7 * 24 * 60` 分钟上限；
   - `RESOLVED_RETENTION_DAYS = 7` 与 `retentionCutoff(now) = now.minusDays(7)`。
2. `AlertController` 注入 `Clock`（`@Autowired` 4 参默认构造器委托到含 `Clock` 的测试构造器），静默到期、手动恢复、清理水位与已读时刻统一经 `clock` 取时并委托 lifecycle；`AlertEngineService` 的自动清理、静默跳过、FIRING 查询/构造与自动恢复统一委托 lifecycle，删除私有的 `isSilenced` 与重复保留天数常量。
3. 新增纯单测 `AlertEventLifecycleTest`：固定 Clock/now 覆盖常量、`resolve`、静默边界、静默时长上限与 7 天保留边界。

## 边界

- **不改** HTTP/DB 契约、Controller 签名语义、恢复/静默/保留期行为与文案（仅搬不改）；`InspectionService` 可选复用未执行，避免触碰组 A 未提交改动。
- **不改** GLOSSARY.md、ADR 0001-0039/0040/0041/0044、前七轮 41 个候选、第八轮组 A 改动、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
