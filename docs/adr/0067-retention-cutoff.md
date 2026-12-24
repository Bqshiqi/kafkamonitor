# ADR 0067：RetentionCutoff 下沉保留期清理水位与时钟一致性纯核

- 状态：已接受
- 日期：2026-12-24

## 上下文

四处 scheduled 清理各自内联保留天数归一化、日界/滚动水位与节流判定：
`InspectionScheduleService`（30 天日界）、`ConsumptionStatCollectorService`（7 天日界）、
`AuditService`（180 天滚动）、`MetricsCollectorService`（24 小时滚动 + 1 小时节流）。
其中 `InspectionScheduleService:147` 使用无参 `LocalDate.now()`，与该类已注入的 `Clock`
不一致，测试无法注入固定时钟；`AuditService` 也无 `Clock` 入口。

## 决定

1. 新增纯 Java `service/RetentionCutoff`（无 Spring / DB 依赖）：
   - `normalizeDays(int)`：`Math.max(days, 1)`；
   - `dayStartCutoff(Clock)` 与 `dayStartCutoff(Clock, int)`：注入时钟时区的当日零点及向前推保留天数后的日界水位；
   - `rollingCutoff(LocalDateTime, int)` / `rollingCutoff(LocalDateTime, Duration)`：滚动天数与固定时长（24 小时）水位；
   - `isDue(Clock, long, long)`：`nowMs - lastMs >= intervalMs` 节流判定。
2. 四处 scheduled 服务改调 `RetentionCutoff`；`InspectionScheduleService:147` 的 `LocalDate.now()`
   改为 `LocalDate.now(clock)`（生产行为等价，仅让测试可注入）。
3. `AuditService` 增加 `Clock` 字段，主构造器（`@Autowired`）默认 `Clock.systemDefaultZone()`，
   并新增 2 参测试构造器；清理判定改由 `LocalDateTime.now(clock)` 驱动。
4. `AlertEventLifecycle.retentionCutoff` 保持不动（7 天滚动告警事件水位，语义不同）。
5. 新增 `RetentionCutoffTest` 纯单测：归一化下界、时区日界、日界/滚动水位、节流边界与固定 Clock。

## 边界

- **不改** HTTP/DB 契约、清理 SQL 条件、日志文案与 Controller API 签名；仅搬不改。
- **不改** GLOSSARY.md、ADR 0001-0066、前十一轮 69 个候选、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
