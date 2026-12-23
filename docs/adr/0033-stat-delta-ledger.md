# ADR 0033：采集基线账本 StatDeltaLedger（纯状态机）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`ConsumptionStatCollectorService.persistRound` 的消费侧与生产侧是两条镜像流程：各自手工维护
基线索引、统计索引、delta 计算、脏键集合与 `saveAll` 决策；首次建基线、位点重置归零、
活跃生产者 `-1` 表示未知等语义在两处复制。状态机与 JPA 仓储/实体耦合，无法脱离 Spring/DB
对「基线 → delta → 脏键 → 持久化决策」做纯单测；`cleanupExpired` 还直接调用 `LocalDate.now()`，
绕过已注入的 `Clock`。

## 决定

1. 新建 `service/consumption/StatDeltaLedger`（纯 Java，仅依赖 `java.util` 与
   `ConsumptionStatPlanner.delta`，无 Spring / DB / Kafka 依赖）：
   - typed 输入：`BaselineKey`（消费侧 topic+group+partition、生产侧 topic，内含 `statKey`）、
     `Baseline`、`Stat`、`Sample`、`Side`；
   - `apply(side, sample)` 实现单一状态机：首次建基线不累加；delta ≤ 0 归零但刷新基线；
     消费侧仅 delta > 0 标脏，生产侧 delta > 0 或 `activeProducers != null` 标脏，
     `-1` 表示未知、不覆盖活跃生产者计数；
   - `decision()` 返回 `RoundDecision(baselineSaves, statSaves, dirtyStatKeys)`，
     `BaselineDecision.created` 区分首次建基线，统计仅脏键落库。
2. `ConsumptionStatCollectorService.persistRound` 两侧改调 ledger，Collector 退为
   entity ↔ typed 映射与 `saveAll` 的 IO 编排；保留首次建基线/重置归零/活跃生产者 `-1` 语义。
   `cleanupExpired` 改读注入的 `Clock`（`LocalDate.now(clock)`）。
3. 新增 `StatDeltaLedgerTest` 纯单测覆盖首次基线、多分区 delta 聚合、脏键、重置归零与 `-1` 语义。

## 为什么

- 两条镜像流程收敛到同一纯状态机，消除增量与脏键规则的复制漂移；持久化决策可直接断言。
- 不触碰实体与仓储接口，Collector 仍负责短事务与批量落库，行为语义不变。

## 边界

- **不改** HTTP/DB 契约、DB schema/entity、Controller 响应结构与行为语义（仅搬不改）。
- 新 seam 纯 Java，无 Spring/DB 依赖；不改 GLOSSARY.md、ADR 0001-0032、0038 与组 A 改动。
