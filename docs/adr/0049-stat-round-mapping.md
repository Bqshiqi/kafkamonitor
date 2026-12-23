# ADR 0049：消费采集双镜像落库收口为 side 适配 seam（StatRoundMapping）

- 状态：已接受
- 日期：2026-12-23

## 上下文

ADR 0033 已抽出纯状态机 `StatDeltaLedger`，但 `ConsumptionStatCollectorService.persistRound`
仍保留消费侧与生产侧两条镜像的「entity 索引 hydration → 建缺失实体 → decision→entity 更新 →
saveAll」代码（约 130 行），字段映射、新建默认值与落库顺序逐侧复制，容易漂移且难以脱离
Spring/DB 对 hydration 与更新做纯单测。

## 决定

1. 新增纯 Java `service/consumption/StatRoundMapping<B, S>`（无 Spring / DB / Kafka 调用；
   唯一类型依赖为内存实体 POJO，不触发 JPA 持久化）：
   - 声明纯 hydration / decision→entity 更新函数：`baselineKey`、`hydrateBaseline`、
     `statKey`、`hydrateStat`、`createBaseline`、`createStat`、`applyBaseline`、`applyStat`；
   - 默认方法 `persist(side, loadedBaselines, loadedStats, samples, now, saveBaselines, saveStats)`
     提供单一 load→apply→save 管线，内部复用 ADR-0033 的 `StatDeltaLedger`；
     基线全量刷新、统计仅脏键落库，空保存列表不触发 save。
2. 两侧各一 side 适配器：`ConsumeSideAdapter`（topic+group+partition 基线键、topic+group 统计键）
   与 `ProduceSideAdapter`（topic 基线/统计键、活跃生产者计数），由 `consumeSide` / `produceSide`
   分别构造；`ConsumptionStatCollectorService.persistRound` 只负责采样过滤与仓储 IO，两侧改调同一管线。
3. 新增 `StatRoundMappingTest` 纯单测：两侧 hydration、decision→entity 更新、新建实体、基线键、
   首次建基线、重置归零与活跃生产者 `-1`。

## 边界

- **不改** HTTP/DB 契约、DB schema/entity、Controller 签名与文案语义；
  **保留**首次建基线 / 重置归零 / 活跃生产者 `-1` 语义（ADR-0033）。
- **不改** `StatDeltaLedger` 状态机；新 seam 纯 Java，无 Spring/DB 依赖。
- **不改** GLOSSARY.md、ADR 0001-0048/0052、前八轮 48 个候选、第九轮组 A/B 改动、
  docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
