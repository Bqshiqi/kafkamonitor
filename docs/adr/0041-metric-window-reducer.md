# ADR 0041：指标窗口归约 seam（MetricWindowReducer）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`InspectionService` 在三处手写指标窗口归约：无流量 Topic 的 `TOPIC_MSG_RATE` 按 topic 取最大值
（原 `:555-578`）、近 6 小时重平衡事件的 distinct key 计数（原 `:761-778`）、生产/消费速率突降
与峰值比较（原 `:822-847`）。其中「无数据」与「值为 0」的判别分散，且 `recentRebalance` 恒为
`int`，原 `if (recentRebalance == null)` 属不可达分支。

## 决定

1. 新增 typed 出口 `service/inspection/InspectionMetricWindow`（纯 Java record，统一承载
   `topicPeakRates`、`distinctActiveRebalanceKeys`、`produceRateDrop`、`consumeRateDrop` 与三个窗口
   常量），配套 `Sample(key, value)` 行投影，避免纯核依赖 JPA 实体 `MetricsSnapshot`。
2. 新增纯静态 `service/inspection/MetricWindowReducer`（仅标准库）：
   `maxByKey` / `distinctActiveKeys` / `peakDropPercent` 与 `reduce(...)`；明确「无行 → null、
   有行且值为 0 → 0.0、事件值 ≤ 0 不计入、历史行数 < 2 → null」的口径。
3. `InspectionService.collect` 将 `MetricsSnapshot` 映射为 `Sample` 后调用 `MetricWindowReducer.reduce`；
   三处手写归约全部移除，`GROUP_REBALANCE_RECENT` 的不可达 null 分支一并消除。
4. 新增 `MetricWindowReducerTest` 纯单测，覆盖空窗、0 值、null 值、缺失 key、峰值下降与 reduce 出口。

## 为什么

窗口归约口径集中到无 Spring / DB / 时钟依赖的单一 seam，供 ADR 0039 的纯核直接消费 typed 结果，
消除「无数据」与「0 值」混淆及不可达分支；不改动 `MetricsSnapshotStore` 对外契约与取数行为。

## 边界

- **不改** `MetricsSnapshotStore.java:60-101` 现有对外契约、HTTP/DB 契约与评分/阈值/封顶语义；
  不动取数侧 `ClusterReadPort`。
- **不改** GLOSSARY.md、ADR 0001-0038、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
