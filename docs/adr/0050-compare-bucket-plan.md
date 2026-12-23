# ADR 0050：compare 单次桶规划并删除 shallow 包装

- 状态：已接受
- 日期：2026-12-23

## 上下文

`ConsumptionStatService.compare` 通过两次 `query()` 分别取消费与生产合计，而每次 `query()`
都独立调用 `LocalDateTime.now(clock)` 并 `generateBuckets`。当两次调用恰跨分钟/小时边界时，
消费侧与生产侧的时间桶错位；随后 `ConsumptionStatPlanner.buildCompareResult`（11 参纯转发）
又把两个结果重新打包为 `CompareResult`。

## 决定

1. `ConsumptionStatService` 抽取接收 `BucketPlan` 的私有 `query(cluster, topic, type, plan, groups)`；
   公共 `query(...)` 保持签名与单次规划不变，`compare(...)` 在入口只调用一次
   `generateBuckets(LocalDateTime.now(clock), granularity, range)`，并把同一 `plan` 传给消费/生产两侧。
2. `CompareResult.of(consume, produce)` 从两侧 `ConsumptionStatResult` 组装对比结果，
   删除 `ConsumptionStatPlanner.buildCompareResult` 的 11 参浅包装；`toMap()` 仍按原 11 个键顺序投影。
3. 新增 `CompareBucketTest` 纯单测：步进 `Clock` 跨小时边界下 `compare` 只读一次时钟、
   两侧仓储查询区间一致、JSON 键顺序不变，以及 `CompareResult.of` 字段投影。

## 边界

- **唯一行为变化（已确认接受）**：消除两次 `query()` 各读一次时钟导致的跨分钟/小时边界桶错位；
  其它查询/聚合逻辑、Controller 签名、HTTP 契约与返回 JSON 形状均不变。
- **不改** DB schema/entity、GLOSSARY.md、ADR 0001-0049/0052、前八轮 48 个候选、
  第九轮组 A/B 改动、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
