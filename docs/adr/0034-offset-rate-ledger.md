# ADR 0034：速率采样账本 OffsetRateLedger（纯采样状态）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`MetricsCollectorService` 的生产速率与消费速率两段各自拼接 `"topic:" + clusterName + ":"`
/ `"group:" + clusterName + ":"` 缓存键，各自维护 `OffsetSnapshot`、首采 `-1` 哨兵、
`OffsetRateCalculator.delta`/`normalizeRate` 与 alive 清理；清理节流还读 `System.currentTimeMillis()`，
绕过了已注入的 `Clock`。字符串键与状态散落在 collector 中，无法脱离 Spring/DB 单测。

## 决定

1. 新建 `service/telemetry/OffsetRateLedger`（纯 Java，无 Spring / DB / Kafka 依赖，复用
   `OffsetRateCalculator`）：
   - typed 前缀 `Kind.PRODUCE("topic:")` / `Kind.CONSUME("group:")` 与统一
     `key(kind, clusterName, name)`；
   - `sample(kind, clusterName, offsets, now)` 返回 `RoundResult(samples, totalRate, evicted)`，
     每条 `SampleResult(name, rate, firstSample)`；首采哨兵 `-1` 归 0，delta 内置回退保护，
     按实际秒数归一化，alive 清理仅统计同前缀同集群的缺失键；
   - `offsets` 为空（采集失败）时跳过 alive 清理，保留有效基线。
2. `MetricsCollectorService` 的 `collectTopicProduceRate` / `collectGroupConsumeRate` 改调
   ledger，删除进程内 `offsetCache` 与 `OffsetSnapshot`；清理节流改读 `clock.millis()`。
   `MetricsCatalog` 常量值零改动（其 `topic-`/`group-` 为落库 metricKey 前缀，与缓存键前缀独立）。
3. 新增 `OffsetRateLedgerTest` 纯单测覆盖首采哨兵、delta/归一化、evicted 与失败不清空。

## 为什么

- 统一键拼接与采样状态机，消除两段镜像逻辑，计算语义逐行保持一致且可纯单测。
- 清理节流改读注入 `Clock`，使测试可固定时间窗；采集失败不清空语义原样保留。

## 边界

- **不改** HTTP/DB 契约、MetricsCatalog 常量值、行为语义（仅搬不改）与 DB schema/entity。
- 不改 GLOSSARY.md、ADR 0001-0032、0038 与组 A 改动。
