# 0002 以 AdminCall 窄 seam 统一机械调用，并按 owner 拆分读取模块

- 状态：已接受
- 日期：2026-12-21

## 上下文

`KafkaClusterManager`（下称 KCM）逐渐膨胀为上千行的读写混合类：健康、分区、磁盘、时序、Topic、
消费者组、运维写操作都聚在一起，同一份缓存由多个方法交叉读写，健康与分区问题各自重复
`listTopics + describeTopics`，两个 end-offset 入口各自重复 `describeTopics + listOffsets`。
第 1 步已落地 `AdminCall` 窄 seam 并迁出消费者组模块；本步将其余读路径按 owner 拆出模块。

## 决定

1. `AdminCall` 只统一机械部分：带超时等待 Future、中断恢复、异常/根因包装、debug 日志。
   超时值保持原样（2s/3s/5s/10s/30s），熔断仍可检查 `AdminCallException` 的 cause。
   降级策略留在调用点（DB 回退 / 空列表 / `success:false` / message / 直抛）。
2. 11 个写操作不纳入超时统一，保持原语义；不强制重写约 50 处 `catch (Exception)`。
3. 新建 `TelemetryModule`（健康 / 分区问题 / 磁盘 / 时序 / 性能 / 生产者）与
   `TopicModule`（列表 / 详情 / 配置 / 位点 / 概览 / TopicRecord 持久化），
   缓存按 owner 迁入各自模块并监听 `ClusterConfigChangedEvent` 清缓存（改名时旧名与新名都清）。
   `clusterIdCache` / `clusterIdMissUntil` / `unreachableClusters` 留在 facade。
4. 合并重复：`computeClusterHealth` 与 `computePartitionIssues` 共用
   `describePartitionsSnapshot`；`getTopicEndOffsets` 与 `getTopicEndOffsetsForTopics`
   共用 `sumEndOffsets`。两对 public 方法的返回结构均不变。
5. KCM 保留全部 public 方法作 facade，controller / service 调用方零改动；
   KCM 内部对 `getTopicDetail` / `listTopics` / `cleanupDeletedTopic` 的调用改走注入的模块。
6. `describePartitionSnapshots` 由 topic 读取与运维写操作共用，KCM 保留原副本服务写操作，
   `TopicModule` 复制一份服务读取，避免 facade 与模块互相依赖。

## 为什么

- 机械部分与业务降级分离：超时/中断/包装只写一遍，而每种读取的失败语义互不干扰。
- 缓存跟随 owner：谁产生谁失效，新增监听方无需改写路径；改名时旧名一并清理。
- facade 保持签名：拆分不改变对外契约，降低本次重构的回归面。

## 考虑过的方案

- **AdminCall 兼做降级**：会让 DB 回退、熔断快照等策略与机械等待耦合，caller 失去对 cause 的判断权，已否。
- **把写操作也迁走并统一超时**：11 个写操作语义各异（预览/执行/校验），强改风险高，已否。
- **所有缓存继续留在 KCM**：缓存与读取逻辑分离，改动缓存要跨两个类，已否。
- **TopicModule 反向依赖 KCM 复用分区快照 helper**：形成循环依赖，改为复制 helper，已否。
