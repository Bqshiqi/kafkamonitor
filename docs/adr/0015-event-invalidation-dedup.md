# ADR 0015：事件失效名单单点化（forEachAffectedName）

- 状态：已接受
- 日期：2026-12-22

## 上下文

ADR 0001 确立由 `ClusterConfigChangedEvent` 驱动派生缓存失效；ADR 0009 抽出 `ClusterScopedCache` 后，仍有 5 个监听器（`KafkaAdminService`、`KafkaClusterManager`、`ConsumerGroupModule`、`TelemetryModule`、`ClusterScopedCache`）各自重复同一段「旧名非空且不等于当前名则清理旧名」的守卫与双次清理样板。其中 `KafkaAdminService` 还是先旧后新，其余先新后旧，行为顺序不一致。发布端 `KafkaClusterService` 在**未改名**时也会把 `oldClusterName` 置为当前名，因此去重守卫是真实需求，不能简单去掉。

## 决定

1. 在 `ClusterConfigChangedEvent` 新增 `forEachAffectedName(Consumer<String> action)`：先对 `clusterName` 执行 action；仅当 `oldClusterName != null && !oldClusterName.equals(clusterName)` 时再对 `oldClusterName` 执行。统一为「先新后旧」并内建去重。
2. 上述 5 个监听器全部改为调用 `event.forEachAffectedName(...)`，删除各自重复的守卫样板；各 module 的清理动作（关闭 AdminClient、清集群 ID 缓存及失败冷却、清消费组熔断快照、按时序前缀清缓存、invalidateAll）留在 owner 内作为 lambda/方法引用传入。
3. 新增 `ClusterConfigChangedEventTest` 覆盖改名双次（顺序）、未改名单次（old=当前名或 null）及去重守卫；既有监听器测试断言保持不变。

## 为什么

- 把「哪些名字需要失效」收敛到事件对象一处，避免新增监听方复制守卫或漏掉去重，消除顺序分歧。
- 获取事件名列表与执行各模块清理动作解耦：ADR 0001 的事件驱动边界不变，写路径与监听方都不必改动。

## 边界

- **不合并缓存策略**：KCM 的「永久成功 + 失败冷却」、CGM 的快照 error 双语义、TM 的复合 key + 容量淘汰、AdminClient 生命周期均保留在各自 owner。合并会稀释或破坏这些降级语义，也不改变 ADR 0009 划定的「ClusterScopedCache 仅承载纯 TTL 缓存」边界，故 ADR 0009 原文不动。
- 与 ADR 0008 的关系：本轮仅清理 `page-registry.js` 已清空的 `FALLBACK_GLOBAL_NAMES` 过渡回退死代码，注册 seam 与 `compat.js` 桥不变；两者同属收敛重复/遗留样板的收尾，互不耦合。
