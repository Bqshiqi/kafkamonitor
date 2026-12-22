# ADR 0009：抽出 ClusterScopedCache 统一 TTL / 失效

- 状态：已接受
- 日期：2026-12-21

## 上下文

ADR 0002 把缓存按 owner 拆入各模块，健康 / 分区问题 / 磁盘三个纯 TTL 缓存落在 `TelemetryModule`。三处各自重复「存 value+expireAt、读时 `expireAt > now`、过期不删、集群改名时清旧名+新名」的样板，TTL 常量、put 条件也散落在调用点。新增同类缓存时只能继续复制这套逻辑，容易在改名清理上漏掉某一处。

其它缓存各有特殊语义，不能一概而论：时序缓存是复合 key + 容量淘汰；消费组列表快照有成功/失败双语义；集群 ID 缓存带失败冷却；AdminClient 缓存有独立生命周期。它们不适合塞进一个只做纯 TTL 的组件。

## 决定

1. 新建 `common/ClusterScopedCache`（`@Component`），作为「纯 TTL 数据缓存」的统一实现。以 `name` 区分逻辑命名空间（无需预注册，`get/put` 时按需创建），命名空间内以集群名（或业务 key）为键，值含写入时算好的 `expireAt`。
2. API：`get(name, key, ttlMs)` / `put(name, key, value, ttlMs)` / `invalidate(name, key)` / `invalidateAll(clusterName)`；`invalidate` 的 `name` 为 null 时等价于 `invalidateAll`。
3. TTL 由 `put` 时 `expireAt = clock + ttlMs` 确定；`get` 只按 `expireAt > clock.getAsLong()` 判断，过期即 remove 并返回 null。`get` 的 `ttlMs` 是调用点标注的语义参数，不参与判断，避免把「读取 TTL」误当独立配置。
4. 注入 `LongSupplier clock`，默认 `System::currentTimeMillis`；另留包级构造器接受假时钟，测试不启动 Spring Context。
5. `ClusterScopedCache` 自己监听 `ClusterConfigChangedEvent`，对旧名与新名各调 `invalidateAll`，统一清掉所有命名缓存实例。
6. 只迁移 `TelemetryModule` 的三个缓存：`clusterHealthCache` / `partitionIssuesCache` / `diskUsageCache`，分别命名 `telemetry-health` / `telemetry-partition-issues` / `telemetry-disk-usage`；TTL 常量保留在调用点。保持原有 put 条件：health 仅 `success:true`、partition 无条件、disk 仅 `pct!=null`。
7. `TelemetryModule` 的 `@EventListener` 缩减为只清 `timeSeriesCache`（仍按 `clusterName+"|"` 前缀清旧名+新名）；其余模块的监听器不动。

## 为什么

- 三个缓存的 TTL 计算与失效逻辑完全一致，抽到一个组件后，改名清理只有一处实现，杜绝「漏清某个缓存」。
- 命名空间按调用点自定义，复用简单且不引入预注册/配置负担；假时钟让 TTL 语义可确定地单测。
- 严格限定为「纯 TTL」边界，避免把这个组件变成承载双语义、容量淘汰、失败冷却的万能缓存。

## 纳入 / 不纳入的边界

- 纳入：健康、分区问题、磁盘三个纯 TTL 缓存。
- 不纳入（保持原位）：`timeSeriesCache`（复合 key + 容量淘汰 + 前缀失效）、`groupListSnapshots`（成功/失败双语义）、`clusterIdCache` / `clusterIdMissUntil` / `unreachableClusters`（失败冷却与不可达标记）、AdminClient cache。

## 考虑过的方案

- **把全部缓存统一搬入**：时序/消费组/集群 ID/AdminClient 各有特殊语义，强塞会引入大量条件分支，拒绝。
- **让 TelemetryModule 的监听器同时清三个缓存**：会在事件多播时与 Cache 的监听器重复清理，职责也重回模块，拒绝；改为 Cache 自监听。
- **get 去掉 ttlMs 参数**：虽更彻底，但偏离既定 API 且调用点失去 TTL 语义标注；采用保留参数但明确其不参与判断的写法。
