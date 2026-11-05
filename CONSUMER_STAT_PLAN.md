# Kafka Monitor — 消费/生产量统计需求规划

> 状态：需求已定稿；**P0 已落地**（批量 OffsetFetch + 统计范围配置 + 5 分钟采集任务 + 页面 + 权限）；**P1 主要项已完成**（生产/消费对比图、分区拆解接口与页面）；**P2 已完成消费量骤降检测**（页面检测 + 告警规则 `CONSUMPTION_DROP` 接入）
> 版本：v1.2（需求定稿：保留期 / 默认范围 / 采集频率 / 统计维度 / 生产量口径均已确认）
> 适用项目：kafkamonitor（Spring Boot + Thymeleaf + Bootstrap 5 + Chart.js）

---

## 1. 概述

### 1.1 背景
运维需要回答两类高频问题：

1. **某个 Topic 下，每个消费者组每小时/每天消费了多少条数据？**
2. **某个 Topic 每小时/每天生产了多少条数据？**（与消费侧对称，用于对比"生产—消费"是否平衡）

Kafka 本身不记录"某条消息何时被谁消费"，唯一可用的信号是位点（consumed offset / log end offset）。因此该统计必须由监控系统**周期性采集位点、按时间粒度累加并落库**，无法通过 Kafka 原生接口直接查询。

### 1.2 目标
- 按 **小时** 与 **天** 两种粒度统计：
  - 消费侧：「集群 × Topic × 消费者组」的消费条数；
  - 生产侧：「集群 × Topic」的生产条数。
- 支持**配置统计范围**：只统计指定 Topic（白名单），默认不统计任何 Topic。
- 支持**查询侧过滤**：按 Topic、消费者组、时间范围筛选。
- 数据保留 **7 天**（小时与天视图同为 7 天）。

### 1.3 范围
- **包含**：采集、存储、查询接口、页面展示、Topic 统计范围配置、超期清理。
- **不包含**：消息级消费归因（哪条消息被谁消费）；导出功能。
- **生产者维度限制**：Kafka **无法提供"每个生产者生产了多少条"**，详见 §4.6。

---

## 2. 术语与口径定义

| 术语 | 说明 |
|---|---|
| 位点增量（delta） | 相邻两次采集之间，某分区 committed offset（消费）或 log end offset（生产）的增加量 |
| 消费条数 | 某时间粒度内，某消费者组在某 Topic 上的位点增量之和 |
| 生产条数 | 某时间粒度内，某 Topic 的 log end offset 增量之和 |
| 采集周期 | 后台采集任务的执行间隔（**5 分钟**） |
| 基线（baseline） | 上一轮采集记录的位点，用于计算 delta |
| 统计白名单 | 配置为"需要统计"的 Topic 集合；不在白名单内不采集、不落库 |

**核心口径**：

```
某组在某 Topic 某粒度的消费条数
  = Σ(该 Topic 各分区在该粒度区间内的 committed offset 增量)

某 Topic 某粒度的生产条数
  = Σ(该 Topic 各分区在该粒度区间内的 log end offset 增量)
```

**重要说明（页面必须标注）**：
- 消费量本质是 **offset 前进量**，不是"业务处理次数"（重复消费不增加计数）。
- 常规场景下近似等于消息条数；若 Topic 开启 **compaction** 或存在事务/幂等重发，会有偏差。
- 若执行过位点重置（`--reset-offsets`）或 Topic 被删除重建，位点会跳变，按 **0** 处理（见 §8）。
- 采集粒度为 5 分钟，因此时间边界存在**≤5 分钟**的归属误差。

---

## 3. 功能需求

### 3.1 统计粒度

| 粒度 | 说明 | 默认查询范围 |
|---|---|---|
| **小时** | 按自然小时（整点对齐）累计 | 最近 24 小时（可选 24h / 48h / 7 天） |
| **天** | 按自然日（00:00 对齐）累计 | 最近 7 天 |

**存储与粒度关系（已确认简化）**：因小时与天**保留期相同（均 7 天）**，**仅落库小时数据**，天粒度由当天各小时 `SUM` 实时汇总。这样：

- 只有一份数据源，天然不会出现"小时与天不一致"；
- 写入量减半（每轮只 upsert 一张表）；
- 天粒度查询的聚合行数 ≤ 24 × 组数，开销可忽略。

> 若后续小时与天需要**不同保留期**，再拆分出独立的天表即可，采集侧归属规则不变。

### 3.2 统计范围配置（Topic 白名单）

> 这是控制采集开销与存储规模的关键配置。

- **按集群**维度配置：`集群 + Topic` 是否纳入统计。
- **默认值：空**——新接入集群默认不统计任何 Topic，需在页面手动配置后才开始采集。
  - 好处：避免不知情下产生全量采集开销。
  - 页面需给出明确引导（未配置时统计页展示"未配置统计范围"的空状态与配置入口）。
- 提供"全部 Topic"快捷模式（一键纳入全部非内部 Topic），需二次确认。
- 支持按 Topic 名搜索、批量勾选；默认排除内部 Topic（`__consumer_offsets` 等）。
- 该白名单**同时控制消费侧与生产侧统计**（同一个 Topic 开关）。
- 白名单变更后的行为：
  - **新增**：从生效时刻开始统计，历史数据不补（Kafka 无法回溯）。
  - **移除**：停止采集与累加，基线记录清理，已产生数据保留至 7 天到期。
- **不区分消费者组**：某 Topic 纳入统计后，其下**所有消费者组**都统计（已确认，不做组过滤）。

### 3.3 查询与筛选（查询侧过滤）

| 条件 | 必填 | 说明 |
|---|---|---|
| 集群 | 是 | 沿用现有集群上下文（localStorage） |
| 统计类型 | 是 | 消费量 / 生产量，页签切换 |
| 粒度 | 是 | 小时 / 天，单选切换 |
| Topic | 是 | 下拉，来源为"已配置统计的 Topic 列表" |
| 消费者组 | 否 | 仅消费量页签；多选/搜索，不选表示全部组 |
| 时间范围 | 是 | 按粒度给出预设区间（见 §3.1） |

### 3.4 数据展示

**消费量页签**
- 总览表格：行 = 消费者组，列 = 时间点，单元格 = 消费条数，带合计行/列。
  - 可切换形态：行 = 时间点、列 = 消费者组（适合组数较少的场景）。
- 趋势图：Chart.js 折线图，可多选消费者组对比走势。
- 可选（P1）：点击单元格查看该时段该组的**按分区**增量拆解。

**生产量页签**
- 粒度：**仅到 Topic 级，不下钻分区**（已确认）。
- 总览表格：行 = 时间点，列 = 生产条数（单 Topic），带合计。
- 趋势图：生产量 vs 该 Topic 消费量合计的对比折线（判断是否失衡）。
- 说明：展示"活跃生产者数量"作为辅助信息（来源为现有 `getTopicProducers` 的 producerId 统计），但**不能**用它换算单个生产者的产量。

### 3.5 保留期与清理

- **统一保留 7 天**（小时数据；天视图由小时汇总，故同为 7 天）。
- 每日定时清理超期数据（参照 `InspectionScheduleService.cleanupExpiredReports()` 的实现方式）。
- 清理范围：`consumer_hourly_stat`、`produce_hourly_stat`，以及**已不在白名单内**或已不存在的 Topic/组对应的**基线记录**。

---

## 4. 数据采集设计

### 4.1 采集方式

- **独立定时任务，周期 5 分钟**（已确认，不复用现有 30s/60s 采集链路）。
- 每轮流程：
  1. 读取当前集群的**统计白名单**；为空则直接跳过本轮。
  2. **消费侧**：拉取各消费者组的已提交位点，仅保留白名单 Topic 的分区。
  3. **生产侧**：拉取白名单 Topic 各分区的 log end offset。
  4. 对每个维度键计算 `delta = current − previous`：
     - `delta > 0`：累加到「当前小时」统计表；
     - `delta ≤ 0`：视为位点重置/重建，**按 0 处理**，仅更新基线；
     - 无基线记录（首次出现）：**只写基线，不累加**。
  5. 更新基线表为 `current`。

### 4.2 边界处理规则

| 场景 | 处理方式 |
|---|---|
| **跨小时边界** | delta 归属到「本次采样时间所在的小时」；因 5 分钟采集粒度，误差 ≤5 分钟 |
| **服务重启** | 基线持久化在数据库，重启后从上一轮基线继续；仅丢失 ≤1 个采集周期的数据 |
| **位点重置 / Topic 重建** | delta ≤ 0 按 0 处理并刷新基线 |
| **中途新增的消费者组** | 从首次出现开始统计，之前的量无法获知 |
| **消费者组无活跃成员** | 位点不前进 → 该时段统计为 0（符合事实） |
| **Topic 移出白名单** | 停止采集与累加，清理基线 |
| **集群不可达 / 采集异常** | 该轮跳过并记日志；**不写入 0**（避免把"采集失败"误记为"没消费"） |

> 关键：**采集失败与真实为 0 必须区分**。采集失败时该时段无记录，页面展示为"-"。

### 4.3 性能前置优化（建议先做）

现有 `listConsumerGroupsWithOffsets()` 对每个消费者组单独调用一次 `listConsumerGroupOffsets`（**N+1 次 RPC**）。建议改为 Kafka 2.4+ 的批量重载：

```java
adminClient.listConsumerGroupOffsets(Map<String, ListConsumerGroupOffsetsSpec>)
```

收益：N 次请求合并为 1 次；**现有 30 秒采集同样立刻受益**。另外：

- 只统计白名单 Topic 时，`ListConsumerGroupOffsetsSpec` 只传该 Topic 的分区，返回体显著减小；
- 分区数很大时 `listOffsets` 按 500 分批，避免单请求过大；
- 新采集任务与现有 30s/60s 任务**错峰**触发，避免同一时刻叠加请求。

> 背景结论：位点查询属于**元数据类请求**（不读消息数据、不扫日志），量级远低于消息吞吐。5 分钟一次 + 白名单过滤后，对 Kafka 的压力可忽略。

### 4.4 数据来源

| 用途 | 现有能力 |
|---|---|
| 各消费者组已提交位点（含 topic/partition） | `KafkaClusterManager.listConsumerGroupsWithOffsets(cluster)` |
| 各消费者组位点总和（按组） | `getGroupCommittedOffsets(cluster)` |
| 各 Topic 分区 log end offset | `getTopicEndOffsets(cluster)`（现有 `collectTopicProduceRate` 已在用） |
| 活跃生产者（辅助信息） | `getTopicProducers(cluster, topic)` |

### 4.5 生产量统计口径

- **可实现且准确**：按 **Topic**（或分区）统计生产条数，来源于 log end offset 增量。
- 落库维度：`cluster × topic × 小时`。
- 与消费侧共用同一份 Topic 白名单配置。

### 4.6 生产者维度能力边界（重要）

需求原话包含"每个生产者生产了多少条"，但 **Kafka 不提供该能力**：

| 方案 | 可行性 | 说明 |
|---|---|---|
| 按 producerId 统计产量 | **不可行** | `describeProducers` / `ListTransactions` 只能拿到当前活跃的 producerId（且仅幂等/事务生产者），**不记录每个 producer 的累计条数** |
| 生产端埋点上报 | 可行但需改业务 | 需业务方在客户端自行上报，不属于监控平台范畴 |
| 从消息内容解析生产者标识 | 需抽样消费 | 有额外消费开销与偏差，且要求消息体内含标识 |
| **按 Topic / 分区统计产量** | **可行（推荐）** | 即 §4.5 的口径，能回答"这个 Topic 生产了多少"，但无法归因到具体生产者 |
| 活跃生产者数量 | 可行（辅助） | 可记录每小时该 Topic 的 producerId 数量，配合总产量得到"平均每生产者产量"的粗略参考 |

> **已确认（v1.2）**：生产侧按 **Topic 维度**落地，"活跃生产者数量"作为辅助指标记录；**不做**生产者级归因（如需，须业务端埋点，单独立项）。

---

## 5. 数据模型

> 表结构通过 Flyway 迁移脚本创建，并按项目实际情况同步补入 `database_init.sql`
> （注：设计时 Flyway 尚未生效，相关表已补入 `database_init.sql`；现 Flyway 已生效，见 §12）。

### 5.1 `consumer_stat_topic`（统计范围配置）

| 字段 | 类型 | 说明 |
|---|---|---|
| id | bigint PK | 主键 |
| cluster_name | varchar(100) | 集群名 |
| topic_name | varchar(200) | Topic 名 |
| enabled | tinyint(1) | 是否纳入统计 |
| updated_by | varchar(50) | 修改人 |
| updated_at | datetime | 修改时间 |
| UNIQUE | (cluster_name, topic_name) | |

> **默认无记录 = 不统计任何 Topic**；页面配置后写入。查询候选 Topic 列表**优先从集群实时拉取**（`listTopics`，并刷新 `topic_record`），失败时回退到 `topic_record`（见 §13 实现记录）。

### 5.2 `consumer_offset_baseline`（消费位点基线）

| 字段 | 类型 | 说明 |
|---|---|---|
| id | bigint PK | 主键 |
| cluster_name | varchar(100) | 集群名 |
| topic_name | varchar(200) | Topic 名 |
| group_id | varchar(300) | 消费者组 |
| partition_no | int | 分区号（列名加 `_no` 后缀，避开 MySQL 保留字 `partition`） |
| last_offset | bigint | 上一轮 committed offset |
| updated_at | datetime | 更新时间 |
| UNIQUE | (cluster_name, topic_name, group_id, partition_no) | 用于 upsert |

> 行数 = 组数 × 白名单 Topic 数 × 平均分区数。**仅维护白名单内的组合**是控制规模的关键。

### 5.3 `consumer_hourly_stat`（消费量小时统计）

| 字段 | 类型 | 说明 |
|---|---|---|
| id | bigint PK | 主键 |
| stat_hour | datetime | 小时（整点对齐） |
| cluster_name | varchar(100) | 集群名 |
| topic_name | varchar(200) | Topic 名 |
| group_id | varchar(300) | 消费者组 |
| msg_count | bigint | 消费条数（累加） |
| updated_at | datetime | 更新时间 |
| UNIQUE | (stat_hour, cluster_name, topic_name, group_id) | 用于 upsert 累加 |
| INDEX | (cluster_name, topic_name, stat_hour) | 查询索引 |

### 5.4 `topic_offset_baseline`（生产位点基线）

| 字段 | 类型 | 说明 |
|---|---|---|
| id | bigint PK | 主键 |
| cluster_name | varchar(100) | 集群名 |
| topic_name | varchar(200) | Topic 名 |
| last_offset | bigint | 上一轮 log end offset 之和 |
| updated_at | datetime | 更新时间 |
| UNIQUE | (cluster_name, topic_name) | 用于 upsert |

### 5.5 `produce_hourly_stat`（生产量小时统计）

| 字段 | 类型 | 说明 |
|---|---|---|
| id | bigint PK | 主键 |
| stat_hour | datetime | 小时（整点对齐） |
| cluster_name | varchar(100) | 集群名 |
| topic_name | varchar(200) | Topic 名 |
| msg_count | bigint | 生产条数（累加） |
| active_producers | int | 该小时活跃生产者数量（辅助，可为 0/未知） |
| updated_at | datetime | 更新时间 |
| UNIQUE | (stat_hour, cluster_name, topic_name) | 用于 upsert 累加 |
| INDEX | (cluster_name, topic_name, stat_hour) | 查询索引 |

> 5 张表：1 张配置 + 2 张统计 + 2 张基线。天粒度均由小时表 `SUM` 得出，不单独建表。

---

## 6. 接口设计（REST）

前缀 `/api/consumption`：

| 方法 | 路径 | 说明 | 权限 |
|---|---|---|---|
| GET | `/stat?cluster=&topic=&type=CONSUME\|PRODUCE&granularity=HOUR\|DAY&range={桶数}&group=` | 查询统计结果（含汇总合计、序列、活跃生产者均值） | `consumption:view` |
| GET | `/config?cluster=` | 查询统计范围配置（SPECIFIED / ALL） | `consumption:view` |
| PUT | `/config` | 覆盖式更新统计范围配置（白名单 / 全部）；全量替换该集群配置行 | `consumption:config` |
| GET | `/topics?cluster=` | 候选 Topic 列表（`candidates`=全部候选；`statTopics`=已配置，查询下拉用） | `consumption:view` |

> `range` 为时间桶数量（小时数 / 天数），非起止时间；默认 24 小时 / 7 天，上限 168 小时 / 7 天。
> 汇总信息（合计、组数、峰值时段等）由 `/stat` 一并返回（`ConsumptionStatResult.grandTotal` / `avgActiveProducers` 等），未单列 `/stat/summary` 接口。

统一返回 `{ success, data }` / `{ success:false, error }`，与现有接口风格一致。

---

## 7. 页面设计

### 7.1 入口
新增独立页面 `/page/consumption-stat`（侧边栏「概览与监控」分组：**消费量统计**）。可选在 Topic 详情页增加带 topic 参数的跳转入口。

### 7.2 页面结构

| 区块 | 内容 |
|---|---|
| ① 页签 | 消费量 / 生产量 |
| ② 筛选区 | 粒度切换（小时/天）、Topic 下拉、消费者组多选（仅消费页签）、时间范围预设、「统计配置」按钮 |
| ③ 汇总卡片 | 合计条数、参与统计的组数（消费）/ 活跃生产者数（生产）、峰值时段 |
| ④ 表格区 | 行=消费者组/时间点、列=时间点/组，带合计；消费页签可切换形态 |
| ⑤ 图表区 | Chart.js 折线图；生产页签叠加"生产 vs 消费合计"对比 |
| ⑥ 说明 | 位点增量推算口径、5 分钟采集粒度误差、"生产者维度不可得"提示 |

### 7.3 统计配置弹窗

- 模式：`指定 Topic`（勾选列表，默认）/ `全部 Topic`（二次确认）
- Topic 列表支持搜索、全选、反选；内部 Topic 默认灰显
- 显示"当前已统计 Topic 数 / 预计基线行数"，帮助评估开销
- 保存提示："变更从下一次采集开始生效，历史数据不补"
- 未配置任何 Topic 时，统计页展示空状态 + 配置引导按钮

---

## 8. 关键规则与边界（汇总校验清单）

1. **消费侧必须按分区求差再求和**——直接对分区 offset 之和求差会让单分区重置污染整体；
2. delta ≤ 0 一律按 0 处理，并刷新基线；
3. 采集失败不写 0，落空记录（页面显示"-"）；
4. 首次出现的维度键只建基线、不累加；
5. 天粒度由小时 `SUM` 得出，不单独累加，杜绝两套数据不一致；
6. 白名单为空则整轮跳过，不产生任何写入；
7. 白名单变更只影响生效之后的数据；
8. 页面必须标注口径、5 分钟粒度误差，以及生产侧无法归因到生产者。

---

## 9. 权限设计

| 权限码 | 名称 | 说明 |
|---|---|---|
| `consumption:view` | 消费量统计-查看 | 查看统计结果与配置 |
| `consumption:config` | 消费量统计-配置 | 修改统计范围（Topic 白名单） |

角色建议：`ADMIN` 全部；`OPERATOR` 拥有 view/config；`VIEWER` 仅 view。
种子数据需同步补入 `sys_permission` / `sys_role_permission`，并接入 `PermCodes` 与 `@RequirePermission`（写接口务必标注，否则会被 `PermissionInterceptor` 默认拒绝）。

---

## 10. 分期建议

| 阶段 | 内容 | 状态 |
|---|---|---|
| **P0（MVP）** | 批量 OffsetFetch 优化 + 统计范围配置（含页面弹窗）+ 消费/生产小时采集落库（5 分钟任务）+ 查询接口 + 页面表格与筛选 + RBAC | ✅ 已完成 |
| **P1** | 生产 vs 消费对比图（`GET /api/consumption/compare` + 页面双线图/差值明细）+ 消费侧按分区拆解（`GET /api/consumption/partitions` + 页面弹窗） | ✅ 已完成 |
| **P1（剩余）** | 表格形态切换（行/列转置） | ⬜ 待开发 |
| **P2** | 消费量骤降检测（`GET /api/consumption/drops` + 页面弹窗：最近完整小时 vs 前 N 小时均值） | ✅ 已完成（页面检测 + 告警规则 `CONSUMPTION_DROP` 接入） |
| **P2（剩余）** | 采集周期 / 保留期页面可配 | ⬜ 待开发 |

> P0 落地的具体文件、行为与偏离见 §13。

---

## 11. 已确认事项与待确认问题

### 11.1 已确认（需求定稿）
1. **保留期**：小时与天**均 7 天** → 简化为只落小时表，天由 `SUM` 汇总。
2. **默认统计范围**：**空**，新集群需手动配置后才开始统计。
3. **采集频率**：**独立 5 分钟**定时任务。
4. **消费者组**：不做过滤，**该 Topic 下所有组都统计**。
5. **导出**：**不做**。
6. **生产量统计**：**要做**（见 §4.5）。
7. **生产量维度**：按 **Topic** 统计 + "活跃生产者数量"辅助；**不做**生产者级归因。
8. **生产量分区拆解**：**不做**，只到 Topic 级。
9. **当前积压列**：统计页**不展示**。

> 需求已定稿，可进入开发阶段。

---

## 12. 实施注意事项（项目现状）

1. **Flyway**：需求设计时 Flyway 尚未生效（缺少 `spring-boot-flyway`），新表建表语句需同步补入 `database_init.sql`；**现 Flyway 已生效**（`flyway-core` + `flyway-mysql`），`V19` / `V20` 由启动时自动迁移执行。
2. **权限数据**：`sys_permission` / `sys_role_permission` 需同步写入（参照巡检模块 V18 的做法）；现由 `V20` 迁移脚本写入。
3. **AdminClient 已缓存复用**：`KafkaAdminService.adminClientCache` 复用连接，`retries=2`、`request.timeout.ms=10s`，集群不可达时不会长时间挂起。
4. **可直接复用巡检模块的既有模式**：页面骨架（`fragments/layout`）、侧边栏入口、`app.js` 的 `initPage()` 分发、权限接入方式、定时任务与清理任务的写法。

---

## 13. 实现记录（P0 已落地）

> 需求定稿后已完成 P0 全部内容，以下记录实际落地与对规划的微调。

### 13.1 新增 / 修改文件

**后端**
- `service/KafkaClusterManager.java`：批量 OffsetFetch（消除 N+1，对应 §4.3 前置优化）
- `service/ConsumptionStatService.java`：配置读写 + 统计查询聚合（小时/天、维度过滤、缺口用 `null`）
- `service/ConsumptionStatCollectorService.java`：5 分钟采集任务 + 7 天保留期清理
- `controller/ConsumptionStatController.java`：`/api/consumption/*` 4 个接口
- `entity/*`（5 个：`ConsumerStatTopic` / `ConsumerOffsetBaseline` / `ConsumerHourlyStat` / `TopicOffsetBaseline` / `ProduceHourlyStat`）
- `repository/*`（5 个，含按集群+小时范围查询的派生方法）
- `dto/*`（`ConsumptionStatConfigView` / `ConsumptionStatResult` / `ConsumptionStatSeries`）
- `security/PermCodes.java`：新增 `consumption:view` / `consumption:config`
- `controller/PageController.java`：新增 `/page/consumption-stat` 路由
- `config/WebMvcConfig.java`：页面纳入权限拦截

**前端**
- `templates/pages/consumption-stat.html`：统计页面（页签 / 筛选 / 表格 / 趋势图 / 配置弹窗 / 口径说明）
- `templates/fragments/sidebar.html`：侧边栏入口（按 `consumption:view` 显隐）
- `static/js/app.js`：`initConsumptionStatPage()` 分发

**数据库**
- `db/migration/V19__create_consumption_stat_tables.sql` / `V20__add_consumption_permissions.sql`（已同步补入 `database_init.sql`；Flyway 恢复后由启动迁移执行）
- `application.properties`：新增 `consumption.retention-days=7`

### 13.2 与规划的差异（实现取舍）

| 项 | 规划 | 实际实现 |
|---|---|---|
| 候选 Topic 来源 | 读 `topic_record` | **优先实时 `listTopics`**，失败回退 `topic_record`（该集群 `topic_record` 为空，纯读 DB 会导致配置弹窗无候选） |
| 生产侧 LEO 拉取 | 复用 `getTopicEndOffsets`（遍历全部 Topic） | 新增 `getTopicEndOffsetsForTopics(cluster, topics)`：**只拉白名单 Topic**，1 次 `describeTopics` + 1 次 `listOffsets`，开销可控 |
| 活跃生产者 | 辅助指标 | 仅当白名单 **Topic 数 ≤ 20** 时调用 `getTopicProducers`（逐分区查询，开销大）；超限或失败记 **-1（未知）**；查询侧 `avgActiveProducers` 排除 -1 |
| 采集触发 | 独立 5 分钟 | 独立 `@Scheduled(fixedDelay=5min, initialDelay=2.5min)` 错峰；**Kafka 调用在事务外，落库用 `TransactionTemplate` 短事务** |
| 范围变更 | 增删改单行 | **覆盖式更新**：`PUT /config` 全量替换该集群配置行（更简洁，避免部分更新残留） |
| 接口形态 | `/stat` + 可选 `/stat/summary` + `/stat/partitions` | P0 仅 `/stat`（汇总信息一并返回）；P1 补充 `/compare`（生产/消费对比）、`/partitions`（实时分区快照）；P2 补充 `/drops`（骤降检测） |
| 保留期清理 | 每日清理 | `@Scheduled(cron=0 45 3 * * ?)` 每日 03:45 删除 7 天前数据，并清理已移出白名单 / 已不存在 Topic 的基线 |

### 13.3 关键行为说明

- **首轮只建基线**：新 Topic / 新组首次采集只写基线、不累加（避免把历史累计量误计为当期消费）；从第二轮（约 5 分钟后）开始才有增量数据。
- **天 = 小时 SUM**：仅落 `consumer_hourly_stat` / `produce_hourly_stat`，天粒度查询实时聚合，不双写。
- **缺口显示**：某时段无数据（未配置 / 采集失败 / 白名单不含）时，时间桶值为 `null`，前端显示"-"，与"真实为 0"区分。
- **权限**：`consumption:view` → ADMIN/OPERATOR/VIEWER；`consumption:config` → ADMIN/OPERATOR（与巡检模块一致）。

### 13.4 项目约束与验证

- **建库方式**：落地时 5 张表与权限通过 `database_init.sql` 手动建/写并核对；后续 Flyway 已恢复自动迁移（`flyway-core` + `flyway-mysql`，`baseline-on-migrate=true`，当前至 `V27`）。
- **验证**：`mvnw test` 全绿（3 测试）；采集任务经运行时验证——构造临时消费者组、人为回退基线后两轮采集，消费侧增量 50、生产侧增量 30 均正确累加，临时数据已清理。

---

*需求已定稿；P0（配置 + 5 分钟采集 + 页面 + 权限）、P1 主要项（生产/消费对比、分区拆解）与 P2 消费量骤降检测（页面 + 告警规则）均已落地；剩余：表格形态转置、采集周期/保留期页面可配。*
