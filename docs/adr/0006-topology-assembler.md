# ADR 0006：把拓扑聚合下沉为独立 TopologyAssembler

- 状态：已接受
- 日期：2026-12-21

## 上下文

`KafkaClusterManager.getTopology`（约 124 行）与 `TopicModule.getTopicsOverview`（约 107 行）各自内嵌了一份
「按消费者组、再按 Topic」的 offset 聚合：两者都调用 `listTopics + listConsumerGroupsWithOffsets`，
都按 Topic 汇总 total/committed/lag/partitions 并排序，只是投影出的视图不同（前者输出
`topics/groups/links/stats` 供拓扑图，后者输出 `topics/stats` 供 Topic 管理页与 `InspectionService`）。
两份聚合逻辑重复，任何口径调整都要改两处，且 `totalLag` 一个按 group 累加、一个按 link 累加，
缺乏统一校验，容易漂移。

## 决定

1. 新建 `service/admin/TopologyAssembler`（`@Component`），纯函数：不注入 Admin / Repository、不取数。
2. 两个 public 方法：`toTopology(List<TopicInfo>, List<ConsumerGroupInfo>)` 与
   `toTopicsOverview(List<TopicInfo>, List<ConsumerGroupInfo>)`，返回 Map 的 key 与结构完全不变。
3. 内部共享一份 `aggregateByGroupAndTopic` 聚合（每组按 Topic 的 total/committed/lag/partitions），
   再分别投影为拓扑的 `links` + 组节点，与概览的 `consumers` + owner 更新。
4. 保留两种 `totalLag` 口径：拓扑按 group 的 `groupLag` 累加，概览按 link 的 `tLag` 累加；
   单测断言两者数值一致。
5. 降级语义不变：单个消费者组聚合失败跳过该组、Topic 节点构建失败跳过，均记 debug 日志；
   对 null offsets / partitions 做防御，视为空并跳过。
6. `getTopology` 与 `getTopicsOverview` 在 facade / TopicModule 中只负责取数并委托，
   `listTopics` 与 `listConsumerGroupsWithOffsets` 仍由各自调用方发起。
7. `KafkaController`、`InspectionService`、前端与返回契约零改动。

## 为什么

- 一份聚合消除重复口径，分区排序与降级只写一遍，避免两处修改不同步。
- 纯函数不依赖 Admin / Spring Context，可用构造的假数据直接单测，快速锁定聚合与投影行为。
- facade 保留 public 签名与取数职责，调用方无感，回归面控制在组装层。

## 考虑过的方案

- **继续在 facade 与各模块内各自聚合**：重复逻辑与口径漂移风险仍在，已否。
- **让 assembler 自行取数（注入 Admin / 模块）**：变成有副作用的 service，无法纯数据单测且与取数职责重叠，已否。
- **合并两个视图为统一结构**：会改变返回 Map 的 key 与前端契约，影响 Topic 管理页与巡检服务，已否。
