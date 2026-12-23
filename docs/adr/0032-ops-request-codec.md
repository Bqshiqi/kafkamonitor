# ADR 0032：运维写请求 typed 解码 seam（OpsRequestCodec）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`KafkaController` 与 `ClusterOpsModule` 在多个运维写端点内联 Map 弱转与校验：创建 Topic 规则在
Controller 单条与 Module 批量各写一份，位点重置 / 消息截断 / 副本重分配 / Leader 选举的
mode、offset、timestamp、assignments、partitions 解析散落在两处；`BatchPlanner` 与
`DefaultClusterReadPort` 又各有一组弱转工具，同类语义（如 List 归一化、Number 优先）互不相同，
裸强转在非法类型下会抛 CCE，且无法脱离 Spring / Kafka 上下文回归测试。

## 决定

1. 新建纯静态类 `service/admin/OpsRequestCodec`（仅 Java 标准库，无 Spring / DB / Kafka 客户端依赖）：
   - typed request record：`CreateTopicRequest`、`UpdateTopicsConfigRequest`、`ConsumeRequest`、
     `ConsumeFromOffsetRequest`、`ResetOffsetsRequest`、`TruncateRecordsRequest`、
     `ManualAssignment`、`ReassignPartitionsRequest`、`PartitionRef`、`ElectLeadersRequest`；
   - 解码入口 `decodeCreateTopic` / `decodeUpdateTopicsConfig` / `decodeConsume` /
     `decodeConsumeFromOffset` / `decodeResetOffsets` / `decodeTruncateRecords` /
     `decodeReassignPartitions` / `decodeElectLeaders`：统一 mode 大写归一化、offset/timestamp
     弱转、topicFilter/assignments/partitions 解码，并保留原中文校验异常文案；
   - 统一 admin 包弱转工具，按来源显式区分两套/三套语义：`toStringList`/`toInt`/`normalizeMode`
     沿用 BatchPlanner（trim、去重、Double.parseDouble），`toStringListLoose`/`toLong`/
     `toIntList`/`normalizeUpper` 沿用 ClusterOpsModule（宽松列表、parseLong），
     `toIntVal`/`toLongVal`/`intListOfNumbers`/`asString` 沿用 DefaultClusterReadPort（Number 优先）。
2. `KafkaController` 所有上述解码点改调 codec，HTTP 方法签名、注解、路径与返回结构不变；
   `KafkaClusterManager` 与 `ClusterOpsModule` 新增 typed 重载，原 `Map<String,Object>`
   facade 重载保留并委托 codec 解码，避免外部调用方兼容破坏。
3. `BatchPlanner` 的 `toStringList`/`toInt`/`normalizeMode` 与 `DefaultClusterReadPort` 的
   私有弱转工具均委托 `OpsRequestCodec`；`ClusterOpsModule` 删除 3 个私有弱转方法与重复校验，
   创建 Topic 单条/批量共用 `decodeCreateTopic`。
4. 新增 `OpsRequestCodecTest` 纯单测，覆盖各 write 请求字段解码、弱转边界、校验规则与非法值。

## 为什么

- 把 Map→typed 的解码与校验收敛到无 IO、无 Spring 的纯 seam，消除创建 Topic 规则与 admin 包
  弱转工具的重复和漂移；解码失败可在进入 Admin 之前以相同异常文案快速失败。
- 保留原 Map 入口与 typed 重载并存，Controller 在边界完成解码，facade 与写网关契约不动。

## 边界

- **不改** HTTP/DB 契约、`AdminCall` / `WriteGateway` 契约、Controller 方法签名、行为语义
  （仅搬不改）；不改 DB schema/entity、GLOSSARY.md、ADR 0001-0031、docs/agents、CLAUDE.md
  与两份 docx；不写真实密码。
- `decodeConsume` 的 `defaultGroupId` 由 Controller 计算后传入，seam 不读时钟；
  `decodeConsumeFromOffset` 对缺失/非法 partition 或 offset 抛 `IllegalArgumentException`，
  避免弱转默认值 0 触发意外消费。
- `TruncateRecordsRequest.mode` 仍为原始 mode（默认 OFFSET）；`KEEP_LAST_N` 继续由
  `OpsPlanner.buildTruncatePlan` 产出，不改返回体。
