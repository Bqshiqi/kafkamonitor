# ADR 0046：Broker 探测状态合并与落库规则下沉（BrokerStateProjector）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`KafkaClusterManager.getBrokers`（原 123-253 行）在一次 `describeCluster` 之外混杂了探测结果降级、
DB∪在线节点合并、status/host/port/rack 回退、controller 标记与 `BrokerNode` 实体更新策略，
状态字面量 `"online"` / `"offline"` 也散落在判定与实体更新两处，口径易漂移且难以脱离 Admin 单测。

## 决定

1. 新增纯 Java `service/admin/BrokerStateProjector`（静态工具类，无 Spring / Repository 调用，
   时钟 `LocalDateTime now` 由调用方传入）：
   - `BrokerStatus` 枚举收口 `ONLINE("online")` / `OFFLINE("offline")` 字面量；
   - typed `ProbeNode(id, host, port, rack)`、`ProbeResult(ok, controllerId, nodes)` 与 `Projection(brokers, nodesToSave)`；
   - `project(clusterName, probe, dbNodes, now)` 收口探测失败降级、DB 已知节点 ∪ 在线节点合并
     （DB 顺序在前、在线新增在后）、status/host/port/rack 回退、controller 标记与实体更新策略。
2. `KafkaClusterManager.getBrokers` 仅保留带超时的 `describeCluster` 探测、不可达日志状态机、
   DB 读取与 `persistBrokerNodes`；删除私有 `buildNodeToSave`，其余逻辑改调 `BrokerStateProjector.project`。
   `getClusterId` 冷却状态机按约定保持不变。
3. 新增纯单测 `BrokerStateProjectorTest`：探测失败降级、DB∪在线合并、节点恢复、离线保留 host、
   controller 标记、新建/已有实体更新策略（固定时钟）。

## 为什么

探测适配与纯状态投影分离后，状态合并与落库规则可在无 Admin / DB 环境下直接验证；
状态字面量只在一处定义，输出 DTO 与数据库字符串契约不变。

## 边界

- **不改** HTTP/DB 契约、Controller 签名、DB schema/entity、status/host/port/rack 回退与落库策略
  （仅搬不改）；探测失败时仍允许携带 try 内已解析的部分节点用于 host/port/rack 回退，与原实现一致。
- 纯 Java 约束下唯一类型依赖为 `BrokerNode` 实体（任务要求产出待存 `BrokerNode`），
  仅在内存中构造/更新字段，不触发 JPA 持久化；无 Spring / Repository 调用。
- **不改** GLOSSARY.md、ADR 0001-0045、前八轮 48 个候选、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
