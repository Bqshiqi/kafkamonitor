# ADR 0013：拆出 ClusterOpsModule、共享 PartitionSnapshotReader 与纯函数 OpsPlanner

- 状态：已接受
- 日期：2026-12-22

## 上下文

ADR 0011 把 11 个写操作的 Future 等待收口到 `WriteGateway`，但业务编排、外部状态读取与预览计算仍留在
`KafkaClusterManager`（KCM），单类 1300+ 行；同时 KCM 与 `TopicModule` 各自复制了完全一致的
`PartitionSnapshot`（7 字段）与 `describePartitionSnapshots`（3 次 Admin 往返）。预览中的位点收敛、
时间戳回退、副本轮转与行表构建与 Kafka 基础设施无关，却与裸 `.get()` 状态读取混在一起，无法脱离 Admin 单测。

## 决定

1. 新建 `service/admin/PartitionSnapshotReader`（`@Service`）：公开 typed `PartitionSnapshot` record，
   提供 `describe(clusterName, topics)`，3 次 Admin 往返返回已解包快照；KCM/TopicModule 删除各自副本并注入它，
   `getTopicPartitionOffsets` 对外 Map 结构不变。
2. 新建 `service/admin/OpsPlanner`（无状态静态工具类）：承接位点收敛 `Math.max(earliest, Math.min(offset, logEnd))`、
   TIMESTAMP 回退、BALANCE 副本轮转（起点 `partition % brokerIds.size()`）、MANUAL 校验与预览行表构建；
   仅用 Java 标准库，输入 typed 快照与 request，输出 typed 计划结果，不依赖 Admin/DB/时钟。
3. 新建 `service/admin/ClusterOpsModule`（`@Service`）：单 module 按 topic / consumer-group / partition
   分组承接 11 个写操作，注入 `WriteGateway`、`KafkaAdminService`、`TopicModule`、`ConsumerGroupModule`
   与 `PartitionSnapshotReader`；外部状态读取与降级/校验/日志文案保持原样。
4. KCM 收缩为 facade：11 个写方法 public 签名与 throws 不变、纯委托 `ClusterOpsModule`；删除写专用
   `PartitionSnapshot` / `describePartitionSnapshots` / `reassignRow` / 请求转换 helper，构造器移除
   `WriteGateway`、新增 `ClusterOpsModule`，保留读路径依赖（含 `KafkaAdminService`）。
5. 新增 `OpsPlannerTest`（纯计算断言计划行与边界）与 `PartitionSnapshotReaderTest`；
   `KafkaClusterManagerWriteTest` 保留 3 用例、改接真实 `ClusterOpsModule` + mock gateway。

## 为什么

- 纯规划逻辑与 I/O 分离后，位点收敛、副本均衡与校验分支可用构造快照直接断言，无需 mock `Admin`/`KafkaFuture`。
- 快照读取收口一处，消除 KCM 与 TopicModule 的 7 字段 + 3 次往返重复，且共享完全相同的等待语义。
- facade 签名不变，controller、`WriteGateway` 与 HTTP 契约零改动，风险集中在可测的 module 与 planner。

## 与 ADR-0011 的边界

- ADR 0011 定义「机械写调用」seam，本 ADR 定义「写业务编排」层：两者互补，不替代。
- **严守无超时边界**：快照读取与写操作的所有 Admin 读取维持裸 `.get()`，仅 `updateTopicsConfig`
  保持既有 15 秒等待；不引入统一超时，不改变 `AdminCall` 读 seam。
- **不改降级/异常**：位点读取失败的 `IllegalArgumentException`、Leader 选举的 `IllegalStateException`、
  重分配中读取进行中任务的 debug 吞异常均原样保留；原快照 helper 无 catch、异常向上传播，reader 保持一致。

## 有意重复权衡

- 外部状态读取（committed / listOffsets / 活跃成员 / broker 列表 / 进行中重分配）留在 `ClusterOpsModule`，
  与 `TopicModule`、`ConsumerGroupModule` 的部分读调用存在少量重复；换来 module 职责内聚、避免写模块
  再依赖额外读端口或反向依赖 facade（与 ADR 0002 / 0012 同权衡）。
- `ClusterOpsModule` 复用 `KafkaClusterManager.listPartitionReassignments` 的只读契约描述但不依赖 facade，
  保持 module → 读 module 的单向依赖。
