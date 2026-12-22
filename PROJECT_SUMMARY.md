# Kafka Monitor 项目总结

## 项目概述

Kafka Monitor 是一个功能完整的 Kafka 集群监控和管理系统，基于 Spring Boot 4.0.6 + Java 17。提供直观的 Web 界面，支持多集群管理、消息操作和实时性能监控。

## 已完成功能清单

### 集群总览（侧边栏首项，二级页签）
- **总览**页签：集群标签（Broker 地址 / 协议 / 集群 ID / 控制器 / 分区 / 副本 / ISR / Rack / 消费者组 / 生产速率 / 消费速率 / Connect）+ 健康统计（Broker 在线 / Topic 数 / 总积压 / 副本不足分区 / 离线分区 / 活跃告警）+ 集群状态指示
- **节点**页签：集群节点列表——节点总数 / 在线节点 / 离线节点 统计卡片 + 明细表（Broker ID / Host / Port / Rack / 状态，离线半透明）
- 页签按需懒加载、支持 `?tab=` 深链与本地记忆；「自动刷新(30s)」「刷新」只作用于当前页签
- 节点信息持久化到 MySQL（broker_node 表）

### Topic 管理
- 表格展示：Topic 名称 / 分区数 / 副本数 + 操作（详情 · 分区运维 · 删除）
- 查看/创建/删除 Topic，查看分区详情（Leader / Replicas / ISR / Offset）与配置信息
- **配置编辑**（incrementalAlterConfigs，`PUT /api/kafka/{name}/topics/configs`，需 `topic:alter`）
  - 单 Topic：`GET /api/kafka/{name}/topics/{t}/configs` 返回配置项 + 来源 + 是否默认/只读/敏感；弹窗只提交改动项，清空值即恢复 Broker 默认（DELETE）
  - 批量：多选 Topic 应用同一组配置（未填写的项不修改）
  - 写操作审计 `TOPIC_CONFIG_UPDATE`
- **分区运维**（`/api/kafka/{name}/topics/{t}/delete-records`、`/api/kafka/{name}/partitions/*`）
  - 扩容分区（仅支持增加）、批量创建
  - **按位点截断消息**：保留最近 N 条 / 按时间点 / 逐分区指定位点，先预览（逐分区给出将删除条数）后执行
  - **副本重分配**：自动均衡（按 Broker 轮转、保持原副本数）或手动指定；可查看进行中任务进度
  - **Leader 选举**：优选（不丢数据，可作用于全集群）或强制（必须指定分区，可能丢数据）
- **批量运维**（表格复选框 + 浮动操作栏）
  - 批量删除：`POST /api/kafka/{name}/topics/batch-delete`，逐个执行并返回明细（内部 Topic 拒绝），需 `topic:delete`
  - 批量扩分区：`POST /api/kafka/{name}/topics/partitions/batch`，支持「每个增加 N 个」与「统一扩到 N 个（已达标的跳过）」，返回逐项 `原分区数 → 目标分区数`，需 `topic:alter`
- 导出 Topic 列表为 CSV / JSON
- Topic 信息持久化到 MySQL（topic_record 表），Kafka 离线时回退到缓存
- ℹ️ 相关能力保留但当前无页面入口：`GET /api/kafka/{name}/topics/overview`（Topic + 订阅 + 积压聚合）、`GET /api/kafka/{name}/topology`（Topic ↔ 消费者组拓扑）与前端拓扑渲染函数，后续可按需重新挂载

### 消费者组管理
- **性能**：`listConsumerGroups` 超时 2s 快速失败 + 成功结果缓存 10s + 失败熔断 60s；无消费者组或 Broker 不可达时页面立即返回空列表，不再每次等待 5s（删除组 / 重置位点后自动失效缓存）
- 消费者组列表（状态 / 成员数 / 协议）
- **行内展开详情**：成员列表 + Offsets 合并表格，点击「详情」折叠/展开
- 消费者组统计（Lag 积压量）
- **重置消费位点**（`/api/kafka/{name}/consumer-groups/{g}/offsets/reset`）：earliest / latest / 指定 offset / 按时间点，可限定 Topic 范围；先预览（当前位点 / 目标位点 / 重置前后 Lag）再执行；要求组内无活跃成员
- **删除消费者组**（`DELETE /api/kafka/{name}/consumer-groups/{g}`）：仅允许删除无活跃成员的组

### 生产者监控
- 按 Topic 统计消息总量与生产速率（条/分钟，基于 log end offset 差值，每 60 秒采集）
- 统计卡片：Topic 数量 / 活跃 Topic / 总生产速率 / 消息总量
- 图表：生产速率排行 Top 10（横向柱状图）、生产速率趋势 Top 12（折线图，统一时间轴）
- 明细表格：分区数、消息总量、最新速率、平均速率、窗口内新增、最后活跃时间、生产中/空闲状态
- 活跃生产者详情（`adminClient.describeProducers`）：producerId、epoch、lastSequence、最后写入时间、Coordinator Epoch、事务起始位点（仅幂等/事务生产者会上报）
- 支持时间范围切换（1/6/24 小时）、Topic 搜索、自动刷新（20 秒）

### 性能监控
- **统计卡片（6个）**：消息写入/读取速率 (条/分钟，基于位点差值)、请求速率 (req/s)、平均延迟 (ms)、最大延迟 P100 (ms)、IO 等待率 (%)
- **趋势图表（3个，共用统一时间轴）**：读写速率对比（生产 vs 消费）、请求延迟（平均+最大）、连接与IO效率（双 Y 轴：百分比 / 连接数）
- **时序图表（1个）**：消费者组 Lag 积压趋势（Top 10 阈值告警）
- **时间范围切换**：近 1/6/12/24 小时；**自动刷新**：20 秒（可关闭）
- 数据来源：消息读写速率来自 `produce_rate_total` / `consume_rate_total`（位点差值，每分钟采集）；其余卡片来自监控端 AdminClient 内置 metrics；趋势图读取 metrics_snapshot 表（保留 24 小时）

### 告警与诊断
- **集群选择门户**：登录后首屏（`/page/clusters`，无侧边栏），卡片列出全部集群（含停用）并选择「进入监控」，支持新建/编辑/启停/删除集群；进入后侧边栏「当前集群」显示选择结果，可「切换集群」返回门户
- **集群配置**：仅门户工具栏「集群配置」入口（需 `cluster:manage`），可添加/编辑/启停/删除集群；进入监控后不再显示该入口，需先「切换集群」返回门户
- **集群总览**：侧边栏首项、进入集群后的默认落地页，页签 `总览 / 节点`（原「集群节点」页已并入「节点」页签；「拓扑图」页已下线）
- **告警与通知**：告警规则引擎（定时评估 8 类指标，含阈值 + 持续时长 + 严重级别），命中生成事件并以站内通知 + Webhook（钉钉/企微/Slack）+ 邮件多渠道推送；**规则与事件均按当前集群维度展示**（集群专属 + 适用于全部集群的规则），通知渠道为全局配置；Flyway 迁移 `V10~V12` 新增 `alert_rule` / `alert_notification_config` / `alert_event` 表
  - **静默 / 维护窗口**：`alert_rule` 增加 `silence_until` / `silence_reason`（Flyway `V23`）；静默期内引擎跳过该规则（不评估、不产生事件、不发通知，已 FIRING 事件保持原状），到期自动恢复或手动取消；接口 `POST/DELETE /api/alerts/rules/{id}/silence`，需 `alert:manage`，记审计 `ALERT_RULE_SILENCE` / `ALERT_RULE_UNSILENCE`
  - **消费量骤降指标**：`CONSUMPTION_DROP`（阈值=降幅百分比），复用消费统计的骤降检测（最近完整小时 vs 前 6 小时均值，最小基线 100 条/时），事件带 Topic / 消费组
  - **聚合与抑制**（Flyway `V24`）：事件按 `规则|集群|Topic|消费组` 聚合去重、累计 `occurrence_count`，通知 30 分钟冷却合并；规则 `suppress_related=true` 触发期间，同集群其它规则事件只记录、不外发（`suppressed=true`）
  - **预置规则**（Flyway `V25`）：离线分区 / Broker 离线（严重级并开启抑制）、副本不足、积压过高、消费量骤降、请求延迟、长时间重平衡共 7 条，仅在不存在同名规则时插入
- **Broker/分区级健康**：`getClusterHealth` 经 AdminClient `describeTopics` 实时计算总分区、副本不足分区、离线分区、ISR 比例、控制器、Leader 分布，并每 5 分钟落库时序
- **消费者组重平衡监控**：`/{cluster}/consumer-groups/rebalance` 概览（状态/成员数/分配分区数/总积压），支持查看单个组重平衡趋势与成员/分区分配明细

### 安全与审计 ✨
- **RBAC 角色权限**：用户可分配多个角色，权限取并集；内置 `ADMIN`（全部）/`OPERATOR`（监控 + 运维）/`VIEWER`（只读），支持自定义角色与细粒度权限点（**22 个**：集群 1 / Topic 3 / 消费者组 1 / 分区 1 / 消息 2 / Connect 1 / ACL 2 / 告警 2 / 巡检 4 / 统计 2 / 系统 3）；服务端 `@RequirePermission` 强制鉴权，未声明的 `/api` 写请求默认拒绝
- **登录安全**：连续 5 次失败锁定 15 分钟（DB 持久化）、记录最近登录时间/IP、修改密码、管理员重置后强制改密
- **操作审计**：`@Audit` + AOP 记录关键写操作与登录事件（用户 / 集群 / 资源 / 结果 / IP / 参数摘要脱敏），支持条件查询与 CSV 导出，默认保留 180 天
- **系统管理页面**（入口只在集群门户工具栏，按权限显隐）：集群配置 `/page/cluster-config`（`cluster:manage`，跳转独立页）；用户管理 `/page/users`（`user:manage`）、角色权限 `/page/roles`（`role:manage`）、审计日志 `/page/audit`（`audit:view`）在门户内以 iframe 内嵌视图打开（`?embed=1`），不跳转、不渲染侧边栏，直达 URL 会重定向回门户；监控侧边栏不再包含系统管理分组
  - **集群配置接口收口**：`GET /api/clusters`、`GET /api/clusters/name/{name}` 需 `cluster:manage`（含连接凭据）；`GET /api/clusters/enabled` 登录可读但返回前清空 SASL JAAS / SSL 证书与密码，供普通用户做集群选择
- Flyway 迁移 `V14`（`sys_role` / `sys_permission` / `sys_role_permission` / `sys_user_role` + 用户安全字段）、`V15`（`audit_log`）

### 消息浏览
- Topic 下拉框选择（从 MySQL 读取）
- 可配置消费数量和超时时间
- 表格展示：Partition / Offset / Key / Value / Timestamp / Headers

### 消息生产
- Topic 下拉框 + Key + Value 表单
- 压缩类型（无/GZIP/Snappy/LZ4）+ 确认模式（all/leader/none）
- **单条发送**：成功后清空内容并显示 Partition/Offset
- **批量发送 100 条**：汇总显示成功/失败数量

### 监控图表
- 节点状态分布饼图、Topic 分区排行柱状图、消费者组 Lag 柱状图（颜色分级）
- **实时推送**：基于 WebSocket（STOMP over SockJS），打开「实时推送」开关后每 30 秒自动刷新统计卡片与图表（仅在有会话订阅该集群时推送）；页面卸载自动断开
- **历史趋势回看**：时间范围切换 `1h / 6h / 24h`，时序折线图从 `metrics_snapshot` 表读取历史数据

### 数据导出
- 消费者组列表、Topic 列表、消息内容支持一键导出 CSV / JSON（后端 `ExportController`）
- WebSocket 客户端库（sockjs、stomp）本地引入（`static/js/`），不依赖外网 CDN

### 集群配置管理
- Web UI 添加/编辑/启用/禁用/删除集群
- 支持 PLAINTEXT / SSL / SASL_PLAINTEXT / SASL_SSL
- 可配置 Kafka Connect REST 地址（connect_url）
- JAAS 规范化：服务端自动剥离误粘贴的 `sasl.jaas.config=` 前缀，空值不覆盖已有凭据；编辑弹窗实时拉取全量配置，`clearSaslJaasConfig` 显式清空
- 凭据脱敏：`/api/clusters/enabled` 返回 `copyWithoutCredentials` 非托管副本（不含 SASL/SSL 凭据），进入监控不会清空数据库凭据

### Connect 监控
- 一个 Kafka 集群可关联多个 Connect 实例（connect_cluster 表）
- Connect 实例管理：添加/编辑/删除实例，顶部下拉切换
- 查看 Connector 列表（名称/类型/状态/Task 数/Worker）
- 统计卡片：总数 / 运行中 / 失败 / 暂停
- 行内展开详情：Task 列表 + 错误 trace + 完整配置
- 创建 / 删除 / 暂停 / 恢复 / 重启 Connector 与 Task

### ACL 管理 ✨
- 基于 AdminClient `describeAcls` / `createAcls` / `deleteAcls`，管理 Broker 侧访问控制列表
- 查询条件：Principal / Host / 资源类型（TOPIC、GROUP、CLUSTER、TRANSACTIONAL_ID、DELEGATION_TOKEN）/ 资源名 / 操作 / 权限类型，留空即「全部」
- 新增：资源匹配模式支持 LITERAL / PREFIXED，权限类型 ALLOW / DENY；CLUSTER 资源名固定 `kafka-cluster`
- 删除：按行内完整条件精确删除（二次确认）；接口 `GET/POST/DELETE /api/kafka/{cluster}/acls`
- 权限：`acl:view` / `acl:manage`（ADMIN、OPERATOR 全量，VIEWER 仅查看）；写操作记入审计日志（`ACL_CREATE` / `ACL_DELETE`）
- 页面：`/page/acl`（侧边栏「资源与运维 → ACL 管理」）
- ℹ️ 需 Broker 配置 `authorizer.class.name` 才会生效；DENY 优先于 ALLOW

### 巡检报告
- 一键巡检 / 定时巡检（默认关闭），生成带评分、结论、建议的「体检报告」
- 4 维度 29 项巡检（集群 / Broker / Topic / 消费者组），加权评分 + 严重项封顶；单项失败标记「采集失败」不阻断整体
- 报告详情：评分环形图 + 维度得分卡片 + 风险项与建议列表 + 指标明细表
- 报告落库保留 30 天，历史列表 + 按天汇总，导出 PDF（OpenPDF 含中文）
- 巡检项阈值 / 开关页面可配；定时 cron 页面直接编辑（含格式校验）
- 权限：`inspection:view` / `:run` / `:export` / `:config`

### 消费 / 生产量统计
- 按小时 / 天统计「集群 × Topic × 消费者组」消费量 与「集群 × Topic」生产量（基于位点增量推算）
- 统计范围白名单（按集群配置 Topic，默认不统计），支持「全部 Topic」快捷模式；页面弹窗配置
- 消费量页签（行=组 / 列=时间点 汇总表 + 趋势图）、生产量页签（单 Topic 趋势 + 活跃生产者数量）
- **生产/消费对比**（`GET /api/consumption/compare`）：同批时间桶双线图 + 差值明细
- **分区拆解**（`GET /api/consumption/partitions`）：实时起止位点 / 存量消息 / Leader / ISR，指定组时附已提交位点与积压
- **消费量骤降**（`GET /api/consumption/drops`）：最近完整小时 vs 前 N 小时均值，阈值（默认 50%）+ 最小基线（默认 100 条/时），支持跨 Topic 扫描
- 独立 5 分钟采集任务累加落库（仅小时表，天由小时 SUM），保留 7 天自动清理
- 权限：`consumption:view` / `:config`

### 用户认证
- 登录/注销（BCrypt 加密），Session JDBC 存储

### 界面交互
- **侧边栏 4 组 15 项**：概览与监控 / 资源与运维 / 消费与消息 / 告警与巡检（系统管理只在门户提供）
- **侧边栏可折叠**：折叠后仅显示图标，鼠标悬停显示名称
- **侧边栏固定且滚动位置跨页面保持**：固定于视口左侧，内容整栏滚动（品牌区与底部「当前集群 / 用户信息」一起滚），滚动位置存 `sessionStorage`，点击菜单跳转后原样还原
- **多集群切换**：侧边栏「当前集群 + 切换集群」返回集群门户重新选择
- **多页面架构**：Thymeleaf 布局 + 片段，20 个独立页面

## 技术架构

| 层级 | 技术 |
|------|------|
| 后端 | Spring Boot 4.0.6 + Java 17（新增 `common/` 统一响应与异常映射、`metrics/` 指标收口、`event/` 集群变更事件、`service/admin/` AdminCall 与读 module） |
| ORM | Spring Data JPA |
| 数据库 | MySQL 8 + Flyway 迁移 |
| Session | Spring Session JDBC |
| Kafka | Apache Kafka Clients (AdminClient / Consumer / Producer) |
| 前端 | Bootstrap 5.3 + Chart.js 4.4 + Vanilla JS |
| 模板 | Thymeleaf（布局 + 片段模式） |

## 页面架构

```
fragments/layout.html (公共 CSS + 侧边栏 + Modal + Toast)
    ├── fragments/sidebar.html (Thymeleaf 片段, activePage 高亮)
    └── pages/*.html (20 个页面, th:replace 注入内容)
```

## API 设计

所有 API 返回统一格式：`{ success: boolean, data: ..., error: "..." }`

主要端点：
- `/api/clusters` — 集群 CRUD + 启停（含 `/enabled`、`/name/{name}`）
- `/api/kafka/{name}/brokers` — 节点列表 + 配置更新
- `/api/kafka/{name}/topics` — Topic 管理（含批量创建、增加分区）
- `/api/kafka/{name}/topics/{t}/configs`、`PUT /api/kafka/{name}/topics/configs` — Topic 配置明细与批量修改（incrementalAlterConfigs）
- `/api/kafka/{name}/consumer-groups` — 消费者组 + 统计
- `/api/kafka/{name}/consume` / `consume/from-offset` — 消息消费
- `/api/kafka/{name}/produce` / `produce/batch` — 消息生产
- `/api/kafka/{name}/monitor/overview` — 监控概览
- `/api/kafka/{name}/monitor/performance` — 实时性能指标
- `/api/kafka/{name}/monitor/timeseries` — 时序指标查询
- `/api/kafka/{name}/topology` — Topic/消费者组拓扑数据（分区、总/已消费/未消费偏移量）
- `/api/kafka/{name}/topics/overview` — Topic 管理页聚合数据（列表 + 订阅组数 + 总积压 + 订阅明细 + 分区明细）
- `/api/kafka/{name}/producers` — 生产者监控概览（各 Topic 消息总量与生产速率）
- `/api/kafka/{name}/producers/{t}` — 指定 Topic 的活跃生产者（幂等/事务）
- `/api/kafka/{name}/export?type=consumer-groups|topics|messages&format=csv|json` — 数据导出
- `STOMP /ws-monitor` + 订阅 `/topic/monitor/{clusterName}` — 监控数据实时推送（每 30s，按订阅裁剪）
- `/api/connect/{connectName}/connectors` — Kafka Connect 连接器管理（CRUD + pause/resume/restart）
- `/api/kafka/{clusterName}/connect-clusters` — Connect 实例管理（一个集群多个实例）
- `/api/auth/login` / `user` / `logout` — 认证
- `/api/inspection/run` / `reports` / `reports/{id}` / `reports/{id}/export` / `config` / `schedule` — 巡检报告（手动/历史/PDF/配置/定时）
- `/api/consumption/stat` / `config` / `topics` — 消费/生产量统计（查询/范围配置/候选Topic）

> 全部接口返回统一格式 `{ success, data, error }`；写接口由 `@RequirePermission` 强制鉴权。
>
> 异常契约：`common.GlobalExceptionHandler` 将业务异常（入参非法 / 运行时异常）统一映射为 HTTP 200 + `success:false`（`error` 取最底层 cause 的消息）；仅 `ResponseStatusException` 保留其状态码（400/404/500 等）。拦截器预写的 401/403 不受影响，`with()` 平铺的历史顶层键保持前端零改动。

## 数据库表

| 表名 | 说明 |
|------|------|
| `kafka_cluster` | 集群配置 |
| `sys_user` | 系统用户 |
| `spring_session` | HTTP Session |
| `broker_node` | 节点缓存 |
| `topic_record` | Topic 缓存 |
| `metrics_snapshot` | 指标快照（时序数据） |
| `inspection_report` / `inspection_item` | 巡检报告与项明细（V16） |
| `inspection_item_config` / `inspection_setting` | 巡检项配置与设置（V17） |
| `consumer_stat_topic` | 消费/生产统计范围白名单（V19） |
| `consumer_offset_baseline` / `consumer_hourly_stat` | 消费位点基线 / 消费量小时统计（V19） |
| `topic_offset_baseline` / `produce_hourly_stat` | 生产位点基线 / 生产量小时统计（V19） |

> Flyway 已生效（`flyway-core` + `flyway-mysql` 依赖、`spring.flyway.enabled=true`），启动自动执行 `db/migration` 下未应用的脚本（当前至 `V27`）；`database_init.sql` 为等价的手动初始化脚本，需与迁移脚本同步维护。

## 近期变更

- **架构重构与认证修复（ADR-0001~0007）**：
  - ADR-0001：`ClusterConnectionConfig`（`config/` 包）统一「DB 优先 + 配置兜底」解析并按 admin/consumer/producer 派生 Properties；`KafkaAdminService` 返回并缓存 Kafka 自带 `Admin` 接口，事件驱动失效；`ClusterConfigChangedEvent` 覆盖集群 create/update/delete/toggle 全写路径，`KafkaClusterManager` 监听清 `clusterIdCache` / `clusterIdMissUntil`
  - ADR-0002：`AdminCall` 窄 seam（`service/admin/`，统一超时/中断恢复/异常包装/debug 日志）+ `ConsumerGroupModule` / `TelemetryModule` / `TopicModule` 三个读 module；`KafkaClusterManager` 保留 public 签名作 facade，写操作不纳入超时统一；消费者组三轮读取合并、lag 统一 `Math.max(0,...)`
  - ADR-0003：`MetricsCatalog` + `MetricsSnapshotStore`（`metrics/` 包）收口指标名称与读写，reader 不再写裸字符串、删除各 reader 手写 helper，`end_offset` 孤儿读取改读 `topic_msg_rate`
  - ADR-0004/0007：`common.ApiResult`（静态工厂 + `with()` 平铺历史顶层键 + `@JsonInclude(NON_NULL)`）与 `common.GlobalExceptionHandler`（`@RestControllerAdvice`）；业务异常统一 HTTP 200 + `success:false`，仅 `ResponseStatusException` 保留状态码，删除 controller 顶层就地 catch
  - ADR-0005：前端共享层 `static/js/shared/`（`cluster-context.js` / `http-request.js` / `compat.js`，原生 ES module，不引入打包器）；`layout.html` 新增 module script，`broker-health.html` 首个迁为 module，`app.js` 不动；`src/test/javascript/` 用 `node --test`
  - ADR-0006：`service/admin/TopologyAssembler` 纯函数聚合，`toTopology` / `toTopicsOverview` 共享一份 byTopic 聚合，facade 的 `getTopology` 变纯委托
  - 认证与缺陷修复：统计范围配置改 upsert（修复 `consumer_stat_topic` 唯一键冲突）；JAAS 规范化（剥离误粘贴 `sasl.jaas.config=` 前缀、空值不覆盖）、编辑弹窗实时拉取全量配置；集群不可达时 Broker 全离线、仅切态打一次 warn，AdminClient 退避参数放大；SASL/SCRAM 在 AdminClient / Consumer / Producer 全链路生效；`/api/clusters/enabled` 改返回非托管脱敏副本 `copyWithoutCredentials`（修复进入监控后数据库凭据被清空）；`topic_record` 与 `consumer_stat_topic` 按实时列表同步清理（删除 topic 后立即清理），`clearSaslJaasConfig` 显式清空
- **巡检项 23 → 29 项**：新增连接数 / 重分配中分区 / unclean 选举 / 近 6h 重平衡 / IO 等待 / 连接创建速率 6 项；`CLUSTER_DISK_USAGE` 改为 `describeLogDirs` 读取真实磁盘使用率（V26 写入默认值）
- **性能优化**：Topic 位点采集合并为单次 `listOffsets`；巡检配置检查改为批量 `describeConfigs`（百级 Topic 由多次 RPC 降为 1 次）；监控 WebSocket 推送单例 `ObjectMapper` + 按订阅裁剪 + 周期 15s→30s；告警事件列表分页；巡检报告与明细同事务落库；定时巡检游标推进到当前时刻 + 单飞保护；清理 `offsetCache` 失效基线
- **缺陷修复**：指标快照清理此前因缺 `@Modifying` 静默失败（已改批量删除 + 日志）；告警事件清理接口补 `@Modifying`（修 500）；告警列表改为分页；集群总览「集群 ID」卡重启后最长 5 分钟不显示（前端空值隐藏导致栅格重排），已改为懒加载 + 占位
- **迁移脚本**：`V26`（巡检项种子）、`V27`（查询索引 `alert_event(status,last_fired_at)` / `metrics_snapshot(recorded_at)`）

## 核心设计亮点

1. **多集群 AdminClient 缓存** — ConcurrentHashMap 缓存，避免重复创建连接
2. **多页面布局** — Thymeleaf 参数化片段，侧边栏自动高亮当前页
3. **行内展开详情** — 消费者组详情折叠/展开，首次加载后缓存，避免重复请求
4. **性能指标实时采集** — 30 秒定时 + AdminClient built-in metrics，无需 JMX
5. **消息速率统计（offset 差值法）** — 每分钟采集各 Topic 的 log end offset 与各消费者组 committed offset，通过两次采样的 offset 增量计算生产/消费速率（条/分钟），存入 `metrics_snapshot` 表，无需真实消费消息
6. **优雅的错误处理** — API 统一响应格式，前端防御性 DOM 操作
7. **Admin 端口 + 事件驱动缓存失效** — `KafkaAdminService` 缓存 Kafka 自带 `Admin` 接口（替代具体类，可用 mock 注入）；`ClusterConfigChangedEvent` 覆盖所有写路径，监听方（含改名旧名）统一失效 Admin 与集群 ID 缓存，控制器不再手动关闭客户端
8. **AdminCall 窄 seam + 三个读 module** — 超时/中断恢复/异常包装/debug 日志只写一遍，业务降级（DB 回退 / 空列表 / `success:false` / 直抛）留在调用点；`ConsumerGroupModule` / `TelemetryModule` / `TopicModule` 按 owner 持有缓存，`KafkaClusterManager` 保留 public 签名作 facade
9. **指标收口** — `MetricsCatalog` 作为 metricType 与键构造的唯一权威，`MetricsSnapshotStore` 集中 latest/range/windowMax 聚合，读写不再散落裸字符串
10. **统一响应与异常映射** — `common.ApiResult` 静态工厂 + `with()` 平铺历史顶层键（前端零改动）；`GlobalExceptionHandler` 统一业务异常 200 + `success:false`，仅 `ResponseStatusException` 保留状态
11. **前端共享层与渐进迁移** — `static/js/shared/` 原生 ES module（cluster-context / http-request / compat），`compat.js` 只挂 `window.kafkamonitor` 不覆盖全局；`broker-health.html` 首个迁移，其余页面渐进迁移，`app.js` 不动；Node `node --test` 测试
12. **拓扑聚合纯函数** — `TopologyAssembler` 不取数、不注入 Admin/Repository，`toTopology` / `toTopicsOverview` 共享一份 byTopic 聚合，可直接用假数据单测

## 部署

```bash
mvn clean package -DskipTests
java -jar target/kafkamonitor-0.0.1-SNAPSHOT.jar
```

首次使用需在「集群配置」页面添加并启用集群。

## 许可证

MIT License
