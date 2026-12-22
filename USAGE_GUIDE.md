# Kafka Monitor 使用指南

## 快速开始

### 前提条件
- Java 17+ / Maven 3.6+ / MySQL 8.0+ / Kafka 集群

### 启动步骤

1. 创建数据库：`CREATE DATABASE kafka_monitor DEFAULT CHARSET utf8mb4;`
2. 编辑 `application.properties` 配置 MySQL 连接
3. 启动：`mvn spring-boot:run`
4. 访问 http://localhost:8080 并登录
5. **登录后进入「集群选择」门户页**（`/page/clusters`）：选择一个已启用的集群点击「进入监控」；若是首次使用，直接在本页点「新建集群」
6. 进入后侧边栏「当前集群」显示所选集群；点击「切换集群」可返回门户重新选择

> 设计约定：**进入某个集群后，系统只展示该集群的监控数据**（节点 / Topic / 消费者组 / 告警等），不再显示其他集群。

---

## 页面导航

### 1. 集群选择门户（登录后首屏）

`/page/clusters`，**不显示侧边栏**。卡片列出全部集群（含已停用）：

- 已启用集群：点击「进入监控」进入该集群
- 已停用集群：置灰，需先在「集群配置」中启用
- 右上角提供「刷新」「集群配置 / 用户管理 / 角色权限 / 审计日志」「新建集群」「退出登录」
- 系统管理四项**平铺**在门户工具栏，按 `cluster:manage` / `user:manage` / `role:manage` / `audit:view` 分别显隐，四项均无权限时整组隐藏
- 每张卡片还支持直接的「编辑 / 启用停用 / 删除」
- **用户管理 / 角色权限 / 审计日志在门户内直接打开**（内嵌视图，不跳转独立页面、不出现侧边栏），点击「返回集群列表」回到集群卡片；刷新或直链 `?view=users|roles|audit` 会恢复到对应视图
- **集群配置**仍在门户跳转到独立管理页（该页同样不显示侧边栏，可「返回集群选择」）；进入监控后如需管理集群，先「切换集群」返回门户

### 2. 监控侧边栏（进入集群后）

选定集群进入后，侧边栏分为 **4 个分组，共 15 项**，**所有页面仅展示当前集群的数据**。「集群总览」为侧边栏第一项，进入集群后的默认落地页。系统管理（集群配置 / 用户 / 角色 / 审计）**不在监控侧边栏显示**，统一从集群门户进入：

| 分组 | 页面 | 路径 |
|------|------|------|
| 概览与监控 | 集群总览（总览 / 节点 两个页签） | `/page/overview` |
| 概览与监控 | 监控图表 | `/page/monitor` |
| 概览与监控 | 性能监控 | `/page/performance` |
| 概览与监控 | 消费量统计（需 `consumption:view`） | `/page/consumption-stat` |
| 资源与运维 | Topic管理 | `/page/topics` |
| 资源与运维 | Broker健康 | `/page/broker-health` |
| 资源与运维 | 重平衡监控 | `/page/rebalance` |
| 资源与运维 | Connect监控 | `/page/connect` |
| 资源与运维 | ACL 管理（需 `acl:view`） | `/page/acl` |
| 消费与消息 | 消费者组 | `/page/consumers` |
| 消费与消息 | 生产者监控 | `/page/producers` |
| 消费与消息 | 消息浏览 | `/page/messages` |
| 消费与消息 | 消息生产 | `/page/producer` |
| 告警与巡检 | 告警中心 | `/page/alerts` |
| 告警与巡检 | 巡检报告（需 `inspection:view`） | `/page/inspection-report` |

**侧边栏折叠**：点击标题右侧的 `«` 按钮可折叠侧边栏为图标模式，鼠标悬停图标显示功能名称。

**侧边栏滚动**：侧边栏固定于视口左侧，菜单与底部「当前集群 / 用户信息」随内容整栏滚动；点击任意菜单项跳转后，侧边栏会保持原来的滚动位置，不会跳回顶部。

---

## 功能说明

### 1. Topic管理

查看/创建/删除 Topic，并可编辑 Topic 配置。

- 列表显示：Topic 名称、分区数、副本数
- 点击「详情」查看分区信息（Leader / Replicas / ISR / Offset）
- 点击「创建Topic」打开模态框，填写名称、分区数、副本数
- **分区运维**：点击行内「分区运维」按钮打开弹窗，包含 4 类操作
  - **扩容分区**：填写新分区数即可扩容
    - Kafka **仅支持增加**分区，不支持减少（减少会报错并给出当前分区数提示）
    - 内部 Topic（如 `__consumer_offsets`）不提供该操作
    - 扩容后**含 Key 的消息分区归属会发生变化**，操作前会二次确认
  - **截断消息**（`deleteRecords`，推进起始位点 / low watermark）：支持三种方式 —— **保留最近 N 条** / **按时间点**（截断该时间之前的消息）/ **逐分区指定位点**；**先预览后执行**，预览表逐分区给出 `Earliest / LogEnd / 目标位点 / 将删除条数`；⚠️ 不可恢复，会同步作用于该分区的所有副本
  - **副本重分配**（`alterPartitionReassignments`）：**自动均衡**（按 Broker 轮转生成目标副本列表、保持原副本数，范围可选「当前 Topic」或「集群内全部 Topic」）或**手动指定**（逐行编辑 `分区号: 副本1,副本2`，已按当前副本预填）；弹窗内可查看**进行中的重分配任务**；异步任务，已在重分配中的分区会自动跳过
  - **Leader 选举**（`electLeaders`）：**优选选举 PREFERRED**（把 Leader 切回首选副本，范围可选 当前 Topic / 整个集群 / 自定义分区，不丢数据）或**强制选举 UNCLEAN**（必须指定分区，可能丢数据，执行前二次确认）
- **配置编辑**（`incrementalAlterConfigs`，需 `topic:alter`）：
  - 行内「配置」按钮（或详情弹窗里的「编辑配置」）打开弹窗，表格展示配置项 / 当前值 / 新值 / 来源（Topic 动态、Broker 动态、Broker 静态、默认）
  - 常用项置顶：`retention.ms` / `retention.bytes` / `cleanup.policy` / `max.message.bytes` / `min.insync.replicas` / `segment.bytes` / `segment.ms` / `compression.type` / `delete.retention.ms` / `min.compaction.lag.ms`
  - **只提交改动过的项**；把「新值」清空再保存 = 恢复 Broker 默认值（DELETE 操作）；只读 / 敏感配置项置灰不可改
  - 支持「只看已覆盖（非默认）」过滤，找不到的配置项可在底部「自定义配置项」手动添加
  - **批量配置**：页面右上角「批量配置」→ 多选 Topic → 只填需要统一的配置项（留空表示该 Topic 不修改此项），一次应用到所有选中 Topic
  - 写入会记入审计日志（`TOPIC_CONFIG_UPDATE`）
- **批量运维**（表格首列复选框，勾选后表格上方出现操作栏，内部 Topic 不可选）：
  - **批量删除**：一次删除多个 Topic，逐个执行并返回明细；失败项会列出具体原因，不影响其它 Topic
  - **批量扩分区**：支持两种方式 ——「每个 Topic 增加 N 个分区」或「统一扩到 N 个分区」（已达标的 Topic 自动跳过）；Kafka 仅支持增加分区，结果表逐项展示 `原分区数 → 目标分区数`
  - 权限：批量删除需 `topic:delete`，批量扩分区需 `topic:alter`
- **导出**：点击「导出」下拉菜单，可将 Topic 列表导出为 CSV 或 JSON（含分区数、总大小、总消息数）

> Topic 列表持久化到 MySQL `topic_record` 表，Kafka 离线时回退到缓存。

**API 批量创建**：
```bash
curl -X POST http://localhost:8080/api/kafka/default/topics/batch \
  -H "Content-Type: application/json" \
  -d '[{"name":"topic1","partitions":3,"replicationFactor":1}]'
```

### 2. 消费者组

查看消费者组列表和详情。

- 列表显示：Group ID、状态（Stable/Empty/Dead 等）、成员数、协议
- **「统计」按钮**：弹出统计面板，含状态、消息总量、已提交总量、积压总量（> 0 显示红色）、Topic 数量、分区数量、成员数量
- **「详情」按钮（位于操作列最右侧）**：点击「▶ 详情」展开行内详情
  - 状态/协议/成员数元数据卡片
  - **分区消费详情表格** — 合并了成员信息与 Offsets 信息
    - Topic | 分区 | 消费者(Client ID) | Host | Offset | Log End | Lag
  - Lag > 0 红色加粗告警
- **「重置位点」按钮**：把该组已提交的位点重置到指定位置，支持 4 种方式
  - **最早 earliest**（从头消费）/ **最新 latest**（跳到最新）
  - **指定 offset**：统一设置目标位点；超出 `[earliest, logEnd]` 区间会自动收敛，并在预览表中标注
  - **按时间点**：重置为该时间之后第一条消息的位点；若该时间之后该分区没有消息，则回退到最早位点
  - **作用范围（Topic）**：可多选该组的 Topic；不选表示该组的全部已提交分区
  - **先预览、后执行**：预览表逐分区显示 `当前位点 / 目标位点 / LogEnd / 重置前 Lag / 重置后 Lag`
  - ⚠️ 执行前必须**停止该组的所有消费者实例**——Kafka 不允许对仍有活跃成员的组提交位点，后端会明确拦截并提示当前成员数
- **「删除」按钮**：删除消费者组（仅当组内无活跃成员；删除后该组提交的位点信息丢失）
- **导出**：点击「导出」下拉菜单，可将消费者组列表导出为 CSV 或 JSON（含状态、成员数、Topic 数、总积压量、总消息数）

### 3. 集群总览（当前集群）

`/page/overview` 是进入集群后的默认落地页，只展示**当前进入的集群**。

**集群标签（12 张迷你卡片）**：位于「总览」页签内、统计卡片上方，与下方统计卡片**同一视觉语言**（白底圆角 + 左侧彩条 + 浅色图标块 + 灰色标签 + 深色值）。按内容分 **3 组 × 4 个**，固定 **4 列 3 行**对齐、**全部等宽等高**；随总览一起 30 秒刷新（切到「节点」页签时不显示）：

| 分组 | 标签（4 个/组） | 说明 |
|------|------|------|
| 集群标识 | Broker 地址、安全协议、集群 ID、控制器 | 协议含 SASL 机制（如 `SASL_SSL · SCRAM-SHA-256`） |
| 分区与副本 | 分区总数、副本总数、ISR 比例、Rack 数 | ISR < 100% 时图标与左侧彩条转为黄色告警色 |
| 消费与集成 | 消费者组、生产速率、消费速率、Connect 实例 | 速率取最近一次采样值（条/分钟） |

> 长内容（Broker 地址、集群 ID）最多显示 2 行，悬浮任意位置可查看全文；窄屏（< 900px）自动降为 2 列。

再通过顶部二级页签在**两个**子页面间切换（页签会记忆在本地并同步为 `?tab=`，便于刷新与分享）：

| 页签 | 内容 | 数据来源 |
|------|------|----------|
| **总览** | Broker 在线（在线/总数）、Topic 数、总积压、副本不足分区、离线分区、活跃告警 | `GET /api/overview/cluster/{name}` |
| **节点** | 集群节点列表：节点总数 / 在线节点 / 离线节点 统计卡片 + Broker 明细表（ID / Host / Port / Rack / 状态） | `GET /api/kafka/{name}/brokers` |

- 页签右侧显示集群状态指示（● 健康 / 警告 / 严重，来自总览的汇总状态）
- 右上角「自动刷新(30s)」与「刷新」按钮都只刷新**当前页签**
- 页签数据**按需懒加载**：首次切到某个页签才发起请求，避免一次性拉全部
- 原「集群节点」页已并入「节点」页签（`/page/cluster` 重定向到 `/page/overview?tab=nodes`）
- 节点数据自动持久化到 MySQL `broker_node` 表，离线节点在表格中半透明显示

> **拓扑视图已下线**：Topic ↔ 消费者组拓扑不再提供页面入口，旧链接 `/page/topology`、`/page/overview?tab=topology` 均重定向到 `/page/overview`。
> 后端接口 `GET /api/kafka/{name}/topology` 与前端渲染函数仍保留，后续需要时可重新挂载到任意页面。

### 4. 生产者监控

按 Topic 监控消息生产情况（对**任意生产者**都有效，无需开启幂等）。

- **统计卡片**：Topic 数量 / 活跃 Topic（最新速率 > 0）/ 总生产速率（条/分钟）/ 消息总量
- **生产速率排行（Top 10）**：横向柱状图，颜色分级（> 1000 条/分钟 红 / 有生产 绿 / 空闲 灰）
- **生产速率趋势**：折线图，展示活跃度最高的 12 个 Topic 的速率曲线（与其它页面共用统一时间轴）
- **明细表格**：Topic、分区数、消息总量、最新速率、平均速率、窗口内新增、最后活跃时间、状态（生产中 / 空闲）
- **活跃生产者**：点击行内「生产者」按钮查看明细
  - 分区、Producer ID、Epoch、Last Sequence、最后写入时间、Coordinator Epoch、事务起始位点（事务进行中会标红）
  - 一个分区可能存在多个活跃生产者（例如发生过 leader 切换）
  - ⚠️ **仅「幂等 / 事务」生产者会持有 producerId**。Kafka 3.0+ 客户端默认开启幂等（`enable.idempotence=true`）；若生产者显式关闭幂等，则不会出现在该列表中——此时请以「生产速率」判断是否有数据写入
- **时间范围切换**（1/6/24 小时）与**自动刷新**（20 秒，默认开启）；表格支持 Topic 关键字搜索

> **速率统计口径**：由后端每 60 秒采集各 Topic 的 log end offset 差值计算（条/分钟），不依赖生产者上报任何指标。
> **局限说明**：生产者客户端的细粒度指标（record-send-rate、压缩率、发送重试次数等）属于生产者应用自身的 JMX 指标，需在生产者侧开启 JMX 才能采集，本系统不涉及。

### 5. 性能监控 ✨

实时监控 Kafka 集群性能指标。

- **统计卡片**（6 个）：
  - 消息写入速率 (条/分钟) — 所有 Topic 的 log end offset 增量之和
  - 消息读取速率 (条/分钟) — 所有消费者组 committed offset 增量之和
  - 请求速率 (req/s)
  - 平均延迟 (ms)
  - 最大延迟 P100 (ms)
  - IO 等待率 (%)
- **趋势图表**（3 个，均从 `metrics_snapshot` 读取历史数据、共用同一时间轴）：
  - **读写速率对比**（生产 vs 消费，条/分钟）
  - **请求延迟趋势**（平均延迟 / 最大延迟，ms）
  - **连接与 IO 效率**（**双 Y 轴**：左轴为百分比 → IO 使用率、IO 等待率；右轴为连接数、连接创建速率。Kafka 的 `io-ratio`/`io-wait-ratio` 是 0~1 比例值，此处已换算为百分比，避免与连接数混画在同一量纲上）
- **时序图表**（1 个）：
  - 消费者组 Lag 积压趋势（Top 10，阈值颜色告警：>10K 红 / >1K 黄 / 其余绿）
- **时间范围切换**：右上角下拉框可选近 1 / 6 / 12 / 24 小时，控制全部图表的时间窗口
- **自动刷新**：右上角开关（默认开启），每 20 秒自动刷新统计卡片与全部图表；关闭后仅手动「刷新」

> 数据来源：**消息写入/读取速率**基于位点差值统计（分别为 `produce_rate_total`、`consume_rate_total`，每分钟采集一次），与「生产者监控」页口径一致；其余卡片（请求速率、延迟、IO、连接数）取自**监控端 AdminClient 的内置 metrics**，反映监控程序与 broker 之间的请求与连接情况，并非集群全局指标，解读时请注意。4 张趋势图读取 `metrics_snapshot` 表（保留最近 24 小时），无需额外 JMX 配置。应用刚启动、历史采样点不足 1 个时，图表会用实时值兜底显示单点，约 1 分钟后自动累积成趋势线。

### 6. 消息浏览

消费并查看 Kafka 消息。

- 从下拉框选择 Topic（从 MySQL 读取）
- 设置最大消息数（默认 100）和超时（默认 5000ms）
- 表格展示：Partition / Offset / Key / Value / Timestamp / Headers
- **导出消息**：点击「导出消息」下拉菜单，可基于当前所选 Topic 与最大消息数，将消息导出为 CSV 或 JSON

### 7. 消息生产

向 Kafka 发送消息。

- 从下拉框选择 Topic
- 填写 Key（可选）、Value（必填）
- **压缩类型**：无/GZIP/Snappy/LZ4
- **确认模式**：all（最安全）/ leader（平衡）/ none（最快）
- **发送单条**：成功后显示 Partition/Offset，清空内容区
- **批量发送 100 条**：显示汇总（成功 X 条，失败 Y 条）

### 8. 监控图表

可视化监控大盘。

- 统计卡片：集群数量 / Topic 数量 / 消费者组数 / 总积压量
- **节点状态分布**：在线/离线饼图
- **Topic 分区排行**：Top 10 柱状图
- **消费者组 Lag**：Top 15 柱状图（颜色分级：>10K 红 / >1K 黄 / 其余绿）
- **实时推送**：打开「实时推送」开关后，通过 WebSocket 每 30 秒自动刷新统计卡片与图表（仅在有会话订阅该集群时推送，无需手动刷新）；关闭开关或离开页面时自动断开连接
- **历史趋势回看**：右上角时间范围切换 `1h / 6h / 24h`，时序折线图（生产速率、消费速率）按所选范围从 MySQL 指标快照读取历史数据
- **统一时间轴**：「Topic 生产速率」与「消费者组消费速率」两张图共用同一条时间轴（由后端合并两个指标的采样时间点生成，无采样处留空），刻度与范围完全一致，便于纵向对比生产/消费峰值

> 性能说明：时序数据后端缓存 30 秒（指标本身每分钟才采集一次，刷新/切换时间范围几乎瞬时）；序列超过 12 个时仅显示活跃度（峰值）最高的 12 个，时间点超过 360 个时按分钟桶降采样（取桶内最大值以保留峰值），因此 `24h` 视图下图表会显示「已按 N 分钟聚合」提示。

### 巡检报告

生成集群「体检报告」（`/page/inspection-report`，需 `inspection:view`）。

- **立即巡检**：点击「立即巡检」对当前集群执行一次健康体检并归档（需 `inspection:run`）；也可在「定时巡检」中开启定时（默认关闭，cron 页面可编辑）
- **报告详情**：评分环形图 + 维度得分卡片（集群 / Broker / Topic / 消费者组）+ 风险项与建议列表 + 指标明细表（当前值 / 阈值 / 状态）
- **历史与导出**：历史报告列表（保留 30 天）+ 按天汇总；点击「导出 PDF」生成含中文的 PDF（需 `inspection:export`）；支持删除（需 `inspection:run`）
- **配置**：「阈值配置」弹窗可逐项调整阈值 / 启用开关 / 严重级别（权重固定）；「定时配置」可编辑开关与 cron（需 `inspection:config`）
- 单项巡检采集失败时标记「采集失败」并降级，不阻断整体巡检

### 消费量统计

按小时 / 天统计消费与生产条数（`/page/consumption-stat`，需 `consumption:view`）。

- **统计范围配置**：首次使用需点「统计配置」选择要统计的 Topic（白名单，默认不统计任何 Topic），支持「全部 Topic」快捷模式（需 `consumption:config`）；变更从下一次采集生效，历史不补
- **消费量页签**：筛选粒度（小时 / 天）、Topic、消费者组（多选）、时间范围后，展示「行=消费者组 / 列=时间点」的汇总表（带合计）+ Chart.js 趋势图，可多选组对比
- **生产量页签**：单 Topic 生产量趋势，辅助展示「活跃生产者数量」（不能归因到具体生产者）
- **生产/消费对比页签**：同一批时间桶上叠加「生产量 / 消费量」双线图，明细表同时给出每时段差值与区间合计，用于快速判断产销是否失衡（可选用消费者组限定消费侧）
- **分区拆解**：实时查询 Topic 各分区的起始/最新位点、存量消息、Leader 与 ISR；指定消费者组时额外展示已提交位点与积压（>0 标红）。数据为即时快照，不来自历史统计
- **消费量骤降**：以「最近一个完整小时」为检测点，与之前 3/6/12/24 小时的均值比较；降幅达到阈值（默认 50%）且基线量足够（默认 ≥100 条/时）时判定为骤降。可指定 Topic 或扫描全部统计 Topic，结果按降幅排序，支持查看命中 / 全部 / 数据不足三类
- **口径说明**：消费量=offset 前进量（非业务处理次数），存在 compaction / 位点重置 / 5 分钟归属误差；采集失败时段显示为"-"；骤降检测中检测小时无记录按 0 计
- 数据由独立 5 分钟采集任务累加落库，天由小时 SUM，保留 7 天自动清理

### 9. 集群管理（仅门户进入）

管理 Kafka 集群连接配置，**从集群门户右上角「集群配置」按钮进入**（需 `cluster:manage`），属于监控上下文之外：页面不显示侧边栏，顶部提供「返回集群选择」。进入监控后不再提供该入口，需先「切换集群」返回门户。

- 列表显示所有集群（含停用），有 ID/名称/地址/协议/Connect地址/状态/备注/操作列
- **添加集群**：模态框，支持 PLAINTEXT / SSL / SASL 协议，可配置 Connect 地址
- **编辑/启停/删除**：操作列按钮
- 门户卡片也提供同样的新建/编辑/启停/删除，日常管理可直接在门户完成
- **权限收口**：页面与集群增删改、按名称查询、全量列表接口均需 `cluster:manage`；普通用户只能读取**脱敏的启用集群列表**（`/api/clusters/enabled` 返回非托管脱敏副本，不含 SASL/SSL 凭据）用于集群选择，进入监控不会清空数据库凭据；门户上的「集群配置 / 新建集群 / 编辑 / 启停 / 删除」入口按权限隐藏
- **JAAS 填写格式**：使用 SASL/SCRAM 时，JAAS 框只填等号右侧的值（含 `ScramLoginModule` 类名、用户名/密码与结尾分号），**不要填写 `sasl.jaas.config=` 前缀**；服务端会自动剥离误粘贴的前缀。编辑时该框留空表示不修改，不会覆盖已有凭据；需显式清空请用 `clearSaslJaasConfig`

### 10. Connect监控 ✨

管理 Kafka Connect 连接器（Connector）。**一个 Kafka 集群可关联多个 Connect 实例**。

**前置条件**：进入页面后先点击「管理实例」添加 Connect 实例（实例名称 + 地址，如 `http://127.0.0.1:8083`），再从顶部下拉框选择要操作的实例。同一 Kafka 集群下实例名称必须唯一，但**跨集群允许重名**（如不同节点部署相同名称的 Connect）。

- **Connect 实例管理**（「管理实例」按钮）：
  - 列出当前集群下所有 Connect 实例（名称 / 地址 / 状态 / 备注）
  - 添加 / 编辑 / 删除实例
  - 每个实例可「测试连接」（探测 Connect 是否可达并显示版本）
- **顶部下拉框**：切换当前要操作的 Connect 实例
- **统计卡片**：Connector 总数 / 运行中 (RUNNING) / 失败 (FAILED) / 暂停 (PAUSED)
- **Connector 列表**：名称、类型（source/sink）、状态、Task 数、Worker
- **操作按钮**：
  - 修改配置（完整覆盖式 PUT 配置）
  - 暂停 / 恢复（根据当前状态动态显示）
  - 重启 Connector
  - 删除 Connector
- **行内展开详情**（点击名称前的 ▶）：
  - 状态 / 类型 / Worker 元数据
  - Task 列表（Task ID / 状态 / Worker / 重启 Task 按钮 / 错误 trace）
  - 完整配置项（key-value 表格）
- **新建 Connector**：填写名称、连接器类、任务数，并粘贴配置 JSON

> 后端通过代理 Kafka Connect REST API（默认端口 8083）实现，等价于直接调用 `/connectors/*` 等接口。兼容旧的单地址配置（若集群配置了 `connect_url` 而未建实例，则回退使用该地址）。

### 11. ACL 管理 ✨

管理 Kafka 的访问控制列表（ACL），基于 AdminClient `describeAcls` / `createAcls` / `deleteAcls`。

> 前置条件：Broker 需配置 `authorizer.class.name`（如 `kafka.security.authorizer.AclAuthorizer`），否则 ACL 可写入但不会生效。

- **查询筛选**：Principal（可省略 `User:` 前缀）/ 资源类型（TOPIC、GROUP、CLUSTER、TRANSACTIONAL_ID、DELEGATION_TOKEN）/ 资源名 / 操作 / 权限类型，留空表示「全部」
- **列表列**：资源类型 / 资源名 / 匹配模式（LITERAL、PREFIXED）/ Principal / Host / 操作 / 权限类型（ALLOW、DENY）
- **新增 ACL**：选择资源类型与匹配模式、填写资源名与 Principal（Host 默认 `*`）、选择操作与权限类型；资源类型为 CLUSTER 时资源名固定为 `kafka-cluster`
- **删除 ACL**：按该行所属的完整条件（资源 + Principal + Host + 操作 + 权限）精确删除，操作前二次确认并回显将被删除的条件
- **权限**：`acl:view`（查看）/ `acl:manage`（增删）；ADMIN、OPERATOR 拥有全部，VIEWER 仅查看
- ⚠️ DENY 优先于 ALLOW：给 Principal 添加 DENY 会立刻使其失去对应权限，请谨慎操作

### 12. 告警中心

集中管理告警规则、通知渠道与告警事件。

- **告警规则**：按监控指标配置阈值告警（9 类指标：消费者组总积压 / 副本不足分区 / 离线分区 / 重平衡活跃 / 离线Broker / 节点在线占比 / 平均请求延迟 / Broker在线率 / **消费量骤降(%)**），支持比较条件（`>` / `≥` / `<` / `≤` / `=`）、阈值、严重级别（信息 / 警告 / 严重）、持续时长（分钟）与通知渠道
  - **预置规则**（Flyway `V25`，仅在同名规则不存在时插入）：集群存在离线分区（严重，抑制关联）、Broker 离线（严重，抑制关联）、副本不足分区、消费总积压过高（>10 万，10 分钟）、消费量骤降（≥50%，10 分钟）、请求延迟过高（>500ms，5 分钟）、长时间重平衡（>0，10 分钟）；可按环境调整阈值或停用
  - **消费量骤降**：阈值即降幅百分比（50 = 下降 50%），建议条件用「≥」。检测口径与消费量统计页一致（最近一个完整小时对比前 6 小时均值，基线低于 100 条/小时不判定）；事件精确到 **Topic + 消费组**
  - **聚合**：同一 `规则 + 集群 + Topic + 消费组` 在触发期间只保留一条事件，累计命中次数（列表显示「已聚合 N 次」），外部通知仍按 30 分钟冷却合并发送
  - **抑制**：勾选「抑制同集群其它告警通知」后，该规则一旦处于触发中，同集群其它规则只记录事件、不发外部通知（事件标记「已抑制」），用于根源告警压制派生告警，避免告警风暴
  - **适用集群**：可选「全部集群（ALL）」或某个具体集群
  - **集群范围**：与「告警事件」保持一致，**仅显示当前集群相关规则**（当前集群专属规则 + 适用于全部集群的规则），卡片标题标注「（仅显示：集群名）」；切换侧边栏集群后列表随之变化
  - **静默 / 维护窗口**（需 `alert:manage`）：规则行铃铛按钮可设置静默时长（30 分钟 ~ 7 天）与原因，规则列表显示「静默至 yyyy-MM-dd HH:mm:ss」徽章；静默期内该规则**不评估、不产生新事件、不发通知**，已在 FIRING 的事件保持原状；到期自动恢复，也可点按钮立即「取消静默」
  - 静默/取消静默均记入审计日志（`ALERT_RULE_SILENCE` / `ALERT_RULE_UNSILENCE`）；编辑规则不会清除已有静默状态
- **通知渠道**：站内通知（IN_APP，仅站内提示）/ Webhook（钉钉 / 企业微信 / Slack / 自定义）/ 邮件（JavaMail），支持测试发送
- **告警事件**：命中规则生成事件，**仅显示当前集群**；展示 级别（含「已抑制」标记）/ 规则 / 集群（消费骤降事件附带 Topic / 消费组）/ 指标值-阈值（含聚合次数）/ 详情 / 首次·最近触发时间 / 状态（触发中 / 已恢复）/ 已读；支持单条已读、一键已读（限当前集群）、恢复、清理 7 天前已恢复事件
- **全局提示**：全部页面每 30 秒轮询未读事件，在顶部弹出 Toast

> 说明：**通知渠道为全局配置**（不随集群切换过滤）；**告警规则与告警事件均按当前集群维度展示**。

### 13. 系统管理（门户工具栏进入）✨

系统管理入口**只在集群门户工具栏**提供（集群配置 / 用户管理 / 角色权限 / 审计日志），按权限显隐；监控侧边栏不再包含系统管理分组。

- **集群配置**：跳转独立管理页（见第 9 节）
- **用户管理 / 角色权限 / 审计日志**：在门户内以**内嵌视图**打开，不跳转独立页面、不渲染侧边栏；顶部「返回集群列表」回到集群卡片，刷新或直链 `?view=users|roles|audit` 可恢复

- **用户管理**（`user:manage`）：列表显示 用户名 / 昵称 / 角色 / 状态（启用 / 停用 / 已锁定）/ 最近登录时间与 IP
  - 新建用户：用户名、昵称、初始密码、角色（可多选）、是否启用、是否要求首次登录改密
  - 编辑 / 停用 / 删除；**重置密码**（重置后强制下次登录修改）；**解除锁定**
  - 保护规则：不能删除自己、不能删除或禁用「最后一个管理员」
- **角色权限**（`role:manage`）：内置角色 `ADMIN / OPERATOR / VIEWER`（只读、不可删），支持新建自定义角色并勾选**细粒度权限点**（按分组展示）
  - 权限点覆盖（共 22 个）：集群 1 / Topic 3 / 消费者组 1 / 分区 1 / 消息 2 / Connect 1 / **ACL 2** / 告警 2 / **巡检 4** / **统计 2** / 系统 3
  - 已分配给用户的角色不可删除
- **审计日志**（`audit:view`）：记录**登录事件与所有关键写操作**（谁、何时、对哪个集群 / 资源做了什么、成功与否、来源 IP）
  - 支持按 用户 / 动作 / 集群 / 结果 / 日期范围 过滤，分页查看，导出 CSV
  - 默认保留 180 天（`security.audit.retention-days`，每日自动清理）

**角色与权限模型**：用户可拥有**多个角色**，其权限为所有角色权限的并集。内置角色权限范围：

| 角色 | 权限范围 |
|------|----------|
| `ADMIN` | 全部权限（含 集群配置、用户 / 角色管理、审计查看） |
| `OPERATOR` | 监控查看 + 运维操作（Topic / 消费组 / 分区运维、发消息、Connect、ACL 增删、告警规则与事件处理），**不含** 集群配置与用户 / 角色 / 审计 |
| `VIEWER` | 仅查看监控与浏览消息（含 ACL 查看，不含增删） |

**服务端强制**：所有写接口都用 `@RequirePermission` 声明所需权限，**未声明的 `/api` 写请求默认拒绝**；无权限返回 403（前端统一提示「无权限执行该操作」）。前端仅做按钮显隐优化，**权限以服务端为准**。

**登录安全**：
- **失败锁定**：连续 5 次密码错误即锁定账户 15 分钟（持久化到数据库，多实例部署同样有效）；管理员可在用户管理页手动解锁
- **登录审计**：成功 / 失败 / 锁定均写入审计日志
- **修改密码**：侧边栏用户区「修改密码」；管理员重置密码后，用户下次登录强制改密
- ℹ️ 密码强度校验（长度 / 复杂度）本期未启用

---

## 常见问题

### Q1: 页面没有数据
确认已在「集群选择」门户（或门户右上角的「集群配置」）添加并启用了集群，然后点「进入监控」选择正确的集群。

### Q2: 性能监控无数据
首次加载需等待集群配置加载完成。如仍无数据，检查集群连接是否正常。

### Q3: 消息生产下拉框无 Topic
Topic 列表从 MySQL 读取，需先通过「Topic管理」或手动创建 Topic。

### Q4: 集群配置表头与数据不对齐
刷新浏览器缓存（Ctrl+Shift+R）。

### Q5: 监控图表「生产速率 / 消费速率」为空
这两张时序图的数据由后台定时任务采集（每分钟一次），图表会区分三种提示：

1. **暂无生产/消费速率数据（指标每分钟采集一次，请稍后刷新）** — 采集刚开始。首个采样点仅作为速率计算基线（值为 0），需等待 1~2 分钟出现第二个采样点后才会显示真实速率。
2. **近期生产/消费速率为 0（无生产活动）** — 已采集到数据，但所选时间窗口内没有消息进出。
3. **加载失败：xxx** — 接口异常，提示中会附带具体错误信息；请查看后端日志（`KafkaClusterManager`）定位。

### Q6: 配置认证集群时 JAAS 怎么填？
只填等号右侧的值，不要带 `sasl.jaas.config=` 前缀。SASL/SCRAM 示例：

```properties
org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="***";
```

包含 `ScramLoginModule` 类名、用户名/密码和结尾分号即可；编辑集群时该框留空表示不修改，不会覆盖已保存的凭据。

---

## API 示例

### JavaScript
```javascript
const BASE = '/api/kafka/default';
// 获取 Topic
const res = await fetch(`${BASE}/topics`);
const data = await res.json();
// 发送消息
await fetch(`${BASE}/produce`, {
  method: 'POST',
  headers: {'Content-Type': 'application/json'},
  body: JSON.stringify({topic: 'test', value: 'hello'})
});
```

### Python
```python
import requests
BASE = 'http://localhost:8080/api/kafka/default'
requests.get(f'{BASE}/brokers').json()
requests.post(f'{BASE}/produce', json={'topic':'test','value':'hello'})
```

### cURL
```bash
curl http://localhost:8080/api/kafka/default/consumer-groups
curl -X POST http://localhost:8080/api/kafka/default/produce \
  -H "Content-Type: application/json" \
  -d '{"topic":"test","value":"hello"}'

# 查询 ACL（条件均可省略）
curl "http://localhost:8080/api/kafka/default/acls?principal=User:alice&resourceType=TOPIC"

# 新增 ACL：允许 alice 读取 orders Topic
curl -X POST http://localhost:8080/api/kafka/default/acls \
  -H "Content-Type: application/json" \
  -d '{"resourceType":"TOPIC","resourceName":"orders","patternType":"LITERAL","principal":"User:alice","host":"*","operation":"READ","permissionType":"ALLOW"}'

# 删除匹配条件的 ACL
curl -X DELETE "http://localhost:8080/api/kafka/default/acls?principal=User:alice&resourceType=TOPIC&resourceName=orders&patternType=LITERAL&host=*&operation=READ&permissionType=ALLOW"
```

---

## 后端已实现但前端未接入的接口

以下 REST API 已在后端实现，但当前前端页面尚未接入，可通过 API 直接调用：

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/api/kafka/{name}/topics/batch` | 批量创建 Topic |
| POST | `/api/kafka/{name}/brokers/{id}/config` | 动态更新 Broker 配置 |
| POST | `/api/kafka/{name}/consume/from-offset` | 从指定分区/offset 消费消息 |
| POST | `/api/kafka/{name}/produce/batch` | 批量发送消息 |

---

## 更新日志

### v2.11.0 (2026-12-21)
- ✅ **架构重构（ADR-0001~0007，对外行为基本不变）**
  - ADR-0001：`ClusterConnectionConfig` 统一「DB 优先 + 配置兜底」并按 admin/consumer/producer 派生连接属性；`KafkaAdminService` 改为缓存 Kafka 自带 `Admin` 接口，配置变更由 `ClusterConfigChangedEvent` 事件驱动失效（含改名旧名），无需重启；`KafkaClusterManager` 监听清 `clusterIdCache` / `clusterIdMissUntil`
  - ADR-0002：`AdminCall` 窄 seam 统一超时/中断恢复/异常包装/debug 日志；`ConsumerGroupModule` / `TelemetryModule` / `TopicModule` 三个读 module 分走读路径，`KafkaClusterManager` 保留 public 签名作 facade；写操作不纳入超时统一，消费者组三轮读取合并、lag 统一 `Math.max(0,...)`
  - ADR-0003：`MetricsCatalog` + `MetricsSnapshotStore` 收口指标名称与读写，删除各 reader 手写 helper，`end_offset` 孤儿读取改为 `topic_msg_rate`
  - ADR-0004/0007：`common.ApiResult` + `common.GlobalExceptionHandler` 统一响应封套与异常映射；业务异常统一 HTTP 200 + `success:false`，仅 `ResponseStatusException` 保留状态码；删除 controller 顶层就地 catch
  - ADR-0005：前端共享层 `static/js/shared/`（原生 ES module）+ `node --test` 测试；`broker-health.html` 首个迁为 module，其余页面渐进迁移，`app.js` 不动
  - ADR-0006：`service/admin/TopologyAssembler` 纯函数聚合，`toTopology` / `toTopicsOverview` 共享一份 byTopic 聚合
- ✅ **认证与缺陷修复**
  - 统计范围配置改 upsert，修复 `consumer_stat_topic` 唯一键冲突；JAAS 规范化（剥离误粘贴的 `sasl.jaas.config=` 前缀、空值不覆盖）、编辑弹窗实时拉取全量配置
  - 集群不可达时 Broker 节点全部置离线、仅在状态切换时打一次 warn，AdminClient 退避参数放大
  - SASL/SCRAM 认证在 AdminClient / Consumer / Producer 全链路生效（DB 优先、配置兜底）
  - 修复 `/api/clusters/enabled` 直接修改 JPA 托管实体导致进入监控后数据库凭据被清空的问题，改为返回非托管脱敏副本 `copyWithoutCredentials`
  - `topic_record` 与 `consumer_stat_topic` 按实时 topic 列表同步清理，删除 topic 后立即清理；`clearSaslJaasConfig` 显式清空凭据
- ✅ 文档同步：CLUSTER_CONFIG_GUIDE / PROJECT_SUMMARY / README / USAGE_GUIDE / STRUCTURE（含 `docs/adr/0001~0007` 与 GLOSSARY.md）

### v2.10.0 (2026-11-04)
- ✅ **集群配置权限收口**
  - `GET /api/clusters`（全量含凭据）与 `GET /api/clusters/name/{name}` 增加 `cluster:manage`；`/page/cluster-config` 同步纳入权限拦截器
  - `GET /api/clusters/enabled` 对所有登录用户保留，但返回前清空 SASL JAAS 与 SSL 证书/密码字段
  - 前端：仅集群配置页请求全量接口，其余页面与门户改用脱敏的启用集群列表；门户「集群配置 / 新建集群 / 编辑 / 启停 / 删除」按权限显隐
  - 门户工具栏新增「集群配置 / 用户管理 / 角色权限 / 审计日志」四个平铺入口（按权限显隐，均无权限时整组隐藏），原「集群管理」按钮并入「集群配置」
  - 系统管理入口集中到门户：用户管理 / 角色权限 / 审计日志改为门户内嵌视图（不跳转、不渲染侧边栏），监控侧边栏移除「系统管理」分组（5 组 19 项 → 4 组 15 项）
- ✅ **告警静默（维护窗口）**
  - `alert_rule` 新增 `silence_until` / `silence_reason`（Flyway `V23`），规则行支持设置静默时长（30 分钟 ~ 7 天）与原因
  - 引擎在静默期内跳过该规则：不评估、不产生新事件、不发通知，已 FIRING 事件保持原状；到期自动恢复，也可手动取消静默
  - 接口 `POST /api/alerts/rules/{id}/silence`、`DELETE /api/alerts/rules/{id}/silence`，需 `alert:manage`，均记审计；编辑规则不再意外清除静默状态
- ✅ **消费量统计 P1/P2**
  - `GET /api/consumption/compare`：生产量 vs 消费量对比，同一批时间桶返回两条序列，页面新增「生产/消费对比」页签（双线图 + 差值明细）
  - `GET /api/consumption/partitions`：按分区实时位点快照（起始/最新位点、存量消息、Leader/ISR），指定消费者组时附带已提交位点与积压
  - `GET /api/consumption/drops`：消费量骤降检测（最近完整小时 vs 前 N 小时均值，可配阈值与最小基线），页面新增「消费量骤降」弹窗
  - 权限统一为 `consumption:view`
- ✅ **Topic 批量运维**
  - `POST /api/kafka/{name}/topics/batch-delete`：批量删除（逐个执行、返回明细，内部 Topic 拒绝）
  - `POST /api/kafka/{name}/topics/partitions/batch`：批量扩分区（每个 Topic 增加 N 个 / 统一扩到 N 个），返回逐项 `原分区数 → 目标分区数`
  - 页面表格新增复选框与批量操作栏；权限 `topic:delete` / `topic:alter`，写操作记审计
- ✅ **告警聚合与消费量骤降**
  - 新增 `CONSUMPTION_DROP` 指标（阈值=降幅百分比，窗口=最近完整小时对比前 6 小时均值，最小基线 100 条/时），事件精确到 Topic + 消费组
  - 事件按 `规则|集群|Topic|消费组` 聚合：触发期间只保留一条，累计命中次数，外部通知按 30 分钟冷却合并
  - 规则新增「抑制同集群其它告警通知」：根源规则处于 FIRING 时，同集群其它规则的事件只记录、不外发（标记「已抑制」）
  - Flyway `V24`：`alert_rule.suppress_related`；`alert_event.agg_key / topic_name / group_id / occurrence_count / suppressed / suppressed_count`
  - Flyway `V25`：预置 7 条常用告警规则（离线分区 / Broker 离线 / 副本不足 / 积压过高 / 消费量骤降 / 请求延迟 / 长时间重平衡），仅在不存在同名规则时插入
- ✅ 文档同步：USAGE_GUIDE（功能说明与更新日志）、README（功能列表与接口表）、PROJECT_SUMMARY、CONSUMER_STAT_PLAN 阶段状态

### v2.9.1 (2026-10-27)
- ⚡ **优化「无消费者组」时的加载速度**（此前每次加载都要等 ListGroups 超时 5s，日志反复出现 `批量获取消费者组 Lag 明细失败: 查询消费者组超时`）
  - 查询超时 5s → **2s**，快速失败
  - 成功结果**缓存 10s**：消费者页 / Topic 管理页 / 监控图表 / WebSocket 推送 / 定时采集并发查询时复用同一份数据，不再重复往返
  - 失败后**熔断 60s**：窗口内直接降级为空列表（页面立即展示「暂无消费者组」），不再每次等待超时；WARN 日志每 60s 最多一条（原来是每次调用一条）
  - 消费者组页查询失败时返回空列表而非报错；删除消费者组 / 重置位点后自动失效缓存，避免读到脏数据

### v2.9.0 (2026-10-27)
- ✅ **新增 Topic 配置编辑**（原规划清单 #7）
  - 后端：`GET /api/kafka/{name}/topics/{t}/configs`（配置项 + 来源 + 是否默认/只读/敏感）、`PUT /api/kafka/{name}/topics/configs`（批量，`incrementalAlterConfigs`）
  - 前端：Topic 行内「配置」按钮与详情弹窗「编辑配置」入口，弹窗展示 配置项 / 当前值 / 新值 / 来源，常用项置顶，支持「只看已覆盖」过滤与自定义配置项
  - 语义：只提交改动项；新值清空 = 恢复 Broker 默认（DELETE）；只读 / 敏感项置灰
  - **批量**：页面右上角「批量配置」多选 Topic，同一组配置一次应用
  - 权限 `topic:alter`，写操作审计 `TOPIC_CONFIG_UPDATE`；未新增数据表 / 权限点，不涉及 Flyway 迁移
- ✅ 文档同步：README 的 Topic 功能与接口表、PROJECT_SUMMARY、STRUCTURE 数据流、USAGE_GUIDE 本条目

### v2.8.1 (2026-10-26)
- ✅ **修复巡检配置弹窗表格列宽过窄**：`严重级别` / `判定方向` 两个下拉框此前被压到约 70px，文字被裁切（只剩残缺字形）；现为两列设置 `min-width`（88px / 112px），阈值输入列 100px → 110px，选项文字完整显示
- ✅ **文档校正**：全部文档同步 ACL 管理、侧边栏 5 组 19 项、权限点 22 个；修正「Flyway 未生效」「Connect DTO 未接入」等过时说明（Flyway 已随 `flyway-core` + `flyway-mysql` 生效，当前迁移至 `V27`）

### v2.8.0 (2026-10-20)
- ✅ **新增 Kafka ACL 管理**（侧边栏「资源与运维 → ACL 管理」，`/page/acl`）
  - 后端 `KafkaAclService` + `KafkaAclController`：基于 AdminClient `describeAcls` / `createAcls` / `deleteAcls`
  - 接口：`GET /api/kafka/{cluster}/acls`（条件查询）、`POST /api/kafka/{cluster}/acls`（新增）、`DELETE /api/kafka/{cluster}/acls`（按条件删除）
  - 支持资源类型 TOPIC / GROUP / CLUSTER / TRANSACTIONAL_ID / DELEGATION_TOKEN，匹配模式 LITERAL / PREFIXED，权限类型 ALLOW / DENY；CLUSTER 资源名自动补 `kafka-cluster`
  - 新增权限点 `acl:view` / `acl:manage`（Flyway `V22`，`database_init.sql` 同步）：ADMIN / OPERATOR 全部，VIEWER 仅查看
  - 写操作接入审计日志（`ACL_CREATE` / `ACL_DELETE`）；侧边栏由 5 组 18 项增至 **5 组 19 项**

### v2.7.0 (2026-10-20)
- ✅ **侧边栏重新分组，由 4 组 17 项调整为 5 组 18 项**：概览与监控（集群总览 / 监控图表 / 性能监控 / 消费量统计）、资源与运维（Topic管理 / Broker健康 / 重平衡监控 / Connect监控）、消费与消息（消费者组 / 生产者监控 / 消息浏览 / 消息生产）、告警与巡检（告警中心 / 巡检报告，告警上移至巡检之前）、系统管理（集群配置 / 用户管理 / 角色权限 / 审计日志）
- ✅ **侧边栏新增「集群配置」入口**：系统管理分组首项（需 `cluster:manage`），与集群门户「集群管理」指向同一页面；此后「集群管理只在门户提供」不再成立，两处入口均可使用
- ✅ **侧边栏滚动位置跨页面保持**：侧边栏固定于视口（品牌区、底部「当前集群 / 用户信息」随内容整栏滚动），滚动位置记录在 `sessionStorage`，点击菜单跳转后原样还原，不再跳回顶部
- ℹ️ 折叠态（仅图标）高度与展开态不同，不参与滚动位置记忆，避免相互覆盖

### v2.6.0 (2026-09-22)
- ✅ **巡检报告（全量落地 P0~P3）**：4 维度 29 项巡检 + 加权评分 + 严重项封顶；报告详情（评分环形图 / 维度得分 / 风险建议 / 明细）；报告落库保留 30 天 + 历史列表 + 按天汇总 + 导出 PDF（OpenPDF 含中文）；阈值与定时 cron 页面可配；权限 `inspection:view` / `inspection:run` / `inspection:export` / `inspection:config`
- ✅ **消费 / 生产量统计（P0）**：独立 5 分钟采集任务累加「集群 × Topic × 消费者组」消费量与「集群 × Topic」生产量（基于位点增量）；统计范围白名单（页面弹窗配置，默认不统计）；消费量 / 生产量双页签（汇总表 + Chart.js 趋势图）；天由小时 SUM、保留 7 天自动清理；权限 `consumption:view` / `consumption:config`

### v2.5.0 (2026-09-18)
- ✅ **RBAC 角色权限（多角色 + 细粒度权限表）**
  - 新增表 `sys_role` / `sys_permission` / `sys_role_permission` / `sys_user_role`（Flyway `V14`），内置 `ADMIN / OPERATOR / VIEWER` 三角色与 14 个权限点
  - 用户可分配**多个角色**，权限取并集；接口 `GET /api/roles`、`GET /api/roles/permissions`
  - 新增 `@RequirePermission` 注解 + `PermissionInterceptor`：覆盖 `/api/**` 与系统管理页面，**未标注的 `/api` 写请求默认拒绝**，无权限返回 403
  - 写接口全面标注权限：Topic / 消费组 / 分区运维、消息生产、Broker 配置、集群配置、Connect、告警规则与渠道、告警事件处理
- ✅ **操作审计日志**
  - 新增表 `audit_log`（Flyway `V15`）+ `@Audit` 注解 + `AuditAspect` 切面，自动记录用户 / IP / 参数摘要（敏感字段脱敏）/ 成功失败
  - 新增 `GET /api/audit-logs`（条件分页）、`GET /api/audit-logs/meta`、`GET /api/audit-logs/export`（CSV）；默认保留 180 天，每日自动清理
  - 登录成功 / 失败 / 锁定事件一并落库
- ✅ **登录安全**
  - `sys_user` 新增 `failed_attempts / locked_until / last_login_time / last_login_ip / password_updated_at / must_change_password`
  - 连续 5 次失败锁定 15 分钟（DB 持久化）；`POST /api/auth/change-password` 修改本人密码；管理员重置密码后强制改密
- ✅ **新增系统管理页面**（侧边栏「系统管理」分组，按权限显示）：用户管理 `/page/users`、角色权限 `/page/roles`、审计日志 `/page/audit`
- ✅ **前端权限感知**：`GET /api/auth/user` 返回角色与权限，前端 `can()` 控制界面显隐；403 统一 Toast 提示
- ℹ️ 新增依赖 `org.aspectj:aspectjweaver`（Spring Boot 4 已移除 `spring-boot-starter-aop`）；密码强度校验本期未启用

### v2.4.9 (2026-09-18)
- ✅ **告警规则与告警事件保持一致：仅显示当前集群**
  - 后端 `GET /api/alerts/rules` 新增可选参数 `?cluster=`，传入时只返回该集群专属规则 + 适用于全部集群（`ALL`）的规则（新增 `AlertRuleRepository.findByClusterScopeIn`）
  - 前端告警中心：规则列表随侧边栏所选集群过滤，与事件一致；规则卡片标题新增「（仅显示：集群名）」范围提示
  - 通知渠道仍为全局配置，不受集群切换影响

### v2.4.8 (2026-09-17)
- ✅ **新增 5 组 Kafka 运维操作**（全部支持「先预览、后执行」，危险操作均有二次确认）
  - **消费位点重置**：`POST /api/kafka/{name}/consumer-groups/{groupId}/offsets/reset?preview=`，支持 `EARLIEST` / `LATEST` / `OFFSET` / `TIMESTAMP` 四种方式，可按 Topic 限定范围；预览表逐分区给出 当前位点 / 目标位点 / LogEnd / 重置前后 Lag；目标位点自动收敛到 `[earliest, logEnd]`，时间方式下无消息时回退到最早位点；**执行前校验组内无活跃成员**
  - **消费组删除**：`DELETE /api/kafka/{name}/consumer-groups/{groupId}`，同样要求组内无活跃成员
  - **按位点截断消息**（`deleteRecords`）：`POST /api/kafka/{name}/topics/{topicName}/delete-records?preview=`，支持「保留最近 N 条 / 按时间点 / 逐分区指定位点」，预览给出逐分区将删除条数
  - **分区副本重分配**（`alterPartitionReassignments`）：`POST /api/kafka/{name}/partitions/reassign?preview=`，支持 自动均衡（按 Broker 轮转、保持原副本数，范围可选当前 Topic 或集群全部 Topic）与 手动指定（逐分区目标副本列表）；`GET /api/kafka/{name}/partitions/reassignments` 查看进行中任务的异步进度；已在重分配中的分区自动跳过
  - **Leader 选举**（`electLeaders`）：`POST /api/kafka/{name}/partitions/elect-leaders`，支持 `PREFERRED`（优选，不丢数据，可不指定分区即作用于全集群）与 `UNCLEAN`（强制，必须指定分区，执行前二次确认）
- ✅ **前端入口**：消费者组行内新增 **重置位点 / 删除**；Topic 行内「分区」按钮升级为 **分区运维**（扩容分区 + 截断消息 + 副本重分配 + Leader 选举），并可按「分区运维 → 相应按钮」直达
- ✅ **后端性能**：新增 `describePartitionSnapshots()`，对多分区 / 多 Topic 用 `describeTopics` + 2 次批量 `listOffsets` 取副本与位点范围，避免逐分区往返的 N+1
- ℹ️ 未新增数据库表 / 字段（运维操作全部直连 Kafka AdminClient 执行），不涉及 Flyway 迁移

### v2.4.7 (2026-09-17)
- ✅ **下线「全局拓扑」视图，Topic 管理恢复为表格页**（撤销 v2.4.6 的双视图改造）
  - `pages/topics.html` 恢复为修改前的单表格：Topic名称 / 分区数 / 副本数 / 操作（详情 · 分区 · 删除），顶部保留「导出 / 刷新 / 创建Topic」
  - 移除页内「列表 / 全局拓扑」视图切换、左侧主从列表、右侧详情工作区与局部拓扑；`app.js` 中配套函数（`switchTopicView` / `renderTopicMaster` / `renderTopicDetail` / `renderTopicLocalTopology` 等）一并删除，`initPage` 对 `/page/topics` 恢复为直接 `loadTopics()`
  - 旧链接 `/page/topology` 与 `/page/overview?tab=topology` 统一重定向到 `/page/overview`
- ℹ️ 以下能力**保留但当前无页面入口**，后续可随时重新挂载：后端 `GET /api/kafka/{name}/topology`（拓扑数据）与 `GET /api/kafka/{name}/topics/overview`（Topic 聚合）；前端 `loadTopology()` / `renderTopology()` 等拓扑渲染函数
- ℹ️ v2.4.6 中「集群总览减为 总览/节点 两个页签」的调整**保持不变**

### v2.4.6 (2026-09-17)
- ✅ **「Topic 管理」与「拓扑」合并为一个页面的双视图**：`/page/topics` 右上角「列表 / 全局拓扑」切换（同步为 `?view=`，便于刷新与分享）
  - **列表视图（默认，主从布局）**：左侧 Topic 列表按 **已订阅 / 未被订阅** 分组，每项显示 分区数 / 副本数 / 消息总量 / 总积压（>0 变红）；支持搜索、仅显示有积压、仅显示未被订阅
  - **右侧工作区**：概览迷你卡片（分区数 / 副本数 / 消息总量 / 订阅组数 / 总积压）+ **消费该 Topic 的消费者组局部拓扑**（本 Topic → 各消费者组，连线按 Lag 着色）+ 分区明细表（分区 / Leader / 副本 / ISR / Earliest / Latest / 消息数）+ 原始配置 / 扩容分区 / 删除
  - **全局拓扑视图**：原「集群总览 → 拓扑」页签整体迁入（统计卡片 + 画布 + 搜索 + 仅显示有积压 + 未订阅分组），渲染与筛选能力保持不变
  - 列表新增信息列：**消息总量、订阅组数、总积压**
- ✅ **新增聚合接口 `GET /api/kafka/{name}/topics/overview`**：一次返回 Topic 列表 + 每个 Topic 的订阅组数 / 总积压 / 订阅明细 + 分区明细，避免前端拉两份数据再聚合（后端与拓扑接口共用 `listTopics` + `listConsumerGroupsWithOffsets`）
- ✅ **「集群总览」页签由 3 个减为 2 个**（总览 / 节点），拓扑不再是总览页签，总览回归纯粹的集群健康视角
- ✅ 路由：`/page/topology` 与 `/page/overview?tab=topology` 均重定向到 `/page/topics?view=topology`

### v2.4.5 (2026-09-17)
- ✅ **优化「集群总览 → 拓扑」页签的布局与可读性**（原设计存在节点稀疏、大片留白、连线难辨、无消费者 Topic 无提示等问题）
  - **画布高度改为按内容自适应**（`min-height` 520px → 140px，去掉节点的 `space-between` 拉伸），Topic 少时不再出现大片空白
  - **节点顺序按订阅关系重排**：被订阅的 Topic 排在上方（与消费者组对齐），未被订阅的排在下方；配合紧凑布局，连线更短、更接近水平，显著易读
  - **未被订阅的 Topic 单独分组**：灰化节点 + 「无消费者」标签 + 「未被订阅的 Topic」分隔线标题，明确解释"为什么这里没有连线"
  - **连线加粗提亮**：`stroke-width` 1.6 → 1.8、不透明度 0.5 → 0.7
  - **整体收窄**：左右列间距 56px → 44px、画布最小宽度 900px → 780px、节点间距 16px → 12px
- ✅ 拓扑页签的「刷新」统一走页签行右上角的按钮（与其它页签一致）

### v2.4.4 (2026-09-17)
- ✅ **集群总览新增「集群标签」行（12 个标签）**，位于「总览」页签内、统计卡片上方，随总览一起 30 秒刷新（切到「节点 / 拓扑」页签时随总览面板一起隐藏）
  - **集群标识（4）**：Broker 地址、安全协议（含 SASL 机制）、集群 ID、控制器 `#id`
  - **分区与副本（4）**：分区总数、副本总数、ISR 比例（< 100% 自动转黄色告警色）、Rack 数
  - **消费与集成（4）**：消费者组、生产速率、消费速率（条/分钟，最近一次采样）、Connect 实例数
  - 视觉上采用**迷你卡片**（复用统计卡片的组件样式与配色）：白底圆角 + 左侧彩条 + 浅色图标块 + 灰色标签 + 深色值，与下方 6 张统计卡片风格完全统一
  - 按内容分组排列，固定 **4 列 × 3 行**、**全部等宽等高**（窄屏降为 2 列）；长内容最多显示 2 行并支持悬浮查看全文（Broker 地址、集群 ID 等）
- ✅ 后端 `GET /api/overview/cluster/{name}` 扩展返回标签所需字段：`clusterId`、`controllerHost`、`totalReplicas`、`inSyncReplicas`、`rackCount`、`connectInstanceCount`、`consumerGroupCount`、`produceRate`、`consumeRate`（一次性返回，前端不再为标签单独发多个请求）
- ✅ `getClusterHealth` 补充返回 Kafka `clusterId`（来自 `describeCluster()`）
- ✅ 说明：按约定**未做**环境标签、Kafka 版本标签与标签点击跳转；如后续需要可再加

### v2.4.3 (2026-09-17)
- ✅ **修复集群总览「节点 / 拓扑」页签点击无反应**：浏览器可能仍在用缓存的旧 `app.js`（页面 HTML 是新的、脚本却是旧的，`onclick` 抛 `ReferenceError` 后静默失效，表现为"总览有数据但页签点不动"）
  - 新增静态资源**内容指纹版本化**（`spring.web.resources.chain.strategy.content.enabled`，模板已用 `@{}` 引用）：JS/CSS 一改动 URL 立即变化，浏览器必然拉取新版本
  - 叠加 `spring.web.resources.cache.cachecontrol.no-cache=true`：强制浏览器每次回源校验（ETag / Last-Modified），双保险
  - 页签点击改由**页面本地函数** `onClusterTabClick()` 处理：检测到脚本版本不一致时**明确提示**「请强制刷新（Ctrl+F5 / Cmd+Shift+R）」，不再静默无响应
  - 自动刷新定时器同样做了旧脚本兜底

### v2.4.2 (2026-09-17)
- ✅ **「集群总览」重构为带二级页签的集群详情页**：顶部页签 `总览 / 节点 / 拓扑`，页签右侧显示集群状态指示（● 健康 / 警告 / 严重）
  - **总览**：当前集群健康统计（Broker 在线、Topic 数、总积压、副本不足分区、离线分区、活跃告警）
  - **节点**：原「集群节点」页并入——节点总数 / 在线节点 / 离线节点 统计卡片 + Broker 明细表（ID / Host / Port / Rack / 状态）
  - **拓扑**：原「拓扑图」并入——Topic ↔ 消费者组订阅关系与消费进度
  - 页签数据**按需懒加载**；页签记忆在本地并同步为 `?tab=`（便于刷新/分享）；「自动刷新(30s)」与「刷新」只作用于当前页签
- ✅ 侧边栏「集群总览」上移至**最上方**（监控分组第一项，进入集群后的默认落地页）；移除「集群节点」菜单项（已并入页签）
- ✅ 旧路径 `/page/cluster` 重定向到 `/page/overview?tab=nodes`；删除冗余模板 `pages/cluster.html`；兜底跳转页 `index.html` 改为指向 `/page/clusters`
- ✅ 侧边栏功能页面数 13 → 12

### v2.4.1 (2026-09-17)
- ✅ **修复登录后集群门户列表为空**：首页 `/` 由 `forward:/page/clusters` 改为 `redirect:/page/clusters`（forward 会让地址栏停留在 `/`，导致前端按 pathname 判断"是否门户页"失配、静默不加载数据）；`isPortalPage()` 改为**优先按页面元素**判断，路径判断仅作兜底
- ✅ 登录成功后直接跳转 `/page/clusters`，少一次跳转；`initPage()` 未匹配到分支时输出 `console.warn`，避免"页面不报错但没数据"
- ✅ **集群管理只在集群选择门户提供**：进入集群后的侧边栏移除「集群配置」菜单项（监控分组仅保留监控页面，页面数 14 → 13）
- ✅ 集群配置页改为**监控上下文之外**的独立管理页：不显示侧边栏、内容占满整宽，顶部提供「返回集群选择」，并保留「添加集群」「刷新」「退出登录」
- ✅ 日常集群管理可直接在门户卡片上完成（新建 / 编辑 / 启用停用 / 删除），与原集群配置页使用同一套弹窗与接口
- ✅ 侧边栏分组调整：「监控图表」由原「工具」分组移入「监控」分组，取消只含单项的「工具」分组（分组由 4 个简化为 3 个：监控 / 消息 / 告警与诊断）

### v2.4.0 (2026-09-16)
- ✅ **改为「先选集群，再进入监控」的两段式结构**：登录后统一进入新的「集群选择」门户页（`/page/clusters`，不显示侧边栏），选定集群后再进入监控系统
- ✅ **新增集群门户页** `pages/clusters.html`：卡片列出全部集群（含已停用），已启用集群可「进入监控」；支持新建集群、编辑、启用/停用、删除、刷新与退出登录，页首有使用说明
- ✅ **作用域收敛为单集群**：进入后侧边栏移除集群下拉框，改为「当前集群 + 切换集群」；除集群门户 / 集群配置外，未选集群访问任意页面都会自动回到门户；已选集群被删除或停用时同样回到门户
  - **集群总览改为当前集群版**：新增 `GET /api/overview/cluster/{name}`，页面展示该集群的健康统计（Broker 在线 / Topic 数 / 总积压 / 副本不足 / 离线分区 / 活跃告警 + 健康徽章）与拓扑，不再跨集群展示其他集群
  - **告警收敛到当前集群**：事件查询新增「按集群 + 状态」查询，全局轮询与未读角标均限定当前集群；门户页不轮询告警
- ✅ 首页 `/` 重定向到集群门户（登录成功后跳转 `/`，即进入门户）
- ✅ 布局新增 `portal` 模式（不渲染侧边栏、内容区占满宽度），仅供门户页使用
- ✅ 集群配置页保留为**集群级管理**（不依赖已进入的集群），门户提供「集群管理」入口
- ✅ 说明：后端指标采集与告警引擎仍对所有启用集群运行（保证历史数据连续），仅**界面展示**收敛到当前集群

### v2.3.2 (2026-09-16)
- ✅ **「拓扑图」合并进「集群总览」**：`/page/overview` 改为上下双层结构——上层为全部启用集群的健康卡片（可一键定位到某集群），下层为**当前所选集群**的 Topic ↔ 消费者组拓扑（含统计卡片、仅显示有积压、搜索、悬浮高亮等原有能力）
  - 卡片操作区调整为「拓扑｜健康｜告警」三个入口，点「拓扑」即切换集群并平滑滚动到拓扑区
  - 侧边栏「选择集群」切换会同时刷新健康卡片高亮与拓扑区，两处范围保持一致
- ✅ 侧边栏移除「拓扑图」独立菜单项（迁移到「集群总览」），页面数由 15 减为 14
- ✅ 旧路径 `/page/topology` 保留并重定向到 `/page/overview`，历史收藏/书签不受影响
- ✅ 删除冗余模板 `pages/topology.html`（样式与结构已并入 `pages/overview.html`，拓扑渲染逻辑仍集中在 `app.js`）
- ✅ 说明：拓扑仍按集群维度展示，因此合并后请用侧边栏「选择集群」或卡片「拓扑」按钮切换目标集群

### v2.3.1 (2026-09-16)
- ✅ **告警中心新增「系统内通知」渠道**：新增内置渠道类型 `IN_APP`（系统内通知），规则命中后仅在系统内展示并触发页面提示，不发送 Webhook / 邮件；迁移自动内置一条可用的「系统内通知」渠道，新增渠道默认选中该类型，配置项只读无需填写
- ✅ **告警事件一键已读**：`alert_event` 新增 `read_flag` 字段；新增接口 `POST /api/alerts/events/{id}/read`（单条已读）、`POST /api/alerts/events/read-all`（一键已读，支持 `?cluster=` 限定集群）、`GET /api/alerts/events/unread-count`（未读数量）
- ✅ 告警中心事件表新增「已读」列，未读行高亮并带「未读」标记，每行提供「标记已读」，卡片标题提供「一键已读」按钮与未读角标
- ✅ 侧边栏「告警中心」新增未读角标，随全局告警轮询（30 秒）自动刷新；集群未读统计与页面集群筛选一致
- ✅ 新增 Flyway 迁移 `V13`：`alert_event` 增加 `read_flag` 字段及索引，并内置「系统内通知」渠道；升级时历史事件默认置为已读，避免一次性出现大量未读

### v2.3.0 (2026-09-16)
- ✅ **监控核心增强（四类功能全部上线）**
  - **告警与通知**：新增告警规则引擎（定时评估 `consumer_lag_total` / 副本不足分区 / 离线分区 / 重平衡活跃 / 离线Broker / 节点在线率 / 平均延迟 / 磁盘占比等 8 类指标），支持阈值 + 持续时长 + 严重级别；命中后生成告警事件并通过**站内通知 + Webhook（兼容钉钉/企业微信/Slack/自定义）+ 邮件（JavaMail）**多渠道推送，全部页面每 30 秒全局轮询 Toast 提示
  - **全局总览**：`/api/overview/clusters` 聚合所有启用集群的 Broker 在线率、Topic 数、总积压、副本不足/离线分区、活跃告警，单页卡片总览（支持 30 秒自动刷新）
  - **Broker/分区级健康**：`getClusterHealth` 通过 AdminClient `describeTopics` 实时计算总分区数、副本不足分区、离线分区、ISR 比例、控制器、各 Broker 的 Leader 分布；并每 5 分钟落库时序，健康页展示统计卡片 + Leader 分布图 + 异常分区明细表
  - **消费者组重平衡监控**：新增 `/{cluster}/consumer-groups/rebalance` 概览（状态/成员数/分配分区数/总积压），重平衡监控页支持选定消费者组查看重平衡趋势（复用 `rebalance_count` 时序）与成员/分区分配明细
- ✅ 新增 Flyway 迁移 `V10~V12`：`alert_rule` / `alert_notification_config` / `alert_event` 三张表（项目 `ddl-auto=none`，表结构由迁移脚本维护）
- ✅ 同步清理前端的 `loadPerfDiskChart()` 与相关渲染调用；后端 `disk_usage` 指标仍在采集，可通过 `/api/kafka/{name}/monitor/timeseries?type=disk_usage` 查询

### v2.2.4 (2026-09-16)
- ✅ 前端依赖库全部本地化，彻底去除外网 CDN 依赖（适配纯内网部署）：
  - Bootstrap 5.3.0（CSS + JS Bundle）→ `static/css/bootstrap.min.css`、`static/js/bootstrap.bundle.min.js`
  - Bootstrap Icons（样式 + woff/woff2 图标字体）→ `static/css/bootstrap-icons.css`、`static/css/fonts/`
  - Chart.js 4.4.0 → `static/js/chart.umd.min.js`
  - `layout.html`、`login.html`、`monitor.html` 改用 Thymeleaf `th:href` / `th:src` 本地路径引用
- ✅ 静态资源路径均落在登录拦截器已放行的 `/css/**`、`/js/**` 下，登录页可正常加载样式

### v2.2.3 (2026-09-16)
- ✅ 全局界面视觉升级（仅样式层，功能与 DOM 结构不变）：
  - 引入设计令牌（品牌色/文本层级/阴影层级/圆角），统一全部组件的配色与间距
  - 页面背景改为柔和径向渐变，新增全局细滚动条
  - 侧边栏改为深色渐变 + 品牌光效，选中项增加左侧指示条与光晕
  - 统计卡片新增左侧彩色标识条（按语义色）、悬浮上浮、更大字号数值
  - 表格表头加渐变底色、行悬浮左侧高亮条；徽章改为胶囊形柔和配色
  - 按钮统一圆角/阴影/悬浮位移，表单聚焦与开关控件统一品牌色
  - 空状态图标改为柔和圆形底板，Toast 增加左侧状态色条，加载动画改为品牌色圆环
  - 下拉菜单、时间范围切换按钮、明细展开区统一新主题
  - 新增区块入场淡入动画，并支持 `prefers-reduced-motion` 减少动效偏好
- ✅ 性能监控页统计卡片改用语义色类（`stat-icon success/primary/...`），与其它页面保持一致

### v2.2.2 (2026-09-16)
- ✅ 性能监控页移除「消息写入速率趋势」图表（其内容与「读写速率对比」中的"写入"序列重复，统计卡片仍保留消息写入速率）
- ✅ 性能监控页移除「节点健康度（在线占比）」图表（该指标取自 `broker_node` 表活跃节点比例，参考价值有限）

### v2.2.1 (2026-09-16)
- ✅ 修正性能监控「消息读取速率」长期为 0 的问题：原实现取 AdminClient 的 `incoming-byte-rate` / `outgoing-byte-rate`（本质是监控端自身 socket 流量，发出字节极小、速率趋于 0），现改为基于**位点差值**统计的真实消息速率
- ✅ 新增集群级汇总指标 `produce_rate_total`（各 Topic log end offset 增量之和）与 `consume_rate_total`（各消费者组 committed offset 增量之和），每分钟采集一次
- ✅ 「消息写入速率趋势」「读写速率对比」两张图与对应统计卡片统一改为 **条/分钟**；不再落库 AdminClient socket 流量指标
- ✅ 文档明确各指标口径：仅消息读写速率来自位点差值，请求速率/延迟/IO/连接数取自监控端 AdminClient 内置 metrics

### v2.2.0 (2026-09-16)
- ✅ 新增「生产者监控」页面（`/page/producers`）：按 Topic 展示消息总量与生产速率（条/分钟），含统计卡片、速率排行 Top 10、速率趋势 Top 12、明细表格
- ✅ 新增接口 `GET /api/kafka/{name}/producers`（概览）与 `GET /api/kafka/{name}/producers/{topic}`（活跃生产者）
- ✅ 活跃生产者详情基于 `AdminClient.describeProducers`：展示 producerId / epoch / lastSequence / 最后写入时间 / Coordinator Epoch / 事务起始位点（仅幂等与事务生产者会上报）
- ✅ 适配 Kafka 4.x 的 `DescribeProducersResult.PartitionProducerState#activeProducers()`（单分区可返回多个活跃生产者，如 leader 切换后）
- ✅ 折线图图例统一去除指标键前缀（`topic-xxx` → `xxx`），监控图表页同步受益
- ✅ 生产者监控支持时间范围切换（1/6/24 小时）、Topic 搜索与自动刷新（20 秒）

### v2.1.7 (2026-09-16)
- ✅ 性能监控 4 张图改为**历史趋势图**：后端每 30 秒采集 `perf_bytes_in/out`、`perf_latency_avg/max`、`perf_io_ratio`、`perf_io_wait_ratio`、`perf_conn_count/rate` 落库 `metrics_snapshot`，前端一次请求取回并共用统一时间轴（原先仅靠浏览器内存累积，最多 20 点，刚打开页面只有 1 个孤点）
- ✅ 「连接与IO效率」由单位混用的柱状图改为**双 Y 轴趋势图**：左轴 IO 使用率/等待率（百分比），右轴连接数/创建速率
- ✅ 修正 IO 使用率/等待率的单位：Kafka `io-ratio`/`io-wait-ratio` 为 0~1 比例值，此前直接标注为 `%`（0.7 显示成 0.7%），现统一 ×100 展示；该比例偶尔会略大于 1（Kafka 内部统计窗口差异），展示时按 100% 截断
- ✅ 修复 4 张趋势图「有时间轴但无折线」的问题：multi 接口返回的 `series[类型]` 是数据集数组 `[{label,values}]` 而非值数组，此前直接按数值换算导致所有点为 `NaN`；新增 `perfTrendValues()` 统一取出值数组
- ✅ 新增「自动刷新」开关（默认开启，20 秒一次），关闭后仅手动刷新
- ✅ 图表关闭动画、去掉数据点、x 轴刻度限 10 个，渲染更流畅；历史采样点不足时用实时值兜底显示单点

### v2.1.6 (2026-09-16)
- ✅ 修复性能监控「时间范围」与 Connect 监控「Connect 实例」下拉框箭头压住文字的问题：布局中的 `.form-select { padding: 10px 14px }` 简写覆盖了 Bootstrap 为箭头预留的 `padding-right`，已改为显式右内边距 + 自定义箭头背景
- ✅ 补充 `.form-select-sm` 小尺寸样式，并改用 `background-color` 避免 `.search-card` 内的下拉框（消息浏览/消息生产）箭头被清除
- ✅ 该修复对全站下拉框（Topic选择、压缩类型、确认模式、安全协议等）统一生效

### v2.1.5 (2026-09-16)
- ✅ 修复消费者组「统计」功能：此前 `GET /api/kafka/{name}/consumer-groups/{g}/stats` 接口缺失（早期删除报表页时被一并移除），已恢复并返回状态/消息总量/已提交/积压/Topic 数/分区数/成员数
- ✅ 消费者组操作列按钮顺序调整：`统计` 在左、`详情` 移至最右侧
- ✅ 统计接口异常时前端给出错误提示，不再静默失败

### v2.1.4 (2026-09-16)
- ✅ Topic 管理页新增「修改分区数」功能：行内「分区」按钮 → 模态框填写新分区数，接入已有 `POST /api/kafka/{name}/topics/{t}/partitions` 接口
- ✅ 前端校验新分区数必须大于当前值（Kafka 仅支持增加），提交前二次确认提示分区归属变化
- ✅ 后端 `increasePartitions` 增加前置校验，分区数未增加时返回明确中文提示（当前/请求分区数）

### v2.1.3 (2026-09-16)
- ✅ 修复监控页面加载缓慢：`consumer-lag` 接口原先对每个消费者组调用 3 次 AdminClient（N+1），改为「批量组描述 + 批量最新位点 + 逐组提交位点」，往返次数由 3N 降至 N+3
- ✅ 新增 `listConsumerGroupsWithOffsets()` 批量方法，拓扑图与定时指标采集一并复用（同样消除了 N+1）
- ✅ 时序数据增加 30 秒缓存（指标每分钟采集一次，重复加载/切换时间范围几乎瞬时）
- ✅ 序列超过 12 个时按峰值取 Top 12；时间点超过 360 个时按桶降采样（取桶内最大值保留峰值），并在图表下方提示
- ✅ 指标值保留 2 位小数，减小响应体积；单指标接口去掉多余的 DISTINCT 查询
- ✅ 前端时序图与 overview/consumer-lag 请求并发执行（原先时序图需排队等待较慢的 consumer-lag）
- ✅ Chart.js 关闭动画、去掉数据点、限制 x 轴刻度数（12 个），大幅降低渲染开销
- ✅ 时间范围按钮只绑定一次监听器，避免重复加载时累积

### v2.1.2 (2026-09-15)
- ✅ 新增 `GET /api/kafka/{name}/monitor/timeseries/multi` 多指标时序接口，返回统一时间轴
- ✅ 监控图表「Topic 生产速率」与「消费者组消费速率」改为共用同一条时间轴（采样时间点合并去重、按真实时间升序，缺失点留空），两图 x 轴刻度与范围完全一致
- ✅ 优化时序图空状态提示，区分「该时间范围内无采样数据」与「速率为 0（无生产/消费活动）」

### v2.1.1 (2026-09-15)
- ✅ 修复监控图表「生产速率 / 消费速率」空白无数据的问题：`recorded_at` 为 `DATETIME`（无小数秒），MySQL 对纳秒四舍五入后秒可能归零，`LocalDateTime.toString()` 会省略秒，导致 `substring` 越界抛异常、接口返回 `success:false` 而不渲染图表
- ✅ 时序接口改用 `DateTimeFormatter` 格式化时间，并新增统一时间轴 `times` 字段，各序列按时间对齐（缺失点补 null，`spanGaps` 连线）
- ✅ 前端时序图在接口失败时也渲染占位提示（加载失败 / 速率为 0 / 暂无数据），不再出现空白画布

### v2.1.0 (2026-09-15)
- ✅ 新增「拓扑图」页面（`/page/topology`）：可视化 Topic ↔ 消费者组 订阅关系
- ✅ 消费者组节点展示消费的分区、总偏移量、消费的偏移量、未消费的偏移量（Lag）
- ✅ 拓扑连线按 Lag 分级着色，悬浮高亮关联链路，支持关键字搜索与「仅显示有积压」筛选

### v2.0.0 (2026-08-26)
- ✅ 监控图表页「实时推送」：基于 WebSocket（STOMP over SockJS）每 30s 自动刷新统计卡片与图表（仅在有会话订阅该集群时推送），无需手动刷新；页面卸载自动断开
- ✅ 监控图表页「历史趋势回看」：时间范围切换 `1h / 6h / 24h`，时序折线图从 `metrics_snapshot` 表读取历史数据
- ✅ 数据导出：消费者组列表、Topic 列表、消息内容支持一键导出 CSV / JSON（后端 `ExportController`）
- ✅ WebSocket 客户端库（sockjs、stomp）改为本地引入（`static/js/`），不再依赖外网 CDN

### v1.9.0 (2026-08-18)
- ✅ 每分钟采集各 Topic 生产消息速率（offset 差值法），存入 `metrics_snapshot` 表
- ✅ 每分钟采集各消费者组消费消息速率（committed offset 差值法），存入 `metrics_snapshot` 表
- ✅ 监控图表页新增「Topic 生产速率」「消费者组消费速率」时序折线图
- ✅ 修复 `loadTimeSeriesCharts` 空 types 数组导致时序图不加载的问题

### v1.8.0 (2026-08-14)
- ✅ 新增 Connector「修改配置」功能（完整覆盖式 PUT /connectors/{name}/config）
- ✅ 操作列新增橙色「修改配置」按钮，自动加载当前配置

### v1.7.0 (2026-08-14)
- ✅ 同一 Kafka 集群下 Connect 实例名称唯一，**跨集群允许重名**（V9 迁移）
- ✅ 路径加入 clusterName，Connector 操作支持多个集群下同名实例独立管理

### v1.6.0 (2026-08-14)
- ✅ Connect 支持一个集群关联多个 Connect 实例（connect_cluster 表）
- ✅ Connect 页面新增实例选择器与实例管理（增删改查）
- ✅ 实例管理新增「测试连接」按钮
- ✅ 集群配置页展示每个集群关联的 Connect 实例徽章
- ✅ 兼容旧的单地址配置（connect_url 兜底）

### v1.5.0 (2026-08-13)
- ✅ 新增 Kafka Connect 监控页面（/page/connect）
- ✅ 支持查看/创建/删除/暂停/恢复/重启 Connector 与 Task
- ✅ 集群配置新增 Connect 地址字段（connect_url）

### v1.4.0 (2026-08-13)
- ✅ 性能监控新增最大延迟(P100)、IO 等待率两个统计卡片
- ✅ 性能监控新增消费者组 Lag 积压趋势折线图（Top 10，阈值颜色告警）
- ✅ 性能监控新增节点健康度在线占比图（阈值告警）
- ✅ 新增时间范围切换（近 1/6/12/24 小时）
- ✅ 修复消息吞吐量单位标注错误（msg/s → KB/s）
- ✅ 清理 app.js 中重复的性能监控代码

### v1.3.0 (2026-08-13)
- ✅ 补充批量创建 Topic、增加分区、更新 Broker 配置等后端 API
- ✅ 补充从指定 offset 消费、批量发送消息接口
- ✅ 完善 AdminClient 超时默认值配置

### v1.2.0 (2026-06-24)
- ✅ 多页面架构：单页拆分为 8 个独立页面（Thymeleaf 布局 + 片段）
- ✅ 性能监控页面：消息吞吐量、读写速率、延迟、IO 效率
- ✅ 消费者组行内展开详情（成员 + Offsets 合并表格）
- ✅ 侧边栏可折叠（图标模式 + 悬浮显示名称）
- ✅ 消息生产批量发送 100 条 + 成功/失败提示
- ✅ 确认模式（acks）配置支持

### v1.1.0 (2026-05-22)
- ✅ 节点状态实时探测、节点/Topic 信息持久化到 MySQL
- ✅ Topic 下拉框选择、AdminClient 超时配置
- ✅ Session JDBC 存储

### v1.0.0 (2026-05-19)
- ✅ 初始版本：集群管理、Topic 管理、消费者组、消息操作、巡检报表
