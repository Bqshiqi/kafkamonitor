# Kafka Monitor - Kafka集群监控系统

一个功能完整的Kafka监控和管理系统，基于Spring Boot开发，提供Web界面进行Kafka集群的全面管理。

## 近期变更

- **架构重构与认证修复（ADR-0001~0007）**：`ClusterConnectionConfig` 统一连接配置解析并按 admin/consumer/producer 派生 Properties；`KafkaAdminService` 返回并缓存 Kafka 自带 `Admin` 接口、事件驱动失效；`AdminCall` 窄 seam + 三个读 module + `KafkaClusterManager` facade；`MetricsCatalog`/`MetricsSnapshotStore` 收口指标；`ApiResult` + `GlobalExceptionHandler` 统一响应与异常映射（业务错误 HTTP 200 + `success:false`）；前端 `static/js/shared/` 共享 ES module + `node --test` 测试；`TopologyAssembler` 纯函数聚合。修复凭据脱敏清空、已删除 topic 残留、统计配置唯一键冲突、集群不可达离线与退避放大、SASL/SCRAM 全链路等缺陷。详见 `docs/adr/0001~0007`
- **巡检项 23 → 29 项**：新增连接数 / 重分配中分区 / unclean 选举 / 近 6h 重平衡 / IO 等待 / 连接创建速率 6 项；`CLUSTER_DISK_USAGE` 改为 `describeLogDirs` 读取**真实磁盘使用率**（原误用在线 Broker 比例）
- **性能优化**：Topic 位点采集合并为单次 `listOffsets`；巡检配置检查改为批量 `describeConfigs`（百级 Topic 由多次 RPC 降为 1 次）；监控 WebSocket 推送改为单例 `ObjectMapper` + 按订阅裁剪 + 周期 15s→30s；告警事件列表分页；巡检报告与明细同事务落库；定时巡检游标推进到当前时刻 + 单飞保护；清理 `offsetCache` 失效基线
- **缺陷修复**：指标快照清理此前因缺 `@Modifying` 静默失败（已改批量删除 + 日志）；告警事件清理接口补 `@Modifying`（修 500）；告警列表改为分页；集群总览「集群 ID」卡重启后最长 5 分钟不显示（前端空值隐藏导致栅格重排），已改为懒加载 + 占位
- **迁移脚本**：`V26`（巡检项种子）、`V27`（查询索引 `alert_event(status,last_fired_at)` / `metrics_snapshot(recorded_at)`）

## 功能特性

### 集群接入
0. **集群选择门户** — 登录后先进入集群门户（`/page/clusters`），卡片选择集群「进入监控」；进入后系统**只展示该集群的监控数据**，侧边栏「切换集群」可返回门户；门户同时支持新建/编辑/启停/删除集群，工具栏平铺「集群配置 / 用户管理 / 角色权限 / 审计日志」四项系统管理入口（按权限显隐）；其中用户管理 / 角色权限 / 审计日志在门户内嵌打开，不跳转独立页面

### 监控
1. **集群总览（总览 / 节点 两个页签）** — 进入集群后的默认落地页：**总览**展示集群标签（Broker 地址/协议/集群 ID/控制器/分区/副本/ISR/Rack/消费者组/速率/Connect）+ Broker 在线、Topic 数、总积压、副本不足/离线分区、活跃告警；**节点**为集群节点列表（节点总数/在线/离线统计卡片 + Broker 明细表，原「集群节点」页已并入）。页签懒加载、支持 `?tab=` 深链
2. **Topic管理** — 查看/创建/删除Topic，查看分区详情和配置信息；**配置编辑**：基于 `incrementalAlterConfigs` 修改 `retention.ms` / `cleanup.policy` / `max.message.bytes` / `min.insync.replicas` 等配置（只提交改动的项，清空值即恢复 Broker 默认），支持**批量应用到多个 Topic**，按来源（Topic 动态 / Broker 动态 / 默认）标注；**分区运维**：扩容分区、按位点截断消息（保留最近 N 条 / 按时间点 / 逐分区指定位点）、副本重分配（自动均衡 / 手动指定）、Leader 选举（优选 / 强制）；**批量运维**：多选后批量删除 / 批量扩分区（每个增加 N 个或统一扩到 N 个，逐项返回结果）；支持导出 CSV/JSON
3. **消费者组管理** — 查看消费者组，展开行内详情（成员列表 + Offsets合并表格），查看消费统计；**重置消费位点**（earliest / latest / 指定 offset / 按时间点，先预览后执行）与**删除消费者组**；查询做了**2s 快速失败 + 10s 结果缓存 + 60s 失败熔断**，无消费者组时页面不再等待超时
5. **生产者监控** — 按 Topic 统计消息总量与**生产速率（条/分钟）**：速率排行 Top 10、速率趋势（活跃度 Top 12）、明细表格（最新/平均速率、窗口内新增、最后活跃时间、生产中/空闲），并可查看 Topic 的**活跃生产者**（producerId / epoch / lastSequence / 最后写入时间 / 事务起始位点，仅幂等与事务生产者会上报）；支持时间范围切换与自动刷新
6. **性能监控** — 消息写入/读取速率（条/分钟，基于位点差值统计）、请求速率、平均/最大延迟、IO等待率（6 个实时统计卡片）；3 张历史趋势图（读写速率对比、请求延迟、连接与 IO 效率双轴图）与 1 张时序图（消费者组 Lag 积压趋势）共用统一时间轴，支持时间范围切换（1/6/12/24 小时）与自动刷新（20 秒）

### 告警与诊断
7. **集群总览为侧边栏首项** — 侧边栏「集群总览」固定在最上方，是进入集群后的默认落地页；页面内的「节点」页签承接原「集群节点」页面（「拓扑图」页已下线）
8. **告警与通知** — 可配置告警规则（9 类指标，含**消费量骤降**；阈值 + 持续时长 + 严重级别，**规则与事件均按当前集群展示**：集群专属规则 + 适用于全部集群的规则），内置 7 条常用预置规则；命中后生成事件并通过站内通知 / Webhook（钉钉/企业微信/Slack/自定义）/ 邮件推送；全部页面每 30 秒全局轮询弹出 Toast 提示；**静默 / 维护窗口**：规则可设置 30 分钟 ~ 7 天的静默，期内不评估、不产生事件、不发通知，到期自动恢复或手动取消；**聚合与抑制**：事件按「规则+集群+Topic+消费组」聚合去重并累计次数，根源规则触发时可抑制同集群其它告警通知
9. **Broker/分区级健康** — 实时计算副本不足分区、离线分区、ISR 比例、控制器、各 Broker 的 Leader 分布并落库时序；健康页展示统计卡片 + Leader 分布图 + 异常分区明细表
10. **消费者组重平衡监控** — 消费者组状态/成员数/分配分区数/总积压概览，支持查看单个组的重平衡趋势与成员/分区分配明细

### 消息
7. **消息浏览** — 按Topic消费消息，表格展示 Partition/Offset/Key/Value/Timestamp/Headers
8. **消息生产** — 发送单条/批量100条消息，支持压缩和确认模式配置

### 工具
9. **监控图表** — 节点状态分布饼图、Topic分区排行柱状图、消费者组Lag积压量、Topic生产速率与消费者组消费速率时序折线；支持 **WebSocket 实时推送**（打开「实时推送」开关自动刷新）、**历史趋势回看**（1h/6h/24h 时间范围切换）
10. **集群配置** — 可视化添加/编辑/启用/禁用集群，支持 PLAINTEXT/SSL/SASL/Kerberos；入口：集群门户工具栏「集群配置」（进入监控后需先切换集群返回门户）
11. **Connect监控** — Kafka Connect 连接器管理，支持一个集群关联多个 Connect 实例，查看/创建/删除/暂停/恢复/重启 Connector 与 Task
12. **ACL 管理** — 基于 AdminClient `describeAcls` / `createAcls` / `deleteAcls` 的 Kafka 权限管理：按 Principal / Host / 资源类型（Topic / Group / Cluster / TransactionalId / DelegationToken）/ 资源名 / 操作 / 权限类型组合查询，支持 LITERAL 与 PREFIXED 两种资源匹配模式；可新增 ALLOW / DENY 授权并按条件删除（删除前二次确认）；权限：`acl:view` / `acl:manage`（ADMIN/OPERATOR 全量，VIEWER 仅查看）

### 安全与审计
12. **用户 / 角色 / 审计** — RBAC 多角色权限（内置 `ADMIN`/`OPERATOR`/`VIEWER` + 自定义角色与细粒度权限点，服务端 `@RequirePermission` 强制鉴权，未声明的 `/api` 写请求默认拒绝）；操作审计日志（登录事件与关键写操作，支持条件过滤与 CSV 导出，默认保留 180 天）；登录失败锁定（5 次 / 15 分钟）、修改密码、管理员重置后强制改密

### 巡检报告
- **一键巡检 / 定时巡检**（默认关闭）：生成带评分、结论、建议的「体检报告」，用于日常 / 周期巡检与交付汇报
- **4 维度 29 项巡检**（集群 / Broker / Topic / 消费者组）：加权评分 + 严重项封顶；单项采集失败标记「采集失败」不阻断整体巡检
- **报告详情**：评分环形图 + 维度得分卡片 + 风险项与建议列表 + 指标明细表（当前值 / 阈值 / 状态）
- **报告归档**：落库保留 30 天，支持历史列表与按天汇总；**导出 PDF**（OpenPDF，含中文字体）
- **阈值与定时可配**：巡检项阈值 / 开关页面可配；定时 cron 页面直接编辑（含格式校验）
- 权限：`inspection:view` / `:run` / `:export` / `:config`（ADMIN 全部；OPERATOR view/run/export；VIEWER 仅 view）

### 消费 / 生产量统计
- 按 **小时 / 天** 统计「集群 × Topic × 消费者组」消费条数，与「集群 × Topic」生产条数（基于位点增量推算，非业务计数）
- **统计范围白名单**（按集群配置 Topic，默认不统计任何 Topic），支持「全部 Topic」快捷模式；页面弹窗配置
- **消费量页签**：行=消费者组 / 列=时间点的汇总表（带合计）+ Chart.js 趋势图；**生产量页签**：单 Topic 生产量趋势，辅助展示「活跃生产者数量」（不能归因到具体生产者）
- **生产/消费对比**：同一批时间桶的生产量 / 消费量双线图 + 差值明细，用于判断产销失衡
- **分区拆解**：实时查询各分区起止位点、存量消息、Leader / ISR；指定消费者组时附带已提交位点与积压
- **消费量骤降检测**：最近完整小时 vs 前 3/6/12/24 小时均值，按阈值（默认 50%）与最小基线（默认 100 条/时）判定，支持跨 Topic 扫描并按降幅排序
- **独立 5 分钟采集任务**周期性累加落库（仅落小时表，天由小时 `SUM`），保留 7 天自动清理
- 页面标注口径：消费量=offset 前进量，存在 compaction / 位点重置 / 5 分钟归属误差；生产侧无法归因到具体生产者
- 权限：`consumption:view` / `:config`（ADMIN/OPERATOR 拥有；VIEWER 仅 view）

**数据导出**：消费者组列表、Topic 列表、消息内容支持一键导出 CSV / JSON（各页「导出」下拉菜单）

### 系统
- **用户认证** — 登录/注销（BCrypt加密 + Session JDBC存储）
- **侧边栏** — 4 组 15 项（概览与监控 / 资源与运维 / 消费与消息 / 告警与巡检）；系统管理（集群配置 / 用户 / 角色 / 审计）只在门户提供；固定于视口左侧，内容整栏滚动，**点击菜单跳转后保持原滚动位置**；可折叠为图标模式，悬停显示名称提示
- **多集群切换** — 侧边栏「当前集群 + 切换集群」返回集群门户重新选择

## 技术栈

| 层级 | 技术 |
|------|------|
| 后端框架 | Spring Boot 4.0.6 + Java 17（新增 `common/` 响应封套与异常映射、`metrics/` 指标收口、`event/` 集群变更事件、`service/admin/` AdminCall 与读 module） |
| 数据库 | MySQL 8 + Flyway 迁移 + Spring Data JPA（另含 H2 作为开发环境备用） |
| Session | Spring Session JDBC |
| 安全 | Spring Security Crypto（BCrypt 密码加密） |
| Kafka | Apache Kafka Clients（AdminClient / Consumer / Producer）+ Kafka Streams |
| 前端 | Bootstrap 5.3 + Bootstrap Icons + Chart.js 4.4 + Vanilla JS |
| 模板 | Thymeleaf（多页面布局） |
| 构建 | Maven（含 Docker Compose 支持插件） |

> 说明：`pom.xml` 中还引入了 GraphQL、RestClient/WebClient、MyBatis、Spring Data JDBC 等 Starter 依赖（Spring Initializr 生成时默认添加），当前业务代码未实际使用，保留以便后续扩展；WebSocket Starter 已用于监控图表「实时推送」功能。

> 前端依赖库（Bootstrap CSS/JS、Bootstrap Icons 及图标字体、Chart.js、SockJS、STOMP）已全部下载到 `src/main/resources/static/`，页面通过 `/css/**`、`/js/**` 本地引用，**纯内网无外网环境可正常渲染**。

## 快速开始

### 前置要求
- Java 17+ / Maven 3.6+ / MySQL 8.0+ / Kafka 集群

### 1. 配置数据库
```sql
CREATE DATABASE IF NOT EXISTS kafka_monitor DEFAULT CHARSET utf8mb4;
```
编辑 `application.properties` 中的数据库连接信息。建表与种子数据（角色 / 权限 / 巡检项默认值等）由 **Flyway 启动时自动迁移**（`db/migration`，当前至 `V27`）；如需手工建库，可执行项目根目录的 `database_init.sql`（内容与迁移脚本等价，二者需保持同步）。

### 2. 运行
```bash
mvn clean package -DskipTests
java -jar target/kafkamonitor-0.0.1-SNAPSHOT.jar
```
访问 http://localhost:8080 → 登录后进入「集群选择」门户，先选择（或新建）一个集群再「进入监控」。

### 3. Docker 部署（外部配置数据库）

镜像内不包含数据库连接信息，启动时加载宿主机挂载的配置文件：

```bash
# 1) 准备外部配置（宿主机，不进入镜像）
cp docker/config/application.properties.example docker/config/application.properties
# 编辑该文件，填写 spring.datasource.url / username / password

# 2) 构建镜像
docker build -t kafka-monitor:latest .

# 3) 启动（挂载外部配置目录）
docker run -d --name kafka-monitor -p 8080:8080 \
  -v "$(pwd)/docker/config:/app/config:ro" \
  -e TZ=Asia/Shanghai \
  kafka-monitor:latest
```

- 容器内通过 `SPRING_CONFIG_ADDITIONAL_LOCATION=optional:file:/app/config/` 自动加载 `/app/config/application.properties`，**修改数据库连接后只需重启容器，无需重建镜像**
- 也可用环境变量覆盖（优先级最高）：`SPRING_DATASOURCE_URL` / `SPRING_DATASOURCE_USERNAME` / `SPRING_DATASOURCE_PASSWORD`
- 或直接 `docker compose up -d --build`（`docker-compose.yml` 已配置配置目录挂载 + 健康检查）
- 镜像基于 `eclipse-temurin:17-jre-jammy`，内置 `fonts-noto-cjk`（巡检 PDF 中文无需装字体），以非 root（UID 10001）运行；`docker/config/application.properties` 已加入 `.gitignore`

## 页面路由

| 路由 | 页面 |
|------|------|
| `/page/clusters` | 集群选择门户（登录后首屏，选择集群进入） |
| `/page/overview` | 集群总览（页签：总览 / 节点） |
| `/page/topics` | Topic管理 |
| `/page/consumers` | 消费者组 |
| `/page/producers` | 生产者监控 |
| `/page/performance` | 性能监控 |
| `/page/cluster` | （旧路径，重定向到 `/page/overview?tab=nodes`） |
| `/page/topology` | （旧路径，重定向到集群总览） |
| `/page/broker-health` | Broker健康 |
| `/page/rebalance` | 重平衡监控 |
| `/page/alerts` | 告警中心 |
| `/page/messages` | 消息浏览 |
| `/page/producer` | 消息生产 |
| `/page/monitor` | 监控图表 |
| `/page/connect` | Connect监控 |
| `/page/acl` | ACL 管理（需 `acl:view`） |
| `/page/users` | 用户管理（门户内嵌 `?embed=1`，需 `user:manage`；直达会回到门户对应视图） |
| `/page/roles` | 角色权限（门户内嵌 `?embed=1`，需 `role:manage`；直达会回到门户对应视图） |
| `/page/audit` | 审计日志（门户内嵌 `?embed=1`，需 `audit:view`；直达会回到门户对应视图） |
| `/page/cluster-config` | 集群配置（仅门户工具栏「集群配置」进入，需 `cluster:manage`，无侧边栏） |
| `/page/inspection-report` | 巡检报告（评分 / 明细 / 历史 / PDF / 配置） |
| `/page/consumption-stat` | 消费 / 生产量统计（消费量 / 生产量 / 生产-消费对比；分区拆解、消费量骤降；配置） |

## 前端架构

采用 Thymeleaf 多页面布局：
```
templates/
├── fragments/
│   ├── layout.html      ← 公共布局（CSS + 侧边栏 + Modal + Toast）
│   └── sidebar.html     ← 侧边栏片段（支持 activePage 高亮当前页）
├── pages/
│   ├── clusters.html    ← 集群选择门户（登录后首屏）
│   ├── overview.html    ← 集群总览（页签：总览/节点）
│   ├── topics.html      ← Topic管理
│   ├── consumers.html   ← 消费者组
│   ├── producers.html   ← 生产者监控
│   ├── performance.html ← 性能监控
│   ├── messages.html    ← 消息浏览
│   ├── producer.html    ← 消息生产
│   ├── monitor.html     ← 监控图表
│   ├── broker-health.html ← Broker/分区级健康
│   ├── rebalance.html   ← 消费者组重平衡监控
│   ├── alerts.html      ← 告警中心
│   ├── connect.html     ← Connect监控
│   ├── acl.html         ← ACL 管理
│   ├── cluster-config.html ← 集群配置
│   ├── inspection-report.html ← 巡检报告（评分环形图 / 维度得分 / 风险建议 / 明细 / 历史 / 配置弹窗）
│   ├── consumption-stat.html  ← 消费/生产量统计（页签 / 筛选 / 表格 / 趋势图 / 配置弹窗）
│   ├── users.html       ← 用户管理（系统管理）
│   ├── roles.html       ← 角色权限（系统管理）
│   └── audit.html       ← 审计日志（系统管理）
├── index.html           ← 精简重定向
├── login.html           ← 登录页
└── static/
    ├── js/
    │   ├── app.js        ← 前端主逻辑（含 WebSocket 实时推送、趋势回看、导出）
    │   ├── shared/       ← 共享层（原生 ES module，不引入打包器）
    │   │   ├── cluster-context.js ← 集群选择上下文（getStoredCluster/currentCluster/requireCluster 等）
    │   │   ├── http-request.js    ← 统一 HTTP 请求（15s 超时、403 Toast、{success,data,error}）
    │   │   └── compat.js          ← 兼容桥，仅挂 window.kafkamonitor，不覆盖 app.js 全局符号
    │   ├── sockjs.min.js ← WebSocket 客户端库（本地，无需 CDN）
    │   └── stomp.min.js  ← STOMP 客户端库（本地，无需 CDN）
    └── css/
        └── style.css
```

> 前端渐进迁移：`layout.html` 在 `app.js` 之后新增一个 `type="module"` 的 `compat.js` 入口；`broker-health.html` 已首个迁为 ES module（直接 import 共享层），其余含内联脚本的页面仍用原全局函数、按页面逐步迁移，`app.js` 保持完全不动。共享层测试放在 `src/test/javascript/`，用 Node 内置 `node --test` 运行（无需 npm 依赖）。

## API接口

### 集群 & 节点
| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/clusters` | 获取所有集群（含禁用；含凭据，需 `cluster:manage`） |
| GET | `/api/clusters/enabled` | 获取已启用集群（登录可读，已脱敏：不含 SASL / SSL 凭据） |
| GET | `/api/clusters/name/{name}` | 按名称查询集群（含凭据，需 `cluster:manage`） |
| POST | `/api/clusters` | 添加集群（需 `cluster:manage`） |
| PUT | `/api/clusters/{id}` | 更新集群（需 `cluster:manage`） |
| DELETE | `/api/clusters/{id}` | 删除集群（需 `cluster:manage`） |
| PATCH | `/api/clusters/{id}/toggle` | 启用/禁用（需 `cluster:manage`） |
| GET | `/api/kafka/{name}/brokers` | 节点列表 |
| POST | `/api/kafka/{name}/brokers/{id}/config` | 更新 Broker 配置 |

### Topic
| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/kafka/{name}/topics` | Topic列表（`includeInternal` 可选参数） |
| GET | `/api/kafka/{name}/topic-names` | 名称列表（下拉框用，从 MySQL 读取） |
| GET | `/api/kafka/{name}/topics/{t}` | Topic详情 |
| POST | `/api/kafka/{name}/topics` | 创建Topic |
| POST | `/api/kafka/{name}/topics/batch` | 批量创建Topic |
| DELETE | `/api/kafka/{name}/topics/{t}` | 删除Topic |
| POST | `/api/kafka/{name}/topics/{t}/partitions` | 增加分区 |
| POST | `/api/kafka/{name}/topics/batch-delete` | 批量删除 Topic（逐个执行并返回明细；需 `topic:delete`） |
| POST | `/api/kafka/{name}/topics/partitions/batch` | 批量扩分区（每个增加 N 个 / 统一扩到 N 个；需 `topic:alter`） |
| POST | `/api/kafka/{name}/topics/{t}/delete-records?preview=` | 按位点截断消息（保留最近 N 条 / 按时间 / 逐分区指定位点） |
| GET | `/api/kafka/{name}/topics/{t}/configs` | Topic 配置明细（值/来源/是否默认/只读/敏感） |
| PUT | `/api/kafka/{name}/topics/configs` | 批量修改 Topic 配置（`{topics:[], configs:{name:value}}`，值为空=恢复默认；需 `topic:alter`） |

### 消费者组
| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/kafka/{name}/consumer-groups` | 列表 |
| GET | `/api/kafka/{name}/consumer-groups/{g}` | 详情 |
| GET | `/api/kafka/{name}/consumer-groups/{g}/stats` | 统计（消息总量/已提交/积压/分区/成员数） |
| POST | `/api/kafka/{name}/consumer-groups/{g}/offsets/reset?preview=` | 重置消费位点（EARLIEST/LATEST/OFFSET/TIMESTAMP） |
| DELETE | `/api/kafka/{name}/consumer-groups/{g}` | 删除消费者组（要求组内无活跃成员） |
| GET | `/api/kafka/{name}/export?type=consumer-groups\|topics\|messages&format=csv\|json` | 数据导出 |

### 运维操作（分区副本 / Leader）
| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/api/kafka/{name}/partitions/reassign?preview=` | 副本重分配（BALANCE 自动均衡 / MANUAL 手动指定） |
| GET | `/api/kafka/{name}/partitions/reassignments` | 进行中的重分配任务（异步进度） |
| POST | `/api/kafka/{name}/partitions/elect-leaders` | Leader 选举（PREFERRED 优选 / UNCLEAN 强制） |

### 实时监控（WebSocket）
| 端点 | 说明 |
|------|------|
| `STOMP` `/ws-monitor`（SockJS） | WebSocket 连接入口 |
| 订阅 `/topic/monitor/{clusterName}` | 每 30s 推送监控概览 + 消费者组 Lag 快照（仅在有会话订阅时推送） |
| 客户端库 | 本地 `/js/sockjs.min.js`、`/js/stomp.min.js`（无需外网 CDN） |

### 消息
| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/api/kafka/{name}/consume` | 消费消息 |
| POST | `/api/kafka/{name}/consume/from-offset` | 从指定分区/offset 消费 |
| POST | `/api/kafka/{name}/produce` | 发送单条消息 |
| POST | `/api/kafka/{name}/produce/batch` | 批量发送消息 |

### 监控
| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/kafka/{name}/monitor/overview` | 集群概览 |
| GET | `/api/kafka/{name}/monitor/consumer-lag` | 消费者Lag |
| GET | `/api/kafka/{name}/monitor/timeseries` | 时序指标（单指标） |
| GET | `/api/kafka/{name}/monitor/timeseries/multi` | 多指标时序（共用统一时间轴） |
| GET | `/api/kafka/{name}/monitor/performance` | 性能指标（实时） |
| GET | `/api/kafka/{name}/topology` | Topic/消费者组拓扑数据（分区、总/已消费/未消费偏移量） |
| GET | `/api/kafka/{name}/producers` | 生产者监控概览（各 Topic 消息总量与生产速率） |
| GET | `/api/kafka/{name}/producers/{t}` | 指定 Topic 的活跃生产者（幂等/事务） |

### Connect（Kafka Connect）
一个 Kafka 集群可关联多个 Connect 实例，通过 `clusterName + connectName` 组合定位（同一 Kafka 集群下允许 connectName 重名，跨集群独立）。

**Connect 实例管理**：
| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/kafka/{clusterName}/connect-clusters` | 列出集群的 Connect 实例 |
| POST | `/api/kafka/{clusterName}/connect-clusters` | 创建 Connect 实例 |
| PUT | `/api/connect-clusters/{id}` | 更新 Connect 实例 |
| DELETE | `/api/connect-clusters/{id}` | 删除 Connect 实例 |

**Connector 管理**：
| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/kafka/{clusterName}/connect/{connectName}/connectors` | Connector 列表（含状态） |
| GET | `/api/kafka/{clusterName}/connect/{connectName}/connectors/{c}` | Connector 详情 |
| POST | `/api/kafka/{clusterName}/connect/{connectName}/connectors` | 创建 Connector |
| PUT | `/api/kafka/{clusterName}/connect/{connectName}/connectors/{c}/config` | 更新 Connector 配置（完整覆盖） |
| DELETE | `/api/kafka/{clusterName}/connect/{connectName}/connectors/{c}` | 删除 Connector |
| PUT | `/api/kafka/{clusterName}/connect/{connectName}/connectors/{c}/pause` | 暂停 Connector |
| PUT | `/api/kafka/{clusterName}/connect/{connectName}/connectors/{c}/resume` | 恢复 Connector |
| POST | `/api/kafka/{clusterName}/connect/{connectName}/connectors/{c}/restart` | 重启 Connector |
| POST | `/api/kafka/{clusterName}/connect/{connectName}/connectors/{c}/tasks/{id}/restart` | 重启 Task |
| GET | `/api/kafka/{clusterName}/connect/{connectName}/connector-plugins` | 可用插件列表 |
| GET | `/api/kafka/{clusterName}/connect/{connectName}/test` | 测试 Connect 连接 |

### 巡检报告
| 方法 | 路径 | 说明 | 权限 |
|------|------|------|------|
| POST | `/api/inspection/run?cluster=&range=REALTIME` | 立即巡检并归档 | `inspection:run` |
| GET | `/api/inspection/reports?cluster=&date=&page=&size=` | 历史报告分页列表 | `inspection:view` |
| GET | `/api/inspection/reports/daily-summary?cluster=&date=` | 当天报告汇总 | `inspection:view` |
| GET | `/api/inspection/reports/{id}` | 报告详情 | `inspection:view` |
| GET | `/api/inspection/reports/{id}/export` | 导出 PDF（直接下载） | `inspection:export` |
| DELETE | `/api/inspection/reports/{id}` | 删除报告 | `inspection:run` |
| GET | `/api/inspection/config` | 巡检项配置（阈值/开关） | `inspection:view` |
| PUT | `/api/inspection/config` | 批量更新巡检项配置 | `inspection:config` |
| GET | `/api/inspection/schedule` | 定时巡检配置（开关/cron/保留期） | `inspection:view` |
| PUT | `/api/inspection/schedule` | 更新定时巡检配置（cron 校验） | `inspection:config` |

### 消费 / 生产量统计
| 方法 | 路径 | 说明 | 权限 |
|------|------|------|------|
| GET | `/api/consumption/stat?cluster=&topic=&type=CONSUME\|PRODUCE&granularity=HOUR\|DAY&range={桶数}&group=` | 统计查询（含汇总合计、序列、活跃生产者均值） | `consumption:view` |
| GET | `/api/consumption/config?cluster=` | 查询统计范围配置（SPECIFIED / ALL） | `consumption:view` |
| PUT | `/api/consumption/config` | 覆盖式更新统计范围配置（白名单 / 全部） | `consumption:config` |
| GET | `/api/consumption/topics?cluster=` | 候选 Topic（candidates）+ 已配置（statTopics） | `consumption:view` |
| GET | `/api/consumption/compare?cluster=&topic=&granularity=&range=&group=` | 生产量 / 消费量对比（同批时间桶 + 各自合计） | `consumption:view` |
| GET | `/api/consumption/partitions?cluster=&topic=&group=` | 分区实时位点快照（可选附已提交位点与积压） | `consumption:view` |
| GET | `/api/consumption/drops?cluster=&topic=&group=&hours=&threshold=&minBaseline=` | 消费量骤降检测（命中项 + 全量判定） | `consumption:view` |

### ACL 管理
| 方法 | 路径 | 说明 | 权限 |
|------|------|------|------|
| GET | `/api/kafka/{name}/acls?principal=&host=&resourceType=&resourceName=&patternType=&operation=&permissionType=` | 条件查询（参数均可省略，为空即 ANY） | `acl:view` |
| POST | `/api/kafka/{name}/acls` | 新增 ACL（body：resourceType / resourceName / patternType / principal / host / operation / permissionType） | `acl:manage` |
| DELETE | `/api/kafka/{name}/acls?principal=&host=&resourceType=&resourceName=&patternType=&operation=&permissionType=` | 按条件删除，返回删除条数 | `acl:manage` |

### 认证
| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/api/auth/login` | 登录 |
| GET | `/api/auth/user` | 当前用户 |
| POST | `/api/auth/logout` | 注销 |

## 数据库表

| 表名 | 说明 | Flyway |
|------|------|--------|
| `kafka_cluster` | 集群配置 | V1（V7 新增 connect_url） |
| `sys_user` | 系统用户 | V2 |
| `spring_session` | HTTP Session | V3 |
| `broker_node` | 节点信息 | V4 |
| `topic_record` | Topic缓存 | V5 |
| `metrics_snapshot` | 指标快照 | V6 |
| `connect_cluster` | Connect 实例 | V8 |
| `inspection_report` | 巡检报告（评分/结论/建议/明细） | V16 |
| `inspection_item` | 巡检报告项明细 | V16 |
| `inspection_item_config` | 巡检项阈值/开关/严重级别配置 | V17 |
| `inspection_setting` | 巡检设置（定时开关/cron/保留期） | V17 |
| `consumer_stat_topic` | 消费/生产统计范围白名单 | V19 |
| `consumer_offset_baseline` | 消费位点基线 | V19 |
| `consumer_hourly_stat` | 消费量小时统计 | V19 |
| `topic_offset_baseline` | 生产位点基线 | V19 |
| `produce_hourly_stat` | 生产量小时统计 | V19 |
| `alert_rule` | 告警规则 | V10 |
| `alert_notification_config` | 告警通知渠道 | V11 |
| `alert_event` | 告警事件（V13 新增 read_flag） | V12 |
| `sys_role` | 角色 | V14 |
| `sys_permission` | 权限点 | V14（V18/V20/V22 追加种子） |
| `sys_role_permission` | 角色-权限关联 | V14 |
| `sys_user_role` | 用户-角色关联 | V14 |
| `audit_log` | 操作审计日志 | V15 |

> Flyway 已生效：`pom.xml` 引入 `flyway-core` + `flyway-mysql`，`application.properties` 配置 `spring.flyway.enabled=true` / `baseline-on-migrate=true` / `locations=classpath:db/migration`，启动时自动执行未应用的脚本。项目根目录 `database_init.sql` 为等价的手动初始化脚本（含建表与权限种子），二者需保持同步。

## 注意事项

1. AdminClient 超时默认值：API 超时 15 秒、请求超时 10 秒、连接超时 5 秒、重试 2 次（防止离线节点无限阻塞）
2. 消息浏览/生产 Topic 下拉框从 MySQL 读取
3. Kafka 离线时 Topic 列表回退到 MySQL 缓存
4. 集群配置优先从数据库读取，配置文件兜底
5. 首次使用需在「集群配置」页面添加并启用集群
6. `dto` 包中的 `ConnectorInfo` / `ConnectorPluginInfo` / `TaskInfo` 已用于 Kafka Connect 接口（`KafkaConnectService` / `KafkaConnectController`）
7. ACL 管理需 Broker 配置 `authorizer.class.name` 才会生效；未配置时页面提示「集群未启用 ACL 授权」
8. JAAS 配置框只填等号右侧的值（含 `ScramLoginModule` 类名、用户名/密码、结尾分号），**不要填 `sasl.jaas.config=` 前缀**；服务端会自动剥离误粘贴的前缀，编辑时留空不覆盖已有凭据
9. 业务错误统一返回 HTTP 200 + `success:false`（`error` 取最底层 cause），仅 `ResponseStatusException` 保留 400/404/500 等状态码；前端按 `success` / `error` / `message` 判断，不依赖业务失败的 HTTP 状态

## 许可证

MIT License
