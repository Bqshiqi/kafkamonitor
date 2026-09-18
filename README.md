# Kafka Monitor - Kafka集群监控系统

一个功能完整的Kafka监控和管理系统，基于Spring Boot开发，提供Web界面进行Kafka集群的全面管理。

## 功能特性

### 集群接入
0. **集群选择门户** — 登录后先进入集群门户（`/page/clusters`），卡片选择集群「进入监控」；进入后系统**只展示该集群的监控数据**，侧边栏「切换集群」可返回门户；门户同时支持新建/编辑/启停/删除集群，集群管理**只在门户提供**（进入监控后侧边栏不再出现集群配置）

### 监控
1. **集群总览（总览 / 节点 两个页签）** — 进入集群后的默认落地页：**总览**展示集群标签（Broker 地址/协议/集群 ID/控制器/分区/副本/ISR/Rack/消费者组/速率/Connect）+ Broker 在线、Topic 数、总积压、副本不足/离线分区、活跃告警；**节点**为集群节点列表（节点总数/在线/离线统计卡片 + Broker 明细表，原「集群节点」页已并入）。页签懒加载、支持 `?tab=` 深链
2. **Topic管理** — 查看/创建/删除Topic，查看分区详情和配置信息；**分区运维**：扩容分区、按位点截断消息（保留最近 N 条 / 按时间点 / 逐分区指定位点）、副本重分配（自动均衡 / 手动指定）、Leader 选举（优选 / 强制）；支持导出 CSV/JSON
3. **消费者组管理** — 查看消费者组，展开行内详情（成员列表 + Offsets合并表格），查看消费统计；**重置消费位点**（earliest / latest / 指定 offset / 按时间点，先预览后执行）与**删除消费者组**
5. **生产者监控** — 按 Topic 统计消息总量与**生产速率（条/分钟）**：速率排行 Top 10、速率趋势（活跃度 Top 12）、明细表格（最新/平均速率、窗口内新增、最后活跃时间、生产中/空闲），并可查看 Topic 的**活跃生产者**（producerId / epoch / lastSequence / 最后写入时间 / 事务起始位点，仅幂等与事务生产者会上报）；支持时间范围切换与自动刷新
6. **性能监控** — 消息写入/读取速率（条/分钟，基于位点差值统计）、请求速率、平均/最大延迟、IO等待率（6 个实时统计卡片）；3 张历史趋势图（读写速率对比、请求延迟、连接与 IO 效率双轴图）与 1 张时序图（消费者组 Lag 积压趋势）共用统一时间轴，支持时间范围切换（1/6/12/24 小时）与自动刷新（20 秒）

### 告警与诊断
7. **集群总览为侧边栏首项** — 侧边栏「集群总览」固定在最上方，是进入集群后的默认落地页；页面内的「节点」页签承接原「集群节点」页面（「拓扑图」页已下线）
8. **告警与通知** — 可配置告警规则（8 类指标 + 阈值 + 持续时长 + 严重级别，**规则与事件均按当前集群展示**：集群专属规则 + 适用于全部集群的规则），命中后生成事件并通过站内通知 / Webhook（钉钉/企业微信/Slack/自定义）/ 邮件推送；全部页面每 30 秒全局轮询弹出 Toast 提示
9. **Broker/分区级健康** — 实时计算副本不足分区、离线分区、ISR 比例、控制器、各 Broker 的 Leader 分布并落库时序；健康页展示统计卡片 + Leader 分布图 + 异常分区明细表
10. **消费者组重平衡监控** — 消费者组状态/成员数/分配分区数/总积压概览，支持查看单个组的重平衡趋势与成员/分区分配明细

### 消息
7. **消息浏览** — 按Topic消费消息，表格展示 Partition/Offset/Key/Value/Timestamp/Headers
8. **消息生产** — 发送单条/批量100条消息，支持压缩和确认模式配置

### 工具
9. **监控图表** — 节点状态分布饼图、Topic分区排行柱状图、消费者组Lag积压量、Topic生产速率与消费者组消费速率时序折线；支持 **WebSocket 实时推送**（打开「实时推送」开关自动刷新）、**历史趋势回看**（1h/6h/24h 时间范围切换）
10. **集群配置** — 可视化添加/编辑/启用/禁用集群，支持 PLAINTEXT/SSL/SASL/Kerberos
11. **Connect监控** — Kafka Connect 连接器管理，支持一个集群关联多个 Connect 实例，查看/创建/删除/暂停/恢复/重启 Connector 与 Task

### 安全与审计
12. **用户 / 角色 / 审计** — RBAC 多角色权限（内置 `ADMIN`/`OPERATOR`/`VIEWER` + 自定义角色与细粒度权限点，服务端 `@RequirePermission` 强制鉴权，未声明的 `/api` 写请求默认拒绝）；操作审计日志（登录事件与关键写操作，支持条件过滤与 CSV 导出，默认保留 180 天）；登录失败锁定（5 次 / 15 分钟）、修改密码、管理员重置后强制改密

**数据导出**：消费者组列表、Topic 列表、消息内容支持一键导出 CSV / JSON（各页「导出」下拉菜单）

### 系统
- **用户认证** — 登录/注销（BCrypt加密 + Session JDBC存储）
- **侧边栏折叠** — 折叠后仅显示图标，鼠标悬停显示名称提示
- **多集群切换** — 侧边栏下拉框动态切换目标集群

## 技术栈

| 层级 | 技术 |
|------|------|
| 后端框架 | Spring Boot 4.0.6 + Java 17 |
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
编辑 `application.properties` 中的数据库连接信息，Flyway 启动时自动建表。

### 2. 运行
```bash
mvn clean package -DskipTests
java -jar target/kafkamonitor-0.0.1-SNAPSHOT.jar
```
访问 http://localhost:8080 → 登录后进入「集群选择」门户，先选择（或新建）一个集群再「进入监控」。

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
| `/page/users` | 用户管理（系统管理，需 `user:manage`） |
| `/page/roles` | 角色权限（系统管理，需 `role:manage`） |
| `/page/audit` | 审计日志（系统管理，需 `audit:view`） |
| `/page/cluster-config` | 集群管理（仅从门户「集群管理」进入，无侧边栏） |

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
│   ├── cluster-config.html ← 集群配置
│   ├── connect.html     ← Connect监控
│   ├── users.html       ← 用户管理（系统管理）
│   ├── roles.html       ← 角色权限（系统管理）
│   └── audit.html       ← 审计日志（系统管理）
├── index.html           ← 精简重定向
├── login.html           ← 登录页
└── static/
    ├── js/
    │   ├── app.js        ← 前端主逻辑（含 WebSocket 实时推送、趋势回看、导出）
    │   ├── sockjs.min.js ← WebSocket 客户端库（本地，无需 CDN）
    │   └── stomp.min.js  ← STOMP 客户端库（本地，无需 CDN）
    └── css/
        └── style.css
```

## API接口

### 集群 & 节点
| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/clusters` | 获取所有集群（含禁用） |
| GET | `/api/clusters/enabled` | 获取已启用集群 |
| GET | `/api/clusters/name/{name}` | 按名称查询集群 |
| POST | `/api/clusters` | 添加集群 |
| PUT | `/api/clusters/{id}` | 更新集群 |
| DELETE | `/api/clusters/{id}` | 删除集群 |
| PATCH | `/api/clusters/{id}/toggle` | 启用/禁用 |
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
| POST | `/api/kafka/{name}/topics/{t}/delete-records?preview=` | 按位点截断消息（保留最近 N 条 / 按时间 / 逐分区指定位点） |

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
| 订阅 `/topic/monitor/{clusterName}` | 每 15s 推送监控概览 + 消费者组 Lag 快照 |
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

## 注意事项

1. AdminClient 超时默认值：API 超时 15 秒、请求超时 10 秒、连接超时 5 秒、重试 2 次（防止离线节点无限阻塞）
2. 消息浏览/生产 Topic 下拉框从 MySQL 读取
3. Kafka 离线时 Topic 列表回退到 MySQL 缓存
4. 集群配置优先从数据库读取，配置文件兜底
5. 首次使用需在「集群配置」页面添加并启用集群
6. `dto` 包中的 `ConnectorInfo` / `ConnectorPluginInfo` / `TaskInfo` 为 Kafka Connect 预留 DTO，当前版本尚未接入 Connect REST API

## 许可证

MIT License
