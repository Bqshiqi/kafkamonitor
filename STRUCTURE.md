# Kafka Monitor 项目结构

## 完整目录树

```
kafkamonitor/
│
├── src/
│   ├── main/
│   │   ├── java/cn/com/cintel/kafkamonitor/
│   │   │   ├── KafkamonitorApplication.java          # Spring Boot主启动类
│   │   │   │
│   │   │   ├── config/                                # 配置类
│   │   │   │   ├── KafkaClusterConfig.java           # Kafka集群配置
│   │   │   │   ├── LoginInterceptor.java             # 登录拦截器
│   │   │   │   ├── WebMvcConfig.java                 # Web MVC配置
│   │   │   │   └── WebSocketConfig.java             # WebSocket STOMP 配置
│   │   │   │
│   │   │   ├── controller/                            # 控制器
│   │   │   │   ├── AuthController.java               # 认证（登录/锁定/改密/当前用户）
│   │   │   │   ├── UserController.java               # 用户管理（RBAC）
│   │   │   │   ├── RoleController.java               # 角色与权限管理（RBAC）
│   │   │   │   ├── AuditLogController.java           # 审计日志查询/导出
│   │   │   │   ├── KafkaClusterController.java       # 集群CRUD
│   │   │   │   ├── KafkaController.java              # Kafka REST API
│   │   │   │   ├── KafkaConnectController.java       # Kafka Connect REST API
│   │   │   │   ├── ExportController.java             # 数据导出(CSV/JSON)
│   │   │   │   └── PageController.java               # 页面路由
│   │   │   │
│   │   │   ├── dto/                                   # 数据传输对象
│   │   │   │   ├── BrokerInfo.java                   # Broker DTO
│   │   │   │   ├── ConsumerGroupInfo.java            # 消费者组DTO
│   │   │   │   ├── MessageInfo.java                  # 消息DTO
│   │   │   │   ├── TopicInfo.java                    # Topic DTO
│   │   │   │   ├── ConnectorInfo.java                # Kafka Connect 连接器DTO
│   │   │   │   ├── ConnectorPluginInfo.java          # Connect 插件DTO
│   │   │   │   └── TaskInfo.java                     # Connect 任务DTO
│   │   │   │
│   │   │   ├── entity/                                # JPA实体
│   │   │   │   ├── BrokerNode.java                   # 节点实体
│   │   │   │   ├── KafkaCluster.java                 # 集群实体
│   │   │   │   ├── ConnectCluster.java               # Connect 实例实体
│   │   │   │   ├── MetricsSnapshot.java              # 指标快照实体
│   │   │   │   ├── TopicRecord.java                  # Topic实体
│   │   │   │   ├── User.java                         # 用户实体（含登录安全字段）
│   │   │   │   ├── Role.java                         # 角色实体
│   │   │   │   ├── Permission.java                   # 权限实体
│   │   │   │   ├── RolePermission.java               # 角色-权限关联
│   │   │   │   ├── UserRole.java                     # 用户-角色关联
│   │   │   │   └── AuditLog.java                     # 审计日志实体
│   │   │   │
│   │   │   ├── repository/                            # JPA仓库
│   │   │   │   ├── BrokerNodeRepository.java
│   │   │   │   ├── ConnectClusterRepository.java
│   │   │   │   ├── KafkaClusterRepository.java
│   │   │   │   ├── MetricsSnapshotRepository.java    # 指标快照仓库
│   │   │   │   ├── TopicRecordRepository.java
│   │   │   │   ├── UserRepository.java
│   │   │   │   ├── RoleRepository.java               # 角色
│   │   │   │   ├── PermissionRepository.java         # 权限
│   │   │   │   ├── RolePermissionRepository.java     # 角色-权限
│   │   │   │   ├── UserRoleRepository.java           # 用户-角色
│   │   │   │   └── AuditLogRepository.java           # 审计日志
│   │   │   │
│   │   │   ├── service/                               # 服务层
│   │   │   │   ├── KafkaAdminService.java            # AdminClient管理+超时
│   │   │   │   ├── KafkaClusterManager.java          # 核心：节点/Topic/消费者组/性能指标/运维操作(位点重置·截断·重分配·选举·删除组)
│   │   │   │   ├── KafkaClusterService.java          # 集群CRUD业务
│   │   │   │   ├── KafkaConnectService.java          # Kafka Connect REST API 代理
│   │   │   │   ├── ConnectClusterService.java        # Connect 实例管理（一对多）
│   │   │   │   ├── KafkaMessageService.java          # 消息收发
│   │   │   │   ├── MetricsCollectorService.java      # 定时指标采集
│   │   │   │   └── MonitorWebSocketService.java      # 监控数据实时推送(15s)
│   │   │   │
│   │   │   └── security/                              # 权限与审计（RBAC）
│   │   │       ├── PermCodes.java                    # 权限编码常量
│   │   │       ├── RequirePermission.java            # 权限注解
│   │   │       ├── PermissionService.java            # 用户→角色→权限解析
│   │   │       ├── PermissionInterceptor.java        # 权限拦截器（写接口默认拒绝）
│   │   │       ├── Audit.java                        # 审计注解
│   │   │       ├── AuditService.java                 # 审计写入 + 过期清理
│   │   │       └── AuditAspect.java                  # 审计切面
│   │   │
│   │   └── resources/
│   │       ├── db/migration/                          # Flyway迁移脚本
│   │       │   ├── V1__Create_kafka_cluster_table.sql
│   │       │   ├── V2__Create_user_table.sql
│   │       │   ├── V3__Create_spring_session_table.sql
│   │       │   ├── V4__Create_broker_node_table.sql
│   │       │   ├── V5__Create_topic_record_table.sql
│   │       │   ├── V6__Create_metrics_snapshot_table.sql
│   │       │   ├── V7__Add_connect_url_to_cluster.sql
│   │       │   ├── V8__Create_connect_cluster_table.sql
│   │       │   ├── V9__Relax_connect_name_unique_constraint.sql
│   │       │   ├── V10__Create_alert_rule_table.sql
│   │       │   ├── V11__Create_alert_notification_config_table.sql
│   │       │   ├── V12__Create_alert_event_table.sql
│   │       │   ├── V13__Add_alert_event_read_flag.sql
│   │       │   ├── V14__create_rbac_tables.sql        # RBAC 角色/权限 + 用户安全字段
│   │       │   └── V15__create_audit_log_table.sql    # 操作审计日志
│   │       ├── templates/
│   │       │   ├── fragments/
│   │       │   │   ├── layout.html                   # 公共布局（CSS + 侧边栏 + Modal）
│   │       │   │   └── sidebar.html                  # 侧边栏片段（支持activePage高亮）
│   │       │   ├── pages/
│   │       │   │   ├── clusters.html                 # 集群选择门户（登录后首屏）
│   │       │   │   ├── overview.html                 # 集群总览（页签：总览/节点）
│   │       │   │   ├── topics.html                   # Topic管理（含分区运维）
│   │       │   │   ├── consumers.html                # 消费者组（含位点重置/删除）
│   │       │   │   ├── producers.html                # 生产者监控
│   │       │   │   ├── performance.html              # 性能监控
│   │       │   │   ├── messages.html                 # 消息浏览
│   │       │   │   ├── producer.html                 # 消息生产
│   │       │   │   ├── monitor.html                  # 监控图表
│   │       │   │   ├── broker-health.html            # Broker/分区级健康
│   │       │   │   ├── rebalance.html                # 消费者组重平衡
│   │       │   │   ├── alerts.html                   # 告警与通知
│   │       │   │   ├── cluster-config.html           # 集群配置（经门户进入）
│   │       │   │   ├── connect.html                  # Connect监控
│   │       │   │   ├── users.html                    # 用户管理（系统管理）
│   │       │   │   ├── roles.html                    # 角色权限（系统管理）
│   │       │   │   └── audit.html                    # 审计日志（系统管理）
│   │       │   ├── index.html                        # 精简重定向页
│   │       │   └── login.html                        # 登录页
│   │       ├── static/                               # 静态资源（全部本地引入，无外网依赖）
│   │       │   ├── css/bootstrap.min.css             # Bootstrap 5.3.0 样式
│   │       │   ├── css/bootstrap-icons.css           # Bootstrap Icons 图标样式
│   │       │   ├── css/fonts/bootstrap-icons.woff2   # 图标字体（woff2）
│   │       │   ├── css/fonts/bootstrap-icons.woff    # 图标字体（woff 回退）
│   │       │   ├── js/app.js                         # 前端主逻辑
│   │       │   ├── js/bootstrap.bundle.min.js        # Bootstrap JS（含 Popper）
│   │       │   ├── js/chart.umd.min.js               # Chart.js 4.4.0
│   │       │   ├── js/sockjs.min.js                  # WebSocket 客户端库
│   │       │   └── js/stomp.min.js                   # STOMP 客户端库
│   │       ├── graphql/                              # GraphQL schema（预留，当前为空）
│   │       └── application.properties                # 应用配置
│   │
│   └── test/
│       └── java/cn/com/cintel/kafkamonitor/
│           ├── KafkamonitorApplicationTests.java
│           └── TemplateRenderSmokeTest.java          # 页面模板渲染冒烟测试
│
├── pom.xml
├── README.md / STRUCTURE.md / PROJECT_SUMMARY.md
├── CONFIGURATION.md / CLUSTER_CONFIG_GUIDE.md / USAGE_GUIDE.md
├── HELP.md                                          # Spring Initializr 自动生成的入门文档
├── database_init.sql                                # 手动建表脚本（含示例数据）
├── Dockerfile / docker-compose.yml                  # 应用容器化 + Kafka/Zookeeper 编排
└── compose.yaml                                     # Spring Initializr 默认模板（Redis，未使用）
```

## 核心文件说明

### 后端 Java

| 文件 | 职责 |
|------|------|
| `KafkaAdminService` | AdminClient 缓存管理，构建 Properties，超时配置 |
| `KafkaClusterManager` | 集群节点/Topic/消费者组/性能指标核心逻辑，以及运维操作（消费位点重置、按位点截断消息、副本重分配、Leader 选举、删除消费者组） |
| `KafkaClusterService` | 集群配置 CRUD |
| `KafkaMessageService` | 消息消费/生产 |
| `MetricsCollectorService` | 每30秒采集指标快照到 MySQL（Lag、在线状态、Topic/消费者组速率、性能指标等） |
| `MetricsSnapshotRepository` | 指标时序数据查询、去重、过期清理 |
| `PermissionService` / `PermissionInterceptor` | RBAC 权限解析（用户→角色→权限）与写接口强制鉴权（未标注的写请求默认拒绝） |
| `AuditService` / `AuditAspect` | 审计日志写入（含 IP/UA/脱敏）、过期清理与 `@Audit` 切面 |

### 前端

| 文件 | 职责 |
|------|------|
| `fragments/layout.html` | Thymeleaf 布局模板，公共 `<head>`、CSS、侧边栏占位、Bootstrap Modal、Toast |
| `fragments/sidebar.html` | 侧边栏片段，接收 `activePage` 参数高亮当前页，支持折叠（图标+悬浮文字） |
| `pages/*.html` | 17 个功能页面（监控侧边栏 12 个 + 系统管理 3 个 + 门户与集群配置页），通过 `th:replace` 注入到布局模板 |
| `app.js` | Vanilla JS：AJAX 请求、DOM 操作、Chart.js 图表、侧边栏折叠、页面路由初始化；含监控页 WebSocket 实时推送、历史趋势回看、数据导出、分区运维弹窗逻辑（位点重置 / 截断 / 重分配 / 选举）、权限感知（`can()` / `[data-perm]` / 403 提示）与修改密码；拓扑图 SVG 渲染函数已保留但当前无页面入口 |
| `static/css/`、`static/js/` | 前端依赖库全部本地化（Bootstrap 5.3.0、Bootstrap Icons 及字体、Chart.js 4.4.0、SockJS、STOMP），部署环境无需外网 |

### 数据库迁移脚本

| 版本 | 表名 | 说明 |
|------|------|------|
| V1 | `kafka_cluster` | 集群配置 |
| V2 | `sys_user` | 系统用户 |
| V3 | `spring_session` | HTTP Session JDBC 存储 |
| V4 | `broker_node` | 节点信息缓存 |
| V5 | `topic_record` | Topic 信息缓存 |
| V6 | `metrics_snapshot` | 监控指标快照（consumer_lag, broker_active, topic_msg_rate, group_msg_rate 等） |
| V7 | `kafka_cluster.connect_url` | 新增 Kafka Connect REST 地址字段 |
| V8 | `connect_cluster` | Connect 实例表（一个集群可关联多个 Connect） |
| V9 | `connect_cluster` | 调整唯一约束为 `(cluster_name, connect_name)` 组合唯一，跨集群允许重名 |

## 页面架构

采用 Thymeleaf 布局 + 片段模式：

```
pages/cluster.html ──→  th:replace="~{fragments/layout :: layout(...)}"
                                   │
                      fragments/layout.html (公共模板)
                                   │
              ┌────────────────────┼────────────────────┐
              ▼                    ▼                    ▼
       fragments/sidebar    ${content}            Modal + Toast
       (th:replace)       (动态内容)           (共享组件)
```

## 数据流

### 获取 Topic 列表
```
用户点击「Topic管理」→ 导航到 /page/topics
    → initPage() → loadTopics()
    → GET /api/kafka/{cluster}/topics
    → KafkaClusterManager.listTopics()
    → AdminClient.listTopics() → 渲染表格
```

### 发送消息
```
填写表单 → 点击「发送单条」→ produceMessage()
    → 校验 Topic/Value → ensureClustersLoaded()
    → POST /api/kafka/{cluster}/produce
    → KafkaMessageService.produceMessage()
    → Producer.send() → 显示成功/失败 Toast
```

## 扩展点

- **新页面**: 在 `pages/` 创建 HTML → `PageController` 添加 `@GetMapping` → `initPage` 添加路由匹配 → `fragments/sidebar.html` 添加导航项
- **新 API**: `KafkaController` 添加端点 → `KafkaClusterManager` 实现逻辑 → `app.js` 调用
- **新认证协议**: `KafkaAdminService.buildAdminProperties()` 添加配置项
