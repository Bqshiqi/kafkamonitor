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
│   │   │   ├── common/                                # 统一响应与异常映射
│   │   │   │   ├── ApiResult.java                    # JSON 响应封套（静态工厂 + with() 平铺顶层键）
│   │   │   │   └── GlobalExceptionHandler.java       # @RestControllerAdvice，业务异常 200 + success:false
│   │   │   │
│   │   │   ├── config/                                # 配置类
│   │   │   │   ├── ClusterConnectionConfig.java      # 统一连接配置解析（DB 优先 + 配置兜底，按角色派生 Properties）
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
│   │   │   │   ├── KafkaAclController.java           # Kafka ACL 查询/新增/删除
│   │   │   │   ├── ExportController.java             # 数据导出(CSV/JSON)
│   │   │   │   ├── InspectionController.java         # 巡检报告接口
│   │   │   │   ├── ConsumptionStatController.java    # 消费/生产量统计接口
│   │   │   │   └── PageController.java               # 页面路由
│   │   │   │
│   │   │   ├── dto/                                   # 数据传输对象
│   │   │   │   ├── BrokerInfo.java                   # Broker DTO
│   │   │   │   ├── ConsumerGroupInfo.java            # 消费者组DTO
│   │   │   │   ├── MessageInfo.java                  # 消息DTO
│   │   │   │   ├── TopicInfo.java                    # Topic DTO
│   │   │   │   ├── ConnectorInfo.java                # Kafka Connect 连接器DTO
│   │   │   │   ├── ConnectorPluginInfo.java          # Connect 插件DTO
│   │   │   │   ├── TaskInfo.java                     # Connect 任务DTO
│   │   │   │   ├── InspectionReportResult.java      # 巡检报告结果 DTO
│   │   │   │   ├── InspectionReportSummary.java      # 巡检报告摘要 DTO
│   │   │   │   ├── InspectionItemConfigView.java     # 巡检项配置 DTO
│   │   │   │   ├── InspectionScheduleConfig.java      # 定时巡检配置 DTO
│   │   │   │   ├── ConsumptionStatConfigView.java    # 消费统计范围配置 DTO
│   │   │   │   ├── ConsumptionStatResult.java        # 消费/生产统计结果 DTO
│   │   │   │   └── ConsumptionStatSeries.java        # 统计序列（单组/单Topic）DTO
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
│   │   │   │   ├── AuditLog.java                     # 审计日志实体
│   │   │   │   ├── InspectionReport.java             # 巡检报告实体
│   │   │   │   ├── InspectionItem.java               # 巡检报告项明细实体
│   │   │   │   ├── InspectionItemConfig.java         # 巡检项配置实体
│   │   │   │   ├── InspectionSetting.java            # 巡检设置实体
│   │   │   │   ├── ConsumerStatTopic.java            # 统计范围白名单实体
│   │   │   │   ├── ConsumerOffsetBaseline.java       # 消费位点基线实体
│   │   │   │   ├── ConsumerHourlyStat.java           # 消费量小时统计实体
│   │   │   │   ├── TopicOffsetBaseline.java          # 生产位点基线实体
│   │   │   │   └── ProduceHourlyStat.java            # 生产量小时统计实体
│   │   │   │
│   │   │   ├── event/                                 # 领域事件
│   │   │   │   └── ClusterConfigChangedEvent.java    # 集群变更事件（含旧名），写路径发布、监听方失效缓存
│   │   │   │
│   │   │   ├── metrics/                               # 指标名称与读取收口
│   │   │   │   ├── MetricsCatalog.java               # metricType 常量与 cluster/topic/group/broker key 唯一权威
│   │   │   │   └── MetricsSnapshotStore.java         # latest/range/windowMax 统一读取入口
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
│   │   │   │   ├── AuditLogRepository.java           # 审计日志
│   │   │   │   ├── InspectionReportRepository.java    # 巡检报告
│   │   │   │   ├── InspectionItemRepository.java      # 巡检项明细
│   │   │   │   ├── InspectionItemConfigRepository.java # 巡检项配置
│   │   │   │   ├── InspectionSettingRepository.java   # 巡检设置
│   │   │   │   ├── ConsumerStatTopicRepository.java   # 统计白名单
│   │   │   │   ├── ConsumerOffsetBaselineRepository.java # 消费位点基线
│   │   │   │   ├── ConsumerHourlyStatRepository.java  # 消费量小时统计
│   │   │   │   ├── TopicOffsetBaselineRepository.java # 生产位点基线
│   │   │   │   └── ProduceHourlyStatRepository.java   # 生产量小时统计
│   │   │   │
│   │   │   ├── service/                               # 服务层
│   │   │   │   ├── KafkaAdminService.java            # Admin 接口缓存与生命周期、事件驱动失效
│   │   │   │   ├── KafkaClusterManager.java          # 核心：节点/Topic/消费者组/性能指标/运维操作(位点重置·截断·重分配·选举·删除组)
│   │   │   │   ├── KafkaClusterService.java          # 集群CRUD业务
│   │   │   │   ├── KafkaConnectService.java          # Kafka Connect REST API 代理
│   │   │   │   ├── ConnectClusterService.java        # Connect 实例管理（一对多）
│   │   │   │   ├── KafkaAclService.java              # Kafka ACL（describeAcls/createAcls/deleteAcls）
│   │   │   │   ├── KafkaMessageService.java          # 消息收发
│   │   │   │   ├── MetricsCollectorService.java      # 定时指标采集
│   │   │   │   ├── MonitorWebSocketService.java      # 监控数据实时推送(30s, 按订阅裁剪)
│   │   │   │   ├── InspectionService.java            # 巡检核心（4维度29项+加权评分+严重项封顶, 同事务落库）
│   │   │   │   ├── InspectionConfigService.java      # 巡检项阈值/开关配置
│   │   │   │   ├── InspectionScheduleService.java    # 定时巡检+30天清理
│   │   │   │   ├── InspectionPdfService.java         # OpenPDF 报告生成（含中文）
│   │   │   │   ├── ConsumptionStatService.java       # 消费/生产统计配置+查询聚合
│   │   │   │   └── ConsumptionStatCollectorService.java # 5分钟采集+7天清理
│   │   │   │
│   │   │   ├── service/admin/                         # Admin 调用窄 seam 与读 module
│   │   │   │   ├── AdminCall.java                     # 统一超时/中断恢复/异常包装/debug 日志的 seam
│   │   │   │   ├── DefaultAdminCall.java              # AdminCall 默认实现
│   │   │   │   ├── AdminCallException.java            # 统一包装异常（保留原 cause）
│   │   │   │   ├── ConsumerGroupModule.java           # 消费者组读取（三轮读取合并、lag 归零）
│   │   │   │   ├── TelemetryModule.java               # 健康/分区/磁盘/时序/性能读取
│   │   │   │   ├── TopicModule.java                   # Topic 列表/详情/配置/位点/概览与持久化
│   │   │   │   └── TopologyAssembler.java             # 拓扑/概览纯函数聚合（共享 byTopic）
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
│   │       │   ├── V15__create_audit_log_table.sql    # 操作审计日志
│   │       │   ├── V16__create_inspection_report_tables.sql # 巡检报告/项明细
│   │       │   ├── V17__create_inspection_config_tables.sql  # 巡检项配置/设置
│   │       │   ├── V18__add_inspection_permissions.sql      # 巡检权限种子
│   │       │   ├── V19__create_consumption_stat_tables.sql   # 消费/生产统计5表
│   │       │   ├── V20__add_consumption_permissions.sql      # 消费量统计权限种子
│   │       │   ├── V21__add_alert_event_cluster_status_index.sql # 告警事件索引
│   │       │   ├── V22__add_acl_permissions.sql              # ACL 权限种子
│   │       │   ├── V23__add_alert_rule_silence.sql           # 告警规则静默字段
│   │       │   ├── V24__alert_aggregation_and_suppression.sql # 告警聚合键与抑制开关
│   │       │   └── V25__insert_default_alert_rules.sql       # 预置常用告警规则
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
│   │       │   │   ├── cluster-config.html           # 集群配置（门户「集群管理」或侧边栏「系统管理」进入）
│   │       │   │   ├── connect.html                  # Connect监控
│   │       │   │   ├── acl.html                      # ACL 管理（查询/新增/删除）
│   │       │   │   ├── users.html                    # 用户管理（系统管理）
│   │       │   │   ├── roles.html                    # 角色权限（系统管理）
│   │       │   │   ├── audit.html                    # 审计日志（系统管理）
│   │       │   │   ├── inspection-report.html        # 巡检报告（评分/明细/历史/PDF/配置）
│   │       │   │   └── consumption-stat.html         # 消费/生产量统计（页签/表格/趋势图/配置）
│   │       │   ├── index.html                        # 精简重定向页
│   │       │   └── login.html                        # 登录页
│   │       ├── static/                               # 静态资源（全部本地引入，无外网依赖）
│   │       │   ├── css/bootstrap.min.css             # Bootstrap 5.3.0 样式
│   │       │   ├── css/bootstrap-icons.css           # Bootstrap Icons 图标样式
│   │       │   ├── css/fonts/bootstrap-icons.woff2   # 图标字体（woff2）
│   │       │   ├── css/fonts/bootstrap-icons.woff    # 图标字体（woff 回退）
│   │       │   ├── js/app.js                         # 前端主逻辑
│   │       │   ├── js/shared/                         # 共享层（原生 ES module，渐进迁移）
│   │       │   │   ├── cluster-context.js            # 集群选择上下文
│   │       │   │   ├── http-request.js               # 统一 HTTP 请求（超时/403 Toast）
│   │       │   │   └── compat.js                     # 兼容桥（window.kafkamonitor，不覆盖全局）
│   │       │   ├── js/bootstrap.bundle.min.js        # Bootstrap JS（含 Popper）
│   │       │   ├── js/chart.umd.min.js               # Chart.js 4.4.0
│   │       │   ├── js/sockjs.min.js                  # WebSocket 客户端库
│   │       │   └── js/stomp.min.js                   # STOMP 客户端库
│   │       └── application.properties                # 应用配置
│   │
│   └── test/
│       ├── java/cn/com/cintel/kafkamonitor/
│       │   ├── KafkamonitorApplicationTests.java
│       │   ├── TemplateRenderSmokeTest.java          # 页面模板渲染冒烟测试（20 个页面）
│       │   ├── common/                               # ApiResult / GlobalExceptionHandler 测试
│       │   ├── config/ClusterConnectionConfigTest.java # 连接配置解析测试
│       │   ├── metrics/                              # MetricsCatalog / MetricsSnapshotStore 测试
│       │   ├── service/KafkaAdminServiceTest.java / KafkaClusterServiceEventTest.java # Admin 缓存与事件失效测试
│       │   ├── service/admin/                        # AdminCall / 三个 module / TopologyAssembler 测试
│       │   └── service/InspectionPdfSmokeTest.java   # 巡检 PDF 中文渲染冒烟测试
│       └── javascript/                               # 前端共享层测试（node --test，data: URL 加载 ESM）
│           ├── cluster-context.test.js
│           └── http-request.test.js
│
├── pom.xml
├── mvnw / mvnw.cmd                                  # Maven Wrapper
├── README.md / STRUCTURE.md / PROJECT_SUMMARY.md
├── CONFIGURATION.md / CLUSTER_CONFIG_GUIDE.md / USAGE_GUIDE.md
├── GLOSSARY.md                                     # 领域术语（集群 / 连接配置 / Topic / 消费者组 / 拓扑）
├── docs/adr/0001~0007-*.md                          # 架构决策记录（Admin 端口 / seam / 指标 / 响应 / 前端 module / 拓扑 / 200 契约）
├── CONSUMER_STAT_PLAN.md / INSPECTION_REPORT_PLAN.md # 模块设计方案（历史文档，含落地结论）
├── database_init.sql                                # 手动建表脚本（含权限种子，与 Flyway 迁移同步）
├── Dockerfile                                       # 多阶段构建（外部配置 /app/config，非 root 运行）
├── .dockerignore                                    # 构建上下文裁剪
├── docker-compose.yml                               # 应用容器化 + Kafka/Zookeeper 编排（挂载外部配置）
├── docker/config/application.properties.example     # 外部数据库配置示例（复制为 application.properties 后挂载）
├── start.bat / start.sh                             # 一键启动脚本
└── LICENSE                                          # MIT
```

## 核心文件说明

### 后端 Java

| 文件 | 职责 |
|------|------|
| `KafkaAdminService` | 缓存 Kafka 自带 `Admin` 接口（ConcurrentHashMap），监听 `ClusterConfigChangedEvent` 失效（含改名旧名）；`createAdmin` 为测试注入 seam |
| `ClusterConnectionConfig` | 统一连接配置解析（DB 优先 + 配置兜底），按 admin/consumer/producer 派生 Properties，安全协议门控 SASL/SSL |
| `ClusterConfigChangedEvent` | 集群变更事件（create/update/delete/toggle 全写路径发布，含旧名），监听方据此失效派生缓存 |
| `ApiResult` / `GlobalExceptionHandler` | 统一 JSON 响应封套（静态工厂 + `with()` 平铺顶层键 + `@JsonInclude(NON_NULL)`）/ 异常映射（业务异常 200 + `success:false`，仅 `ResponseStatusException` 保留状态） |
| `MetricsCatalog` / `MetricsSnapshotStore` | 指标名与键唯一权威 / latest-range-windowMax 统一读取，读写不再散落裸字符串 |
| `KafkaClusterManager` | facade：保留全部 public 签名，内部委托三个读 module 与 `TopologyAssembler`；自身持有 `clusterIdCache` / `clusterIdMissUntil` 并监听变更事件清缓存，另含运维写操作（位点重置、截断、重分配、选举、删除组） |
| `service/admin/AdminCall` 等 | `AdminCall` 窄 seam（超时/中断恢复/异常包装/debug 日志）+ `AdminCallException`；`ConsumerGroupModule`（消费者组读取、三轮合并、lag 归零）/ `TelemetryModule`（健康/分区/磁盘/时序/性能）/ `TopicModule`（Topic 列表/详情/配置/位点/概览与持久化、残留清理）/ `TopologyAssembler`（纯函数聚合） |
| `KafkaClusterService` | 集群 CRUD + 启停，JAAS 规范化与 `clearSaslJaasConfig`，发布变更事件 |
| `KafkaMessageService` | 消息消费/生产 |
| `KafkaAclService` | Kafka ACL 管理（describeAcls / createAcls / deleteAcls，含资源类型与匹配模式校验） |
| `MetricsCollectorService` | 每30秒采集指标快照到 MySQL（Lag、在线状态、Topic/消费者组速率、性能指标等） |
| `MetricsSnapshotRepository` | 指标时序数据查询、去重、过期清理 |
| `PermissionService` / `PermissionInterceptor` | RBAC 权限解析（用户→角色→权限）与写接口强制鉴权（未标注的写请求默认拒绝） |
| `AuditService` / `AuditAspect` | 审计日志写入（含 IP/UA/脱敏）、过期清理与 `@Audit` 切面 |
| `InspectionService` 等 | 巡检核心（4 维度 29 项 + 加权评分 + 严重项封顶）、配置、定时、PDF 生成 |
| `ConsumptionStatService` / `ConsumptionStatCollectorService` | 消费/生产统计配置与查询聚合、5 分钟采集与 7 天清理 |

### 前端

| 文件 | 职责 |
|------|------|
| `fragments/layout.html` | Thymeleaf 布局模板，公共 `<head>`、CSS、侧边栏占位、Bootstrap Modal、Toast |
| `fragments/sidebar.html` | 侧边栏片段，接收 `activePage` 参数高亮当前页；5 组 19 项（概览与监控 / 资源与运维 / 消费与消息 / 告警与巡检 / 系统管理），支持折叠（图标+悬浮文字），「系统管理」组按权限显隐 |
| `pages/*.html` | 20 个功能页面（监控侧边栏 16 个 + 系统管理 4 个 + 集群选择门户），通过 `th:replace` 注入到布局模板 |
| `app.js` | Vanilla JS：AJAX 请求、DOM 操作、Chart.js 图表、侧边栏折叠与滚动位置保持（`sessionStorage`）、页面路由初始化；含监控页 WebSocket 实时推送、历史趋势回看、数据导出、分区运维弹窗逻辑（位点重置 / 截断 / 重分配 / 选举）、权限感知（`can()` / `[data-perm]` / 403 提示）与修改密码；拓扑图 SVG 渲染函数已保留但当前无页面入口（保持不动，由共享层渐进替代） |
| `static/js/shared/cluster-context.js` | 集群选择上下文（从 `app.js` 抽取）：`getStoredCluster` / `setStoredCluster` / `clearStoredCluster` / `currentCluster` / `requireCluster` |
| `static/js/shared/http-request.js` | 统一 HTTP 请求：15s 超时、403 Toast、返回 `{success,data,error}`，不抛异常，401 沿用拦截器 |
| `static/js/shared/compat.js` | 兼容桥：仅挂 `window.kafkamonitor`，不覆盖 `app.js` 全局符号；`layout.html` 以 module 引入，`broker-health.html` 首个迁为 module，其余页面渐进迁移 |
| `src/test/javascript/` | 共享层 Node 测试（`node --test`，`data:` URL 加载 ESM + stub 浏览器全局），无 npm 依赖 |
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
| V10 | `alert_rule` | 告警规则 |
| V11 | `alert_notification_config` | 告警通知渠道配置 |
| V12 | `alert_event` | 告警事件 |
| V13 | `alert_event.read_flag` | 告警事件已读标记 |
| V14 | `sys_role` / `sys_permission` / `sys_role_permission` / `sys_user_role` | RBAC 角色权限 + 用户安全字段 |
| V15 | `audit_log` | 操作审计日志 |
| V16 | `inspection_report` / `inspection_item` | 巡检报告与项明细 |
| V17 | `inspection_item_config` / `inspection_setting` | 巡检项配置与设置 |
| V18 | 权限种子 | `inspection:view` / `inspection:run` / `inspection:export` / `inspection:config` |
| V19 | 消费/生产统计 5 表 | `consumer_stat_topic` / `consumer_offset_baseline` / `consumer_hourly_stat` / `topic_offset_baseline` / `produce_hourly_stat` |
| V20 | 权限种子 | `consumption:view` / `consumption:config` |
| V21 | `alert_event` 索引 | 集群 + 状态查询索引 |
| V22 | 权限种子 | `acl:view` / `acl:manage` |
| V23 | `alert_rule` 字段 | `silence_until` / `silence_reason`（告警静默 / 维护窗口）+ 索引 |
| V24 | 告警聚合与抑制 | `alert_rule.suppress_related`；`alert_event.agg_key` / `topic_name` / `group_id` / `occurrence_count` / `suppressed` / `suppressed_count` + 索引 |
| V25 | 预置告警规则 | 7 条常用规则（离线分区、Broker 离线、副本不足、积压、消费骤降、延迟、长时间重平衡），仅在不存在同名规则时插入 |
| V26 | 巡检项种子 | 新增 6 个巡检项默认配置：连接数、重分配中的分区、unclean 选举、近 6h 重平衡、IO 等待、连接创建速率 |
| V27 | 查询索引 | `alert_event(status, last_fired_at)` 支撑事件列表分页排序；`metrics_snapshot(recorded_at)` 支撑保留期清理 |

> Flyway 已生效（`pom.xml` 含 `flyway-core` + `flyway-mysql`，`spring.flyway.enabled=true`），启动时自动执行 `db/migration` 下未应用的脚本；`database_init.sql` 为手动初始化脚本（含同样的建表与权限种子），二者保持同步。

## 近期变更

- **架构重构与认证修复（ADR-0001~0007）**：新增 `common/` / `event/` / `metrics/` / `service/admin/` 与 `config/ClusterConnectionConfig`；`KafkaAdminService` 改缓存 `Admin` 接口 + 事件驱动失效，`AdminCall` seam + 三个读 module + `KafkaClusterManager` facade，`MetricsCatalog`/`MetricsSnapshotStore` 收口指标，`ApiResult`/`GlobalExceptionHandler` 统一响应（业务错误 200），`TopologyAssembler` 纯函数聚合；前端 `static/js/shared/` 共享 module + `node --test`。修复：JAAS 规范化与脱敏副本、统计配置唯一键冲突、已删除 topic 残留、集群不可达离线与退避放大、SASL/SCRAM 全链路
- **巡检项 23 → 29 项**：新增 `CLUSTER_CONN_COUNT` / `CLUSTER_REASSIGNMENT_ACTIVE` / `TOPIC_UNCLEAN_LEADER` / `GROUP_REBALANCE_RECENT` / `PERF_IO_WAIT` / `PERF_CONN_RATE`；`CLUSTER_DISK_USAGE` 改为 `describeLogDirs` 读取真实磁盘使用率（V26 写入默认值）
- **性能优化**：`KafkaClusterManager.getTopicsConfigs` 批量 `describeConfigs`（巡检配置检查由 N 次 RPC 降为 1 次）；`MetricsCollectorService` Topic 位点采集合并为单次 `listOffsets`；`MonitorWebSocketService` 单例 `ObjectMapper` + 按订阅裁剪 + 推送周期 15s→30s；`AlertController` 事件列表分页；`InspectionService` 报告与明细同事务落库（`TransactionTemplate`）；`InspectionScheduleService` 定时巡检游标推进到当前时刻 + 单飞保护；`offsetCache` 清理失效基线（V27 写入查询索引）
- **缺陷修复**：`MetricsSnapshotRepository` 批量删除补 `@Modifying`（修复静默清理失败）；`AlertEventRepository.deleteResolvedBefore` 补 `@Modifying`（修复 500）；告警列表全量加载改为分页；`OverviewController` / `KafkaClusterManager.getClusterId` 懒加载 + 前端卡片占位（修复总览「集群 ID」卡重启后缺失与栅格重排）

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
    → KafkaClusterManager.listTopics()（facade 委托）
    → TopicModule.listTopics()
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

### 查询 / 新增 ACL
```
/page/acl → initPage() → loadAcls()
    → GET /api/kafka/{cluster}/acls?principal=&resourceType=&operation=...
    → KafkaAclController（@RequirePermission acl:view）
    → KafkaAclService.describeAcls() → AclBindingFilter → AdminClient.describeAcls()
    → 渲染表格（资源/Principal/Host/操作/权限）

新增：弹窗 → submitAcl() → POST /api/kafka/{cluster}/acls（@RequirePermission acl:manage + @Audit ACL_CREATE）
    → KafkaAclService.createAcl() → AclBinding → AdminClient.createAcls()
删除：行内「删除」→ 二次确认 → DELETE 同一组过滤条件 → deleteAcls() → 返回删除条数
```

### 编辑 Topic 配置
```
行内「配置」/ 详情弹窗「编辑配置」→ openTopicConfigModal(topic)
    → GET /api/kafka/{cluster}/topics/{topic}/configs（配置项 + source + isDefault/isReadOnly/isSensitive）
    → 渲染可编辑表格（常用项置顶，「只看已覆盖」可过滤）

批量：右上角「批量配置」→ openTopicConfigBatchModal()（多选 Topic，仅展示常用项）

保存：saveTopicConfig()
    → 只收集与「当前值」不同的项（清空 = 恢复默认）
    → PUT /api/kafka/{cluster}/topics/configs { topics:[...], configs:{name:value|null} }
    → KafkaController（@RequirePermission topic:alter + @Audit TOPIC_CONFIG_UPDATE）
    → KafkaClusterManager.updateTopicsConfig() → AlterConfigOp(SET / DELETE) → AdminClient.incrementalAlterConfigs()
    → 刷新 Topic 列表
```

## 扩展点

- **新页面**: 在 `pages/` 创建 HTML → `PageController` 添加 `@GetMapping` → `initPage` 添加路由匹配 → `fragments/sidebar.html` 添加导航项
- **新 API**: `KafkaController` 添加端点 → `KafkaClusterManager` 实现逻辑 → `app.js` 调用
- **新认证协议 / 新连接参数**: 在 `ClusterConnectionConfig` 统一解析并按 admin/consumer/producer 角色派生 Properties（安全协议门控 SASL/SSL），不再由 `KafkaAdminService.buildAdminProperties()` 分散构建
