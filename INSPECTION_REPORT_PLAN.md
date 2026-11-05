# Kafka Monitor — 巡检报告页面需求规划

> 状态：需求定稿，**已全量落地（P0 ~ P3 含 RBAC）**
> 版本：v1.0
> 适用项目：kafkamonitor（Spring Boot + Thymeleaf + Bootstrap 5 + Chart.js）

---

## 1. 概述

### 1.1 背景
当前系统已具备集群总览、Broker、Topic、消费组、性能、告警等分散的实时监控能力，但缺少**一次性、可归档、可导出的健康体检结论**。运维人员需要将散落的监控指标汇总为一份标准化「体检报告」，用于日常巡检、周期巡检与交付汇报。

### 1.2 目标
- 将各维度监控指标汇总为**带评分、带结论、带建议**的巡检报告。
- 支持**手动触发**与**定时自动生成**（定时默认关闭）。
- 报告**归档留存 30 天**，支持历史查看与按天汇总。
- 支持**导出 PDF** 用于交付。
- 巡检项**阈值与开关页面可配**，避免硬编码。

### 1.3 范围
- **仅关注可用性与性能**两大方向。
- **不包含**多集群汇总报告（单集群、单报告）。
- **不包含**安全类巡检项（PLAINTEXT / ACL / SASL 等）。

---

## 2. 术语

| 术语 | 说明 |
|---|---|
| 巡检项（Item） | 一个可独立判定通过/警告/失败的最小检查单元 |
| 巡检维度（Category） | 巡检项的分组，如「集群与 Broker」 |
| 巡检报告（Report） | 一次巡检生成的完整结果集合 |
| 健康总分 | 0~100 的加权评分 |
| 评级（Grade） | 由总分映射的等级：优秀/良好/警告/危险 |

---

## 3. 使用场景与角色

| 场景 | 触发方 | 说明 |
|---|---|---|
| 日常巡检 | 运维人员 | 手动点「立即巡检」，查看当前集群健康结论 |
| 周期巡检 | 系统定时（默认关闭） | 定时自动生成并存档，形成历史记录 |
| 交付/汇报 | 运维 / 管理员 | 导出 PDF 交付上级或客户 |
| 整改跟踪 | 运维 | 查看历史报告，确认风险项是否收敛 |

---

## 4. 功能需求

### 4.1 页面布局

**入口**：侧边栏新增「巡检报告」，路由 `/page/inspection-report`，`activePage='inspection-report'`（需同步修改 `fragments/sidebar.html`）。

页面自上而下分为 6 个区块：

| 区块 | 内容 |
|---|---|
| ① 操作区 | 集群选择（沿用 localStorage 集群上下文）、巡检时间范围、「立即巡检」按钮、「导出 PDF」按钮 |
| ② 总览卡片区 | 健康总分（环形图）、评级、巡检时间、集群名、巡检项通过率、风险项数量（按级别） |
| ③ 巡检明细区 | 按维度分组，每项显示 `状态徽标 + 指标值 + 阈值 + 结论说明 + 建议` |
| ④ 趋势图表区 | 关键指标近 24h / 7d 趋势（Chart.js），如积压趋势、副本不足趋势、延迟趋势 |
| ⑤ 风险与建议区 | 按严重级别排列的待处理问题清单 + 处置建议，可跳转到对应 Topic / 消费组 / 分区页面 |
| ⑥ 历史报告区 | 按天汇总展示当天报告（巡检时间、集群、评分、评级、风险数、生成方式），支持**按天筛选**（日期选择器，默认当天）、查看 / 直接下载 PDF / 删除；**不做多次报告对比** |

### 4.2 手动巡检
- 点击「立即巡检」，实时调用各监控接口汇总生成报告，秒级返回并展示。
- 手动巡检结果**默认落库归档**（便于导出与历史对比）。
- 支持指定时间范围（默认「即时」= 当前时刻；可选「近 1 小时 / 近 24 小时」用于趋势类巡检项）。

### 4.3 定时巡检
- 参照 `MetricsCollectorService` 的 `@Scheduled` 模式实现。
- **默认关闭**（配置项 `inspection.schedule.enabled=false`）。
- 开启后按配置 cron 执行（默认建议每日 08:00），生成报告并归档，触发类型标记为 `SCHEDULE`。
- **cron 表达式允许在页面直接编辑**（文本框输入 + 提交时格式校验），保存后即时生效，无需修改配置文件。
- 定时任务与手动巡检共用同一套巡检逻辑。

### 4.4 巡检项配置（页面可配）
- 提供「巡检项配置」页面或弹窗，对每个巡检项配置：
  - 启用 / 禁用（`enabled`）
  - 阈值（分级阈值，如通过/警告/失败三段）
  - 严重级别（`severity`）
- **权重（`weight`）为系统固定值，不提供页面调整。**
- 配置持久化到数据库表 `inspection_item_config`，页面修改后即时生效。
- 首次启动由 Flyway 脚本写入**默认配置种子数据**（见第 5 节默认阈值）。
- 权限：仅 `inspection:config` 权限可修改配置，普通查看用户只读。

### 4.5 历史报告与保留
- 所有报告（手动 + 定时）归档到数据库。
- **保留 30 天**：新增 `@Scheduled` 清理任务，删除 30 天前的报告及明细（参照 `security/AuditService.cleanupExpired()` 实现，保留期可配 `inspection.retention-days=30`）。
- 历史列表支持分页、按集群筛选与**按天筛选**（选择具体日期，默认展示当天）。
- 按天筛选结果为**当天报告汇总**：汇总展示当天该集群的全部报告（时间、评分、评级、风险数、生成方式），**不提供多次报告之间的对比分析**。

### 4.6 导出 PDF
- 报告详情页提供「导出 PDF」按钮，导出当前报告为 PDF 文件。
- 文件名规范：`巡检报告_{clusterName}_{yyyyMMddHHmmss}.pdf`。
- PDF 内容：报告头（集群、时间、总分、评级）+ 巡检明细表 + 风险清单与建议。
- 页面**仅提供「导出 PDF」直接下载按钮**，不做打印预览页。
- 生成方式见第 10 节技术选型。

---

## 5. 巡检项清单与默认阈值

> 覆盖**可用性**与**性能**两个方向，共 4 个维度。阈值为默认值，均可在页面调整。
> 状态定义：`PASS`（通过）/ `WARN`（警告）/ `FAIL`（失败）；采集失败时标记为 `COLLECT_FAILED`，不计入总分（见 6.6）。

### 5.1 维度一：集群与 Broker（可用性，权重 30%）

| 编码 | 巡检项 | 数据来源 | 默认阈值规则 | 级别 |
|---|---|---|---|---|
| CLUSTER_BROKER_ONLINE | Broker 在线率 | `/api/overview/cluster/{c}` | =100% PASS；≥80% WARN；<80% FAIL | 严重 |
| CLUSTER_CONTROLLER | Active Controller 数量 | `/api/kafka/{c}/health/cluster` | =1 PASS；≠1 FAIL | 严重 |
| CLUSTER_ID | 集群 ID 一致性 | AdminClient | 一致 PASS；不一致 FAIL | 严重 |
| CLUSTER_UNDER_REPLICATED | 副本不足分区数 | `/api/kafka/{c}/health/partitions` | =0 PASS；1~10 WARN；>10 FAIL | 警告 |
| CLUSTER_OFFLINE_PARTITION | 离线分区数 | 同上 | =0 PASS；>0 FAIL | 严重 |
| CLUSTER_ISR_RATIO | ISR 比例 | `/api/kafka/{c}/health/cluster` | ≥99% PASS；≥95% WARN；<95% FAIL | 警告 |
| CLUSTER_DISK_USAGE | 磁盘使用率 | AdminClient `describeLogDirs`（Kafka 数据目录，取 Broker 最大值）→ metrics `disk_usage` | <80% PASS；<90% WARN；≥90% FAIL | 警告 |
| CLUSTER_ACTIVE_ALERTS | 活跃告警事件数（可用性参考项） | `/api/alerts/events?cluster={c}&status=FIRING` | =0 PASS；1~3 WARN；>3 FAIL | 警告 |
| CLUSTER_CONN_COUNT | 集群连接数 | metrics `perf_conn_count` | ≤1000 PASS；≤3000 WARN；>3000 FAIL | 警告 |
| CLUSTER_REASSIGNMENT_ACTIVE | 重分配中的分区数 | AdminClient `listPartitionReassignments` | =0 PASS；≤10 WARN；>10 WARN | 警告 |

### 5.2 维度二：Topic 与副本（可用性，权重 20%）

| 编码 | 巡检项 | 数据来源 | 默认阈值规则 | 级别 |
|---|---|---|---|---|
| TOPIC_SINGLE_REPLICA | 单副本 Topic（RF=1）数量 | Topic 列表 | =0 PASS；1~5 WARN；>5 FAIL | 警告 |
| TOPIC_RF_LT_MIN_ISR | RF < min.insync.replicas 的 Topic 数 | Topic 详情 | =0 PASS；>0 FAIL | 严重 |
| TOPIC_INTERNAL_HEALTH | 内部 Topic 健康（`__consumer_offsets` 等） | Topic 详情 | 正常 PASS；异常 WARN | 警告 |
| TOPIC_NO_TRAFFIC | 无流量 Topic 数量 | metrics `topic_msg_rate` | =0 PASS；>0 WARN（清理建议） | 提示 |
| TOPIC_PARTITION_BALANCE | 分区分布均衡性（Broker 间分区数偏差） | Broker 分区统计 | 偏差 ≤20% PASS；≤50% WARN；>50% FAIL | 提示 |
| TOPIC_UNCLEAN_LEADER | 开启 unclean 选举的 Topic 数 | Topic 详情 `unclean.leader.election.enable` | =0 PASS；>0 FAIL | 严重 |

### 5.3 维度三：消费组与积压（可用性，权重 25%）

| 编码 | 巡检项 | 数据来源 | 默认阈值规则 | 级别 |
|---|---|---|---|---|
| GROUP_TOTAL_LAG | 消费组总积压量 | `consumer_lag_total` | =0 PASS；≤10000 WARN；>10000 FAIL | 警告 |
| GROUP_TOP_LAG | 单组最大积压量 | 消费组列表 | ≤1000 PASS；≤10000 WARN；>10000 FAIL | 警告 |
| GROUP_REBALANCE_ACTIVE | 非 Stable 状态消费组数 | `consumer-groups/rebalance` | =0 PASS；>0 WARN | 警告 |
| GROUP_NO_CONSUMER_LAG | 无消费者但有积压的组数 | 消费组列表 | =0 PASS；>0 FAIL | 严重 |
| GROUP_CONSUME_SLOW | 消费速率 < 生产速率的组数 | metrics 速率 | =0 PASS；>0 WARN | 警告 |
| GROUP_REBALANCE_RECENT | 近 6 小时出现重平衡的消费组数 | metrics `rebalance_count`（仅统计值>0 的稀疏样本） | =0 PASS；≤3 WARN；>3 WARN | 警告 |

### 5.4 维度四：性能与稳定性（性能，权重 25%）

| 编码 | 巡检项 | 数据来源 | 默认阈值规则 | 级别 |
|---|---|---|---|---|
| PERF_REQUEST_LATENCY_AVG | 请求平均延迟 | `monitor/performance` | ≤50ms PASS；≤200ms WARN；>200ms FAIL | 警告 |
| PERF_REQUEST_LATENCY_MAX | 请求最大延迟 | 同上 | ≤200ms PASS；≤1000ms WARN；>1000ms FAIL | 警告 |
| PERF_NETWORK_IO | 网络 IO 比例 | 同上 | ≤70% PASS；≤90% WARN；>90% FAIL | 提示 |
| PERF_PRODUCE_RATE | 生产速率突降 | metrics `produce_rate_total` | 环比下降 ≤30% PASS；≤60% WARN；>60% FAIL | 提示 |
| PERF_CONSUME_RATE | 消费速率突降 | metrics `consume_rate_total` | 同上 | 提示 |
| PERF_IO_WAIT | IO 等待比例 | metrics `perf_io_wait_ratio` | ≤30% PASS；≤60% WARN；>60% FAIL | 警告 |
| PERF_CONN_RATE | 连接创建速率 | metrics `perf_conn_rate` | ≤50 次/分 PASS；≤200 WARN；>200 FAIL | 警告 |

---

## 6. 评分与结论模型

### 6.1 单项得分
| 状态 | 得分 |
|---|---|
| PASS | 100 |
| WARN | 60 |
| FAIL | 0 |

### 6.2 维度得分
维度得分 = 该维度下所有**启用**巡检项得分的**加权平均**（按各项 `weight`）。

### 6.3 健康总分
总分 = Σ（维度得分 × 维度权重），维度权重：集群与 Broker 30% + Topic 20% + 消费组 25% + 性能 25%。

### 6.4 评级映射
| 总分 | 评级 |
|---|---|
| ≥90 | 优秀 |
| 75 ~ 89 | 良好 |
| 60 ~ 74 | 警告 |
| <60 | 危险 |

### 6.5 封顶规则
只要存在**级别为「严重」且状态为 FAIL** 的巡检项，总分**封顶为 74（警告）**，避免高分掩盖致命问题。

### 6.6 采集失败处理
巡检项数据采集失败时，状态标记为 `COLLECT_FAILED`，**不计入总分**：既不产生得分，也不参与维度加权平均的分母；报告中单独列出并标注「采集失败」，方便人工复核。

---

## 7. 数据模型

> 通过 Flyway 增量脚本 `V16__inspection_report.sql` 创建，沿用现有迁移规范。

### 7.1 `inspection_report`（报告主表）

| 字段 | 类型 | 说明 |
|---|---|---|
| id | bigint PK | 主键 |
| report_no | varchar(64) UK | 报告编号（如 `INS-20260921-0001`） |
| cluster_name | varchar(100) | 集群名 |
| score | int | 健康总分 0~100 |
| grade | varchar(20) | 评级：EXCELLENT/GOOD/WARN/DANGER |
| total_items | int | 巡检项总数 |
| passed_count | int | 通过数 |
| warn_count | int | 警告数 |
| failed_count | int | 失败数 |
| collect_failed_count | int | 采集失败数 |
| trigger_type | varchar(20) | 生成方式：MANUAL / SCHEDULE |
| range_type | varchar(20) | 数据范围：REALTIME / LAST_1H / LAST_24H |
| start_time | datetime | 巡检开始时间 |
| end_time | datetime | 巡检结束时间 |
| created_by | varchar(50) | 创建人（定时任务为 SYSTEM） |
| created_at | datetime | 创建时间 |
| INDEX | (cluster_name, created_at) | 查询索引 |

### 7.2 `inspection_item`（巡检项明细表）

| 字段 | 类型 | 说明 |
|---|---|---|
| id | bigint PK | 主键 |
| report_id | bigint | 关联报告 ID |
| category | varchar(50) | 维度编码 |
| item_code | varchar(64) | 巡检项编码 |
| item_name | varchar(100) | 巡检项名称 |
| status | varchar(20) | PASS / WARN / FAIL / COLLECT_FAILED |
| metric_value | varchar(100) | 实际指标值 |
| threshold | varchar(200) | 判定阈值（快照） |
| severity | varchar(20) | 严重级别 |
| message | varchar(500) | 结论说明 |
| suggestion | varchar(500) | 处置建议 |
| INDEX | (report_id) | 查询索引 |

### 7.3 `inspection_item_config`（巡检项配置表，页面可配）

| 字段 | 类型 | 说明 |
|---|---|---|
| id | bigint PK | 主键 |
| item_code | varchar(64) UK | 巡检项编码 |
| item_name | varchar(100) | 巡检项名称 |
| category | varchar(50) | 维度编码 |
| enabled | tinyint | 是否启用（1/0） |
| severity | varchar(20) | 严重级别 |
| weight | decimal(5,2) | 权重（系统固定值，页面不可改） |
| threshold_config | json | 分级阈值配置（JSON，如 `{"pass":100,"warn":80}`） |
| suggestion | varchar(500) | 处置建议 |
| updated_by | varchar(50) | 修改人 |
| updated_at | datetime | 修改时间 |

> 说明：`threshold_config` 用 JSON 存储分级阈值，便于不同巡检项灵活定义（比值/绝对值/区间）。

---

## 8. 接口设计（REST）

前缀建议 `/api/inspection`：

| 方法 | 路径 | 说明 | 权限 |
|---|---|---|---|
| POST | `/api/inspection/run?cluster={c}&range=REALTIME` | 立即巡检，生成并返回报告 | `inspection:run` |
| GET | `/api/inspection/reports?cluster={c}&date=yyyy-MM-dd&page=&size=` | 历史报告分页列表（**按天筛选**） | `inspection:view` |
| GET | `/api/inspection/reports/daily-summary?cluster={c}&date=yyyy-MM-dd` | **当天报告汇总**（当天报告列表 + 数量/评分统计，不含对比） | `inspection:view` |
| GET | `/api/inspection/reports/{id}` | 报告详情（含明细项） | `inspection:view` |
| GET | `/api/inspection/reports/{id}/export` | 导出 PDF | `inspection:export` |
| DELETE | `/api/inspection/reports/{id}` | 删除报告 | `inspection:run` |
| GET | `/api/inspection/config` | 查询巡检项配置 | `inspection:view` |
| PUT | `/api/inspection/config` | 批量更新巡检项配置 | `inspection:config` |
| GET | `/api/inspection/schedule` | 查询定时巡检配置 | `inspection:view` |
| PUT | `/api/inspection/schedule` | 更新定时巡检配置（开关 + **页面直接编辑 cron**，提交时校验格式） | `inspection:config` |

> 权限码需在 `sys_permission` 中新增（参考 `V14` 种子数据规范），并绑定到 `ADMIN` 角色；`OPERATOR` 可授予 `view/run/export`。

---

## 9. 前端方案

- **页面**：`templates/pages/inspection-report.html`，复用 `fragments/layout :: layout(...)`。
- **PDF 渲染模板**：新增 `templates/inspection/report-pdf.html`（纯 HTML，供后端转 PDF 使用，与页面展示解耦）。
- **图表**：复用全局已引入的 **Chart.js**（评分环形图、趋势折线图）。
- **样式**：Bootstrap 5 卡片 + 状态徽标，图标复用 `bootstrap-icons`（通过/警告/失败）。
- **逻辑**：在 `static/js/app.js` 的 `initPage()` 中新增 `path.includes('/page/inspection-report')` 分支，使用 `fetch()` 调用接口；沿用 `getStoredCluster()` 集群上下文与 `showToast()` 提示。

---

## 10. 技术选型

### 10.1 PDF 生成（后端渲染）
推荐方案：**Thymeleaf 渲染 HTML → Flying Saucer 转 PDF**

| 方案 | 说明 | 取舍 |
|---|---|---|
| **Flying Saucer + OpenPDF（推荐）** | `org.xhtmlrenderer:flying-saucer-pdf-openpdf` + Thymeleaf 渲染 XHTML，支持 CSS | 与现有 Thymeleaf 栈契合，样式可控 |
| iText 7 | 功能强 | 社区版 AGPL，需注意授权 |
| Apache PDFBox | 纯 Java 绘制 | 排版工作量大，不推荐 |

**注意**：PDF 需嵌入**中文字体**（如思源黑体 / 微软雅黑），避免中文乱码；字体文件可放入 `src/main/resources/fonts/`。

### 10.2 定时与清理
- 巡检定时：`@Scheduled(cron = "${inspection.schedule.cron:0 0 8 * * ?}")`，受 `inspection.schedule.enabled` 控制（默认 false）。
- 报告清理：`@Scheduled` 每日执行，删除 `created_at < now - 30d` 的报告及明细。

### 10.3 配置项（`application.properties` 新增）
```properties
# 定时巡检（默认关闭）
inspection.schedule.enabled=false
inspection.schedule.cron=0 0 8 * * ?
# 报告保留天数
inspection.retention-days=30
```

---

## 11. 权限设计

| 权限码 | 名称 | 说明 |
|---|---|---|
| `inspection:view` | 巡检报告-查看 | 查看报告与配置 |
| `inspection:run` | 巡检报告-执行 | 手动巡检、删除报告 |
| `inspection:export` | 巡检报告-导出 | 导出 PDF |
| `inspection:config` | 巡检报告-配置 | 修改巡检项阈值与定时配置 |

角色建议：`ADMIN` 全部；`OPERATOR` 拥有 view/run/export；`VIEWER` 仅 view。

---

## 12. 实现分期建议

| 阶段 | 内容 | 状态 |
|---|---|---|
| P0（MVP） | 页面骨架 + 手动巡检 + 4 维度巡检项（默认阈值）+ 评分结论 + 页面展示 | ✅ 已完成（当前共 29 项，V26 新增 6 项默认值） |
| P1 | 报告落库 + 历史列表 + **PDF 导出**（含中文字体） | ✅ 已完成 |
| P2 | 巡检项配置页面（阈值可配）+ 定时巡检（默认关闭）+ 30 天清理 | ✅ 已完成 |
| P3 | 趋势图表 + 定时配置页面（cron 页面直接编辑） | ✅ 已完成（趋势图在 P0；定时配置 cron 页面可编辑在 P2） |

---

## 13. 非功能需求

| 项 | 要求 |
|---|---|
| 性能 | 手动巡检响应时间 ≤ 5s（依赖各监控接口聚合） |
| 存储 | 报告保留 30 天，到期自动清理 |
| 兼容 | 复用现有 `layout` / 侧边栏 / 集群上下文，风格一致 |
| 可用性 | 单个巡检项采集失败不阻断整体巡检，该项标记为「采集失败」并降级 |
| 日志 | 巡检执行与清理记录审计（复用 `AuditService`） |

---

## 14. 已确认事项

1. **导出**：页面仅提供「导出 PDF」直接下载按钮，不做打印预览页。
2. **采集失败**：巡检项采集失败标记为 `COLLECT_FAILED`，不计入总分，单独列出。
3. **定时巡检**：cron 表达式允许在页面直接编辑（含格式校验）。
4. **告警事件**：将「活跃告警事件数」作为可用性参考项纳入巡检（见 5.1）。
5. **历史报告**：支持按天筛选。
6. **巡检项权重**：为系统固定值，不提供页面调整。
7. **按天筛选**：以「当天报告汇总」方式展示，不做多次报告对比。

> 所有待确认事项已确认，需求规划定稿。

---

## 15. 实现状态

需求定稿后已**全量落地（P0 ~ P3 + RBAC）**，关键产物：

- **后端**：`InspectionService`（4 维度 29 项巡检 + 加权评分 + 严重项封顶 + 报告与明细同事务落库）/ `InspectionConfigService`（阈值可配、目录兜底）/ `InspectionScheduleService`（定时巡检默认关闭、cron 页面可编辑、30 天清理）/ `InspectionPdfService`（OpenPDF 含中文）/ `InspectionController`（run / reports / daily-summary / config / schedule / export / delete）。
- **表**：`inspection_report` / `inspection_item`（V16）、`inspection_item_config` / `inspection_setting`（V17）、权限（V18），已同步 `database_init.sql`。
- **前端**：`/page/inspection-report`（评分环形图、维度得分、风险建议、明细、历史列表按天汇总、配置弹窗）+ 侧边栏入口。
- **权限**：`inspection:view` / `inspection:run` / `inspection:export` / `inspection:config`，已绑定 ADMIN/OPERATOR/VIEWER。
- **验证**：`mvnw test` 全绿；PDF 冒烟测试可生成中文 PDF；落地时通过 `database_init.sql` 手动建表与写入权限（现 Flyway 已生效，`V16`~`V18` 由启动迁移执行）。

*需求已定稿并完成全量落地（P0 ~ P3 + RBAC）。*
