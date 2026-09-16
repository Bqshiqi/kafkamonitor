# Kafka Monitor 使用指南

## 快速开始

### 前提条件
- Java 17+ / Maven 3.6+ / MySQL 8.0+ / Kafka 集群

### 启动步骤

1. 创建数据库：`CREATE DATABASE kafka_monitor DEFAULT CHARSET utf8mb4;`
2. 编辑 `application.properties` 配置 MySQL 连接
3. 启动：`mvn spring-boot:run`
4. 访问 http://localhost:8080
5. **首次使用**：进入「集群配置」页面（`/page/cluster-config`）添加并启用集群
6. 在左侧「选择集群」下拉框切换目标集群

---

## 页面导航

侧边栏分为三个分组，共 14 个功能页面：

| 分组 | 页面 | 路径 |
|------|------|------|
| 监控 | 集群节点 | `/page/cluster` |
| 监控 | Topic管理 | `/page/topics` |
| 监控 | 消费者组 | `/page/consumers` |
| 监控 | 生产者监控 | `/page/producers` |
| 监控 | 性能监控 | `/page/performance` |
| 消息 | 消息浏览 | `/page/messages` |
| 消息 | 消息生产 | `/page/producer` |
| 工具 | 监控图表 | `/page/monitor` |
| 工具 | 集群配置 | `/page/cluster-config` |
| 工具 | Connect监控 | `/page/connect` |
| 告警 | 集群总览 | `/page/overview` |
| 告警 | Broker健康 | `/page/broker-health` |
| 告警 | 重平衡监控 | `/page/rebalance` |
| 告警 | 告警中心 | `/page/alerts` |

**侧边栏折叠**：点击标题右侧的 `«` 按钮可折叠侧边栏为图标模式，鼠标悬停图标显示功能名称。

---

## 功能说明

### 1. 集群节点

查看所有 Broker 节点，含在线/离线状态。

- 统计卡片：节点总数 / 在线数 / 离线数
- 离线节点半透明显示
- 点击「刷新」更新数据

> 节点信息自动持久化到 MySQL `broker_node` 表。

### 2. Topic管理

查看/创建/删除 Topic。

- 列表显示：Topic 名称、分区数、副本数
- 点击「详情」查看分区信息（Leader / Replicas / ISR / Offset）
- 点击「创建Topic」打开模态框，填写名称、分区数、副本数
- **修改分区数**：点击行内「分区」按钮，在模态框中填写新分区数即可扩容
  - Kafka **仅支持增加**分区，不支持减少（减少会报错并给出当前分区数提示）
  - 内部 Topic（如 `__consumer_offsets`）不提供该操作
  - 扩容后**含 Key 的消息分区归属会发生变化**，操作前会二次确认
- **导出**：点击「导出」下拉菜单，可将 Topic 列表导出为 CSV 或 JSON（含分区数、总大小、总消息数）

> Topic 列表持久化到 MySQL `topic_record` 表，Kafka 离线时回退到缓存。

**API 批量创建**：
```bash
curl -X POST http://localhost:8080/api/kafka/default/topics/batch \
  -H "Content-Type: application/json" \
  -d '[{"name":"topic1","partitions":3,"replicationFactor":1}]'
```

### 3. 消费者组

查看消费者组列表和详情。

- 列表显示：Group ID、状态（Stable/Empty/Dead 等）、成员数、协议
- **「统计」按钮**：弹出统计面板，含状态、消息总量、已提交总量、积压总量（> 0 显示红色）、Topic 数量、分区数量、成员数量
- **「详情」按钮（位于操作列最右侧）**：点击「▶ 详情」展开行内详情
  - 状态/协议/成员数元数据卡片
  - **分区消费详情表格** — 合并了成员信息与 Offsets 信息
    - Topic | 分区 | 消费者(Client ID) | Host | Offset | Log End | Lag
  - Lag > 0 红色加粗告警
- **导出**：点击「导出」下拉菜单，可将消费者组列表导出为 CSV 或 JSON（含状态、成员数、Topic 数、总积压量、总消息数）

### 4. 集群总览（含拓扑图）

原独立的「拓扑图」页已**合并进「集群总览」**（`/page/overview`）：上层为全部启用集群的健康卡片（Broker 在线、Topic 数、总积压、副本不足 / 离线分区、活跃告警），下层为**当前所选集群**的 Topic ↔ 消费者组拓扑。卡片上的「拓扑」按钮可切换到该集群并定位到拓扑区；侧边栏「选择集群」的切换同样作用于拓扑区。旧路径 `/page/topology` 会自动重定向到本页。

直观展示 **Topic ↔ 消费者组** 的订阅关系与消费进度。

**左侧 Topic 节点**：Topic 名称、分区数、总偏移量（所有分区 log end offset 之和）。

**右侧消费者组节点**：
- 组名 + 状态徽章（Stable / Empty / PreparingRebalance …）
- 成员数、订阅 Topic 数、消费分区数
- **总偏移量** — 所消费分区的最新位点之和（可消费消息总量）
- **消费的偏移量** — 消费者组已提交位点之和
- **未消费的偏移量** — 即 Lag（总偏移量 − 已消费偏移量），按积压程度着色
- 每个 Topic 一行：消费的**分区**范围（如 `p0-p3`）、未消费量

**连线**：Topic → 消费者组的订阅链路，颜色按 Lag 分级（绿=无积压 / 黄 ≤ 1K / 红 > 1K），悬浮连线可查看该链路的消费分区与三类偏移量明细。

**交互**：
- 悬浮任一节点，高亮其全部关联节点与链路，其余淡出
- **搜索框**：按 Topic 名或消费者组名筛选（自动保留关联节点）
- **仅显示有积压**：只展示 Lag > 0 的消费者组及其消费的 Topic
- **刷新**：重新拉取拓扑数据

> 数据来源：`GET /api/kafka/{cluster}/topology`，后端聚合 `listTopics` + `getConsumerGroupDetail`。

### 5. 生产者监控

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

### 6. 性能监控 ✨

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

### 7. 消息浏览

消费并查看 Kafka 消息。

- 从下拉框选择 Topic（从 MySQL 读取）
- 设置最大消息数（默认 100）和超时（默认 5000ms）
- 表格展示：Partition / Offset / Key / Value / Timestamp / Headers
- **导出消息**：点击「导出消息」下拉菜单，可基于当前所选 Topic 与最大消息数，将消息导出为 CSV 或 JSON

### 8. 消息生产

向 Kafka 发送消息。

- 从下拉框选择 Topic
- 填写 Key（可选）、Value（必填）
- **压缩类型**：无/GZIP/Snappy/LZ4
- **确认模式**：all（最安全）/ leader（平衡）/ none（最快）
- **发送单条**：成功后显示 Partition/Offset，清空内容区
- **批量发送 100 条**：显示汇总（成功 X 条，失败 Y 条）

### 9. 监控图表

可视化监控大盘。

- 统计卡片：集群数量 / Topic 数量 / 消费者组数 / 总积压量
- **节点状态分布**：在线/离线饼图
- **Topic 分区排行**：Top 10 柱状图
- **消费者组 Lag**：Top 15 柱状图（颜色分级：>10K 红 / >1K 黄 / 其余绿）
- **实时推送**：打开「实时推送」开关后，通过 WebSocket 每 15 秒自动刷新统计卡片与图表（无需手动刷新）；关闭开关或离开页面时自动断开连接
- **历史趋势回看**：右上角时间范围切换 `1h / 6h / 24h`，时序折线图（生产速率、消费速率）按所选范围从 MySQL 指标快照读取历史数据
- **统一时间轴**：「Topic 生产速率」与「消费者组消费速率」两张图共用同一条时间轴（由后端合并两个指标的采样时间点生成，无采样处留空），刻度与范围完全一致，便于纵向对比生产/消费峰值

> 性能说明：时序数据后端缓存 30 秒（指标本身每分钟才采集一次，刷新/切换时间范围几乎瞬时）；序列超过 12 个时仅显示活跃度（峰值）最高的 12 个，时间点超过 360 个时按分钟桶降采样（取桶内最大值以保留峰值），因此 `24h` 视图下图表会显示「已按 N 分钟聚合」提示。

### 10. 集群配置

管理 Kafka 集群连接配置。

- 列表显示所有集群（含停用），有 ID/名称/地址/协议/Connect地址/状态/备注/操作列
- **添加集群**：模态框，支持 PLAINTEXT / SSL / SASL 协议，可配置 Connect 地址
- **编辑/启停/删除**：操作列按钮
- 侧边栏下拉框自动同步启用的集群

### 11. Connect监控 ✨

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

---

## 常见问题

### Q1: 页面没有数据
确认已在「集群配置」页面添加并启用了集群，然后在左侧下拉框选择正确的集群。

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
- ✅ 监控图表页「实时推送」：基于 WebSocket（STOMP over SockJS）每 15s 自动刷新统计卡片与图表，无需手动刷新；页面卸载自动断开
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
