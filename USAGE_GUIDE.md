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

侧边栏分为三个分组，共 8 个功能页面：

| 分组 | 页面 | 路径 |
|------|------|------|
| 监控 | 集群节点 | `/page/cluster` |
| 监控 | Topic管理 | `/page/topics` |
| 监控 | 消费者组 | `/page/consumers` |
| 监控 | 性能监控 | `/page/performance` |
| 消息 | 消息浏览 | `/page/messages` |
| 消息 | 消息生产 | `/page/producer` |
| 工具 | 监控图表 | `/page/monitor` |
| 工具 | 集群配置 | `/page/cluster-config` |
| 工具 | Connect监控 | `/page/connect` |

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
- **点击「▶ 详情」展开行内详情**：
  - 状态/协议/成员数元数据卡片
  - **分区消费详情表格** — 合并了成员信息与 Offsets 信息
    - Topic | 分区 | 消费者(Client ID) | Host | Offset | Log End | Lag
  - Lag > 0 红色加粗告警
- 点击「统计」查看消费者组汇总（消息总量、积压量等）
- **导出**：点击「导出」下拉菜单，可将消费者组列表导出为 CSV 或 JSON（含状态、成员数、Topic 数、总积压量、总消息数）

### 4. 性能监控 ✨

实时监控 Kafka 集群性能指标。

- **统计卡片**（6 个）：
  - 消息写入速率 (KB/s)
  - 消息读取速率 (KB/s)
  - 请求速率 (req/s)
  - 平均延迟 (ms)
  - 最大延迟 P100 (ms)
  - IO 等待率 (%)
- **实时图表**（4 个）：
  - 消息吞吐量折线图（历史趋势，KB/s）
  - 读写速率对比（双线折线图）
  - 请求延迟分布折线图（平均 + 最大延迟）
  - 连接与 IO 效率柱状图
- **时序图表**（2 个）：
  - 消费者组 Lag 积压趋势（Top 10，阈值颜色告警：>10K 红 / >1K 黄 / 其余绿）
  - 节点健康度在线占比（<100% 黄 / <50% 红）
- **时间范围切换**：右上角下拉框可选近 1 / 6 / 12 / 24 小时，控制时序图表的时间窗口

> 数据来源：AdminClient 内置 metrics（实时指标）+ `metrics_snapshot` 表（时序数据，30 秒采集一次），无需额外 JMX 配置。首次打开需等待集群加载。

### 5. 消息浏览

消费并查看 Kafka 消息。

- 从下拉框选择 Topic（从 MySQL 读取）
- 设置最大消息数（默认 100）和超时（默认 5000ms）
- 表格展示：Partition / Offset / Key / Value / Timestamp / Headers
- **导出消息**：点击「导出消息」下拉菜单，可基于当前所选 Topic 与最大消息数，将消息导出为 CSV 或 JSON

### 6. 消息生产

向 Kafka 发送消息。

- 从下拉框选择 Topic
- 填写 Key（可选）、Value（必填）
- **压缩类型**：无/GZIP/Snappy/LZ4
- **确认模式**：all（最安全）/ leader（平衡）/ none（最快）
- **发送单条**：成功后显示 Partition/Offset，清空内容区
- **批量发送 100 条**：显示汇总（成功 X 条，失败 Y 条）

### 7. 监控图表

可视化监控大盘。

- 统计卡片：集群数量 / Topic 数量 / 消费者组数 / 总积压量
- **节点状态分布**：在线/离线饼图
- **Topic 分区排行**：Top 10 柱状图
- **消费者组 Lag**：Top 15 柱状图（颜色分级：>10K 红 / >1K 黄 / 其余绿）
- **实时推送**：打开「实时推送」开关后，通过 WebSocket 每 15 秒自动刷新统计卡片与图表（无需手动刷新）；关闭开关或离开页面时自动断开连接
- **历史趋势回看**：右上角时间范围切换 `1h / 6h / 24h`，时序折线图（生产速率、消费速率）按所选范围从 MySQL 指标快照读取历史数据

### 8. 集群配置

管理 Kafka 集群连接配置。

- 列表显示所有集群（含停用），有 ID/名称/地址/协议/Connect地址/状态/备注/操作列
- **添加集群**：模态框，支持 PLAINTEXT / SSL / SASL 协议，可配置 Connect 地址
- **编辑/启停/删除**：操作列按钮
- 侧边栏下拉框自动同步启用的集群

### 9. Connect监控 ✨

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
| POST | `/api/kafka/{name}/topics/{t}/partitions` | 增加分区 |
| POST | `/api/kafka/{name}/brokers/{id}/config` | 动态更新 Broker 配置 |
| POST | `/api/kafka/{name}/consume/from-offset` | 从指定分区/offset 消费消息 |
| POST | `/api/kafka/{name}/produce/batch` | 批量发送消息 |

---

## 更新日志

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
