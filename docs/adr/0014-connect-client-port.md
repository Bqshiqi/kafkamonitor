# ADR 0014：为 Kafka Connect 建立 typed ConnectClient port

- 状态：已接受
- 日期：2026-12-22

## 上下文

`KafkaConnectService` 同时承担编排与出站 HTTP：`buildClient()` 每次新建
`SimpleClientHttpRequestFactory`（connectTimeout=5s / readTimeout=15s）与 `RestClient`，
`resolveBaseUrl()` 按 (clusterName, connectName) 查 `connect_cluster`、再以 connectName 兜底
`kafka_cluster.connectUrl`，11 个方法内联 HTTP 调用。URL 解析、超时与弱解码与业务编排混在一起，
无法在不连真实 Connect 的前提下单测；`testConnection` 还返回弱类型 `Map<String,Object>`。

## 决定

1. 新建 `service/connect/ConnectClient`：11 个 typed 方法（testConnection /
   listConnectorNames / getConnectorDetail / createConnector / updateConnectorConfig /
   deleteConnector / pauseConnector / resumeConnector / restartConnector / restartTask /
   listConnectorPlugins）。Service 只传 clusterName / connectName。
2. 新建 `@Service DefaultConnectClient`：`resolveBaseUrl` / `normalizeUrl` / `buildClient` /
   5s-15s 超时 / RestClient 构造全部下沉；HTTP 调用与错误降级语义原样搬迁。
3. 新建 `dto/ConnectTestResult`（`success` / `url` / `version` / `commit` / `kafkaClusterId`，
   另保留 `error` 以承载历史失败消息），替代 testConnection 的 Map 封套。
4. `KafkaConnectService` 收为编排：11 方法改调 port；`listConnectors` 的逐项 catch 降级保留；
   `testConnection` 返回 typed 结果。移除 KafkaClusterService 注入（URL 解析已迁出），
   保留 ConnectClusterService 仅供实例 CRUD。
5. **Connect 实例 CRUD 的 400/500 从 controller 移到 Service**：新增
   `createConnectCluster` / `updateConnectCluster` / `deleteConnectCluster`，
   `RuntimeException → ResponseStatusException(400, e.getMessage())`，
   其它 `Exception → 500`；controller 删除 3 处就地 catch，异常冒泡到
   `GlobalExceptionHandler`（其对 ResponseStatusException 保留状态码）。
6. controller 的 `testConnection` 用 `ApiResultAdapter` 平铺历史顶层字段：成功时写
   url/version/commit/kafka_cluster_id 四键，失败时仅写 url（与原 `containsKey` 行为一致，
   避免多出 null 顶层键）；`data` 仍为 null，字段名与取值不变。
7. 新增 `ConnectClientTest`（JDK HttpServer mock HTTP，覆盖 URL 回退顺序、去尾斜杠、
   typed 解析、非 2xx/网络错误降级）与 `KafkaConnectServiceTest`（mock port，覆盖编排、
   逐项降级与 400/500）。

## 为什么

- typed seam 把「取数 + 解码 + 降级」与「编排」分离，Connector 逻辑可脱离 HTTP/Kafka 单测。
- 状态码映射收口到 Service + Advice 后，新增端点不再重复手写 catch 模板（与 ADR 0007 一致）。
- `ConnectClusterService` 不改，避免触碰既有实例管理语义。

## 与 ADR 0007 的关系

ADR 0007 第 4 条明确保留 Kafka Connect 实例 CRUD 的 400/500；本 ADR **不改变该状态契约**，
只把实现位置从 controller 的就地 catch 移到 Service 的 `ResponseStatusException` +
`GlobalExceptionHandler` 状态保留。0007 原文不变。

## 边界

- 不改 `ConnectClusterService`、不改 HTTP 状态契约、不改前端。
- 超时 5s/15s 内聚在 adapter，单测未直接断言其数值（需等待读超时，成本高），
  由代码搬迁保证与原实现一致。
- `createConnector` / `updateConnectorConfig` 保留 `Map<String,Object>` 返回以减少改动；
  `testConnection` 的 version/commit/kafka_cluster_id 用 `String.valueOf` 弱转换，
  与 Kafka Connect 实际返回的 string 字段一致。
