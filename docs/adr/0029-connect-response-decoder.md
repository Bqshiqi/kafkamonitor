# ADR 0029：Connect 出站响应纯解码器（ConnectResponseDecoder）

- 状态：已接受
- 日期：2026-12-23

## 上下文

ADR 0014 将 Kafka Connect 出站 HTTP 内聚到 `DefaultConnectClient`，但 `getConnectorDetail`
与 `listConnectorPlugins` 仍内联弱解码：裸强转 `(Map) statusResp.get("connector")`、
`((Number) t.get("id")).intValue()`、`(Map<String,Object>) o` 在响应类型不符时会抛 CCE；
`config` 的 `String.valueOf(e.getValue())` 会把 null 变成 `"null"` 字符串。逻辑与 RestClient
耦合，无法脱离 HTTP 端点单测。

## 决定

1. 新建纯静态类 `service/connect/ConnectResponseDecoder`（无 Spring/HTTP/DB 依赖）：
   `decodeStatus` 返回内部 record `ConnectorStatus(state, workerId, trace)`；
   `decodeTasks` 返回 `List<TaskInfo>`；`decodePlugins` 返回 `List<ConnectorPluginInfo>`；
   `decodeConfig` 返回 `Map<String, String>`。四个方法入参均为 `Object`，以便在方法边界
   直接做 `instanceof Map` / `instanceof List` 保护（避免 Java 21 下对已声明 Map/List 的
   冗余模式匹配编译错误，也省去调用侧强转）；字段提取复用现有 typed DTO 与 null 安全 `asString`。
2. `DefaultConnectClient.getConnectorDetail` / `listConnectorPlugins` 改为调用 decoder；
   保持 `type` 字段解码、请求路径与返回结构不变。非预期类型降级为 null / 空集合 / id=0；
   `decodeConfig` 跳过 null 值键，避免 `"null"` 串，非 Map 入参返回空 Map。
3. 新增 `ConnectResponseDecoderTest` 纯单测，覆盖正常解码、异常类型降级、null 值与空集合。

## 为什么

- 深化 ADR 0014 的 adapter 内部职责划分：HTTP 取数与响应解码分离，裸强转 CCE 收敛为可测降级。
- 不扩大 port 契约，避免影响 `KafkaConnectService` 编排与既有 controller / 前端。

## 边界

- 不改 `ConnectClient` 接口、HTTP 契约、写入接口的 `Map` 返回与 `testConnection` 的
  `String.valueOf` 弱转换（ADR 0014 :57-58）；`testConnection` / `listConnectorNames`
  保持原样，双次 baseUrl 查找断言保留。
- 不改 ADR 0001-0028、GLOSSARY.md、第六轮 #1-#4 未提交改动、docs/agents、CLAUDE.md 与两份 docx；
  不写真实凭据。
