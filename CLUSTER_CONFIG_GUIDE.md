# Kafka集群配置管理功能说明

## 功能概述

通过 Web UI 动态管理 Kafka 集群配置，数据持久化到 MySQL 数据库。支持 PLAINTEXT / SSL / SASL 等多种认证协议。

## 数据库

### kafka_cluster 表（V1）

| 字段 | 说明 |
|------|------|
| `id` | 主键（自增） |
| `cluster_name` | 集群名称（唯一） |
| `bootstrap_servers` | Broker 地址 |
| `security_protocol` | 安全协议 |
| `sasl_mechanism` | SASL 机制 |
| `sasl_jaas_config` | JAAS 配置 |
| `ssl_truststore_location` / `_password` | SSL Truststore |
| `ssl_keystore_location` / `_password` | SSL Keystore |
| `ssl_key_password` | SSL Key 密码 |
| `enabled` | 启用状态 |
| `connect_url` | Kafka Connect REST 地址（如 http://127.0.0.1:8083） |
| `remark` | 备注 |
| `create_time` / `update_time` | 时间戳 |

应用启动时 Flyway 自动执行 V1 脚本创建表（`spring.flyway.baseline-on-migrate=true`）。

> Flyway 已随 `spring-boot-starter-parent` 自动装配生效（`spring.flyway.enabled=true`，`pom.xml` 引入 `flyway-core` + `flyway-mysql`），`db/migration` 下的脚本按版本顺序自动执行；若在既有库上首次接入，`spring.flyway.baseline-on-migrate=true` 会以当前库为基线。

## 核心类

| 类 | 职责 |
|----|------|
| `KafkaCluster.java` | JPA 实体，映射 `kafka_cluster` 表 |
| `KafkaClusterRepository.java` | 数据访问接口 |
| `KafkaClusterService.java` | 业务逻辑（CRUD + 启停），JAAS 规范化，发布集群变更事件 |
| `KafkaClusterController.java` | REST API 接口；`/api/clusters/enabled` 返回脱敏副本 |
| `KafkaAdminService.java` | Admin 接口缓存与生命周期、事件驱动失效 |
| `ClusterConnectionConfig.java` | 统一连接配置解析（DB 优先 + 配置兜底），按 admin/consumer/producer 派生 Properties |
| `ClusterConfigChangedEvent.java` | 集群变更事件（create/update/delete/toggle 发布，含旧名），监听方据此失效缓存 |

## 配置加载优先级

由 `ClusterConnectionConfig` 统一解析，按角色派生 Properties：

1. 数据库中的启用状态配置（存在且启用时优先）
2. `application.properties` 配置文件（DB 未命中或未启用时兜底）

- 按 admin / consumer / producer 三种角色派生各自的连接属性（引导地址 + 安全配置 + 角色专属默认值）
- 安全协议门控：`SASL_PLAINTEXT` / `SASL_SSL` 才写入 `sasl.mechanism` 与 `sasl.jaas.config`；`SSL` / `SASL_SSL` 才写入 SSL 证书与密码
- JAAS 规范化：自动剥离误粘贴的 `sasl.jaas.config=` 前缀；空值不覆盖已有凭据

## REST API

| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/clusters/enabled` | 获取启用的集群 |
| GET | `/api/clusters` | 获取所有集群 |
| GET | `/api/clusters/name/{name}` | 按名称查询 |
| POST | `/api/clusters` | 创建集群 |
| PUT | `/api/clusters/{id}` | 更新集群 |
| DELETE | `/api/clusters/{id}` | 删除集群 |
| PATCH | `/api/clusters/{id}/toggle` | 启用/禁用 |

## 前端功能

集群配置为独立页面（不显示侧边栏、内容占满整宽），有两个入口：

- 集群选择门户右上角「集群管理」
- 进入监控后侧边栏「系统管理 → 集群配置」（需 `cluster:manage`，ADMIN 可见）

URL: `/page/cluster-config`

### 功能特性

1. **集群列表** — 显示所有集群（含停用的），含名称/地址/协议/状态/备注/操作列
2. **添加集群** — 模态框表单，动态显示 SASL/SSL 字段
3. **编辑集群** — 点击编辑按钮修改配置；编辑弹窗实时拉取全量配置（含凭据）回填，不依赖页面缓存；JAAS 留空不覆盖已有凭据
4. **启用/禁用** — 切换开关，停用的集群不出现在集群选择门户的「进入监控」列表中
5. **删除集群** — 确认后物理删除
6. **凭据脱敏** — `/api/clusters/enabled` 返回非托管脱敏副本（不含 SASL/SSL 凭据），进入监控不会清空数据库凭据

## 使用流程

1. 确保 MySQL 已启动，数据库 `kafka_monitor` 已创建
2. 启动应用，Flyway 自动建表并执行迁移脚本
3. 登录后在集群选择门户点「新建集群」，或进入监控后点侧边栏「系统管理 → 集群配置」
4. 点击「添加集群」配置 Kafka 信息
5. 配置完成后，集群出现在集群选择门户的卡片列表中
6. 在门户点「进入监控」，即可对该集群的监控页面进行操作

## API 调用示例

```bash
# 添加集群
curl -X POST http://localhost:8080/api/clusters \
  -H "Content-Type: application/json" \
  -d '{"clusterName":"staging","bootstrapServers":"staging-kafka:9092","securityProtocol":"PLAINTEXT","enabled":true,"remark":"测试环境"}'

# 获取启用的集群
curl http://localhost:8080/api/clusters/enabled

# 禁用集群
curl -X PATCH http://localhost:8080/api/clusters/1/toggle \
  -H "Content-Type: application/json" -d '{"enabled": false}'

# 删除集群
curl -X DELETE http://localhost:8080/api/clusters/1
```

## 注意事项

1. SSL/SASL 密码明文存储在数据库，请确保数据库安全
2. 集群名称必须唯一，建议英文小写
3. Broker 地址用逗号分隔：`host1:9092,host2:9092`
4. 添加/修改配置后连接自动刷新：配置变更后由 `ClusterConfigChangedEvent` 统一失效 Admin 缓存与集群 ID 缓存（改名时旧名一并失效），无需重启应用
5. 删除集群前确认无数据引用
6. JAAS 框只填等号右侧的值（含 `ScramLoginModule` 类名、用户名/密码、结尾分号），**不要填 `sasl.jaas.config=` 前缀**；服务端会自动剥离误粘贴的前缀
7. 编辑时 JAAS 留空表示不修改，不会覆盖已有凭据；需显式清空请传 `clearSaslJaasConfig: true`
