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
| `KafkaClusterService.java` | 业务逻辑（CRUD + 启停） |
| `KafkaClusterController.java` | REST API 接口 |
| `KafkaAdminService.java` | AdminClient 管理，配置加载优先级 |

## 配置加载优先级

1. 数据库中的启用状态配置
2. `application.properties` 配置文件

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
3. **编辑集群** — 点击编辑按钮修改配置
4. **启用/禁用** — 切换开关，停用的集群不出现在集群选择门户的「进入监控」列表中
5. **删除集群** — 确认后物理删除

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
4. 添加/修改配置后连接自动刷新
5. 删除集群前确认无数据引用
