# Kafka Monitor - Kafka集群监控系统

一个功能完整的Kafka监控和管理系统，基于Spring Boot开发，提供Web界面进行Kafka集群的全面管理。

## 功能特性

### ✅ 已实现功能

1. **集群节点管理**
   - 查看集群节点列表（Brokers）
   - 在线/离线状态实时探测（绿色/红色徽章）
   - 节点总数/在线数/离线数统计卡片
   - 动态配置Broker参数
   - 节点信息持久化到 MySQL（broker_node 表）

2. **Topic管理**
   - 查看 Topic 列表（分区数、副本因子、内部标识）
   - 创建 Topic（支持批量创建）
   - 删除 Topic
   - 查看 Topic 详细信息（分区详情、offset、配置等）
   - 增加分区数量
   - Topic 信息持久化到 MySQL（topic_record 表）
   - 消息浏览/生产中的 Topic 输入改为下拉框（从 MySQL 读取）

3. **消费者组管理**
   - 查看所有消费者组
   - 查看消费者组详情（成员、分配情况）
   - 按消费者组统计：消息总量、提交总量、积压量（Lag）

4. **消息浏览**
   - 选择 Topic 消费消息（下拉框选择）
   - 可配置消费消息数量和超时时间
   - 表格展示：Partition / Offset / Key / Value / Timestamp / Headers

5. **消息生产**
   - 选择 Topic 发送消息（下拉框选择）
   - 支持批量发送、自定义Headers、指定分区
   - 支持压缩算法：GZIP / LZ4 / Snappy / ZSTD

6. **集群配置管理**（数据库持久化）
   - 可视化添加/编辑/启用/禁用集群
   - 支持 PLAINTEXT / SSL / SASL / Kerberos 认证
   - 配置优先从 MySQL 读取，配置文件兜底

7. **用户认证**
   - 登录/注销（BCrypt 密码加密）
   - Session 管理（JDBC 存储，30分钟超时）

## 技术栈

- **后端**: Spring Boot 4.0.6 + Java 17
- **数据库**: MySQL 8 + Flyway 迁移 + Spring Data JPA
- **Session**: Spring Session JDBC
- **前端**: Bootstrap 5 + Bootstrap Icons + Vanilla JavaScript + Thymeleaf
- **构建**: Maven

## 快速开始

### 前置要求

- Java 17+
- Maven 3.6+
- MySQL 8.0+（数据库 `kafka_monitor`）
- Kafka 集群（本地或远程）

### 1. 配置数据库

```sql
CREATE DATABASE IF NOT EXISTS kafka_monitor DEFAULT CHARSET utf8mb4;
```

编辑 `src/main/resources/application.properties` 中的 MySQL 连接信息。Flyway 会在应用启动时自动创建所有表（6张）。

### 2. 配置Kafka集群

可通过 `application.properties` 配置文件静态定义，也可启动后通过 Web UI「集群配置」页面动态添加。

### 3. 运行

```bash
mvn clean package -DskipTests
java -jar target/kafkamonitor-0.0.1-SNAPSHOT.jar
```

访问 http://localhost:8080 → 登录页（默认账号: admin / 密码: admin）

## API接口文档

### 集群管理
| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/clusters` | 获取所有集群 |
| POST | `/api/clusters` | 添加集群 |
| PUT | `/api/clusters/{id}` | 更新集群 |
| DELETE | `/api/clusters/{id}` | 删除集群 |

### 节点管理
| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/kafka/{clusterName}/brokers` | 获取节点列表（含在线状态） |
| POST | `/api/kafka/{clusterName}/brokers/{brokerId}/config` | 更新 Broker 配置 |

### Topic管理
| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/kafka/{clusterName}/topics` | 获取 Topic 列表（含分区/副本） |
| GET | `/api/kafka/{clusterName}/topic-names` | 获取 Topic 名称列表（下拉框用） |
| GET | `/api/kafka/{clusterName}/topics/{topicName}` | 获取 Topic 详情 |
| POST | `/api/kafka/{clusterName}/topics` | 创建 Topic |
| DELETE | `/api/kafka/{clusterName}/topics/{topicName}` | 删除 Topic |

### 消息操作
| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/api/kafka/{clusterName}/consume` | 消费消息 |
| POST | `/api/kafka/{clusterName}/produce` | 发送消息 |

## 数据库表

| 表名 | 说明 | Flyway 版本 |
|------|------|-------------|
| `kafka_cluster` | 集群配置 | V1 |
| `sys_user` | 系统用户 | V2 |
| `spring_session` | HTTP Session（JDBC） | V3 |
| `broker_node` | 节点信息（在线状态/主机/端口） | V4 |
| `topic_record` | Topic 信息（分区数/副本因子） | V5 |

## 注意事项

1. 离线节点探测超时 3 秒，AdminClient 全局超时 15 秒
2. 消息浏览/生产中的 Topic 下拉框数据来源于 MySQL
3. Kafka 离线时 Topic 列表自动回退到 MySQL 缓存
4. 集群配置优先从数据库读取，配置文件兜底
5. 默认管理员密码为 BCrypt 加密

## 许可证

MIT License
