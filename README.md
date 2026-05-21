# Kafka Monitor - Kafka集群监控系统

一个功能完整的Kafka监控和管理系统，基于Spring Boot开发，提供Web界面进行Kafka集群的全面管理。

## 功能特性

### ✅ 已实现功能

1. **集群管理**
   - 查看集群节点列表（Brokers）
   - 动态配置Broker参数

2. **Topic管理**
   - 创建Topic（支持批量创建）
   - 删除Topic
   - 指定分区数和副本数
   - 查看Topic详细信息（分区、offset、配置等）
   - 增加分区数量

3. **消费者组管理**
   - 查看所有消费者组
   - 查看消费者组详情（成员、分配情况）
   - 按消费者组统计：
     - 消息总量
     - 提交总量
     - 积压量（Lag）

4. **消息浏览**
   - 支持消费者客户端按group消费指定topic
   - 可配置消费消息数量和超时时间
   - 表格形式展示消息各维度信息：
     - Partition
     - Offset
     - Key
     - Value
     - Timestamp
     - Headers

5. **消息生产**
   - 模拟生产者发送消息
   - 支持批量发送
   - 自定义Headers
   - 指定分区
   - 支持多种压缩算法：
     - GZIP
     - LZ4
     - Snappy
     - ZSTD

6. **Offset巡检报表**
   - 消费者组统计信息可视化
   - 积压量监控
   - 实时数据展示

7. **多协议认证支持**
   - PLAINTEXT
   - SSL
   - SASL_PLAINTEXT
   - SASL_SSL
   - Kerberos (GSSAPI)
   - SCRAM-SHA-256/512

## 技术栈

- **后端**: Spring Boot 4.0.6 + Java 17
- **Kafka Client**: Apache Kafka Clients
- **前端**: Bootstrap 5 + Vanilla JavaScript
- **模板引擎**: Thymeleaf
- **构建工具**: Maven

## 快速开始

### 前置要求

- Java 17+
- Maven 3.6+
- Kafka集群（本地或远程）

### 配置Kafka集群

编辑 `src/main/resources/application.properties`:

```properties
# 单集群配置
kafka.clusters[0].name=default
kafka.clusters[0].bootstrap-servers=localhost:9092
kafka.clusters[0].security.protocol=PLAINTEXT

# 多集群配置示例
kafka.clusters[1].name=prod-cluster
kafka.clusters[1].bootstrap-servers=prod-kafka-1:9092,prod-kafka-2:9092
kafka.clusters[1].security.protocol=SASL_SSL
kafka.clusters[1].security.sasl-mechanism=PLAIN
kafka.clusters[1].security.jaas-config=org.apache.kafka.common.security.plain.PlainLoginModule required username="user" password="pass";

# SSL配置示例
kafka.clusters[2].name=secure-cluster
kafka.clusters[2].bootstrap-servers=secure-kafka:9093
kafka.clusters[2].security.protocol=SSL
kafka.clusters[2].security.ssl-truststore-location=/path/to/truststore.jks
kafka.clusters[2].security.ssl-truststore-password=password
kafka.clusters[2].security.ssl-keystore-location=/path/to/keystore.jks
kafka.clusters[2].security.ssl-keystore-password=password
kafka.clusters[2].security.ssl-key-password=password
```

### 运行应用

```bash
# 编译项目
mvn clean package

# 运行应用
java -jar target/kafkamonitor-0.0.1-SNAPSHOT.jar

# 或使用Maven直接运行
mvn spring-boot:run
```

访问 http://localhost:8080

## API接口文档

### 集群管理

- `GET /api/kafka/{clusterName}/brokers` - 获取集群节点列表
- `POST /api/kafka/{clusterName}/brokers/{brokerId}/config` - 更新Broker配置

### Topic管理

- `GET /api/kafka/{clusterName}/topics` - 获取所有Topic列表
- `GET /api/kafka/{clusterName}/topics/{topicName}` - 获取Topic详情
- `POST /api/kafka/{clusterName}/topics` - 创建Topic
- `POST /api/kafka/{clusterName}/topics/batch` - 批量创建Topic
- `DELETE /api/kafka/{clusterName}/topics/{topicName}` - 删除Topic
- `POST /api/kafka/{clusterName}/topics/{topicName}/partitions` - 增加分区

### 消费者组管理

- `GET /api/kafka/{clusterName}/consumer-groups` - 获取所有消费者组
- `GET /api/kafka/{clusterName}/consumer-groups/{groupId}` - 获取消费者组详情
- `GET /api/kafka/{clusterName}/consumer-groups/{groupId}/stats` - 获取消费者组统计

### 消息操作

- `POST /api/kafka/{clusterName}/consume` - 消费消息
- `POST /api/kafka/{clusterName}/consume/from-offset` - 从指定offset消费
- `POST /api/kafka/{clusterName}/produce` - 发送单条消息
- `POST /api/kafka/{clusterName}/produce/batch` - 批量发送消息

## 项目结构

```
kafkamonitor/
├── src/main/java/cn/com/cintel/kafkamonitor/
│   ├── config/
│   │   └── KafkaClusterConfig.java          # Kafka集群配置
│   ├── controller/
│   │   ├── KafkaController.java             # REST API控制器
│   │   └── PageController.java              # 页面控制器
│   ├── dto/
│   │   ├── BrokerInfo.java                  # Broker信息DTO
│   │   ├── TopicInfo.java                   # Topic信息DTO
│   │   ├── ConsumerGroupInfo.java           # 消费者组信息DTO
│   │   └── MessageInfo.java                 # 消息信息DTO
│   ├── service/
│   │   ├── KafkaAdminService.java           # Kafka Admin服务
│   │   ├── KafkaClusterManager.java         # 集群管理服务
│   │   └── KafkaMessageService.java         # 消息服务
│   └── KafkamonitorApplication.java         # 主应用类
├── src/main/resources/
│   ├── templates/
│   │   └── index.html                       # 主页面
│   ├── static/
│   │   └── js/
│   │       └── app.js                       # 前端JavaScript
│   └── application.properties               # 应用配置
└── pom.xml                                  # Maven配置
```

## 功能截图说明

### 集群管理
显示所有Broker节点的详细信息，包括ID、Host、Port、Rack等。

### Topic管理
- 查看所有Topic列表
- 显示分区数和副本数
- 支持创建、删除Topic
- 查看Topic详细配置和分区信息

### 消费者组
- 显示所有消费者组及其状态
- 查看组成员和分区分配
- 实时监控offset和lag

### 消息浏览
- 选择Topic进行消息消费
- 配置消费参数（数量、超时时间）
- 表格展示消息的所有维度信息

### 消息生产
- 支持发送单条消息
- 可配置Key、Value、Headers
- 支持多种压缩算法

### 巡检报表
- 可视化展示所有消费者组的统计信息
- 突出显示积压量
- 实时监控面板

## 安全配置示例

### SASL/PLAIN配置
```properties
kafka.clusters[0].security.protocol=SASL_PLAINTEXT
kafka.clusters[0].security.sasl-mechanism=PLAIN
kafka.clusters[0].security.jaas-config=org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="admin-secret";
```

### SSL配置
```properties
kafka.clusters[0].security.protocol=SSL
kafka.clusters[0].security.ssl-truststore-location=/var/private/ssl/kafka.client.truststore.jks
kafka.clusters[0].security.ssl-truststore-password=test1234
kafka.clusters[0].security.ssl-keystore-location=/var/private/ssl/kafka.client.keystore.jks
kafka.clusters[0].security.ssl-keystore-password=test1234
kafka.clusters[0].security.ssl-key-password=test1234
```

### Kerberos配置
```properties
kafka.clusters[0].security.protocol=SASL_PLAINTEXT
kafka.clusters[0].security.sasl-mechanism=GSSAPI
kafka.clusters[0].security.jaas-config=com.sun.security.auth.module.Krb5LoginModule required useKeyTab=true storeKey=true keyTab="/etc/security/keytabs/kafka_client.keytab" principal="kafka-client-1@EXAMPLE.COM";
```

## 注意事项

1. **权限要求**: 确保配置的Kafka用户具有相应的管理权限
2. **网络连通性**: 确保应用服务器能够访问Kafka集群
3. **资源限制**: 大批量消息消费时注意内存使用
4. **生产环境**: 建议启用HTTPS和认证机制

## 未来规划

- [ ] 添加用户认证和授权
- [ ] 支持Kafka Connect管理
- [ ] Schema Registry集成
- [ ] 实时监控图表（使用Chart.js）
- [ ] 告警通知功能
- [ ] 消息搜索和过滤
- [ ] 导出功能（CSV/JSON）

## 许可证

MIT License

## 联系方式

如有问题或建议，请提交Issue。
