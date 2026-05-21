# Kafka Monitor 配置指南

## 基本配置

### 单集群配置（无认证）

```properties
kafka.clusters[0].name=default
kafka.clusters[0].bootstrap-servers=localhost:9092
kafka.clusters[0].security.protocol=PLAINTEXT
```

### 多集群配置

```properties
# 集群1 - 本地开发环境
kafka.clusters[0].name=dev
kafka.clusters[0].bootstrap-servers=localhost:9092
kafka.clusters[0].security.protocol=PLAINTEXT

# 集群2 - 测试环境
kafka.clusters[1].name=test
kafka.clusters[1].bootstrap-servers=test-kafka-1:9092,test-kafka-2:9092
kafka.clusters[1].security.protocol=SASL_PLAINTEXT
kafka.clusters[1].security.sasl-mechanism=PLAIN
kafka.clusters[1].security.jaas-config=org.apache.kafka.common.security.plain.PlainLoginModule required username="testuser" password="testpass";

# 集群3 - 生产环境
kafka.clusters[2].name=prod
kafka.clusters[2].bootstrap-servers=prod-kafka-1:9092,prod-kafka-2:9092,prod-kafka-3:9092
kafka.clusters[2].security.protocol=SASL_SSL
kafka.clusters[2].security.sasl-mechanism=SCRAM-SHA-512
kafka.clusters[2].security.jaas-config=org.apache.kafka.common.security.scram.ScramLoginModule required username="produser" password="prodpass";
```

## 安全配置示例

### 1. SASL/PLAIN 认证

```properties
kafka.clusters[0].security.protocol=SASL_PLAINTEXT
kafka.clusters[0].security.sasl-mechanism=PLAIN
kafka.clusters[0].security.jaas-config=org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="admin-secret";
```

### 2. SASL/SCRAM-SHA-256

```properties
kafka.clusters[0].security.protocol=SASL_PLAINTEXT
kafka.clusters[0].security.sasl-mechanism=SCRAM-SHA-256
kafka.clusters[0].security.jaas-config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="admin-secret";
```

### 3. SASL/SCRAM-SHA-512

```properties
kafka.clusters[0].security.protocol=SASL_PLAINTEXT
kafka.clusters[0].security.sasl-mechanism=SCRAM-SHA-512
kafka.clusters[0].security.jaas-config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="admin-secret";
```

### 4. SSL/TLS 加密

```properties
kafka.clusters[0].security.protocol=SSL
kafka.clusters[0].security.ssl-truststore-location=/var/private/ssl/kafka.client.truststore.jks
kafka.clusters[0].security.ssl-truststore-password=truststore-password
kafka.clusters[0].security.ssl-keystore-location=/var/private/ssl/kafka.client.keystore.jks
kafka.clusters[0].security.ssl-keystore-password=keystore-password
kafka.clusters[0].security.ssl-key-password=key-password
```

### 5. SASL_SSL (SASL + SSL)

```properties
kafka.clusters[0].security.protocol=SASL_SSL
kafka.clusters[0].security.sasl-mechanism=PLAIN
kafka.clusters[0].security.jaas-config=org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="admin-secret";
kafka.clusters[0].security.ssl-truststore-location=/var/private/ssl/kafka.client.truststore.jks
kafka.clusters[0].security.ssl-truststore-password=truststore-password
```

### 6. Kerberos (GSSAPI)

```properties
kafka.clusters[0].security.protocol=SASL_PLAINTEXT
kafka.clusters[0].security.sasl-mechanism=GSSAPI
kafka.clusters[0].security.jaas-config=com.sun.security.auth.module.Krb5LoginModule required useKeyTab=true storeKey=true keyTab="/etc/security/keytabs/kafka_client.keytab" principal="kafka-client-1@EXAMPLE.COM";
```

注意：使用Kerberos时，还需要在JVM启动参数中配置：
```bash
-Djava.security.krb5.conf=/etc/krb5.conf
-Djavax.security.auth.useSubjectCredsOnly=false
```

### 7. OAuthBearer

```properties
kafka.clusters[0].security.protocol=SASL_SSL
kafka.clusters[0].security.sasl-mechanism=OAUTHBEARER
kafka.clusters[0].security.jaas-config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required;
```

## 完整配置示例

### application.properties

```properties
spring.application.name=kafkamonitor
server.port=8080

# Kafka集群配置
kafka.clusters[0].name=local-dev
kafka.clusters[0].bootstrap-servers=localhost:9092
kafka.clusters[0].security.protocol=PLAINTEXT

# 可选：添加更多集群
# kafka.clusters[1].name=prod-cluster
# kafka.clusters[1].bootstrap-servers=prod-1:9092,prod-2:9092
# kafka.clusters[1].security.protocol=SASL_SSL
# kafka.clusters[1].security.sasl-mechanism=SCRAM-SHA-512
# kafka.clusters[1].security.jaas-config=org.apache.kafka.common.security.scram.ScramLoginModule required username="monitor" password="secret";
```

## Docker Compose 快速启动Kafka

创建 `docker-compose.yml`:

```yaml
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:latest
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:latest
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
```

运行：
```bash
docker-compose up -d
```

## 运行应用

```bash
# 编译
mvn clean package

# 运行
java -jar target/kafkamonitor-0.0.1-SNAPSHOT.jar

# 或直接运行
mvn spring-boot:run
```

访问 http://localhost:8080

## 故障排查

### 1. 连接失败
- 检查bootstrap-servers地址是否正确
- 确认网络连通性
- 验证防火墙设置

### 2. 认证失败
- 检查用户名和密码
- 验证JAAS配置格式
- 确认Kafka服务端配置了对应的认证机制

### 3. SSL证书问题
- 确保证书路径正确
- 验证证书密码
- 检查证书是否过期

### 4. 权限不足
确保配置的用戶具有以下权限：
- Describe集群
- Create/Delete Topics
- Describe Consumer Groups
- Read/Write Topics

## 性能优化

### JVM参数建议

```bash
java -Xms512m -Xmx2g \
     -XX:+UseG1GC \
     -XX:MaxGCPauseMillis=20 \
     -jar kafkamonitor-0.0.1-SNAPSHOT.jar
```

### Kafka Consumer配置优化

在代码中可以根据需要调整：
- `fetch.min.bytes`: 最小拉取字节数
- `fetch.max.wait.ms`: 最大等待时间
- `max.poll.records`: 每次轮询最大记录数

## 安全建议

1. **生产环境**：
   - 启用HTTPS
   - 使用强认证机制（SASL_SSL）
   - 定期更换密码
   - 限制管理权限

2. **敏感信息保护**：
   - 不要将密码硬编码在配置文件中
   - 使用环境变量或密钥管理服务
   - 配置文件权限设置为600

3. **网络隔离**：
   - 限制访问IP
   - 使用VPN或内网访问
   - 启用防火墙规则
