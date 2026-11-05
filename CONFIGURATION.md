# Kafka Monitor 配置指南

## 配置方式

Kafka Monitor 支持两种配置方式（优先级从高到低）：
1. **数据库配置**（推荐）— 通过 Web UI「集群配置」页面动态添加
2. **配置文件** — `application.properties` 静态定义

> 集群配置优先从 MySQL 读取，配置文件兜底。

## 数据库配置（推荐）

启动应用后，访问「集群配置」页面（`/page/cluster-config`，入口：集群选择门户右上角「集群管理」，或进入监控后侧边栏「系统管理 → 集群配置」），点击「添加集群」即可通过 Web UI 配置。配置自动持久化到 MySQL `kafka_cluster` 表。

## 配置文件方式

### 单集群配置（无认证）

```properties
kafka.clusters[0].name=default
kafka.clusters[0].bootstrap-servers=localhost:9092
kafka.clusters[0].security.protocol=PLAINTEXT
```

### 多集群配置

```properties
# 集群1 - 本地开发
kafka.clusters[0].name=dev
kafka.clusters[0].bootstrap-servers=localhost:9092
kafka.clusters[0].security.protocol=PLAINTEXT

# 集群2 - 测试环境 SASL
kafka.clusters[1].name=test
kafka.clusters[1].bootstrap-servers=test-kafka-1:9092,test-kafka-2:9092
kafka.clusters[1].security.protocol=SASL_PLAINTEXT
kafka.clusters[1].security.sasl-mechanism=PLAIN
kafka.clusters[1].security.jaas-config=org.apache.kafka.common.security.plain.PlainLoginModule required username="user" password="pass";

# 集群3 - 生产环境 SASL_SSL
kafka.clusters[2].name=prod
kafka.clusters[2].bootstrap-servers=prod-kafka-1:9092,prod-kafka-2:9092,prod-kafka-3:9092
kafka.clusters[2].security.protocol=SASL_SSL
kafka.clusters[2].security.sasl-mechanism=SCRAM-SHA-512
kafka.clusters[2].security.jaas-config=org.apache.kafka.common.security.scram.ScramLoginModule required username="produser" password="prodpass";
```

## 安全认证配置示例

### SASL/PLAIN
```properties
kafka.clusters[0].security.protocol=SASL_PLAINTEXT
kafka.clusters[0].security.sasl-mechanism=PLAIN
kafka.clusters[0].security.jaas-config=org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="admin-secret";
```

### SASL/SCRAM-SHA-256 / SHA-512
```properties
kafka.clusters[0].security.protocol=SASL_PLAINTEXT
kafka.clusters[0].security.sasl-mechanism=SCRAM-SHA-256
kafka.clusters[0].security.jaas-config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="admin-secret";
```

### SSL/TLS
```properties
kafka.clusters[0].security.protocol=SSL
kafka.clusters[0].security.ssl-truststore-location=/var/private/ssl/kafka.client.truststore.jks
kafka.clusters[0].security.ssl-truststore-password=truststore-password
kafka.clusters[0].security.ssl-keystore-location=/var/private/ssl/kafka.client.keystore.jks
kafka.clusters[0].security.ssl-keystore-password=keystore-password
kafka.clusters[0].security.ssl-key-password=key-password
```

### Kerberos (GSSAPI)
```properties
kafka.clusters[0].security.protocol=SASL_PLAINTEXT
kafka.clusters[0].security.sasl-mechanism=GSSAPI
kafka.clusters[0].security.jaas-config=com.sun.security.auth.module.Krb5LoginModule required useKeyTab=true storeKey=true keyTab="/etc/security/keytabs/kafka_client.keytab" principal="kafka-client-1@EXAMPLE.COM";
```
需额外 JVM 参数：`-Djava.security.krb5.conf=/etc/krb5.conf -Djavax.security.auth.useSubjectCredsOnly=false`

## application.properties 完整示例

```properties
spring.application.name=kafkamonitor
server.port=8080

# 禁用 Docker Compose 自动启动（如需由 IDE 自动拉起依赖可改为 true）
spring.docker.compose.enabled=false

# H2 控制台（开发调试用，可访问 /h2-console）
spring.h2.console.enabled=true
spring.h2.console.path=/h2-console

# MySQL 数据源（必须）
spring.datasource.url=jdbc:mysql://localhost:3306/kafka_monitor?useUnicode=true&characterEncoding=utf8&useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true
spring.datasource.username=root
spring.datasource.password=root
spring.datasource.driver-class-name=com.mysql.cj.jdbc.Driver

# JPA + Flyway
spring.jpa.hibernate.ddl-auto=none
spring.jpa.show-sql=true
spring.jpa.properties.hibernate.dialect=org.hibernate.dialect.MySQLDialect
spring.flyway.enabled=true
spring.flyway.baseline-on-migrate=true
spring.flyway.locations=classpath:db/migration

# Flyway 已生效：启动时自动执行 classpath:db/migration 下未应用的脚本（当前至 V27）。
# 项目根目录的 database_init.sql 为等价的手动初始化脚本，二者需保持同步。

# 巡检报告：保留天数 / 定时巡检（默认关闭）
inspection.retention-days=30
inspection.schedule.enabled=false
inspection.schedule.cron=0 0 8 * * ?

# 消费/生产量统计：保留天数
consumption.retention-days=7

# Session JDBC
spring.session.store-type=jdbc
server.servlet.session.timeout=30m

# 集群配置（可选，也可通过 Web UI 动态添加）
kafka.clusters[0].name=local-dev
kafka.clusters[0].bootstrap-servers=localhost:9092
kafka.clusters[0].security.protocol=PLAINTEXT
```

> 注意：Session 超时在 Spring Boot 4 中使用 `server.servlet.session.timeout` 配置。

## Docker Compose 启动 Kafka

```yaml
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
```

## 运行应用

```bash
mvn clean package -DskipTests
java -jar target/kafkamonitor-0.0.1-SNAPSHOT.jar
```

访问 http://localhost:8080，首次使用需在「集群配置」页面（集群门户「集群管理」或侧边栏「系统管理 → 集群配置」）添加集群。

## Docker 部署与外部配置

镜像不内置数据库连接，运行时从容器内 `/app/config/` 加载配置：

| 方式 | 做法 | 优先级 |
|------|------|--------|
| 配置文件（推荐） | 宿主机 `docker/config/application.properties` 挂载到 `/app/config:ro`，镜像设置 `SPRING_CONFIG_ADDITIONAL_LOCATION=optional:file:/app/config/` | 中 |
| 环境变量 | `-e SPRING_DATASOURCE_URL=... -e SPRING_DATASOURCE_USERNAME=... -e SPRING_DATASOURCE_PASSWORD=...` | 高 |
| 镜像内默认 | 打包在 jar 内的 `application.properties`（含开发默认值） | 低 |

```bash
cp docker/config/application.properties.example docker/config/application.properties
docker build -t kafka-monitor:latest .
docker run -d --name kafka-monitor -p 8080:8080 \
  -v "$(pwd)/docker/config:/app/config:ro" kafka-monitor:latest
```

> 配置文件仅需覆盖需要变更的项（如 `spring.datasource.*`），其余沿用镜像内默认值；修改后重启容器生效，无需重新构建。

## 故障排查

| 问题 | 检查项 |
|------|--------|
| 连接失败 | bootstrap-servers 地址、网络连通性、防火墙 |
| 认证失败 | 用户名密码、JAAS 配置格式、Kafka 服务端配置 |
| SSL 证书 | 证书路径、密码、是否过期 |
| 权限不足 | 集群 Describe/Alter 权限、Topic Read/Write/Delete 权限、AlterConfigs/DescribeConfigs、DeleteRecords（截断消息）、Alter（副本重分配/Leader 选举）、Read/Write Offset（消费位点重置/删除消费者组） |

## AdminClient 超时配置（内置默认值）

为避免离线节点导致请求无限阻塞，`KafkaAdminService` 会为所有 AdminClient 自动应用以下超时默认值（可通过集群配置覆盖）：

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `default.api.timeout.ms` | 15000 | 所有 AdminClient 操作默认超时 |
| `request.timeout.ms` | 10000 | 单次请求超时 |
| `retries` | 2 | 重试次数（默认 Integer.MAX_VALUE，离线时会无限重试） |
| `socket.connection.setup.timeout.ms` | 5000 | 连接建立超时 |
| `connections.max.idle.ms` | 300000 | 连接最大空闲时间 |

## 登录安全与审计

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `security.audit.retention-days` | 180 | 审计日志保留天数，每日自动清理 |

> 登录失败锁定策略当前为内置常量：**连续失败 5 次锁定 15 分钟**（持久化到 `sys_user` 表，多实例部署同样有效）；管理员可在「系统管理 → 用户管理」手动解锁。
> 权限模型为 RBAC：用户可拥有多个角色，权限取并集；所有写接口由 `@RequirePermission` 强制鉴权，未标注的 `/api` 写请求默认拒绝。

## 巡检报告 PDF 导出

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `inspection.pdf.font-path` | 空 | 导出 PDF 使用的字体文件（.ttf/.ttc/.otf）。留空则按顺序自动探测系统 CJK 字体（Windows：`msyh.ttc`/`simhei.ttf`/`simsun.ttc`；Linux：`wqy-zenhei`/`wqy-microhei`/`Noto Sans CJK`；macOS：`PingFang`）。均未找到时回退内置 `STSong-Light`（**非嵌入**，依赖阅读器字体替换） |
| `inspection.retention-days` | 30 | 巡检报告保留天数，每日 03:30 自动清理 |

> 日志出现 `未找到可嵌入的中文字体，回退使用内置 CJK 字体 STSong-Light（非嵌入）` 时，PDF 内中文通常仍能正常显示（多数阅读器会做字体替换），但文件**不自带字体**。
> 若要消除该提示并保证在任意阅读器显示一致，任选其一：
> 1. 在服务器安装 CJK 字体（Debian/Ubuntu：`apt install fonts-wqy-microhei` 或 `fonts-noto-cjk`）后重启应用；
> 2. 直接指定字体文件，例如 `inspection.pdf.font-path=C:/Windows/Fonts/simhei.ttf`（Linux 示例 `/usr/share/fonts/truetype/wqy/wqy-microhei.ttc`）。

## 性能优化

```bash
java -Xms512m -Xmx2g -XX:+UseG1GC -XX:MaxGCPauseMillis=20 -jar kafkamonitor.jar
```

## 安全建议

- 生产环境使用 SASL_SSL + HTTPS
- 密码通过环境变量注入，勿硬编码
- 配置文件权限设为 600
- 限制访问 IP / 使用内网访问
