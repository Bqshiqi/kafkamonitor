# Kafka集群配置管理功能说明

## 功能概述

本功能将Kafka地址信息从配置文件配置改为页面配置，并将配置信息保存至MySQL数据库。

## 主要改动

### 1. 数据库相关

#### 1.1 MySQL表结构
- 表名: `kafka_cluster`
- 位置: `src/main/resources/db/migration/V1__Create_kafka_cluster_table.sql`

主要字段:
- `id`: 主键ID（自增）
- `cluster_name`: 集群名称（唯一）
- `bootstrap_servers`: Kafka Broker地址
- `security_protocol`: 安全协议（PLAINTEXT/SSL/SASL_PLAINTEXT/SASL_SSL）
- `sasl_mechanism`: SASL认证机制
- `sasl_jaas_config`: SASL JAAS配置
- `ssl_truststore_location`: SSL Truststore路径
- `ssl_truststore_password`: SSL Truststore密码
- `ssl_keystore_location`: SSL Keystore路径
- `ssl_keystore_password`: SSL Keystore密码
- `ssl_key_password`: SSL Key密码
- `enabled`: 是否启用
- `remark`: 备注说明
- `create_time`: 创建时间
- `update_time`: 更新时间

#### 1.2 数据库初始化方式
方式一: 使用Flyway自动迁移（推荐）
- 应用启动时会自动执行V1脚本创建表
- 配置: `spring.flyway.baseline-on-migrate=true`

方式二: 手动执行SQL脚本
- 执行 `database_init.sql` 文件

### 2. 后端配置

#### 2.1 添加的依赖 (pom.xml)
```xml
<!-- MySQL驱动 -->
<dependency>
    <groupId>com.mysql</groupId>
    <artifactId>mysql-connector-j</artifactId>
    <scope>runtime</scope>
</dependency>

<!-- Flyway数据库迁移 -->
<dependency>
    <groupId>org.flywaydb</groupId>
    <artifactId>flyway-core</artifactId>
</dependency>
<dependency>
    <groupId>org.flywaydb</groupId>
    <artifactId>flyway-mysql</artifactId>
</dependency>
```

#### 2.2 application.properties配置
```properties
# MySQL数据源配置
spring.datasource.url=jdbc:mysql://localhost:3306/kafka_monitor?useUnicode=true&characterEncoding=utf8&useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true
spring.datasource.username=root
spring.datasource.password=root
spring.datasource.driver-class-name=com.mysql.cj.jdbc.Driver

# JPA配置
spring.jpa.hibernate.ddl-auto=none
spring.jpa.show-sql=true
spring.jpa.properties.hibernate.dialect=org.hibernate.dialect.MySQLDialect

# Flyway配置
spring.flyway.enabled=true
spring.flyway.baseline-on-migrate=true
spring.flyway.locations=classpath:db/migration
```

**注意**: 请根据实际情况修改MySQL连接信息（用户名、密码、数据库名等）

### 3. 新增核心类

#### 3.1 Entity层
- `KafkaCluster.java`: 数据库实体类，映射`kafka_cluster`表

#### 3.2 Repository层
- `KafkaClusterRepository.java`: 数据访问接口，提供CRUD操作

#### 3.3 Service层
- `KafkaClusterService.java`: 业务逻辑层
  - 集群配置的增删改查
  - 启用/禁用集群
  - 将数据库配置转换为Kafka AdminClient配置

#### 3.4 Controller层
- `KafkaClusterController.java`: REST API接口
  - `GET /api/clusters/enabled`: 获取所有启用的集群
  - `GET /api/clusters`: 获取所有集群（包括禁用的）
  - `GET /api/clusters/name/{clusterName}`: 根据名称获取集群
  - `POST /api/clusters`: 创建新集群
  - `PUT /api/clusters/{id}`: 更新集群
  - `DELETE /api/clusters/{id}`: 删除集群
  - `PATCH /api/clusters/{id}/toggle`: 启用/禁用集群

### 4. 修改的核心类

#### 4.1 KafkaAdminService.java
修改内容:
- 优先从数据库读取集群配置
- 如果数据库没有配置，则回退到配置文件读取
- 新增`buildAdminPropertiesFromDb()`方法从数据库实体构建配置
- 新增`refreshConnection()`方法刷新集群连接

配置加载优先级:
1. 数据库中的启用状态配置
2. application.properties配置文件

### 5. 前端功能

#### 5.1 新增页面
在导航栏新增"集群配置"菜单项，进入集群配置管理页面。

#### 5.2 功能特性
1. **集群列表展示**
   - 显示所有启用的集群
   - 显示集群名称、Broker地址、安全协议、状态、备注等信息

2. **添加集群**
   - 支持配置多种安全协议: PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL
   - 动态显示SASL配置字段（当选择SASL协议时）
   - 动态显示SSL配置字段（当选择SSL或SASL_SSL协议时）
   - 支持配置启用/禁用状态

3. **集群操作**
   - 启用/禁用集群
   - 删除集群配置

4. **集群选择器**
   - 自动加载所有启用的集群到主界面集群选择器
   - 可快速切换操作的集群

### 6. 使用流程

#### 6.1 首次使用
1. 确保MySQL服务已启动
2. 修改`application.properties`中的MySQL连接信息
3. 启动Spring Boot应用
4. Flyway会自动创建`kafka_cluster`表
5. 访问系统，点击"集群配置"菜单
6. 点击"添加集群"按钮，配置Kafka集群信息
7. 配置完成后，集群会自动出现在左侧集群选择器中

#### 6.2 添加集群示例
1. 输入集群名称: `production`
2. 输入Broker地址: `kafka1:9092,kafka2:9092,kafka3:9092`
3. 选择安全协议: `PLAINTEXT`（或其他协议）
4. 填写备注（可选）
5. 点击"保存"

#### 6.3 使用新配置的集群
在主页左侧选择器中选择刚添加的集群，即可对该集群进行操作。

### 7. 注意事项

1. **数据安全**: SSL密码和SASL密码会以明文存储在数据库中，请确保数据库安全
2. **集群名称**: 必须唯一，建议用英文或小写字母命名
3. **Broker地址**: 多个Broker用逗号分隔，如`host1:9092,host2:9092,host3:9092`
4. **配置生效**: 添加或修改集群配置后，连接会被自动刷新
5. **删除集群**: 删除前请确保该集群没有被其他数据引用

### 8. API调用示例

#### 添加集群
```bash
curl -X POST http://localhost:8080/api/clusters \
  -H "Content-Type: application/json" \
  -d '{
    "clusterName": "staging",
    "bootstrapServers": "staging-kafka:9092",
    "securityProtocol": "PLAINTEXT",
    "enabled": true,
    "remark": "测试环境"
  }'
```

#### 获取所有启用的集群
```bash
curl http://localhost:8080/api/clusters/enabled
```

#### 启用/禁用集群
```bash
curl -X PATCH http://localhost:8080/api/clusters/1/toggle \
  -H "Content-Type: application/json" \
  -d '{"enabled": false}'
```

#### 删除集群
```bash
curl -X DELETE http://localhost:8080/api/clusters/1
```

### 9. 后续优化建议

1. 增加集群配置的编辑功能
2. 添加集群健康检查和连接测试
3. 支持批量导入/导出集群配置
4. 增加配置变更历史记录
5. 对敏感信息（密码）进行加密存储
6. 添加集群监控和告警功能
