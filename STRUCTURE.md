# Kafka Monitor 项目结构

## 完整目录树

```
kafkamonitor/
│
├── src/
│   ├── main/
│   │   ├── java/cn/com/cintel/kafkamonitor/
│   │   │   ├── KafkamonitorApplication.java          # Spring Boot主启动类
│   │   │   │
│   │   │   ├── config/                                # 配置类目录
│   │   │   │   ├── KafkaClusterConfig.java           # Kafka集群配置类
│   │   │   │   ├── LoginInterceptor.java             # 登录拦截器
│   │   │   │   └── WebMvcConfig.java                 # Web MVC配置
│   │   │   │
│   │   │   ├── controller/                            # 控制器目录
│   │   │   │   ├── AuthController.java               # 认证控制器（登录/注销）
│   │   │   │   ├── KafkaClusterController.java       # 集群CRUD控制器
│   │   │   │   ├── KafkaController.java              # Kafka REST API控制器
│   │   │   │   └── PageController.java               # 页面路由控制器
│   │   │   │
│   │   │   ├── dto/                                   # 数据传输对象目录
│   │   │   │   ├── BrokerInfo.java                   # Broker DTO（含在线状态）
│   │   │   │   ├── ConsumerGroupInfo.java            # 消费者组信息DTO
│   │   │   │   ├── MessageInfo.java                  # 消息信息DTO
│   │   │   │   └── TopicInfo.java                    # Topic信息DTO
│   │   │   │
│   │   │   ├── entity/                                # JPA实体目录
│   │   │   │   ├── BrokerNode.java                   # 节点信息实体
│   │   │   │   ├── KafkaCluster.java                 # 集群配置实体
│   │   │   │   ├── TopicRecord.java                  # Topic信息实体
│   │   │   │   └── User.java                         # 用户实体
│   │   │   │
│   │   │   ├── repository/                            # JPA仓库目录
│   │   │   │   ├── BrokerNodeRepository.java         # 节点仓库
│   │   │   │   ├── KafkaClusterRepository.java       # 集群仓库
│   │   │   │   ├── TopicRecordRepository.java        # Topic仓库
│   │   │   │   └── UserRepository.java               # 用户仓库
│   │   │   │
│   │   │   └── service/                               # 服务层目录
│   │   │       ├── KafkaAdminService.java            # AdminClient管理+超时配置
│   │   │       ├── KafkaClusterManager.java          # 核心：节点/Topic/消费者组
│   │   │       ├── KafkaClusterService.java          # 集群CRUD业务服务
│   │   │       └── KafkaMessageService.java          # 消息收发服务
│   │   │
│   │   └── resources/
│   │       ├── db/migration/                          # Flyway迁移脚本
│   │       │   ├── V1__Create_kafka_cluster_table.sql
│   │       │   ├── V2__Create_user_table.sql
│   │       │   ├── V3__Create_spring_session_table.sql
│   │       │   ├── V4__Create_broker_node_table.sql
│   │       │   └── V5__Create_topic_record_table.sql
│   │       ├── templates/
│   │       │   ├── index.html                        # 主页面（单页应用）
│   │       │   └── login.html                        # 登录页面
│   │       ├── static/js/app.js                      # 前端JavaScript
│   │       └── application.properties                # 应用配置
│   │
│   └── test/
│       └── java/cn/com/cintel/kafkamonitor/
│           └── KafkamonitorApplicationTests.java
│
├── .idea/
├── .mvn/wrapper/
├── compose.yaml
├── docker-compose.yml
├── Dockerfile
├── mvnw / mvnw.cmd
├── pom.xml
├── start.bat / start.sh
├── README.md
├── CONFIGURATION.md
├── CLUSTER_CONFIG_GUIDE.md
├── USAGE_GUIDE.md
├── PROJECT_SUMMARY.md
└── STRUCTURE.md
```

## 核心文件说明

### 1. 后端Java代码

#### 主启动类
- **KafkamonitorApplication.java**
  - Spring Boot应用入口
  - @SpringBootApplication注解
  - 包含main方法

#### 配置类 (config/)
- **KafkaClusterConfig.java**
  - @ConfigurationProperties(prefix = "kafka")
  - 支持多集群配置
  - 包含SecurityConfig内部类
  - 支持的认证方式: PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL

#### 控制器 (controller/)
- **KafkaController.java**
  - @RestController
  - @RequestMapping("/api/kafka")
  - 提供所有REST API端点
  - 统一的响应格式
  
- **PageController.java**
  - @Controller
  - 处理页面路由
  - 返回Thymeleaf模板

#### DTO类 (dto/)
- **BrokerInfo.java**
  - Broker节点信息
  - 字段: id, host, port, rack
  
- **TopicInfo.java**
  - Topic详细信息
  - 包含PartitionInfo内部类
  - 字段: name, internal, partitions, configs
  
- **ConsumerGroupInfo.java**
  - 消费者组信息
  - 包含MemberInfo和TopicOffsetInfo内部类
  - 字段: groupId, state, protocol, members, offsets
  
- **MessageInfo.java**
  - 消息信息
  - 包含ProduceRequest内部类
  - 字段: topic, partition, offset, key, value, headers, timestamp, compressionType

#### 服务类 (service/)
- **KafkaAdminService.java**
  - 管理AdminClient实例
  - 缓存机制（ConcurrentHashMap）
  - 构建Properties配置
  - 支持所有认证协议
  
- **KafkaClusterManager.java**
  - 集群管理核心逻辑
  - Broker管理
  - Topic CRUD操作
  - 消费者组管理
  - Offset统计
  
- **KafkaMessageService.java**
  - 消息消费功能
  - 消息生产功能
  - 支持压缩算法
  - 批量操作支持

### 2. 前端资源

#### 模板 (templates/)
- **index.html**
  - 单页应用（SPA）架构
  - Bootstrap 5 UI框架
  - 6个主要功能区域:
    1. 集群管理
    2. Topic管理
    3. 消费者组
    4. 消息浏览
    5. 消息生产
    6. 巡检报表
  - 响应式设计
  - 侧边栏导航

#### JavaScript (static/js/)
- **app.js**
  - 纯JavaScript实现（无框架依赖）
  - AJAX请求处理
  - DOM操作
  - 事件处理
  - 数据展示逻辑

### 3. 配置文件

- **application.properties**
  - Spring Boot配置
  - Kafka集群配置
  - 服务器端口配置
  - 示例配置注释

- **pom.xml**
  - Maven依赖管理
  - Spring Boot 4.0.6
  - Java 17
  - 主要依赖:
    - spring-boot-starter-webmvc
    - spring-boot-starter-thymeleaf
    - spring-boot-starter-kafka
    - lombok
    - gson

### 4. Docker相关文件

- **Dockerfile**
  - 多阶段构建
  - 基于eclipse-temurin:17-jre-alpine
  - 优化镜像大小
  
- **docker-compose.yml**
  - Zookeeper服务
  - Kafka Broker服务
  - Kafka Monitor服务
  - 网络配置
  - 数据卷配置

### 5. 启动脚本

- **start.bat** (Windows)
  - 检查Java环境
  - 检查Maven环境
  - 启动应用
  
- **start.sh** (Linux/Mac)
  - 检查Java环境
  - 检查Maven环境
  - 启动应用

### 6. 文档

- **README.md**
  - 项目概述
  - 功能特性列表
  - 技术栈说明
  - 快速开始指南
  - API接口文档
  - 安全配置示例
  
- **CONFIGURATION.md**
  - 详细配置指南
  - 各种认证方式配置示例
  - 多集群配置
  - Docker Compose配置
  - 故障排查
  - 性能优化建议
  
- **USAGE_GUIDE.md**
  - 详细使用说明
  - 每个功能的操作步骤
  - 常见问题解答
  - 最佳实践
  - API使用示例（多种语言）
  
- **PROJECT_SUMMARY.md**
  - 项目总结
  - 完成功能清单
  - 技术架构说明
  - 设计亮点
  - 扩展性说明
  
- **STRUCTURE.md** (本文件)
  - 项目结构说明
  - 文件职责说明
  - 代码组织说明

## 代码组织原则

### 分层架构
```
┌─────────────────────────────────────┐
│         Presentation Layer          │
│    (Controller + Templates + JS)    │
├─────────────────────────────────────┤
│         Business Logic Layer        │
│         (Service Classes)           │
├─────────────────────────────────────┤
│         Data Access Layer           │
│      (Kafka Admin Client)           │
├─────────────────────────────────────┤
│         Configuration Layer         │
│       (Configuration Classes)       │
└─────────────────────────────────────┘
```

### 命名规范

#### 类命名
- Controller: `*Controller.java`
- Service: `*Service.java` 或 `*Manager.java`
- DTO: `*Info.java` 或 `*DTO.java`
- Config: `*Config.java`

#### 方法命名
- 查询: `get*()`, `list*()`, `find*()`
- 创建: `create*()`, `add*()`
- 更新: `update*()`, `modify*()`
- 删除: `delete*()`, `remove*()`

#### 变量命名
- 使用camelCase
- 布尔类型: is*, has*, can*
- 集合类型: *List, *Map, *Set

### 依赖注入
- 使用构造函数注入
- 避免字段注入
- final修饰不可变字段

### 异常处理
- Service层抛出具体异常
- Controller层统一捕获
- 返回统一的错误响应格式

## 数据流示例

### 获取Topic列表流程

```
User Action
     ↓
[index.html] Click "Topic Management"
     ↓
[app.js] loadTopics() function
     ↓
HTTP GET /api/kafka/default/topics
     ↓
[KafkaController] listTopics()
     ↓
[KafkaClusterManager] listTopics()
     ↓
[KafkaAdminService] getAdminClient()
     ↓
Apache Kafka AdminClient.listTopics()
     ↓
Return Topic Names
     ↓
Build TopicInfo List
     ↓
Return JSON Response
     ↓
[app.js] Render table
     ↓
Display to User
```

### 发送消息流程

```
User fills form
     ↓
[index.html] Click "Send Message"
     ↓
[app.js] produceMessage() function
     ↓
HTTP POST /api/kafka/default/produce
     ↓
[KafkaController] produceMessage()
     ↓
[KafkaMessageService] produceMessage()
     ↓
Build ProducerRecord
     ↓
Create KafkaProducer
     ↓
producer.send(record)
     ↓
Wait for RecordMetadata
     ↓
Return metadata
     ↓
Return JSON Response
     ↓
[app.js] Show success alert
```

## 关键技术点

### 1. AdminClient缓存
```java
private final Map<String, AdminClient> adminClientCache = new ConcurrentHashMap<>();

public AdminClient getAdminClient(String clusterName) {
    return adminClientCache.computeIfAbsent(clusterName, name -> {
        // Create new AdminClient
    });
}
```

### 2. 统一的Properties构建
```java
public Properties buildAdminProperties(KafkaClusterConfig.Cluster cluster) {
    Properties props = new Properties();
    // Add security configurations
    // Add SSL configurations
    // Add SASL configurations
    return props;
}
```

### 3. Stream API使用
```java
return nodes.stream()
    .map(node -> BrokerInfo.builder()
        .id(node.id())
        .host(node.host())
        .build())
    .collect(Collectors.toList());
```

### 4. CompletableFuture异步处理
```java
DescribeTopicsResult result = adminClient.describeTopics(topicNames);
TopicDescription description = result.topicNameValues().get(topicName).get();
```

## 扩展点

### 添加新的认证协议
1. 在`KafkaClusterConfig.SecurityConfig`中添加新字段
2. 在`KafkaAdminService.buildAdminProperties()`中添加处理逻辑
3. 更新配置文档

### 添加新的API端点
1. 在`KafkaController`中添加新方法
2. 在对应的Service中实现业务逻辑
3. 在`app.js`中添加前端调用

### 添加新的前端页面
1. 在`templates/`中创建新HTML文件
2. 在`PageController`中添加路由
3. 在`app.js`中添加相关逻辑

## 测试策略

### 单元测试
- Service层逻辑测试
- DTO序列化测试
- 工具方法测试

### 集成测试
- 使用@EmbeddedKafka
- Controller端点测试
- 完整的业务流程测试

### 性能测试
- 大批量消息消费
- 并发访问
- 内存泄漏检测

## 部署架构

### 开发环境
```
Developer PC
├── IDE (IntelliJ IDEA)
├── Local Kafka Cluster
└── Kafka Monitor (localhost:8080)
```

### 测试环境
```
Test Server
├── Docker Compose
│   ├── Zookeeper
│   ├── Kafka Broker
│   └── Kafka Monitor
└── Load Balancer
```

### 生产环境
```
Production Cluster
├── Kubernetes
│   ├── Kafka Cluster (StatefulSet)
│   ├── Zookeeper (StatefulSet)
│   └── Kafka Monitor (Deployment)
├── Ingress Controller
├── Monitoring (Prometheus + Grafana)
└── Logging (ELK Stack)
```

## 版本控制

### Git Branch策略
- `main`: 主分支，稳定版本
- `develop`: 开发分支
- `feature/*`: 功能分支
- `bugfix/*`: 修复分支
- `release/*`: 发布分支

### Commit规范
```
feat: 新功能
fix: 修复bug
docs: 文档更新
style: 代码格式
refactor: 重构
test: 测试相关
chore: 构建/工具相关
```

## 总结

Kafka Monitor项目采用清晰的分层架构，代码组织合理，易于理解和维护。通过合理的模块化设计，各个组件职责明确，便于扩展和测试。项目提供了完整的文档和示例，方便开发者快速上手和二次开发。

