# Kafka Monitor 使用指南

## 目录
1. [快速开始](#快速开始)
2. [功能使用说明](#功能使用说明)
3. [常见问题](#常见问题)
4. [最佳实践](#最佳实践)

## 快速开始

### 方式一：本地运行（推荐用于开发）

#### 前置条件
- Java 17 或更高版本
- Maven 3.6 或更高版本
- Kafka集群（本地或远程）

#### 步骤

1. **配置Kafka集群**
   
   编辑 `src/main/resources/application.properties`:
   ```properties
   kafka.clusters[0].name=default
   kafka.clusters[0].bootstrap-servers=localhost:9092
   kafka.clusters[0].security.protocol=PLAINTEXT
   ```

2. **启动应用**
   
   Windows:
   ```bash
   start.bat
   ```
   
   Linux/Mac:
   ```bash
   chmod +x start.sh
   ./start.sh
   ```
   
   或使用Maven:
   ```bash
   mvn spring-boot:run
   ```

3. **访问应用**
   
   打开浏览器访问: http://localhost:8080

### 方式二：Docker运行（推荐用于测试）

1. **启动Kafka和Monitor**
   ```bash
   docker-compose up -d
   ```

2. **访问应用**
   
   打开浏览器访问: http://localhost:8080

3. **停止服务**
   ```bash
   docker-compose down
   ```

### 方式三：JAR包运行（推荐用于生产）

1. **编译打包**
   ```bash
   mvn clean package -DskipTests
   ```

2. **运行应用**
   ```bash
   java -jar target/kafkamonitor-0.0.1-SNAPSHOT.jar
   ```

## 功能使用说明

### 1. 集群节点管理

#### 查看Broker列表
1. 点击左侧菜单"集群节点"
2. 页面自动显示所有Broker节点信息（含离线节点）
3. 点击"刷新"按钮更新数据

**显示信息**:
- Broker ID、Host、Port、Rack
- **在线/离线状态**（绿色在线 / 红色离线徽章）
- **统计卡片**: 节点总数、在线数、离线数
- 离线节点行半透明显示

> 节点信息自动持久化到 MySQL `broker_node` 表，离线节点保留上次记录的 Host/Port。

### 2. Topic管理

#### 查看Topic列表
1. 点击"Topic管理"
2. 查看所有 Topic（分区数、副本因子、内部标识）
3. 点击"详情"查看完整分区信息

> Topic 列表自动持久化到 MySQL `topic_record` 表。Kafka 离线时自动回退到数据库缓存。

**批量创建** (通过API):
```bash
curl -X POST http://localhost:8080/api/kafka/default/topics/batch \
  -H "Content-Type: application/json" \
  -d '[
    {"name": "topic1", "partitions": 3, "replicationFactor": 1},
    {"name": "topic2", "partitions": 6, "replicationFactor": 1}
  ]'
```

#### 删除Topic
1. 在Topic列表中找到要删除的Topic
2. 点击"删除"按钮
3. 确认删除操作

⚠️ **警告**: 删除操作不可恢复！

#### 查看Topic详情
点击Topic行的"详情"按钮，可以看到:
- 是否为内部Topic
- 所有分区的详细信息:
  - Partition ID
  - Leader Broker
  - Replicas列表
  - ISR (In-Sync Replicas)列表
  - 消息数量

#### 增加分区
通过API操作:
```bash
curl -X POST http://localhost:8080/api/kafka/default/topics/my-topic/partitions \
  -H "Content-Type: application/json" \
  -d '{"partitionCount": 6}'
```

⚠️ **注意**: 分区数只能增加，不能减少！

### 3. 消费者组管理

#### 查看消费者组列表
1. 点击"消费者组"
2. 查看所有消费者组
3. 状态说明:
   - 🟢 **Stable**: 正常运行
   - ⚪ **Empty**: 没有活跃成员
   - 🟡 **PreparingRebalance**: 准备重新平衡
   - 🔵 **CompletingRebalance**: 完成重新平衡
   - 🔴 **Dead**: 已死亡

#### 查看消费者组详情
点击"详情"按钮，可以看到:
- 组成员列表:
  - Member ID
  - Client ID
  - Host地址
  - 分配的分区
- Offset信息表格:
  - Topic名称
  - Partition
  - Current Offset (当前消费位置)
  - Log End Offset (最新消息位置)
  - Lag (积压量)

#### 查看统计信息
点击"统计"按钮，显示:
- 消息总量
- 已提交总量
- 积压总量
- Topic数量
- 分区数量
- 成员数量

### 4. 消息浏览

#### 消费消息
1. 点击"消息浏览"
2. **从下拉框选择 Topic**（数据来源于 MySQL `topic_record` 表）
3. 设置参数:
   - 最大消息数（默认100）
   - 超时时间ms（默认5000）
4. 点击"消费"按钮

**显示信息**:
- Partition: 消息所在分区
- Offset: 消息偏移量
- Key: 消息键
- Value: 消息值（超过100字符会截断）
- Timestamp: 消息时间戳
- Headers: 消息头（JSON格式）

#### 从指定Offset消费 (通过API)
```bash
curl -X POST http://localhost:8080/api/kafka/default/consume/from-offset \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "my-topic",
    "partition": 0,
    "offset": 100,
    "maxMessages": 50,
    "timeoutMs": 5000
  }'
```

### 5. 消息生产

#### 发送单条消息
1. 点击"消息生产"
2. 填写信息:
   - **Topic（从下拉框选择）**，来源于 MySQL
   - Key（可选）
   - Value（必填）
   - 压缩类型（可选）
3. 点击"发送消息"

**支持的消息头**: 目前通过代码添加，界面简化处理

#### 批量发送 (通过API)
```bash
curl -X POST http://localhost:8080/api/kafka/default/produce/batch \
  -H "Content-Type: application/json" \
  -d '[
    {
      "topic": "my-topic",
      "key": "key1",
      "value": "message1",
      "compressionType": "gzip"
    },
    {
      "topic": "my-topic",
      "key": "key2",
      "value": "message2",
      "compressionType": "gzip"
    }
  ]'
```

#### 指定分区发送
```bash
curl -X POST http://localhost:8080/api/kafka/default/produce \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "my-topic",
    "partition": 2,
    "key": "key1",
    "value": "message to partition 2"
  }'
```

#### 添加Headers (通过API)
```bash
curl -X POST http://localhost:8080/api/kafka/default/produce \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "my-topic",
    "key": "key1",
    "value": "message with headers",
    "headers": {
      "header1": "value1",
      "header2": "value2"
    }
  }'
```

### 6. Offset巡检报表

1. 点击"巡检报表"
2. 点击"生成报表"
3. 查看所有消费者组的统计卡片

**报表内容**:
- 每个消费者组的汇总信息
- 积压量用红色高亮显示
- 实时更新数据

## 常见问题

### Q1: 无法连接到Kafka集群

**问题**: 页面显示连接错误

**解决方案**:
1. 检查`application.properties`中的bootstrap-servers配置
2. 确认Kafka集群正在运行
3. 检查网络连通性: `telnet kafka-host 9092`
4. 检查防火墙设置

### Q2: 认证失败

**问题**: SASL或SSL认证失败

**解决方案**:
1. 检查用户名和密码是否正确
2. 验证JAAS配置格式
3. 确认证书文件路径正确
4. 检查Kafka服务端配置

详见 `CONFIGURATION.md`

### Q3: 消费不到消息

**问题**: 消费消息时返回空

**解决方案**:
1. 确认Topic中有消息: 使用kafka-console-consumer验证
2. 检查auto.offset.reset配置（默认为earliest）
3. 增加超时时间
4. 检查消费者组是否已经消费完所有消息

### Q4: 创建Topic失败

**问题**: 创建Topic时报错

**解决方案**:
1. 检查副本数不能超过Broker数量
2. 确认用户有创建Topic的权限
3. 检查Topic名称是否符合规范（只允许字母、数字、下划线、中划线、点）

### Q5: 内存占用过高

**问题**: 应用占用大量内存

**解决方案**:
1. 限制JVM堆大小:
   ```bash
   java -Xms512m -Xmx2g -jar kafkamonitor.jar
   ```
2. 减少一次性消费的消息数量
3. 避免同时打开多个大Topic

### Q6: 中文乱码

**问题**: 消息中的中文显示为乱码

**解决方案**:
确保消息使用UTF-8编码:
```java
// 生产者
producer.send(new ProducerRecord<>(topic, key, value.getBytes(StandardCharsets.UTF_8)));
```

## 最佳实践

### 1. 安全配置

✅ **推荐**:
- 生产环境使用SASL_SSL协议
- 定期更换密码
- 限制管理权限
- 启用HTTPS

❌ **避免**:
- 在生产环境使用PLAINTEXT
- 硬编码密码在配置文件中
- 使用默认密码

### 2. 性能优化

✅ **推荐**:
- 合理设置分区数（通常是Broker数量的整数倍）
- 批量操作优于单次操作
- 定期清理不需要的Topic
- 监控消费者lag

❌ **避免**:
- 一次性消费过多消息（建议<1000）
- 频繁创建和删除Topic
- 忽略消费者积压

### 3. 监控告警

✅ **建议监控的指标**:
- 消费者lag > 10000 时告警
- Broker宕机
- Topic分区leader变更
- 磁盘使用率 > 80%

### 4. 备份策略

✅ **建议**:
- 定期备份重要Topic的数据
- 记录所有配置变更
- 保留操作日志

### 5. 资源规划

**小型集群** (< 5 Brokers):
- JVM: -Xms512m -Xmx1g
- 并发连接数: < 50

**中型集群** (5-20 Brokers):
- JVM: -Xms1g -Xmx2g
- 并发连接数: < 200

**大型集群** (> 20 Brokers):
- JVM: -Xms2g -Xmx4g
- 考虑部署多个Monitor实例

## API使用示例

### JavaScript (Fetch API)

```javascript
// 获取Topic列表
async function getTopics() {
  const response = await fetch('/api/kafka/default/topics');
  const data = await response.json();
  console.log(data.data);
}

// 发送消息
async function sendMessage(topic, value) {
  const response = await fetch('/api/kafka/default/produce', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({
      topic: topic,
      value: value
    })
  });
  return await response.json();
}
```

### Python (requests)

```python
import requests

BASE_URL = 'http://localhost:8080/api/kafka/default'

# 获取Brokers
response = requests.get(f'{BASE_URL}/brokers')
print(response.json())

# 创建Topic
response = requests.post(f'{BASE_URL}/topics', json={
    'name': 'test-topic',
    'partitions': 3,
    'replicationFactor': 1
})
print(response.json())

# 发送消息
response = requests.post(f'{BASE_URL}/produce', json={
    'topic': 'test-topic',
    'key': 'key1',
    'value': 'Hello Kafka!'
})
print(response.json())
```

### cURL

```bash
# 获取消费者组列表
curl http://localhost:8080/api/kafka/default/consumer-groups

# 获取消费者组统计
curl http://localhost:8080/api/kafka/default/consumer-groups/my-group/stats

# 批量创建Topic
curl -X POST http://localhost:8080/api/kafka/default/topics/batch \
  -H "Content-Type: application/json" \
  -d '[{"name":"topic1","partitions":3},{"name":"topic2","partitions":6}]'
```

## 技术支持

如遇到问题:
1. 查看README.md了解项目概况
2. 查看CONFIGURATION.md了解配置详情
3. 查看本使用指南的常见问题部分
4. 提交Issue到项目仓库

## 更新日志

### v1.1.0 (2026-05-22)
- ✅ 节点状态实时探测（在线/离线标识）
- ✅ 节点信息持久化到 MySQL（broker_node 表）
- ✅ Topic 信息持久化到 MySQL（topic_record 表）
- ✅ 消息浏览/生产 Topic 改为下拉框选择
- ✅ AdminClient 全局超时配置（防止离线节点卡死）
- ✅ Session 改用 JDBC 存储（替代 Redis）
- ✅ 消息服务优先从数据库读取集群配置

### v1.0.0 (2026-05-19)
- ✅ 初始版本发布
- ✅ 完整的集群管理功能
- ✅ Topic全生命周期管理
- ✅ 消费者组监控
- ✅ 消息浏览和生产
- ✅ 多协议认证支持
- ✅ Offset巡检报表
