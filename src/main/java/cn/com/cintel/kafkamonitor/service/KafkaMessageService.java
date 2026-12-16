package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.config.KafkaClusterConfig;
import cn.com.cintel.kafkamonitor.dto.MessageInfo;
import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

@Service
public class KafkaMessageService {
    
    private final KafkaClusterConfig clusterConfig;
    private final KafkaClusterService kafkaClusterService;
    
    public KafkaMessageService(KafkaClusterConfig clusterConfig,
                               KafkaClusterService kafkaClusterService) {
        this.clusterConfig = clusterConfig;
        this.kafkaClusterService = kafkaClusterService;
    }
    
    /**
     * 消费指定Topic的消息
     */
    public List<MessageInfo> consumeMessages(String clusterName, String topic, String groupId, 
                                             int maxMessages, long timeoutMs) {
        Properties props = buildConsumerProperties(clusterName, groupId);
        
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            // 订阅topic
            consumer.subscribe(Collections.singletonList(topic));
            
            List<MessageInfo> messages = new ArrayList<>();
            long startTime = System.currentTimeMillis();
            
            while (messages.size() < maxMessages) {
                Duration remainingTime = Duration.ofMillis(timeoutMs - (System.currentTimeMillis() - startTime));
                if (remainingTime.isNegative() || remainingTime.isZero()) {
                    break;
                }
                
                ConsumerRecords<String, String> records = consumer.poll(remainingTime);
                
                for (ConsumerRecord<String, String> record : records) {
                    if (messages.size() >= maxMessages) {
                        break;
                    }
                    
                    Map<String, String> headers = new HashMap<>();
                    for (Header header : record.headers()) {
                        headers.put(header.key(), new String(header.value()));
                    }
                    
                    MessageInfo message = MessageInfo.builder()
                            .topic(record.topic())
                            .partition(record.partition())
                            .offset(record.offset())
                            .key(record.key())
                            .value(record.value())
                            .headers(headers)
                            .timestamp(new Date(record.timestamp()).toString())
                            .compressionType("none") // Kafka自动处理压缩
                            .build();
                    
                    messages.add(message);
                }
            }
            
            return messages;
        }
    }
    
    /**
     * 从指定offset开始消费
     */
    public List<MessageInfo> consumeFromOffset(String clusterName, String topic, int partition,
                                               long offset, int maxMessages, long timeoutMs) {
        Properties props = buildConsumerProperties(clusterName, "temp-consumer-" + System.currentTimeMillis());
        
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            TopicPartition tp = new TopicPartition(topic, partition);
            consumer.assign(Collections.singleton(tp));
            consumer.seek(tp, offset);
            
            List<MessageInfo> messages = new ArrayList<>();
            long startTime = System.currentTimeMillis();
            
            while (messages.size() < maxMessages) {
                Duration remainingTime = Duration.ofMillis(timeoutMs - (System.currentTimeMillis() - startTime));
                if (remainingTime.isNegative() || remainingTime.isZero()) {
                    break;
                }
                
                ConsumerRecords<String, String> records = consumer.poll(remainingTime);
                
                for (ConsumerRecord<String, String> record : records) {
                    if (messages.size() >= maxMessages) {
                        break;
                    }
                    
                    Map<String, String> headers = new HashMap<>();
                    for (Header header : record.headers()) {
                        headers.put(header.key(), new String(header.value()));
                    }
                    
                    MessageInfo message = MessageInfo.builder()
                            .topic(record.topic())
                            .partition(record.partition())
                            .offset(record.offset())
                            .key(record.key())
                            .value(record.value())
                            .headers(headers)
                            .timestamp(new Date(record.timestamp()).toString())
                            .compressionType("none")
                            .build();
                    
                    messages.add(message);
                }
            }
            
            return messages;
        }
    }
    
    /**
     * 发送单条消息
     */
    public RecordMetadata produceMessage(String clusterName, MessageInfo.ProduceRequest request) 
            throws ExecutionException, InterruptedException {
        Properties props = buildProducerProperties(clusterName, request.getCompressionType());
        
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            ProducerRecord<String, String> record = createProducerRecord(request);
            
            RecordMetadata metadata = producer.send(record).get();
            return metadata;
        }
    }
    
    /**
     * 批量发送消息
     */
    public List<RecordMetadata> produceMessagesBatch(String clusterName, List<MessageInfo.ProduceRequest> requests) 
            throws ExecutionException, InterruptedException {
        if (requests == null || requests.isEmpty()) {
            return Collections.emptyList();
        }
        
        // 使用第一条消息的压缩类型
        String compressionType = requests.get(0).getCompressionType();
        Properties props = buildProducerProperties(clusterName, compressionType);
        
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            List<RecordMetadata> results = new ArrayList<>();
            
            for (MessageInfo.ProduceRequest request : requests) {
                ProducerRecord<String, String> record = createProducerRecord(request);
                RecordMetadata metadata = producer.send(record).get();
                results.add(metadata);
            }
            
            return results;
        }
    }
    
    private ProducerRecord<String, String> createProducerRecord(MessageInfo.ProduceRequest request) {
        ProducerRecord<String, String> record;
        
        if (request.getPartition() != null) {
            record = new ProducerRecord<>(
                    request.getTopic(),
                    request.getPartition(),
                    request.getKey(),
                    request.getValue()
            );
        } else {
            record = new ProducerRecord<>(
                    request.getTopic(),
                    request.getKey(),
                    request.getValue()
            );
        }
        
        // 添加headers
        if (request.getHeaders() != null) {
            for (Map.Entry<String, String> entry : request.getHeaders().entrySet()) {
                record.headers().add(entry.getKey(), entry.getValue().getBytes());
            }
        }
        
        return record;
    }
    
    /**
     * 获取集群的 Bootstrap Servers 配置（优先数据库，其次配置文件）
     */
    private String resolveBootstrapServers(String clusterName) {
        // 1. 优先从数据库查询
        try {
            var optionalCluster = kafkaClusterService.getClusterByName(clusterName);
            if (optionalCluster.isPresent() && optionalCluster.get().getEnabled()) {
                return optionalCluster.get().getBootstrapServers();
            }
        } catch (Exception ignored) {
        }
        // 2. 回退到配置文件
        return clusterConfig.getClusters().stream()
                .filter(c -> c.getName().equals(clusterName))
                .findFirst()
                .map(c -> c.getBootstrapServers())
                .orElseThrow(() -> new IllegalArgumentException("Cluster not found: " + clusterName));
    }

    private Properties buildConsumerProperties(String clusterName, String groupId) {
        String bootstrapServers = resolveBootstrapServers(clusterName);
        
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // 防止离线节点导致阻塞
        props.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000");
        props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
        applySecurityProperties(props, clusterName);
        
        return props;
    }
    
    private Properties buildProducerProperties(String clusterName, String compressionType) {
        String bootstrapServers = resolveBootstrapServers(clusterName);
        
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        // 防止离线节点导致阻塞
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "10000");
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
        
        // 设置压缩类型
        if (compressionType != null && !compressionType.isEmpty()) {
            props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, compressionType.toLowerCase());
        }
        applySecurityProperties(props, clusterName);
        
        return props;
    }

    /**
     * 应用集群安全配置（优先数据库，其次配置文件）
     */
    private void applySecurityProperties(Properties props, String clusterName) {
        String protocol = null;
        String saslMechanism = null;
        String jaasConfig = null;
        String sslTruststoreLocation = null;
        String sslTruststorePassword = null;
        String sslKeystoreLocation = null;
        String sslKeystorePassword = null;
        String sslKeyPassword = null;

        boolean resolved = false;
        // 1. 优先从数据库查询
        try {
            var optionalCluster = kafkaClusterService.getClusterByName(clusterName);
            if (optionalCluster.isPresent() && Boolean.TRUE.equals(optionalCluster.get().getEnabled())) {
                KafkaCluster cluster = optionalCluster.get();
                protocol = cluster.getSecurityProtocol();
                saslMechanism = cluster.getSaslMechanism();
                jaasConfig = cluster.getSaslJaasConfig();
                sslTruststoreLocation = cluster.getSslTruststoreLocation();
                sslTruststorePassword = cluster.getSslTruststorePassword();
                sslKeystoreLocation = cluster.getSslKeystoreLocation();
                sslKeystorePassword = cluster.getSslKeystorePassword();
                sslKeyPassword = cluster.getSslKeyPassword();
                resolved = true;
            }
        } catch (Exception ignored) {
        }
        // 2. 回退到配置文件
        if (!resolved) {
            Optional<KafkaClusterConfig.Cluster> optionalConfig = clusterConfig.getClusters().stream()
                    .filter(c -> c.getName().equals(clusterName))
                    .findFirst();
            if (optionalConfig.isPresent() && optionalConfig.get().getSecurity() != null) {
                KafkaClusterConfig.Cluster.SecurityConfig security = optionalConfig.get().getSecurity();
                protocol = security.getProtocol();
                saslMechanism = security.getSaslMechanism();
                jaasConfig = security.getJaasConfig();
                sslTruststoreLocation = security.getSslTruststoreLocation();
                sslTruststorePassword = security.getSslTruststorePassword();
                sslKeystoreLocation = security.getSslKeystoreLocation();
                sslKeystorePassword = security.getSslKeystorePassword();
                sslKeyPassword = security.getSslKeyPassword();
            }
        }

        if (isBlank(protocol)) {
            return;
        }
        String protocolUpper = protocol.toUpperCase();
        props.put("security.protocol", protocol);

        if (("SASL_PLAINTEXT".equals(protocolUpper) || "SASL_SSL".equals(protocolUpper))) {
            if (!isBlank(saslMechanism)) {
                props.put("sasl.mechanism", saslMechanism);
            }
            if (!isBlank(jaasConfig)) {
                props.put("sasl.jaas.config", jaasConfig);
            }
        }

        if ("SSL".equals(protocolUpper) || "SASL_SSL".equals(protocolUpper)) {
            if (!isBlank(sslTruststoreLocation)) {
                props.put("ssl.truststore.location", sslTruststoreLocation);
            }
            if (!isBlank(sslTruststorePassword)) {
                props.put("ssl.truststore.password", sslTruststorePassword);
            }
            if (!isBlank(sslKeystoreLocation)) {
                props.put("ssl.keystore.location", sslKeystoreLocation);
            }
            if (!isBlank(sslKeystorePassword)) {
                props.put("ssl.keystore.password", sslKeystorePassword);
            }
            if (!isBlank(sslKeyPassword)) {
                props.put("ssl.key.password", sslKeyPassword);
            }
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }
}
