package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.config.KafkaClusterConfig;
import cn.com.cintel.kafkamonitor.dto.MessageInfo;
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
    
    private final KafkaAdminService adminService;
    private final KafkaClusterConfig clusterConfig;
    
    public KafkaMessageService(KafkaAdminService adminService, KafkaClusterConfig clusterConfig) {
        this.adminService = adminService;
        this.clusterConfig = clusterConfig;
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
    
    private Properties buildConsumerProperties(String clusterName, String groupId) {
        KafkaClusterConfig.Cluster cluster = clusterConfig.getClusters().stream()
                .filter(c -> c.getName().equals(clusterName))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Cluster not found: " + clusterName));
        
        Properties props = adminService.buildAdminProperties(cluster);
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        
        return props;
    }
    
    private Properties buildProducerProperties(String clusterName, String compressionType) {
        KafkaClusterConfig.Cluster cluster = clusterConfig.getClusters().stream()
                .filter(c -> c.getName().equals(clusterName))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Cluster not found: " + clusterName));
        
        Properties props = adminService.buildAdminProperties(cluster);
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        
        // 设置压缩类型
        if (compressionType != null && !compressionType.isEmpty()) {
            props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, compressionType.toLowerCase());
        }
        
        return props;
    }
}
