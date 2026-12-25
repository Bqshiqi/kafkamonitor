package cn.com.cintel.kafkamonitor.config;

import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.service.KafkaClusterService;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.Locale;
import java.util.Optional;
import java.util.Properties;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * 集群连接配置的统一解析入口：按角色从同一份「连接配置」派生 Kafka 客户端属性。
 * <p>解析语义与原有 KafkaAdminService 一致：数据库优先（存在且启用），
 * 失败或未启用时回退到配置文件中的同名集群，仍找不到则抛出异常。
 */
@Component
public class ClusterConnectionConfig {

    /** Admin 调用超时（秒），派生出 default.api.timeout.ms，供 Admin/ACL 复用。 */
    public static final long ADMIN_API_TIMEOUT_SECONDS = 15;

    private final KafkaClusterConfig clusterConfig;
    private final KafkaClusterService kafkaClusterService;

    public ClusterConnectionConfig(KafkaClusterConfig clusterConfig, KafkaClusterService kafkaClusterService) {
        this.clusterConfig = clusterConfig;
        this.kafkaClusterService = kafkaClusterService;
    }

    public Properties adminProperties(String clusterName) {
        return resolve(clusterName, ClientRole.ADMIN);
    }

    /**
     * 消费者连接配置：引导地址 + 安全配置 + 消费者专属序列化/位移/超时默认值。
     * 不含 group.id（由调用方按消费组设置），也不含 Admin 专属的重试/退避配置。
     */
    public Properties consumerProperties(String clusterName) {
        return resolve(clusterName, ClientRole.CONSUMER);
    }

    /**
     * 生产者连接配置：引导地址 + 安全配置 + 生产者专属序列化/ACK/超时默认值。
     * 不含 compression.type（由调用方按消息设置）。
     */
    public Properties producerProperties(String clusterName) {
        return resolve(clusterName, ClientRole.PRODUCER);
    }

    private Properties resolve(String clusterName, ClientRole role) {
        ConnectionValues values = resolveValues(clusterName);
        Properties props = new Properties();

        String bootstrapKey = switch (role) {
            case ADMIN -> AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG;
            case CONSUMER -> ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG;
            case PRODUCER -> ProducerConfig.BOOTSTRAP_SERVERS_CONFIG;
        };
        putIfPresent(props, bootstrapKey, normalizeBootstrapServers(values.bootstrapServers()));

        // 配置文件路径原本无条件写入 protocol，但其默认值为 PLAINTEXT；
        // 统一为「非 null/非空才写」，避免空串覆盖客户端默认机制。
        if (hasText(values.protocol())) {
            props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, values.protocol());

            String protocol = values.protocol().toUpperCase(Locale.ROOT);
            if ("SASL_PLAINTEXT".equals(protocol) || "SASL_SSL".equals(protocol)) {
                putIfPresent(props, "sasl.mechanism", values.saslMechanism());
                putIfPresent(props, "sasl.jaas.config", values.jaasConfig());
            }
            if ("SSL".equals(protocol) || "SASL_SSL".equals(protocol)) {
                putIfPresent(props, "ssl.truststore.location", values.sslTruststoreLocation());
                putIfPresent(props, "ssl.truststore.password", values.sslTruststorePassword());
                putIfPresent(props, "ssl.keystore.location", values.sslKeystoreLocation());
                putIfPresent(props, "ssl.keystore.password", values.sslKeystorePassword());
                putIfPresent(props, "ssl.key.password", values.sslKeyPassword());
            }
        }

        switch (role) {
            case ADMIN -> applyTimeoutDefaults(props);
            case CONSUMER -> applyConsumerDefaults(props);
            case PRODUCER -> applyProducerDefaults(props);
        }
        return props;
    }

    /** 数据库优先（存在且启用），否则回退配置文件同名集群。 */
    private ConnectionValues resolveValues(String clusterName) {
        try {
            Optional<KafkaCluster> optional = kafkaClusterService.getClusterByName(clusterName);
            if (optional.isPresent() && Boolean.TRUE.equals(optional.get().getEnabled())) {
                KafkaCluster cluster = optional.get();
                return new ConnectionValues(
                        cluster.getBootstrapServers(),
                        cluster.getSecurityProtocol(),
                        cluster.getSaslMechanism(),
                        cluster.getSaslJaasConfig(),
                        cluster.getSslTruststoreLocation(),
                        cluster.getSslTruststorePassword(),
                        cluster.getSslKeystoreLocation(),
                        cluster.getSslKeystorePassword(),
                        cluster.getSslKeyPassword());
            }
        } catch (Exception ignored) {
            // 数据库不可用等同未命中，回退配置文件
        }

        Stream<KafkaClusterConfig.Cluster> configured = clusterConfig.getClusters() == null
                ? Stream.empty()
                : clusterConfig.getClusters().stream();
        return configured
                .filter(c -> clusterName.equals(c.getName()))
                .findFirst()
                .map(c -> {
                    KafkaClusterConfig.Cluster.SecurityConfig security = c.getSecurity() != null
                            ? c.getSecurity()
                            : new KafkaClusterConfig.Cluster.SecurityConfig();
                    return new ConnectionValues(
                            c.getBootstrapServers(),
                            security.getProtocol(),
                            security.getSaslMechanism(),
                            security.getJaasConfig(),
                            security.getSslTruststoreLocation(),
                            security.getSslTruststorePassword(),
                            security.getSslKeystoreLocation(),
                            security.getSslKeystorePassword(),
                            security.getSslKeyPassword());
                })
                .orElseThrow(() -> new IllegalArgumentException("无法找到集群配置: " + clusterName));
    }

    /** 消费者默认值：字符串反序列化、最早位移、手动提交、离线节点防阻塞超时。 */
    private static void applyConsumerDefaults(Properties props) {
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000");
        props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
    }

    /** 生产者默认值：字符串序列化、ACKS=1、离线节点防阻塞超时。 */
    private static void applyProducerDefaults(Properties props) {
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "10000");
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
    }

    /** Admin 通用超时默认值，防止离线节点导致请求无限阻塞。 */
    private static void applyTimeoutDefaults(Properties props) {
        props.putIfAbsent(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG,
                String.valueOf(ADMIN_API_TIMEOUT_SECONDS * 1000));
        props.putIfAbsent(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
        props.putIfAbsent(AdminClientConfig.RETRIES_CONFIG, "2");
        props.putIfAbsent("socket.connection.setup.timeout.ms", "5000");
        props.putIfAbsent(AdminClientConfig.RETRY_BACKOFF_MS_CONFIG, "1000");
        props.putIfAbsent("reconnect.backoff.ms", "1000");
        props.putIfAbsent("reconnect.backoff.max.ms", "10000");
        props.putIfAbsent("connections.max.idle.ms", "300000");
    }

    /** Kafka 客户端只按逗号切分 bootstrap.servers，兼容分号/中文分号/换行输入。 */
    static String normalizeBootstrapServers(String raw) {
        if (!hasText(raw)) {
            return raw;
        }
        return Arrays.stream(raw.split("[;；,\\r\\n]+"))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .distinct()
                .collect(Collectors.joining(","));
    }

    private static boolean hasText(String value) {
        return value != null && !value.trim().isEmpty();
    }

    private static void putIfPresent(Properties props, String key, String value) {
        if (hasText(value)) {
            props.put(key, value);
        }
    }

    private enum ClientRole { ADMIN, CONSUMER, PRODUCER }

    private record ConnectionValues(
            String bootstrapServers,
            String protocol,
            String saslMechanism,
            String jaasConfig,
            String sslTruststoreLocation,
            String sslTruststorePassword,
            String sslKeystoreLocation,
            String sslKeystorePassword,
            String sslKeyPassword) {}
}
