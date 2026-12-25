package cn.com.cintel.kafkamonitor.config;

import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.service.KafkaClusterService;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

class ClusterConnectionConfigTest {

    private KafkaClusterConfig clusterConfig;
    private KafkaClusterService clusterService;
    private ClusterConnectionConfig connectionConfig;

    @BeforeEach
    void setUp() {
        clusterConfig = mock(KafkaClusterConfig.class);
        clusterService = mock(KafkaClusterService.class);
        when(clusterConfig.getClusters()).thenReturn(Collections.emptyList());
        when(clusterService.getClusterByName(anyString())).thenReturn(Optional.empty());
        connectionConfig = new ClusterConnectionConfig(clusterConfig, clusterService);
    }

    @Test
    void dbClusterTakesPriorityOverConfigFile() {
        KafkaCluster db = KafkaCluster.builder()
                .clusterName("c")
                .bootstrapServers("db:9092")
                .securityProtocol("SASL_SSL")
                .saslMechanism("SCRAM-SHA-256")
                .saslJaasConfig("db-jaas")
                .sslTruststoreLocation("/db/truststore")
                .sslTruststorePassword("db-trust")
                .sslKeystoreLocation("/db/keystore")
                .sslKeystorePassword("db-store")
                .sslKeyPassword("db-key")
                .enabled(true)
                .build();
        when(clusterService.getClusterByName("c")).thenReturn(Optional.of(db));
        when(clusterConfig.getClusters()).thenReturn(List.of(fileCluster("c", "file:9092", "PLAINTEXT")));

        Properties props = connectionConfig.adminProperties("c");

        assertEquals("db:9092", props.get(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG));
        assertEquals("SASL_SSL", props.get(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG));
        assertEquals("SCRAM-SHA-256", props.get("sasl.mechanism"));
        assertEquals("db-jaas", props.get("sasl.jaas.config"));
        assertEquals("db-key", props.get("ssl.key.password"));
    }

    @Test
    void disabledDbClusterFallsBackToConfigFile() {
        KafkaCluster disabled = KafkaCluster.builder()
                .clusterName("c").bootstrapServers("db:9092").enabled(false).build();
        when(clusterService.getClusterByName("c")).thenReturn(Optional.of(disabled));
        when(clusterConfig.getClusters()).thenReturn(List.of(fileCluster("c", "file:9092", "PLAINTEXT")));

        Properties props = connectionConfig.adminProperties("c");

        assertEquals("file:9092", props.get(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG));
        assertEquals("PLAINTEXT", props.get(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG));
    }

    @Test
    void dbFailureFallsBackToConfigFile() {
        when(clusterService.getClusterByName("c")).thenThrow(new RuntimeException("db down"));
        when(clusterConfig.getClusters()).thenReturn(List.of(fileCluster("c", "file:9092", "SSL")));

        Properties props = connectionConfig.adminProperties("c");

        assertEquals("file:9092", props.get(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG));
        assertEquals("SSL", props.get(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG));
    }

    @Test
    void missingClusterThrowsWithExpectedMessage() {
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> connectionConfig.adminProperties("missing"));
        assertEquals("无法找到集群配置: missing", ex.getMessage());
    }

    @Test
    void saslAndSslKeysAreGatedByProtocol() {
        KafkaCluster plaintext = KafkaCluster.builder()
                .clusterName("plain").bootstrapServers("plain:9092")
                .securityProtocol("PLAINTEXT")
                .saslMechanism("PLAIN").saslJaasConfig("ignored")
                .sslTruststoreLocation("/ignored")
                .enabled(true).build();
        when(clusterService.getClusterByName("plain")).thenReturn(Optional.of(plaintext));

        Properties plainProps = connectionConfig.adminProperties("plain");
        assertFalse(plainProps.containsKey("sasl.mechanism"));
        assertFalse(plainProps.containsKey("sasl.jaas.config"));
        assertFalse(plainProps.containsKey("ssl.truststore.location"));

        KafkaCluster saslPlain = KafkaCluster.builder()
                .clusterName("sasl").bootstrapServers("sasl:9092")
                .securityProtocol("SASL_PLAINTEXT")
                .saslMechanism("PLAIN").saslJaasConfig("jaas")
                .sslTruststoreLocation("/ignored")
                .enabled(true).build();
        when(clusterService.getClusterByName("sasl")).thenReturn(Optional.of(saslPlain));

        Properties saslProps = connectionConfig.adminProperties("sasl");
        assertEquals("jaas", saslProps.get("sasl.jaas.config"));
        assertFalse(saslProps.containsKey("ssl.truststore.location"));

        KafkaCluster saslSsl = KafkaCluster.builder()
                .clusterName("ssl").bootstrapServers("ssl:9092")
                .securityProtocol("SASL_SSL")
                .saslMechanism("SCRAM-SHA-512").saslJaasConfig("jaas-ssl")
                .sslTruststoreLocation("/truststore")
                .enabled(true).build();
        when(clusterService.getClusterByName("ssl")).thenReturn(Optional.of(saslSsl));

        Properties sslProps = connectionConfig.adminProperties("ssl");
        assertEquals("SCRAM-SHA-512", sslProps.get("sasl.mechanism"));
        assertEquals("/truststore", sslProps.get("ssl.truststore.location"));
    }

    @Test
    void blankValuesAreTreatedAsMissing() {
        KafkaCluster blank = KafkaCluster.builder()
                .clusterName("c").bootstrapServers("c:9092")
                .securityProtocol("   ")
                .saslMechanism("  ").saslJaasConfig("")
                .enabled(true).build();
        when(clusterService.getClusterByName("c")).thenReturn(Optional.of(blank));

        Properties props = connectionConfig.adminProperties("c");

        assertFalse(props.containsKey(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG));
        assertFalse(props.containsKey("sasl.mechanism"));
        assertFalse(props.containsKey("sasl.jaas.config"));
    }

    @Test
    void adminTimeoutDefaultsAreAppliedAndNotLeakedToConsumer() {
        when(clusterConfig.getClusters()).thenReturn(List.of(fileCluster("c", "file:9092", "PLAINTEXT")));
        Properties admin = connectionConfig.adminProperties("c");
        assertEquals("15000", admin.get(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG));
        assertEquals("10000", admin.get(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG));
        assertEquals("2", admin.get(AdminClientConfig.RETRIES_CONFIG));
        assertEquals("5000", admin.get("socket.connection.setup.timeout.ms"));
        assertEquals("1000", admin.get(AdminClientConfig.RETRY_BACKOFF_MS_CONFIG));
        assertEquals("1000", admin.get("reconnect.backoff.ms"));
        assertEquals("10000", admin.get("reconnect.backoff.max.ms"));
        assertEquals("300000", admin.get("connections.max.idle.ms"));

        Properties consumer = connectionConfig.consumerProperties("c");
        assertEquals("file:9092", consumer.get(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG));
        // default.api.timeout.ms 对 Admin/Consumer 同名，但值应为消费者自身的 10000
        assertEquals("10000", consumer.get(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG));
        assertFalse(consumer.containsKey(AdminClientConfig.RETRIES_CONFIG));
        assertFalse(consumer.containsKey(AdminClientConfig.RETRY_BACKOFF_MS_CONFIG));
        assertFalse(consumer.containsKey("reconnect.backoff.ms"));
    }

    @Test
    void consumerPropertiesContainRoleDefaultsWithoutGroupIdOrAdminRetries() {
        when(clusterConfig.getClusters()).thenReturn(List.of(fileCluster("c", "file:9092", "PLAINTEXT")));

        Properties props = connectionConfig.consumerProperties("c");

        assertEquals("file:9092", props.get(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG));
        assertEquals(StringDeserializer.class.getName(), props.get(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG));
        assertEquals(StringDeserializer.class.getName(), props.get(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG));
        assertEquals("earliest", props.get(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG));
        assertEquals(false, props.get(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG));
        assertEquals("10000", props.get(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG));
        assertEquals("10000", props.get(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG));
        assertFalse(props.containsKey(ConsumerConfig.GROUP_ID_CONFIG));
        assertFalse(props.containsKey(AdminClientConfig.RETRIES_CONFIG));
        assertFalse(props.containsKey("reconnect.backoff.ms"));
    }

    @Test
    void producerPropertiesContainRoleDefaultsWithoutCompressionType() {
        when(clusterConfig.getClusters()).thenReturn(List.of(fileCluster("c", "file:9092", "PLAINTEXT")));

        Properties props = connectionConfig.producerProperties("c");

        assertEquals("file:9092", props.get(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG));
        assertEquals(StringSerializer.class.getName(), props.get(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG));
        assertEquals(StringSerializer.class.getName(), props.get(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG));
        assertEquals("1", props.get(ProducerConfig.ACKS_CONFIG));
        assertEquals("10000", props.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG));
        assertEquals("5000", props.get(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG));
        assertFalse(props.containsKey(ProducerConfig.COMPRESSION_TYPE_CONFIG));
        assertFalse(props.containsKey(ConsumerConfig.GROUP_ID_CONFIG));
    }

    @Test
    void securityProtocolGatingAlsoAppliesToConsumerAndProducer() {
        KafkaCluster saslSsl = KafkaCluster.builder()
                .clusterName("secure").bootstrapServers("secure:9092")
                .securityProtocol("SASL_SSL")
                .saslMechanism("SCRAM-SHA-512").saslJaasConfig("jaas-ssl")
                .sslTruststoreLocation("/truststore")
                .enabled(true).build();
        when(clusterService.getClusterByName("secure")).thenReturn(Optional.of(saslSsl));

        Properties consumer = connectionConfig.consumerProperties("secure");
        Properties producer = connectionConfig.producerProperties("secure");
        for (Properties props : List.of(consumer, producer)) {
            assertEquals("SASL_SSL", props.get(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG));
            assertEquals("SCRAM-SHA-512", props.get("sasl.mechanism"));
            assertEquals("jaas-ssl", props.get("sasl.jaas.config"));
            assertEquals("/truststore", props.get("ssl.truststore.location"));
        }

        KafkaCluster plain = KafkaCluster.builder()
                .clusterName("plain").bootstrapServers("plain:9092")
                .securityProtocol("PLAINTEXT")
                .saslMechanism("PLAIN").saslJaasConfig("ignored")
                .sslTruststoreLocation("/ignored")
                .enabled(true).build();
        when(clusterService.getClusterByName("plain")).thenReturn(Optional.of(plain));

        for (Properties props : List.of(connectionConfig.consumerProperties("plain"),
                connectionConfig.producerProperties("plain"))) {
            assertFalse(props.containsKey("sasl.mechanism"));
            assertFalse(props.containsKey("sasl.jaas.config"));
            assertFalse(props.containsKey("ssl.truststore.location"));
        }
    }

    @Test
    void semicolonSeparatedBootstrapServersAreNormalizedToCommas() {
        KafkaCluster db = KafkaCluster.builder()
                .clusterName("docker")
                .bootstrapServers("192.168.2.227:9092;192.168.2.228:9092;192.168.2.229:9092")
                .enabled(true).build();
        when(clusterService.getClusterByName("docker")).thenReturn(Optional.of(db));

        String expected = "192.168.2.227:9092,192.168.2.228:9092,192.168.2.229:9092";
        assertEquals(expected, connectionConfig.adminProperties("docker").get(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG));
        assertEquals(expected, connectionConfig.consumerProperties("docker").get(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG));
        assertEquals(expected, connectionConfig.producerProperties("docker").get(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG));

        when(clusterConfig.getClusters()).thenReturn(List.of(
                fileCluster("file", " host1:9092； host2:9092 ; host1:9092 \n", "PLAINTEXT")));
        assertEquals("host1:9092,host2:9092",
                connectionConfig.adminProperties("file").get(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG));
    }

    private static KafkaClusterConfig.Cluster fileCluster(String name, String bootstrap, String protocol) {
        KafkaClusterConfig.Cluster cluster = new KafkaClusterConfig.Cluster();
        cluster.setName(name);
        cluster.setBootstrapServers(bootstrap);
        KafkaClusterConfig.Cluster.SecurityConfig security = new KafkaClusterConfig.Cluster.SecurityConfig();
        security.setProtocol(protocol);
        cluster.setSecurity(security);
        return cluster;
    }
}
