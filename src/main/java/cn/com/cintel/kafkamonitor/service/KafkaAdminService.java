package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.config.KafkaClusterConfig;
import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class KafkaAdminService {
    
    private final KafkaClusterConfig clusterConfig;
    private final KafkaClusterService kafkaClusterService;
    private final Map<String, AdminClient> adminClientCache = new ConcurrentHashMap<>();
    
    public KafkaAdminService(KafkaClusterConfig clusterConfig, KafkaClusterService kafkaClusterService) {
        this.clusterConfig = clusterConfig;
        this.kafkaClusterService = kafkaClusterService;
    }
    
    /**
     * 获取AdminClient，优先从数据库读取配置，其次使用配置文件
     */
    public AdminClient getAdminClient(String clusterName) {
        return adminClientCache.computeIfAbsent(clusterName, name -> {
            Properties props = null;
            
            // 首先尝试从数据库获取配置
            try {
                var optionalCluster = kafkaClusterService.getClusterByName(name);
                if (optionalCluster.isPresent() && optionalCluster.get().getEnabled()) {
                    KafkaCluster cluster = optionalCluster.get();
                    props = buildAdminPropertiesFromDb(cluster);
                    System.out.println("使用数据库配置连接集群: " + name);
                }
            } catch (Exception e) {
                System.out.println("从数据库获取集群配置失败: " + name + ", 尝试使用配置文件");
            }
            
            // 如果数据库没有配置，尝试从配置文件加载
            if (props == null) {
                try {
                    KafkaClusterConfig.Cluster cluster = clusterConfig.getClusters().stream()
                            .filter(c -> c.getName().equals(name))
                            .findFirst()
                            .orElseThrow(() -> new IllegalArgumentException("Cluster not found: " + name));
                    props = buildAdminProperties(cluster);
                    System.out.println("使用配置文件连接集群: " + name);
                } catch (Exception e) {
                    throw new IllegalArgumentException("无法找到集群配置: " + name + ", 错误: " + e.getMessage());
                }
            }
            
            return AdminClient.create(props);
        });
    }
    
    /**
     * 从数据库实体构建Admin属性
     */
    private Properties buildAdminPropertiesFromDb(KafkaCluster cluster) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.getBootstrapServers());
        
        String securityProtocol = cluster.getSecurityProtocol();
        if (securityProtocol != null) {
            props.put(AdminClientConfig.SECURITY_PROTOCOL_CONFIG, securityProtocol);
        }
        
        // SSL配置
        if (cluster.getSslTruststoreLocation() != null) {
            props.put("ssl.truststore.location", cluster.getSslTruststoreLocation());
            props.put("ssl.truststore.password", cluster.getSslTruststorePassword());
        }
        
        if (cluster.getSslKeystoreLocation() != null) {
            props.put("ssl.keystore.location", cluster.getSslKeystoreLocation());
            props.put("ssl.keystore.password", cluster.getSslKeystorePassword());
            props.put("ssl.key.password", cluster.getSslKeyPassword());
        }
        
        // SASL配置
        if (cluster.getSaslMechanism() != null) {
            props.put("sasl.mechanism", cluster.getSaslMechanism());
        }
        
        if (cluster.getSaslJaasConfig() != null) {
            props.put("sasl.jaas.config", cluster.getSaslJaasConfig());
        }
        
        applyTimeoutDefaults(props);
        return props;
    }
    
    /**
     * 从配置文件实体构建Admin属性（保留兼容性）
     */
    public Properties buildAdminProperties(KafkaClusterConfig.Cluster cluster) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.getBootstrapServers());
        
        KafkaClusterConfig.Cluster.SecurityConfig security = cluster.getSecurity();
        
        // Security protocol
        props.put(AdminClientConfig.SECURITY_PROTOCOL_CONFIG, security.getProtocol());
        
        // SSL configuration
        if (security.getSslTruststoreLocation() != null) {
            props.put("ssl.truststore.location", security.getSslTruststoreLocation());
            props.put("ssl.truststore.password", security.getSslTruststorePassword());
        }
        
        if (security.getSslKeystoreLocation() != null) {
            props.put("ssl.keystore.location", security.getSslKeystoreLocation());
            props.put("ssl.keystore.password", security.getSslKeystorePassword());
            props.put("ssl.key.password", security.getSslKeyPassword());
        }
        
        // SASL configuration
        if (security.getSaslMechanism() != null) {
            props.put("sasl.mechanism", security.getSaslMechanism());
        }
        
        if (security.getJaasConfig() != null) {
            props.put("sasl.jaas.config", security.getJaasConfig());
        }
        
        applyTimeoutDefaults(props);
        return props;
    }
    
    /**
     * 应用 AdminClient 通用超时默认值，防止离线节点导致请求无限阻塞
     */
    private void applyTimeoutDefaults(Properties props) {
        // 默认 API 超时 15 秒（所有 AdminClient 操作的默认超时）
        props.putIfAbsent(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "15000");
        // 单次请求超时 10 秒
        props.putIfAbsent(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
        // 最多重试 2 次（默认 Integer.MAX_VALUE，离线时无限重试）
        props.putIfAbsent(AdminClientConfig.RETRIES_CONFIG, "2");
        // 连接超时 5 秒
        props.putIfAbsent("socket.connection.setup.timeout.ms", "5000");
        // 重试/重连退避：默认 retry.backoff.ms=100ms、reconnect.backoff.ms=50ms，
        // 集群不可达时会在极短时间内反复重试并打印 Rebootstrapping 日志，这里放大退避间隔
        props.putIfAbsent(AdminClientConfig.RETRY_BACKOFF_MS_CONFIG, "1000");
        props.putIfAbsent("reconnect.backoff.ms", "1000");
        props.putIfAbsent("reconnect.backoff.max.ms", "10000");
        // 连接最大空闲 5 分钟
        props.putIfAbsent("connections.max.idle.ms", "300000");
    }
    
    /**
     * 关闭指定集群的AdminClient
     */
    public void closeAdminClient(String clusterName) {
        AdminClient adminClient = adminClientCache.remove(clusterName);
        if (adminClient != null) {
            adminClient.close();
        }
    }
    
    /**
     * 刷新集群连接（重新连接）
     */
    public void refreshConnection(String clusterName) {
        closeAdminClient(clusterName);
        getAdminClient(clusterName); // 重新创建
    }
}
