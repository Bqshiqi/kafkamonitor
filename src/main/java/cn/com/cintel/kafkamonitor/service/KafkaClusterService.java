package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.repository.KafkaClusterRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

@Service
public class KafkaClusterService {
    
    private final KafkaClusterRepository clusterRepository;
    
    public KafkaClusterService(KafkaClusterRepository clusterRepository) {
        this.clusterRepository = clusterRepository;
    }
    
    /**
     * 获取所有启用的集群
     */
    public List<KafkaCluster> getAllEnabledClusters() {
        return clusterRepository.findByEnabledTrue();
    }
    
    /**
     * 获取所有集群（包括禁用的）
     */
    public List<KafkaCluster> getAllClusters() {
        return clusterRepository.findAll();
    }
    
    /**
     * 根据集群名称获取集群
     */
    public Optional<KafkaCluster> getClusterByName(String clusterName) {
        return clusterRepository.findByClusterName(clusterName);
    }
    
    /**
     * 根据ID获取集群
     */
    public Optional<KafkaCluster> getClusterById(Long id) {
        return clusterRepository.findById(id);
    }
    
    /**
     * 创建新集群
     */
    @Transactional
    public KafkaCluster createCluster(KafkaCluster cluster) {
        if (clusterRepository.existsByClusterName(cluster.getClusterName())) {
            throw new RuntimeException("集群名称已存在: " + cluster.getClusterName());
        }
        cluster.setSaslJaasConfig(normalizeJaasConfig(cluster.getSaslJaasConfig()));
        return clusterRepository.save(cluster);
    }

    /**
     * 规范化 JAAS 配置：去除空白、剥离误粘贴的 sasl.jaas.config= 前缀
     */
    private static String normalizeJaasConfig(String raw) {
        if (raw == null) {
            return null;
        }
        String value = raw.trim();
        if (value.isEmpty()) {
            return null;
        }
        String lower = value.toLowerCase();
        if (lower.startsWith("sasl.jaas.config")) {
            int eq = value.indexOf('=');
            if (eq >= 0) {
                value = value.substring(eq + 1).trim();
            }
        }
        return value.isEmpty() ? null : value;
    }
    
    /**
     * 更新集群
     */
    @Transactional
    public KafkaCluster updateCluster(Long id, Map<String, Object> updates) {
        KafkaCluster cluster = clusterRepository.findById(id)
                .orElseThrow(() -> new RuntimeException("集群不存在: " + id));
        
        if (updates.containsKey("clusterName")) {
            String newName = (String) updates.get("clusterName");
            // 检查新名称是否已被其他集群使用
            if (!newName.equals(cluster.getClusterName()) && clusterRepository.existsByClusterName(newName)) {
                throw new RuntimeException("集群名称已存在: " + newName);
            }
            cluster.setClusterName(newName);
        }
        if (updates.containsKey("bootstrapServers")) {
            cluster.setBootstrapServers((String) updates.get("bootstrapServers"));
        }
        if (updates.containsKey("securityProtocol")) {
            cluster.setSecurityProtocol((String) updates.get("securityProtocol"));
        }
        if (updates.containsKey("saslMechanism")) {
            String mechanism = (String) updates.get("saslMechanism");
            cluster.setSaslMechanism(mechanism != null ? mechanism.trim() : null);
        }
        if (updates.containsKey("clearSaslJaasConfig") && Boolean.TRUE.equals(updates.get("clearSaslJaasConfig"))) {
            cluster.setSaslJaasConfig(null);
        } else if (updates.containsKey("saslJaasConfig")) {
            Object rawJaas = updates.get("saslJaasConfig");
            String normalized = normalizeJaasConfig(rawJaas != null ? rawJaas.toString() : null);
            if (normalized != null) {
                cluster.setSaslJaasConfig(normalized);
            }
        }
        if (updates.containsKey("sslTruststoreLocation")) {
            cluster.setSslTruststoreLocation((String) updates.get("sslTruststoreLocation"));
        }
        if (updates.containsKey("sslTruststorePassword")) {
            cluster.setSslTruststorePassword((String) updates.get("sslTruststorePassword"));
        }
        if (updates.containsKey("sslKeystoreLocation")) {
            cluster.setSslKeystoreLocation((String) updates.get("sslKeystoreLocation"));
        }
        if (updates.containsKey("sslKeystorePassword")) {
            cluster.setSslKeystorePassword((String) updates.get("sslKeystorePassword"));
        }
        if (updates.containsKey("sslKeyPassword")) {
            cluster.setSslKeyPassword((String) updates.get("sslKeyPassword"));
        }
        if (updates.containsKey("enabled")) {
            cluster.setEnabled((Boolean) updates.get("enabled"));
        }
        if (updates.containsKey("connectUrl")) {
            cluster.setConnectUrl((String) updates.get("connectUrl"));
        }
        if (updates.containsKey("remark")) {
            cluster.setRemark((String) updates.get("remark"));
        }
        
        return clusterRepository.save(cluster);
    }
    
    /**
     * 删除集群
     */
    @Transactional
    public void deleteCluster(Long id) {
        if (!clusterRepository.existsById(id)) {
            throw new RuntimeException("集群不存在: " + id);
        }
        clusterRepository.deleteById(id);
    }
    
    /**
     * 启用/禁用集群
     */
    @Transactional
    public KafkaCluster toggleClusterStatus(Long id, Boolean enabled) {
        KafkaCluster cluster = clusterRepository.findById(id)
                .orElseThrow(() -> new RuntimeException("集群不存在: " + id));
        cluster.setEnabled(enabled);
        return clusterRepository.save(cluster);
    }
    
    /**
     * 将数据库实体转换为配置Map（用于Kafka AdminClient配置）
     */
    public Map<String, Object> convertToKafkaConfig(KafkaCluster cluster) {
        Map<String, Object> config = new java.util.HashMap<>();
        config.put("bootstrap.servers", cluster.getBootstrapServers());
        config.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        config.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        config.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        config.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        
        String securityProtocol = cluster.getSecurityProtocol();
        if (securityProtocol != null && !"PLAINTEXT".equals(securityProtocol)) {
            config.put("security.protocol", securityProtocol);
            
            if ("SASL_PLAINTEXT".equals(securityProtocol) || "SASL_SSL".equals(securityProtocol)) {
                String saslMechanism = cluster.getSaslMechanism();
                if (saslMechanism != null) {
                    config.put("sasl.mechanism", saslMechanism);
                }
                String jaasConfig = cluster.getSaslJaasConfig();
                if (jaasConfig != null) {
                    config.put("sasl.jaas.config", jaasConfig);
                }
            }
            
            if ("SSL".equals(securityProtocol) || "SASL_SSL".equals(securityProtocol)) {
                if (cluster.getSslTruststoreLocation() != null) {
                    config.put("ssl.truststore.location", cluster.getSslTruststoreLocation());
                }
                if (cluster.getSslTruststorePassword() != null) {
                    config.put("ssl.truststore.password", cluster.getSslTruststorePassword());
                }
                if (cluster.getSslKeystoreLocation() != null) {
                    config.put("ssl.keystore.location", cluster.getSslKeystoreLocation());
                }
                if (cluster.getSslKeystorePassword() != null) {
                    config.put("ssl.keystore.password", cluster.getSslKeystorePassword());
                }
                if (cluster.getSslKeyPassword() != null) {
                    config.put("ssl.key.password", cluster.getSslKeyPassword());
                }
            }
        }
        
        return config;
    }
}
