package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.event.ClusterConfigChangedEvent;
import cn.com.cintel.kafkamonitor.repository.KafkaClusterRepository;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;
import java.util.Optional;

@Service
public class KafkaClusterService {
    
    private final KafkaClusterRepository clusterRepository;
    private final ApplicationEventPublisher eventPublisher;

    public KafkaClusterService(KafkaClusterRepository clusterRepository, ApplicationEventPublisher eventPublisher) {
        this.clusterRepository = clusterRepository;
        this.eventPublisher = eventPublisher;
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
        cluster.setSaslJaasConfig(ClusterUpdateCodec.normalizeJaasConfig(cluster.getSaslJaasConfig()));
        KafkaCluster saved = clusterRepository.save(cluster);
        eventPublisher.publishEvent(new ClusterConfigChangedEvent(saved.getClusterName()));
        return saved;
    }
    
    /**
     * 更新集群
     */
    @Transactional
    public KafkaCluster updateCluster(Long id, Map<String, Object> updates) {
        KafkaCluster cluster = clusterRepository.findById(id)
                .orElseThrow(() -> new RuntimeException("集群不存在: " + id));
        String oldClusterName = cluster.getClusterName();

        ClusterUpdateCodec.ClusterUpdate patch = ClusterUpdateCodec.decode(updates);

        if (patch.clusterName().present()) {
            String newName = patch.clusterName().value();
            // 检查新名称是否已被其他集群使用
            if (!newName.equals(cluster.getClusterName()) && clusterRepository.existsByClusterName(newName)) {
                throw new RuntimeException("集群名称已存在: " + newName);
            }
            cluster.setClusterName(newName);
        }
        if (patch.bootstrapServers().present()) {
            cluster.setBootstrapServers(patch.bootstrapServers().value());
        }
        if (patch.securityProtocol().present()) {
            cluster.setSecurityProtocol(patch.securityProtocol().value());
        }
        if (patch.saslMechanism().present()) {
            cluster.setSaslMechanism(patch.saslMechanism().value());
        }
        if (patch.clearSaslJaasConfig()) {
            cluster.setSaslJaasConfig(null);
        } else if (patch.saslJaasConfig().present()) {
            cluster.setSaslJaasConfig(patch.saslJaasConfig().value());
        }
        if (patch.sslTruststoreLocation().present()) {
            cluster.setSslTruststoreLocation(patch.sslTruststoreLocation().value());
        }
        if (patch.sslTruststorePassword().present()) {
            cluster.setSslTruststorePassword(patch.sslTruststorePassword().value());
        }
        if (patch.sslKeystoreLocation().present()) {
            cluster.setSslKeystoreLocation(patch.sslKeystoreLocation().value());
        }
        if (patch.sslKeystorePassword().present()) {
            cluster.setSslKeystorePassword(patch.sslKeystorePassword().value());
        }
        if (patch.sslKeyPassword().present()) {
            cluster.setSslKeyPassword(patch.sslKeyPassword().value());
        }
        if (patch.enabled().present()) {
            cluster.setEnabled(patch.enabled().value());
        }
        if (patch.connectUrl().present()) {
            cluster.setConnectUrl(patch.connectUrl().value());
        }
        if (patch.remark().present()) {
            cluster.setRemark(patch.remark().value());
        }

        KafkaCluster saved = clusterRepository.save(cluster);
        eventPublisher.publishEvent(new ClusterConfigChangedEvent(saved.getClusterName(), oldClusterName));
        return saved;
    }

    /**
     * 删除集群
     */
    @Transactional
    public void deleteCluster(Long id) {
        KafkaCluster cluster = clusterRepository.findById(id)
                .orElseThrow(() -> new RuntimeException("集群不存在: " + id));
        String clusterName = cluster.getClusterName();
        clusterRepository.deleteById(id);
        eventPublisher.publishEvent(new ClusterConfigChangedEvent(clusterName));
    }
    
    /**
     * 启用/禁用集群
     */
    @Transactional
    public KafkaCluster toggleClusterStatus(Long id, Boolean enabled) {
        KafkaCluster cluster = clusterRepository.findById(id)
                .orElseThrow(() -> new RuntimeException("集群不存在: " + id));
        cluster.setEnabled(enabled);
        KafkaCluster saved = clusterRepository.save(cluster);
        eventPublisher.publishEvent(new ClusterConfigChangedEvent(saved.getClusterName()));
        return saved;
    }
}
