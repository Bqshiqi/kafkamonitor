package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public interface KafkaClusterRepository extends JpaRepository<KafkaCluster, Long> {
    
    Optional<KafkaCluster> findByClusterName(String clusterName);
    
    List<KafkaCluster> findByEnabledTrue();
    
    boolean existsByClusterName(String clusterName);
}
