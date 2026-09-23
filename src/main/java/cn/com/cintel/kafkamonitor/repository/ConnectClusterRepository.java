package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.ConnectCluster;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public interface ConnectClusterRepository extends JpaRepository<ConnectCluster, Long> {

    /** 按 Kafka 集群名称查询所有 Connect 实例 */
    List<ConnectCluster> findByClusterName(String clusterName);

    /** 统计某 Kafka 集群下的 Connect 实例数 */
    long countByClusterName(String clusterName);

    /** 按 Kafka 集群 + Connect 实例名称查询（唯一） */
    Optional<ConnectCluster> findByClusterNameAndConnectName(String clusterName, String connectName);

    /** 判断同一 Kafka 集群下 Connect 实例名称是否存在 */
    boolean existsByClusterNameAndConnectName(String clusterName, String connectName);
}