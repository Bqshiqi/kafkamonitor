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

    /** 按 Connect 实例名称查询 */
    Optional<ConnectCluster> findByConnectName(String connectName);

    /** 判断 Connect 实例名称是否存在 */
    boolean existsByConnectName(String connectName);
}
