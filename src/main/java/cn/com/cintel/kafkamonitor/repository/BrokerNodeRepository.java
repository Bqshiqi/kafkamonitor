package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.BrokerNode;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;
import java.util.List;
import java.util.Optional;

@Repository
public interface BrokerNodeRepository extends JpaRepository<BrokerNode, Long> {

    /** 按集群名 + Broker ID 查找 */
    Optional<BrokerNode> findByClusterNameAndBrokerId(String clusterName, Integer brokerId);

    /** 获取某集群的所有节点 */
    List<BrokerNode> findByClusterName(String clusterName);

    /** 删除某集群的所有节点记录 */
    void deleteByClusterName(String clusterName);
}
