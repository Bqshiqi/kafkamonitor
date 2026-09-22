package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.ConsumerOffsetBaseline;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public interface ConsumerOffsetBaselineRepository extends JpaRepository<ConsumerOffsetBaseline, Long> {

    List<ConsumerOffsetBaseline> findByClusterNameAndTopicName(String clusterName, String topicName);

    List<ConsumerOffsetBaseline> findByClusterName(String clusterName);

    Optional<ConsumerOffsetBaseline> findByClusterNameAndTopicNameAndGroupIdAndPartition(
            String clusterName, String topicName, String groupId, Integer partition);

    void deleteByClusterNameAndTopicName(String clusterName, String topicName);
}
