package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.ConsumerStatTopic;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public interface ConsumerStatTopicRepository extends JpaRepository<ConsumerStatTopic, Long> {

    List<ConsumerStatTopic> findByClusterName(String clusterName);

    List<ConsumerStatTopic> findByClusterNameAndEnabledTrue(String clusterName);

    Optional<ConsumerStatTopic> findByClusterNameAndTopicName(String clusterName, String topicName);

    void deleteByClusterName(String clusterName);
}
