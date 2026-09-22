package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.TopicOffsetBaseline;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public interface TopicOffsetBaselineRepository extends JpaRepository<TopicOffsetBaseline, Long> {

    List<TopicOffsetBaseline> findByClusterName(String clusterName);

    Optional<TopicOffsetBaseline> findByClusterNameAndTopicName(String clusterName, String topicName);

    void deleteByClusterNameAndTopicName(String clusterName, String topicName);
}
