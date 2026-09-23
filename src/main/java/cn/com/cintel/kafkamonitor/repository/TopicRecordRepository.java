package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.TopicRecord;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;
import java.util.List;
import java.util.Optional;

@Repository
public interface TopicRecordRepository extends JpaRepository<TopicRecord, Long> {

    /** 按集群名 + Topic 名查找 */
    Optional<TopicRecord> findByClusterNameAndTopicName(String clusterName, String topicName);

    /** 获取某集群的所有 Topic */
    List<TopicRecord> findByClusterName(String clusterName);

    /** 统计某集群的 Topic 数量（避免加载全部实体只为取 size） */
    long countByClusterName(String clusterName);

    /** 删除某集群的所有记录 */
    void deleteByClusterName(String clusterName);
}
