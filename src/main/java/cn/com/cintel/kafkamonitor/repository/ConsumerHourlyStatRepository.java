package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.ConsumerHourlyStat;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

@Repository
public interface ConsumerHourlyStatRepository extends JpaRepository<ConsumerHourlyStat, Long> {

    /** 时间区间内的明细（升序），供按小时/按天聚合 */
    List<ConsumerHourlyStat> findByClusterNameAndTopicNameAndStatHourGreaterThanEqualAndStatHourLessThanOrderByStatHourAsc(
            String clusterName, String topicName, LocalDateTime from, LocalDateTime to);

    /** 集群维度、时间区间内的全部明细（升序），供消费量骤降检测跨 Topic 扫描 */
    List<ConsumerHourlyStat> findByClusterNameAndStatHourGreaterThanEqualAndStatHourLessThanOrderByStatHourAsc(
            String clusterName, LocalDateTime from, LocalDateTime to);

    /** upsert 用：定位某个「小时 + 集群 + Topic + 组」的记录 */
    Optional<ConsumerHourlyStat> findByStatHourAndClusterNameAndTopicNameAndGroupId(
            LocalDateTime statHour, String clusterName, String topicName, String groupId);

    /** 采集用：一次性取出某集群某小时的全部记录（用于批量 upsert） */
    List<ConsumerHourlyStat> findByClusterNameAndStatHour(String clusterName, LocalDateTime statHour);

    /** 清理超期数据 */
    void deleteByStatHourBefore(LocalDateTime before);
}
