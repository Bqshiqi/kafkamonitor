package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.MetricsSnapshot;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import java.time.LocalDateTime;
import java.util.List;

@Repository
public interface MetricsSnapshotRepository extends JpaRepository<MetricsSnapshot, Long> {

    /** 获取指定集群、指定指标类型、时间范围内的数据 */
    List<MetricsSnapshot> findByClusterNameAndMetricTypeAndRecordedAtBetweenOrderByRecordedAtAsc(
            String clusterName, String metricType,
            LocalDateTime start, LocalDateTime end);

    /** 获取指定集群、指标类型、维度键、时间范围内的数据 */
    List<MetricsSnapshot> findByClusterNameAndMetricTypeAndMetricKeyAndRecordedAtBetweenOrderByRecordedAtAsc(
            String clusterName, String metricType, String metricKey,
            LocalDateTime start, LocalDateTime end);

    /** 获取指定集群、指定指标类型和键的最近一条记录 */
    MetricsSnapshot findFirstByClusterNameAndMetricTypeAndMetricKeyOrderByRecordedAtDesc(
            String clusterName, String metricType, String metricKey);

    /**
     * 获取指定集群、指标类型下「值大于给定值」的记录（按时间升序）。
     * <p>用于重平衡、告警窗口等稀疏事件统计，避免把全量采样点拉进内存。
     */
    List<MetricsSnapshot> findByClusterNameAndMetricTypeAndMetricValueGreaterThanAndRecordedAtBetweenOrderByRecordedAtAsc(
            String clusterName, String metricType, Double metricValue, LocalDateTime start, LocalDateTime end);

    /** 获取某时间范围内的所有指标键（去重） */
    @Query("SELECT DISTINCT m.metricKey FROM MetricsSnapshot m WHERE m.clusterName = :name " +
           "AND m.metricType = :type AND m.recordedAt BETWEEN :start AND :end")
    List<String> findDistinctKeys(@Param("name") String clusterName, @Param("type") String metricType,
                                  @Param("start") LocalDateTime start, @Param("end") LocalDateTime end);

    /**
     * 删除保留期之前的指标数据（一条 DELETE，避免派生 delete 的「先查后逐条删」）。
     *
     * <p>注意：必须用批量 DELETE，且调用方需处于写事务中（此处已声明 {@code @Transactional}）。
     * 原派生写法 {@code deleteByRecordedAtBefore} 在无事务上下文会抛
     * TransactionRequiredException，曾被调用方的空 catch 吞掉导致数据永不清理。
     *
     * @return 实际删除行数
     */
    @Modifying
    @Transactional
    @Query("DELETE FROM MetricsSnapshot m WHERE m.recordedAt < :before")
    int deleteByRecordedAtBefore(@Param("before") LocalDateTime before);
}
