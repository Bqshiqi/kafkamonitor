package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.AlertEvent;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

@Repository
public interface AlertEventRepository extends JpaRepository<AlertEvent, Long> {

    List<AlertEvent> findByStatus(String status);

    List<AlertEvent> findByStatusOrderByLastFiredAtDesc(String status);

    List<AlertEvent> findByClusterNameAndStatus(String clusterName, String status);

    /** 统计某集群指定状态的告警数（总览/巡检用，避免加载实体列表） */
    long countByClusterNameAndStatus(String clusterName, String status);

    List<AlertEvent> findByClusterNameAndStatusOrderByLastFiredAtDesc(String clusterName, String status);

    Optional<AlertEvent> findFirstByRuleIdAndClusterNameAndStatusOrderByLastFiredAtDesc(
            Long ruleId, String clusterName, String status);

    /** 按聚合键查找触发中的事件（聚合去重） */
    Optional<AlertEvent> findFirstByAggKeyAndStatusOrderByLastFiredAtDesc(String aggKey, String status);

    /** 某规则在指定集群下指定状态的全部事件（用于恢复不再命中的聚合目标） */
    List<AlertEvent> findByRuleIdAndClusterNameAndStatus(Long ruleId, String clusterName, String status);

    /**
     * 清理已恢复且较久远的事件。
     *
     * <p>注意：{@code @Query} 写 DML 必须配 {@code @Modifying}，否则 Spring Data 会按 SELECT
     * 执行并抛「Expecting a SELECT query」，此前该清理接口一直不可用。
     *
     * @return 实际删除行数
     */
    @Modifying
    @Transactional
    @Query("DELETE FROM AlertEvent e WHERE e.status = 'RESOLVED' AND e.resolvedAt < :before")
    int deleteResolvedBefore(@Param("before") java.time.LocalDateTime before);

    List<AlertEvent> findByStatus(String status, Pageable pageable);

    /** 某集群指定状态下的事件（分页 + 排序下推到数据库，避免全表加载后内存排序） */
    List<AlertEvent> findByClusterNameAndStatus(String clusterName, String status, Pageable pageable);

    // ==================== 已读（系统内通知） ====================

    long countByReadFlagFalse();

    long countByReadFlagFalseAndClusterName(String clusterName);

    /** 一键已读：全部未读事件 */
    @Modifying
    @Transactional
    @Query("UPDATE AlertEvent e SET e.readFlag = true, e.updateTime = :now WHERE e.readFlag = false")
    int markAllRead(@Param("now") LocalDateTime now);

    /** 一键已读：指定集群的未读事件 */
    @Modifying
    @Transactional
    @Query("UPDATE AlertEvent e SET e.readFlag = true, e.updateTime = :now "
            + "WHERE e.readFlag = false AND e.clusterName = :clusterName")
    int markAllReadByCluster(@Param("clusterName") String clusterName, @Param("now") LocalDateTime now);
}
