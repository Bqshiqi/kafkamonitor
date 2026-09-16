package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.AlertEvent;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public interface AlertEventRepository extends JpaRepository<AlertEvent, Long> {

    List<AlertEvent> findByStatus(String status);

    List<AlertEvent> findByStatusOrderByLastFiredAtDesc(String status);

    List<AlertEvent> findByClusterNameAndStatus(String clusterName, String status);

    Optional<AlertEvent> findFirstByRuleIdAndClusterNameAndStatusOrderByLastFiredAtDesc(
            Long ruleId, String clusterName, String status);

    /** 清理已恢复且较久远的事件 */
    @Query("DELETE FROM AlertEvent e WHERE e.status = 'RESOLVED' AND e.resolvedAt < :before")
    void deleteResolvedBefore(@Param("before") java.time.LocalDateTime before);

    List<AlertEvent> findByStatus(String status, Pageable pageable);
}
