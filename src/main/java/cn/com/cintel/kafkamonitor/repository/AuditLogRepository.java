package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.AuditLog;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Query;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;

@Repository
public interface AuditLogRepository extends JpaRepository<AuditLog, Long>, JpaSpecificationExecutor<AuditLog> {

    /** 已出现的动作编码（用于筛选下拉） */
    @Query("SELECT DISTINCT a.action FROM AuditLog a ORDER BY a.action")
    List<String> findDistinctActions();

    /** 已出现的集群名（用于筛选下拉） */
    @Query("SELECT DISTINCT a.clusterName FROM AuditLog a WHERE a.clusterName IS NOT NULL ORDER BY a.clusterName")
    List<String> findDistinctClusters();

    void deleteByCreatedAtBefore(LocalDateTime before);
}
