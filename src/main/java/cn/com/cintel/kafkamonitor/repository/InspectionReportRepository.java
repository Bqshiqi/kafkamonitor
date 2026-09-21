package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.InspectionReport;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;

@Repository
public interface InspectionReportRepository extends JpaRepository<InspectionReport, Long> {

    /** 某集群的报告分页（按创建时间倒序） */
    Page<InspectionReport> findByClusterNameOrderByCreatedAtDesc(String clusterName, Pageable pageable);

    /** 某集群、指定时间段的报告分页（按天筛选时传入当天 00:00:00 ~ 次日 00:00:00） */
    Page<InspectionReport> findByClusterNameAndCreatedAtBetweenOrderByCreatedAtDesc(
            String clusterName, LocalDateTime start, LocalDateTime end, Pageable pageable);

    /** 某集群、指定时间段的报告列表（当天汇总用） */
    List<InspectionReport> findByClusterNameAndCreatedAtBetweenOrderByCreatedAtDesc(
            String clusterName, LocalDateTime start, LocalDateTime end);

    /** 清理早于指定时间的报告（供保留期清理使用） */
    List<InspectionReport> findByCreatedAtBefore(LocalDateTime before);

    void deleteByCreatedAtBefore(LocalDateTime before);
}
