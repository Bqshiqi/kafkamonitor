package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 巡检报告主表
 */
@Entity
@Table(name = "inspection_report", indexes = {
        @Index(name = "idx_inspection_report_query", columnList = "cluster_name, created_at"),
        @Index(name = "idx_inspection_report_created", columnList = "created_at")
})
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class InspectionReport {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** 报告编号 */
    @Column(name = "report_no", nullable = false, length = 64)
    private String reportNo;

    /** 集群名称 */
    @Column(name = "cluster_name", nullable = false, length = 100)
    private String clusterName;

    /** 健康总分 0~100 */
    @Column(name = "score", nullable = false)
    private Integer score;

    /** 评级编码: EXCELLENT/GOOD/WARN/DANGER */
    @Column(name = "grade", nullable = false, length = 20)
    private String grade;

    /** 评级名称: 优秀/良好/警告/危险 */
    @Column(name = "grade_name", length = 20)
    private String gradeName;

    @Column(name = "total_items", nullable = false)
    private Integer totalItems;

    @Column(name = "passed_count", nullable = false)
    private Integer passedCount;

    @Column(name = "warn_count", nullable = false)
    private Integer warnCount;

    @Column(name = "failed_count", nullable = false)
    private Integer failedCount;

    @Column(name = "collect_failed_count", nullable = false)
    private Integer collectFailedCount;

    /** 触发方式: MANUAL/SCHEDULE */
    @Column(name = "trigger_type", nullable = false, length = 20)
    private String triggerType;

    /** 数据范围: REALTIME */
    @Column(name = "range_type", length = 20)
    private String rangeType;

    /** 是否触发总分封顶 */
    @Column(name = "capped", nullable = false)
    @Builder.Default
    private Boolean capped = false;

    /** 耗时(毫秒) */
    @Column(name = "duration_ms")
    private Long durationMs;

    @Column(name = "start_time")
    private LocalDateTime startTime;

    @Column(name = "end_time")
    private LocalDateTime endTime;

    /** 创建人 */
    @Column(name = "created_by", length = 50)
    private String createdBy;

    @Column(name = "created_at", nullable = false)
    private LocalDateTime createdAt;

    @PrePersist
    protected void onCreate() {
        if (createdAt == null) {
            createdAt = LocalDateTime.now();
        }
    }
}
