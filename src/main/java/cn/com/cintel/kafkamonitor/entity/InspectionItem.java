package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 巡检项明细表
 */
@Entity
@Table(name = "inspection_item", indexes = {
        @Index(name = "idx_inspection_item_report", columnList = "report_id")
})
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class InspectionItem {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** 关联报告ID */
    @Column(name = "report_id", nullable = false)
    private Long reportId;

    /** 维度编码: CLUSTER/TOPIC/GROUP/PERF */
    @Column(name = "category", length = 50)
    private String category;

    /** 维度名称 */
    @Column(name = "category_name", length = 50)
    private String categoryName;

    /** 巡检项编码 */
    @Column(name = "item_code", length = 64)
    private String itemCode;

    /** 巡检项名称 */
    @Column(name = "item_name", length = 100)
    private String itemName;

    /** 状态: PASS/WARN/FAIL/COLLECT_FAILED */
    @Column(name = "status", length = 20)
    private String status;

    /** 实测值 */
    @Column(name = "metric_value", length = 200)
    private String metricValue;

    /** 判定阈值描述 */
    @Column(name = "threshold", length = 500)
    private String threshold;

    /** 严重级别: 严重/警告/提示 */
    @Column(name = "severity", length = 20)
    private String severity;

    /** 结论说明 */
    @Column(name = "message", length = 500)
    private String message;

    /** 处置建议 */
    @Column(name = "suggestion", length = 500)
    private String suggestion;

    @Column(name = "created_at")
    private LocalDateTime createdAt;

    @PrePersist
    protected void onCreate() {
        if (createdAt == null) {
            createdAt = LocalDateTime.now();
        }
    }
}
