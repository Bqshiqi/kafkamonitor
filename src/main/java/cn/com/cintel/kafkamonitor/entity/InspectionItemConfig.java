package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 巡检项配置（阈值 / 启用 / 严重级别可页面配置；权重为系统固定值）
 */
@Entity
@Table(name = "inspection_item_config")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class InspectionItemConfig {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "item_code", nullable = false, length = 64)
    private String itemCode;

    @Column(name = "item_name", length = 100)
    private String itemName;

    @Column(name = "category", length = 50)
    private String category;

    @Column(name = "category_name", length = 50)
    private String categoryName;

    @Column(name = "enabled", nullable = false)
    @Builder.Default
    private Boolean enabled = true;

    @Column(name = "severity", length = 20)
    private String severity;

    @Column(name = "weight")
    @Builder.Default
    private BigDecimal weight = BigDecimal.ONE;

    /** 分级阈值 JSON */
    @Column(name = "threshold_config", length = 1000)
    private String thresholdConfig;

    @Column(name = "suggestion", length = 500)
    private String suggestion;

    @Column(name = "updated_by", length = 50)
    private String updatedBy;

    @Column(name = "updated_at")
    private LocalDateTime updatedAt;
}
