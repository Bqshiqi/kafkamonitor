package cn.com.cintel.kafkamonitor.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 巡检项配置视图（配置接口返回 / 内部巡检使用）。
 * 权重为系统固定值，接口不接受修改。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class InspectionItemConfigView {

    private Long id;

    /** 巡检项编码 */
    private String itemCode;

    /** 巡检项名称 */
    private String itemName;

    /** 维度编码 */
    private String category;

    /** 维度名称 */
    private String categoryName;

    /** 是否启用（更新时可为 null，表示不修改） */
    private Boolean enabled;

    /** 严重级别：严重 / 警告 / 提示 */
    private String severity;

    /** 权重（系统固定值） */
    private BigDecimal weight;

    /** 阈值配置 */
    private InspectionThreshold threshold;

    /** 阈值描述（只读，由阈值生成） */
    private String thresholdText;

    /** 展示单位（只读） */
    private String unit;

    /** 处置建议 */
    private String suggestion;

    private String updatedBy;

    private LocalDateTime updatedAt;
}
