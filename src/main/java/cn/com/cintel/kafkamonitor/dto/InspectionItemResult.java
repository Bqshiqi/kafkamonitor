package cn.com.cintel.kafkamonitor.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 巡检项结果（单个检查点的判定结果）
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class InspectionItemResult {

    /** 维度编码：CLUSTER / TOPIC / GROUP / PERF */
    private String category;

    /** 维度名称，如「集群与 Broker」 */
    private String categoryName;

    /** 巡检项编码 */
    private String itemCode;

    /** 巡检项名称 */
    private String itemName;

    /** 状态：PASS / WARN / FAIL / COLLECT_FAILED */
    private String status;

    /** 实测值（展示用） */
    private String metricValue;

    /** 判定阈值描述 */
    private String threshold;

    /** 严重级别：严重 / 警告 / 提示 */
    private String severity;

    /** 结论说明 */
    private String message;

    /** 处置建议 */
    private String suggestion;
}
