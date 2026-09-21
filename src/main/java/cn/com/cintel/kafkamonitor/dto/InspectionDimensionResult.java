package cn.com.cintel.kafkamonitor.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * 巡检维度结果（维度得分 + 该维度下的巡检项）
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class InspectionDimensionResult {

    /** 维度编码 */
    private String code;

    /** 维度名称 */
    private String name;

    /** 维度权重（百分比，系统固定值） */
    private int weight;

    /** 维度得分 0~100 */
    private int score;

    /** 维度评级编码 */
    private String grade;

    /** 巡检项总数 */
    private int totalItems;

    /** 通过数 */
    private int passedCount;

    /** 警告数 */
    private int warnCount;

    /** 失败数 */
    private int failedCount;

    /** 采集失败数（不计入得分） */
    private int collectFailedCount;

    /** 该维度下的巡检项明细 */
    private List<InspectionItemResult> items;
}
