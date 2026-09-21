package cn.com.cintel.kafkamonitor.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 巡检报告结果（一次巡检的完整结论）
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class InspectionReportResult {

    /** 报告编号（展示用） */
    private String reportNo;

    /** 报告主键（落库后回填，历史报告详情使用） */
    private Long id;

    /** 集群名称 */
    private String clusterName;

    /** 健康总分 0~100 */
    private int score;

    /** 评级编码：EXCELLENT / GOOD / WARN / DANGER */
    private String grade;

    /** 评级名称：优秀 / 良好 / 警告 / 危险 */
    private String gradeName;

    /** 巡检项总数 */
    private int totalItems;

    /** 通过数 */
    private int passedCount;

    /** 警告数 */
    private int warnCount;

    /** 失败数 */
    private int failedCount;

    /** 采集失败数（不计入总分） */
    private int collectFailedCount;

    /** 触发方式：MANUAL / SCHEDULE */
    private String triggerType;

    /** 数据范围：REALTIME */
    private String rangeType;

    /** 巡检开始时间 */
    private LocalDateTime startTime;

    /** 巡检结束时间 */
    private LocalDateTime endTime;

    /** 耗时（毫秒） */
    private long durationMs;

    /** 是否触发总分封顶（存在严重级失败项） */
    private boolean capped;

    /** 维度结果（含明细项） */
    private List<InspectionDimensionResult> dimensions;
}
