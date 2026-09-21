package cn.com.cintel.kafkamonitor.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 巡检报告列表条目（历史报告列表 / 当天汇总用）
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class InspectionReportSummary {

    private Long id;

    private String reportNo;

    private String clusterName;

    private int score;

    private String grade;

    private String gradeName;

    private int totalItems;

    private int passedCount;

    private int warnCount;

    private int failedCount;

    private int collectFailedCount;

    private String triggerType;

    private LocalDateTime createdAt;
}
