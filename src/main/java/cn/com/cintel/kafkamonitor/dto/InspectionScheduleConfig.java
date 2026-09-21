package cn.com.cintel.kafkamonitor.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 定时巡检配置
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class InspectionScheduleConfig {

    /** 是否开启定时巡检（默认关闭） */
    private Boolean enabled;

    /** cron 表达式（Spring 6 位：秒 分 时 日 月 周） */
    private String cron;

    /** cron 是否合法（只读，返回给前端校验提示） */
    private Boolean cronValid;

    /** 报告保留天数（只读） */
    private Integer retentionDays;

    /** 最近更新时间 */
    private LocalDateTime updatedAt;
}
