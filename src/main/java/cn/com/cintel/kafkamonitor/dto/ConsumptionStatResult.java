package cn.com.cintel.kafkamonitor.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 消费/生产量统计查询结果
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ConsumptionStatResult {

    private String clusterName;

    private String topicName;

    /** CONSUME / PRODUCE */
    private String type;

    /** HOUR / DAY */
    private String granularity;

    private LocalDateTime from;

    private LocalDateTime to;

    /** 时间桶标签（有序，与 series.values 对齐） */
    private List<String> buckets;

    /** 每个时间桶的合计 */
    private List<Long> totals;

    /** 区间总合计 */
    private Long grandTotal;

    /** 数据序列：消费量为「每个消费者组一条」，生产量仅一条 */
    private List<ConsumptionStatSeries> series;

    /** 区间内出现过的全部消费者组（供页面筛选下拉） */
    private List<String> groups;

    /** 生产量页签的辅助信息：区间内平均活跃生产者数量（无数据为 null） */
    private Double avgActiveProducers;
}
