package cn.com.cintel.kafkamonitor.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * 统计序列：一个消费者组（或生产量单序列）在各时间桶上的取值
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ConsumptionStatSeries {

    /** 序列名：消费者组名，或「生产量」 */
    private String name;

    /** 与 buckets 对齐的取值；null 表示该时段无数据（采集失败，非 0） */
    private List<Long> values;

    /** 该序列合计 */
    private Long total;
}
