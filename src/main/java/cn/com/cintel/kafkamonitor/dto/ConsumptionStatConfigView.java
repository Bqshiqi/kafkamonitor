package cn.com.cintel.kafkamonitor.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 消费量统计范围配置（查询返回 / 更新入参）
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ConsumptionStatConfigView {

    /** 模式：SPECIFIED（指定 Topic）/ ALL（全部 Topic） */
    public static final String MODE_SPECIFIED = "SPECIFIED";
    public static final String MODE_ALL = "ALL";

    private String clusterName;

    /** SPECIFIED / ALL */
    private String mode;

    /** SPECIFIED 模式下纳入统计的 Topic 列表 */
    private List<String> topics;

    /** 纳入统计的 Topic 数量（ALL 模式为 -1，表示全部） */
    private Integer topicCount;

    private String updatedBy;

    private LocalDateTime updatedAt;
}
