package cn.com.cintel.kafkamonitor.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Connect 连接测试的 typed 结果。
 *
 * <p>对应历史 {@code Map<String,Object>} 封套的 success / url / version / commit /
 * kafka_cluster_id / error，供 controller 经 {@code ApiResultAdapter} 平铺为历史顶层键，
 * 保持响应字段与取值不变。</p>
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ConnectTestResult {
    private boolean success;
    private String url;
    private String version;
    private String commit;
    private String kafkaClusterId;
    /** 失败原因（历史 Map 的 error 键），作为 ApiResult.fail 的 error 值。 */
    private String error;
}
