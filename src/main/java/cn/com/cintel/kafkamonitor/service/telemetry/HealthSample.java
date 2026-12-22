package cn.com.cintel.kafkamonitor.service.telemetry;

import lombok.Builder;
import lombok.Data;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 集群健康 typed 样本：collector 与巡检读端口共用的弱转投影。
 *
 * <p>解码语义统一为：缺键 → 0（{@code controllerId} 为 -1）；样本为 null 或
 * {@code success != true} → 空样本（{@link #isEmpty()} 为 true）。原 untyped Map 方法
 * 仍由 KCM / controller 使用，本类只承载 typed 消费者。
 */
@Data
@Builder
public class HealthSample {

    private int controllerId;
    private String controllerHost;
    private String clusterId;
    private int underReplicatedPartitions;
    private int offlinePartitions;
    /** collector 落库的 TOTAL_PARTITIONS 指标依赖该字段，必须随样本保留。 */
    private int totalPartitions;
    private int totalReplicas;
    private int inSyncReplicas;
    private Map<Integer, Integer> leaderDistribution;
    private boolean success;

    public boolean isEmpty() {
        return !success;
    }

    /** 从健康 Map 统一弱转解码；null / success!=true 返回空样本。 */
    public static HealthSample fromMap(Map<String, Object> m) {
        if (m == null || !Boolean.TRUE.equals(m.get("success"))) {
            return HealthSample.builder().success(false).build();
        }
        return HealthSample.builder()
                .controllerId(intVal(m.get("controllerId"), -1))
                .controllerHost(str(m.get("controllerHost")))
                .clusterId(str(m.get("clusterId")))
                .underReplicatedPartitions(intVal(m.get("underReplicatedPartitions"), 0))
                .offlinePartitions(intVal(m.get("offlinePartitions"), 0))
                .totalPartitions(intVal(m.get("totalPartitions"), 0))
                .totalReplicas(intVal(m.get("totalReplicas"), 0))
                .inSyncReplicas(intVal(m.get("inSyncReplicas"), 0))
                .leaderDistribution(intMap(m.get("leaderDistribution")))
                .success(true)
                .build();
    }

    private static int intVal(Object o, int def) {
        return o instanceof Number n ? n.intValue() : def;
    }

    private static String str(Object o) {
        return o == null ? null : String.valueOf(o);
    }

    private static Map<Integer, Integer> intMap(Object o) {
        if (!(o instanceof Map<?, ?> raw)) return Collections.emptyMap();
        Map<Integer, Integer> out = new LinkedHashMap<>();
        for (Map.Entry<?, ?> e : raw.entrySet()) {
            if (e.getKey() instanceof Number k && e.getValue() instanceof Number v) {
                out.put(k.intValue(), v.intValue());
            }
        }
        return out;
    }
}
