package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot;

/**
 * 巡检取数窄接口：一次读取集群实时健康数据，产出单一 typed 快照。
 *
 * <p>只用于巡检，不依赖 facade（{@code KafkaClusterManager}）；降级语义收口在实现内，
 * 调用方无需判断 {@code success} 或强转 Map。
 */
public interface ClusterReadPort {

    /** 读取集群巡检快照；任何单项取数失败时对应字段降级为空集合 / 默认对象，不抛异常。 */
    ClusterInspectionSnapshot read(String clusterName);
}
