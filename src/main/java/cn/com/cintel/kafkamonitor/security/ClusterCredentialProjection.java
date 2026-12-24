package cn.com.cintel.kafkamonitor.security;

import cn.com.cintel.kafkamonitor.entity.KafkaCluster;

/**
 * 集群凭据脱敏投影（ADR-0068）：纯 Java（无 Spring / DB 依赖，仅引用实体作为数据传输对象）。
 *
 * <p>从 {@code KafkaClusterController.getAllEnabledClusters()} 原样搬迁，
 * 构造非托管的脱敏副本，仅保留可用于展示与选择的非敏感字段，不携带 SASL / SSL 凭据。
 */
public final class ClusterCredentialProjection {

    private ClusterCredentialProjection() {
    }

    /** 构造非托管的脱敏副本，仅保留可用于展示与选择的非敏感字段，不携带 SASL / SSL 凭据 */
    public static KafkaCluster publicView(KafkaCluster src) {
        return KafkaCluster.builder()
                .id(src.getId())
                .clusterName(src.getClusterName())
                .bootstrapServers(src.getBootstrapServers())
                .securityProtocol(src.getSecurityProtocol())
                .saslMechanism(src.getSaslMechanism())
                .enabled(src.getEnabled())
                .connectUrl(src.getConnectUrl())
                .remark(src.getRemark())
                .createTime(src.getCreateTime())
                .updateTime(src.getUpdateTime())
                .build();
    }
}
