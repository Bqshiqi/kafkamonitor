package cn.com.cintel.kafkamonitor.service;

import java.util.Map;

/**
 * 集群更新请求 Map → typed patch 的纯解码器（ADR-0060）。
 * 仅依赖 Java 标准库；保留 containsKey 存在性语义（键存在且值为 null 表示置 null）、
 * 空白 JAAS 不覆盖、clearSaslJaasConfig 清空优先及未知键忽略。
 */
public final class ClusterUpdateCodec {

    private ClusterUpdateCodec() {
    }

    /** 字段存在性包装：区分「未传」与「传了 null」。 */
    public record Patch<T>(boolean present, T value) {
        public static <T> Patch<T> absent() {
            return new Patch<>(false, null);
        }

        public static <T> Patch<T> of(T value) {
            return new Patch<>(true, value);
        }
    }

    public record ClusterUpdate(
            Patch<String> clusterName,
            Patch<String> bootstrapServers,
            Patch<String> securityProtocol,
            Patch<String> saslMechanism,
            boolean clearSaslJaasConfig,
            Patch<String> saslJaasConfig,
            Patch<String> sslTruststoreLocation,
            Patch<String> sslTruststorePassword,
            Patch<String> sslKeystoreLocation,
            Patch<String> sslKeystorePassword,
            Patch<String> sslKeyPassword,
            Patch<Boolean> enabled,
            Patch<String> connectUrl,
            Patch<String> remark) {
    }

    public static ClusterUpdate decode(Map<String, Object> updates) {
        boolean clearJaas = Boolean.TRUE.equals(updates.get("clearSaslJaasConfig"));
        Patch<String> jaas = Patch.absent();
        if (clearJaas) {
            jaas = Patch.of(null);
        } else if (updates.containsKey("saslJaasConfig")) {
            Object raw = updates.get("saslJaasConfig");
            String normalized = normalizeJaasConfig(raw != null ? raw.toString() : null);
            if (normalized != null) {
                jaas = Patch.of(normalized);
            }
        }
        return new ClusterUpdate(
                stringPatch(updates, "clusterName"),
                stringPatch(updates, "bootstrapServers"),
                stringPatch(updates, "securityProtocol"),
                trimPatch(updates, "saslMechanism"),
                clearJaas,
                jaas,
                stringPatch(updates, "sslTruststoreLocation"),
                stringPatch(updates, "sslTruststorePassword"),
                stringPatch(updates, "sslKeystoreLocation"),
                stringPatch(updates, "sslKeystorePassword"),
                stringPatch(updates, "sslKeyPassword"),
                booleanPatch(updates, "enabled"),
                stringPatch(updates, "connectUrl"),
                stringPatch(updates, "remark"));
    }

    /** 规范化 JAAS 配置：去除空白、剥离误粘贴的 sasl.jaas.config= 前缀。 */
    public static String normalizeJaasConfig(String raw) {
        if (raw == null) {
            return null;
        }
        String value = raw.trim();
        if (value.isEmpty()) {
            return null;
        }
        String lower = value.toLowerCase();
        if (lower.startsWith("sasl.jaas.config")) {
            int eq = value.indexOf('=');
            if (eq >= 0) {
                value = value.substring(eq + 1).trim();
            }
        }
        return value.isEmpty() ? null : value;
    }

    private static Patch<String> stringPatch(Map<String, Object> updates, String key) {
        return updates.containsKey(key) ? Patch.of((String) updates.get(key)) : Patch.absent();
    }

    private static Patch<String> trimPatch(Map<String, Object> updates, String key) {
        if (!updates.containsKey(key)) {
            return Patch.absent();
        }
        String value = (String) updates.get(key);
        return Patch.of(value != null ? value.trim() : null);
    }

    private static Patch<Boolean> booleanPatch(Map<String, Object> updates, String key) {
        return updates.containsKey(key) ? Patch.of((Boolean) updates.get(key)) : Patch.absent();
    }
}
