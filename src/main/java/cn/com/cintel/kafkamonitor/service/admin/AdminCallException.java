package cn.com.cintel.kafkamonitor.service.admin;

/**
 * Admin 调用的统一异常，携带集群名与操作名，并保留原始 cause。
 * <p>
 * cause 是导致失败的原始异常（如 {@code TimeoutException}、Kafka 的 root cause、
 * {@code InterruptedException}），调用点可直接用 {@code instanceof} 检查以决定降级策略。
 */
public class AdminCallException extends RuntimeException {

    private final String clusterName;
    private final String operation;

    public AdminCallException(String clusterName, String operation, String message, Throwable cause) {
        super(message, cause);
        this.clusterName = clusterName;
        this.operation = operation;
    }

    public String getClusterName() {
        return clusterName;
    }

    public String getOperation() {
        return operation;
    }
}
