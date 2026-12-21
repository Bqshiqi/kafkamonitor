package cn.com.cintel.kafkamonitor.service.admin;

import org.apache.kafka.common.KafkaFuture;

/**
 * Admin 调用的机械 seam：统一「取 Future → 带超时等待 → 保留 cause 的统一异常」。
 * <p>
 * 本接口只负责机械部分（超时、InterruptedException 恢复、异常/根因包装、debug 日志），
 * <b>不</b>决定业务降级（DB 回退 / 空列表 / 熔断快照 / 直抛）、缓存或日志级别——
 * 这些由各调用点决定。原始 cause 始终保留在 {@link AdminCallException#getCause()} 中，
 * 调用点可用 {@code instanceof} 检查（如 TimeoutException）以决定熔断策略。
 */
public interface AdminCall {

    /**
     * 带超时等待一个 Kafka Future，并把所有失败统一包装为 {@link AdminCallException}。
     *
     * @param future     待等待的 Future
     * @param timeoutMs  超时（毫秒）
     * @param operation  操作名，用于异常与日志定位
     * @param clusterName 集群名，用于异常与日志定位
     * @return Future 的结果
     * @throws AdminCallException 超时 / 中断 / 执行失败 / 其它异常（均保留原 cause）
     */
    <T> T await(KafkaFuture<T> future, long timeoutMs, String operation, String clusterName);
}
