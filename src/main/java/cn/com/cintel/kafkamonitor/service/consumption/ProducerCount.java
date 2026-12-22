package cn.com.cintel.kafkamonitor.service.consumption;

/**
 * 活跃生产者 typed 行（对应 TelemetryModule.getTopicProducers 的 producers 元素 7 字段）。
 *
 * <p>采集侧按 {@link #producerId()} 去重得到活跃生产者数量；原散落在 Collector 中的
 * {@code Map.get("producerId")} 弱拆包统一收口到 {@link DefaultConsumptionStatSource}。
 */
public record ProducerCount(long producerId,
                            int partition,
                            int producerEpoch,
                            long lastSequence,
                            long lastTimestamp,
                            Integer coordinatorEpoch,
                            Long currentTxnStartOffset) {
}
