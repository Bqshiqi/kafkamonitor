package cn.com.cintel.kafkamonitor.service.consumption;

/**
 * 消费者组在某 Topic 分区上的位点样本（typed 取数出口）。
 *
 * <p>由 {@link ConsumptionStatSource} 把 {@code ConsumerGroupInfo.TopicOffsetInfo}
 * 展平得到；采集侧只需要 groupId / topic / partition / currentOffset，
 * 这里保留完整字段以原有语义透传。
 */
public record OffsetSample(String groupId,
                           String topic,
                           int partition,
                           long currentOffset,
                           long logEndOffset,
                           long lag) {
}
