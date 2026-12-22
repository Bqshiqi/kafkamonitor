package cn.com.cintel.kafkamonitor.service.telemetry;

/**
 * 中性 typed 样本 seam：只暴露健康 / 性能两份 typed 样本，供 collector 与巡检读端口共用。
 *
 * <p>不含 Kafka Admin、facade 或落库依赖；由 {@code TelemetryModule} 实现，内部复用其
 * 现有 Admin 调用与缓存，因此不会引入额外 Admin 往返。原 untyped Map 方法保留给
 * KCM / controller 使用（含 clusterId 缓存副作用）。
 */
public interface TelemetrySamplePort {

    HealthSample readHealthSample(String cluster);

    PerformanceSample readPerformanceSample(String cluster);
}
