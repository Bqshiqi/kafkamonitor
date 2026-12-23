package cn.com.cintel.kafkamonitor.service.inspection;

import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot;
import cn.com.cintel.kafkamonitor.dto.InspectionItemConfigView;

import java.util.List;
import java.util.Map;

/**
 * 巡检项推导的 typed 输入（ADR 0039 / 0041）：由 {@code InspectionService} 采集并组装，
 * 交给纯 {@link InspectionCheckPlanner} 产出 29 项 {@code InspectionItemResult}。
 *
 * <p>纯 Java（仅标准库 + typed DTO），无 Spring / DB / JPA 实体 / 时钟依赖：
 * {@code brokerStatuses} 仅保留 BrokerNode 的 status 字符串，{@code latestMetrics} 以 metricType 为键
 * （值为 null 表示未采集到，与 0.0 区分），{@code activeAlerts} 为 -1 表示未获取到告警数据。
 */
public record InspectionObservation(
        String cluster,
        List<String> brokerStatuses,
        ClusterInspectionSnapshot snapshot,
        int activeAlerts,
        Map<String, Double> latestMetrics,
        InspectionMetricWindow metricWindow,
        Map<String, InspectionItemConfigView> configs) {
}
