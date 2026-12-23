package cn.com.cintel.kafkamonitor.service.inspection;

import cn.com.cintel.kafkamonitor.dto.InspectionItemConfigView;
import cn.com.cintel.kafkamonitor.dto.InspectionThreshold;
import cn.com.cintel.kafkamonitor.service.inspection.InspectionCatalog.DefaultItem;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 默认巡检项 + DB 覆盖项 → 配置视图（ADR 0044）：纯 Java（仅标准库 + typed DTO），
 * 无 Spring / DB / JPA 实体依赖；DB 覆盖项的字段读取由 Service 投影为 {@link Override}。
 *
 * <p>保留原 {@code toView} 合并优先级与阈值描述生成：启用/严重级别/建议/权重/阈值按
 * 「非空覆盖值优先、否则回退内置默认」；阈值 JSON 为空时取默认阈值，解析失败回退「系统判定」。
 */
public final class InspectionConfigOverlay {

    private InspectionConfigOverlay() {}

    /** DB 覆盖项字段的 typed 投影（全字段可为 null，表示未覆盖）。 */
    public record Override(Long id, Boolean enabled, String severity, String suggestion,
                           BigDecimal weight, String thresholdConfig, String updatedBy,
                           LocalDateTime updatedAt) {
    }

    /** 合并内置默认项与 DB 覆盖项，产出配置视图。 */
    public static InspectionItemConfigView view(DefaultItem d, Override e) {
        boolean enabled = true;
        String severity = d.severity();
        String suggestion = d.suggestion();
        String json = null;
        Long id = null;
        BigDecimal weight = BigDecimal.ONE;
        String updatedBy = null;
        LocalDateTime updatedAt = null;

        if (e != null) {
            id = e.id();
            enabled = e.enabled() == null || e.enabled();
            if (e.severity() != null && !e.severity().isBlank()) severity = e.severity();
            if (e.suggestion() != null) suggestion = e.suggestion();
            if (e.weight() != null) weight = e.weight();
            json = e.thresholdConfig();
            updatedBy = e.updatedBy();
            updatedAt = e.updatedAt();
        }
        InspectionThreshold threshold = (json == null || json.isBlank())
                ? d.threshold() : InspectionThresholdCodec.parse(json);
        return InspectionItemConfigView.builder()
                .id(id)
                .itemCode(d.code())
                .itemName(d.name())
                .category(d.category())
                .categoryName(d.categoryName())
                .enabled(enabled)
                .severity(severity)
                .weight(weight)
                .threshold(threshold)
                .thresholdText(InspectionCatalog.describe(threshold, d.unit()))
                .unit(d.unit())
                .suggestion(suggestion)
                .updatedBy(updatedBy)
                .updatedAt(updatedAt)
                .build();
    }
}
