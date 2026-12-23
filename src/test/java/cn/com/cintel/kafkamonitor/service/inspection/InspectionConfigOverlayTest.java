package cn.com.cintel.kafkamonitor.service.inspection;

import cn.com.cintel.kafkamonitor.dto.InspectionItemConfigView;
import cn.com.cintel.kafkamonitor.dto.InspectionThreshold;
import cn.com.cintel.kafkamonitor.service.inspection.InspectionCatalog.DefaultItem;
import cn.com.cintel.kafkamonitor.service.inspection.InspectionConfigOverlay.Override;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.*;

/** InspectionConfigOverlay 纯单测：配置覆盖合并、默认回退与坏阈值降级。 */
class InspectionConfigOverlayTest {

    private static final DefaultItem DEF = InspectionCatalog.defaultOf(
            InspectionCatalog.Code.CLUSTER_DISK_USAGE);

    @Test
    void nullOverrideUsesAllDefaults() {
        InspectionItemConfigView v = InspectionConfigOverlay.view(DEF, null);
        assertEquals(DEF.code(), v.getItemCode());
        assertEquals(DEF.name(), v.getItemName());
        assertEquals(DEF.category(), v.getCategory());
        assertEquals(DEF.categoryName(), v.getCategoryName());
        assertEquals(DEF.unit(), v.getUnit());
        assertEquals(DEF.severity(), v.getSeverity());
        assertEquals(DEF.suggestion(), v.getSuggestion());
        assertEquals(DEF.threshold(), v.getThreshold());
        assertEquals(DEF.describe(DEF.unit()), v.getThresholdText());
        assertEquals(BigDecimal.ONE, v.getWeight());
        assertEquals(Boolean.TRUE, v.getEnabled());
        assertNull(v.getId());
        assertNull(v.getUpdatedBy());
        assertNull(v.getUpdatedAt());
    }

    @Test
    void overrideFieldsWinAndThresholdJsonIsDecoded() {
        LocalDateTime at = LocalDateTime.of(2026, 12, 23, 10, 0);
        Override o = new Override(7L, false, "严重", "自定义建议", BigDecimal.TEN,
                "{\"dir\":\"upper\",\"pass\":60.0,\"warn\":70.0,\"failEnabled\":false}",
                "admin", at);
        InspectionItemConfigView v = InspectionConfigOverlay.view(DEF, o);
        assertEquals(7L, v.getId());
        assertEquals(false, v.getEnabled());
        assertEquals("严重", v.getSeverity());
        assertEquals("自定义建议", v.getSuggestion());
        assertEquals(BigDecimal.TEN, v.getWeight());
        assertEquals("admin", v.getUpdatedBy());
        assertEquals(at, v.getUpdatedAt());
        assertEquals(60.0, v.getThreshold().getPass());
        assertEquals("≤60% 通过；≤70% 警告；否则仍为警告", v.getThresholdText());
    }

    @Test
    void blankAndNullOverrideFieldsFallBackToDefaults() {
        Override o = new Override(2L, null, "   ", null, null, "  ", null, null);
        InspectionItemConfigView v = InspectionConfigOverlay.view(DEF, o);
        assertEquals(Boolean.TRUE, v.getEnabled());
        assertEquals(DEF.severity(), v.getSeverity());
        assertEquals(DEF.suggestion(), v.getSuggestion());
        assertEquals(BigDecimal.ONE, v.getWeight());
        assertEquals(DEF.threshold(), v.getThreshold());
        assertEquals(DEF.describe(DEF.unit()), v.getThresholdText());
    }

    @Test
    void malformedThresholdDegradesToNone() {
        InspectionItemConfigView v = InspectionConfigOverlay.view(DEF,
                new Override(3L, true, null, null, null, "{bad", null, null));
        assertEquals(InspectionThreshold.DIR_NONE, v.getThreshold().getDir());
        assertEquals("状态由系统判定", v.getThresholdText());
        assertEquals(InspectionStatus.PASS, v.getThreshold().evaluate(999.0));
    }
}
