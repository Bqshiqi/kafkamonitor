package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.dto.InspectionDimensionResult;
import cn.com.cintel.kafkamonitor.dto.InspectionItemResult;
import cn.com.cintel.kafkamonitor.dto.InspectionReportResult;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.FileOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InspectionPdfSmokeTest {

    @Test
    void renderProducesPdf() throws Exception {
        InspectionPdfService svc = new InspectionPdfService();
        ReflectionTestUtils.setField(svc, "configuredFontPath", "");

        InspectionItemResult item = InspectionItemResult.builder()
                .category("CLUSTER").categoryName("集群与 Broker")
                .itemCode("CLUSTER_BROKER_ONLINE").itemName("Broker 在线率")
                .status("WARN").metricValue("2/3（66.7%）")
                .threshold("在线率 = 100% 通过；≥80% 警告；<80% 失败")
                .severity("严重").message("存在 1 个离线 Broker")
                .suggestion("检查离线 Broker 的进程状态与网络连通性")
                .build();

        InspectionDimensionResult dim = InspectionDimensionResult.builder()
                .code("CLUSTER").name("集群与 Broker").weight(30).score(60).grade("WARN")
                .totalItems(1).passedCount(0).warnCount(1).failedCount(0).collectFailedCount(0)
                .items(List.of(item))
                .build();

        InspectionReportResult report = InspectionReportResult.builder()
                .id(1L).reportNo("INS-20260921120000").clusterName("default")
                .score(60).grade("WARN").gradeName("警告")
                .totalItems(1).passedCount(0).warnCount(1).failedCount(0).collectFailedCount(0)
                .triggerType("MANUAL").rangeType("REALTIME")
                .startTime(LocalDateTime.now()).endTime(LocalDateTime.now()).durationMs(1234)
                .capped(true).dimensions(List.of(dim))
                .build();

        byte[] pdf = svc.render(report);
        assertNotNull(pdf);
        assertTrue(pdf.length > 800, "pdf too small: " + pdf.length);
        assertEquals("%PDF", new String(pdf, 0, 4, StandardCharsets.US_ASCII));

        Path out = Path.of("target", "inspection-smoke.pdf");
        Files.createDirectories(out.getParent());
        try (FileOutputStream fos = new FileOutputStream(out.toFile())) {
            fos.write(pdf);
        }
        System.out.println("PDF written: " + out.toAbsolutePath() + " (" + pdf.length + " bytes)");
    }
}
