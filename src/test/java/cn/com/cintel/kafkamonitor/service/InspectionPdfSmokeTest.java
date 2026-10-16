package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.dto.InspectionDimensionResult;
import cn.com.cintel.kafkamonitor.dto.InspectionItemResult;
import cn.com.cintel.kafkamonitor.dto.InspectionReportResult;
import com.lowagie.text.pdf.PdfReader;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.FileOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.ArrayList;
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

    /**
     * 回归用例：真实规模的报告（4 个维度 × 每维度多个巡检项）必须渲染出多页 PDF，
     * 且「风险与建议」「巡检明细」不能为空，避免出现「PDF 只有 1 页 / 内容缺失」的问题。
     */
    @Test
    void renderRealisticReportProducesMultiPagePdf() throws Exception {
        InspectionPdfService svc = new InspectionPdfService();
        ReflectionTestUtils.setField(svc, "configuredFontPath", "");

        String[][] dimMeta = {
                {"CLUSTER", "集群与 Broker", "30"},
                {"TOPIC", "Topic 与副本", "20"},
                {"CONSUMER", "消费组与积压", "25"},
                {"PERF", "性能与稳定性", "25"}
        };

        List<InspectionDimensionResult> dims = new ArrayList<>();
        for (String[] meta : dimMeta) {
            List<InspectionItemResult> items = new ArrayList<>();
            for (int i = 0; i < 6; i++) {
                String status = (i % 4 == 0) ? "FAIL" : ((i % 3 == 0) ? "WARN" : "PASS");
                items.add(InspectionItemResult.builder()
                        .category(meta[0]).categoryName(meta[1])
                        .itemCode(meta[0] + "_ITEM_" + i)
                        .itemName("巡检项 " + i)
                        .status(status)
                        .metricValue("指标值 " + i)
                        .severity("WARN".equals(status) ? "中" : "高")
                        .message("巡检说明信息 " + i)
                        .suggestion("处理建议 " + i)
                        .build());
            }
            dims.add(InspectionDimensionResult.builder()
                    .code(meta[0]).name(meta[1]).weight(Integer.parseInt(meta[2]))
                    .score(88).grade("WARN")
                    .totalItems(items.size()).passedCount(4).warnCount(1).failedCount(1).collectFailedCount(0)
                    .items(items)
                    .build());
        }

        InspectionReportResult report = InspectionReportResult.builder()
                .id(2L).reportNo("INS-20261016161533").clusterName("KafkaToDoris")
                .score(92).grade("EXCELLENT").gradeName("优秀")
                .totalItems(24).passedCount(16).warnCount(4).failedCount(4).collectFailedCount(0)
                .triggerType("MANUAL").rangeType("REALTIME")
                .startTime(LocalDateTime.now()).endTime(LocalDateTime.now()).durationMs(232)
                .capped(false).dimensions(dims)
                .build();

        byte[] pdf = svc.render(report);
        assertNotNull(pdf);

        PdfReader reader = new PdfReader(pdf);
        int pages = reader.getNumberOfPages();
        reader.close();

        Path out = Path.of("target", "inspection-realistic.pdf");
        Files.createDirectories(out.getParent());
        try (FileOutputStream fos = new FileOutputStream(out.toFile())) {
            fos.write(pdf);
        }
        System.out.println("Realistic PDF written: " + out.toAbsolutePath()
                + " (" + pdf.length + " bytes, " + pages + " pages)");

        assertTrue(pages > 1,
                "24 个巡检项的报告应产生多页 PDF，实际页数=" + pages + "（明细内容可能丢失）");
    }
}
