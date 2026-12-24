package cn.com.cintel.kafkamonitor.common;

import org.junit.jupiter.api.Test;
import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：3 处下载响应头逐字等价（ADR-0078，不启动 Spring 上下文）。 */
class DownloadResponseTest {

    @Test
    void auditLogCsvHeadersMatchOriginal() {
        ResponseEntity<String> actual = DownloadResponse.auditLogCsv("csv-body");

        assertEquals(HttpStatus.OK, actual.getStatusCode());
        assertEquals("csv-body", actual.getBody());
        assertEquals("text/csv; charset=UTF-8", actual.getHeaders().getFirst("Content-Type"));
        assertEquals("attachment; filename=audit-logs.csv",
                actual.getHeaders().getFirst("Content-Disposition"));

        ResponseEntity<String> original = ResponseEntity.ok()
                .header("Content-Type", "text/csv; charset=UTF-8")
                .header("Content-Disposition", "attachment; filename=audit-logs.csv")
                .body("csv-body");
        assertEquals(original.getHeaders(), actual.getHeaders());
    }

    @Test
    void exportCsvAndJsonHeadersMatchOriginal() {
        String filename = "consumer-groups_demo_20261224113005.csv";
        ResponseEntity<byte[]> csv = DownloadResponse.export(filename, false, new byte[]{1});

        HttpHeaders expectedCsv = new HttpHeaders();
        expectedCsv.setContentType(MediaType.parseMediaType("text/csv;charset=UTF-8"));
        expectedCsv.setContentDispositionFormData("attachment", filename);
        assertEquals(HttpStatus.OK, csv.getStatusCode());
        assertEquals("text/csv;charset=UTF-8", csv.getHeaders().getFirst("Content-Type"));
        assertEquals("form-data; name=\"attachment\"; filename=\"" + filename + "\"",
                csv.getHeaders().getFirst("Content-Disposition"));
        assertEquals(expectedCsv, csv.getHeaders());

        String jsonFilename = "topics_demo_20261224113005.json";
        ResponseEntity<byte[]> json = DownloadResponse.export(jsonFilename, true, new byte[]{2});

        HttpHeaders expectedJson = new HttpHeaders();
        expectedJson.setContentType(MediaType.parseMediaType("text/csv;charset=UTF-8"));
        expectedJson.setContentType(MediaType.APPLICATION_JSON);
        expectedJson.setContentDispositionFormData("attachment", jsonFilename);
        assertEquals("application/json", json.getHeaders().getFirst("Content-Type"));
        assertEquals(expectedJson, json.getHeaders());
    }

    @Test
    void inspectionPdfHeadersPreserveUtf8FilenameEncoding() {
        String filename = "巡检报告_demo_20261224113005.pdf";
        ResponseEntity<byte[]> actual = DownloadResponse.inspectionPdf(filename, new byte[]{3});

        HttpHeaders expected = new HttpHeaders();
        expected.setContentType(MediaType.APPLICATION_PDF);
        expected.setContentDisposition(ContentDisposition.attachment()
                .filename(filename, StandardCharsets.UTF_8).build());
        assertEquals(HttpStatus.OK, actual.getStatusCode());
        assertEquals("application/pdf", actual.getHeaders().getFirst("Content-Type"));
        assertTrue(actual.getHeaders().getFirst("Content-Disposition").contains("filename*=UTF-8''"));
        assertEquals(expected, actual.getHeaders());
    }
}
