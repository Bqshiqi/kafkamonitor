package cn.com.cintel.kafkamonitor.common;

import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

import java.nio.charset.StandardCharsets;

/**
 * 下载响应头收口助手（ADR-0078）：3 处附件响应头逐字保真，仅搬不改。
 *
 * <p>仅依赖 spring-web 的 HTTP 类型（无 DB / Service 依赖）；Content-Type、
 * Content-Disposition 与文件名编码与各端点原实现一致，包括 ExportController
 * 的 {@code form-data} disposition 与 InspectionController 的 UTF-8 文件名编码。
 */
public final class DownloadResponse {

    private DownloadResponse() {
    }

    /** 审计日志 CSV 下载（原 AuditLogController:83-86）。 */
    public static <T> ResponseEntity<T> auditLogCsv(T body) {
        return ResponseEntity.ok()
                .header("Content-Type", "text/csv; charset=UTF-8")
                .header("Content-Disposition", "attachment; filename=audit-logs.csv")
                .body(body);
    }

    /** 数据导出 CSV / JSON 下载（原 ExportController:113-119）。 */
    public static <T> ResponseEntity<T> export(String filename, boolean json, T body) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.parseMediaType("text/csv;charset=UTF-8"));
        if (json) {
            headers.setContentType(MediaType.APPLICATION_JSON);
        }
        headers.setContentDispositionFormData("attachment", filename);
        return new ResponseEntity<>(body, headers, HttpStatus.OK);
    }

    /** 巡检报告 PDF 下载（原 InspectionController:151-155）。 */
    public static <T> ResponseEntity<T> inspectionPdf(String filename, T body) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_PDF);
        headers.setContentDisposition(ContentDisposition.attachment()
                .filename(filename, StandardCharsets.UTF_8).build());
        return new ResponseEntity<>(body, headers, HttpStatus.OK);
    }
}
