package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.dto.InspectionItemConfigView;
import cn.com.cintel.kafkamonitor.dto.InspectionReportResult;
import cn.com.cintel.kafkamonitor.dto.InspectionReportSummary;
import cn.com.cintel.kafkamonitor.dto.InspectionScheduleConfig;
import cn.com.cintel.kafkamonitor.security.PermCodes;
import cn.com.cintel.kafkamonitor.security.RequirePermission;
import cn.com.cintel.kafkamonitor.service.InspectionConfigService;
import cn.com.cintel.kafkamonitor.service.InspectionPdfService;
import cn.com.cintel.kafkamonitor.service.InspectionScheduleService;
import cn.com.cintel.kafkamonitor.service.InspectionService;
import jakarta.servlet.http.HttpSession;
import org.springframework.data.domain.Page;
import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 巡检报告接口：手动巡检 + 历史报告（按天汇总）+ PDF 导出。
 */
@RestController
@RequestMapping("/api/inspection")
@CrossOrigin(origins = "*")
public class InspectionController {

    private static final DateTimeFormatter FILE_TIME_FMT = DateTimeFormatter.ofPattern("yyyyMMddHHmmss");

    private final InspectionService inspectionService;
    private final InspectionPdfService pdfService;
    private final InspectionConfigService configService;
    private final InspectionScheduleService scheduleService;

    public InspectionController(InspectionService inspectionService,
                                InspectionPdfService pdfService,
                                InspectionConfigService configService,
                                InspectionScheduleService scheduleService) {
        this.inspectionService = inspectionService;
        this.pdfService = pdfService;
        this.configService = configService;
        this.scheduleService = scheduleService;
    }

    // ==================== 手动巡检 ====================

    /**
     * 立即巡检：对指定集群执行一次健康体检并落库归档。
     *
     * @param cluster 集群名称
     * @param range   数据范围（当前仅支持 REALTIME）
     */
    @PostMapping("/run")
    @RequirePermission(PermCodes.INSPECTION_RUN)
    public Map<String, Object> run(@RequestParam("cluster") String cluster,
                                   @RequestParam(value = "range", defaultValue = "REALTIME") String range,
                                   HttpSession session) {
        Map<String, Object> resp = new HashMap<>();
        if (cluster == null || cluster.isBlank()) {
            resp.put("success", false);
            resp.put("error", "缺少集群参数");
            return resp;
        }
        try {
            InspectionReportResult result = inspectionService.runInspection(
                    cluster, "MANUAL", range, currentUsername(session));
            resp.put("success", true);
            resp.put("data", result);
        } catch (Exception e) {
            resp.put("success", false);
            resp.put("error", e.getMessage());
        }
        return resp;
    }

    // ==================== 历史报告 ====================

    /** 历史报告分页列表（传 date 则按天筛选） */
    @GetMapping("/reports")
    @RequirePermission(PermCodes.INSPECTION_VIEW)
    public Map<String, Object> list(@RequestParam("cluster") String cluster,
                                    @RequestParam(value = "date", required = false) String date,
                                    @RequestParam(value = "page", defaultValue = "0") int page,
                                    @RequestParam(value = "size", defaultValue = "20") int size) {
        Map<String, Object> resp = new HashMap<>();
        try {
            Page<InspectionReportSummary> p = inspectionService.listReports(cluster, parseDate(date), page, size);
            Map<String, Object> data = new LinkedHashMap<>();
            data.put("content", p.getContent());
            data.put("total", p.getTotalElements());
            data.put("page", p.getNumber());
            data.put("size", p.getSize());
            data.put("totalPages", p.getTotalPages());
            resp.put("success", true);
            resp.put("data", data);
        } catch (Exception e) {
            resp.put("success", false);
            resp.put("error", e.getMessage());
        }
        return resp;
    }

    /** 当天报告汇总（当天全部报告列表，不做多次对比） */
    @GetMapping("/reports/daily-summary")
    @RequirePermission(PermCodes.INSPECTION_VIEW)
    public Map<String, Object> dailySummary(@RequestParam("cluster") String cluster,
                                            @RequestParam(value = "date", required = false) String date) {
        Map<String, Object> resp = new HashMap<>();
        try {
            LocalDate d = parseDate(date);
            if (d == null) d = LocalDate.now();
            List<InspectionReportSummary> reports = inspectionService.listReportsOfDay(cluster, d);
            Map<String, Object> data = new LinkedHashMap<>();
            data.put("date", d.toString());
            data.put("count", reports.size());
            data.put("reports", reports);
            resp.put("success", true);
            resp.put("data", data);
        } catch (Exception e) {
            resp.put("success", false);
            resp.put("error", e.getMessage());
        }
        return resp;
    }

    /** 报告详情 */
    @GetMapping("/reports/{id}")
    @RequirePermission(PermCodes.INSPECTION_VIEW)
    public Map<String, Object> detail(@PathVariable("id") Long id) {
        Map<String, Object> resp = new HashMap<>();
        InspectionReportResult result = inspectionService.getReportDetail(id);
        if (result == null) {
            resp.put("success", false);
            resp.put("error", "报告不存在或已被清理");
            return resp;
        }
        resp.put("success", true);
        resp.put("data", result);
        return resp;
    }

    /** 导出 PDF（直接下载） */
    @GetMapping("/reports/{id}/export")
    @RequirePermission(PermCodes.INSPECTION_EXPORT)
    public ResponseEntity<byte[]> export(@PathVariable("id") Long id) {
        InspectionReportResult report = inspectionService.getReportDetail(id);
        if (report == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "报告不存在或已被清理");
        }
        byte[] pdf;
        try {
            pdf = pdfService.render(report);
        } catch (Exception e) {
            throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR, "PDF 生成失败: " + e.getMessage());
        }
        String time = report.getEndTime() != null ? report.getEndTime().format(FILE_TIME_FMT)
                : LocalDate.now().toString().replace("-", "");
        String filename = "巡检报告_" + report.getClusterName() + "_" + time + ".pdf";

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_PDF);
        headers.setContentDisposition(ContentDisposition.attachment()
                .filename(filename, StandardCharsets.UTF_8).build());
        return new ResponseEntity<>(pdf, headers, HttpStatus.OK);
    }

    /** 删除报告 */
    @DeleteMapping("/reports/{id}")
    @RequirePermission(PermCodes.INSPECTION_RUN)
    public Map<String, Object> delete(@PathVariable("id") Long id) {
        Map<String, Object> resp = new HashMap<>();
        try {
            boolean ok = inspectionService.deleteReport(id);
            resp.put("success", ok);
            if (!ok) resp.put("error", "报告不存在");
        } catch (Exception e) {
            resp.put("success", false);
            resp.put("error", e.getMessage());
        }
        return resp;
    }

    // ==================== 巡检项配置 ====================

    /** 查询全部巡检项配置（含默认值） */
    @GetMapping("/config")
    @RequirePermission(PermCodes.INSPECTION_VIEW)
    public Map<String, Object> getConfig() {
        Map<String, Object> resp = new HashMap<>();
        try {
            resp.put("success", true);
            resp.put("data", configService.listConfigs());
        } catch (Exception e) {
            resp.put("success", false);
            resp.put("error", e.getMessage());
        }
        return resp;
    }

    /** 批量更新巡检项配置（阈值 / 启用 / 严重级别 / 建议；权重固定不可改） */
    @PutMapping("/config")
    @RequirePermission(PermCodes.INSPECTION_CONFIG)
    public Map<String, Object> updateConfig(@RequestBody List<InspectionItemConfigView> updates,
                                            HttpSession session) {
        Map<String, Object> resp = new HashMap<>();
        try {
            int count = configService.updateConfigs(updates, currentUsername(session));
            resp.put("success", true);
            resp.put("data", count);
        } catch (Exception e) {
            resp.put("success", false);
            resp.put("error", e.getMessage());
        }
        return resp;
    }

    // ==================== 定时巡检配置 ====================

    /** 查询定时巡检配置 */
    @GetMapping("/schedule")
    @RequirePermission(PermCodes.INSPECTION_VIEW)
    public Map<String, Object> getSchedule() {
        Map<String, Object> resp = new HashMap<>();
        try {
            resp.put("success", true);
            resp.put("data", currentSchedule());
        } catch (Exception e) {
            resp.put("success", false);
            resp.put("error", e.getMessage());
        }
        return resp;
    }

    /** 更新定时巡检配置（开关 + cron，cron 提交时校验格式） */
    @PutMapping("/schedule")
    @RequirePermission(PermCodes.INSPECTION_CONFIG)
    public Map<String, Object> updateSchedule(@RequestBody InspectionScheduleConfig body, HttpSession session) {
        Map<String, Object> resp = new HashMap<>();
        try {
            if (body.getCron() != null && !body.getCron().isBlank()
                    && !InspectionConfigService.isValidCron(body.getCron())) {
                resp.put("success", false);
                resp.put("error", "cron 表达式格式不正确（示例：0 0 8 * * ? 表示每天 08:00）");
                return resp;
            }
            configService.updateSchedule(body.getEnabled(), body.getCron(), currentUsername(session));
            resp.put("success", true);
            resp.put("data", currentSchedule());
        } catch (Exception e) {
            resp.put("success", false);
            resp.put("error", e.getMessage());
        }
        return resp;
    }

    private InspectionScheduleConfig currentSchedule() {
        String cron = configService.getScheduleCron();
        return InspectionScheduleConfig.builder()
                .enabled(configService.isScheduleEnabled())
                .cron(cron)
                .cronValid(InspectionConfigService.isValidCron(cron))
                .retentionDays(scheduleService.getRetentionDays())
                .build();
    }

    // ==================== 工具方法 ====================

    private static LocalDate parseDate(String s) {
        if (s == null || s.isBlank()) return null;
        try {
            return LocalDate.parse(s.trim());
        } catch (Exception e) {
            return null;
        }
    }

    @SuppressWarnings("unchecked")
    private static String currentUsername(HttpSession session) {
        if (session == null) return null;
        Object obj = session.getAttribute("user");
        if (obj instanceof Map<?, ?> map) {
            Object nickname = map.get("nickname");
            if (nickname != null) return String.valueOf(nickname);
            Object username = map.get("username");
            if (username != null) return String.valueOf(username);
        }
        return null;
    }
}
