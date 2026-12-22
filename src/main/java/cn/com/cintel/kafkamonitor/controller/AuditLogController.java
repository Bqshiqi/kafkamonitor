package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.common.ApiResult;
import cn.com.cintel.kafkamonitor.common.ApiResultAdapter;
import cn.com.cintel.kafkamonitor.entity.AuditLog;
import cn.com.cintel.kafkamonitor.repository.AuditLogRepository;
import cn.com.cintel.kafkamonitor.security.PermCodes;
import cn.com.cintel.kafkamonitor.security.RequirePermission;
import jakarta.persistence.criteria.Predicate;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;

/**
 * 审计日志查询与导出（需要 audit:view 权限）
 */
@RestController
@RequestMapping("/api/audit-logs")
@RequirePermission(PermCodes.AUDIT_VIEW)
public class AuditLogController {

    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private final AuditLogRepository auditLogRepository;

    public AuditLogController(AuditLogRepository auditLogRepository) {
        this.auditLogRepository = auditLogRepository;
    }

    @GetMapping
    public ResponseEntity<ApiResult> search(@RequestParam(required = false) String username,
                                                      @RequestParam(required = false) String action,
                                                      @RequestParam(required = false) String cluster,
                                                      @RequestParam(required = false) String result,
                                                      @RequestParam(required = false) String from,
                                                      @RequestParam(required = false) String to,
                                                      @RequestParam(defaultValue = "0") int page,
                                                      @RequestParam(defaultValue = "30") int size) {
        int p = Math.max(0, page);
        int s = Math.min(Math.max(1, size), 200);
        Page<AuditLog> pageData = auditLogRepository.findAll(
                buildSpec(username, action, cluster, result, from, to),
                PageRequest.of(p, s, Sort.by(Sort.Direction.DESC, "id")));

        return ResponseEntity.ok(ApiResultAdapter.ok(pageData.getContent())
                .withTotal(pageData.getTotalElements())
                .withPage(p)
                .withSize(s)
                .build());
    }

    /** 供筛选下拉使用的元数据 */
    @GetMapping("/meta")
    public ResponseEntity<ApiResult> meta() {
        return ResponseEntity.ok(ApiResultAdapter.ok()
                .withActions(auditLogRepository.findDistinctActions())
                .withClusters(auditLogRepository.findDistinctClusters())
                .build());
    }

    @GetMapping("/export")
    public ResponseEntity<String> export(@RequestParam(required = false) String username,
                                         @RequestParam(required = false) String action,
                                         @RequestParam(required = false) String cluster,
                                         @RequestParam(required = false) String result,
                                         @RequestParam(required = false) String from,
                                         @RequestParam(required = false) String to,
                                         @RequestParam(defaultValue = "5000") int limit) {
        int max = Math.min(Math.max(1, limit), 20000);
        List<AuditLog> list = auditLogRepository.findAll(
                buildSpec(username, action, cluster, result, from, to),
                PageRequest.of(0, max, Sort.by(Sort.Direction.DESC, "id"))).getContent();

        StringBuilder sb = new StringBuilder();
        sb.append('\ufeff'); // UTF-8 BOM，便于 Excel 正确识别中文
        sb.append("时间,用户,动作,资源类型,资源标识,集群,结果,详情,IP,User-Agent\n");
        for (AuditLog a : list) {
            sb.append(csv(a.getCreatedAt() != null ? a.getCreatedAt().format(TS) : ""))
              .append(',').append(csv(a.getUsername()))
              .append(',').append(csv(a.getAction()))
              .append(',').append(csv(a.getResourceType()))
              .append(',').append(csv(a.getResourceKey()))
              .append(',').append(csv(a.getClusterName()))
              .append(',').append(csv(a.getResult()))
              .append(',').append(csv(a.getDetail()))
              .append(',').append(csv(a.getClientIp()))
              .append(',').append(csv(a.getUserAgent()))
              .append('\n');
        }

        return ResponseEntity.ok()
                .header("Content-Type", "text/csv; charset=UTF-8")
                .header("Content-Disposition", "attachment; filename=audit-logs.csv")
                .body(sb.toString());
    }

    private Specification<AuditLog> buildSpec(String username, String action, String cluster, String result,
                                              String from, String to) {
        return (root, query, cb) -> {
            List<Predicate> predicates = new ArrayList<>();
            if (notBlank(username)) predicates.add(cb.equal(root.get("username"), username));
            if (notBlank(action)) predicates.add(cb.equal(root.get("action"), action));
            if (notBlank(cluster)) predicates.add(cb.equal(root.get("clusterName"), cluster));
            if (notBlank(result)) predicates.add(cb.equal(root.get("result"), result));
            LocalDateTime fromTime = parseStart(from);
            if (fromTime != null) predicates.add(cb.greaterThanOrEqualTo(root.get("createdAt"), fromTime));
            LocalDateTime toTime = parseEnd(to);
            if (toTime != null) predicates.add(cb.lessThanOrEqualTo(root.get("createdAt"), toTime));
            return predicates.isEmpty() ? cb.conjunction() : cb.and(predicates.toArray(new Predicate[0]));
        };
    }

    /** 支持 yyyy-MM-dd 或 yyyy-MM-ddTHH:mm:ss */
    private LocalDateTime parseStart(String s) {
        if (!notBlank(s)) return null;
        try {
            if (s.length() <= 10) return LocalDate.parse(s).atStartOfDay();
            return LocalDateTime.parse(s.replace(' ', 'T'));
        } catch (Exception e) {
            return null;
        }
    }

    private LocalDateTime parseEnd(String s) {
        if (!notBlank(s)) return null;
        try {
            if (s.length() <= 10) return LocalDate.parse(s).atTime(23, 59, 59);
            return LocalDateTime.parse(s.replace(' ', 'T'));
        } catch (Exception e) {
            return null;
        }
    }

    private boolean notBlank(String s) {
        return s != null && !s.isBlank();
    }

    private String csv(String s) {
        if (s == null) return "";
        String v = s.replace("\r", " ").replace("\n", " ");
        if (v.contains(",") || v.contains("\"")) {
            v = "\"" + v.replace("\"", "\"\"") + "\"";
        }
        return v;
    }
}
