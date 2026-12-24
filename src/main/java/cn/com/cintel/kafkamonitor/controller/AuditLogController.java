package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.common.ApiResult;
import cn.com.cintel.kafkamonitor.common.ApiResultAdapter;
import cn.com.cintel.kafkamonitor.entity.AuditLog;
import cn.com.cintel.kafkamonitor.repository.AuditLogRepository;
import cn.com.cintel.kafkamonitor.security.AuditLogQuerySpec;
import cn.com.cintel.kafkamonitor.security.PermCodes;
import cn.com.cintel.kafkamonitor.security.RequirePermission;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.*;

/**
 * 审计日志查询与导出（需要 audit:view 权限）
 */
@RestController
@RequestMapping("/api/audit-logs")
@RequirePermission(PermCodes.AUDIT_VIEW)
public class AuditLogController {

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
        int p = AuditLogQuerySpec.clampPage(page);
        int s = AuditLogQuerySpec.clampLimit(size);
        Page<AuditLog> pageData = auditLogRepository.findAll(
                AuditLogQuerySpec.buildSpec(username, action, cluster, result, from, to),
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
        int max = AuditLogQuerySpec.clampExportLimit(limit);
        List<AuditLog> list = auditLogRepository.findAll(
                AuditLogQuerySpec.buildSpec(username, action, cluster, result, from, to),
                PageRequest.of(0, max, Sort.by(Sort.Direction.DESC, "id"))).getContent();

        StringBuilder sb = new StringBuilder();
        sb.append('\ufeff'); // UTF-8 BOM，便于 Excel 正确识别中文
        sb.append("时间,用户,动作,资源类型,资源标识,集群,结果,详情,IP,User-Agent\n");
        for (AuditLog a : list) {
            sb.append(AuditLogQuerySpec.csvRow(a)).append('\n');
        }

        return ResponseEntity.ok()
                .header("Content-Type", "text/csv; charset=UTF-8")
                .header("Content-Disposition", "attachment; filename=audit-logs.csv")
                .body(sb.toString());
    }

}
