package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.entity.AlertEvent;
import cn.com.cintel.kafkamonitor.entity.AlertNotificationConfig;
import cn.com.cintel.kafkamonitor.entity.AlertRule;
import cn.com.cintel.kafkamonitor.repository.AlertEventRepository;
import cn.com.cintel.kafkamonitor.repository.AlertNotificationConfigRepository;
import cn.com.cintel.kafkamonitor.repository.AlertRuleRepository;
import cn.com.cintel.kafkamonitor.security.Audit;
import cn.com.cintel.kafkamonitor.security.PermCodes;
import cn.com.cintel.kafkamonitor.security.RequirePermission;
import cn.com.cintel.kafkamonitor.service.NotificationService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.*;

@RestController
@RequestMapping("/api/alerts")
@CrossOrigin(origins = "*")
public class AlertController {

    private final AlertRuleRepository ruleRepository;
    private final AlertNotificationConfigRepository configRepository;
    private final AlertEventRepository eventRepository;
    private final NotificationService notificationService;

    public AlertController(AlertRuleRepository ruleRepository,
                           AlertNotificationConfigRepository configRepository,
                           AlertEventRepository eventRepository,
                           NotificationService notificationService) {
        this.ruleRepository = ruleRepository;
        this.configRepository = configRepository;
        this.eventRepository = eventRepository;
        this.notificationService = notificationService;
    }

    // ==================== 规则 ====================

    @GetMapping("/rules")
    public ResponseEntity<Map<String, Object>> listRules(@RequestParam(required = false) String cluster) {
        // 与告警事件一致：传入 cluster 时只返回该集群专属规则 + 适用于全部集群（ALL）的规则
        List<AlertRule> rules = (cluster != null && !cluster.isBlank())
                ? ruleRepository.findByClusterScopeIn(List.of(cluster, "ALL"))
                : ruleRepository.findAll();
        return ok("rules", rules);
    }

    @RequirePermission(PermCodes.ALERT_MANAGE)
    @Audit(action = "ALERT_RULE_CREATE", resourceType = "ALERT")
    @PostMapping("/rules")
    public ResponseEntity<Map<String, Object>> createRule(@RequestBody AlertRule rule) {
        try {
            AlertRule saved = ruleRepository.save(rule);
            return ok("rule", saved, "规则创建成功");
        } catch (Exception e) {
            return bad("创建失败: " + e.getMessage());
        }
    }

    @RequirePermission(PermCodes.ALERT_MANAGE)
    @Audit(action = "ALERT_RULE_UPDATE", resourceType = "ALERT")
    @PutMapping("/rules/{id}")
    public ResponseEntity<Map<String, Object>> updateRule(@PathVariable Long id, @RequestBody AlertRule rule) {
        try {
            rule.setId(id);
            // 规则编辑表单不含静默字段，未提交时保留原有静默状态（避免编辑规则意外取消静默）
            ruleRepository.findById(id).ifPresent(existing -> {
                if (rule.getSilenceUntil() == null) rule.setSilenceUntil(existing.getSilenceUntil());
                if (rule.getSilenceReason() == null) rule.setSilenceReason(existing.getSilenceReason());
            });
            AlertRule saved = ruleRepository.save(rule);
            return ok("rule", saved, "规则更新成功");
        } catch (Exception e) {
            return bad("更新失败: " + e.getMessage());
        }
    }

    @RequirePermission(PermCodes.ALERT_MANAGE)
    @Audit(action = "ALERT_RULE_DELETE", resourceType = "ALERT")
    @DeleteMapping("/rules/{id}")
    public ResponseEntity<Map<String, Object>> deleteRule(@PathVariable Long id) {
        ruleRepository.deleteById(id);
        return ok("message", "规则已删除");
    }

    /**
     * 静默规则（维护窗口）：静默期内该规则不评估、不产生事件、不发通知。
     * <p>body：{ "minutes": 60, "reason": "发版" }，minutes 取值 1 ~ 10080（7 天）
     */
    @RequirePermission(PermCodes.ALERT_MANAGE)
    @Audit(action = "ALERT_RULE_SILENCE", resourceType = "ALERT")
    @PostMapping("/rules/{id}/silence")
    public ResponseEntity<Map<String, Object>> silenceRule(@PathVariable Long id,
                                                           @RequestBody(required = false) Map<String, Object> body) {
        Optional<AlertRule> opt = ruleRepository.findById(id);
        if (opt.isEmpty()) return bad("规则不存在");

        long minutes = 60;
        String reason = null;
        if (body != null) {
            Object minutesValue = body.get("minutes");
            if (minutesValue != null) {
                try {
                    minutes = Long.parseLong(String.valueOf(minutesValue).trim());
                } catch (NumberFormatException ignored) {
                    // 保持默认 60 分钟
                }
            }
            Object reasonValue = body.get("reason");
            if (reasonValue != null && !String.valueOf(reasonValue).isBlank()) {
                reason = String.valueOf(reasonValue).trim();
            }
        }
        if (minutes <= 0 || minutes > 7 * 24 * 60) {
            return bad("静默时长需在 1 分钟 ~ 7 天之间");
        }

        AlertRule rule = opt.get();
        rule.setSilenceUntil(LocalDateTime.now().plusMinutes(minutes));
        rule.setSilenceReason(reason);
        ruleRepository.save(rule);
        return ok("rule", rule, "已静默 " + minutes + " 分钟");
    }

    /** 取消静默 */
    @RequirePermission(PermCodes.ALERT_MANAGE)
    @Audit(action = "ALERT_RULE_UNSILENCE", resourceType = "ALERT")
    @DeleteMapping("/rules/{id}/silence")
    public ResponseEntity<Map<String, Object>> cancelSilence(@PathVariable Long id) {
        Optional<AlertRule> opt = ruleRepository.findById(id);
        if (opt.isEmpty()) return bad("规则不存在");
        AlertRule rule = opt.get();
        rule.setSilenceUntil(null);
        rule.setSilenceReason(null);
        ruleRepository.save(rule);
        return ok("rule", rule, "已取消静默");
    }

    // ==================== 通知渠道 ====================

    @GetMapping("/notifications")
    public ResponseEntity<Map<String, Object>> listNotifications() {
        return ok("channels", configRepository.findAll());
    }

    @RequirePermission(PermCodes.ALERT_MANAGE)
    @Audit(action = "ALERT_CHANNEL_CREATE", resourceType = "ALERT")
    @PostMapping("/notifications")
    public ResponseEntity<Map<String, Object>> createNotification(@RequestBody AlertNotificationConfig cfg) {
        try {
            AlertNotificationConfig saved = configRepository.save(cfg);
            return ok("channel", saved, "渠道创建成功");
        } catch (Exception e) {
            return bad("创建失败: " + e.getMessage());
        }
    }

    @RequirePermission(PermCodes.ALERT_MANAGE)
    @Audit(action = "ALERT_CHANNEL_UPDATE", resourceType = "ALERT")
    @PutMapping("/notifications/{id}")
    public ResponseEntity<Map<String, Object>> updateNotification(@PathVariable Long id, @RequestBody AlertNotificationConfig cfg) {
        try {
            cfg.setId(id);
            AlertNotificationConfig saved = configRepository.save(cfg);
            return ok("channel", saved, "渠道更新成功");
        } catch (Exception e) {
            return bad("更新失败: " + e.getMessage());
        }
    }

    @RequirePermission(PermCodes.ALERT_MANAGE)
    @Audit(action = "ALERT_CHANNEL_DELETE", resourceType = "ALERT")
    @DeleteMapping("/notifications/{id}")
    public ResponseEntity<Map<String, Object>> deleteNotification(@PathVariable Long id) {
        configRepository.deleteById(id);
        return ok("message", "渠道已删除");
    }

    @RequirePermission(PermCodes.ALERT_MANAGE)
    @PostMapping("/test/{configId}")
    public ResponseEntity<Map<String, Object>> testNotification(@PathVariable Long configId) {
        Optional<AlertNotificationConfig> cfg = configRepository.findById(configId);
        if (cfg.isEmpty()) {
            return bad("渠道不存在");
        }
        try {
            notificationService.sendTest(cfg.get());
            return ok("message", "测试通知已发送，请检查接收端");
        } catch (Exception e) {
            return bad("发送失败: " + e.getMessage());
        }
    }

    // ==================== 事件 ====================

    @GetMapping("/events")
    public ResponseEntity<Map<String, Object>> listEvents(@RequestParam(required = false) String status,
                                                         @RequestParam(required = false) String cluster) {
        try {
            List<AlertEvent> events;
            if (cluster != null && !cluster.isBlank()) {
                // 已选定集群：只返回该集群的事件（可选按状态过滤）
                events = eventRepository.findByClusterNameAndStatusOrderByLastFiredAtDesc(
                        cluster, (status != null && !status.isBlank()) ? status : "FIRING");
            } else if (status != null && !status.isBlank()) {
                events = eventRepository.findByStatusOrderByLastFiredAtDesc(status);
            } else {
                events = eventRepository.findAll();
                events.sort((a, b) -> {
                    LocalDateTime ta = a.getLastFiredAt() != null ? a.getLastFiredAt() : a.getCreateTime();
                    LocalDateTime tb = b.getLastFiredAt() != null ? b.getLastFiredAt() : b.getCreateTime();
                    if (ta == null && tb == null) return 0;
                    if (ta == null) return 1;
                    if (tb == null) return -1;
                    return tb.compareTo(ta);
                });
            }
            if (events.size() > 200) events = events.subList(0, 200);
            return ok("events", events);
        } catch (Exception e) {
            return bad("查询失败: " + e.getMessage());
        }
    }

    @RequirePermission(PermCodes.ALERT_HANDLE)
    @Audit(action = "ALERT_RESOLVE", resourceType = "ALERT")
    @PostMapping("/events/{id}/resolve")
    public ResponseEntity<Map<String, Object>> resolveEvent(@PathVariable Long id) {
        Optional<AlertEvent> opt = eventRepository.findById(id);
        if (opt.isEmpty()) return bad("事件不存在");
        AlertEvent event = opt.get();
        event.setStatus("RESOLVED");
        event.setResolvedAt(java.time.LocalDateTime.now());
        eventRepository.save(event);
        return ok("message", "事件已恢复");
    }

    @RequirePermission(PermCodes.ALERT_MANAGE)
    @Audit(action = "ALERT_EVENT_CLEANUP", resourceType = "ALERT")
    @DeleteMapping("/events")
    public ResponseEntity<Map<String, Object>> cleanupEvents() {
        eventRepository.deleteResolvedBefore(java.time.LocalDateTime.now().minusDays(7));
        return ok("message", "已清理 7 天前已恢复的事件");
    }

    // ==================== 系统内通知（已读） ====================

    /** 单条标记已读 */
    @RequirePermission(PermCodes.ALERT_HANDLE)
    @PostMapping("/events/{id}/read")
    public ResponseEntity<Map<String, Object>> readEvent(@PathVariable Long id) {
        Optional<AlertEvent> opt = eventRepository.findById(id);
        if (opt.isEmpty()) return bad("事件不存在");
        AlertEvent event = opt.get();
        event.setReadFlag(true);
        eventRepository.save(event);
        return ok("message", "已标记为已读");
    }

    /** 一键已读：不传 cluster 时标记全部未读事件，传 cluster 时仅标记该集群 */
    @RequirePermission(PermCodes.ALERT_HANDLE)
    @PostMapping("/events/read-all")
    public ResponseEntity<Map<String, Object>> readAllEvents(@RequestParam(required = false) String cluster) {
        int count;
        if (cluster != null && !cluster.isBlank()) {
            count = eventRepository.markAllReadByCluster(cluster, java.time.LocalDateTime.now());
        } else {
            count = eventRepository.markAllRead(java.time.LocalDateTime.now());
        }
        return ok("count", count, "已标记 " + count + " 条为已读");
    }

    /** 未读数量：不传 cluster 时统计全部 */
    @GetMapping("/events/unread-count")
    public ResponseEntity<Map<String, Object>> unreadCount(@RequestParam(required = false) String cluster) {
        long count = (cluster != null && !cluster.isBlank())
                ? eventRepository.countByReadFlagFalseAndClusterName(cluster)
                : eventRepository.countByReadFlagFalse();
        return ok("count", count);
    }

    // ==================== 辅助 ====================

    private ResponseEntity<Map<String, Object>> ok(String key, Object data) {
        Map<String, Object> r = new HashMap<>();
        r.put("success", true);
        r.put(key, data);
        return ResponseEntity.ok(r);
    }

    private ResponseEntity<Map<String, Object>> ok(String key, Object data, String message) {
        Map<String, Object> r = new HashMap<>();
        r.put("success", true);
        r.put(key, data);
        r.put("message", message);
        return ResponseEntity.ok(r);
    }

    private ResponseEntity<Map<String, Object>> bad(String error) {
        Map<String, Object> r = new HashMap<>();
        r.put("success", false);
        r.put("error", error);
        return ResponseEntity.badRequest().body(r);
    }
}
