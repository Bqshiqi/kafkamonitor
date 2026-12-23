package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.common.ApiResult;
import cn.com.cintel.kafkamonitor.common.ApiResultAdapter;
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
import cn.com.cintel.kafkamonitor.service.alert.AlertEventLifecycle;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.time.Clock;
import java.time.LocalDateTime;
import java.util.*;

@RestController
@RequestMapping("/api/alerts")
@CrossOrigin(origins = "*")
public class AlertController {

    /** 告警事件列表默认返回条数：排序与截断下推到数据库，避免全表加载后内存排序 */
    private static final int EVENT_LIST_LIMIT = 200;

    private final AlertRuleRepository ruleRepository;
    private final AlertNotificationConfigRepository configRepository;
    private final AlertEventRepository eventRepository;
    private final NotificationService notificationService;
    private final Clock clock;

    @Autowired
    public AlertController(AlertRuleRepository ruleRepository,
                           AlertNotificationConfigRepository configRepository,
                           AlertEventRepository eventRepository,
                           NotificationService notificationService) {
        this(ruleRepository, configRepository, eventRepository, notificationService, Clock.systemDefaultZone());
    }

    /** 测试入口：注入固定 Clock，使静默与保留时钟可断言。 */
    public AlertController(AlertRuleRepository ruleRepository,
                           AlertNotificationConfigRepository configRepository,
                           AlertEventRepository eventRepository,
                           NotificationService notificationService,
                           Clock clock) {
        this.ruleRepository = ruleRepository;
        this.configRepository = configRepository;
        this.eventRepository = eventRepository;
        this.notificationService = notificationService;
        this.clock = clock;
    }

    // ==================== 规则 ====================

    @GetMapping("/rules")
    public ResponseEntity<ApiResult> listRules(@RequestParam(required = false) String cluster) throws Exception {
        // 与告警事件一致：传入 cluster 时只返回该集群专属规则 + 适用于全部集群（ALL）的规则
        List<AlertRule> rules = (cluster != null && !cluster.isBlank())
                ? ruleRepository.findByClusterScopeIn(List.of(cluster, "ALL"))
                : ruleRepository.findAll();
        return ResponseEntity.ok(ApiResultAdapter.ok().withRules(rules).build());
    }

    @RequirePermission(PermCodes.ALERT_MANAGE)
    @Audit(action = "ALERT_RULE_CREATE", resourceType = "ALERT")
    @PostMapping("/rules")
    public ResponseEntity<ApiResult> createRule(@RequestBody AlertRule rule) throws Exception {
        AlertRule saved = ruleRepository.save(rule);
        return ResponseEntity.ok(ApiResultAdapter.ok(null, "规则创建成功").withRule(saved).build());
    }

    @RequirePermission(PermCodes.ALERT_MANAGE)
    @Audit(action = "ALERT_RULE_UPDATE", resourceType = "ALERT")
    @PutMapping("/rules/{id}")
    public ResponseEntity<ApiResult> updateRule(@PathVariable Long id, @RequestBody AlertRule rule) throws Exception {
        rule.setId(id);
        // 规则编辑表单不含静默字段，未提交时保留原有静默状态（避免编辑规则意外取消静默）
        ruleRepository.findById(id).ifPresent(existing -> {
            if (rule.getSilenceUntil() == null) rule.setSilenceUntil(existing.getSilenceUntil());
            if (rule.getSilenceReason() == null) rule.setSilenceReason(existing.getSilenceReason());
        });
        AlertRule saved = ruleRepository.save(rule);
        return ResponseEntity.ok(ApiResultAdapter.ok(null, "规则更新成功").withRule(saved).build());
    }

    @RequirePermission(PermCodes.ALERT_MANAGE)
    @Audit(action = "ALERT_RULE_DELETE", resourceType = "ALERT")
    @DeleteMapping("/rules/{id}")
    public ResponseEntity<ApiResult> deleteRule(@PathVariable Long id) throws Exception {
        ruleRepository.deleteById(id);
        return ResponseEntity.ok(ApiResultAdapter.ok().withMessage("规则已删除").build());
    }

    /**
     * 静默规则（维护窗口）：静默期内该规则不评估、不产生事件、不发通知。
     * <p>body：{ "minutes": 60, "reason": "发版" }，minutes 取值 1 ~ 10080（7 天）
     */
    @RequirePermission(PermCodes.ALERT_MANAGE)
    @Audit(action = "ALERT_RULE_SILENCE", resourceType = "ALERT")
    @PostMapping("/rules/{id}/silence")
    public ResponseEntity<ApiResult> silenceRule(@PathVariable Long id,
                                                 @RequestBody(required = false) Map<String, Object> body) throws Exception {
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
        if (!AlertEventLifecycle.isValidSilenceMinutes(minutes)) {
            return bad("静默时长需在 1 分钟 ~ 7 天之间");
        }

        AlertRule rule = opt.get();
        rule.setSilenceUntil(AlertEventLifecycle.silenceUntil(LocalDateTime.now(clock), minutes));
        rule.setSilenceReason(reason);
        ruleRepository.save(rule);
        return ResponseEntity.ok(ApiResultAdapter.ok(null, "已静默 " + minutes + " 分钟").withRule(rule).build());
    }

    /** 取消静默 */
    @RequirePermission(PermCodes.ALERT_MANAGE)
    @Audit(action = "ALERT_RULE_UNSILENCE", resourceType = "ALERT")
    @DeleteMapping("/rules/{id}/silence")
    public ResponseEntity<ApiResult> cancelSilence(@PathVariable Long id) throws Exception {
        Optional<AlertRule> opt = ruleRepository.findById(id);
        if (opt.isEmpty()) return bad("规则不存在");
        AlertRule rule = opt.get();
        rule.setSilenceUntil(null);
        rule.setSilenceReason(null);
        ruleRepository.save(rule);
        return ResponseEntity.ok(ApiResultAdapter.ok(null, "已取消静默").withRule(rule).build());
    }

    // ==================== 通知渠道 ====================

    @GetMapping("/notifications")
    public ResponseEntity<ApiResult> listNotifications() throws Exception {
        return ResponseEntity.ok(ApiResultAdapter.ok().withChannels(configRepository.findAll()).build());
    }

    @RequirePermission(PermCodes.ALERT_MANAGE)
    @Audit(action = "ALERT_CHANNEL_CREATE", resourceType = "ALERT")
    @PostMapping("/notifications")
    public ResponseEntity<ApiResult> createNotification(@RequestBody AlertNotificationConfig cfg) throws Exception {
        AlertNotificationConfig saved = configRepository.save(cfg);
        return ResponseEntity.ok(ApiResultAdapter.ok(null, "渠道创建成功").withChannel(saved).build());
    }

    @RequirePermission(PermCodes.ALERT_MANAGE)
    @Audit(action = "ALERT_CHANNEL_UPDATE", resourceType = "ALERT")
    @PutMapping("/notifications/{id}")
    public ResponseEntity<ApiResult> updateNotification(@PathVariable Long id, @RequestBody AlertNotificationConfig cfg) throws Exception {
        cfg.setId(id);
        AlertNotificationConfig saved = configRepository.save(cfg);
        return ResponseEntity.ok(ApiResultAdapter.ok(null, "渠道更新成功").withChannel(saved).build());
    }

    @RequirePermission(PermCodes.ALERT_MANAGE)
    @Audit(action = "ALERT_CHANNEL_DELETE", resourceType = "ALERT")
    @DeleteMapping("/notifications/{id}")
    public ResponseEntity<ApiResult> deleteNotification(@PathVariable Long id) throws Exception {
        configRepository.deleteById(id);
        return ResponseEntity.ok(ApiResultAdapter.ok().withMessage("渠道已删除").build());
    }

    @RequirePermission(PermCodes.ALERT_MANAGE)
    @PostMapping("/test/{configId}")
    public ResponseEntity<ApiResult> testNotification(@PathVariable Long configId) throws Exception {
        Optional<AlertNotificationConfig> cfg = configRepository.findById(configId);
        if (cfg.isEmpty()) {
            return bad("渠道不存在");
        }
        notificationService.sendTest(cfg.get());
        return ResponseEntity.ok(ApiResultAdapter.ok().withMessage("测试通知已发送，请检查接收端").build());
    }

    // ==================== 事件 ====================

    @GetMapping("/events")
    public ResponseEntity<ApiResult> listEvents(@RequestParam(required = false) String status,
                                                @RequestParam(required = false) String cluster) throws Exception {
        Pageable pageable = PageRequest.of(0, EVENT_LIST_LIMIT, Sort.by(Sort.Direction.DESC, "lastFiredAt"));
        List<AlertEvent> events;
        if (cluster != null && !cluster.isBlank()) {
            // 已选定集群：只返回该集群的事件（可选按状态过滤）
            events = eventRepository.findByClusterNameAndStatus(cluster,
                    (status != null && !status.isBlank()) ? status : AlertEventLifecycle.FIRING, pageable);
        } else if (status != null && !status.isBlank()) {
            events = eventRepository.findByStatus(status, pageable);
        } else {
            events = eventRepository.findAll(pageable).getContent();
        }
        return ResponseEntity.ok(ApiResultAdapter.ok().withEvents(events).build());
    }

    @RequirePermission(PermCodes.ALERT_HANDLE)
    @Audit(action = "ALERT_RESOLVE", resourceType = "ALERT")
    @PostMapping("/events/{id}/resolve")
    public ResponseEntity<ApiResult> resolveEvent(@PathVariable Long id) throws Exception {
        Optional<AlertEvent> opt = eventRepository.findById(id);
        if (opt.isEmpty()) return bad("事件不存在");
        AlertEvent event = opt.get();
        AlertEventLifecycle.resolve(event, LocalDateTime.now(clock));
        eventRepository.save(event);
        return ResponseEntity.ok(ApiResultAdapter.ok().withMessage("事件已恢复").build());
    }

    @RequirePermission(PermCodes.ALERT_MANAGE)
    @Audit(action = "ALERT_EVENT_CLEANUP", resourceType = "ALERT")
    @DeleteMapping("/events")
    public ResponseEntity<ApiResult> cleanupEvents() throws Exception {
        eventRepository.deleteResolvedBefore(AlertEventLifecycle.retentionCutoff(LocalDateTime.now(clock)));
        return ResponseEntity.ok(ApiResultAdapter.ok().withMessage("已清理 7 天前已恢复的事件").build());
    }

    // ==================== 系统内通知（已读） ====================

    /** 单条标记已读 */
    @RequirePermission(PermCodes.ALERT_HANDLE)
    @PostMapping("/events/{id}/read")
    public ResponseEntity<ApiResult> readEvent(@PathVariable Long id) throws Exception {
        Optional<AlertEvent> opt = eventRepository.findById(id);
        if (opt.isEmpty()) return bad("事件不存在");
        AlertEvent event = opt.get();
        event.setReadFlag(true);
        eventRepository.save(event);
        return ResponseEntity.ok(ApiResultAdapter.ok().withMessage("已标记为已读").build());
    }

    /** 一键已读：不传 cluster 时标记全部未读事件，传 cluster 时仅标记该集群 */
    @RequirePermission(PermCodes.ALERT_HANDLE)
    @PostMapping("/events/read-all")
    public ResponseEntity<ApiResult> readAllEvents(@RequestParam(required = false) String cluster) throws Exception {
        int count;
        if (cluster != null && !cluster.isBlank()) {
            count = eventRepository.markAllReadByCluster(cluster, LocalDateTime.now(clock));
        } else {
            count = eventRepository.markAllRead(LocalDateTime.now(clock));
        }
        return ResponseEntity.ok(ApiResultAdapter.ok(null, "已标记 " + count + " 条为已读").withCount(count).build());
    }

    /** 未读数量：不传 cluster 时统计全部 */
    @GetMapping("/events/unread-count")
    public ResponseEntity<ApiResult> unreadCount(@RequestParam(required = false) String cluster) throws Exception {
        long count = (cluster != null && !cluster.isBlank())
                ? eventRepository.countByReadFlagFalseAndClusterName(cluster)
                : eventRepository.countByReadFlagFalse();
        return ResponseEntity.ok(ApiResultAdapter.ok().withCount(count).build());
    }

    // ==================== 辅助 ====================

    private ResponseEntity<ApiResult> bad(String error) {
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST, error);
    }
}
