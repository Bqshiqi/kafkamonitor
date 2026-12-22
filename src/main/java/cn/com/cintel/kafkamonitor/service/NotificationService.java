package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.entity.AlertEvent;
import cn.com.cintel.kafkamonitor.entity.AlertNotificationConfig;
import cn.com.cintel.kafkamonitor.service.alert.NotificationPort;
import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import jakarta.mail.internet.MimeMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.mail.javamail.JavaMailSenderImpl;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;

/**
 * 告警通知发送服务：支持系统内通知（IN_APP）、Webhook（通用 HTTP POST，兼容钉钉/企业微信/Slack/自定义）与邮件。
 */
@Service
public class NotificationService implements NotificationPort {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    private final Gson gson = new Gson();
    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10)).build();

    /** 发送测试通知（不关联具体事件） */
    public void sendTest(AlertNotificationConfig cfg) {
        AlertEvent dummy = AlertEvent.builder()
                .ruleName("测试规则")
                .clusterName("test-cluster")
                .severity("INFO")
                .metricType("TEST")
                .metricValue(1.0)
                .threshold(0.0)
                .message("这是一条测试告警通知，用于验证通知渠道配置是否正确。")
                .status("FIRING")
                .build();
        send(dummy, cfg);
    }

    @Override
    public void send(AlertEvent event, AlertNotificationConfig cfg) {
        if (cfg == null || !Boolean.TRUE.equals(cfg.getEnabled())) return;
        String type = cfg.getChannelType();
        if ("WEBHOOK".equalsIgnoreCase(type)) {
            sendWebhook(event, cfg);
        } else if ("EMAIL".equalsIgnoreCase(type)) {
            sendEmail(event, cfg);
        } else if ("IN_APP".equalsIgnoreCase(type)) {
            sendInApp(event, cfg);
        }
    }

    /**
     * 系统内通知：不对外发送任何请求。
     * 告警事件本身已落库并在「告警中心」可见，此处仅记录日志，作为「只在系统内通知」的渠道。
     */
    private void sendInApp(AlertEvent event, AlertNotificationConfig cfg) {
        log.info("站内通知[{}] 生成: [{}] {} - {} (集群: {})",
                cfg.getName(), event.getSeverity(), event.getRuleName(), event.getMessage(), event.getClusterName());
    }

    private void sendWebhook(AlertEvent event, AlertNotificationConfig cfg) {
        Map<String, Object> conf = parseConfig(cfg.getConfigJson());
        String url = (String) conf.get("url");
        if (url == null || url.isBlank()) {
            throw new IllegalArgumentException("Webhook 未配置 url");
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("alertName", event.getRuleName());
        payload.put("cluster", event.getClusterName());
        payload.put("severity", event.getSeverity());
        payload.put("metric", event.getMetricType());
        payload.put("value", event.getMetricValue());
        payload.put("threshold", event.getThreshold());
        payload.put("message", event.getMessage());
        payload.put("status", event.getStatus());
        payload.put("time", event.getLastFiredAt() != null ? event.getLastFiredAt().toString() : "");
        String body = gson.toJson(payload);
        try {
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .timeout(Duration.ofSeconds(10))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .build();
            HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() >= 400) {
                throw new RuntimeException("Webhook 返回 HTTP " + resp.statusCode());
            }
            log.info("Webhook 通知已发送: {}", cfg.getName());
        } catch (Exception e) {
            throw new RuntimeException("Webhook 发送失败: " + e.getMessage(), e);
        }
    }

    private void sendEmail(AlertEvent event, AlertNotificationConfig cfg) {
        Map<String, Object> conf = parseConfig(cfg.getConfigJson());
        String smtpHost = (String) conf.get("smtpHost");
        Object portObj = conf.get("smtpPort");
        int smtpPort = portObj != null ? Integer.parseInt(String.valueOf(portObj)) : 465;
        String username = (String) conf.get("username");
        String password = (String) conf.get("password");
        String from = (String) conf.get("from");
        String to = (String) conf.get("to");
        Object sslObj = conf.get("useSsl");
        boolean useSsl = sslObj != null && Boolean.parseBoolean(String.valueOf(sslObj));
        if (smtpHost == null || to == null) {
            throw new IllegalArgumentException("邮件渠道未配置 smtpHost 或 to");
        }
        try {
            JavaMailSenderImpl mailSender = new JavaMailSenderImpl();
            mailSender.setHost(smtpHost);
            mailSender.setPort(smtpPort);
            if (username != null) mailSender.setUsername(username);
            if (password != null) mailSender.setPassword(password);
            Properties props = new Properties();
            props.put("mail.smtp.auth", username != null ? "true" : "false");
            props.put("mail.smtp.starttls.enable", !useSsl);
            props.put("mail.smtp.ssl.enable", useSsl);
            props.put("mail.smtp.timeout", "10000");
            mailSender.setJavaMailProperties(props);

            MimeMessage message = mailSender.createMimeMessage();
            MimeMessageHelper helper = new MimeMessageHelper(message, false, "UTF-8");
            helper.setFrom(from != null ? from : username);
            helper.setTo(to.split(","));
            helper.setSubject("[Kafka Monitor 告警] " + event.getRuleName() + " (" + event.getSeverity() + ")");
            helper.setText(event.getMessage() + "\n\n集群: " + event.getClusterName()
                    + "\n指标: " + event.getMetricType()
                    + "\n当前值: " + event.getMetricValue() + " / 阈值: " + event.getThreshold()
                    + "\n状态: " + event.getStatus(), false);
            mailSender.send(message);
            log.info("邮件通知已发送: {}", cfg.getName());
        } catch (Exception e) {
            throw new RuntimeException("邮件发送失败: " + e.getMessage(), e);
        }
    }

    private Map<String, Object> parseConfig(String json) {
        if (json == null || json.isBlank()) return new LinkedHashMap<>();
        try {
            return gson.fromJson(json, new TypeToken<Map<String, Object>>() {}.getType());
        } catch (Exception e) {
            return new LinkedHashMap<>();
        }
    }
}
