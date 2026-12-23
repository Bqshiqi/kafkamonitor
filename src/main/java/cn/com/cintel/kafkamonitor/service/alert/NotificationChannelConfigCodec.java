package cn.com.cintel.kafkamonitor.service.alert;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;

import java.lang.reflect.Type;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 通知渠道 configJson 的 typed codec（ADR 0051）：集中解析与字段校验，
 * 产出 sealed {@link WebhookConfig} / {@link EmailConfig}，由 {@code NotificationService.send}
 * 按 typed config 分派；外部发送仍留在 {@link NotificationPort} 实现之后。
 *
 * <p>纯 Java（仅依赖 Gson 保持既有 JSON 形状），无 Spring / DB / 外部发送依赖。
 * 保留缺省端口 465、坏 JSON 回退空配置、非法端口/SSL 标志回退语义；不写真实密码。
 */
public final class NotificationChannelConfigCodec {

    public static final int DEFAULT_SMTP_PORT = 465;

    private static final Gson GSON = new Gson();
    private static final Type MAP_TYPE = new TypeToken<Map<String, Object>>() {}.getType();

    private NotificationChannelConfigCodec() {
    }

    /** 渠道 typed config；IN_APP 与未知渠道不产生外部发送配置（null）。 */
    public sealed interface ChannelConfig permits WebhookConfig, EmailConfig {
    }

    /** Webhook 配置：url 必填且非空白。 */
    public record WebhookConfig(String url) implements ChannelConfig {
        public WebhookConfig {
            if (url == null || url.isBlank()) {
                throw new IllegalArgumentException("Webhook 未配置 url");
            }
        }
    }

    /** 邮件配置：smtpHost 与 to 必填；smtpPort 缺省/非法回退 465；useSsl 缺省/非法回退 false。 */
    public record EmailConfig(String smtpHost, int smtpPort, String username, String password,
                              String from, String to, boolean useSsl) implements ChannelConfig {
        public EmailConfig {
            if (smtpHost == null || to == null) {
                throw new IllegalArgumentException("邮件渠道未配置 smtpHost 或 to");
            }
        }
    }

    /** 按渠道类型解析 configJson；未识别渠道返回 null，交由调用方处理站内通知。 */
    public static ChannelConfig decode(String channelType, String configJson) {
        if ("WEBHOOK".equalsIgnoreCase(channelType)) {
            return decodeWebhook(configJson);
        }
        if ("EMAIL".equalsIgnoreCase(channelType)) {
            return decodeEmail(configJson);
        }
        return null;
    }

    public static WebhookConfig decodeWebhook(String configJson) {
        return new WebhookConfig(asString(parseConfig(configJson).get("url")));
    }

    public static EmailConfig decodeEmail(String configJson) {
        Map<String, Object> conf = parseConfig(configJson);
        String smtpHost = asString(conf.get("smtpHost"));
        String to = asString(conf.get("to"));
        if (smtpHost == null || to == null) {
            throw new IllegalArgumentException("邮件渠道未配置 smtpHost 或 to");
        }
        return new EmailConfig(smtpHost, smtpPort(conf.get("smtpPort")),
                asString(conf.get("username")), asString(conf.get("password")),
                asString(conf.get("from")), to, useSsl(conf.get("useSsl")));
    }

    /** 坏 JSON / null / 空白回退为空 Map，与既有 parseConfig 语义一致。 */
    public static Map<String, Object> parseConfig(String json) {
        if (json == null || json.isBlank()) {
            return new LinkedHashMap<>();
        }
        try {
            Map<String, Object> parsed = GSON.fromJson(json, MAP_TYPE);
            return parsed == null ? new LinkedHashMap<>() : parsed;
        } catch (Exception e) {
            return new LinkedHashMap<>();
        }
    }

    /** 只接受字符串字段，避免裸强转导致 ClassCastException。 */
    private static String asString(Object value) {
        return value instanceof String s ? s : null;
    }

    /** 缺省或非法端口回退 465；数字与整数字符串均按整数解析。 */
    private static int smtpPort(Object value) {
        if (value == null) {
            return DEFAULT_SMTP_PORT;
        }
        if (value instanceof Number n) {
            return n.intValue();
        }
        if (value instanceof String s) {
            try {
                return Integer.parseInt(s.trim());
            } catch (NumberFormatException e) {
                return DEFAULT_SMTP_PORT;
            }
        }
        return DEFAULT_SMTP_PORT;
    }

    /** 仅字符串 "true"（忽略大小写）或布尔 true 为 true，其余回退 false。 */
    private static boolean useSsl(Object value) {
        return value != null && "true".equalsIgnoreCase(String.valueOf(value));
    }
}
