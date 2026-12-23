package cn.com.cintel.kafkamonitor.service.alert;

import cn.com.cintel.kafkamonitor.entity.AlertEvent;
import cn.com.cintel.kafkamonitor.entity.AlertNotificationConfig;
import cn.com.cintel.kafkamonitor.service.NotificationService;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：缺省端口、非数字端口、非法 JSON、SSL 标志、WEBHOOK/EMAIL 分派，不发外部请求。 */
class NotificationChannelConfigCodecTest {

    @Test
    void webhookDecodeAndDispatch() {
        NotificationChannelConfigCodec.ChannelConfig cfg = NotificationChannelConfigCodec.decode(
                "WEBHOOK", "{\"url\":\"https://example.invalid/hook\",\"secret\":\"\"}");
        assertInstanceOf(NotificationChannelConfigCodec.WebhookConfig.class, cfg);
        assertEquals("https://example.invalid/hook",
                ((NotificationChannelConfigCodec.WebhookConfig) cfg).url());
        assertInstanceOf(NotificationChannelConfigCodec.WebhookConfig.class,
                NotificationChannelConfigCodec.decode("webhook", "{\"url\":\"https://example.invalid/hook\"}"));

        IllegalArgumentException missing = assertThrows(IllegalArgumentException.class,
                () -> NotificationChannelConfigCodec.decode("WEBHOOK", "{}"));
        assertEquals("Webhook 未配置 url", missing.getMessage());

        IllegalArgumentException invalidJson = assertThrows(IllegalArgumentException.class,
                () -> NotificationChannelConfigCodec.decode("WEBHOOK", "{bad json"));
        assertEquals("Webhook 未配置 url", invalidJson.getMessage());

        assertNull(NotificationChannelConfigCodec.decode("IN_APP", null));
        assertNull(NotificationChannelConfigCodec.decode("UNKNOWN", "{}"));
    }

    @Test
    void emailDefaultPortAndNonNumericPortFallback() {
        NotificationChannelConfigCodec.EmailConfig missingPort =
                NotificationChannelConfigCodec.decodeEmail("{\"smtpHost\":\"smtp.invalid\",\"to\":\"a@x.com\"}");
        assertEquals(465, missingPort.smtpPort());

        NotificationChannelConfigCodec.EmailConfig nonNumeric =
                NotificationChannelConfigCodec.decodeEmail(
                        "{\"smtpHost\":\"smtp.invalid\",\"to\":\"a@x.com\",\"smtpPort\":\"abc\"}");
        assertEquals(465, nonNumeric.smtpPort());

        NotificationChannelConfigCodec.EmailConfig numericPort =
                NotificationChannelConfigCodec.decodeEmail(
                        "{\"smtpHost\":\"smtp.invalid\",\"to\":\"a@x.com\",\"smtpPort\":587}");
        assertEquals(587, numericPort.smtpPort());

        NotificationChannelConfigCodec.EmailConfig stringPort =
                NotificationChannelConfigCodec.decodeEmail(
                        "{\"smtpHost\":\"smtp.invalid\",\"to\":\"a@x.com\",\"smtpPort\":\"2525\"}");
        assertEquals(2525, stringPort.smtpPort());
    }

    @Test
    void invalidJsonAndSslFlagFallback() {
        IllegalArgumentException invalidJson = assertThrows(IllegalArgumentException.class,
                () -> NotificationChannelConfigCodec.decode("EMAIL", "{not json"));
        assertEquals("邮件渠道未配置 smtpHost 或 to", invalidJson.getMessage());

        NotificationChannelConfigCodec.EmailConfig sslTrue = NotificationChannelConfigCodec.decodeEmail(
                "{\"smtpHost\":\"smtp.invalid\",\"to\":\"a@x.com\",\"useSsl\":true}");
        assertTrue(sslTrue.useSsl());
        assertTrue(NotificationChannelConfigCodec.decodeEmail(
                "{\"smtpHost\":\"smtp.invalid\",\"to\":\"a@x.com\",\"useSsl\":\"TRUE\"}").useSsl());

        assertFalse(NotificationChannelConfigCodec.decodeEmail(
                "{\"smtpHost\":\"smtp.invalid\",\"to\":\"a@x.com\",\"useSsl\":false}").useSsl());
        assertFalse(NotificationChannelConfigCodec.decodeEmail(
                "{\"smtpHost\":\"smtp.invalid\",\"to\":\"a@x.com\",\"useSsl\":\"yes\"}").useSsl());
        assertFalse(NotificationChannelConfigCodec.decodeEmail(
                "{\"smtpHost\":\"smtp.invalid\",\"to\":\"a@x.com\"}").useSsl());
        assertTrue(NotificationChannelConfigCodec.parseConfig(null).isEmpty());
    }

    @Test
    void notificationServiceDispatchesByTypedConfigWithoutExternalSend() {
        NotificationService service = new NotificationService();
        AlertEvent event = AlertEvent.builder().ruleName("r").severity("INFO")
                .message("m").clusterName("c").build();

        assertDoesNotThrow(() -> service.send(event, AlertNotificationConfig.builder()
                .channelType("IN_APP").name("inapp").enabled(true).build()));
        assertDoesNotThrow(() -> service.send(event, AlertNotificationConfig.builder()
                .channelType("WEBHOOK").name("disabled").enabled(false).build()));

        IllegalArgumentException webhookError = assertThrows(IllegalArgumentException.class,
                () -> service.send(event, AlertNotificationConfig.builder()
                        .channelType("WEBHOOK").name("hook").enabled(true).configJson("{}").build()));
        assertEquals("Webhook 未配置 url", webhookError.getMessage());

        IllegalArgumentException emailError = assertThrows(IllegalArgumentException.class,
                () -> service.send(event, AlertNotificationConfig.builder()
                        .channelType("EMAIL").name("mail").enabled(true).configJson("{}").build()));
        assertEquals("邮件渠道未配置 smtpHost 或 to", emailError.getMessage());
    }
}
