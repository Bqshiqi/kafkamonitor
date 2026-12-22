package cn.com.cintel.kafkamonitor.service.alert;

import cn.com.cintel.kafkamonitor.entity.AlertEvent;
import cn.com.cintel.kafkamonitor.entity.AlertNotificationConfig;

/**
 * 通知发送的窄端口：告警引擎仅依赖此接口，单测可用假实现断言 dispatch 不触发真实通知。
 *
 * <p>渠道选择、异常吞掉与 WEBHOOK/EMAIL/IN_APP 的具体行为仍由 {@code NotificationService} 实现。
 */
public interface NotificationPort {

    void send(AlertEvent event, AlertNotificationConfig cfg);
}
