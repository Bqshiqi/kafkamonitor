package cn.com.cintel.kafkamonitor.service.admin;

import org.apache.kafka.common.KafkaFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * {@link AdminCall} 的默认实现：机械地等待 Future 并统一包装异常。
 * 失败只在 debug 级别记录一次，告警/熔断留给调用点。
 */
@Component
public class DefaultAdminCall implements AdminCall {

    private static final Logger log = LoggerFactory.getLogger(DefaultAdminCall.class);

    @Override
    public <T> T await(KafkaFuture<T> future, long timeoutMs, String operation, String clusterName) {
        try {
            return future.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.debug("Admin 调用被中断: cluster={}, operation={}", clusterName, operation);
            throw new AdminCallException(clusterName, operation, operation + " 被中断", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            log.debug("Admin 调用失败: cluster={}, operation={}, cause={}", clusterName, operation, cause.toString());
            throw new AdminCallException(clusterName, operation, operation + " 失败: " + cause.getMessage(), cause);
        } catch (TimeoutException e) {
            log.debug("Admin 调用超时: cluster={}, operation={}", clusterName, operation);
            throw new AdminCallException(clusterName, operation, operation + " 超时", e);
        } catch (Exception e) {
            log.debug("Admin 调用异常: cluster={}, operation={}, error={}", clusterName, operation, e.getMessage());
            throw new AdminCallException(clusterName, operation, operation + " 异常: " + e.getMessage(), e);
        }
    }
}
