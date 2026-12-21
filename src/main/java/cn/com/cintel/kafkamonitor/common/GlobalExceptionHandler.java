package cn.com.cintel.kafkamonitor.common;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.server.ResponseStatusException;

/**
 * Controller 异常到 HTTP 状态 + ApiResult 的统一映射。
 *
 * <p>业务异常（IllegalArgumentException / RuntimeException / Exception）统一
 * HTTP 200 + {@code ApiResult.fail(rootMessage(e))}，沿用 ADR-0004「业务错误 200 +
 * success:false」的既有契约，前端零改动；仅 ResponseStatusException 保留其状态码
 * （400/404/500 等），用于表达需要显式状态的端点。</p>
 *
 * <p>只处理 controller 抛出的异常：LoginInterceptor / PermissionInterceptor 直接写
 * response（401/403），不抛异常，因此本 Advice 不会覆盖拦截器预写的响应。</p>
 */
@RestControllerAdvice
public class GlobalExceptionHandler {

    /** 业务入参非法：200 + success:false */
    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<ApiResult> handleIllegalArgument(IllegalArgumentException e) {
        return ResponseEntity.ok(ApiResult.fail(rootMessage(e)));
    }

    /** 保留 ResponseStatusException 的状态码（如 404/400/500） */
    @ExceptionHandler(ResponseStatusException.class)
    public ResponseEntity<ApiResult> handleResponseStatus(ResponseStatusException e) {
        return ResponseEntity.status(e.getStatusCode()).body(ApiResult.fail(e.getReason()));
    }

    /** 其余业务异常：200 + success:false，消息取最底层 cause，避免 NPE */
    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiResult> handleException(Exception e) {
        return ResponseEntity.ok(ApiResult.fail(rootMessage(e)));
    }

    private static String rootMessage(Throwable e) {
        Throwable cause = e;
        while (cause.getCause() != null && cause.getCause() != cause) {
            cause = cause.getCause();
        }
        String msg = cause.getMessage();
        return (msg == null || msg.isBlank()) ? cause.getClass().getSimpleName() : msg;
    }
}
