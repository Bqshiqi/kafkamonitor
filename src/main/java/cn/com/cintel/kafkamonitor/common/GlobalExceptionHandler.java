package cn.com.cintel.kafkamonitor.common;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.server.ResponseStatusException;

/**
 * Controller 异常到 HTTP 状态 + ApiResult 的统一映射。
 *
 * <p>只处理 controller 抛出的异常：LoginInterceptor / PermissionInterceptor 直接写
 * response（401/403），不抛异常，因此本 Advice 不会覆盖拦截器预写的响应。</p>
 */
@RestControllerAdvice
public class GlobalExceptionHandler {

    /** 业务入参非法：400 + success:false */
    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<ApiResult> handleIllegalArgument(IllegalArgumentException e) {
        return ResponseEntity.badRequest().body(ApiResult.fail(e.getMessage()));
    }

    /** 保留原有 ResponseStatusException 的状态码（如 404） */
    @ExceptionHandler(ResponseStatusException.class)
    public ResponseEntity<ApiResult> handleResponseStatus(ResponseStatusException e) {
        return ResponseEntity.status(e.getStatusCode()).body(ApiResult.fail(e.getReason()));
    }

    /** 未知异常：500 + success:false，消息取最底层 cause，避免 NPE */
    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiResult> handleException(Exception e) {
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(ApiResult.fail(rootMessage(e)));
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
