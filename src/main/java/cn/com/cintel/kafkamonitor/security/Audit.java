package cn.com.cintel.kafkamonitor.security;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 标注需要记录审计日志的写操作。方法执行完毕后（成功或失败）落库。
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface Audit {
    /** 动作编码，如 TOPIC_DELETE */
    String action();

    /** 资源类型，如 TOPIC / CONSUMER_GROUP / CLUSTER / USER / ROLE / ALERT */
    String resourceType() default "";
}
