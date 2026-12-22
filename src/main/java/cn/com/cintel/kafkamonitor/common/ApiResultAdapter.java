package cn.com.cintel.kafkamonitor.common;

import java.util.Set;

/**
 * {@link ApiResult} 遗留顶层字段的显式 adapter。
 *
 * <p>历史上少数端点通过 {@code ApiResult.with("count", n)} 这类字符串键把字段平铺到 JSON 顶层，
 * 键名散落在各 controller 中且无约束。本类把全部 16 个遗留键收进白名单，
 * 用具名链式方法（如 {@link #withCount(long)} / {@link #withRules(Object)}）替代字符串键，
 * 并在写入前做白名单与核心字段冲突校验。</p>
 *
 * <p>输出结构完全不变：遗留字段仍经 {@code @JsonAnyGetter} 平铺到顶层，前端零改动。
 * {@link ApiResult#with(String, Object)} 保持原行为（已 {@code @Deprecated}），兼容尚未迁移的端点。</p>
 */
public final class ApiResultAdapter {

    /** 全部 16 个历史遗留顶层键（白名单），具名方法与通用 with 均只允许写这些键。 */
    private static final Set<String> ALLOWED_KEYS = Set.of(
            "count", "total", "page", "size", "actions", "clusters", "rules", "rule",
            "message", "channels", "channel", "events", "url", "version", "commit", "kafka_cluster_id");

    /** 核心封套字段，禁止通过通用 with 覆盖；message 仅允许经 {@link #withMessage(String)} 显式写入。 */
    private static final Set<String> CORE_FIELDS = Set.of("success", "data", "error", "message");

    private final ApiResult result;

    private ApiResultAdapter(ApiResult result) {
        this.result = result;
    }

    // ==================== 静态入口 ====================

    public static ApiResultAdapter of(ApiResult result) {
        return new ApiResultAdapter(result);
    }

    public static ApiResultAdapter ok(Object data) {
        return of(ApiResult.ok(data));
    }

    public static ApiResultAdapter ok() {
        return of(ApiResult.ok());
    }

    public static ApiResultAdapter ok(Object data, String message) {
        return of(ApiResult.ok(data, message));
    }

    public static ApiResultAdapter fail(String error) {
        return of(ApiResult.fail(error));
    }

    public static ApiResultAdapter fail(String error, Object data) {
        return of(ApiResult.fail(error, data));
    }

    public static ApiResultAdapter fail(String error, Object data, String message) {
        return of(ApiResult.fail(error, data, message));
    }

    // ==================== 具名遗留字段方法 ====================

    public ApiResultAdapter withCount(long value) {
        return put("count", value);
    }

    public ApiResultAdapter withTotal(long value) {
        return put("total", value);
    }

    public ApiResultAdapter withPage(int value) {
        return put("page", value);
    }

    public ApiResultAdapter withSize(int value) {
        return put("size", value);
    }

    public ApiResultAdapter withActions(Object value) {
        return put("actions", value);
    }

    public ApiResultAdapter withClusters(Object value) {
        return put("clusters", value);
    }

    public ApiResultAdapter withRules(Object value) {
        return put("rules", value);
    }

    public ApiResultAdapter withRule(Object value) {
        return put("rule", value);
    }

    /**
     * 写遗留顶层 {@code message}（前端强依赖）。
     *
     * <p>核心 {@code message} 已非 null 时抛 {@link IllegalStateException}，
     * 避免核心字段与遗留字段序列化出重复的顶层 message 键。</p>
     */
    public ApiResultAdapter withMessage(String value) {
        if (result.getMessage() != null) {
            throw new IllegalStateException("核心 message 已存在，不能再用遗留 message 覆盖");
        }
        result.with("message", value);
        return this;
    }

    public ApiResultAdapter withChannels(Object value) {
        return put("channels", value);
    }

    public ApiResultAdapter withChannel(Object value) {
        return put("channel", value);
    }

    public ApiResultAdapter withEvents(Object value) {
        return put("events", value);
    }

    public ApiResultAdapter withUrl(String value) {
        return put("url", value);
    }

    public ApiResultAdapter withVersion(String value) {
        return put("version", value);
    }

    public ApiResultAdapter withCommit(String value) {
        return put("commit", value);
    }

    public ApiResultAdapter withKafkaClusterId(String value) {
        return put("kafka_cluster_id", value);
    }

    // ==================== 通用入口（仅限白名单） ====================

    /**
     * 通用写入：仅接受白名单遗留键，非法键或试图覆盖核心字段抛 {@link IllegalArgumentException}。
     * 迁移期少数动态键场景可用；优先使用上面的具名方法。
     */
    public ApiResultAdapter with(String key, Object value) {
        if (CORE_FIELDS.contains(key)) {
            throw new IllegalArgumentException("禁止覆盖核心字段: " + key + "（message 请用 withMessage）");
        }
        if (!ALLOWED_KEYS.contains(key)) {
            throw new IllegalArgumentException("非法遗留字段: " + key);
        }
        return put(key, value);
    }

    public ApiResult build() {
        return result;
    }

    // ==================== 内部 ====================

    private ApiResultAdapter put(String key, Object value) {
        if (!ALLOWED_KEYS.contains(key)) {
            throw new IllegalArgumentException("非法遗留字段: " + key);
        }
        result.with(key, value);
        return this;
    }
}
