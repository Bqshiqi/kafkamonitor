package cn.com.cintel.kafkamonitor.common;

import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * JSON API 统一响应封套：success / data / error / message。
 *
 * <p>字段名与历史手写 Map 完全一致；null 字段不输出（{@code @JsonInclude(NON_NULL)}），
 * 与「有 key 才 put」的历史行为对齐，避免前端行为变化。</p>
 *
 * <p>少数历史端点在顶层返回自定义键（count / rules / channels / events / total 等），
 * 通过 {@link #with(String, Object)} 平铺到顶层，保证前端零改动。</p>
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class ApiResult {

    private boolean success;
    private Object data;
    private String error;
    private String message;

    /** 历史端点特有的顶层字段，经 @JsonAnyGetter 平铺；仅在调用 with() 时才有值 */
    private Map<String, Object> extra;

    private ApiResult(boolean success, Object data, String error, String message) {
        this.success = success;
        this.data = data;
        this.error = error;
        this.message = message;
    }

    public static ApiResult ok(Object data) {
        return new ApiResult(true, data, null, null);
    }

    /** 只有 success:true、没有 data 的成功响应（如删除/解锁） */
    public static ApiResult ok() {
        return new ApiResult(true, null, null, null);
    }

    public static ApiResult ok(Object data, String message) {
        return new ApiResult(true, data, null, message);
    }

    public static ApiResult fail(String error) {
        return new ApiResult(false, null, error, null);
    }

    public static ApiResult fail(String error, Object data) {
        return new ApiResult(false, data, error, null);
    }

    public static ApiResult fail(String error, Object data, String message) {
        return new ApiResult(false, data, error, message);
    }

    /**
     * 附加一个历史顶层字段（如 count / rules / total）。
     * 这样可以在统一封套的同时保持既有响应结构，前端无需改动。
     *
     * @deprecated 字符串键无白名单与冲突校验，请改用 {@link ApiResultAdapter} 的具名链式方法
     *             （如 {@code ApiResultAdapter.of(ApiResult.ok(data)).withCount(n).build()}）。
     *             本方法行为不变，仅为兼容尚未迁移的端点保留。
     */
    @Deprecated
    public ApiResult with(String key, Object value) {
        if (extra == null) {
            extra = new LinkedHashMap<>();
        }
        extra.put(key, value);
        return this;
    }

    public boolean isSuccess() {
        return success;
    }

    public Object getData() {
        return data;
    }

    public String getError() {
        return error;
    }

    public String getMessage() {
        return message;
    }

    @JsonAnyGetter
    public Map<String, Object> getExtra() {
        return extra == null ? Collections.emptyMap() : extra;
    }
}
