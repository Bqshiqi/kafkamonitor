package cn.com.cintel.kafkamonitor.service.inspection;

import cn.com.cintel.kafkamonitor.dto.InspectionThreshold;

import com.google.gson.Gson;

import java.util.function.Consumer;

/**
 * 阈值 JSON codec（ADR 0044）：parse / normalize / serialize，纯 Java
 * （仅依赖 Gson 与 typed DTO，无 Spring / DB 依赖）。
 *
 * <p>保持既有降级行为：坏 JSON 或 null 解析为「系统判定」({@link InspectionThreshold#none()})；
 * 非法 dir 静默归一为 {@code upper}；序列化失败返回 null。不修改 {@code evaluate} 判定逻辑。
 */
public final class InspectionThresholdCodec {

    private static final Gson GSON = new Gson();

    private InspectionThresholdCodec() {}

    /** 解析阈值 JSON；坏 JSON 回退为「系统判定」。 */
    public static InspectionThreshold parse(String json) {
        return parse(json, null);
    }

    /** 解析并归一化阈值 JSON；onError 非空时回调异常消息（供 Service 记录 warn 日志）。 */
    public static InspectionThreshold parse(String json, Consumer<String> onError) {
        try {
            return normalize(GSON.fromJson(json, InspectionThreshold.class));
        } catch (Exception e) {
            if (onError != null) onError.accept(e.getMessage());
            return InspectionThreshold.none();
        }
    }

    /** dir 非 upper/lower/none 时静默归一为 upper；null 回退为「系统判定」。 */
    public static InspectionThreshold normalize(InspectionThreshold t) {
        if (t == null) return InspectionThreshold.none();
        String dir = t.getDir();
        if (!InspectionThreshold.DIR_UPPER.equals(dir)
                && !InspectionThreshold.DIR_LOWER.equals(dir)
                && !InspectionThreshold.DIR_NONE.equals(dir)) {
            return new InspectionThreshold(InspectionThreshold.DIR_UPPER,
                    t.getPass(), t.getWarn(), t.isFailEnabled());
        }
        return t;
    }

    /** 序列化阈值；失败返回 null（调用方跳过更新）。 */
    public static String serialize(InspectionThreshold threshold) {
        return serialize(threshold, null);
    }

    /** 序列化阈值；onError 非空时回调异常消息（供 Service 记录 warn 日志）。 */
    public static String serialize(InspectionThreshold threshold, Consumer<String> onError) {
        try {
            return GSON.toJson(threshold);
        } catch (Exception e) {
            if (onError != null) onError.accept(e.getMessage());
            return null;
        }
    }
}
