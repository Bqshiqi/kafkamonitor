package cn.com.cintel.kafkamonitor.dto;

import cn.com.cintel.kafkamonitor.service.inspection.InspectionStatus;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 巡检项分级阈值配置。
 *
 * <p>dir 决定方向：
 * <ul>
 *   <li>{@code upper}：越小越好（如延迟、积压、偏差）—— value &le; pass 通过，&le; warn 警告；</li>
 *   <li>{@code lower}：越大越好（如在线率、ISR 比例）—— value &ge; pass 通过，&ge; warn 警告；</li>
 *   <li>{@code none}：状态由系统直接判定，忽略数值阈值。</li>
 * </ul>
 * failEnabled=false 时，超出 warn 也只降级为「警告」，不判失败。
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class InspectionThreshold {

    public static final String DIR_UPPER = "upper";
    public static final String DIR_LOWER = "lower";
    public static final String DIR_NONE = "none";

    public static final String STATUS_PASS = InspectionStatus.PASS;
    public static final String STATUS_WARN = InspectionStatus.WARN;
    public static final String STATUS_FAIL = InspectionStatus.FAIL;
    public static final String STATUS_COLLECT_FAILED = InspectionStatus.COLLECT_FAILED;

    private String dir = DIR_UPPER;

    /** 通过边界 */
    private Double pass;

    /** 警告边界 */
    private Double warn;

    /** 超出 warn 是否判失败（false 时最多为警告） */
    private boolean failEnabled = true;

    public static InspectionThreshold none() {
        return new InspectionThreshold(DIR_NONE, null, null, true);
    }

    public static InspectionThreshold upper(double pass, double warn, boolean failEnabled) {
        return new InspectionThreshold(DIR_UPPER, pass, warn, failEnabled);
    }

    public static InspectionThreshold lower(double pass, double warn, boolean failEnabled) {
        return new InspectionThreshold(DIR_LOWER, pass, warn, failEnabled);
    }

    /** 依据阈值判定状态；value 为 null 表示采集失败。 */
    public String evaluate(Double value) {
        if (value == null) return STATUS_COLLECT_FAILED;
        if (DIR_NONE.equals(dir) || pass == null) return STATUS_PASS;
        double v = value;
        if (DIR_LOWER.equals(dir)) {
            if (v >= pass) return STATUS_PASS;
            if (warn != null && v >= warn) return STATUS_WARN;
            return failEnabled ? STATUS_FAIL : STATUS_WARN;
        }
        if (v <= pass) return STATUS_PASS;
        if (warn != null && v <= warn) return STATUS_WARN;
        return failEnabled ? STATUS_FAIL : STATUS_WARN;
    }

    /** 生成人类可读的阈值描述。 */
    public String describe(String unit) {
        String u = unit == null ? "" : unit;
        if (DIR_NONE.equals(dir)) return "状态由系统判定";
        if (pass == null) return "-";
        StringBuilder sb = new StringBuilder();
        if (DIR_LOWER.equals(dir)) {
            sb.append("≥").append(num(pass)).append(u).append(" 通过");
            if (warn != null) sb.append("；≥").append(num(warn)).append(u).append(" 警告");
        } else {
            sb.append("≤").append(num(pass)).append(u).append(" 通过");
            if (warn != null) sb.append("；≤").append(num(warn)).append(u).append(" 警告");
        }
        sb.append(failEnabled ? "；否则失败" : "；否则仍为警告");
        return sb.toString();
    }

    private static String num(double v) {
        if (v == Math.rint(v) && Math.abs(v) < 1e15) {
            return String.valueOf((long) v);
        }
        return String.valueOf(Math.round(v * 100.0) / 100.0);
    }
}
