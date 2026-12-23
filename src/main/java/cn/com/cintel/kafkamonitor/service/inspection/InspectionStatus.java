package cn.com.cintel.kafkamonitor.service.inspection;

/**
 * 巡检状态常量与展示文案的唯一来源（纯 Java，无 Spring/DB 依赖）。
 *
 * <p>状态值以 String 边界兼容 DB / JSON，不引入 enum；{@link #EMPTY_TEXT} 保留原「-」哨兵语义。
 */
public final class InspectionStatus {

    public static final String PASS = "PASS";
    public static final String WARN = "WARN";
    public static final String FAIL = "FAIL";
    public static final String COLLECT_FAILED = "COLLECT_FAILED";

    /** 空值/非建议文案的哨兵，与既有 DB/JSON/PDF 输出保持一致 */
    public static final String EMPTY_TEXT = "-";

    private InspectionStatus() {}

    /** 状态展示文案：null → "-"，其余未知状态 → "采集失败"。 */
    public static String statusText(String status) {
        if (status == null) return EMPTY_TEXT;
        return switch (status) {
            case PASS -> "通过";
            case WARN -> "警告";
            case FAIL -> "失败";
            default -> "采集失败";
        };
    }

    /** 按状态选择结论文案，null 文案归一为 {@link #EMPTY_TEXT}。 */
    public static String messageFor(String status, String passMsg, String warnMsg,
                                    String failMsg, String collectFailedMsg) {
        return switch (status == null ? COLLECT_FAILED : status) {
            case PASS -> orEmpty(passMsg);
            case WARN -> orEmpty(warnMsg);
            case FAIL -> orEmpty(failMsg);
            default -> orEmpty(collectFailedMsg);
        };
    }

    /** null 归一为 {@link #EMPTY_TEXT}。 */
    public static String orEmpty(String s) {
        return s == null ? EMPTY_TEXT : s;
    }
}
