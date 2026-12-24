package cn.com.cintel.kafkamonitor.security;

import cn.com.cintel.kafkamonitor.entity.AuditLog;
import jakarta.persistence.criteria.Predicate;
import org.springframework.data.jpa.domain.Specification;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;

/**
 * 审计日志查询规格纯核（ADR-0069）：时间边界解析、分页钳制、DB 查询条件与 CSV 行格式化。
 *
 * <p>除 {@link #buildSpec} 因 JPA Criteria 需要 Spring Data JPA 类型外，其余方法均为纯 Java；
 * 逻辑自 {@code AuditLogController} 原样搬迁，保留全部语义与 CSV 字节格式。
 */
public final class AuditLogQuerySpec {

    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private AuditLogQuerySpec() {
    }

    /** 搜索页码下界钳制 */
    public static int clampPage(int page) {
        return Math.max(0, page);
    }

    /** 搜索每页条数钳制：1 ~ 200 */
    public static int clampLimit(int size) {
        return Math.min(Math.max(1, size), 200);
    }

    /** 导出条数钳制：1 ~ 20000 */
    public static int clampExportLimit(int limit) {
        return Math.min(Math.max(1, limit), 20000);
    }

    /** 支持 yyyy-MM-dd 或 yyyy-MM-ddTHH:mm:ss（空格亦可） */
    public static LocalDateTime parseStart(String s) {
        if (!notBlank(s)) return null;
        try {
            if (s.length() <= 10) return LocalDate.parse(s).atStartOfDay();
            return LocalDateTime.parse(s.replace(' ', 'T'));
        } catch (Exception e) {
            return null;
        }
    }

    public static LocalDateTime parseEnd(String s) {
        if (!notBlank(s)) return null;
        try {
            if (s.length() <= 10) return LocalDate.parse(s).atTime(23, 59, 59);
            return LocalDateTime.parse(s.replace(' ', 'T'));
        } catch (Exception e) {
            return null;
        }
    }

    public static Specification<AuditLog> buildSpec(String username, String action, String cluster, String result,
                                                    String from, String to) {
        return (root, query, cb) -> {
            List<Predicate> predicates = new ArrayList<>();
            if (notBlank(username)) predicates.add(cb.equal(root.get("username"), username));
            if (notBlank(action)) predicates.add(cb.equal(root.get("action"), action));
            if (notBlank(cluster)) predicates.add(cb.equal(root.get("clusterName"), cluster));
            if (notBlank(result)) predicates.add(cb.equal(root.get("result"), result));
            LocalDateTime fromTime = parseStart(from);
            if (fromTime != null) predicates.add(cb.greaterThanOrEqualTo(root.get("createdAt"), fromTime));
            LocalDateTime toTime = parseEnd(to);
            if (toTime != null) predicates.add(cb.lessThanOrEqualTo(root.get("createdAt"), toTime));
            return predicates.isEmpty() ? cb.conjunction() : cb.and(predicates.toArray(new Predicate[0]));
        };
    }

    /** CSV 单元格转义：换行替换为空格，逗号/引号按 RFC 规则加引号 */
    public static String csv(String s) {
        if (s == null) return "";
        String v = s.replace("\r", " ").replace("\n", " ");
        if (v.contains(",") || v.contains("\"")) {
            v = "\"" + v.replace("\"", "\"\"") + "\"";
        }
        return v;
    }

    /** 按导出列顺序拼装一行 CSV（不含 BOM 与行尾换行） */
    public static String csvRow(AuditLog a) {
        return csv(a.getCreatedAt() != null ? a.getCreatedAt().format(TS) : "")
                + ',' + csv(a.getUsername())
                + ',' + csv(a.getAction())
                + ',' + csv(a.getResourceType())
                + ',' + csv(a.getResourceKey())
                + ',' + csv(a.getClusterName())
                + ',' + csv(a.getResult())
                + ',' + csv(a.getDetail())
                + ',' + csv(a.getClientIp())
                + ',' + csv(a.getUserAgent());
    }

    private static boolean notBlank(String s) {
        return s != null && !s.isBlank();
    }
}
