package cn.com.cintel.kafkamonitor.security;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.LongSupplier;

/**
 * 管理端不变量与请求解码纯函数（仅依赖 JDK 与 {@link SessionUser}，无 Spring / DB 依赖）。
 * <p>
 * 收口「最后一个管理员」判定与 parseIds / str / currentUsername 解码，逐行保留原有语义。
 */
public final class AdminGuard {

    private AdminGuard() {
    }

    /**
     * 判定是否允许移除/禁用/删除指定用户的管理员身份。
     *
     * @param currentRoleIds 用户当前角色 id 集合（typed，null 视为空）
     * @param newRoleIds     变更后角色 id 集合（删除用户时传空集合；null 视为空）
     * @param adminRoleId    ADMIN 角色 id；null 表示无 ADMIN 角色，不做限制
     * @param newEnabled     变更后是否启用（删除用户时传 false）
     * @param adminCount     ADMIN 角色当前关联用户数（仅必要时求值）
     * @return true=允许，false=会移除/禁用最后一个管理员
     */
    public static boolean canRemoveAdmin(Collection<Long> currentRoleIds, Collection<Long> newRoleIds,
                                         Long adminRoleId, boolean newEnabled, LongSupplier adminCount) {
        if (adminRoleId == null) return true;
        if (currentRoleIds == null || !currentRoleIds.contains(adminRoleId)) return true;
        boolean stillAdmin = newRoleIds != null && newRoleIds.contains(adminRoleId) && newEnabled;
        return stillAdmin || adminCount.getAsLong() > 1L;
    }

    /** 同 {@link #canRemoveAdmin(Collection, Collection, Long, boolean, LongSupplier)}，adminCount 直接求值。 */
    public static boolean canRemoveAdmin(Collection<Long> currentRoleIds, Collection<Long> newRoleIds,
                                         Long adminRoleId, boolean newEnabled, long adminCount) {
        return canRemoveAdmin(currentRoleIds, newRoleIds, adminRoleId, newEnabled, () -> adminCount);
    }

    /** 宽容解析请求中的 id 列表：仅接受 Collection 中的 Number 与可解析非空字符串。 */
    public static List<Long> parseIds(Object val) {
        if (val == null) return new ArrayList<>();
        List<Long> ids = new ArrayList<>();
        if (val instanceof Collection<?> col) {
            for (Object o : col) {
                if (o instanceof Number n) ids.add(n.longValue());
                else if (o != null && !String.valueOf(o).isBlank()) {
                    try {
                        ids.add(Long.parseLong(String.valueOf(o)));
                    } catch (NumberFormatException ignored) {
                        // 非法 id 字符串忽略，与原实现一致
                    }
                }
            }
        }
        return ids;
    }

    /** 请求字段转字符串：null 保持 null。 */
    public static String str(Object o) {
        return o == null ? null : String.valueOf(o);
    }

    /** 从 Session 属性 "user"（SessionUser 或旧 Map）解码展示名：nickname 优先，空返回 null。 */
    public static String currentUsername(Object rawSessionUser) {
        SessionUser u = SessionUser.from(rawSessionUser);
        if (u.isEmpty()) return null;
        String name = !u.nickname().isEmpty() ? u.nickname() : u.username();
        return name.isEmpty() ? null : name;
    }
}
