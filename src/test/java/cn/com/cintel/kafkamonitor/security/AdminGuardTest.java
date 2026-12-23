package cn.com.cintel.kafkamonitor.security;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：canRemoveAdmin 真值表与 parseIds / str / currentUsername 解码边界。 */
class AdminGuardTest {

    private static final long ADMIN_ID = 1L;

    @Test
    void canRemoveAdminTruthTable() {
        Set<Long> adminRoles = Set.of(ADMIN_ID, 2L);
        Set<Long> userRoles = Set.of(2L);

        // 最后管理员：不可移除角色、不可禁用、不可删除
        assertFalse(AdminGuard.canRemoveAdmin(adminRoles, userRoles, ADMIN_ID, true, 1L));
        assertFalse(AdminGuard.canRemoveAdmin(adminRoles, adminRoles, ADMIN_ID, false, 1L));
        assertFalse(AdminGuard.canRemoveAdmin(adminRoles, List.of(), ADMIN_ID, false, 1L));
        assertFalse(AdminGuard.canRemoveAdmin(adminRoles, null, ADMIN_ID, true, 1L));

        // 非管理员：可删 / 可改
        assertTrue(AdminGuard.canRemoveAdmin(userRoles, List.of(), ADMIN_ID, false, 1L));
        assertTrue(AdminGuard.canRemoveAdmin(null, null, ADMIN_ID, false, 1L));

        // 管理员人数 > 1：可移除 / 可禁用
        assertTrue(AdminGuard.canRemoveAdmin(adminRoles, userRoles, ADMIN_ID, true, 2L));
        assertTrue(AdminGuard.canRemoveAdmin(adminRoles, adminRoles, ADMIN_ID, false, 3L));

        // 仍保留管理员角色且启用：允许
        assertTrue(AdminGuard.canRemoveAdmin(adminRoles, adminRoles, ADMIN_ID, true, 1L));

        // 无 ADMIN 角色：不做限制；adminCount 仅在必要时求值
        assertTrue(AdminGuard.canRemoveAdmin(adminRoles, List.of(), null, false, () -> {
            throw new AssertionError("adminCount should not be evaluated");
        }));
        AtomicInteger calls = new AtomicInteger();
        assertTrue(AdminGuard.canRemoveAdmin(userRoles, List.of(), ADMIN_ID, false, () -> {
            calls.incrementAndGet();
            return 1L;
        }));
        assertTrue(AdminGuard.canRemoveAdmin(adminRoles, adminRoles, ADMIN_ID, true, () -> {
            calls.incrementAndGet();
            return 1L;
        }));
        assertEquals(0, calls.get());
        assertFalse(AdminGuard.canRemoveAdmin(adminRoles, List.of(), ADMIN_ID, false, () -> {
            calls.incrementAndGet();
            return 1L;
        }));
        assertEquals(1, calls.get());
    }

    @Test
    void parseIdsHandlesCollectionsAndInvalidEntries() {
        assertEquals(List.of(), AdminGuard.parseIds(null));
        assertEquals(List.of(), AdminGuard.parseIds(42L));
        assertEquals(List.of(), AdminGuard.parseIds("1,2"));
        assertEquals(List.of(1L, 2L, 3L), AdminGuard.parseIds(
                Arrays.asList(1, "2", 3.0, null, "", "  ", "abc", new Object())));
        assertEquals(List.of(0L, -5L), AdminGuard.parseIds(List.of(0L, "-5")));
    }

    @Test
    void strAndCurrentUsernameKeepOriginalNullSemantics() {
        assertNull(AdminGuard.str(null));
        assertEquals("", AdminGuard.str(""));
        assertEquals("7", AdminGuard.str(7));

        assertNull(AdminGuard.currentUsername(null));
        assertNull(AdminGuard.currentUsername(SessionUser.empty()));
        assertEquals("张三", AdminGuard.currentUsername(new SessionUser(1L, "zhangsan", "张三")));
        assertEquals("zhangsan", AdminGuard.currentUsername(Map.of("id", 1, "username", "zhangsan")));
        assertEquals("张三", AdminGuard.currentUsername(
                Map.of("id", 1, "username", "zhangsan", "nickname", "张三")));
        assertNull(AdminGuard.currentUsername(Map.of("username", "", "nickname", "")));
        assertNull(AdminGuard.currentUsername("not-a-session-user"));
    }
}
