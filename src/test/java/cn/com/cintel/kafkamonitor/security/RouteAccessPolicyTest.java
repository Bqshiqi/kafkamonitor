package cn.com.cintel.kafkamonitor.security;

import cn.com.cintel.kafkamonitor.controller.PageController;
import org.junit.jupiter.api.Test;
import org.springframework.web.bind.annotation.GetMapping;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：公开路径判定、API 分类、写方法默认拒绝、401/403 载荷与授权等价性。 */
class RouteAccessPolicyTest {

    @Test
    void publicLoginAndStaticResourceClassification() {
        assertTrue(RouteAccessPolicy.isPublicLoginPath("/login"));
        assertTrue(RouteAccessPolicy.isPublicLoginPath("/api/auth/login"));
        assertTrue(RouteAccessPolicy.isPublicLoginPath("/api/auth/logout"));
        assertFalse(RouteAccessPolicy.isPublicLoginPath("/api/auth/other"));
        assertFalse(RouteAccessPolicy.isPublicLoginPath("/page/overview"));

        assertTrue(RouteAccessPolicy.isStaticResource("/css/app.css"));
        assertTrue(RouteAccessPolicy.isStaticResource("/js/app.js"));
        assertTrue(RouteAccessPolicy.isStaticResource("/images/logo.png"));
        assertTrue(RouteAccessPolicy.isStaticResource("/favicon.ico"));
        assertTrue(RouteAccessPolicy.isStaticResource("/error/500"));
        assertFalse(RouteAccessPolicy.isStaticResource("/api/css"));

        assertTrue(RouteAccessPolicy.isApi("/api/alerts"));
        assertFalse(RouteAccessPolicy.isApi("/page/overview"));
        assertTrue(RouteAccessPolicy.isAuthApi("/api/auth/login"));
        assertFalse(RouteAccessPolicy.isAuthApi("/api/alerts"));
    }

    @Test
    void writeMethodsAreExactlyPostPutDeletePatch() {
        for (String m : List.of("POST", "post", "PUT", "delete", "PATCH")) {
            assertTrue(RouteAccessPolicy.isWriteMethod(m), m);
        }
        for (String m : List.of("GET", "HEAD", "OPTIONS", "TRACE", "")) {
            assertFalse(RouteAccessPolicy.isWriteMethod(m), m);
        }
        assertFalse(RouteAccessPolicy.isWriteMethod(null));
    }

    @Test
    void denialPayloadsMatchPreMigrationContract() {
        RouteAccessPolicy.Denial api401 = RouteAccessPolicy.unauthenticated(true);
        assertEquals(401, api401.status());
        assertTrue(api401.isJson());
        assertNull(api401.redirectUrl());
        assertEquals("{\"success\":false,\"error\":\"未登录，请先登录\"}", api401.body());

        RouteAccessPolicy.Denial page401 = RouteAccessPolicy.unauthenticated(false);
        assertEquals(302, page401.status());
        assertFalse(page401.isJson());
        assertEquals("/login", page401.redirectUrl());

        RouteAccessPolicy.Denial api403 = RouteAccessPolicy.forbidden(true, RouteAccessPolicy.MSG_UNANNOTATED_WRITE);
        assertEquals(403, api403.status());
        assertEquals("{\"success\":false,\"error\":\"接口未授权\"}", api403.body());
        assertEquals("{\"success\":false,\"error\":\"无权限执行该操作\"}",
                RouteAccessPolicy.forbidden(true, RouteAccessPolicy.MSG_PERMISSION_DENIED).body());
        assertEquals("{\"success\":false,\"error\":\"未登录，请先登录\"}",
                RouteAccessPolicy.forbidden(true, RouteAccessPolicy.MSG_UNAUTHENTICATED).body());

        RouteAccessPolicy.Denial page403 = RouteAccessPolicy.forbidden(false, RouteAccessPolicy.MSG_PERMISSION_DENIED);
        assertEquals(302, page403.status());
        assertEquals("/page/overview?forbidden=1", page403.redirectUrl());

        assertEquals("{\"success\":false,\"error\":\"a\\\"b\\\\c\\n\\u0001\"}",
                RouteAccessPolicy.errorJson("a\"b\\c\n\u0001"));
        assertEquals(RouteAccessPolicy.JSON_CONTENT_TYPE, "application/json;charset=UTF-8");
    }

    @Test
    void interceptorPatternsAreUnchangedAndMatchPageAnnotations() {
        assertEquals(List.of("/login", "/api/auth/**", "/css/**", "/js/**", "/images/**",
                "/favicon.ico", "/error", "/h2-console/**"), RouteAccessPolicy.loginExcludedPatterns());
        assertEquals(List.of("/api/**", "/page/users", "/page/roles", "/page/audit",
                "/page/inspection-report", "/page/consumption-stat", "/page/acl",
                "/page/cluster-config"), RouteAccessPolicy.permissionPathPatterns());
        assertEquals(List.of("/api/auth/**"), RouteAccessPolicy.permissionExcludedPatterns());

        // 授权等价性：permissionInterceptor 覆盖的每个页面均保留与原注解一致的 @RequirePermission
        for (String path : RouteAccessPolicy.permissionPathPatterns().subList(1, 8)) {
            Method handler = findGetMapping(path);
            RequirePermission ann = handler.getAnnotation(RequirePermission.class);
            assertNotNull(ann, path + " 缺少 @RequirePermission");
            assertArrayEquals(new String[]{RouteAccessPolicy.requiredPagePermission(path)}, ann.value(), path);
        }
        assertNull(RouteAccessPolicy.requiredPagePermission("/page/overview"));
    }

    private static Method findGetMapping(String path) {
        return Arrays.stream(PageController.class.getDeclaredMethods())
                .filter(m -> m.isAnnotationPresent(GetMapping.class))
                .filter(m -> Arrays.asList(m.getAnnotation(GetMapping.class).value()).contains(path))
                .findFirst()
                .orElseThrow(() -> new AssertionError("未找到页面映射: " + path));
    }
}
