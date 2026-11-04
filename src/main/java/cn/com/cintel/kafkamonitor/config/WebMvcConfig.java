package cn.com.cintel.kafkamonitor.config;

import cn.com.cintel.kafkamonitor.security.PermissionInterceptor;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Configuration
public class WebMvcConfig implements WebMvcConfigurer {

    private final LoginInterceptor loginInterceptor;
    private final PermissionInterceptor permissionInterceptor;

    public WebMvcConfig(LoginInterceptor loginInterceptor, PermissionInterceptor permissionInterceptor) {
        this.loginInterceptor = loginInterceptor;
        this.permissionInterceptor = permissionInterceptor;
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        // 1) 登录校验：全部路径（除登录页与认证接口、静态资源）
        registry.addInterceptor(loginInterceptor)
                .addPathPatterns("/**")
                .excludePathPatterns("/login", "/api/auth/**", "/css/**", "/js/**", "/images/**",
                        "/favicon.ico", "/error", "/h2-console/**")
                .order(1);

        // 2) 权限校验：仅覆盖数据接口与系统管理页面（避免影响静态资源与 WebSocket）
        registry.addInterceptor(permissionInterceptor)
                .addPathPatterns("/api/**", "/page/users", "/page/roles", "/page/audit",
                        "/page/inspection-report", "/page/consumption-stat", "/page/acl",
                        "/page/cluster-config")
                .excludePathPatterns("/api/auth/**")
                .order(2);
    }
}
