package cn.com.cintel.kafkamonitor;

import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.mock.web.MockServletContext;
import org.thymeleaf.context.WebContext;
import org.thymeleaf.spring6.SpringTemplateEngine;
import org.thymeleaf.templatemode.TemplateMode;
import org.thymeleaf.templateresolver.ClassLoaderTemplateResolver;
import org.thymeleaf.web.IWebExchange;
import org.thymeleaf.web.servlet.JakartaServletWebApplication;

import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * 模板渲染冒烟测试：不启动 Spring 容器、不连数据库，仅验证每个页面模板都能正常解析渲染。
 */
class TemplateRenderSmokeTest {

    private static final String[] PAGES = {
            "pages/clusters", "pages/topics", "pages/consumers",
            "pages/producers", "pages/performance", "pages/messages", "pages/producer",
            "pages/monitor", "pages/cluster-config", "pages/connect", "pages/acl", "pages/overview",
            "pages/alerts", "pages/broker-health", "pages/rebalance",
            "pages/inspection-report", "pages/consumption-stat",
            "pages/users", "pages/roles", "pages/audit"
    };

    private SpringTemplateEngine engine() {
        ClassLoaderTemplateResolver resolver = new ClassLoaderTemplateResolver();
        resolver.setPrefix("templates/");
        resolver.setSuffix(".html");
        resolver.setTemplateMode(TemplateMode.HTML);
        resolver.setCharacterEncoding("UTF-8");
        resolver.setCacheable(false);
        SpringTemplateEngine engine = new SpringTemplateEngine();
        engine.setTemplateResolver(resolver);
        return engine;
    }

    private WebContext webContext() {
        JakartaServletWebApplication application =
                JakartaServletWebApplication.buildApplication(new MockServletContext());
        IWebExchange exchange = application.buildExchange(
                new MockHttpServletRequest(), new MockHttpServletResponse());
        return new WebContext(exchange);
    }

    @Test
    void allPagesRender() {
        SpringTemplateEngine engine = engine();
        WebContext ctx = webContext();
        for (String page : PAGES) {
            String html = engine.process(page, ctx);
            assertNotNull(html, "渲染结果为空: " + page);
            System.out.println("[OK] " + page + " -> " + html.length() + " chars");
        }
    }
}
