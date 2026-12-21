package cn.com.cintel.kafkamonitor.common;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class GlobalExceptionHandlerTest {

    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.standaloneSetup(new ProbeController())
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();
    }

    @Test
    void illegalArgumentReturns200WithSuccessFalse() throws Exception {
        mockMvc.perform(get("/probe/illegal"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.error").value("参数非法"));
    }

    @Test
    void unknownRuntimeExceptionReturns200WithSuccessFalse() throws Exception {
        mockMvc.perform(get("/probe/boom"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.error").value("boom"));
    }

    @Test
    void responseStatusExceptionKeepsItsStatus() throws Exception {
        mockMvc.perform(get("/probe/not-found"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.error").value("报告不存在"));
    }

    @Test
    void rootCauseMessageIsUsedForWrappedException() throws Exception {
        mockMvc.perform(get("/probe/wrapped"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.error").value("root cause"));
    }

    @Test
    void normalApiResultIsNotTouchedByAdvice() throws Exception {
        mockMvc.perform(get("/probe/ok"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data").value("hello"));
    }

    /** 批量删除的逐项结果属于 data 载荷，Advice 不得干扰 */
    @Test
    void batchDeleteItemsAreNotTouchedByAdvice() throws Exception {
        mockMvc.perform(get("/probe/batch-delete"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.results[0].success").value(false))
                .andExpect(jsonPath("$.data.results[0].message").value("内部 Topic 不允许删除"))
                .andExpect(jsonPath("$.data.results[1].success").value(true))
                .andExpect(jsonPath("$.data.failCount").value(1));
    }

    /** 测试用 controller：只抛出受控异常或返回固定 data，不连任何外部系统 */
    @RestController
    static class ProbeController {

        @GetMapping("/probe/illegal")
        public String illegal() {
            throw new IllegalArgumentException("参数非法");
        }

        @GetMapping("/probe/boom")
        public String boom() {
            throw new RuntimeException("boom");
        }

        @GetMapping("/probe/not-found")
        public String notFound() {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "报告不存在");
        }

        @GetMapping("/probe/wrapped")
        public String wrapped() {
            throw new RuntimeException("wrapper", new IllegalStateException("root cause"));
        }

        @GetMapping("/probe/ok")
        public ApiResult ok() {
            return ApiResult.ok("hello");
        }

        @GetMapping("/probe/batch-delete")
        public ApiResult batchDelete() {
            List<Map<String, Object>> results = new ArrayList<>();
            Map<String, Object> skipped = new LinkedHashMap<>();
            skipped.put("topic", "__internal");
            skipped.put("success", false);
            skipped.put("message", "内部 Topic 不允许删除");
            results.add(skipped);
            Map<String, Object> deleted = new LinkedHashMap<>();
            deleted.put("topic", "orders");
            deleted.put("success", true);
            deleted.put("message", "已删除");
            results.add(deleted);
            Map<String, Object> data = new LinkedHashMap<>();
            data.put("results", results);
            data.put("successCount", 1);
            data.put("failCount", 1);
            return ApiResult.ok(data, "批量删除完成");
        }
    }
}
