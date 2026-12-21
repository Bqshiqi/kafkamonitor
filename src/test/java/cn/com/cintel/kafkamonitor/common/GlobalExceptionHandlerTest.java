package cn.com.cintel.kafkamonitor.common;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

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
    void illegalArgumentReturns400WithSuccessFalse() throws Exception {
        mockMvc.perform(get("/probe/illegal"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.error").value("参数非法"));
    }

    @Test
    void unknownRuntimeExceptionReturns500WithSuccessFalse() throws Exception {
        mockMvc.perform(get("/probe/boom"))
                .andExpect(status().isInternalServerError())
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
                .andExpect(status().isInternalServerError())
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

    /** 测试用 controller：只抛出受控异常，不连任何外部系统 */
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
    }
}
