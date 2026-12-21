package cn.com.cintel.kafkamonitor.common;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ApiResultTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void okFactorySetsSuccessAndDataOnly() throws Exception {
        ApiResult r = ApiResult.ok(List.of("a", "b"));

        assertTrue(r.isSuccess());
        assertEquals(List.of("a", "b"), r.getData());
        assertNull(r.getError());
        assertNull(r.getMessage());

        JsonNode json = mapper.readTree(mapper.writeValueAsString(r));
        assertTrue(json.get("success").asBoolean());
        assertEquals(2, json.get("data").size());
        assertFalse(json.has("error"), "null 字段不应输出，保持与手写 Map 一致");
        assertFalse(json.has("message"));
    }

    @Test
    void okWithMessageFactory() throws Exception {
        ApiResult r = ApiResult.ok(7, "已更新 7 个 Topic");

        assertTrue(r.isSuccess());
        assertEquals(7, r.getData());
        assertEquals("已更新 7 个 Topic", r.getMessage());

        JsonNode json = mapper.readTree(mapper.writeValueAsString(r));
        assertEquals("已更新 7 个 Topic", json.get("message").asText());
        assertEquals(7, json.get("data").asInt());
        assertFalse(json.has("error"));
    }

    @Test
    void failFactorySetsSuccessFalseAndErrorOnly() throws Exception {
        ApiResult r = ApiResult.fail("出错了");

        assertFalse(r.isSuccess());
        assertEquals("出错了", r.getError());
        assertNull(r.getData());

        JsonNode json = mapper.readTree(mapper.writeValueAsString(r));
        assertFalse(json.get("success").asBoolean());
        assertEquals("出错了", json.get("error").asText());
        assertFalse(json.has("data"));
        assertFalse(json.has("message"));
    }

    @Test
    void failWithDataFactory() {
        ApiResult r = ApiResult.fail("部分失败", List.of("x"), "附加说明");

        assertFalse(r.isSuccess());
        assertEquals("部分失败", r.getError());
        assertEquals(List.of("x"), r.getData());
        assertEquals("附加说明", r.getMessage());
    }

    @Test
    void extraKeysAreFlattenedToTopLevel() throws Exception {
        ApiResult r = ApiResult.ok(List.of("t1")).with("count", 1).with("rules", List.of("r1"));

        JsonNode json = mapper.readTree(mapper.writeValueAsString(r));
        assertEquals(1, json.get("count").asInt());
        assertEquals("r1", json.get("rules").get(0).asText());
        assertFalse(json.has("extra"), "extra 内部字段不应出现在 JSON 中");
        assertTrue(json.get("success").asBoolean());
    }
}
