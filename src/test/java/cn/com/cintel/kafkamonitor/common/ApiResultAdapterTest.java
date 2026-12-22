package cn.com.cintel.kafkamonitor.common;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ApiResultAdapterTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void allSixteenWhitelistedKeysAreWrittenAndFlattened() throws Exception {
        ApiResult r = ApiResultAdapter.of(ApiResult.ok("payload"))
                .withCount(1)
                .withTotal(2L)
                .withPage(3)
                .withSize(4)
                .withActions(List.of("act"))
                .withClusters(List.of("cluster"))
                .withRules(List.of("rule"))
                .withRule("single-rule")
                .withMessage("legacy-message")
                .withChannels(List.of("channel"))
                .withChannel("single-channel")
                .withEvents(List.of("event"))
                .withUrl("http://connect")
                .withVersion("v1")
                .withCommit("abc123")
                .withKafkaClusterId("kc-1")
                .build();

        JsonNode json = mapper.readTree(mapper.writeValueAsString(r));
        assertEquals(1, json.get("count").asInt());
        assertEquals(2, json.get("total").asInt());
        assertEquals(3, json.get("page").asInt());
        assertEquals(4, json.get("size").asInt());
        assertEquals("act", json.get("actions").get(0).asText());
        assertEquals("cluster", json.get("clusters").get(0).asText());
        assertEquals("rule", json.get("rules").get(0).asText());
        assertEquals("single-rule", json.get("rule").asText());
        assertEquals("legacy-message", json.get("message").asText());
        assertEquals("channel", json.get("channels").get(0).asText());
        assertEquals("single-channel", json.get("channel").asText());
        assertEquals("event", json.get("events").get(0).asText());
        assertEquals("http://connect", json.get("url").asText());
        assertEquals("v1", json.get("version").asText());
        assertEquals("abc123", json.get("commit").asText());
        assertEquals("kc-1", json.get("kafka_cluster_id").asText());

        assertFalse(json.has("extra"), "遗留字段应平铺到顶层，不出现 extra 容器");
        assertTrue(json.get("success").asBoolean());
        assertEquals("payload", json.get("data").asText());
    }

    @Test
    void genericWithAcceptsWhitelistedKey() throws Exception {
        ApiResult r = ApiResultAdapter.ok().with("count", 9).build();
        JsonNode json = mapper.readTree(mapper.writeValueAsString(r));
        assertEquals(9, json.get("count").asInt());
    }

    @Test
    void genericWithRejectsIllegalKey() {
        assertThrows(IllegalArgumentException.class,
                () -> ApiResultAdapter.ok().with("not_a_legacy_key", 1));
    }

    @Test
    void coreFieldsCannotBeOverwritten() {
        assertThrows(IllegalArgumentException.class, () -> ApiResultAdapter.ok().with("success", false));
        assertThrows(IllegalArgumentException.class, () -> ApiResultAdapter.ok().with("data", "x"));
        assertThrows(IllegalArgumentException.class, () -> ApiResultAdapter.ok().with("error", "x"));
        assertThrows(IllegalArgumentException.class, () -> ApiResultAdapter.ok().with("message", "x"));
    }

    @Test
    void withMessageRejectsWhenCoreMessagePresent() {
        ApiResultAdapter adapter = ApiResultAdapter.ok("payload", "核心消息");
        assertThrows(IllegalStateException.class, () -> adapter.withMessage("遗留消息"));
    }

    @Test
    void legacyMessageCoexistsWithCoreFieldsWhenCoreMessageAbsent() throws Exception {
        ApiResult r = ApiResultAdapter.ok("payload").withMessage("遗留消息").build();

        JsonNode json = mapper.readTree(mapper.writeValueAsString(r));
        assertTrue(json.get("success").asBoolean());
        assertEquals("payload", json.get("data").asText());
        assertEquals("遗留消息", json.get("message").asText());
        assertFalse(json.has("error"));
        assertFalse(json.has("extra"));
    }
}
