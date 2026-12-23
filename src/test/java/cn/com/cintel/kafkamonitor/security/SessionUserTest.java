package cn.com.cintel.kafkamonitor.security;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：SessionUser 的宽容解码、空值与序列化兼容。 */
class SessionUserTest {

    private static Map<String, Object> sessionMap(Object id) {
        Map<String, Object> m = new HashMap<>();
        m.put("id", id);
        m.put("username", "alice");
        m.put("nickname", "Alice");
        return m;
    }

    @Test
    void fromMapAcceptsNumberIds() {
        assertEquals(7L, SessionUser.from(sessionMap(7L)).id());
        assertEquals(7L, SessionUser.from(sessionMap(7)).id());
        SessionUser u = SessionUser.from(sessionMap(7L));
        assertEquals("alice", u.username());
        assertEquals("Alice", u.nickname());
    }

    @Test
    void fromMapParsesStringIdAndIgnoresInvalid() {
        assertEquals(42L, SessionUser.from(sessionMap("42")).id());
        assertNull(SessionUser.from(sessionMap("not-a-number")).id());
        assertNull(SessionUser.from(sessionMap("")).id());
    }

    @Test
    void fromMapHandlesMissingFieldsAndNicknameFallback() {
        Map<String, Object> m = new HashMap<>();
        m.put("username", "alice");
        SessionUser u = SessionUser.from(m);
        assertNull(u.id());
        assertEquals("alice", u.username());
        assertEquals("alice", u.nickname());

        Map<String, Object> withEmptyNickname = sessionMap(1L);
        withEmptyNickname.put("nickname", "");
        assertEquals("alice", SessionUser.from(withEmptyNickname).nickname());

        Map<String, Object> onlyId = new HashMap<>();
        onlyId.put("id", 3L);
        SessionUser u2 = SessionUser.from(onlyId);
        assertEquals(3L, u2.id());
        assertEquals("", u2.username());
        assertEquals("", u2.nickname());
    }

    @Test
    void fromSessionUserReturnsSameInstance() {
        SessionUser su = new SessionUser(1L, "alice", "Alice");
        assertSame(su, SessionUser.from(su));
    }

    @Test
    void fromNullOrNonMapReturnsEmptyWithoutThrowing() {
        assertTrue(SessionUser.from(null).isEmpty());
        assertTrue(SessionUser.from("alice").isEmpty());
        assertTrue(SessionUser.from(new Object()).isEmpty());
        assertEquals(new SessionUser(null, "", ""), SessionUser.empty());
    }

    @Test
    void isEmptyReflectsAllFields() {
        assertTrue(SessionUser.empty().isEmpty());
        assertTrue(SessionUser.from(new HashMap<>()).isEmpty());
        assertFalse(new SessionUser(null, "alice", "Alice").isEmpty());
        assertFalse(new SessionUser(1L, "", "").isEmpty());
    }

    @Test
    void serializableRoundTrip() throws Exception {
        SessionUser su = new SessionUser(99L, "alice", "Alice");
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(su);
        }
        try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
            assertEquals(su, ois.readObject());
        }
    }
}
