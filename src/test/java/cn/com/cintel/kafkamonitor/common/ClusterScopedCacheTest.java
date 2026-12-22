package cn.com.cintel.kafkamonitor.common;

import cn.com.cintel.kafkamonitor.event.ClusterConfigChangedEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class ClusterScopedCacheTest {

    private final AtomicLong now = new AtomicLong(0);
    private ClusterScopedCache cache;

    @BeforeEach
    void setUp() {
        // 包级构造器注入假时钟，不启动 Spring Context
        cache = new ClusterScopedCache(now::get);
    }

    @Test
    void putThenGetHitAndExpireRemovesEntry() {
        cache.put("health", "c", "value", 100);

        assertEquals("value", cache.get("health", "c", 100));

        now.set(100); // expireAt == now，视为过期
        assertNull(cache.get("health", "c", 100));

        // 时钟回拨仍为 null，证明过期条目已被移除而非仍在 map 中
        now.set(50);
        assertNull(cache.get("health", "c", 100));
    }

    @Test
    void namespacesAreIsolated() {
        cache.put("health", "c", "h", 1_000);
        cache.put("disk", "c", 42.0, 1_000);

        assertEquals("h", cache.get("health", "c", 1_000));
        assertEquals(42.0, cache.get("disk", "c", 1_000));

        cache.invalidate("health", "c");
        assertNull(cache.get("health", "c", 1_000));
        assertEquals(42.0, cache.get("disk", "c", 1_000));
    }

    @Test
    void invalidateAllClearsClusterAcrossAllNames() {
        cache.put("health", "c", "h", 1_000);
        cache.put("disk", "c", 42.0, 1_000);
        cache.put("health", "other", "keep", 1_000);

        cache.invalidateAll("c");

        assertNull(cache.get("health", "c", 1_000));
        assertNull(cache.get("disk", "c", 1_000));
        assertEquals("keep", cache.get("health", "other", 1_000));
    }

    @Test
    void invalidateWithNullNameClearsClusterAcrossAllNames() {
        cache.put("health", "c", "h", 1_000);
        cache.put("disk", "c", 42.0, 1_000);

        cache.invalidate(null, "c");

        assertNull(cache.get("health", "c", 1_000));
        assertNull(cache.get("disk", "c", 1_000));
    }

    @Test
    void configChangedEventClearsOldAndNewName() {
        cache.put("health", "new", "h-new", 1_000);
        cache.put("health", "old", "h-old", 1_000);
        cache.put("disk", "new", 50.0, 1_000);
        cache.put("disk", "old", 10.0, 1_000);
        cache.put("health", "other", "keep", 1_000);

        cache.onClusterConfigChanged(new ClusterConfigChangedEvent("new", "old"));

        assertNull(cache.get("health", "new", 1_000));
        assertNull(cache.get("health", "old", 1_000));
        assertNull(cache.get("disk", "new", 1_000));
        assertNull(cache.get("disk", "old", 1_000));
        assertEquals("keep", cache.get("health", "other", 1_000));
    }
}
