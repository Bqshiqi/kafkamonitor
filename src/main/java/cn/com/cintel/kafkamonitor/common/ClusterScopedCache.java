package cn.com.cintel.kafkamonitor.common;

import cn.com.cintel.kafkamonitor.event.ClusterConfigChangedEvent;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/**
 * 按集群名索引的纯 TTL 缓存，统一命名缓存实例的 TTL 计算与失效逻辑。
 *
 * <p>以 {@code name} 区分逻辑命名空间（无需预注册，首次 put/get 时按需创建），
 * 每个命名空间内以集群名（或业务 key）为键。缓存值带写入时计算好的 {@code expireAt}，
 * 读取时仅按 {@code expireAt > clock.getAsLong()} 判断有效性，过期即移除。
 * 集群配置变更时统一按旧名与新名清理所有命名空间的条目。</p>
 *
 * <p>只负责「纯 TTL 数据缓存」：复合 key + 容量淘汰、成功/失败双语义、失败冷却等
 * 特殊缓存仍由各自 owner 管理，不纳入本组件。</p>
 */
@Component
public class ClusterScopedCache {

    private final Map<String, ConcurrentHashMap<String, Entry<?>>> caches = new ConcurrentHashMap<>();
    private final LongSupplier clock;

    /** Spring 使用的主构造器，默认以系统时钟计时。 */
    @Autowired
    public ClusterScopedCache() {
        this(System::currentTimeMillis);
    }

    /** 包级构造器：注入假时钟，便于测试（不启动 Spring Context）。 */
    ClusterScopedCache(LongSupplier clock) {
        this.clock = clock;
    }

    private static class Entry<T> {
        final T value;
        final long expireAt;

        Entry(T value, long expireAt) {
            this.value = value;
            this.expireAt = expireAt;
        }
    }

    /**
     * 读取缓存。有效性以 {@link #put} 时写入的 {@code expireAt} 为准；
     * {@code ttlMs} 为调用点标注的 TTL（与 put 时一致），不参与过期判断，
     * 仅用于让调用处语义清晰。
     *
     * @param name  命名空间
     * @param key   缓存键（通常为集群名）
     * @param ttlMs 调用点标注的 TTL（毫秒），不参与判断
     * @return 命中且未过期的值，否则 null（过期条目会被移除）
     */
    @SuppressWarnings("unchecked")
    public <T> T get(String name, String key, long ttlMs) {
        ConcurrentHashMap<String, Entry<?>> cache = caches.get(name);
        if (cache == null) {
            return null;
        }
        Entry<?> entry = cache.get(key);
        if (entry == null) {
            return null;
        }
        if (entry.expireAt > clock.getAsLong()) {
            return (T) entry.value;
        }
        cache.remove(key);
        return null;
    }

    /** 写入缓存，expireAt = clock + ttlMs。 */
    public <T> void put(String name, String key, T value, long ttlMs) {
        caches.computeIfAbsent(name, n -> new ConcurrentHashMap<>())
                .put(key, new Entry<>(value, clock.getAsLong() + ttlMs));
    }

    /**
     * 失效指定命名空间下某个集群的条目。
     * name 为 null 时清理所有命名空间下该集群的条目（等价于 {@link #invalidateAll}）。
     */
    public void invalidate(String name, String clusterName) {
        if (name == null) {
            invalidateAll(clusterName);
            return;
        }
        ConcurrentHashMap<String, Entry<?>> cache = caches.get(name);
        if (cache != null) {
            cache.remove(clusterName);
        }
    }

    /** 清理所有命名空间下该集群的条目。 */
    public void invalidateAll(String clusterName) {
        if (clusterName == null) {
            return;
        }
        for (ConcurrentHashMap<String, Entry<?>> cache : caches.values()) {
            cache.remove(clusterName);
        }
    }

    /** 集群配置变更：旧名与新名一并失效，覆盖所有命名缓存实例。 */
    @EventListener
    public void onClusterConfigChanged(ClusterConfigChangedEvent event) {
        invalidateAll(event.getClusterName());
        String oldName = event.getOldClusterName();
        if (oldName != null && !oldName.equals(event.getClusterName())) {
            invalidateAll(oldName);
        }
    }
}
