/**
 * 集群选择上下文（实现层 module）。
 * 从 app.js 的 getStoredCluster/setStoredCluster/clearStoredCluster 抽取，行为保持一致。
 * 使用 globalThis.localStorage 以便在 Node 测试里通过 stub 注入。
 */

export const CLUSTER_STORAGE_KEY = 'kafkaMonitorCluster';

export function getStoredCluster() {
    return globalThis.localStorage.getItem(CLUSTER_STORAGE_KEY) || '';
}

export function setStoredCluster(name) {
    globalThis.localStorage.setItem(CLUSTER_STORAGE_KEY, name);
}

export function clearStoredCluster() {
    globalThis.localStorage.removeItem(CLUSTER_STORAGE_KEY);
}

/** 读取当前已选集群（与 app.js 中校验后的 currentCluster 变量等价） */
export function currentCluster() {
    return getStoredCluster();
}

/** 是否必须先选定集群；无集群时返回 false，供页面判断。 */
export function requireCluster() {
    return getStoredCluster() !== '';
}
