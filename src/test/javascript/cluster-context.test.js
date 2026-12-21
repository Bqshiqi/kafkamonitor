// node --test 单元测试：cluster-context.js（纯函数，用 data: URL 加载 ESM，避免引入 package.json）
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const MODULE_PATH = path.join(
    __dirname, '../../main/resources/static/js/shared/cluster-context.js');

function loadModule() {
    const src = fs.readFileSync(MODULE_PATH, 'utf8');
    return import('data:text/javascript;base64,' + Buffer.from(src).toString('base64'));
}

function makeStorageStub() {
    const map = new Map();
    return {
        getItem(k) { return map.has(k) ? map.get(k) : null; },
        setItem(k, v) { map.set(k, String(v)); },
        removeItem(k) { map.delete(k); }
    };
}

test('CLUSTER_STORAGE_KEY 与 app.js 保持一致', async () => {
    const m = await loadModule();
    assert.equal(m.CLUSTER_STORAGE_KEY, 'kafkaMonitorCluster');
});

test('getStoredCluster 无存储时返回空串', async () => {
    globalThis.localStorage = makeStorageStub();
    const m = await loadModule();
    assert.equal(m.getStoredCluster(), '');
});

test('setStoredCluster / getStoredCluster 往返', async () => {
    globalThis.localStorage = makeStorageStub();
    const m = await loadModule();
    m.setStoredCluster('prod-cluster');
    assert.equal(m.getStoredCluster(), 'prod-cluster');
    assert.equal(globalThis.localStorage.getItem('kafkaMonitorCluster'), 'prod-cluster');
});

test('clearStoredCluster 清除已选集群', async () => {
    globalThis.localStorage = makeStorageStub();
    const m = await loadModule();
    m.setStoredCluster('prod-cluster');
    m.clearStoredCluster();
    assert.equal(m.getStoredCluster(), '');
});

test('currentCluster 读取已选集群', async () => {
    globalThis.localStorage = makeStorageStub();
    const m = await loadModule();
    m.setStoredCluster('a');
    assert.equal(m.currentCluster(), 'a');
    m.clearStoredCluster();
    assert.equal(m.currentCluster(), '');
});

test('requireCluster 无集群返回 false，有集群返回 true', async () => {
    globalThis.localStorage = makeStorageStub();
    const m = await loadModule();
    assert.equal(m.requireCluster(), false);
    m.setStoredCluster('a');
    assert.equal(m.requireCluster(), true);
});
