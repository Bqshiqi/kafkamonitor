// node --test 单元测试：http-request.js（用 data: URL 加载 ESM，stub 浏览器全局，无 npm 依赖）
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const MODULE_PATH = path.join(
    __dirname, '../../main/resources/static/js/shared/http-request.js');

function loadModule() {
    const src = fs.readFileSync(MODULE_PATH, 'utf8');
    return import('data:text/javascript;base64,' + Buffer.from(src).toString('base64'));
}

function jsonResponse(payload, status = 200) {
    return { status, json: async () => payload };
}

test('API_BASE 与 app.js 保持一致', async () => {
    const m = await loadModule();
    assert.equal(m.API_BASE, '/api/kafka');
});

test('httpGet 成功返回 {success:true, data}', async () => {
    const m = await loadModule();
    const originalFetch = globalThis.fetch;
    globalThis.fetch = async () => jsonResponse({ success: true, data: { totalPartitions: 10 } });
    try {
        const result = await m.httpGet('/api/kafka/default/health/cluster');
        assert.equal(result.success, true);
        assert.deepEqual(result.data, { totalPartitions: 10 });
    } finally {
        globalThis.fetch = originalFetch;
    }
});

test('httpGet 业务失败返回 {success:false, error}，不抛异常', async () => {
    const m = await loadModule();
    const originalFetch = globalThis.fetch;
    globalThis.fetch = async () => jsonResponse({ success: false, error: 'boom' });
    try {
        const result = await m.httpGet('/x');
        assert.equal(result.success, false);
        assert.equal(result.error, 'boom');
    } finally {
        globalThis.fetch = originalFetch;
    }
});

test('httpGet 网络异常收敛为 {success:false, error}，不抛异常', async () => {
    const m = await loadModule();
    const originalFetch = globalThis.fetch;
    globalThis.fetch = async () => { throw new Error('network down'); };
    try {
        const result = await m.httpGet('/x');
        assert.equal(result.success, false);
        assert.equal(result.error, 'network down');
    } finally {
        globalThis.fetch = originalFetch;
    }
});

test('httpGet 403 触发 Toast 提示，语义与 app.js 一致', async () => {
    const m = await loadModule();
    const originalFetch = globalThis.fetch;
    const originalToast = globalThis.showToast;
    const calls = [];
    globalThis.showToast = (msg, type) => calls.push([msg, type]);
    globalThis.fetch = async () => jsonResponse({ success: false, error: 'forbidden' }, 403);
    try {
        const result = await m.httpGet('/x');
        assert.equal(result.success, false);
        assert.deepEqual(calls, [['无权限执行该操作', 'error']]);
    } finally {
        globalThis.fetch = originalFetch;
        globalThis.showToast = originalToast;
    }
});

test('httpPost 以 JSON 序列化 body 并设置 Content-Type', async () => {
    const m = await loadModule();
    const originalFetch = globalThis.fetch;
    let seen;
    globalThis.fetch = async (url, opts) => {
        seen = { url, opts };
        return jsonResponse({ success: true, data: { ok: 1 } });
    };
    try {
        const result = await m.httpPost('/x', { a: 1 });
        assert.equal(result.success, true);
        assert.equal(seen.url, '/x');
        assert.equal(seen.opts.method, 'POST');
        assert.equal(seen.opts.headers['Content-Type'], 'application/json');
        assert.equal(seen.opts.body, '{"a":1}');
    } finally {
        globalThis.fetch = originalFetch;
    }
});

test('fetchWithTimeout 在超时后 abort（15s 默认，经 stub 立即触发）', async () => {
    const m = await loadModule();
    const originalFetch = globalThis.fetch;
    const originalSetTimeout = globalThis.setTimeout;
    const originalClearTimeout = globalThis.clearTimeout;
    globalThis.setTimeout = (fn) => { fn(); return 1; };
    globalThis.clearTimeout = () => {};
    globalThis.fetch = async (_url, opts) => {
        if (opts.signal.aborted) throw new Error('aborted');
        return jsonResponse({ success: true });
    };
    try {
        await assert.rejects(() => m.fetchWithTimeout('/x'), /aborted/);
    } finally {
        globalThis.fetch = originalFetch;
        globalThis.setTimeout = originalSetTimeout;
        globalThis.clearTimeout = originalClearTimeout;
    }
});
