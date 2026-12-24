// node --test 单元测试：http-request.js（用 data: URL 加载 ESM，stub 浏览器全局，无 npm 依赖）
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { toDataUrl, loadSharedModule } = require('./helpers/esm-loader');

const MODULE_PATH = path.join(
    __dirname, '../../main/resources/static/js/shared/http-request.js');
const FEEDBACK_PATH = path.join(
    __dirname, '../../main/resources/static/js/shared/feedback.js');

// http-request.js 显式 import feedback.showToast：把相对路径重写为 data URL 供 Node 加载
function loadModule() {
    return loadSharedModule(MODULE_PATH, {
        transform: src => src.replace(
            "'./feedback.js'", JSON.stringify(toDataUrl(fs.readFileSync(FEEDBACK_PATH, 'utf8'))))
    });
}

function jsonResponse(payload, status = 200) {
    return { status, json: async () => payload };
}

function makeEl(tag) {
    const el = {
        tagName: String(tag).toUpperCase(),
        className: '', style: {}, children: [], attributes: {}, listeners: {}, _text: '',
        setAttribute(k, v) { this.attributes[k] = String(v); },
        getAttribute(k) { return this.attributes[k]; },
        addEventListener(t, fn) { (this.listeners[t] = this.listeners[t] || []).push(fn); },
        removeEventListener() {},
        appendChild(c) { this.children.push(c); c.parentNode = this; return c; },
        append(...xs) { xs.forEach(x => this.appendChild(x)); },
        remove() {
            if (this.parentNode) {
                const i = this.parentNode.children.indexOf(this);
                if (i >= 0) this.parentNode.children.splice(i, 1);
                this.parentNode = null;
            }
        },
        classList: { _s: new Set(), add(c) { this._s.add(c); }, remove(c) { this._s.delete(c); }, contains(c) { return this._s.has(c); } }
    };
    Object.defineProperty(el, 'textContent', {
        get() { return this.children.length ? this.children.map(c => c.textContent).join('') : this._text; },
        set(v) { this._text = String(v); this.children = []; }
    });
    return el;
}

// 最小 document stub：提供 feedback.showToast 需要的 #toastContainer 与元素构造
function installToastDoc() {
    const body = makeEl('body');
    const toastContainer = makeEl('div');
    toastContainer.setAttribute('id', 'toastContainer');
    body.appendChild(toastContainer);
    globalThis.document = {
        body,
        createElement: makeEl,
        getElementById(id) {
            const walk = n => {
                if (n.getAttribute('id') === id) return n;
                for (const c of n.children) { const hit = walk(c); if (hit) return hit; }
                return null;
            };
            return walk(body);
        }
    };
    return toastContainer;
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

test('httpGet 403 触发真实 Toast（feedback.showToast），语义与 app.js 一致', async () => {
    const m = await loadModule();
    const originalFetch = globalThis.fetch;
    const originalDoc = globalThis.document;
    const originalSetTimeout = globalThis.setTimeout;
    const originalClearTimeout = globalThis.clearTimeout;
    const toastContainer = installToastDoc();
    globalThis.setTimeout = () => 0; // 避免真实定时器残留；toast 仍同步写入容器
    globalThis.clearTimeout = () => {};
    globalThis.fetch = async () => jsonResponse({ success: false, error: 'forbidden' }, 403);
    try {
        const result = await m.httpGet('/x');
        assert.equal(result.success, false);
        assert.equal(toastContainer.children.length, 1, '403 写入真实 toast');
        const texts = [];
        const walk = n => { if (n.textContent) texts.push(n.textContent); n.children.forEach(walk); };
        walk(toastContainer);
        assert.ok(texts.includes('无权限执行该操作'), 'toast 文案包含无权限提示');
    } finally {
        globalThis.fetch = originalFetch;
        globalThis.document = originalDoc;
        globalThis.setTimeout = originalSetTimeout;
        globalThis.clearTimeout = originalClearTimeout;
    }
});

test('httpGet 透传 timeoutMs 第 3 参并保留根级字段 raw', async () => {
    const m = await loadModule();
    const originalFetch = globalThis.fetch;
    const originalSetTimeout = globalThis.setTimeout;
    const originalClearTimeout = globalThis.clearTimeout;
    let seenOpts;
    let seenTimeout;
    globalThis.setTimeout = (fn, ms) => { seenTimeout = ms; return 1; };
    globalThis.clearTimeout = () => {};
    globalThis.fetch = async (url, opts) => {
        seenOpts = opts;
        return jsonResponse({ success: true, data: { ok: 1 }, count: 7, rules: [] });
    };
    try {
        const result = await m.httpGet('/x', { credentials: 'same-origin' }, 20000);
        assert.equal(seenTimeout, 20000, 'timeoutMs 应透传到 AbortController 定时器');
        assert.equal(seenOpts.method, 'GET');
        assert.equal(seenOpts.credentials, 'same-origin');
        assert.equal(seenOpts.body, undefined);
        assert.equal(result.success, true);
        assert.equal(result.raw.count, 7);
        assert.deepEqual(result.raw.rules, []);
    } finally {
        globalThis.fetch = originalFetch;
        globalThis.setTimeout = originalSetTimeout;
        globalThis.clearTimeout = originalClearTimeout;
    }
});

test('httpGet 自定义 timeoutMs 超时后收敛为 {success:false, error}，不抛异常', async () => {
    const m = await loadModule();
    const originalFetch = globalThis.fetch;
    const originalSetTimeout = globalThis.setTimeout;
    const originalClearTimeout = globalThis.clearTimeout;
    let seenTimeout;
    globalThis.setTimeout = (fn, ms) => { seenTimeout = ms; fn(); return 1; };
    globalThis.clearTimeout = () => {};
    globalThis.fetch = async (_url, opts) => {
        if (opts.signal.aborted) throw new Error('aborted');
        return jsonResponse({ success: true });
    };
    try {
        const result = await m.httpGet('/x', {}, 30000);
        assert.equal(seenTimeout, 30000);
        assert.equal(result.success, false);
        assert.equal(result.error, 'aborted');
        assert.equal(result.raw, null);
    } finally {
        globalThis.fetch = originalFetch;
        globalThis.setTimeout = originalSetTimeout;
        globalThis.clearTimeout = originalClearTimeout;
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

function toastTexts(container) {
    const texts = [];
    const walk = n => { if (n.textContent) texts.push(n.textContent); n.children.forEach(walk); };
    walk(container);
    return texts;
}

function installMutateEnv(fetchImpl) {
    const originals = {
        fetch: globalThis.fetch,
        document: globalThis.document,
        setTimeout: globalThis.setTimeout,
        clearTimeout: globalThis.clearTimeout
    };
    const toastContainer = installToastDoc();
    globalThis.setTimeout = () => 0;
    globalThis.clearTimeout = () => {};
    globalThis.fetch = fetchImpl;
    return {
        toastContainer,
        restore() {
            globalThis.fetch = originals.fetch;
            globalThis.document = originals.document;
            globalThis.setTimeout = originals.setTimeout;
            globalThis.clearTimeout = originals.clearTimeout;
        }
    };
}

test('mutate 成功：POST JSON、okText/toast、onSuccess 与归一化结果', async () => {
    const m = await loadModule();
    let seen;
    const env = installMutateEnv(async (url, opts) => {
        seen = { url, opts };
        return jsonResponse({ success: true, data: { id: 7 }, message: '已保存' });
    });
    try {
        let successArg = null;
        const result = await m.mutate('POST', '/api/demo', { a: 1 }, {
            okText: '创建成功', onSuccess: data => { successArg = data; }
        });
        assert.equal(result.success, true);
        assert.deepEqual(result.data, { id: 7 });
        assert.equal(result.message, '已保存');
        assert.equal(seen.opts.method, 'POST');
        assert.equal(seen.opts.body, '{"a":1}');
        assert.deepEqual(successArg, { id: 7 });
        assert.ok(toastTexts(env.toastContainer).includes('创建成功'));
    } finally {
        env.restore();
    }
});

test('mutate 业务失败：failPrefix 文案、不调 onSuccess、返回 {success:false, error}', async () => {
    const m = await loadModule();
    const env = installMutateEnv(async () => jsonResponse({ success: false, error: 'boom' }));
    try {
        let called = false;
        const result = await m.mutate('PUT', '/api/demo', { a: 1 }, {
            failPrefix: '保存失败', onSuccess: () => { called = true; }
        });
        assert.equal(result.success, false);
        assert.equal(result.error, 'boom');
        assert.equal(called, false);
        assert.ok(toastTexts(env.toastContainer).includes('保存失败: boom'));
    } finally {
        env.restore();
    }
});

test('mutate 403：保留无权限 Toast 且业务失败文案一致', async () => {
    const m = await loadModule();
    const env = installMutateEnv(async () => jsonResponse({ success: false, error: 'forbidden' }, 403));
    try {
        const result = await m.mutate('DELETE', '/api/demo', undefined, { failPrefix: '删除失败：' });
        assert.equal(result.success, false);
        const texts = toastTexts(env.toastContainer);
        assert.ok(texts.includes('无权限执行该操作'));
        assert.ok(texts.includes('删除失败：forbidden'));
    } finally {
        env.restore();
    }
});

test('mutate loading 收尾：成功/业务失败/网络异常后均移除 #loadingOverlay', async () => {
    const m = await loadModule();
    const cases = [
        { fetchImpl: async () => jsonResponse({ success: true }), success: true },
        { fetchImpl: async () => jsonResponse({ success: false, error: 'nope' }), success: false },
        { fetchImpl: async () => { throw new Error('network down'); }, success: false }
    ];
    for (const c of cases) {
        const env = installMutateEnv(c.fetchImpl);
        try {
            const result = await m.mutate('POST', '/api/demo', {}, {
                loading: true, okText: '成功', failPrefix: '操作失败', errorPrefix: '请求失败'
            });
            assert.equal(result.success, c.success);
            assert.equal(globalThis.document.getElementById('loadingOverlay'), null, 'loading 遮罩必须清理');
        } finally {
            env.restore();
        }
    }
});

test('mutate 异常契约：errorPrefix/failText/silent 与 timeoutMs 透传', async () => {
    const m = await loadModule();
    let seenOpts;
    const env = installMutateEnv(async (_url, opts) => {
        seenOpts = opts;
        throw new Error('network down');
    });
    try {
        let cleared = false;
        globalThis.setTimeout = (fn, ms) => {
            if (ms === 30000) { cleared = true; fn(); }
            return 1;
        };
        const result = await m.mutate('POST', '/api/demo', { a: 1 }, {
            errorPrefix: '添加失败', timeoutMs: 30000
        });
        assert.equal(result.success, false);
        assert.equal(result.error, 'network down');
        assert.equal(cleared, true, '自定义 timeoutMs 应传给 AbortController 定时器');
        assert.equal(seenOpts.signal.aborted, true);
        assert.ok(toastTexts(env.toastContainer).includes('添加失败: network down'));
    } finally {
        env.restore();
    }

    const env2 = installMutateEnv(async () => jsonResponse({ success: false, error: 'bad' }));
    try {
        const result = await m.mutate('POST', '/api/demo', {}, {
            failText: error => error || '修改失败', silent: true, okText: null
        });
        assert.equal(result.success, false);
        assert.equal(toastTexts(env2.toastContainer).length, 0, 'silent 抑制成功/失败 Toast');
    } finally {
        env2.restore();
    }
});
