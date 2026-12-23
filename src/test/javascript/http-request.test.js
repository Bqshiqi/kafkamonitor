// node --test 单元测试：http-request.js（用 data: URL 加载 ESM，stub 浏览器全局，无 npm 依赖）
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const MODULE_PATH = path.join(
    __dirname, '../../main/resources/static/js/shared/http-request.js');
const FEEDBACK_PATH = path.join(
    __dirname, '../../main/resources/static/js/shared/feedback.js');

function toDataUrl(src) {
    return 'data:text/javascript;base64,' + Buffer.from(src).toString('base64');
}

// http-request.js 显式 import feedback.showToast：把相对路径重写为 data URL 供 Node 加载
function loadModule() {
    const src = fs.readFileSync(MODULE_PATH, 'utf8')
        .replace("'./feedback.js'", JSON.stringify(toDataUrl(fs.readFileSync(FEEDBACK_PATH, 'utf8'))));
    return import(toDataUrl(src));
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
