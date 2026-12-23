// node --test 单元测试：poller.js（data: URL 加载 ESM + document stub + 假时钟，无 npm 依赖）
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const MODULE_PATH = path.join(
    __dirname, '../../main/resources/static/js/shared/poller.js');

function toDataUrl(src) {
    return 'data:text/javascript;base64,' + Buffer.from(src).toString('base64');
}
function loadModule() {
    return import(toDataUrl(fs.readFileSync(MODULE_PATH, 'utf8')));
}

function installDoc() {
    const doc = {
        hidden: false,
        visibilityState: 'visible',
        listeners: {},
        addEventListener(type, fn) {
            (this.listeners[type] = this.listeners[type] || []).push(fn);
        },
        removeEventListener(type, fn) {
            const list = this.listeners[type] || [];
            const i = list.indexOf(fn);
            if (i >= 0) list.splice(i, 1);
        },
        dispatch(type) {
            (this.listeners[type] || []).slice().forEach(fn => fn({ target: this }));
        },
        setHidden(v) {
            this.hidden = !!v;
            this.visibilityState = v ? 'hidden' : 'visible';
            this.dispatch('visibilitychange');
        }
    };
    globalThis.document = doc;
    return doc;
}

function installClock() {
    let now = 0;
    let nextId = 1;
    const timers = new Map();
    const realST = globalThis.setTimeout;
    const realCT = globalThis.clearTimeout;
    globalThis.setTimeout = (fn, delay) => {
        const id = nextId++;
        timers.set(id, { fn, at: now + (delay || 0) });
        return id;
    };
    globalThis.clearTimeout = id => timers.delete(id);
    return {
        timers,
        advance(ms) {
            const target = now + ms;
            while (true) {
                const due = [...timers.entries()]
                    .filter(([, t]) => t.at <= target)
                    .sort((a, b) => a[1].at - b[1].at)[0];
                if (!due) break;
                now = due[1].at;
                timers.delete(due[0]);
                due[1].fn();
            }
            now = target;
        },
        restore() {
            globalThis.setTimeout = realST;
            globalThis.clearTimeout = realCT;
        }
    };
}

// _tick 内部有 await，推进假时钟后放行几个微任务让 schedule() 落地
async function flush() {
    for (let i = 0; i < 6; i++) await Promise.resolve();
}

function setup() {
    const originalDoc = globalThis.document;
    const originalWarn = console.warn;
    console.warn = () => {};
    const doc = installDoc();
    const clock = installClock();
    return {
        doc, clock,
        async module() {
            const m = await loadModule();
            m.stopAll();
            return m;
        },
        restore() {
            clock.restore();
            globalThis.document = originalDoc;
            console.warn = originalWarn;
        }
    };
}

test('document.hidden 暂停，可见恢复后立即补一次', async () => {
    const ctx = setup();
    try {
        const m = await ctx.module();
        let calls = 0;
        const c = m.poll('t-hidden', () => { calls++; }, 1000);
        assert.equal(c.isRunning(), true);
        ctx.clock.advance(1000); await flush();
        assert.equal(calls, 1);

        ctx.doc.setHidden(true);
        ctx.clock.advance(20000); await flush();
        assert.equal(calls, 1, 'hidden 期间不应触发');

        ctx.doc.setHidden(false);
        ctx.clock.advance(0); await flush();
        assert.equal(calls, 2, '可见后应立即补一次');
        ctx.clock.advance(1000); await flush();
        assert.equal(calls, 3);
        c.stop();
    } finally { ctx.restore(); }
});

test('连续失败间隔翻倍，受 maxInterval 限制', async () => {
    const ctx = setup();
    try {
        const m = await ctx.module();
        let calls = 0;
        const c = m.poll('t-backoff', () => { calls++; throw new Error('boom'); },
            1000, { maxInterval: 4000 });
        ctx.clock.advance(1000); await flush();
        assert.equal(c.intervalMs, 2000);
        ctx.clock.advance(2000); await flush();
        assert.equal(c.intervalMs, 4000);
        ctx.clock.advance(4000); await flush();
        assert.equal(c.intervalMs, 4000, '上限封顶');
        assert.equal(c.failureCount, 3);
        assert.equal(calls, 3);
        c.stop();
    } finally { ctx.restore(); }
});

test('成功后重置间隔与失败计数', async () => {
    const ctx = setup();
    try {
        const m = await ctx.module();
        let fail = true;
        const c = m.poll('t-reset', () => { if (fail) throw new Error('x'); }, 1000);
        ctx.clock.advance(1000); await flush();
        assert.equal(c.intervalMs, 2000);
        assert.equal(c.failureCount, 1);
        fail = false;
        ctx.clock.advance(2000); await flush();
        assert.equal(c.intervalMs, 1000, '成功回到基准间隔');
        assert.equal(c.failureCount, 0);
        c.stop();
    } finally { ctx.restore(); }
});

test('同 key 重复 poll 幂等：旧控制器停止，新控制器生效', async () => {
    const ctx = setup();
    try {
        const m = await ctx.module();
        let a = 0, b = 0;
        const c1 = m.poll('t-idem', () => { a++; }, 1000);
        const c2 = m.poll('t-idem', () => { b++; }, 1000);
        assert.notEqual(c1, c2);
        assert.equal(c1.isRunning(), false);
        assert.equal(c2.isRunning(), true);
        ctx.clock.advance(1000); await flush();
        assert.equal(a, 0);
        assert.equal(b, 1);
        assert.equal(m.get('t-idem'), c2);
        c2.stop();
    } finally { ctx.restore(); }
});

test('stopAll 停止全部并清空注册表', async () => {
    const ctx = setup();
    try {
        const m = await ctx.module();
        let a = 0, b = 0;
        const c1 = m.poll('t-all-a', () => { a++; }, 1000);
        const c2 = m.poll('t-all-b', () => { b++; }, 1000);
        assert.equal(c1.isRunning(), true);
        assert.equal(c2.isRunning(), true);
        m.stopAll();
        assert.equal(c1.isRunning(), false);
        assert.equal(c2.isRunning(), false);
        assert.equal(m.get('t-all-a'), null);
        ctx.clock.advance(5000); await flush();
        assert.equal(a, 0);
        assert.equal(b, 0);
    } finally { ctx.restore(); }
});

test('opts.autoStart=false 不自动启动，可手动 start', async () => {
    const ctx = setup();
    try {
        const m = await ctx.module();
        let calls = 0;
        const c = m.poll('t-manual', () => { calls++; }, 1000, { autoStart: false });
        assert.equal(c.isRunning(), false);
        ctx.clock.advance(5000); await flush();
        assert.equal(calls, 0);
        c.start();
        ctx.clock.advance(1000); await flush();
        assert.equal(calls, 1);
        c.stop();
    } finally { ctx.restore(); }
});

test('缺少 key 或 fn 时抛错', async () => {
    const ctx = setup();
    try {
        const m = await ctx.module();
        assert.throws(() => m.poll('', () => {}, 1000));
        assert.throws(() => m.poll('x', null, 1000));
    } finally { ctx.restore(); }
});
