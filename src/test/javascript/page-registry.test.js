// node --test 单元测试：page-registry.js（用 data: URL 加载 ESM，避免引入 package.json）
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const MODULE_PATH = path.join(
    __dirname, '../../main/resources/static/js/shared/page-registry.js');
const APP_PATH = path.join(__dirname, '../../main/resources/static/js/app.js');
const realConsole = console;

// 每次加载注入唯一 nonce，确保拿到全新的模块实例（独立的 Map 与 FALLBACK_GLOBAL_NAMES）。
let nonce = 0;
function loadModule() {
    const src = fs.readFileSync(MODULE_PATH, 'utf8') + '\n// nonce=' + (++nonce);
    return import('data:text/javascript;base64,' + Buffer.from(src).toString('base64'));
}

// stub 浏览器全局：window 与 console.warn/error 记录器。
function freshGlobals() {
    globalThis.window = {};
    const errors = [];
    const warns = [];
    globalThis.console = {
        ...realConsole,
        warn: (...a) => { warns.push(a); },
        error: (...a) => { errors.push(a); }
    };
    return { errors, warns };
}

test('注册后 run 调用该函数', async () => {
    freshGlobals();
    const m = await loadModule();
    let called = 0;
    m.registerPageInitializer('alerts', () => { called++; });
    const r = m.runPageInitializer('alerts');
    assert.equal(called, 1);
    assert.equal(r, true);
    assert.equal(m.getPageInitializer('alerts') instanceof Function, true);
});

test('未注册时回退到 window 全局函数（调用时才读取）', async () => {
    freshGlobals();
    const m = await loadModule();
    let called = 0;
    // 回退项在测试里注入（生产构建中回退表已清空）。
    m.FALLBACK_GLOBAL_NAMES['legacy-page'] = 'legacyInit';
    globalThis.window.legacyInit = () => { called++; };
    const r = m.runPageInitializer('legacy-page');
    assert.equal(called, 1);
    assert.equal(r, true);
    delete m.FALLBACK_GLOBAL_NAMES['legacy-page'];
});

test('重复注册后调用后一个（覆盖前者）', async () => {
    freshGlobals();
    const m = await loadModule();
    let a = 0, b = 0;
    m.registerPageInitializer('acl', () => { a++; });
    m.registerPageInitializer('acl', () => { b++; });
    m.runPageInitializer('acl');
    assert.equal(a, 0);
    assert.equal(b, 1);
});

test('无注册无回退返回 false 且 console.warn', async () => {
    const g = freshGlobals();
    const m = await loadModule();
    const r = m.runPageInitializer('missing');
    assert.equal(r, false);
    assert.ok(g.warns.some(w => String(w[0]).includes('未找到页面初始化器')));
});

test('被注册函数抛异常被隔离且不外抛', async () => {
    const g = freshGlobals();
    const m = await loadModule();
    m.registerPageInitializer('boom-page', () => { throw new Error('boom'); });
    let threw = false;
    try {
        m.runPageInitializer('boom-page');
    } catch (e) {
        threw = true;
    }
    assert.equal(threw, false);
    assert.ok(g.errors.some(e => String(e[0]).includes('页面初始化失败')));
});

test('async 初始化函数的 rejection 被隔离并记录', async () => {
    const g = freshGlobals();
    const m = await loadModule();
    m.registerPageInitializer('async-page', async () => { throw new Error('async boom'); });
    const r = m.runPageInitializer('async-page');
    assert.equal(r, true);
    // 等待 microtask 让 .catch 执行
    await new Promise(resolve => setImmediate(resolve));
    assert.ok(g.errors.some(e => String(e[0]).includes('页面初始化失败')));
});

test('回退函数抛异常同样被隔离', async () => {
    const g = freshGlobals();
    const m = await loadModule();
    m.FALLBACK_GLOBAL_NAMES['boom-fallback'] = 'legacyBoom';
    globalThis.window.legacyBoom = () => { throw new Error('boom'); };
    let threw = false;
    try {
        m.runPageInitializer('boom-fallback');
    } catch (e) {
        threw = true;
    }
    assert.equal(threw, false);
    assert.ok(g.errors.some(e => String(e[0]).includes('页面初始化失败')));
    delete m.FALLBACK_GLOBAL_NAMES['boom-fallback'];
});

test('非法入参被忽略并告警，不抛错', async () => {
    const g = freshGlobals();
    const m = await loadModule();
    m.registerPageInitializer('', () => {});
    m.registerPageInitializer('   ', () => {});
    m.registerPageInitializer('valid', null);
    m.registerPageInitializer('valid', 'not-a-function');
    assert.equal(m.getPageInitializer('valid'), null);
    assert.ok(g.warns.length >= 4);
});

test('契约：模拟页面 module 注册后 initPage 调用路径，命中注册函数而非全局同名函数', async () => {
    freshGlobals();
    const m = await loadModule();
    // compat.js 的挂载形态
    globalThis.window.kafkamonitor = { pageRegistry: m };
    let globalCalled = 0, regCalled = 0;
    globalThis.window.loadAlerts = () => { globalCalled++; };
    m.registerPageInitializer('alerts', () => { regCalled++; });

    // 复刻 app.js initPage 中 runPageInit() 的调用方式
    const registry = globalThis.window.kafkamonitor && globalThis.window.kafkamonitor.pageRegistry;
    registry.runPageInitializer('alerts');

    assert.equal(regCalled, 1);
    assert.equal(globalCalled, 0);
});

test('契约：app.js initPage 中 9 个页面函数分支统一走 runPageInitializer', () => {
    const src = fs.readFileSync(APP_PATH, 'utf8');
    const start = src.indexOf('async function initPage()');
    const end = src.indexOf('// 全局告警轮询');
    assert.ok(start >= 0 && end > start, '应能定位 initPage 函数体');
    const initPage = src.slice(start, end);

    const pageFns = [
        'loadAcls', 'loadAlerts', 'loadBrokerHealth', 'loadRebalance',
        'initInspectionPage', 'initConsumptionStatPage', 'loadUsers',
        'loadRoles', 'loadAuditLogs'
    ];
    for (const fn of pageFns) {
        assert.ok(
            !new RegExp('\\b' + fn + '\\s*\\(').test(initPage),
            'initPage 不应再直接调用全局函数 ' + fn);
    }
    assert.match(initPage, /runPageInitializer\(pageKey\)/);
    // app.js 自身的初始化函数与门户分支保持直接调用
    assert.match(initPage, /loadClusterConfigs\(\)/);
    assert.match(initPage, /loadTopics\(\)/);
    assert.match(initPage, /initClusterTabs\(\)/);
    assert.match(initPage, /loadPortalClusters\(\)/);
});
