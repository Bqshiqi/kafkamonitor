// node --test 单元测试：page-registry.js（用 data: URL 加载 ESM，避免引入 package.json）
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const MODULE_PATH = path.join(
    __dirname, '../../main/resources/static/js/shared/page-registry.js');
const APP_PATH = path.join(__dirname, '../../main/resources/static/js/app.js');
const realConsole = console;

// 每次加载注入唯一 nonce，确保拿到全新的模块实例（独立的注册 Map）。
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

test('契约：app.js initPage 中 9 个页面函数分支统一走 runPageInitializer（inspection-report 已迁 module，其 initInspectionPage 模块私有）', () => {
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

test('契约：inspection-report 单 module 顶层注册且 10 处 onclick/onchange 函数均挂 window 桥', async () => {
    const htmlPath = path.join(__dirname, '../../main/resources/templates/pages/inspection-report.html');
    const sharedDir = path.join(__dirname, '../../main/resources/static/js/shared');
    const html = fs.readFileSync(htmlPath, 'utf8');
    const scripts = [...html.matchAll(/<script([^>]*)>([\s\S]*?)<\/script>/g)];
    assert.equal(scripts.length, 1, 'inspection-report 只应保留一个 module script');
    assert.match(scripts[0][1], /type="module"/);
    assert.ok(!/<script(?![^>]*type="module")/.test(html), '不应残留经典 script');

    const toDataUrl = src => 'data:text/javascript;base64,' + Buffer.from(src).toString('base64');
    const registryUrl = toDataUrl(
        fs.readFileSync(path.join(sharedDir, 'page-registry.js'), 'utf8') + '\n// nonce=' + (++nonce));
    const feedbackUrl = toDataUrl(fs.readFileSync(path.join(sharedDir, 'feedback.js'), 'utf8'));
    const sharedUrls = {
        'cluster-context.js': toDataUrl(fs.readFileSync(path.join(sharedDir, 'cluster-context.js'), 'utf8')),
        'http-request.js': toDataUrl(
            fs.readFileSync(path.join(sharedDir, 'http-request.js'), 'utf8')
                .replace("'./feedback.js'", JSON.stringify(feedbackUrl))),
        'dom-utils.js': toDataUrl(
            fs.readFileSync(path.join(sharedDir, 'dom-utils.js'), 'utf8')
                .replace("'./feedback.js'", JSON.stringify(feedbackUrl))),
        'feedback.js': feedbackUrl,
        'table-utils.js': toDataUrl(fs.readFileSync(path.join(sharedDir, 'table-utils.js'), 'utf8')),
        'page-registry.js': registryUrl
    };
    const moduleSrc = scripts[0][2]
        .replace(/from '\/js\/shared\/([^']+)'/g, (_, name) => `from '${sharedUrls[name]}'`)
        + '\n// nonce=' + (++nonce);

    freshGlobals();
    await import(toDataUrl(moduleSrc));
    const registry = await import(registryUrl);
    const init = registry.getPageInitializer('inspection-report');
    assert.equal(init instanceof Function, true);
    assert.equal(init.name, 'initInspectionPage');
    assert.equal(globalThis.window.initInspectionPage, undefined, '初始化入口不再依赖 window.initInspectionPage');

    const handlers = [...html.matchAll(/on(?:click|change|input)="([A-Za-z_$][\w$]*)\(/g)].map(m => m[1]);
    assert.equal(handlers.length, 10);
    assert.equal(new Set(handlers).size, 9);
    for (const name of new Set(handlers)) {
        assert.equal(typeof globalThis.window[name], 'function', 'window 桥缺失: ' + name);
    }
});

test('契约：consumption-stat 单 module 顶层注册且 25 处内联 handler 所需 17 个函数均挂 window 桥', async () => {
    const htmlPath = path.join(__dirname, '../../main/resources/templates/pages/consumption-stat.html');
    const sharedDir = path.join(__dirname, '../../main/resources/static/js/shared');
    const html = fs.readFileSync(htmlPath, 'utf8');
    const scripts = [...html.matchAll(/<script([^>]*)>([\s\S]*?)<\/script>/g)];
    assert.equal(scripts.length, 1, 'consumption-stat 只应保留一个 module script');
    assert.match(scripts[0][1], /type="module"/);
    assert.ok(!/<script(?![^>]*type="module")/.test(html), '不应残留经典 script');

    const toDataUrl = src => 'data:text/javascript;base64,' + Buffer.from(src).toString('base64');
    const registryUrl = toDataUrl(
        fs.readFileSync(path.join(sharedDir, 'page-registry.js'), 'utf8') + '\n// nonce=' + (++nonce));
    const feedbackUrl = toDataUrl(fs.readFileSync(path.join(sharedDir, 'feedback.js'), 'utf8'));
    const sharedUrls = {
        'cluster-context.js': toDataUrl(fs.readFileSync(path.join(sharedDir, 'cluster-context.js'), 'utf8')),
        'http-request.js': toDataUrl(
            fs.readFileSync(path.join(sharedDir, 'http-request.js'), 'utf8')
                .replace("'./feedback.js'", JSON.stringify(feedbackUrl))),
        'dom-utils.js': toDataUrl(
            fs.readFileSync(path.join(sharedDir, 'dom-utils.js'), 'utf8')
                .replace("'./feedback.js'", JSON.stringify(feedbackUrl))),
        'feedback.js': feedbackUrl,
        'table-utils.js': toDataUrl(fs.readFileSync(path.join(sharedDir, 'table-utils.js'), 'utf8')),
        'page-registry.js': registryUrl
    };
    const moduleSrc = scripts[0][2]
        .replace(/from '\/js\/shared\/([^']+)'/g, (_, name) => `from '${sharedUrls[name]}'`)
        + '\n// nonce=' + (++nonce);

    freshGlobals();
    await import(toDataUrl(moduleSrc));
    const registry = await import(registryUrl);
    const init = registry.getPageInitializer('consumption-stat');
    assert.equal(init instanceof Function, true);
    assert.equal(init.name, 'initConsumptionStatPage');
    assert.equal(globalThis.window.initConsumptionStatPage, undefined, '初始化入口不再依赖 window.initConsumptionStatPage');

    // handler 正则须含 input，才能覆盖 :166 的 renderCsTopicPicker（否则只数到 24/16）
    const handlers = [...html.matchAll(/on(?:click|change|input)="([A-Za-z_$][\w$]*)\(/g)].map(m => m[1]);
    assert.equal(handlers.length, 25);
    assert.equal(new Set(handlers).size, 17);
    for (const name of new Set(handlers)) {
        assert.equal(typeof globalThis.window[name], 'function', 'window 桥缺失: ' + name);
    }

    // 7 处 currentCluster 裸变量已改为函数调用（排除 import 行）
    const body = moduleSrc.split('\n').filter(l => !/^\s*import\b/.test(l)).join('\n');
    assert.ok(!/\bcurrentCluster\b(?!\s*\()/.test(body), 'currentCluster 必须以 currentCluster() 形式调用');
    // 引号转义缺陷已修复：改用 JSON.stringify，不再用脆弱的单引号 replace
    assert.ok(!/replace\(\/'\//.test(moduleSrc), '不应残留脆弱的单引号 replace 转义');
    assert.ok(moduleSrc.includes('JSON.stringify'), 'onchange 字符串应改用 JSON.stringify 安全嵌入');
});

test('契约：compat.js 挂载 dom-utils 且不覆盖 app.js 全局符号；app.js 旧工具函数仍保留', async () => {
    const compatPath = path.join(__dirname, '../../main/resources/static/js/shared/compat.js');
    const sharedDir = path.join(__dirname, '../../main/resources/static/js/shared');
    const toDataUrl = src => 'data:text/javascript;base64,' + Buffer.from(src).toString('base64');
    const feedbackUrl = toDataUrl(fs.readFileSync(path.join(sharedDir, 'feedback.js'), 'utf8'));
    const compatSrc = fs.readFileSync(compatPath, 'utf8')
        .replace(/from '\.\/([^']+)'/g, (_, name) => {
            const src = fs.readFileSync(path.join(sharedDir, name), 'utf8')
                .replace("'./feedback.js'", JSON.stringify(feedbackUrl));
            return `from '${toDataUrl(src)}'`;
        })
        + '\n// nonce=' + (++nonce);

    freshGlobals();
    await import(toDataUrl(compatSrc));
    const ns = globalThis.window.kafkamonitor;
    for (const fn of ['showToast', 'escapeHtml', 'fmtTime', 'formatNumber', 'confirmAction', 'state',
        'showLoading', 'hideLoading', 'showDetailModal']) {
        assert.equal(typeof ns[fn], 'function', 'window.kafkamonitor 缺少 ' + fn);
    }
    // 唯一显式全局挂载：window.showToast 指向 feedback.showToast，供 app.js 经典脚本委托
    assert.equal(globalThis.window.showToast, ns.showToast);
    for (const fn of ['escapeHtml', 'fmtTime', 'formatNumber', 'confirmAction', 'state']) {
        assert.equal(globalThis.window[fn], undefined, 'compat 不应覆盖全局 ' + fn);
    }
    assert.equal(typeof ns.pageRegistry.registerPageInitializer, 'function');

    const appSrc = fs.readFileSync(APP_PATH, 'utf8');
    for (const fn of ['formatNumber', 'escapeHtml', 'fmtTime', 'showToast', 'fetchWithTimeout']) {
        assert.ok(new RegExp('function ' + fn + '\\s*\\(').test(appSrc), 'app.js 旧函数暂不删除: ' + fn);
    }
});
