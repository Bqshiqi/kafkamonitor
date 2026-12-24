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

test('契约：app.js initPage 双轨已消除，所有页面入口统一走 runPageInitializer', () => {
    const src = fs.readFileSync(APP_PATH, 'utf8');
    const start = src.indexOf('async function initPage()');
    const end = src.indexOf('/** 把 app.js 自身 10 个页面初始化入口');
    assert.ok(start >= 0 && end > start, '应能定位 initPage 函数体');
    const initPage = src.slice(start, end);

    const pageFns = [
        'loadAcls', 'loadAlerts', 'loadBrokerHealth', 'loadRebalance',
        'initInspectionPage', 'initConsumptionStatPage', 'loadUsers',
        'loadRoles', 'loadAuditLogs',
        'loadClusterConfigs', 'loadTopics', 'loadConsumerGroups', 'loadPerformanceMetrics',
        'loadTopicSelects', 'loadProducers', 'loadMonitorCharts', 'loadConnectors', 'initClusterTabs'
    ];
    for (const fn of pageFns) {
        assert.ok(
            !new RegExp('\\b' + fn + '\\s*\\(').test(initPage),
            'initPage 不应再直接调用全局函数 ' + fn);
    }
    assert.match(initPage, /runPageInitializer\(pageKey\)/);
    assert.match(initPage, /loadPortalClusters\(\)/);
    assert.ok(!/path\.includes\('\/page\//.test(initPage), 'initPage 不应残留路径分支分发');
});

test('契约：app.js 10 个入口在 DOMContentLoaded 内注册，保留页内副作用并消除路径顺序陷阱', () => {
    const src = fs.readFileSync(APP_PATH, 'utf8');
    const regStart = src.indexOf('function registerAppPageInitializers()');
    const domStart = src.indexOf('// 页面加载时自动初始化');
    assert.ok(regStart >= 0 && domStart > regStart, '应能定位注册函数与 DOMContentLoaded 处理器');
    const reg = src.slice(regStart, domStart);
    const dom = src.slice(domStart, domStart + 260);

    const keys = ['cluster-config', 'topics', 'consumers', 'performance', 'messages',
        'producers', 'producer', 'monitor', 'connect', 'overview'];
    for (const key of keys) {
        assert.ok(reg.includes("register('" + key + "'"), '缺少 app.js 入口注册: ' + key);
    }
    assert.match(reg, /loadPerformanceMetrics\(\);[\s\S]*?togglePerfAutoRefresh\(true\)/);
    assert.match(reg, /loadProducers\(\);[\s\S]*?toggleProducerAutoRefresh\(true\)/);
    assert.match(reg, /register\('overview', initClusterTabs\)/);
    assert.match(dom, /registerAppPageInitializers\(\);\s*initPage\(\);/);
    assert.ok(!/path\.includes\('\/page\/producers'\)|path\.endsWith\('\/page\/acl'\)/.test(src),
        'producers/producer 与 acl/alerts 的路径顺序陷阱应已消除');
});

test('契约：app.js 四个全局工具函数体薄委托 window.kafkamonitor.*', () => {
    const src = fs.readFileSync(APP_PATH, 'utf8');
    const delegates = {
        formatNumber: 'window.kafkamonitor.formatNumber(num)',
        escapeHtml: 'window.kafkamonitor.escapeHtml(str)',
        fmtTime: 'window.kafkamonitor.fmtTime(t)',
        fetchWithTimeout: 'window.kafkamonitor.fetchWithTimeout(url, options, timeoutMs)'
    };
    for (const [fn, call] of Object.entries(delegates)) {
        const m = src.match(new RegExp('function ' + fn + '\\s*\\([^)]*\\)\\s*\\{([\\s\\S]*?)\\n\\}'));
        assert.ok(m, 'app.js 应保留全局函数 ' + fn);
        assert.ok(m[1].includes('return ' + call), fn + ' 应薄委托到 ' + call);
        assert.ok(!/AbortController|createElement|replace\(/.test(m[1]), fn + ' 不应保留旧实现');
    }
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
        'chart-utils.js': toDataUrl(fs.readFileSync(path.join(sharedDir, 'chart-utils.js'), 'utf8')),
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
    assert.equal(handlers.length, 6, '动态 onclick/onchange 已收口，仅剩 6 处静态内联 handler');
    // ADR 0066：4 个动作改走 data-action，window 桥仍需保留供委托懒解析
    const bridged = new Set([...handlers, 'viewInspectionReport', 'exportInspectionReport',
        'deleteInspectionReport', 'insToggleDir']);
    assert.equal(bridged.size, 9);
    for (const name of bridged) {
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
        'chart-utils.js': toDataUrl(fs.readFileSync(path.join(sharedDir, 'chart-utils.js'), 'utf8')),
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
    assert.equal(handlers.length, 21, '4 处动态内联 handler 已收口到 data-action');
    // ADR 0066：3 个动作改走 data-action，window 桥仍需保留供委托懒解析
    const bridged = new Set([...handlers, 'csGroupSelectAll', 'csToggleGroup', 'toggleCsTopic']);
    assert.equal(bridged.size, 17);
    for (const name of bridged) {
        assert.equal(typeof globalThis.window[name], 'function', 'window 桥缺失: ' + name);
    }

    // 7 处 currentCluster 裸变量已改为函数调用（排除 import 行）
    const body = moduleSrc.split('\n').filter(l => !/^\s*import\b/.test(l)).join('\n');
    assert.ok(!/\bcurrentCluster\b(?!\s*\()/.test(body), 'currentCluster 必须以 currentCluster() 形式调用');
    // 引号转义缺陷已修复：ADR 0066 改用 actionAttrs + data-*，不再自建 JS 字面量转义
    assert.ok(!/replace\(\/'\//.test(moduleSrc), '不应残留脆弱的单引号 replace 转义');
    assert.ok(!/csJsArg/.test(moduleSrc), '不应残留自建 csJsArg');
    assert.ok(moduleSrc.includes("actionAttrs('csToggleGroup'"), 'csToggleGroup 应声明式分派');
    assert.ok(moduleSrc.includes("actionAttrs('toggleCsTopic'"), 'toggleCsTopic 应声明式分派');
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
    for (const fn of ['showToast', 'escapeHtml', 'fmtTime', 'formatNumber', 'formatCompact',
        'fetchWithTimeout', 'confirmAction', 'state', 'showLoading', 'hideLoading', 'showDetailModal']) {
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
