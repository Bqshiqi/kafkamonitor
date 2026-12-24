// node --test 单元测试：action-delegate.js（data: URL 加载 ESM + document stub，无 npm 依赖）
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { toDataUrl, loadSharedModule } = require('./helpers/esm-loader');

const SHARED_DIR = path.join(__dirname, '../../main/resources/static/js/shared');
const MODULE_PATH = path.join(SHARED_DIR, 'action-delegate.js');
const APP_PATH = path.join(__dirname, '../../main/resources/static/js/app.js');
const REBALANCE_PATH = path.join(__dirname, '../../main/resources/templates/pages/rebalance.html');
const COMPAT_PATH = path.join(SHARED_DIR, 'compat.js');
const realConsole = console;

function loadModule() {
    return loadSharedModule(MODULE_PATH, { nonce: true });
}

function freshGlobals() {
    const warns = [];
    const errors = [];
    globalThis.window = {};
    globalThis.document = createDocumentStub();
    globalThis.console = {
        ...realConsole,
        warn: (...a) => { warns.push(a); },
        error: (...a) => { errors.push(a); }
    };
    return { warns, errors };
}

function createElement(tag) {
    const el = {
        tagName: String(tag).toUpperCase(),
        children: [],
        attributes: {},
        dataset: {},
        parentNode: null,
        listeners: {},
        classList: {
            _set: new Set(),
            add(c) { this._set.add(c); },
            remove(c) { this._set.delete(c); },
            contains(c) { return this._set.has(c); }
        },
        setAttribute(k, v) {
            this.attributes[k] = String(v);
            if (k.startsWith('data-')) {
                this.dataset[k.slice(5).replace(/-([a-z])/g, (_, c) => c.toUpperCase())] = String(v);
            }
        },
        getAttribute(k) { return this.attributes[k]; },
        appendChild(child) { this.children.push(child); child.parentNode = this; return child; },
        addEventListener(type, fn) { (this.listeners[type] = this.listeners[type] || []).push(fn); },
        closest(selector) {
            let node = this;
            while (node) {
                if (selector === '[data-action]' && node.attributes['data-action'] !== undefined) return node;
                node = node.parentNode;
            }
            return null;
        }
    };
    return el;
}

function createDocumentStub() {
    return {
        listeners: {},
        addEventListener(type, fn) { (this.listeners[type] = this.listeners[type] || []).push(fn); },
        removeEventListener(type, fn) {
            const list = this.listeners[type] || [];
            const i = list.indexOf(fn);
            if (i >= 0) list.splice(i, 1);
        },
        dispatch(type, event = {}) {
            (this.listeners[type] || []).slice().forEach(fn => fn({ type, target: this, ...event }));
        }
    };
}

function actionButton(action, data = {}) {
    const btn = createElement('button');
    btn.setAttribute('data-action', action);
    Object.entries(data).forEach(([key, value]) => {
        btn.setAttribute('data-' + key.replace(/[A-Z]/g, c => '-' + c.toLowerCase()), value);
    });
    return btn;
}

test('installActionDelegate 幂等且监听 click/change/input', async () => {
    freshGlobals();
    const m = await loadModule();
    assert.equal(m.installActionDelegate(), true);
    assert.equal(m.installActionDelegate(), true, '重复安装不应叠加监听');
    for (const type of ['click', 'change', 'input']) {
        assert.equal(globalThis.document.listeners[type].length, 1);
    }
    globalThis.document = null;
    assert.equal(m.installActionDelegate(), false, '无 document 时优雅返回 false');
});

test('window 函数懒解析并调用，dataset 字符串参数原样透传且 this 为元素', async () => {
    freshGlobals();
    const m = await loadModule();
    m.installActionDelegate();

    const calls = [];
    globalThis.window.viewTopicDetail = function (name, event) {
        calls.push({ name, event, self: this });
    };
    const btn = actionButton('viewTopicDetail', { name: 'orders.v1' });
    const event = { target: btn };
    globalThis.document.dispatch('click', event);

    assert.equal(calls.length, 1);
    assert.equal(calls[0].name, 'orders.v1');
    assert.equal(calls[0].event.type, 'click');
    assert.equal(calls[0].event.target, btn);
    assert.equal(calls[0].self, btn);

    // window 函数被替换时生效（不缓存解析结果）
    globalThis.window.viewTopicDetail = function (name) { calls.push({ name, replaced: true }); };
    globalThis.document.dispatch('click', { target: btn });
    assert.equal(calls[1].replaced, true);
    assert.equal(calls[1].name, 'orders.v1');

    // groupId 同样通过 data-group-id 传入
    let gid = null;
    globalThis.window.viewGroupStats = g => { gid = g; };
    globalThis.document.dispatch('click', { target: actionButton('viewGroupStats', { groupId: 'g-1' }) });
    assert.equal(gid, 'g-1');
});

test('含单引号/双引号的 name 通过 data-name 属性安全传递，不被截断', async () => {
    freshGlobals();
    const m = await loadModule();
    m.installActionDelegate();
    const raw = `topic' with "quotes" & <tag>`;
    let received = null;
    globalThis.window.deleteTopic = name => { received = name; };
    globalThis.document.dispatch('click', { target: actionButton('deleteTopic', { name: raw }) });
    assert.equal(received, raw, '浏览器解码后的完整字符串应原样传入，不进入 JS 字面量');
});

test('多参：name + count 经 Number() 转换', async () => {
    freshGlobals();
    const m = await loadModule();
    m.installActionDelegate();
    let args = null;
    globalThis.window.openPartitionModal = (name, count) => { args = [name, count]; };
    globalThis.document.dispatch('click', {
        target: actionButton('openPartitionModal', { name: 'orders', count: '12' })
    });
    assert.deepEqual(args, ['orders', 12]);
});

test('this→元素：子元素触发时传最近的 data-action 按钮，与内联 onclick(this, ...) 等价', async () => {
    freshGlobals();
    const m = await loadModule();
    m.installActionDelegate();
    let received = null;
    globalThis.window.toggleConsumerGroupDetail = function (button, groupId) {
        button.classList.add('expanded');
        received = { button, groupId, self: this };
    };
    const btn = actionButton('toggleConsumerGroupDetail', { groupId: 'grp"1' });
    const icon = createElement('i');
    btn.appendChild(icon);
    globalThis.document.dispatch('click', { target: icon });
    assert.equal(received.button, btn, '第一参数必须是 button，而非内部 <i>');
    assert.equal(received.groupId, 'grp"1');
    assert.equal(received.self, btn);
    assert.equal(btn.classList.contains('expanded'), true);
});

test('change / input 事件同样走单一分发；未注册函数仅 console.warn 不抛错', async () => {
    const g = freshGlobals();
    const m = await loadModule();
    m.installActionDelegate();
    let hit = 0;
    globalThis.window.onFilterChanged = () => { hit++; };
    for (const type of ['change', 'input']) {
        globalThis.document.dispatch(type, { target: actionButton('onFilterChanged', { name: 'x' }) });
    }
    assert.equal(hit, 2);

    let threw = false;
    try {
        globalThis.document.dispatch('click', { target: actionButton('notRegistered', { name: 'x' }) });
    } catch (e) {
        threw = true;
    }
    assert.equal(threw, false);
    assert.ok(g.warns.some(w => String(w[0]).includes('未找到动作函数: notRegistered')));
});

test('registerAction 显式注册优先，非法入参告警', async () => {
    const g = freshGlobals();
    const m = await loadModule();
    m.installActionDelegate();
    let hit = 'none';
    m.registerAction('selectGroup', () => { hit = 'explicit'; });
    globalThis.window.selectGroup = () => { hit = 'window'; };
    globalThis.document.dispatch('click', { target: actionButton('selectGroup', { groupId: 'g2' }) });
    assert.equal(hit, 'explicit');
    assert.equal(m.resolveAction('selectGroup') instanceof Function, true);
    assert.equal(m.resolveAction('missing'), null);

    m.registerAction('', () => {});
    m.registerAction('bad', null);
    assert.ok(g.warns.length >= 2);
});

test('契约：10 处高风险 data-action 就位且无 onclick 残留，compat 引入委托', () => {
    const app = fs.readFileSync(APP_PATH, 'utf8');
    const rebalance = fs.readFileSync(REBALANCE_PATH, 'utf8');
    const compat = fs.readFileSync(COMPAT_PATH, 'utf8');
    const delegate = fs.readFileSync(MODULE_PATH, 'utf8');
    const expected = [
        'viewTopicDetail', 'openTopicConfigModal', 'openPartitionModal', 'deleteTopic',
        'editConfigFromDetail', 'viewGroupStats', 'toggleConsumerGroupDetail',
        'openResetOffsetModal', 'deleteConsumerGroup', 'selectGroup'
    ];
    const foundApp = [...app.matchAll(/data-action="([^"]+)"/g)].map(m => m[1]);
    const foundRebalance = [...rebalance.matchAll(/data-action="([^"]+)"/g)].map(m => m[1]);
    assert.deepEqual(foundApp, expected.slice(0, 9), 'app.js 9 处 data-action');
    assert.deepEqual(foundRebalance, [expected[9]], 'rebalance.html 1 处 data-action');
    for (const name of expected) {
        const escaped = name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
        assert.equal(new RegExp('onclick="' + escaped + '\\(').test(app + rebalance), false,
            '不应残留 onclick: ' + name);
    }
    assert.match(compat, /import \{ installActionDelegate \} from '\.\/action-delegate\.js'/);
    assert.match(compat, /installActionDelegate\(\);/);
    assert.match(delegate, /\.dataset/);
    assert.match(delegate, /closest\('\[data-action\]'\)/);
});

test('ADR 0043：10 处新动作声明式分派，单引号/反斜杠完整透传、element 与数值参数还原', async () => {
    freshGlobals();
    const m = await loadModule();
    m.installActionDelegate();
    const tricky = `c'name\\x" & <tag>`;
    const calls = {};

    const spec = [
        ['deleteCluster', { id: '42', name: tricky }, (...a) => { calls.deleteCluster = a; }],
        ['viewTopicProducers', { name: tricky }, name => { calls.viewTopicProducers = name; }],
        ['toggleConnectorDetail', { name: tricky }, (btn, name) => { calls.toggleConnectorDetail = [btn, name]; }],
        ['openUpdateConfigModal', { name: tricky }, name => { calls.openUpdateConfigModal = name; }],
        ['resumeConnector', { name: tricky }, name => { calls.resumeConnector = name; }],
        ['pauseConnector', { name: tricky }, name => { calls.pauseConnector = name; }],
        ['restartConnector', { name: tricky }, name => { calls.restartConnector = name; }],
        ['deleteConnector', { name: tricky }, name => { calls.deleteConnector = name; }],
        ['restartConnectorTask', { name: tricky, count: '3' }, (name, taskId) => { calls.restartConnectorTask = [name, taskId]; }],
        ['testConnectInstance', { name: tricky }, name => { calls.testConnectInstance = name; }]
    ];
    for (const [action, data, fn] of spec) globalThis.window[action] = fn;

    for (const [action, data] of spec) {
        const btn = actionButton(action, data);
        globalThis.document.dispatch('click', { target: btn });
    }

    assert.deepEqual(calls.deleteCluster.slice(0, 2), [42, tricky]);
    assert.equal(calls.viewTopicProducers, tricky);
    assert.equal(calls.toggleConnectorDetail[0].getAttribute('data-action'), 'toggleConnectorDetail');
    assert.equal(calls.toggleConnectorDetail[1], tricky);
    for (const key of ['openUpdateConfigModal', 'resumeConnector', 'pauseConnector', 'restartConnector', 'deleteConnector', 'testConnectInstance']) {
        assert.equal(calls[key], tricky, key + ' 特殊字符原样透传');
    }
    assert.deepEqual(calls.restartConnectorTask, [tricky, 3]);
});

test('ADR 0066：模板剩余动作的数值 id / flag / element+name / 纯 element 参数签名', async () => {
    freshGlobals();
    const m = await loadModule();
    m.installActionDelegate();
    const calls = {};
    const idActions = [
        'cancelSilence', 'openSilenceModal', 'openRuleModal', 'deleteRule', 'testChannel',
        'openChannelModal', 'deleteChannel', 'markEventRead', 'resolveEvent', 'deleteRole',
        'unlockUser', 'openUserModal', 'openResetPwd', 'deleteUser', 'deleteAclRow',
        'viewInspectionReport', 'exportInspectionReport', 'deleteInspectionReport'
    ];
    for (const action of idActions) {
        globalThis.window[action] = (...a) => { calls[action] = a; };
        globalThis.document.dispatch('click', { target: actionButton(action, { id: '42' }) });
        assert.equal(calls[action][0], 42, action + ' 的 id 应为数值');
        assert.equal(calls[action][1].type, 'click', action + ' 末参为原生 event');
    }

    globalThis.window.openRoleModal = (...a) => { calls.openRoleModal = a; };
    globalThis.document.dispatch('click', {
        target: actionButton('openRoleModal', { id: '7', flag: '1' })
    });
    assert.deepEqual(calls.openRoleModal.slice(0, 2), [7, true]);
    globalThis.document.dispatch('click', { target: actionButton('openRoleModal', { id: '7' }) });
    assert.deepEqual(calls.openRoleModal.slice(0, 2), [7, undefined], '未带 flag 与原 openRoleModal(id) 等价');

    globalThis.window.csGroupSelectAll = (...a) => { calls.csGroupSelectAll = a; };
    globalThis.document.dispatch('click', { target: actionButton('csGroupSelectAll', { flag: '1' }) });
    assert.equal(calls.csGroupSelectAll[0], true);
    globalThis.document.dispatch('click', { target: actionButton('csGroupSelectAll', { flag: '0' }) });
    assert.equal(calls.csGroupSelectAll[0], false);

    const tricky = `g'roup" & <tag>`;
    const elementSpec = [
        ['csToggleGroup', (el, name, event) => { calls.csToggleGroup = [el, name, event]; }],
        ['toggleCsTopic', (el, name, event) => { calls.toggleCsTopic = [el, name, event]; }]
    ];
    for (const [action, fn] of elementSpec) {
        globalThis.window[action] = fn;
        const el = actionButton(action, { name: tricky });
        el.checked = true;
        globalThis.document.dispatch('change', { target: el });
        assert.equal(calls[action][0], el, action + ' 首参等价内联 onchange 的 this');
        assert.equal(calls[action][1], tricky, action + ' 的 data-name 特殊字符完整透传');
        assert.equal(calls[action][2].type, 'change', action + ' 末参为原生 change event');
    }

    let received = null;
    globalThis.window.insToggleDir = function (sel, event) { received = { sel, event, self: this }; };
    const sel = actionButton('insToggleDir');
    globalThis.document.dispatch('change', { target: sel });
    assert.equal(received.sel, sel);
    assert.equal(received.self, sel);
    assert.equal(received.event.type, 'change');

    // 原生 change 语义：click 不应重复分派这三个动作
    const before = { csToggleGroup: calls.csToggleGroup, toggleCsTopic: calls.toggleCsTopic };
    globalThis.window.insToggleDir = () => { throw new Error('insToggleDir 不应响应 click'); };
    globalThis.document.dispatch('click', { target: actionButton('csToggleGroup', { name: tricky }) });
    globalThis.document.dispatch('click', { target: actionButton('toggleCsTopic', { name: tricky }) });
    globalThis.document.dispatch('click', { target: actionButton('insToggleDir') });
    assert.equal(calls.csToggleGroup, before.csToggleGroup);
    assert.equal(calls.toggleCsTopic, before.toggleCsTopic);
});

test('契约：6 个模板无动态内联事件拼接，新动作均在 ACTION_PARAMS 声明', () => {
    const pages = [
        'consumption-stat.html', 'alerts.html', 'roles.html', 'users.html',
        'acl.html', 'inspection-report.html'
    ].map(f => [f, fs.readFileSync(path.join(
        __dirname, '../../main/resources/templates/pages', f), 'utf8')]);
    const delegate = fs.readFileSync(MODULE_PATH, 'utf8');
    const newActions = [
        'cancelSilence', 'openSilenceModal', 'openRuleModal', 'deleteRule', 'testChannel',
        'openChannelModal', 'deleteChannel', 'markEventRead', 'resolveEvent', 'openRoleModal',
        'deleteRole', 'unlockUser', 'openUserModal', 'openResetPwd', 'deleteUser',
        'deleteAclRow', 'viewInspectionReport', 'exportInspectionReport',
        'deleteInspectionReport', 'insToggleDir', 'csToggleGroup', 'toggleCsTopic',
        'csGroupSelectAll'
    ];
    for (const name of newActions) {
        assert.ok(delegate.includes(name + ':'), 'ACTION_PARAMS 缺少动作: ' + name);
    }
    for (const [file, src] of pages) {
        for (const line of src.split('\n')) {
            assert.equal(/(onclick|onchange)=/.test(line) && /\+/.test(line), false,
                file + ' 不应残留动态字符串内联事件: ' + line.trim());
        }
        assert.match(src, /actionAttrs\(/);
    }
    assert.equal(/csJsArg/.test(pages[0][1]), false, '自建 csJsArg 已移除');
});

test('契约：app.js 无 escapeHtml 动态 onclick 残留，10 处声明式 actionAttrs 就位', () => {
    const app = fs.readFileSync(APP_PATH, 'utf8');
    const delegate = fs.readFileSync(MODULE_PATH, 'utf8');
    const utils = fs.readFileSync(path.join(SHARED_DIR, 'dom-utils.js'), 'utf8');
    assert.equal(/onclick="[^"]*escapeHtml\(/.test(app), false, '不应残留 escapeHtml 拼接的 JS 字面量 onclick');
    const actions = [
        'deleteCluster', 'viewTopicProducers', 'toggleConnectorDetail', 'openUpdateConfigModal',
        'resumeConnector', 'pauseConnector', 'restartConnector', 'deleteConnector',
        'restartConnectorTask', 'testConnectInstance'
    ];
    for (const name of actions) {
        assert.ok(app.includes("actionAttrs('" + name + "'"), '缺少声明式动作: ' + name);
        assert.ok(delegate.includes(name + ':'), 'ACTION_PARAMS 缺少动作: ' + name);
    }
    assert.match(utils, /export function escapeAttr/);
    assert.match(utils, /export function actionAttrs/);
    assert.match(app, /function escapeAttr\(/);
    assert.match(app, /function actionAttrs\(/);
});

test('契约：data-* 属性位不再用 escapeHtml，收口到 escapeAttr/actionAttrs', async () => {
    const app = fs.readFileSync(APP_PATH, 'utf8');
    const rebalance = fs.readFileSync(REBALANCE_PATH, 'utf8');
    const delegate = fs.readFileSync(MODULE_PATH, 'utf8');
    const attrPattern = /data-[a-z-]*\s*=\s*["'][^"']*escapeHtml\(/;
    assert.equal(attrPattern.test(app), false, 'app.js 不应残留 data-* 属性位 escapeHtml');
    assert.equal(attrPattern.test(rebalance), false, 'rebalance.html 不应残留 data-* 属性位 escapeHtml');
    assert.equal(/setAttribute\(\s*['"]data-[^'"]+['"]\s*,\s*escapeHtml\(/.test(app), false,
        'setAttribute 属性位也不应残留 escapeHtml');

    const actions = [
        ['viewTopicDetail', 'data-name'], ['openTopicConfigModal', 'data-name'],
        ['openPartitionModal', 'data-name'], ['deleteTopic', 'data-name'],
        ['editConfigFromDetail', 'data-name'], ['viewGroupStats', 'data-group-id'],
        ['toggleConsumerGroupDetail', 'data-group-id'], ['openResetOffsetModal', 'data-group-id'],
        ['deleteConsumerGroup', 'data-group-id'], ['selectGroup', 'data-group-id']
    ];
    for (const [action, attr] of actions) {
        assert.ok(delegate.includes(action + ':'), 'ACTION_PARAMS 缺少动作: ' + action);
        const line = [app, rebalance]
            .flatMap(src => src.split('\n'))
            .find(l => l.includes('data-action="' + action + '"') && l.includes(attr + '="'));
        assert.ok(line, '缺少 data-action 按钮: ' + action);
        const escapedAttr = line.includes(attr + '="${escapeAttr(')
            || line.includes(attr + '="\' + escapeAttr(')
            || line.includes('actionAttrs(' + JSON.stringify(action));
        assert.ok(escapedAttr, action + ' 属性位应走 escapeAttr/actionAttrs: ' + line.trim());
    }
    // 文本节点仍用 escapeHtml，DOM 结构与传参不变
    assert.match(app, /<span class="topic-name">\$\{escapeHtml\(topic\.name\)\}<\/span>/);
    assert.match(app, /<span class="group-id">\$\{escapeHtml\(group\.groupId\)\}<\/span>/);
    assert.match(rebalance, /<td class="group-id">' \+ escapeHtml\(g\.groupId\) \+ '<\/td>/);

    const domUtilsSrc = fs.readFileSync(path.join(SHARED_DIR, 'dom-utils.js'), 'utf8');
    const domUtils = await import(toDataUrl(
        domUtilsSrc.replace("'./feedback.js'", "'data:text/javascript,export function showToast(){}'")));
    const raw = `a"b'c<d>&`;
    const escaped = domUtils.escapeAttr(raw);
    assert.equal(escaped, 'a&quot;b&#39;c&lt;d&gt;&amp;');
    assert.equal(escaped.includes('"'), false, '属性值不会截断双引号包裹的属性');
});
