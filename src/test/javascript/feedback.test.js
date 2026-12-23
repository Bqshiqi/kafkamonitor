// node --test 单元测试：feedback.js（用 data: URL 加载 ESM，document stub + 虚拟时钟，无 npm 依赖）
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const FEEDBACK_PATH = path.join(
    __dirname, '../../main/resources/static/js/shared/feedback.js');
const DOM_UTILS_PATH = path.join(
    __dirname, '../../main/resources/static/js/shared/dom-utils.js');

function toDataUrl(src) {
    return 'data:text/javascript;base64,' + Buffer.from(src).toString('base64');
}

function loadModule(filePath) {
    const src = fs.readFileSync(filePath, 'utf8');
    return import(toDataUrl(src));
}

function createElement(tag) {
    const el = {
        tagName: String(tag).toUpperCase(),
        children: [],
        className: '',
        style: {},
        attributes: {},
        listeners: {},
        parentNode: null,
        _textContent: '',
        _innerHTML: '',
        setAttribute(k, v) { this.attributes[k] = String(v); },
        getAttribute(k) { return this.attributes[k]; },
        addEventListener(type, fn) {
            (this.listeners[type] = this.listeners[type] || []).push(fn);
        },
        removeEventListener(type, fn) {
            const list = this.listeners[type] || [];
            const i = list.indexOf(fn);
            if (i >= 0) list.splice(i, 1);
        },
        dispatch(type, event = {}) {
            (this.listeners[type] || []).slice().forEach(fn => fn({ target: this, ...event }));
        },
        appendChild(child) {
            this.children.push(child);
            child.parentNode = this;
            return child;
        },
        append(...items) { items.forEach(i => this.appendChild(i)); },
        remove() {
            if (this.parentNode) {
                const i = this.parentNode.children.indexOf(this);
                if (i >= 0) this.parentNode.children.splice(i, 1);
                this.parentNode = null;
            }
        },
        focus() { globalThis.document.activeElement = this; },
        classList: {
            _set: new Set(),
            add(c) { this._set.add(c); },
            remove(c) { this._set.delete(c); },
            contains(c) { return this._set.has(c); }
        }
    };
    Object.defineProperty(el, 'textContent', {
        get() {
            return this.children.length
                ? this.children.map(c => c.textContent).join('')
                : this._textContent;
        },
        set(v) { this._textContent = String(v); this.children = []; }
    });
    Object.defineProperty(el, 'innerHTML', {
        get() { return this._innerHTML; },
        set(v) { this._innerHTML = String(v); }
    });
    return el;
}

function installDocumentStub() {
    const body = createElement('body');
    const toastContainer = createElement('div');
    toastContainer.setAttribute('id', 'toastContainer');
    body.appendChild(toastContainer);
    globalThis.document = {
        body,
        activeElement: null,
        createElement,
        getElementById(id) {
            const walk = node => {
                if (node.getAttribute('id') === id) return node;
                for (const child of node.children) {
                    const hit = walk(child);
                    if (hit) return hit;
                }
                return null;
            };
            return walk(body);
        },
        addEventListener(type, fn) {
            (this.listeners[type] = this.listeners[type] || []).push(fn);
        },
        removeEventListener(type, fn) {
            const list = this.listeners[type] || [];
            const i = list.indexOf(fn);
            if (i >= 0) list.splice(i, 1);
        },
        dispatch(type, event = {}) {
            (this.listeners[type] || []).slice().forEach(fn => fn({ target: this, ...event }));
        },
        listeners: {}
    };
    return { body, toastContainer };
}

function installClock() {
    let now = 0;
    let nextId = 1;
    const timers = new Map();
    const realSetTimeout = globalThis.setTimeout;
    const realClearTimeout = globalThis.clearTimeout;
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
            globalThis.setTimeout = realSetTimeout;
            globalThis.clearTimeout = realClearTimeout;
        }
    };
}

function flatten(el) {
    return [el, ...el.children.flatMap(flatten)];
}

function findByClass(root, cls) {
    return flatten(root).find(el => el.className.split(' ').includes(cls));
}

test('showToast 用 textContent 渲染消息，不注入 HTML', async () => {
    installDocumentStub();
    const clock = installClock();
    try {
        const m = await loadModule(FEEDBACK_PATH);
        const msg = '<img src=x onerror=alert(1)>危险消息';
        const toast = m.showToast(msg, 'error');
        assert.ok(toast);
        const nodes = flatten(toast);
        assert.ok(nodes.some(n => n.textContent === msg), '消息应以纯文本存在');
        assert.ok(nodes.every(n => !n.innerHTML.includes('<img')), '不得通过 innerHTML 拼接消息');
        assert.ok(findByClass(toast, 'bi-exclamation-circle-fill'), 'error 图标映射正确');
        assert.ok(findByClass(toast, 'btn-close'), '应有关闭按钮');
    } finally {
        clock.restore();
    }
});

test('showToast 图标 class 映射与时长（info/success 3s，error/warn 5s）', async () => {
    installDocumentStub();
    const clock = installClock();
    try {
        const m = await loadModule(FEEDBACK_PATH);
        const map = {
            success: 'check-circle-fill text-success',
            error: 'exclamation-circle-fill text-danger',
            info: 'info-circle-fill text-primary',
            warn: 'exclamation-triangle-fill text-warning'
        };
        for (const [type, cls] of Object.entries(map)) {
            const toast = m.showToast('hi', type);
            assert.ok(findByClass(toast, 'bi-' + cls.split(' ')[0]), type + ' 图标映射');
            assert.ok(findByClass(toast, cls.split(' ')[1]), type + ' 颜色映射');
        }
        assert.equal([...clock.timers.values()].filter(t => t.at === 3000).length, 2);
        assert.equal([...clock.timers.values()].filter(t => t.at === 5000).length, 2);
    } finally {
        clock.restore();
    }
});

test('showToast 自动移除与关闭按钮移除', async () => {
    const { toastContainer } = installDocumentStub();
    const clock = installClock();
    try {
        const m = await loadModule(FEEDBACK_PATH);
        const toast = m.showToast('自动消失', 'info');
        assert.equal(toastContainer.children.length, 1);
        clock.advance(3000);
        assert.equal(toast.classList.contains('show'), false);
        clock.advance(300);
        assert.equal(toastContainer.children.length, 0);

        const toast2 = m.showToast('手动关闭', 'success');
        findByClass(toast2, 'btn-close').dispatch('click');
        assert.equal(toast2.classList.contains('show'), false);
        clock.advance(300);
        assert.equal(toastContainer.children.length, 0);
    } finally {
        clock.restore();
    }
});

test('showToast 容器缺失时优雅降级返回 null', async () => {
    installDocumentStub();
    const container = globalThis.document.getElementById('toastContainer');
    container.remove();
    const m = await loadModule(FEEDBACK_PATH);
    assert.equal(m.showToast('无容器'), null);
});

test('confirmAction 模态结构、文案与 level 映射，确认 resolve(true)', async () => {
    const { body } = installDocumentStub();
    const m = await loadModule(FEEDBACK_PATH);
    const prev = globalThis.document.activeElement;
    const p = m.confirmAction('删除集群 "prod"？', {
        title: '删除确认', confirmText: '确认删除', level: 'danger'
    });
    const overlay = body.children.find(c => c.getAttribute('role') === 'dialog');
    assert.ok(overlay);
    assert.equal(overlay.getAttribute('aria-modal'), 'true');
    assert.ok(flatten(overlay).some(n => n.textContent === '删除确认'));
    assert.ok(flatten(overlay).some(n => n.textContent === '删除集群 "prod"？'));
    const confirmBtn = findByClass(overlay, 'btn-danger');
    assert.ok(confirmBtn);
    assert.equal(confirmBtn.textContent, '确认删除');
    assert.equal(globalThis.document.activeElement, confirmBtn, '打开时聚焦确认按钮');
    assert.ok(findByClass(overlay, 'btn-secondary'), '取消按钮存在');
    assert.ok(prev !== confirmBtn);

    confirmBtn.dispatch('click');
    assert.equal(await p, true);
    assert.equal(body.children.includes(overlay), false, '关闭后清理模态 DOM');
    assert.equal(body.children.filter(c => c.className.includes('modal-backdrop')).length, 0);
    assert.equal(globalThis.document.listeners.keydown.length, 0, '关闭后清理事件监听');
});

test('confirmAction 取消按钮 / Esc 取消 resolve(false)', async () => {
    const { body } = installDocumentStub();
    const m = await loadModule(FEEDBACK_PATH);
    const p1 = m.confirmAction('警告操作', { level: 'warning' });
    const overlay1 = body.children.find(c => c.getAttribute('role') === 'dialog');
    assert.ok(findByClass(overlay1, 'btn-warning'));
    findByClass(overlay1, 'btn-secondary').dispatch('click');
    assert.equal(await p1, false);
    assert.equal(body.children.includes(overlay1), false);

    const p2 = m.confirmAction('提示操作', { level: 'info', confirmText: '知道了' });
    const overlay2 = body.children.find(c => c.getAttribute('role') === 'dialog');
    assert.ok(findByClass(overlay2, 'btn-primary'));
    assert.equal(findByClass(overlay2, 'btn-primary').textContent, '知道了');
    globalThis.document.dispatch('keydown', { key: 'Escape' });
    assert.equal(await p2, false);
    assert.equal(body.children.includes(overlay2), false);
});

test('showLoading 创建 #loadingOverlay.spinner-overlay（内嵌 .spinner）且幂等，hideLoading 移除', async () => {
    const { body } = installDocumentStub();
    const m = await loadModule(FEEDBACK_PATH);
    const overlay = m.showLoading();
    assert.ok(overlay);
    assert.equal(overlay.getAttribute('id'), 'loadingOverlay');
    assert.equal(overlay.className, 'spinner-overlay');
    assert.ok(findByClass(overlay, 'spinner'), '内嵌 .spinner');
    assert.equal(m.showLoading(), overlay, '重复调用幂等，返回同一元素');
    assert.equal(body.children.filter(c => c.getAttribute('id') === 'loadingOverlay').length, 1);
    m.hideLoading();
    assert.equal(globalThis.document.getElementById('loadingOverlay'), null);
    assert.equal(body.children.includes(overlay), false);
    m.hideLoading(); // 无遮罩时安全
});

test('showDetailModal 纯 DOM 结构：role=dialog、title 用 textContent、content 渲染 HTML', async () => {
    const { body } = installDocumentStub();
    const m = await loadModule(FEEDBACK_PATH);
    const html = '<table class="table"><tbody><tr><td>value</td></tr></tbody></table>';
    const overlay = m.showDetailModal('Topic详情 <script>alert(1)</script>', html);
    assert.ok(overlay);
    assert.equal(overlay.getAttribute('role'), 'dialog');
    assert.equal(overlay.getAttribute('aria-modal'), 'true');
    assert.equal(overlay.getAttribute('id'), 'detailModal');
    assert.ok(findByClass(overlay, 'modal-dialog').className.includes('modal-lg'), '大模态');
    const heading = findByClass(overlay, 'modal-title');
    assert.equal(heading.textContent, 'Topic详情 <script>alert(1)</script>', 'title 走 textContent，不解析 HTML');
    assert.equal(heading.innerHTML, '', 'title 不进入 innerHTML');
    assert.equal(findByClass(overlay, 'modal-body').innerHTML, html, 'content 保留 HTML');
    assert.ok(findByClass(overlay, 'btn-outline-secondary'), '存在关闭按钮');

    findByClass(overlay, 'btn-outline-secondary').dispatch('click');
    assert.equal(body.children.includes(overlay), false, '关闭后清理模态 DOM');
    assert.equal(body.children.filter(c => c.className.includes('modal-backdrop')).length, 0);
    assert.equal(globalThis.document.listeners.keydown.length, 0, '关闭后清理事件监听');
});

test('showDetailModal 复用 createModal：options.modalId、Esc / 点遮罩关闭、替换同 id 模态', async () => {
    const { body } = installDocumentStub();
    const m = await loadModule(FEEDBACK_PATH);
    const overlay = m.showDetailModal('标题', '<p>内容</p>', { modalId: 'customDetail' });
    assert.equal(overlay.getAttribute('id'), 'customDetail', '自定义 modalId 生效');
    assert.equal(globalThis.document.listeners.keydown.length, 1);

    // 同 id 再次打开：旧模态的 DOM 与监听均被清理
    const overlay2 = m.showDetailModal('标题2', '<p>内容2</p>', { modalId: 'customDetail' });
    assert.equal(body.children.includes(overlay), false, '旧模态被关闭');
    assert.equal(body.children.includes(overlay2), true);
    assert.equal(globalThis.document.listeners.keydown.length, 1, '不残留旧监听');

    globalThis.document.dispatch('keydown', { key: 'Escape' });
    assert.equal(body.children.includes(overlay2), false, 'Esc 关闭');
    assert.equal(globalThis.document.listeners.keydown.length, 0);
});

test('state 三态渲染与 error 重试回调', async () => {
    installDocumentStub();
    const m = await loadModule(FEEDBACK_PATH);
    const el = createElement('div');

    assert.equal(m.state(el, 'loading'), el);
    assert.ok(flatten(el).some(n => n.textContent === '加载中...'));
    assert.ok(findByClass(el, 'bi-hourglass-split'));
    assert.equal(findByClass(el, 'btn'), undefined, 'loading 不显示重试按钮');

    m.state(el, 'empty', { message: '暂无告警' });
    assert.ok(flatten(el).some(n => n.textContent === '暂无告警'));
    assert.ok(findByClass(el, 'bi-inbox'));
    assert.equal(findByClass(el, 'btn'), undefined, 'empty 不显示重试按钮');

    let retried = 0;
    m.state(el, 'error', { message: '加载失败：boom', onRetry: () => { retried++; } });
    assert.ok(flatten(el).some(n => n.textContent === '加载失败：boom'));
    assert.ok(findByClass(el, 'bi-exclamation-triangle'));
    const retryBtn = findByClass(el, 'btn');
    assert.ok(retryBtn);
    assert.equal(retryBtn.textContent, '重试');
    retryBtn.dispatch('click');
    assert.equal(retried, 1);
});

test('dom-utils re-export showToast 与 feedback.showToast 同源', async () => {
    installDocumentStub();
    const feedbackUrl = toDataUrl(fs.readFileSync(FEEDBACK_PATH, 'utf8'));
    const feedback = await loadModule(FEEDBACK_PATH);
    const domSrc = fs.readFileSync(DOM_UTILS_PATH, 'utf8')
        .replace("'./feedback.js'", JSON.stringify(feedbackUrl));
    const domUtils = await import(toDataUrl(domSrc));
    assert.equal(domUtils.showToast, feedback.showToast);
    assert.equal(typeof domUtils.formatNumber, 'function');
    assert.equal(typeof domUtils.escapeHtml, 'function');
    assert.equal(typeof domUtils.fmtTime, 'function');
});
