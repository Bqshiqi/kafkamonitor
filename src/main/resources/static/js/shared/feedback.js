/**
 * 统一界面反馈层（实现层 module）。
 * 提供安全 Toast（textContent，不注入 HTML）、统一确认模态与三态状态容器。
 * 仅依赖 globalThis.document / globalThis.setTimeout，便于 Node 测试通过 stub 注入。
 */

const ICON_CLASS = {
    success: 'check-circle-fill text-success',
    error: 'exclamation-circle-fill text-danger',
    info: 'info-circle-fill text-primary',
    warn: 'exclamation-triangle-fill text-warning'
};

const LEVEL_BUTTON = {
    danger: 'btn-danger',
    warning: 'btn-warning',
    info: 'btn-primary'
};

const STATE_META = {
    loading: { icon: 'bi-hourglass-split', message: '加载中...' },
    empty: { icon: 'bi-inbox', message: '暂无数据' },
    error: { icon: 'bi-exclamation-triangle', message: '加载失败' }
};

function clearTimer(id) {
    if (id && typeof globalThis.clearTimeout === 'function') {
        globalThis.clearTimeout(id);
    }
}

/** 安全 Toast：消息走 textContent，图标用受控 class 映射；容器缺失时优雅降级返回 null。 */
export function showToast(message, type = 'info') {
    const doc = globalThis.document;
    const container = doc && doc.getElementById('toastContainer');
    if (!container) return null;

    const toast = doc.createElement('div');
    toast.className = 'toast show';

    const body = doc.createElement('div');
    body.className = 'toast-body p-3';

    const row = doc.createElement('div');
    row.className = 'd-flex align-items-center';

    const icon = doc.createElement('i');
    icon.className = 'bi bi-' + (ICON_CLASS[type] || ICON_CLASS.info) + ' me-2';

    const text = doc.createElement('span');
    text.textContent = message == null ? '' : String(message);

    const close = doc.createElement('button');
    close.type = 'button';
    close.className = 'btn-close ms-auto';
    close.setAttribute('aria-label', '关闭');

    let autoTimer = null;
    let fadeTimer = null;
    const dismiss = function () {
        clearTimer(autoTimer);
        clearTimer(fadeTimer);
        toast.classList.remove('show');
        if (typeof globalThis.setTimeout === 'function') {
            fadeTimer = globalThis.setTimeout(function () { toast.remove(); }, 300);
        } else {
            toast.remove();
        }
    };
    close.addEventListener('click', dismiss);

    row.append(icon, text, close);
    body.appendChild(row);
    toast.appendChild(body);
    container.appendChild(toast);

    const duration = (type === 'error' || type === 'warn') ? 5000 : 3000;
    autoTimer = globalThis.setTimeout(function () {
        toast.classList.remove('show');
        fadeTimer = globalThis.setTimeout(function () { toast.remove(); }, 300);
    }, duration);
    return toast;
}

/**
 * 内部模态骨架（deep module）：统一 Bootstrap 风格纯 DOM 模态。
 * - title 走 textContent，body 支持 bodyText（纯文本）或 bodyHtml（受控 HTML，来源需调用方保证可信）。
 * - buttons: [{ text, className, onClick(api) }]，点击由调用方决定结果并调 api.close() 关闭。
 * - onClose: Esc / 点遮罩 / 右上关闭按钮时触发（用于取消语义）。
 * - 返回 { overlay, close, dismiss, ... }；close 仅清理，dismiss 清理后回调 onClose。
 */
function createModal(options = {}) {
    const doc = globalThis.document;
    const {
        title = '',
        bodyHtml = null,
        bodyText = null,
        buttons = [],
        onClose = null,
        modalId = null,
        large = false
    } = options;

    const previousFocus = doc.activeElement || null;
    let settled = false;

    const backdrop = doc.createElement('div');
    backdrop.className = 'modal-backdrop fade show';

    const overlay = doc.createElement('div');
    overlay.className = 'modal fade show';
    overlay.style.display = 'block';
    overlay.setAttribute('role', 'dialog');
    overlay.setAttribute('aria-modal', 'true');
    overlay.setAttribute('tabindex', '-1');
    if (modalId) overlay.setAttribute('id', modalId);

    const dialog = doc.createElement('div');
    dialog.className = 'modal-dialog modal-dialog-centered'
        + (large ? ' modal-lg modal-dialog-scrollable' : '');

    const content = doc.createElement('div');
    content.className = 'modal-content';

    const header = doc.createElement('div');
    header.className = 'modal-header';
    const heading = doc.createElement('h5');
    heading.className = 'modal-title';
    heading.textContent = title == null ? '' : String(title);
    const closeBtn = doc.createElement('button');
    closeBtn.type = 'button';
    closeBtn.className = 'btn-close';
    closeBtn.setAttribute('aria-label', '关闭');
    header.append(heading, closeBtn);

    const body = doc.createElement('div');
    body.className = 'modal-body';
    if (bodyText != null) {
        body.style.whiteSpace = 'pre-line';
        const text = doc.createElement('p');
        text.className = 'mb-0';
        text.textContent = String(bodyText);
        body.appendChild(text);
    } else {
        // content 来源需调用方保证可信（ADR 0021 补充章节说明边界）
        body.innerHTML = bodyHtml == null ? '' : String(bodyHtml);
    }

    const footer = doc.createElement('div');
    footer.className = 'modal-footer';
    const footerButtons = [];
    (buttons || []).forEach(function (spec) {
        const btn = doc.createElement('button');
        btn.type = 'button';
        btn.className = 'btn ' + (spec.className || 'btn-secondary');
        btn.textContent = spec.text == null ? '' : String(spec.text);
        footer.appendChild(btn);
        footerButtons.push({ btn: btn, onClick: spec.onClick });
    });

    content.append(header, body, footer);
    dialog.appendChild(content);
    overlay.appendChild(dialog);

    function onKeydown(e) {
        if (e.key === 'Escape') dismiss();
    }
    function onBackdropClick(e) {
        if (e.target === overlay) dismiss();
    }
    // 仅清理 DOM / 监听 / 焦点，不触发 onClose（结果由按钮 onClick 决定）
    function close() {
        if (settled) return;
        settled = true;
        doc.removeEventListener('keydown', onKeydown);
        closeBtn.removeEventListener('click', onCloseClick);
        overlay.removeEventListener('click', onBackdropClick);
        footerButtons.forEach(function (entry) {
            entry.btn.removeEventListener('click', entry.handler);
        });
        overlay.remove();
        backdrop.remove();
        if (previousFocus && typeof previousFocus.focus === 'function') {
            previousFocus.focus();
        }
    }
    // Esc / 遮罩 / 关闭按钮：先清理，再走取消回调
    function dismiss() {
        if (settled) return;
        close();
        if (typeof onClose === 'function') onClose();
    }
    function onCloseClick() { dismiss(); }

    closeBtn.addEventListener('click', onCloseClick);
    overlay.addEventListener('click', onBackdropClick);
    doc.addEventListener('keydown', onKeydown);
    footerButtons.forEach(function (entry) {
        if (typeof entry.onClick !== 'function') return;
        entry.handler = function () { entry.onClick(api); };
        entry.btn.addEventListener('click', entry.handler);
    });

    doc.body.append(backdrop, overlay);
    const api = {
        overlay: overlay,
        dialog: dialog,
        body: body,
        heading: heading,
        close: close,
        dismiss: dismiss
    };
    // 挂在 overlay 上，便于复用同一 id 的模态被替换时走 close() 清理监听
    overlay.__feedbackModal = api;
    const focusTarget = footerButtons.length
        ? footerButtons[footerButtons.length - 1].btn : closeBtn;
    if (typeof focusTarget.focus === 'function') focusTarget.focus();
    return api;
}

/** 统一 Bootstrap 风格确认模态：返回 Promise<boolean>，支持 Esc 取消与焦点管理。 */
export function confirmAction(message, options = {}) {
    const doc = globalThis.document;
    const title = options.title || '确认操作';
    const confirmText = options.confirmText || '确认';
    const cancelText = options.cancelText || '取消';
    const level = LEVEL_BUTTON[options.level] ? options.level : 'danger';

    return new Promise(function (resolve) {
        if (!doc || !doc.body) {
            resolve(typeof globalThis.confirm === 'function' ? globalThis.confirm(message) : false);
            return;
        }
        let settled = false;
        const settle = function (value) {
            if (settled) return;
            settled = true;
            resolve(value);
        };
        createModal({
            title: title,
            bodyText: message == null ? '' : String(message),
            buttons: [
                { text: cancelText, className: 'btn-secondary', onClick: function (api) { api.close(); settle(false); } },
                { text: confirmText, className: LEVEL_BUTTON[level], onClick: function (api) { api.close(); settle(true); } }
            ],
            onClose: function () { settle(false); }
        });
    });
}

/**
 * 统一详情模态：复用 createModal 骨架，title 走 textContent，content 走 innerHTML
 * （调用方传入拼接好的 HTML，含图标/表格；来源须由调用方保证可信）。
 * options.modalId 默认 'detailModal'；返回模态元素。
 */
export function showDetailModal(title, content, options = {}) {
    const doc = globalThis.document;
    if (!doc || !doc.body) return null;
    const modalId = options.modalId || 'detailModal';
    const existing = doc.getElementById(modalId);
    if (existing) {
        if (existing.__feedbackModal) existing.__feedbackModal.close();
        else existing.remove();
    }

    const api = createModal({
        title: title,
        bodyHtml: content,
        modalId: modalId,
        large: true,
        buttons: [
            { text: options.closeText || '关闭', className: 'btn-outline-secondary', onClick: function (modalApi) { modalApi.close(); } }
        ]
    });
    return api.overlay;
}

/** 显示加载遮罩：幂等，创建 #loadingOverlay.spinner-overlay（内嵌 .spinner）并 append 到 body。 */
export function showLoading() {
    const doc = globalThis.document;
    if (!doc || !doc.body) return null;
    let overlay = doc.getElementById('loadingOverlay');
    if (overlay) return overlay;
    overlay = doc.createElement('div');
    overlay.setAttribute('id', 'loadingOverlay');
    overlay.className = 'spinner-overlay';
    const spinner = doc.createElement('div');
    spinner.className = 'spinner';
    overlay.appendChild(spinner);
    doc.body.appendChild(overlay);
    return overlay;
}

/** 隐藏加载遮罩：移除 #loadingOverlay（若存在）。 */
export function hideLoading() {
    const doc = globalThis.document;
    if (!doc || !doc.body) return;
    const overlay = doc.getElementById('loadingOverlay');
    if (overlay) overlay.remove();
}

/** 统一状态容器：渲染 loading / empty / error（仅 error 且提供 onRetry 时显示重试按钮）。 */
export function state(container, kind, options = {}) {
    if (!container) return container;
    const doc = globalThis.document;
    const meta = STATE_META[kind] || STATE_META.empty;
    container.textContent = '';

    const wrap = doc.createElement('div');
    wrap.className = 'empty-state text-center py-4';

    const icon = doc.createElement('i');
    icon.className = 'bi ' + meta.icon + ' d-block mb-2';

    const text = doc.createElement('p');
    text.className = 'text-muted mb-0';
    text.textContent = options.message || meta.message;
    wrap.append(icon, text);

    if (kind === 'error' && typeof options.onRetry === 'function') {
        const retry = doc.createElement('button');
        retry.type = 'button';
        retry.className = 'btn btn-sm btn-outline-primary mt-2';
        retry.textContent = options.retryText || '重试';
        retry.addEventListener('click', options.onRetry);
        wrap.appendChild(retry);
    }
    container.appendChild(wrap);
    return container;
}
