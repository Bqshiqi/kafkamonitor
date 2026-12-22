/**
 * DOM 展示工具（实现层 module）。
 * 从 app.js 逐行迁入 formatNumber/escapeHtml/fmtTime/showToast，行为保持一致；
 * 供页面 module 与 compat 桥共用，app.js 原全局函数暂不删除（未迁页面仍依赖）。
 * 使用 globalThis.document 以便在 Node 测试里通过 stub 注入浏览器全局。
 */

export function formatNumber(num) {
    if (num === undefined || num === null) return '-';
    return num.toString().replace(/\B(?=(\d{3})+(?!\d))/g, ',');
}

export function escapeHtml(str) {
    if (!str) return '';
    const div = globalThis.document.createElement('div');
    div.textContent = str;
    return div.innerHTML;
}

/** 后端时间字符串（yyyy-MM-ddTHH:mm:ss[.SSS]）格式化为 "yyyy-MM-dd HH:mm:ss" */
export function fmtTime(t) {
    if (!t) return '-';
    return String(t).replace('T', ' ').substring(0, 19);
}

// Toast通知（保持对 #toastContainer 的 DOM 依赖，找不到容器时与 app.js 一致抛出异常）
export function showToast(message, type = 'info') {
    const container = globalThis.document.getElementById('toastContainer');
    const toast = globalThis.document.createElement('div');
    toast.className = 'toast show';
    toast.innerHTML = `
        <div class="toast-body p-3">
            <div class="d-flex align-items-center">
                <i class="bi bi-${type === 'success' ? 'check-circle-fill text-success' : type === 'error' ? 'exclamation-circle-fill text-danger' : 'info-circle-fill text-primary'} me-2"></i>
                <span>${message}</span>
            </div>
        </div>
    `;
    container.appendChild(toast);

    setTimeout(() => {
        toast.classList.remove('show');
        setTimeout(() => toast.remove(), 300);
    }, 3000);
}
