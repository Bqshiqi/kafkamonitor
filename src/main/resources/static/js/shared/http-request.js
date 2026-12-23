/**
 * 统一 HTTP 请求（实现层 module）。
 * 统一 15s 超时、403 Toast、返回 {success, data, error}，不抛异常。
 * 不改变现有 {success,data,error} 前端契约；401 不处理，沿用现有拦截逻辑。
 * 显式 import feedback.showToast（不依赖 compat 挂载的全局 showToast），
 * fetch 等浏览器全局仍通过 globalThis 在 Node 测试里 stub 注入。
 */
import { showToast } from './feedback.js';

export const API_BASE = '/api/kafka';

const DEFAULT_TIMEOUT_MS = 15000;

function toast(message, type) {
    try {
        showToast(message, type);
    } catch (e) {
        /* ignore */
    }
}

/**
 * 带超时的 fetch 封装，语义与 app.js 原 fetchWithTimeout 一致：
 * 超时 Abort、403 弹 Toast、返回原始 Response（供调用方自行解析）。
 */
export function fetchWithTimeout(url, opts = {}, timeoutMs = DEFAULT_TIMEOUT_MS) {
    const controller = new AbortController();
    const timeoutId = setTimeout(() => controller.abort(), timeoutMs);
    return fetch(url, { ...opts, signal: controller.signal })
        .then(function (res) {
            if (res.status === 403) {
                toast('无权限执行该操作', 'error');
            }
            return res;
        })
        .finally(() => clearTimeout(timeoutId));
}

/** 解析统一响应体为 {success, data, error}，任何异常都收敛为 failure。 */
function normalizeResponse(res) {
    return res.json().then(function (payload) {
        if (payload && payload.success === true) {
            return { success: true, data: payload.data, error: payload.error };
        }
        return {
            success: false,
            data: payload && payload.data,
            error: (payload && payload.error) || '请求失败'
        };
    });
}

async function request(method, url, body, opts = {}) {
    const options = { ...opts, method };
    if (body !== undefined) {
        options.headers = { 'Content-Type': 'application/json', ...(opts.headers || {}) };
        options.body = JSON.stringify(body);
    }
    try {
        const res = await fetchWithTimeout(url, options);
        return await normalizeResponse(res);
    } catch (e) {
        return { success: false, data: null, error: (e && e.message) || '请求失败' };
    }
}

export function httpGet(url, opts = {}) {
    return request('GET', url, undefined, opts);
}

export function httpPost(url, body, opts = {}) {
    return request('POST', url, body, opts);
}

export function httpPut(url, body, opts = {}) {
    return request('PUT', url, body, opts);
}

export function httpDelete(url, opts = {}) {
    return request('DELETE', url, undefined, opts);
}
