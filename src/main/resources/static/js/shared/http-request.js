/**
 * 统一 HTTP 请求（实现层 module）。
 * 统一 15s 超时、403 Toast、返回 {success, data, error}，不抛异常。
 * 不改变现有 {success,data,error} 前端契约；401 不处理，沿用现有拦截逻辑。
 * 显式 import feedback.showToast（不依赖 compat 挂载的全局 showToast），
 * fetch 等浏览器全局仍通过 globalThis 在 Node 测试里 stub 注入。
 */
import { showToast, showLoading, hideLoading } from './feedback.js';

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

/** 解析统一响应体为 {success, data, error}（附 message/raw 供写点还原原文案），异常由调用方收敛。 */
function normalizeResponse(res) {
    return res.json().then(function (payload) {
        const base = {
            success: !!(payload && payload.success === true),
            data: payload && payload.data,
            error: payload && payload.error,
            message: payload && payload.message,
            raw: payload
        };
        if (base.success) return base;
        return { ...base, error: base.error || '请求失败' };
    });
}

/** 构造 fetch 选项并发送，返回归一化结果；网络异常向外抛出以区分业务失败。 */
async function sendRequest(method, url, body, opts = {}, timeoutMs = DEFAULT_TIMEOUT_MS) {
    const options = { ...opts, method };
    if (body !== undefined) {
        options.headers = { 'Content-Type': 'application/json', ...(opts.headers || {}) };
        options.body = JSON.stringify(body);
    }
    const res = await fetchWithTimeout(url, options, timeoutMs);
    return normalizeResponse(res);
}

async function request(method, url, body, opts = {}, timeoutMs = DEFAULT_TIMEOUT_MS) {
    try {
        return await sendRequest(method, url, body, opts, timeoutMs);
    } catch (e) {
        return { success: false, data: null, error: (e && e.message) || '请求失败', message: null, raw: null };
    }
}

export function httpGet(url, opts = {}, timeoutMs = DEFAULT_TIMEOUT_MS) {
    return request('GET', url, undefined, opts, timeoutMs);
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

function joinPrefix(prefix, detail) {
    return /[:：]$/.test(prefix) ? prefix + (detail || '') : prefix + ': ' + (detail || '');
}

/**
 * 写请求响应解码与反馈样板（ADR 0042）。
 * 复用 fetchWithTimeout 的 15s 超时/403 Toast 与 normalizeResponse 的 {success,data,error} 契约，
 * 统一 loading 收尾、成功/失败 Toast 与成功回调；返回 Promise<{success, data, error, message, raw}>。
 *
 * options:
 *   loading    : true 时请求前后 showLoading()/hideLoading()（无异常残留）
 *   okText     : string | (data, result) => string | null/false（不弹成功 Toast）
 *   okType     : 成功 Toast 类型，默认 'success'
 *   failPrefix : 业务失败前缀，默认 '请求失败'（以 :/： 结尾时不额外补冒号）
 *   errorPrefix: 网络/回调异常前缀，默认 '请求失败'
 *   failText   : string | (error, result) => string，覆盖业务失败完整文案
 *   errorText  : string | (message) => string，覆盖异常完整文案
 *   onSuccess  : (data, result) => void，仅 success=true 时执行
 *   timeoutMs  : 覆盖默认 15s 超时
 *   silent     : true 时不弹成功/失败 Toast（403 Toast 仍保留，供批量静默调用）
 */
export async function mutate(method, url, body, options = {}) {
    const {
        loading = false,
        okText = null,
        okType = 'success',
        failPrefix = '请求失败',
        errorPrefix = '请求失败',
        failText = null,
        errorText = null,
        onSuccess = null,
        timeoutMs = DEFAULT_TIMEOUT_MS,
        silent = false
    } = options;

    if (loading) showLoading();
    let result;
    try {
        result = await sendRequest(method, url, body, {}, timeoutMs);
        if (result.success) {
            const text = typeof okText === 'function' ? okText(result.data, result) : okText;
            if (text && !silent) toast(text, okType);
            if (typeof onSuccess === 'function') await onSuccess(result.data, result);
        } else {
            const text = typeof failText === 'function'
                ? failText(result.error, result)
                : (failText || joinPrefix(failPrefix, result.error));
            if (text && !silent) toast(text, 'error');
        }
    } catch (e) {
        const message = (e && e.message) || '请求失败';
        const text = typeof errorText === 'function' ? errorText(message) : (errorText || joinPrefix(errorPrefix, message));
        if (text && !silent) toast(text, 'error');
        result = { success: false, data: null, error: message, message: null, raw: null };
    } finally {
        if (loading) hideLoading();
    }
    return result;
}
