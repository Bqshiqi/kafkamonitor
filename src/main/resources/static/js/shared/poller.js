/**
 * 统一轮询调度（实现层 module）。
 * 用递归 setTimeout 驱动，在 setInterval 语义之上叠加「页面隐藏暂停 / 可见恢复」与
 * 「连续失败指数退避」；成功立即重置到基准间隔。
 * 仅依赖 globalThis.document / globalThis.setTimeout / globalThis.clearTimeout，
 * 便于 Node 测试通过 stub 注入；不依赖 app.js。
 */
const DEFAULT_MAX_INTERVAL_MS = 5 * 60 * 1000;
const registry = new Map(); // key -> controller

function hidden() {
    const doc = globalThis.document;
    return !!(doc && (doc.hidden === true || doc.visibilityState === 'hidden'));
}

function clearTimer(controller) {
    if (controller._timer != null && typeof globalThis.clearTimeout === 'function') {
        globalThis.clearTimeout(controller._timer);
    }
    controller._timer = null;
}

/**
 * 注册一个轮询任务。
 * - 同 key 重复调用会先 stop 旧控制器（幂等），返回新控制器。
 * - 默认自动 start；传 opts.autoStart === false 可手动 start。
 * - 控制器：{ start(), stop(), isRunning(), failureCount, intervalMs }。
 */
export function poll(key, fn, intervalMs, opts = {}) {
    if (!key || typeof fn !== 'function') {
        throw new Error('poll: 需要 key 与 fn');
    }
    const base = Math.max(1, Number(intervalMs) || 1000);
    const maxInterval = Math.max(base, Number(opts.maxInterval) || DEFAULT_MAX_INTERVAL_MS);

    const old = registry.get(key);
    if (old) old.stop();

    const controller = {
        _key: key,
        _fn: fn,
        _timer: null,
        _running: false,
        _failures: 0,
        _interval: base,
        _onVisibility: null,

        start() {
            if (this._running) return this;
            this._running = true;
            this._failures = 0;
            this._interval = base;
            const doc = globalThis.document;
            if (doc && typeof doc.addEventListener === 'function') {
                this._onVisibility = () => this._onVisibleChange();
                doc.addEventListener('visibilitychange', this._onVisibility);
            }
            this._schedule();
            return this;
        },

        stop() {
            this._running = false;
            clearTimer(this);
            const doc = globalThis.document;
            if (this._onVisibility && doc && typeof doc.removeEventListener === 'function') {
                doc.removeEventListener('visibilitychange', this._onVisibility);
            }
            this._onVisibility = null;
            if (registry.get(key) === this) registry.delete(key);
            return this;
        },

        isRunning() {
            return this._running;
        },

        get failureCount() {
            return this._failures;
        },

        get intervalMs() {
            return this._interval;
        },

        _schedule(delay) {
            clearTimer(this);
            if (!this._running || hidden()) return;
            if (typeof globalThis.setTimeout !== 'function') return;
            this._timer = globalThis.setTimeout(() => {
                this._timer = null;
                this._tick();
            }, delay == null ? this._interval : delay);
        },

        async _tick() {
            if (!this._running || hidden()) {
                this._schedule();
                return;
            }
            let ok = false;
            try {
                await this._fn();
                ok = true;
            } catch (e) {
                // 业务函数自身已 try/catch；此处兜底同步抛错或异步 reject。
                if (typeof globalThis.console !== 'undefined' && console.warn) {
                    console.warn('[poller] 轮询失败: ' + key, e);
                }
            }
            if (!this._running) return;
            if (ok) {
                this._failures = 0;
                this._interval = base;
            } else {
                this._failures += 1;
                this._interval = Math.min(base * Math.pow(2, this._failures), maxInterval);
            }
            this._schedule();
        },

        _onVisibleChange() {
            if (!this._running) return;
            if (hidden()) {
                clearTimer(this);
            } else {
                // 可见后立即补一次，让长时间后台的页面尽快拿到新数据。
                this._schedule(0);
            }
        }
    };

    registry.set(key, controller);
    if (opts.autoStart !== false) controller.start();
    return controller;
}

/** 停止指定 key 的轮询（若存在）。 */
export function stop(key) {
    const c = registry.get(key);
    if (c) c.stop();
}

/** 停止全部轮询并清空注册表（供 beforeunload 清理）。 */
export function stopAll() {
    Array.from(registry.values()).forEach(c => c.stop());
}

/** 查询指定 key 的控制器（不存在返回 null）。 */
export function get(key) {
    return registry.get(key) || null;
}
