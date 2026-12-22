/**
 * 页面初始化注册 seam（实现层 module）。
 *
 * 目的：终止 app.js initPage() 里"按全局函数名 dispatch"的写法。
 * - 页面 module / 注册脚本通过 registerPageInitializer(pageKey, fn) 登记初始化函数；
 * - app.js 统一通过 runPageInitializer(pageKey) 触发初始化；
 * - register 存函数引用，后注册覆盖前者；run 同步调用并隔离异常，不阻断后续逻辑。
 *
 * window 桥不追求清零：页面的 onclick 仍依赖大量全局函数，注册 seam 只接管初始化入口。
 */

/**
 * 内置回退映射表：pageKey -> 全局函数名（过渡期遗留）。
 * 未迁页面按全局名回退调用；每迁完一个页面删除一条。
 * 当前 9 个页面均已改为显式注册，故表已清空；回退逻辑保留供后续新页面过渡使用。
 * 测试可通过修改本对象注入临时回退项（模块级单例，仅本模块实例内可见）。
 */
export const FALLBACK_GLOBAL_NAMES = {
    // 已迁页面（迁移时逐条删除）：
    // consumption-stat: initConsumptionStatPage
    // inspection-report: initInspectionPage
    // alerts: loadAlerts
    // acl: loadAcls
    // broker-health: loadBrokerHealth
    // rebalance: loadRebalance
    // users: loadUsers
    // roles: loadRoles
    // audit: loadAuditLogs
};

const initializers = new Map();

/** 校验入参并登记初始化函数；非法输入仅告警不抛错；后注册覆盖前者。 */
export function registerPageInitializer(pageKey, fn) {
    if (typeof pageKey !== 'string' || pageKey.trim() === '') {
        console.warn('[page-registry] 无效的 pageKey:', pageKey);
        return;
    }
    if (typeof fn !== 'function') {
        console.warn('[page-registry] 无效的初始化函数:', pageKey);
        return;
    }
    initializers.set(pageKey, fn);
}

/** 读取已注册的初始化函数（便于测试与调试），未注册返回 null。 */
export function getPageInitializer(pageKey) {
    return initializers.get(pageKey) || null;
}

/**
 * 同步执行页面初始化入口。
 * 命中注册表 -> 调用之；未命中则查回退映射表，在调用时读取 window[name]（不缓存，
 * 以兼容经典脚本在解析期定义的全局函数）。找到即 try/catch 调用并返回 true；
 * 仍找不到则告警并返回 false。任何函数抛出的异常都被隔离，不向外传播。
 */
export function runPageInitializer(pageKey) {
    const fn = initializers.get(pageKey);
    if (typeof fn === 'function') {
        return invokeSafely(fn, pageKey, '');
    }

    const globalName = FALLBACK_GLOBAL_NAMES[pageKey];
    if (globalName) {
        const win = globalThis.window;
        const fallbackFn = win && typeof win[globalName] === 'function' ? win[globalName] : null;
        if (fallbackFn) {
            return invokeSafely(fallbackFn, pageKey, '(回退)');
        }
    }

    console.warn('[page-registry] 未找到页面初始化器: ' + pageKey);
    return false;
}

/**
 * 同步调用初始化函数并隔离异常。页面初始化函数多为 async，同步 try/catch 捕获不到
 * Promise rejection，因此额外挂 .catch，避免未处理的拒绝污染控制台。
 */
function invokeSafely(fn, pageKey, label) {
    try {
        const result = fn();
        if (result && typeof result.then === 'function') {
            result.catch(e => console.error('[page-registry] 页面初始化失败' + label + ': ' + pageKey, e));
        }
    } catch (e) {
        console.error('[page-registry] 页面初始化失败' + label + ': ' + pageKey, e);
    }
    return true;
}
