/**
 * 事件委托 seam（实现层 module，仿 page-registry.js 注册表范式）。
 *
 * 目的：取代把不可信动态值（topic.name / group.groupId）拼进 onclick JS 字面量的做法。
 * - document 级单一分发函数处理 click / change / input（installActionDelegate 幂等）；
 * - data-action="fnName" 为函数名，从显式注册表或 window[fnName] 懒解析（不缓存，
 *   使后续替换 window 函数立即生效）；
 * - 参数只从 data-* 属性读，浏览器按 HTML 属性规则解码，不构造任何 JS 源码字面量。
 *
 * data-action 与 dataset 键约定（详见 ADR 0022）：
 *   data-name / data-group-id -> 字符串参数（原样透传解码后的值）
 *   data-count / data-id      -> 数值参数（Number() 转换）
 *   data-flag                 -> 布尔参数（仅 '1' 为 true）
 *   'element'                 -> 最近带 data-action 的元素，等价内联 onclick 的 this
 *   末参恒为原生 event（供 preventDefault 等场景）
 * 键名与参数顺序由 ACTION_PARAMS 显式声明；未声明的动作按 DATASET_KEYS 中存在的键依次传参。
 * ACTION_EVENTS 为原生 change 语义动作限定事件类型，避免 click/change 双分派（ADR 0066）。
 */

const actions = new Map();
const DELEGATED_EVENTS = ['click', 'change', 'input'];
const DATASET_KEYS = ['name', 'groupId', 'count', 'id', 'flag'];

// 高风险迁移动作的签名；'element' 占第一个形参位，其余从 dataset 读取（ADR 0022 / 0043）。
const ACTION_PARAMS = {
    viewTopicDetail: ['name'],
    openTopicConfigModal: ['name'],
    openPartitionModal: ['name', 'count'],
    deleteTopic: ['name'],
    editConfigFromDetail: ['name'],
    viewGroupStats: ['groupId'],
    toggleConsumerGroupDetail: ['element', 'groupId'],
    openResetOffsetModal: ['groupId'],
    deleteConsumerGroup: ['groupId'],
    selectGroup: ['groupId'],
    // ADR 0043：10 处非 topic/group 的动态 onclick 迁移
    deleteCluster: ['id', 'name'],
    viewTopicProducers: ['name'],
    toggleConnectorDetail: ['element', 'name'],
    openUpdateConfigModal: ['name'],
    resumeConnector: ['name'],
    pauseConnector: ['name'],
    restartConnector: ['name'],
    deleteConnector: ['name'],
    restartConnectorTask: ['name', 'count'],
    testConnectInstance: ['name'],
    // ADR 0066：6 个模板剩余动态内联事件（数值 id / 布尔 flag / element+name / 纯 element）
    cancelSilence: ['id'],
    openSilenceModal: ['id'],
    openRuleModal: ['id'],
    deleteRule: ['id'],
    testChannel: ['id'],
    openChannelModal: ['id'],
    deleteChannel: ['id'],
    markEventRead: ['id'],
    resolveEvent: ['id'],
    openRoleModal: ['id', 'flag'],
    deleteRole: ['id'],
    unlockUser: ['id'],
    openUserModal: ['id'],
    openResetPwd: ['id'],
    deleteUser: ['id'],
    deleteAclRow: ['id'],
    viewInspectionReport: ['id'],
    exportInspectionReport: ['id'],
    deleteInspectionReport: ['id'],
    insToggleDir: ['element'],
    csToggleGroup: ['element', 'name'],
    toggleCsTopic: ['element', 'name'],
    csGroupSelectAll: ['flag']
};

// 原内联 onchange 动作：委托同时监听 click，需限定为 change，避免一次点击分派两次。
const ACTION_EVENTS = {
    csToggleGroup: 'change',
    toggleCsTopic: 'change',
    insToggleDir: 'change'
};

/** 显式登记动作函数（后注册覆盖前者）；非法入参仅告警不抛错。 */
export function registerAction(name, fn) {
    if (typeof name !== 'string' || name.trim() === '') {
        console.warn('[action-delegate] 无效的 action 名称:', name);
        return;
    }
    if (typeof fn !== 'function') {
        console.warn('[action-delegate] 无效的动作函数:', name);
        return;
    }
    actions.set(name, fn);
}

/**
 * 解析动作函数：优先显式注册表，其次 window[name] 懒解析。
 * 刻意不缓存 window 解析结果，以便运行时替换 window 函数时委托立即跟随。
 */
export function resolveAction(name) {
    if (typeof name !== 'string' || name === '') return null;
    const explicit = actions.get(name);
    if (typeof explicit === 'function') return explicit;
    const win = globalThis.window;
    const candidate = win && win[name];
    return typeof candidate === 'function' ? candidate : null;
}

/** 安装 document 级委托监听；重复调用不叠加监听。 */
export function installActionDelegate() {
    const doc = globalThis.document;
    if (!doc || typeof doc.addEventListener !== 'function') return false;
    if (installActionDelegate.installed && installActionDelegate.document === doc) return true;
    DELEGATED_EVENTS.forEach(type => doc.addEventListener(type, dispatchAction));
    installActionDelegate.installed = true;
    installActionDelegate.document = doc;
    return true;
}

function toDatasetKey(key) {
    return 'data-' + key.replace(/[A-Z]/g, c => '-' + c.toLowerCase());
}

function readParam(dataset, el, key) {
    let value = dataset ? dataset[key] : undefined;
    if (value === undefined && typeof el.getAttribute === 'function') {
        value = el.getAttribute(toDatasetKey(key));
    }
    if (value === undefined) return undefined;
    if (key === 'count' || key === 'id') return Number(value);
    if (key === 'flag') return value === '1';
    return value;
}

function buildArgs(actionName, el, dataset, event) {
    const spec = ACTION_PARAMS[actionName]
        || DATASET_KEYS.filter(key => {
            const value = readParam(dataset, el, key);
            return value !== undefined;
        });
    const args = spec.map(key => key === 'element' ? el : readParam(dataset, el, key));
    args.push(event);
    return args;
}

function dispatchAction(event) {
    const target = event && event.target;
    if (!target) return;
    const el = typeof target.closest === 'function' ? target.closest('[data-action]') : target;
    if (!el || typeof el.getAttribute !== 'function') return;
    const actionName = el.getAttribute('data-action');
    if (!actionName) return;
    const onlyEvent = ACTION_EVENTS[actionName];
    if (onlyEvent && (!event || event.type !== onlyEvent)) return;

    const fn = resolveAction(actionName);
    if (!fn) {
        console.warn('[action-delegate] 未找到动作函数: ' + actionName);
        return;
    }
    try {
        const result = fn.apply(el, buildArgs(actionName, el, el.dataset, event));
        if (result && typeof result.then === 'function') {
            result.catch(e => console.error('[action-delegate] 动作执行失败: ' + actionName, e));
        }
    } catch (e) {
        console.error('[action-delegate] 动作执行失败: ' + actionName, e);
    }
}
