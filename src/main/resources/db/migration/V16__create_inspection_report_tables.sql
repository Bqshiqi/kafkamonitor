-- ==================== V16: 巡检报告 ====================
-- 巡检报告主表
CREATE TABLE IF NOT EXISTS inspection_report (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    report_no VARCHAR(64) NOT NULL COMMENT '报告编号',
    cluster_name VARCHAR(100) NOT NULL COMMENT '集群名称',
    score INT NOT NULL DEFAULT 0 COMMENT '健康总分 0~100',
    grade VARCHAR(20) NOT NULL DEFAULT 'DANGER' COMMENT '评级编码: EXCELLENT/GOOD/WARN/DANGER',
    grade_name VARCHAR(20) DEFAULT NULL COMMENT '评级名称: 优秀/良好/警告/危险',
    total_items INT NOT NULL DEFAULT 0 COMMENT '巡检项总数',
    passed_count INT NOT NULL DEFAULT 0 COMMENT '通过数',
    warn_count INT NOT NULL DEFAULT 0 COMMENT '警告数',
    failed_count INT NOT NULL DEFAULT 0 COMMENT '失败数',
    collect_failed_count INT NOT NULL DEFAULT 0 COMMENT '采集失败数(不计入总分)',
    trigger_type VARCHAR(20) NOT NULL DEFAULT 'MANUAL' COMMENT '触发方式: MANUAL/SCHEDULE',
    range_type VARCHAR(20) DEFAULT 'REALTIME' COMMENT '数据范围: REALTIME',
    capped TINYINT(1) NOT NULL DEFAULT 0 COMMENT '是否触发总分封顶',
    duration_ms BIGINT DEFAULT 0 COMMENT '耗时(毫秒)',
    start_time DATETIME DEFAULT NULL COMMENT '巡检开始时间',
    end_time DATETIME DEFAULT NULL COMMENT '巡检结束时间',
    created_by VARCHAR(50) DEFAULT NULL COMMENT '创建人',
    created_at DATETIME NOT NULL COMMENT '创建时间',
    INDEX idx_inspection_report_query (cluster_name, created_at),
    INDEX idx_inspection_report_created (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='巡检报告主表';

-- 巡检项明细表
CREATE TABLE IF NOT EXISTS inspection_item (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    report_id BIGINT NOT NULL COMMENT '关联报告ID',
    category VARCHAR(50) DEFAULT NULL COMMENT '维度编码: CLUSTER/TOPIC/GROUP/PERF',
    category_name VARCHAR(50) DEFAULT NULL COMMENT '维度名称',
    item_code VARCHAR(64) DEFAULT NULL COMMENT '巡检项编码',
    item_name VARCHAR(100) DEFAULT NULL COMMENT '巡检项名称',
    status VARCHAR(20) DEFAULT NULL COMMENT '状态: PASS/WARN/FAIL/COLLECT_FAILED',
    metric_value VARCHAR(200) DEFAULT NULL COMMENT '实测值',
    threshold VARCHAR(500) DEFAULT NULL COMMENT '判定阈值描述',
    severity VARCHAR(20) DEFAULT NULL COMMENT '严重级别: 严重/警告/提示',
    message VARCHAR(500) DEFAULT NULL COMMENT '结论说明',
    suggestion VARCHAR(500) DEFAULT NULL COMMENT '处置建议',
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    INDEX idx_inspection_item_report (report_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='巡检项明细表';
