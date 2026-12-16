-- 为高频历史回溯查询补齐 source_capture_requests 复合索引，并为高膨胀核心大表调优 autovacuum 阈值。
-- 用途：消除按证券+复权坐标或复权坐标+截止日回溯请求时的顺序扫描，并降低大表死元组与 TOAST 堆积速率。

CREATE INDEX IF NOT EXISTS source_capture_requests_symbol_adj_cap_idx
    ON stock.source_capture_requests (source_code, adjustment_flag, capture_id)
    INCLUDE (range_start_session, range_end_session);

COMMENT ON INDEX stock.source_capture_requests_symbol_adj_cap_idx IS
    '按证券代码、复权坐标与捕获数字键加速历史捕获回溯与会话区间覆盖查询。';

CREATE INDEX IF NOT EXISTS source_capture_requests_adj_end_cap_idx
    ON stock.source_capture_requests (adjustment_flag, range_end_session, capture_id);

COMMENT ON INDEX stock.source_capture_requests_adj_end_cap_idx IS
    '按复权坐标与请求结束会话加速全市场捕获完成度与历史区间校验。';

ALTER TABLE stock.source_raw_daily SET (
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_analyze_scale_factor = 0.02
);

ALTER TABLE stock.source_cross_section_day_facts SET (
    autovacuum_vacuum_scale_factor = 0.05,
    autovacuum_analyze_scale_factor = 0.05
);

ALTER TABLE stock.formal_focus_episode_day_facts SET (
    autovacuum_vacuum_scale_factor = 0.05,
    autovacuum_analyze_scale_factor = 0.05
);

ALTER TABLE stock.d2_episode_day_states SET (
    autovacuum_vacuum_scale_factor = 0.05,
    autovacuum_analyze_scale_factor = 0.05
);

ALTER TABLE stock.source_capture_requests SET (
    autovacuum_vacuum_scale_factor = 0.05,
    autovacuum_analyze_scale_factor = 0.05
);
