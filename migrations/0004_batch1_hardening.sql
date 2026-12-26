-- Stock A x Tushare Pro V2 独立新库 (stock_a_v2) 前向迁移 0004
-- 内容：补齐 watch_pool 退出收盘价一致性约束、alert_valid_mask 字段、警报掩码升级至 INTEGER（防 15 位溢界）及 watch_daily_track 浮点防 NaN/Inf 约束。

-- 1. 观察池主表：退出状态双向一致性约束补齐 exit_hfq_close 必须为 NULL（ACTIVE/UNDONE 时）
ALTER TABLE stock.watch_pool
    DROP CONSTRAINT IF EXISTS chk_watch_pool_exit_consistent;

ALTER TABLE stock.watch_pool
    ADD CONSTRAINT chk_watch_pool_exit_consistent
    CHECK (
        (
            watch_status = 'EXITED'
            AND exit_date IS NOT NULL
            AND BTRIM(COALESCE(exit_reason, '')) <> ''
        )
        OR (
            watch_status IN ('ACTIVE', 'UNDONE')
            AND exit_date IS NULL
            AND exit_reason IS NULL
            AND exit_hfq_close IS NULL
        )
    );

COMMENT ON CONSTRAINT chk_watch_pool_exit_consistent ON stock.watch_pool IS
    '观察池状态与退出字段双向一致性约束：EXITED 必含退出日期与非空退出理由，ACTIVE/UNDONE 禁带退出日期、退出理由与退出后复权收盘价。';

-- 2. 观察池主表与日轨表：警报掩码列升级为 INTEGER（容纳 31 个无符号位）并为主表补齐 alert_valid_mask
ALTER TABLE stock.watch_pool
    ALTER COLUMN alert_flags TYPE INTEGER;

ALTER TABLE stock.watch_pool
    ADD COLUMN IF NOT EXISTS alert_valid_mask INTEGER NOT NULL DEFAULT 0
    CHECK (alert_valid_mask >= 0);

COMMENT ON COLUMN stock.watch_pool.alert_flags IS
    '当日最新排雷与异动位掩码（32位非负整数，0 表示当前无已触发警报）。';

COMMENT ON COLUMN stock.watch_pool.alert_valid_mask IS
    '当日最新排雷与预警项可评估有效位掩码（32位非负整数，用于区分数据缺失未知与已核未命中）。';

ALTER TABLE stock.watch_daily_track
    ALTER COLUMN alert_flags TYPE INTEGER;

ALTER TABLE stock.watch_daily_track
    ALTER COLUMN alert_valid_mask TYPE INTEGER;

COMMENT ON COLUMN stock.watch_daily_track.alert_flags IS
    '当日排雷与晚到预警位掩码（32位非负整数，0 表示当日无已触发警报）。';

COMMENT ON COLUMN stock.watch_daily_track.alert_valid_mask IS
    '当日排雷与预警项可评估有效位掩码（32位非负整数，用于区分未知与已核未命中）。';

-- 3. 观察池每日跟踪表：数值列防 NaN / ±Infinity 约束（兼校最大回撤 <= 0）
ALTER TABLE stock.watch_daily_track
    DROP CONSTRAINT IF EXISTS chk_watch_daily_track_finite_metrics;

ALTER TABLE stock.watch_daily_track
    ADD CONSTRAINT chk_watch_daily_track_finite_metrics
    CHECK (
        (cum_return_hfq IS NULL OR (cum_return_hfq > '-Infinity'::double precision AND cum_return_hfq < 'Infinity'::double precision))
        AND (max_gain_hfq IS NULL OR (max_gain_hfq > '-Infinity'::double precision AND max_gain_hfq < 'Infinity'::double precision))
        AND (max_drawdown_hfq IS NULL OR (max_drawdown_hfq > '-Infinity'::double precision AND max_drawdown_hfq <= 0.0))
        AND (excess_return_hs300 IS NULL OR (excess_return_hs300 > '-Infinity'::double precision AND excess_return_hs300 < 'Infinity'::double precision))
        AND (moneyflow_net_yuan IS NULL OR (moneyflow_net_yuan > '-Infinity'::double precision AND moneyflow_net_yuan < 'Infinity'::double precision))
    );

COMMENT ON CONSTRAINT chk_watch_daily_track_finite_metrics ON stock.watch_daily_track IS
    '观察池每日跟踪数值安全约束：累计收益、最大浮盈、最大回撤、超额收益与主力资金净额均禁止 NaN 或正负无穷，且最大回撤不超过 0。';
