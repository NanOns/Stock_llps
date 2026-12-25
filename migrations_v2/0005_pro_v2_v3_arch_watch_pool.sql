-- Stock A x Tushare Pro V2 独立新库 (stock_a_v2) 前向迁移 0005（V3.2 架构与观察池统一生命周期升级）
-- 合同依据：TDD FINAL V3.2 §3.3（闭合 V3-P0-06 / AUDIT-P0-01 / AUDIT-P0-07）
-- 内容：
-- 1) 存量 watch_pool / watch_daily_track 脏掩码清洗、零掩码置 UNEVALUATED、位图子集 CHECK 与双表 track_signal_status；
-- 2) 观察池透明退出配置列、current_drawdown_hfq 有限值 CHECK 扩展、synced_snapshot_seq、request_idempotency_key 与新轨道枚举；
-- 3) 保留历史兼容 episode_id / d2_state（标注 @deprecated）与全部既有 watch_id/日轨/笔记；
-- 4) active_snapshot 绑定 schema_contract_version（回填存量 v2.7 后 NOT NULL 且不留长期默认）；
-- 5) job_runs 扩展 VERIFYING_GATE 状态、契约版本/门禁认证/覆盖起止日列及两条表级一致性护栏。

-- ============================================================================
-- 1. 观察池主表与日轨表：先清洗存量脏掩码，再落 track_signal_status 与子集 CHECK
-- ============================================================================

-- 1.1 先清洗存量 (alert_flags & ~alert_valid_mask) <> 0 脏行，避免新建子集 CHECK 失败
UPDATE stock.watch_pool
SET alert_valid_mask = (alert_valid_mask | alert_flags)
WHERE (alert_flags & ~alert_valid_mask) <> 0;

UPDATE stock.watch_daily_track
SET alert_valid_mask = (alert_valid_mask | alert_flags)
WHERE (alert_flags & ~alert_valid_mask) <> 0;

-- 1.2 双表新增 track_signal_status（默认 UNEVALUATED，存量零掩码行严格置 UNEVALUATED 绝不落 HEALTHY）
ALTER TABLE stock.watch_pool
    ADD COLUMN IF NOT EXISTS track_signal_status TEXT NOT NULL DEFAULT 'UNEVALUATED';

ALTER TABLE stock.watch_pool
    DROP CONSTRAINT IF EXISTS chk_watch_pool_track_signal_status;

ALTER TABLE stock.watch_pool
    ADD CONSTRAINT chk_watch_pool_track_signal_status
    CHECK (
        track_signal_status IN (
            'UNEVALUATED',
            'HEALTHY',
            'ALERT_TRIGGERED',
            'STOP_TRIGGERED',
            'NOT_APPLICABLE'
        )
    );

UPDATE stock.watch_pool
SET track_signal_status = 'UNEVALUATED'
WHERE alert_flags = 0 AND alert_valid_mask = 0;

ALTER TABLE stock.watch_daily_track
    ADD COLUMN IF NOT EXISTS track_signal_status TEXT NOT NULL DEFAULT 'UNEVALUATED';

ALTER TABLE stock.watch_daily_track
    DROP CONSTRAINT IF EXISTS chk_watch_daily_track_signal_status;

ALTER TABLE stock.watch_daily_track
    ADD CONSTRAINT chk_watch_daily_track_signal_status
    CHECK (
        track_signal_status IN (
            'UNEVALUATED',
            'HEALTHY',
            'ALERT_TRIGGERED',
            'STOP_TRIGGERED',
            'NOT_APPLICABLE'
        )
    );

UPDATE stock.watch_daily_track
SET track_signal_status = 'UNEVALUATED'
WHERE alert_flags = 0 AND alert_valid_mask = 0;

-- 1.3 双表添加双层 10 灯位图子集强约束：(alert_flags & ~alert_valid_mask) = 0
ALTER TABLE stock.watch_pool
    DROP CONSTRAINT IF EXISTS chk_watch_pool_alert_mask_subset;

ALTER TABLE stock.watch_pool
    ADD CONSTRAINT chk_watch_pool_alert_mask_subset
    CHECK ((alert_flags & ~alert_valid_mask) = 0);

ALTER TABLE stock.watch_daily_track
    DROP CONSTRAINT IF EXISTS chk_watch_daily_track_alert_mask_subset;

ALTER TABLE stock.watch_daily_track
    ADD CONSTRAINT chk_watch_daily_track_alert_mask_subset
    CHECK ((alert_flags & ~alert_valid_mask) = 0);

COMMENT ON COLUMN stock.watch_pool.track_signal_status IS
    '观察池主表最新跟踪信号状态，枚举：UNEVALUATED（未评估）、HEALTHY（已核健康）、ALERT_TRIGGERED（触发预警）、STOP_TRIGGERED（触发退出止损）、NOT_APPLICABLE（不适用）。';
COMMENT ON COLUMN stock.watch_daily_track.track_signal_status IS
    '观察池当日跟踪信号状态，枚举：UNEVALUATED、HEALTHY、ALERT_TRIGGERED、STOP_TRIGGERED、NOT_APPLICABLE；无日轨或零有效掩码恒为 UNEVALUATED。';
COMMENT ON CONSTRAINT chk_watch_pool_track_signal_status ON stock.watch_pool IS
    '观察池主表跟踪信号状态合法枚举约束。';
COMMENT ON CONSTRAINT chk_watch_daily_track_signal_status ON stock.watch_daily_track IS
    '观察池每日跟踪信号状态合法枚举约束。';
COMMENT ON CONSTRAINT chk_watch_pool_alert_mask_subset ON stock.watch_pool IS
    '观察池主表双层10灯位图子集不变式：bits 0-4（基本面五灯）与 bits 8-12（量价五灯）命中位必须是有效评估位的子集。';
COMMENT ON CONSTRAINT chk_watch_daily_track_alert_mask_subset ON stock.watch_daily_track IS
    '观察池日轨表双层10灯位图子集不变式：命中位必须是有效评估位的子集，杜绝未评估位出现假警报。';

-- ============================================================================
-- 2. 观察池主表升级：新轨道枚举、透明退出规则、幂等键、快照序号与历史列 @deprecated 标注
-- ============================================================================

ALTER TABLE stock.watch_pool
    DROP CONSTRAINT IF EXISTS watch_pool_strategy_track_check;

ALTER TABLE stock.watch_pool
    ADD CONSTRAINT watch_pool_strategy_track_check
    CHECK (
        strategy_track IN (
            'SWING_TRACK',
            'TREND_TRACK',
            'FACTOR_TRACK',
            'MANUAL_TRACK',
            'D2_SHORT_MID',
            'LONG_ACCUM_S1_S4'
        )
    );

ALTER TABLE stock.watch_pool
    ADD COLUMN IF NOT EXISTS request_idempotency_key TEXT,
    ADD COLUMN IF NOT EXISTS stop_loss_pct DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS max_drawdown_exit_pct DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS exit_on_ma20_break BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS max_hold_sessions INTEGER,
    ADD COLUMN IF NOT EXISTS last_synced_snapshot_seq BIGINT,
    ADD COLUMN IF NOT EXISTS exit_triggers_summary TEXT;

ALTER TABLE stock.watch_pool
    DROP CONSTRAINT IF EXISTS chk_watch_pool_req_idem_not_blank;
ALTER TABLE stock.watch_pool
    ADD CONSTRAINT chk_watch_pool_req_idem_not_blank
    CHECK (request_idempotency_key IS NULL OR BTRIM(request_idempotency_key) <> '');

CREATE UNIQUE INDEX IF NOT EXISTS uq_watch_pool_req_idem
    ON stock.watch_pool (request_idempotency_key)
    WHERE request_idempotency_key IS NOT NULL;

ALTER TABLE stock.watch_pool
    DROP CONSTRAINT IF EXISTS chk_watch_pool_exit_rules;
ALTER TABLE stock.watch_pool
    ADD CONSTRAINT chk_watch_pool_exit_rules
    CHECK (
        (stop_loss_pct IS NULL OR (stop_loss_pct > -1.0 AND stop_loss_pct < 0.0))
        AND (max_drawdown_exit_pct IS NULL OR (max_drawdown_exit_pct > -1.0 AND max_drawdown_exit_pct < 0.0))
        AND (max_hold_sessions IS NULL OR max_hold_sessions > 0)
        AND (last_synced_snapshot_seq IS NULL OR last_synced_snapshot_seq >= 0)
    );

COMMENT ON COLUMN stock.watch_pool.episode_id IS
    '@deprecated 历史兼容 D2 周期标识（V3.2 新记录恒为 NULL，保留以兼容既有存量行唯一键 uq_watch_pool_biz）。';
COMMENT ON COLUMN stock.watch_pool.d2_state IS
    '@deprecated 历史兼容 D2 状态列（V3.2 新写入恒为 NOT_APPLICABLE，现行状态改由 track_signal_status 表达）。';
COMMENT ON COLUMN stock.watch_pool.strategy_track IS
    '策略跟踪轨道，V3.2 现行枚举：SWING_TRACK、TREND_TRACK、FACTOR_TRACK、MANUAL_TRACK（兼容历史值 D2_SHORT_MID、LONG_ACCUM_S1_S4）。';
COMMENT ON COLUMN stock.watch_pool.request_idempotency_key IS
    '可选入池请求幂等键（非空时全局唯一，用于客户端重试防重，不纳入个人资产备份导出）。';
COMMENT ON COLUMN stock.watch_pool.stop_loss_pct IS
    '系统策略固定止损阈值（小数比率，范围 (-1, 0)，如 -0.08 表示 -8%；MANUAL 永不自动触发）。';
COMMENT ON COLUMN stock.watch_pool.max_drawdown_exit_pct IS
    '系统策略当前高点回撤退出阈值（小数比率，范围 (-1, 0)，基于 current_drawdown_hfq 判定；MANUAL 永不自动触发）。';
COMMENT ON COLUMN stock.watch_pool.exit_on_ma20_break IS
    '系统策略是否启用跌破 MA20 趋势线（hfq_close < hfq_ma20 * 0.97）自动退出（MANUAL 永不自动触发）。';
COMMENT ON COLUMN stock.watch_pool.max_hold_sessions IS
    '系统策略最大持有官方交易日数（正整数，按官方交易日历独立计数，停牌日亦到期触发；MANUAL 永不自动触发）。';
COMMENT ON COLUMN stock.watch_pool.last_synced_snapshot_seq IS
    '该观察记录最近一次成功同步日轨时所基于的数据湖快照序号（用于按快照序号幂等重试）。';
COMMENT ON COLUMN stock.watch_pool.exit_triggers_summary IS
    '自动退出当日全部命中的规则编码摘要（逗号分隔，按优先级 STOP_LOSS>MAX_DRAWDOWN>MA20_BREAK>MAX_HOLD 排序，可为空）。';
COMMENT ON CONSTRAINT watch_pool_strategy_track_check ON stock.watch_pool IS
    '观察池策略跟踪轨道合法枚举约束（含 V3.2 现代轨道与历史兼容轨道）。';
COMMENT ON CONSTRAINT chk_watch_pool_req_idem_not_blank ON stock.watch_pool IS
    '观察池请求幂等键禁止为空白字符串。';
COMMENT ON CONSTRAINT chk_watch_pool_exit_rules ON stock.watch_pool IS
    '观察池透明退出阈值范围约束：止损与回撤在 (-1, 0) 内、最大持有交易日数 > 0、快照序号 >= 0。';

-- ============================================================================
-- 3. 观察池每日跟踪表：新增 current_drawdown_hfq、synced_snapshot_seq 与扩展有限值 CHECK
-- ============================================================================

ALTER TABLE stock.watch_daily_track
    ADD COLUMN IF NOT EXISTS current_drawdown_hfq DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS synced_snapshot_seq BIGINT;

ALTER TABLE stock.watch_daily_track
    DROP CONSTRAINT IF EXISTS chk_watch_daily_track_snapshot_seq;
ALTER TABLE stock.watch_daily_track
    ADD CONSTRAINT chk_watch_daily_track_snapshot_seq
    CHECK (synced_snapshot_seq IS NULL OR synced_snapshot_seq >= 0);

ALTER TABLE stock.watch_daily_track
    DROP CONSTRAINT IF EXISTS chk_watch_daily_track_finite_metrics;

ALTER TABLE stock.watch_daily_track
    ADD CONSTRAINT chk_watch_daily_track_finite_metrics
    CHECK (
        (cum_return_hfq IS NULL OR (cum_return_hfq > '-Infinity'::double precision AND cum_return_hfq < 'Infinity'::double precision))
        AND (max_gain_hfq IS NULL OR (max_gain_hfq > '-Infinity'::double precision AND max_gain_hfq < 'Infinity'::double precision))
        AND (max_drawdown_hfq IS NULL OR (max_drawdown_hfq > '-Infinity'::double precision AND max_drawdown_hfq <= 0.0))
        AND (current_drawdown_hfq IS NULL OR (current_drawdown_hfq > '-Infinity'::double precision AND current_drawdown_hfq <= 0.0))
        AND (excess_return_hs300 IS NULL OR (excess_return_hs300 > '-Infinity'::double precision AND excess_return_hs300 < 'Infinity'::double precision))
        AND (moneyflow_net_yuan IS NULL OR (moneyflow_net_yuan > '-Infinity'::double precision AND moneyflow_net_yuan < 'Infinity'::double precision))
    );

COMMENT ON COLUMN stock.watch_daily_track.d2_state IS
    '@deprecated 历史兼容 D2 状态列（V3.2 新写入恒为 NOT_APPLICABLE，现行日轨状态改由 track_signal_status 表达）。';
COMMENT ON COLUMN stock.watch_daily_track.current_drawdown_hfq IS
    '当日相对截至当日最高收盘价的当前后复权回撤（<= 0，与全程历史最大回撤 max_drawdown_hfq 严格分列，供回撤退出判定）。';
COMMENT ON COLUMN stock.watch_daily_track.synced_snapshot_seq IS
    '生成或最近更新本条日轨所依赖的数据湖快照发布序号（非负整数）。';
COMMENT ON CONSTRAINT chk_watch_daily_track_snapshot_seq ON stock.watch_daily_track IS
    '观察池日轨同步快照序号非负约束。';
COMMENT ON CONSTRAINT chk_watch_daily_track_finite_metrics ON stock.watch_daily_track IS
    '观察池每日跟踪数值安全约束：累计收益、最大浮盈、历史最大回撤、当前回撤、超额收益与主力资金净额均禁 NaN/±Inf，且两类回撤不超过 0。';

-- ============================================================================
-- 4. active_snapshot：绑定 schema_contract_version（存量回填 v2.7，不留长期默认）
-- ============================================================================

ALTER TABLE stock.active_snapshot
    ADD COLUMN IF NOT EXISTS schema_contract_version TEXT;

UPDATE stock.active_snapshot
SET schema_contract_version = 'v2.7'
WHERE schema_contract_version IS NULL;

ALTER TABLE stock.active_snapshot
    ALTER COLUMN schema_contract_version SET NOT NULL;

ALTER TABLE stock.active_snapshot
    DROP CONSTRAINT IF EXISTS chk_active_snapshot_schema_ver;

ALTER TABLE stock.active_snapshot
    ADD CONSTRAINT chk_active_snapshot_schema_ver
    CHECK (BTRIM(schema_contract_version) <> '');

COMMENT ON COLUMN stock.active_snapshot.schema_contract_version IS
    '当前活跃不可变快照绑定的物理 Schema 契约版本（如 v2.7 或 v3.0，不设长期默认，新发布必须显式传入并与 manifest.json 一致）。';
COMMENT ON CONSTRAINT chk_active_snapshot_schema_ver ON stock.active_snapshot IS
    '活跃快照物理 Schema 契约版本非空串约束。';

-- ============================================================================
-- 5. job_runs：扩展 VERIFYING_GATE、契约版本、门禁认证与覆盖起止日（闭合 AUDIT-P0-01）
-- ============================================================================

ALTER TABLE stock.job_runs
    DROP CONSTRAINT IF EXISTS job_runs_status_check;

ALTER TABLE stock.job_runs
    ADD CONSTRAINT job_runs_status_check
    CHECK (
        status IN (
            'RUNNING',
            'VERIFYING_GATE',
            'SUCCESS',
            'WAIT_SOURCE_READY',
            'SUSPENDED_QUOTA',
            'FAILED',
            'CANCELLED'
        )
    );

ALTER TABLE stock.job_runs
    ADD COLUMN IF NOT EXISTS schema_contract_version TEXT,
    ADD COLUMN IF NOT EXISTS gate_verified BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS coverage_start_date DATE,
    ADD COLUMN IF NOT EXISTS coverage_end_date DATE;

UPDATE stock.job_runs
SET schema_contract_version = 'v2.7'
WHERE schema_contract_version IS NULL;

ALTER TABLE stock.job_runs
    DROP CONSTRAINT IF EXISTS chk_job_runs_gate_verified_consistent;

ALTER TABLE stock.job_runs
    ADD CONSTRAINT chk_job_runs_gate_verified_consistent
    CHECK (
        NOT gate_verified
        OR (
            status = 'SUCCESS'
            AND schema_contract_version IS NOT NULL
            AND BTRIM(schema_contract_version) <> ''
        )
    );

ALTER TABLE stock.job_runs
    DROP CONSTRAINT IF EXISTS chk_job_runs_stage2_v3_gate;

ALTER TABLE stock.job_runs
    ADD CONSTRAINT chk_job_runs_stage2_v3_gate
    CHECK (
        schema_contract_version = 'v2.7'
        OR job_kind <> 'STAGE2_SHORT_WINDOW'
        OR status <> 'SUCCESS'
        OR (
            gate_verified = TRUE
            AND schema_contract_version IS NOT NULL
            AND BTRIM(schema_contract_version) <> ''
        )
    );

ALTER TABLE stock.job_runs
    DROP CONSTRAINT IF EXISTS chk_job_runs_coverage_range;

ALTER TABLE stock.job_runs
    ADD CONSTRAINT chk_job_runs_coverage_range
    CHECK (
        coverage_start_date IS NULL
        OR coverage_end_date IS NULL
        OR coverage_end_date >= coverage_start_date
    );

COMMENT ON COLUMN stock.job_runs.status IS
    '任务执行状态，枚举：RUNNING、VERIFYING_GATE（后置质量门禁核验中）、SUCCESS、WAIT_SOURCE_READY、SUSPENDED_QUOTA、FAILED、CANCELLED。';
COMMENT ON COLUMN stock.job_runs.schema_contract_version IS
    '任务执行所绑定的物理 Schema 契约版本（存量历史回填 v2.7，V3 新任务显式传 v3.0，无长期默认）。';
COMMENT ON COLUMN stock.job_runs.gate_verified IS
    '该任务是否已完整通过 V3 六项后置质量门禁核验（仅门禁全过并在原子写 SUCCESS 时置 TRUE）。';
COMMENT ON COLUMN stock.job_runs.coverage_start_date IS
    '本任务实际覆盖的官方交易日区间起日（可为空）。';
COMMENT ON COLUMN stock.job_runs.coverage_end_date IS
    '本任务实际覆盖的官方交易日区间止日（可为空，非空时须 >= coverage_start_date）。';
COMMENT ON CONSTRAINT job_runs_status_check ON stock.job_runs IS
    '任务运行状态合法枚举约束（含 VERIFYING_GATE 门禁核验中间态，防门禁未过提前落 SUCCESS）。';
COMMENT ON CONSTRAINT chk_job_runs_gate_verified_consistent ON stock.job_runs IS
    '门禁认证标记一致性约束：gate_verified=TRUE 时任务状态必须为 SUCCESS 且绑定非空契约版本。';
COMMENT ON CONSTRAINT chk_job_runs_stage2_v3_gate ON stock.job_runs IS
    'V3 Stage 2 门禁原子护栏：除旧 v2.7 历史记录外，STAGE2_SHORT_WINDOW 仅在 gate_verified=TRUE 且绑定契约版本时才允许标记 SUCCESS。';
COMMENT ON CONSTRAINT chk_job_runs_coverage_range ON stock.job_runs IS
    '任务覆盖起止日期合法顺序约束。';
