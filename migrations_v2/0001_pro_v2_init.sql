-- Stock A x Tushare Pro V2 独立新库 (stock_a_v2) 初始化迁移 0001
-- 作用域：仅 127.0.0.1:5432/stock_a_v2 的 stock schema，共 8 张轻量状态/监控/读租约表（< 60 MB）。

-- 1. 逐日五波段就绪水印表
CREATE TABLE IF NOT EXISTS stock.pro_v2_wave_watermark (
    trade_date DATE NOT NULL,
    wave_code TEXT NOT NULL CHECK (
        wave_code IN ('W0_PREOPEN', 'W0_EOD_VERIFY', 'W1', 'W2', 'W3', 'W4')
    ),
    status TEXT NOT NULL CHECK (
        status IN ('PENDING', 'RUNNING', 'READY', 'WAIT_SOURCE_READY', 'FAILED', 'PARTIAL')
    ),
    row_count INTEGER NOT NULL DEFAULT 0 CHECK (row_count >= 0),
    w4_coverage_ratio DOUBLE PRECISION CHECK (
        w4_coverage_ratio IS NULL
        OR (w4_coverage_ratio >= 0.0 AND w4_coverage_ratio <= 1.0)
    ),
    elapsed_ms INTEGER NOT NULL DEFAULT 0 CHECK (elapsed_ms >= 0),
    detail_note TEXT,
    completed_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (trade_date, wave_code)
);

COMMENT ON TABLE stock.pro_v2_wave_watermark IS 'Tushare Pro V2 逐日五波段就绪水印表，记录每个交易日各波段完成状态与覆盖度，严禁以全局最新日冒充历史日状态。';
COMMENT ON COLUMN stock.pro_v2_wave_watermark.trade_date IS '官方交易日期（北京时间自然日，对应 SSE trade_cal）。';
COMMENT ON COLUMN stock.pro_v2_wave_watermark.wave_code IS '波段编码，枚举：W0_PREOPEN、W0_EOD_VERIFY、W1、W2、W3、W4。';
COMMENT ON COLUMN stock.pro_v2_wave_watermark.status IS '波段就绪状态，枚举：PENDING、RUNNING、READY、WAIT_SOURCE_READY、FAILED、PARTIAL。';
COMMENT ON COLUMN stock.pro_v2_wave_watermark.row_count IS '本波段写入或核验的有效记录行数（单位：行，非负整数）。';
COMMENT ON COLUMN stock.pro_v2_wave_watermark.w4_coverage_ratio IS 'Wave 4 财报与筹码定向更新覆盖率（小数比例 0.0-1.0；非 W4 波段可为 NULL）。';
COMMENT ON COLUMN stock.pro_v2_wave_watermark.elapsed_ms IS '本波段最近一次执行耗时（单位：毫秒，非负整数）。';
COMMENT ON COLUMN stock.pro_v2_wave_watermark.detail_note IS '波段执行摘要或缺失源说明（可为空）。';
COMMENT ON COLUMN stock.pro_v2_wave_watermark.completed_at IS '本波段达到 READY 状态的带时区完成时间（未完成时为 NULL）。';
COMMENT ON COLUMN stock.pro_v2_wave_watermark.updated_at IS '本水印行最近一次写入的带时区时间戳。';

-- 2. 当前活跃不可变快照指针表（单行）
CREATE TABLE IF NOT EXISTS stock.pro_v2_active_snapshot (
    singleton_id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (singleton_id = 1),
    active_snapshot_dir TEXT NOT NULL,
    snapshot_seq BIGINT NOT NULL CHECK (snapshot_seq >= 0),
    latest_trade_date DATE,
    published_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_by_job_id BIGINT
);

COMMENT ON TABLE stock.pro_v2_active_snapshot IS 'Tushare Pro V2 当前活跃不可变快照单行指针表，由 pg_advisory_lock 串行发布事务原子切换。';
COMMENT ON COLUMN stock.pro_v2_active_snapshot.singleton_id IS '单行约束主键，恒定为 1。';
COMMENT ON COLUMN stock.pro_v2_active_snapshot.active_snapshot_dir IS '当前活跃快照相对目录名（格式 v_YYYYMMDD_HHMMSS_seq6_rand6，位于 derived/snapshots/ 下）。';
COMMENT ON COLUMN stock.pro_v2_active_snapshot.snapshot_seq IS '单调递增快照发布序号（无量纲整数，供前端缓存失效监听）。';
COMMENT ON COLUMN stock.pro_v2_active_snapshot.latest_trade_date IS '当前活跃快照已覆盖的最新官方交易日（冷启动空湖可为 NULL）。';
COMMENT ON COLUMN stock.pro_v2_active_snapshot.published_at IS '当前活跃快照原子发布的带时区时间戳。';
COMMENT ON COLUMN stock.pro_v2_active_snapshot.updated_by_job_id IS '触发本次快照发布的任务运行编号（关联 pro_v2_job_runs.job_run_id，可为空）。';

-- 3. 全量回补与 Wave 4 断点续传检查点表
CREATE TABLE IF NOT EXISTS stock.pro_v2_backfill_checkpoint (
    domain TEXT NOT NULL,
    batch_window_id TEXT NOT NULL,
    shard_key TEXT NOT NULL,
    status TEXT NOT NULL CHECK (
        status IN ('PENDING', 'INBOX_WRITTEN', 'MERGED', 'FAILED', 'SUSPENDED_QUOTA')
    ),
    inbox_rel_path TEXT,
    row_count INTEGER NOT NULL DEFAULT 0 CHECK (row_count >= 0),
    report_period DATE,
    source_ann_or_modify_date DATE,
    fetched_at TIMESTAMPTZ,
    merged_at TIMESTAMPTZ,
    error_message TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (domain, batch_window_id, shard_key)
);

CREATE INDEX IF NOT EXISTS idx_pro_v2_backfill_checkpoint_status
    ON stock.pro_v2_backfill_checkpoint (domain, status);

COMMENT ON TABLE stock.pro_v2_backfill_checkpoint IS 'Tushare Pro V2 全量 5 年回补与 Wave 4 定向采集断点续传检查点表，记录 _inbox 落盘路径、合桶状态与单股已采指纹。';
COMMENT ON COLUMN stock.pro_v2_backfill_checkpoint.domain IS '数据域名称（如 daily、income、fina_indicator、pledge_stat 等）。';
COMMENT ON COLUMN stock.pro_v2_backfill_checkpoint.batch_window_id IS '固定业务批次标识（防跨午夜漂移作废，如 INIT_5Y 或 W4_20261223）。';
COMMENT ON COLUMN stock.pro_v2_backfill_checkpoint.shard_key IS '分片业务键（交易日、年月、股票批次号或 ts_code）。';
COMMENT ON COLUMN stock.pro_v2_backfill_checkpoint.status IS '分片进度状态，枚举：PENDING、INBOX_WRITTEN、MERGED、FAILED、SUSPENDED_QUOTA。';
COMMENT ON COLUMN stock.pro_v2_backfill_checkpoint.inbox_rel_path IS '两级刷盘协议中已写入 _inbox 的相对分片路径（合并清理后可置空）。';
COMMENT ON COLUMN stock.pro_v2_backfill_checkpoint.row_count IS '本分片采集到的有效记录行数（单位：行，非负整数）。';
COMMENT ON COLUMN stock.pro_v2_backfill_checkpoint.report_period IS '单股财报类已采指纹对应的最新报告期（非财报域为 NULL）。';
COMMENT ON COLUMN stock.pro_v2_backfill_checkpoint.source_ann_or_modify_date IS '单股已采指纹对应的来源公告日或变更日（用于跳过 7 天并集重复拉取，可为空）。';
COMMENT ON COLUMN stock.pro_v2_backfill_checkpoint.fetched_at IS '本分片完成拉取落盘的带时区时间戳（未拉取为 NULL）。';
COMMENT ON COLUMN stock.pro_v2_backfill_checkpoint.merged_at IS '本分片在发布锁内原子合并进 raw/ 的带时区时间戳（未合并为 NULL）。';
COMMENT ON COLUMN stock.pro_v2_backfill_checkpoint.error_message IS '失败或配额挂起时的中文错误摘要（正常时为 NULL）。';
COMMENT ON COLUMN stock.pro_v2_backfill_checkpoint.updated_at IS '本检查点记录最近一次更新的带时区时间戳。';

-- 4. 任务运行审计日志表
CREATE TABLE IF NOT EXISTS stock.pro_v2_job_runs (
    job_run_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job_kind TEXT NOT NULL,
    wave_code TEXT CHECK (
        wave_code IS NULL
        OR wave_code IN ('W0_PREOPEN', 'W0_EOD_VERIFY', 'W1', 'W2', 'W3', 'W4', 'BACKFILL', 'GC', 'MAINTENANCE')
    ),
    target_trade_date DATE,
    status TEXT NOT NULL CHECK (
        status IN ('RUNNING', 'SUCCESS', 'WAIT_SOURCE_READY', 'SUSPENDED_QUOTA', 'FAILED', 'CANCELLED')
    ),
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    elapsed_ms INTEGER CHECK (elapsed_ms IS NULL OR elapsed_ms >= 0),
    snapshot_seq_after BIGINT CHECK (snapshot_seq_after IS NULL OR snapshot_seq_after >= 0),
    summary_text TEXT,
    error_code TEXT,
    error_message TEXT
);

CREATE INDEX IF NOT EXISTS idx_pro_v2_job_runs_started_at
    ON stock.pro_v2_job_runs (started_at DESC);

COMMENT ON TABLE stock.pro_v2_job_runs IS 'Tushare Pro V2 采集、计算、快照发布与 GC 任务运行审计日志表。';
COMMENT ON COLUMN stock.pro_v2_job_runs.job_run_id IS '任务运行自增主键编号。';
COMMENT ON COLUMN stock.pro_v2_job_runs.job_kind IS '任务类型标识（如 DAILY_WAVE、FULL_BACKFILL、SNAPSHOT_GC、WATCH_TRACK）。';
COMMENT ON COLUMN stock.pro_v2_job_runs.wave_code IS '关联波段或运维类别编码（可为空）。';
COMMENT ON COLUMN stock.pro_v2_job_runs.target_trade_date IS '任务目标官方交易日（全局维护任务可为 NULL）。';
COMMENT ON COLUMN stock.pro_v2_job_runs.status IS '任务执行状态，枚举：RUNNING、SUCCESS、WAIT_SOURCE_READY、SUSPENDED_QUOTA、FAILED、CANCELLED。';
COMMENT ON COLUMN stock.pro_v2_job_runs.started_at IS '任务开始执行的带时区时间戳。';
COMMENT ON COLUMN stock.pro_v2_job_runs.finished_at IS '任务结束执行的带时区时间戳（运行中为 NULL）。';
COMMENT ON COLUMN stock.pro_v2_job_runs.elapsed_ms IS '任务总耗时（单位：毫秒，运行中为 NULL）。';
COMMENT ON COLUMN stock.pro_v2_job_runs.snapshot_seq_after IS '任务完成后对应的最新活跃快照序号（未发布快照时为 NULL）。';
COMMENT ON COLUMN stock.pro_v2_job_runs.summary_text IS '任务执行结果中文摘要（可为空）。';
COMMENT ON COLUMN stock.pro_v2_job_runs.error_code IS '失败或阻断时的规范错误码（正常时为 NULL）。';
COMMENT ON COLUMN stock.pro_v2_job_runs.error_message IS '失败或阻断时的中文错误详情（正常时为 NULL）。';

-- 5. 用户自选股配置表
CREATE TABLE IF NOT EXISTS stock.pro_v2_user_watchlist (
    ts_code TEXT NOT NULL,
    group_name TEXT NOT NULL DEFAULT '默认自选',
    sort_order INTEGER NOT NULL DEFAULT 0,
    user_note TEXT,
    source_tag TEXT NOT NULL DEFAULT 'MANUAL' CHECK (
        source_tag IN ('MANUAL', 'LEGACY_IMPORTED', 'RESTORE')
    ),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (ts_code, group_name)
);

COMMENT ON TABLE stock.pro_v2_user_watchlist IS 'Tushare Pro V2 用户自选股分组配置表，支持手工维护、老库只读导入与个人资产包恢复。';
COMMENT ON COLUMN stock.pro_v2_user_watchlist.ts_code IS '证券规范后缀代码（如 000001.SZ、600519.SH、430047.BJ）。';
COMMENT ON COLUMN stock.pro_v2_user_watchlist.group_name IS '自选股分组名称（默认：默认自选）。';
COMMENT ON COLUMN stock.pro_v2_user_watchlist.sort_order IS '分组内展示排序序号（升序排列，整数）。';
COMMENT ON COLUMN stock.pro_v2_user_watchlist.user_note IS '用户自定义自选股备注（可为空）。';
COMMENT ON COLUMN stock.pro_v2_user_watchlist.source_tag IS '记录来源标记，枚举：MANUAL、LEGACY_IMPORTED、RESTORE。';
COMMENT ON COLUMN stock.pro_v2_user_watchlist.created_at IS '首次加入自选股的带时区时间戳。';
COMMENT ON COLUMN stock.pro_v2_user_watchlist.updated_at IS '最近一次更新自选股属性的带时区时间戳。';

-- 6. 观察池持续监控主表（升级保留原 FEP/Focus 监控）
CREATE TABLE IF NOT EXISTS stock.pro_v2_watch_pool (
    watch_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ts_code TEXT NOT NULL,
    episode_id TEXT,
    strategy_track TEXT NOT NULL CHECK (
        strategy_track IN ('D2_SHORT_MID', 'LONG_ACCUM_S1_S4', 'MANUAL_TRACK')
    ),
    entry_source TEXT NOT NULL CHECK (
        entry_source IN ('SYSTEM_SCREEN', 'FACTOR_SIGNAL', 'AGY_V4', 'ASTRA_V4', 'MANUAL', 'LEGACY_IMPORTED')
    ),
    entry_date DATE NOT NULL,
    entry_raw_close DOUBLE PRECISION CHECK (entry_raw_close IS NULL OR entry_raw_close > 0),
    entry_hfq_close DOUBLE PRECISION CHECK (entry_hfq_close IS NULL OR entry_hfq_close > 0),
    entry_reason TEXT NOT NULL DEFAULT '',
    user_note TEXT,
    watch_status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (
        watch_status IN ('ACTIVE', 'EXITED', 'UNDONE')
    ),
    d2_state TEXT NOT NULL DEFAULT 'NOT_APPLICABLE',
    alert_flags SMALLINT NOT NULL DEFAULT 0 CHECK (alert_flags >= 0),
    exit_date DATE,
    exit_hfq_close DOUBLE PRECISION CHECK (exit_hfq_close IS NULL OR exit_hfq_close > 0),
    exit_reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_pro_v2_watch_pool_biz
    ON stock.pro_v2_watch_pool (
        ts_code,
        strategy_track,
        entry_source,
        entry_date,
        COALESCE(episode_id, '')
    );

CREATE INDEX IF NOT EXISTS idx_pro_v2_watch_pool_status
    ON stock.pro_v2_watch_pool (watch_status, entry_date DESC);

COMMENT ON TABLE stock.pro_v2_watch_pool IS 'Tushare Pro V2 观察池持续监控主表，维护正交双状态轴（watch_status 与 d2_state/alert_flags）并冻结入池基准价与理由。';
COMMENT ON COLUMN stock.pro_v2_watch_pool.watch_id IS '观察池记录自增主键编号。';
COMMENT ON COLUMN stock.pro_v2_watch_pool.ts_code IS '证券规范后缀代码（如 000001.SZ）。';
COMMENT ON COLUMN stock.pro_v2_watch_pool.episode_id IS '关联的 D2 周期标识（手工入池无结构锚点时为 NULL）。';
COMMENT ON COLUMN stock.pro_v2_watch_pool.strategy_track IS '策略跟踪轨道，枚举：D2_SHORT_MID、LONG_ACCUM_S1_S4、MANUAL_TRACK。';
COMMENT ON COLUMN stock.pro_v2_watch_pool.entry_source IS '入池来源，枚举：SYSTEM_SCREEN、FACTOR_SIGNAL、AGY_V4、ASTRA_V4、MANUAL、LEGACY_IMPORTED。';
COMMENT ON COLUMN stock.pro_v2_watch_pool.entry_date IS '正式入池官方交易日。';
COMMENT ON COLUMN stock.pro_v2_watch_pool.entry_raw_close IS '入池当日冻结未复权收盘价（单位：元，防除权跳价，可为空）。';
COMMENT ON COLUMN stock.pro_v2_watch_pool.entry_hfq_close IS '入池当日冻结静态后复权收盘价（单位：元，用于复权收益计算，可为空）。';
COMMENT ON COLUMN stock.pro_v2_watch_pool.entry_reason IS '入池当日冻结的 17:20 理由摘要（晚到数据永不倒改）。';
COMMENT ON COLUMN stock.pro_v2_watch_pool.user_note IS '用户每日复盘心得与跟踪笔记（可为空）。';
COMMENT ON COLUMN stock.pro_v2_watch_pool.watch_status IS '观察池生命周期状态，枚举：ACTIVE、EXITED、UNDONE（MANUAL 来源永不自动退出）。';
COMMENT ON COLUMN stock.pro_v2_watch_pool.d2_state IS '只读同步的全市场 D2 状态（手工无锚时为 NOT_APPLICABLE，绝不反写全市场 D2）。';
COMMENT ON COLUMN stock.pro_v2_watch_pool.alert_flags IS '当日最新排雷与异动位掩码（非负整数，0 表示当前无已触发警报）。';
COMMENT ON COLUMN stock.pro_v2_watch_pool.exit_date IS '策略退出归档的官方交易日（仍在观察中或撤销时为 NULL）。';
COMMENT ON COLUMN stock.pro_v2_watch_pool.exit_hfq_close IS '退出当日静态后复权收盘价（单位：元，未退出时为 NULL）。';
COMMENT ON COLUMN stock.pro_v2_watch_pool.exit_reason IS '策略退出或撤销原因说明（可为空）。';
COMMENT ON COLUMN stock.pro_v2_watch_pool.created_at IS '记录首次创建的带时区时间戳。';
COMMENT ON COLUMN stock.pro_v2_watch_pool.updated_at IS '记录最近一次更新的带时区时间戳。';

-- 7. 观察池每日自动跟踪记录表
CREATE TABLE IF NOT EXISTS stock.pro_v2_watch_daily_track (
    watch_id BIGINT NOT NULL REFERENCES stock.pro_v2_watch_pool (watch_id) ON DELETE CASCADE,
    trade_date DATE NOT NULL,
    holding_sessions INTEGER NOT NULL CHECK (holding_sessions >= 0),
    hfq_close DOUBLE PRECISION CHECK (hfq_close IS NULL OR hfq_close > 0),
    cum_return_hfq DOUBLE PRECISION,
    max_gain_hfq DOUBLE PRECISION,
    max_drawdown_hfq DOUBLE PRECISION,
    excess_return_hs300 DOUBLE PRECISION,
    d2_state TEXT NOT NULL DEFAULT 'NOT_APPLICABLE',
    alert_flags SMALLINT NOT NULL DEFAULT 0 CHECK (alert_flags >= 0),
    moneyflow_net_yuan DOUBLE PRECISION,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (watch_id, trade_date)
);

CREATE INDEX IF NOT EXISTS idx_pro_v2_watch_daily_track_trade_date
    ON stock.pro_v2_watch_daily_track (trade_date DESC);

COMMENT ON TABLE stock.pro_v2_watch_daily_track IS 'Tushare Pro V2 观察池每日盘后跟踪明细表，按官方交易日历计算持有日数与静态后复权收益回撤。';
COMMENT ON COLUMN stock.pro_v2_watch_daily_track.watch_id IS '关联观察池主表主键（外键引用 pro_v2_watch_pool.watch_id）。';
COMMENT ON COLUMN stock.pro_v2_watch_daily_track.trade_date IS '跟踪统计对应的官方交易日。';
COMMENT ON COLUMN stock.pro_v2_watch_daily_track.holding_sessions IS '基于 trade_cal 精确计算的 [entry_date, trade_date] 持有交易日数（单位：日，非负整数）。';
COMMENT ON COLUMN stock.pro_v2_watch_daily_track.hfq_close IS '当日静态后复权收盘价（单位：元；停牌或缺失时可为 NULL）。';
COMMENT ON COLUMN stock.pro_v2_watch_daily_track.cum_return_hfq IS '自入池以来基于静态后复权的累计收益率（小数比例，如 0.15 表示 +15%，可为空）。';
COMMENT ON COLUMN stock.pro_v2_watch_daily_track.max_gain_hfq IS '自入池以来截至当日的最大复权浮盈比例（小数比例，可为空）。';
COMMENT ON COLUMN stock.pro_v2_watch_daily_track.max_drawdown_hfq IS '自入池以来截至当日的最大复权回撤比例（小数比例，通常 <= 0，可为空）。';
COMMENT ON COLUMN stock.pro_v2_watch_daily_track.excess_return_hs300 IS '相对沪深300指数的同期超额收益率（小数比例，可为空）。';
COMMENT ON COLUMN stock.pro_v2_watch_daily_track.d2_state IS '当日只读同步的全市场 D2 状态（无锚标 NOT_APPLICABLE）。';
COMMENT ON COLUMN stock.pro_v2_watch_daily_track.alert_flags IS '当日排雷与晚到预警位掩码（非负整数）。';
COMMENT ON COLUMN stock.pro_v2_watch_daily_track.moneyflow_net_yuan IS '当日主力资金净流入金额（单位：元，W2 未到时为 NULL）。';
COMMENT ON COLUMN stock.pro_v2_watch_daily_track.updated_at IS '本跟踪记录最近一次更新的带时区时间戳。';

-- 8. 跨进程不可变快照读租约表（含 lease_token UUID 防 Windows PID 复用误删）
CREATE TABLE IF NOT EXISTS stock.pro_v2_snapshot_leases (
    snapshot_dir TEXT NOT NULL,
    lease_token UUID NOT NULL,
    holder_pid INTEGER NOT NULL CHECK (holder_pid > 0),
    host TEXT NOT NULL,
    acquired_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (snapshot_dir, lease_token)
);

CREATE INDEX IF NOT EXISTS idx_pro_v2_snapshot_leases_expires_at
    ON stock.pro_v2_snapshot_leases (expires_at);

COMMENT ON TABLE stock.pro_v2_snapshot_leases IS 'Tushare Pro V2 跨进程不可变快照读租约表，使用 lease_token UUID 防止 Windows PID 复用导致误删在用快照。';
COMMENT ON COLUMN stock.pro_v2_snapshot_leases.snapshot_dir IS '被持有的不可变快照相对目录名（位于 derived/snapshots/ 下）。';
COMMENT ON COLUMN stock.pro_v2_snapshot_leases.lease_token IS '单次读会话唯一 UUID 租约令牌（与 snapshot_dir 构成联合主键，防 PID 复用冲突）。';
COMMENT ON COLUMN stock.pro_v2_snapshot_leases.holder_pid IS '持有该读租约的本机操作系统进程号（正整数）。';
COMMENT ON COLUMN stock.pro_v2_snapshot_leases.host IS '持有该读租约的主机名。';
COMMENT ON COLUMN stock.pro_v2_snapshot_leases.acquired_at IS '读租约首次获取的带时区时间戳。';
COMMENT ON COLUMN stock.pro_v2_snapshot_leases.expires_at IS '读租约带时区过期时间（默认 TTL 60 秒，GC 仅回收无未过期租约的旧快照）。';
