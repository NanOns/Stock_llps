-- Stock A x Tushare Pro V2 独立新库 (stock_a_v2) 前向迁移 0002
-- 内容：补齐迁移记录表注释、逐源缺失状态表、观察池多策略唯一键与退出约束、日期化笔记表与因子试验账本表。

-- 1. 增量前向迁移记录表（供 pg_state.py 防重跑与防追改校验）
CREATE TABLE IF NOT EXISTS stock.schema_migrations (
    filename TEXT PRIMARY KEY,
    checksum_sha256 TEXT NOT NULL CHECK (LENGTH(checksum_sha256) = 64),
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE stock.schema_migrations IS 'Tushare Pro V2 独立新库前向迁移应用记录表，用于防止重复执行或追改已应用迁移脚本。';
COMMENT ON COLUMN stock.schema_migrations.filename IS '已应用的迁移 SQL 文件名（如 0001_pro_v2_init.sql）。';
COMMENT ON COLUMN stock.schema_migrations.checksum_sha256 IS '迁移脚本 UTF-8 正文的 64 位小写 SHA-256 校验和。';
COMMENT ON COLUMN stock.schema_migrations.applied_at IS '迁移成功提交落库的带时区时间戳。';

-- 2. 逐日逐波段逐源状态与缺口追踪表（支撑断档日更与单源某交易日缺失补齐）
CREATE TABLE IF NOT EXISTS stock.wave_source_status (
    trade_date DATE NOT NULL,
    wave_code TEXT NOT NULL CHECK (
        wave_code IN ('W0_PREOPEN', 'W0_EOD_VERIFY', 'W1', 'W2', 'W3', 'W4')
    ),
    source_name TEXT NOT NULL CHECK (BTRIM(source_name) <> ''),
    status TEXT NOT NULL CHECK (
        status IN (
            'PENDING',
            'READY',
            'WAIT_SOURCE_READY',
            'LEGALLY_EMPTY',
            'UNSUPPORTED_TIER',
            'FAILED',
            'TRUNCATED'
        )
    ),
    expected_count INTEGER NOT NULL DEFAULT 0 CHECK (expected_count >= 0),
    actual_count INTEGER NOT NULL DEFAULT 0 CHECK (actual_count >= 0),
    missing_summary TEXT,
    next_probe_at TIMESTAMPTZ,
    observed_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (trade_date, wave_code, source_name)
);

CREATE INDEX IF NOT EXISTS idx_wave_source_status_pending
    ON stock.wave_source_status (status, trade_date DESC);

COMMENT ON TABLE stock.wave_source_status IS 'Tushare Pro V2 逐日逐源就绪与缺口追踪表，支撑行情、指数、龙虎榜、两融、大宗等单源某交易日缺失独立补齐。';
COMMENT ON COLUMN stock.wave_source_status.trade_date IS '官方交易日期（对应 SSE trade_cal）。';
COMMENT ON COLUMN stock.wave_source_status.wave_code IS '所属波段编码，枚举：W0_PREOPEN、W0_EOD_VERIFY、W1、W2、W3、W4。';
COMMENT ON COLUMN stock.wave_source_status.source_name IS '具体数据源/接口名称（如 daily、index_daily、top_inst、margin_detail 等）。';
COMMENT ON COLUMN stock.wave_source_status.status IS '单源当日状态，枚举：PENDING、READY、WAIT_SOURCE_READY、LEGALLY_EMPTY、UNSUPPORTED_TIER、FAILED、TRUNCATED。';
COMMENT ON COLUMN stock.wave_source_status.expected_count IS '当日该来源期望覆盖的证券或记录数量（非负整数）。';
COMMENT ON COLUMN stock.wave_source_status.actual_count IS '当日该来源实际成功采集的有效记录数量（非负整数）。';
COMMENT ON COLUMN stock.wave_source_status.missing_summary IS '缺失证券或失败原因摘要说明（正常齐全时为 NULL）。';
COMMENT ON COLUMN stock.wave_source_status.next_probe_at IS '预计下次自动补探或重试的带时区时间（无需重试时为 NULL）。';
COMMENT ON COLUMN stock.wave_source_status.observed_at IS '本机实际观测或采集落盘该来源的带时区时间戳。';
COMMENT ON COLUMN stock.wave_source_status.updated_at IS '本状态行最近一次更新的带时区时间戳。';

-- 3. 观察池主表与自选表硬化（补 strategy_id、替换唯一键、退出非空约束、移除老库导入枚举）
ALTER TABLE stock.user_watchlist
    DROP CONSTRAINT IF EXISTS user_watchlist_source_tag_check;

ALTER TABLE stock.user_watchlist
    ADD CONSTRAINT chk_user_watchlist_source_tag
    CHECK (source_tag IN ('MANUAL', 'RESTORE'));

COMMENT ON TABLE stock.user_watchlist IS 'Tushare Pro V2 用户自选股分组配置表，支持手工维护与轻量个人资产包恢复（不导入老库）。';
COMMENT ON COLUMN stock.user_watchlist.source_tag IS '记录来源标记，枚举：MANUAL、RESTORE。';

ALTER TABLE stock.watch_pool
    ADD COLUMN IF NOT EXISTS strategy_id TEXT NOT NULL DEFAULT '';

COMMENT ON COLUMN stock.watch_pool.strategy_id IS '具体策略或因子信号标识（FACTOR_SIGNAL 来源必填非空，其余来源可为空串，允许同日同股多策略并行入池）。';

ALTER TABLE stock.watch_pool
    DROP CONSTRAINT IF EXISTS watch_pool_entry_source_check;

ALTER TABLE stock.watch_pool
    ADD CONSTRAINT chk_watch_pool_entry_source
    CHECK (entry_source IN ('SYSTEM_SCREEN', 'FACTOR_SIGNAL', 'AGY_V4', 'ASTRA_V4', 'MANUAL'));

ALTER TABLE stock.watch_pool
    DROP CONSTRAINT IF EXISTS chk_watch_pool_strategy_id_required;

ALTER TABLE stock.watch_pool
    ADD CONSTRAINT chk_watch_pool_strategy_id_required
    CHECK (entry_source <> 'FACTOR_SIGNAL' OR BTRIM(strategy_id) <> '');

ALTER TABLE stock.watch_pool
    DROP CONSTRAINT IF EXISTS chk_watch_pool_non_manual_reason;

ALTER TABLE stock.watch_pool
    ADD CONSTRAINT chk_watch_pool_non_manual_reason
    CHECK (entry_source = 'MANUAL' OR BTRIM(entry_reason) <> '');

ALTER TABLE stock.watch_pool
    DROP CONSTRAINT IF EXISTS chk_watch_pool_exit_consistent;

ALTER TABLE stock.watch_pool
    ADD CONSTRAINT chk_watch_pool_exit_consistent
    CHECK (
        watch_status <> 'EXITED'
        OR (exit_date IS NOT NULL AND BTRIM(COALESCE(exit_reason, '')) <> '')
    );

DROP INDEX IF EXISTS stock.uq_watch_pool_biz;

CREATE UNIQUE INDEX IF NOT EXISTS uq_watch_pool_biz
    ON stock.watch_pool (
        ts_code,
        strategy_track,
        entry_source,
        strategy_id,
        entry_date,
        COALESCE(episode_id, '')
    );

COMMENT ON COLUMN stock.watch_pool.entry_source IS '入池来源，枚举：SYSTEM_SCREEN、FACTOR_SIGNAL、AGY_V4、ASTRA_V4、MANUAL（不导入老库）。';
COMMENT ON COLUMN stock.watch_pool.entry_reason IS '入池当日冻结的理由摘要（非 MANUAL 来源必填非空）。';

-- 4. 观察池每日跟踪表补齐预警有效位掩码
ALTER TABLE stock.watch_daily_track
    ADD COLUMN IF NOT EXISTS alert_valid_mask SMALLINT NOT NULL DEFAULT 0
    CHECK (alert_valid_mask >= 0);

COMMENT ON COLUMN stock.watch_daily_track.alert_valid_mask IS '当日排雷与预警项可评估有效位掩码（非负整数，用于区分未知与已核未命中）。';

-- 5. 观察池日期化复盘笔记表
CREATE TABLE IF NOT EXISTS stock.watch_notes (
    note_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    watch_id BIGINT NOT NULL REFERENCES stock.watch_pool (watch_id) ON DELETE CASCADE,
    note_date DATE NOT NULL,
    content TEXT NOT NULL CHECK (BTRIM(content) <> ''),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_watch_notes_watch_date
    ON stock.watch_notes (watch_id, note_date DESC);

COMMENT ON TABLE stock.watch_notes IS 'Tushare Pro V2 观察池日期化复盘笔记表，支持按查看交易日截断展示。';
COMMENT ON COLUMN stock.watch_notes.note_id IS '复盘笔记自增主键编号。';
COMMENT ON COLUMN stock.watch_notes.watch_id IS '关联观察池主表主键（外键引用 watch_pool.watch_id）。';
COMMENT ON COLUMN stock.watch_notes.note_date IS '笔记归属的官方交易日或复盘日期。';
COMMENT ON COLUMN stock.watch_notes.content IS '用户当日复盘笔记正文（必填非空）。';
COMMENT ON COLUMN stock.watch_notes.created_at IS '笔记首次创建的带时区时间戳。';
COMMENT ON COLUMN stock.watch_notes.updated_at IS '笔记最近一次更新的带时区时间戳。';

-- 6. 因子与策略试验账本表
CREATE TABLE IF NOT EXISTS stock.factor_experiments (
    experiment_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    factor_name TEXT NOT NULL CHECK (BTRIM(factor_name) <> ''),
    category TEXT NOT NULL CHECK (
        category IN ('PROPRIETARY', 'PUBLIC_486', 'FUND_CHIP_2000', 'V4_PROMOTED', 'AI_CANDIDATE')
    ),
    stage TEXT NOT NULL DEFAULT 'DRAFT' CHECK (
        stage IN ('DRAFT', 'VERIFIED', 'SHADOW', 'PRODUCTION', 'RETIRED')
    ),
    expression_text TEXT NOT NULL CHECK (BTRIM(expression_text) <> ''),
    direction SMALLINT NOT NULL DEFAULT 1 CHECK (direction IN (-1, 1)),
    horizon_sessions INTEGER NOT NULL CHECK (horizon_sessions > 0),
    train_end_date DATE,
    validation_start_date DATE,
    validation_end_date DATE,
    status TEXT NOT NULL CHECK (
        status IN ('RUNNING', 'PASSED', 'FAILED', 'INSUFFICIENT_EVIDENCE', 'REJECTED')
    ),
    failure_reason TEXT,
    metrics_summary TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_factor_experiments_factor
    ON stock.factor_experiments (factor_name, created_at DESC);

COMMENT ON TABLE stock.factor_experiments IS 'Tushare Pro V2 因子与策略试验账本表，完整记录成功与失败试验以防幸存者偏差。';
COMMENT ON COLUMN stock.factor_experiments.experiment_id IS '试验记录自增主键编号。';
COMMENT ON COLUMN stock.factor_experiments.factor_name IS '被测试因子或策略名称（必填非空）。';
COMMENT ON COLUMN stock.factor_experiments.category IS '因子来源分类，枚举：PROPRIETARY、PUBLIC_486、FUND_CHIP_2000、V4_PROMOTED、AI_CANDIDATE。';
COMMENT ON COLUMN stock.factor_experiments.stage IS '研究生命周期阶段，枚举：DRAFT、VERIFIED、SHADOW、PRODUCTION、RETIRED。';
COMMENT ON COLUMN stock.factor_experiments.expression_text IS '因子或策略声明式表达式正文（必填非空）。';
COMMENT ON COLUMN stock.factor_experiments.direction IS '因子预期方向（1 表示正向越大越好，-1 表示负向越小越好）。';
COMMENT ON COLUMN stock.factor_experiments.horizon_sessions IS '试验评估持有期交易日数（正整数）。';
COMMENT ON COLUMN stock.factor_experiments.train_end_date IS '训练样本截止官方交易日（可为空）。';
COMMENT ON COLUMN stock.factor_experiments.validation_start_date IS '留出验证期起始官方交易日（可为空）。';
COMMENT ON COLUMN stock.factor_experiments.validation_end_date IS '留出验证期结束官方交易日（可为空）。';
COMMENT ON COLUMN stock.factor_experiments.status IS '试验结论状态，枚举：RUNNING、PASSED、FAILED、INSUFFICIENT_EVIDENCE、REJECTED。';
COMMENT ON COLUMN stock.factor_experiments.failure_reason IS '未通过或证据不足时的中文原因说明（通过时可为空）。';
COMMENT ON COLUMN stock.factor_experiments.metrics_summary IS '核心绩效与对照指标摘要文本（如 IC、夏普、双倍成本超额等，可为空）。';
COMMENT ON COLUMN stock.factor_experiments.created_at IS '试验记录创建的带时区时间戳。';
