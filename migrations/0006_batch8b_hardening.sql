-- =============================================================================
-- Stock A × Tushare Pro V2 独立新库前向迁移 0006（Batch 8B 门禁与观察池硬化）
-- 变更范围：
--   1. R2-P1-01：修复 job_runs.chk_job_runs_stage2_v3_gate 三值逻辑漏洞，以
--      COALESCE(schema_contract_version, '') = 'v2.7' 堵死 NULL 绕过门禁写 SUCCESS；
--   2. R2-P1-17：重建 watch_pool.uq_watch_pool_biz 为部分唯一索引
--      WHERE watch_status <> 'UNDONE'，解除当日撤销后同日重入池死锁；
--   3. R2-P0-09：新增 stock.watch_pool_repair_queue 持久化历史补缺触发的观察池
--      待纠错日期区间队列，支撑诊断透出与受控内部 CLI/Service 纠错闭环。
-- =============================================================================

-- 1. R2-P1-01：重建 Stage 2 V3 门禁原子护栏，消除 schema_contract_version IS NULL 三值逻辑放行
ALTER TABLE stock.job_runs
    DROP CONSTRAINT IF EXISTS chk_job_runs_stage2_v3_gate;

ALTER TABLE stock.job_runs
    ADD CONSTRAINT chk_job_runs_stage2_v3_gate
    CHECK (
        COALESCE(schema_contract_version, '') = 'v2.7'
        OR job_kind <> 'STAGE2_SHORT_WINDOW'
        OR status <> 'SUCCESS'
        OR (
            gate_verified = TRUE
            AND schema_contract_version IS NOT NULL
            AND BTRIM(schema_contract_version) <> ''
        )
    );

COMMENT ON CONSTRAINT chk_job_runs_stage2_v3_gate ON stock.job_runs IS
    'V3 Stage 2 门禁原子护栏（0006 修复 NULL 三值绕过）：除旧 v2.7 历史记录外，STAGE2_SHORT_WINDOW 仅在 gate_verified=TRUE 且绑定非空契约版本时才允许标记 SUCCESS。';

-- 2. R2-P1-17：重建观察池业务唯一索引，排除已当日撤销（UNDONE）记录，允许当日撤销后重入池
DROP INDEX IF EXISTS stock.uq_watch_pool_biz;

CREATE UNIQUE INDEX IF NOT EXISTS uq_watch_pool_biz
    ON stock.watch_pool (
        ts_code,
        strategy_track,
        entry_source,
        strategy_id,
        entry_date,
        COALESCE(episode_id, '')
    )
    WHERE watch_status <> 'UNDONE';

COMMENT ON INDEX stock.uq_watch_pool_biz IS
    '观察池活跃/已退出业务唯一键（0006 排除 UNDONE 撤销态，允许当日误操作撤销后同日修正重入池）。';

-- 3. R2-P0-09：历史补缺观察池待纠错日期区间持久化队列（供诊断接口与受控纠错 CLI 消费）
CREATE TABLE IF NOT EXISTS stock.watch_pool_repair_queue (
    repair_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    start_date DATE NOT NULL,
    end_date DATE NOT NULL,
    source_job_run_id BIGINT REFERENCES stock.job_runs (job_run_id) ON DELETE SET NULL,
    snapshot_seq BIGINT,
    affected_watch_count INTEGER NOT NULL DEFAULT 0 CHECK (affected_watch_count >= 0),
    reason TEXT NOT NULL CHECK (BTRIM(reason) <> ''),
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'RESOLVED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at TIMESTAMPTZ,
    resolved_reason TEXT,
    CONSTRAINT chk_watch_pool_repair_queue_range
        CHECK (end_date >= start_date),
    CONSTRAINT chk_watch_pool_repair_queue_seq
        CHECK (snapshot_seq IS NULL OR snapshot_seq >= 0),
    CONSTRAINT chk_watch_pool_repair_queue_resolved_consistent
        CHECK (
            (status = 'PENDING' AND resolved_at IS NULL)
            OR (status = 'RESOLVED' AND resolved_at IS NOT NULL AND BTRIM(COALESCE(resolved_reason, '')) <> '')
        )
);

CREATE INDEX IF NOT EXISTS idx_watch_pool_repair_queue_status
    ON stock.watch_pool_repair_queue (status, start_date ASC, end_date ASC);

COMMENT ON TABLE stock.watch_pool_repair_queue IS
    '观察池历史日轨待纠错区间队列：记录历史单源补缺波及的早于最新日区间，常规日更严禁静默覆写历史日轨，由受控内部 Service/CLI 显式修复后置 RESOLVED。';
COMMENT ON COLUMN stock.watch_pool_repair_queue.repair_id IS
    '待纠错区间自增主键 ID。';
COMMENT ON COLUMN stock.watch_pool_repair_queue.start_date IS
    '受历史补缺影响的观察池日轨起始交易日（含）。';
COMMENT ON COLUMN stock.watch_pool_repair_queue.end_date IS
    '受历史补缺影响的观察池日轨结束交易日（含，须 >= start_date）。';
COMMENT ON COLUMN stock.watch_pool_repair_queue.source_job_run_id IS
    '触发该历史补缺的任务运行 ID（关联 stock.job_runs.job_run_id，可空）。';
COMMENT ON COLUMN stock.watch_pool_repair_queue.snapshot_seq IS
    '历史补缺发布后对应的快照序号（非负整数，可空）。';
COMMENT ON COLUMN stock.watch_pool_repair_queue.affected_watch_count IS
    '登记时已落盘历史日轨落入该区间的观察记录数量（非负整数）。';
COMMENT ON COLUMN stock.watch_pool_repair_queue.reason IS
    '触发待纠错区间的来源补缺摘要说明（非空）。';
COMMENT ON COLUMN stock.watch_pool_repair_queue.status IS
    '待纠错处理状态，枚举：PENDING（待受控纠错）、RESOLVED（已完成纠错）。';
COMMENT ON COLUMN stock.watch_pool_repair_queue.created_at IS
    '待纠错记录创建时间（带时区）。';
COMMENT ON COLUMN stock.watch_pool_repair_queue.resolved_at IS
    '受控纠错完成时间（PENDING 时为 NULL，RESOLVED 时非空）。';
COMMENT ON COLUMN stock.watch_pool_repair_queue.resolved_reason IS
    '受控纠错执行时填写的审计原因说明（RESOLVED 时非空）。';
COMMENT ON CONSTRAINT chk_watch_pool_repair_queue_range ON stock.watch_pool_repair_queue IS
    '待纠错区间日期顺序约束：end_date >= start_date。';
COMMENT ON CONSTRAINT chk_watch_pool_repair_queue_seq ON stock.watch_pool_repair_queue IS
    '快照序号非负约束。';
COMMENT ON CONSTRAINT chk_watch_pool_repair_queue_resolved_consistent ON stock.watch_pool_repair_queue IS
    '待纠错状态与完成时间戳及审计原因一致性约束。';
