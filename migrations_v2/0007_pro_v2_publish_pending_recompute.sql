-- =============================================================================
-- Stock A × Tushare Pro V2 独立新库前向迁移 0007（P0-01 逐源待发布持久化与核销）
-- 变更范围：
--   1. stock.wave_source_status 新增 published_snapshot_seq 与 pending_publish 列，
--      持久化「原始层已落地（READY/LEGALLY_EMPTY）但派生快照尚未原子切换」的受影响范围；
--   2. 存量已 READY / LEGALLY_EMPTY 行按当前 active_snapshot 证据分流回填：
--      仅当存在有效活跃快照且 trade_date <= latest_trade_date、observed_at/updated_at <= published_at
--      可证已进入当前快照时，才绑定 published_snapshot_seq 并置 pending_publish = FALSE；
--      其余无法证明已进入当前快照的原层已落地记录一律置 pending_publish = TRUE、published_snapshot_seq = NULL，
--      保证升级后首次日更可准确恢复重算与发布；
--   3. 新增 CHECK 约束保证仅 READY / LEGALLY_EMPTY 允许置 pending_publish = TRUE，
--      以及部分索引加速日更重启恢复与只读计划预览扫描。
-- =============================================================================

ALTER TABLE stock.wave_source_status
    ADD COLUMN IF NOT EXISTS published_snapshot_seq BIGINT,
    ADD COLUMN IF NOT EXISTS pending_publish BOOLEAN NOT NULL DEFAULT FALSE;

UPDATE stock.wave_source_status AS wss
SET
    published_snapshot_seq = CASE
        WHEN a.snapshot_seq IS NOT NULL
         AND a.latest_trade_date IS NOT NULL
         AND a.published_at IS NOT NULL
         AND wss.trade_date <= a.latest_trade_date
         AND wss.observed_at IS NOT NULL
         AND wss.observed_at <= a.published_at
         AND wss.updated_at <= a.published_at
        THEN a.snapshot_seq
        ELSE NULL
    END,
    pending_publish = CASE
        WHEN a.snapshot_seq IS NOT NULL
         AND a.latest_trade_date IS NOT NULL
         AND a.published_at IS NOT NULL
         AND wss.trade_date <= a.latest_trade_date
         AND wss.observed_at IS NOT NULL
         AND wss.observed_at <= a.published_at
         AND wss.updated_at <= a.published_at
        THEN FALSE
        ELSE TRUE
    END
FROM (
    SELECT snapshot_seq, latest_trade_date, published_at
    FROM stock.active_snapshot
    WHERE singleton_id = 1
    UNION ALL
    SELECT NULL::BIGINT, NULL::DATE, NULL::TIMESTAMPTZ
    WHERE NOT EXISTS (
        SELECT 1 FROM stock.active_snapshot WHERE singleton_id = 1
    )
) AS a
WHERE wss.published_snapshot_seq IS NULL
  AND wss.pending_publish = FALSE
  AND wss.status IN ('READY', 'LEGALLY_EMPTY');

ALTER TABLE stock.wave_source_status
    DROP CONSTRAINT IF EXISTS chk_wave_source_status_pub_seq;

ALTER TABLE stock.wave_source_status
    ADD CONSTRAINT chk_wave_source_status_pub_seq
    CHECK (published_snapshot_seq IS NULL OR published_snapshot_seq >= 0);

ALTER TABLE stock.wave_source_status
    DROP CONSTRAINT IF EXISTS chk_wave_source_status_pending_pub;

ALTER TABLE stock.wave_source_status
    ADD CONSTRAINT chk_wave_source_status_pending_pub
    CHECK (
        pending_publish = FALSE
        OR status IN ('READY', 'LEGALLY_EMPTY')
    );

CREATE INDEX IF NOT EXISTS idx_wave_source_status_pending_pub
    ON stock.wave_source_status (trade_date ASC, wave_code ASC, source_name ASC)
    WHERE pending_publish = TRUE;

COMMENT ON COLUMN stock.wave_source_status.published_snapshot_seq IS
    '该逐源采集结果最近一次随派生快照原子发布生效时绑定的活跃快照序号（非负整数；原层刚落地尚未切换快照或未就绪时可为 NULL）。';
COMMENT ON COLUMN stock.wave_source_status.pending_publish IS
    '原始层已就绪或已合法空集撤回（READY/LEGALLY_EMPTY）但对应派生结果尚未随活跃快照原子发布核销的持久化标记（默认 FALSE）。';
COMMENT ON CONSTRAINT chk_wave_source_status_pub_seq ON stock.wave_source_status IS
    '逐源状态已发布快照序号非负约束。';
COMMENT ON CONSTRAINT chk_wave_source_status_pending_pub ON stock.wave_source_status IS
    '待发布标记一致性约束：仅原层已就绪（READY）或合法空集撤回（LEGALLY_EMPTY）记录允许置 pending_publish=TRUE。';
COMMENT ON INDEX stock.idx_wave_source_status_pending_pub IS
    '待发布逐源范围部分索引，用于日更崩溃重启恢复与只读计划预览秒级检索未核销受影响范围。';
