-- Stock A x Tushare Pro V2 独立新库 (stock_a_v2) 前向迁移 0003
-- 内容：补齐 watch_pool 退出状态反向一致性约束与 episode_id 非空串校验（防 COALESCE 撞键）。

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
        )
    );

COMMENT ON CONSTRAINT chk_watch_pool_exit_consistent ON stock.watch_pool IS
    '观察池状态与退出字段双向一致性约束：EXITED 必含退出日期与非空退出理由，ACTIVE/UNDONE 禁带退出日期与退出理由。';

ALTER TABLE stock.watch_pool
    DROP CONSTRAINT IF EXISTS chk_watch_pool_episode_id_not_blank;

ALTER TABLE stock.watch_pool
    ADD CONSTRAINT chk_watch_pool_episode_id_not_blank
    CHECK (episode_id IS NULL OR BTRIM(episode_id) <> '');

COMMENT ON CONSTRAINT chk_watch_pool_episode_id_not_blank ON stock.watch_pool IS
    '观察池关联 Episode ID 禁为空白字符串，避免在 uq_watch_pool_biz 的 COALESCE(episode_id, '''') 表达式下与 NULL 撞键。';
