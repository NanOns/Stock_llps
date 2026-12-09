-- 前向迁移 0115：为 stock.source_raw_daily 增加前复权正式研究总体查询专用瘦覆盖索引（部分覆盖索引），
-- 使 read_forward_path_due_complete_batch 与 inspect_fep_baseline_scope_completeness 的 QFQ 总体查询
-- 能够直接走 Index Only Scan，避免对宽堆表（100+列）执行大量随机回表扫描导致日更计划检查超时；
-- 本迁移仅新增只读索引，不改动任何表结构、约束或业务数据。

CREATE INDEX IF NOT EXISTS source_raw_daily_qfq_universe_cover_idx
    ON stock.source_raw_daily (session_date, source_symbol)
    INCLUDE (qfq_source_capture_id, source_code)
    WHERE qfq_source_capture_id IS NOT NULL
      AND board IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD');

COMMENT ON INDEX stock.source_raw_daily_qfq_universe_cover_idx IS
    '日线原始行情表前复权正式研究总体查询专用瘦覆盖索引（按交易日与证券代码有序，仅覆盖主/创/科有效前复权行并附带捕获ID与来源代码），消除日更计划Forward与FEP到期检查对宽堆表的随机回表瓶颈。';
