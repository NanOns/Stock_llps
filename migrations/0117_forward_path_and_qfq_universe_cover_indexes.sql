-- 前向迁移 0117：修复前复权研究总体与 Forward Path 到期核验覆盖索引命中问题。
-- 1. 0115 迁移中的部分索引谓词含 board IN (...)（PG 解析为 board = ANY(ARRAY[...])），
--    与查询端 board = ANY('{...}'::text[]) 无法完成部分索引谓词推导，导致 idx_scan=0；
--    本迁移改为纯单列 IS NOT NULL 谓词并 INCLUDE (board, qfq_source_capture_id, source_code)，
--    使 qfq_universe 直接命中 Index Only Scan，零回表。
-- 2. 为 stock.source_forward_path_facts 新增 (target_session, source_symbol, horizon) 瘦部分索引
--    （纯等值谓词 price_coordinate='FORWARD_ADJUSTED' AND scope='NON_PIT_EXPLORATORY'），
--    使 read_forward_path_due_complete_batch 零回表且按 (target_session, source_symbol) 无排序 Merge Join。
-- 本迁移仅新增只读索引，不改动任何表结构、约束或业务数据。

CREATE INDEX IF NOT EXISTS source_raw_daily_qfq_session_symbol_cover_idx
    ON stock.source_raw_daily (session_date, source_symbol)
    INCLUDE (board, qfq_source_capture_id, source_code)
    WHERE qfq_source_capture_id IS NOT NULL;

COMMENT ON INDEX stock.source_raw_daily_qfq_session_symbol_cover_idx IS
    '日线原始行情表前复权交易日覆盖索引（仅过滤 qfq_source_capture_id IS NOT NULL 并附带板别、捕获ID与来源代码），消除部分索引 board=ANY 谓词无法推导导致的宽堆表扫描。';

CREATE INDEX IF NOT EXISTS source_forward_qfq_exploratory_cover_idx
    ON stock.source_forward_path_facts (target_session, source_symbol, horizon)
    WHERE price_coordinate = 'FORWARD_ADJUSTED'
      AND scope = 'NON_PIT_EXPLORATORY';

COMMENT ON INDEX stock.source_forward_qfq_exploratory_cover_idx IS
    '前瞻收益路径表前复权探索口径专用覆盖索引（按目标交易日、证券代码、期限有序），使日更计划与任务核验批量检查直接走 Index Only Scan 零回表。';
