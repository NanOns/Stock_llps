-- 前向迁移 0113：为 stock.source_raw_daily 增加覆盖率与模块完成水位查询专用瘦覆盖索引（INCLUDE），
-- 使 read_raw_coverage 与 read_module_completion_watermarks 能够走 Index Only Scan，
-- 避免初始化预览与局部重算预览对宽堆表（100+列）执行全表顺序扫描导致 90 秒语句超时；
-- 本迁移仅新增只读索引，不改动任何表结构、约束或业务数据。

CREATE INDEX IF NOT EXISTS source_raw_daily_coverage_cover_idx
    ON stock.source_raw_daily (session_date)
    INCLUDE (
        source_capture_id,
        raw_source_capture_id,
        qfq_source_capture_id,
        source_code,
        price_quality,
        qfq_price_quality
    );

COMMENT ON INDEX stock.source_raw_daily_coverage_cover_idx IS
    '日线原始行情表覆盖率与完成水位查询专用瘦覆盖索引（仅含交易日、捕获ID、来源代码与价格质量），避免全表扫描宽堆表导致初始化与局部重算预览超时。';
