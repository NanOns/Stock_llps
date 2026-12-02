-- 前向迁移 0106：为 stock.source_d0_formal_admission_day_facts 的外键列 raw_fact_id 与 seed_fact_id
-- 补充 B-tree 索引，消除重算/清理 stock.source_d0_scenario_day_facts 或 stock.source_pool_seed_day_facts
-- 时 PG 外键检查触发的全表顺序扫描与 30 秒语句超时。

CREATE INDEX IF NOT EXISTS source_d0_formal_admission_raw_fact_id_idx
    ON stock.source_d0_formal_admission_day_facts (raw_fact_id);

COMMENT ON INDEX stock.source_d0_formal_admission_raw_fact_id_idx IS
    '正式D0准入表指向stock.source_d0_scenario_day_facts(id)的外键索引，避免按日重算或清理D0场景事实时全表扫描导致超时。';

CREATE INDEX IF NOT EXISTS source_d0_formal_admission_seed_fact_id_idx
    ON stock.source_d0_formal_admission_day_facts (seed_fact_id);

COMMENT ON INDEX stock.source_d0_formal_admission_seed_fact_id_idx IS
    '正式D0准入表指向stock.source_pool_seed_day_facts(id)的外键索引，避免按日重算或清理Seed事实时全表扫描。';
