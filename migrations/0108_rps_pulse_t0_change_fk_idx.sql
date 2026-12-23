-- 前向迁移 0108：为 stock.source_rps_pulse_t0_change_facts 与 stock.source_t0_early_observation_facts
-- 的外键列 previous_seed_fact_id、rule_fact_id、enrollment_id 补充 B-tree 索引，
-- 消除重算/清理 stock.source_pool_seed_day_facts、stock.source_rule_evaluations 或
-- stock.source_research_enrollments 时 PG 外键检查触发的全表顺序扫描与语句超时。

CREATE INDEX IF NOT EXISTS source_rps_pulse_t0_change_prev_seed_fact_id_idx
    ON stock.source_rps_pulse_t0_change_facts (previous_seed_fact_id);

COMMENT ON INDEX stock.source_rps_pulse_t0_change_prev_seed_fact_id_idx IS
    'RPS脉冲T0变化表指向stock.source_pool_seed_day_facts(id)的外键索引，避免按日重算或清理Seed事实时全表扫描导致超时。';

CREATE INDEX IF NOT EXISTS source_rps_pulse_t0_change_rule_fact_id_idx
    ON stock.source_rps_pulse_t0_change_facts (rule_fact_id);

COMMENT ON INDEX stock.source_rps_pulse_t0_change_rule_fact_id_idx IS
    'RPS脉冲T0变化表指向stock.source_rule_evaluations(id)的外键索引，避免按日重算或清理规则评估事实时全表扫描。';

CREATE INDEX IF NOT EXISTS source_rps_pulse_t0_change_enrollment_id_idx
    ON stock.source_rps_pulse_t0_change_facts (enrollment_id);

COMMENT ON INDEX stock.source_rps_pulse_t0_change_enrollment_id_idx IS
    'RPS脉冲T0变化表指向stock.source_research_enrollments(id)的外键索引，避免按日清理登记事实时全表扫描。';
