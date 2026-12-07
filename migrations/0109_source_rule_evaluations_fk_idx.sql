-- 前向迁移 0109：为引用 stock.source_rule_evaluations(id) 的 3 张下游子表外键列补充 B-tree 索引，
-- 彻底消除重算或失效清理 stock.source_rule_evaluations 时 PG 外键检查触发的逐行全表扫描与语句超时。

CREATE INDEX IF NOT EXISTS source_t0_early_rule_fact_id_idx
    ON stock.source_t0_early_observation_facts (rule_fact_id);

COMMENT ON INDEX stock.source_t0_early_rule_fact_id_idx IS
    'T0早期观察事实表指向stock.source_rule_evaluations(id)的外键索引，避免失效或清理规则评估事实时全表扫描导致超时。';

CREATE INDEX IF NOT EXISTS source_research_obs_seg_anchor_rule_fact_id_idx
    ON stock.source_research_observation_segment_days (anchor_rule_fact_id);

COMMENT ON INDEX stock.source_research_obs_seg_anchor_rule_fact_id_idx IS
    '观察持续分段表anchor_rule_fact_id指向stock.source_rule_evaluations(id)的外键索引，避免清理规则评估事实时全表扫描。';

CREATE INDEX IF NOT EXISTS source_research_obs_seg_evidence_rule_fact_id_idx
    ON stock.source_research_observation_segment_days (evidence_rule_fact_id)
    WHERE evidence_rule_fact_id IS NOT NULL;

COMMENT ON INDEX stock.source_research_obs_seg_evidence_rule_fact_id_idx IS
    '观察持续分段表evidence_rule_fact_id指向stock.source_rule_evaluations(id)的外键部分索引，避免清理规则评估事实时全表扫描。';

CREATE INDEX IF NOT EXISTS source_research_enrollments_prev_rule_fact_id_idx
    ON stock.source_research_enrollments (previous_rule_fact_id)
    WHERE previous_rule_fact_id IS NOT NULL;

COMMENT ON INDEX stock.source_research_enrollments_prev_rule_fact_id_idx IS
    '研究登记表previous_rule_fact_id指向stock.source_rule_evaluations(id)的外键部分索引，避免清理规则评估事实时全表扫描。';
