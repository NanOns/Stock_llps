-- 前向迁移 0110：一次性补齐下游派生表在失效、重算与清理链路中被删除父表引用的全部缺失外键 B-tree 索引，
-- 彻底消除 PG 外键级联检查触发的逐行全表顺序扫描与语句超时。

CREATE INDEX IF NOT EXISTS source_t0_early_d0_fact_id_idx
    ON stock.source_t0_early_observation_facts (d0_fact_id)
    WHERE d0_fact_id IS NOT NULL;

COMMENT ON INDEX stock.source_t0_early_d0_fact_id_idx IS
    'T0早期观察表指向stock.source_d0_launch_day_facts(id)的外键部分索引，避免清理D0启动事实时全表扫描导致超时。';

CREATE INDEX IF NOT EXISTS source_t0_early_seed_fact_id_idx
    ON stock.source_t0_early_observation_facts (seed_fact_id)
    WHERE seed_fact_id IS NOT NULL;

COMMENT ON INDEX stock.source_t0_early_seed_fact_id_idx IS
    'T0早期观察表指向stock.source_pool_seed_day_facts(id)的外键部分索引，避免清理Seed事实时全表扫描导致超时。';

CREATE INDEX IF NOT EXISTS source_t0_early_pulse_fact_id_idx
    ON stock.source_t0_early_observation_facts (pulse_fact_id)
    WHERE pulse_fact_id IS NOT NULL;

COMMENT ON INDEX stock.source_t0_early_pulse_fact_id_idx IS
    'T0早期观察表指向stock.source_sector_cross_period_pulse_facts(id)的外键部分索引，避免清理板块脉冲事实时全表扫描。';

CREATE INDEX IF NOT EXISTS source_t0_early_pulse_transition_id_idx
    ON stock.source_t0_early_observation_facts (pulse_transition_id)
    WHERE pulse_transition_id IS NOT NULL;

COMMENT ON INDEX stock.source_t0_early_pulse_transition_id_idx IS
    'T0早期观察表指向stock.source_sector_pulse_adjacent_transitions(id)的外键部分索引，避免清理板块脉冲跃迁事实时全表扫描。';

CREATE INDEX IF NOT EXISTS source_symbol_price_profiles_source_raw_id_idx
    ON stock.source_symbol_price_profiles (source_raw_id);

COMMENT ON INDEX stock.source_symbol_price_profiles_source_raw_id_idx IS
    '证券价格画像表指向stock.source_raw_daily(id)的外键索引，避免清理日线原始事实时全表扫描。';

CREATE INDEX IF NOT EXISTS source_market_breadth_symbols_breadth_day_id_idx
    ON stock.source_market_breadth_symbols (breadth_day_id);

COMMENT ON INDEX stock.source_market_breadth_symbols_breadth_day_id_idx IS
    '市场宽度成员表指向stock.source_market_breadth_days(id)的外键索引，避免清理宽度日事实时全表扫描。';

CREATE INDEX IF NOT EXISTS source_research_obs_seg_linked_enrollment_id_idx
    ON stock.source_research_observation_segment_days (linked_enrollment_id)
    WHERE linked_enrollment_id IS NOT NULL;

COMMENT ON INDEX stock.source_research_obs_seg_linked_enrollment_id_idx IS
    '观察持续分段表linked_enrollment_id指向stock.source_research_enrollments(id)的外键部分索引，避免清理登记事实时全表扫描。';

CREATE INDEX IF NOT EXISTS source_research_obs_seg_parent_enrollment_id_idx
    ON stock.source_research_observation_segment_days (parent_enrollment_id)
    WHERE parent_enrollment_id IS NOT NULL;

COMMENT ON INDEX stock.source_research_obs_seg_parent_enrollment_id_idx IS
    '观察持续分段表parent_enrollment_id指向stock.source_research_enrollments(id)的外键部分索引，避免清理登记事实时全表扫描。';

CREATE INDEX IF NOT EXISTS source_research_enrollments_adjacent_d0_fact_id_idx
    ON stock.source_research_enrollments (adjacent_d0_fact_id)
    WHERE adjacent_d0_fact_id IS NOT NULL;

COMMENT ON INDEX stock.source_research_enrollments_adjacent_d0_fact_id_idx IS
    '研究登记表adjacent_d0_fact_id指向stock.source_d0_launch_day_facts(id)的外键部分索引，避免清理D0启动事实时全表扫描。';

CREATE INDEX IF NOT EXISTS r03_sector_rotation_board_day_facts_episode_id_idx
    ON stock.r03_sector_rotation_board_day_facts (episode_id)
    WHERE episode_id IS NOT NULL;

COMMENT ON INDEX stock.r03_sector_rotation_board_day_facts_episode_id_idx IS
    'R03板块轮动日事实表指向stock.r03_sector_rotation_episodes(id)的外键部分索引，避免清理轮动片段时全表扫描。';

CREATE INDEX IF NOT EXISTS d2_episode_day_states_episode_id_idx
    ON stock.d2_episode_day_states (episode_id);

COMMENT ON INDEX stock.d2_episode_day_states_episode_id_idx IS
    'D2片段日状态表指向stock.d2_episodes(episode_id)的外键索引，避免清理D2片段时全表扫描。';

CREATE INDEX IF NOT EXISTS d2_primary_episode_day_facts_primary_episode_id_idx
    ON stock.d2_primary_episode_day_facts (primary_episode_id)
    WHERE primary_episode_id IS NOT NULL;

COMMENT ON INDEX stock.d2_primary_episode_day_facts_primary_episode_id_idx IS
    'D2主片段日事实表指向stock.d2_episodes(episode_id)的外键部分索引，避免清理D2片段时全表扫描。';

CREATE INDEX IF NOT EXISTS formal_cohort_event_subrows_evaluation_id_idx
    ON stock.formal_cohort_event_subrows (evaluation_id);

COMMENT ON INDEX stock.formal_cohort_event_subrows_evaluation_id_idx IS
    'R05正式Cohort事件子行表指向stock.formal_cohort_evaluations(id)的外键索引，避免清理正式评估时全表扫描。';

CREATE INDEX IF NOT EXISTS formal_research_observations_parent_obs_id_idx
    ON stock.formal_research_observations (parent_observation_id)
    WHERE parent_observation_id IS NOT NULL;

COMMENT ON INDEX stock.formal_research_observations_parent_obs_id_idx IS
    'R05正式研究观察表自引用parent_observation_id外键部分索引，避免清理观察事实时全表扫描。';
