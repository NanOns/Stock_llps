-- 前向迁移 0116：为市场总览个股列表（D2新出生个股）与日更检查大表水位计数补充专用窄索引，
-- 解决 /api/product/research-day?changes_only=1 中 d2_primary_episode_day_facts JOIN d2_episodes
-- 缺乏按日期查询索引导致全表/全索引回表耗时 >14s 的瓶颈，以及日更计划水位统计扫描宽索引回表耗时过高的问题；
-- 本迁移仅新增只读索引，不改动任何表结构、约束或业务数据。

CREATE INDEX IF NOT EXISTS d2_primary_episode_day_facts_entity_session_ep_idx
    ON stock.d2_primary_episode_day_facts (entity_type, session_date, primary_episode_id)
    INCLUDE (primary_status);

COMMENT ON INDEX stock.d2_primary_episode_day_facts_entity_session_ep_idx IS
    'D2主Episode日事实表按实体类型与交易日查询专用覆盖索引（附带主EpisodeID与主状态），加速市场总览当日变化个股列表查询。';

CREATE INDEX IF NOT EXISTS d2_episodes_birth_session_ep_idx
    ON stock.d2_episodes (birth_session, episode_id)
    INCLUDE (entity_id);

COMMENT ON INDEX stock.d2_episodes_birth_session_ep_idx IS
    'D2 Episode表按出生交易日查询专用覆盖索引（附带EpisodeID与实体代码），消除市场总览当日新出生个股查询对d2_episodes的全表扫描。';

CREATE INDEX IF NOT EXISTS source_t0_early_target_session_idx
    ON stock.source_t0_early_observation_facts (target_session);

COMMENT ON INDEX stock.source_t0_early_target_session_idx IS
    'T0早期观察事实表按目标交易日单列窄索引，加速日更计划检查按交易日聚合统计完成水位。';

CREATE INDEX IF NOT EXISTS source_rps_pulse_t0_target_session_idx
    ON stock.source_rps_pulse_t0_change_facts (target_session);

COMMENT ON INDEX stock.source_rps_pulse_t0_target_session_idx IS
    'RPS脉冲T0变化事实表按目标交易日单列窄索引，加速日更计划检查按交易日聚合统计完成水位。';
