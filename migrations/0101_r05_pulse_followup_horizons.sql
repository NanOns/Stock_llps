-- R05 第二轮定点前向迁移：板块PULSE后继及分组接受全部五个正式期限。

ALTER TABLE stock.source_sector_pulse_followup_facts
    ADD CONSTRAINT source_sector_pulse_followup_horizon_scope_ck
        CHECK (horizon_sessions IN (1, 3, 5, 10, 20));
COMMENT ON CONSTRAINT source_sector_pulse_followup_horizon_scope_ck
    ON stock.source_sector_pulse_followup_facts IS
    '板块PULSE固定后继期限为T+1/3/5/10/20官方交易会话；按真实已到期端点生产。';

ALTER TABLE stock.source_sector_pulse_cohort_group_facts
    ADD CONSTRAINT source_sector_pulse_cohort_group_horizon_scope_ck
        CHECK (horizon_sessions IN (1, 3, 5, 10, 20));
COMMENT ON CONSTRAINT source_sector_pulse_cohort_group_horizon_scope_ck
    ON stock.source_sector_pulse_cohort_group_facts IS
    '板块PULSE分组覆盖T+1/3/5/10/20官方交易会话；未到期期限按NOT_DUE保留。';
