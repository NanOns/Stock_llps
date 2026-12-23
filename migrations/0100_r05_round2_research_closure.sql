-- R05第二轮前向结构修复：稳定T0输入质量、篮子成员、目标估值结果与真实空成员语义。

-- 1. Focus保留观察到的降级及未知暂停，不把非WARM/CONFIRMED自动当成退出。
ALTER TABLE stock.formal_focus_episode_day_facts
    DROP CONSTRAINT formal_focus_episode_day_facts_display_maturity_check,
    DROP CONSTRAINT formal_focus_episode_day_facts_tracking_status_check;
ALTER TABLE stock.formal_focus_episode_day_facts
    ADD CONSTRAINT formal_focus_episode_day_facts_display_maturity_check
        CHECK (display_maturity IN ('SEED','PREWATCH','WARM','CONFIRMED','NONE','UNKNOWN','EXITED','INVALIDATED','EXPIRED')),
    ADD CONSTRAINT formal_focus_episode_day_facts_tracking_status_check
        CHECK (tracking_status IN ('ACTIVE','PAUSED_UNKNOWN','PAUSED_NOT_QUALIFIED','EXITED','INVALIDATED','EXPIRED'));
ALTER TABLE stock.formal_focus_episode_day_facts
    ADD COLUMN identity_quality text NOT NULL DEFAULT 'UNKNOWN'
        CHECK (identity_quality IN ('OBSERVED','UNKNOWN'));
COMMENT ON COLUMN stock.formal_focus_episode_day_facts.display_maturity IS '当日有效成熟度（SEED/PREWATCH/WARM/CONFIRMED/NONE/UNKNOWN或已证终态）；不以成熟度下降推断退出。';
COMMENT ON COLUMN stock.formal_focus_episode_day_facts.tracking_status IS '跟踪状态：ACTIVE/PAUSED_UNKNOWN/PAUSED_NOT_QUALIFIED/EXITED/INVALIDATED/EXPIRED；终态只来自真实D2退出证据。';
COMMENT ON COLUMN stock.formal_focus_episode_day_facts.identity_quality IS '来源代码到官方稳定security_id的身份质量；无唯一有效映射时使用隔离槽位并标UNKNOWN。';

-- 2. T0逐字段质量与D2冻结失效线，缺失值不伪装为可评价输入。
ALTER TABLE stock.formal_research_observations
    ADD COLUMN t0_p0_quality text NOT NULL DEFAULT 'UNKNOWN'
        CHECK (t0_p0_quality IN ('OBSERVED','UNKNOWN','NOT_APPLICABLE')),
    ADD COLUMN t0_qfq_coordinate_quality text NOT NULL DEFAULT 'UNKNOWN'
        CHECK (t0_qfq_coordinate_quality IN ('OBSERVED','UNKNOWN','NOT_APPLICABLE')),
    ADD COLUMN t0_rps20_quality text NOT NULL DEFAULT 'UNKNOWN'
        CHECK (t0_rps20_quality IN ('OBSERVED','UNKNOWN','NOT_APPLICABLE')),
    ADD COLUMN t0_pos60_quality text NOT NULL DEFAULT 'UNKNOWN'
        CHECK (t0_pos60_quality IN ('OBSERVED','UNKNOWN','NOT_APPLICABLE')),
    ADD COLUMN t0_amt20_quality text NOT NULL DEFAULT 'UNKNOWN'
        CHECK (t0_amt20_quality IN ('OBSERVED','UNKNOWN','NOT_APPLICABLE')),
    ADD COLUMN t0_industry_quality text NOT NULL DEFAULT 'UNKNOWN'
        CHECK (t0_industry_quality IN ('OBSERVED','NON_PIT','UNKNOWN','NOT_APPLICABLE')),
    ADD COLUMN t0_safety_gate_quality text NOT NULL DEFAULT 'UNKNOWN'
        CHECK (t0_safety_gate_quality IN ('OBSERVED','UNKNOWN','NOT_APPLICABLE')),
    ADD COLUMN t0_identity_quality text NOT NULL DEFAULT 'UNKNOWN'
        CHECK (t0_identity_quality IN ('OBSERVED','UNKNOWN','NOT_APPLICABLE')),
    ADD COLUMN t0_board_quality text NOT NULL DEFAULT 'UNKNOWN'
        CHECK (t0_board_quality IN ('OBSERVED','UNKNOWN','NOT_APPLICABLE')),
    ADD COLUMN t0_is_st_quality text NOT NULL DEFAULT 'UNKNOWN'
        CHECK (t0_is_st_quality IN ('OBSERVED','UNKNOWN','NOT_APPLICABLE')),
    ADD COLUMN t0_failure_level_numerator numeric,
    ADD COLUMN t0_failure_level_denominator numeric,
    ADD COLUMN t0_failure_level_coordinate text,
    ADD COLUMN t0_failure_level_quality text NOT NULL DEFAULT 'UNKNOWN'
        CHECK (t0_failure_level_quality IN ('OBSERVED','UNKNOWN','NOT_APPLICABLE')),
    ADD CONSTRAINT formal_research_observations_t0_price_pair_ck
        CHECK ((t0_p0_numerator IS NULL) = (t0_p0_denominator IS NULL)
               AND (t0_p0_denominator IS NULL OR t0_p0_denominator > 0)
               AND (t0_p0_quality <> 'OBSERVED' OR (t0_p0_numerator IS NOT NULL AND t0_p0_denominator IS NOT NULL))),
    ADD CONSTRAINT formal_research_observations_t0_coordinate_quality_ck
        CHECK ((t0_qfq_coordinate_quality='OBSERVED' AND t0_qfq_coordinate_id IS NOT NULL)
               OR (t0_qfq_coordinate_quality<>'OBSERVED' AND t0_qfq_coordinate_id IS NULL)),
    ADD CONSTRAINT formal_research_observations_t0_failure_pair_ck
        CHECK ((t0_failure_level_numerator IS NULL) = (t0_failure_level_denominator IS NULL)
               AND (t0_failure_level_denominator IS NULL OR t0_failure_level_denominator > 0)
               AND ((t0_failure_level_quality='OBSERVED'
                     AND t0_failure_level_numerator IS NOT NULL
                     AND t0_failure_level_denominator IS NOT NULL
                     AND t0_failure_level_coordinate IS NOT NULL)
                    OR (t0_failure_level_quality<>'OBSERVED'
                        AND t0_failure_level_numerator IS NULL
                        AND t0_failure_level_denominator IS NULL
                        AND t0_failure_level_coordinate IS NULL)));
COMMENT ON COLUMN stock.formal_research_observations.t0_p0_quality IS 'T0前复权收盘价数值质量：OBSERVED/UNKNOWN/NOT_APPLICABLE；OBSERVED须有正分母数值。';
COMMENT ON COLUMN stock.formal_research_observations.t0_qfq_coordinate_quality IS 'T0前复权经济坐标质量；捕获编号仅溯源，不构成坐标证明。';
COMMENT ON COLUMN stock.formal_research_observations.t0_rps20_quality IS 'T0 RPS20分项质量；UNKNOWN时不得将空值解释为零。';
COMMENT ON COLUMN stock.formal_research_observations.t0_pos60_quality IS 'T0 pos60分项质量；UNKNOWN时不得将空值解释为零。';
COMMENT ON COLUMN stock.formal_research_observations.t0_amt20_quality IS 'T0前20会话平均成交额分项质量（金额单位CNY）；UNKNOWN时不得将空值解释为零。';
COMMENT ON COLUMN stock.formal_research_observations.t0_industry_quality IS 'T0官方主行业质量：OBSERVED/NON_PIT/UNKNOWN/NOT_APPLICABLE；多义或无证据不得任意选择。';
COMMENT ON COLUMN stock.formal_research_observations.t0_safety_gate_quality IS 'T0普通安全门质量；UNKNOWN不等于未通过或通过。';
COMMENT ON COLUMN stock.formal_research_observations.t0_identity_quality IS '来源代码到官方稳定security_id的身份质量；无正式稳定映射事实时为UNKNOWN。';
COMMENT ON COLUMN stock.formal_research_observations.t0_board_quality IS 'T0板别质量；来源目录缺失时UNKNOWN，不能从证券代码前缀猜测。';
COMMENT ON COLUMN stock.formal_research_observations.t0_is_st_quality IS 'T0 ST标记质量；只有同日来源字段明确观察时才为OBSERVED。';
COMMENT ON COLUMN stock.formal_research_observations.t0_failure_level_numerator IS '原T0事件冻结失效线精确分子。';
COMMENT ON COLUMN stock.formal_research_observations.t0_failure_level_denominator IS '原T0事件冻结失效线精确正分母。';
COMMENT ON COLUMN stock.formal_research_observations.t0_failure_level_coordinate IS '原T0事件冻结失效线价格坐标（RAW_UNADJUSTED/FORWARD_ADJUSTED）。';
COMMENT ON COLUMN stock.formal_research_observations.t0_failure_level_quality IS '原T0冻结失效线质量；无Episode/无适用失效线时为NOT_APPLICABLE。';

-- 3. 固定篮子成员与权重是独立T0事实；市场篮子可由同一T0的多条观察共享。
CREATE TABLE stock.formal_forward_benchmark_members (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    t0_session date NOT NULL,
    benchmark_kind text NOT NULL CHECK (benchmark_kind IN ('MARKET','PRIMARY_INDUSTRY','SUPPORT_CONCEPT','SELF_BASKET')),
    benchmark_ref_id text NOT NULL,
    member_entity_id text NOT NULL,
    source_symbol text NOT NULL,
    t0_p0_numerator numeric,
    t0_p0_denominator numeric,
    t0_p0_quality text NOT NULL CHECK (t0_p0_quality IN ('OBSERVED','UNKNOWN')),
    coordinate_id text,
    coordinate_quality text NOT NULL CHECK (coordinate_quality IN ('OBSERVED','UNKNOWN')),
    price_source_capture_id bigint REFERENCES stock.source_captures(capture_id) ON DELETE RESTRICT,
    weight_numerator numeric NOT NULL CHECK (weight_numerator > 0),
    weight_denominator numeric NOT NULL CHECK (weight_denominator > 0),
    reason_codes text[] NOT NULL DEFAULT ARRAY[]::text[],
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT formal_forward_benchmark_members_uq UNIQUE
        (t0_session,benchmark_kind,benchmark_ref_id,member_entity_id),
    CONSTRAINT formal_forward_benchmark_members_price_ck CHECK (
        ((t0_p0_quality='OBSERVED' AND t0_p0_numerator IS NOT NULL
          AND t0_p0_denominator IS NOT NULL AND t0_p0_denominator>0)
         OR (t0_p0_quality='UNKNOWN' AND t0_p0_numerator IS NULL
             AND t0_p0_denominator IS NULL))
        AND ((coordinate_quality='OBSERVED' AND coordinate_id IS NOT NULL)
             OR (coordinate_quality='UNKNOWN' AND coordinate_id IS NULL))
    )
);
COMMENT ON TABLE stock.formal_forward_benchmark_members IS 'Forward固定T0基准篮子成员事实：冻结实体、P0、经济坐标质量及原始权重；市场篮子按T0共享。';
COMMENT ON COLUMN stock.formal_forward_benchmark_members.id IS '自增代理主键。';
COMMENT ON COLUMN stock.formal_forward_benchmark_members.t0_session IS '固定基准T0官方交易会话。';
COMMENT ON COLUMN stock.formal_forward_benchmark_members.benchmark_kind IS '基准种类：MARKET/PRIMARY_INDUSTRY/SUPPORT_CONCEPT/SELF_BASKET。';
COMMENT ON COLUMN stock.formal_forward_benchmark_members.benchmark_ref_id IS 'T0冻结基准对象ID；MARKET使用固定常量MARKET_UNIVERSE。';
COMMENT ON COLUMN stock.formal_forward_benchmark_members.member_entity_id IS '篮子成员稳定security_id；未知身份不得用来源代码伪造实体。';
COMMENT ON COLUMN stock.formal_forward_benchmark_members.source_symbol IS '篮子成员来源代码，保留身份溯源。';
COMMENT ON COLUMN stock.formal_forward_benchmark_members.t0_p0_numerator IS '成员T0前复权收盘价分子；数值单位为BaoStock QFQ价格。';
COMMENT ON COLUMN stock.formal_forward_benchmark_members.t0_p0_denominator IS '成员T0前复权收盘价正分母。';
COMMENT ON COLUMN stock.formal_forward_benchmark_members.t0_p0_quality IS '成员T0 P0质量：OBSERVED/UNKNOWN。';
COMMENT ON COLUMN stock.formal_forward_benchmark_members.coordinate_id IS 'T0 QFQ经济坐标证明标识；不得由capture ID大小或paired ID生成。';
COMMENT ON COLUMN stock.formal_forward_benchmark_members.coordinate_quality IS 'T0 QFQ经济坐标质量：有独立可验证证明时OBSERVED，否则UNKNOWN。';
COMMENT ON COLUMN stock.formal_forward_benchmark_members.price_source_capture_id IS 'T0价格捕获溯源ID；不参与业务唯一键或经济坐标相等判断。';
COMMENT ON COLUMN stock.formal_forward_benchmark_members.weight_numerator IS 'T0冻结原权重精确分子。';
COMMENT ON COLUMN stock.formal_forward_benchmark_members.weight_denominator IS 'T0冻结原权重正分母；终点缺值不得删成员后重权。';
COMMENT ON COLUMN stock.formal_forward_benchmark_members.reason_codes IS '成员P0、身份或经济坐标质量原因码。';
COMMENT ON COLUMN stock.formal_forward_benchmark_members.created_at IS 'T0成员事实首次写入时间。';
COMMENT ON COLUMN stock.formal_forward_benchmark_members.updated_at IS '该T0成员合法定向纠错后的写入时间。';

ALTER TABLE stock.formal_forward_benchmarks
    ADD COLUMN estimated_member_count integer NOT NULL DEFAULT 0
        CHECK (estimated_member_count>=0),
    ADD COLUMN max_quote_age_sessions smallint
        CHECK (max_quote_age_sessions IS NULL OR max_quote_age_sessions BETWEEN 0 AND 20);
COMMENT ON COLUMN stock.formal_forward_benchmarks.estimated_member_count IS '固定T0篮子中经合法停牌估值的成员数；估值不进入严格OHLC路径。';
COMMENT ON COLUMN stock.formal_forward_benchmarks.max_quote_age_sessions IS '篮子成员最后实际报价的最大官方会话年龄；仅有估值时填写。';

-- 4. 观察对象的绝对端点与估值独立于篮子及严格高低收路径保存。
CREATE TABLE stock.formal_forward_target_outcomes (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    observation_id bigint NOT NULL REFERENCES stock.formal_research_observations(id) ON DELETE CASCADE,
    t0_session date NOT NULL,
    horizon smallint NOT NULL CHECK (horizon IN (1,3,5,10,20)),
    endpoint_session date,
    target_return_numerator numeric,
    target_return_denominator numeric,
    outcome_quality text NOT NULL CHECK (outcome_quality IN ('OBSERVED','MARKED_ESTIMATE','PARTIAL_UNVALUED','UNKNOWN','NOT_DUE')),
    quote_age_sessions smallint CHECK (quote_age_sessions IS NULL OR quote_age_sessions>=0),
    terminal_value_numerator numeric,
    terminal_value_denominator numeric,
    terminal_value_quality text NOT NULL CHECK (terminal_value_quality IN ('OBSERVED','UNKNOWN','NOT_APPLICABLE')),
    reason_codes text[] NOT NULL DEFAULT ARRAY[]::text[],
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT formal_forward_target_outcomes_uq UNIQUE (observation_id,horizon),
    CONSTRAINT formal_forward_target_outcomes_return_ck CHECK (
        ((outcome_quality IN ('OBSERVED','MARKED_ESTIMATE')
          AND target_return_numerator IS NOT NULL
          AND target_return_denominator IS NOT NULL
          AND target_return_denominator>0)
         OR (outcome_quality IN ('PARTIAL_UNVALUED','UNKNOWN','NOT_DUE')
             AND target_return_numerator IS NULL
             AND target_return_denominator IS NULL))
        AND ((outcome_quality='MARKED_ESTIMATE' AND quote_age_sessions BETWEEN 0 AND 20)
             OR (outcome_quality<>'MARKED_ESTIMATE' AND quote_age_sessions IS NULL))
        AND ((terminal_value_quality='OBSERVED'
              AND terminal_value_numerator IS NOT NULL
              AND terminal_value_denominator IS NOT NULL
              AND terminal_value_denominator>0)
             OR (terminal_value_quality<>'OBSERVED'
                 AND terminal_value_numerator IS NULL
                 AND terminal_value_denominator IS NULL))
    )
);
COMMENT ON TABLE stock.formal_forward_target_outcomes IS '正式观察对象五期限绝对端点收益/停牌估值与终值事实；端点估值不伪造OHLC或进入严格路径指标。';
COMMENT ON COLUMN stock.formal_forward_target_outcomes.id IS '自增代理主键。';
COMMENT ON COLUMN stock.formal_forward_target_outcomes.observation_id IS 'T0正式观察数字主键。';
COMMENT ON COLUMN stock.formal_forward_target_outcomes.t0_session IS '绝对收益观察T0官方会话。';
COMMENT ON COLUMN stock.formal_forward_target_outcomes.horizon IS '后继期限（1/3/5/10/20个官方会话）。';
COMMENT ON COLUMN stock.formal_forward_target_outcomes.endpoint_session IS '对应期限官方端点会话；未到期时为空。';
COMMENT ON COLUMN stock.formal_forward_target_outcomes.target_return_numerator IS '目标对象相对冻结T0 P0的精确端点收益分子。';
COMMENT ON COLUMN stock.formal_forward_target_outcomes.target_return_denominator IS '目标对象端点收益精确正分母。';
COMMENT ON COLUMN stock.formal_forward_target_outcomes.outcome_quality IS '端点质量：OBSERVED/MARKED_ESTIMATE/PARTIAL_UNVALUED/UNKNOWN/NOT_DUE。';
COMMENT ON COLUMN stock.formal_forward_target_outcomes.quote_age_sessions IS '估值所用最后实际报价距端点的官方市场会话数，仅MARKED_ESTIMATE填值且不得大于20。';
COMMENT ON COLUMN stock.formal_forward_target_outcomes.terminal_value_numerator IS '有独立合法证据的退市终值分子；明确0与未知分开。';
COMMENT ON COLUMN stock.formal_forward_target_outcomes.terminal_value_denominator IS '独立退市终值精确正分母。';
COMMENT ON COLUMN stock.formal_forward_target_outcomes.terminal_value_quality IS '独立终值质量：OBSERVED/UNKNOWN/NOT_APPLICABLE。';
COMMENT ON COLUMN stock.formal_forward_target_outcomes.reason_codes IS '端点、停牌、换基或终值质量原因码。';
COMMENT ON COLUMN stock.formal_forward_target_outcomes.created_at IS '首次写入时间。';
COMMENT ON COLUMN stock.formal_forward_target_outcomes.updated_at IS '合法输入修订后事务替换时间。';

-- 5. M5无匹配诊断不制造NONE证券，估值端点按MARKED_ESTIMATE单独标识。
UPDATE stock.formal_m5_matched_controls
   SET control_entity_id=NULL, control_symbol=NULL, weight_num=NULL, weight_den=NULL
 WHERE control_rank=0 AND match_status IN ('INSUFFICIENT_MATCH','UNKNOWN');
ALTER TABLE stock.formal_m5_matched_controls
    ALTER COLUMN control_entity_id DROP NOT NULL,
    ALTER COLUMN control_symbol DROP NOT NULL,
    ADD CONSTRAINT formal_m5_matched_controls_real_member_ck CHECK (
        (control_rank=0 AND control_entity_id IS NULL AND control_symbol IS NULL
         AND weight_num IS NULL AND weight_den IS NULL)
        OR (control_rank BETWEEN 1 AND 5 AND control_entity_id IS NOT NULL
            AND control_symbol IS NOT NULL AND weight_num IS NOT NULL
            AND weight_den>0)
    );
COMMENT ON COLUMN stock.formal_m5_matched_controls.control_entity_id IS '真实T0匹配对照稳定实体ID；rank=0诊断行为空，不保存NONE伪证券。';
COMMENT ON COLUMN stock.formal_m5_matched_controls.control_symbol IS '真实T0匹配对照来源代码；rank=0诊断行为空。';
COMMENT ON COLUMN stock.formal_m5_matched_controls.control_rank IS '对照排名（1..5是真实固定成员；0仅为无成员诊断行）。';
ALTER TABLE stock.formal_m5_control_outcomes
    DROP CONSTRAINT formal_m5_control_outcomes_outcome_quality_check,
    ADD COLUMN estimated_control_count integer NOT NULL DEFAULT 0 CHECK (estimated_control_count>=0),
    ADD COLUMN max_quote_age_sessions smallint CHECK (max_quote_age_sessions IS NULL OR max_quote_age_sessions>=0),
    ADD CONSTRAINT formal_m5_control_outcomes_outcome_quality_check
        CHECK (outcome_quality IN ('OBSERVED','MARKED_ESTIMATE','PARTIAL_UNVALUED','UNKNOWN','NOT_DUE'));
COMMENT ON COLUMN stock.formal_m5_control_outcomes.estimated_control_count IS 'ITT或clean对照组合中使用已证停牌估值的成员数；不将估值改标OBSERVED。';
COMMENT ON COLUMN stock.formal_m5_control_outcomes.max_quote_age_sessions IS '组合中最后实际报价最大官方会话年龄；仅存在合法估值时填值。';
COMMENT ON COLUMN stock.formal_m5_control_outcomes.outcome_quality IS '组合质量：OBSERVED/MARKED_ESTIMATE/PARTIAL_UNVALUED/UNKNOWN/NOT_DUE；估值不冒充实际报价。';
ALTER TABLE stock.formal_m5_control_outcomes
    ADD CONSTRAINT formal_m5_control_outcomes_estimate_evidence_ck CHECK (
        (outcome_quality='MARKED_ESTIMATE'
         AND estimated_control_count>0
         AND max_quote_age_sessions BETWEEN 0 AND 20)
        OR (outcome_quality='PARTIAL_UNVALUED'
            AND ((estimated_control_count=0 AND max_quote_age_sessions IS NULL)
                 OR (estimated_control_count>0 AND max_quote_age_sessions BETWEEN 0 AND 20)))
        OR (outcome_quality IN ('OBSERVED','UNKNOWN','NOT_DUE')
            AND estimated_control_count=0
            AND max_quote_age_sessions IS NULL)
    );

-- 6. 结构首事件非Episode规则合法为不适用；无Episode时不得制造标识。
ALTER TABLE stock.formal_structure_first_events
    ALTER COLUMN episode_id DROP NOT NULL,
    DROP CONSTRAINT formal_structure_first_events_first_exit_quality_check,
    ADD CONSTRAINT formal_structure_first_events_first_exit_quality_check
        CHECK (first_exit_quality IN ('OBSERVED','UNKNOWN','NOT_DUE','NOT_APPLICABLE'));
COMMENT ON COLUMN stock.formal_structure_first_events.episode_id IS '原T0观察的真实Episode；不适用Episode的规则必须为空。';
COMMENT ON COLUMN stock.formal_structure_first_events.first_exit_quality IS '首退出状态：OBSERVED/UNKNOWN/NOT_DUE/NOT_APPLICABLE。';
