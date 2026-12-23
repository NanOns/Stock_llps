-- R08 FEP 条件基线单一有效事实收口：
-- 1. T0 行按 (target_session, rule_id, lane, horizon, group_code, metric_code, condition_code) 保持全局唯一有效事实，
--    不再随每次 research_cutoff 推进积累同日重复快照；research_cutoff 列保留作最近一次成熟结算截止元数据。
-- 2. EQUAL_DATE 行按真实统计区间 (period_start_session, period_end_session, rule_id, lane, horizon, group_code, metric_code, condition_code) 保持唯一有效事实。

DROP INDEX IF EXISTS stock.source_fep_baseline_t0_business_key;
DROP INDEX IF EXISTS stock.source_fep_baseline_equal_date_business_key;
DROP INDEX IF EXISTS stock.source_fep_baseline_read_idx;

CREATE UNIQUE INDEX source_fep_baseline_t0_business_key
    ON stock.source_fep_baseline_facts (
        target_session,
        rule_id,
        lane,
        horizon,
        group_code,
        metric_code,
        condition_code
    )
    WHERE summary_scope = 'T0';

CREATE UNIQUE INDEX source_fep_baseline_equal_date_business_key
    ON stock.source_fep_baseline_facts (
        period_start_session,
        period_end_session,
        rule_id,
        lane,
        horizon,
        group_code,
        metric_code,
        condition_code
    ) NULLS NOT DISTINCT
    WHERE summary_scope = 'EQUAL_DATE';

CREATE INDEX source_fep_baseline_read_idx
    ON stock.source_fep_baseline_facts (
        rule_id,
        horizon,
        lane,
        summary_scope,
        target_session,
        period_start_session,
        period_end_session
    );

COMMENT ON INDEX stock.source_fep_baseline_t0_business_key IS 'FEP T0单日分组统计单一有效事实业务唯一键（不以research_cutoff并存多份同日快照）。';
COMMENT ON INDEX stock.source_fep_baseline_equal_date_business_key IS 'FEP跨日期等权区间统计单一有效事实业务唯一键（按真实起止区间去重）。';
COMMENT ON INDEX stock.source_fep_baseline_read_idx IS 'FEP只读查询按规则/期限/Lane/范围与业务日期读取索引。';
COMMENT ON COLUMN stock.source_fep_baseline_facts.research_cutoff IS '最近一次生成或更新该FEP统计行时的研究截止日元数据（非同日多版本并存键）。';
