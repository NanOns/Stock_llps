CREATE TABLE stock.limit_research_outcome (
    limit_event_id bigint NOT NULL REFERENCES stock.limit_research_event(limit_event_id) ON DELETE CASCADE,
    horizon smallint NOT NULL CHECK (horizon IN (1, 3, 5, 10, 20, 30)),
    due_session date NOT NULL,
    end_return numeric,
    endpoint_kind text NOT NULL CHECK (endpoint_kind IN ('ACTUAL_CLOSE', 'VERIFIED_TERMINAL_VALUE', 'SUSPENSION_ESTIMATE', 'UNKNOWN')),
    endpoint_quality text NOT NULL,
    quote_age_sessions smallint CHECK (quote_age_sessions BETWEEN 1 AND 20),
    identity_quality text NOT NULL,
    market_return numeric,
    market_benchmark_symbol text,
    market_excess numeric,
    market_quality text NOT NULL,
    sector_return numeric,
    sector_benchmark_ref text,
    sector_excess numeric,
    sector_quality text NOT NULL,
    mfe numeric CHECK (mfe >= 0),
    mae numeric CHECK (mae <= 0),
    mdd numeric CHECK (mdd BETWEEN 0 AND 1),
    peak_age smallint CHECK (peak_age BETWEEN 0 AND horizon),
    mfe_quality text NOT NULL,
    mae_quality text NOT NULL,
    mdd_quality text NOT NULL,
    peak_age_quality text NOT NULL,
    relimit_count integer CHECK (relimit_count BETWEEN 0 AND horizon),
    relimit_count_lower_bound integer NOT NULL CHECK (relimit_count_lower_bound BETWEEN 0 AND horizon),
    ever_relimit text NOT NULL CHECK (ever_relimit IN ('TRUE', 'FALSE', 'UNKNOWN')),
    relimit_quality text NOT NULL,
    metric_issues jsonb CHECK (jsonb_typeof(metric_issues) = 'object'),
    computed_at timestamptz NOT NULL,
    invalidated_at timestamptz,
    PRIMARY KEY (limit_event_id, horizon),
    CHECK (relimit_count IS NULL OR relimit_count = relimit_count_lower_bound),
    CHECK ((quote_age_sessions IS NOT NULL) = (endpoint_kind = 'SUSPENSION_ESTIMATE'))
);
CREATE INDEX limit_research_outcome_due_idx ON stock.limit_research_outcome (due_session, horizon);
COMMENT ON TABLE stock.limit_research_outcome IS '涨停独立样本的成熟描述性期限结局，每项指标保持独立质量';
COMMENT ON COLUMN stock.limit_research_outcome.limit_event_id IS '独立涨停样本键';
COMMENT ON COLUMN stock.limit_research_outcome.horizon IS '观察期限，官方会话数';
COMMENT ON COLUMN stock.limit_research_outcome.due_session IS '由官方会话推导的到期日期';
COMMENT ON COLUMN stock.limit_research_outcome.end_return IS '端点描述性收益比例，无合法端点为NULL';
COMMENT ON COLUMN stock.limit_research_outcome.endpoint_kind IS '端点事实类型';
COMMENT ON COLUMN stock.limit_research_outcome.endpoint_quality IS '端点独立质量';
COMMENT ON COLUMN stock.limit_research_outcome.quote_age_sessions IS '有证停牌估值距离最近实际收盘的官方会话数，其他端点为NULL';
COMMENT ON COLUMN stock.limit_research_outcome.identity_quality IS '跨期身份与上市段连续性质量';
COMMENT ON COLUMN stock.limit_research_outcome.market_return IS '正式市场基准收益比例，无合法基准为NULL';
COMMENT ON COLUMN stock.limit_research_outcome.market_benchmark_symbol IS '本次计算依据的正式市场指数来源键，未配置时为NULL';
COMMENT ON COLUMN stock.limit_research_outcome.market_excess IS '个股相对市场基准的收益差，比例，缺任何一端为NULL';
COMMENT ON COLUMN stock.limit_research_outcome.market_quality IS '市场基准独立质量';
COMMENT ON COLUMN stock.limit_research_outcome.sector_return IS '固定T0板块篮子收益比例，无合法篮子为NULL';
COMMENT ON COLUMN stock.limit_research_outcome.sector_benchmark_ref IS '同日现役Forward已冻结的主行业篮子引用，无唯一可证篮子时为NULL';
COMMENT ON COLUMN stock.limit_research_outcome.sector_excess IS '个股相对固定T0板块篮子的收益差，比例，缺任何一端为NULL';
COMMENT ON COLUMN stock.limit_research_outcome.sector_quality IS '固定板块篮子独立质量';
COMMENT ON COLUMN stock.limit_research_outcome.mfe IS 'T0后最大有利波动比例，非负，缺必要最高价为NULL';
COMMENT ON COLUMN stock.limit_research_outcome.mae IS 'T0后最大不利波动比例，非正，缺必要最低价为NULL';
COMMENT ON COLUMN stock.limit_research_outcome.mdd IS '含T0的收盘最大回撤幅度，比例，缺必要收盘为NULL';
COMMENT ON COLUMN stock.limit_research_outcome.peak_age IS '最高合法收盘首次达到的官方会话日龄，缺路径为NULL';
COMMENT ON COLUMN stock.limit_research_outcome.mfe_quality IS '最高价路径独立质量';
COMMENT ON COLUMN stock.limit_research_outcome.mae_quality IS '最低价路径独立质量';
COMMENT ON COLUMN stock.limit_research_outcome.mdd_quality IS '收盘回撤路径独立质量';
COMMENT ON COLUMN stock.limit_research_outcome.peak_age_quality IS '收盘达峰日独立质量';
COMMENT ON COLUMN stock.limit_research_outcome.relimit_count IS '完整窗口的后继实证收盘涨停次数，判定不全为NULL';
COMMENT ON COLUMN stock.limit_research_outcome.relimit_count_lower_bound IS '已证后继涨停次数的保守下界';
COMMENT ON COLUMN stock.limit_research_outcome.ever_relimit IS '曾经再次收盘涨停三态';
COMMENT ON COLUMN stock.limit_research_outcome.relimit_quality IS '再次涨停判定完整性质量';
COMMENT ON COLUMN stock.limit_research_outcome.metric_issues IS '只存待补指标与具体原因，NULL表示无已知问题';
COMMENT ON COLUMN stock.limit_research_outcome.computed_at IS '实际离线计算时刻';
COMMENT ON COLUMN stock.limit_research_outcome.invalidated_at IS '当前结果最后一次局部失效的实际时刻，完整重新评价后为NULL';
