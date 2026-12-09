CREATE TABLE stock.fund_change_fact (
    source_symbol text NOT NULL,
    listing_start date NOT NULL,
    report_end date NOT NULL,
    family text NOT NULL,
    metric_code text NOT NULL,
    comparison_kind text NOT NULL CHECK (comparison_kind IN ('REPORT', 'SOURCE_YOY', 'YOY', 'PRIOR_COMPARABLE')),
    change_kind text NOT NULL,
    available_at timestamptz NOT NULL,
    prior_report_end date,
    prior_value numeric,
    current_value numeric,
    delta_value numeric,
    native_relative_change numeric,
    delta_unit text,
    quality text NOT NULL,
    reason text,
    PRIMARY KEY (source_symbol, listing_start, report_end, family, metric_code, comparison_kind),
    CHECK (listing_start <= report_end),
    CHECK (prior_report_end IS NULL OR prior_report_end < report_end)
);
CREATE INDEX fund_change_fact_available_idx ON stock.fund_change_fact (available_at, source_symbol);
COMMENT ON TABLE stock.fund_change_fact IS '可消费的共享经营变化事实，保留各族当前有效披露及可用时钟';
COMMENT ON COLUMN stock.fund_change_fact.source_symbol IS '规范来源证券代码';
COMMENT ON COLUMN stock.fund_change_fact.listing_start IS '真实上市段起日';
COMMENT ON COLUMN stock.fund_change_fact.report_end IS '有关报告期截止日';
COMMENT ON COLUMN stock.fund_change_fact.family IS '六族来源接口身份';
COMMENT ON COLUMN stock.fund_change_fact.metric_code IS '对应已存原生字段或报告级事实';
COMMENT ON COLUMN stock.fund_change_fact.comparison_kind IS '披露事实、供应方同比、同口径同比或可比相邻报告';
COMMENT ON COLUMN stock.fund_change_fact.change_kind IS '披露、修订或独立指标变化类型';
COMMENT ON COLUMN stock.fund_change_fact.available_at IS '当前有效事实实际可用时刻';
COMMENT ON COLUMN stock.fund_change_fact.prior_report_end IS '有证可比较基期，缺证为NULL';
COMMENT ON COLUMN stock.fund_change_fact.prior_value IS '已证可比基期数，缺时为NULL';
COMMENT ON COLUMN stock.fund_change_fact.current_value IS '当前可追溯数值，报告级变化没有数值';
COMMENT ON COLUMN stock.fund_change_fact.delta_value IS '仅口径可比时生成的变动，缺证为NULL';
COMMENT ON COLUMN stock.fund_change_fact.native_relative_change IS '同期同字段原生数值在基数为正时的变动比例，供应方会计口径仍待核证；空值表示无可用比较';
COMMENT ON COLUMN stock.fund_change_fact.delta_unit IS '变动单位，缺口径证明为NULL';
COMMENT ON COLUMN stock.fund_change_fact.quality IS '披露、后验或原生口径质量';
COMMENT ON COLUMN stock.fund_change_fact.reason IS '局部限制或补充说明';
