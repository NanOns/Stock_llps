-- 共享财务及估值来源事实。

CREATE TABLE stock.fund_profit_quarter (
    source_symbol text NOT NULL,
    listing_start date NOT NULL,
    report_end date NOT NULL CHECK (report_end >= listing_start),
    published_date date CHECK (published_date >= report_end),
    captured_at timestamptz NOT NULL,
    value_available_at timestamptz CHECK (value_available_at >= captured_at),
    field_issues jsonb CHECK (jsonb_typeof(field_issues) = 'object'),
    quality text NOT NULL CHECK (quality IN ('NON_PIT', 'PARTIAL')),
    roe_avg numeric,
    np_margin numeric,
    gp_margin numeric,
    net_profit numeric,
    eps_ttm numeric,
    main_revenue numeric,
    total_shares numeric,
    liquid_shares numeric,
    PRIMARY KEY (source_symbol, listing_start, report_end)
);
COMMENT ON TABLE stock.fund_profit_quarter IS 'BaoStock 季频财务族当前有效原生事实';
COMMENT ON COLUMN stock.fund_profit_quarter.source_symbol IS '规范化 BaoStock 来源代码';
COMMENT ON COLUMN stock.fund_profit_quarter.listing_start IS '经证据核对的上市段起日，用于隔离复用代码';
COMMENT ON COLUMN stock.fund_profit_quarter.report_end IS '来源报告截止日';
COMMENT ON COLUMN stock.fund_profit_quarter.published_date IS '供应方披露日期，NULL表示缺失或非法，无日内精度';
COMMENT ON COLUMN stock.fund_profit_quarter.captured_at IS '采集响应的真实时间';
COMMENT ON COLUMN stock.fund_profit_quarter.value_available_at IS '当前有效值最早有证可用时间，NULL表示尚不可证';
COMMENT ON COLUMN stock.fund_profit_quarter.field_issues IS '只存字段名到异常原因，NULL表示无异常';
COMMENT ON COLUMN stock.fund_profit_quarter.quality IS '财务质量，NON_PIT表示后验现值，PARTIAL表示含字段缺口';
COMMENT ON COLUMN stock.fund_profit_quarter.roe_avg IS '净资产收益率，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_profit_quarter.np_margin IS '净利率，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_profit_quarter.gp_margin IS '毛利率，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_profit_quarter.net_profit IS '净利润，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_profit_quarter.eps_ttm IS '滚动每股收益，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_profit_quarter.main_revenue IS '主营业务收入，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_profit_quarter.total_shares IS '总股本，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_profit_quarter.liquid_shares IS '流通股本，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';

CREATE TABLE stock.fund_operation_quarter (
    source_symbol text NOT NULL,
    listing_start date NOT NULL,
    report_end date NOT NULL CHECK (report_end >= listing_start),
    published_date date CHECK (published_date >= report_end),
    captured_at timestamptz NOT NULL,
    value_available_at timestamptz CHECK (value_available_at >= captured_at),
    field_issues jsonb CHECK (jsonb_typeof(field_issues) = 'object'),
    quality text NOT NULL CHECK (quality IN ('NON_PIT', 'PARTIAL')),
    receivable_turnover numeric,
    receivable_days numeric,
    inventory_turnover numeric,
    inventory_days numeric,
    current_asset_turnover numeric,
    asset_turnover numeric,
    PRIMARY KEY (source_symbol, listing_start, report_end)
);
COMMENT ON TABLE stock.fund_operation_quarter IS 'BaoStock 季频财务族当前有效原生事实';
COMMENT ON COLUMN stock.fund_operation_quarter.source_symbol IS '规范化 BaoStock 来源代码';
COMMENT ON COLUMN stock.fund_operation_quarter.listing_start IS '经证据核对的上市段起日，用于隔离复用代码';
COMMENT ON COLUMN stock.fund_operation_quarter.report_end IS '来源报告截止日';
COMMENT ON COLUMN stock.fund_operation_quarter.published_date IS '供应方披露日期，NULL表示缺失或非法，无日内精度';
COMMENT ON COLUMN stock.fund_operation_quarter.captured_at IS '采集响应的真实时间';
COMMENT ON COLUMN stock.fund_operation_quarter.value_available_at IS '当前有效值最早有证可用时间，NULL表示尚不可证';
COMMENT ON COLUMN stock.fund_operation_quarter.field_issues IS '只存字段名到异常原因，NULL表示无异常';
COMMENT ON COLUMN stock.fund_operation_quarter.quality IS '财务质量，NON_PIT表示后验现值，PARTIAL表示含字段缺口';
COMMENT ON COLUMN stock.fund_operation_quarter.receivable_turnover IS '应收账款周转率，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_operation_quarter.receivable_days IS '应收账款周转天数，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_operation_quarter.inventory_turnover IS '存货周转率，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_operation_quarter.inventory_days IS '存货周转天数，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_operation_quarter.current_asset_turnover IS '流动资产周转率，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_operation_quarter.asset_turnover IS '总资产周转率，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';

CREATE TABLE stock.fund_growth_quarter (
    source_symbol text NOT NULL,
    listing_start date NOT NULL,
    report_end date NOT NULL CHECK (report_end >= listing_start),
    published_date date CHECK (published_date >= report_end),
    captured_at timestamptz NOT NULL,
    value_available_at timestamptz CHECK (value_available_at >= captured_at),
    field_issues jsonb CHECK (jsonb_typeof(field_issues) = 'object'),
    quality text NOT NULL CHECK (quality IN ('NON_PIT', 'PARTIAL')),
    yoy_equity numeric,
    yoy_assets numeric,
    yoy_ni numeric,
    yoy_eps_basic numeric,
    yoy_pni numeric,
    yoy_net_profit numeric,
    PRIMARY KEY (source_symbol, listing_start, report_end)
);
COMMENT ON TABLE stock.fund_growth_quarter IS 'BaoStock 季频财务族当前有效原生事实';
COMMENT ON COLUMN stock.fund_growth_quarter.source_symbol IS '规范化 BaoStock 来源代码';
COMMENT ON COLUMN stock.fund_growth_quarter.listing_start IS '经证据核对的上市段起日，用于隔离复用代码';
COMMENT ON COLUMN stock.fund_growth_quarter.report_end IS '来源报告截止日';
COMMENT ON COLUMN stock.fund_growth_quarter.published_date IS '供应方披露日期，NULL表示缺失或非法，无日内精度';
COMMENT ON COLUMN stock.fund_growth_quarter.captured_at IS '采集响应的真实时间';
COMMENT ON COLUMN stock.fund_growth_quarter.value_available_at IS '当前有效值最早有证可用时间，NULL表示尚不可证';
COMMENT ON COLUMN stock.fund_growth_quarter.field_issues IS '只存字段名到异常原因，NULL表示无异常';
COMMENT ON COLUMN stock.fund_growth_quarter.quality IS '财务质量，NON_PIT表示后验现值，PARTIAL表示含字段缺口';
COMMENT ON COLUMN stock.fund_growth_quarter.yoy_equity IS '净资产同比，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_growth_quarter.yoy_assets IS '总资产同比，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_growth_quarter.yoy_ni IS '净利润同比，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_growth_quarter.yoy_eps_basic IS '基本每股收益同比，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_growth_quarter.yoy_pni IS '归母净利润同比，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_growth_quarter.yoy_net_profit IS '供应方净利润同比，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';

CREATE TABLE stock.fund_balance_quarter (
    source_symbol text NOT NULL,
    listing_start date NOT NULL,
    report_end date NOT NULL CHECK (report_end >= listing_start),
    published_date date CHECK (published_date >= report_end),
    captured_at timestamptz NOT NULL,
    value_available_at timestamptz CHECK (value_available_at >= captured_at),
    field_issues jsonb CHECK (jsonb_typeof(field_issues) = 'object'),
    quality text NOT NULL CHECK (quality IN ('NON_PIT', 'PARTIAL')),
    current_ratio numeric,
    quick_ratio numeric,
    cash_ratio numeric,
    yoy_liabilities numeric,
    liability_to_asset numeric,
    asset_to_equity numeric,
    PRIMARY KEY (source_symbol, listing_start, report_end)
);
COMMENT ON TABLE stock.fund_balance_quarter IS 'BaoStock 季频财务族当前有效原生事实';
COMMENT ON COLUMN stock.fund_balance_quarter.source_symbol IS '规范化 BaoStock 来源代码';
COMMENT ON COLUMN stock.fund_balance_quarter.listing_start IS '经证据核对的上市段起日，用于隔离复用代码';
COMMENT ON COLUMN stock.fund_balance_quarter.report_end IS '来源报告截止日';
COMMENT ON COLUMN stock.fund_balance_quarter.published_date IS '供应方披露日期，NULL表示缺失或非法，无日内精度';
COMMENT ON COLUMN stock.fund_balance_quarter.captured_at IS '采集响应的真实时间';
COMMENT ON COLUMN stock.fund_balance_quarter.value_available_at IS '当前有效值最早有证可用时间，NULL表示尚不可证';
COMMENT ON COLUMN stock.fund_balance_quarter.field_issues IS '只存字段名到异常原因，NULL表示无异常';
COMMENT ON COLUMN stock.fund_balance_quarter.quality IS '财务质量，NON_PIT表示后验现值，PARTIAL表示含字段缺口';
COMMENT ON COLUMN stock.fund_balance_quarter.current_ratio IS '流动比率，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_balance_quarter.quick_ratio IS '速动比率，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_balance_quarter.cash_ratio IS '现金比率，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_balance_quarter.yoy_liabilities IS '负债同比，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_balance_quarter.liability_to_asset IS '资产负债率，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_balance_quarter.asset_to_equity IS '权益乘数，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';

CREATE TABLE stock.fund_cashflow_quarter (
    source_symbol text NOT NULL,
    listing_start date NOT NULL,
    report_end date NOT NULL CHECK (report_end >= listing_start),
    published_date date CHECK (published_date >= report_end),
    captured_at timestamptz NOT NULL,
    value_available_at timestamptz CHECK (value_available_at >= captured_at),
    field_issues jsonb CHECK (jsonb_typeof(field_issues) = 'object'),
    quality text NOT NULL CHECK (quality IN ('NON_PIT', 'PARTIAL')),
    current_asset_to_asset numeric,
    noncurrent_asset_to_asset numeric,
    tangible_asset numeric,
    ebit_to_interest numeric,
    cfo_to_revenue numeric,
    cfo_to_profit numeric,
    cfo_to_gross_revenue numeric,
    PRIMARY KEY (source_symbol, listing_start, report_end)
);
COMMENT ON TABLE stock.fund_cashflow_quarter IS 'BaoStock 季频财务族当前有效原生事实';
COMMENT ON COLUMN stock.fund_cashflow_quarter.source_symbol IS '规范化 BaoStock 来源代码';
COMMENT ON COLUMN stock.fund_cashflow_quarter.listing_start IS '经证据核对的上市段起日，用于隔离复用代码';
COMMENT ON COLUMN stock.fund_cashflow_quarter.report_end IS '来源报告截止日';
COMMENT ON COLUMN stock.fund_cashflow_quarter.published_date IS '供应方披露日期，NULL表示缺失或非法，无日内精度';
COMMENT ON COLUMN stock.fund_cashflow_quarter.captured_at IS '采集响应的真实时间';
COMMENT ON COLUMN stock.fund_cashflow_quarter.value_available_at IS '当前有效值最早有证可用时间，NULL表示尚不可证';
COMMENT ON COLUMN stock.fund_cashflow_quarter.field_issues IS '只存字段名到异常原因，NULL表示无异常';
COMMENT ON COLUMN stock.fund_cashflow_quarter.quality IS '财务质量，NON_PIT表示后验现值，PARTIAL表示含字段缺口';
COMMENT ON COLUMN stock.fund_cashflow_quarter.current_asset_to_asset IS '流动资产占比，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_cashflow_quarter.noncurrent_asset_to_asset IS '非流动资产占比，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_cashflow_quarter.tangible_asset IS '有形资产指标，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_cashflow_quarter.ebit_to_interest IS '利息保障指标，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_cashflow_quarter.cfo_to_revenue IS '经营现金流与营业收入指标，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_cashflow_quarter.cfo_to_profit IS '经营现金流与净利润指标，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_cashflow_quarter.cfo_to_gross_revenue IS '经营现金流与营业总收入候选指标，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';

CREATE TABLE stock.fund_dupont_quarter (
    source_symbol text NOT NULL,
    listing_start date NOT NULL,
    report_end date NOT NULL CHECK (report_end >= listing_start),
    published_date date CHECK (published_date >= report_end),
    captured_at timestamptz NOT NULL,
    value_available_at timestamptz CHECK (value_available_at >= captured_at),
    field_issues jsonb CHECK (jsonb_typeof(field_issues) = 'object'),
    quality text NOT NULL CHECK (quality IN ('NON_PIT', 'PARTIAL')),
    dupont_roe numeric,
    asset_to_equity numeric,
    asset_turnover numeric,
    parent_ni_to_ni numeric,
    ni_to_revenue numeric,
    tax_burden numeric,
    interest_burden numeric,
    ebit_to_revenue numeric,
    PRIMARY KEY (source_symbol, listing_start, report_end)
);
COMMENT ON TABLE stock.fund_dupont_quarter IS 'BaoStock 季频财务族当前有效原生事实';
COMMENT ON COLUMN stock.fund_dupont_quarter.source_symbol IS '规范化 BaoStock 来源代码';
COMMENT ON COLUMN stock.fund_dupont_quarter.listing_start IS '经证据核对的上市段起日，用于隔离复用代码';
COMMENT ON COLUMN stock.fund_dupont_quarter.report_end IS '来源报告截止日';
COMMENT ON COLUMN stock.fund_dupont_quarter.published_date IS '供应方披露日期，NULL表示缺失或非法，无日内精度';
COMMENT ON COLUMN stock.fund_dupont_quarter.captured_at IS '采集响应的真实时间';
COMMENT ON COLUMN stock.fund_dupont_quarter.value_available_at IS '当前有效值最早有证可用时间，NULL表示尚不可证';
COMMENT ON COLUMN stock.fund_dupont_quarter.field_issues IS '只存字段名到异常原因，NULL表示无异常';
COMMENT ON COLUMN stock.fund_dupont_quarter.quality IS '财务质量，NON_PIT表示后验现值，PARTIAL表示含字段缺口';
COMMENT ON COLUMN stock.fund_dupont_quarter.dupont_roe IS '杜邦净资产收益率，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_dupont_quarter.asset_to_equity IS '杜邦权益乘数，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_dupont_quarter.asset_turnover IS '杜邦资产周转率，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_dupont_quarter.parent_ni_to_ni IS '归母与合并净利润比，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_dupont_quarter.ni_to_revenue IS '净利润与收入比，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_dupont_quarter.tax_burden IS '税负因子，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_dupont_quarter.interest_burden IS '利息负担因子，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';
COMMENT ON COLUMN stock.fund_dupont_quarter.ebit_to_revenue IS '息税前利润率，保留 BaoStock 原生数值和单位，NULL表示无可用值，未经核证不得作规范单位比较';

CREATE TABLE stock.fund_quarter_check (
    source_symbol text NOT NULL,
    listing_start date NOT NULL,
    report_end date NOT NULL CHECK (report_end >= listing_start),
    family text NOT NULL CHECK (family IN ('PROFIT', 'OPERATION', 'GROWTH', 'BALANCE', 'CASHFLOW', 'DUPONT')),
    checked_at timestamptz NOT NULL,
    next_check_at timestamptz NOT NULL CHECK (next_check_at >= checked_at),
    last_result text NOT NULL CHECK (last_result IN ('FOUND', 'EMPTY', 'FAILED', 'NOT_DUE')),
    last_error text,
    PRIMARY KEY (source_symbol, listing_start, report_end, family)
);
COMMENT ON TABLE stock.fund_quarter_check IS '季频财务族的实际检查及下次到期时间';
COMMENT ON COLUMN stock.fund_quarter_check.source_symbol IS '规范化 BaoStock 来源代码';
COMMENT ON COLUMN stock.fund_quarter_check.listing_start IS '经证据核对的上市段起日，用于隔离复用代码';
COMMENT ON COLUMN stock.fund_quarter_check.report_end IS '来源报告截止日';
COMMENT ON COLUMN stock.fund_quarter_check.family IS '六族之一，分别检查';
COMMENT ON COLUMN stock.fund_quarter_check.checked_at IS '最近实际检查时间';
COMMENT ON COLUMN stock.fund_quarter_check.next_check_at IS '最早应重查时刻';
COMMENT ON COLUMN stock.fund_quarter_check.last_result IS 'FOUND取得记录，EMPTY请求成功无记录，FAILED失败，NOT_DUE有证未到期';
COMMENT ON COLUMN stock.fund_quarter_check.last_error IS '有界失败说明，无错误为NULL';
CREATE INDEX fund_quarter_check_due_idx ON stock.fund_quarter_check (next_check_at);

CREATE TABLE stock.fund_valuation_day (
    source_symbol text NOT NULL,
    trade_date date NOT NULL,
    pe_ttm numeric,
    pb_mrq numeric,
    ps_ttm numeric,
    pcf_ncf_ttm numeric,
    pe_ttm_observed_at timestamptz,
    pb_mrq_observed_at timestamptz,
    ps_ttm_observed_at timestamptz,
    pcf_ncf_ttm_observed_at timestamptz,
    captured_at timestamptz NOT NULL,
    field_issues jsonb CHECK (jsonb_typeof(field_issues) = 'object'),
    PRIMARY KEY (source_symbol, trade_date)
);
COMMENT ON TABLE stock.fund_valuation_day IS 'BaoStock RAW3 日频估值，仅凭已取得的原响应写入';
COMMENT ON COLUMN stock.fund_valuation_day.source_symbol IS '规范化 BaoStock 来源代码';
COMMENT ON COLUMN stock.fund_valuation_day.trade_date IS '官方交易会话日';
COMMENT ON COLUMN stock.fund_valuation_day.pe_ttm IS '滚动市盈率，倍数，NULL表示无可用值，可为负';
COMMENT ON COLUMN stock.fund_valuation_day.pb_mrq IS '最近报告期市净率，倍数，NULL表示无可用值';
COMMENT ON COLUMN stock.fund_valuation_day.ps_ttm IS '滚动市销率，倍数，NULL表示无可用值';
COMMENT ON COLUMN stock.fund_valuation_day.pcf_ncf_ttm IS '以现金及现金等价物净增加额为分母的滚动市现率，倍数，NULL表示无可用值';
COMMENT ON COLUMN stock.fund_valuation_day.pe_ttm_observed_at IS '市盈率当前值或已证空值的真实响应时钟，缺有效响应为NULL';
COMMENT ON COLUMN stock.fund_valuation_day.pb_mrq_observed_at IS '市净率当前值或已证空值的真实响应时钟，缺有效响应为NULL';
COMMENT ON COLUMN stock.fund_valuation_day.ps_ttm_observed_at IS '市销率当前值或已证空值的真实响应时钟，缺有效响应为NULL';
COMMENT ON COLUMN stock.fund_valuation_day.pcf_ncf_ttm_observed_at IS '市现率当前值或已证空值的真实响应时钟，缺有效响应为NULL';
COMMENT ON COLUMN stock.fund_valuation_day.captured_at IS '采集响应的真实时间';
COMMENT ON COLUMN stock.fund_valuation_day.field_issues IS '只存字段名到异常原因，NULL表示无异常';

CREATE TABLE stock.fund_valuation_retry (
    source_symbol text NOT NULL,
    trade_date date NOT NULL,
    attempted_at timestamptz NOT NULL,
    last_result text NOT NULL CHECK (last_result IN ('NO_VALUATION_FIELDS', 'NO_VALID_RESPONSE', 'PARTIAL_FIELDS')),
    PRIMARY KEY (source_symbol, trade_date)
);
COMMENT ON TABLE stock.fund_valuation_retry IS '未取得估值响应的证券日最近实际请求状态，取得估值后移除';
COMMENT ON COLUMN stock.fund_valuation_retry.source_symbol IS '规范化 BaoStock 来源代码';
COMMENT ON COLUMN stock.fund_valuation_retry.trade_date IS '现有合法 RAW3 价格键的官方交易日';
COMMENT ON COLUMN stock.fund_valuation_retry.attempted_at IS '客户端记录的真实请求发起时间，用于优先处理未尝试及最久未试键';
COMMENT ON COLUMN stock.fund_valuation_retry.last_result IS '收到合法 RAW3 但未取得估值字段，或未取得可用响应';
