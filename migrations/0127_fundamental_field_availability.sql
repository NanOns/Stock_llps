ALTER TABLE stock.fund_profit_quarter
    ADD COLUMN first_observed_at timestamptz,
    ADD COLUMN field_clocks jsonb;
COMMENT ON COLUMN stock.fund_profit_quarter.first_observed_at IS
    '该上市段报告首次实际观察时刻，旧事实空值使用已存有效时钟作为保守下界';
COMMENT ON COLUMN stock.fund_profit_quarter.field_clocks IS
    '按 SDK 字段名记录当前有效字段首次实际可得时刻，ISO 8601 含时区；旧事实缺映射使用已存有效时钟，冲突字段不证明可得';

ALTER TABLE stock.fund_operation_quarter
    ADD COLUMN first_observed_at timestamptz,
    ADD COLUMN field_clocks jsonb;
COMMENT ON COLUMN stock.fund_operation_quarter.first_observed_at IS
    '该上市段报告首次实际观察时刻，旧事实空值使用已存有效时钟作为保守下界';
COMMENT ON COLUMN stock.fund_operation_quarter.field_clocks IS
    '按 SDK 字段名记录当前有效字段首次实际可得时刻，ISO 8601 含时区；旧事实缺映射使用已存有效时钟，冲突字段不证明可得';

ALTER TABLE stock.fund_growth_quarter
    ADD COLUMN first_observed_at timestamptz,
    ADD COLUMN field_clocks jsonb;
COMMENT ON COLUMN stock.fund_growth_quarter.first_observed_at IS
    '该上市段报告首次实际观察时刻，旧事实空值使用已存有效时钟作为保守下界';
COMMENT ON COLUMN stock.fund_growth_quarter.field_clocks IS
    '按 SDK 字段名记录当前有效字段首次实际可得时刻，ISO 8601 含时区；旧事实缺映射使用已存有效时钟，冲突字段不证明可得';

ALTER TABLE stock.fund_balance_quarter
    ADD COLUMN first_observed_at timestamptz,
    ADD COLUMN field_clocks jsonb;
COMMENT ON COLUMN stock.fund_balance_quarter.first_observed_at IS
    '该上市段报告首次实际观察时刻，旧事实空值使用已存有效时钟作为保守下界';
COMMENT ON COLUMN stock.fund_balance_quarter.field_clocks IS
    '按 SDK 字段名记录当前有效字段首次实际可得时刻，ISO 8601 含时区；旧事实缺映射使用已存有效时钟，冲突字段不证明可得';

ALTER TABLE stock.fund_cashflow_quarter
    ADD COLUMN first_observed_at timestamptz,
    ADD COLUMN field_clocks jsonb;
COMMENT ON COLUMN stock.fund_cashflow_quarter.first_observed_at IS
    '该上市段报告首次实际观察时刻，旧事实空值使用已存有效时钟作为保守下界';
COMMENT ON COLUMN stock.fund_cashflow_quarter.field_clocks IS
    '按 SDK 字段名记录当前有效字段首次实际可得时刻，ISO 8601 含时区；旧事实缺映射使用已存有效时钟，冲突字段不证明可得';

ALTER TABLE stock.fund_dupont_quarter
    ADD COLUMN first_observed_at timestamptz,
    ADD COLUMN field_clocks jsonb;
COMMENT ON COLUMN stock.fund_dupont_quarter.first_observed_at IS
    '该上市段报告首次实际观察时刻，旧事实空值使用已存有效时钟作为保守下界';
COMMENT ON COLUMN stock.fund_dupont_quarter.field_clocks IS
    '按 SDK 字段名记录当前有效字段首次实际可得时刻，ISO 8601 含时区；旧事实缺映射使用已存有效时钟，冲突字段不证明可得';
