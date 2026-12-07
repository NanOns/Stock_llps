-- 0112: 单体风险引擎升级至 STOCK_A_STOCK_RISK_COMPOSITION_R2
-- 1) 持久化真实风险合同标识（risk_contract），既有 R1 历史行默认保留 STOCK_A_STOCK_RISK_COMPOSITION_R1；
-- 2) 新增第五维当日急性量价冲击（acute_shock_*）与单列非加权风险暴露标签（exposure_*）；
-- 3) 旧 R1 历史行的新字段严格保留 NULL（表示未评估），绝不以伪 NONE 或空数组冒充已评估。

ALTER TABLE stock.stock_risk_day_facts
    ADD COLUMN IF NOT EXISTS risk_contract TEXT NOT NULL DEFAULT 'STOCK_A_STOCK_RISK_COMPOSITION_R1',
    ADD COLUMN IF NOT EXISTS acute_shock_value TEXT NULL,
    ADD COLUMN IF NOT EXISTS acute_shock_quality TEXT NULL,
    ADD COLUMN IF NOT EXISTS acute_shock_possible TEXT[] NULL,
    ADD COLUMN IF NOT EXISTS acute_shock_confirmed_reasons TEXT[] NULL,
    ADD COLUMN IF NOT EXISTS acute_shock_possible_reasons TEXT[] NULL,
    ADD COLUMN IF NOT EXISTS exposure_confirmed_flags TEXT[] NULL,
    ADD COLUMN IF NOT EXISTS exposure_unknown_flags TEXT[] NULL,
    ADD COLUMN IF NOT EXISTS exposure_quality TEXT NULL;

ALTER TABLE stock.stock_risk_day_facts
    DROP CONSTRAINT IF EXISTS stock_risk_day_facts_risk_contract_check,
    ADD CONSTRAINT stock_risk_day_facts_risk_contract_check
        CHECK (risk_contract IN ('STOCK_A_STOCK_RISK_COMPOSITION_R1', 'STOCK_A_STOCK_RISK_COMPOSITION_R2')),
    DROP CONSTRAINT IF EXISTS stock_risk_day_facts_acute_shock_value_check,
    ADD CONSTRAINT stock_risk_day_facts_acute_shock_value_check
        CHECK (acute_shock_value IS NULL OR acute_shock_value IN ('NONE', 'MODERATE', 'SEVERE')),
    DROP CONSTRAINT IF EXISTS stock_risk_day_facts_acute_shock_quality_check,
    ADD CONSTRAINT stock_risk_day_facts_acute_shock_quality_check
        CHECK (acute_shock_quality IS NULL OR acute_shock_quality IN ('OBSERVED', 'UNKNOWN', 'NOT_APPLICABLE')),
    DROP CONSTRAINT IF EXISTS stock_risk_day_facts_acute_shock_value_quality_check,
    ADD CONSTRAINT stock_risk_day_facts_acute_shock_value_quality_check
        CHECK (
            (acute_shock_quality = 'OBSERVED' AND acute_shock_value IS NOT NULL)
            OR (acute_shock_quality IN ('UNKNOWN', 'NOT_APPLICABLE') AND acute_shock_value IS NULL)
            OR (acute_shock_quality IS NULL AND acute_shock_value IS NULL)
        ),
    DROP CONSTRAINT IF EXISTS stock_risk_day_facts_acute_shock_possible_check,
    ADD CONSTRAINT stock_risk_day_facts_acute_shock_possible_check
        CHECK (
            acute_shock_possible IS NULL
            OR (
                cardinality(acute_shock_possible) >= 1
                AND acute_shock_possible <@ ARRAY['NONE', 'MODERATE', 'SEVERE']::text[]
            )
        ),
    DROP CONSTRAINT IF EXISTS stock_risk_day_facts_acute_shock_confirmed_reasons_check,
    ADD CONSTRAINT stock_risk_day_facts_acute_shock_confirmed_reasons_check
        CHECK (
            acute_shock_confirmed_reasons IS NULL
            OR acute_shock_confirmed_reasons <@ ARRAY[
                'CLOSE_LIMIT_DOWN',
                'SEVERE_SINGLE_DAY_DROP',
                'ONE_WORD_OPEN_SEVERE_DROP',
                'ONE_WORD_OPEN_DIVERGENCE',
                'LIMIT_UP_FAIL_DUMP',
                'HIGH_VOLUME_BEAR_BAR',
                'BREAK_MA20_ON_VOLUME'
            ]::text[]
        ),
    DROP CONSTRAINT IF EXISTS stock_risk_day_facts_acute_shock_possible_reasons_check,
    ADD CONSTRAINT stock_risk_day_facts_acute_shock_possible_reasons_check
        CHECK (
            acute_shock_possible_reasons IS NULL
            OR acute_shock_possible_reasons <@ ARRAY[
                'CLOSE_LIMIT_DOWN',
                'SEVERE_SINGLE_DAY_DROP',
                'ONE_WORD_OPEN_SEVERE_DROP',
                'ONE_WORD_OPEN_DIVERGENCE',
                'LIMIT_UP_FAIL_DUMP',
                'HIGH_VOLUME_BEAR_BAR',
                'BREAK_MA20_ON_VOLUME'
            ]::text[]
        ),
    DROP CONSTRAINT IF EXISTS stock_risk_day_facts_exposure_confirmed_flags_check,
    ADD CONSTRAINT stock_risk_day_facts_exposure_confirmed_flags_check
        CHECK (
            exposure_confirmed_flags IS NULL
            OR exposure_confirmed_flags <@ ARRAY[
                'ST_WARNING',
                'PENNY_STOCK_BELOW_150',
                'LOW_LIQUIDITY_20D',
                'RESUMED_FROM_SUSPENSION',
                'IPO_NO_PRICE_LIMIT',
                'UNFILLED_GAP_DOWN'
            ]::text[]
        ),
    DROP CONSTRAINT IF EXISTS stock_risk_day_facts_exposure_unknown_flags_check,
    ADD CONSTRAINT stock_risk_day_facts_exposure_unknown_flags_check
        CHECK (
            exposure_unknown_flags IS NULL
            OR exposure_unknown_flags <@ ARRAY[
                'ST_WARNING',
                'PENNY_STOCK_BELOW_150',
                'LOW_LIQUIDITY_20D',
                'RESUMED_FROM_SUSPENSION',
                'IPO_NO_PRICE_LIMIT',
                'UNFILLED_GAP_DOWN'
            ]::text[]
        ),
    DROP CONSTRAINT IF EXISTS stock_risk_day_facts_exposure_quality_check,
    ADD CONSTRAINT stock_risk_day_facts_exposure_quality_check
        CHECK (
            exposure_quality IS NULL
            OR exposure_quality IN ('OBSERVED', 'PARTIAL_UNKNOWN', 'UNKNOWN')
        ),
    DROP CONSTRAINT IF EXISTS stock_risk_day_facts_exposure_consistency_check,
    ADD CONSTRAINT stock_risk_day_facts_exposure_consistency_check
        CHECK (
            (exposure_quality IS NULL AND exposure_confirmed_flags IS NULL AND exposure_unknown_flags IS NULL)
            OR (
                exposure_quality = 'OBSERVED'
                AND exposure_confirmed_flags IS NOT NULL
                AND exposure_unknown_flags IS NOT NULL
                AND cardinality(exposure_unknown_flags) = 0
            )
            OR (
                exposure_quality IN ('PARTIAL_UNKNOWN', 'UNKNOWN')
                AND exposure_confirmed_flags IS NOT NULL
                AND exposure_unknown_flags IS NOT NULL
                AND cardinality(exposure_unknown_flags) >= 1
            )
        );

COMMENT ON COLUMN stock.stock_risk_day_facts.risk_contract IS
    '实际生成该风险行的合同版本（STOCK_A_STOCK_RISK_COMPOSITION_R1 / R2），用于跨日变化对比的真实规则边界判定（RULE_CHANGED），不纳入业务唯一键。';
COMMENT ON COLUMN stock.stock_risk_day_facts.acute_shock_value IS
    'P17 R2 第五维当日急性量价冲击确定值（NONE/MODERATE/SEVERE）；UNKNOWN、NOT_APPLICABLE 及旧 R1 未评估行严格为 NULL。';
COMMENT ON COLUMN stock.stock_risk_day_facts.acute_shock_quality IS
    'P17 R2 第五维当日急性量价冲击质量（OBSERVED/UNKNOWN/NOT_APPLICABLE）；旧 R1 未评估行为 NULL。';
COMMENT ON COLUMN stock.stock_risk_day_facts.acute_shock_possible IS
    'P17 R2 当日急性量价冲击经子谓词三态归并后的合法可行档位集合（NONE/MODERATE/SEVERE 有序子集）；旧 R1 未评估行为 NULL。';
COMMENT ON COLUMN stock.stock_risk_day_facts.acute_shock_confirmed_reasons IS
    'P17 R2 已证触发的当日急性量价冲击子因集合（如 CLOSE_LIMIT_DOWN、SEVERE_SINGLE_DAY_DROP 等）；旧 R1 未评估行为 NULL。';
COMMENT ON COLUMN stock.stock_risk_day_facts.acute_shock_possible_reasons IS
    'P17 R2 可能触发的当日急性量价冲击子因集合（含已证与待证子因）；旧 R1 未评估行为 NULL。';
COMMENT ON COLUMN stock.stock_risk_day_facts.exposure_confirmed_flags IS
    '单列非加权风险暴露已证标签数组（ST_WARNING/PENNY_STOCK_BELOW_150/LOW_LIQUIDITY_20D/RESUMED_FROM_SUSPENSION/IPO_NO_PRICE_LIMIT/UNFILLED_GAP_DOWN），不暗加权四档主风险；旧 R1 未评估行为 NULL。';
COMMENT ON COLUMN stock.stock_risk_day_facts.exposure_unknown_flags IS
    '单列非加权风险暴露因缺输入未能核证的标签数组，用于区分已证无暴露与部分未知；旧 R1 未评估行为 NULL。';
COMMENT ON COLUMN stock.stock_risk_day_facts.exposure_quality IS
    '单列非加权风险暴露整体核证质量（OBSERVED/PARTIAL_UNKNOWN/UNKNOWN）；旧 R1 未评估行为 NULL。';
