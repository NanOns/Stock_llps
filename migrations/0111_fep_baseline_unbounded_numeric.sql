-- 前向迁移 0111：将 FEP 条件基线事实表 stock.source_fep_baseline_facts 中精确 Fraction 分子/分母列
-- 从 NUMERIC(100, 0) 放宽为无精度上限的 NUMERIC，避免跨日等权均值通分后分子/分母超过 100 位触发 SQLSTATE 22003 溢出。

ALTER TABLE stock.source_fep_baseline_facts
    ALTER COLUMN p25_numerator TYPE NUMERIC,
    ALTER COLUMN p25_denominator TYPE NUMERIC,
    ALTER COLUMN p50_numerator TYPE NUMERIC,
    ALTER COLUMN p50_denominator TYPE NUMERIC,
    ALTER COLUMN p75_numerator TYPE NUMERIC,
    ALTER COLUMN p75_denominator TYPE NUMERIC,
    ALTER COLUMN median_difference_numerator TYPE NUMERIC,
    ALTER COLUMN median_difference_denominator TYPE NUMERIC,
    ALTER COLUMN positive_fraction_difference_numerator TYPE NUMERIC,
    ALTER COLUMN positive_fraction_difference_denominator TYPE NUMERIC,
    ALTER COLUMN equal_date_mean_median_difference_numerator TYPE NUMERIC,
    ALTER COLUMN equal_date_mean_median_difference_denominator TYPE NUMERIC,
    ALTER COLUMN equal_date_mean_positive_fraction_difference_numerator TYPE NUMERIC,
    ALTER COLUMN equal_date_mean_positive_fraction_difference_denominator TYPE NUMERIC,
    ALTER COLUMN market_metric_numerator TYPE NUMERIC,
    ALTER COLUMN market_metric_denominator TYPE NUMERIC;

COMMENT ON COLUMN stock.source_fep_baseline_facts.equal_date_mean_median_difference_numerator IS
    '逐T0最近秩中位差等权均值的精确分子（无固定位数上限NUMERIC，支持多日通分）。';
COMMENT ON COLUMN stock.source_fep_baseline_facts.equal_date_mean_median_difference_denominator IS
    '逐T0最近秩中位差等权均值的精确正分母（无固定位数上限NUMERIC，支持多日通分）。';
COMMENT ON COLUMN stock.source_fep_baseline_facts.equal_date_mean_positive_fraction_difference_numerator IS
    '逐T0正收益率差等权均值的精确分子（无固定位数上限NUMERIC，支持多日通分）。';
COMMENT ON COLUMN stock.source_fep_baseline_facts.equal_date_mean_positive_fraction_difference_denominator IS
    '逐T0正收益率差等权均值的精确正分母（无固定位数上限NUMERIC，支持多日通分）。';
