-- R05 冻结事实定点收口：为 M5 匹配控制组成员增加最小原 T0 价格锚与经济坐标证据列。
-- 保证市场基准不合格（无 MARKET 冻结篮子）时，M5 各成熟期限仍严格复用同一合法原 T0 价格锚。

ALTER TABLE stock.formal_m5_matched_controls
    ADD COLUMN t0_p0_numerator numeric,
    ADD COLUMN t0_p0_denominator numeric,
    ADD COLUMN t0_p0_quality text NOT NULL DEFAULT 'UNKNOWN'
        CHECK (t0_p0_quality IN ('OBSERVED', 'UNKNOWN', 'NOT_APPLICABLE')),
    ADD COLUMN coordinate_id text,
    ADD COLUMN coordinate_quality text NOT NULL DEFAULT 'UNKNOWN'
        CHECK (coordinate_quality IN ('OBSERVED', 'UNKNOWN', 'NOT_APPLICABLE')),
    ADD COLUMN price_source_capture_id bigint REFERENCES stock.source_captures(capture_id) ON DELETE RESTRICT,
    ADD CONSTRAINT formal_m5_matched_controls_t0_price_ck CHECK (
        (
            (t0_p0_quality = 'OBSERVED' AND t0_p0_numerator IS NOT NULL
             AND t0_p0_denominator IS NOT NULL AND t0_p0_denominator > 0
             AND t0_p0_numerator > 0)
            OR (t0_p0_quality <> 'OBSERVED' AND t0_p0_numerator IS NULL
                AND t0_p0_denominator IS NULL)
        )
        AND (
            (coordinate_quality = 'OBSERVED' AND coordinate_id IS NOT NULL)
            OR (coordinate_quality <> 'OBSERVED' AND coordinate_id IS NULL)
        )
    );

COMMENT ON COLUMN stock.formal_m5_matched_controls.t0_p0_numerator IS 'M5控制成员冻结的原T0前复权收盘价精确分子（BaoStock QFQ2）；无有效对照或暂缺价格时为空。';
COMMENT ON COLUMN stock.formal_m5_matched_controls.t0_p0_denominator IS 'M5控制成员冻结的原T0前复权收盘价精确正分母；无有效对照或暂缺价格时为空。';
COMMENT ON COLUMN stock.formal_m5_matched_controls.t0_p0_quality IS 'M5控制成员原T0 P0质量：OBSERVED/UNKNOWN/NOT_APPLICABLE；确保不同成熟期限复用同一合法原T0价格锚。';
COMMENT ON COLUMN stock.formal_m5_matched_controls.coordinate_id IS 'M5控制成员原T0前复权经济坐标证明标识；不得由capture ID大小伪造。';
COMMENT ON COLUMN stock.formal_m5_matched_controls.coordinate_quality IS 'M5控制成员原T0经济坐标质量：OBSERVED/UNKNOWN/NOT_APPLICABLE。';
COMMENT ON COLUMN stock.formal_m5_matched_controls.price_source_capture_id IS 'M5控制成员原T0前复权价格来源捕获ID（仅作溯源元数据）。';
