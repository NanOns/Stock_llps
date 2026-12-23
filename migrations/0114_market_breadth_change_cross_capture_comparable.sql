-- 前向迁移 0114：放宽 stock.source_market_breadth_change_days 的状态 CHECK 约束，
-- 移除旧的 before_source_capture_id = target_source_capture_id 同捕获硬限制。
-- 不同交易日分日采集时捕获ID天然不同，捕获ID仅作溯源元数据；可比较性由经济坐标
-- （FORWARD_ADJUSTED）、日历版本、算法合同、总体/有效/未知集合及未知原因一致性共同决定。

ALTER TABLE stock.source_market_breadth_change_days
    DROP CONSTRAINT source_market_breadth_change_state_ck;

ALTER TABLE stock.source_market_breadth_change_days
    ADD CONSTRAINT source_market_breadth_change_state_ck CHECK (
        (
            comparison_status = 'COMPARABLE'
            AND reason_code IS NULL
            AND before_calendar_id = target_calendar_id
            AND before_calendar_revision = target_calendar_revision
            AND before_contract_version = target_contract_version
            AND before_price_coordinate = 'FORWARD_ADJUSTED'
            AND target_price_coordinate = 'FORWARD_ADJUSTED'
            AND source_sets_equal
            AND eligible_sets_equal
            AND unknown_sets_equal
            AND unknown_reason_mismatch_count = 0
            AND source_count_before = source_count_target
            AND common_source_count = source_count_target
            AND eligible_count_before = eligible_count_target
            AND common_eligible_count = eligible_count_target
            AND (improved_symbol_count + deteriorated_symbol_count + unchanged_symbol_count) = common_eligible_count
            AND unknown_symbol_count = unknown_count_target
            AND breadth_before_denominator IS NOT NULL
            AND breadth_target_denominator IS NOT NULL
            AND breadth_delta_denominator IS NOT NULL
            AND breadth_direction IS NOT NULL
        )
        OR (
            comparison_status <> 'COMPARABLE'
            AND reason_code IS NOT NULL
            AND btrim(reason_code) <> ''
            AND breadth_delta_numerator IS NULL
            AND breadth_delta_denominator IS NULL
            AND breadth_direction IS NULL
        )
    );

COMMENT ON CONSTRAINT source_market_breadth_change_state_ck ON stock.source_market_breadth_change_days IS
    '市场宽度相邻变化状态与可比较性约束：COMPARABLE要求同经济坐标(FORWARD_ADJUSTED)、同日历修订、同算法合同及完全一致的总体/有效/未知集合与未知原因，允许合法异捕获溯源ID；非COMPARABLE必须记录非空原因且不得产出delta。';

COMMENT ON COLUMN stock.source_market_breadth_change_days.before_source_capture_id IS
    '前一官方会话市场宽度所绑定的来源捕获ID（仅溯源元数据，可与target_source_capture_id不同；单位：正整数ID；前态未计算时可为空）。';

COMMENT ON COLUMN stock.source_market_breadth_change_days.target_source_capture_id IS
    '目标官方会话市场宽度所绑定的来源捕获ID（仅溯源元数据，可与before_source_capture_id不同；单位：正整数ID；可为空）。';
