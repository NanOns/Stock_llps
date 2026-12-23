ALTER TABLE stock.limit_stock_day DROP CONSTRAINT limit_stock_day_change_kinds_check;
ALTER TABLE stock.limit_stock_day ADD CHECK (
    change_kinds <@ ARRAY['NEW_LIMIT', 'RE_LIMIT', 'TOUCH_NOT_CLOSE', 'LIMIT_DOWN',
        'STRUCTURE_BREAK', 'RECOVERY', 'PULLBACK', 'RESTART_CANDIDATE', 'PLATFORM_BREAKOUT',
        'RPS_IMPROVE', 'RPS_WEAKEN', 'RISK_WORSENED', 'RISK_IMPROVED',
        'PRIMARY_EPISODE_INVALIDATED', 'BOARD_CHANGE']::text[]
);

CREATE TABLE stock.limit_stock_board_change (
    trade_date date NOT NULL,
    source_symbol text NOT NULL,
    board_kind text NOT NULL CHECK (board_kind IN ('INDUSTRY', 'CONCEPT')),
    board_id text NOT NULL,
    snapshot_id bigint NOT NULL,
    previous_session date NOT NULL CHECK (previous_session < trade_date),
    native_direction text CHECK (native_direction IN ('UP', 'DOWN')),
    rotation_state text CHECK (rotation_state IN ('PULSE', 'IN', 'ACCEPTED', 'EXPANDING', 'REACCELERATING', 'OUT', 'FAILED', 'REJECTED')),
    PRIMARY KEY (trade_date, source_symbol, board_kind, board_id),
    FOREIGN KEY (source_symbol, trade_date)
        REFERENCES stock.limit_stock_day (source_symbol, trade_date) ON DELETE CASCADE,
    CHECK (native_direction IS NOT NULL OR rotation_state IS NOT NULL)
);
COMMENT ON TABLE stock.limit_stock_board_change IS '涨停追踪个股同日关联板块的已证Native和Rotation变化，供变化筛选与下钻';
COMMENT ON COLUMN stock.limit_stock_board_change.trade_date IS '证据所在官方观察会话';
COMMENT ON COLUMN stock.limit_stock_board_change.source_symbol IS '同日涨停追踪股票的已证来源代码';
COMMENT ON COLUMN stock.limit_stock_board_change.board_kind IS 'INDUSTRY行业或CONCEPT概念';
COMMENT ON COLUMN stock.limit_stock_board_change.board_id IS 'TDX板块原生键，与类型一起定位正式板块';
COMMENT ON COLUMN stock.limit_stock_board_change.snapshot_id IS '观察日已完成Native所绑定的成员快照ID';
COMMENT ON COLUMN stock.limit_stock_board_change.previous_session IS '用于比较的前一官方会话';
COMMENT ON COLUMN stock.limit_stock_board_change.native_direction IS '原成熟度等级上升UP或下降DOWN，无已证变化为NULL';
COMMENT ON COLUMN stock.limit_stock_board_change.rotation_state IS '原规则已证轮动新状态，含进入、扩张、再加速、退出、失败或拒绝，无已证变化为NULL';

ALTER TABLE stock.limit_research_event
    ADD COLUMN birth_platform_breakout boolean,
    ADD COLUMN birth_trend_acceleration boolean,
    ADD COLUMN birth_d2_scenario text,
    ADD COLUMN birth_d2_status text CHECK (birth_d2_status IN ('SELECTED', 'NOT_APPLICABLE', 'UNKNOWN')),
    ADD COLUMN birth_board_resonance boolean,
    ADD COLUMN birth_labels_recorded_at timestamptz;
COMMENT ON COLUMN stock.limit_research_event.birth_platform_breakout IS 'T0原D1平台突破，真/假为有证，NULL为未知';
COMMENT ON COLUMN stock.limit_research_event.birth_trend_acceleration IS 'T0前一会话已证多头且T0涨停，真/假为有证，NULL为未知';
COMMENT ON COLUMN stock.limit_research_event.birth_d2_scenario IS 'T0主Episode实际场景，无已证选中场景时为NULL';
COMMENT ON COLUMN stock.limit_research_event.birth_d2_status IS 'T0原D2选主状态，SELECTED、NOT_APPLICABLE或UNKNOWN，NULL为未评估';
COMMENT ON COLUMN stock.limit_research_event.birth_board_resonance IS 'T0真实关联板块正向Native或Rotation变化，缺完整证据为NULL';
COMMENT ON COLUMN stock.limit_research_event.birth_labels_recorded_at IS '当前复盘标签替换的实际时刻，NULL为未补缺，标签为NON_PIT';

ALTER TABLE stock.limit_stock_day
    ADD COLUMN industry_changed boolean,
    ADD COLUMN concept_changed boolean;
COMMENT ON COLUMN stock.limit_stock_day.industry_changed IS '行业有变化为真，已完整可比且无变化为假，缺成员或状态证据为NULL';
COMMENT ON COLUMN stock.limit_stock_day.concept_changed IS '概念有变化为真，已完整可比且无变化为假，缺成员或状态证据为NULL';
