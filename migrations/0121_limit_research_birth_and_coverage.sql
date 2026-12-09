-- 涨停专题覆盖及出生事实。

CREATE TABLE stock.limit_research_coverage_day (
    trade_date date PRIMARY KEY,
    directory_capture_id bigint REFERENCES stock.source_captures(capture_id),
    stock_basic_capture_id bigint REFERENCES stock.source_captures(capture_id),
    directory_status text NOT NULL CHECK (directory_status IN ('NOT_COMPUTED', 'PARTIAL', 'RECONCILED')),
    assessment_status text NOT NULL CHECK (assessment_status IN ('NOT_COMPUTED', 'PARTIAL', 'COMPLETE')),
    source_scope_quality text NOT NULL CHECK (source_scope_quality IN ('NON_PIT', 'PIT', 'UNKNOWN')),
    roster_total integer CHECK (roster_total >= 0),
    target_board integer CHECK (target_board >= 0),
    excluded_bj integer CHECK (excluded_bj >= 0),
    outside_scope integer CHECK (outside_scope >= 0),
    unknown_eligibility integer CHECK (unknown_eligibility >= 0),
    excluded_st integer CHECK (excluded_st >= 0),
    unknown_st integer CHECK (unknown_st >= 0),
    non_st_candidates integer CHECK (non_st_candidates >= 0),
    not_applicable integer CHECK (not_applicable >= 0),
    missing_raw_or_limit integer CHECK (missing_raw_or_limit >= 0),
    unknown_limit integer CHECK (unknown_limit >= 0),
    assessable integer CHECK (assessable >= 0),
    close_limit_up integer CHECK (close_limit_up >= 0),
    close_not_limit_up integer CHECK (close_not_limit_up >= 0),
    touched_not_closed integer CHECK (touched_not_closed >= 0),
    confirmed_outside_roster integer CHECK (confirmed_outside_roster >= 0),
    confirmed_total integer NOT NULL CHECK (confirmed_total >= 0),
    computed_at timestamptz NOT NULL,
    needs_refresh boolean NOT NULL DEFAULT FALSE,
    CHECK ((target_board IS NULL) = (roster_total IS NULL)
       AND (excluded_bj IS NULL) = (roster_total IS NULL)
       AND (outside_scope IS NULL) = (roster_total IS NULL)
       AND (unknown_eligibility IS NULL) = (roster_total IS NULL)
       AND (excluded_st IS NULL) = (roster_total IS NULL)
       AND (unknown_st IS NULL) = (roster_total IS NULL)
       AND (non_st_candidates IS NULL) = (roster_total IS NULL)
       AND (not_applicable IS NULL) = (roster_total IS NULL)
       AND (missing_raw_or_limit IS NULL) = (roster_total IS NULL)
       AND (unknown_limit IS NULL) = (roster_total IS NULL)
       AND (assessable IS NULL) = (roster_total IS NULL)
       AND (close_limit_up IS NULL) = (roster_total IS NULL)
       AND (close_not_limit_up IS NULL) = (roster_total IS NULL)
       AND (touched_not_closed IS NULL) = (roster_total IS NULL)),
    CHECK ((roster_total IS NULL) = (directory_status = 'NOT_COMPUTED')),
    CHECK ((confirmed_outside_roster IS NULL) = (roster_total IS NULL)),
    CHECK (roster_total IS NULL OR confirmed_total = close_limit_up + confirmed_outside_roster),
    CHECK (assessment_status <> 'COMPLETE' OR
        (directory_status = 'RECONCILED'
         AND unknown_eligibility + unknown_st + missing_raw_or_limit + unknown_limit = 0)),
    CHECK (roster_total = target_board + excluded_bj + outside_scope + unknown_eligibility),
    CHECK (target_board = excluded_st + unknown_st + non_st_candidates),
    CHECK (non_st_candidates = not_applicable + missing_raw_or_limit + unknown_limit + assessable),
    CHECK (assessable = close_limit_up + close_not_limit_up),
    CHECK (touched_not_closed <= close_not_limit_up)
);
COMMENT ON TABLE stock.limit_research_coverage_day IS '涨停专题来源名录守恒及判定覆盖日事实';
COMMENT ON COLUMN stock.limit_research_coverage_day.trade_date IS '所覆盖的官方交易会话日';
COMMENT ON COLUMN stock.limit_research_coverage_day.directory_capture_id IS '明确选定日期名录捕获，缺证为NULL';
COMMENT ON COLUMN stock.limit_research_coverage_day.stock_basic_capture_id IS '明确选定证券资料捕获，缺证为NULL';
COMMENT ON COLUMN stock.limit_research_coverage_day.directory_status IS '名录键对账状态，未枚举、部分或已对账';
COMMENT ON COLUMN stock.limit_research_coverage_day.assessment_status IS '涨停真假判定覆盖状态，未计算、部分或完整';
COMMENT ON COLUMN stock.limit_research_coverage_day.source_scope_quality IS '来源总体时间质量，与覆盖状态独立';
COMMENT ON COLUMN stock.limit_research_coverage_day.roster_total IS '名录内去重来源代码数，无法枚举名录为NULL';
COMMENT ON COLUMN stock.limit_research_coverage_day.target_board IS '已证目标板别及当日上市资格的股票数，无法枚举名录为NULL';
COMMENT ON COLUMN stock.limit_research_coverage_day.excluded_bj IS '已证北交所排除数，无法枚举名录为NULL';
COMMENT ON COLUMN stock.limit_research_coverage_day.outside_scope IS '其他已证不适用证券数，无法枚举名录为NULL';
COMMENT ON COLUMN stock.limit_research_coverage_day.unknown_eligibility IS '当日资格未知数，无法枚举名录为NULL';
COMMENT ON COLUMN stock.limit_research_coverage_day.excluded_st IS '已证当日ST排除数，无法枚举名录为NULL';
COMMENT ON COLUMN stock.limit_research_coverage_day.unknown_st IS '当日ST未知数，无法枚举名录为NULL';
COMMENT ON COLUMN stock.limit_research_coverage_day.non_st_candidates IS '已证非ST的目标股票数，无法枚举名录为NULL';
COMMENT ON COLUMN stock.limit_research_coverage_day.not_applicable IS '停牌或无价格限制等已证不适用数，无法枚举名录为NULL';
COMMENT ON COLUMN stock.limit_research_coverage_day.missing_raw_or_limit IS '缺原始行情或限价事实数，无法枚举名录为NULL';
COMMENT ON COLUMN stock.limit_research_coverage_day.unknown_limit IS '限价判定未知数，无法枚举名录为NULL';
COMMENT ON COLUMN stock.limit_research_coverage_day.assessable IS '已得出收盘涨停真假的证券数，无法枚举名录为NULL';
COMMENT ON COLUMN stock.limit_research_coverage_day.close_limit_up IS '已确认收盘涨停数，无法枚举名录为NULL';
COMMENT ON COLUMN stock.limit_research_coverage_day.close_not_limit_up IS '已确认收盘非涨停数，无法枚举名录为NULL';
COMMENT ON COLUMN stock.limit_research_coverage_day.touched_not_closed IS '非涨停集合内触板未封数，无法枚举名录为NULL';
COMMENT ON COLUMN stock.limit_research_coverage_day.confirmed_outside_roster IS '名录外由独立证据确认的T0数；名录不可枚举时为空';
COMMENT ON COLUMN stock.limit_research_coverage_day.confirmed_total IS '名录内外去重确认的T0总数';
COMMENT ON COLUMN stock.limit_research_coverage_day.computed_at IS '此次覆盖离线生产时间';
COMMENT ON COLUMN stock.limit_research_coverage_day.needs_refresh IS '已发生关联输入更正，真的时候必须重新判定再读取';

CREATE TABLE stock.limit_research_coverage_board_day (
    trade_date date NOT NULL REFERENCES stock.limit_research_coverage_day(trade_date) ON DELETE CASCADE,
    board text NOT NULL CHECK (board IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD')),
    target_board integer NOT NULL CHECK (target_board >= 0),
    excluded_st integer NOT NULL CHECK (excluded_st >= 0),
    unknown_st integer NOT NULL CHECK (unknown_st >= 0),
    non_st_candidates integer NOT NULL CHECK (non_st_candidates >= 0),
    not_applicable integer NOT NULL CHECK (not_applicable >= 0),
    missing_raw_or_limit integer NOT NULL CHECK (missing_raw_or_limit >= 0),
    unknown_limit integer NOT NULL CHECK (unknown_limit >= 0),
    assessable integer NOT NULL CHECK (assessable >= 0),
    close_limit_up integer NOT NULL CHECK (close_limit_up >= 0),
    close_not_limit_up integer NOT NULL CHECK (close_not_limit_up >= 0),
    touched_not_closed integer NOT NULL CHECK (touched_not_closed >= 0),
    PRIMARY KEY (trade_date, board),
    CHECK (target_board = excluded_st + unknown_st + non_st_candidates),
    CHECK (non_st_candidates = not_applicable + missing_raw_or_limit + unknown_limit + assessable),
    CHECK (assessable = close_limit_up + close_not_limit_up),
    CHECK (touched_not_closed <= close_not_limit_up)
);
COMMENT ON TABLE stock.limit_research_coverage_board_day IS '确证板别内的涨停专题判定覆盖';
COMMENT ON COLUMN stock.limit_research_coverage_board_day.trade_date IS '所覆盖的官方交易会话日';
COMMENT ON COLUMN stock.limit_research_coverage_board_day.board IS '主板、创业板、科创板之一';
COMMENT ON COLUMN stock.limit_research_coverage_board_day.target_board IS '已证目标板别及当日上市资格的股票数';
COMMENT ON COLUMN stock.limit_research_coverage_board_day.excluded_st IS '已证当日ST排除数';
COMMENT ON COLUMN stock.limit_research_coverage_board_day.unknown_st IS '当日ST未知数';
COMMENT ON COLUMN stock.limit_research_coverage_board_day.non_st_candidates IS '已证非ST的目标股票数';
COMMENT ON COLUMN stock.limit_research_coverage_board_day.not_applicable IS '停牌或无价格限制等已证不适用数';
COMMENT ON COLUMN stock.limit_research_coverage_board_day.missing_raw_or_limit IS '缺原始行情或限价事实数';
COMMENT ON COLUMN stock.limit_research_coverage_board_day.unknown_limit IS '限价判定未知数';
COMMENT ON COLUMN stock.limit_research_coverage_board_day.assessable IS '已得出收盘涨停真假的证券数';
COMMENT ON COLUMN stock.limit_research_coverage_board_day.close_limit_up IS '已确认收盘涨停数';
COMMENT ON COLUMN stock.limit_research_coverage_board_day.close_not_limit_up IS '已确认收盘非涨停数';
COMMENT ON COLUMN stock.limit_research_coverage_board_day.touched_not_closed IS '非涨停集合内触板未封数';

CREATE TABLE stock.limit_research_event (
    limit_event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_symbol text NOT NULL,
    t0_session date NOT NULL REFERENCES stock.limit_research_coverage_day(trade_date),
    board_at_t0 text NOT NULL CHECK (board_at_t0 IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD')),
    outside_roster boolean,
    currently_confirmed boolean NOT NULL,
    withdrawn boolean NOT NULL DEFAULT FALSE CHECK (NOT withdrawn OR NOT currently_confirmed),
    raw_source_capture_id bigint NOT NULL REFERENCES stock.source_captures(capture_id),
    raw_limit_price numeric NOT NULL CHECK (raw_limit_price > 0),
    raw_t0_close numeric NOT NULL CHECK (raw_t0_close > 0),
    first_recorded_at timestamptz NOT NULL,
    evidence_changed_at timestamptz NOT NULL CHECK (evidence_changed_at >= first_recorded_at),
    t0_evidence_quality text NOT NULL,
    identity_quality text NOT NULL,
    identity_reason text,
    listing_start date CHECK (listing_start <= t0_session),
    t0_streak_lower_bound integer CHECK (t0_streak_lower_bound >= 1),
    t0_streak_exact integer CHECK (t0_streak_exact >= 1),
    t0_one_word text NOT NULL CHECK (t0_one_word IN ('TRUE', 'FALSE', 'UNKNOWN')),
    pre_ret5 numeric,
    pre_ret10 numeric,
    pre_ret20 numeric,
    pre_ret30 numeric,
    pre_position20 numeric CHECK (pre_position20 BETWEEN 0 AND 1),
    pre_position20_quality text NOT NULL DEFAULT 'UNKNOWN',
    pre_highest_close20 numeric CHECK (pre_highest_close20 > 0),
    t0_amount_ratio20 numeric CHECK (t0_amount_ratio20 >= 0),
    t0_amount_ratio20_quality text NOT NULL DEFAULT 'UNKNOWN',
    profile_window_start date CHECK (profile_window_start < t0_session),
    profile_window_end date CHECK (profile_window_end < t0_session),
    early_discovery_session date CHECK (early_discovery_session < t0_session),
    early_discovery_age smallint CHECK (early_discovery_age BETWEEN 1 AND 30),
    early_discovery_quality text NOT NULL DEFAULT 'NOT_COMPUTED'
        CHECK (early_discovery_quality IN ('OBSERVED', 'NO_HIT', 'RETROSPECTIVE_MATCH', 'NOT_COMPUTED')),
    UNIQUE (source_symbol, t0_session),
    CHECK (profile_window_start <= profile_window_end),
    CHECK ((profile_window_start IS NULL) = (profile_window_end IS NULL)),
    CHECK (t0_streak_exact IS NULL OR
        (t0_streak_lower_bound IS NOT NULL AND t0_streak_exact >= t0_streak_lower_bound))
);
CREATE INDEX limit_research_event_day_cursor_idx
    ON stock.limit_research_event (t0_session, limit_event_id);
COMMENT ON TABLE stock.limit_research_event IS '每次已证收盘涨停独立研究样本';
COMMENT ON COLUMN stock.limit_research_event.limit_event_id IS '稳定内部数字样本标识';
COMMENT ON COLUMN stock.limit_research_event.source_symbol IS '已证当日 BaoStock 来源代码';
COMMENT ON COLUMN stock.limit_research_event.t0_session IS '样本出生官方交易日';
COMMENT ON COLUMN stock.limit_research_event.board_at_t0 IS '出生时的目标板别';
COMMENT ON COLUMN stock.limit_research_event.outside_roster IS '真表示名录外独立确证，假表示名录内，名录不可枚举时为空';
COMMENT ON COLUMN stock.limit_research_event.currently_confirmed IS '本次重核仍能确认该样本，假表示当前缺证但保留此前记录';
COMMENT ON COLUMN stock.limit_research_event.withdrawn IS '已有合法证据推翻出生资格或涨停判定；与暂时缺证分开';
COMMENT ON COLUMN stock.limit_research_event.raw_source_capture_id IS '出生原始未复权证据捕获';
COMMENT ON COLUMN stock.limit_research_event.raw_limit_price IS '正式限价事实的涨停价，元';
COMMENT ON COLUMN stock.limit_research_event.raw_t0_close IS '原始未复权收盘价，元';
COMMENT ON COLUMN stock.limit_research_event.first_recorded_at IS '应用首次登记真实时刻';
COMMENT ON COLUMN stock.limit_research_event.evidence_changed_at IS '当前出生证据最后实质修订时刻，供历史可还原判定及归因复查';
COMMENT ON COLUMN stock.limit_research_event.t0_evidence_quality IS '出生事实的数据时间和证据质量';
COMMENT ON COLUMN stock.limit_research_event.identity_quality IS '跨期稳定身份与上市段连续性质量';
COMMENT ON COLUMN stock.limit_research_event.identity_reason IS '身份降级原因，无原因时NULL';
COMMENT ON COLUMN stock.limit_research_event.listing_start IS '有证上市段起日，缺证为NULL';
COMMENT ON COLUMN stock.limit_research_event.t0_streak_lower_bound IS '现役梯队连板已证下界，未知为NULL';
COMMENT ON COLUMN stock.limit_research_event.t0_streak_exact IS '现役梯队确切连板数，左截断或未知为NULL';
COMMENT ON COLUMN stock.limit_research_event.t0_one_word IS '现役限价事实的一字涨停三态';
COMMENT ON COLUMN stock.limit_research_event.pre_ret5 IS 'T0之前一会话对准确前5会话的QFQ收益比例，缺证为NULL';
COMMENT ON COLUMN stock.limit_research_event.pre_ret10 IS 'T0之前一会话对准确前10会话的QFQ收益比例，缺证为NULL';
COMMENT ON COLUMN stock.limit_research_event.pre_ret20 IS 'T0之前一会话对准确前20会话的QFQ收益比例，缺证为NULL';
COMMENT ON COLUMN stock.limit_research_event.pre_ret30 IS 'T0之前一会话对准确前30会话的QFQ收益比例，缺证为NULL';
COMMENT ON COLUMN stock.limit_research_event.pre_position20 IS 'T0前20会话QFQ真实高低区间中的前收位置，比例，缺证或区间无宽度为NULL';
COMMENT ON COLUMN stock.limit_research_event.pre_position20_quality IS '位置的独立质量，NON_PIT为合法后验，UNKNOWN为缺证，NOT_APPLICABLE为区间无宽度';
COMMENT ON COLUMN stock.limit_research_event.pre_highest_close20 IS 'T0前20个官方会话内前复权最高实际收盘价，元，缺任何必要收盘证据为NULL';
COMMENT ON COLUMN stock.limit_research_event.profile_window_start IS '出生前画像实际检查的首个官方会话，无窗口为NULL';
COMMENT ON COLUMN stock.limit_research_event.profile_window_end IS '出生前画像实际检查的最后官方会话，无窗口为NULL';
COMMENT ON COLUMN stock.limit_research_event.early_discovery_session IS '窗口内最早有证的原系统观察日，缺证为NULL';
COMMENT ON COLUMN stock.limit_research_event.early_discovery_age IS '原系统观察日到T0的官方会话差，缺证为NULL';
COMMENT ON COLUMN stock.limit_research_event.early_discovery_quality IS '真实提前命中、规则覆盖齐全且无命中、仅后验匹配或无法评估';
COMMENT ON COLUMN stock.limit_research_event.t0_amount_ratio20 IS 'RAW3当日原生成交额除以前20个有证实际成交额均值，历史不足或分母非法为NULL';
COMMENT ON COLUMN stock.limit_research_event.t0_amount_ratio20_quality IS '原生成交额比的观察质量，不代表绝对金额已核证';
