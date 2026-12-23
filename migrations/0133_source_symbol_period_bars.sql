-- 个股来源代码级自然周/自然月聚合K线正式持久化表（唯一有效结果，无同键多版本）。
-- 价格OHLC严格绑定显式价格坐标（研究默认FORWARD_ADJUSTED前复权），成交量与成交额严格保持RAW_UNADJUSTED未复权成交事实；
-- 严格区分已闭合周期（calendar_closed=true且coverage_status='COMPLETE'）与未闭合/残缺周期，未闭合或残缺周期不暴露OHLC价格，杜绝未来函数。

CREATE TABLE stock.source_symbol_period_bars (
    period_bar_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    period_kind text NOT NULL CHECK (period_kind IN ('WEEK', 'MONTH')),
    period_key text NOT NULL CHECK (btrim(period_key) <> ''),
    calendar_ordinal integer NOT NULL,
    source_symbol text NOT NULL CHECK (btrim(source_symbol) <> ''),
    price_coordinate text NOT NULL CHECK (price_coordinate IN ('FORWARD_ADJUSTED', 'RAW_UNADJUSTED')),
    calendar_start_session date NOT NULL,
    calendar_end_session date NOT NULL,
    as_of_session date NOT NULL,
    calendar_expected_session_count integer NOT NULL CHECK (calendar_expected_session_count >= 1),
    elapsed_expected_session_count integer NOT NULL CHECK (elapsed_expected_session_count >= 0),
    stored_raw_row_count integer NOT NULL CHECK (stored_raw_row_count >= 0),
    valid_price_bar_count integer NOT NULL CHECK (valid_price_bar_count >= 0),
    suspended_session_count integer NOT NULL CHECK (suspended_session_count >= 0),
    unknown_trade_status_count integer NOT NULL CHECK (unknown_trade_status_count >= 0),
    target_missing_count integer NOT NULL CHECK (target_missing_count >= 0),
    read_failed_count integer NOT NULL CHECK (read_failed_count >= 0),
    invalid_price_count integer NOT NULL CHECK (invalid_price_count >= 0),
    missing_history_count integer NOT NULL CHECK (missing_history_count >= 0),
    window_truncated_session_count integer NOT NULL CHECK (window_truncated_session_count >= 0),
    calendar_closed boolean NOT NULL,
    coverage_status text NOT NULL CHECK (coverage_status IN ('COMPLETE', 'UNFINISHED', 'PARTIAL')),
    reason_codes text[] NOT NULL DEFAULT ARRAY[]::text[],
    open_price numeric(18, 6),
    high_price numeric(18, 6),
    low_price numeric(18, 6),
    close_price numeric(18, 6),
    open_session date,
    high_session date,
    low_session date,
    close_session date,
    raw_volume numeric(24, 4),
    raw_volume_quality text NOT NULL CHECK (raw_volume_quality IN ('OBSERVED', 'UNKNOWN', 'NOT_COMPUTED', 'NOT_APPLICABLE', 'BAD_VALUE')),
    raw_volume_reason text,
    volume_unit_status text,
    raw_amount numeric(24, 4),
    raw_amount_quality text NOT NULL CHECK (raw_amount_quality IN ('OBSERVED', 'UNKNOWN', 'NOT_COMPUTED', 'NOT_APPLICABLE', 'BAD_VALUE')),
    raw_amount_reason text,
    amount_unit_status text,
    source_capture_id bigint,
    time_role text NOT NULL CHECK (time_role IN ('NON_PIT_RETROSPECTIVE', 'PIT')),
    producer_version text NOT NULL CHECK (btrim(producer_version) <> ''),
    computed_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT source_symbol_period_bars_business_uq
        UNIQUE (period_kind, period_key, source_symbol, price_coordinate),
    CHECK (calendar_start_session <= calendar_end_session),
    CHECK (
        (calendar_closed AND coverage_status = 'COMPLETE')
        OR (
            open_price IS NULL
            AND high_price IS NULL
            AND low_price IS NULL
            AND close_price IS NULL
        )
    ),
    CHECK (
        open_price IS NULL
        OR (
            open_price > 0
            AND high_price > 0
            AND low_price > 0
            AND close_price > 0
            AND high_price >= GREATEST(open_price, low_price, close_price)
            AND low_price <= LEAST(open_price, high_price, close_price)
        )
    )
);

CREATE INDEX source_symbol_period_bars_symbol_coord_idx
    ON stock.source_symbol_period_bars (source_symbol, price_coordinate, period_kind, calendar_end_session);

CREATE INDEX source_symbol_period_bars_kind_end_idx
    ON stock.source_symbol_period_bars (period_kind, calendar_end_session, price_coordinate);

COMMENT ON TABLE stock.source_symbol_period_bars IS '个股来源代码级自然周/自然月聚合K线正式持久化表；价格OHLC按price_coordinate严格隔离，量额保持未复权RAW成交事实，无同键多版本。';
COMMENT ON COLUMN stock.source_symbol_period_bars.period_bar_id IS '单列自增主键。';
COMMENT ON COLUMN stock.source_symbol_period_bars.period_kind IS '自然周期类型：WEEK自然周、MONTH自然月。';
COMMENT ON COLUMN stock.source_symbol_period_bars.period_key IS '自然周期唯一键，如2026-W51（ISO周）或2026-12（自然月）。';
COMMENT ON COLUMN stock.source_symbol_period_bars.calendar_ordinal IS '自然周期连续序数，用于校验跨周期相邻性与闭合趋势计算。';
COMMENT ON COLUMN stock.source_symbol_period_bars.source_symbol IS '规范化来源证券代码，如SH.600000、SZ.000001。';
COMMENT ON COLUMN stock.source_symbol_period_bars.price_coordinate IS '价格OHLC坐标：FORWARD_ADJUSTED前复权或RAW_UNADJUSTED未复权；两坐标独立保存，严禁混用。';
COMMENT ON COLUMN stock.source_symbol_period_bars.calendar_start_session IS '该自然周期内首个官方交易会话日。';
COMMENT ON COLUMN stock.source_symbol_period_bars.calendar_end_session IS '该自然周期内最后一个官方交易会话日。';
COMMENT ON COLUMN stock.source_symbol_period_bars.as_of_session IS '本行聚合计算所依据的数据截止官方交易会话日（用于区分已闭合与进行中周期及溯源）。';
COMMENT ON COLUMN stock.source_symbol_period_bars.calendar_expected_session_count IS '该自然周期官方交易日历应含交易会话总数。';
COMMENT ON COLUMN stock.source_symbol_period_bars.elapsed_expected_session_count IS '截至as_of_session该自然周期内已流逝的官方交易会话数。';
COMMENT ON COLUMN stock.source_symbol_period_bars.stored_raw_row_count IS '在stock.source_raw_daily中存在存储行的会话数。';
COMMENT ON COLUMN stock.source_symbol_period_bars.valid_price_bar_count IS '周期内满足TARGET_PRESENT且有效实际交易（非停牌）的OHLC日线数。';
COMMENT ON COLUMN stock.source_symbol_period_bars.suspended_session_count IS '周期内已确证停牌的官方交易会话数（停牌跳过不阻断闭合）。';
COMMENT ON COLUMN stock.source_symbol_period_bars.unknown_trade_status_count IS '周期内交易状态未知的官方交易会话数。';
COMMENT ON COLUMN stock.source_symbol_period_bars.target_missing_count IS '周期内来源标TARGET_MISSING的会话数。';
COMMENT ON COLUMN stock.source_symbol_period_bars.read_failed_count IS '周期内来源标READ_FAILED的会话数。';
COMMENT ON COLUMN stock.source_symbol_period_bars.invalid_price_count IS '周期内价格字段非法或质量非OBSERVED的会话数。';
COMMENT ON COLUMN stock.source_symbol_period_bars.missing_history_count IS '周期内PG缺日线存储行的会话数。';
COMMENT ON COLUMN stock.source_symbol_period_bars.window_truncated_session_count IS '因计算窗口起点截断而未包含的周期前段会话数。';
COMMENT ON COLUMN stock.source_symbol_period_bars.calendar_closed IS '截至as_of_session该自然周期是否已由官方日历完整闭合。';
COMMENT ON COLUMN stock.source_symbol_period_bars.coverage_status IS '周期覆盖状态：COMPLETE完整闭合、UNFINISHED周期未闭合、PARTIAL存在缺口或残缺。';
COMMENT ON COLUMN stock.source_symbol_period_bars.reason_codes IS '覆盖状态与质量原因码数组。';
COMMENT ON COLUMN stock.source_symbol_period_bars.open_price IS '周期开盘价（按price_coordinate坐标；仅COMPLETE已闭合周期非空，单位元）。';
COMMENT ON COLUMN stock.source_symbol_period_bars.high_price IS '周期最高价（按price_coordinate坐标；仅COMPLETE已闭合周期非空，单位元）。';
COMMENT ON COLUMN stock.source_symbol_period_bars.low_price IS '周期最低价（按price_coordinate坐标；仅COMPLETE已闭合周期非空，单位元）。';
COMMENT ON COLUMN stock.source_symbol_period_bars.close_price IS '周期收盘价（按price_coordinate坐标；仅COMPLETE已闭合周期非空，单位元）。';
COMMENT ON COLUMN stock.source_symbol_period_bars.open_session IS '周期开盘价对应的实际交易日。';
COMMENT ON COLUMN stock.source_symbol_period_bars.high_session IS '周期最高价对应的实际交易日。';
COMMENT ON COLUMN stock.source_symbol_period_bars.low_session IS '周期最低价对应的实际交易日。';
COMMENT ON COLUMN stock.source_symbol_period_bars.close_session IS '周期收盘价对应的实际交易日。';
COMMENT ON COLUMN stock.source_symbol_period_bars.raw_volume IS '周期未复权累计成交量（单位股，始终来自RAW事实；未闭合或残缺时为NULL）。';
COMMENT ON COLUMN stock.source_symbol_period_bars.raw_volume_quality IS '周期未复权成交量质量状态：OBSERVED/UNKNOWN/NOT_COMPUTED/NOT_APPLICABLE/BAD_VALUE。';
COMMENT ON COLUMN stock.source_symbol_period_bars.raw_volume_reason IS '周期成交量不可观测或未计算时的原因码。';
COMMENT ON COLUMN stock.source_symbol_period_bars.volume_unit_status IS '成交量单位核验状态（如SHARES_VERIFIED或UNKNOWN）。';
COMMENT ON COLUMN stock.source_symbol_period_bars.raw_amount IS '周期未复权累计成交额（单位元，始终来自RAW事实；未闭合或残缺时为NULL）。';
COMMENT ON COLUMN stock.source_symbol_period_bars.raw_amount_quality IS '周期未复权成交额质量状态：OBSERVED/UNKNOWN/NOT_COMPUTED/NOT_APPLICABLE/BAD_VALUE。';
COMMENT ON COLUMN stock.source_symbol_period_bars.raw_amount_reason IS '周期成交额不可观测或未计算时的原因码。';
COMMENT ON COLUMN stock.source_symbol_period_bars.amount_unit_status IS '成交额单位核验状态（如CNY_VERIFIED或UNKNOWN）。';
COMMENT ON COLUMN stock.source_symbol_period_bars.source_capture_id IS '单一来源捕获ID溯源元数据（跨捕获连续可比时为NULL，非业务版本键）。';
COMMENT ON COLUMN stock.source_symbol_period_bars.time_role IS '时间角色：NON_PIT_RETROSPECTIVE后验回溯或PIT。';
COMMENT ON COLUMN stock.source_symbol_period_bars.producer_version IS '周期聚合生产者合同版本标识。';
COMMENT ON COLUMN stock.source_symbol_period_bars.computed_at IS '本次聚合落库时间戳（带时区）。';

ALTER TABLE stock.source_symbol_period_bars OWNER TO stock_a;
