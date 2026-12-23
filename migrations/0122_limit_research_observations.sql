CREATE TABLE stock.limit_tracking_day (
    trade_date date PRIMARY KEY,
    window_start date NOT NULL CHECK (window_start <= trade_date),
    observed_sessions smallint NOT NULL CHECK (observed_sessions BETWEEN 0 AND 31),
    active_stock_count integer NOT NULL CHECK (active_stock_count >= 0),
    unresolved_event_count integer NOT NULL CHECK (unresolved_event_count >= 0),
    computed_at timestamptz NOT NULL,
    needs_refresh boolean NOT NULL DEFAULT FALSE
);
COMMENT ON TABLE stock.limit_tracking_day IS '涨停追踪池每个观察日的覆盖与身份缺口摘要，保留已评价空池';
COMMENT ON COLUMN stock.limit_tracking_day.trade_date IS '官方观察会话日';
COMMENT ON COLUMN stock.limit_tracking_day.window_start IS '此次活动集合检查的第一个官方会话，包含起点';
COMMENT ON COLUMN stock.limit_tracking_day.observed_sessions IS '活动窗口中涨停判定覆盖完整的官方会话数，最多31';
COMMENT ON COLUMN stock.limit_tracking_day.active_stock_count IS '可归入已证上市段的去重活跃证券数';
COMMENT ON COLUMN stock.limit_tracking_day.unresolved_event_count IS '身份缺证或已证断裂的独立活动样本数';
COMMENT ON COLUMN stock.limit_tracking_day.computed_at IS '本次离线生产的真实时间';
COMMENT ON COLUMN stock.limit_tracking_day.needs_refresh IS '存在真实输入修订，重新生产前观察结果待补';

CREATE TABLE stock.limit_event_observation (
    limit_event_id bigint NOT NULL REFERENCES stock.limit_research_event(limit_event_id) ON DELETE CASCADE,
    trade_date date NOT NULL,
    current_symbol text,
    age smallint NOT NULL CHECK (age BETWEEN 0 AND 30),
    identity_state text NOT NULL CHECK (identity_state IN ('AT_BIRTH', 'CONTINUOUS', 'UNKNOWN', 'DISCONTINUOUS')),
    restart_anchor_id bigint,
    restart_pullback_session date,
    PRIMARY KEY (limit_event_id, trade_date),
    CHECK ((current_symbol IS NOT NULL) = (identity_state IN ('AT_BIRTH', 'CONTINUOUS'))),
    CHECK ((restart_anchor_id IS NULL) = (restart_pullback_session IS NULL)),
    CHECK (restart_pullback_session IS NULL OR restart_pullback_session < trade_date)
);
COMMENT ON TABLE stock.limit_event_observation IS '各独立涨停样本的观察日成员关系，不复制个股每日价格';
COMMENT ON COLUMN stock.limit_event_observation.limit_event_id IS '对应每次独立出生样本';
COMMENT ON COLUMN stock.limit_event_observation.trade_date IS '官方观察日';
COMMENT ON COLUMN stock.limit_event_observation.current_symbol IS '已证同主体当前来源代码，缺证或断裂为NULL';
COMMENT ON COLUMN stock.limit_event_observation.age IS '自出生起的官方会话数，出生为0';
COMMENT ON COLUMN stock.limit_event_observation.identity_state IS '出生当日、连续已证、未知或已证断裂';
COMMENT ON COLUMN stock.limit_event_observation.restart_anchor_id IS '本独立T0的回踩与恢复同一D1锚的来源ID，未证为NULL';
COMMENT ON COLUMN stock.limit_event_observation.restart_pullback_session IS '该T0出生后且恢复前、有完整同锚链证明的回踩日，未证为NULL';

CREATE TABLE stock.limit_stock_day (
    source_symbol text NOT NULL,
    trade_date date NOT NULL,
    previous_session date CHECK (previous_session < trade_date),
    latest_t0_event_id bigint NOT NULL REFERENCES stock.limit_research_event(limit_event_id) ON DELETE CASCADE,
    earliest_active_t0_session date NOT NULL,
    latest_t0_session date NOT NULL,
    active_event_count integer NOT NULL CHECK (active_event_count > 0),
    age_latest smallint NOT NULL CHECK (age_latest BETWEEN 0 AND 30),
    age_oldest smallint NOT NULL CHECK (age_oldest BETWEEN age_latest AND 30),
    day_return numeric,
    day_return_quality text NOT NULL,
    latest_t0_return numeric,
    latest_t0_return_quality text NOT NULL,
    close_limit_up text NOT NULL CHECK (close_limit_up IN ('TRUE', 'FALSE', 'NA', 'UNKNOWN')),
    close_limit_down text NOT NULL CHECK (close_limit_down IN ('TRUE', 'FALSE', 'NA', 'UNKNOWN')),
    touched_limit_up text NOT NULL CHECK (touched_limit_up IN ('TRUE', 'FALSE', 'NA', 'UNKNOWN')),
    change_kinds text[] NOT NULL CHECK (
        change_kinds <@ ARRAY['NEW_LIMIT', 'RE_LIMIT', 'TOUCH_NOT_CLOSE', 'LIMIT_DOWN',
            'STRUCTURE_BREAK', 'RECOVERY', 'PULLBACK', 'RESTART_CANDIDATE', 'PLATFORM_BREAKOUT',
            'RPS_IMPROVE', 'RPS_WEAKEN', 'RISK_WORSENED', 'RISK_IMPROVED',
            'PRIMARY_EPISODE_INVALIDATED']::text[]
    ),
    computed_at timestamptz NOT NULL,
    PRIMARY KEY (source_symbol, trade_date),
    CHECK (earliest_active_t0_session <= latest_t0_session AND latest_t0_session <= trade_date)
);
COMMENT ON TABLE stock.limit_stock_day IS '涨停追踪池的共享个股日观察';
COMMENT ON COLUMN stock.limit_stock_day.source_symbol IS '观察日已证主体有效来源代码';
COMMENT ON COLUMN stock.limit_stock_day.trade_date IS '官方观察交易日';
COMMENT ON COLUMN stock.limit_stock_day.previous_session IS '单日收益绑定的前一官方会话，上市边界或缺证时为NULL';
COMMENT ON COLUMN stock.limit_stock_day.latest_t0_event_id IS '最新活动样本标识，累计收益对应的实际出生分母';
COMMENT ON COLUMN stock.limit_stock_day.earliest_active_t0_session IS '已证同主体最早活动样本日期';
COMMENT ON COLUMN stock.limit_stock_day.latest_t0_session IS '已证同主体最新活动样本日期';
COMMENT ON COLUMN stock.limit_stock_day.active_event_count IS '该主体仍处观察期的独立样本数';
COMMENT ON COLUMN stock.limit_stock_day.age_latest IS '距离最新T0的官方会话数';
COMMENT ON COLUMN stock.limit_stock_day.age_oldest IS '距离最早活动T0的官方会话数';
COMMENT ON COLUMN stock.limit_stock_day.day_return IS '同坐标收盘单日收益比例，NULL表示端点或身份缺证';
COMMENT ON COLUMN stock.limit_stock_day.day_return_quality IS '单日收益独立质量';
COMMENT ON COLUMN stock.limit_stock_day.latest_t0_return IS '相对最新T0的累计收盘收益比例，NULL表示缺证';
COMMENT ON COLUMN stock.limit_stock_day.latest_t0_return_quality IS '相对最新T0收益独立质量';
COMMENT ON COLUMN stock.limit_stock_day.close_limit_up IS '现役收盘涨停三态及不适用';
COMMENT ON COLUMN stock.limit_stock_day.close_limit_down IS '现役收盘跌停三态及不适用';
COMMENT ON COLUMN stock.limit_stock_day.touched_limit_up IS '现役触板三态及不适用';
COMMENT ON COLUMN stock.limit_stock_day.change_kinds IS '根据现役限价和活动样本证明的离线变化类别，空数组表示无已证变化';
COMMENT ON COLUMN stock.limit_stock_day.computed_at IS '真实离线生产时刻';

CREATE INDEX limit_event_observation_day_idx ON stock.limit_event_observation (trade_date, current_symbol, limit_event_id);

CREATE INDEX limit_stock_day_t0_idx ON stock.limit_stock_day (latest_t0_event_id);

CREATE INDEX limit_stock_day_date_idx ON stock.limit_stock_day (trade_date, source_symbol);
