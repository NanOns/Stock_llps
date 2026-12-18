-- 涨停专题行业/GN板块日级×证券板别市场共性基础聚合事实（唯一窄表）。
-- 仅保存日级基础计数、互斥资格分类、质量与来源快照元数据；
-- 市场基准 N_r/K_r 直接复用 stock.limit_research_coverage_board_day，
-- E_g/excess/lift、近30会话窗口与相邻演化由 Reader 从窄表及有界事实读取计算。

CREATE TABLE stock.limit_board_commonality_day (
    trade_date date NOT NULL REFERENCES stock.limit_research_coverage_day(trade_date) ON DELETE CASCADE,
    board_kind text NOT NULL CHECK (board_kind IN ('INDUSTRY', 'CONCEPT')),
    board_native_id text NOT NULL CHECK (btrim(board_native_id) <> ''),
    security_board text NOT NULL CHECK (security_board IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD', 'UNKNOWN')),
    member_count integer CHECK (member_count >= 0),
    assessable_count integer CHECK (assessable_count >= 0),
    confirmed_roster_count integer CHECK (confirmed_roster_count >= 0),
    confirmed_extra_count integer CHECK (confirmed_extra_count >= 0),
    confirmed_total_count integer CHECK (confirmed_total_count >= 0),
    excluded_st_count integer CHECK (excluded_st_count >= 0),
    not_applicable_count integer CHECK (not_applicable_count >= 0),
    unknown_eligibility_count integer CHECK (unknown_eligibility_count >= 0),
    unknown_st_count integer CHECK (unknown_st_count >= 0),
    missing_raw_or_limit_count integer CHECK (missing_raw_or_limit_count >= 0),
    unknown_limit_count integer CHECK (unknown_limit_count >= 0),
    assessment_status text NOT NULL CHECK (assessment_status IN ('NOT_COMPUTED', 'PARTIAL', 'COMPLETE')),
    source_time_quality text NOT NULL CHECK (source_time_quality IN ('NON_PIT', 'PIT', 'UNKNOWN')),
    snapshot_id bigint NOT NULL REFERENCES stock.tdx_sector_source_snapshots(snapshot_id),
    computed_at timestamptz NOT NULL,
    PRIMARY KEY (trade_date, board_kind, board_native_id, security_board),
    CHECK ((assessable_count IS NULL) = (confirmed_roster_count IS NULL)),
    CHECK (assessable_count IS NULL OR confirmed_roster_count <= assessable_count),
    CHECK (
        security_board <> 'UNKNOWN'
        OR (assessable_count IS NULL AND confirmed_roster_count IS NULL)
    ),
    CHECK (
        security_board = 'UNKNOWN'
        OR confirmed_extra_count IS NULL
        OR confirmed_extra_count = 0
    ),
    CHECK (
        security_board = 'UNKNOWN'
        OR confirmed_roster_count IS NULL
        OR confirmed_total_count = confirmed_roster_count
    ),
    CHECK (
        security_board <> 'UNKNOWN'
        OR confirmed_extra_count IS NULL
        OR confirmed_total_count IS NULL
        OR confirmed_total_count >= confirmed_extra_count
    )
);

CREATE INDEX limit_board_commonality_board_day_idx
    ON stock.limit_board_commonality_day (board_kind, board_native_id, trade_date DESC);

CREATE INDEX limit_board_commonality_day_kind_idx
    ON stock.limit_board_commonality_day (trade_date, board_kind, security_board);

COMMENT ON TABLE stock.limit_board_commonality_day IS '涨停专题行业/GN板块日级×证券板别市场共性基础聚合事实；按三板别与唯一UNKNOWN分母外/未分配桶分区，无同日多版本。';
COMMENT ON COLUMN stock.limit_board_commonality_day.trade_date IS '所覆盖的官方交易会话日，引用当日涨停专题覆盖主表。';
COMMENT ON COLUMN stock.limit_board_commonality_day.board_kind IS 'TDX板块类型：INDUSTRY行业或CONCEPT概念，排除风格与指数组。';
COMMENT ON COLUMN stock.limit_board_commonality_day.board_native_id IS 'TDX板块原生键，与board_kind共同标识板块。';
COMMENT ON COLUMN stock.limit_board_commonality_day.security_board IS '证券板别分层：MAIN_BOARD主板、GEM创业板、STAR_BOARD科创板，或UNKNOWN分母外/未分配统计桶；同一成员每组日仅归入一桶。';
COMMENT ON COLUMN stock.limit_board_commonality_day.member_count IS '当日绑定TDX快照中该板块归属本桶的去重成员数；名录不可枚举时仅UNKNOWN桶可记总成员数，未知时为NULL。';
COMMENT ON COLUMN stock.limit_board_commonality_day.assessable_count IS '名录内同板别可评估成员数n_gr；UNKNOWN桶固定为NULL，名录不可枚举时已知板别亦为NULL。';
COMMENT ON COLUMN stock.limit_board_commonality_day.confirmed_roster_count IS '名录内同板别已确证收盘涨停数k_gr（0<=k_gr<=n_gr）；UNKNOWN桶固定为NULL，名录不可枚举时为NULL。';
COMMENT ON COLUMN stock.limit_board_commonality_day.confirmed_extra_count IS '名录外独立确证涨停数x_g；已知三板别行固定0（名录可枚举时），全部额外确证仅在UNKNOWN桶计一次；名录不可枚举时为NULL。';
COMMENT ON COLUMN stock.limit_board_commonality_day.confirmed_total_count IS '本桶已确证涨停总数；已知三板别行等于confirmed_roster_count，UNKNOWN桶为分母外/未分配确证数（名录不可枚举时承载全组已证确证下界）。';
COMMENT ON COLUMN stock.limit_board_commonality_day.excluded_st_count IS '本桶已证当日ST排除成员数；名录不可枚举时为NULL。';
COMMENT ON COLUMN stock.limit_board_commonality_day.not_applicable_count IS '本桶停牌或无涨跌幅限制等已证不适用成员数；名录不可枚举时为NULL。';
COMMENT ON COLUMN stock.limit_board_commonality_day.unknown_eligibility_count IS '本桶当日上市/板别/类型资格未知成员数；名录不可枚举时为NULL。';
COMMENT ON COLUMN stock.limit_board_commonality_day.unknown_st_count IS '本桶当日ST状态未知成员数；名录不可枚举时为NULL。';
COMMENT ON COLUMN stock.limit_board_commonality_day.missing_raw_or_limit_count IS '本桶缺RAW行情或限价事实成员数；名录不可枚举时为NULL。';
COMMENT ON COLUMN stock.limit_board_commonality_day.unknown_limit_count IS '本桶限价判定未知成员数；名录不可枚举时为NULL。';
COMMENT ON COLUMN stock.limit_board_commonality_day.assessment_status IS '本行聚合判定覆盖状态：COMPLETE完整、PARTIAL部分可证、NOT_COMPUTED未计算。';
COMMENT ON COLUMN stock.limit_board_commonality_day.source_time_quality IS '板块成员与来源时间质量：NON_PIT、PIT或UNKNOWN；TDX回溯快照固定标NON_PIT。';
COMMENT ON COLUMN stock.limit_board_commonality_day.snapshot_id IS '当日R03合法目标日绑定所消费的TDX成员快照ID（溯源元数据，非业务版本键）。';
COMMENT ON COLUMN stock.limit_board_commonality_day.computed_at IS '本次共性基础事实离线生产时间戳（带时区）。';

ALTER TABLE stock.limit_board_commonality_day OWNER TO stock_a;
