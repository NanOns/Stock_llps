-- Auto AI研究单研究自然日（北京时间）唯一有限准入事实表（仅交源码，按授权前向应用）。
-- 用途：在AI深度研究执行之前持久化当日唯一准入范围，区分「尚未开始」与「合法零入选」，
-- 保证跨分页、切换游标/NEW/BACKLOG、查询历史日期、重复运行及进程重启均读同一准入集合，
-- 失败或未提交仍占用原名额，且不为未入选股票建立永久待查行。

CREATE TABLE stock.auto_research_admission_day (
    research_date date PRIMARY KEY,
    market_session date,
    analysis_cutoff timestamptz NOT NULL,
    admitted_at timestamptz NOT NULL CHECK (admitted_at >= analysis_cutoff),
    budget_market_overview_max integer NOT NULL CHECK (budget_market_overview_max > 0),
    budget_themes_max integer NOT NULL CHECK (budget_themes_max > 0),
    budget_stocks_per_theme_max integer NOT NULL CHECK (budget_stocks_per_theme_max > 0),
    budget_independent_stocks_max integer NOT NULL CHECK (budget_independent_stocks_max > 0),
    budget_total_stocks_max integer NOT NULL CHECK (budget_total_stocks_max > 0),
    budget_historical_review_max integer NOT NULL CHECK (budget_historical_review_max > 0),
    market_overview_admitted boolean NOT NULL DEFAULT FALSE,
    market_overview_status text NOT NULL DEFAULT 'NOT_SELECTED'
        CHECK (market_overview_status IN ('NOT_SELECTED', 'SELECTED_PENDING', 'PARTIAL', 'FAILED', 'REVIEWED')),
    market_overview_summary text,
    market_overview_submitted_at timestamptz,
    confirmed_t0_total integer NOT NULL DEFAULT 0 CHECK (confirmed_t0_total >= 0),
    CHECK (market_overview_admitted OR market_overview_status = 'NOT_SELECTED'),
    CHECK (market_overview_submitted_at IS NULL OR market_overview_submitted_at >= analysis_cutoff)
);

COMMENT ON TABLE stock.auto_research_admission_day IS 'Auto AI研究单研究自然日（北京时间）唯一有限准入主事实与市场复盘状态';
COMMENT ON COLUMN stock.auto_research_admission_day.research_date IS '服务端北京时间研究自然日（唯一业务键，不受查询旧日重置）';
COMMENT ON COLUMN stock.auto_research_admission_day.market_session IS '准入时真实可用官方行情锚，未就绪为NULL';
COMMENT ON COLUMN stock.auto_research_admission_day.analysis_cutoff IS '建立当日准入时的应用真实截止时钟';
COMMENT ON COLUMN stock.auto_research_admission_day.admitted_at IS '当日准入落库时钟';
COMMENT ON COLUMN stock.auto_research_admission_day.budget_market_overview_max IS '准入时生效的市场整体复盘硬上限（份）';
COMMENT ON COLUMN stock.auto_research_admission_day.budget_themes_max IS '准入时生效的主线/主题硬上限（条）';
COMMENT ON COLUMN stock.auto_research_admission_day.budget_stocks_per_theme_max IS '准入时生效的单主线代表股硬上限（只）';
COMMENT ON COLUMN stock.auto_research_admission_day.budget_independent_stocks_max IS '准入时生效的主线外独立催化股硬上限（只）';
COMMENT ON COLUMN stock.auto_research_admission_day.budget_total_stocks_max IS '准入时生效的两菜单共享去重深研股票总额硬上限（只）';
COMMENT ON COLUMN stock.auto_research_admission_day.budget_historical_review_max IS '准入时生效的历史重点复核硬上限（个，计入对应主题/个股总额）';
COMMENT ON COLUMN stock.auto_research_admission_day.market_overview_admitted IS '当日是否准入市场整体深度复盘（最多1份）';
COMMENT ON COLUMN stock.auto_research_admission_day.market_overview_status IS '市场整体深度复盘状态：NOT_SELECTED/SELECTED_PENDING/PARTIAL/FAILED/REVIEWED';
COMMENT ON COLUMN stock.auto_research_admission_day.market_overview_summary IS '已提交的市场整体深度复盘摘要，未提交为NULL';
COMMENT ON COLUMN stock.auto_research_admission_day.market_overview_submitted_at IS '市场整体深度复盘最新提交时钟，未提交为NULL';
COMMENT ON COLUMN stock.auto_research_admission_day.confirmed_t0_total IS '准入时对应市场锚的全量确证涨停事件数（溯源参考）';

CREATE TABLE stock.auto_research_admission_theme (
    research_date date NOT NULL REFERENCES stock.auto_research_admission_day(research_date) ON DELETE CASCADE,
    theme_key text NOT NULL,
    theme_id bigint REFERENCES stock.catalyst_theme(theme_id),
    theme_name text NOT NULL,
    candidate_kind text NOT NULL CHECK (candidate_kind IN ('EXISTING_THEME', 'BOARD_CLUSTER', 'MARKET_CANDIDATE')),
    board_kind text CHECK (board_kind IN ('INDUSTRY', 'CONCEPT')),
    board_native_id text,
    is_historical_review boolean NOT NULL DEFAULT FALSE,
    admitted_at timestamptz NOT NULL,
    PRIMARY KEY (research_date, theme_key),
    CHECK ((board_kind IS NULL) = (board_native_id IS NULL))
);

CREATE UNIQUE INDEX auto_research_admission_theme_id_uq
    ON stock.auto_research_admission_theme (research_date, theme_id)
    WHERE theme_id IS NOT NULL;

COMMENT ON TABLE stock.auto_research_admission_theme IS 'Auto AI研究当日已准入主线/主题清单（同日唯一，不删除替换）';
COMMENT ON COLUMN stock.auto_research_admission_theme.research_date IS '所属北京时间研究自然日';
COMMENT ON COLUMN stock.auto_research_admission_theme.theme_key IS '当日准入主线稳定业务键（THEME:<id>/BOARD:<kind>:<id>/CANDIDATE:<slug>）';
COMMENT ON COLUMN stock.auto_research_admission_theme.theme_id IS '关联已登记主题数字键，新候选尚未落库前为NULL，提交绑定后回填';
COMMENT ON COLUMN stock.auto_research_admission_theme.theme_name IS '主线或候选板块名称';
COMMENT ON COLUMN stock.auto_research_admission_theme.candidate_kind IS '主线候选来源类别：EXISTING_THEME/BOARD_CLUSTER/MARKET_CANDIDATE';
COMMENT ON COLUMN stock.auto_research_admission_theme.board_kind IS '关联TDX板块类别（INDUSTRY/CONCEPT），无则NULL';
COMMENT ON COLUMN stock.auto_research_admission_theme.board_native_id IS '关联TDX板块原生标识，无则NULL';
COMMENT ON COLUMN stock.auto_research_admission_theme.is_historical_review IS '是否属于历史重点复核主题（计入历史与主题双上限）';
COMMENT ON COLUMN stock.auto_research_admission_theme.admitted_at IS '该主题进入当日准入集合的时钟';

CREATE TABLE stock.auto_research_admission_stock (
    research_date date NOT NULL REFERENCES stock.auto_research_admission_day(research_date) ON DELETE CASCADE,
    source_symbol text NOT NULL,
    listing_start date,
    listing_start_key text NOT NULL DEFAULT '',
    admission_role text NOT NULL CHECK (admission_role IN ('THEME_REP', 'INDEPENDENT', 'HISTORICAL_STOCK')),
    is_historical_review boolean NOT NULL DEFAULT FALSE,
    primary_limit_event_id bigint REFERENCES stock.limit_research_event(limit_event_id),
    admitted_at timestamptz NOT NULL,
    PRIMARY KEY (research_date, source_symbol, listing_start_key),
    CHECK (listing_start_key = COALESCE(listing_start::text, ''))
);

CREATE INDEX auto_research_admission_stock_event_idx
    ON stock.auto_research_admission_stock (research_date, primary_limit_event_id)
    WHERE primary_limit_event_id IS NOT NULL;

COMMENT ON TABLE stock.auto_research_admission_stock IS 'Auto AI研究当日已准入深研个股清单（按证券+上市段去重，两菜单共享）';
COMMENT ON COLUMN stock.auto_research_admission_stock.research_date IS '所属北京时间研究自然日';
COMMENT ON COLUMN stock.auto_research_admission_stock.source_symbol IS '规范BaoStock来源证券代码';
COMMENT ON COLUMN stock.auto_research_admission_stock.listing_start IS '已证上市段起点，缺证为NULL';
COMMENT ON COLUMN stock.auto_research_admission_stock.listing_start_key IS '上市段起点非空键（空串表示上市段缺证），用于同日去重主键';
COMMENT ON COLUMN stock.auto_research_admission_stock.admission_role IS '当日准入角色：THEME_REP主线代表股/INDEPENDENT主线外独立催化/HISTORICAL_STOCK历史重点复核';
COMMENT ON COLUMN stock.auto_research_admission_stock.is_historical_review IS '是否占用历史重点复核名额';
COMMENT ON COLUMN stock.auto_research_admission_stock.primary_limit_event_id IS '关联代表涨停样本ID，非涨停独立/历史对象可为NULL';
COMMENT ON COLUMN stock.auto_research_admission_stock.admitted_at IS '该证券进入当日准入集合的时钟';

CREATE TABLE stock.auto_research_admission_theme_stock (
    research_date date NOT NULL,
    theme_key text NOT NULL,
    source_symbol text NOT NULL,
    listing_start_key text NOT NULL DEFAULT '',
    admitted_at timestamptz NOT NULL,
    PRIMARY KEY (research_date, theme_key, source_symbol, listing_start_key),
    FOREIGN KEY (research_date, theme_key)
        REFERENCES stock.auto_research_admission_theme(research_date, theme_key) ON DELETE CASCADE,
    FOREIGN KEY (research_date, source_symbol, listing_start_key)
        REFERENCES stock.auto_research_admission_stock(research_date, source_symbol, listing_start_key) ON DELETE CASCADE
);

COMMENT ON TABLE stock.auto_research_admission_theme_stock IS '当日准入主线与代表股的多对多关联（约束每主题代表股上限并支持同股多主题共享复用）';
COMMENT ON COLUMN stock.auto_research_admission_theme_stock.research_date IS '所属北京时间研究自然日';
COMMENT ON COLUMN stock.auto_research_admission_theme_stock.theme_key IS '所属当日准入主线键';
COMMENT ON COLUMN stock.auto_research_admission_theme_stock.source_symbol IS '代表股规范来源证券代码';
COMMENT ON COLUMN stock.auto_research_admission_theme_stock.listing_start_key IS '代表股上市段非空键';
COMMENT ON COLUMN stock.auto_research_admission_theme_stock.admitted_at IS '该代表股关联进入当日准入集合的时钟';
