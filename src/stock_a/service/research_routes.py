"""事件催化与涨停专题扩展路由参数解析与分发子模块（从 preview_http.py 迁出）。"""

from datetime import datetime, timedelta, timezone
from typing import Any


_ALLOWED_VIEWS = frozenset({"AS_KNOWN", "RETROSPECTIVE"})
_ALLOWED_DIRECTIONS = frozenset({"POSITIVE", "NEGATIVE", "MIXED", "UNKNOWN"})
_ALLOWED_DOMAINS = frozenset({"POLICY", "INDUSTRY", "COMPANY_DISCLOSURE", "OVERSEAS"})
_ALLOWED_RELATION_KINDS = frozenset({"DIRECT", "INDIRECT", "CONCEPT", "UNKNOWN"})
_ALLOWED_STREAKS = frozenset({"FIRST", "MULTI", "UNKNOWN"})
_ALLOWED_ONE_WORD = frozenset({"TRUE", "FALSE", "UNKNOWN"})
_ALLOWED_REVIEW_STATUSES = frozenset(
    {
        "PENDING",
        "PARTIAL",
        "FAILED",
        "REVIEWED",
        "SHARED_REVIEW",
        "NO_FINDING",
        "NOT_SELECTED",
    }
)
_ALLOWED_CHANGES = frozenset(
    {
        "BOARD_CHANGE",
        "NEW_LIMIT",
        "RE_LIMIT",
        "TOUCH_NOT_CLOSE",
        "LIMIT_DOWN",
        "STRUCTURE_BREAK",
        "RECOVERY",
        "PULLBACK",
        "RESTART_CANDIDATE",
        "PLATFORM_BREAKOUT",
        "RPS_IMPROVE",
        "RPS_WEAKEN",
        "RISK_WORSENED",
        "RISK_IMPROVED",
        "PRIMARY_EPISODE_INVALIDATED",
    }
)


def handle_catalyst_get(
    *,
    kind: str,
    raw_path: str,
    config: Any,
    research_cutoff: Any,
    helpers: dict[str, Any],
) -> dict[str, Any]:
    """处理 /api/product/catalysts/* GET 请求并返回业务 payload。"""
    from stock_a.sources.baostock.identity import normalize_baostock_symbol
    from stock_a.storage.postgres.catalysts import (
        read_catalyst_board,
        read_catalyst_company_candidates,
        read_catalyst_discoveries,
        read_catalyst_market_feedback,
        read_catalyst_stock,
        read_catalyst_theme,
        read_catalyst_themes,
    )

    err = helpers["PreviewHttpError"]
    _query = helpers["_query"]
    _iso_date = helpers["_iso_date"]
    _nonnegative_int = helpers["_nonnegative_int"]
    _positive_int = helpers["_positive_int"]
    _positive_id = helpers["_positive_id"]
    _official_calendar = helpers["_official_calendar"]

    parameters = {
        "discoveries": {
            "event_type",
            "verification",
            "direction",
            "source_domain",
            "view",
            "offset",
            "limit",
        },
        "history": {
            "event_type",
            "verification",
            "direction",
            "source_domain",
            "offset",
            "limit",
            "view",
        },
        "company-candidates": {"offset", "limit", "query"},
        "market-feedback": {"event_id", "view", "offset", "limit"},
        "themes": {"state", "query", "offset", "limit", "material_only", "view"},
        "theme": {
            "theme_id",
            "timeline_offset",
            "research_offset",
            "stock_offset",
            "board_offset",
            "limit",
            "view",
        },
        "stock": {"symbol", "offset", "limit", "view", "relation_kind", "report_end"},
        "board": {"board_kind", "board_native_id"},
    }
    values = _query(raw_path, {"research_date"} | parameters[kind])
    research_date = _iso_date(values.get("research_date"), "research_date")
    if research_date > datetime.now(timezone(timedelta(hours=8))).date():
        raise err(400, "CATALYST_RESEARCH_DATE_INVALID", "研究自然日不得晚于今天。")

    if kind in {"discoveries", "history", "themes", "company-candidates"}:
        offset = _nonnegative_int(values.get("offset", "0"), "offset")
        limit = _nonnegative_int(values.get("limit", "24"), "limit", 100)
        options = {
            key: values.get(key) for key in parameters[kind] - {"offset", "limit"}
        }
        if any(value and len(value) > 120 for value in options.values()):
            raise err(400, "CATALYST_FILTER_INVALID", "事件或主题筛选超出长度限制。")
        if kind in {"discoveries", "history"}:
            direction = options.get("direction")
            if direction is not None and direction not in _ALLOWED_DIRECTIONS:
                raise err(400, "CATALYST_FILTER_INVALID", "事件传导方向筛选无效。")
            domain = options.get("source_domain")
            if domain is not None and domain not in _ALLOWED_DOMAINS:
                raise err(400, "CATALYST_FILTER_INVALID", "事件来源域筛选无效。")
            view = options.get("view")
            if kind == "history":
                view = view or "AS_KNOWN"
            if view is not None and view not in _ALLOWED_VIEWS:
                raise err(400, "CATALYST_VIEW_INVALID", "事件历史研究视图无效。")
            options["view"] = view
            options["market_cutoff"] = research_cutoff
        if kind == "themes":
            material = options.get("material_only")
            if material not in {None, "1", "0"}:
                raise err(400, "CATALYST_FILTER_INVALID", "主题变化筛选参数无效。")
            options["material_only"] = material == "1"
            view = options.get("view") or "AS_KNOWN"
            if view not in _ALLOWED_VIEWS:
                raise err(400, "CATALYST_VIEW_INVALID", "主题研究视图无效。")
            options["view"] = view
        reader = {
            "discoveries": read_catalyst_discoveries,
            "history": read_catalyst_discoveries,
            "themes": read_catalyst_themes,
            "company-candidates": read_catalyst_company_candidates,
        }[kind]
        return reader(
            config,
            research_date=research_date,
            offset=offset,
            limit=_positive_int(limit, "limit", 100),
            **options,
        )

    if kind == "market-feedback":
        view = values.get("view", "RETROSPECTIVE")
        if view not in _ALLOWED_VIEWS:
            raise err(400, "CATALYST_VIEW_INVALID", "事件市场反馈视图无效。")
        return read_catalyst_market_feedback(
            config,
            event_id=_positive_id(
                values.get("event_id"), "CATALYST_EVENT_INVALID", "事件ID"
            ),
            research_date=research_date,
            market_cutoff=research_cutoff,
            sessions=_official_calendar(min(research_cutoff, research_date))[
                "sessions"
            ],
            view=view,
            offset=_nonnegative_int(values.get("offset", "0"), "offset"),
            limit=_positive_int(
                _nonnegative_int(values.get("limit", "24"), "limit", 100),
                "limit",
                100,
            ),
        )

    if kind == "theme":
        view = values.get("view", "AS_KNOWN")
        if view not in _ALLOWED_VIEWS:
            raise err(400, "CATALYST_VIEW_INVALID", "主题详情研究视图无效。")
        clock = datetime.now(timezone(timedelta(hours=8)))
        through = min(research_cutoff, research_date, clock.date())
        calendar_days = _official_calendar(through)["sessions"]
        market_session = max(
            (
                session
                for session in calendar_days
                if session <= through and (session < clock.date() or clock.hour >= 15)
            ),
            default=None,
        )
        return read_catalyst_theme(
            config,
            research_date=research_date,
            market_cutoff=research_cutoff,
            market_session=market_session,
            theme_id=_positive_id(
                values.get("theme_id"), "CATALYST_THEME_ID_INVALID", "主题ID"
            ),
            timeline_offset=_nonnegative_int(
                values.get("timeline_offset", "0"), "timeline_offset"
            ),
            research_offset=_nonnegative_int(
                values.get("research_offset", "0"), "research_offset"
            ),
            stock_offset=_nonnegative_int(
                values.get("stock_offset", "0"), "stock_offset"
            ),
            board_offset=_nonnegative_int(
                values.get("board_offset", "0"), "board_offset"
            ),
            limit=_positive_int(
                _nonnegative_int(values.get("limit", "24"), "limit", 100),
                "limit",
                100,
            ),
            view=view,
        )

    if kind == "board":
        board_kind = values.get("board_kind")
        board_id = values.get("board_native_id", "")
        if board_kind not in {"INDUSTRY", "CONCEPT"} or not 1 <= len(board_id) <= 64:
            raise err(400, "CATALYST_BOARD_INVALID", "须提供有效板别和板块键。")
        return read_catalyst_board(
            config,
            research_date=research_date,
            board_kind=board_kind,
            board_native_id=board_id,
        )

    symbol = normalize_baostock_symbol(values.get("symbol"))
    if symbol is None:
        raise err(400, "CATALYST_STOCK_INVALID", "须提供有效的来源证券代码。")
    view = values.get("view", "AS_KNOWN")
    if view not in _ALLOWED_VIEWS:
        raise err(400, "CATALYST_VIEW_INVALID", "个股事件研究视图无效。")
    relation_kind = values.get("relation_kind")
    if relation_kind is not None and relation_kind not in _ALLOWED_RELATION_KINDS:
        raise err(400, "CATALYST_FILTER_INVALID", "公司关系类别筛选无效。")
    report_end = (
        _iso_date(values.get("report_end"), "report_end")
        if values.get("report_end")
        else None
    )
    return read_catalyst_stock(
        config,
        research_date=research_date,
        symbol=symbol,
        market_cutoff=research_cutoff,
        offset=_nonnegative_int(values.get("offset", "0"), "offset"),
        limit=_positive_int(
            _nonnegative_int(values.get("limit", "24"), "limit", 100),
            "limit",
            100,
        ),
        view=view,
        relation_kind=relation_kind,
        report_end=report_end,
    )


def handle_limit_tracking_get(
    *,
    changes_only: bool,
    raw_path: str,
    config: Any,
    research_cutoff: Any,
    helpers: dict[str, Any],
) -> dict[str, Any]:
    """处理 /api/product/limit-up/tracking 与 /changes GET 请求。"""
    from stock_a.sources.baostock.identity import normalize_baostock_symbol
    from stock_a.storage.postgres.limit_research import (
        LIMIT_TRACKING_SORTS,
        read_limit_tracking,
    )

    err = helpers["PreviewHttpError"]
    _query = helpers["_query"]
    _iso_date = helpers["_iso_date"]
    _nonnegative_int = helpers["_nonnegative_int"]
    _positive_int = helpers["_positive_int"]
    _positive_id = helpers["_positive_id"]
    _official_calendar = helpers["_official_calendar"]
    _require_research_cutoff = helpers["_require_research_cutoff"]

    allowed = {
        "target_session",
        "offset",
        "limit",
        "symbol",
        "sort",
        "age_min",
        "age_max",
        "theme_id",
        "theme_scope",
        "board_kind",
        "board_native_id",
        "research_date",
    }
    if changes_only:
        allowed.add("change")
    else:
        allowed.add("unresolved")
    values = _query(raw_path, allowed)
    original_symbol = values.get("symbol")
    symbol = normalize_baostock_symbol(original_symbol) if original_symbol else None
    if original_symbol and symbol is None:
        raise err(400, "LIMIT_RESEARCH_SYMBOL_INVALID", "涨停样本证券代码无效。")
    change = values.get("change")
    if change is not None and change not in _ALLOWED_CHANGES:
        raise err(400, "LIMIT_CHANGE_INVALID", "涨停专题变化类别无效。")
    age_min = (
        _nonnegative_int(values["age_min"], "age_min", 30)
        if values.get("age_min") is not None
        else None
    )
    age_max = (
        _nonnegative_int(values["age_max"], "age_max", 30)
        if values.get("age_max") is not None
        else None
    )
    if age_min is not None and age_max is not None and age_min > age_max:
        raise err(400, "LIMIT_AGE_RANGE_INVALID", "日龄下限不得大于上限。")
    theme_id = (
        _positive_id(values.get("theme_id"), "CATALYST_THEME_ID_INVALID", "主题ID")
        if values.get("theme_id") is not None
        else None
    )
    theme_scope = str(values.get("theme_scope") or "VERIFIED_INDUSTRY").strip().upper()
    if theme_scope not in {"VERIFIED_INDUSTRY", "ATTRIBUTED_EVENT"}:
        raise err(
            400,
            "LIMIT_THEME_SCOPE_INVALID",
            "主题筛选口径仅支持 VERIFIED_INDUSTRY / ATTRIBUTED_EVENT。",
        )
    board_kind = values.get("board_kind")
    board_native_id = values.get("board_native_id")
    if board_kind is not None:
        board_kind = board_kind.strip().upper() or None
    if board_native_id is not None:
        board_native_id = board_native_id.strip() or None
    if board_kind is not None and board_kind not in {"INDUSTRY", "CONCEPT"}:
        raise err(
            400,
            "LIMIT_BOARD_FILTER_INVALID",
            "追踪池板块筛选类型仅支持 INDUSTRY / CONCEPT。",
        )
    if (board_kind is None) != (board_native_id is None):
        raise err(
            400,
            "LIMIT_BOARD_FILTER_INVALID",
            "按板块筛选追踪池时须同时指定 board_kind 与 board_native_id。",
        )
    unresolved_only = values.get("unresolved") == "1"
    if unresolved_only and (theme_id is not None or board_kind is not None):
        raise err(
            400,
            "LIMIT_TRACKING_FILTER_UNSUPPORTED",
            "未解析身份样本暂不支持叠加板块或主题筛选。",
        )
    target = _iso_date(values.get("target_session"))
    _require_research_cutoff(target, research_cutoff)
    research_date = None
    if values.get("research_date") is not None:
        today = datetime.now(timezone(timedelta(hours=8))).date()
        research_date = _iso_date(values.get("research_date"), "research_date")
        if research_date > today:
            raise err(
                400,
                "CATALYST_RESEARCH_DATE_INVALID",
                "研究自然日不得晚于今天。",
            )
        if research_date < target:
            raise err(
                400,
                "CATALYST_RESEARCH_DATE_INVALID",
                "研究自然日不得早于观察日。",
            )
    limit = _nonnegative_int(values.get("limit", "50"), "limit", 100)
    sort = values.get("sort", "LATEST")
    if sort not in LIMIT_TRACKING_SORTS:
        raise err(400, "LIMIT_SORT_INVALID", "涨停追踪排序无效。")
    from stock_a.application.source_symbol_display_names import (
        decorate_api_source_symbols,
    )

    result = read_limit_tracking(
        config,
        session=target,
        sessions=_official_calendar(target)["sessions"],
        cutoff=research_cutoff,
        offset=_nonnegative_int(values.get("offset", "0"), "offset"),
        limit=_positive_int(limit, "limit", 100),
        changes_only=changes_only,
        change_kind=change,
        symbol=symbol,
        unresolved_only=unresolved_only,
        sort=sort,
        age_min=age_min,
        age_max=age_max,
        theme_id=theme_id,
        theme_scope=theme_scope,
        board_kind=board_kind,
        board_native_id=board_native_id,
        research_date=research_date,
    )
    return decorate_api_source_symbols(config, result)


def handle_limit_daily_get(
    *,
    raw_path: str,
    config: Any,
    research_cutoff: Any,
    helpers: dict[str, Any],
) -> dict[str, Any]:
    """处理 /api/product/limit-up/daily GET 请求。"""
    from stock_a.research.limit_research import TARGET_BOARDS
    from stock_a.sources.baostock.identity import normalize_baostock_symbol
    from stock_a.storage.postgres.limit_research import read_limit_birth_day

    err = helpers["PreviewHttpError"]
    _query = helpers["_query"]
    _iso_date = helpers["_iso_date"]
    _nonnegative_int = helpers["_nonnegative_int"]
    _positive_int = helpers["_positive_int"]
    _require_research_cutoff = helpers["_require_research_cutoff"]

    values = _query(
        raw_path,
        {
            "target_session",
            "research_date",
            "board",
            "symbol",
            "streak",
            "one_word",
            "review_status",
            "offset",
            "limit",
        },
    )
    symbol = normalize_baostock_symbol(values.get("symbol"))
    if "symbol" in values and symbol is None:
        raise err(400, "LIMIT_RESEARCH_SYMBOL_INVALID", "涨停样本证券代码无效。")
    target = _iso_date(values.get("target_session"))
    today = datetime.now(timezone(timedelta(hours=8))).date()
    research_date = _iso_date(
        values.get("research_date", today.isoformat()), "research_date"
    )
    if not target <= research_date <= today:
        raise err(
            400, "CATALYST_RESEARCH_DATE_INVALID", "研究自然日须在交易日与今天之间。"
        )
    _require_research_cutoff(target, research_cutoff)
    board = values.get("board")
    if board is not None and board not in TARGET_BOARDS:
        raise err(400, "LIMIT_RESEARCH_BOARD_INVALID", "涨停专题板别无效")
    streak = values.get("streak")
    if streak is not None and streak not in _ALLOWED_STREAKS:
        raise err(400, "LIMIT_RESEARCH_FILTER_INVALID", "连板梯队筛选无效。")
    one_word = values.get("one_word")
    if one_word is not None and one_word not in _ALLOWED_ONE_WORD:
        raise err(400, "LIMIT_RESEARCH_FILTER_INVALID", "一字涨停筛选无效。")
    review_status = values.get("review_status")
    if review_status is not None and review_status not in _ALLOWED_REVIEW_STATUSES:
        raise err(400, "LIMIT_RESEARCH_FILTER_INVALID", "催化处置筛选无效。")
    limit = _nonnegative_int(values.get("limit", "50"), "limit", 100)
    return read_limit_birth_day(
        config,
        session=target,
        cutoff=research_cutoff,
        research_date=research_date,
        board=board,
        symbol=symbol,
        streak=streak,
        one_word=one_word,
        review_status=review_status,
        offset=_nonnegative_int(values.get("offset", "0"), "offset"),
        limit=_positive_int(limit, "limit", 100),
    )


def handle_limit_commonality_get(
    *,
    raw_path: str,
    config: Any,
    research_cutoff: Any,
    helpers: dict[str, Any],
) -> dict[str, Any]:
    """处理 /api/product/limit-up/commonality 只读 GET 请求（groups / series / members）。"""
    from stock_a.research.limit_commonality import COMMONALITY_BOARD_KINDS
    from stock_a.storage.postgres.limit_commonality import (
        read_limit_commonality_groups,
        read_limit_commonality_members,
        read_limit_commonality_series,
        read_limit_commonality_theme_members,
    )

    err = helpers["PreviewHttpError"]
    _query = helpers["_query"]
    _iso_date = helpers["_iso_date"]
    _nonnegative_int = helpers["_nonnegative_int"]
    _positive_int = helpers["_positive_int"]
    _official_calendar = helpers["_official_calendar"]
    _require_research_cutoff = helpers["_require_research_cutoff"]

    values = _query(
        raw_path,
        {
            "target_session",
            "research_date",
            "view",
            "board_kind",
            "board_native_id",
            "theme_id",
            "theme_offset",
            "theme_limit",
            "sort",
            "only_active",
            "member_scope",
            "peer_category",
            "window",
            "offset",
            "limit",
        },
    )
    target = _iso_date(values.get("target_session"))
    _require_research_cutoff(target, research_cutoff)
    sessions = _official_calendar(target)["sessions"]
    if target not in sessions:
        raise err(
            400,
            "LIMIT_COMMONALITY_SESSION_INVALID",
            "共性查询目标日须为官方交易会话。",
        )
    today = datetime.now(timezone(timedelta(hours=8))).date()
    research_date_raw = values.get("research_date")
    research_date = (
        _iso_date(research_date_raw, "research_date")
        if research_date_raw is not None
        else today
    )
    if research_date > today:
        raise err(
            400,
            "CATALYST_RESEARCH_DATE_INVALID",
            "研究自然日不得晚于今天。",
        )

    view = str(values.get("view", "groups")).strip().lower()
    if view not in {"groups", "series", "members", "theme_members"}:
        raise err(
            400,
            "LIMIT_COMMONALITY_VIEW_INVALID",
            "共性查询视图仅支持 groups / series / members / theme_members。",
        )

    board_kind = values.get("board_kind")
    if board_kind is not None and board_kind not in COMMONALITY_BOARD_KINDS:
        raise err(
            400,
            "LIMIT_COMMONALITY_BOARD_KIND_INVALID",
            "板块类型仅支持 INDUSTRY / CONCEPT。",
        )
    board_native_id = values.get("board_native_id")
    if board_native_id is not None:
        board_native_id = board_native_id.strip()
        if not board_native_id:
            board_native_id = None

    offset = _nonnegative_int(values.get("offset", "0"), "offset")
    limit = _positive_int(
        _nonnegative_int(values.get("limit", "50"), "limit", 100), "limit", 100
    )

    if view == "groups":
        sort = str(values.get("sort", "EXCESS")).upper()
        if sort not in {"EXCESS", "CONFIRMED", "DENSITY", "LIFT"}:
            raise err(
                400,
                "LIMIT_COMMONALITY_SORT_INVALID",
                "共性排序仅支持 EXCESS / CONFIRMED / DENSITY / LIFT。",
            )
        theme_offset = _nonnegative_int(values.get("theme_offset", "0"), "theme_offset")
        theme_limit = _positive_int(
            _nonnegative_int(values.get("theme_limit", "30"), "theme_limit", 100),
            "theme_limit",
            100,
        )
        return read_limit_commonality_groups(
            config,
            session=target,
            sessions=sessions,
            cutoff=research_cutoff,
            board_kind=board_kind,
            sort=sort,
            only_active=(values.get("only_active") == "1"),
            offset=offset,
            limit=limit,
            research_date=research_date,
            theme_offset=theme_offset,
            theme_limit=theme_limit,
        )

    if view == "theme_members":
        raw_tid = values.get("theme_id")
        if raw_tid is None or not str(raw_tid).strip().isdecimal():
            raise err(
                400,
                "LIMIT_COMMONALITY_THEME_ID_REQUIRED",
                "theme_members 视图须指定正整数 theme_id。",
            )
        theme_id = _positive_int(int(str(raw_tid).strip()), "theme_id", 2**63 - 1)
        member_scope = str(values.get("member_scope", "LIMIT_UP")).upper()
        if member_scope not in {"LIMIT_UP", "NON_LIMIT_UP"}:
            raise err(
                400,
                "LIMIT_COMMONALITY_MEMBER_SCOPE_INVALID",
                "member_scope 仅支持 LIMIT_UP / NON_LIMIT_UP。",
            )
        peer_category_raw = values.get("peer_category")
        peer_category = (
            str(peer_category_raw).strip().upper()
            if peer_category_raw is not None and str(peer_category_raw).strip()
            else None
        )
        if peer_category is not None and peer_category not in {
            "PEER_WITH_STRUCTURE_SIGNAL",
            "PEER_WITHOUT_STRUCTURE_SIGNAL",
            "PEER_STRUCTURE_INPUT_UNKNOWN",
        }:
            raise err(
                400,
                "LIMIT_COMMONALITY_PEER_CATEGORY_INVALID",
                "peer_category 仅支持 PEER_WITH_STRUCTURE_SIGNAL / PEER_WITHOUT_STRUCTURE_SIGNAL / PEER_STRUCTURE_INPUT_UNKNOWN。",
            )
        return read_limit_commonality_theme_members(
            config,
            session=target,
            cutoff=research_cutoff,
            theme_id=theme_id,
            member_scope=member_scope,
            offset=offset,
            limit=limit,
            research_date=research_date,
            sessions=sessions,
            peer_category=peer_category,
        )

    if not board_kind or not board_native_id:
        raise err(
            400,
            "LIMIT_COMMONALITY_BOARD_REQUIRED",
            "series 与 members 视图须指定 board_kind 和 board_native_id。",
        )

    if view == "series":
        window = _positive_int(
            _nonnegative_int(values.get("window", "30"), "window", 30), "window", 30
        )
        return read_limit_commonality_series(
            config,
            session=target,
            sessions=sessions,
            cutoff=research_cutoff,
            board_kind=board_kind,
            board_native_id=board_native_id,
            window_sessions=window,
        )

    member_scope = str(values.get("member_scope", "LIMIT_UP")).upper()
    if member_scope not in {"LIMIT_UP", "NON_LIMIT_UP"}:
        raise err(
            400,
            "LIMIT_COMMONALITY_MEMBER_SCOPE_INVALID",
            "member_scope 仅支持 LIMIT_UP / NON_LIMIT_UP。",
        )
    peer_category_raw = values.get("peer_category")
    peer_category = (
        str(peer_category_raw).strip().upper()
        if peer_category_raw is not None and str(peer_category_raw).strip()
        else None
    )
    if peer_category is not None and peer_category not in {
        "PEER_WITH_STRUCTURE_SIGNAL",
        "PEER_WITHOUT_STRUCTURE_SIGNAL",
        "PEER_STRUCTURE_INPUT_UNKNOWN",
    }:
        raise err(
            400,
            "LIMIT_COMMONALITY_PEER_CATEGORY_INVALID",
            "peer_category 仅支持 PEER_WITH_STRUCTURE_SIGNAL / PEER_WITHOUT_STRUCTURE_SIGNAL / PEER_STRUCTURE_INPUT_UNKNOWN。",
        )
    return read_limit_commonality_members(
        config,
        session=target,
        cutoff=research_cutoff,
        board_kind=board_kind,
        board_native_id=board_native_id,
        member_scope=member_scope,
        offset=offset,
        limit=limit,
        research_date=research_date,
        sessions=sessions,
        peer_category=peer_category,
    )


def handle_limit_history_get(
    *,
    raw_path: str,
    config: Any,
    research_cutoff: Any,
    helpers: dict[str, Any],
) -> dict[str, Any]:
    """处理 /api/product/limit-up/history GET 请求，并补齐展示简称。"""
    from stock_a.application.source_symbol_display_names import (
        decorate_api_source_symbols,
    )
    from stock_a.research.limit_research import OUTCOME_HORIZONS
    from stock_a.storage.postgres.limit_commonality_history import (
        LIMIT_HISTORY_GROUP_BYS,
    )
    from stock_a.storage.postgres.limit_research import read_limit_history

    err = helpers["PreviewHttpError"]
    _query = helpers["_query"]
    _iso_date = helpers["_iso_date"]
    _nonnegative_int = helpers["_nonnegative_int"]
    _positive_int = helpers["_positive_int"]
    _positive_id = helpers["_positive_id"]
    _official_calendar = helpers["_official_calendar"]
    _require_research_cutoff = helpers["_require_research_cutoff"]

    values = _query(
        raw_path,
        {
            "from",
            "to",
            "as_of",
            "research_date",
            "horizon",
            "group_by",
            "sample_group",
            "board_kind",
            "board_native_id",
            "theme_id",
            "offset",
            "limit",
            "view",
        },
    )
    as_of = _iso_date(values.get("as_of"), "as_of")
    _require_research_cutoff(as_of, research_cutoff)
    start = _iso_date(values.get("from"), "from")
    end = _iso_date(values.get("to", as_of.isoformat()), "to")
    horizon = _nonnegative_int(values.get("horizon", "5"), "horizon", 30)
    group_by = values.get("group_by", "board")
    view = values.get("view", "RETROSPECTIVE")
    if (
        start > end
        or end > as_of
        or horizon not in OUTCOME_HORIZONS
        or group_by not in LIMIT_HISTORY_GROUP_BYS
        or view not in {"RETROSPECTIVE", "AS_SAVED"}
    ):
        raise err(
            400,
            "LIMIT_HISTORY_QUERY_INVALID",
            "历史研究日期、期限或分组无效",
        )
    research_date = None
    if values.get("research_date") is not None:
        today = datetime.now(timezone(timedelta(hours=8))).date()
        research_date = _iso_date(values.get("research_date"), "research_date")
        if research_date > today:
            raise err(
                400,
                "CATALYST_RESEARCH_DATE_INVALID",
                "研究自然日不得晚于今天。",
            )
        if research_date < as_of:
            raise err(
                400,
                "CATALYST_RESEARCH_DATE_INVALID",
                "研究自然日不得早于历史观察日 as_of。",
            )
    sessions = _official_calendar(as_of)["sessions"]
    if as_of not in sessions:
        raise err(
            400,
            "LIMIT_HISTORY_QUERY_INVALID",
            "历史观察日须为官方交易会话。",
        )
    board_kind = values.get("board_kind")
    board_native_id = values.get("board_native_id")
    if board_kind is not None and board_kind not in {"INDUSTRY", "CONCEPT"}:
        raise err(
            400,
            "LIMIT_HISTORY_QUERY_INVALID",
            "历史研究板块类型仅支持 INDUSTRY / CONCEPT。",
        )
    if board_native_id is not None:
        board_native_id = board_native_id.strip() or None
    if (board_kind is None) != (board_native_id is None):
        raise err(
            400,
            "LIMIT_HISTORY_QUERY_INVALID",
            "按板块筛选历史研究时须同时指定 board_kind 与 board_native_id。",
        )
    theme_id_raw = values.get("theme_id")
    theme_id = (
        _positive_id(theme_id_raw, "CATALYST_THEME_ID_INVALID", "主题ID")
        if theme_id_raw
        else None
    )
    result = read_limit_history(
        config,
        start=start,
        end=end,
        as_of=as_of,
        sessions=sessions,
        horizon=horizon,
        group_by=group_by,
        view=view,
        research_date=research_date,
        sample_group=values.get("sample_group"),
        board_kind=board_kind,
        board_native_id=board_native_id,
        theme_id=theme_id,
        offset=_nonnegative_int(values.get("offset", "0"), "offset"),
        limit=_positive_int(
            _nonnegative_int(values.get("limit", "50"), "limit", 100),
            "limit",
            100,
        ),
    )
    return decorate_api_source_symbols(config, result)
