"""Tushare Pro V2 涨跌停四态/三历史制度、涨停出生事件(1..30成熟)与分制度共性演化引擎（工作项 10/11/14）。

权威制度依据（闭合 G-04，具体生效日期均由 RegimeCalendarContract 合同动态提供）：
1. 科创板（STAR_BOARD）：开板生效日起全部股票（含 ST）±20%，新股前 5 个交易日无涨跌幅限制。
2. 创业板（GEM）：注册制改革生效日前非 ST ±10%、ST ±5%、新股首日 +44%/-36%；
   注册制改革生效日（含）起全部股票（含 ST）±20%，新股前 5 个交易日无涨跌幅限制。
3. 沪深主板（MAIN_BOARD）：
   - 全面注册制生效日（由 RegimeCalendarContract.registration_main_board_effective 提供）前：
     核准制新股上市首日 +44%/-36%，次日起非 ST ±10%；生效日（含）起新股前 5 个交易日无涨跌幅限制；
   - 主板 ST 10% 生效日（由 RegimeCalendarContract.st_limit_10pct_effective 提供，依据上交所/深交所主板风险警示股票交易规则调整公告）前：
     沪深主板 ST/*ST 涨跌幅限制 ±5%；生效日（含）起调整为 ±10%（与普通主板一致）。
4. 北交所（BEIJING_BOARD）：不纳入正式研究总体（排除在 TARGET_BOARDS 外）。

核心不变量：
- 严守 RAW 未复权分价比较（Decimal 四舍五入到分 ROUND_HALF_UP），OHLC 包络异常与越界异常物理分离；
- 哨兵限价与短窗新股左截尾严防误判，绝不强赋大序号绕过新股前 5 日保护；
- 连板计数严格按官方交易日历递推，上市首日确定重置、左截尾与前日 UNKNOWN 仅输出 LOWER_BOUND_ONLY；
- 涨停前置形态严格截止 T0 前一官方会话（T0-1），LOWER_BOUND_ONLY 保留已证实的纯价格前置统计量；
- 1/3/5/10/20/30 日各期限独立成熟，停牌估价经 fwd_estimated_mask 显式标记，同步输出 MFE/MAE/MDD/ever_relimit；
- 分制度共性严格隔离名录外与退市整理期样本，全口径与剔 ST 各自独立计算期望/超额/倍数与相邻会话演化。
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from fractions import Fraction
from typing import Any

import polars as pl

from stock_a.pro_v2.compute.thresholds import (
    LIMIT_ACTIVE_OBSERVATION_SESSIONS,
    LIMIT_DELISTING_RATIO_DOWN_FLOOR,
    LIMIT_DELISTING_RATIO_UP_CAP,
    LIMIT_IPO_LEFT_CENSOR_CALENDAR_DAYS,
    LIMIT_IPO_NO_LIMIT_SESSIONS,
    LIMIT_MAX_SUSPENSION_ESTIMATE_AGE,
    LIMIT_PRIOR_HIGH_BREAKOUT_POS20,
    LIMIT_PRIOR_LOW_REBOUND_POS20,
    LIMIT_SENTINEL_PRICE_FLOOR,
    LIMIT_SENTINEL_RATIO_CAP,
)
from stock_a.pro_v2.config import RegimeCalendarContract, load_pro_v2_config
from stock_a.pro_v2.lake.schemas import get_open_end_date_sentinel, sanitize_df

TARGET_BOARDS: tuple[str, ...] = ("MAIN_BOARD", "GEM", "STAR_BOARD")
OUTCOME_HORIZONS: tuple[int, ...] = (1, 3, 5, 10, 20, 30)
ACTIVE_OBSERVATION_SESSIONS = LIMIT_ACTIVE_OBSERVATION_SESSIONS
MAX_SUSPENSION_ESTIMATE_AGE = LIMIT_MAX_SUSPENSION_ESTIMATE_AGE

_CENT = Decimal("0.01")
_SENTINEL_FLOOR_DEC = Decimal(str(LIMIT_SENTINEL_PRICE_FLOOR))
_SENTINEL_RATIO_CAP_DEC = Decimal(str(LIMIT_SENTINEL_RATIO_CAP))
_DELIST_UP_CAP_DEC = Decimal(str(LIMIT_DELISTING_RATIO_UP_CAP))
_DELIST_DOWN_FLOOR_DEC = Decimal(str(LIMIT_DELISTING_RATIO_DOWN_FLOOR))

_DAILY_STATES_SCHEMA: dict[str, pl.DataType] = {
    "trade_date": pl.Date,
    "ts_code": pl.String,
    "board_group": pl.String,
    "is_st": pl.Boolean,
    "up_limit": pl.Float64,
    "down_limit": pl.Float64,
    "limit_pct": pl.Float64,
    "limit_regime_status": pl.String,
    "is_limit_up": pl.Boolean,
    "is_limit_down": pl.Boolean,
    "touched_limit_up": pl.Boolean,
    "is_broken_limit_up": pl.Boolean,
    "is_one_word_up": pl.Boolean,
    "streak_days": pl.Int32,
    "streak_status": pl.String,
}


def _default_regime_calendar() -> RegimeCalendarContract:
    """无显式传参时从 config/contracts/pro-v2-regime-calendar.json 加载官方制度日历。"""
    return load_pro_v2_config(validate_volume=False).regime_calendar


def resolve_board_group(
    ts_code: str | None,
    market: str | None = None,
    is_bj: bool | None = None,
) -> str:
    """统一解析证券所属涨跌停制度板别（MAIN_BOARD / GEM / STAR_BOARD / BEIJING_BOARD / UNKNOWN）。"""
    code = (ts_code or "").strip().upper()
    mkt = (market or "").strip()
    if is_bj is True or code.endswith(".BJ") or mkt in {"北交所", "CDR"}:
        return (
            "BEIJING_BOARD"
            if (is_bj is True or code.endswith(".BJ") or mkt == "北交所")
            else "UNKNOWN"
        )
    # B 股排除出正式研究范围
    prefix = code.split(".", 1)[0]
    if prefix.startswith(("200", "900")):
        return "UNKNOWN"
    if mkt == "科创板" or prefix.startswith(("688", "689")):
        return "STAR_BOARD"
    if mkt == "创业板" or prefix.startswith(("300", "301")):
        return "GEM"
    if mkt in {"主板", "中小板"} or prefix.startswith(
        ("600", "601", "603", "605", "000", "001", "002", "003")
    ):
        return "MAIN_BOARD"
    return "UNKNOWN"


def _to_pos_decimal(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        dec = value if isinstance(value, Decimal) else Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        return None
    if not dec.is_finite() or dec <= 0:
        return None
    return dec


def _to_cents(dec: Decimal) -> int:
    return int((dec * Decimal("100")).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def _quantize_tick(dec: Decimal) -> Decimal:
    return dec.quantize(_CENT, rounding=ROUND_HALF_UP)


@dataclass(frozen=True)
class LimitStateEvaluation:
    """单股单日权威限价四态判定结果。"""

    ts_code: str
    trade_date: date
    board_group: str
    is_st: bool | None
    limit_regime_status: str  # ASSESSABLE / NO_LIMIT_REGIME / SUSPENDED / UNKNOWN
    limit_reason: str
    up_limit: float | None
    down_limit: float | None
    raw_close: float | None
    is_limit_up: bool | None
    is_limit_down: bool | None
    touched_limit_up: bool | None
    is_broken_limit_up: bool | None
    is_one_word_up: bool | None
    is_price_anomaly: bool = False
    limit_pct: float | None = None


def resolve_regime_limit_pct(
    *,
    board_group: str,
    trade_date: date,
    is_st: bool,
    list_date: date | None,
    listing_session_ordinal: int | None,
    is_delisting_period: bool | None,
    regime_calendar: RegimeCalendarContract,
) -> tuple[str, Decimal | None, Decimal | None, str]:
    """按 3 历史制度解析当日理论涨跌停比例。

    返回: (mode, up_pct, down_pct, rule_id)
    mode in {"LIMIT", "NO_LIMIT_REGIME", "UNKNOWN"}
    """
    if board_group not in TARGET_BOARDS:
        return "UNKNOWN", None, None, "UNSUPPORTED_BOARD_GROUP"

    if is_delisting_period is None:
        return "UNKNOWN", None, None, "DELISTING_PERIOD_UNKNOWN"
    if is_delisting_period:
        # 退市整理期首日无涨跌幅限制、次日起 ±10%；缺权威 stk_limit 且无法证明为首日时保守标 UNKNOWN
        return "UNKNOWN", None, None, "DELISTING_PERIOD_AUTH_STK_LIMIT_MISSING"

    star_eff = regime_calendar.star_board_effective
    gem_eff = regime_calendar.gem_registration_effective
    main_eff = regime_calendar.registration_main_board_effective

    # 上市新股特殊期判定
    if list_date is not None:
        if trade_date < list_date:
            return "UNKNOWN", None, None, "PRE_LISTING_DATE"
        is_reg_5d = (
            (board_group == "STAR_BOARD" and list_date >= star_eff)
            or (board_group == "GEM" and list_date >= gem_eff)
            or (board_group == "MAIN_BOARD" and list_date >= main_eff)
        )
        if listing_session_ordinal is not None:
            if listing_session_ordinal < 1:
                return "UNKNOWN", None, None, "INVALID_LISTING_ORDINAL"
            if board_group == "STAR_BOARD":
                if (
                    list_date >= star_eff
                    and listing_session_ordinal <= LIMIT_IPO_NO_LIMIT_SESSIONS
                ):
                    return (
                        "NO_LIMIT_REGIME",
                        None,
                        None,
                        "CN_STAR_IPO_FIRST_5D_NO_LIMIT",
                    )
            elif board_group == "GEM":
                if (
                    list_date >= gem_eff
                    and listing_session_ordinal <= LIMIT_IPO_NO_LIMIT_SESSIONS
                ):
                    return (
                        "NO_LIMIT_REGIME",
                        None,
                        None,
                        "CN_GEM_IPO_FIRST_5D_NO_LIMIT",
                    )
                if list_date < gem_eff and listing_session_ordinal == 1:
                    return (
                        "LIMIT",
                        Decimal("0.44"),
                        Decimal("0.36"),
                        "CN_GEM_PRE_REG_IPO_DAY1_44PCT",
                    )
            elif board_group == "MAIN_BOARD":
                if (
                    list_date >= main_eff
                    and listing_session_ordinal <= LIMIT_IPO_NO_LIMIT_SESSIONS
                ):
                    return (
                        "NO_LIMIT_REGIME",
                        None,
                        None,
                        "CN_MAIN_IPO_FIRST_5D_NO_LIMIT",
                    )
                if list_date < main_eff and listing_session_ordinal == 1:
                    return (
                        "LIMIT",
                        Decimal("0.44"),
                        Decimal("0.36"),
                        "CN_MAIN_PRE_REG_IPO_DAY1_44PCT",
                    )
        else:
            cal_days = (trade_date - list_date).days
            if is_reg_5d and cal_days < LIMIT_IPO_NO_LIMIT_SESSIONS:
                # 任意日历排期下自然日差 < 5 天必然处于上市前 5 个交易日无涨跌幅限制期
                rule_tag = (
                    "CN_STAR_IPO_FIRST_5D_NO_LIMIT"
                    if board_group == "STAR_BOARD"
                    else "CN_GEM_IPO_FIRST_5D_NO_LIMIT"
                    if board_group == "GEM"
                    else "CN_MAIN_IPO_FIRST_5D_NO_LIMIT"
                )
                return "NO_LIMIT_REGIME", None, None, rule_tag
            if cal_days < LIMIT_IPO_LEFT_CENSOR_CALENDAR_DAYS:
                # 刚上市 20 自然日内且缺少精确会话序号（可覆盖跨长假前 5 交易日）：左截尾保护
                return "UNKNOWN", None, None, "LEFT_CENSORED_IPO_ORDINAL_MISSING"

    # 常规交易日三制度分段
    if board_group == "STAR_BOARD":
        if trade_date < star_eff:
            return "UNKNOWN", None, None, "STAR_BEFORE_LAUNCH"
        return (
            "LIMIT",
            Decimal("0.20"),
            Decimal("0.20"),
            "CN_STAR_ST_20PCT" if is_st else "CN_STAR_NON_ST_20PCT",
        )
    if board_group == "GEM":
        if trade_date >= gem_eff:
            return (
                "LIMIT",
                Decimal("0.20"),
                Decimal("0.20"),
                "CN_GEM_ST_20PCT" if is_st else "CN_GEM_NON_ST_20PCT",
            )
        if is_st:
            return (
                "LIMIT",
                Decimal("0.05"),
                Decimal("0.05"),
                "CN_GEM_ST_5PCT_PRE_20200824",
            )
        return (
            "LIMIT",
            Decimal("0.10"),
            Decimal("0.10"),
            "CN_GEM_NON_ST_10PCT_PRE_20200824",
        )

    # MAIN_BOARD
    if is_st:
        if trade_date >= regime_calendar.st_limit_10pct_effective:
            return (
                "LIMIT",
                Decimal("0.10"),
                Decimal("0.10"),
                "CN_MAIN_ST_10PCT_20260706",
            )
        return (
            "LIMIT",
            Decimal("0.05"),
            Decimal("0.05"),
            "CN_MAIN_ST_5PCT_PRE_20260706",
        )
    return "LIMIT", Decimal("0.10"), Decimal("0.10"), "CN_MAIN_NON_ST_10PCT"


def evaluate_limit_state_row(
    *,
    ts_code: str,
    trade_date: date,
    board_group: str,
    bar_state: str | None,
    is_st: bool | None,
    is_delisting_period: bool | None = False,
    list_date: date | None = None,
    listing_session_ordinal: int | None = None,
    raw_open: Any = None,
    raw_high: Any = None,
    raw_low: Any = None,
    raw_close: Any = None,
    raw_pre_close: Any = None,
    auth_up_limit: Any = None,
    auth_down_limit: Any = None,
    auth_pre_close: Any = None,
    regime_calendar: RegimeCalendarContract | None = None,
) -> LimitStateEvaluation:
    """结合权威 stk_limit 与三历史制度判定单股单日四态涨跌停结果。"""
    cal = regime_calendar or _default_regime_calendar()
    close_d = _to_pos_decimal(raw_close)
    close_f = float(close_d) if close_d is not None else None

    if bar_state == "SUSPENDED":
        return LimitStateEvaluation(
            ts_code=ts_code,
            trade_date=trade_date,
            board_group=board_group,
            is_st=is_st,
            limit_regime_status="SUSPENDED",
            limit_reason="CONFIRMED_SUSPENSION",
            up_limit=None,
            down_limit=None,
            raw_close=close_f,
            is_limit_up=None,
            is_limit_down=None,
            touched_limit_up=None,
            is_broken_limit_up=None,
            is_one_word_up=None,
        )
    if bar_state != "ACTUAL":
        return LimitStateEvaluation(
            ts_code=ts_code,
            trade_date=trade_date,
            board_group=board_group,
            is_st=is_st,
            limit_regime_status="UNKNOWN",
            limit_reason=f"BAR_STATE_{bar_state or 'MISSING'}",
            up_limit=None,
            down_limit=None,
            raw_close=close_f,
            is_limit_up=None,
            is_limit_down=None,
            touched_limit_up=None,
            is_broken_limit_up=None,
            is_one_word_up=None,
        )
    if board_group not in TARGET_BOARDS:
        return LimitStateEvaluation(
            ts_code=ts_code,
            trade_date=trade_date,
            board_group=board_group,
            is_st=is_st,
            limit_regime_status="UNKNOWN",
            limit_reason="OUTSIDE_TARGET_BOARDS",
            up_limit=None,
            down_limit=None,
            raw_close=close_f,
            is_limit_up=None,
            is_limit_down=None,
            touched_limit_up=None,
            is_broken_limit_up=None,
            is_one_word_up=None,
        )
    if is_st is None:
        return LimitStateEvaluation(
            ts_code=ts_code,
            trade_date=trade_date,
            board_group=board_group,
            is_st=None,
            limit_regime_status="UNKNOWN",
            limit_reason="IS_ST_UNKNOWN",
            up_limit=None,
            down_limit=None,
            raw_close=close_f,
            is_limit_up=None,
            is_limit_down=None,
            touched_limit_up=None,
            is_broken_limit_up=None,
            is_one_word_up=None,
        )

    mode, up_pct, down_pct, rule_id = resolve_regime_limit_pct(
        board_group=board_group,
        trade_date=trade_date,
        is_st=is_st,
        list_date=list_date,
        listing_session_ordinal=listing_session_ordinal,
        is_delisting_period=is_delisting_period,
        regime_calendar=cal,
    )
    # 退市整理期：仅当权威 stk_limit 给出合法非哨兵有限上下限价（次日起 ±10%）才判定 ASSESSABLE；
    # 若为哨兵极大值（如整理首日 100 万）或缺失则保守维持 UNKNOWN
    auth_up_d = _to_pos_decimal(auth_up_limit)
    auth_down_d = _to_pos_decimal(auth_down_limit)
    ref_pre = _to_pos_decimal(auth_pre_close) or _to_pos_decimal(raw_pre_close)
    if (
        is_delisting_period is True
        and auth_up_d is not None
        and auth_down_d is not None
    ):
        delist_sentinel = auth_up_d >= _SENTINEL_FLOOR_DEC or (
            ref_pre is not None
            and (
                auth_up_d > ref_pre * _DELIST_UP_CAP_DEC
                or auth_down_d < ref_pre * _DELIST_DOWN_FLOOR_DEC
            )
        )
        if delist_sentinel:
            return LimitStateEvaluation(
                ts_code=ts_code,
                trade_date=trade_date,
                board_group=board_group,
                is_st=is_st,
                limit_regime_status="UNKNOWN",
                limit_reason="DELISTING_PERIOD_SENTINEL_STK_LIMIT",
                up_limit=None,
                down_limit=None,
                raw_close=close_f,
                is_limit_up=None,
                is_limit_down=None,
                touched_limit_up=None,
                is_broken_limit_up=None,
                is_one_word_up=None,
            )
        mode = "LIMIT"
        rule_id = "DELISTING_PERIOD_AUTH_STK_LIMIT"
        if ref_pre is not None and auth_up_d > ref_pre:
            up_pct = ((auth_up_d / ref_pre) - Decimal("1")).quantize(
                _CENT, rounding=ROUND_HALF_UP
            )
            down_pct = (Decimal("1") - (auth_down_d / ref_pre)).quantize(
                _CENT, rounding=ROUND_HALF_UP
            )

    if mode == "NO_LIMIT_REGIME":
        return LimitStateEvaluation(
            ts_code=ts_code,
            trade_date=trade_date,
            board_group=board_group,
            is_st=is_st,
            limit_regime_status="NO_LIMIT_REGIME",
            limit_reason=rule_id,
            up_limit=None,
            down_limit=None,
            raw_close=close_f,
            is_limit_up=None,
            is_limit_down=None,
            touched_limit_up=None,
            is_broken_limit_up=None,
            is_one_word_up=None,
        )
    if mode != "LIMIT":
        return LimitStateEvaluation(
            ts_code=ts_code,
            trade_date=trade_date,
            board_group=board_group,
            is_st=is_st,
            limit_regime_status="UNKNOWN",
            limit_reason=rule_id,
            up_limit=None,
            down_limit=None,
            raw_close=close_f,
            is_limit_up=None,
            is_limit_down=None,
            touched_limit_up=None,
            is_broken_limit_up=None,
            is_one_word_up=None,
        )

    # 权威 stk_limit 优先（须过哨兵防护）；缺失时按已证实制度公式由 pre_close 推导
    up_d = auth_up_d
    down_d = auth_down_d
    source_tag = "AUTH_STK_LIMIT"
    if up_d is None or down_d is None:
        if list_date is None and listing_session_ordinal is None:
            return LimitStateEvaluation(
                ts_code=ts_code,
                trade_date=trade_date,
                board_group=board_group,
                is_st=is_st,
                limit_regime_status="UNKNOWN",
                limit_reason="LEFT_CENSORED_NO_AUTH_STK_LIMIT",
                up_limit=None,
                down_limit=None,
                raw_close=close_f,
                is_limit_up=None,
                is_limit_down=None,
                touched_limit_up=None,
                is_broken_limit_up=None,
                is_one_word_up=None,
            )
        if ref_pre is None or up_pct is None or down_pct is None:
            return LimitStateEvaluation(
                ts_code=ts_code,
                trade_date=trade_date,
                board_group=board_group,
                is_st=is_st,
                limit_regime_status="UNKNOWN",
                limit_reason="LIMIT_PRICE_AND_PRECLOSE_MISSING",
                up_limit=None,
                down_limit=None,
                raw_close=close_f,
                is_limit_up=None,
                is_limit_down=None,
                touched_limit_up=None,
                is_broken_limit_up=None,
                is_one_word_up=None,
            )
        up_d = _quantize_tick(ref_pre * (Decimal("1") + up_pct))
        down_d = _quantize_tick(ref_pre * (Decimal("1") - down_pct))
        source_tag = "DERIVED_FROM_REGIME"
    else:
        up_d = _quantize_tick(up_d)
        down_d = _quantize_tick(down_d)
        # 哨兵限价防护：拒绝无涨跌幅日/源脏值返回的 100 万级或明显背离理论限价的极端哨兵值
        is_sentinel = (
            up_d >= _SENTINEL_FLOOR_DEC
            and (ref_pre is None or up_d > ref_pre * _SENTINEL_RATIO_CAP_DEC)
        ) or (
            ref_pre is not None
            and up_pct is not None
            and up_pct <= Decimal("0.50")
            and up_d > ref_pre * _SENTINEL_RATIO_CAP_DEC
        )
        if is_sentinel:
            return LimitStateEvaluation(
                ts_code=ts_code,
                trade_date=trade_date,
                board_group=board_group,
                is_st=is_st,
                limit_regime_status="UNKNOWN",
                limit_reason=f"AUTH_STK_LIMIT_SENTINEL_ANOMALY:{rule_id}",
                up_limit=None,
                down_limit=None,
                raw_close=close_f,
                is_limit_up=None,
                is_limit_down=None,
                touched_limit_up=None,
                is_broken_limit_up=None,
                is_one_word_up=None,
                is_price_anomaly=True,
            )

    if up_d < down_d:
        return LimitStateEvaluation(
            ts_code=ts_code,
            trade_date=trade_date,
            board_group=board_group,
            is_st=is_st,
            limit_regime_status="UNKNOWN",
            limit_reason="INVALID_LIMIT_BOUNDS_UP_LT_DOWN",
            up_limit=float(up_d),
            down_limit=float(down_d),
            raw_close=close_f,
            is_limit_up=None,
            is_limit_down=None,
            touched_limit_up=None,
            is_broken_limit_up=None,
            is_one_word_up=None,
            is_price_anomaly=True,
        )

    open_d = _to_pos_decimal(raw_open)
    high_d = _to_pos_decimal(raw_high)
    low_d = _to_pos_decimal(raw_low)
    if open_d is None or high_d is None or low_d is None or close_d is None:
        return LimitStateEvaluation(
            ts_code=ts_code,
            trade_date=trade_date,
            board_group=board_group,
            is_st=is_st,
            limit_regime_status="UNKNOWN",
            limit_reason="RAW_OHLC_INCOMPLETE",
            up_limit=float(up_d),
            down_limit=float(down_d),
            raw_close=close_f,
            is_limit_up=None,
            is_limit_down=None,
            touched_limit_up=None,
            is_broken_limit_up=None,
            is_one_word_up=None,
        )

    up_c = _to_cents(up_d)
    down_c = _to_cents(down_d)
    open_c = _to_cents(open_d)
    high_c = _to_cents(high_d)
    low_c = _to_cents(low_d)
    close_c = _to_cents(close_d)

    # OHLC 内部包络校验：严防 low > high 或 open/close 越出 [low, high]
    if (
        low_c > high_c
        or open_c < low_c
        or open_c > high_c
        or close_c < low_c
        or close_c > high_c
    ):
        return LimitStateEvaluation(
            ts_code=ts_code,
            trade_date=trade_date,
            board_group=board_group,
            is_st=is_st,
            limit_regime_status="UNKNOWN",
            limit_reason=f"RAW_OHLC_ENVELOPE_ANOMALY:{rule_id}",
            up_limit=float(up_d),
            down_limit=float(down_d),
            raw_close=close_f,
            is_limit_up=None,
            is_limit_down=None,
            touched_limit_up=None,
            is_broken_limit_up=None,
            is_one_word_up=None,
            is_price_anomaly=True,
        )

    # 越界异常物理分离：OHLC 任一价格（含 open）突破涨跌停限价即标异常且不进入正常 ASSESSABLE
    if (
        open_c > up_c
        or open_c < down_c
        or high_c > up_c
        or low_c < down_c
        or close_c > up_c
        or close_c < down_c
    ):
        return LimitStateEvaluation(
            ts_code=ts_code,
            trade_date=trade_date,
            board_group=board_group,
            is_st=is_st,
            limit_regime_status="UNKNOWN",
            limit_reason=f"PRICE_OUT_OF_LIMIT_ANOMALY:{rule_id}",
            up_limit=float(up_d),
            down_limit=float(down_d),
            raw_close=close_f,
            is_limit_up=None,
            is_limit_down=None,
            touched_limit_up=None,
            is_broken_limit_up=None,
            is_one_word_up=None,
            is_price_anomaly=True,
        )

    is_lu = close_c == up_c
    is_ld = close_c == down_c
    touched_lu = high_c >= up_c
    broken_lu = touched_lu and not is_lu
    one_word_lu = (
        open_c == up_c and high_c == up_c and low_c == up_c and close_c == up_c
    )

    return LimitStateEvaluation(
        ts_code=ts_code,
        trade_date=trade_date,
        board_group=board_group,
        is_st=is_st,
        limit_regime_status="ASSESSABLE",
        limit_reason=f"{rule_id}:{source_tag}",
        up_limit=float(up_d),
        down_limit=float(down_d),
        raw_close=close_f,
        is_limit_up=is_lu,
        is_limit_down=is_ld,
        touched_limit_up=touched_lu,
        is_broken_limit_up=broken_lu,
        is_one_word_up=one_word_lu,
        limit_pct=float(up_pct) if up_pct is not None else None,
    )


def evaluate_streak_series(
    *,
    official_sessions: Sequence[date],
    evals_by_session: Mapping[date, LimitStateEvaluation | None],
    list_date: date | None = None,
) -> dict[date, tuple[int | None, str]]:
    """按官方交易日历递推单股连板天数与状态（EXACT / LOWER_BOUND_ONLY / NA_RESET / UNKNOWN）。"""
    out: dict[date, tuple[int | None, str]] = {}
    prev_state = "LEFT_CENSORED"
    prev_exact: int | None = None
    prev_lb: int | None = None

    for sess in official_sessions:
        # 上市前确定不存在历史连板（重置而非未知缺口）；上市首日无前板
        if list_date is not None and sess < list_date:
            out[sess] = (None, "NA_RESET")
            prev_state = "NA_RESET"
            prev_exact = None
            prev_lb = None
            continue
        if (
            list_date is not None
            and sess == list_date
            and prev_state == "LEFT_CENSORED"
        ):
            prev_state = "NA_RESET"

        ev = evals_by_session.get(sess)
        if ev is None:
            out[sess] = (None, "UNKNOWN")
            prev_state = "UNKNOWN"
            prev_exact = None
            prev_lb = None
            continue
        if (
            ev.limit_regime_status in {"SUSPENDED", "NO_LIMIT_REGIME"}
            or ev.limit_reason == "BAR_STATE_PRE_LISTING"
        ):
            out[sess] = (None, "NA_RESET")
            prev_state = "NA_RESET"
            prev_exact = None
            prev_lb = None
            continue
        if ev.limit_regime_status != "ASSESSABLE" or ev.is_limit_up is None:
            out[sess] = (None, "UNKNOWN")
            prev_state = "UNKNOWN"
            prev_exact = None
            prev_lb = None
            continue
        if ev.is_limit_up is False:
            out[sess] = (0, "EXACT")
            prev_state = "ZERO"
            prev_exact = 0
            prev_lb = 0
            continue

        # ev.is_limit_up is True
        if prev_state in {"ZERO", "NA_RESET"}:
            out[sess] = (1, "EXACT")
            prev_state = "EXACT_STREAK"
            prev_exact = 1
            prev_lb = 1
        elif prev_state == "EXACT_STREAK" and prev_exact is not None:
            k = prev_exact + 1
            out[sess] = (k, "EXACT")
            prev_state = "EXACT_STREAK"
            prev_exact = k
            prev_lb = k
        elif prev_state == "LOWER_BOUND_ONLY" and prev_lb is not None:
            lb = prev_lb + 1
            out[sess] = (lb, "LOWER_BOUND_ONLY")
            prev_state = "LOWER_BOUND_ONLY"
            prev_exact = None
            prev_lb = lb
        else:
            # LEFT_CENSORED 或 UNKNOWN：仅能给出下界 >= 1，绝不误标为 EXACT 首板
            out[sess] = (1, "LOWER_BOUND_ONLY")
            prev_state = "LOWER_BOUND_ONLY"
            prev_exact = None
            prev_lb = 1

    return out


def _extract_open_sessions(trade_cal_df: pl.DataFrame) -> list[date]:
    if trade_cal_df.is_empty():
        return []
    df = trade_cal_df
    if "exchange" in df.columns:
        sse = df.filter(pl.col("exchange").cast(pl.String) == "SSE")
        if not sse.is_empty():
            df = sse
    if "is_open" in df.columns:
        df = df.filter(pl.col("is_open") == 1)
    return sorted(set(df["trade_date"].drop_nulls().to_list()))


def _compute_prior_pattern(
    *,
    sessions: Sequence[date],
    t0_idx: int,
    sym_rows: Mapping[date, dict[str, Any]],
    streak_days: int | None,
    streak_status: str,
) -> tuple[str, float | None, float | None]:
    """严格截止 T0-1 前一官方会话计算前置形态与纯价格前置特征（零前视）。

    注意：当 streak_status == "LOWER_BOUND_ONLY" 时，连板归类因左截尾标 LEFT_CENSORED_PRIOR，
    但只要 T0-1 及前序价格完整合法，仍如实保留 pre_ret5 / pre_pos20 不一刀切清空。
    """
    if t0_idx <= 0:
        return "LEFT_CENSORED_PRIOR", None, None

    prev_sess = sessions[t0_idx - 1]
    prev_row = sym_rows.get(prev_sess)
    if prev_row is None or prev_row.get("bar_state") != "ACTUAL":
        return "LEFT_CENSORED_PRIOR", None, None

    prev_close = prev_row.get("hfq_close")
    pre_ret5: float | None = None
    if prev_close is not None and prev_close > 0 and t0_idx - 6 >= 0:
        base_row = sym_rows.get(sessions[t0_idx - 6])
        if (
            base_row is not None
            and base_row.get("bar_state") == "ACTUAL"
            and base_row.get("hfq_close") is not None
            and base_row["hfq_close"] > 0
        ):
            pre_ret5 = float(prev_close / base_row["hfq_close"] - 1.0)

    pre_pos20: float | None = None
    if prev_close is not None and prev_close > 0 and t0_idx >= 20:
        lows: list[float] = []
        highs: list[float] = []
        valid_20 = True
        for k in range(t0_idx - 20, t0_idx):
            r = sym_rows.get(sessions[k])
            if (
                r is None
                or r.get("bar_state") != "ACTUAL"
                or r.get("hfq_low") is None
                or r.get("hfq_high") is None
            ):
                valid_20 = False
                break
            lows.append(float(r["hfq_low"]))
            highs.append(float(r["hfq_high"]))
        if valid_20 and lows and highs:
            lo = min(lows)
            hi = max(highs)
            if hi > lo and lo <= prev_close <= hi:
                pre_pos20 = float((prev_close - lo) / (hi - lo))

    if streak_status == "LOWER_BOUND_ONLY":
        return "LEFT_CENSORED_PRIOR", pre_ret5, pre_pos20
    if streak_days is not None and streak_days >= 2:
        return "CONTINUATION_BOARD", pre_ret5, pre_pos20
    if pre_pos20 is None:
        return "FIRST_BOARD_SHORT_HISTORY", pre_ret5, pre_pos20
    if pre_pos20 >= LIMIT_PRIOR_HIGH_BREAKOUT_POS20:
        return "FIRST_BOARD_HIGH_BREAKOUT", pre_ret5, pre_pos20
    if pre_pos20 <= LIMIT_PRIOR_LOW_REBOUND_POS20:
        return "FIRST_BOARD_LOW_REBOUND", pre_ret5, pre_pos20
    return "FIRST_BOARD_MID_TREND", pre_ret5, pre_pos20


@dataclass(frozen=True)
class _BirthForwardPathResult:
    rets: dict[int, float | None]
    maturity_mask: int
    estimated_mask: int
    maturity_status: str
    last_matured_date: date | None
    mfe_30d: float | None
    mae_30d: float | None
    mdd_30d: float | None
    ever_relimit: bool | None
    daily_obs: list[dict[str, Any]]


def _evaluate_birth_forward_path(
    *,
    ts_code: str,
    sessions: Sequence[date],
    t0_idx: int,
    as_of_idx: int,
    sym_rows: Mapping[date, dict[str, Any]],
    limit_state_by_date: Mapping[date, tuple[str | None, bool | None]] | None = None,
    collect_daily_obs: bool = False,
) -> _BirthForwardPathResult:
    """单一真相路径内核：同步计算 1..30 逐日观察、期限成熟收益、停牌估价掩码与 MFE/MAE/MDD/ever_relimit。"""
    b_date = sessions[t0_idx]
    t0_row = sym_rows.get(b_date)
    t0_close = (
        float(t0_row["hfq_close"])
        if t0_row is not None
        and t0_row.get("bar_state") == "ACTUAL"
        and t0_row.get("hfq_close") is not None
        and float(t0_row["hfq_close"]) > 0
        else None
    )

    rets: dict[int, float | None] = {h: None for h in OUTCOME_HORIZONS}
    maturity_mask = 0
    estimated_mask = 0
    last_matured: date | None = None
    horizon_bit = {h: bit_idx for bit_idx, h in enumerate(OUTCOME_HORIZONS)}

    max_age = min(ACTIVE_OBSERVATION_SESSIONS, max(0, as_of_idx - t0_idx))
    path_complete = t0_close is not None
    actual_obs_count = 0
    mfe_val: float | None = None
    mae_val: float | None = None
    running_peak = t0_close if t0_close is not None else None
    mdd_val: float | None = None

    relimit_seen = False
    relimit_unknown = limit_state_by_date is None

    daily_obs: list[dict[str, Any]] = []

    for age in range(1, max_age + 1):
        obs_idx = t0_idx + age
        if obs_idx >= len(sessions):
            break
        o_date = sessions[obs_idx]
        o_row = sym_rows.get(o_date)
        b_state = (
            str(o_row.get("bar_state"))
            if o_row is not None and o_row.get("bar_state") is not None
            else "DATA_MISSING"
        )
        o_close = (
            float(o_row["hfq_close"])
            if o_row is not None
            and o_row.get("hfq_close") is not None
            and float(o_row["hfq_close"]) > 0
            else None
        )
        o_high = (
            float(o_row["hfq_high"])
            if o_row is not None
            and o_row.get("hfq_high") is not None
            and float(o_row["hfq_high"]) > 0
            else None
        )
        o_low = (
            float(o_row["hfq_low"])
            if o_row is not None
            and o_row.get("hfq_low") is not None
            and float(o_row["hfq_low"]) > 0
            else None
        )

        # 逐日路径有效价与停牌估价
        cum_ret: float | None = None
        is_estimated = False
        if t0_close is not None:
            if b_state == "ACTUAL" and o_close is not None:
                cum_ret = float(o_close / t0_close - 1.0)
                if o_high is not None and o_low is not None:
                    actual_obs_count += 1
                    hi_ret = float(o_high / t0_close - 1.0)
                    lo_ret = float(o_low / t0_close - 1.0)
                    mfe_val = hi_ret if mfe_val is None else max(mfe_val, hi_ret)
                    mae_val = lo_ret if mae_val is None else min(mae_val, lo_ret)
                    assert running_peak is not None
                    if o_close > running_peak:
                        running_peak = o_close
                    dd_cur = float(o_close / running_peak - 1.0)
                    mdd_val = dd_cur if mdd_val is None else min(mdd_val, dd_cur)
                else:
                    path_complete = False
            elif b_state == "SUSPENDED":
                # 停牌 <= 20 会话允许回溯最近无缺口 ACTUAL 收盘价估价，DATA_MISSING 永不估价
                est_close: float | None = None
                for back in range(1, MAX_SUSPENSION_ESTIMATE_AGE + 1):
                    back_idx = obs_idx - back
                    if back_idx < t0_idx:
                        break
                    br = sym_rows.get(sessions[back_idx])
                    if br is None:
                        break
                    st = br.get("bar_state")
                    if st == "SUSPENDED":
                        continue
                    if (
                        st == "ACTUAL"
                        and br.get("hfq_close") is not None
                        and float(br["hfq_close"]) > 0
                    ):
                        est_close = float(br["hfq_close"])
                    break
                if est_close is not None:
                    cum_ret = float(est_close / t0_close - 1.0)
                    is_estimated = True
            else:
                path_complete = False

        # 再次收盘涨停三态追踪
        day_is_lu: bool | None = None
        if limit_state_by_date is not None:
            st_pair = limit_state_by_date.get(o_date)
            if st_pair is None:
                relimit_unknown = True
            else:
                lim_st, lu_flag = st_pair
                day_is_lu = lu_flag
                if lu_flag is True:
                    relimit_seen = True
                elif lim_st in {"SUSPENDED", "NO_LIMIT_REGIME"} or (
                    lim_st == "ASSESSABLE" and lu_flag is False
                ):
                    pass
                else:
                    relimit_unknown = True

        # 对应到期期限结算
        if age in horizon_bit:
            bit_idx = horizon_bit[age]
            maturity_mask |= 1 << bit_idx
            last_matured = o_date
            if cum_ret is not None:
                rets[age] = cum_ret
                if is_estimated:
                    estimated_mask |= 1 << bit_idx

        if collect_daily_obs:
            obs_ever_relimit: bool | None = (
                True
                if relimit_seen
                else (
                    False
                    if (age >= ACTIVE_OBSERVATION_SESSIONS and not relimit_unknown)
                    else None
                )
            )
            daily_obs.append(
                {
                    "birth_date": b_date,
                    "ts_code": ts_code,
                    "obs_date": o_date,
                    "age": age,
                    "bar_state": b_state,
                    "cum_ret": cum_ret,
                    "is_estimated": is_estimated,
                    "is_limit_up": day_is_lu,
                    "mfe_so_far": mfe_val
                    if (path_complete and actual_obs_count > 0)
                    else None,
                    "mae_so_far": mae_val
                    if (path_complete and actual_obs_count > 0)
                    else None,
                    "mdd_so_far": mdd_val
                    if (path_complete and actual_obs_count > 0)
                    else None,
                    "ever_relimit_so_far": obs_ever_relimit,
                }
            )

    if maturity_mask == 0:
        status = "NOT_DUE"
    elif maturity_mask == (1 << len(OUTCOME_HORIZONS)) - 1:
        status = "ALL_MATURED"
    else:
        status = "PARTIAL_MATURED"

    final_mfe = mfe_val if (path_complete and actual_obs_count > 0) else None
    final_mae = mae_val if (path_complete and actual_obs_count > 0) else None
    final_mdd = mdd_val if (path_complete and actual_obs_count > 0) else None
    final_ever_relimit: bool | None = (
        True
        if relimit_seen
        else (
            False
            if (max_age >= ACTIVE_OBSERVATION_SESSIONS and not relimit_unknown)
            else None
        )
    )
    return _BirthForwardPathResult(
        rets=rets,
        maturity_mask=maturity_mask,
        estimated_mask=estimated_mask,
        maturity_status=status,
        last_matured_date=last_matured,
        mfe_30d=final_mfe,
        mae_30d=final_mae,
        mdd_30d=final_mdd,
        ever_relimit=final_ever_relimit,
        daily_obs=daily_obs,
    )


def _compute_forward_outcomes_for_birth(
    *,
    sessions: Sequence[date],
    t0_idx: int,
    as_of_idx: int,
    sym_rows: Mapping[date, dict[str, Any]],
) -> tuple[dict[int, float | None], int, str, date | None]:
    """按 1/3/5/10/20/30 交易日独立结算成熟收益（委托单一路径内核，兼容历史直接调用）。"""
    res = _evaluate_birth_forward_path(
        ts_code="",
        sessions=sessions,
        t0_idx=t0_idx,
        as_of_idx=as_of_idx,
        sym_rows=sym_rows,
        limit_state_by_date=None,
        collect_daily_obs=False,
    )
    return res.rets, res.maturity_mask, res.maturity_status, res.last_matured_date


def build_limit_daily_observations(
    *,
    birth_events_df: pl.DataFrame,
    price_features_df: pl.DataFrame,
    trade_cal_df: pl.DataFrame,
    as_of_date: date | None = None,
    daily_limit_states_df: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """为已出生涨停事件生成 1..30 交易日逐日观察序列（含停牌估价/MFE/MAE/MDD/再次涨停），严守 as_of_date 截断。

    注意：生产调用必须传入完整 daily_limit_states_df 以准确判定 ever_relimit_so_far；
    未传时仅保守从稀疏涨停表登记已证实涨停日，其余日诚实标 UNKNOWN（返回 None，不误判 False）。
    """
    obs_schema = {
        "birth_date": pl.Date,
        "ts_code": pl.String,
        "obs_date": pl.Date,
        "age": pl.Int32,
        "bar_state": pl.String,
        "cum_ret": pl.Float64,
        "is_estimated": pl.Boolean,
        "is_limit_up": pl.Boolean,
        "mfe_so_far": pl.Float64,
        "mae_so_far": pl.Float64,
        "mdd_so_far": pl.Float64,
        "ever_relimit_so_far": pl.Boolean,
    }
    sessions = _extract_open_sessions(trade_cal_df)
    if birth_events_df.is_empty() or not sessions:
        return pl.DataFrame(schema=obs_schema)
    sess_idx = {d: i for i, d in enumerate(sessions)}
    max_price_date = (
        price_features_df["trade_date"].max()
        if not price_features_df.is_empty()
        else sessions[-1]
    )
    eff_as_of = as_of_date or max_price_date
    if eff_as_of not in sess_idx:
        eligible = [d for d in sessions if d <= eff_as_of]
        if not eligible:
            return pl.DataFrame(schema=obs_schema)
        eff_as_of = eligible[-1]
    as_of_idx = sess_idx[eff_as_of]

    # 按证券组织行情行（仅 <= eff_as_of）
    rows_by_sym: dict[str, dict[date, dict[str, Any]]] = defaultdict(dict)
    pf_cols = [
        c
        for c in (
            "ts_code",
            "trade_date",
            "bar_state",
            "hfq_close",
            "hfq_high",
            "hfq_low",
        )
        if c in price_features_df.columns
    ]
    for row in (
        price_features_df.filter(pl.col("trade_date") <= eff_as_of)
        .select(pf_cols)
        .iter_rows(named=True)
    ):
        rows_by_sym[str(row["ts_code"])][row["trade_date"]] = row

    lim_by_sym: dict[str, dict[date, tuple[str | None, bool | None]]] = defaultdict(
        dict
    )
    if daily_limit_states_df is not None and not daily_limit_states_df.is_empty():
        lim_cols = [
            c
            for c in ("ts_code", "trade_date", "limit_regime_status", "is_limit_up")
            if c in daily_limit_states_df.columns
        ]
        for row in (
            daily_limit_states_df.filter(pl.col("trade_date") <= eff_as_of)
            .select(lim_cols)
            .iter_rows(named=True)
        ):
            lim_by_sym[str(row["ts_code"])][row["trade_date"]] = (
                row.get("limit_regime_status"),
                row.get("is_limit_up"),
            )
    elif "is_limit_up" in birth_events_df.columns:
        for row in (
            birth_events_df.filter(pl.col("trade_date") <= eff_as_of)
            .select(["ts_code", "trade_date", "is_limit_up"])
            .iter_rows()
        ):
            if row[2] is True:
                lim_by_sym[str(row[0])][row[1]] = ("ASSESSABLE", True)

    obs_rows: list[dict[str, Any]] = []
    births = birth_events_df.filter(
        (pl.col("is_limit_up") == True) & (pl.col("trade_date") <= eff_as_of)  # noqa: E712
    )
    for row in births.select(["trade_date", "ts_code"]).iter_rows():
        b_date, sym = row[0], str(row[1])
        b_idx = sess_idx.get(b_date)
        if b_idx is None:
            continue
        path_res = _evaluate_birth_forward_path(
            ts_code=sym,
            sessions=sessions,
            t0_idx=b_idx,
            as_of_idx=as_of_idx,
            sym_rows=rows_by_sym.get(sym, {}),
            limit_state_by_date=lim_by_sym.get(sym) if sym in lim_by_sym else None,
            collect_daily_obs=True,
        )
        obs_rows.extend(path_res.daily_obs)

    if not obs_rows:
        return pl.DataFrame(schema=obs_schema)
    return pl.DataFrame(obs_rows, schema=obs_schema)


def build_limit_events_and_coverage(
    *,
    price_features_df: pl.DataFrame,
    stock_basic_df: pl.DataFrame,
    trade_cal_df: pl.DataFrame,
    cross_section_df: pl.DataFrame | None = None,
    stk_limit_df: pl.DataFrame | None = None,
    regime_calendar: RegimeCalendarContract | None = None,
    as_of_date: date | None = None,
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """一次计算：
    1. daily_limit_states_df（全股全日 up_limit/down_limit 与四态，用于回填 daily_cross_section）
    2. limit_events_df（对齐 LAKE_TABLE_SCHEMAS['limit_events']，含涨停/跌停/炸板事件与 1..30 独立成熟收益）
    3. limit_board_coverage_day_df（对齐 LAKE_TABLE_SCHEMAS['limit_board_coverage_day']，双 ST 覆盖表）
    """
    cal = regime_calendar or _default_regime_calendar()
    sessions = _extract_open_sessions(trade_cal_df)
    if price_features_df.is_empty() or not sessions:
        return (
            pl.DataFrame(schema=_DAILY_STATES_SCHEMA),
            sanitize_df(pl.DataFrame(), "limit_events"),
            sanitize_df(pl.DataFrame(), "limit_board_coverage_day"),
        )

    sess_idx = {d: i for i, d in enumerate(sessions)}
    max_pf_date = price_features_df["trade_date"].max()
    eff_as_of = as_of_date or max_pf_date
    if eff_as_of not in sess_idx:
        eligible = [d for d in sessions if d <= eff_as_of]
        if not eligible:
            return (
                pl.DataFrame(schema=_DAILY_STATES_SCHEMA),
                sanitize_df(pl.DataFrame(), "limit_events"),
                sanitize_df(pl.DataFrame(), "limit_board_coverage_day"),
            )
        eff_as_of = eligible[-1]
    as_of_idx = sess_idx[eff_as_of]

    # 仅保留 <= eff_as_of 的行情行，严格杜绝未来泄露
    pf_cut = price_features_df.filter(pl.col("trade_date") <= eff_as_of)

    # 基础档案映射
    basic_map: dict[str, dict[str, Any]] = {}
    if not stock_basic_df.is_empty():
        cols = [
            c
            for c in ("ts_code", "market", "list_date", "delist_date", "is_bj")
            if c in stock_basic_df.columns
        ]
        for row in stock_basic_df.select(cols).iter_rows(named=True):
            basic_map[str(row["ts_code"])] = row

    # 截面身份/ST/行业映射
    cs_map: dict[tuple[str, date], dict[str, Any]] = {}
    if cross_section_df is not None and not cross_section_df.is_empty():
        cs_cols = [
            c
            for c in (
                "ts_code",
                "trade_date",
                "is_st",
                "is_research_universe",
                "is_delisting_period",
                "sw_l2_code",
            )
            if c in cross_section_df.columns
        ]
        for row in (
            cross_section_df.filter(pl.col("trade_date") <= eff_as_of)
            .select(cs_cols)
            .iter_rows(named=True)
        ):
            cs_map[(str(row["ts_code"]), row["trade_date"])] = row

    # 权威 stk_limit 映射
    stk_map: dict[tuple[str, date], dict[str, Any]] = {}
    if stk_limit_df is not None and not stk_limit_df.is_empty():
        sl_cols = [
            c
            for c in ("ts_code", "trade_date", "up_limit", "down_limit", "pre_close")
            if c in stk_limit_df.columns
        ]
        for row in (
            stk_limit_df.filter(pl.col("trade_date") <= eff_as_of)
            .select(sl_cols)
            .iter_rows(named=True)
        ):
            stk_map[(str(row["ts_code"]), row["trade_date"])] = row

    # 按证券组织行
    rows_by_sym: dict[str, dict[date, dict[str, Any]]] = defaultdict(dict)
    pf_cols = [
        c
        for c in (
            "ts_code",
            "trade_date",
            "bar_state",
            "raw_open",
            "raw_high",
            "raw_low",
            "raw_close",
            "raw_pre_close",
            "hfq_close",
            "hfq_high",
            "hfq_low",
        )
        if c in pf_cut.columns
    ]
    for row in pf_cut.select(pf_cols).iter_rows(named=True):
        rows_by_sym[str(row["ts_code"])][row["trade_date"]] = row

    # 计算每只股票的上市会话序号辅助
    evals_by_sym: dict[str, dict[date, LimitStateEvaluation]] = {}
    streaks_by_sym: dict[str, dict[date, tuple[int | None, str]]] = {}

    daily_state_records: list[dict[str, Any]] = []
    event_records: list[dict[str, Any]] = []

    # 双 ST 覆盖表按 (trade_date, board_group) 聚合桶
    cov_buckets: dict[tuple[date, str], dict[str, int]] = defaultdict(
        lambda: {
            "n_total": 0,
            "k_limit_up": 0,
            "n_total_ex_st": 0,
            "k_limit_up_ex_st": 0,
            "st_limit_up_count": 0,
            "excluded_st": 0,
            "touched_not_closed": 0,
            "limit_data_missing": 0,
            "unknown_outside_roster": 0,
        }
    )

    present_dates = sorted(set(pf_cut["trade_date"].drop_nulls().to_list()))
    active_sessions = [d for d in sessions if present_dates[0] <= d <= eff_as_of]

    for sym, sym_rows in sorted(rows_by_sym.items()):
        basic = basic_map.get(sym)
        in_roster = basic is not None
        board_group = resolve_board_group(
            sym,
            market=basic.get("market") if basic else None,
            is_bj=basic.get("is_bj") if basic else None,
        )
        list_dt = basic.get("list_date") if basic else None
        list_idx = sess_idx.get(list_dt) if list_dt is not None else None
        if list_dt is not None and list_idx is None:
            # list_date 可能是非交易日或早于日历起点：找第一个 >= list_date 的官方会话
            for i_s, s_d in enumerate(sessions):
                if s_d >= list_dt:
                    list_idx = i_s
                    break

        sym_evals: dict[date, LimitStateEvaluation] = {}
        for td in active_sessions:
            r = sym_rows.get(td)
            if r is None:
                continue
            cs = cs_map.get((sym, td))
            sl = stk_map.get((sym, td))
            # 严格保留 UNKNOWN（None）：缺截面行或缺 is_st 时严禁静默默认 False
            is_st_val = cs.get("is_st") if cs is not None else None
            if cs is not None and "is_delisting_period" in cs:
                is_delist_p: bool | None = (
                    None
                    if cs["is_delisting_period"] is None
                    else bool(cs["is_delisting_period"])
                )
            else:
                is_delist_p = False
            td_idx = sess_idx.get(td)
            ordinal: int | None = None
            if (
                list_dt is not None
                and list_dt >= sessions[0]
                and list_idx is not None
                and td_idx is not None
                and td >= list_dt
            ):
                # 严禁在 list_dt < sessions[0] 时强赋 999 绕过前 5 日保护；交由 resolve_regime_limit_pct 自然日边界裁决
                ordinal = td_idx - list_idx + 1

            ev = evaluate_limit_state_row(
                ts_code=sym,
                trade_date=td,
                board_group=board_group,
                bar_state=r.get("bar_state"),
                is_st=is_st_val,
                is_delisting_period=is_delist_p,
                list_date=list_dt,
                listing_session_ordinal=ordinal,
                raw_open=r.get("raw_open"),
                raw_high=r.get("raw_high"),
                raw_low=r.get("raw_low"),
                raw_close=r.get("raw_close"),
                raw_pre_close=r.get("raw_pre_close"),
                auth_up_limit=sl.get("up_limit") if sl else None,
                auth_down_limit=sl.get("down_limit") if sl else None,
                auth_pre_close=sl.get("pre_close") if sl else None,
                regime_calendar=cal,
            )
            sym_evals[td] = ev

            # 双 ST 覆盖表统计（严格区分名录内目标三板 vs 名录外；退市整理期隔离出正式分母）
            if not in_roster:
                if board_group in TARGET_BOARDS:
                    cov_buckets[(td, board_group)]["unknown_outside_roster"] += 1
                continue

            if board_group not in TARGET_BOARDS:
                continue
            # 未上市/已退市/退市整理期不进当日覆盖表分母
            b_state = r.get("bar_state")
            if b_state in {"PRE_LISTING", "POST_DELISTING"} or is_delist_p is True:
                continue
            bucket = cov_buckets[(td, board_group)]
            if ev.limit_regime_status == "ASSESSABLE":
                bucket["n_total"] += 1
                if ev.is_limit_up is True:
                    bucket["k_limit_up"] += 1
                if ev.is_st is True:
                    bucket["excluded_st"] += 1
                    if ev.is_limit_up is True:
                        bucket["st_limit_up_count"] += 1
                else:
                    bucket["n_total_ex_st"] += 1
                    if ev.is_limit_up is True:
                        bucket["k_limit_up_ex_st"] += 1
                if ev.is_broken_limit_up is True:
                    bucket["touched_not_closed"] += 1
            elif ev.limit_regime_status == "UNKNOWN":
                bucket["limit_data_missing"] += 1

        evals_by_sym[sym] = sym_evals
        streaks = evaluate_streak_series(
            official_sessions=active_sessions,
            evals_by_session=sym_evals,
            list_date=list_dt,
        )
        streaks_by_sym[sym] = streaks

        # 补齐下游 risk_priority_engine 所需的全部每日限价与连板状态列
        for td, ev in sym_evals.items():
            s_days, s_status = streaks.get(td, (None, "UNKNOWN"))
            daily_state_records.append(
                {
                    "trade_date": td,
                    "ts_code": sym,
                    "board_group": ev.board_group,
                    "is_st": ev.is_st,
                    "up_limit": ev.up_limit,
                    "down_limit": ev.down_limit,
                    "limit_pct": ev.limit_pct,
                    "limit_regime_status": ev.limit_regime_status,
                    "is_limit_up": ev.is_limit_up,
                    "is_limit_down": ev.is_limit_down,
                    "touched_limit_up": ev.touched_limit_up,
                    "is_broken_limit_up": ev.is_broken_limit_up,
                    "is_one_word_up": ev.is_one_word_up,
                    "streak_days": s_days,
                    "streak_status": s_status,
                }
            )

        # 名录外股票已计入覆盖表 unknown_outside_roster，严格隔离不写入正式 limit_events（与覆盖表/共性口径一致）
        if not in_roster:
            continue

        sym_limit_lookup = {
            d_k: (ev_k.limit_regime_status, ev_k.is_limit_up)
            for d_k, ev_k in sym_evals.items()
        }

        # 生成 limit_events 行（保留所有涨停、跌停、炸板及越界异常事件）
        for td, ev in sym_evals.items():
            is_event = bool(
                ev.is_limit_up is True
                or ev.is_limit_down is True
                or ev.is_broken_limit_up is True
                or ev.is_price_anomaly
            )
            if not is_event:
                continue
            streak_days, streak_status = streaks.get(td, (None, "UNKNOWN"))
            cs = cs_map.get((sym, td))
            sw_l2 = str(cs["sw_l2_code"]) if cs and cs.get("sw_l2_code") else None
            t0_idx = sess_idx[td]

            if ev.is_limit_up is True:
                prior_pattern, pre_ret5, pre_pos20 = _compute_prior_pattern(
                    sessions=sessions,
                    t0_idx=t0_idx,
                    sym_rows=sym_rows,
                    streak_days=streak_days,
                    streak_status=streak_status,
                )
                path_res = _evaluate_birth_forward_path(
                    ts_code=sym,
                    sessions=sessions,
                    t0_idx=t0_idx,
                    as_of_idx=as_of_idx,
                    sym_rows=sym_rows,
                    limit_state_by_date=sym_limit_lookup,
                    collect_daily_obs=False,
                )
                fwd_rets = path_res.rets
                fwd_mask = path_res.maturity_mask
                fwd_est_mask = path_res.estimated_mask
                fwd_status = path_res.maturity_status
                fwd_last_dt = path_res.last_matured_date
                fwd_mfe = path_res.mfe_30d
                fwd_mae = path_res.mae_30d
                fwd_mdd = path_res.mdd_30d
                fwd_ever_relimit = path_res.ever_relimit
            else:
                prior_pattern, pre_ret5, pre_pos20 = None, None, None
                fwd_rets = {h: None for h in OUTCOME_HORIZONS}
                fwd_mask = 0
                fwd_est_mask = 0
                fwd_status = "NOT_APPLICABLE"
                fwd_last_dt = None
                fwd_mfe = None
                fwd_mae = None
                fwd_mdd = None
                fwd_ever_relimit = None

            event_records.append(
                {
                    "trade_date": td,
                    "ts_code": sym,
                    "board_group": ev.board_group,
                    "is_st": ev.is_st,
                    "limit_regime_status": ev.limit_regime_status,
                    "limit_reason": ev.limit_reason,
                    "up_limit": ev.up_limit,
                    "down_limit": ev.down_limit,
                    "raw_close": ev.raw_close,
                    "is_limit_up": ev.is_limit_up,
                    "is_limit_down": ev.is_limit_down,
                    "is_broken_limit_up": ev.is_broken_limit_up,
                    "is_one_word_up": ev.is_one_word_up,
                    "streak_days": streak_days,
                    "streak_status": streak_status,
                    "sw_l2_code": sw_l2,
                    "prior_pattern": prior_pattern,
                    "pre_ret5": pre_ret5,
                    "pre_pos20": pre_pos20,
                    "fwd_ret_1d": fwd_rets[1],
                    "fwd_ret_3d": fwd_rets[3],
                    "fwd_ret_5d": fwd_rets[5],
                    "fwd_ret_10d": fwd_rets[10],
                    "fwd_ret_20d": fwd_rets[20],
                    "fwd_ret_30d": fwd_rets[30],
                    "fwd_maturity_mask": fwd_mask,
                    "fwd_estimated_mask": fwd_est_mask,
                    "fwd_maturity_status": fwd_status,
                    "fwd_last_matured_date": fwd_last_dt,
                    "fwd_mfe_30d": fwd_mfe,
                    "fwd_mae_30d": fwd_mae,
                    "fwd_mdd_30d": fwd_mdd,
                    "fwd_ever_relimit": fwd_ever_relimit,
                }
            )

    # 覆盖表展开为完整三板行
    cov_records: list[dict[str, Any]] = []
    for td in present_dates:
        for b in TARGET_BOARDS:
            d = cov_buckets.get((td, b))
            if d is None:
                cov_records.append(
                    {
                        "trade_date": td,
                        "board_group": b,
                        "n_total": 0,
                        "k_limit_up": 0,
                        "n_total_ex_st": 0,
                        "k_limit_up_ex_st": 0,
                        "st_limit_up_count": 0,
                        "excluded_st": 0,
                        "touched_not_closed": 0,
                        "limit_data_missing": 0,
                        "unknown_outside_roster": 0,
                    }
                )
            else:
                cov_records.append({"trade_date": td, "board_group": b, **d})

    daily_states_df = (
        pl.DataFrame(daily_state_records, schema=_DAILY_STATES_SCHEMA)
        if daily_state_records
        else pl.DataFrame(schema=_DAILY_STATES_SCHEMA)
    )
    events_df = sanitize_df(
        pl.DataFrame(event_records, infer_schema_length=None)
        if event_records
        else pl.DataFrame(),
        "limit_events",
    )
    coverage_df = sanitize_df(
        pl.DataFrame(cov_records, infer_schema_length=None)
        if cov_records
        else pl.DataFrame(),
        "limit_board_coverage_day",
    )
    return daily_states_df, events_df, coverage_df


def refresh_limit_events_maturity(
    *,
    existing_events_df: pl.DataFrame,
    price_features_df: pl.DataFrame,
    trade_cal_df: pl.DataFrame,
    as_of_date: date,
    dirty_dates: Sequence[date] | None = None,
    daily_limit_states_df: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """跨年/增量补写未成熟涨停事件的远期收益与路径特征，严格冻结出生事实列（绝不篡改）。"""
    if existing_events_df.is_empty():
        return sanitize_df(existing_events_df, "limit_events")
    sessions = _extract_open_sessions(trade_cal_df)
    sess_idx = {d: i for i, d in enumerate(sessions)}
    if as_of_date not in sess_idx:
        eligible = [d for d in sessions if d <= as_of_date]
        if not eligible:
            return sanitize_df(existing_events_df, "limit_events")
        as_of_date = eligible[-1]
    as_of_idx = sess_idx[as_of_date]

    pf_cut = price_features_df.filter(pl.col("trade_date") <= as_of_date)
    pf_cols = [
        c
        for c in (
            "ts_code",
            "trade_date",
            "bar_state",
            "hfq_close",
            "hfq_high",
            "hfq_low",
        )
        if c in pf_cut.columns
    ]
    rows_by_sym: dict[str, dict[date, dict[str, Any]]] = defaultdict(dict)
    for row in pf_cut.select(pf_cols).iter_rows(named=True):
        rows_by_sym[str(row["ts_code"])][row["trade_date"]] = row

    lim_by_sym: dict[str, dict[date, tuple[str | None, bool | None]]] = defaultdict(
        dict
    )
    if daily_limit_states_df is not None and not daily_limit_states_df.is_empty():
        lim_cols = [
            c
            for c in ("ts_code", "trade_date", "limit_regime_status", "is_limit_up")
            if c in daily_limit_states_df.columns
        ]
        for row in (
            daily_limit_states_df.filter(pl.col("trade_date") <= as_of_date)
            .select(lim_cols)
            .iter_rows(named=True)
        ):
            lim_by_sym[str(row["ts_code"])][row["trade_date"]] = (
                row.get("limit_regime_status"),
                row.get("is_limit_up"),
            )

    all_matured_mask = (1 << len(OUTCOME_HORIZONS)) - 1
    dirty_set = set(dirty_dates) if dirty_dates else set()
    updated_rows: list[dict[str, Any]] = []
    for row in existing_events_df.iter_rows(named=True):
        rec = dict(row)
        td = rec["trade_date"]
        cur_mask = int(rec.get("fwd_maturity_mask") or 0)
        cur_est_mask = int(rec.get("fwd_estimated_mask") or 0)
        has_unsettled_due = any(
            bool(cur_mask & (1 << bit_idx)) and rec.get(f"fwd_ret_{h}d") is None
            for bit_idx, h in enumerate(OUTCOME_HORIZONS)
        )
        t0_i = sess_idx.get(td)
        window_hit_dirty = False
        if dirty_set and t0_i is not None:
            win_end_i = min(len(sessions) - 1, t0_i + max(OUTCOME_HORIZONS))
            window_hit_dirty = any(
                sessions[k] in dirty_set for k in range(t0_i, win_end_i + 1)
            )
        if (
            rec.get("is_limit_up") is True
            and td <= as_of_date
            and t0_i is not None
            and (cur_mask < all_matured_mask or has_unsettled_due or window_hit_dirty)
        ):
            sym_str = str(rec["ts_code"])
            sym_rows = rows_by_sym.get(sym_str, {})
            t0_row = sym_rows.get(td)
            t0_has_valid_close = (
                t0_row is not None
                and t0_row.get("bar_state") == "ACTUAL"
                and t0_row.get("hfq_close") is not None
                and float(t0_row["hfq_close"]) > 0
            )
            if t0_has_valid_close:
                path_res = _evaluate_birth_forward_path(
                    ts_code=sym_str,
                    sessions=sessions,
                    t0_idx=t0_i,
                    as_of_idx=as_of_idx,
                    sym_rows=sym_rows,
                    limit_state_by_date=lim_by_sym.get(sym_str)
                    if sym_str in lim_by_sym
                    else None,
                    collect_daily_obs=False,
                )
                merged_mask = cur_mask | path_res.maturity_mask
                merged_est_mask = cur_est_mask
                for bit_idx, h in enumerate(OUTCOME_HORIZONS):
                    bit_val = 1 << bit_idx
                    if not (path_res.maturity_mask & bit_val):
                        continue
                    col_k = f"fwd_ret_{h}d"
                    due_i = t0_i + h
                    due_in_dirty = bool(
                        dirty_set
                        and due_i < len(sessions)
                        and any(
                            sessions[k] in dirty_set for k in range(t0_i, due_i + 1)
                        )
                    )
                    if (
                        not (cur_mask & bit_val)
                        or rec.get(col_k) is None
                        or due_in_dirty
                    ):
                        rec[col_k] = path_res.rets[h]
                        if path_res.estimated_mask & bit_val:
                            merged_est_mask |= bit_val
                        else:
                            merged_est_mask &= ~bit_val
                rec["fwd_maturity_mask"] = merged_mask
                rec["fwd_estimated_mask"] = merged_est_mask
                rec["fwd_maturity_status"] = (
                    "ALL_MATURED"
                    if merged_mask == all_matured_mask
                    else "PARTIAL_MATURED"
                    if merged_mask > 0
                    else "NOT_DUE"
                )
                if path_res.last_matured_date is not None and (
                    rec.get("fwd_last_matured_date") is None
                    or path_res.last_matured_date > rec["fwd_last_matured_date"]
                ):
                    rec["fwd_last_matured_date"] = path_res.last_matured_date
                rec["fwd_mfe_30d"] = path_res.mfe_30d
                rec["fwd_mae_30d"] = path_res.mae_30d
                rec["fwd_mdd_30d"] = path_res.mdd_30d
                if (
                    path_res.ever_relimit is not None
                    or rec.get("fwd_ever_relimit") is None
                ):
                    rec["fwd_ever_relimit"] = path_res.ever_relimit
        updated_rows.append(rec)

    return sanitize_df(
        pl.DataFrame(updated_rows, infer_schema_length=None), "limit_events"
    )


# ============================================================================
# 工作项 14：分制度涨停共性与演化（修名录外污染 + 剔 ST 重算期望 + 成员迁移）
# ============================================================================


def compute_sector_limit_commonality_and_evolution(
    *,
    daily_limit_states_df: pl.DataFrame,
    limit_events_df: pl.DataFrame,
    limit_board_coverage_df: pl.DataFrame,
    stock_basic_df: pl.DataFrame,
    cross_section_df: pl.DataFrame,
    sw_members_df: pl.DataFrame,
    trade_cal_df: pl.DataFrame,
    sector_levels: Sequence[str] = ("L1", "L2", "L3"),
) -> pl.DataFrame:
    """按申万 PIT 行业（L1/L2/L3）× 证券板别制度计算分制度涨停共性与相邻会话演化。

    保证：
    1. 名录外股票物理隔离，不计入行业分母 n(g,b) 或分子 k(g,b)；
    2. 全口径与剔 ST 口径分别按 Σ n(g,b) * K(b) / N(b) 独立精确计算（Fraction）；
    3. 零期望时 lift 置 None（绝不除零）；
    4. 相邻会话演化严格区分同家数不同成员的 continued / added / left 与行业成员迁移（migrated_in / migrated_out）；
       前一个官方会话缺失时演化字段置 None（不跨缺口补值）。
    """
    out_schema = {
        "trade_date": pl.Date,
        "sector_level": pl.String,
        "sector_code": pl.String,
        "limit_up_count": pl.Int32,
        "limit_up_count_ex_st": pl.Int32,
        "expected_limit_up": pl.Float64,
        "excess_limit_up": pl.Float64,
        "expected_limit_up_ex_st": pl.Float64,
        "excess_limit_up_ex_st": pl.Float64,
        "commonality_lift": pl.Float64,
        "commonality_lift_ex_st": pl.Float64,
        "evolution_status": pl.String,
        "evolution_continued": pl.Int32,
        "evolution_added": pl.Int32,
        "evolution_left": pl.Int32,
        "evolution_migrated_in": pl.Int32,
        "evolution_migrated_out": pl.Int32,
        "evolution_streak_days": pl.Int32,
        "evolution_continued_ex_st": pl.Int32,
        "evolution_added_ex_st": pl.Int32,
        "evolution_left_ex_st": pl.Int32,
        "evolution_migrated_in_ex_st": pl.Int32,
        "evolution_migrated_out_ex_st": pl.Int32,
        "evolution_streak_days_ex_st": pl.Int32,
    }
    if (
        daily_limit_states_df.is_empty()
        or sw_members_df.is_empty()
        or limit_board_coverage_df.is_empty()
    ):
        return pl.DataFrame(schema=out_schema)

    sessions = _extract_open_sessions(trade_cal_df)
    prev_session_map: dict[date, date | None] = {
        sessions[i]: (sessions[i - 1] if i > 0 else None) for i in range(len(sessions))
    }

    # 名录内合法研究板别股票集合与上市/退市日
    roster_board: dict[str, str] = {}
    list_date_map: dict[str, date | None] = {}
    delist_date_map: dict[str, date | None] = {}
    if not stock_basic_df.is_empty():
        cols = [
            c
            for c in ("ts_code", "market", "is_bj", "list_date", "delist_date")
            if c in stock_basic_df.columns
        ]
        for row in stock_basic_df.select(cols).iter_rows(named=True):
            sym = str(row["ts_code"])
            bg = resolve_board_group(
                sym, market=row.get("market"), is_bj=row.get("is_bj")
            )
            if bg in TARGET_BOARDS:
                roster_board[sym] = bg
                list_date_map[sym] = row.get("list_date")
                delist_date_map[sym] = row.get("delist_date")

    # 当日 ST / 退市整理期 / K线状态映射
    st_map: dict[tuple[str, date], bool] = {}
    delist_period_set: set[tuple[str, date]] = set()
    outside_listing_set: set[tuple[str, date]] = set()
    if not cross_section_df.is_empty():
        cs_cols = [
            c
            for c in (
                "ts_code",
                "trade_date",
                "is_st",
                "is_delisting_period",
                "bar_state",
            )
            if c in cross_section_df.columns
        ]
        for row in cross_section_df.select(cs_cols).iter_rows(named=True):
            key = (str(row["ts_code"]), row["trade_date"])
            if row.get("is_st") is not None:
                st_map[key] = bool(row["is_st"])
            if row.get("is_delisting_period") is True:
                delist_period_set.add(key)
            if row.get("bar_state") in {"PRE_LISTING", "POST_DELISTING"}:
                outside_listing_set.add(key)

    # 涨停收盘集合
    lu_set: set[tuple[str, date]] = set()
    if not limit_events_df.is_empty():
        for row in (
            limit_events_df.filter(pl.col("is_limit_up") == True)  # noqa: E712
            .select(["ts_code", "trade_date"])
            .iter_rows()
        ):
            lu_set.add((str(row[0]), row[1]))

    # 每日全股限价状态索引（记录 ASSESSABLE 与 UNKNOWN 以便严格校验行业覆盖完整性）
    assessable_by_day: dict[date, dict[str, tuple[str, bool | None, bool]]] = (
        defaultdict(dict)
    )
    status_by_day: dict[date, dict[str, str]] = defaultdict(dict)
    all_state_dates: set[date] = set()
    for row in daily_limit_states_df.select(
        ["trade_date", "ts_code", "limit_regime_status"]
    ).iter_rows():
        td, sym, status = row[0], str(row[1]), str(row[2])
        all_state_dates.add(td)
        bg = roster_board.get(sym)
        if bg is None:
            continue
        if (sym, td) in delist_period_set or (sym, td) in outside_listing_set:
            continue
        status_by_day[td][sym] = status
        if status != "ASSESSABLE":
            continue
        is_st = st_map.get((sym, td))
        is_lu = (sym, td) in lu_set
        assessable_by_day[td][sym] = (bg, is_st, is_lu)

    # 市场覆盖表索引
    mkt_cov: dict[tuple[date, str], tuple[int, int, int, int]] = {}
    for row in limit_board_coverage_df.select(
        [
            "trade_date",
            "board_group",
            "n_total",
            "k_limit_up",
            "n_total_ex_st",
            "k_limit_up_ex_st",
        ]
    ).iter_rows():
        mkt_cov[(row[0], str(row[1]))] = (
            int(row[2] or 0),
            int(row[3] or 0),
            int(row[4] or 0),
            int(row[5] or 0),
        )

    # 预解析申万 PIT 区间表
    level_col_map = {"L1": "l1_code", "L2": "l2_code", "L3": "l3_code"}
    sw_intervals: list[tuple[str, date, date, dict[str, str | None]]] = []
    sw_cols = [
        c
        for c in ("ts_code", "in_date", "out_date", "l1_code", "l2_code", "l3_code")
        if c in sw_members_df.columns
    ]
    open_end_sentinel = get_open_end_date_sentinel()
    for row in sw_members_df.select(sw_cols).iter_rows(named=True):
        sym = str(row["ts_code"])
        in_d = row["in_date"]
        out_d = row.get("out_date") or open_end_sentinel
        if in_d is None:
            continue
        codes = {
            lvl: (str(row[col]) if col in row and row[col] is not None else None)
            for lvl, col in level_col_map.items()
        }
        sw_intervals.append((sym, in_d, out_d, codes))

    dates_sorted = sorted(all_state_dates)
    records: list[dict[str, Any]] = []

    # 演化前态：key = (sector_level, sector_code)
    # 存 (td, lu_all, lu_ex_st, complete_all, complete_ex_st, streak_all, streak_ex_st)
    prev_sector_state: dict[
        tuple[str, str],
        tuple[date, frozenset[str], frozenset[str], bool, bool, int | None, int | None],
    ] = {}
    # 仅保留上一交易日的全市场 (lvl, sym) -> 唯一归属 sector_code，O(N) 内存杜绝 1500 日全历史字典膨胀（P1-B）
    last_td_seen: date | None = None
    last_sym_sector: dict[tuple[str, str], str] = {}

    for td in dates_sorted:
        day_assess = assessable_by_day.get(td, {})
        day_statuses = status_by_day.get(td, {})
        # 解析当日 PIT 行业成员（仅收名录内在市非退市整理期股票，隔离双行业冲突）
        sym_lvl_codes: dict[tuple[str, str], set[str]] = defaultdict(set)
        for sym, in_d, out_d, codes in sw_intervals:
            if not (in_d <= td <= out_d):
                continue
            if sym not in roster_board:
                continue
            l_dt = list_date_map.get(sym)
            dl_dt = delist_date_map.get(sym)
            if (l_dt is not None and td < l_dt) or (dl_dt is not None and td > dl_dt):
                continue
            if (sym, td) in delist_period_set or (sym, td) in outside_listing_set:
                continue
            for lvl in sector_levels:
                sc = codes.get(lvl)
                if sc:
                    sym_lvl_codes[(lvl, sym)].add(sc)

        curr_sym_sector: dict[tuple[str, str], str] = {}
        sec_members_by_lvl: dict[tuple[str, str], set[str]] = defaultdict(set)
        for (lvl, sym), sc_set in sym_lvl_codes.items():
            if len(sc_set) == 1:
                only_sc = next(iter(sc_set))
                curr_sym_sector[(lvl, sym)] = only_sc
                sec_members_by_lvl[(lvl, only_sc)].add(sym)

        prev_official = prev_session_map.get(td)
        prev_sym_map = (
            last_sym_sector
            if (prev_official is not None and last_td_seen == prev_official)
            else {}
        )

        # 若昨日存在活跃涨停行业但今日全退潮（甚至无新增），只要今日有成员均已在 sec_members_by_lvl 中
        for (lvl, sc), roster_members_set in sorted(sec_members_by_lvl.items()):
            roster_members = frozenset(roster_members_set)
            n_g_b: dict[str, int] = {b: 0 for b in TARGET_BOARDS}
            k_g_b: dict[str, int] = {b: 0 for b in TARGET_BOARDS}
            n_g_b_ex: dict[str, int] = {b: 0 for b in TARGET_BOARDS}
            k_g_b_ex: dict[str, int] = {b: 0 for b in TARGET_BOARDS}
            curr_lu_syms: set[str] = set()
            curr_lu_ex_syms: set[str] = set()
            has_unknown_all = False
            has_unknown_ex = False

            for sym in roster_members:
                st_str = day_statuses.get(sym)
                if st_str is None or st_str == "UNKNOWN":
                    has_unknown_all = True
                    if st_map.get((sym, td)) is not True:
                        has_unknown_ex = True
                    continue
                info = day_assess.get(sym)
                if info is None:
                    # SUSPENDED / NO_LIMIT_REGIME：已知非涨停，不损害完整性
                    continue
                bg, is_st, is_lu = info
                n_g_b[bg] += 1
                if is_lu:
                    k_g_b[bg] += 1
                    curr_lu_syms.add(sym)
                if is_st is False:
                    n_g_b_ex[bg] += 1
                    if is_lu:
                        k_g_b_ex[bg] += 1
                        curr_lu_ex_syms.add(sym)
                elif is_st is None:
                    has_unknown_ex = True

            curr_complete_all = not has_unknown_all
            curr_complete_ex = not has_unknown_ex

            k_total = sum(k_g_b.values())
            k_ex_st = sum(k_g_b_ex.values())

            # 全口径与剔 ST 分制度期望
            exp_all = Fraction(0)
            exp_ex = Fraction(0)
            valid_all = True
            valid_ex = True
            for b in TARGET_BOARDS:
                n_mkt, k_mkt, n_mkt_ex, k_mkt_ex = mkt_cov.get((td, b), (0, 0, 0, 0))
                if n_mkt > 0:
                    exp_all += Fraction(n_g_b[b] * k_mkt, n_mkt)
                elif n_g_b[b] > 0:
                    valid_all = False
                if n_mkt_ex > 0:
                    exp_ex += Fraction(n_g_b_ex[b] * k_mkt_ex, n_mkt_ex)
                elif n_g_b_ex[b] > 0:
                    valid_ex = False

            exp_all_f = float(exp_all) if valid_all else None
            exc_all_f = float(Fraction(k_total) - exp_all) if valid_all else None
            lift_all_f = (
                float(Fraction(k_total) / exp_all)
                if valid_all and exp_all > 0
                else None
            )

            exp_ex_f = float(exp_ex) if valid_ex else None
            exc_ex_f = float(Fraction(k_ex_st) - exp_ex) if valid_ex else None
            lift_ex_f = (
                float(Fraction(k_ex_st) / exp_ex) if valid_ex and exp_ex > 0 else None
            )

            # 严格相邻官方会话演化（全口径 + 剔 ST 独立口径 + 覆盖完整性守卫 + 真实跨行业迁移）
            curr_lu_fset = frozenset(curr_lu_syms)
            curr_lu_ex_fset = frozenset(curr_lu_ex_syms)
            prev_rec = prev_sector_state.get((lvl, sc))

            evo_status = "UNKNOWN"
            evo_cont: int | None = None
            evo_add: int | None = None
            evo_left: int | None = None
            evo_mig_in: int | None = None
            evo_mig_out: int | None = None
            streak: int | None = 0 if (k_total == 0 and curr_complete_all) else None

            evo_cont_ex: int | None = None
            evo_add_ex: int | None = None
            evo_left_ex: int | None = None
            evo_mig_in_ex: int | None = None
            evo_mig_out_ex: int | None = None
            streak_ex: int | None = 0 if (k_ex_st == 0 and curr_complete_ex) else None

            if (
                prev_rec is not None
                and prev_official is not None
                and prev_rec[0] == prev_official
            ):
                (
                    _,
                    prev_lu_fset,
                    prev_lu_ex_fset,
                    prev_comp_all,
                    prev_comp_ex,
                    prev_streak,
                    prev_streak_ex,
                ) = prev_rec

                if curr_complete_all and prev_comp_all:
                    evo_status = "COMPLETE"
                    continued_set = curr_lu_fset & prev_lu_fset
                    added_set = curr_lu_fset - prev_lu_fset
                    left_set = prev_lu_fset - curr_lu_fset
                    # 严格迁移判定：须证实对侧属于另一个同级行业（不把新上市误算迁入、不把退市误算迁出）
                    mig_in = frozenset(
                        s
                        for s in added_set
                        if prev_sym_map.get((lvl, s)) not in (None, sc)
                    )
                    mig_out = frozenset(
                        s
                        for s in left_set
                        if curr_sym_sector.get((lvl, s)) not in (None, sc)
                    )
                    evo_cont = len(continued_set)
                    evo_add = len(added_set)
                    evo_left = len(left_set)
                    evo_mig_in = len(mig_in)
                    evo_mig_out = len(mig_out)
                    if k_total == 0:
                        streak = 0
                    elif prev_streak is not None:
                        streak = prev_streak + 1
                    else:
                        streak = None
                else:
                    evo_status = "PARTIAL"
                    streak = 0 if (k_total == 0 and curr_complete_all) else None

                if curr_complete_ex and prev_comp_ex:
                    cont_ex = curr_lu_ex_fset & prev_lu_ex_fset
                    add_ex = curr_lu_ex_fset - prev_lu_ex_fset
                    left_ex = prev_lu_ex_fset - curr_lu_ex_fset
                    mig_in_ex = frozenset(
                        s
                        for s in add_ex
                        if prev_sym_map.get((lvl, s)) not in (None, sc)
                    )
                    mig_out_ex = frozenset(
                        s
                        for s in left_ex
                        if curr_sym_sector.get((lvl, s)) not in (None, sc)
                    )
                    evo_cont_ex = len(cont_ex)
                    evo_add_ex = len(add_ex)
                    evo_left_ex = len(left_ex)
                    evo_mig_in_ex = len(mig_in_ex)
                    evo_mig_out_ex = len(mig_out_ex)
                    if k_ex_st == 0:
                        streak_ex = 0
                    elif prev_streak_ex is not None:
                        streak_ex = prev_streak_ex + 1
                    else:
                        streak_ex = None
                else:
                    streak_ex = 0 if (k_ex_st == 0 and curr_complete_ex) else None

            prev_sector_state[(lvl, sc)] = (
                td,
                curr_lu_fset,
                curr_lu_ex_fset,
                curr_complete_all,
                curr_complete_ex,
                streak,
                streak_ex,
            )

            records.append(
                {
                    "trade_date": td,
                    "sector_level": lvl,
                    "sector_code": sc,
                    "limit_up_count": k_total,
                    "limit_up_count_ex_st": k_ex_st,
                    "expected_limit_up": exp_all_f,
                    "excess_limit_up": exc_all_f,
                    "expected_limit_up_ex_st": exp_ex_f,
                    "excess_limit_up_ex_st": exc_ex_f,
                    "commonality_lift": lift_all_f,
                    "commonality_lift_ex_st": lift_ex_f,
                    "evolution_status": evo_status,
                    "evolution_continued": evo_cont,
                    "evolution_added": evo_add,
                    "evolution_left": evo_left,
                    "evolution_migrated_in": evo_mig_in,
                    "evolution_migrated_out": evo_mig_out,
                    "evolution_streak_days": streak,
                    "evolution_continued_ex_st": evo_cont_ex,
                    "evolution_added_ex_st": evo_add_ex,
                    "evolution_left_ex_st": evo_left_ex,
                    "evolution_migrated_in_ex_st": evo_mig_in_ex,
                    "evolution_migrated_out_ex_st": evo_mig_out_ex,
                    "evolution_streak_days_ex_st": streak_ex,
                }
            )
        # 迭代末尾滑动窗口至当前日，释放旧日全市场成员映射（P1-B）
        last_td_seen = td
        last_sym_sector = curr_sym_sector

    return (
        pl.DataFrame(records, schema=out_schema)
        if records
        else pl.DataFrame(schema=out_schema)
    )


__all__ = [
    "ACTIVE_OBSERVATION_SESSIONS",
    "LimitStateEvaluation",
    "MAX_SUSPENSION_ESTIMATE_AGE",
    "OUTCOME_HORIZONS",
    "TARGET_BOARDS",
    "build_limit_daily_observations",
    "build_limit_events_and_coverage",
    "compute_sector_limit_commonality_and_evolution",
    "evaluate_limit_state_row",
    "evaluate_streak_series",
    "refresh_limit_events_maturity",
    "resolve_board_group",
    "resolve_regime_limit_pct",
]
