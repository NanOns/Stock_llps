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
import math
from typing import Any

import numpy as np
import polars as pl

from stock_a.pro_v2.compute._common import (
    SwPitMembershipResult,
    resolve_sw_pit_membership,
)
from stock_a.pro_v2.compute._numba_limit_core import (
    BG_BEIJING,
    BG_GEM,
    BG_MAIN,
    BG_STAR,
    BG_UNKNOWN,
    REASON_VOCAB,
    REGIME_ASSESSABLE,
    REGIME_NO_LIMIT,
    REGIME_SUSPENDED,
    REGIME_UNKNOWN,
    STREAK_EXACT,
    STREAK_LOWER_BOUND,
    STREAK_NA_RESET,
    STREAK_UNKNOWN,
    _compute_sector_evolution_streak_nb,
    evaluate_limit_and_streak_batch_nb,
)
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
    if (
        mkt == "创业板"
        or prefix.startswith(("300", "301", "302"))
        or (len(prefix) >= 3 and prefix.startswith("30") and prefix[2].isdigit())
    ):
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


_REGIME_VOCAB: tuple[str, ...] = (
    "UNKNOWN",
    "ASSESSABLE",
    "NO_LIMIT_REGIME",
    "SUSPENDED",
)
_STREAK_VOCAB: tuple[str, ...] = (
    "UNKNOWN",
    "EXACT",
    "LOWER_BOUND_ONLY",
    "NA_RESET",
)
_BG_TO_CODE: dict[str, int] = {
    "MAIN_BOARD": BG_MAIN,
    "GEM": BG_GEM,
    "STAR_BOARD": BG_STAR,
    "BEIJING_BOARD": BG_BEIJING,
}


def _decode_tri_int8(arr: np.ndarray, name: str) -> pl.Series:
    """将 -1=NULL / 0=False / 1=True 的 int8 向量零 Python 循环转为可空 Boolean Series。"""
    s = pl.Series(name, arr, dtype=pl.Int8)
    return (
        pl.DataFrame({name: s})
        .select(
            pl.when(pl.col(name) < 0)
            .then(None)
            .otherwise(pl.col(name) == 1)
            .cast(pl.Boolean)
            .alias(name)
        )
        .to_series()
    )


def _decode_vocab(arr: np.ndarray, vocab: tuple[str, ...], name: str) -> pl.Series:
    v_s = pl.Series("_v", list(vocab), dtype=pl.String)
    clipped = np.clip(arr, 0, len(vocab) - 1).astype(np.uint32)
    return v_s.gather(pl.Series(clipped)).alias(name)


def extract_limit_daily_status(daily_limit_states_df: pl.DataFrame) -> pl.DataFrame:
    """从全市场日级权威限价状态抽取 6 列极轻 limit_daily_status 表（对齐 V3.2 Schema）。"""
    if daily_limit_states_df.is_empty():
        return sanitize_df(pl.DataFrame(), "limit_daily_status")
    sel = daily_limit_states_df.select(
        [
            "trade_date",
            "ts_code",
            "limit_regime_status",
            "is_limit_up",
            "is_limit_down",
            "is_broken_limit_up",
        ]
    ).sort(["ts_code", "trade_date"])
    return sanitize_df(sel, "limit_daily_status")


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
    """20 核 Numba + Polars 向量化计算（彻底消除 825 万行 Python dict 与 14 列远期跨年回写）：

    1. daily_limit_states_df（全股全日 up_limit/down_limit 与四态，供截面回填与 limit_daily_status 抽取）
    2. limit_events_df（对齐 V3.2 19 列窄表 Schema，仅存涨停/跌停/炸板出生事实与事前形态）
    3. limit_board_coverage_day_df（对齐 limit_board_coverage_day，含/不含 ST 双覆盖表）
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

    pf_cut = (
        price_features_df.filter(pl.col("trade_date") <= eff_as_of)
        .with_columns(pl.col("ts_code").cast(pl.String))
        .sort(["ts_code", "trade_date"])
    )
    if pf_cut.is_empty():
        return (
            pl.DataFrame(schema=_DAILY_STATES_SCHEMA),
            sanitize_df(pl.DataFrame(), "limit_events"),
            sanitize_df(pl.DataFrame(), "limit_board_coverage_day"),
        )

    # 1) 向量化关联基础名录（板别/上市日/名录内标记）
    if not stock_basic_df.is_empty():
        sb_rows = stock_basic_df.select(
            [
                pl.col("ts_code").cast(pl.String),
                pl.col("market").cast(pl.String)
                if "market" in stock_basic_df.columns
                else pl.lit(None, dtype=pl.String).alias("market"),
                pl.col("list_date").cast(pl.Date)
                if "list_date" in stock_basic_df.columns
                else pl.lit(None, dtype=pl.Date).alias("list_date"),
                pl.col("is_bj").cast(pl.Boolean)
                if "is_bj" in stock_basic_df.columns
                else pl.lit(None, dtype=pl.Boolean).alias("is_bj"),
            ]
        ).unique(subset=["ts_code"], keep="last")
        sb_meta = [
            (
                str(r[0]),
                resolve_board_group(str(r[0]), market=r[1], is_bj=r[3]),
                r[2],
                True,
            )
            for r in sb_rows.iter_rows()
        ]
        sb_df = pl.DataFrame(
            sb_meta,
            schema={
                "ts_code": pl.String,
                "_board_group": pl.String,
                "_list_date": pl.Date,
                "_in_roster": pl.Boolean,
            },
            orient="row",
        )
    else:
        sb_df = pl.DataFrame(
            schema={
                "ts_code": pl.String,
                "_board_group": pl.String,
                "_list_date": pl.Date,
                "_in_roster": pl.Boolean,
            }
        )

    pf_syms = pf_cut.select("ts_code").unique()
    missing_syms = pf_syms.join(sb_df.select("ts_code"), on="ts_code", how="anti")[
        "ts_code"
    ].to_list()
    if missing_syms:
        extra_sb = pl.DataFrame(
            [(s, resolve_board_group(s), None, False) for s in missing_syms],
            schema=sb_df.schema,
            orient="row",
        )
        sb_df = pl.concat([sb_df, extra_sb], how="vertical")

    work = pf_cut.select(
        [
            pl.col("ts_code"),
            pl.col("trade_date").cast(pl.Date),
            pl.col("bar_state").cast(pl.String),
            pl.col("raw_open").cast(pl.Float64),
            pl.col("raw_high").cast(pl.Float64),
            pl.col("raw_low").cast(pl.Float64),
            pl.col("raw_close").cast(pl.Float64),
            (
                pl.col("raw_pre_close").cast(pl.Float64)
                if "raw_pre_close" in pf_cut.columns
                else pl.lit(None, dtype=pl.Float64).alias("raw_pre_close")
            ),
            (
                pl.col("hfq_close").cast(pl.Float64)
                if "hfq_close" in pf_cut.columns
                else pl.lit(None, dtype=pl.Float64).alias("hfq_close")
            ),
            (
                pl.col("hfq_high").cast(pl.Float64)
                if "hfq_high" in pf_cut.columns
                else pl.lit(None, dtype=pl.Float64).alias("hfq_high")
            ),
            (
                pl.col("hfq_low").cast(pl.Float64)
                if "hfq_low" in pf_cut.columns
                else pl.lit(None, dtype=pl.Float64).alias("hfq_low")
            ),
        ]
    ).join(sb_df, on="ts_code", how="left")

    # 2) 关联截面 is_st / is_delisting_period / sw_l2_code
    if cross_section_df is not None and not cross_section_df.is_empty():
        has_delist_col = "is_delisting_period" in cross_section_df.columns
        cs_sel = [
            pl.col("ts_code").cast(pl.String),
            pl.col("trade_date").cast(pl.Date),
            (
                pl.col("is_st").cast(pl.Boolean)
                if "is_st" in cross_section_df.columns
                else pl.lit(None, dtype=pl.Boolean).alias("is_st")
            ),
            (
                pl.col("is_delisting_period").cast(pl.Boolean)
                if has_delist_col
                else pl.lit(None, dtype=pl.Boolean).alias("is_delisting_period")
            ),
            (
                pl.col("sw_l2_code").cast(pl.String)
                if "sw_l2_code" in cross_section_df.columns
                else pl.lit(None, dtype=pl.String).alias("sw_l2_code")
            ),
            pl.lit(True).alias("_has_cs_row"),
        ]
        cs_sub = (
            cross_section_df.filter(pl.col("trade_date") <= eff_as_of)
            .select(cs_sel)
            .unique(subset=["ts_code", "trade_date"], keep="last")
        )
        work = work.join(cs_sub, on=["ts_code", "trade_date"], how="left")
        work = work.with_columns(
            pl.when(pl.col("_has_cs_row").is_null())
            .then(pl.lit(None, dtype=pl.Boolean))
            .otherwise(pl.col("is_delisting_period"))
            .alias("is_delisting_period")
        ).drop("_has_cs_row")
    else:
        work = work.with_columns(
            [
                pl.lit(None, dtype=pl.Boolean).alias("is_st"),
                pl.lit(None, dtype=pl.Boolean).alias("is_delisting_period"),
                pl.lit(None, dtype=pl.String).alias("sw_l2_code"),
            ]
        )

    # 3) 关联权威 stk_limit
    if stk_limit_df is not None and not stk_limit_df.is_empty():
        sl_sub = (
            stk_limit_df.filter(pl.col("trade_date") <= eff_as_of)
            .select(
                [
                    pl.col("ts_code").cast(pl.String),
                    pl.col("trade_date").cast(pl.Date),
                    pl.col("up_limit").cast(pl.Float64).alias("_auth_up"),
                    pl.col("down_limit").cast(pl.Float64).alias("_auth_dn"),
                    (
                        pl.col("pre_close").cast(pl.Float64).alias("_auth_pre")
                        if "pre_close" in stk_limit_df.columns
                        else pl.lit(None, dtype=pl.Float64).alias("_auth_pre")
                    ),
                ]
            )
            .unique(subset=["ts_code", "trade_date"], keep="last")
        )
        work = work.join(sl_sub, on=["ts_code", "trade_date"], how="left")
    else:
        work = work.with_columns(
            [
                pl.lit(None, dtype=pl.Float64).alias("_auth_up"),
                pl.lit(None, dtype=pl.Float64).alias("_auth_dn"),
                pl.lit(None, dtype=pl.Float64).alias("_auth_pre"),
            ]
        )

    # 4) 关联官方会话索引，准备 20 核 Numba 数组
    sess_df = pl.DataFrame(
        {
            "trade_date": sessions,
            "_sess_idx": np.arange(len(sessions), dtype=np.int32),
        },
        schema={"trade_date": pl.Date, "_sess_idx": pl.Int32},
    )
    work = work.join(sess_df, on="trade_date", how="left").sort(
        ["ts_code", "trade_date"]
    )
    n = work.height
    ts_str = work["ts_code"].cast(pl.String)
    starts = np.flatnonzero(
        (ts_str != ts_str.shift(1)).fill_null(True).to_numpy()
    ).astype(np.int64, copy=False)
    ends = np.empty_like(starts)
    ends[:-1] = starts[1:]
    ends[-1] = n

    sym_first = work.gather(starts.tolist()).select(
        ["ts_code", "_board_group", "_list_date"]
    )
    n_syms = starts.shape[0]
    sym_bg = np.zeros(n_syms, dtype=np.int8)
    sym_list_ord = np.full(n_syms, -1, dtype=np.int32)
    sym_list_sidx = np.full(n_syms, -1, dtype=np.int32)
    sess_ords = np.array([d.toordinal() for d in sessions], dtype=np.int32)
    for g, (_, bg_s, l_dt) in enumerate(sym_first.iter_rows()):
        sym_bg[g] = _BG_TO_CODE.get(str(bg_s or ""), BG_UNKNOWN)
        if isinstance(l_dt, date):
            lo = l_dt.toordinal()
            sym_list_ord[g] = lo
            pos = int(np.searchsorted(sess_ords, lo, side="left"))
            if pos < len(sessions):
                sym_list_sidx[g] = pos

    td_ords = np.ascontiguousarray(
        work["trade_date"].to_physical().cast(pl.Int64).to_numpy() + 719163,
        dtype=np.int32,
    )
    td_sidx = np.ascontiguousarray(
        work["_sess_idx"].fill_null(-1).to_numpy(), dtype=np.int32
    )
    bar_codes = np.ascontiguousarray(
        work.select(
            pl.when(pl.col("bar_state") == "ACTUAL")
            .then(pl.lit(1, dtype=pl.Int8))
            .when(pl.col("bar_state") == "SUSPENDED")
            .then(pl.lit(2, dtype=pl.Int8))
            .when(pl.col("bar_state") == "PRE_LISTING")
            .then(pl.lit(3, dtype=pl.Int8))
            .when(pl.col("bar_state") == "POST_DELISTING")
            .then(pl.lit(4, dtype=pl.Int8))
            .otherwise(pl.lit(0, dtype=pl.Int8))
        )
        .to_series()
        .to_numpy(),
        dtype=np.int8,
    )
    is_st_codes = np.ascontiguousarray(
        work.select(
            pl.when(pl.col("is_st").is_null())
            .then(pl.lit(-1, dtype=pl.Int8))
            .when(pl.col("is_st") == True)  # noqa: E712
            .then(pl.lit(1, dtype=pl.Int8))
            .otherwise(pl.lit(0, dtype=pl.Int8))
        )
        .to_series()
        .to_numpy(),
        dtype=np.int8,
    )
    is_delist_codes = np.ascontiguousarray(
        work.select(
            pl.when(pl.col("is_delisting_period").is_null())
            .then(pl.lit(-1, dtype=pl.Int8))
            .when(pl.col("is_delisting_period") == True)  # noqa: E712
            .then(pl.lit(1, dtype=pl.Int8))
            .otherwise(pl.lit(0, dtype=pl.Int8))
        )
        .to_series()
        .to_numpy(),
        dtype=np.int8,
    )

    def _f64(col: str) -> np.ndarray:
        return np.ascontiguousarray(
            work[col].cast(pl.Float64).fill_null(np.nan).to_numpy(), dtype=np.float64
        )

    present_min_date = work["trade_date"].min()
    active_first_sidx = sess_idx.get(present_min_date, 0)

    (
        reg_arr,
        rsn_arr,
        up_arr,
        dn_arr,
        lpct_arr,
        lu_arr,
        ld_arr,
        touched_arr,
        broken_arr,
        one_w_arr,
        anom_arr,
        sdays_arr,
        sst_arr,
    ) = evaluate_limit_and_streak_batch_nb(
        starts,
        ends,
        td_ords,
        td_sidx,
        sym_bg,
        sym_list_ord,
        sym_list_sidx,
        bar_codes,
        is_st_codes,
        is_delist_codes,
        _f64("raw_open"),
        _f64("raw_high"),
        _f64("raw_low"),
        _f64("raw_close"),
        _f64("raw_pre_close"),
        _f64("_auth_up"),
        _f64("_auth_dn"),
        _f64("_auth_pre"),
        sessions[0].toordinal(),
        int(active_first_sidx),
        cal.star_board_effective.toordinal(),
        cal.gem_registration_effective.toordinal(),
        cal.registration_main_board_effective.toordinal(),
        cal.st_limit_10pct_effective.toordinal(),
    )

    sdays_series = (
        pl.DataFrame({"sd": pl.Series(sdays_arr, dtype=pl.Int32)})
        .select(
            pl.when(pl.col("sd") < 0)
            .then(None)
            .otherwise(pl.col("sd"))
            .alias("streak_days")
        )
        .to_series()
    )

    enriched = work.with_columns(
        [
            pl.col("_board_group").alias("board_group"),
            _decode_vocab(reg_arr, _REGIME_VOCAB, "limit_regime_status"),
            _decode_vocab(rsn_arr, REASON_VOCAB, "limit_reason"),
            pl.Series("up_limit", up_arr, dtype=pl.Float64).fill_nan(None),
            pl.Series("down_limit", dn_arr, dtype=pl.Float64).fill_nan(None),
            pl.Series("limit_pct", lpct_arr, dtype=pl.Float64).fill_nan(None),
            _decode_tri_int8(lu_arr, "is_limit_up"),
            _decode_tri_int8(ld_arr, "is_limit_down"),
            _decode_tri_int8(touched_arr, "touched_limit_up"),
            _decode_tri_int8(broken_arr, "is_broken_limit_up"),
            _decode_tri_int8(one_w_arr, "is_one_word_up"),
            pl.Series("_is_anomaly", anom_arr == 1, dtype=pl.Boolean),
            sdays_series,
            _decode_vocab(sst_arr, _STREAK_VOCAB, "streak_status"),
        ]
    )

    daily_states_df = enriched.select(list(_DAILY_STATES_SCHEMA.keys()))

    # 5) 向量化聚合双 ST 覆盖表 limit_board_coverage_day
    present_dates = sorted(enriched["trade_date"].unique().to_list())
    cov_grid = pl.DataFrame(
        [(d, b) for d in present_dates for b in TARGET_BOARDS],
        schema={"trade_date": pl.Date, "board_group": pl.String},
        orient="row",
    )
    target_rows = enriched.filter(pl.col("board_group").is_in(list(TARGET_BOARDS)))
    outside_agg = (
        target_rows.filter(~pl.col("_in_roster"))
        .group_by(["trade_date", "board_group"])
        .agg(pl.len().cast(pl.Int32).alias("unknown_outside_roster"))
    )
    roster_active = target_rows.filter(
        pl.col("_in_roster")
        & ~pl.col("bar_state").is_in(["PRE_LISTING", "POST_DELISTING"])
        # R2-P1-10：消除 Polars NULL != True 三值吞噬，退市期未知股须保留以计入 limit_data_missing 与行业 PARTIAL
        & (pl.col("is_delisting_period").is_null() | (~pl.col("is_delisting_period")))
    )
    is_ass = pl.col("limit_regime_status") == "ASSESSABLE"
    is_lu_e = pl.col("is_limit_up") == True  # noqa: E712
    is_st_e = pl.col("is_st") == True  # noqa: E712
    is_brk_e = pl.col("is_broken_limit_up") == True  # noqa: E712
    roster_agg = roster_active.group_by(["trade_date", "board_group"]).agg(
        [
            is_ass.sum().cast(pl.Int32).alias("n_total"),
            (is_ass & is_lu_e).sum().cast(pl.Int32).alias("k_limit_up"),
            (is_ass & ~is_st_e).sum().cast(pl.Int32).alias("n_total_ex_st"),
            (is_ass & ~is_st_e & is_lu_e)
            .sum()
            .cast(pl.Int32)
            .alias("k_limit_up_ex_st"),
            (is_ass & is_st_e & is_lu_e)
            .sum()
            .cast(pl.Int32)
            .alias("st_limit_up_count"),
            (is_ass & is_st_e).sum().cast(pl.Int32).alias("excluded_st"),
            (is_ass & is_brk_e).sum().cast(pl.Int32).alias("touched_not_closed"),
            (pl.col("limit_regime_status") == "UNKNOWN")
            .sum()
            .cast(pl.Int32)
            .alias("limit_data_missing"),
        ]
    )
    cov_joined = (
        cov_grid.join(roster_agg, on=["trade_date", "board_group"], how="left")
        .join(outside_agg, on=["trade_date", "board_group"], how="left")
        .with_columns(
            [
                pl.col(c).fill_null(0).cast(pl.Int32)
                for c in (
                    "n_total",
                    "k_limit_up",
                    "n_total_ex_st",
                    "k_limit_up_ex_st",
                    "st_limit_up_count",
                    "excluded_st",
                    "touched_not_closed",
                    "limit_data_missing",
                    "unknown_outside_roster",
                )
            ]
        )
        .sort(["trade_date", "board_group"])
    )
    coverage_df = sanitize_df(cov_joined, "limit_board_coverage_day")

    # 6) 抽取 19 列极轻 limit_events 出生事件表（零 14 列远期回写，仅对涨停事件算事前形态）
    ev_mask = (pl.col("_in_roster") == True) & (  # noqa: E712
        (pl.col("is_limit_up") == True)  # noqa: E712
        | (pl.col("is_limit_down") == True)  # noqa: E712
        | (pl.col("is_broken_limit_up") == True)  # noqa: E712
        | (pl.col("_is_anomaly") == True)  # noqa: E712
    )
    ev_indices = np.flatnonzero(enriched.select(ev_mask).to_series().to_numpy())
    if ev_indices.size == 0:
        return daily_states_df, sanitize_df(pl.DataFrame(), "limit_events"), coverage_df

    row_sym_start = np.repeat(starts, ends - starts)
    hfq_c_arr = _f64("hfq_close")
    hfq_h_arr = _f64("hfq_high")
    hfq_l_arr = _f64("hfq_low")

    n_ev = ev_indices.size
    prior_pats: list[str | None] = [None] * n_ev
    pre_ret5_arr = np.full(n_ev, np.nan, dtype=np.float64)
    pre_pos20_arr = np.full(n_ev, np.nan, dtype=np.float64)

    for k_ev, r_idx in enumerate(ev_indices):
        if lu_arr[r_idx] != 1:
            continue
        t0_sidx = int(td_sidx[r_idx])
        sym_s = int(row_sym_start[r_idx])
        if t0_sidx <= 0 or r_idx <= sym_s:
            prior_pats[k_ev] = "LEFT_CENSORED_PRIOR"
            continue
        if int(td_sidx[r_idx - 1]) != t0_sidx - 1 or bar_codes[r_idx - 1] != 1:
            prior_pats[k_ev] = "LEFT_CENSORED_PRIOR"
            continue
        prev_c = hfq_c_arr[r_idx - 1]
        if math.isfinite(prev_c) and prev_c > 0.0 and (r_idx - 6) >= sym_s:
            if int(td_sidx[r_idx - 6]) == t0_sidx - 6 and bar_codes[r_idx - 6] == 1:
                base_c = hfq_c_arr[r_idx - 6]
                if math.isfinite(base_c) and base_c > 0.0:
                    pre_ret5_arr[k_ev] = prev_c / base_c - 1.0

        p20 = np.nan
        if math.isfinite(prev_c) and prev_c > 0.0 and (r_idx - 20) >= sym_s:
            if int(td_sidx[r_idx - 20]) == t0_sidx - 20:
                lo_v = math.inf
                hi_v = -math.inf
                ok20 = True
                for j in range(r_idx - 20, r_idx):
                    if bar_codes[j] != 1:
                        ok20 = False
                        break
                    lj = hfq_l_arr[j]
                    hj = hfq_h_arr[j]
                    if not (math.isfinite(lj) and math.isfinite(hj)):
                        ok20 = False
                        break
                    if lj < lo_v:
                        lo_v = lj
                    if hj > hi_v:
                        hi_v = hj
                if ok20 and hi_v > lo_v and lo_v <= prev_c <= hi_v:
                    p20 = (prev_c - lo_v) / (hi_v - lo_v)
                    pre_pos20_arr[k_ev] = p20

        st_code = int(sst_arr[r_idx])
        sd_val = int(sdays_arr[r_idx])
        if st_code == STREAK_LOWER_BOUND:
            prior_pats[k_ev] = "LEFT_CENSORED_PRIOR"
        elif sd_val >= 2:
            prior_pats[k_ev] = "CONTINUATION_BOARD"
        elif not math.isfinite(p20):
            prior_pats[k_ev] = "FIRST_BOARD_SHORT_HISTORY"
        elif p20 >= LIMIT_PRIOR_HIGH_BREAKOUT_POS20:
            prior_pats[k_ev] = "FIRST_BOARD_HIGH_BREAKOUT"
        elif p20 <= LIMIT_PRIOR_LOW_REBOUND_POS20:
            prior_pats[k_ev] = "FIRST_BOARD_LOW_REBOUND"
        else:
            prior_pats[k_ev] = "FIRST_BOARD_MID_TREND"

    ev_sub = (
        enriched.gather(ev_indices.tolist())
        .select(
            [
                "trade_date",
                "ts_code",
                "board_group",
                "is_st",
                "limit_regime_status",
                "limit_reason",
                "up_limit",
                "down_limit",
                "raw_close",
                "is_limit_up",
                "is_limit_down",
                "is_broken_limit_up",
                "is_one_word_up",
                "streak_days",
                "streak_status",
                "sw_l2_code",
            ]
        )
        .with_columns(
            [
                pl.Series("prior_pattern", prior_pats, dtype=pl.String),
                pl.Series("pre_ret5", pre_ret5_arr, dtype=pl.Float64).fill_nan(None),
                pl.Series("pre_pos20", pre_pos20_arr, dtype=pl.Float64).fill_nan(None),
            ]
        )
        .sort(["trade_date", "ts_code"])
    )
    events_df = sanitize_df(ev_sub, "limit_events")
    return daily_states_df, events_df, coverage_df


# ============================================================================
# 工作项 14：分制度涨停共性与演化（左闭右开 PIT + 向量化加速 + 全退潮保留）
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
    sw_pit_result: SwPitMembershipResult | None = None,
    prior_streak_map: dict[tuple[str, str], tuple[date, int | None, int | None]]
    | None = None,
) -> pl.DataFrame:
    """向量化计算申万 PIT（左闭右开）行业×制度涨停共性与相邻官方会话演化。"""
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
        or stock_basic_df.is_empty()
    ):
        return pl.DataFrame(schema=out_schema)

    sessions = _extract_open_sessions(trade_cal_df)
    session_map_df = pl.DataFrame(
        {
            "trade_date": sessions,
            "_prev_official": [
                sessions[i - 1] if i > 0 else None for i in range(len(sessions))
            ],
            "_next_official": [
                sessions[i + 1] if i + 1 < len(sessions) else None
                for i in range(len(sessions))
            ],
        },
        schema={
            "trade_date": pl.Date,
            "_prev_official": pl.Date,
            "_next_official": pl.Date,
        },
    )

    sb_rows = stock_basic_df.select(
        [
            pl.col("ts_code").cast(pl.String),
            pl.col("market").cast(pl.String)
            if "market" in stock_basic_df.columns
            else pl.lit(None, dtype=pl.String).alias("market"),
            pl.col("is_bj").cast(pl.Boolean)
            if "is_bj" in stock_basic_df.columns
            else pl.lit(None, dtype=pl.Boolean).alias("is_bj"),
            pl.col("list_date").cast(pl.Date)
            if "list_date" in stock_basic_df.columns
            else pl.lit(None, dtype=pl.Date).alias("list_date"),
            pl.col("delist_date").cast(pl.Date)
            if "delist_date" in stock_basic_df.columns
            else pl.lit(None, dtype=pl.Date).alias("delist_date"),
        ]
    ).unique(subset=["ts_code"], keep="last")
    roster_recs = []
    for sym, mkt, is_bj_v, l_dt, dl_dt in sb_rows.iter_rows():
        bg = resolve_board_group(str(sym), market=mkt, is_bj=is_bj_v)
        if bg in TARGET_BOARDS:
            roster_recs.append((str(sym), bg, l_dt, dl_dt))
    if not roster_recs:
        return pl.DataFrame(schema=out_schema)
    roster_df = pl.DataFrame(
        roster_recs,
        schema={
            "ts_code": pl.String,
            "_bg": pl.String,
            "_list_date": pl.Date,
            "_delist_date": pl.Date,
        },
        orient="row",
    )

    dls = (
        daily_limit_states_df.select(
            [
                pl.col("trade_date").cast(pl.Date),
                pl.col("ts_code").cast(pl.String),
                pl.col("limit_regime_status").cast(pl.String),
            ]
        )
        .join(roster_df, on="ts_code", how="inner")
        .filter(
            (
                pl.col("_list_date").is_null()
                | (pl.col("trade_date") >= pl.col("_list_date"))
            )
            & (
                pl.col("_delist_date").is_null()
                | (pl.col("trade_date") <= pl.col("_delist_date"))
            )
        )
    )
    if dls.is_empty():
        return pl.DataFrame(schema=out_schema)

    if not cross_section_df.is_empty():
        cs_sel = [
            pl.col("trade_date").cast(pl.Date),
            pl.col("ts_code").cast(pl.String),
            (
                pl.col("is_st").cast(pl.Boolean)
                if "is_st" in cross_section_df.columns
                else pl.lit(None, dtype=pl.Boolean).alias("is_st")
            ),
            (
                pl.col("is_delisting_period").cast(pl.Boolean)
                if "is_delisting_period" in cross_section_df.columns
                else pl.lit(False, dtype=pl.Boolean).alias("is_delisting_period")
            ),
            (
                pl.col("bar_state").cast(pl.String)
                if "bar_state" in cross_section_df.columns
                else pl.lit(None, dtype=pl.String).alias("bar_state")
            ),
        ]
        cs_sub = cross_section_df.select(cs_sel).unique(
            subset=["trade_date", "ts_code"], keep="last"
        )
        dls = dls.join(cs_sub, on=["trade_date", "ts_code"], how="left")
    else:
        dls = dls.with_columns(
            [
                pl.lit(None, dtype=pl.Boolean).alias("is_st"),
                pl.lit(False, dtype=pl.Boolean).alias("is_delisting_period"),
                pl.lit(None, dtype=pl.String).alias("bar_state"),
            ]
        )

    dls = dls.filter(
        # R2-P1-10：消除 Polars NULL != True 三值吞噬，退市期未知股须保留并传播行业 PARTIAL
        (pl.col("is_delisting_period").is_null() | (~pl.col("is_delisting_period")))
        & ~pl.col("bar_state").fill_null("").is_in(["PRE_LISTING", "POST_DELISTING"])
    )
    if dls.is_empty():
        return pl.DataFrame(schema=out_schema)

    if not limit_events_df.is_empty():
        lu_df = (
            limit_events_df.filter(pl.col("is_limit_up") == True)  # noqa: E712
            .select(
                [
                    pl.col("trade_date").cast(pl.Date),
                    pl.col("ts_code").cast(pl.String),
                    pl.lit(True).alias("_is_lu"),
                ]
            )
            .unique()
        )
        dls = dls.join(lu_df, on=["trade_date", "ts_code"], how="left").with_columns(
            pl.col("_is_lu").fill_null(False)
        )
    else:
        dls = dls.with_columns(pl.lit(False).alias("_is_lu"))

    if sw_pit_result is not None and not sw_pit_result.resolved_df.is_empty():
        dls = dls.join(
            sw_pit_result.resolved_df.select(
                ["trade_date", "ts_code", "sw_l1_code", "sw_l2_code", "sw_l3_code"]
            ),
            on=["trade_date", "ts_code"],
            how="left",
        )
        pit_conflicts_df = sw_pit_result.conflicts_df
    else:
        pit_res = resolve_sw_pit_membership(
            dls.select(["trade_date", "ts_code"]), sw_members_df
        )
        dls = dls.with_columns(
            [
                pit_res.resolved_df["sw_l1_code"],
                pit_res.resolved_df["sw_l2_code"],
                pit_res.resolved_df["sw_l3_code"],
            ]
        )
        pit_conflicts_df = pit_res.conflicts_df

    # R2-P2-09：接入 conflicts_df（仅限本轮正式研究总体在市集合），涉事行业必触发 evolution_status='PARTIAL'
    dls_st_lookup = dls.select(["trade_date", "ts_code", "is_st"]).unique(
        subset=["trade_date", "ts_code"], keep="last"
    )
    active_conflicts = (
        pit_conflicts_df.select(
            [
                pl.col("trade_date").cast(pl.Date),
                pl.col("ts_code").cast(pl.String),
                pl.col("sector_level").cast(pl.String),
                pl.col("sector_code").cast(pl.String),
            ]
        )
        .unique()
        .join(dls_st_lookup, on=["trade_date", "ts_code"], how="inner")
        if not pit_conflicts_df.is_empty()
        else pl.DataFrame(
            schema={
                "trade_date": pl.Date,
                "ts_code": pl.String,
                "sector_level": pl.String,
                "sector_code": pl.String,
                "is_st": pl.Boolean,
            }
        )
    )

    mkt_cov_df = limit_board_coverage_df.select(
        [
            pl.col("trade_date").cast(pl.Date),
            pl.col("board_group").cast(pl.String).alias("_bg"),
            pl.col("n_total").fill_null(0).cast(pl.Int64).alias("_n_mkt"),
            pl.col("k_limit_up").fill_null(0).cast(pl.Int64).alias("_k_mkt"),
            pl.col("n_total_ex_st").fill_null(0).cast(pl.Int64).alias("_n_mkt_ex"),
            pl.col("k_limit_up_ex_st").fill_null(0).cast(pl.Int64).alias("_k_mkt_ex"),
        ]
    )

    is_ass_e = pl.col("limit_regime_status") == "ASSESSABLE"
    is_unk_e = pl.col("limit_regime_status").is_null() | (
        pl.col("limit_regime_status") == "UNKNOWN"
    )
    is_st_true = pl.col("is_st") == True  # noqa: E712
    is_st_false = pl.col("is_st") == False  # noqa: E712
    is_st_null = pl.col("is_st").is_null()
    is_lu_e = pl.col("_is_lu") == True  # noqa: E712

    level_col_map = {"L1": "sw_l1_code", "L2": "sw_l2_code", "L3": "sw_l3_code"}
    all_level_parts: list[pl.DataFrame] = []

    for lvl in sector_levels:
        sc_col = level_col_map.get(lvl)
        if sc_col is None or sc_col not in dls.columns:
            continue
        lvl_df = dls.filter(pl.col(sc_col).is_not_null()).rename(
            {sc_col: "sector_code"}
        )
        if lvl_df.is_empty():
            continue

        by_bg = lvl_df.group_by(["trade_date", "sector_code", "_bg"]).agg(
            [
                is_ass_e.sum().cast(pl.Int64).alias("_n_gb"),
                (is_ass_e & is_lu_e).sum().cast(pl.Int64).alias("_k_gb"),
                (is_ass_e & is_st_false).sum().cast(pl.Int64).alias("_n_gb_ex"),
                (is_ass_e & is_st_false & is_lu_e)
                .sum()
                .cast(pl.Int64)
                .alias("_k_gb_ex"),
                is_unk_e.any().alias("_has_unk_all"),
                ((is_unk_e & ~is_st_true) | (is_ass_e & is_st_null))
                .any()
                .alias("_has_unk_ex"),
            ]
        )
        by_bg = by_bg.join(
            mkt_cov_df, on=["trade_date", "_bg"], how="left"
        ).with_columns(
            [
                pl.col("_n_mkt").fill_null(0),
                pl.col("_k_mkt").fill_null(0),
                pl.col("_n_mkt_ex").fill_null(0),
                pl.col("_k_mkt_ex").fill_null(0),
            ]
        )
        by_bg = by_bg.with_columns(
            [
                pl.when(pl.col("_n_mkt") > 0)
                .then(
                    pl.col("_n_gb").cast(pl.Float64)
                    * pl.col("_k_mkt").cast(pl.Float64)
                    / pl.col("_n_mkt").cast(pl.Float64)
                )
                .otherwise(0.0)
                .alias("_exp_part"),
                ((pl.col("_n_mkt") == 0) & (pl.col("_n_gb") > 0)).alias("_inv_all"),
                pl.when(pl.col("_n_mkt_ex") > 0)
                .then(
                    pl.col("_n_gb_ex").cast(pl.Float64)
                    * pl.col("_k_mkt_ex").cast(pl.Float64)
                    / pl.col("_n_mkt_ex").cast(pl.Float64)
                )
                .otherwise(0.0)
                .alias("_exp_part_ex"),
                ((pl.col("_n_mkt_ex") == 0) & (pl.col("_n_gb_ex") > 0)).alias(
                    "_inv_ex"
                ),
            ]
        )

        sec_agg = by_bg.group_by(["trade_date", "sector_code"]).agg(
            [
                pl.col("_k_gb").sum().cast(pl.Int32).alias("limit_up_count"),
                pl.col("_k_gb_ex").sum().cast(pl.Int32).alias("limit_up_count_ex_st"),
                pl.col("_exp_part").sum().alias("_exp_sum"),
                pl.col("_inv_all").any().alias("_any_inv_all"),
                pl.col("_exp_part_ex").sum().alias("_exp_sum_ex"),
                pl.col("_inv_ex").any().alias("_any_inv_ex"),
                pl.col("_has_unk_all").any().alias("_has_unk_all"),
                pl.col("_has_unk_ex").any().alias("_has_unk_ex"),
            ]
        )
        lvl_conf = (
            active_conflicts.filter(pl.col("sector_level") == lvl)
            .group_by(["trade_date", "sector_code"])
            .agg(
                [
                    pl.lit(True).alias("_conf_all"),
                    (pl.col("is_st").is_null() | (~pl.col("is_st")))
                    .any()
                    .alias("_conf_ex"),
                ]
            )
        )
        if not lvl_conf.is_empty():
            sec_agg = (
                sec_agg.join(
                    lvl_conf,
                    on=["trade_date", "sector_code"],
                    how="full",
                    coalesce=True,
                )
                .with_columns(
                    [
                        pl.col("limit_up_count").fill_null(0).cast(pl.Int32),
                        pl.col("limit_up_count_ex_st").fill_null(0).cast(pl.Int32),
                        pl.col("_exp_sum").fill_null(0.0),
                        pl.col("_any_inv_all").fill_null(False),
                        pl.col("_exp_sum_ex").fill_null(0.0),
                        pl.col("_any_inv_ex").fill_null(False),
                        (
                            pl.col("_has_unk_all").fill_null(False)
                            | pl.col("_conf_all").fill_null(False)
                        ).alias("_has_unk_all"),
                        (
                            pl.col("_has_unk_ex").fill_null(False)
                            | pl.col("_conf_ex").fill_null(False)
                        ).alias("_has_unk_ex"),
                    ]
                )
                .drop(["_conf_all", "_conf_ex"])
            )
        sec_agg = sec_agg.join(
            session_map_df.select(["trade_date", "_prev_official"]),
            on="trade_date",
            how="left",
            maintain_order="left",
        ).sort(["sector_code", "trade_date"])

        # R2-P0-04：彻底消灭 2,475 万行 sym_sec_on_day Python dict 与 74.7 万行 iter_rows 循环：
        # 1) 仅提取涉事涨停记录（~5 万行）做纯 Polars 向量化集合演化 + 精确涉事键 semi-join 查询迁移；
        # 2) 用 Numba 单趟线性递推全/剔 ST 连续涨停天数与完整态码。
        lu_rows = (
            lvl_df.filter(is_ass_e & is_lu_e)
            .select(["trade_date", "sector_code", "ts_code", "is_st"])
            .unique(subset=["trade_date", "sector_code", "ts_code"], keep="last")
        )

        evo_schema_empty = {
            "trade_date": pl.Date,
            "sector_code": pl.String,
            "_c": pl.Int32,
            "_a": pl.Int32,
            "_l": pl.Int32,
            "_mi": pl.Int32,
            "_mo": pl.Int32,
        }
        if not lu_rows.is_empty():
            lu_with_sess = lu_rows.join(session_map_df, on="trade_date", how="left")
            needed_prev = lu_with_sess.filter(
                pl.col("_prev_official").is_not_null()
            ).select(
                [
                    pl.col("_prev_official").alias("trade_date"),
                    pl.col("ts_code"),
                ]
            )
            needed_next = lu_with_sess.filter(
                pl.col("_next_official").is_not_null()
            ).select(
                [
                    pl.col("_next_official").alias("trade_date"),
                    pl.col("ts_code"),
                ]
            )
            needed_keys = pl.concat([needed_prev, needed_next], how="vertical").unique()
            # 仅抽取 <= 10 万涉事 (日, 股) 行业归属，替代原先 825 万行×3 层 Python dict
            sym_sec_lookup = (
                lvl_df.select(["trade_date", "ts_code", "sector_code"])
                .join(needed_keys, on=["trade_date", "ts_code"], how="semi")
                .unique(subset=["trade_date", "ts_code"], keep="last")
            )

            curr_lu_enriched = (
                lu_with_sess.select(
                    [
                        "trade_date",
                        "sector_code",
                        "ts_code",
                        "is_st",
                        "_prev_official",
                    ]
                )
                .join(
                    sym_sec_lookup.rename(
                        {"trade_date": "_prev_official", "sector_code": "_prev_sym_sec"}
                    ),
                    on=["_prev_official", "ts_code"],
                    how="left",
                )
                .drop("_prev_official")
                .with_columns(pl.lit(True).alias("_in_curr"))
            )
            prev_lu_enriched = (
                lu_with_sess.filter(pl.col("_next_official").is_not_null())
                .select(
                    [
                        pl.col("_next_official").alias("trade_date"),
                        pl.col("sector_code"),
                        pl.col("ts_code"),
                        pl.col("is_st"),
                    ]
                )
                .join(
                    sym_sec_lookup.rename({"sector_code": "_curr_sym_sec"}),
                    on=["trade_date", "ts_code"],
                    how="left",
                )
                .with_columns(pl.lit(True).alias("_in_prev"))
            )

            def _agg_evo_sets(c_df: pl.DataFrame, p_df: pl.DataFrame) -> pl.DataFrame:
                if c_df.is_empty() and p_df.is_empty():
                    return pl.DataFrame(schema=evo_schema_empty)
                joined = c_df.select(
                    [
                        "trade_date",
                        "sector_code",
                        "ts_code",
                        "_prev_sym_sec",
                        "_in_curr",
                    ]
                ).join(
                    p_df.select(
                        [
                            "trade_date",
                            "sector_code",
                            "ts_code",
                            "_curr_sym_sec",
                            "_in_prev",
                        ]
                    ),
                    on=["trade_date", "sector_code", "ts_code"],
                    how="full",
                    coalesce=True,
                )
                in_c = pl.col("_in_curr").fill_null(False)
                in_p = pl.col("_in_prev").fill_null(False)
                is_add = in_c & ~in_p
                is_left = ~in_c & in_p
                return joined.group_by(["trade_date", "sector_code"]).agg(
                    [
                        (in_c & in_p).sum().cast(pl.Int32).alias("_c"),
                        is_add.sum().cast(pl.Int32).alias("_a"),
                        is_left.sum().cast(pl.Int32).alias("_l"),
                        (
                            is_add
                            & pl.col("_prev_sym_sec").is_not_null()
                            & (pl.col("_prev_sym_sec") != pl.col("sector_code"))
                        )
                        .sum()
                        .cast(pl.Int32)
                        .alias("_mi"),
                        (
                            is_left
                            & pl.col("_curr_sym_sec").is_not_null()
                            & (pl.col("_curr_sym_sec") != pl.col("sector_code"))
                        )
                        .sum()
                        .cast(pl.Int32)
                        .alias("_mo"),
                    ]
                )

            evo_all_agg = _agg_evo_sets(curr_lu_enriched, prev_lu_enriched)
            evo_ex_agg = _agg_evo_sets(
                curr_lu_enriched.filter(pl.col("is_st") == False),  # noqa: E712
                prev_lu_enriched.filter(pl.col("is_st") == False),  # noqa: E712
            )
        else:
            evo_all_agg = pl.DataFrame(schema=evo_schema_empty)
            evo_ex_agg = pl.DataFrame(schema=evo_schema_empty)

        # Numba 单趟线性递推全口径与剔 ST 连续涨停天数（O(n_sec) < 2ms）
        n_sec = sec_agg.height
        sc_col_s = sec_agg["sector_code"].cast(pl.String)
        sec_starts = np.flatnonzero(
            (sc_col_s != sc_col_s.shift(1)).fill_null(True).to_numpy()
        ).astype(np.int64, copy=False)
        sec_ends = np.empty_like(sec_starts)
        sec_ends[:-1] = sec_starts[1:]
        sec_ends[-1] = n_sec

        td_ords_arr = (
            sec_agg["trade_date"].to_physical().cast(pl.Int64).to_numpy() + 719163
        ).astype(np.int32, copy=False)
        po_phys = sec_agg["_prev_official"].to_physical().cast(pl.Int64)
        po_null = sec_agg["_prev_official"].is_null().to_numpy()
        prev_off_ords_arr = np.where(
            po_null, -1, po_phys.fill_null(0).to_numpy() + 719163
        ).astype(np.int32, copy=False)
        k_tot_arr = np.ascontiguousarray(
            sec_agg["limit_up_count"].cast(pl.Int32).fill_null(0).to_numpy(),
            dtype=np.int32,
        )
        k_ex_arr = np.ascontiguousarray(
            sec_agg["limit_up_count_ex_st"].cast(pl.Int32).fill_null(0).to_numpy(),
            dtype=np.int32,
        )
        comp_all_arr = np.ascontiguousarray(
            (~sec_agg["_has_unk_all"].fill_null(False)).to_numpy(), dtype=np.bool_
        )
        comp_ex_arr = np.ascontiguousarray(
            (~sec_agg["_has_unk_ex"].fill_null(False)).to_numpy(), dtype=np.bool_
        )

        n_groups = sec_starts.shape[0]
        ext_prev_ord_arr = np.full(n_groups, -1, dtype=np.int32)
        ext_st_all_arr = np.full(n_groups, -1, dtype=np.int32)
        ext_st_ex_arr = np.full(n_groups, -1, dtype=np.int32)
        if prior_streak_map is not None and n_groups > 0:
            first_codes = sc_col_s.gather(sec_starts.tolist()).to_list()
            for g_i, sc_name in enumerate(first_codes):
                ext_prev = prior_streak_map.get((lvl, str(sc_name)))
                if ext_prev is not None and isinstance(ext_prev[0], date):
                    ext_prev_ord_arr[g_i] = ext_prev[0].toordinal()
                    if ext_prev[1] is not None:
                        ext_st_all_arr[g_i] = int(ext_prev[1])
                    if ext_prev[2] is not None:
                        ext_st_ex_arr[g_i] = int(ext_prev[2])

        evo_code_arr, evo_ex_ok_arr, st_all_arr, st_ex_arr = (
            _compute_sector_evolution_streak_nb(
                sec_starts,
                sec_ends,
                td_ords_arr,
                prev_off_ords_arr,
                k_tot_arr,
                k_ex_arr,
                comp_all_arr,
                comp_ex_arr,
                ext_prev_ord_arr,
                ext_st_all_arr,
                ext_st_ex_arr,
            )
        )

        evo_code_s = pl.Series("_evo_code", evo_code_arr, dtype=pl.Int8)
        evo_ex_ok_s = pl.Series("_evo_ex_ok", evo_ex_ok_arr, dtype=pl.Boolean)
        st_all_s = pl.Series("_st_all", st_all_arr, dtype=pl.Int32)
        st_ex_s = pl.Series("_st_ex", st_ex_arr, dtype=pl.Int32)

        sec_with_evo = (
            sec_agg.with_columns([evo_code_s, evo_ex_ok_s, st_all_s, st_ex_s])
            .join(evo_all_agg, on=["trade_date", "sector_code"], how="left")
            .join(
                evo_ex_agg.rename(
                    {
                        "_c": "_c_ex",
                        "_a": "_a_ex",
                        "_l": "_l_ex",
                        "_mi": "_mi_ex",
                        "_mo": "_mo_ex",
                    }
                ),
                on=["trade_date", "sector_code"],
                how="left",
            )
        )

        is_comp_evo = pl.col("_evo_code") == 1
        is_comp_ex = pl.col("_evo_ex_ok")
        lvl_out = sec_with_evo.select(
            [
                pl.col("trade_date"),
                pl.lit(lvl).alias("sector_level"),
                pl.col("sector_code"),
                pl.col("limit_up_count"),
                pl.col("limit_up_count_ex_st"),
                pl.when(~pl.col("_any_inv_all"))
                .then(pl.col("_exp_sum"))
                .otherwise(None)
                .alias("expected_limit_up"),
                pl.when(~pl.col("_any_inv_all"))
                .then(pl.col("limit_up_count").cast(pl.Float64) - pl.col("_exp_sum"))
                .otherwise(None)
                .alias("excess_limit_up"),
                pl.when(~pl.col("_any_inv_ex"))
                .then(pl.col("_exp_sum_ex"))
                .otherwise(None)
                .alias("expected_limit_up_ex_st"),
                pl.when(~pl.col("_any_inv_ex"))
                .then(
                    pl.col("limit_up_count_ex_st").cast(pl.Float64)
                    - pl.col("_exp_sum_ex")
                )
                .otherwise(None)
                .alias("excess_limit_up_ex_st"),
                pl.when(~pl.col("_any_inv_all") & (pl.col("_exp_sum") > 0.0))
                .then(pl.col("limit_up_count").cast(pl.Float64) / pl.col("_exp_sum"))
                .otherwise(None)
                .alias("commonality_lift"),
                pl.when(~pl.col("_any_inv_ex") & (pl.col("_exp_sum_ex") > 0.0))
                .then(
                    pl.col("limit_up_count_ex_st").cast(pl.Float64)
                    / pl.col("_exp_sum_ex")
                )
                .otherwise(None)
                .alias("commonality_lift_ex_st"),
                pl.when(pl.col("_evo_code") == 1)
                .then(pl.lit("COMPLETE"))
                .when(pl.col("_evo_code") == 2)
                .then(pl.lit("PARTIAL"))
                .otherwise(pl.lit("UNKNOWN"))
                .alias("evolution_status"),
                pl.when(is_comp_evo)
                .then(pl.col("_c").fill_null(0))
                .otherwise(None)
                .cast(pl.Int32)
                .alias("evolution_continued"),
                pl.when(is_comp_evo)
                .then(pl.col("_a").fill_null(0))
                .otherwise(None)
                .cast(pl.Int32)
                .alias("evolution_added"),
                pl.when(is_comp_evo)
                .then(pl.col("_l").fill_null(0))
                .otherwise(None)
                .cast(pl.Int32)
                .alias("evolution_left"),
                pl.when(is_comp_evo)
                .then(pl.col("_mi").fill_null(0))
                .otherwise(None)
                .cast(pl.Int32)
                .alias("evolution_migrated_in"),
                pl.when(is_comp_evo)
                .then(pl.col("_mo").fill_null(0))
                .otherwise(None)
                .cast(pl.Int32)
                .alias("evolution_migrated_out"),
                pl.when(pl.col("_st_all") >= 0)
                .then(pl.col("_st_all"))
                .otherwise(None)
                .cast(pl.Int32)
                .alias("evolution_streak_days"),
                pl.when(is_comp_ex)
                .then(pl.col("_c_ex").fill_null(0))
                .otherwise(None)
                .cast(pl.Int32)
                .alias("evolution_continued_ex_st"),
                pl.when(is_comp_ex)
                .then(pl.col("_a_ex").fill_null(0))
                .otherwise(None)
                .cast(pl.Int32)
                .alias("evolution_added_ex_st"),
                pl.when(is_comp_ex)
                .then(pl.col("_l_ex").fill_null(0))
                .otherwise(None)
                .cast(pl.Int32)
                .alias("evolution_left_ex_st"),
                pl.when(is_comp_ex)
                .then(pl.col("_mi_ex").fill_null(0))
                .otherwise(None)
                .cast(pl.Int32)
                .alias("evolution_migrated_in_ex_st"),
                pl.when(is_comp_ex)
                .then(pl.col("_mo_ex").fill_null(0))
                .otherwise(None)
                .cast(pl.Int32)
                .alias("evolution_migrated_out_ex_st"),
                pl.when(pl.col("_st_ex") >= 0)
                .then(pl.col("_st_ex"))
                .otherwise(None)
                .cast(pl.Int32)
                .alias("evolution_streak_days_ex_st"),
            ]
        )
        all_level_parts.append(lvl_out)

    if not all_level_parts:
        return pl.DataFrame(schema=out_schema)
    return pl.concat(all_level_parts, how="vertical").sort(
        ["trade_date", "sector_level", "sector_code"]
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
    "extract_limit_daily_status",
    "resolve_board_group",
    "resolve_regime_limit_pct",
]
