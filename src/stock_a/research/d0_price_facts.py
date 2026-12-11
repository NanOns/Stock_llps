"""D0首日价格损伤与ALG-27辅助原语：严格使用连续官方市场会话。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation, localcontext
from fractions import Fraction
from typing import Any, Mapping, Sequence

from stock_a.research.entry_history.support import trade_status_state_from_pg_row


@dataclass(frozen=True)
class D0FirstDayDamage:
    """D0首日损伤三态事实及其精确计算值。"""

    state: str
    quality: str
    reason_code: str
    reason: str
    current_close: Fraction | None
    ma20: Fraction | None
    close_to_ma20: Fraction | None
    official_sessions: tuple[date, ...]
    missing_sessions: tuple[date, ...]
    source_capture_id: int | None = None
    price_coordinate: str = "FORWARD_ADJUSTED"
    time_role: str = "NON_PIT_RETROSPECTIVE"


def _unknown(
    reason_code: str,
    *,
    sessions: tuple[date, ...],
    missing: tuple[date, ...] = (),
    source_capture_id: int | None = None,
    price_coordinate: str = "FORWARD_ADJUSTED",
) -> D0FirstDayDamage:
    return D0FirstDayDamage(
        state="UNKNOWN",
        quality="UNKNOWN",
        reason_code=reason_code,
        reason=_REASONS.get(reason_code, "原始价格窗口不满足计算质量要求。"),
        current_close=None,
        ma20=None,
        close_to_ma20=None,
        official_sessions=sessions,
        missing_sessions=missing,
        source_capture_id=source_capture_id,
        price_coordinate=price_coordinate,
    )


def calculate_d0_first_day_damage(
    *,
    target_session: date,
    official_sessions: Sequence[date],
    history_rows_by_session: Mapping[date, Mapping[str, object]],
    source_symbol: str,
    source_capture_id: int,
    price_coordinate: str = "FORWARD_ADJUSTED",
) -> D0FirstDayDamage:
    """按目标日及其前19个会话以同一QFQ坐标计算C/MA20<97/100。"""
    if type(source_capture_id) is not int or source_capture_id <= 0:
        raise ValueError("D0损伤必须绑定paired source_capture_id")
    if price_coordinate != "FORWARD_ADJUSTED":
        return _unknown(
            "QFQ_COORDINATE_REQUIRED",
            sessions=tuple(official_sessions),
            source_capture_id=source_capture_id,
            price_coordinate=price_coordinate,
        )
    sessions = tuple(official_sessions)
    if (
        type(target_session) is not date
        or not sessions
        or any(type(session) is not date for session in sessions)
        or tuple(sorted(set(sessions))) != sessions
        or sessions[-1] != target_session
    ):
        return _unknown(
            "OFFICIAL_WINDOW_INVALID",
            sessions=sessions,
            source_capture_id=source_capture_id,
            price_coordinate=price_coordinate,
        )

    window = sessions[-20:]
    if len(window) != 20:
        return _unknown(
            "OFFICIAL_WINDOW_LEFT_TRUNCATED",
            sessions=window,
            source_capture_id=source_capture_id,
            price_coordinate=price_coordinate,
        )

    closes: list[Fraction] = []
    missing: list[date] = []
    for session in window:
        row = history_rows_by_session.get(session)
        if row is None:
            missing.append(session)
            continue
        if (
            row.get("session_date") != session
            or row.get("source_symbol") != source_symbol
            or row.get("source_capture_id") != source_capture_id
        ):
            return _unknown(
                "SOURCE_CAPTURE_IDENTITY_MISMATCH",
                sessions=window,
                source_capture_id=source_capture_id,
                price_coordinate=price_coordinate,
            )
        row_coordinate = row.get(
            "qfq_price_coordinate"
            if price_coordinate == "FORWARD_ADJUSTED"
            else "raw_price_coordinate",
            row.get("price_coordinate"),
        )
        if row_coordinate != price_coordinate:
            return _unknown(
                "PRICE_COORDINATE_MISMATCH",
                sessions=window,
                source_capture_id=source_capture_id,
                price_coordinate=price_coordinate,
            )
        response_fields = row.get("qfq_response_fields")
        if (
            row.get("qfq_adjustflag") not in (2, "2")
            or row.get("qfq_response_session_date")
            not in (
                session,
                session.isoformat(),
            )
            or str(row.get("qfq_response_source_code") or "").upper()
            != source_symbol.upper()
            or not isinstance(response_fields, (list, tuple, set, frozenset))
            or not {"date", "code", "close"}.issubset(set(response_fields))
        ):
            return _unknown(
                "QFQ_RESPONSE_IDENTITY_MISMATCH",
                sessions=window,
                source_capture_id=source_capture_id,
                price_coordinate=price_coordinate,
            )
        if row.get("qfq_bar_status") != "TARGET_PRESENT":
            return _unknown(
                "OFFICIAL_SESSION_BAR_MISSING",
                sessions=window,
                missing=(session,),
                source_capture_id=source_capture_id,
                price_coordinate=price_coordinate,
            )
        trade_state, trade_reason = trade_status_state_from_pg_row(
            row, price_coordinate="FORWARD_ADJUSTED"
        )
        if trade_state != "ACTUAL":
            return _unknown(
                trade_reason or "TRADE_STATUS_UNKNOWN",
                sessions=window,
                missing=(session,),
                source_capture_id=source_capture_id,
                price_coordinate=price_coordinate,
            )
        if row.get("qfq_close_quality") != "OBSERVED":
            reason_code = row.get("qfq_close_reason") or "QFQ_CLOSE_QUALITY_UNKNOWN"
            return _unknown(
                str(reason_code),
                sessions=window,
                source_capture_id=source_capture_id,
                price_coordinate=price_coordinate,
            )
        close_value = row.get("qfq_close")
        if (
            isinstance(close_value, bool)
            or not isinstance(close_value, (Decimal, int, Fraction))
            or isinstance(close_value, Decimal)
            and not close_value.is_finite()
        ):
            return _unknown(
                "INVALID_PRICE_CLOSE",
                sessions=window,
                source_capture_id=source_capture_id,
                price_coordinate=price_coordinate,
            )
        close_value = Fraction(close_value)
        if close_value <= 0:
            return _unknown(
                "INVALID_PRICE_CLOSE",
                sessions=window,
                source_capture_id=source_capture_id,
                price_coordinate=price_coordinate,
            )
        closes.append(close_value)

    if missing:
        return _unknown(
            "OFFICIAL_SESSION_BAR_MISSING",
            sessions=window,
            missing=tuple(missing),
            source_capture_id=source_capture_id,
            price_coordinate=price_coordinate,
        )
    current_close = closes[-1]
    ma20 = sum(closes, Fraction(0)) / 20
    close_to_ma20 = current_close / ma20
    damaged = close_to_ma20 < Fraction(97, 100)
    reason_code = "DAMAGE_THRESHOLD_TRUE" if damaged else "DAMAGE_THRESHOLD_FALSE"
    reason = (
        "目标收盘价与严格20会话均线之比低于97/100。"
        if damaged
        else "目标收盘价与严格20会话均线之比未低于97/100。"
    )
    return D0FirstDayDamage(
        state="TRUE" if damaged else "FALSE",
        quality="OBSERVED",
        reason_code=reason_code,
        reason=reason,
        current_close=current_close,
        ma20=ma20,
        close_to_ma20=close_to_ma20,
        official_sessions=window,
        missing_sessions=(),
        source_capture_id=source_capture_id,
        price_coordinate=price_coordinate,
    )


_REASONS = {
    "OFFICIAL_WINDOW_INVALID": "官方会话窗口缺少目标日或顺序不唯一。",
    "OFFICIAL_WINDOW_LEFT_TRUNCATED": "目标日前不足所需连续官方会话。",
    "SOURCE_CAPTURE_IDENTITY_MISMATCH": "历史行与目标来源代码、日期或paired capture不一致。",
    "QFQ_SOURCE_CAPTURE_MISSING": "历史行缺少独立QFQ捕获ID，不拿paired捕获掩盖缺失。",
    "QFQ_TARGET_CAPTURE_MISSING": "目标日行缺少独立QFQ捕获ID，不拿paired捕获掩盖缺失。",
    "PRICE_COORDINATE_MISMATCH": "官方会话窗口内的价格坐标不是QFQ。",
    "MIXED_PRICE_COORDINATE": "严格窗口内QFQ价格来自不同捕获且缺少同basis可比证据。",
    "OFFICIAL_SESSION_BAR_MISSING": "严格官方窗口至少一个会话缺少有效QFQ日线。",
    "CONFIRMED_SUSPENSION_NO_ACTUAL_BAR": "官方会话已证停牌，不存在实际成交Bar。",
    "INVALID_PRICE_CLOSE": "官方会话QFQ收盘价缺失、非有限或非正数。",
    "QFQ_PRICE_QUALITY_UNKNOWN": "官方会话QFQ价格质量未知。",
    "QFQ_RESPONSE_IDENTITY_MISMATCH": "QFQ响应日期或证券代码与目标会话不一致。",
    "INVALID_PRICE_OHLC": "官方会话QFQ OHLC缺失、非法或不满足价格范围关系。",
    "OLS20_OBSERVED": "严格前20个官方会话对数收盘价OLS斜率与R2已计算。",
    "OLS20_SST_ZERO": "严格前20个官方会话对数收盘价总平方差为零，R2不可确定（UNKNOWN）。",
    "PRIOR5_BELOW_TRUE": "前5个历史端点中各自C<=自身MA20的天数达到至少2天。",
    "PRIOR5_BELOW_FALSE": "前5个历史端点中各自C<=自身MA20的天数不足2天。",
    "LIQ20_THRESHOLD_TRUE": "严格前20个官方会话RAW CNY成交额中位数达到20,000,000元。",
    "LIQ20_THRESHOLD_FALSE": "严格前20个官方会话RAW CNY成交额中位数低于20,000,000元。",
    "RAW_AMOUNT_QUALITY_UNKNOWN": "严格会话RAW成交额质量未知。",
    "RAW_AMOUNT_QUALITY_BAD": "严格会话RAW成交额值非法。",
    "RAW_AMOUNT_UNIT_UNVERIFIED": "严格会话RAW成交额未绑定CNY_VERIFIED单位合同。",
    "RAW_COORDINATE_MISMATCH": "严格会话RAW成交额不是RAW_UNADJUSTED未复权坐标。",
    "SEVERE_DROP_RET1_TRUE": "目标日日收益率ret1<=-0.08，触发严重下跌。",
    "SEVERE_DROP_LOGRET_SIGMA_TRUE": "目标日对数收益率触发-max(-log(0.96), 2*prior_sigma20)严重下跌。",
    "SEVERE_DROP_EXCLUDED_BY_POSITIVE_RET1": "目标日ret1>0，直接排除严重下跌。",
    "SEVERE_DROP_FALSE": "目标日未触发ret1<=-0.08或2*prior_sigma20严重下跌阈值。",
}

_D0_LIQ20_THRESHOLD_CNY = Fraction(20_000_000)
# 实测 BaoStock adjustflag=2 前复权因子存在 1e-6 ~ 4e-5 级尾差，用于复权因子比例校验的舍入容差。
BAOSTOCK_QFQ_ROUNDING_TOLERANCE = Fraction(1, 10000)
# 前复权价格连续性/除权断口价格比较容差：精确到分（0.01 元）。
BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE = Fraction(1, 100)


def _to_fraction(value: Any) -> Fraction | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, Fraction):
        return value
    if isinstance(value, Decimal):
        return Fraction(value) if value.is_finite() else None
    if isinstance(value, int):
        return Fraction(value)
    if isinstance(value, str):
        try:
            dec = Decimal(value)
        except InvalidOperation:
            return None
        return Fraction(dec) if dec.is_finite() else None
    return None


def _observed_positive_fraction(
    row: Mapping[str, Any], value_key: str, *quality_keys: str
) -> Fraction | None:
    """提取已观测且严格大于0的精确分数价格；质量不明确或非正数返回None。"""
    quality_ok = False
    for qkey in quality_keys:
        if qkey in row and row.get(qkey) is not None:
            if row.get(qkey) != "OBSERVED":
                return None
            quality_ok = True
    if not quality_ok:
        return None
    val = _to_fraction(row.get(value_key))
    if val is None or val <= 0:
        return None
    return val


def _row_symbol_key(row: Mapping[str, Any]) -> str | None:
    for key in ("source_symbol", "source_code"):
        val = row.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip().upper()
    return None


def _row_has_valid_qfq_identity(row: Mapping[str, Any]) -> bool:
    """核验单行 QFQ 响应身份、交易日一致性与基础正价格观测质量。"""
    if not isinstance(row, Mapping):
        return False
    if "qfq_adjustflag" in row and row.get("qfq_adjustflag") not in ("2", 2):
        return False
    if (
        "qfq_price_coordinate" in row
        and row.get("qfq_price_coordinate") != "FORWARD_ADJUSTED"
    ):
        return False
    if "qfq_bar_status" in row and row.get("qfq_bar_status") != "TARGET_PRESENT":
        return False
    row_date = row.get("session_date")
    if "session_date" in row and type(row_date) is not date:
        return False
    if "qfq_response_session_date" in row:
        resp_date = row.get("qfq_response_session_date")
        if isinstance(resp_date, str):
            try:
                resp_date = date.fromisoformat(resp_date)
            except ValueError:
                return False
        if (
            type(resp_date) is not date
            or type(row_date) is not date
            or resp_date != row_date
        ):
            return False
    sym = _row_symbol_key(row)
    if "qfq_response_source_code" in row:
        resp_code = row.get("qfq_response_source_code")
        if (
            sym is None
            or not isinstance(resp_code, str)
            or not resp_code.strip()
            or resp_code.strip().upper() != sym
        ):
            return False
    qfq_close = _observed_positive_fraction(
        row, "qfq_close", "qfq_close_quality", "qfq_price_quality"
    )
    if qfq_close is None:
        return False
    return True


def qfq_pair_economically_comparable(
    prev_row: Mapping[str, Any], cur_row: Mapping[str, Any]
) -> bool:
    """核验相邻实际交易日跨捕获QFQ行是否同复权基准。

    前置必须同时满足同证券、时间非倒序、双边合法QFQ观测质量与响应身份；
    除同有效显式坐标或同qfq_source_capture_id外，跨捕获放行须满足：
    1) 常规无除权日：prev_raw_close == cur_raw_preclose，且 prev_qfq_close 与
       cur_qfq_preclose 一致（允许 BaoStock 供应方舍入容差 <= 1e-4），且前后日
       复权因子一致；
    2) 已完成定向换基除权日：prev_raw_close != cur_raw_preclose，且前日已按最新
       基准复权（prev_qfq_close != prev_raw_close）并与 cur_qfq_preclose 衔接
       在舍入容差 <= 1e-4 内。
    不以单个价差替代完整前提校验；任一价格/质量/身份缺失或未换基除权跳口均返回False。
    """
    if not _row_has_valid_qfq_identity(prev_row) or not _row_has_valid_qfq_identity(
        cur_row
    ):
        return False
    prev_sym = _row_symbol_key(prev_row)
    cur_sym = _row_symbol_key(cur_row)
    if (
        ("source_symbol" in prev_row or "source_code" in prev_row) and prev_sym is None
    ) or (("source_symbol" in cur_row or "source_code" in cur_row) and cur_sym is None):
        return False
    if prev_sym is not None and cur_sym is not None and prev_sym != cur_sym:
        return False
    prev_date = prev_row.get("session_date")
    cur_date = cur_row.get("session_date")
    if type(prev_date) is date and type(cur_date) is date and prev_date > cur_date:
        return False
    for candidate_row in (prev_row, cur_row):
        if (
            "qfq_tradestatus_quality" in candidate_row
            or "qfq_tradestatus_value" in candidate_row
        ):
            t_state, _ = trade_status_state_from_pg_row(
                candidate_row, price_coordinate="FORWARD_ADJUSTED"
            )
            if t_state != "ACTUAL":
                return False
    prev_explicit = prev_row.get("qfq_coordinate_id")
    cur_explicit = cur_row.get("qfq_coordinate_id")
    if (
        isinstance(prev_explicit, str)
        and prev_explicit
        and prev_explicit != "FORWARD_ADJUSTED"
        and "COORDINATE_UNKNOWN" not in prev_explicit
        and isinstance(cur_explicit, str)
        and cur_explicit
        and cur_explicit != "FORWARD_ADJUSTED"
        and "COORDINATE_UNKNOWN" not in cur_explicit
    ):
        if prev_explicit == cur_explicit:
            return True
    prev_cap = prev_row.get("qfq_source_capture_id")
    cur_cap = cur_row.get("qfq_source_capture_id")
    if type(prev_cap) is int and prev_cap > 0 and prev_cap == cur_cap:
        return True
    if not (
        type(prev_cap) is int and prev_cap > 0 and type(cur_cap) is int and cur_cap > 0
    ):
        return False
    if type(prev_date) is date and type(cur_date) is date and prev_date == cur_date:
        return False
    prev_raw_close = _observed_positive_fraction(
        prev_row, "raw_close", "raw_close_quality", "price_quality"
    )
    prev_qfq_close = _observed_positive_fraction(
        prev_row, "qfq_close", "qfq_close_quality", "qfq_price_quality"
    )
    cur_raw_close = _observed_positive_fraction(
        cur_row, "raw_close", "raw_close_quality", "price_quality"
    )
    cur_qfq_close = _observed_positive_fraction(
        cur_row, "qfq_close", "qfq_close_quality", "qfq_price_quality"
    )
    cur_raw_preclose = _observed_positive_fraction(
        cur_row, "raw_preclose", "raw_preclose_quality"
    )
    cur_qfq_preclose = _observed_positive_fraction(
        cur_row, "qfq_preclose", "qfq_preclose_quality"
    )
    if (
        prev_raw_close is None
        or prev_qfq_close is None
        or cur_raw_close is None
        or cur_qfq_close is None
        or cur_raw_preclose is None
        or cur_qfq_preclose is None
    ):
        return False
    # 情况1：无除权除息常规日，前日未复权收盘等于当日未复权昨收（价格比较精确到分 0.01 元），
    # 且前后日 QFQ 昨收连续（精确到分 0.01 元）、前后日复权因子相等
    if (
        abs(prev_raw_close - cur_raw_preclose) <= BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE
        and abs(prev_qfq_close - cur_qfq_preclose)
        <= BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE
        and (
            prev_qfq_close * cur_raw_close == cur_qfq_close * prev_raw_close
            or abs(prev_qfq_close / prev_raw_close - cur_qfq_close / cur_raw_close)
            <= BAOSTOCK_QFQ_ROUNDING_TOLERANCE
        )
    ):
        return True
    # 情况2：除权除息日已定向用 BaoStock adjustflag=2 刷新新基准历史，
    # 表现为未复权昨收发生跳变（差值 > 0.01 元），且前日 qfq_close 已对齐至当日 qfq_preclose
    # （价格比较精确到分 0.01 元），同时前日 qfq_close 与 prev_raw_close 差值 > 0.01 元（已复权而非旧原值）。
    if (
        abs(prev_raw_close - cur_raw_preclose) > BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE
        and abs(prev_qfq_close - prev_raw_close) > BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE
        and abs(prev_qfq_close - cur_qfq_preclose)
        <= BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE
    ):
        return True
    return False


def qfq_series_economically_comparable(
    rows_by_session: Mapping[Any, Any],
    start_session: date,
    end_session: date,
    *,
    official_sessions: Sequence[date] | None = None,
) -> bool:
    """核验 [start_session, end_session] 闭区间内所有实际交易日 QFQ 经济坐标连续可比。

    - 若提供 official_sessions，则严格遍历区间内每个官方交易日（杜绝稀疏 dict 跳过缺口）；
    - 允许跳过已确认停牌日（CONFIRMED_SUSPENSION），但任意非停牌缺失或质量未知立即返回 False；
    - 区间内所有相邻实际交易日必须逐对通过 qfq_pair_economically_comparable。
    """
    if (
        not isinstance(rows_by_session, Mapping)
        or type(start_session) is not date
        or type(end_session) is not date
    ):
        return False
    lo, hi = (
        (start_session, end_session)
        if start_session <= end_session
        else (end_session, start_session)
    )
    if official_sessions is not None:
        dated_sessions = [
            d for d in official_sessions if type(d) is date and lo <= d <= hi
        ]
        if (
            not dated_sessions
            or dated_sessions[0] != lo
            or dated_sessions[-1] != hi
            or dated_sessions != sorted(set(dated_sessions))
        ):
            return False
    else:
        dated_sessions = sorted(
            d for d in rows_by_session.keys() if type(d) is date and lo <= d <= hi
        )
        if not dated_sessions or dated_sessions[0] != lo or dated_sessions[-1] != hi:
            return False
    prev_actual: Mapping[str, Any] | None = None
    for d in dated_sessions:
        item = rows_by_session.get(d)
        if not isinstance(item, Mapping):
            return False
        trade_state, _ = trade_status_state_from_pg_row(
            item, price_coordinate="FORWARD_ADJUSTED"
        )
        if trade_state == "CONFIRMED_SUSPENSION":
            continue
        if (
            trade_state != "ACTUAL"
            or item.get("qfq_bar_status") != "TARGET_PRESENT"
            or not _row_has_valid_qfq_identity(item)
        ):
            return False
        if prev_actual is not None and not qfq_pair_economically_comparable(
            prev_actual, item
        ):
            return False
        prev_actual = item
    return prev_actual is not None


def qfq_series_comparable_without_rebase(
    rows_by_session: Mapping[Any, Any],
    start_session: date,
    end_session: date,
    *,
    official_sessions: Sequence[date] | None = None,
) -> bool:
    """核验 [start_session, end_session] 闭区间内 QFQ 连续可比且全程未发生除权除息换基。

    用于判断历史旧冻结价格数值（如旧冻结失效线、旧支撑锚、旧冻结峰、旧冻结 P0）是否仍直接处于
    当前价格经济坐标：若区间内任一相邻实际交易日存在 raw_preclose != prev_raw_close（除权断口），
    即使 QFQ 已经定向换基连续可比，也严禁直接拿旧冻结价格数值与今日新 QFQ 价格比较。
    """
    if not qfq_series_economically_comparable(
        rows_by_session,
        start_session,
        end_session,
        official_sessions=official_sessions,
    ):
        return False
    lo, hi = (
        (start_session, end_session)
        if start_session <= end_session
        else (end_session, start_session)
    )
    if official_sessions is not None:
        dated_sessions = [
            d for d in official_sessions if type(d) is date and lo <= d <= hi
        ]
    else:
        dated_sessions = sorted(
            d for d in rows_by_session.keys() if type(d) is date and lo <= d <= hi
        )
    prev_actual: Mapping[str, Any] | None = None
    for d in dated_sessions:
        item = rows_by_session.get(d)
        if not isinstance(item, Mapping):
            return False
        trade_state, _ = trade_status_state_from_pg_row(
            item, price_coordinate="FORWARD_ADJUSTED"
        )
        if trade_state == "CONFIRMED_SUSPENSION":
            continue
        if prev_actual is not None:
            prev_raw_close = _observed_positive_fraction(
                prev_actual, "raw_close", "raw_close_quality", "price_quality"
            )
            cur_raw_preclose = _observed_positive_fraction(
                item, "raw_preclose", "raw_preclose_quality"
            )
            if (
                prev_raw_close is None
                or cur_raw_preclose is None
                or abs(prev_raw_close - cur_raw_preclose)
                > BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE
            ):
                return False
        prev_actual = item
    return prev_actual is not None


def _has_qfq_comparable_evidence(
    row: Mapping[str, Any],
    target_row: Mapping[str, Any] | None,
    *,
    rows_by_session: Mapping[Any, Any] | None = None,
    official_sessions: Sequence[date] | None = None,
) -> bool:
    """判断跨捕获QFQ行是否携带真实合法同basis可比证据；无证跨捕获返回False。"""
    if not isinstance(row, Mapping) or not isinstance(target_row, Mapping):
        return False
    row_date = row.get("session_date")
    target_date = target_row.get("session_date")
    if type(row_date) is not date or type(target_date) is not date:
        return False
    if row_date == target_date:
        return qfq_pair_economically_comparable(row, target_row)
    if isinstance(rows_by_session, Mapping):
        return qfq_series_economically_comparable(
            rows_by_session,
            row_date,
            target_date,
            official_sessions=official_sessions,
        )
    # 若提供了官方会话表且两日之间存在未提供的中间会话，禁止直接跳过中间日比对
    if official_sessions is not None:
        lo, hi = (
            (row_date, target_date)
            if row_date < target_date
            else (target_date, row_date)
        )
        between = [d for d in official_sessions if type(d) is date and lo < d < hi]
        if between:
            return False
    first_row, second_row = (
        (row, target_row) if row_date < target_date else (target_row, row)
    )
    return qfq_pair_economically_comparable(first_row, second_row)


def _validate_window_sessions(
    target_session: date,
    official_sessions: Sequence[date],
    required_len: int,
) -> tuple[tuple[date, ...] | None, str | None]:
    sessions = tuple(official_sessions)
    if (
        type(target_session) is not date
        or not sessions
        or any(type(s) is not date for s in sessions)
        or tuple(sorted(set(sessions))) != sessions
        or sessions[-1] != target_session
    ):
        return None, "OFFICIAL_WINDOW_INVALID"
    if len(sessions) < required_len:
        return sessions, "OFFICIAL_WINDOW_LEFT_TRUNCATED"
    return sessions[-required_len:], None


def _extract_strict_qfq_close(
    *,
    session: date,
    row: Mapping[str, Any] | None,
    source_symbol: str,
    target_qfq_capture_id: int | None,
    target_row: Mapping[str, Any] | None,
    rows_by_session: Mapping[Any, Any] | None = None,
    official_sessions: Sequence[date] | None = None,
) -> tuple[Fraction | None, str | None]:
    """按F02规则提取单日严格QFQ收盘价：支持同basis跨捕获放行，无证跨捕获标MIXED_PRICE_COORDINATE。"""
    if row is None:
        return None, "OFFICIAL_SESSION_BAR_MISSING"
    if row.get("session_date") != session or row.get("source_symbol") != source_symbol:
        return None, "SOURCE_CAPTURE_IDENTITY_MISMATCH"
    row_qfq_cap = row.get("qfq_source_capture_id")
    if type(row_qfq_cap) is not int or row_qfq_cap <= 0:
        return None, "QFQ_SOURCE_CAPTURE_MISSING"
    if target_qfq_capture_id is None:
        return None, "QFQ_TARGET_CAPTURE_MISSING"
    if row_qfq_cap != target_qfq_capture_id and not _has_qfq_comparable_evidence(
        row,
        target_row,
        rows_by_session=rows_by_session,
        official_sessions=official_sessions,
    ):
        return None, "MIXED_PRICE_COORDINATE"
    row_coord = row.get("qfq_price_coordinate", row.get("price_coordinate"))
    if row_coord != "FORWARD_ADJUSTED":
        return None, "PRICE_COORDINATE_MISMATCH"
    if row.get("qfq_adjustflag") not in (2, "2"):
        return None, "QFQ_RESPONSE_IDENTITY_MISMATCH"
    response_fields = row.get("qfq_response_fields")
    if (
        row.get("qfq_response_session_date") not in (session, session.isoformat())
        or str(row.get("qfq_response_source_code") or "").upper()
        != source_symbol.upper()
        or not isinstance(response_fields, (list, tuple, set, frozenset))
        or not {"date", "code", "close"}.issubset(set(response_fields))
    ):
        return None, "QFQ_RESPONSE_IDENTITY_MISMATCH"
    trade_state, trade_reason = trade_status_state_from_pg_row(
        row, price_coordinate="FORWARD_ADJUSTED"
    )
    if trade_state == "CONFIRMED_SUSPENSION":
        return None, "CONFIRMED_SUSPENSION_NO_ACTUAL_BAR"
    if trade_state != "ACTUAL":
        return None, trade_reason or "TRADE_STATUS_UNKNOWN"
    if row.get("qfq_bar_status") != "TARGET_PRESENT":
        return None, "OFFICIAL_SESSION_BAR_MISSING"
    if row.get("qfq_close_quality") != "OBSERVED":
        return None, str(row.get("qfq_close_reason") or "QFQ_PRICE_QUALITY_UNKNOWN")
    close_val = _to_fraction(row.get("qfq_close"))
    if close_val is None or close_val <= 0:
        return None, "INVALID_PRICE_CLOSE"
    return close_val, None


def _extract_strict_raw_amount(
    *,
    session: date,
    row: Mapping[str, Any] | None,
    source_symbol: str,
) -> tuple[Fraction | None, str | None]:
    """独立按RAW_UNADJUSTED坐标与raw_source_capture_id提取严格RAW CNY成交额。"""
    if row is None:
        return None, "OFFICIAL_SESSION_BAR_MISSING"
    if row.get("session_date") != session or row.get("source_symbol") != source_symbol:
        return None, "SOURCE_CAPTURE_IDENTITY_MISMATCH"
    row_raw_cap = row.get("raw_source_capture_id")
    if row_raw_cap is None:
        row_raw_cap = row.get("source_capture_id")
    if type(row_raw_cap) is not int or row_raw_cap <= 0:
        return None, "SOURCE_CAPTURE_IDENTITY_MISMATCH"
    if row.get("raw_adjustflag") not in (None, 3, "3"):
        return None, "RAW_COORDINATE_MISMATCH"
    trade_state, trade_reason = trade_status_state_from_pg_row(
        row, price_coordinate="RAW_UNADJUSTED"
    )
    if trade_state == "CONFIRMED_SUSPENSION":
        return None, "CONFIRMED_SUSPENSION_NO_ACTUAL_BAR"
    if trade_state != "ACTUAL":
        return None, trade_reason or "TRADE_STATUS_UNKNOWN"
    if row.get("bar_status") != "TARGET_PRESENT":
        return None, "OFFICIAL_SESSION_BAR_MISSING"
    if row.get("raw_amount_quality") == "BAD_VALUE":
        return None, "RAW_AMOUNT_QUALITY_BAD"
    if row.get("raw_amount_quality") != "RAW_SOURCE_VALUE_OBSERVED":
        return None, str(row.get("raw_amount_reason") or "RAW_AMOUNT_QUALITY_UNKNOWN")
    if row.get("amount_unit_status") != "CNY_VERIFIED":
        return None, "RAW_AMOUNT_UNIT_UNVERIFIED"
    amount = _to_fraction(row.get("raw_amount"))
    if amount is None or amount < 0:
        return None, "RAW_AMOUNT_QUALITY_BAD"
    return amount, None


def _resolve_target_qfq_capture_id(
    target_row: Mapping[str, Any] | None,
    explicit_capture_id: int | None,
) -> int | None:
    if isinstance(target_row, Mapping):
        qfq_cap = target_row.get("qfq_source_capture_id")
        return qfq_cap if type(qfq_cap) is int and qfq_cap > 0 else None
    return explicit_capture_id


@dataclass(frozen=True)
class D0Ols20Result:
    """ALG-27：前20个严格官方会话对数收盘价OLS斜率与R2。"""

    state: str
    quality: str
    reason_code: str
    reason: str
    slope: Decimal | None
    r2: Decimal | None
    slope_quality: str
    r2_quality: str
    official_sessions: tuple[date, ...]
    missing_sessions: tuple[date, ...]
    price_coordinate: str = "FORWARD_ADJUSTED"
    time_role: str = "NON_PIT_RETROSPECTIVE"


def calculate_d0_ols20(
    *,
    target_session: date,
    official_sessions: Sequence[date],
    history_rows_by_session: Mapping[date, Mapping[str, Any] | None],
    source_symbol: str,
    source_capture_id: int | None = None,
    price_coordinate: str = "FORWARD_ADJUSTED",
) -> D0Ols20Result:
    """按目标日前20个严格官方会话计算log(close)线性回归斜率与R2；SST=0时R2为UNKNOWN。"""
    if price_coordinate != "FORWARD_ADJUSTED":
        return D0Ols20Result(
            state="UNKNOWN",
            quality="UNKNOWN",
            reason_code="PRICE_COORDINATE_MISMATCH",
            reason=_REASONS["PRICE_COORDINATE_MISMATCH"],
            slope=None,
            r2=None,
            slope_quality="UNKNOWN",
            r2_quality="UNKNOWN",
            official_sessions=tuple(official_sessions),
            missing_sessions=(),
            price_coordinate=price_coordinate,
        )
    window, win_err = _validate_window_sessions(target_session, official_sessions, 21)
    if win_err or window is None:
        return D0Ols20Result(
            state="UNKNOWN",
            quality="UNKNOWN",
            reason_code=win_err or "OFFICIAL_WINDOW_INVALID",
            reason=_REASONS.get(win_err or "OFFICIAL_WINDOW_INVALID", "窗口无效。"),
            slope=None,
            r2=None,
            slope_quality="UNKNOWN",
            r2_quality="UNKNOWN",
            official_sessions=window or tuple(official_sessions),
            missing_sessions=(),
        )
    prior_20 = window[:20]
    target_row = history_rows_by_session.get(target_session)
    target_qfq_cap = _resolve_target_qfq_capture_id(target_row, source_capture_id)
    closes: list[Fraction] = []
    missing: list[date] = []
    first_err: str | None = None
    for session in prior_20:
        val, err = _extract_strict_qfq_close(
            session=session,
            row=history_rows_by_session.get(session),
            source_symbol=source_symbol,
            target_qfq_capture_id=target_qfq_cap,
            target_row=target_row,
            rows_by_session=history_rows_by_session,
            official_sessions=window,
        )
        if err is not None or val is None:
            missing.append(session)
            if first_err is None:
                first_err = err or "OFFICIAL_SESSION_BAR_MISSING"
        else:
            closes.append(val)
    if missing or len(closes) != 20:
        code = first_err or "OFFICIAL_SESSION_BAR_MISSING"
        return D0Ols20Result(
            state="UNKNOWN",
            quality="UNKNOWN",
            reason_code=code,
            reason=_REASONS.get(code, "严格官方窗口缺少有效QFQ收盘价。"),
            slope=None,
            r2=None,
            slope_quality="UNKNOWN",
            r2_quality="UNKNOWN",
            official_sessions=prior_20,
            missing_sessions=tuple(missing),
        )
    if len(set(closes)) == 1:
        return D0Ols20Result(
            state="UNKNOWN",
            quality="UNKNOWN",
            reason_code="OLS20_SST_ZERO",
            reason=_REASONS["OLS20_SST_ZERO"],
            slope=Decimal(0),
            r2=None,
            slope_quality="OBSERVED",
            r2_quality="UNKNOWN",
            official_sessions=prior_20,
            missing_sessions=(),
        )
    with localcontext() as ctx:
        ctx.prec = 34
        logs = [(Decimal(c.numerator) / Decimal(c.denominator)).ln() for c in closes]
        mean_y = sum(logs, Decimal(0)) / Decimal(20)
        mean_x = Decimal(19) / Decimal(2)
        sxx = sum(((Decimal(i) - mean_x) ** 2 for i in range(20)), Decimal(0))
        sxy = sum(
            ((Decimal(i) - mean_x) * (y - mean_y) for i, y in enumerate(logs)),
            Decimal(0),
        )
        syy = sum(((y - mean_y) ** 2 for y in logs), Decimal(0))
        slope = sxy / sxx
        if syy == 0:
            return D0Ols20Result(
                state="UNKNOWN",
                quality="UNKNOWN",
                reason_code="OLS20_SST_ZERO",
                reason=_REASONS["OLS20_SST_ZERO"],
                slope=slope,
                r2=None,
                slope_quality="OBSERVED",
                r2_quality="UNKNOWN",
                official_sessions=prior_20,
                missing_sessions=(),
            )
        r2 = (sxy * sxy) / (sxx * syy)
    return D0Ols20Result(
        state="OBSERVED",
        quality="OBSERVED",
        reason_code="OLS20_OBSERVED",
        reason=_REASONS["OLS20_OBSERVED"],
        slope=slope,
        r2=r2,
        slope_quality="OBSERVED",
        r2_quality="OBSERVED",
        official_sessions=prior_20,
        missing_sessions=(),
    )


@dataclass(frozen=True)
class D0Prior5BelowResult:
    """ALG-27：目标日前5个历史端点各自C<=自身MA20的统计。"""

    state: str
    quality: str
    reason_code: str
    reason: str
    below_count: int | None
    official_sessions: tuple[date, ...]
    missing_sessions: tuple[date, ...]
    price_coordinate: str = "FORWARD_ADJUSTED"
    time_role: str = "NON_PIT_RETROSPECTIVE"


def calculate_d0_prior5_below(
    *,
    target_session: date,
    official_sessions: Sequence[date],
    history_rows_by_session: Mapping[date, Mapping[str, Any] | None],
    source_symbol: str,
    source_capture_id: int | None = None,
    price_coordinate: str = "FORWARD_ADJUSTED",
) -> D0Prior5BelowResult:
    """统计目标日前5个端点(t-5..t-1)各自收盘价<=其自身20会话MA20的天数(>=2为TRUE)。"""
    if price_coordinate != "FORWARD_ADJUSTED":
        return D0Prior5BelowResult(
            state="UNKNOWN",
            quality="UNKNOWN",
            reason_code="PRICE_COORDINATE_MISMATCH",
            reason=_REASONS["PRICE_COORDINATE_MISMATCH"],
            below_count=None,
            official_sessions=tuple(official_sessions),
            missing_sessions=(),
            price_coordinate=price_coordinate,
        )
    window, win_err = _validate_window_sessions(target_session, official_sessions, 25)
    if win_err or window is None:
        return D0Prior5BelowResult(
            state="UNKNOWN",
            quality="UNKNOWN",
            reason_code=win_err or "OFFICIAL_WINDOW_INVALID",
            reason=_REASONS.get(win_err or "OFFICIAL_WINDOW_INVALID", "窗口无效。"),
            below_count=None,
            official_sessions=window or tuple(official_sessions),
            missing_sessions=(),
        )
    prior_24 = window[:24]
    target_row = history_rows_by_session.get(target_session)
    target_qfq_cap = _resolve_target_qfq_capture_id(target_row, source_capture_id)
    closes: list[Fraction] = []
    missing: list[date] = []
    first_err: str | None = None
    for session in prior_24:
        val, err = _extract_strict_qfq_close(
            session=session,
            row=history_rows_by_session.get(session),
            source_symbol=source_symbol,
            target_qfq_capture_id=target_qfq_cap,
            target_row=target_row,
            rows_by_session=history_rows_by_session,
            official_sessions=window,
        )
        if err is not None or val is None:
            missing.append(session)
            if first_err is None:
                first_err = err or "OFFICIAL_SESSION_BAR_MISSING"
        else:
            closes.append(val)
    if missing or len(closes) != 24:
        code = first_err or "OFFICIAL_SESSION_BAR_MISSING"
        return D0Prior5BelowResult(
            state="UNKNOWN",
            quality="UNKNOWN",
            reason_code=code,
            reason=_REASONS.get(code, "严格官方窗口缺少有效QFQ收盘价。"),
            below_count=None,
            official_sessions=prior_24,
            missing_sessions=tuple(missing),
        )
    below_count = 0
    # closes索引0..23对应t-24..t-1；前5个历史端点为索引19..23(t-5..t-1)
    for idx in range(19, 24):
        ma20_k = sum(closes[idx - 19 : idx + 1], Fraction(0)) / 20
        if closes[idx] <= ma20_k:
            below_count += 1
    passed = below_count >= 2
    code = "PRIOR5_BELOW_TRUE" if passed else "PRIOR5_BELOW_FALSE"
    return D0Prior5BelowResult(
        state="TRUE" if passed else "FALSE",
        quality="OBSERVED",
        reason_code=code,
        reason=_REASONS[code],
        below_count=below_count,
        official_sessions=prior_24,
        missing_sessions=(),
    )


@dataclass(frozen=True)
class D0Liq20Result:
    """ALG-27：前20个严格官方会话RAW CNY成交额中位数>=20,000,000。"""

    state: str
    quality: str
    reason_code: str
    reason: str
    median_amount_cny: Fraction | None
    threshold_cny: Fraction
    official_sessions: tuple[date, ...]
    missing_sessions: tuple[date, ...]
    price_coordinate: str = "RAW_UNADJUSTED"
    time_role: str = "NON_PIT_RETROSPECTIVE"


def calculate_d0_liq20(
    *,
    target_session: date,
    official_sessions: Sequence[date],
    history_rows_by_session: Mapping[date, Mapping[str, Any] | None],
    source_symbol: str,
    threshold_cny: Fraction = _D0_LIQ20_THRESHOLD_CNY,
) -> D0Liq20Result:
    """独立按RAW未复权CNY金额计算严格前20个官方会话成交额中位数>=20,000,000。"""
    window, win_err = _validate_window_sessions(target_session, official_sessions, 21)
    if win_err or window is None:
        return D0Liq20Result(
            state="UNKNOWN",
            quality="UNKNOWN",
            reason_code=win_err or "OFFICIAL_WINDOW_INVALID",
            reason=_REASONS.get(win_err or "OFFICIAL_WINDOW_INVALID", "窗口无效。"),
            median_amount_cny=None,
            threshold_cny=threshold_cny,
            official_sessions=window or tuple(official_sessions),
            missing_sessions=(),
        )
    prior_20 = window[:20]
    amounts: list[Fraction] = []
    missing: list[date] = []
    first_err: str | None = None
    for session in prior_20:
        val, err = _extract_strict_raw_amount(
            session=session,
            row=history_rows_by_session.get(session),
            source_symbol=source_symbol,
        )
        if err is not None or val is None:
            missing.append(session)
            if first_err is None:
                first_err = err or "RAW_AMOUNT_QUALITY_UNKNOWN"
        else:
            amounts.append(val)
    if missing or len(amounts) != 20:
        code = first_err or "RAW_AMOUNT_QUALITY_UNKNOWN"
        return D0Liq20Result(
            state="UNKNOWN",
            quality="UNKNOWN",
            reason_code=code,
            reason=_REASONS.get(code, "严格前20会话RAW成交额不足或单位未验证。"),
            median_amount_cny=None,
            threshold_cny=threshold_cny,
            official_sessions=prior_20,
            missing_sessions=tuple(missing),
        )
    ordered = sorted(amounts)
    median_cny = (ordered[9] + ordered[10]) / 2
    passed = median_cny >= threshold_cny
    code = "LIQ20_THRESHOLD_TRUE" if passed else "LIQ20_THRESHOLD_FALSE"
    return D0Liq20Result(
        state="TRUE" if passed else "FALSE",
        quality="OBSERVED",
        reason_code=code,
        reason=_REASONS[code],
        median_amount_cny=median_cny,
        threshold_cny=threshold_cny,
        official_sessions=prior_20,
        missing_sessions=(),
    )


@dataclass(frozen=True)
class D0SevereDropResult:
    """ALG-27：严重下跌三态判定。"""

    state: str
    quality: str
    reason_code: str
    reason: str
    ret1: Fraction | None
    logret1: Decimal | None
    prior_sigma20: Decimal | None
    threshold_logret: Decimal | None
    official_sessions: tuple[date, ...]
    missing_sessions: tuple[date, ...]
    price_coordinate: str = "FORWARD_ADJUSTED"
    time_role: str = "NON_PIT_RETROSPECTIVE"


def calculate_d0_severe_drop(
    *,
    target_session: date,
    official_sessions: Sequence[date],
    history_rows_by_session: Mapping[date, Mapping[str, Any] | None],
    source_symbol: str,
    source_capture_id: int | None = None,
    price_coordinate: str = "FORWARD_ADJUSTED",
) -> D0SevereDropResult:
    """计算ret1<=-0.08 OR logret1<=-max(-log(0.96), 2*prior_sigma20)；ret1>0直接排除，否则真实计算prior_sigma20。"""
    if price_coordinate != "FORWARD_ADJUSTED":
        return D0SevereDropResult(
            state="UNKNOWN",
            quality="UNKNOWN",
            reason_code="PRICE_COORDINATE_MISMATCH",
            reason=_REASONS["PRICE_COORDINATE_MISMATCH"],
            ret1=None,
            logret1=None,
            prior_sigma20=None,
            threshold_logret=None,
            official_sessions=tuple(official_sessions),
            missing_sessions=(),
            price_coordinate=price_coordinate,
        )
    sessions = tuple(official_sessions)
    if (
        type(target_session) is not date
        or not sessions
        or any(type(s) is not date for s in sessions)
        or tuple(sorted(set(sessions))) != sessions
        or sessions[-1] != target_session
    ):
        return D0SevereDropResult(
            state="UNKNOWN",
            quality="UNKNOWN",
            reason_code="OFFICIAL_WINDOW_INVALID",
            reason=_REASONS["OFFICIAL_WINDOW_INVALID"],
            ret1=None,
            logret1=None,
            prior_sigma20=None,
            threshold_logret=None,
            official_sessions=sessions,
            missing_sessions=(),
        )
    if len(sessions) < 2:
        return D0SevereDropResult(
            state="UNKNOWN",
            quality="UNKNOWN",
            reason_code="OFFICIAL_WINDOW_LEFT_TRUNCATED",
            reason=_REASONS["OFFICIAL_WINDOW_LEFT_TRUNCATED"],
            ret1=None,
            logret1=None,
            prior_sigma20=None,
            threshold_logret=None,
            official_sessions=sessions,
            missing_sessions=(),
        )
    target_row = history_rows_by_session.get(target_session)
    target_qfq_cap = _resolve_target_qfq_capture_id(target_row, source_capture_id)
    prev_session = sessions[-2]
    c_prev, err_prev = _extract_strict_qfq_close(
        session=prev_session,
        row=history_rows_by_session.get(prev_session),
        source_symbol=source_symbol,
        target_qfq_capture_id=target_qfq_cap,
        target_row=target_row,
        rows_by_session=history_rows_by_session,
        official_sessions=sessions,
    )
    if err_prev is not None or c_prev is None:
        code = err_prev or "OFFICIAL_SESSION_BAR_MISSING"
        return D0SevereDropResult(
            state="UNKNOWN",
            quality="UNKNOWN",
            reason_code=code,
            reason=_REASONS.get(code, "前一官方会话QFQ收盘价不可用。"),
            ret1=None,
            logret1=None,
            prior_sigma20=None,
            threshold_logret=None,
            official_sessions=sessions[-2:],
            missing_sessions=(prev_session,),
        )
    c_curr, err_curr = _extract_strict_qfq_close(
        session=target_session,
        row=target_row,
        source_symbol=source_symbol,
        target_qfq_capture_id=target_qfq_cap,
        target_row=target_row,
        rows_by_session=history_rows_by_session,
        official_sessions=sessions,
    )
    if err_curr is not None or c_curr is None:
        code = err_curr or "OFFICIAL_SESSION_BAR_MISSING"
        return D0SevereDropResult(
            state="UNKNOWN",
            quality="UNKNOWN",
            reason_code=code,
            reason=_REASONS.get(code, "目标官方会话QFQ收盘价不可用。"),
            ret1=None,
            logret1=None,
            prior_sigma20=None,
            threshold_logret=None,
            official_sessions=sessions[-2:],
            missing_sessions=(target_session,),
        )
    ret1 = c_curr / c_prev - 1
    with localcontext() as ctx:
        ctx.prec = 34
        logret1 = (
            (Decimal(c_curr.numerator) / Decimal(c_curr.denominator))
            / (Decimal(c_prev.numerator) / Decimal(c_prev.denominator))
        ).ln()
    if ret1 <= Fraction(-2, 25):
        return D0SevereDropResult(
            state="TRUE",
            quality="OBSERVED",
            reason_code="SEVERE_DROP_RET1_TRUE",
            reason=_REASONS["SEVERE_DROP_RET1_TRUE"],
            ret1=ret1,
            logret1=logret1,
            prior_sigma20=None,
            threshold_logret=None,
            official_sessions=sessions[-2:],
            missing_sessions=(),
        )
    if ret1 > 0:
        return D0SevereDropResult(
            state="FALSE",
            quality="OBSERVED",
            reason_code="SEVERE_DROP_EXCLUDED_BY_POSITIVE_RET1",
            reason=_REASONS["SEVERE_DROP_EXCLUDED_BY_POSITIVE_RET1"],
            ret1=ret1,
            logret1=logret1,
            prior_sigma20=None,
            threshold_logret=None,
            official_sessions=sessions[-2:],
            missing_sessions=(),
        )
    if len(sessions) < 22:
        return D0SevereDropResult(
            state="UNKNOWN",
            quality="UNKNOWN",
            reason_code="OFFICIAL_WINDOW_LEFT_TRUNCATED",
            reason=_REASONS["OFFICIAL_WINDOW_LEFT_TRUNCATED"],
            ret1=ret1,
            logret1=logret1,
            prior_sigma20=None,
            threshold_logret=None,
            official_sessions=sessions,
            missing_sessions=(),
        )
    window_22 = sessions[-22:]
    prior_21 = window_22[:21]
    prior_closes: list[Fraction] = []
    missing: list[date] = []
    first_err: str | None = None
    for session in prior_21:
        val, err = _extract_strict_qfq_close(
            session=session,
            row=history_rows_by_session.get(session),
            source_symbol=source_symbol,
            target_qfq_capture_id=target_qfq_cap,
            target_row=target_row,
            rows_by_session=history_rows_by_session,
            official_sessions=window_22,
        )
        if err is not None or val is None:
            missing.append(session)
            if first_err is None:
                first_err = err or "OFFICIAL_SESSION_BAR_MISSING"
        else:
            prior_closes.append(val)
    if missing or len(prior_closes) != 21:
        code = first_err or "OFFICIAL_SESSION_BAR_MISSING"
        return D0SevereDropResult(
            state="UNKNOWN",
            quality="UNKNOWN",
            reason_code=code,
            reason=_REASONS.get(code, "计算prior_sigma20缺少连续官方会话收盘价。"),
            ret1=ret1,
            logret1=logret1,
            prior_sigma20=None,
            threshold_logret=None,
            official_sessions=window_22,
            missing_sessions=tuple(missing),
        )
    with localcontext() as ctx:
        ctx.prec = 34
        prior_logrets = [
            (
                (Decimal(curr.numerator) / Decimal(curr.denominator))
                / (Decimal(prev.numerator) / Decimal(prev.denominator))
            ).ln()
            for prev, curr in zip(prior_closes, prior_closes[1:])
        ]
        mean_lr = sum(prior_logrets, Decimal(0)) / Decimal(20)
        variance = sum(
            ((lr - mean_lr) ** 2 for lr in prior_logrets), Decimal(0)
        ) / Decimal(19)
        sigma20 = variance.sqrt()
        floor_bound = -Decimal("0.96").ln()
        threshold = -max(floor_bound, Decimal(2) * sigma20)
        triggered = logret1 <= threshold
    code = "SEVERE_DROP_LOGRET_SIGMA_TRUE" if triggered else "SEVERE_DROP_FALSE"
    return D0SevereDropResult(
        state="TRUE" if triggered else "FALSE",
        quality="OBSERVED",
        reason_code=code,
        reason=_REASONS[code],
        ret1=ret1,
        logret1=logret1,
        prior_sigma20=sigma20,
        threshold_logret=threshold,
        official_sessions=window_22,
        missing_sessions=(),
    )


__all__ = [
    "BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE",
    "BAOSTOCK_QFQ_ROUNDING_TOLERANCE",
    "D0FirstDayDamage",
    "D0Liq20Result",
    "D0Ols20Result",
    "D0Prior5BelowResult",
    "D0SevereDropResult",
    "calculate_d0_first_day_damage",
    "calculate_d0_liq20",
    "calculate_d0_ols20",
    "calculate_d0_prior5_below",
    "calculate_d0_severe_drop",
    "qfq_pair_economically_comparable",
    "qfq_series_comparable_without_rebase",
    "qfq_series_economically_comparable",
]
