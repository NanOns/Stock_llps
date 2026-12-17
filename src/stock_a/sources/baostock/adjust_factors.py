"""BaoStock 官方复权因子规范化校验与本地精确前复权（QFQ）纯计算模块（S06）。

职责边界：
- 仅执行纯数据校验与十进制精确数学计算，不执行任何网络或磁盘/PG I/O；
- 兼容 query_adjust_factor（adjustFactor）与 query_daily_adjust_factor（adjustFacto）协议差异；
- 严格区分 A 股股票与 ETF/基金等非股票代码，ETF 不判为解析失败也不混入股票因子；
- 统一采用 Decimal 精确乘法生成 QFQ OHLC 及 preclose，严禁 float、round(4) 或从旧 QFQ 递推；
- 严禁将空表、缺失锚点或未覆盖区间静默默认成 factor=1。
"""

from __future__ import annotations

from bisect import bisect_right
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from typing import Any

from stock_a.domain import FieldValue
from stock_a.sources.baostock.daily import BaoDailyObservation
from stock_a.sources.baostock.identity import (
    classify_baostock_board,
    normalize_baostock_symbol,
)

# BaoStock 官方 query_adjust_factor 支持的最早历史起点（API 下限，非业务交易日硬编码）
BAOSTOCK_ADJUST_FACTOR_MIN_START_DATE = date(1990, 12, 19)

# 本地 QFQ 正式来源模式标识（绝不伪称 query_history_k_data_plus(adjustflag=2) 网络回包）
LOCAL_QFQ_SOURCE_MODE = "LOCAL_COMPUTED_FROM_RAW3_AND_BAOSTOCK_FORE_ADJUST_FACTOR"

_STOCK_BOARDS = frozenset({"MAIN_BOARD", "GEM", "STAR_BOARD", "BEIJING_BOARD"})
_DAILY_REQUIRED_FIELDS = frozenset({"code", "dividOperateDate", "foreAdjustFactor"})
_SYMBOL_REQUIRED_FIELDS = frozenset({"code", "dividOperateDate", "foreAdjustFactor"})


class BaoAdjustFactorError(ValueError):
    """官方复权因子规范化、覆盖校验或本地精确前复权计算异常。"""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class BaoAdjustFactorRow:
    """规范化的单条 BaoStock 官方复权因子记录。"""

    source_symbol: str
    source_code: str
    divid_operate_date: date
    fore_adjust_factor: Decimal
    back_adjust_factor: Decimal | None = None
    adjust_factor: Decimal | None = None


@dataclass(frozen=True)
class BaoAdjustFactorSeries:
    """单只证券在明确观察基准与查询起点下的完整官方复权因子序列。"""

    source_symbol: str
    source_code: str
    query_start_date: date
    observed_through_session: date
    coverage_status: str  # "COMPLETE_EVENTS" | "COMPLETE_NO_EVENTS"
    rows: tuple[BaoAdjustFactorRow, ...]
    observed_started_at: datetime | None = None
    observed_completed_at: datetime | None = None
    query_end_date: date | None = None
    qfq_source_mode: str = LOCAL_QFQ_SOURCE_MODE
    _factor_dates: tuple[date, ...] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if self.coverage_status not in {"COMPLETE_EVENTS", "COMPLETE_NO_EVENTS"}:
            raise BaoAdjustFactorError(
                "FACTOR_COVERAGE_STATUS_INVALID",
                f"非法复权因子覆盖状态：{self.coverage_status}",
            )
        if self.query_start_date > self.observed_through_session:
            raise BaoAdjustFactorError(
                "FACTOR_COVERAGE_RANGE_INVALID",
                f"复权因子查询起点 {self.query_start_date} 晚于观察基准日 {self.observed_through_session}",
            )
        if (
            self.query_end_date is not None
            and self.query_end_date < self.observed_through_session
        ):
            raise BaoAdjustFactorError(
                "FACTOR_QUERY_END_BEFORE_OBSERVED",
                f"复权因子查询结束日 {self.query_end_date} 不得早于观察基准日 {self.observed_through_session}",
            )
        if self.qfq_source_mode != LOCAL_QFQ_SOURCE_MODE:
            raise BaoAdjustFactorError(
                "FACTOR_QFQ_SOURCE_MODE_INVALID",
                f"非法本地 QFQ 来源模式：{self.qfq_source_mode!r}",
            )
        if self.coverage_status == "COMPLETE_NO_EVENTS" and self.rows:
            raise BaoAdjustFactorError(
                "FACTOR_COVERAGE_ROWS_CONFLICT",
                "COMPLETE_NO_EVENTS 状态不得携带非空复权因子行",
            )
        if self.coverage_status == "COMPLETE_EVENTS" and not self.rows:
            raise BaoAdjustFactorError(
                "FACTOR_COVERAGE_ROWS_EMPTY",
                "COMPLETE_EVENTS 状态必须包含至少一条合法官方复权因子记录",
            )
        if self.rows:
            prev_op: date | None = None
            for row in self.rows:
                if row.divid_operate_date < self.query_start_date:
                    raise BaoAdjustFactorError(
                        "FACTOR_EVENT_BEFORE_QUERY_START",
                        f"{self.source_symbol} 存在早于查询起点 {self.query_start_date} 的因子事件 "
                        f"{row.divid_operate_date}",
                    )
                if prev_op is not None and row.divid_operate_date <= prev_op:
                    raise BaoAdjustFactorError(
                        "FACTOR_EVENTS_NOT_STRICTLY_SORTED",
                        f"{self.source_symbol} 因子事件日期未按严格递增排序：{prev_op} -> {row.divid_operate_date}",
                    )
                prev_op = row.divid_operate_date
            if self.rows[-1].divid_operate_date > self.observed_through_session:
                raise BaoAdjustFactorError(
                    "FACTOR_EVENT_AFTER_OBSERVED_SESSION",
                    f"{self.source_symbol} 存在晚于观察基准日 {self.observed_through_session} 的因子事件 "
                    f"{self.rows[-1].divid_operate_date}",
                )
        object.__setattr__(
            self,
            "_factor_dates",
            tuple(row.divid_operate_date for row in self.rows),
        )


def parse_positive_decimal(
    value: Any,
    *,
    field_name: str,
    allow_empty: bool = False,
) -> Decimal | None:
    """严格解析有限正 Decimal（拒绝 NaN / Inf / <= 0 / 科学计数法异常或非法字符串）。"""
    if value is None:
        if allow_empty:
            return None
        raise BaoAdjustFactorError(
            "FACTOR_VALUE_MISSING", f"复权因子字段 {field_name} 缺失"
        )
    if isinstance(value, bool):
        raise BaoAdjustFactorError(
            "FACTOR_VALUE_INVALID", f"复权因子字段 {field_name} 不得为布尔值"
        )
    text = str(value).strip()
    if not text:
        if allow_empty:
            return None
        raise BaoAdjustFactorError(
            "FACTOR_VALUE_EMPTY", f"复权因子字段 {field_name} 为空"
        )
    try:
        dec = Decimal(text)
    except InvalidOperation as exc:
        raise BaoAdjustFactorError(
            "FACTOR_VALUE_INVALID",
            f"复权因子字段 {field_name} 无法解析为 Decimal：{text!r}",
        ) from exc
    if not dec.is_finite() or dec <= Decimal("0"):
        raise BaoAdjustFactorError(
            "FACTOR_VALUE_NON_POSITIVE",
            f"复权因子字段 {field_name} 必须为有限正数，实际为：{text!r}",
        )
    return dec


def _parse_iso_date_strict(text: str, *, field_name: str) -> date:
    cleaned = str(text or "").strip()
    if len(cleaned) != 10:
        raise BaoAdjustFactorError(
            "FACTOR_DATE_INVALID",
            f"复权因子日期字段 {field_name} 不是规范 YYYY-MM-DD：{cleaned!r}",
        )
    try:
        parsed = date.fromisoformat(cleaned)
    except ValueError as exc:
        raise BaoAdjustFactorError(
            "FACTOR_DATE_INVALID",
            f"复权因子日期字段 {field_name} 非法：{cleaned!r}",
        ) from exc
    if parsed.isoformat() != cleaned:
        raise BaoAdjustFactorError(
            "FACTOR_DATE_INVALID",
            f"复权因子日期字段 {field_name} 格式不规范：{cleaned!r}",
        )
    return parsed


def _is_stock_symbol(norm_symbol: str) -> bool:
    classification = classify_baostock_board(norm_symbol)
    return classification is not None and classification[1] in _STOCK_BOARDS


def _resolve_adjust_factor_col_index(fields: tuple[str, ...]) -> int | None:
    """兼容 BaoStock 协议差异：单股接口为 adjustFactor，按日接口为 adjustFacto。"""
    if "adjustFactor" in fields:
        return fields.index("adjustFactor")
    if "adjustFacto" in fields:
        return fields.index("adjustFacto")
    return None


def normalize_daily_adjust_factor_rows(
    fields: Sequence[str],
    raw_row_values: Sequence[Sequence[Any]],
    *,
    session_date: date,
    allowed_symbols: frozenset[str] | set[str] | None = None,
) -> dict[str, Any]:
    """规范化校验 query_daily_adjust_factor(date=session_date) 的原始返回行。

    - 严格校验表头、行长、日期 == session_date、foreAdjustFactor 有限正 Decimal、重复冲突；
    - 合法跳过 ETF/基金等非股票代码（不视为解析失败，也不混入 A 股因子）；
    - 返回 A 股规范行字典、A 股符号集合与统计计数。
    """
    field_tuple = tuple(str(f) for f in fields)
    if (
        not field_tuple
        or any(not f for f in field_tuple)
        or len(field_tuple) != len(set(field_tuple))
        or not _DAILY_REQUIRED_FIELDS.issubset(field_tuple)
    ):
        raise BaoAdjustFactorError(
            "DAILY_FACTOR_FIELDS_INVALID",
            f"按日复权因子响应表头缺必需字段或存在重复列：{field_tuple}",
        )

    field_count = len(field_tuple)
    code_idx = field_tuple.index("code")
    date_idx = field_tuple.index("dividOperateDate")
    fore_idx = field_tuple.index("foreAdjustFactor")
    back_idx = (
        field_tuple.index("backAdjustFactor")
        if "backAdjustFactor" in field_tuple
        else None
    )
    adj_idx = _resolve_adjust_factor_col_index(field_tuple)

    allowed_upper = (
        frozenset(str(s).strip().upper() for s in allowed_symbols)
        if allowed_symbols is not None
        else None
    )
    seen_all: dict[
        tuple[str, date], tuple[Decimal, Decimal | None, Decimal | None]
    ] = {}
    stock_rows_by_symbol: dict[str, BaoAdjustFactorRow] = {}
    non_stock_row_count = 0
    filtered_out_stock_count = 0
    total_row_count = 0

    for raw_vals in raw_row_values:
        if not isinstance(raw_vals, (list, tuple)) or len(raw_vals) != field_count:
            raise BaoAdjustFactorError(
                "DAILY_FACTOR_ROW_LENGTH_MISMATCH",
                "按日复权因子响应行长度与表头字段数不一致",
            )
        total_row_count += 1
        code_raw = str(raw_vals[code_idx]).strip()
        norm_sym = normalize_baostock_symbol(code_raw)
        if not code_raw or norm_sym is None:
            raise BaoAdjustFactorError(
                "DAILY_FACTOR_CODE_INVALID",
                f"按日复权因子响应包含非法证券代码：{code_raw!r}",
            )
        op_date = _parse_iso_date_strict(
            str(raw_vals[date_idx]), field_name="dividOperateDate"
        )
        if op_date != session_date:
            raise BaoAdjustFactorError(
                "DAILY_FACTOR_DATE_MISMATCH",
                f"按日复权因子生效日 {op_date.isoformat()} 与查询日 {session_date.isoformat()} 不一致",
            )
        fore_dec = parse_positive_decimal(
            raw_vals[fore_idx], field_name="foreAdjustFactor", allow_empty=False
        )
        assert fore_dec is not None
        back_dec = (
            parse_positive_decimal(
                raw_vals[back_idx], field_name="backAdjustFactor", allow_empty=True
            )
            if back_idx is not None
            else None
        )
        adj_dec = (
            parse_positive_decimal(
                raw_vals[adj_idx], field_name="adjustFactor", allow_empty=True
            )
            if adj_idx is not None
            else None
        )

        sig = (fore_dec, back_dec, adj_dec)
        dedup_key = (norm_sym, op_date)
        prev_sig = seen_all.get(dedup_key)
        if prev_sig is not None:
            if prev_sig != sig:
                raise BaoAdjustFactorError(
                    "DAILY_FACTOR_DUPLICATE_CONFLICT",
                    f"按日复权因子中 {norm_sym}@{op_date.isoformat()} 存在数值冲突重复行",
                )
            continue
        seen_all[dedup_key] = sig

        if not _is_stock_symbol(norm_sym):
            non_stock_row_count += 1
            continue
        if allowed_upper is not None and norm_sym not in allowed_upper:
            filtered_out_stock_count += 1
            continue
        stock_rows_by_symbol[norm_sym] = BaoAdjustFactorRow(
            source_symbol=norm_sym,
            source_code=norm_sym.lower(),
            divid_operate_date=op_date,
            fore_adjust_factor=fore_dec,
            back_adjust_factor=back_dec,
            adjust_factor=adj_dec,
        )

    return {
        "session_date": session_date,
        "stock_rows_by_symbol": stock_rows_by_symbol,
        "stock_symbols": tuple(sorted(stock_rows_by_symbol)),
        "total_row_count": total_row_count,
        "a_share_event_count": len(stock_rows_by_symbol),
        "non_stock_row_count": non_stock_row_count,
        "filtered_out_stock_count": filtered_out_stock_count,
    }


def normalize_symbol_adjust_factor_rows(
    source_symbol: str,
    fields: Sequence[str],
    raw_row_values: Sequence[Sequence[Any]],
    *,
    start_date: date,
    end_date: date,
) -> tuple[BaoAdjustFactorRow, ...]:
    """规范化校验单股 query_adjust_factor(code, start_date, end_date) 返回的完整历史因子序列。"""
    norm_target = normalize_baostock_symbol(source_symbol)
    if norm_target is None:
        raise BaoAdjustFactorError(
            "SYMBOL_FACTOR_TARGET_INVALID", f"非法目标证券代码：{source_symbol!r}"
        )
    if start_date > end_date:
        raise BaoAdjustFactorError(
            "SYMBOL_FACTOR_RANGE_INVALID",
            f"查询区间非法：{start_date.isoformat()} > {end_date.isoformat()}",
        )

    field_tuple = tuple(str(f) for f in fields)
    if (
        not field_tuple
        or any(not f for f in field_tuple)
        or len(field_tuple) != len(set(field_tuple))
        or not _SYMBOL_REQUIRED_FIELDS.issubset(field_tuple)
    ):
        raise BaoAdjustFactorError(
            "SYMBOL_FACTOR_FIELDS_INVALID",
            f"单股复权因子响应表头缺必需字段或存在重复列：{field_tuple}",
        )

    field_count = len(field_tuple)
    code_idx = field_tuple.index("code")
    date_idx = field_tuple.index("dividOperateDate")
    fore_idx = field_tuple.index("foreAdjustFactor")
    back_idx = (
        field_tuple.index("backAdjustFactor")
        if "backAdjustFactor" in field_tuple
        else None
    )
    adj_idx = _resolve_adjust_factor_col_index(field_tuple)

    rows_by_date: dict[date, BaoAdjustFactorRow] = {}
    for raw_vals in raw_row_values:
        if not isinstance(raw_vals, (list, tuple)) or len(raw_vals) != field_count:
            raise BaoAdjustFactorError(
                "SYMBOL_FACTOR_ROW_LENGTH_MISMATCH",
                f"单股 {norm_target} 复权因子响应行长度与表头不一致",
            )
        code_raw = str(raw_vals[code_idx]).strip()
        norm_row_sym = normalize_baostock_symbol(code_raw)
        if norm_row_sym != norm_target:
            raise BaoAdjustFactorError(
                "SYMBOL_FACTOR_CODE_MISMATCH",
                f"单股复权因子响应代码 {code_raw!r} 与目标证券 {norm_target} 不一致",
            )
        op_date = _parse_iso_date_strict(
            str(raw_vals[date_idx]), field_name="dividOperateDate"
        )
        if op_date < start_date or op_date > end_date:
            raise BaoAdjustFactorError(
                "SYMBOL_FACTOR_DATE_OUT_OF_RANGE",
                f"单股 {norm_target} 复权因子生效日 {op_date.isoformat()} 超出请求区间 "
                f"[{start_date.isoformat()}, {end_date.isoformat()}]",
            )
        fore_dec = parse_positive_decimal(
            raw_vals[fore_idx], field_name="foreAdjustFactor", allow_empty=False
        )
        assert fore_dec is not None
        back_dec = (
            parse_positive_decimal(
                raw_vals[back_idx], field_name="backAdjustFactor", allow_empty=True
            )
            if back_idx is not None
            else None
        )
        adj_dec = (
            parse_positive_decimal(
                raw_vals[adj_idx], field_name="adjustFactor", allow_empty=True
            )
            if adj_idx is not None
            else None
        )
        row_obj = BaoAdjustFactorRow(
            source_symbol=norm_target,
            source_code=norm_target.lower(),
            divid_operate_date=op_date,
            fore_adjust_factor=fore_dec,
            back_adjust_factor=back_dec,
            adjust_factor=adj_dec,
        )
        prev = rows_by_date.get(op_date)
        if prev is not None:
            if prev != row_obj:
                raise BaoAdjustFactorError(
                    "SYMBOL_FACTOR_DUPLICATE_CONFLICT",
                    f"单股 {norm_target}@{op_date.isoformat()} 存在数值冲突重复因子行",
                )
            continue
        rows_by_date[op_date] = row_obj

    return tuple(rows_by_date[d] for d in sorted(rows_by_date))


def resolve_applicable_fore_adjust_factor(
    series: BaoAdjustFactorSeries,
    session_date: date,
) -> Decimal:
    """按 BaoStock 官方阶梯规则（dividOperateDate <= session_date 最近一条）解析适用前复权因子。

    - 严禁将空表、未覆盖区间或早于首个因子锚点的交易日静默默认成 1；
    - 仅当 coverage_status == 'COMPLETE_NO_EVENTS' 且交易日在覆盖区间内，确认因子严格等价 Decimal('1')。
    """
    if (
        session_date < series.query_start_date
        or session_date > series.observed_through_session
    ):
        raise BaoAdjustFactorError(
            "FACTOR_COVERAGE_OUT_OF_RANGE",
            f"{series.source_symbol}@{session_date.isoformat()} 超出官方因子已核覆盖范围 "
            f"[{series.query_start_date.isoformat()}, {series.observed_through_session.isoformat()}]",
        )
    if series.coverage_status == "COMPLETE_NO_EVENTS":
        return Decimal("1")

    factor_dates = series._factor_dates
    idx = bisect_right(factor_dates, session_date) - 1
    if idx < 0:
        raise BaoAdjustFactorError(
            "FACTOR_ANCHOR_MISSING_BEFORE_FIRST_EVENT",
            f"{series.source_symbol}@{session_date.isoformat()} 早于首个官方因子锚点 "
            f"{factor_dates[0].isoformat()}，禁止默认因子为 1",
        )
    return series.rows[idx].fore_adjust_factor


def _fraction_to_exact_decimal(value: Fraction | Decimal | int | str) -> Decimal:
    """将现役 Fraction/Decimal 价格精确转换为十进制 Decimal，杜绝二进制浮点误差。"""
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise BaoAdjustFactorError("RAW_PRICE_NON_FINITE", "未复权价格非有限数")
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        return Decimal(value)
    if isinstance(value, str):
        dec = Decimal(value.strip())
        if not dec.is_finite():
            raise BaoAdjustFactorError("RAW_PRICE_NON_FINITE", "未复权价格非有限数")
        return dec
    if isinstance(value, Fraction):
        # 检验分母是否可精确表示为有限十进制小数（2^a * 5^b）
        denom = value.denominator
        twos = 0
        while denom % 2 == 0:
            denom //= 2
            twos += 1
        fives = 0
        while denom % 5 == 0:
            denom //= 5
            fives += 1
        if denom == 1:
            scale = max(twos, fives)
            scaled_num = (
                value.numerator * (5 ** (scale - fives)) * (2 ** (scale - twos))
            )
            return Decimal(scaled_num).scaleb(-scale)
        # 非有限十进制分母仍用高精度 Decimal 除法兜底（BaoStock RAW 价格均为有限十进制）
        return Decimal(value.numerator) / Decimal(value.denominator)
    raise BaoAdjustFactorError(
        "RAW_PRICE_TYPE_INVALID", f"不支持的价格类型：{type(value).__name__}"
    )


def _scale_price_field(
    field: FieldValue,
    factor: Decimal,
) -> FieldValue:
    """对单个价格 FieldValue 按官方 foreAdjustFactor 执行 Decimal 精确乘法并无损转回 Fraction。"""
    if field.quality != "OBSERVED" or field.value is None:
        return field
    raw_dec = _fraction_to_exact_decimal(field.value)
    if raw_dec <= Decimal("0"):
        raise BaoAdjustFactorError(
            "RAW_PRICE_NON_POSITIVE",
            f"合法未复权价格必须为正数，实际为：{raw_dec}",
        )
    scaled_dec = raw_dec * factor
    return FieldValue(
        value=Fraction(scaled_dec),
        quality="OBSERVED",
        reason=field.reason,
    )


def compute_local_qfq_observation_from_raw(
    raw_obs: BaoDailyObservation,
    factor_series: BaoAdjustFactorSeries,
) -> tuple[BaoDailyObservation, Decimal]:
    """基于合法 RAW3 BaoDailyObservation 与官方前复权因子序列精确生成 QFQ2 BaoDailyObservation。

    - 价格字段（open/high/low/close/preclose）用 Decimal 精确乘法计算，零 float / 零 round(4)；
    - 非价格字段（amount/volume/turn/tradestatus/is_st）保持 RAW 原值与 UNKNOWN 语义，不缩放；
    - 停牌或 RAW 缺价保持原有 UNKNOWN 语义，绝不填 0 或补价。
    """
    if raw_obs.adjustment_flag != "3" or raw_obs.price_coordinate != "RAW_UNADJUSTED":
        raise BaoAdjustFactorError(
            "RAW_COORDINATE_REQUIRED",
            "本地前复权计算输入必须为 RAW_UNADJUSTED (adjustflag=3) 合法观察值",
        )
    norm_obs_sym = normalize_baostock_symbol(raw_obs.source_code)
    if norm_obs_sym != factor_series.source_symbol:
        raise BaoAdjustFactorError(
            "FACTOR_SYMBOL_MISMATCH",
            f"RAW 证券 {raw_obs.source_code} 与复权因子证券 {factor_series.source_symbol} 不匹配",
        )
    factor = resolve_applicable_fore_adjust_factor(factor_series, raw_obs.session_date)
    qfq_obs = replace(
        raw_obs,
        adjustment_flag="2",
        price_coordinate="FORWARD_ADJUSTED",
        open=_scale_price_field(raw_obs.open, factor),
        high=_scale_price_field(raw_obs.high, factor),
        low=_scale_price_field(raw_obs.low, factor),
        close=_scale_price_field(raw_obs.close, factor),
        preclose=_scale_price_field(raw_obs.preclose, factor),
    )
    return qfq_obs, factor


def compute_local_qfq_payload_from_stored_raw_row(
    stored_row: Mapping[str, Any],
    factor_series: BaoAdjustFactorSeries,
) -> tuple[dict[str, Any], Decimal]:
    """基于 PG `stock.source_raw_daily` 已存合法 RAW3 行与官方因子生成规范 QFQ 更新载荷。

    供除权换基（baostock_exdiv_rebase.py）复用，绝不伪造缺 RAW 日期，不改动任何 RAW 列。
    """
    sym = normalize_baostock_symbol(stored_row.get("source_symbol"))
    sdate = stored_row.get("session_date")
    if sym != factor_series.source_symbol or type(sdate) is not date:
        raise BaoAdjustFactorError(
            "STORED_RAW_ROW_IDENTITY_MISMATCH",
            f"已存 RAW 行身份与因子序列 {factor_series.source_symbol} 不一致",
        )
    if stored_row.get("bar_status") != "TARGET_PRESENT":
        raise BaoAdjustFactorError(
            "STORED_RAW_BAR_MISSING",
            f"{sym}@{sdate.isoformat()} 缺少合法 RAW3 Bar（bar_status={stored_row.get('bar_status')}），不得伪造 QFQ",
        )
    factor = resolve_applicable_fore_adjust_factor(factor_series, sdate)

    def _scale_col(col_val: Any, quality: Any) -> Decimal | None:
        if quality != "OBSERVED" or col_val is None:
            return None
        raw_dec = _fraction_to_exact_decimal(col_val)
        if raw_dec <= Decimal("0"):
            raise BaoAdjustFactorError(
                "RAW_PRICE_NON_POSITIVE",
                f"{sym}@{sdate.isoformat()} 已存 RAW 价格非正：{raw_dec}",
            )
        return raw_dec * factor

    q_open = _scale_col(stored_row.get("raw_open"), stored_row.get("raw_open_quality"))
    q_high = _scale_col(stored_row.get("raw_high"), stored_row.get("raw_high_quality"))
    q_low = _scale_col(stored_row.get("raw_low"), stored_row.get("raw_low_quality"))
    q_close = _scale_col(
        stored_row.get("raw_close"), stored_row.get("raw_close_quality")
    )
    q_preclose = _scale_col(
        stored_row.get("raw_preclose"), stored_row.get("raw_preclose_quality")
    )

    payload = {
        "session_date": sdate,
        "qfq_open": q_open,
        "qfq_open_quality": stored_row.get("raw_open_quality") or "UNKNOWN",
        "qfq_open_reason": stored_row.get("raw_open_reason"),
        "qfq_high": q_high,
        "qfq_high_quality": stored_row.get("raw_high_quality") or "UNKNOWN",
        "qfq_high_reason": stored_row.get("raw_high_reason"),
        "qfq_low": q_low,
        "qfq_low_quality": stored_row.get("raw_low_quality") or "UNKNOWN",
        "qfq_low_reason": stored_row.get("raw_low_reason"),
        "qfq_close": q_close,
        "qfq_close_quality": stored_row.get("raw_close_quality") or "UNKNOWN",
        "qfq_close_reason": stored_row.get("raw_close_reason"),
        "qfq_preclose": q_preclose,
        "qfq_preclose_quality": stored_row.get("raw_preclose_quality") or "UNKNOWN",
        "qfq_preclose_reason": stored_row.get("raw_preclose_reason"),
        "qfq_price_quality": stored_row.get("price_quality") or "UNKNOWN",
        "qfq_price_reason": stored_row.get("price_reason"),
        "qfq_volume": stored_row.get("raw_volume"),
        "qfq_volume_quality": stored_row.get("volume_quality") or "UNKNOWN",
        "qfq_volume_reason": stored_row.get("volume_reason"),
        "qfq_volume_unit_status": stored_row.get("volume_unit_status"),
        "qfq_amount": stored_row.get("raw_amount"),
        "qfq_amount_quality": stored_row.get("amount_quality") or "UNKNOWN",
        "qfq_amount_reason": stored_row.get("amount_reason"),
        "qfq_amount_unit_status": stored_row.get("amount_unit_status"),
        "qfq_turn_value": stored_row.get("raw_turn_value"),
        "qfq_turn_quality": stored_row.get("raw_turn_quality") or "UNKNOWN",
        "qfq_turn_reason": stored_row.get("raw_turn_reason"),
        "qfq_tradestatus_value": stored_row.get("raw_tradestatus_value"),
        "qfq_tradestatus_quality": stored_row.get("raw_tradestatus_quality")
        or "UNKNOWN",
        "qfq_tradestatus_reason": stored_row.get("raw_tradestatus_reason"),
        "qfq_is_st_value": stored_row.get("raw_is_st_value"),
        "qfq_is_st_quality": stored_row.get("raw_is_st_quality") or "UNKNOWN",
        "qfq_is_st_reason": stored_row.get("raw_is_st_reason"),
        "qfq_bar_status": "TARGET_PRESENT",
        "qfq_bar_reason": None,
        "qfq_response_session_date": sdate,
        "qfq_response_source_code": sym.lower(),
        "qfq_adjustflag": 2,
        "qfq_source_mode": LOCAL_QFQ_SOURCE_MODE,
    }
    return payload, factor


_NON_PRICE_PRICE_FIELDS: tuple[tuple[str, str, str, str, str], ...] = (
    ("OPEN", "raw_open", "raw_open_quality", "qfq_open", "qfq_open_quality"),
    ("HIGH", "raw_high", "raw_high_quality", "qfq_high", "qfq_high_quality"),
    ("LOW", "raw_low", "raw_low_quality", "qfq_low", "qfq_low_quality"),
    ("CLOSE", "raw_close", "raw_close_quality", "qfq_close", "qfq_close_quality"),
    (
        "PRECLOSE",
        "raw_preclose",
        "raw_preclose_quality",
        "qfq_preclose",
        "qfq_preclose_quality",
    ),
)
_NON_PRICE_NUMERIC_SPECS: tuple[
    tuple[str, str, str, str | None, str, str, str | None], ...
] = (
    (
        "VOLUME",
        "raw_volume",
        "volume_quality",
        "volume_unit_status",
        "qfq_volume",
        "qfq_volume_quality",
        "qfq_volume_unit_status",
    ),
    (
        "AMOUNT",
        "raw_amount",
        "amount_quality",
        "amount_unit_status",
        "qfq_amount",
        "qfq_amount_quality",
        "qfq_amount_unit_status",
    ),
    (
        "TURN",
        "raw_turn_value",
        "raw_turn_quality",
        None,
        "qfq_turn_value",
        "qfq_turn_quality",
        None,
    ),
)
_NON_PRICE_TEXT_SPECS: tuple[tuple[str, str, str, str, str], ...] = (
    (
        "TRADESTATUS",
        "raw_tradestatus_value",
        "raw_tradestatus_quality",
        "qfq_tradestatus_value",
        "qfq_tradestatus_quality",
    ),
    (
        "IS_ST",
        "raw_is_st_value",
        "raw_is_st_quality",
        "qfq_is_st_value",
        "qfq_is_st_quality",
    ),
)


def _quality_equal(rq: Any, qq: Any) -> bool:
    if rq is None or qq is None:
        return False
    return str(rq) == str(qq)


def _decimal_equal(qv: Any, rv: Any) -> bool:
    if isinstance(qv, Decimal) and isinstance(rv, Decimal):
        return qv == rv
    return Decimal(str(qv)) == Decimal(str(rv))


def compare_stored_raw_qfq_non_price_and_quality(
    row: Mapping[str, Any],
) -> tuple[bool, tuple[str, ...]]:
    """S14-2：与 compute_local_qfq_payload_from_stored_raw_row 同源的单一精确比较原语。

    核对 PG `stock.source_raw_daily` 单行（bar_status='TARGET_PRESENT' 且 qfq_bar_status='TARGET_PRESENT'）中
    五价质量、聚合价格质量、量/额/换手（值、质量、单位）与停复牌/ST（值、质量）是否与现役 RAW 实质一致。
    - 严禁因质量一侧 NULL、RAW 变 UNKNOWN/停牌而旧 QFQ 残留旧值或单位不一致漏检；
    - 不机械比对 reason 文本（历史官方 QFQ 与本地生成 QFQ 的 reason 字符串允许合法不同）。
    返回 (is_consistent, mismatch_reasons)。
    """
    mismatches: list[str] = []

    # 1. 聚合价格质量
    if not _quality_equal(row.get("price_quality"), row.get("qfq_price_quality")):
        mismatches.append("PRICE_QUALITY_MISMATCH")

    # 2. 五价字段质量及非 OBSERVED 时的 QFQ 空值约束
    for label, rv_col, rq_col, qv_col, qq_col in _NON_PRICE_PRICE_FIELDS:
        rq = row.get(rq_col)
        qq = row.get(qq_col)
        rv = row.get(rv_col)
        qv = row.get(qv_col)
        if not _quality_equal(rq, qq):
            mismatches.append(f"QFQ_{label}_QUALITY_MISMATCH")
            continue
        if str(rq) == "OBSERVED" and rv is not None:
            if qv is None:
                mismatches.append(f"QFQ_{label}_MISSING")
        elif qv is not None:
            mismatches.append(f"QFQ_{label}_STALE_VALUE")

    # 3. 数值活动字段（量、额、换手）：质量 + 单位状态 + 精确数值
    for label, r_col, rq_col, ru_col, q_col, qq_col, qu_col in _NON_PRICE_NUMERIC_SPECS:
        rq = row.get(rq_col)
        qq = row.get(qq_col)
        rv = row.get(r_col)
        qv = row.get(q_col)
        if not _quality_equal(rq, qq):
            mismatches.append(f"QFQ_{label}_QUALITY_MISMATCH")
        elif str(rq) == "OBSERVED" and rv is not None:
            if qv is None or not _decimal_equal(qv, rv):
                mismatches.append(f"QFQ_{label}_VALUE_MISMATCH")
        elif qv is not None:
            mismatches.append(f"QFQ_{label}_STALE_VALUE")
        if ru_col is not None and qu_col is not None:
            ru = row.get(ru_col)
            qu = row.get(qu_col)
            if (ru is not None or qu is not None) and str(ru or "") != str(qu or ""):
                mismatches.append(f"QFQ_{label}_UNIT_MISMATCH")

    # 4. 文本制度字段（停复牌、ST）：质量 + 值
    for label, r_col, rq_col, q_col, qq_col in _NON_PRICE_TEXT_SPECS:
        rq = row.get(rq_col)
        qq = row.get(qq_col)
        rv = row.get(r_col)
        qv = row.get(q_col)
        if not _quality_equal(rq, qq):
            mismatches.append(f"QFQ_{label}_QUALITY_MISMATCH")
        elif str(rq) == "OBSERVED" and rv is not None:
            if qv is None or str(qv) != str(rv):
                mismatches.append(f"QFQ_{label}_VALUE_MISMATCH")
        elif qv is not None:
            mismatches.append(f"QFQ_{label}_STALE_VALUE")

    return (not mismatches), tuple(mismatches)
