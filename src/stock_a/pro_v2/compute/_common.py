"""Pro V2 计算引擎共享纯函数、申万 PIT 左闭右开规范映射与内化金融核（零导入期磁盘 I/O）。

本模块彻底消除 pro_v2 对老包（stock_a.research.fundamental / stock_a.domain.market_presentation）的跨包静态导入：
1. SW_FINANCIAL_L1_CODES 与安全数值转换工具；
2. 全链唯一规范申万 PIT 行业映射 resolve_sw_pit_membership（左闭右开 in_date <= T < out_date + 冲突精确隔离）；
3. 内化 compare_reports / ReportChange / PROFIT_TRANSITIONS（供财报变化发现与财务 Tab 复用）；
4. 内化市场宽度/成交参与/四轴环境与 2 日滞后显示序列纯数学核（供 thermometer_engine 复用）。
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from fractions import Fraction
from itertools import product
from typing import Any

import numpy as np
import polars as pl

from stock_a.pro_v2.compute.thresholds import (
    THERMOMETER_BREADTH_STRONG,
    THERMOMETER_BREADTH_WEAK,
    THERMOMETER_PARTICIPATION_EXPANDING,
    THERMOMETER_PARTICIPATION_THIN,
)

try:
    from numba import njit, prange
except ImportError:  # pragma: no cover

    def njit(*args, **kwargs):  # type: ignore[misc]
        def _decorator(fn):
            return fn

        return _decorator

    prange = range  # type: ignore[assignment]

# 申万 2021 一级行业金融类代码（银行、非银金融）
SW_FINANCIAL_L1_CODES: frozenset[str] = frozenset({"801780.SI", "801790.SI"})

# 正式研究 A 股代码正则（沪深主板/创业板含302xxx等30[0-9]/科创板 + 5/6 位退市整理码 T\d{5,6}，
# 按后缀隔离物理排除北交所 .BJ、B 股 200xxx/900xxx、指数与基金）
A_SHARE_CODE_REGEX: str = (
    r"^((600|601|603|605|688|689)\d{3}\.SH|"
    r"(000|001|002|003|30[0-9])\d{3}\.SZ|"
    r"T\d{5,6}\.(SH|SZ))$"
)

# 申万 PIT 开放结束日默认哨兵（等价于 9999-12-31 的序数，避免导入期读盘）
_DEFAULT_OPEN_END_ORD: int = date(9999, 12, 31).toordinal()


def sector_member_universe_polars_expr(
    *,
    has_is_bj: bool = True,
    has_is_delisting_period: bool = True,
    has_bar_state: bool = True,
) -> pl.Expr:
    """冻结行业成员应有分母边界（P0-03 单一真相，严禁与个股评分资格 is_research_universe 混同）。

    明确口径：
    - 仅纳入在市沪深 A 股（匹配 A_SHARE_CODE_REGEX，物理排除北交所 .BJ 与 B 股 200/900）；
    - 排除 PRE_LISTING / POST_DELISTING；
    - 排除已证退市整理期（is_delisting_period == True）；
    - 显式保留退市整理状态未知（is_delisting_period IS NULL）的在市 A 股进入行业成员应有分母，
      同时个股排名/风控评分资格（is_research_universe）仍严格 fail-closed 排除 NULL。
    """
    ts_s = pl.col("ts_code").cast(pl.String).str.strip_chars()
    expr = ts_s.str.contains(A_SHARE_CODE_REGEX) & ~ts_s.str.ends_with(".BJ")
    if has_is_bj:
        expr = expr & (pl.col("is_bj").fill_null(False) == False)  # noqa: E712
    if has_bar_state:
        expr = expr & ~pl.col("bar_state").cast(pl.String).is_in(
            ["PRE_LISTING", "POST_DELISTING"]
        )
    if has_is_delisting_period:
        expr = expr & (
            pl.col("is_delisting_period").fill_null(False) == False  # noqa: E712
        )
    return expr


def sector_member_universe_duckdb_sql(
    *,
    ts_code_col: str = "ts_code",
    bar_state_col: str | None = "bar_state",
    is_bj_col: str | None = "is_bj",
    is_delisting_col: str | None = "is_delisting_period",
) -> str:
    """与 sector_member_universe_polars_expr 100% 同构的 DuckDB SQL 行业成员边界谓词（P0-03）。"""
    parts: list[str] = [
        f"regexp_matches(TRIM(CAST({ts_code_col} AS VARCHAR)), '{A_SHARE_CODE_REGEX}')",
        f"TRIM(CAST({ts_code_col} AS VARCHAR)) NOT LIKE '%.BJ'",
    ]
    if is_bj_col is not None:
        parts.append(f"COALESCE({is_bj_col}, FALSE) = FALSE")
    if bar_state_col is not None:
        parts.append(
            f"CAST({bar_state_col} AS VARCHAR) NOT IN ('PRE_LISTING', 'POST_DELISTING')"
        )
    if is_delisting_col is not None:
        parts.append(f"COALESCE({is_delisting_col}, FALSE) = FALSE")
    return "(" + " AND ".join(parts) + ")"


def safe_float(val: Any) -> float | None:
    """安全转为有限 float；None / NaN / Inf / 非法值返回 None。"""
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    if math.isnan(f) or math.isinf(f):
        return None
    return f


def safe_int(val: Any) -> int | None:
    """安全转为 int（经有限浮点四舍五入）。"""
    f = safe_float(val)
    if f is None:
        return None
    return int(round(f))


def to_decimal(val: float | None) -> Decimal | None:
    """将有限 float 转为精确 Decimal。"""
    if val is None:
        return None
    return Decimal(str(val))


# =============================================================================
# 1. 全链唯一规范申万 PIT 左闭右开成员映射（in_date <= T < out_date，冲突精确隔离）
# =============================================================================


@njit(parallel=True, cache=True)
def _resolve_sw_pit_nb(
    pair_sym_starts: np.ndarray,
    pair_sym_ends: np.ndarray,
    pair_sym_ids: np.ndarray,
    pair_date_ords: np.ndarray,
    mem_sym_starts: np.ndarray,
    mem_sym_ends: np.ndarray,
    mem_in_ords: np.ndarray,
    mem_out_ords: np.ndarray,
    mem_l1_ids: np.ndarray,
    mem_l2_ids: np.ndarray,
    mem_l3_ids: np.ndarray,
) -> tuple[
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
]:
    """20 核并行左闭右开申万 PIT 映射：每层级独立检测不同 sector_code 冲突。

    返回值：
    - out_l1, out_l2, out_l3: 唯一归属代码 ID（无归属或发生冲突均为 -1）
    - conf_l1, conf_l2, conf_l3: bool 标记该 (trade_date, ts_code) 在对应层级是否发生多行业冲突
    """
    n_pairs = pair_date_ords.shape[0]
    out_l1 = np.full(n_pairs, -1, dtype=np.int32)
    out_l2 = np.full(n_pairs, -1, dtype=np.int32)
    out_l3 = np.full(n_pairs, -1, dtype=np.int32)
    conf_l1 = np.zeros(n_pairs, dtype=np.bool_)
    conf_l2 = np.zeros(n_pairs, dtype=np.bool_)
    conf_l3 = np.zeros(n_pairs, dtype=np.bool_)

    n_groups = pair_sym_starts.shape[0]
    n_mem_syms = mem_sym_starts.shape[0]

    for g in prange(n_groups):
        ps = pair_sym_starts[g]
        pe = pair_sym_ends[g]
        sym_id = pair_sym_ids[g]
        if sym_id < 0 or sym_id >= n_mem_syms:
            continue
        ms = mem_sym_starts[sym_id]
        me = mem_sym_ends[sym_id]
        if ms >= me:
            continue

        for p_idx in range(ps, pe):
            d_ord = pair_date_ords[p_idx]
            l1_val = -1
            l1_conf = False
            l2_val = -1
            l2_conf = False
            l3_val = -1
            l3_conf = False

            for m_idx in range(ms, me):
                in_o = mem_in_ords[m_idx]
                out_o = mem_out_ords[m_idx]
                # 严格左闭右开：in_date <= T < out_date
                if in_o <= d_ord < out_o:
                    c1 = mem_l1_ids[m_idx]
                    if c1 >= 0:
                        if l1_val == -1:
                            l1_val = c1
                        elif l1_val != c1:
                            l1_conf = True
                    c2 = mem_l2_ids[m_idx]
                    if c2 >= 0:
                        if l2_val == -1:
                            l2_val = c2
                        elif l2_val != c2:
                            l2_conf = True
                    c3 = mem_l3_ids[m_idx]
                    if c3 >= 0:
                        if l3_val == -1:
                            l3_val = c3
                        elif l3_val != c3:
                            l3_conf = True

            if l1_conf:
                out_l1[p_idx] = -1
                conf_l1[p_idx] = True
            else:
                out_l1[p_idx] = l1_val

            if l2_conf:
                out_l2[p_idx] = -1
                conf_l2[p_idx] = True
            else:
                out_l2[p_idx] = l2_val

            if l3_conf:
                out_l3[p_idx] = -1
                conf_l3[p_idx] = True
            else:
                out_l3[p_idx] = l3_val

    return out_l1, out_l2, out_l3, conf_l1, conf_l2, conf_l3


@dataclass(frozen=True)
class SwPitMembershipResult:
    """规范申万 PIT 成员解析结果（全链唯一真相）。"""

    # 与输入 pairs_df 一一对应，列：trade_date, ts_code, sw_l1_code, sw_l2_code, sw_l3_code,
    # sw_l1_conflict, sw_l2_conflict, sw_l3_conflict（发生冲突层级的 sw_l*_code 强制为 NULL）
    resolved_df: pl.DataFrame
    # 冲突涉事行业明细，列：trade_date, ts_code, sector_level, sector_code
    # （每个涉事冲突行业均保留 1 行，确保 conflict_count 与 member_count 精确守恒）
    conflicts_df: pl.DataFrame


def _empty_sw_pit_result() -> SwPitMembershipResult:
    return SwPitMembershipResult(
        resolved_df=pl.DataFrame(
            schema={
                "trade_date": pl.Date,
                "ts_code": pl.String,
                "sw_l1_code": pl.String,
                "sw_l2_code": pl.String,
                "sw_l3_code": pl.String,
                "sw_l1_conflict": pl.Boolean,
                "sw_l2_conflict": pl.Boolean,
                "sw_l3_conflict": pl.Boolean,
            }
        ),
        conflicts_df=pl.DataFrame(
            schema={
                "trade_date": pl.Date,
                "ts_code": pl.String,
                "sector_level": pl.String,
                "sector_code": pl.String,
            }
        ),
    )


def _date_series_to_ord_array(series: pl.Series, null_ord: int) -> np.ndarray:
    """将 Polars Date Series 零 Python 循环转为 Python date.toordinal() 等价 int32 数组。"""
    # Polars Date 物理表示为自 1970-01-01（toordinal=719163）起的天数偏移
    arr = series.to_physical().cast(pl.Int64).to_numpy()
    null_mask = series.is_null().to_numpy()
    out = np.where(null_mask, null_ord, arr + 719163).astype(np.int32)
    return np.ascontiguousarray(out, dtype=np.int32)


def resolve_sw_pit_membership(
    pairs_df: pl.DataFrame,
    sw_members_df: pl.DataFrame | None,
    *,
    open_end_date: date | None = None,
) -> SwPitMembershipResult:
    """全链唯一规范申万 PIT 行业映射（严格左闭右开 in_date <= T < out_date，冲突精确隔离）。

    规则（TDD §4.2）：
    - 统一左闭右开 `in_date <= trade_date < out_date`（同日退出 A、进入 B 仅归属 B）；
    - `out_date` 为 NULL 时视作开放区间（哨兵 `9999-12-31`），`in_date` 为 NULL 的非法区间忽略；
    - 同一 `(trade_date, ts_code, sector_level)` 命中 `>= 2` 个不同 `sector_code` 时判冲突：
      * `resolved_df` 对应层级的 `sw_l*_code` 置 `NULL` 且 `sw_l*_conflict = True`（绝不炸全池）；
      * `conflicts_df` 枚举全部涉事 `(trade_date, ts_code, sector_level, sector_code)`，
        供行业引擎将冲突股同时计入涉事行业的 `conflict_count` 与 `member_count`。
    """
    if pairs_df.is_empty():
        return _empty_sw_pit_result()

    base = pairs_df.select(
        [
            pl.col("trade_date").cast(pl.Date),
            pl.col("ts_code").cast(pl.String),
        ]
    )
    if sw_members_df is None or sw_members_df.is_empty():
        n = base.height
        return SwPitMembershipResult(
            resolved_df=base.with_columns(
                [
                    pl.lit(None, dtype=pl.String).alias("sw_l1_code"),
                    pl.lit(None, dtype=pl.String).alias("sw_l2_code"),
                    pl.lit(None, dtype=pl.String).alias("sw_l3_code"),
                    pl.lit(False, dtype=pl.Boolean).alias("sw_l1_conflict"),
                    pl.lit(False, dtype=pl.Boolean).alias("sw_l2_conflict"),
                    pl.lit(False, dtype=pl.Boolean).alias("sw_l3_conflict"),
                ]
            ),
            conflicts_df=_empty_sw_pit_result().conflicts_df,
        )

    end_ord_sentinel = (
        open_end_date.toordinal()
        if open_end_date is not None
        else _DEFAULT_OPEN_END_ORD
    )

    # 清洗成员表：忽略缺失 ts_code 或 in_date 的非法行；空串行业码规范为 NULL
    def _clean_code(col: str) -> pl.Expr:
        if col not in sw_members_df.columns:
            return pl.lit(None, dtype=pl.String).alias(col)
        s = pl.col(col).cast(pl.String).str.strip_chars()
        return pl.when(s.is_null() | (s == "")).then(None).otherwise(s).alias(col)

    mem_clean = (
        sw_members_df.select(
            [
                pl.col("ts_code").cast(pl.String).str.strip_chars().alias("ts_code"),
                pl.col("in_date").cast(pl.Date),
                (
                    pl.col("out_date").cast(pl.Date)
                    if "out_date" in sw_members_df.columns
                    else pl.lit(None, dtype=pl.Date).alias("out_date")
                ),
                _clean_code("l1_code"),
                _clean_code("l2_code"),
                _clean_code("l3_code"),
            ]
        )
        .filter(
            pl.col("ts_code").is_not_null()
            & (pl.col("ts_code") != "")
            & pl.col("in_date").is_not_null()
        )
        .unique()
        .sort(["ts_code", "in_date"])
    )
    if mem_clean.is_empty():
        return resolve_sw_pit_membership(base, None)

    # 编码行业代码字典（L1/L2/L3 各自独立整数 ID，-1 表示 NULL）
    def _encode_codes(series: pl.Series) -> tuple[np.ndarray, list[str]]:
        uniq = series.drop_nulls().unique().sort().to_list()
        if not uniq:
            return np.full(series.len(), -1, dtype=np.int32), []
        lookup = pl.DataFrame(
            {"code": uniq, "cid": np.arange(len(uniq), dtype=np.int32)}
        )
        ids = (
            pl.DataFrame({"code": series})
            .join(lookup, on="code", how="left")["cid"]
            .fill_null(-1)
            .to_numpy()
            .astype(np.int32, copy=False)
        )
        return np.ascontiguousarray(ids, dtype=np.int32), uniq

    mem_l1_ids, l1_vocab = _encode_codes(mem_clean["l1_code"])
    mem_l2_ids, l2_vocab = _encode_codes(mem_clean["l2_code"])
    mem_l3_ids, l3_vocab = _encode_codes(mem_clean["l3_code"])
    mem_in_ords = _date_series_to_ord_array(mem_clean["in_date"], -1)
    mem_out_ords = _date_series_to_ord_array(mem_clean["out_date"], end_ord_sentinel)

    # 构造成员表按股起止切片索引
    mem_ts = mem_clean["ts_code"]
    mem_change = (mem_ts != mem_ts.shift(1)).fill_null(True).to_numpy()
    mem_starts = np.flatnonzero(mem_change).astype(np.int64)
    mem_ends = np.empty_like(mem_starts)
    mem_ends[:-1] = mem_starts[1:]
    mem_ends[-1] = mem_clean.height
    mem_uniq_syms = mem_ts.gather(mem_starts.tolist())
    sym_map_df = pl.DataFrame(
        {
            "ts_code": mem_uniq_syms,
            "_sym_id": np.arange(len(mem_starts), dtype=np.int32),
        }
    )

    # 将 pairs_df 附原始行号，按 ts_code 排序以做高效并行切片，再按原始行号还原
    n_pairs = base.height
    indexed = (
        base.with_row_index("_row_idx")
        .join(sym_map_df, on="ts_code", how="left")
        .with_columns(pl.col("_sym_id").fill_null(-1))
        .sort(["_sym_id", "trade_date", "_row_idx"])
    )
    pair_sym_col = indexed["_sym_id"].to_numpy().astype(np.int32, copy=False)
    pair_date_ords = _date_series_to_ord_array(indexed["trade_date"], -1)

    p_change = np.empty(n_pairs, dtype=np.bool_)
    p_change[0] = True
    if n_pairs > 1:
        p_change[1:] = pair_sym_col[1:] != pair_sym_col[:-1]
    pair_starts = np.flatnonzero(p_change).astype(np.int64)
    pair_ends = np.empty_like(pair_starts)
    pair_ends[:-1] = pair_starts[1:]
    pair_ends[-1] = n_pairs
    pair_group_sym_ids = np.ascontiguousarray(pair_sym_col[pair_starts], dtype=np.int32)

    out_l1, out_l2, out_l3, conf_l1, conf_l2, conf_l3 = _resolve_sw_pit_nb(
        pair_starts,
        pair_ends,
        pair_group_sym_ids,
        pair_date_ords,
        mem_starts,
        mem_ends,
        mem_in_ords,
        mem_out_ords,
        mem_l1_ids,
        mem_l2_ids,
        mem_l3_ids,
    )

    def _decode_ids(ids: np.ndarray, vocab: list[str], name: str) -> pl.Series:
        if not vocab:
            return pl.Series(name, [None] * len(ids), dtype=pl.String)
        # 在 vocab 末尾追加 None 哨兵，将 -1 映射到 len(vocab) 后向量化 gather（零 Python 循环）
        vocab_series = pl.Series("_v", [*vocab, None], dtype=pl.String)
        idx_arr = np.where(ids >= 0, ids, len(vocab)).astype(np.uint32)
        return vocab_series.gather(pl.Series(idx_arr)).alias(name)

    resolved_sorted = indexed.select(
        ["_row_idx", "trade_date", "ts_code"]
    ).with_columns(
        [
            _decode_ids(out_l1, l1_vocab, "sw_l1_code"),
            _decode_ids(out_l2, l2_vocab, "sw_l2_code"),
            _decode_ids(out_l3, l3_vocab, "sw_l3_code"),
            pl.Series("sw_l1_conflict", conf_l1, dtype=pl.Boolean),
            pl.Series("sw_l2_conflict", conf_l2, dtype=pl.Boolean),
            pl.Series("sw_l3_conflict", conf_l3, dtype=pl.Boolean),
        ]
    )

    # 仅在存在任意冲突行时，为极少数冲突行枚举全部涉事行业明细
    any_conf = conf_l1 | conf_l2 | conf_l3
    if bool(any_conf.any()):
        conf_rows = resolved_sorted.filter(pl.Series(any_conf)).select(
            [
                "trade_date",
                "ts_code",
                "sw_l1_conflict",
                "sw_l2_conflict",
                "sw_l3_conflict",
            ]
        )
        mem_for_conf = mem_clean.with_columns(
            pl.col("out_date")
            .fill_null(date.fromordinal(end_ord_sentinel))
            .alias("_eff_out")
        )
        joined_conf = conf_rows.join(mem_for_conf, on="ts_code", how="inner").filter(
            (pl.col("in_date") <= pl.col("trade_date"))
            & (pl.col("trade_date") < pl.col("_eff_out"))
        )
        conf_parts: list[pl.DataFrame] = []
        for lvl, flag_col, code_col in (
            ("L1", "sw_l1_conflict", "l1_code"),
            ("L2", "sw_l2_conflict", "l2_code"),
            ("L3", "sw_l3_conflict", "l3_code"),
        ):
            sub = (
                joined_conf.filter(pl.col(flag_col) & pl.col(code_col).is_not_null())
                .select(
                    [
                        pl.col("trade_date"),
                        pl.col("ts_code"),
                        pl.lit(lvl).alias("sector_level"),
                        pl.col(code_col).alias("sector_code"),
                    ]
                )
                .unique()
            )
            if not sub.is_empty():
                conf_parts.append(sub)
        conflicts_df = (
            pl.concat(conf_parts, how="vertical").sort(
                ["trade_date", "sector_level", "sector_code", "ts_code"]
            )
            if conf_parts
            else _empty_sw_pit_result().conflicts_df
        )
    else:
        conflicts_df = _empty_sw_pit_result().conflicts_df

    resolved_df = resolved_sorted.sort("_row_idx").drop("_row_idx")
    return SwPitMembershipResult(resolved_df=resolved_df, conflicts_df=conflicts_df)


# =============================================================================
# 2. 内化财报变化发现纯数学核（原 stock_a.research.fundamental.compare_reports）
# =============================================================================

PROFIT_TRANSITIONS: tuple[tuple[int | None, int | None, str], ...] = (
    (0, 0, "UNCHANGED_ZERO"),
    (0, None, "FROM_BREAK_EVEN"),
    (None, 0, "TO_BREAK_EVEN"),
    (-1, 1, "TURN_PROFIT"),
    (1, -1, "TURN_LOSS"),
)


@dataclass(frozen=True)
class ReportChange:
    """两期已对齐会计期间财报指标的精确对比结果。"""

    difference: Decimal | None
    relative_change: Decimal | None
    percentage_points: Decimal | None
    profit_transition: str | None


def compare_reports(
    current: Decimal | None,
    previous: Decimal | None,
    *,
    ratio: bool = False,
    profit: bool = False,
) -> ReportChange:
    """比较调用方已核对口径和会计期间的两个数值。"""
    if current is None or previous is None:
        return ReportChange(None, None, None, "UNKNOWN" if profit else None)
    difference = current - previous
    transition = None
    if profit:
        before = previous.compare(0)
        after = current.compare(0)
        transition = next(
            (
                kind
                for old, new, kind in PROFIT_TRANSITIONS
                if (old is None or before == old) and (new is None or after == new)
            ),
            None,
        )
    return ReportChange(
        difference,
        difference / previous if previous > 0 else None,
        difference * 100 if ratio else None,
        transition,
    )


# =============================================================================
# 3. 内化市场宽度/成交参与/四轴环境展示纯数学核（原 stock_a.domain.market_presentation）
# =============================================================================

_TREND_AXES = ("STRONG", "NEUTRAL", "WEAK")
_BREADTH_AXES = ("STRONG", "NEUTRAL", "WEAK")
_PARTICIPATION_AXES = ("EXPANDING", "NORMAL", "THIN")
_PRESSURE_AXES = ("HIGH", "ELEVATED", "LOW")


def exact_median(values: Iterable[Fraction]) -> Fraction | None:
    """求有效精确有理数中位数，偶数样本取中间两数的精确算术平均。"""
    ordered = sorted(values)
    if not ordered:
        return None
    if any(not isinstance(value, Fraction) for value in ordered):
        raise TypeError("成交参与中位数只接受精确Fraction输入")
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2


def classify_market_breadth(value: Fraction | None) -> str:
    """按冻结 MKT-02 门槛产生市场宽度分类。"""
    if value is None:
        return "UNKNOWN"
    if not isinstance(value, Fraction):
        raise TypeError("市场宽度必须是精确Fraction或None")
    if value >= THERMOMETER_BREADTH_STRONG:
        return "STRONG"
    if value <= THERMOMETER_BREADTH_WEAK:
        return "WEAK"
    return "NEUTRAL"


def classify_market_participation(value: Fraction | None) -> str:
    """按冻结参与轴中位数门槛产生成交参与分类（0.8 / 1.2）。"""
    if value is None:
        return "UNKNOWN"
    if not isinstance(value, Fraction) or value < 0:
        raise ValueError("成交参与必须是非负精确Fraction或None")
    if value >= THERMOMETER_PARTICIPATION_EXPANDING:
        return "EXPANDING"
    if value < THERMOMETER_PARTICIPATION_THIN:
        return "THIN"
    return "NORMAL"


def _completion_count(candidates: list[tuple[str, ...]]) -> int:
    count = 1
    for values in candidates:
        count *= len(values)
    return count


def _raw_market_label(
    trend: str, breadth: str, participation: str, pressure: str
) -> str:
    if pressure == "HIGH" or (trend == "WEAK" and breadth == "WEAK"):
        return "DEFENSIVE"
    if (
        trend == "STRONG"
        and breadth == "STRONG"
        and participation == "EXPANDING"
        and pressure == "LOW"
    ):
        return "EXPANSIVE"
    if (
        trend != "WEAK"
        and breadth == "STRONG"
        and participation != "THIN"
        and pressure == "LOW"
    ):
        return "IMPROVING"
    return "MIXED"


def market_environment_label(
    trend: str | None,
    breadth: str | None,
    participation: str | None,
    pressure: str | None,
) -> dict[str, Any]:
    """枚举未知轴的合法补全；仅在全部补全得到同一标签时报告已知。"""
    axes = (
        (trend, _TREND_AXES),
        (breadth, _BREADTH_AXES),
        (participation, _PARTICIPATION_AXES),
        (pressure, _PRESSURE_AXES),
    )
    candidates: list[tuple[str, ...]] = []
    missing_axes: list[str] = []
    for name, (value, allowed) in zip(
        ("trend", "breadth", "participation", "pressure"), axes, strict=True
    ):
        if value is None or value == "UNKNOWN" or value == "NOT_COMPUTED":
            candidates.append(allowed)
            missing_axes.append(name)
        elif value in allowed:
            candidates.append((value,))
        else:
            raise ValueError(f"市场{name}轴标签非法：{value}")

    labels = {_raw_market_label(*values) for values in product(*candidates)}
    ordered = sorted(labels)
    return {
        "status": "KNOWN" if len(ordered) == 1 else "UNKNOWN",
        "label": ordered[0] if len(ordered) == 1 else None,
        "possible_labels": ordered,
        "unknown_axes": missing_axes,
        "completion_count": 1 if not missing_axes else _completion_count(candidates),
    }


def reduce_market_environment_display_series(
    observations: Iterable[dict[str, Any]],
    *,
    official_sessions: Iterable[Any] | None = None,
    initial_state: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """将有序官方会话上的 raw 复合研究标签归约为含 2 日滞后确认的显示状态序列。"""
    obs_list = list(observations)
    if official_sessions is not None:
        ordered_sessions = [
            s.isoformat() if hasattr(s, "isoformat") else str(s)
            for s in official_sessions
        ]
        if not ordered_sessions:
            raise ValueError("OFFICIAL_SESSIONS_EMPTY")
        for prev_s, cur_s in zip(ordered_sessions, ordered_sessions[1:]):
            if cur_s <= prev_s:
                raise ValueError("OFFICIAL_SESSIONS_MUST_BE_STRICTLY_INCREASING")
        by_session: dict[str, dict[str, Any]] = {}
        ordered_set = set(ordered_sessions)
        for item in obs_list:
            raw_s = item.get("session")
            key = raw_s.isoformat() if hasattr(raw_s, "isoformat") else str(raw_s)
            if key in by_session:
                raise ValueError(f"DUPLICATE_MARKET_ENVIRONMENT_SESSION:{key}")
            if key not in ordered_set:
                raise ValueError(f"SESSION_NOT_IN_OFFICIAL_CALENDAR:{key}")
            by_session[key] = item
        default_rule = (
            str(obs_list[0].get("rule_version") or "MARKET_PRESENTATION_R1")
            if obs_list
            else "MARKET_PRESENTATION_R1"
        )
        default_primary = obs_list[0].get("primary_index_symbol") if obs_list else None
        aligned_obs: list[dict[str, Any]] = []
        last_rule = default_rule
        last_primary = default_primary
        for sess in ordered_sessions:
            found = by_session.get(sess)
            if found is not None:
                last_rule = str(found.get("rule_version") or last_rule)
                if "primary_index_symbol" in found:
                    last_primary = found.get("primary_index_symbol")
                aligned_obs.append(found)
            else:
                aligned_obs.append(
                    {
                        "session": sess,
                        "raw_status": "UNKNOWN",
                        "raw_label": None,
                        "rule_version": last_rule,
                        "primary_index_symbol": last_primary,
                    }
                )
        obs_list = aligned_obs

    displayed_label: str | None = None
    active_rule_key: tuple[str, str | None] | None = None
    pending_label: str | None = None
    pending_count = 0
    if isinstance(initial_state, dict):
        displayed_label = initial_state.get("displayed_label")
        pending_label = initial_state.get("pending_label")
        pending_count = int(initial_state.get("pending_count") or 0)
        init_rv = initial_state.get("rule_version")
        init_pi = initial_state.get("primary_index_symbol")
        if init_rv is not None:
            active_rule_key = (
                str(init_rv),
                None if init_pi is None else str(init_pi),
            )
    results: list[dict[str, Any]] = []

    for item in obs_list:
        raw_sess = item.get("session")
        session = raw_sess.isoformat() if hasattr(raw_sess, "isoformat") else raw_sess
        raw_status = item.get("raw_status")
        raw_label = item.get("raw_label")
        rule_version = str(item.get("rule_version") or "MARKET_PRESENTATION_R1")
        primary_index = item.get("primary_index_symbol")
        rule_key = (
            rule_version,
            None if primary_index is None else str(primary_index),
        )

        if active_rule_key is not None and rule_key != active_rule_key:
            active_rule_key = rule_key
            pending_label = None
            pending_count = 0
            if raw_status == "KNOWN" and isinstance(raw_label, str):
                displayed_label = raw_label
                results.append(
                    {
                        "session": session,
                        "rule_version": rule_version,
                        "primary_index_symbol": primary_index,
                        "raw_status": raw_status,
                        "raw_label": raw_label,
                        "displayed_label": displayed_label,
                        "display_status": "RULE_VERSION_CHANGED",
                        "pending_label": None,
                        "pending_count": 0,
                    }
                )
            else:
                displayed_label = None
                results.append(
                    {
                        "session": session,
                        "rule_version": rule_version,
                        "primary_index_symbol": primary_index,
                        "raw_status": raw_status or "UNKNOWN",
                        "raw_label": None,
                        "displayed_label": None,
                        "display_status": "RULE_VERSION_CHANGED",
                        "pending_label": None,
                        "pending_count": 0,
                    }
                )
            continue

        if active_rule_key is None:
            active_rule_key = rule_key

        if raw_status != "KNOWN" or not isinstance(raw_label, str):
            pending_label = None
            pending_count = 0
            results.append(
                {
                    "session": session,
                    "rule_version": rule_version,
                    "raw_status": raw_status or "UNKNOWN",
                    "raw_label": None,
                    "displayed_label": displayed_label,
                    "display_status": (
                        "STALE" if displayed_label is not None else "UNKNOWN"
                    ),
                    "pending_label": None,
                    "pending_count": 0,
                }
            )
            continue

        if displayed_label is None:
            displayed_label = raw_label
            pending_label = None
            pending_count = 0
            results.append(
                {
                    "session": session,
                    "rule_version": rule_version,
                    "raw_status": "KNOWN",
                    "raw_label": raw_label,
                    "displayed_label": displayed_label,
                    "display_status": "FIRST_OBSERVED",
                    "pending_label": None,
                    "pending_count": 0,
                }
            )
            continue

        if raw_label == displayed_label:
            pending_label = None
            pending_count = 0
            results.append(
                {
                    "session": session,
                    "rule_version": rule_version,
                    "raw_status": "KNOWN",
                    "raw_label": raw_label,
                    "displayed_label": displayed_label,
                    "display_status": "HELD",
                    "pending_label": None,
                    "pending_count": 0,
                }
            )
            continue

        if raw_label == "DEFENSIVE":
            displayed_label = "DEFENSIVE"
            pending_label = None
            pending_count = 0
            results.append(
                {
                    "session": session,
                    "rule_version": rule_version,
                    "raw_status": "KNOWN",
                    "raw_label": raw_label,
                    "displayed_label": displayed_label,
                    "display_status": "TRANSITIONED_IMMEDIATE_DEFENSIVE",
                    "pending_label": None,
                    "pending_count": 0,
                }
            )
            continue

        if pending_label == raw_label and pending_count >= 1:
            displayed_label = raw_label
            pending_label = None
            pending_count = 0
            results.append(
                {
                    "session": session,
                    "rule_version": rule_version,
                    "raw_status": "KNOWN",
                    "raw_label": raw_label,
                    "displayed_label": displayed_label,
                    "display_status": "TRANSITIONED_CONFIRMED",
                    "pending_label": None,
                    "pending_count": 0,
                }
            )
        else:
            pending_label = raw_label
            pending_count = 1
            results.append(
                {
                    "session": session,
                    "rule_version": rule_version,
                    "raw_status": "KNOWN",
                    "raw_label": raw_label,
                    "displayed_label": displayed_label,
                    "display_status": "HYSTERESIS_PENDING",
                    "pending_label": pending_label,
                    "pending_count": pending_count,
                }
            )

    return results


__all__ = [
    "A_SHARE_CODE_REGEX",
    "PROFIT_TRANSITIONS",
    "ReportChange",
    "SW_FINANCIAL_L1_CODES",
    "SwPitMembershipResult",
    "classify_market_breadth",
    "classify_market_participation",
    "compare_reports",
    "exact_median",
    "market_environment_label",
    "reduce_market_environment_display_series",
    "resolve_sw_pit_membership",
    "safe_float",
    "safe_int",
    "sector_member_universe_duckdb_sql",
    "sector_member_universe_polars_expr",
    "to_decimal",
]
