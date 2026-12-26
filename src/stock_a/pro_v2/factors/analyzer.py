"""Alphalens 级单因子全周期体检与多因子相关性诊断引擎（纯算法核，零 I/O）。

核心契约：
1. 严格区分全研究池理论 IC 与剔除次日停牌/开盘一字涨停后的可交易子集 IC；
2. 右侧未到期样本（exit_date > as_of_date）诚实标 NOT_DUE 不入统计分母；
3. 分层净值采用交错 H 资金池复利（STAGGERED_H_TRANCHES：日增量为 r_t / H），
   消除多日持有期按日重叠复利虚增净值的常见统计失真；
4. 全部统计量（IC/RankIC/ICIR/HAC t-stat/单调性 Spearman/自相关/Top-K 换手/风格与行业集中度）
   在样本不足或零方差时诚实返回 None，严禁输出 NaN/Inf。
"""

from __future__ import annotations

import math
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from datetime import date
from typing import Any

import numpy as np
import polars as pl

from stock_a.pro_v2.compute.backtest_engine import _to_cents
from stock_a.pro_v2.compute.thresholds import (
    FACTOR_MIN_SECTION_SIZE,
    FACTOR_STD_EPSILON,
)
from stock_a.pro_v2.factors.composite_builder import _average_rank
from stock_a.pro_v2.factors.neutralizer import top_k_style_drift
from stock_a.pro_v2.lake.schemas import ENTRY_TIMING_T1_CLOSE, ENTRY_TIMING_T1_OPEN

_ACCEPTED_LIMIT_REGIMES = frozenset({"ASSESSABLE", "NO_LIMIT_REGIME"})


def _clean_float(val: float | None) -> float | None:
    if val is None or not math.isfinite(val):
        return None
    return float(val)


def _pearson(x: np.ndarray, y: np.ndarray) -> float | None:
    if x.size < 3:
        return None
    sx = float(np.std(x, ddof=1))
    sy = float(np.std(y, ddof=1))
    if sx <= FACTOR_STD_EPSILON or sy <= FACTOR_STD_EPSILON:
        return None
    cov = float(np.cov(x, y, ddof=1)[0, 1])
    val = cov / (sx * sy)
    return _clean_float(max(-1.0, min(1.0, val)))


def _spearman(x: np.ndarray, y: np.ndarray) -> float | None:
    if x.size < 3:
        return None
    rx = _average_rank(x)
    ry = _average_rank(y)
    return _pearson(rx, ry)


def _hac_tstat(series: Sequence[tuple[int, float]], lag: int) -> float | None:
    """对按日历索引有序的日频序列计算 Newey-West HAC t 统计量。"""
    n = len(series)
    if n < 2:
        return None
    vals = [v for _, v in series]
    mean = float(np.mean(vals))
    centered = {idx: v - mean for idx, v in series}
    min_i, max_i = series[0][0], series[-1][0]
    var = sum(v * v for v in centered.values()) / n
    max_lag = min(max(0, lag), max_i - min_i)
    for j in range(1, max_lag + 1):
        gamma = sum(v * centered.get(i - j, 0.0) for i, v in centered.items()) / n
        var += 2.0 * (1.0 - j / (lag + 1)) * gamma
    if var <= FACTOR_STD_EPSILON:
        return None
    return _clean_float(mean / math.sqrt(var / n))


def _summarize_ic_series(
    series: Sequence[tuple[int, float]],
    *,
    horizon: int,
    prefix: str,
) -> dict[str, Any]:
    n = len(series)
    if n == 0:
        return {
            f"{prefix}_mean": None,
            f"{prefix}_std": None,
            f"{prefix}_ir": None,
            f"{prefix}_win_rate": None,
            f"{prefix}_abs_gt_002_rate": None,
            f"{prefix}_tstat": None,
            f"{prefix}_hac_tstat": None,
        }
    arr = np.asarray([v for _, v in series], dtype=np.float64)
    mean = float(np.mean(arr))
    std = float(np.std(arr, ddof=1)) if n >= 2 else None
    ir = mean / std if std is not None and std > FACTOR_STD_EPSILON else None
    tstat = (
        mean / (std / math.sqrt(n))
        if std is not None and std > FACTOR_STD_EPSILON
        else None
    )
    return {
        f"{prefix}_mean": _clean_float(mean),
        f"{prefix}_std": _clean_float(std),
        f"{prefix}_ir": _clean_float(ir),
        f"{prefix}_win_rate": _clean_float(float(np.mean(arr > 0.0))),
        f"{prefix}_abs_gt_002_rate": _clean_float(float(np.mean(np.abs(arr) > 0.02))),
        f"{prefix}_tstat": _clean_float(tstat),
        f"{prefix}_hac_tstat": _hac_tstat(series, lag=max(0, horizon - 1)),
    }


def _index_market_tables(
    prices: pl.DataFrame,
    limits: pl.DataFrame,
    section: pl.DataFrame,
    sessions: Sequence[date],
) -> tuple[
    dict[
        tuple[int, str], tuple[str, float | None, float | None, int | None, int | None]
    ],
    dict[tuple[int, str], tuple[str | None, bool | None]],
    dict[tuple[int, str], tuple[bool, int | None, str | None]],
    dict[date, pl.DataFrame],
]:
    sess_idx = {d: i for i, d in enumerate(sessions)}
    price_map: dict[
        tuple[int, str], tuple[str, float | None, float | None, int | None, int | None]
    ] = {}
    if prices.height > 0:
        for d, sym, bs, ho, hc, ro, rc in prices.select(
            "trade_date",
            "ts_code",
            "bar_state",
            "hfq_open",
            "hfq_close",
            "raw_open",
            "raw_close",
        ).iter_rows():
            if d not in sess_idx:
                continue
            price_map[(sess_idx[d], str(sym))] = (
                str(bs or ""),
                float(ho) if ho is not None and math.isfinite(ho) and ho > 0 else None,
                float(hc) if hc is not None and math.isfinite(hc) and hc > 0 else None,
                _to_cents(ro),
                _to_cents(rc),
            )

    limit_map: dict[tuple[int, str], tuple[str | None, bool | None]] = {}
    if limits.height > 0:
        for d, sym, reg, is_up in limits.select(
            "trade_date", "ts_code", "limit_regime_status", "is_limit_up"
        ).iter_rows():
            if d not in sess_idx:
                continue
            limit_map[(sess_idx[d], str(sym))] = (
                str(reg) if reg is not None else None,
                bool(is_up) if is_up is not None else None,
            )

    sec_map: dict[tuple[int, str], tuple[bool, int | None, str | None]] = {}
    sec_by_day: dict[date, pl.DataFrame] = {}
    if section.height > 0:
        for d, sym, in_univ, up_lim, sw1 in section.select(
            "trade_date",
            "ts_code",
            "is_research_universe",
            "up_limit",
            "sw_l1_code",
        ).iter_rows():
            if d not in sess_idx:
                continue
            sec_map[(sess_idx[d], str(sym))] = (
                bool(in_univ is True),
                _to_cents(up_lim),
                str(sw1) if sw1 else None,
            )
        for day_key, grp in section.partition_by("trade_date", as_dict=True).items():
            sec_by_day[day_key[0]] = grp  # type: ignore[index]

    return price_map, limit_map, sec_map, sec_by_day


def _forward_return_and_tradable(
    s_idx: int,
    sym: str,
    horizon: int,
    *,
    entry_timing: str,
    price_map: Mapping[
        tuple[int, str], tuple[str, float | None, float | None, int | None, int | None]
    ],
    limit_map: Mapping[tuple[int, str], tuple[str | None, bool | None]],
    sec_map: Mapping[tuple[int, str], tuple[bool, int | None, str | None]],
) -> tuple[float | None, bool]:
    """计算 (s_idx, sym) 在持有期 horizon 下的后复权收益及次日入场可交易性。"""
    entry_idx = s_idx + 1
    exit_idx = s_idx + 1 + horizon
    p_entry = price_map.get((entry_idx, sym))
    p_exit = price_map.get((exit_idx, sym))
    if p_entry is None or p_exit is None:
        return None, False
    if p_entry[0] != "ACTUAL" or p_exit[0] != "ACTUAL":
        return None, False
    use_open = entry_timing == ENTRY_TIMING_T1_OPEN
    hfq_entry = p_entry[1] if use_open else p_entry[2]
    hfq_exit = p_exit[2]
    if hfq_entry is None or hfq_exit is None or hfq_entry <= 0:
        return None, False
    ret = hfq_exit / hfq_entry - 1.0
    if not math.isfinite(ret):
        return None, False

    # 可交易性检查：入场日不得停牌、不得涨停封死、不得缺权威限价状态
    lim = limit_map.get((entry_idx, sym))
    sec_e = sec_map.get((entry_idx, sym))
    raw_cents = p_entry[3] if use_open else p_entry[4]
    tradable = False
    if lim is not None and raw_cents is not None:
        regime, is_lim_up = lim
        if regime == "NO_LIMIT_REGIME":
            tradable = True
        elif regime == "ASSESSABLE":
            if use_open:
                up_cents = sec_e[1] if sec_e is not None else None
                tradable = up_cents is not None and raw_cents < up_cents
            else:
                tradable = is_lim_up is False
    return ret, tradable


def _compute_quantile_block(
    day_pairs: Sequence[tuple[date, int, np.ndarray, np.ndarray]],
    *,
    quantiles: int,
    horizon: int,
    min_section_size: int,
    build_curves: bool,
) -> dict[str, Any]:
    """基于每日 (signed_factor, forward_return) 对计算分组统计、单调性与交错资金池净值。"""
    min_n = max(quantiles, min_section_size)
    group_rets: list[list[float]] = [[] for _ in range(quantiles)]
    ew_rets: list[float] = []
    ls_rets: list[float] = []
    top_ex_rets: list[float] = []

    navs = [1.0] * quantiles
    ew_nav = 1.0
    ls_nav = 1.0
    top_ex_nav = 1.0
    curve_dates: list[str] = []
    group_nav_series: list[list[float]] = [[] for _ in range(quantiles)]
    ew_nav_series: list[float] = []
    ls_nav_series: list[float] = []
    top_ex_nav_series: list[float] = []

    valid_days = 0
    for day, _idx, fvals, rets in day_pairs:
        n = fvals.size
        if n < min_n:
            continue
        ranks = _average_rank(fvals)
        q_idx = np.minimum(
            quantiles - 1,
            np.floor((ranks - 1.0) * quantiles / n).astype(np.int64),
        )
        day_means: list[float] = []
        ok_all = True
        for q in range(quantiles):
            sub = rets[q_idx == q]
            if sub.size == 0:
                ok_all = False
                break
            day_means.append(float(np.mean(sub)))
        if not ok_all:
            continue
        valid_days += 1
        ew_r = float(np.mean(rets))
        ls_r = day_means[-1] - day_means[0]
        top_ex_r = day_means[-1] - ew_r
        ew_rets.append(ew_r)
        ls_rets.append(ls_r)
        top_ex_rets.append(top_ex_r)
        for q in range(quantiles):
            group_rets[q].append(day_means[q])

        if build_curves:
            # 交错 H 资金池复利：避免持有期 H>1 时把多日收益每天叠乘虚增净值
            scale = 1.0 / float(horizon)
            curve_dates.append(day.isoformat())
            for q in range(quantiles):
                navs[q] *= max(0.0, 1.0 + day_means[q] * scale)
                group_nav_series[q].append(round(navs[q], 6))
            ew_nav *= max(0.0, 1.0 + ew_r * scale)
            ls_nav *= max(0.0, 1.0 + ls_r * scale)
            top_ex_nav *= max(0.0, 1.0 + top_ex_r * scale)
            ew_nav_series.append(round(ew_nav, 6))
            ls_nav_series.append(round(ls_nav, 6))
            top_ex_nav_series.append(round(top_ex_nav, 6))

    ew_mean = float(np.mean(ew_rets)) if ew_rets else None
    groups_summary: list[dict[str, Any]] = []
    q_means_for_mono: list[float] = []
    for q in range(quantiles):
        vals = group_rets[q]
        g_mean = float(np.mean(vals)) if vals else None
        if g_mean is not None:
            q_means_for_mono.append(g_mean)
        groups_summary.append(
            {
                "quantile": q + 1,
                "label": f"Q{q + 1}"
                + (" (低)" if q == 0 else (" (高)" if q == quantiles - 1 else "")),
                "mean_return": _clean_float(g_mean),
                "mean_excess_return": (
                    _clean_float(g_mean - ew_mean)
                    if g_mean is not None and ew_mean is not None
                    else None
                ),
                "annualized_return_approx": (
                    _clean_float(g_mean * (252.0 / horizon))
                    if g_mean is not None
                    else None
                ),
                "win_rate": (
                    _clean_float(float(np.mean(np.asarray(vals) > 0.0)))
                    if vals
                    else None
                ),
                "final_nav": round(navs[q], 6)
                if build_curves and valid_days > 0
                else None,
            }
        )

    monotonicity = (
        _spearman(
            np.arange(1, quantiles + 1, dtype=np.float64),
            np.asarray(q_means_for_mono, dtype=np.float64),
        )
        if len(q_means_for_mono) == quantiles
        else None
    )

    out: dict[str, Any] = {
        "valid_days": valid_days,
        "quantiles": quantiles,
        "horizon": horizon,
        "nav_compounding": "STAGGERED_H_TRANCHES",
        "monotonicity_spearman": monotonicity,
        "long_short_mean_return": (
            _clean_float(float(np.mean(ls_rets))) if ls_rets else None
        ),
        "long_short_win_rate": (
            _clean_float(float(np.mean(np.asarray(ls_rets) > 0.0))) if ls_rets else None
        ),
        "top_excess_mean_return": (
            _clean_float(float(np.mean(top_ex_rets))) if top_ex_rets else None
        ),
        "groups": groups_summary,
    }
    if build_curves:
        out["curves"] = {
            "dates": curve_dates,
            "groups": {f"Q{q + 1}": group_nav_series[q] for q in range(quantiles)},
            "equal_weight": ew_nav_series,
            "long_short": ls_nav_series,
            "top_excess": top_ex_nav_series,
        }
    return out


def analyze_factor_panel(
    *,
    factor_panel: pl.DataFrame,
    prices: pl.DataFrame,
    limits: pl.DataFrame,
    section: pl.DataFrame,
    sessions: Sequence[date],
    start_date: date,
    end_date: date,
    as_of_date: date,
    direction: int = 1,
    horizons: Sequence[int] = (1, 3, 5, 10, 20),
    primary_horizon: int | None = None,
    quantiles: int = 5,
    entry_timing: str = ENTRY_TIMING_T1_OPEN,
    top_k: int = 30,
    min_section_size: int = FACTOR_MIN_SECTION_SIZE,
    value_col: str = "factor_value",
) -> dict[str, Any]:
    """对单因子面板执行全周期 Alphalens 级体检（纯函数，严禁未来泄漏）。"""
    if direction not in (-1, 1):
        raise ValueError("因子方向必须为 +1 或 -1")
    if entry_timing not in (ENTRY_TIMING_T1_OPEN, ENTRY_TIMING_T1_CLOSE):
        raise ValueError(f"单因子体检不支持入场时点：{entry_timing}")
    norm_horizons = tuple(sorted({int(h) for h in horizons if int(h) > 0}))
    if not norm_horizons:
        raise ValueError("horizons 至少包含一个正整数持有期")
    if not (3 <= quantiles <= 10):
        raise ValueError("quantiles 分组数必须在 [3, 10] 之间")
    if top_k <= 0:
        raise ValueError("top_k 必须为正整数")
    if not start_date <= end_date <= as_of_date:
        raise ValueError("日期区间必须满足 start_date <= end_date <= as_of_date")

    eff_primary = (
        primary_horizon
        if primary_horizon in norm_horizons
        else (5 if 5 in norm_horizons else norm_horizons[0])
    )
    sess_list = list(sessions)
    sess_idx = {d: i for i, d in enumerate(sess_list)}
    signal_days = [d for d in sess_list if start_date <= d <= end_date]

    price_map, limit_map, sec_map, sec_by_day = _index_market_tables(
        prices, limits, section, sess_list
    )

    # 按日组织因子有效值（仅保留在当日属于研究池且 ACTUAL 的有限值，按 direction 对齐）
    factor_by_day: dict[date, dict[str, float]] = {}
    if factor_panel.height > 0 and value_col in factor_panel.columns:
        sub_p = factor_panel.filter(
            (pl.col("trade_date") >= start_date) & (pl.col("trade_date") <= end_date)
        )
        for d, sym, val in sub_p.select("trade_date", "ts_code", value_col).iter_rows():
            if d not in sess_idx or val is None or not math.isfinite(val):
                continue
            di = sess_idx[d]
            sym_s = str(sym)
            p_row = price_map.get((di, sym_s))
            s_row = sec_map.get((di, sym_s))
            if (
                p_row is not None
                and p_row[0] == "ACTUAL"
                and s_row is not None
                and s_row[0] is True
            ):
                factor_by_day.setdefault(d, {})[sym_s] = float(val) * float(direction)

    # 1. 各持有期 IC / RankIC（双口径：全研究池 & 可交易子集）+ 分层收益数据收集
    ic_by_horizon: dict[str, Any] = {}
    quantile_by_horizon: dict[str, Any] = {}
    primary_ic_series: list[dict[str, Any]] = []
    primary_quantile: dict[str, Any] | None = None
    ic_decay: list[dict[str, Any]] = []
    primary_rank_ic_by_date: dict[date, float] = {}

    for h in norm_horizons:
        all_ic_s: list[tuple[int, float]] = []
        all_ric_s: list[tuple[int, float]] = []
        trd_ic_s: list[tuple[int, float]] = []
        trd_ric_s: list[tuple[int, float]] = []
        all_pairs_for_q: list[tuple[date, int, np.ndarray, np.ndarray]] = []
        trd_pairs_for_q: list[tuple[date, int, np.ndarray, np.ndarray]] = []
        not_due_days = 0
        raw_daily_records: list[tuple[date, float | None, float | None, int, int]] = []

        for d in signal_days:
            di = sess_idx[d]
            exit_idx = di + 1 + h
            if exit_idx >= len(sess_list) or sess_list[exit_idx] > as_of_date:
                not_due_days += 1
                continue
            fmap = factor_by_day.get(d)
            if not fmap:
                continue

            all_f: list[float] = []
            all_r: list[float] = []
            trd_f: list[float] = []
            trd_r: list[float] = []
            for sym, fval in fmap.items():
                ret, tradable = _forward_return_and_tradable(
                    di,
                    sym,
                    h,
                    entry_timing=entry_timing,
                    price_map=price_map,
                    limit_map=limit_map,
                    sec_map=sec_map,
                )
                if ret is None:
                    continue
                all_f.append(fval)
                all_r.append(ret)
                if tradable:
                    trd_f.append(fval)
                    trd_r.append(ret)

            min_ic_n = max(3, min_section_size)
            day_ic_trd: float | None = None
            day_ric_trd: float | None = None
            if len(all_f) >= min_ic_n:
                af_arr = np.asarray(all_f, dtype=np.float64)
                ar_arr = np.asarray(all_r, dtype=np.float64)
                ic_a = _pearson(af_arr, ar_arr)
                ric_a = _spearman(af_arr, ar_arr)
                if ic_a is not None:
                    all_ic_s.append((di, ic_a))
                if ric_a is not None:
                    all_ric_s.append((di, ric_a))
                all_pairs_for_q.append((d, di, af_arr, ar_arr))

            if len(trd_f) >= min_ic_n:
                tf_arr = np.asarray(trd_f, dtype=np.float64)
                tr_arr = np.asarray(trd_r, dtype=np.float64)
                day_ic_trd = _pearson(tf_arr, tr_arr)
                day_ric_trd = _spearman(tf_arr, tr_arr)
                if day_ic_trd is not None:
                    trd_ic_s.append((di, day_ic_trd))
                if day_ric_trd is not None:
                    trd_ric_s.append((di, day_ric_trd))
                    if h == eff_primary:
                        primary_rank_ic_by_date[d] = day_ric_trd
                trd_pairs_for_q.append((d, di, tf_arr, tr_arr))

            if h == eff_primary and (day_ic_trd is not None or day_ric_trd is not None):
                raw_daily_records.append(
                    (d, day_ic_trd, day_ric_trd, len(all_f), len(trd_f))
                )

        all_summary = {
            "valid_days": len(all_ric_s),
            "not_due_days": not_due_days,
            **_summarize_ic_series(all_ic_s, horizon=h, prefix="ic"),
            **_summarize_ic_series(all_ric_s, horizon=h, prefix="rank_ic"),
        }
        trd_summary = {
            "valid_days": len(trd_ric_s),
            "not_due_days": not_due_days,
            **_summarize_ic_series(trd_ic_s, horizon=h, prefix="ic"),
            **_summarize_ic_series(trd_ric_s, horizon=h, prefix="rank_ic"),
        }
        ic_by_horizon[str(h)] = {
            "horizon": h,
            "all_universe": all_summary,
            "tradable_subset": trd_summary,
        }
        ic_decay.append(
            {
                "horizon": h,
                "valid_days": trd_summary["valid_days"],
                "ic_mean": trd_summary["ic_mean"],
                "ic_ir": trd_summary["ic_ir"],
                "rank_ic_mean": trd_summary["rank_ic_mean"],
                "rank_ic_ir": trd_summary["rank_ic_ir"],
                "all_rank_ic_mean": all_summary["rank_ic_mean"],
            }
        )

        # 分层以可交易子集为主（更贴近实战），若可交易样本为空保留空态结构
        q_block = _compute_quantile_block(
            trd_pairs_for_q,
            quantiles=quantiles,
            horizon=h,
            min_section_size=min_section_size,
            build_curves=(h == eff_primary),
        )
        quantile_by_horizon[str(h)] = q_block
        if h == eff_primary:
            primary_quantile = q_block
            cum_ric = 0.0
            win_buf: list[float] = []
            for d, ic_v, ric_v, n_all, n_trd in raw_daily_records:
                if ric_v is not None:
                    cum_ric += ric_v
                    win_buf.append(ric_v)
                roll20 = float(np.mean(win_buf[-20:])) if len(win_buf) >= 5 else None
                primary_ic_series.append(
                    {
                        "trade_date": d.isoformat(),
                        "ic": _clean_float(ic_v),
                        "rank_ic": _clean_float(ric_v),
                        "cum_rank_ic": _clean_float(cum_ric),
                        "rolling20_rank_ic": _clean_float(roll20),
                        "all_stocks": n_all,
                        "tradable_stocks": n_trd,
                    }
                )

    # 2. 覆盖率、因子秩自相关、Top-K 换手率、风格漂移与行业集中度
    coverage_series: list[dict[str, Any]] = []
    topk_sets: list[set[str]] = []
    rank_maps_by_pos: list[dict[str, float]] = []
    style_accum: dict[str, list[float]] = defaultdict(list)
    ind_share_accum: dict[str, list[float]] = defaultdict(list)

    for d in signal_days:
        di = sess_idx[d]
        fmap = factor_by_day.get(d, {})
        sec_df = sec_by_day.get(d)
        univ_cnt = 0
        if sec_df is not None and sec_df.height > 0:
            univ_cnt = sec_df.filter(pl.col("is_research_universe").eq(True)).height
        valid_cnt = len(fmap)
        cov_ratio = (valid_cnt / univ_cnt) if univ_cnt > 0 else None
        coverage_series.append(
            {
                "trade_date": d.isoformat(),
                "valid_stocks": valid_cnt,
                "universe_stocks": univ_cnt,
                "coverage_ratio": _clean_float(cov_ratio),
            }
        )
        if valid_cnt == 0:
            topk_sets.append(set())
            rank_maps_by_pos.append({})
            continue

        ordered_syms = sorted(fmap.keys(), key=lambda s: (-fmap[s], s))
        chosen = ordered_syms[: min(top_k, len(ordered_syms))]
        topk_sets.append(set(chosen))

        # 截面秩映射供自相关计算
        arr_v = np.asarray([fmap[s] for s in ordered_syms], dtype=np.float64)
        ranks = _average_rank(arr_v)
        rank_maps_by_pos.append(
            {sym: float(r) for sym, r in zip(ordered_syms, ranks, strict=True)}
        )

        # 行业集中度（Top-K 申万 L1 占比）
        ind_counter: Counter[str] = Counter()
        for sym in chosen:
            s_row = sec_map.get((di, sym))
            ind_counter[s_row[2] if (s_row and s_row[2]) else "UNKNOWN"] += 1
        for ind_code, cnt in ind_counter.items():
            ind_share_accum[ind_code].append(cnt / len(chosen))

        # 风格漂移诊断（仅当 section 包含所需列时调用）
        if (
            sec_df is not None
            and {"circ_mv", "raw_amount", "volatility20"}.issubset(sec_df.columns)
            and valid_cnt >= 2
        ):
            sel_df = pl.DataFrame(
                {"ts_code": list(fmap.keys()), "factor_value": list(fmap.values())}
            )
            pop_df = sec_df.filter(pl.col("is_research_universe").eq(True))
            if pop_df.height >= 2:
                drift = top_k_style_drift(
                    pop_df, sel_df, top_k=min(top_k, valid_cnt), direction=1
                )
                for axis, dv in drift.items():
                    if dv is not None and math.isfinite(dv):
                        style_accum[axis].append(float(dv))

    # Top-K 换手率（1 日与 5 日）
    def _mean_turnover(step: int) -> float | None:
        turns: list[float] = []
        for i in range(step, len(topk_sets)):
            cur_s, prev_s = topk_sets[i], topk_sets[i - step]
            if cur_s and prev_s:
                overlap = len(cur_s & prev_s)
                turns.append(1.0 - overlap / len(cur_s))
        return _clean_float(float(np.mean(turns))) if turns else None

    # 因子秩自相关（Lag 1 / 5 / 10 / 20）
    autocorr: dict[str, float | None] = {}
    for lag in (1, 5, 10, 20):
        corrs: list[float] = []
        for i in range(lag, len(rank_maps_by_pos)):
            cur_m, prev_m = rank_maps_by_pos[i], rank_maps_by_pos[i - lag]
            common = cur_m.keys() & prev_m.keys()
            if len(common) >= max(3, min_section_size):
                x = np.asarray([prev_m[s] for s in common], dtype=np.float64)
                y = np.asarray([cur_m[s] for s in common], dtype=np.float64)
                c = _pearson(x, y)
                if c is not None:
                    corrs.append(c)
        autocorr[f"lag_{lag}"] = _clean_float(float(np.mean(corrs))) if corrs else None

    valid_covs = [
        row["coverage_ratio"]
        for row in coverage_series
        if row["coverage_ratio"] is not None
    ]
    top_industries = sorted(
        (
            {
                "sw_l1_code": code,
                "mean_weight": _clean_float(sum(shares) / len(topk_sets)),
                "active_days": len(shares),
            }
            for code, shares in ind_share_accum.items()
            if topk_sets
        ),
        key=lambda r: -(r["mean_weight"] or 0.0),
    )[:5]

    primary_ic_block = ic_by_horizon[str(eff_primary)]["tradable_subset"]
    return {
        "primary_horizon": eff_primary,
        "entry_timing": entry_timing,
        "quantiles": quantiles,
        "top_k": top_k,
        "summary": {
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "as_of_date": as_of_date.isoformat(),
            "signal_days": len(signal_days),
            "primary_horizon": eff_primary,
            "valid_days": primary_ic_block["valid_days"],
            "not_due_days": primary_ic_block["not_due_days"],
            "ic_mean": primary_ic_block["ic_mean"],
            "ic_ir": primary_ic_block["ic_ir"],
            "rank_ic_mean": primary_ic_block["rank_ic_mean"],
            "rank_ic_ir": primary_ic_block["rank_ic_ir"],
            "rank_ic_win_rate": primary_ic_block["rank_ic_win_rate"],
            "rank_ic_hac_tstat": primary_ic_block["rank_ic_hac_tstat"],
            "monotonicity_spearman": (
                primary_quantile["monotonicity_spearman"] if primary_quantile else None
            ),
            "long_short_mean_return": (
                primary_quantile["long_short_mean_return"] if primary_quantile else None
            ),
            "top_excess_mean_return": (
                primary_quantile["top_excess_mean_return"] if primary_quantile else None
            ),
            "mean_coverage_ratio": (
                _clean_float(float(np.mean(valid_covs))) if valid_covs else None
            ),
            "top_k_turnover_1d": _mean_turnover(1),
            "top_k_turnover_5d": _mean_turnover(5),
            "autocorr_lag_1": autocorr["lag_1"],
            "autocorr_lag_5": autocorr["lag_5"],
        },
        "ic_by_horizon": ic_by_horizon,
        "ic_decay": ic_decay,
        "primary_ic_series": primary_ic_series,
        "quantile_by_horizon": quantile_by_horizon,
        "primary_quantile": primary_quantile,
        "stability": {
            "autocorrelation": autocorr,
            "top_k_turnover_1d": _mean_turnover(1),
            "top_k_turnover_5d": _mean_turnover(5),
            "coverage_series": coverage_series,
            "style_drift_mean": {
                axis: _clean_float(float(np.mean(vals))) if vals else None
                for axis, vals in style_accum.items()
            },
            "top_industries": top_industries,
        },
        "_primary_rank_ic_by_date": {
            d.isoformat(): v for d, v in primary_rank_ic_by_date.items()
        },
    }


def compute_factor_correlation(
    *,
    factor_panels: Mapping[str, pl.DataFrame],
    factor_directions: Mapping[str, int],
    factor_names: Mapping[str, str],
    section: pl.DataFrame,
    start_date: date,
    end_date: date,
    ic_series_by_factor: Mapping[str, Mapping[str, float]] | None = None,
    min_section_size: int = FACTOR_MIN_SECTION_SIZE,
) -> dict[str, Any]:
    """计算 2-20 个因子的日均截面 Spearman 秩相关矩阵与可选 RankIC 序列相关矩阵。"""
    fids = list(factor_panels.keys())
    if not (2 <= len(fids) <= 20):
        raise ValueError("多因子相关性分析需选择 2 至 20 个因子")

    # 构建当日研究池白名单
    univ_by_day: dict[date, set[str]] = defaultdict(set)
    if section.height > 0:
        for d, sym, in_u in (
            section.filter(
                (pl.col("trade_date") >= start_date)
                & (pl.col("trade_date") <= end_date)
                & pl.col("is_research_universe").eq(True)
            )
            .select("trade_date", "ts_code", "is_research_universe")
            .iter_rows()
        ):
            if in_u:
                univ_by_day[d].add(str(sym))

    # 提取各因子每日有效映射
    day_maps: dict[str, dict[date, dict[str, float]]] = {}
    all_days: set[date] = set()
    for fid in fids:
        direction = int(factor_directions.get(fid, 1))
        f_by_day: dict[date, dict[str, float]] = {}
        df = factor_panels[fid]
        if df.height > 0:
            sub = df.filter(
                (pl.col("trade_date") >= start_date)
                & (pl.col("trade_date") <= end_date)
            )
            for d, sym, val in sub.select(
                "trade_date", "ts_code", "factor_value"
            ).iter_rows():
                if val is None or not math.isfinite(val):
                    continue
                sym_s = str(sym)
                if univ_by_day and sym_s not in univ_by_day.get(d, ()):
                    continue
                f_by_day.setdefault(d, {})[sym_s] = float(val) * float(direction)
                all_days.add(d)
        day_maps[fid] = f_by_day

    n_f = len(fids)
    rank_matrix: list[list[float | None]] = [[None] * n_f for _ in range(n_f)]
    pair_days_matrix: list[list[int]] = [[0] * n_f for _ in range(n_f)]
    high_pairs: list[dict[str, Any]] = []
    min_n = max(3, min_section_size)

    for i in range(n_f):
        rank_matrix[i][i] = 1.0
        pair_days_matrix[i][i] = len(day_maps[fids[i]])
        for j in range(i + 1, n_f):
            fa, fb = fids[i], fids[j]
            common_days = sorted(day_maps[fa].keys() & day_maps[fb].keys())
            corrs: list[float] = []
            for d in common_days:
                ma, mb = day_maps[fa][d], day_maps[fb][d]
                common_syms = sorted(ma.keys() & mb.keys())
                if len(common_syms) < min_n:
                    continue
                xa = np.asarray([ma[s] for s in common_syms], dtype=np.float64)
                xb = np.asarray([mb[s] for s in common_syms], dtype=np.float64)
                c = _spearman(xa, xb)
                if c is not None:
                    corrs.append(c)
            mean_c = _clean_float(float(np.mean(corrs))) if corrs else None
            rank_matrix[i][j] = mean_c
            rank_matrix[j][i] = mean_c
            pair_days_matrix[i][j] = len(corrs)
            pair_days_matrix[j][i] = len(corrs)
            if mean_c is not None and abs(mean_c) >= 0.60:
                high_pairs.append(
                    {
                        "factor_a": fa,
                        "factor_b": fb,
                        "rank_corr": mean_c,
                        "valid_days": len(corrs),
                    }
                )

    high_pairs.sort(key=lambda r: -abs(r["rank_corr"]))

    ic_matrix: list[list[float | None]] | None = None
    if ic_series_by_factor:
        ic_matrix = [[None] * n_f for _ in range(n_f)]
        for i in range(n_f):
            ic_matrix[i][i] = 1.0
            for j in range(i + 1, n_f):
                sa = ic_series_by_factor.get(fids[i], {})
                sb = ic_series_by_factor.get(fids[j], {})
                common_d = sorted(sa.keys() & sb.keys())
                if len(common_d) >= 3:
                    xa = np.asarray([sa[d] for d in common_d], dtype=np.float64)
                    xb = np.asarray([sb[d] for d in common_d], dtype=np.float64)
                    c = _pearson(xa, xb)
                    ic_matrix[i][j] = c
                    ic_matrix[j][i] = c

    return {
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "factor_ids": fids,
        "factor_names": [factor_names.get(fid, fid) for fid in fids],
        "rank_corr_matrix": rank_matrix,
        "pair_valid_days": pair_days_matrix,
        "ic_corr_matrix": ic_matrix,
        "high_corr_pairs": high_pairs,
    }


__all__ = ["analyze_factor_panel", "compute_factor_correlation"]
