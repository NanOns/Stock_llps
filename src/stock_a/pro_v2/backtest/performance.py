"""机构级组合回测绩效评估、风险归因与多方案 A/B 对齐对比引擎（纯函数，零 I/O）。

设计契约：
1. 统一服务于 PORTFOLIO_SIM 与 Phase 6 实战策略回测引擎，绝不维护两套并行绩效公式；
2. 全部统计量（CAGR / MDD / 水下期 / Sharpe / Sortino / Calmar / Alpha / Beta / IR / 换手 /
   胜率 / 盈亏比 / 利润因子 / 月度收益热力图 / 行业与退出原因归因）均有明确闭合数学定义；
3. 除零、样本不足（如 <2 日算波动率、零回撤算 Calmar、无亏损算盈亏比）一律诚实返回 None，
   严禁输出 NaN/Infinity 或伪造默认值。
"""

from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import date
from decimal import Decimal
from typing import Any

import numpy as np

from stock_a.pro_v2.compute.thresholds import (
    PERF_DEFAULT_RISK_FREE_RATE,
    PERF_SHORT_WINDOW_MIN_SESSIONS,
    PERF_TRADING_DAYS_PER_YEAR,
    PERF_VARIANCE_EPSILON,
)


def _to_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        val = float(value)
    else:
        try:
            val = float(value)
        except (TypeError, ValueError):
            return None
    return val if math.isfinite(val) else None


def _to_date(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        return date.fromisoformat(value[:10])
    raise ValueError(f"无法解析日期值：{value!r}")


def _get_field(obj: Any, name: str, default: Any = None) -> Any:
    if isinstance(obj, Mapping):
        return obj.get(name, default)
    return getattr(obj, name, default)


def _clean_metric(value: float | None) -> float | None:
    if value is None or not math.isfinite(value):
        return None
    return float(value)


def _compute_drawdown_profile(
    dates: Sequence[date],
    equities: Sequence[float],
    initial_cash: float,
) -> tuple[list[float], dict[str, Any]]:
    """计算日频水下回撤序列、最大回撤（含期初本金锚点）、峰/谷/修复日及最长水下期。"""
    running_peak = initial_cash
    running_peak_date: date | None = None
    running_peak_from_initial = True

    drawdowns: list[float] = []
    max_dd = 0.0
    mdd_peak_val = initial_cash
    mdd_peak_date: date | None = None
    mdd_peak_from_initial = True
    mdd_trough_date: date | None = None
    mdd_trough_idx: int | None = None

    underwater_streak = 0
    max_underwater_days = 0

    for idx, (day, eq) in enumerate(zip(dates, equities, strict=True)):
        if eq >= running_peak - PERF_VARIANCE_EPSILON:
            running_peak = eq
            running_peak_date = day
            running_peak_from_initial = False
            dd = 0.0
            underwater_streak = 0
        else:
            dd = (eq / running_peak - 1.0) if running_peak > 0 else -1.0
            underwater_streak += 1
            if underwater_streak > max_underwater_days:
                max_underwater_days = underwater_streak
        drawdowns.append(dd)
        if dd < max_dd - PERF_VARIANCE_EPSILON:
            max_dd = dd
            mdd_peak_val = running_peak
            mdd_peak_date = running_peak_date
            mdd_peak_from_initial = running_peak_from_initial
            mdd_trough_date = day
            mdd_trough_idx = idx

    recovery_date: date | None = None
    recovery_trading_days: int | None = None
    if mdd_trough_idx is not None:
        for j in range(mdd_trough_idx + 1, len(equities)):
            if equities[j] >= mdd_peak_val - PERF_VARIANCE_EPSILON:
                recovery_date = dates[j]
                recovery_trading_days = j - mdd_trough_idx
                break

    return drawdowns, {
        "max_drawdown": _clean_metric(max_dd),
        "mdd_peak_date": (
            mdd_peak_date.isoformat() if mdd_peak_date is not None else None
        ),
        "mdd_peak_from_initial": mdd_peak_from_initial
        if mdd_trough_idx is not None
        else False,
        "mdd_trough_date": (
            mdd_trough_date.isoformat() if mdd_trough_date is not None else None
        ),
        "mdd_recovery_date": (
            recovery_date.isoformat() if recovery_date is not None else None
        ),
        "mdd_recovery_trading_days": recovery_trading_days,
        "max_underwater_days": max_underwater_days,
    }


def _compute_benchmark_metrics(
    dates: Sequence[date],
    strategy_returns: np.ndarray,
    navs: Sequence[float],
    benchmark_series: Mapping[date, float] | None,
    *,
    prev_benchmark_close: float | None,
    rf_daily: float,
    trading_days_per_year: int,
) -> tuple[list[float | None], list[float | None], list[float | None], dict[str, Any]]:
    """对齐日频基准净值序列并计算超额收益、Tracking Error、IR、CAPM Beta 与 Alpha。"""
    n = len(dates)
    if not benchmark_series or n == 0:
        empty = [None] * n
        return (
            empty,
            empty,
            empty,
            {
                "available": False,
                "aligned_days": 0,
                "benchmark_total_return": None,
                "benchmark_cagr": None,
                "excess_total_return": None,
                "excess_cagr": None,
                "tracking_error": None,
                "information_ratio": None,
                "beta": None,
                "alpha": None,
            },
        )

    bench_prices: list[float | None] = []
    for day in dates:
        val = _to_float(benchmark_series.get(day))
        bench_prices.append(val if val is not None and val > 0 else None)

    first_valid_idx = next(
        (i for i, p in enumerate(bench_prices) if p is not None), None
    )
    if first_valid_idx is None:
        empty = [None] * n
        return (
            empty,
            empty,
            empty,
            {
                "available": False,
                "aligned_days": 0,
                "benchmark_total_return": None,
                "benchmark_cagr": None,
                "excess_total_return": None,
                "excess_cagr": None,
                "tracking_error": None,
                "information_ratio": None,
                "beta": None,
                "alpha": None,
            },
        )

    anchor_price = (
        prev_benchmark_close
        if (
            first_valid_idx == 0
            and prev_benchmark_close is not None
            and math.isfinite(prev_benchmark_close)
            and prev_benchmark_close > 0
        )
        else bench_prices[first_valid_idx]
    )
    assert anchor_price is not None and anchor_price > 0

    bench_navs: list[float | None] = [None] * n
    excess_returns: list[float | None] = [None] * n
    relative_navs: list[float | None] = [None] * n

    paired_r: list[float] = []
    paired_b: list[float] = []
    bench_daily_by_idx: dict[int, float] = {}

    prev_p: float | None = (
        prev_benchmark_close
        if (
            first_valid_idx == 0
            and prev_benchmark_close is not None
            and math.isfinite(prev_benchmark_close)
            and prev_benchmark_close > 0
        )
        else None
    )
    last_bench_nav: float | None = None
    valid_count = 0

    for i, p in enumerate(bench_prices):
        if p is None:
            continue
        valid_count += 1
        b_nav = p / anchor_price
        bench_navs[i] = b_nav
        last_bench_nav = b_nav
        excess_returns[i] = navs[i] - b_nav
        relative_navs[i] = navs[i] / b_nav if b_nav > 0 else None
        if prev_p is not None and prev_p > 0:
            b_ret = p / prev_p - 1.0
            bench_daily_by_idx[i] = b_ret
            paired_r.append(float(strategy_returns[i]))
            paired_b.append(b_ret)
        prev_p = p

    bench_total = (last_bench_nav - 1.0) if last_bench_nav is not None else None
    strat_total = navs[-1] - 1.0
    excess_total = (strat_total - bench_total) if bench_total is not None else None
    bench_cagr = (
        (last_bench_nav ** (trading_days_per_year / valid_count) - 1.0)
        if last_bench_nav is not None and last_bench_nav > 0 and valid_count >= 1
        else None
    )
    strat_cagr = (
        (navs[-1] ** (trading_days_per_year / n) - 1.0)
        if navs[-1] > 0 and n >= 1
        else (-1.0 if n >= 1 else None)
    )
    excess_cagr = (
        (strat_cagr - bench_cagr)
        if strat_cagr is not None and bench_cagr is not None
        else None
    )

    tracking_error: float | None = None
    information_ratio: float | None = None
    beta: float | None = None
    alpha: float | None = None

    if len(paired_r) >= 2:
        r_arr = np.asarray(paired_r, dtype=np.float64)
        b_arr = np.asarray(paired_b, dtype=np.float64)
        ex_arr = r_arr - b_arr
        ex_std = float(np.std(ex_arr, ddof=1))
        te = ex_std * math.sqrt(trading_days_per_year)
        if te > PERF_VARIANCE_EPSILON:
            tracking_error = te
            information_ratio = float(np.mean(ex_arr)) * trading_days_per_year / te
        var_b = float(np.var(b_arr, ddof=1))
        if var_b > PERF_VARIANCE_EPSILON:
            cov_rb = float(np.cov(r_arr, b_arr, ddof=1)[0, 1])
            beta = cov_rb / var_b
            alpha = (
                float(np.mean(r_arr))
                - rf_daily
                - beta * (float(np.mean(b_arr)) - rf_daily)
            ) * trading_days_per_year

    return (
        bench_navs,
        excess_returns,
        relative_navs,
        {
            "available": True,
            "aligned_days": valid_count,
            "paired_return_days": len(paired_r),
            "benchmark_total_return": _clean_metric(bench_total),
            "benchmark_cagr": _clean_metric(bench_cagr),
            "excess_total_return": _clean_metric(excess_total),
            "excess_cagr": _clean_metric(excess_cagr),
            "tracking_error": _clean_metric(tracking_error),
            "information_ratio": _clean_metric(information_ratio),
            "beta": _clean_metric(beta),
            "alpha": _clean_metric(alpha),
            "_bench_daily_by_idx": bench_daily_by_idx,
        },
    )


def _compute_monthly_returns(
    dates: Sequence[date],
    strategy_returns: np.ndarray,
    bench_daily_by_idx: Mapping[int, float],
) -> list[dict[str, Any]]:
    """按年/月聚合复利收益率矩阵（含各月及全年基准对照与超额）。"""
    by_year_month: dict[int, dict[int, list[float]]] = defaultdict(
        lambda: defaultdict(list)
    )
    bench_by_year_month: dict[int, dict[int, list[float]]] = defaultdict(
        lambda: defaultdict(list)
    )
    for i, day in enumerate(dates):
        by_year_month[day.year][day.month].append(float(strategy_returns[i]))
        if i in bench_daily_by_idx:
            bench_by_year_month[day.year][day.month].append(bench_daily_by_idx[i])

    def _compound(vals: Sequence[float]) -> float | None:
        if not vals:
            return None
        acc = 1.0
        for v in vals:
            acc *= 1.0 + v
        return _clean_metric(acc - 1.0)

    rows: list[dict[str, Any]] = []
    for year in sorted(by_year_month):
        months_map: dict[str, float | None] = {}
        bench_months_map: dict[str, float | None] = {}
        year_rets: list[float] = []
        year_bench_rets: list[float] = []
        for month in range(1, 13):
            m_vals = by_year_month[year].get(month, [])
            b_vals = bench_by_year_month[year].get(month, [])
            m_ret = _compound(m_vals)
            b_ret = _compound(b_vals)
            months_map[str(month)] = m_ret
            bench_months_map[str(month)] = b_ret
            year_rets.extend(m_vals)
            year_bench_rets.extend(b_vals)
        y_ret = _compound(year_rets)
        yb_ret = _compound(year_bench_rets)
        rows.append(
            {
                "year": year,
                "months": months_map,
                "benchmark_months": bench_months_map,
                "year_return": y_ret,
                "benchmark_year_return": yb_ret,
                "excess_year_return": (
                    _clean_metric(y_ret - yb_ret)
                    if y_ret is not None and yb_ret is not None
                    else None
                ),
            }
        )
    return rows


def _aggregate_group_attribution(
    items: Sequence[tuple[str, float, float]],
    *,
    key_name: str,
) -> list[dict[str, Any]]:
    """按行业或退出原因聚合已结清交易（笔数、胜率、均收益、累计净盈亏元）。"""
    buckets: dict[str, list[tuple[float, float]]] = defaultdict(list)
    for label, net_ret, pnl_yuan in items:
        buckets[label].append((net_ret, pnl_yuan))
    rows: list[dict[str, Any]] = []
    for label, pairs in buckets.items():
        count = len(pairs)
        wins = sum(1 for r, _ in pairs if r > 0)
        total_pnl = sum(p for _, p in pairs)
        mean_ret = sum(r for r, _ in pairs) / count
        rows.append(
            {
                key_name: label,
                "trades": count,
                "win_trades": wins,
                "win_rate": _clean_metric(wins / count),
                "mean_return": _clean_metric(mean_ret),
                "total_pnl_yuan": _clean_metric(total_pnl),
            }
        )
    rows.sort(
        key=lambda row: (-(row["total_pnl_yuan"] or 0.0), -row["trades"], row[key_name])
    )
    return rows


def compute_portfolio_performance(
    *,
    initial_cash: float,
    days: Sequence[Any],
    executions: Sequence[Any],
    positions: Sequence[Any],
    benchmark_series: Mapping[date, float] | None = None,
    prev_benchmark_close: float | None = None,
    benchmark_code: str | None = None,
    benchmark_name: str | None = None,
    industry_by_lot: Mapping[int, str] | None = None,
    industry_by_symbol_date: Mapping[tuple[date, str], str] | None = None,
    exit_reason_by_lot: Mapping[int, str] | None = None,
    sessions: Sequence[date] | None = None,
    risk_free_rate: float = PERF_DEFAULT_RISK_FREE_RATE,
    trading_days_per_year: int = PERF_TRADING_DAYS_PER_YEAR,
) -> dict[str, Any]:
    """计算完整机构级回测绩效指标、日频对齐曲线、月度热力图与行业/退出归因。"""
    if not math.isfinite(initial_cash) or initial_cash <= 0:
        raise ValueError("initial_cash 必须为正有限实数")
    if trading_days_per_year <= 0:
        raise ValueError("trading_days_per_year 必须为正整数")
    if not math.isfinite(risk_free_rate) or risk_free_rate <= -1.0:
        raise ValueError("risk_free_rate 必须为大于 -1 的有限实数")

    parsed_days: list[tuple[date, float, float, float, int, str]] = []
    prev_day: date | None = None
    for row in days:
        d = _to_date(_get_field(row, "trade_date"))
        eq = _to_float(_get_field(row, "equity"))
        cash = _to_float(_get_field(row, "available_cash")) or 0.0
        recv = _to_float(_get_field(row, "receivable_cash_dividend")) or 0.0
        occ = int(_get_field(row, "occupied_positions") or 0)
        mstate = str(_get_field(row, "mark_state") or "ACTUAL")
        if d is None or eq is None:
            raise ValueError("日频净值记录缺少合法 trade_date 或 equity")
        if prev_day is not None and d <= prev_day:
            raise ValueError("日频净值记录必须按 trade_date 严格升序且不可重复")
        prev_day = d
        parsed_days.append((d, eq, cash, recv, occ, mstate))

    n = len(parsed_days)
    rf_daily = (1.0 + risk_free_rate) ** (1.0 / trading_days_per_year) - 1.0

    # 汇总每笔 lot 的真实净现金流（含买卖佣金、滑点与印花税）及总双边成交额
    lot_exec_cash: dict[int, float] = defaultdict(float)
    total_gross_turnover = 0.0
    buy_gross = 0.0
    sell_gross = 0.0
    for ex in executions:
        lot_id = int(_get_field(ex, "lot_id"))
        gross = abs(_to_float(_get_field(ex, "gross")) or 0.0)
        side = str(_get_field(ex, "side") or "").upper()
        total_gross_turnover += gross
        if side == "BUY":
            buy_gross += gross
        elif side == "SELL":
            sell_gross += gross
        net_cash_val = _to_float(_get_field(ex, "net_cash"))
        if net_cash_val is None:
            comm = _to_float(_get_field(ex, "commission")) or 0.0
            slip = _to_float(_get_field(ex, "slippage")) or 0.0
            stamp = _to_float(_get_field(ex, "stamp_duty")) or 0.0
            signed_gross = gross if side == "SELL" else -gross
            net_cash_val = signed_gross - comm - slip - stamp
        lot_exec_cash[lot_id] += net_cash_val

    session_idx = {d: i for i, d in enumerate(sessions)} if sessions else {}
    closed_returns: list[float] = []
    closed_pnls: list[float] = []
    holding_days_list: list[int] = []
    industry_items: list[tuple[str, float, float]] = []
    exit_items: list[tuple[str, float, float]] = []

    for pos in positions:
        net_ret = _to_float(_get_field(pos, "net_return"))
        if net_ret is None:
            continue
        lot_id = int(_get_field(pos, "lot_id"))
        div_cash = _to_float(_get_field(pos, "dividend_cash")) or 0.0
        pnl_yuan = lot_exec_cash.get(lot_id, 0.0) + div_cash
        closed_returns.append(net_ret)
        closed_pnls.append(pnl_yuan)

        buy_d = _to_date(_get_field(pos, "buy_date"))
        mat_d = _to_date(_get_field(pos, "label_mature_date"))
        if buy_d is not None and mat_d is not None:
            if buy_d in session_idx and mat_d in session_idx:
                holding_days_list.append(
                    max(0, session_idx[mat_d] - session_idx[buy_d])
                )
            else:
                holding_days_list.append(max(0, (mat_d - buy_d).days))

        ind = None
        if industry_by_lot and lot_id in industry_by_lot:
            ind = industry_by_lot[lot_id]
        elif industry_by_symbol_date:
            dec_d = _to_date(_get_field(pos, "decision_date"))
            sym = str(_get_field(pos, "ts_code") or "")
            if dec_d is not None:
                ind = industry_by_symbol_date.get((dec_d, sym))
        ind_label = str(ind).strip() if ind else "UNKNOWN"
        industry_items.append((ind_label, net_ret, pnl_yuan))

        ex_reason = None
        if exit_reason_by_lot and lot_id in exit_reason_by_lot:
            ex_reason = exit_reason_by_lot[lot_id]
        else:
            ex_reason = _get_field(pos, "exit_reason") or _get_field(pos, "outcome")
        exit_items.append((str(ex_reason or "UNKNOWN"), net_ret, pnl_yuan))

    closed_count = len(closed_returns)
    win_rets = [r for r in closed_returns if r > 0]
    loss_rets = [r for r in closed_returns if r < 0]
    flat_count = closed_count - len(win_rets) - len(loss_rets)
    win_rate = (len(win_rets) / closed_count) if closed_count > 0 else None
    avg_win = (sum(win_rets) / len(win_rets)) if win_rets else None
    avg_loss = (sum(loss_rets) / len(loss_rets)) if loss_rets else None
    payoff_ratio = (
        avg_win / abs(avg_loss)
        if avg_win is not None
        and avg_loss is not None
        and abs(avg_loss) > PERF_VARIANCE_EPSILON
        else None
    )
    gross_profit_yuan = sum(p for p in closed_pnls if p > 0)
    gross_loss_yuan = abs(sum(p for p in closed_pnls if p < 0))
    profit_factor = (
        gross_profit_yuan / gross_loss_yuan
        if gross_profit_yuan > 0 and gross_loss_yuan > PERF_VARIANCE_EPSILON
        else None
    )
    expectancy = (sum(closed_returns) / closed_count) if closed_count > 0 else None
    avg_holding_days = (
        sum(holding_days_list) / len(holding_days_list) if holding_days_list else None
    )

    max_consec_wins = 0
    max_consec_losses = 0
    cur_w = 0
    cur_l = 0
    for r in closed_returns:
        if r > 0:
            cur_w += 1
            cur_l = 0
            max_consec_wins = max(max_consec_wins, cur_w)
        elif r < 0:
            cur_l += 1
            cur_w = 0
            max_consec_losses = max(max_consec_losses, cur_l)
        else:
            cur_w = 0
            cur_l = 0

    trade_stats = {
        "closed_trades": closed_count,
        "win_trades": len(win_rets),
        "loss_trades": len(loss_rets),
        "flat_trades": flat_count,
        "win_rate": _clean_metric(win_rate),
        "avg_win_return": _clean_metric(avg_win),
        "avg_loss_return": _clean_metric(avg_loss),
        "payoff_ratio": _clean_metric(payoff_ratio),
        "profit_factor": _clean_metric(profit_factor),
        "expectancy": _clean_metric(expectancy),
        "gross_profit_yuan": _clean_metric(gross_profit_yuan),
        "gross_loss_yuan": _clean_metric(gross_loss_yuan),
        "net_closed_pnl_yuan": _clean_metric(sum(closed_pnls)),
        "max_consecutive_wins": max_consec_wins,
        "max_consecutive_losses": max_consec_losses,
        "avg_holding_days": _clean_metric(avg_holding_days),
    }

    if n == 0:
        return {
            "summary": {
                "trading_days": 0,
                "initial_cash": initial_cash,
                "final_equity": initial_cash,
                "total_return": None,
                "cagr": None,
                "annual_volatility": None,
                "downside_volatility": None,
                "sharpe": None,
                "sortino": None,
                "calmar": None,
                "max_drawdown": None,
                "mdd_peak_date": None,
                "mdd_peak_from_initial": False,
                "mdd_trough_date": None,
                "mdd_recovery_date": None,
                "mdd_recovery_trading_days": None,
                "max_underwater_days": 0,
                "avg_exposure_ratio": None,
                "max_exposure_ratio": None,
                "annualized_turnover": None,
                "annualized_one_way_turnover": None,
                "total_gross_turnover_yuan": _clean_metric(total_gross_turnover),
                "risk_free_rate": risk_free_rate,
                "trading_days_per_year": trading_days_per_year,
                "annualization_short_window_warning": True,
                "benchmark_code": benchmark_code,
                "benchmark_name": benchmark_name,
                "benchmark_total_return": None,
                "benchmark_cagr": None,
                "excess_total_return": None,
                "excess_cagr": None,
                "tracking_error": None,
                "information_ratio": None,
                "beta": None,
                "alpha": None,
                **trade_stats,
            },
            "equity_curve": [],
            "monthly_returns": [],
            "industry_attribution": _aggregate_group_attribution(
                industry_items, key_name="sw_l1_code"
            ),
            "exit_reason_attribution": _aggregate_group_attribution(
                exit_items, key_name="exit_reason"
            ),
        }

    dates = [row[0] for row in parsed_days]
    equities = [row[1] for row in parsed_days]
    navs = [eq / initial_cash for eq in equities]

    daily_rets = np.zeros(n, dtype=np.float64)
    exposures: list[float] = []
    for i, (_, eq, cash, recv, _, _) in enumerate(parsed_days):
        prev_eq = initial_cash if i == 0 else equities[i - 1]
        daily_rets[i] = (eq / prev_eq - 1.0) if prev_eq > 0 else 0.0
        stock_val = max(0.0, eq - cash - recv)
        exposures.append(stock_val / eq if eq > 0 else 0.0)

    final_equity = equities[-1]
    total_return = final_equity / initial_cash - 1.0
    cagr = (
        (final_equity / initial_cash) ** (trading_days_per_year / n) - 1.0
        if final_equity > 0
        else -1.0
    )

    drawdowns, dd_meta = _compute_drawdown_profile(dates, equities, initial_cash)
    max_dd = dd_meta["max_drawdown"]

    annual_vol: float | None = None
    downside_vol: float | None = None
    sharpe: float | None = None
    sortino: float | None = None
    if n >= 2:
        mean_r = float(np.mean(daily_rets))
        std_r = float(np.std(daily_rets, ddof=1))
        ann_v = std_r * math.sqrt(trading_days_per_year)
        annual_vol = _clean_metric(ann_v)
        if ann_v > PERF_VARIANCE_EPSILON:
            sharpe = _clean_metric(
                ((mean_r - rf_daily) * trading_days_per_year) / ann_v
            )
        down_diff = np.minimum(0.0, daily_rets - rf_daily)
        down_v = math.sqrt(float(np.mean(down_diff * down_diff))) * math.sqrt(
            trading_days_per_year
        )
        downside_vol = _clean_metric(down_v)
        if down_v > PERF_VARIANCE_EPSILON:
            sortino = _clean_metric(
                ((mean_r - rf_daily) * trading_days_per_year) / down_v
            )

    calmar = (
        _clean_metric(cagr / abs(max_dd))
        if cagr is not None and max_dd is not None and max_dd < -PERF_VARIANCE_EPSILON
        else None
    )

    mean_equity = sum(equities) / n
    annualized_turnover = (
        (total_gross_turnover / mean_equity) * (trading_days_per_year / n)
        if mean_equity > PERF_VARIANCE_EPSILON
        else None
    )

    bench_navs, excess_returns, relative_navs, bench_meta = _compute_benchmark_metrics(
        dates,
        daily_rets,
        navs,
        benchmark_series,
        prev_benchmark_close=prev_benchmark_close,
        rf_daily=rf_daily,
        trading_days_per_year=trading_days_per_year,
    )
    bench_daily_by_idx = bench_meta.pop("_bench_daily_by_idx", {})

    equity_curve = [
        {
            "trade_date": dates[i].isoformat(),
            "equity": _clean_metric(equities[i]),
            "available_cash": _clean_metric(parsed_days[i][2]),
            "receivable_cash_dividend": _clean_metric(parsed_days[i][3]),
            "occupied_positions": parsed_days[i][4],
            "mark_state": parsed_days[i][5],
            "nav": _clean_metric(navs[i]),
            "daily_return": _clean_metric(float(daily_rets[i])),
            "drawdown": _clean_metric(drawdowns[i]),
            "exposure_ratio": _clean_metric(exposures[i]),
            "benchmark_nav": _clean_metric(bench_navs[i]),
            "excess_return": _clean_metric(excess_returns[i]),
            "relative_nav": _clean_metric(relative_navs[i]),
        }
        for i in range(n)
    ]

    summary = {
        "trading_days": n,
        "start_date": dates[0].isoformat(),
        "end_date": dates[-1].isoformat(),
        "initial_cash": _clean_metric(initial_cash),
        "final_equity": _clean_metric(final_equity),
        "total_return": _clean_metric(total_return),
        "cagr": _clean_metric(cagr),
        "annual_volatility": annual_vol,
        "downside_volatility": downside_vol,
        "sharpe": sharpe,
        "sortino": sortino,
        "calmar": calmar,
        **dd_meta,
        "avg_exposure_ratio": _clean_metric(sum(exposures) / n),
        "max_exposure_ratio": _clean_metric(max(exposures)),
        "annualized_turnover": _clean_metric(annualized_turnover),
        "annualized_one_way_turnover": (
            _clean_metric(annualized_turnover / 2.0)
            if annualized_turnover is not None
            else None
        ),
        "total_gross_turnover_yuan": _clean_metric(total_gross_turnover),
        "buy_gross_yuan": _clean_metric(buy_gross),
        "sell_gross_yuan": _clean_metric(sell_gross),
        "risk_free_rate": risk_free_rate,
        "trading_days_per_year": trading_days_per_year,
        "annualization_short_window_warning": n < PERF_SHORT_WINDOW_MIN_SESSIONS,
        "benchmark_code": benchmark_code,
        "benchmark_name": benchmark_name,
        **bench_meta,
        **trade_stats,
    }

    return {
        "summary": summary,
        "equity_curve": equity_curve,
        "monthly_returns": _compute_monthly_returns(
            dates, daily_rets, bench_daily_by_idx
        ),
        "industry_attribution": _aggregate_group_attribution(
            industry_items, key_name="sw_l1_code"
        ),
        "exit_reason_attribution": _aggregate_group_attribution(
            exit_items, key_name="exit_reason"
        ),
    }


def compare_equity_curves(
    items: Sequence[Mapping[str, Any]],
    *,
    risk_free_rate: float = PERF_DEFAULT_RISK_FREE_RATE,
    trading_days_per_year: int = PERF_TRADING_DAYS_PER_YEAR,
) -> dict[str, Any]:
    """将 2-5 条历史回测曲线对齐至共同交易日交集，统一归一化为 1.0 并输出并排 KPI 对比。"""
    if len(items) < 2:
        raise ValueError("多方案 A/B 对比至少需要 2 条回测记录")

    parsed: list[tuple[Mapping[str, Any], dict[date, float]]] = []
    common: set[date] | None = None
    for item in items:
        curve = item.get("equity_curve") or []
        nav_by_date: dict[date, float] = {}
        for point in curve:
            d = _to_date(point.get("trade_date"))
            nav = _to_float(point.get("nav"))
            if d is not None and nav is not None and nav > 0:
                nav_by_date[d] = nav
        if not nav_by_date:
            raise ValueError(f"任务 {item.get('job_id')} 缺少可对比的日频净值曲线")
        parsed.append((item, nav_by_date))
        keys = set(nav_by_date.keys())
        common = keys if common is None else (common & keys)

    common_dates = sorted(common or ())
    if not common_dates:
        return {
            "common_start_date": None,
            "common_end_date": None,
            "common_trading_days": 0,
            "dates": [],
            "series": [],
            "metrics_table": [],
        }

    rf_daily = (1.0 + risk_free_rate) ** (1.0 / trading_days_per_year) - 1.0
    series_out: list[dict[str, Any]] = []
    metrics_table: list[dict[str, Any]] = []

    for item, nav_by_date in parsed:
        base_nav = nav_by_date[common_dates[0]]
        rebased = [nav_by_date[d] / base_nav for d in common_dates]
        drawdowns, dd_meta = _compute_drawdown_profile(common_dates, rebased, 1.0)
        period_ret = rebased[-1] - 1.0
        n = len(rebased)
        intervals = n - 1
        period_cagr = (
            (rebased[-1] ** (trading_days_per_year / intervals) - 1.0)
            if intervals >= 1 and rebased[-1] > 0
            else (-1.0 if intervals >= 1 else None)
        )
        period_sharpe: float | None = None
        period_vol: float | None = None
        if n >= 2:
            rets = np.array(
                [rebased[i] / rebased[i - 1] - 1.0 for i in range(1, n)],
                dtype=np.float64,
            )
            if rets.size >= 2:
                std_r = float(np.std(rets, ddof=1))
                ann_v = std_r * math.sqrt(trading_days_per_year)
                period_vol = _clean_metric(ann_v)
                if ann_v > PERF_VARIANCE_EPSILON:
                    period_sharpe = _clean_metric(
                        ((float(np.mean(rets)) - rf_daily) * trading_days_per_year)
                        / ann_v
                    )
        period_mdd = dd_meta["max_drawdown"]
        period_calmar = (
            _clean_metric(period_cagr / abs(period_mdd))
            if period_cagr is not None
            and period_mdd is not None
            and period_mdd < -PERF_VARIANCE_EPSILON
            else None
        )

        orig_summary = item.get("summary") or {}
        series_out.append(
            {
                "job_id": str(item.get("job_id")),
                "title": str(item.get("title") or item.get("job_id")),
                "rebased_nav": [_clean_metric(v) for v in rebased],
                "drawdown": [_clean_metric(v) for v in drawdowns],
            }
        )
        metrics_table.append(
            {
                "job_id": str(item.get("job_id")),
                "title": str(item.get("title") or item.get("job_id")),
                "job_type": item.get("job_type"),
                "decision_at": item.get("decision_at"),
                "common_total_return": _clean_metric(period_ret),
                "common_cagr": _clean_metric(period_cagr),
                "common_max_drawdown": period_mdd,
                "common_annual_volatility": period_vol,
                "common_sharpe": period_sharpe,
                "common_calmar": period_calmar,
                "full_total_return": orig_summary.get("total_return"),
                "full_sharpe": orig_summary.get("sharpe"),
                "full_max_drawdown": orig_summary.get("max_drawdown"),
                "full_win_rate": orig_summary.get("win_rate"),
                "full_payoff_ratio": orig_summary.get("payoff_ratio"),
                "full_annualized_turnover": orig_summary.get("annualized_turnover"),
                "full_closed_trades": orig_summary.get("closed_trades"),
            }
        )

    return {
        "common_start_date": common_dates[0].isoformat(),
        "common_end_date": common_dates[-1].isoformat(),
        "common_trading_days": len(common_dates),
        "dates": [d.isoformat() for d in common_dates],
        "series": series_out,
        "metrics_table": metrics_table,
    }


__all__ = ["compare_equity_curves", "compute_portfolio_performance"]
