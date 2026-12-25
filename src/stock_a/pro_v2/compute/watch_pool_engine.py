"""Pro V2 观察池持续跟踪纯计算引擎（工作项 26，零 PG I/O）。

职责：
1. 按官方交易日历与静态后复权收盘价精确计算每日观察收益轨迹：
   - holding_sessions（[entry_date, T] 开市日数减 1）
   - cum_return_hfq / max_gain_hfq / max_drawdown_hfq（收盘最大回撤）
   - excess_return_hs300（相对沪深 300 同窗超额）
   - 手工缺价待定观察严格禁算伪收益（全置 None）
   - 观察收益与交易仿真净收益严格分列
2. 策略退出判定：MANUAL 来源永不自动退出；晚到数据绝不倒改原入池理由与入池价。
3. 历史查看严格截断（project_watch_record_as_of）：
   - entry_date > as_of_date 不可见；
   - exit_date > as_of_date 隐藏未来退出日与退出理由，还原为 ACTIVE 视图；
   - 笔记严格过滤 note_date <= as_of_date；
   - 跟踪轨迹严格过滤 trade_date <= as_of_date。
"""

from __future__ import annotations

import math
from datetime import date
from typing import Any

VALID_ENTRY_SOURCES: frozenset[str] = frozenset(
    {"SYSTEM_SCREEN", "FACTOR_SIGNAL", "AGY_V4", "ASTRA_V4", "MANUAL"}
)
VALID_STRATEGY_TRACKS: frozenset[str] = frozenset(
    {"D2_SHORT_MID", "LONG_ACCUM_S1_S4", "MANUAL_TRACK"}
)
VALID_WATCH_STATUSES: frozenset[str] = frozenset({"ACTIVE", "EXITED", "UNDONE"})
D2_AUTO_EXIT_STATES: frozenset[str] = frozenset({"EXITED", "INVALIDATED", "TERMINATED"})


def _valid_pos_price(v: Any) -> float | None:
    if v is None:
        return None
    try:
        fv = float(v)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(fv) or fv <= 0.0:
        return None
    return fv


def _safe_finite(v: Any) -> float | None:
    if v is None:
        return None
    try:
        fv = float(v)
    except (TypeError, ValueError):
        return None
    return fv if math.isfinite(fv) else None


def evaluate_auto_exit_decision(
    *,
    entry_source: str,
    strategy_track: str,
    episode_id: str | None,
    current_d2_state: str | None,
    trade_date: date,
) -> tuple[bool, str | None]:
    """判断系统策略观察记录是否触发自动退出（MANUAL 与无锚记录永不自动退出）。"""
    if entry_source == "MANUAL" or strategy_track == "MANUAL_TRACK" or not episode_id:
        return False, None
    st = str(current_d2_state or "").strip().upper()
    if st in D2_AUTO_EXIT_STATES:
        return True, f"系统 D2 周期于 {trade_date.isoformat()} 进入终态 {st}"
    return False, None


def compute_watch_daily_track_series(
    *,
    watch_record: dict[str, Any],
    open_trade_dates: list[date],
    price_rows_by_date: dict[date, dict[str, Any]],
    cs_rows_by_date: dict[date, dict[str, Any]],
    hs300_close_by_date: dict[date, float],
    as_of_date: date,
) -> list[dict[str, Any]]:
    """计算单笔观察记录在 [entry_date, effective_end] 间的逐日观察跟踪明细。"""
    status = str(watch_record.get("watch_status") or "ACTIVE").upper()
    if status == "UNDONE":
        return []

    watch_id = int(watch_record["watch_id"])
    entry_date: date = watch_record["entry_date"]
    if entry_date > as_of_date:
        return []

    exit_date: date | None = watch_record.get("exit_date")
    effective_end = as_of_date
    if status == "EXITED" and exit_date is not None and exit_date < effective_end:
        effective_end = exit_date

    entry_hfq = _valid_pos_price(watch_record.get("entry_hfq_close"))
    entry_source = str(watch_record.get("entry_source") or "MANUAL").upper()
    strategy_track = str(watch_record.get("strategy_track") or "MANUAL_TRACK").upper()
    episode_id = watch_record.get("episode_id")
    use_d2 = (
        entry_source != "MANUAL"
        and strategy_track != "MANUAL_TRACK"
        and bool(episode_id)
    )

    hs300_entry = _valid_pos_price(hs300_close_by_date.get(entry_date))

    track_dates = [
        d for d in sorted(open_trade_dates) if entry_date <= d <= effective_end
    ]
    if not track_dates:
        return []

    out: list[dict[str, Any]] = []
    running_peak_hfq: float | None = entry_hfq
    max_gain: float | None = None
    max_dd: float | None = None

    for sess_idx, td in enumerate(track_dates):
        p_row = price_rows_by_date.get(td) or {}
        c_row = cs_rows_by_date.get(td) or {}
        bar_state = str(p_row.get("bar_state") or c_row.get("bar_state") or "").upper()
        cur_hfq = (
            _valid_pos_price(p_row.get("hfq_close")) if bar_state == "ACTUAL" else None
        )

        cum_ret: float | None = None
        excess_hs300: float | None = None
        if entry_hfq is not None and cur_hfq is not None:
            cum_ret = cur_hfq / entry_hfq - 1.0
            if running_peak_hfq is None or cur_hfq > running_peak_hfq:
                running_peak_hfq = cur_hfq
            gain_now = running_peak_hfq / entry_hfq - 1.0
            max_gain = gain_now if max_gain is None else max(max_gain, gain_now)
            dd_now = cur_hfq / running_peak_hfq - 1.0
            max_dd = dd_now if max_dd is None else min(max_dd, dd_now)

            hs300_now = _valid_pos_price(hs300_close_by_date.get(td))
            if hs300_entry is not None and hs300_now is not None:
                bench_ret = hs300_now / hs300_entry - 1.0
                excess_hs300 = cum_ret - bench_ret

        if use_d2:
            raw_d2 = c_row.get("d2_state")
            d2_st = (
                str(raw_d2) if raw_d2 is not None and str(raw_d2).strip() else "UNKNOWN"
            )
        else:
            d2_st = "NOT_APPLICABLE"

        rf = int(c_row.get("risk_flags") or 0)
        rvm = int(c_row.get("risk_valid_mask") or 0)
        mf_net = _safe_finite(c_row.get("moneyflow_net_yuan"))

        out.append(
            {
                "watch_id": watch_id,
                "trade_date": td,
                "holding_sessions": sess_idx,
                "hfq_close": cur_hfq,
                "cum_return_hfq": cum_ret,
                "max_gain_hfq": max_gain if entry_hfq is not None else None,
                "max_drawdown_hfq": max_dd if entry_hfq is not None else None,
                "excess_return_hs300": excess_hs300,
                "d2_state": d2_st,
                "alert_flags": max(0, rf),
                "alert_valid_mask": max(0, rvm),
                "moneyflow_net_yuan": mf_net,
            }
        )

    return out


def project_watch_record_as_of(
    record: dict[str, Any],
    *,
    notes: list[dict[str, Any]],
    tracks: list[dict[str, Any]],
    as_of_date: date,
    include_undone: bool = False,
) -> dict[str, Any] | None:
    """按查看交易日 as_of_date 严格截断单笔观察池记录，杜绝泄露未来退出、未来笔记与未来预警。"""
    entry_date: date = record["entry_date"]
    if entry_date > as_of_date:
        return None

    raw_status = str(record.get("watch_status") or "ACTIVE").upper()
    if raw_status == "UNDONE" and not include_undone:
        return None

    exit_date: date | None = record.get("exit_date")
    exit_hfq: float | None = _valid_pos_price(record.get("exit_hfq_close"))
    exit_reason: str | None = record.get("exit_reason")

    # 历史查看核心防泄漏：若实际退出日 > as_of_date，在 as_of_date 当日必须还原为 ACTIVE 并隐藏退出信息
    eff_status = raw_status
    eff_exit_date = exit_date
    eff_exit_hfq = exit_hfq
    eff_exit_reason = exit_reason
    if raw_status == "EXITED" and exit_date is not None and exit_date > as_of_date:
        eff_status = "ACTIVE"
        eff_exit_date = None
        eff_exit_hfq = None
        eff_exit_reason = None

    pit_notes = sorted(
        [n for n in notes if n["note_date"] <= as_of_date],
        key=lambda x: (x["note_date"], int(x.get("note_id", 0))),
        reverse=True,
    )
    track_upper = (
        min(as_of_date, eff_exit_date)
        if (eff_status == "EXITED" and eff_exit_date is not None)
        else as_of_date
    )
    pit_tracks = sorted(
        [t for t in tracks if t["trade_date"] <= track_upper],
        key=lambda x: x["trade_date"],
    )
    latest_track = pit_tracks[-1] if pit_tracks else None

    entry_hfq = _valid_pos_price(record.get("entry_hfq_close"))
    entry_raw = _valid_pos_price(record.get("entry_raw_close"))
    price_pending = entry_hfq is None

    # P1-34a（合同定案口径）：
    # 底层 watch_daily_track 停牌日仍如实记录 hfq_close=NULL，但观察池卡片视图在停牌日
    # 沿用截至查看日最近一个 ACTUAL 交易日收盘价展示累计观察收益与超额收益，并显式标注「停牌沿用上日（YYYY-MM-DD）」。
    display_hfq = latest_track["hfq_close"] if latest_track else None
    display_cum_ret = (
        latest_track["cum_return_hfq"] if (latest_track and not price_pending) else None
    )
    display_excess = (
        latest_track["excess_return_hs300"]
        if (latest_track and not price_pending)
        else None
    )
    price_carry_forward = False
    price_basis_date: str | None = (
        latest_track["trade_date"].isoformat()
        if (latest_track and latest_track["hfq_close"] is not None)
        else None
    )
    price_status_note: str | None = (
        "待定报价（停牌或缺失基准价）" if price_pending else None
    )

    display_max_gain = (
        latest_track["max_gain_hfq"] if (latest_track and not price_pending) else None
    )
    display_max_dd = (
        latest_track["max_drawdown_hfq"]
        if (latest_track and not price_pending)
        else None
    )
    if latest_track is not None and not price_pending and display_hfq is None:
        last_actual = next(
            (
                t
                for t in reversed(pit_tracks)
                if _valid_pos_price(t.get("hfq_close")) is not None
            ),
            None,
        )
        if last_actual is not None:
            display_hfq = last_actual["hfq_close"]
            display_cum_ret = last_actual["cum_return_hfq"]
            display_excess = last_actual["excess_return_hs300"]
            if display_max_gain is None:
                display_max_gain = last_actual.get("max_gain_hfq")
            if display_max_dd is None:
                display_max_dd = last_actual.get("max_drawdown_hfq")
            price_carry_forward = True
            price_basis_date = last_actual["trade_date"].isoformat()
            price_status_note = f"停牌沿用上日（{price_basis_date}）"
        else:
            display_hfq = entry_hfq
            display_cum_ret = 0.0
            display_excess = 0.0
            display_max_gain = 0.0
            display_max_dd = 0.0
            price_carry_forward = True
            price_basis_date = entry_date.isoformat()
            price_status_note = f"停牌沿用上日（{price_basis_date}）"

    obs_metrics = {
        "price_pending": price_pending,
        "anchor_basis": "T0_CLOSE_HFQ" if not price_pending else "PENDING_QUOTE",
        "holding_sessions": latest_track["holding_sessions"] if latest_track else 0,
        "latest_track_date": (
            latest_track["trade_date"].isoformat() if latest_track else None
        ),
        "latest_hfq_close": display_hfq,
        "cum_return_hfq": display_cum_ret,
        "max_gain_hfq": display_max_gain,
        "max_drawdown_hfq": display_max_dd,
        "excess_return_hs300": display_excess,
        "price_carry_forward": price_carry_forward,
        "price_basis_date": price_basis_date,
        "price_status_note": price_status_note,
    }

    # 严格与观察收益分列：交易仿真净收益不在此虚构
    trade_sim_metrics = {
        "status": "NOT_COMPUTED",
        "net_return": None,
        "note": "观察收益以 T0 收盘为观察锚点，不代表含滑点/手续费/T+1 成交约束的交易净收益",
    }

    return {
        "watch_id": int(record["watch_id"]),
        "ts_code": str(record["ts_code"]),
        "episode_id": record.get("episode_id"),
        "strategy_track": str(record["strategy_track"]),
        "entry_source": str(record["entry_source"]),
        "strategy_id": str(record.get("strategy_id") or ""),
        "entry_date": entry_date.isoformat(),
        "entry_raw_close": entry_raw,
        "entry_hfq_close": entry_hfq,
        "entry_reason": str(record.get("entry_reason") or ""),
        "watch_status": eff_status,
        "d2_state": (
            latest_track["d2_state"]
            if latest_track
            else (
                "NOT_APPLICABLE"
                if (
                    str(record.get("entry_source") or "").upper() == "MANUAL"
                    or str(record.get("strategy_track") or "").upper() == "MANUAL_TRACK"
                    or not record.get("episode_id")
                )
                else "NOT_COMPUTED"
            )
        ),
        "alert_flags": (
            latest_track["alert_flags"]
            if latest_track
            else int(record.get("alert_flags") or 0)
        ),
        "alert_valid_mask": (
            latest_track["alert_valid_mask"]
            if latest_track
            else int(record.get("alert_valid_mask") or 0)
        ),
        "moneyflow_net_yuan": (
            latest_track["moneyflow_net_yuan"] if latest_track else None
        ),
        "exit_date": eff_exit_date.isoformat() if eff_exit_date else None,
        "exit_hfq_close": eff_exit_hfq,
        "exit_reason": eff_exit_reason,
        "created_at": (
            record["created_at"].isoformat() if record.get("created_at") else None
        ),
        "observation_metrics": obs_metrics,
        "trade_sim_metrics": trade_sim_metrics,
        "notes": [
            {
                "note_id": int(n["note_id"]),
                "note_date": n["note_date"].isoformat(),
                "content": str(n["content"]),
                "created_at": (
                    n["created_at"].isoformat() if n.get("created_at") else None
                ),
            }
            for n in pit_notes
        ],
        "track_count": len(pit_tracks),
    }


__all__ = [
    "D2_AUTO_EXIT_STATES",
    "VALID_ENTRY_SOURCES",
    "VALID_STRATEGY_TRACKS",
    "VALID_WATCH_STATUSES",
    "compute_watch_daily_track_series",
    "evaluate_auto_exit_decision",
    "project_watch_record_as_of",
]
