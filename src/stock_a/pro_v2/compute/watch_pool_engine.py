"""Pro V2（V3.2 现代架构）观察池统一生命周期纯计算引擎（零 PG I/O，替代旧 D2 状态机）。

合同依据（TDD FINAL V3.2 §3.3）：
1. 双层 10 灯位掩码合成（bits 0–4 基本面五灯 + bits 8–12 量价五灯），恒守子集不变式
   `(alert_flags & ~alert_valid_mask) == 0`，并按五态映射 `track_signal_status`；
2. 透明退出 5 类精确硬边界：
   - 边界 1：双回撤列 `current_drawdown_hfq`（当前高点回撤，供退出判定）与 `max_drawdown_hfq`（全程历史最深）严分；
   - 边界 2：拆股 HFQ 连续与缺价/非 ACTUAL（`hfq_close IS NULL`/陈旧价）绝不触发价格型退出；
   - 边界 3：停牌日不触发价格型止损，但时间到期 `max_hold_sessions` 按官方交易日独立触发（`exit_hfq_close=NULL`）；
   - 边界 4：入池当日 `holding_sessions=0`（自动退出自 `>= 1` 起判定），同日多因固定优先级
     `STOP_LOSS > MAX_DRAWDOWN > MA20_BREAK > MAX_HOLD` 并在列表保留全部命中规则；退出日终轨标 `STOP_TRIGGERED`；
   - 边界 5：`entry_source='MANUAL'` 或 `strategy_track='MANUAL_TRACK'` 在任何配置组合下永不自动退出；
3. 严格纯日轨历史投影（`project_watch_record_as_of`）：
   - 仅消费 `<= min(as_of_date, eff_exit_date)` 的日轨、笔记与退出事实；
   - 无日轨时警报置 `0 / 0 / UNEVALUATED`，严禁回退 `watch_pool` 主表最新掩码防止未来预警泄漏；
   - 分列展示 `last_actual_trade_date / track_data_date / synced_snapshot_seq / bench_ref_date`。
"""

from __future__ import annotations

import math
from datetime import date
from typing import Any

from stock_a.pro_v2.compute.thresholds import (
    TECH_MA20_BROKEN_RATIO,
    WATCH_EXIT_PRIORITY,
    WATCH_FUND_RISK_MASK_BITS,
    WATCH_TECH_RISK_BIT_OFFSET,
)

VALID_ENTRY_SOURCES: frozenset[str] = frozenset(
    {"SYSTEM_SCREEN", "FACTOR_SIGNAL", "AGY_V4", "ASTRA_V4", "MANUAL"}
)
VALID_STRATEGY_TRACKS: frozenset[str] = frozenset(
    {
        "SWING_TRACK",
        "TREND_TRACK",
        "FACTOR_TRACK",
        "MANUAL_TRACK",
        "D2_SHORT_MID",
        "LONG_ACCUM_S1_S4",
    }
)
VALID_WATCH_STATUSES: frozenset[str] = frozenset({"ACTIVE", "EXITED", "UNDONE"})
VALID_TRACK_SIGNAL_STATUSES: frozenset[str] = frozenset(
    {"UNEVALUATED", "HEALTHY", "ALERT_TRIGGERED", "STOP_TRIGGERED", "NOT_APPLICABLE"}
)

_EXIT_REASON_TEMPLATES: dict[str, str] = {
    "STOP_LOSS": "触及止损线",
    "MAX_DRAWDOWN": "触及当前高点回撤退出线",
    "MA20_BREAK": "跌破 MA20 趋势线",
    "MAX_HOLD": "达到最大持有交易日数",
}


def _valid_pos_price(v: Any) -> float | None:
    if v is None or isinstance(v, bool):
        return None
    try:
        fv = float(v)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(fv) or fv <= 0.0:
        return None
    return fv


def _safe_finite(v: Any) -> float | None:
    if v is None or isinstance(v, bool):
        return None
    try:
        fv = float(v)
    except (TypeError, ValueError):
        return None
    return fv if math.isfinite(fv) else None


def combine_watch_alert_masks(
    *,
    risk_flags: int | None = 0,
    risk_valid_mask: int | None = 0,
    tech_risk_flags: int | None = 0,
    tech_risk_valid_mask: int | None = 0,
) -> tuple[int, int]:
    """合成双层 10 灯 32 位观察池警报掩码（bits 0-4 基本面 + bits 8-12 量价），严格保障子集不变式。"""
    fund_valid = int(risk_valid_mask or 0) & WATCH_FUND_RISK_MASK_BITS
    fund_flags = int(risk_flags or 0) & fund_valid
    tech_valid = int(tech_risk_valid_mask or 0) & WATCH_FUND_RISK_MASK_BITS
    tech_flags = int(tech_risk_flags or 0) & tech_valid
    alert_flags = fund_flags | (tech_flags << WATCH_TECH_RISK_BIT_OFFSET)
    alert_valid_mask = fund_valid | (tech_valid << WATCH_TECH_RISK_BIT_OFFSET)
    return alert_flags, alert_valid_mask


def resolve_track_signal_status(
    alert_flags: int,
    alert_valid_mask: int,
    *,
    is_stop_triggered: bool = False,
) -> str:
    """按五态规则计算观察池信号状态（零有效掩码恒 UNEVALUATED，绝不默认 HEALTHY）。"""
    if is_stop_triggered:
        return "STOP_TRIGGERED"
    if int(alert_valid_mask) == 0:
        return "UNEVALUATED"
    if (int(alert_flags) & int(alert_valid_mask)) != 0:
        return "ALERT_TRIGGERED"
    return "HEALTHY"


def evaluate_auto_exit_decision(
    *,
    entry_source: str,
    strategy_track: str,
    trade_date: date,
    holding_sessions: int,
    bar_state: str,
    cur_hfq_close: float | None,
    hfq_ma20: float | None,
    cum_return_hfq: float | None,
    current_drawdown_hfq: float | None,
    stop_loss_pct: float | None = None,
    max_drawdown_exit_pct: float | None = None,
    exit_on_ma20_break: bool = False,
    max_hold_sessions: int | None = None,
    tech_ma20_broken: bool | None = None,
    last_actual_trade_date: date | None = None,
) -> tuple[bool, str | None, list[str]]:
    """按 TDD §3.3 五类硬边界评估系统策略观察记录是否触发自动退出。

    返回 (should_exit, primary_exit_reason_cn, all_triggered_rule_codes)。
    """
    src = str(entry_source or "").strip().upper()
    trk = str(strategy_track or "").strip().upper()
    # 边界 5：手工观察池在任何规则组合下永不自动退出
    if src == "MANUAL" or trk == "MANUAL_TRACK":
        return False, None, []
    # 边界 4：入池当日 holding_sessions == 0 不触发自动退出（自 >= 1 下一官方交易日起判定）
    if int(holding_sessions) < 1:
        return False, None, []

    hits: list[str] = []
    bs = str(bar_state or "").strip().upper()
    price_valid_today = bs == "ACTUAL" and _valid_pos_price(cur_hfq_close) is not None

    # 边界 2：仅 ACTUAL 有效真价日允许评估价格型退出（拆股 HFQ 连续且缺价/停牌完全免疫）
    if price_valid_today:
        sl = _safe_finite(stop_loss_pct)
        if (
            sl is not None
            and -1.0 < sl < 0.0
            and cum_return_hfq is not None
            and cum_return_hfq <= sl
        ):
            hits.append("STOP_LOSS")

        mdd_lim = _safe_finite(max_drawdown_exit_pct)
        if (
            mdd_lim is not None
            and -1.0 < mdd_lim < 0.0
            and current_drawdown_hfq is not None
            and current_drawdown_hfq <= mdd_lim
        ):
            hits.append("MAX_DRAWDOWN")

        if bool(exit_on_ma20_break):
            ma20_v = _valid_pos_price(hfq_ma20)
            if ma20_v is not None and cur_hfq_close is not None:
                if cur_hfq_close < ma20_v * TECH_MA20_BROKEN_RATIO:
                    hits.append("MA20_BREAK")
            elif tech_ma20_broken is True:
                hits.append("MA20_BREAK")

    # 边界 3：时间到期按官方交易日独立触发（停牌日同样生效）
    if max_hold_sessions is not None and int(max_hold_sessions) > 0:
        if int(holding_sessions) >= int(max_hold_sessions):
            hits.append("MAX_HOLD")

    if not hits:
        return False, None, []

    ordered_hits = [code for code in WATCH_EXIT_PRIORITY if code in hits]
    primary = ordered_hits[0]
    detail_parts: list[str] = [
        f"系统策略于 {trade_date.isoformat()} 触发{_EXIT_REASON_TEMPLATES[primary]}({primary})"
    ]
    if (
        primary == "STOP_LOSS"
        and cum_return_hfq is not None
        and stop_loss_pct is not None
    ):
        detail_parts.append(
            f"[累计收益 {cum_return_hfq:.2%} <= 止损线 {stop_loss_pct:.2%}]"
        )
    elif (
        primary == "MAX_DRAWDOWN"
        and current_drawdown_hfq is not None
        and max_drawdown_exit_pct is not None
    ):
        detail_parts.append(
            f"[当前回撤 {current_drawdown_hfq:.2%} <= 阈值 {max_drawdown_exit_pct:.2%}]"
        )
    elif primary == "MAX_HOLD" and max_hold_sessions is not None:
        detail_parts.append(
            f"[持有 {int(holding_sessions)} >= {int(max_hold_sessions)} 交易日]"
        )
        if not price_valid_today and last_actual_trade_date is not None:
            detail_parts.append(
                f"[停牌到期，最近有效成交基准日 {last_actual_trade_date.isoformat()}]"
            )
    if len(ordered_hits) > 1:
        detail_parts.append(f"全部命中：{','.join(ordered_hits)}")
    return True, " ".join(detail_parts), ordered_hits


def compute_watch_daily_track_series(
    *,
    watch_record: dict[str, Any],
    open_trade_dates: list[date],
    price_rows_by_date: dict[date, dict[str, Any]],
    cs_rows_by_date: dict[date, dict[str, Any]],
    hs300_close_by_date: dict[date, float],
    as_of_date: date,
    snapshot_seq: int | None = None,
    start_after_date: date | None = None,
    initial_running_peak_hfq: float | None = None,
    initial_max_gain_hfq: float | None = None,
    initial_max_drawdown_hfq: float | None = None,
    initial_last_actual_trade_date: date | None = None,
) -> list[dict[str, Any]]:
    """计算单笔观察记录在 [entry_date, effective_end] 间的逐日观察跟踪明细（含双回撤列与双层 10 灯）。

    R2-P0-09 历史隔离续算支持：
    - 当传入 `start_after_date` 时，仅计算并输出严格晚于 `start_after_date` 的新交易日日轨，
      沿用调用方从已落盘历史日轨冻结恢复的 `initial_running_peak_hfq / initial_max_gain_hfq /
      initial_max_drawdown_hfq / initial_last_actual_trade_date`，绝不受历史补缺覆写过去价格污染。
    """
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
    if start_after_date is not None and start_after_date >= effective_end:
        return []

    entry_hfq = _valid_pos_price(watch_record.get("entry_hfq_close"))
    hs300_entry = _valid_pos_price(hs300_close_by_date.get(entry_date))

    track_dates = [
        d for d in sorted(open_trade_dates) if entry_date <= d <= effective_end
    ]
    if not track_dates:
        return []

    out: list[dict[str, Any]] = []
    running_peak_hfq: float | None = (
        _valid_pos_price(initial_running_peak_hfq)
        if initial_running_peak_hfq is not None
        else entry_hfq
    )
    if running_peak_hfq is None:
        running_peak_hfq = entry_hfq
    max_gain: float | None = _safe_finite(initial_max_gain_hfq)
    max_dd: float | None = _safe_finite(initial_max_drawdown_hfq)
    last_actual_td: date | None = initial_last_actual_trade_date

    for sess_idx, td in enumerate(track_dates):
        if start_after_date is not None and td <= start_after_date:
            continue
        p_row = price_rows_by_date.get(td) or {}
        c_row = cs_rows_by_date.get(td) or {}
        bar_state = str(p_row.get("bar_state") or c_row.get("bar_state") or "").upper()
        cur_hfq = (
            _valid_pos_price(p_row.get("hfq_close")) if bar_state == "ACTUAL" else None
        )
        cur_ma20 = (
            _valid_pos_price(p_row.get("hfq_ma20")) if bar_state == "ACTUAL" else None
        )
        if cur_hfq is not None:
            last_actual_td = td

        cum_ret: float | None = None
        cur_dd: float | None = None
        excess_hs300: float | None = None
        if entry_hfq is not None and cur_hfq is not None:
            cum_ret = cur_hfq / entry_hfq - 1.0
            if running_peak_hfq is None or cur_hfq > running_peak_hfq:
                running_peak_hfq = cur_hfq
            gain_now = running_peak_hfq / entry_hfq - 1.0
            max_gain = gain_now if max_gain is None else max(max_gain, gain_now)
            cur_dd = min(0.0, cur_hfq / running_peak_hfq - 1.0)
            max_dd = cur_dd if max_dd is None else min(max_dd, cur_dd)

            hs300_now = _valid_pos_price(hs300_close_by_date.get(td))
            if hs300_entry is not None and hs300_now is not None:
                bench_ret = hs300_now / hs300_entry - 1.0
                excess_hs300 = cum_ret - bench_ret

        alert_flags, alert_valid_mask = combine_watch_alert_masks(
            risk_flags=c_row.get("risk_flags"),
            risk_valid_mask=c_row.get("risk_valid_mask"),
            tech_risk_flags=c_row.get("tech_risk_flags"),
            tech_risk_valid_mask=c_row.get("tech_risk_valid_mask"),
        )
        sig_status = resolve_track_signal_status(alert_flags, alert_valid_mask)
        mf_net = _safe_finite(c_row.get("moneyflow_net_yuan"))

        # 读取已核 MA20 跌破位（tech_risk bit 1）作为 hfq_ma20 未透传时的辅助证据
        tech_vm = int(c_row.get("tech_risk_valid_mask") or 0)
        tech_fl = int(c_row.get("tech_risk_flags") or 0)
        tech_ma20_broken: bool | None = (
            bool(tech_fl & 0b10) if (tech_vm & 0b10) else None
        )

        out.append(
            {
                "watch_id": watch_id,
                "trade_date": td,
                "holding_sessions": sess_idx,
                "bar_state": bar_state,
                "hfq_close": cur_hfq,
                "hfq_ma20": cur_ma20,
                "tech_ma20_broken": tech_ma20_broken,
                "last_actual_trade_date": last_actual_td,
                "cum_return_hfq": cum_ret,
                "max_gain_hfq": max_gain if entry_hfq is not None else None,
                "current_drawdown_hfq": cur_dd if entry_hfq is not None else None,
                "max_drawdown_hfq": max_dd if entry_hfq is not None else None,
                "excess_return_hs300": excess_hs300,
                "d2_state": "NOT_APPLICABLE",
                "alert_flags": alert_flags,
                "alert_valid_mask": alert_valid_mask,
                "track_signal_status": sig_status,
                "moneyflow_net_yuan": mf_net,
                "synced_snapshot_seq": int(snapshot_seq)
                if snapshot_seq is not None
                else None,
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
    """按查看交易日 as_of_date 严格纯日轨截断单笔观察池记录，彻底杜绝泄露未来退出/笔记/预警。"""
    entry_date: date = record["entry_date"]
    if entry_date > as_of_date:
        return None

    raw_status = str(record.get("watch_status") or "ACTIVE").upper()
    if raw_status == "UNDONE" and not include_undone:
        return None

    exit_date: date | None = record.get("exit_date")
    exit_hfq: float | None = _valid_pos_price(record.get("exit_hfq_close"))
    exit_reason: str | None = record.get("exit_reason")
    exit_triggers_summary: str | None = record.get("exit_triggers_summary")

    eff_status = raw_status
    eff_exit_date = exit_date
    eff_exit_hfq = exit_hfq
    eff_exit_reason = exit_reason
    eff_exit_triggers = exit_triggers_summary
    if raw_status == "EXITED" and exit_date is not None and exit_date > as_of_date:
        eff_status = "ACTIVE"
        eff_exit_date = None
        eff_exit_hfq = None
        eff_exit_reason = None
        eff_exit_triggers = None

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

    # 严格纯日轨投影：无日轨时恒 UNEVALUATED（0 / 0），严禁回退主表最新掩码防止未来预警泄露
    if latest_track is not None:
        proj_alert_flags = int(latest_track.get("alert_flags") or 0)
        proj_alert_valid = int(latest_track.get("alert_valid_mask") or 0)
        proj_signal_status = str(
            latest_track.get("track_signal_status")
            or resolve_track_signal_status(proj_alert_flags, proj_alert_valid)
        )
        proj_synced_seq = (
            int(latest_track["synced_snapshot_seq"])
            if latest_track.get("synced_snapshot_seq") is not None
            else None
        )
    else:
        proj_alert_flags = 0
        proj_alert_valid = 0
        proj_signal_status = "UNEVALUATED"
        proj_synced_seq = None

    # 停牌日视图沿用最近 ACTUAL 收盘价，同时分列展示 last_actual_trade_date / track_data_date / bench_ref_date
    display_hfq = latest_track["hfq_close"] if latest_track else None
    display_cum_ret = (
        latest_track["cum_return_hfq"] if (latest_track and not price_pending) else None
    )
    display_excess = (
        latest_track["excess_return_hs300"]
        if (latest_track and not price_pending)
        else None
    )
    display_max_gain = (
        latest_track["max_gain_hfq"] if (latest_track and not price_pending) else None
    )
    display_cur_dd = (
        latest_track.get("current_drawdown_hfq")
        if (latest_track and not price_pending)
        else None
    )
    display_max_dd = (
        latest_track["max_drawdown_hfq"]
        if (latest_track and not price_pending)
        else None
    )

    last_actual = next(
        (
            t
            for t in reversed(pit_tracks)
            if _valid_pos_price(t.get("hfq_close")) is not None
        ),
        None,
    )
    last_actual_trade_date: str | None = (
        last_actual["trade_date"].isoformat() if last_actual is not None else None
    )
    track_data_date: str | None = (
        latest_track["trade_date"].isoformat() if latest_track is not None else None
    )
    bench_ref_date: str | None = last_actual_trade_date
    price_carry_forward = False
    price_basis_date: str | None = last_actual_trade_date
    price_status_note: str | None = (
        "待定报价（停牌或缺失基准价）" if price_pending else None
    )

    if latest_track is not None and not price_pending and display_hfq is None:
        # R3-P1-03：严分 SUSPENDED（允许沿用上日）与 DATA_MISSING/未知（保持缺失，严禁伪装停牌）
        latest_bs = str(latest_track.get("bar_state") or "").strip().upper()
        if latest_bs == "SUSPENDED":
            if last_actual is not None:
                display_hfq = last_actual["hfq_close"]
                display_cum_ret = last_actual["cum_return_hfq"]
                display_excess = last_actual["excess_return_hs300"]
                if display_max_gain is None:
                    display_max_gain = last_actual.get("max_gain_hfq")
                if display_cur_dd is None:
                    display_cur_dd = last_actual.get("current_drawdown_hfq")
                if display_max_dd is None:
                    display_max_dd = last_actual.get("max_drawdown_hfq")
                price_carry_forward = True
                price_basis_date = last_actual["trade_date"].isoformat()
                bench_ref_date = price_basis_date
                price_status_note = f"停牌沿用上日（{price_basis_date}）"
            else:
                display_hfq = entry_hfq
                display_cum_ret = 0.0
                display_excess = 0.0
                display_max_gain = 0.0
                display_cur_dd = 0.0
                display_max_dd = 0.0
                price_carry_forward = True
                price_basis_date = entry_date.isoformat()
                bench_ref_date = entry_date.isoformat()
                price_status_note = f"停牌沿用上日（{price_basis_date}）"
        else:
            display_cum_ret = None
            display_excess = None
            display_max_gain = None
            display_cur_dd = None
            display_max_dd = None
            price_carry_forward = False
            price_status_note = f"行情缺失待补（{latest_bs or 'DATA_MISSING'}）"

    obs_metrics = {
        "price_pending": price_pending,
        "bar_state": (
            str(latest_track.get("bar_state") or "UNKNOWN").upper()
            if latest_track is not None
            else None
        ),
        "anchor_basis": "T0_CLOSE_HFQ" if not price_pending else "PENDING_QUOTE",
        "holding_sessions": latest_track["holding_sessions"] if latest_track else 0,
        "latest_track_date": track_data_date,
        "track_data_date": track_data_date,
        "last_actual_trade_date": last_actual_trade_date,
        "synced_snapshot_seq": proj_synced_seq,
        "bench_ref_date": bench_ref_date,
        "latest_hfq_close": display_hfq,
        "cum_return_hfq": display_cum_ret,
        "max_gain_hfq": display_max_gain,
        "current_drawdown_hfq": display_cur_dd,
        "max_drawdown_hfq": display_max_dd,
        "excess_return_hs300": display_excess,
        "price_carry_forward": price_carry_forward,
        "price_basis_date": price_basis_date,
        "price_status_note": price_status_note,
    }

    trade_sim_metrics = {
        "status": "NOT_COMPUTED",
        "net_return": None,
        "note": "观察收益以 T0 收盘为观察锚点，不代表含滑点/手续费/T+1 成交约束的交易净收益",
    }

    exit_rules = {
        "stop_loss_pct": _safe_finite(record.get("stop_loss_pct")),
        "max_drawdown_exit_pct": _safe_finite(record.get("max_drawdown_exit_pct")),
        "exit_on_ma20_break": bool(record.get("exit_on_ma20_break")),
        "max_hold_sessions": (
            int(record["max_hold_sessions"])
            if record.get("max_hold_sessions") is not None
            else None
        ),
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
        "d2_state": "NOT_APPLICABLE",
        "track_signal_status": proj_signal_status,
        "alert_flags": proj_alert_flags,
        "alert_valid_mask": proj_alert_valid,
        "moneyflow_net_yuan": (
            latest_track["moneyflow_net_yuan"] if latest_track else None
        ),
        "exit_date": eff_exit_date.isoformat() if eff_exit_date else None,
        "exit_hfq_close": eff_exit_hfq,
        "exit_reason": eff_exit_reason,
        "exit_triggers_summary": eff_exit_triggers,
        "exit_rules": exit_rules,
        "synced_snapshot_seq": proj_synced_seq,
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
    "VALID_ENTRY_SOURCES",
    "VALID_STRATEGY_TRACKS",
    "VALID_TRACK_SIGNAL_STATUSES",
    "VALID_WATCH_STATUSES",
    "combine_watch_alert_masks",
    "compute_watch_daily_track_series",
    "evaluate_auto_exit_decision",
    "project_watch_record_as_of",
    "resolve_track_signal_status",
]
