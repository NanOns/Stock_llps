"""工作项 23：股东户数、质押、回购、净减持、独立五维基本面警示灯条与三项正向催化引擎。

严格遵守：
1. 四态分离：HIT / CLEAR / UNKNOWN / NOT_APPLICABLE（北交所标 NOT_APPLICABLE_FOR_BJ；
   金融业现金流标 NOT_APPLICABLE_FINANCIAL_SECTOR），严禁 UNKNOWN 默认转 CLEAR/FALSE。
2. 窗口口径统一：
   - 质押：距 end_date <= 10 自然日有效（11 日过期标 UNKNOWN），>= 0.30 命中，历史回看标 NON_PIT_END_DATE；
   - 净减持：近 90 自然日（含当日，[T-89, T]），DE - IN >= 0.01，缺比率按同日 float_share 核算（禁总股本），
     同人同区间进展公告去重防叠加；
   - 大宗深折价：近 30 自然日（含当日，[T-29, T]），整数分精确比较 10 * price <= 9 * raw_close（恰 10% 命中）；
   - 现金流异常：同报告期三表齐备且 n_cashflow_act < 0 AND n_income_attr_p > 0（任一恰等 0 不触发）；
   - 回购：同方案按 ann_date <= T 演进取最新阶段，终止/撤销绝不复活旧阶段，近 90 自然日（含当日）有效命中；
   - 近 5 日机构净买：近 5 官方交易日 1D 机构净买合计 > 0，失权或缺日标 UNKNOWN；
   - 股东户数连降：ann_date <= T 后按不同 end_date 降序取末 3 期严格递减（100->90->90 不命中）。
"""

from __future__ import annotations

import math
from datetime import date, timedelta
from typing import Any

import polars as pl

from stock_a.pro_v2.compute._common import (
    SW_FINANCIAL_L1_CODES,
    safe_float as _safe_float,
    safe_int as _safe_int,
)
from stock_a.pro_v2.compute.financial_pit_engine import PitPeriodRecord
from stock_a.pro_v2.compute.fund_flow_engine import is_deep_discount_exact
from stock_a.pro_v2.compute.thresholds import (
    BLOCK_DISCOUNT_WINDOW_DAYS,
    HEAVY_REDUCTION_RATIO_THRESHOLD,
    HEAVY_REDUCTION_WINDOW_DAYS,
    HOLDER_NUM_MIN_PERIODS,
    INST_NET_BUY_LOOKBACK_SESSIONS,
    PLEDGE_MAX_AGE_DAYS,
    PLEDGE_RISK_RATIO_THRESHOLD,
    REPURCHASE_COMPLETED_KEYWORDS as _REPURCHASE_COMPLETED_KEYWORDS,
    REPURCHASE_TERMINATED_KEYWORDS as _REPURCHASE_TERMINATED_KEYWORDS,
    REPURCHASE_WINDOW_DAYS,
    WATCH_TECH_RISK_BIT_OFFSET,
)
from stock_a.pro_v2.lake.schemas import (
    POSITIVE_BIT_SPEC,
    RISK_BIT_SPEC,
    TECH_RISK_BIT_SPEC,
)


def _light_entry(
    *,
    key: str,
    label: str,
    status: str,
    value: Any = None,
    evidence_date: date | None = None,
    reason: str = "OK",
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    out: dict[str, Any] = {
        "key": key,
        "label": label,
        "status": status,  # HIT / CLEAR / UNKNOWN / NOT_APPLICABLE
        "value": value,
        "evidence_date": evidence_date.isoformat() if evidence_date else None,
        "reason": reason,
    }
    if extra:
        out.update(extra)
    return out


def evaluate_high_pledge(
    pledge_rows: list[dict[str, Any]],
    *,
    as_of_date: date,
    latest_trade_date: date | None = None,
    source_ready: bool = True,
    week_coverage_ratio: float | None = None,
) -> dict[str, Any]:
    """风险灯 1：高质押率（>= 0.30 命中，距 end_date <= 10 自然日有效，11 日过期）。"""
    is_historical = latest_trade_date is not None and as_of_date < latest_trade_date
    pit_caveat = "NON_PIT_END_DATE" if is_historical else None
    if not source_ready:
        return _light_entry(
            key="high_pledge",
            label="高比例质押",
            status="UNKNOWN",
            reason="质押数据源未就绪",
            extra={
                "pit_caveat": pit_caveat,
                "week_coverage_ratio": week_coverage_ratio,
            },
        )

    valid_rows = [
        r
        for r in pledge_rows
        if isinstance(r.get("end_date"), date) and r["end_date"] <= as_of_date
    ]
    if not valid_rows:
        if week_coverage_ratio is not None and week_coverage_ratio <= 0.0:
            return _light_entry(
                key="high_pledge",
                label="高比例质押",
                status="UNKNOWN",
                reason="本周质押数据全市场覆盖率为0，不可判定为无质押",
                extra={
                    "pit_caveat": pit_caveat,
                    "week_coverage_ratio": week_coverage_ratio,
                },
            )
        return _light_entry(
            key="high_pledge",
            label="高比例质押",
            status="UNKNOWN",
            reason="无历史质押记录（无证不补零）",
            extra={
                "pit_caveat": pit_caveat,
                "week_coverage_ratio": week_coverage_ratio,
            },
        )

    latest = max(valid_rows, key=lambda r: r["end_date"])
    end_dt: date = latest["end_date"]
    age_days = (as_of_date - end_dt).days
    ratio = _safe_float(latest.get("pledge_ratio"))

    if age_days > PLEDGE_MAX_AGE_DAYS:
        return _light_entry(
            key="high_pledge",
            label="高比例质押",
            status="UNKNOWN",
            value=ratio,
            evidence_date=end_dt,
            reason=f"最新质押截止日 {end_dt.isoformat()} 距今 {age_days} 自然日（超过10日有效期）",
            extra={
                "age_days": age_days,
                "pit_caveat": pit_caveat,
                "week_coverage_ratio": week_coverage_ratio,
            },
        )
    if ratio is None:
        return _light_entry(
            key="high_pledge",
            label="高比例质押",
            status="UNKNOWN",
            evidence_date=end_dt,
            reason="质押比率字段缺失",
            extra={
                "age_days": age_days,
                "pit_caveat": pit_caveat,
                "week_coverage_ratio": week_coverage_ratio,
            },
        )

    status = "HIT" if ratio >= PLEDGE_RISK_RATIO_THRESHOLD else "CLEAR"
    return _light_entry(
        key="high_pledge",
        label="高比例质押",
        status=status,
        value=ratio,
        evidence_date=end_dt,
        reason=(
            f"质押率 {ratio * 100:.2f}% >= 30%"
            if status == "HIT"
            else f"质押率 {ratio * 100:.2f}% < 30%"
        ),
        extra={
            "age_days": age_days,
            "pit_caveat": pit_caveat,
            "week_coverage_ratio": week_coverage_ratio,
        },
    )


def evaluate_heavy_reduction(
    holdertrade_rows: list[dict[str, Any]],
    *,
    as_of_date: date,
    float_share_by_date: dict[date, float] | None = None,
    source_ready: bool = True,
) -> dict[str, Any]:
    """风险灯 2：近 90 自然日（含当日）重要股东净减持（DE - IN >= 0.01，缺比率按 float_share 核算）。"""
    if not source_ready:
        return _light_entry(
            key="heavy_reduction",
            label="近90日大额减持",
            status="UNKNOWN",
            reason="股东增减持数据源未就绪",
        )

    window_start = as_of_date - timedelta(days=HEAVY_REDUCTION_WINDOW_DAYS - 1)
    in_win = [
        r
        for r in holdertrade_rows
        if isinstance(r.get("ann_date"), date)
        and window_start <= r["ann_date"] <= as_of_date
    ]
    if not in_win:
        return _light_entry(
            key="heavy_reduction",
            label="近90日大额减持",
            status="CLEAR",
            value=0.0,
            evidence_date=as_of_date,
            reason="近90自然日无重要股东增减持记录",
            extra={"event_count": 0},
        )

    # P0-22 防区间累计进展公告与同日汇总+子区间明细重复叠加，同时保留同日同区间多笔独立交易：
    # 1) 同一 (holder_name, in_de, begin_date)（若 begin_date 缺失则按 close_date）仅取最新 ann_date 的记录；
    # 2) 同一最新 ann_date 下不同 (close_date, change_vol, avg_price) 视为独立多笔并累加，仅对完全同键去重；
    # 3) 对同一 (holder_name, in_de) 执行区间包含去重：若存在宽区间汇总行 [b_a, c_a]（ann_date_a >= ann_date_b），
    #    剔除被其严格包含的子区间明细行 [b_b, c_b] 或落入其中的单 close_date 明细行，防如 1.00% + 0.15% + 0.14% 重复累加。
    interval_groups: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    standalone_rows: list[dict[str, Any]] = []
    for row in in_win:
        h_name = str(row.get("holder_name") or "").strip()
        in_de = str(row.get("in_de") or "").strip().upper()
        b_dt = (
            row.get("begin_date") if isinstance(row.get("begin_date"), date) else None
        )
        c_dt = (
            row.get("close_date") if isinstance(row.get("close_date"), date) else None
        )
        if b_dt is not None:
            interval_groups.setdefault(("BEGIN", h_name, in_de, b_dt), []).append(row)
        elif c_dt is not None:
            interval_groups.setdefault(("CLOSE", h_name, in_de, c_dt), []).append(row)
        else:
            standalone_rows.append(row)

    stage1_rows: list[dict[str, Any]] = []
    for g_rows in interval_groups.values():
        max_ann = max(r["ann_date"] for r in g_rows)
        seen_exact: set[tuple[Any, ...]] = set()
        for r in g_rows:
            if r["ann_date"] != max_ann:
                continue
            exact_k = (
                r.get("close_date") if isinstance(r.get("close_date"), date) else None,
                _safe_float(r.get("change_vol")),
                _safe_float(r.get("avg_price")),
            )
            if exact_k in seen_exact:
                continue
            seen_exact.add(exact_k)
            stage1_rows.append(r)

    # 阶段 2：同 (holder_name, in_de) 宽区间汇总包含去重（P1-A：须校验宽区间量级 >= 子区间，防小汇总误吞大独立交易）
    def _row_mag(r: dict[str, Any]) -> tuple[float | None, float | None]:
        v = _safe_float(r.get("change_vol"))
        rt = _safe_float(r.get("change_ratio"))
        return (
            abs(v) if v is not None else None,
            abs(rt) if rt is not None else None,
        )

    def _span_covers_magnitude(
        span_vol: float | None,
        span_ratio: float | None,
        sub_vol: float | None,
        sub_ratio: float | None,
    ) -> bool:
        if span_vol is not None and sub_vol is not None:
            return span_vol + 1e-9 >= sub_vol
        if span_ratio is not None and sub_ratio is not None:
            return span_ratio + 1e-12 >= sub_ratio
        # 缺乏可比量级时保守不吞并，避免小额/未知量级汇总误删大额独立交易
        return False

    by_holder_dir: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for r in stage1_rows:
        h_name = str(r.get("holder_name") or "").strip()
        in_de = str(r.get("in_de") or "").strip().upper()
        by_holder_dir.setdefault((h_name, in_de), []).append(r)

    effective_rows: list[dict[str, Any]] = []
    for grp in by_holder_dir.values():
        # 收集所有具备有效闭区间 [b, c] (b <= c) 的宽区间候选及其量级
        spans: list[tuple[date, date, date, float | None, float | None]] = []
        for r in grp:
            b_d = r.get("begin_date") if isinstance(r.get("begin_date"), date) else None
            c_d = r.get("close_date") if isinstance(r.get("close_date"), date) else None
            if b_d is not None and c_d is not None and b_d <= c_d:
                sv, sr = _row_mag(r)
                spans.append((b_d, c_d, r["ann_date"], sv, sr))

        for r in grp:
            b_d = r.get("begin_date") if isinstance(r.get("begin_date"), date) else None
            c_d = r.get("close_date") if isinstance(r.get("close_date"), date) else None
            r_ann: date = r["ann_date"]
            rv, rr = _row_mag(r)
            dominated = False
            if b_d is not None and c_d is not None and b_d <= c_d:
                for sb, sc, s_ann, sv, sr in spans:
                    if (
                        s_ann >= r_ann
                        and sb <= b_d
                        and c_d <= sc
                        and (sb, sc) != (b_d, c_d)
                        and _span_covers_magnitude(sv, sr, rv, rr)
                    ):
                        dominated = True
                        break
            elif b_d is None and c_d is not None:
                for sb, sc, s_ann, sv, sr in spans:
                    if (
                        s_ann >= r_ann
                        and sb <= c_d <= sc
                        and sb < sc
                        and _span_covers_magnitude(sv, sr, rv, rr)
                    ):
                        dominated = True
                        break
            if not dominated:
                effective_rows.append(r)

    effective_rows.extend(standalone_rows)
    fs_map = float_share_by_date or {}

    def _lookup_float_share(ref_date: date) -> float | None:
        if not fs_map:
            return None
        if ref_date in fs_map and fs_map[ref_date] > 0:
            return fs_map[ref_date]
        # 仅向过去查找最近一个有效流通股本（零前视）
        prior_dates = [d for d in fs_map if d <= ref_date and fs_map[d] > 0]
        if not prior_dates:
            return None
        return fs_map[max(prior_dates)]

    net_de_ratio = 0.0
    latest_ann: date | None = None
    for row in effective_rows:
        in_de = str(row.get("in_de") or "").strip().upper()
        if in_de not in ("DE", "IN"):
            return _light_entry(
                key="heavy_reduction",
                label="近90日大额减持",
                status="UNKNOWN",
                reason=f"存在未知增减持方向：{in_de}",
            )
        ratio = _safe_float(row.get("change_ratio"))
        if ratio is None:
            vol = _safe_float(row.get("change_vol"))
            ref_d = (
                row.get("close_date")
                if isinstance(row.get("close_date"), date)
                else row["ann_date"]
            )
            # R2-P2-15：钳位参考日 <= as_of_date，严禁脏/远期 close_date 读取未来流通股本
            if ref_d > as_of_date:
                ref_d = as_of_date
            fs = _lookup_float_share(ref_d)
            if vol is None or fs is None or fs <= 0:
                return _light_entry(
                    key="heavy_reduction",
                    label="近90日大额减持",
                    status="UNKNOWN",
                    evidence_date=row["ann_date"],
                    reason="缺 change_ratio 且无法按同日流通股本 float_share 核算（严禁误用总股本）",
                )
            ratio = vol / fs
        if in_de == "DE":
            net_de_ratio += abs(ratio)
        else:
            net_de_ratio -= abs(ratio)
        if latest_ann is None or row["ann_date"] > latest_ann:
            latest_ann = row["ann_date"]

    status = "HIT" if net_de_ratio >= HEAVY_REDUCTION_RATIO_THRESHOLD else "CLEAR"
    return _light_entry(
        key="heavy_reduction",
        label="近90日大额减持",
        status=status,
        value=net_de_ratio,
        evidence_date=latest_ann,
        reason=(
            f"近90自然日净减持 {net_de_ratio * 100:.2f}% >= 1%"
            if status == "HIT"
            else f"近90自然日净减持 {net_de_ratio * 100:.2f}% < 1%"
        ),
        extra={"event_count": len(effective_rows)},
    )


def evaluate_st_warning(
    *,
    is_st: bool | None,
    is_delisting_period: bool | None,
    as_of_date: date,
    effective_name: str | None = None,
) -> dict[str, Any]:
    """风险灯 3：当日 ST/*ST（依据 T 日有效名称区间）。"""
    if is_st is None:
        return _light_entry(
            key="st_warning",
            label="当日ST警示",
            status="UNKNOWN",
            evidence_date=as_of_date,
            reason="未获 T 日有效名称历史证据",
            extra={"is_delisting_period": is_delisting_period},
        )
    status = "HIT" if is_st else "CLEAR"
    reason = (
        f"当日有效名称 {effective_name or ''} 处于风险警示状态"
        if is_st
        else "当日有效名称无 ST 风险警示"
    )
    if is_delisting_period:
        reason += "（且处于退市整理期）"
    return _light_entry(
        key="st_warning",
        label="当日ST警示",
        status=status,
        value=is_st,
        evidence_date=as_of_date,
        reason=reason,
        extra={
            "effective_name": effective_name,
            "is_delisting_period": bool(is_delisting_period),
        },
    )


def evaluate_block_discount(
    block_rows: list[dict[str, Any]],
    *,
    as_of_date: date,
    close_by_date: dict[date, float] | None = None,
    source_ready: bool = True,
) -> dict[str, Any]:
    """风险灯 4：近 30 自然日（含当日）高折价大宗交易（整数分 10 * price <= 9 * raw_close 命中）。

    P0-08 诚实五态：窗口内已有已证实深折价记录直接 HIT；无命中时仅当全窗口 source_ready=True 才 CLEAR，
    否则无法证明否定一律 UNKNOWN。
    """
    window_start = as_of_date - timedelta(days=BLOCK_DISCOUNT_WINDOW_DAYS - 1)
    in_win = [
        r
        for r in block_rows
        if isinstance(r.get("trade_date"), date)
        and window_start <= r["trade_date"] <= as_of_date
    ]
    if not in_win:
        if not source_ready:
            return _light_entry(
                key="block_discount",
                label="近30日大宗深折价",
                status="UNKNOWN",
                reason="大宗交易窗口存在未就绪/未采集日，无法证明无深折价大宗",
            )
        return _light_entry(
            key="block_discount",
            label="近30日大宗深折价",
            status="CLEAR",
            value=0.0,
            evidence_date=as_of_date,
            reason="近30自然日无大宗交易记录",
            extra={"hit_count": 0, "hit_amount_yuan": 0.0},
        )

    c_map = close_by_date or {}
    hit_count = 0
    hit_amount = 0.0
    max_disc: float | None = None
    latest_hit_dt: date | None = None
    has_unverifiable = False

    for row in in_win:
        td: date = row["trade_date"]
        price = _safe_float(row.get("price"))
        raw_c = _safe_float(row.get("raw_close"))
        if raw_c is None:
            raw_c = c_map.get(td)
        deep = is_deep_discount_exact(price, raw_c)
        if deep is None:
            has_unverifiable = True
            continue
        disc = (raw_c - price) / raw_c  # type: ignore[operator]
        if max_disc is None or disc > max_disc:
            max_disc = disc
        if deep:
            hit_count += 1
            hit_amount += _safe_float(row.get("amount")) or 0.0
            if latest_hit_dt is None or td > latest_hit_dt:
                latest_hit_dt = td

    if hit_count > 0:
        return _light_entry(
            key="block_discount",
            label="近30日大宗深折价",
            status="HIT",
            value=max_disc,
            evidence_date=latest_hit_dt,
            reason=f"近30自然日命中 {hit_count} 笔折价 >= 10% 大宗交易，合计规模 {hit_amount / 1e4:.2f} 万元",
            extra={"hit_count": hit_count, "hit_amount_yuan": hit_amount},
        )
    if has_unverifiable or not source_ready:
        return _light_entry(
            key="block_discount",
            label="近30日大宗深折价",
            status="UNKNOWN",
            value=max_disc,
            evidence_date=as_of_date,
            reason="窗口内存在未采集日或缺少收盘价/成交价的大宗交易，无法完整排除深折价",
            extra={"hit_count": 0, "hit_amount_yuan": 0.0},
        )
    return _light_entry(
        key="block_discount",
        label="近30日大宗深折价",
        status="CLEAR",
        value=max_disc,
        evidence_date=as_of_date,
        reason="近30自然日大宗交易均未达 10% 折价",
        extra={"hit_count": 0, "hit_amount_yuan": 0.0},
    )


def evaluate_cashflow_anomaly(
    *,
    sw_l1_code: str | None,
    income_periods: dict[date, PitPeriodRecord],
    bs_periods: dict[date, PitPeriodRecord],
    cf_periods: dict[date, PitPeriodRecord],
) -> dict[str, Any]:
    """风险灯 5：现金流含金量异常（同报告期三表齐备，n_cashflow_act < 0 且 n_income_attr_p > 0，恰等 0 不触发）。"""
    if sw_l1_code is None or str(sw_l1_code).strip() == "":
        return _light_entry(
            key="cashflow_anomaly",
            label="现金流质量异常",
            status="UNKNOWN",
            reason="PIT 申万一级行业不明，无法区分金融/非金融",
        )
    if str(sw_l1_code).strip() in SW_FINANCIAL_L1_CODES:
        return _light_entry(
            key="cashflow_anomaly",
            label="现金流质量异常",
            status="NOT_APPLICABLE",
            reason="NOT_APPLICABLE_FINANCIAL_SECTOR",
        )

    all_dates = sorted(
        set(income_periods) | set(bs_periods) | set(cf_periods), reverse=True
    )
    if not all_dates:
        return _light_entry(
            key="cashflow_anomaly",
            label="现金流质量异常",
            status="UNKNOWN",
            reason="无可用合并报表",
        )

    latest_d = all_dates[0]
    missing = [
        name
        for name, mp in (
            ("利润表", income_periods),
            ("资产负债表", bs_periods),
            ("现金流量表", cf_periods),
        )
        if latest_d not in mp or mp[latest_d].pit_conflict
    ]
    if missing:
        return _light_entry(
            key="cashflow_anomaly",
            label="现金流质量异常",
            status="UNKNOWN",
            evidence_date=latest_d,
            reason=f"最新报告期 {latest_d.isoformat()} 三表未齐（缺/冲突：{'、'.join(missing)}）",
        )

    np_val = income_periods[latest_d].values.get("n_income_attr_p")
    cfo_val = cf_periods[latest_d].values.get("n_cashflow_act")
    if np_val is None or cfo_val is None:
        return _light_entry(
            key="cashflow_anomaly",
            label="现金流质量异常",
            status="UNKNOWN",
            evidence_date=latest_d,
            reason="最新报告期归母净利或经营现金流字段缺失",
        )

    # 严格不等式：cfo < 0 且 np > 0（任一恰等于 0 均不触发）
    hit = (cfo_val < 0.0) and (np_val > 0.0)
    return _light_entry(
        key="cashflow_anomaly",
        label="现金流质量异常",
        status="HIT" if hit else "CLEAR",
        value={"n_cashflow_act": cfo_val, "n_income_attr_p": np_val},
        evidence_date=latest_d,
        reason=(
            f"报告期 {latest_d.isoformat()} 经营现金流为负且归母净利为正"
            if hit
            else f"报告期 {latest_d.isoformat()} 现金流与归母净利未触发负背离"
        ),
    )


def evaluate_active_repurchase(
    repurchase_rows: list[dict[str, Any]],
    *,
    as_of_date: date,
    source_ready: bool = True,
) -> dict[str, Any]:
    """正向标签 1：近 90 自然日（含当日）有效回购（同方案按最新阶段演进，终止/撤销绝不复活旧阶段）。"""
    if not source_ready:
        return _light_entry(
            key="active_repurchase",
            label="近90日有效回购",
            status="UNKNOWN",
            reason="回购数据源未就绪",
        )

    visible = [
        r
        for r in repurchase_rows
        if isinstance(r.get("ann_date"), date) and r["ann_date"] <= as_of_date
    ]
    if not visible:
        return _light_entry(
            key="active_repurchase",
            label="近90日有效回购",
            status="CLEAR",
            evidence_date=as_of_date,
            reason="无回购公告记录",
        )

    # R2-P1-13 按方案归组（严格区分真远期计划到期日 exp_date 与注销/进展统计截止日 end_date）：
    # - 有显式 plan_id 按 ("PID", plan_id) 独立分组；
    # - 无 plan_id 时：仅当带有真远期计划到期日（exp_date > ann_date）才按 ("NO_PID_EXP", exp_date) 独立分组；
    #   严禁把 end_date > ann_date（实测 22/22 全是 proc='完成' 的注销完成日）误当远期到期日拆分，
    #   其余全部归入同股演进流 ("NO_PID_STREAM", "DEFAULT")，确保「股东大会通过/预案 -> 完成/终止」自然推进不复活；
    # - 仅当终止/撤销公告本身既无 plan_id 又无 exp_date 时才记入 orphan_terminations，
    #   带明确 exp_date 的终止公告绝不跨方案误杀带有其他明确远期 exp_date 的有效回购方案；
    # - 显式区分「已完成（完成/实施完毕/已实施）」与「进行中有效回购」，已完成方案不再混标 HIT。
    plans: dict[tuple[str, Any], list[dict[str, Any]]] = {}
    orphan_terminations: list[date] = []
    for row in visible:
        pid = row.get("plan_id")
        if pid:
            plans.setdefault(("PID", pid), []).append(row)
        else:
            proc_s = str(row.get("proc") or "").strip()
            exp_d = row.get("exp_date")
            ann_d = row["ann_date"]
            is_term_row = any(k in proc_s for k in _REPURCHASE_TERMINATED_KEYWORDS)
            if is_term_row and exp_d is None:
                orphan_terminations.append(ann_d)
            if isinstance(exp_d, date) and exp_d > ann_d:
                plan_key: tuple[str, Any] = ("NO_PID_EXP", exp_d)
            else:
                plan_key = ("NO_PID_STREAM", "DEFAULT")
            plans.setdefault(plan_key, []).append(row)

    latest_orphan_term = max(orphan_terminations) if orphan_terminations else None
    window_start = as_of_date - timedelta(days=REPURCHASE_WINDOW_DAYS - 1)
    active_plans: list[dict[str, Any]] = []
    completed_plans: list[dict[str, Any]] = []
    for (key_kind, _), p_rows in plans.items():
        # 按 ann_date 升序演进，同日若有终止关键词优先(2)，其次已完成(1)，再其余阶段(0)
        def _stage_rank(r: dict[str, Any]) -> tuple[date, int]:
            ps = str(r.get("proc") or "").strip()
            if any(k in ps for k in _REPURCHASE_TERMINATED_KEYWORDS):
                pr = 2
            elif any(k in ps for k in _REPURCHASE_COMPLETED_KEYWORDS):
                pr = 1
            else:
                pr = 0
            return (r["ann_date"], pr)

        p_rows_sorted = sorted(p_rows, key=_stage_rank)
        latest_stage = p_rows_sorted[-1]
        proc = str(latest_stage.get("proc") or "").strip()
        is_terminated = any(k in proc for k in _REPURCHASE_TERMINATED_KEYWORDS)
        if is_terminated:
            continue
        # 仅真正无归属（无 plan_id 且无 exp_date）的孤立终止行才覆盖同日或更早的无 plan_id 方案
        if (
            key_kind in ("NO_PID_STREAM", "NO_PID_EXP")
            and latest_orphan_term is not None
            and latest_orphan_term >= latest_stage["ann_date"]
        ):
            continue
        is_completed = any(k in proc for k in _REPURCHASE_COMPLETED_KEYWORDS)
        if window_start <= latest_stage["ann_date"] <= as_of_date:
            if is_completed:
                completed_plans.append(latest_stage)
            else:
                active_plans.append(latest_stage)

    if active_plans:
        latest_act = max(active_plans, key=lambda x: x["ann_date"])
        return _light_entry(
            key="active_repurchase",
            label="近90日有效回购",
            status="HIT",
            value=_safe_float(latest_act.get("amount")),
            evidence_date=latest_act["ann_date"],
            reason=f"有效回购方案处于「{latest_act.get('proc') or '未知'}」阶段",
            extra={
                "proc": latest_act.get("proc"),
                "actual_amount_yuan": _safe_float(latest_act.get("amount")),
                "high_limit_price": _safe_float(latest_act.get("high_limit")),
                "low_limit_price": _safe_float(latest_act.get("low_limit")),
                "active_plan_count": len(active_plans),
                "completed_plan_count": len(completed_plans),
            },
        )
    if completed_plans:
        latest_done = max(completed_plans, key=lambda x: x["ann_date"])
        return _light_entry(
            key="active_repurchase",
            label="近90日有效回购",
            status="CLEAR",
            value=_safe_float(latest_done.get("amount")),
            evidence_date=latest_done["ann_date"],
            reason=f"近90自然日回购方案已处于「{latest_done.get('proc') or '完成'}」完结态（非进行中）",
            extra={
                "proc": latest_done.get("proc"),
                "actual_amount_yuan": _safe_float(latest_done.get("amount")),
                "active_plan_count": 0,
                "completed_plan_count": len(completed_plans),
            },
        )
    return _light_entry(
        key="active_repurchase",
        label="近90日有效回购",
        status="CLEAR",
        evidence_date=as_of_date,
        reason="近90自然日无处于进行中有效阶段的回购方案",
    )


def evaluate_inst_net_buy_5d(
    inst_1d_agg: dict[tuple[str, date], dict[str, Any]],
    *,
    ts_code: str,
    recent_5_trade_dates: list[date],
    tier_status: str = "READY",
    missing_dates: set[date] | None = None,
) -> dict[str, Any]:
    """正向标签 2：近 5 个官方交易日龙虎榜 1D 机构净买入合计 > 0（失权或缺日标 UNKNOWN）。"""
    if tier_status != "READY":
        return _light_entry(
            key="inst_net_buy_5d",
            label="近5日机构净买",
            status="UNKNOWN",
            reason=f"龙虎榜机构席位源状态异常({tier_status})",
        )
    if len(recent_5_trade_dates) < INST_NET_BUY_LOOKBACK_SESSIONS:
        return _light_entry(
            key="inst_net_buy_5d",
            label="近5日机构净买",
            status="UNKNOWN",
            reason=f"可用官方交易日不足5日（仅 {len(recent_5_trade_dates)} 日）",
        )
    miss = missing_dates or set()
    if any(d in miss for d in recent_5_trade_dates):
        return _light_entry(
            key="inst_net_buy_5d",
            label="近5日机构净买",
            status="UNKNOWN",
            reason="近5个官方交易日内存在龙虎榜数据缺失日",
        )

    total_net = 0.0
    hit_days = 0
    for td in recent_5_trade_dates:
        rec = inst_1d_agg.get((ts_code, td))
        if rec is not None:
            total_net += float(rec["inst_net_buy_1d"])
            hit_days += 1

    status = "HIT" if total_net > 0.0 else "CLEAR"
    return _light_entry(
        key="inst_net_buy_5d",
        label="近5日机构净买",
        status=status,
        value=total_net,
        evidence_date=recent_5_trade_dates[-1],
        reason=(
            f"近5日1D机构净买入合计 {total_net / 1e4:.2f} 万元（{hit_days}日上榜）"
            if status == "HIT"
            else f"近5日1D机构净买入合计 {total_net / 1e4:.2f} 万元 <= 0"
        ),
        extra={"listed_days_in_5d": hit_days},
    )


def evaluate_holder_num_decline_2q(
    holdernumber_rows: list[dict[str, Any]],
    *,
    as_of_date: date,
    source_ready: bool = True,
) -> dict[str, Any]:
    """正向标签 3：股东户数连降 2 期（ann_date <= T 后按不同 end_date 降序取末 3 期严格递减）。"""
    if not source_ready:
        return _light_entry(
            key="holder_num_decline_2q",
            label="股东户数连降2期",
            status="UNKNOWN",
            reason="股东户数数据源未就绪",
        )

    # 先过滤 ann_date <= as_of_date，再按不同 end_date 去重（同 end_date 取最新 ann_date）
    by_end: dict[date, dict[str, Any]] = {}
    for row in holdernumber_rows:
        ann_dt = row.get("ann_date")
        end_dt = row.get("end_date")
        num = _safe_int(row.get("holder_num"))
        if (
            not isinstance(ann_dt, date)
            or not isinstance(end_dt, date)
            or ann_dt > as_of_date
            or num is None
            or num <= 0
        ):
            continue
        prev = by_end.get(end_dt)
        if prev is None or ann_dt > prev["ann_date"]:
            by_end[end_dt] = {"end_date": end_dt, "ann_date": ann_dt, "holder_num": num}

    ordered = sorted(by_end.values(), key=lambda x: x["end_date"], reverse=True)
    if len(ordered) < HOLDER_NUM_MIN_PERIODS:
        return _light_entry(
            key="holder_num_decline_2q",
            label="股东户数连降2期",
            status="UNKNOWN",
            reason=f"可见不同截止期仅 {len(ordered)} 期，不足 3 期无法判定连降2期",
            extra={"periods": ordered},
        )

    p0, p1, p2 = ordered[0], ordered[1], ordered[2]
    # 严格递减：最新期 < 上一期 < 上两期（100 -> 90 -> 90 不命中）
    strict_decline = p0["holder_num"] < p1["holder_num"] < p2["holder_num"]
    return _light_entry(
        key="holder_num_decline_2q",
        label="股东户数连降2期",
        status="HIT" if strict_decline else "CLEAR",
        value=[p2["holder_num"], p1["holder_num"], p0["holder_num"]],
        evidence_date=p0["end_date"],
        reason=(
            f"股东户数连续2期严格递减：{p2['holder_num']} -> {p1['holder_num']} -> {p0['holder_num']}"
            if strict_decline
            else f"未满足严格递减：{p2['holder_num']} -> {p1['holder_num']} -> {p0['holder_num']}"
        ),
        extra={
            "end_dates": [
                p2["end_date"].isoformat(),
                p1["end_date"].isoformat(),
                p0["end_date"].isoformat(),
            ]
        },
    )


def evaluate_symbol_five_lights_and_three_positives(
    *,
    ts_code: str,
    as_of_date: date,
    is_bj: bool,
    sw_l1_code: str | None,
    is_st: bool | None,
    is_delisting_period: bool | None,
    effective_name: str | None,
    latest_trade_date: date | None,
    pledge_rows: list[dict[str, Any]],
    holdertrade_rows: list[dict[str, Any]],
    float_share_by_date: dict[date, float],
    block_rows: list[dict[str, Any]],
    close_by_date: dict[date, float],
    income_periods: dict[date, PitPeriodRecord],
    bs_periods: dict[date, PitPeriodRecord],
    cf_periods: dict[date, PitPeriodRecord],
    repurchase_rows: list[dict[str, Any]],
    inst_1d_agg: dict[tuple[str, date], dict[str, Any]],
    recent_5_trade_dates: list[date],
    holdernumber_rows: list[dict[str, Any]],
    source_status: dict[str, bool] | None = None,
    top_inst_tier_status: str = "READY",
    top_inst_missing_dates: set[date] | None = None,
    pledge_week_coverage_ratio: float | None = None,
) -> dict[str, Any]:
    """统一评估单股五维基本面排雷灯与三项正向催化标签，并编码位掩码。"""
    if is_bj or ts_code.endswith(".BJ"):
        risk_items = [
            _light_entry(
                key=spec.key,
                label=spec.label_cn,
                status="NOT_APPLICABLE",
                evidence_date=as_of_date,
                reason="NOT_APPLICABLE_FOR_BJ",
            )
            for spec in RISK_BIT_SPEC
        ]
        pos_items = [
            _light_entry(
                key=spec.key,
                label=spec.label_cn,
                status="NOT_APPLICABLE",
                evidence_date=as_of_date,
                reason="NOT_APPLICABLE_FOR_BJ",
            )
            for spec in POSITIVE_BIT_SPEC
        ]
        return {
            "ts_code": ts_code,
            "as_of_date": as_of_date.isoformat(),
            "risk_flags": 0,
            "risk_valid_mask": 0,
            "positive_flags": 0,
            "positive_valid_mask": 0,
            "risk_lights": risk_items,
            "positive_tags": pos_items,
        }

    src = source_status or {}
    risk_map = {
        "high_pledge": evaluate_high_pledge(
            pledge_rows,
            as_of_date=as_of_date,
            latest_trade_date=latest_trade_date,
            source_ready=src.get("pledge_stat", True),
            week_coverage_ratio=pledge_week_coverage_ratio,
        ),
        "heavy_reduction": evaluate_heavy_reduction(
            holdertrade_rows,
            as_of_date=as_of_date,
            float_share_by_date=float_share_by_date,
            source_ready=src.get("stk_holdertrade", True),
        ),
        "st_warning": evaluate_st_warning(
            is_st=is_st,
            is_delisting_period=is_delisting_period,
            as_of_date=as_of_date,
            effective_name=effective_name,
        ),
        "block_discount": evaluate_block_discount(
            block_rows,
            as_of_date=as_of_date,
            close_by_date=close_by_date,
            source_ready=src.get("block_trade", True),
        ),
        "cashflow_anomaly": evaluate_cashflow_anomaly(
            sw_l1_code=sw_l1_code,
            income_periods=income_periods,
            bs_periods=bs_periods,
            cf_periods=cf_periods,
        ),
    }

    pos_map = {
        "active_repurchase": evaluate_active_repurchase(
            repurchase_rows,
            as_of_date=as_of_date,
            source_ready=src.get("repurchase", True),
        ),
        "inst_net_buy_5d": evaluate_inst_net_buy_5d(
            inst_1d_agg,
            ts_code=ts_code,
            recent_5_trade_dates=recent_5_trade_dates,
            tier_status=top_inst_tier_status,
            missing_dates=top_inst_missing_dates,
        ),
        "holder_num_decline_2q": evaluate_holder_num_decline_2q(
            holdernumber_rows,
            as_of_date=as_of_date,
            source_ready=src.get("stk_holdernumber", True),
        ),
    }

    risk_flags = 0
    risk_valid_mask = 0
    risk_lights: list[dict[str, Any]] = []
    for spec in RISK_BIT_SPEC:
        item = risk_map[spec.key]
        risk_lights.append(item)
        if item["status"] in ("HIT", "CLEAR"):
            risk_valid_mask |= spec.mask
            if item["status"] == "HIT":
                risk_flags |= spec.mask

    pos_flags = 0
    pos_valid_mask = 0
    pos_tags: list[dict[str, Any]] = []
    for spec in POSITIVE_BIT_SPEC:
        item = pos_map[spec.key]
        pos_tags.append(item)
        if item["status"] in ("HIT", "CLEAR"):
            pos_valid_mask |= spec.mask
            if item["status"] == "HIT":
                pos_flags |= spec.mask

    return {
        "ts_code": ts_code,
        "as_of_date": as_of_date.isoformat(),
        "risk_flags": risk_flags,
        "risk_valid_mask": risk_valid_mask,
        "positive_flags": pos_flags,
        "positive_valid_mask": pos_valid_mask,
        "risk_lights": risk_lights,
        "positive_tags": pos_tags,
    }


def decode_bitmask_summary(
    *,
    risk_flags: int | None,
    risk_valid_mask: int | None,
    positive_flags: int | None,
    positive_valid_mask: int | None,
    is_bj: bool = False,
    sw_l1_code: str | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """从日截面位掩码快速还原五灯三正向四态摘要（供 /api/v2/stock/profile 使用）。"""
    rf = int(risk_flags or 0)
    rvm = int(risk_valid_mask or 0)
    pf = int(positive_flags or 0)
    pvm = int(positive_valid_mask or 0)
    is_financial = str(sw_l1_code or "").strip() in SW_FINANCIAL_L1_CODES

    risk_lights: list[dict[str, Any]] = []
    for spec in RISK_BIT_SPEC:
        if is_bj or (spec.key == "cashflow_anomaly" and is_financial):
            st = "NOT_APPLICABLE"
        elif (rvm & spec.mask) == 0:
            st = "UNKNOWN"
        else:
            st = "HIT" if (rf & spec.mask) else "CLEAR"
        risk_lights.append(
            {
                "key": spec.key,
                "label": spec.label_cn,
                "status": st,
                "description": spec.description,
            }
        )

    pos_tags: list[dict[str, Any]] = []
    for spec in POSITIVE_BIT_SPEC:
        if is_bj:
            st = "NOT_APPLICABLE"
        elif (pvm & spec.mask) == 0:
            st = "UNKNOWN"
        else:
            st = "HIT" if (pf & spec.mask) else "CLEAR"
        pos_tags.append(
            {
                "key": spec.key,
                "label": spec.label_cn,
                "status": st,
                "description": spec.description,
            }
        )

    return {"risk_lights": risk_lights, "positive_tags": pos_tags}


def decode_tech_risk_summary(
    *,
    tech_risk_flags: int | None,
    tech_risk_valid_mask: int | None,
    is_research_universe: bool | None = None,
    bar_state: str | None = None,
) -> list[dict[str, Any]]:
    """从日截面量价风控位掩码还原 5 维轻量量价风控灯（供 /stock/profile 与 /stocks/screen 复用）。"""
    tf = int(tech_risk_flags or 0)
    tvm = int(tech_risk_valid_mask or 0)
    not_app = (is_research_universe is False) or (
        bar_state is not None and str(bar_state) != "ACTUAL"
    )
    out: list[dict[str, Any]] = []
    for spec in TECH_RISK_BIT_SPEC:
        if not_app:
            st = "NOT_APPLICABLE"
        elif (tvm & spec.mask) == 0:
            st = "UNKNOWN"
        else:
            st = "HIT" if (tf & spec.mask) else "CLEAR"
        out.append(
            {
                "key": spec.key,
                "label": spec.label_cn,
                "status": st,
                "description": spec.description,
            }
        )
    return out


def decode_watch_alert_summary(
    *,
    alert_flags: int | None,
    alert_valid_mask: int | None,
    sw_l1_code: str | None = None,
    is_bj: bool = False,
) -> list[dict[str, Any]]:
    """从观察池双层 10 灯位图（bits 0-4 基本面 + bits 8-12 量价）还原五态警示明细（区分 NOT_APPLICABLE 与 UNKNOWN）。"""
    af = int(alert_flags or 0)
    avm = int(alert_valid_mask or 0)
    is_financial = str(sw_l1_code or "").strip() in SW_FINANCIAL_L1_CODES
    out: list[dict[str, Any]] = []
    for spec in RISK_BIT_SPEC:
        bit_mask = spec.mask
        if (avm & bit_mask) == 0:
            if is_bj or (spec.key == "cashflow_anomaly" and is_financial):
                st = "NOT_APPLICABLE"
            else:
                st = "UNKNOWN"
        else:
            st = "HIT" if (af & bit_mask) else "CLEAR"
        out.append(
            {
                "layer": "FUNDAMENTAL",
                "bit": spec.bit,
                "key": spec.key,
                "label": spec.label_cn,
                "status": st,
                "description": spec.description,
            }
        )
    for spec in TECH_RISK_BIT_SPEC:
        bit_pos = WATCH_TECH_RISK_BIT_OFFSET + spec.bit
        bit_mask = 1 << bit_pos
        if (avm & bit_mask) == 0:
            st = "UNKNOWN"
        else:
            st = "HIT" if (af & bit_mask) else "CLEAR"
        out.append(
            {
                "layer": "TECH",
                "bit": bit_pos,
                "key": spec.key,
                "label": spec.label_cn,
                "status": st,
                "description": spec.description,
            }
        )
    return out
