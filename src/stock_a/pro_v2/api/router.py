"""Tushare Pro V2 只读/调度核心路由实现（工作项 06–09 首个页面闭环核心集）。

覆盖路由：
- GET  /api/v2/catalog           空湖可达初始化，返回可选交易日与覆盖度
- GET  /api/v2/status            日级总态与 wave_source_status 逐源明细（历史日不返今日态）
- GET  /api/v2/stocks/resolve    代码/中文名/纯6位歧义/退市T码/.BJ 解析
- GET  /api/v2/stock/kline       日/周/月双坐标 K 线（动态 T 日 QFQ、RAW 隐线提示）
- GET  /api/v2/stock/profile     个股完整 Core/Profile、RPS、估值分位与落选原因（含普通落选股）
- POST /api/v2/stocks/screen     截面筛选与分页（支持全池含落选股查看）
- GET  /api/v2/initialize/status 查询数据湖初始化状态
- POST /api/v2/initialize/run    触发最小初始化
- GET  /api/v2/jobs/runs         任务运行审计列表
- POST /api/v2/jobs/trigger      触发一键补日（含断档/单源补缺）
- GET  /api/v2/diagnostics       当前库名（stock_a_v2）、数据截止与缺口诊断
"""

from __future__ import annotations

import math
from collections.abc import Callable
from datetime import date, timedelta
from typing import Any

from fastapi import APIRouter, Query, Response
from pydantic import BaseModel, ConfigDict, Field

from stock_a.pro_v2.api.serializers import (
    build_v2_envelope,
    dumps_strict_json,
    sanitize_json_value,
)
from stock_a.pro_v2.client.tushare_market_fetcher import normalize_ts_code
from stock_a.pro_v2.compute.chips_lights_engine import decode_bitmask_summary
from stock_a.pro_v2.compute.financial_pit_engine import filter_pit_dividends
from stock_a.pro_v2.compute.fund_flow_engine import compute_rolling_moneyflow_summary
from stock_a.pro_v2.config import PRO_V2_TARGET_DB, ProV2Config, load_pro_v2_config
from stock_a.research.fundamental import compare_reports
from stock_a.pro_v2.lake.duckdb_reader import DuckDBReader, LakeUninitializedError
from stock_a.pro_v2.scheduler.pg_state import (
    connect_v2,
    get_active_snapshot,
    list_job_runs,
    list_missing_wave_sources,
    list_wave_source_statuses_for_date,
    list_wave_watermarks_for_date,
)
from stock_a.pro_v2.scheduler.wave_orchestrator import WaveOrchestrator


def _parse_date_param(raw: Any, label: str, *, required: bool = False) -> date | None:
    if raw is None or str(raw).strip() == "":
        if required:
            raise ValueError(f"缺少必填日期参数：{label}")
        return None
    text = str(raw).strip()
    try:
        parsed = date.fromisoformat(text)
    except ValueError as err:
        raise ValueError(f"日期参数 {label} 格式非法（需 YYYY-MM-DD）：{text}") from err
    if parsed.isoformat() != text:
        raise ValueError(f"日期参数 {label} 须为 YYYY-MM-DD：{text}")
    return parsed


def _parse_int_param(
    raw: Any, default: int, *, min_value: int = 0, max_value: int = 5000
) -> int:
    if raw is None or str(raw).strip() == "":
        return default
    if isinstance(raw, bool):
        raise ValueError(f"整数参数不接受布尔值：{raw}")
    try:
        val = int(raw)
    except (TypeError, ValueError) as err:
        raise ValueError(f"整数参数非法：{raw}") from err
    if val < min_value or val > max_value:
        raise ValueError(f"参数超出允许范围 [{min_value}, {max_value}]：{val}")
    return val


def _parse_bool_param(raw: Any, default: bool = False) -> bool:
    if raw is None:
        return default
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, str):
        low = raw.strip().lower()
        if low in {"true", "1"}:
            return True
        if low in {"false", "0", ""}:
            return False
    raise ValueError(f"布尔参数非法：{raw}")


def _clean_num(val: Any) -> float | None:
    if val is None:
        return None
    f = float(val)
    return None if (math.isnan(f) or math.isinf(f)) else f


def _pure_code(ts_code: str) -> str:
    return ts_code.split(".", 1)[0] if "." in ts_code else ts_code


class ProV2ApiRouter:
    """进程级唯一 V2 API 路由分发器（零访问老库 stock_a）。"""

    def __init__(
        self,
        *,
        config: ProV2Config | None = None,
        dsn: str | None = None,
        reader: DuckDBReader | None = None,
        orchestrator: WaveOrchestrator | None = None,
    ) -> None:
        self.config = config or load_pro_v2_config(
            ensure_lake_dirs=True, validate_volume=True
        )
        self.dsn = dsn
        self.reader = reader or DuckDBReader(config=self.config, dsn=self.dsn)
        self.orchestrator = orchestrator or WaveOrchestrator(
            config=self.config, dsn=self.dsn
        )

    def close(self) -> None:
        self.reader.close_all()

    # ---------- GET /api/v2/catalog ----------
    def _get_catalog(self) -> dict[str, Any]:
        try:
            with self.reader.leased_cursor() as leased:
                cs_src = leased.read_parquet_sql("daily_cross_section")
                rows = leased.cursor.execute(
                    f"""
                    SELECT
                        trade_date,
                        COUNT(*) AS total_count,
                        SUM(CASE WHEN bar_state = 'ACTUAL' THEN 1 ELSE 0 END) AS actual_count,
                        SUM(CASE WHEN is_research_universe THEN 1 ELSE 0 END) AS universe_count
                    FROM {cs_src}
                    WHERE (? IS NULL OR trade_date <= ?)
                    GROUP BY trade_date
                    HAVING SUM(CASE WHEN bar_state = 'ACTUAL' THEN 1 ELSE 0 END) > 0
                    ORDER BY trade_date ASC
                    """,
                    [leased.latest_trade_date, leased.latest_trade_date],
                ).fetchall()
                dates = [
                    r[0].isoformat() if isinstance(r[0], date) else str(r[0])
                    for r in rows
                ]
                versions = [
                    {
                        "session_date": d,
                        "total_count": int(r[1]),
                        "actual_count": int(r[2]),
                        "universe_count": int(r[3]),
                        "raw_coverage_status": "COMPLETE" if int(r[2]) > 0 else "EMPTY",
                        "qfq_coverage_status": "COMPLETE" if int(r[2]) > 0 else "EMPTY",
                    }
                    for d, r in zip(dates, rows, strict=True)
                ]
                latest_td = (
                    dates[-1]
                    if dates
                    else (
                        leased.latest_trade_date.isoformat()
                        if leased.latest_trade_date
                        else None
                    )
                )
                return build_v2_envelope(
                    {
                        "initialized": True,
                        "state": "READY" if dates else "EMPTY_SNAPSHOT",
                        "engine": "PRO_V2",
                        "database": PRO_V2_TARGET_DB,
                        "latest_trade_date": latest_td,
                        "dates": dates,
                        "core_ready_dates": dates,
                        "versions": versions,
                        "snapshot_dir": leased.snapshot_dir,
                    },
                    snapshot_seq=leased.snapshot_seq,
                    trade_date=latest_td,
                )
        except LakeUninitializedError:
            return build_v2_envelope(
                {
                    "initialized": False,
                    "state": "LAKE_UNINITIALIZED",
                    "engine": "PRO_V2",
                    "database": PRO_V2_TARGET_DB,
                    "latest_trade_date": None,
                    "dates": [],
                    "core_ready_dates": [],
                    "versions": [],
                    "message": "数据湖尚未初始化，请前往「数据初始化」完成首次冷启动。",
                },
                snapshot_seq=0,
                trade_date=None,
            )

    # ---------- GET /api/v2/status ----------
    def _get_status(self, query: dict[str, str]) -> dict[str, Any]:
        req_date = _parse_date_param(query.get("trade_date"), "trade_date")
        with connect_v2(config=self.config, dsn=self.dsn, read_only=True) as conn:
            active = get_active_snapshot(conn)
            if active is None:
                return build_v2_envelope(
                    {
                        "initialized": False,
                        "state": "LAKE_UNINITIALIZED",
                        "day_status": "LAKE_UNINITIALIZED",
                        "waves": [],
                        "sources": [],
                        "running_async": self.orchestrator.is_running_async(),
                    },
                    snapshot_seq=0,
                    trade_date=None,
                )
            eff_date = req_date or active.latest_trade_date
            if eff_date is None:
                return build_v2_envelope(
                    {
                        "initialized": True,
                        "state": "EMPTY_SNAPSHOT",
                        "day_status": "EMPTY_SNAPSHOT",
                        "waves": [],
                        "sources": [],
                        "running_async": self.orchestrator.is_running_async(),
                    },
                    snapshot_seq=active.snapshot_seq,
                    trade_date=None,
                )
            # 严格按所请求的历史日/目标日查询，绝不拿今日状态冒充历史日
            waves = list_wave_watermarks_for_date(conn, trade_date=eff_date)
            sources = list_wave_source_statuses_for_date(conn, trade_date=eff_date)
            w1_row = next((w for w in waves if w["wave_code"] == "W1"), None)
            if w1_row is None:
                day_status = "NOT_COMPUTED"
            elif w1_row["status"] == "READY":
                day_status = "CORE_READY"
            else:
                day_status = w1_row["status"]
            return build_v2_envelope(
                {
                    "initialized": True,
                    "state": "READY",
                    "day_status": day_status,
                    "is_historical_view": (
                        active.latest_trade_date is not None
                        and eff_date < active.latest_trade_date
                    ),
                    "latest_trade_date": (
                        active.latest_trade_date.isoformat()
                        if active.latest_trade_date
                        else None
                    ),
                    "waves": waves,
                    "sources": sources,
                    "running_async": self.orchestrator.is_running_async(),
                },
                snapshot_seq=active.snapshot_seq,
                trade_date=eff_date,
            )

    # ---------- GET /api/v2/stocks/resolve ----------
    def _get_stocks_resolve(self, query: dict[str, str]) -> dict[str, Any]:
        q = (query.get("query") or query.get("q") or "").strip()
        if not q:
            raise ValueError("缺少搜索词参数 query")
        limit = _parse_int_param(query.get("limit"), 12, min_value=1, max_value=50)
        as_of = _parse_date_param(query.get("trade_date"), "trade_date")

        with self.reader.leased_cursor() as leased:
            eff_date = as_of or leased.latest_trade_date
            sb_src = leased.read_parquet_sql("dims/stock_basic")
            cs_src = leased.read_parquet_sql("daily_cross_section")
            nc_src = leased.read_parquet_sql("dims/namechange")

            q_upper = q.upper()
            like_pat = f"%{q_upper}%"
            sql = f"""
                WITH sb AS (
                    SELECT ts_code, symbol, name, market, exchange, list_status, is_bj
                    FROM {sb_src}
                ),
                nc AS (
                    SELECT ts_code, name AS eff_name
                    FROM {nc_src}
                    WHERE ? IS NOT NULL
                      AND start_date <= ?
                      AND (end_date IS NULL OR end_date >= ?)
                      AND (ann_date IS NULL OR ann_date <= ?)
                    QUALIFY ROW_NUMBER() OVER (PARTITION BY ts_code ORDER BY start_date DESC NULLS LAST, ann_date DESC NULLS LAST) = 1
                ),
                cs AS (
                    SELECT ts_code, bar_state, is_research_universe, is_st, raw_close, pct_chg, exclusion_reason
                    FROM {cs_src}
                    WHERE trade_date = ?
                )
                SELECT
                    sb.ts_code,
                    sb.symbol,
                    COALESCE(nc.eff_name, sb.name) AS display_name,
                    sb.market,
                    sb.exchange,
                    sb.list_status,
                    COALESCE(sb.is_bj, FALSE) AS is_bj,
                    COALESCE(cs.is_research_universe, NOT COALESCE(sb.is_bj, FALSE)) AS is_research_universe,
                    COALESCE(cs.bar_state, 'UNKNOWN') AS bar_state,
                    COALESCE(cs.is_st, FALSE) AS is_st,
                    cs.raw_close,
                    cs.pct_chg,
                    cs.exclusion_reason,
                    CASE
                        WHEN UPPER(sb.ts_code) = ? THEN 0
                        WHEN UPPER(sb.symbol) = ? THEN 1
                        WHEN UPPER(COALESCE(nc.eff_name, sb.name)) = ? THEN 2
                        WHEN UPPER(sb.symbol) LIKE ? THEN 3
                        ELSE 4
                    END AS match_rank
                FROM sb
                LEFT JOIN nc ON sb.ts_code = nc.ts_code
                LEFT JOIN cs ON sb.ts_code = cs.ts_code
                WHERE UPPER(sb.ts_code) LIKE ?
                   OR UPPER(sb.symbol) LIKE ?
                   OR UPPER(COALESCE(nc.eff_name, sb.name)) LIKE ?
                   OR UPPER(sb.name) LIKE ?
                ORDER BY match_rank ASC, sb.ts_code ASC
                LIMIT ?
            """
            prefix_pat = f"{q_upper}%"
            rows = leased.cursor.execute(
                sql,
                [
                    eff_date,
                    eff_date,
                    eff_date,
                    eff_date,
                    eff_date,
                    q_upper,
                    q_upper,
                    q_upper,
                    prefix_pat,
                    like_pat,
                    like_pat,
                    like_pat,
                    like_pat,
                    limit,
                ],
            ).fetchall()

            candidates = [
                {
                    "ts_code": str(r[0]),
                    "code": _pure_code(str(r[0])),
                    "symbol": str(r[1] or _pure_code(str(r[0]))),
                    "source_symbol": str(r[0]),
                    "name": str(r[2] or ""),
                    "market": str(r[3] or ""),
                    "exchange": str(r[4] or ""),
                    "list_status": str(r[5] or ""),
                    "is_bj": bool(r[6]),
                    "is_research_universe": bool(r[7]),
                    "formal_research_eligible": bool(r[7]),
                    "bar_state": str(r[8]),
                    "target_bar_present": str(r[8]) == "ACTUAL",
                    "is_st": bool(r[9]),
                    "raw_close": _clean_num(r[10]),
                    "pct_chg": _clean_num(r[11]),
                    "exclusion_reason": r[12],
                }
                for r in rows
            ]
            exact_pure_matches = [c for c in candidates if c["code"].upper() == q_upper]
            return build_v2_envelope(
                {
                    "query": q,
                    "ambiguous": len(exact_pure_matches) > 1,
                    "candidates": candidates,
                    "total": len(candidates),
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=eff_date,
            )

    # ---------- GET /api/v2/stock/kline ----------
    def _get_stock_kline(self, query: dict[str, str]) -> dict[str, Any]:
        raw_code = (query.get("ts_code") or query.get("symbol") or "").strip()
        if not raw_code:
            raise ValueError("缺少证券代码参数 ts_code")
        ts_code = normalize_ts_code(raw_code)
        coord = (query.get("coord") or "QFQ").strip().upper()
        period = (query.get("period") or "daily").strip().lower()
        limit = _parse_int_param(query.get("limit"), 750, min_value=1, max_value=20000)
        as_of = _parse_date_param(query.get("trade_date"), "trade_date")

        # 单租约读取 K 线（as_of=None 时在同租约内取快照最新交易日，消除两次独立 leased_cursor 竞态）
        res = self.reader.get_kline(
            ts_code,
            as_of_date=as_of,
            coord=coord,
            period=period,
            limit=limit,
        )
        coord_notice = (
            "未复权（RAW）坐标展示真实历史交易价格，按合同隐藏均线与技术叠加线，避免除权跳空产生视觉误导。"
            if coord == "RAW"
            else (
                "动态前复权（QFQ）严格以当前所选研究日复权因子锚定，绝不引入 T+1 之后未来复权信息。"
                if coord == "QFQ"
                else "静态后复权（HFQ）坐标用于跨年连续收益与技术结构计算。"
            )
        )
        res["code"] = _pure_code(ts_code)
        res["coord_notice"] = coord_notice
        res["trade_date"] = res["as_of_date"]
        return sanitize_json_value(res)

    # ---------- GET /api/v2/stock/profile ----------
    def _get_stock_profile(self, query: dict[str, str]) -> dict[str, Any]:
        raw_code = (query.get("ts_code") or query.get("symbol") or "").strip()
        if not raw_code:
            raise ValueError("缺少证券代码参数 ts_code")
        ts_code = normalize_ts_code(raw_code)
        as_of = _parse_date_param(query.get("trade_date"), "trade_date")

        with self.reader.leased_cursor() as leased:
            eff_date = as_of or leased.latest_trade_date
            if eff_date is None:
                raise LakeUninitializedError("当前快照暂无交易日数据")
            sb_src = leased.read_parquet_sql("dims/stock_basic")
            cs_src = leased.read_parquet_sql("daily_cross_section")
            pf_src = leased.read_parquet_sql("price_features_by_sym")
            nc_src = leased.read_parquet_sql("dims/namechange")

            sb_row = leased.cursor.execute(
                f"SELECT ts_code, symbol, name, area, industry, market, exchange, list_status, list_date, delist_date, is_bj "
                f"FROM {sb_src} WHERE ts_code = ? LIMIT 1",
                [ts_code],
            ).fetchone()
            if sb_row is None:
                raise ValueError(f"未在证券基础名录中找到：{ts_code}")

            nc_row = leased.cursor.execute(
                f"SELECT name, is_st, is_delisting_period FROM {nc_src} "
                f"WHERE ts_code = ? AND start_date <= ? "
                f"AND (end_date IS NULL OR end_date >= ?) "
                f"AND (ann_date IS NULL OR ann_date <= ?) "
                f"ORDER BY start_date DESC NULLS LAST, ann_date DESC NULLS LAST LIMIT 1",
                [ts_code, eff_date, eff_date, eff_date],
            ).fetchone()

            cs_row = leased.cursor.execute(
                f"""
                SELECT
                    bar_state, is_research_universe, is_bj, is_st,
                    sw_l1_code, sw_l2_code, sw_l3_code,
                    raw_close, pct_chg, raw_amount,
                    turnover_rate, turnover_rate_f, turnover_pct60,
                    total_mv, circ_mv, pe_ttm, pb, ps_ttm, dv_ttm,
                    pe_ttm_pct5y, pb_pct5y, dv_ttm_pct5y,
                    rps5, rps5_chg1, rps5_chg3, rps20, rps20_chg1, rps20_chg3,
                    rps60, rps120, ma_bull, exclusion_reason,
                    d0_signal, d1_structure, d2_state, active_d2_episode_count,
                    risk_lower_bound, risk_upper_bound,
                    improvement_age_status, improvement_age_sessions, priority_v1_rank,
                    risk_flags, risk_valid_mask, positive_flags, positive_valid_mask,
                    f_score, sue, sloan_accrual, moneyflow_net_yuan, moneyflow_net_ratio
                FROM {cs_src}
                WHERE ts_code = ? AND trade_date = ?
                LIMIT 1
                """,
                [ts_code, eff_date],
            ).fetchone()

            pf_row = leased.cursor.execute(
                f"""
                SELECT
                    bar_state, adj_factor, raw_open, raw_high, raw_low, raw_close, raw_vol, raw_amount,
                    hfq_ma5, hfq_ma10, hfq_ma20, hfq_ma60, hfq_ma120, hfq_ma250,
                    hfq_atr20, hfq_prior_high20, ret1, ret3, ret5, ret20
                FROM {pf_src}
                WHERE ts_code = ? AND trade_date = ?
                LIMIT 1
                """,
                [ts_code, eff_date],
            ).fetchone()

            display_name = (
                str(nc_row[0]) if (nc_row and nc_row[0]) else str(sb_row[2] or "")
            )
            basic_info = {
                "ts_code": str(sb_row[0]),
                "code": _pure_code(str(sb_row[0])),
                "name": display_name,
                "area": sb_row[3],
                "industry": sb_row[4],
                "market": sb_row[5],
                "exchange": sb_row[6],
                "list_status": sb_row[7],
                "list_date": sb_row[8].isoformat()
                if isinstance(sb_row[8], date)
                else None,
                "delist_date": sb_row[9].isoformat()
                if isinstance(sb_row[9], date)
                else None,
                "is_bj": bool(sb_row[10]),
                "is_st": bool(cs_row[3])
                if cs_row is not None
                else bool(nc_row[1] if nc_row else False),
                "is_delisting_period": bool(nc_row[2]) if nc_row else False,
            }

            if cs_row is None:
                profile_data = {
                    "present": False,
                    "bar_state": str(pf_row[0]) if pf_row else "UNKNOWN",
                    "is_research_universe": None,
                    "exclusion_reason": "目标研究日暂无该股截面计算记录（可能未上市、已退市或尚未计算该日）",
                }
            else:
                profile_data = {
                    "present": True,
                    "bar_state": str(cs_row[0]),
                    "is_research_universe": bool(cs_row[1]),
                    "is_bj": bool(cs_row[2]),
                    "is_st": bool(cs_row[3]),
                    "sw_l1_code": cs_row[4],
                    "sw_l2_code": cs_row[5],
                    "sw_l3_code": cs_row[6],
                    "raw_close": _clean_num(cs_row[7]),
                    "pct_chg": _clean_num(cs_row[8]),
                    "raw_amount": _clean_num(cs_row[9]),
                    "turnover_rate": _clean_num(cs_row[10]),
                    "turnover_rate_f": _clean_num(cs_row[11]),
                    "turnover_pct60": _clean_num(cs_row[12]),
                    "total_mv": _clean_num(cs_row[13]),
                    "circ_mv": _clean_num(cs_row[14]),
                    "pe_ttm": _clean_num(cs_row[15]),
                    "pb": _clean_num(cs_row[16]),
                    "ps_ttm": _clean_num(cs_row[17]),
                    "dv_ttm": _clean_num(cs_row[18]),
                    "pe_ttm_pct5y": _clean_num(cs_row[19]),
                    "pb_pct5y": _clean_num(cs_row[20]),
                    "dv_ttm_pct5y": _clean_num(cs_row[21]),
                    "rps5": _clean_num(cs_row[22]),
                    "rps5_chg1": _clean_num(cs_row[23]),
                    "rps5_chg3": _clean_num(cs_row[24]),
                    "rps20": _clean_num(cs_row[25]),
                    "rps20_chg1": _clean_num(cs_row[26]),
                    "rps20_chg3": _clean_num(cs_row[27]),
                    "rps60": _clean_num(cs_row[28]),
                    "rps120": _clean_num(cs_row[29]),
                    "ma_bull": cs_row[30],
                    "exclusion_reason": str(cs_row[31] or "未提供落选解释"),
                    "d0_signal": cs_row[32],
                    "d1_structure": cs_row[33],
                    "d2_state": cs_row[34],
                    "active_d2_episode_count": int(cs_row[35])
                    if cs_row[35] is not None
                    else 0,
                    "risk_lower_bound": _clean_num(cs_row[36]),
                    "risk_upper_bound": _clean_num(cs_row[37]),
                    "improvement_age_status": cs_row[38],
                    "improvement_age_sessions": int(cs_row[39])
                    if cs_row[39] is not None
                    else None,
                    "priority_v1_rank": int(cs_row[40])
                    if cs_row[40] is not None
                    else None,
                    "risk_flags": int(cs_row[41]) if cs_row[41] is not None else 0,
                    "risk_valid_mask": int(cs_row[42]) if cs_row[42] is not None else 0,
                    "positive_flags": int(cs_row[43]) if cs_row[43] is not None else 0,
                    "positive_valid_mask": int(cs_row[44])
                    if cs_row[44] is not None
                    else 0,
                    "f_score": int(cs_row[45]) if cs_row[45] is not None else None,
                    "sue": _clean_num(cs_row[46]),
                    "sloan_accrual": _clean_num(cs_row[47]),
                    "moneyflow_net_yuan": _clean_num(cs_row[48]),
                    "moneyflow_net_ratio": _clean_num(cs_row[49]),
                    "five_lights": decode_bitmask_summary(
                        risk_flags=cs_row[41],
                        risk_valid_mask=cs_row[42],
                        positive_flags=cs_row[43],
                        positive_valid_mask=cs_row[44],
                        is_bj=bool(cs_row[2]),
                        sw_l1_code=cs_row[4],
                    ),
                }

            technical = None
            if pf_row is not None:
                adj = _clean_num(pf_row[1])
                scale = (1.0 / adj) if (adj and adj > 0) else None
                technical = {
                    "adj_factor": adj,
                    "raw_open": _clean_num(pf_row[2]),
                    "raw_high": _clean_num(pf_row[3]),
                    "raw_low": _clean_num(pf_row[4]),
                    "raw_close": _clean_num(pf_row[5]),
                    "raw_vol": _clean_num(pf_row[6]),
                    "raw_amount": _clean_num(pf_row[7]),
                    "qfq_ma5": (_clean_num(pf_row[8]) * scale)
                    if (scale and pf_row[8] is not None)
                    else None,
                    "qfq_ma10": (_clean_num(pf_row[9]) * scale)
                    if (scale and pf_row[9] is not None)
                    else None,
                    "qfq_ma20": (_clean_num(pf_row[10]) * scale)
                    if (scale and pf_row[10] is not None)
                    else None,
                    "qfq_ma60": (_clean_num(pf_row[11]) * scale)
                    if (scale and pf_row[11] is not None)
                    else None,
                    "qfq_atr20": (_clean_num(pf_row[14]) * scale)
                    if (scale and pf_row[14] is not None)
                    else None,
                    "qfq_prior_high20": (_clean_num(pf_row[15]) * scale)
                    if (scale and pf_row[15] is not None)
                    else None,
                    "ret1": _clean_num(pf_row[16]),
                    "ret3": _clean_num(pf_row[17]),
                    "ret5": _clean_num(pf_row[18]),
                    "ret20": _clean_num(pf_row[19]),
                }

            # 附加当日 D2 活跃周期、Radar 变化与 Near-Miss 研究上下文（仅表物理不存在时跳过，绝不静默吞异常）
            d2_episodes: list[dict[str, Any]] = []
            radar_events: list[dict[str, Any]] = []
            near_miss_items: list[dict[str, Any]] = []
            if leased.has_table("d2_episode_state"):
                d2_src = leased.read_parquet_sql("d2_episode_state")
                for er in leased.cursor.execute(
                    f"""
                    SELECT episode_id, parent_episode_id, episode_class, scenario, state,
                           birth_date, invalidation_line, age_sessions, health_bucket,
                           validity, freshness, tracking, is_active, is_primary, transitions
                    FROM {d2_src}
                    WHERE ts_code = ? AND trade_date = ?
                    ORDER BY is_primary DESC, birth_date DESC
                    LIMIT 20
                    """,
                    [ts_code, eff_date],
                ).fetchall():
                    d2_episodes.append(
                        {
                            "episode_id": str(er[0]),
                            "parent_episode_id": er[1],
                            "episode_class": er[2],
                            "scenario": er[3],
                            "state": er[4],
                            "birth_date": er[5].isoformat() if er[5] else None,
                            "invalidation_line": _clean_num(er[6]),
                            "age_sessions": int(er[7] or 0),
                            "health_bucket": er[8],
                            "validity": er[9],
                            "freshness": er[10],
                            "tracking": er[11],
                            "is_active": bool(er[12]),
                            "is_primary": bool(er[13]),
                            "transitions": [
                                x for x in str(er[14] or "").split(",") if x
                            ],
                        }
                    )
            if leased.has_table("stock_radar_events"):
                rd_src = leased.read_parquet_sql("stock_radar_events")
                for rr in leased.cursor.execute(
                    f"""
                    SELECT event_type, scenario, is_primary_event, priority_rank,
                           why_now, waiting_for, invalid_if, annotations,
                           risk_level, risk_lower_bound, risk_upper_bound, risk_primary_reason,
                           exposure_flags, exposure_quality
                    FROM {rd_src}
                    WHERE entity_type = 'STOCK' AND entity_id = ? AND trade_date = ?
                    ORDER BY is_primary_event DESC
                    LIMIT 10
                    """,
                    [ts_code, eff_date],
                ).fetchall():
                    radar_events.append(
                        {
                            "event_type": rr[0],
                            "scenario": rr[1],
                            "is_primary_event": bool(rr[2]),
                            "priority_rank": int(rr[3]) if rr[3] is not None else None,
                            "why_now": rr[4],
                            "waiting_for": rr[5],
                            "invalid_if": rr[6],
                            "annotations": [
                                x for x in str(rr[7] or "").split(",") if x
                            ],
                            "risk_level": rr[8],
                            "risk_lower_bound": rr[9],
                            "risk_upper_bound": rr[10],
                            "risk_primary_reason": rr[11],
                            "exposure_flags": [
                                x for x in str(rr[12] or "").split(",") if x
                            ],
                            "exposure_quality": rr[13],
                        }
                    )
            if leased.has_table("stock_near_miss"):
                nm_src = leased.read_parquet_sql("stock_near_miss")
                for nr in leased.cursor.execute(
                    f"""
                    SELECT scenario, path_id, failed_predicate_id, soft_kind,
                           actual_value, threshold_value, operator, distance, tolerance, normalized_distance
                    FROM {nm_src}
                    WHERE ts_code = ? AND trade_date = ?
                    ORDER BY normalized_distance ASC
                    LIMIT 10
                    """,
                    [ts_code, eff_date],
                ).fetchall():
                    near_miss_items.append(
                        {
                            "scenario": nr[0],
                            "path_id": nr[1],
                            "failed_predicate_id": nr[2],
                            "soft_kind": nr[3],
                            "actual_value": _clean_num(nr[4]),
                            "threshold_value": _clean_num(nr[5]),
                            "operator": nr[6],
                            "distance": _clean_num(nr[7]),
                            "tolerance": _clean_num(nr[8]),
                            "normalized_distance": _clean_num(nr[9]),
                        }
                    )

            return build_v2_envelope(
                {
                    "basic": basic_info,
                    "profile": profile_data,
                    "technical": technical,
                    "research_context": {
                        "d2_episodes": d2_episodes,
                        "radar_events": radar_events,
                        "near_miss": near_miss_items,
                    },
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=eff_date,
            )

    def _get_stock_tab(self, query: dict[str, str]) -> dict[str, Any]:
        """工作项 23：个股 3 个按需懒加载深度详情 Tab（name=fund|finance|chips），严格防未来穿越。"""
        raw_code = (query.get("ts_code") or query.get("symbol") or "").strip()
        if not raw_code:
            raise ValueError("缺少必需参数 ts_code")
        ts_code = normalize_ts_code(raw_code)
        tab_name = (query.get("name") or "").strip().lower()
        if tab_name not in ("fund", "finance", "chips"):
            raise ValueError("参数 name 仅支持 fund / finance / chips")
        as_of = _parse_date_param(query.get("trade_date"), "trade_date")
        limit = _parse_int_param(query.get("limit"), 60, min_value=1, max_value=250)

        with self.reader.leased_cursor() as leased:
            eff_date = as_of or leased.latest_trade_date
            if eff_date is None:
                raise LakeUninitializedError("当前快照暂无交易日数据")

            if tab_name == "fund":
                mf_rows: list[dict[str, Any]] = []
                if leased.has_table("symbol_details/moneyflow_margin"):
                    mf_src = leased.read_parquet_sql("symbol_details/moneyflow_margin")
                    cs_join = ""
                    amt_sel = "NULL::DOUBLE"
                    if leased.has_table("daily_cross_section"):
                        cs_src = leased.read_parquet_sql("daily_cross_section")
                        cs_join = f"LEFT JOIN {cs_src} cs ON cs.ts_code = m.ts_code AND cs.trade_date = m.trade_date"
                        amt_sel = "cs.raw_amount"
                    raw_rows = leased.cursor.execute(
                        f"""
                        SELECT m.trade_date, m.moneyflow_net_yuan, m.moneyflow_net_ratio,
                               {amt_sel} AS raw_amount,
                               m.rzye, m.rzmre, m.rzche, m.rqye, m.rzrqye
                        FROM {mf_src} m
                        {cs_join}
                        WHERE m.ts_code = ? AND m.trade_date <= ?
                        ORDER BY m.trade_date DESC
                        LIMIT ?
                        """,
                        [ts_code, eff_date, limit],
                    ).fetchall()
                    # 按升序补算余额差交叉核验列
                    asc_rows = list(reversed(raw_rows))
                    prev_rzye: float | None = None
                    enriched: list[dict[str, Any]] = []
                    for r in asc_rows:
                        rzye = _clean_num(r[4])
                        rzmre = _clean_num(r[5])
                        rzche = _clean_num(r[6])
                        net_buy = (
                            (rzmre - rzche)
                            if (rzmre is not None and rzche is not None)
                            else None
                        )
                        rzye_diff = (
                            (rzye - prev_rzye)
                            if (rzye is not None and prev_rzye is not None)
                            else None
                        )
                        prev_rzye = rzye
                        enriched.append(
                            {
                                "trade_date": r[0].isoformat() if r[0] else None,
                                "moneyflow_net_yuan": _clean_num(r[1]),
                                "moneyflow_net_ratio": _clean_num(r[2]),
                                "raw_amount": _clean_num(r[3]),
                                "rzye": rzye,
                                "rzmre": rzmre,
                                "rzche": rzche,
                                "margin_net_buy": net_buy,
                                "rzye_diff": rzye_diff,
                                "rqye": _clean_num(r[7]),
                                "rzrqye": _clean_num(r[8]),
                            }
                        )
                    rolling_summary = compute_rolling_moneyflow_summary(
                        [
                            {
                                "trade_date": x["trade_date"],
                                "moneyflow_net_yuan": x["moneyflow_net_yuan"],
                                "raw_amount": x["raw_amount"],
                            }
                            for x in enriched
                            if x["trade_date"] is not None
                        ]
                    )
                    mf_rows = list(reversed(enriched))
                else:
                    rolling_summary = compute_rolling_moneyflow_summary([])

                top_inst_rows: list[dict[str, Any]] = []
                if leased.has_table("symbol_details/top_list_inst"):
                    ti_src = leased.read_parquet_sql("symbol_details/top_list_inst")
                    start_60 = eff_date - timedelta(days=95)
                    for tr in leased.cursor.execute(
                        f"""
                        SELECT trade_date, board_span, seq_no, exalter, side, buy, sell, net_buy, reason
                        FROM {ti_src}
                        WHERE ts_code = ? AND trade_date <= ? AND trade_date >= ?
                        ORDER BY trade_date DESC, board_span ASC, seq_no ASC
                        LIMIT ?
                        """,
                        [ts_code, eff_date, start_60, min(limit * 5, 500)],
                    ).fetchall():
                        top_inst_rows.append(
                            {
                                "trade_date": tr[0].isoformat() if tr[0] else None,
                                "board_span": tr[1],
                                "seq_no": int(tr[2]) if tr[2] is not None else 0,
                                "exalter": tr[3],
                                "side": tr[4],
                                "buy": _clean_num(tr[5]),
                                "sell": _clean_num(tr[6]),
                                "net_buy": _clean_num(tr[7]),
                                "reason": tr[8],
                            }
                        )

                return build_v2_envelope(
                    {
                        "ts_code": ts_code,
                        "tab": "fund",
                        "moneyflow_note": "主力资金为大单+特大单买减卖（元单位，按订单规模统计，不冒充机构身份）；滚动占比为区间总净额/区间总成交额",
                        "margin_note": "融资净买入 = 买入额 - 偿还额；融券余额受标的股价波动影响",
                        "rolling_moneyflow": rolling_summary,
                        "moneyflow_margin": mf_rows,
                        "top_list_inst": top_inst_rows,
                    },
                    snapshot_seq=leased.snapshot_seq,
                    trade_date=eff_date,
                )

            if tab_name == "finance":
                periods: list[dict[str, Any]] = []
                if leased.has_table("symbol_details/fundamentals_pit"):
                    fp_src = leased.read_parquet_sql("symbol_details/fundamentals_pit")
                    for fr in leased.cursor.execute(
                        f"""
                        SELECT end_date, pit_ann_date, update_flag, revenue, n_income_attr_p,
                               n_cashflow_act, total_assets, roe, debt_to_assets,
                               current_ratio, grossprofit_margin, f_score, sue, sloan_accrual
                        FROM {fp_src}
                        WHERE ts_code = ? AND pit_ann_date <= ?
                        QUALIFY ROW_NUMBER() OVER (
                            PARTITION BY end_date
                            ORDER BY pit_ann_date DESC,
                                     CASE WHEN update_flag = '1' THEN 1 WHEN update_flag = '0' THEN 0 ELSE -1 END DESC
                        ) = 1
                        ORDER BY end_date DESC
                        LIMIT ?
                        """,
                        [ts_code, eff_date, min(limit, 40)],
                    ).fetchall():
                        periods.append(
                            {
                                "end_date": fr[0].isoformat() if fr[0] else None,
                                "pit_ann_date": fr[1].isoformat() if fr[1] else None,
                                "update_flag": fr[2],
                                "revenue": _clean_num(fr[3]),
                                "n_income_attr_p": _clean_num(fr[4]),
                                "n_cashflow_act": _clean_num(fr[5]),
                                "total_assets": _clean_num(fr[6]),
                                "roe": _clean_num(fr[7]),
                                "debt_to_assets": _clean_num(fr[8]),
                                "current_ratio": _clean_num(fr[9]),
                                "grossprofit_margin": _clean_num(fr[10]),
                                "f_score": int(fr[11]) if fr[11] is not None else None,
                                "sue": _clean_num(fr[12]),
                                "sloan_accrual": _clean_num(fr[13]),
                            }
                        )

                # 计算 FUND_CHANGE 摘要（最新可见完整期 vs 上年同期）
                fund_change: dict[str, Any] = {
                    "status": "NO_COMPARABLE_PERIOD",
                    "metrics": [],
                }
                by_end = {p["end_date"]: p for p in periods if p["end_date"]}
                complete = [
                    p
                    for p in periods
                    if p["revenue"] is not None
                    and p["n_income_attr_p"] is not None
                    and p["n_cashflow_act"] is not None
                    and p["total_assets"] is not None
                ]
                if complete:
                    cur = complete[0]
                    cur_ed = date.fromisoformat(cur["end_date"])
                    prior_ed = date(
                        cur_ed.year - 1, cur_ed.month, cur_ed.day
                    ).isoformat()
                    prev = by_end.get(prior_ed)
                    if prev:
                        from decimal import Decimal

                        metrics_out: list[dict[str, Any]] = []
                        for k, lbl, is_ratio, is_profit in (
                            ("revenue", "营业收入", False, False),
                            ("n_income_attr_p", "归母净利润", False, True),
                            ("n_cashflow_act", "经营现金流", False, True),
                            ("roe", "ROE", True, False),
                            ("grossprofit_margin", "毛利率", True, False),
                            ("debt_to_assets", "资产负债率", True, False),
                        ):
                            cv, pv = cur.get(k), prev.get(k)
                            chg = compare_reports(
                                Decimal(str(cv)) if cv is not None else None,
                                Decimal(str(pv)) if pv is not None else None,
                                ratio=is_ratio,
                                profit=is_profit,
                            )
                            metrics_out.append(
                                {
                                    "key": k,
                                    "label": lbl,
                                    "current": cv,
                                    "previous": pv,
                                    "difference": float(chg.difference)
                                    if chg.difference is not None
                                    else None,
                                    "relative_change": float(chg.relative_change)
                                    if chg.relative_change is not None
                                    else None,
                                    "percentage_points": float(chg.percentage_points)
                                    if chg.percentage_points is not None
                                    else None,
                                    "profit_transition": chg.profit_transition,
                                }
                            )
                        fund_change = {
                            "status": "COMPUTED",
                            "latest_complete_period": cur["end_date"],
                            "comparable_prior_period": prior_ed,
                            "latest_seen_period": periods[0]["end_date"],
                            "latest_period_incomplete": periods[0]["end_date"]
                            != cur["end_date"],
                            "metrics": metrics_out,
                        }

                fc_rows: list[dict[str, Any]] = []
                if leased.has_table("symbol_details/forecast_express"):
                    fe_src = leased.read_parquet_sql("symbol_details/forecast_express")
                    for er in leased.cursor.execute(
                        f"""
                        SELECT source_kind, end_date, pit_ann_date, forecast_type,
                               p_change_min, p_change_max, revenue, n_income,
                               prior_net_profit, recomputed_yoy, is_turnaround, dedu_status
                        FROM {fe_src}
                        WHERE ts_code = ? AND pit_ann_date <= ?
                        ORDER BY pit_ann_date DESC, end_date DESC
                        LIMIT 20
                        """,
                        [ts_code, eff_date],
                    ).fetchall():
                        fc_rows.append(
                            {
                                "source_kind": er[0],
                                "end_date": er[1].isoformat() if er[1] else None,
                                "pit_ann_date": er[2].isoformat() if er[2] else None,
                                "forecast_type": er[3],
                                "p_change_min": _clean_num(er[4]),
                                "p_change_max": _clean_num(er[5]),
                                "revenue": _clean_num(er[6]),
                                "n_income": _clean_num(er[7]),
                                "prior_net_profit": _clean_num(er[8]),
                                "recomputed_yoy": _clean_num(er[9]),
                                "is_turnaround": bool(er[10]),
                                "dedu_status": er[11],
                            }
                        )

                div_rows: list[dict[str, Any]] = []
                if leased.has_table("symbol_details/dividend"):
                    dv_src = leased.read_parquet_sql("symbol_details/dividend")
                    raw_div = leased.cursor.execute(
                        f"""
                        SELECT ts_code, end_date, ann_date, imp_ann_date, ex_date, div_proc, stk_div, cash_div_tax
                        FROM {dv_src}
                        WHERE ts_code = ?
                          AND (
                              (COALESCE(div_proc, '') = '实施' AND COALESCE(imp_ann_date, ann_date) <= ?)
                              OR (COALESCE(div_proc, '') <> '实施' AND ann_date <= ?)
                          )
                        """,
                        [ts_code, eff_date, eff_date],
                    ).fetchall()
                    if raw_div:
                        import polars as pl

                        div_df = pl.DataFrame(
                            [
                                {
                                    "ts_code": dr[0],
                                    "end_date": dr[1],
                                    "ann_date": dr[2],
                                    "imp_ann_date": dr[3],
                                    "ex_date": dr[4],
                                    "div_proc": dr[5],
                                    "stk_div": dr[6],
                                    "cash_div_tax": dr[7],
                                }
                                for dr in raw_div
                            ]
                        )
                        for d_item in filter_pit_dividends(div_df, as_of_date=eff_date)[
                            :20
                        ]:
                            div_rows.append(
                                {
                                    "end_date": d_item["end_date"].isoformat()
                                    if d_item["end_date"]
                                    else None,
                                    "ann_date": d_item["ann_date"].isoformat()
                                    if d_item["ann_date"]
                                    else None,
                                    "imp_ann_date": d_item["imp_ann_date"].isoformat()
                                    if d_item["imp_ann_date"]
                                    else None,
                                    "ex_date": d_item["ex_date"].isoformat()
                                    if d_item["ex_date"]
                                    else None,
                                    "div_proc": d_item["div_proc"],
                                    "ex_effective": bool(d_item["ex_effective"]),
                                    "stk_div": _clean_num(d_item["stk_div"]),
                                    "cash_div_tax": _clean_num(d_item["cash_div_tax"]),
                                }
                            )

                return build_v2_envelope(
                    {
                        "ts_code": ts_code,
                        "tab": "finance",
                        "fundamentals_pit": periods,
                        "fund_change": fund_change,
                        "forecast_express": fc_rows,
                        "dividends": div_rows,
                    },
                    snapshot_seq=leased.snapshot_seq,
                    trade_date=eff_date,
                )

            # tab_name == "chips"
            is_hist = (
                leased.latest_trade_date is not None
                and eff_date < leased.latest_trade_date
            )
            hn_rows: list[dict[str, Any]] = []
            if leased.has_table("symbol_details/holdernumber"):
                hn_src = leased.read_parquet_sql("symbol_details/holdernumber")
                for r in leased.cursor.execute(
                    f"""
                    SELECT end_date, ann_date, holder_num
                    FROM {hn_src}
                    WHERE ts_code = ? AND ann_date <= ?
                    ORDER BY end_date DESC, ann_date DESC
                    LIMIT 20
                    """,
                    [ts_code, eff_date],
                ).fetchall():
                    hn_rows.append(
                        {
                            "end_date": r[0].isoformat() if r[0] else None,
                            "ann_date": r[1].isoformat() if r[1] else None,
                            "holder_num": int(r[2]) if r[2] is not None else None,
                        }
                    )

            top10_rows: list[dict[str, Any]] = []
            if leased.has_table("symbol_details/top10"):
                t10_src = leased.read_parquet_sql("symbol_details/top10")
                for r in leased.cursor.execute(
                    f"""
                    SELECT end_date, ann_date, holder_name, hold_amount, hold_ratio,
                           hold_float_ratio, hold_change, holder_type
                    FROM {t10_src}
                    WHERE ts_code = ? AND ann_date <= ?
                    ORDER BY end_date DESC, hold_amount DESC NULLS LAST
                    LIMIT 20
                    """,
                    [ts_code, eff_date],
                ).fetchall():
                    top10_rows.append(
                        {
                            "end_date": r[0].isoformat() if r[0] else None,
                            "ann_date": r[1].isoformat() if r[1] else None,
                            "holder_name": r[2],
                            "hold_amount": _clean_num(r[3]),
                            "hold_ratio": _clean_num(r[4]),
                            "hold_float_ratio": _clean_num(r[5]),
                            "hold_change": _clean_num(r[6]),
                            "holder_type": r[7],
                        }
                    )

            ht_rows: list[dict[str, Any]] = []
            if leased.has_table("symbol_details/holdertrade"):
                ht_src = leased.read_parquet_sql("symbol_details/holdertrade")
                for r in leased.cursor.execute(
                    f"""
                    SELECT ann_date, holder_name, holder_type, in_de, change_vol, change_ratio, total_share
                    FROM {ht_src}
                    WHERE ts_code = ? AND ann_date <= ?
                    ORDER BY ann_date DESC
                    LIMIT 30
                    """,
                    [ts_code, eff_date],
                ).fetchall():
                    ht_rows.append(
                        {
                            "ann_date": r[0].isoformat() if r[0] else None,
                            "holder_name": r[1],
                            "holder_type": r[2],
                            "in_de": r[3],
                            "change_vol": _clean_num(r[4]),
                            "change_ratio": _clean_num(r[5]),
                            "total_share": _clean_num(r[6]),
                        }
                    )

            pl_rows: list[dict[str, Any]] = []
            if leased.has_table("symbol_details/pledge"):
                pl_src = leased.read_parquet_sql("symbol_details/pledge")
                for r in leased.cursor.execute(
                    f"""
                    SELECT end_date, pledge_count, unrest_pledge, rest_pledge, total_share, pledge_ratio
                    FROM {pl_src}
                    WHERE ts_code = ? AND end_date <= ?
                    ORDER BY end_date DESC
                    LIMIT 20
                    """,
                    [ts_code, eff_date],
                ).fetchall():
                    pl_rows.append(
                        {
                            "end_date": r[0].isoformat() if r[0] else None,
                            "pledge_count": int(r[1]) if r[1] is not None else None,
                            "unrest_pledge": _clean_num(r[2]),
                            "rest_pledge": _clean_num(r[3]),
                            "total_share": _clean_num(r[4]),
                            "pledge_ratio": _clean_num(r[5]),
                            "pit_caveat": "NON_PIT_END_DATE" if is_hist else None,
                        }
                    )

            rp_rows: list[dict[str, Any]] = []
            if leased.has_table("symbol_details/repurchase"):
                rp_src = leased.read_parquet_sql("symbol_details/repurchase")
                for r in leased.cursor.execute(
                    f"""
                    SELECT ann_date, end_date, proc, vol, amount, high_limit, low_limit
                    FROM {rp_src}
                    WHERE ts_code = ? AND ann_date <= ?
                    ORDER BY ann_date DESC
                    LIMIT 20
                    """,
                    [ts_code, eff_date],
                ).fetchall():
                    rp_rows.append(
                        {
                            "ann_date": r[0].isoformat() if r[0] else None,
                            "end_date": r[1].isoformat() if r[1] else None,
                            "proc": r[2],
                            "vol": _clean_num(r[3]),
                            "amount": _clean_num(r[4]),
                            "high_limit": _clean_num(r[5]),
                            "low_limit": _clean_num(r[6]),
                        }
                    )

            bt_rows: list[dict[str, Any]] = []
            if leased.has_table("symbol_details/block_trade"):
                bt_src = leased.read_parquet_sql("symbol_details/block_trade")
                for r in leased.cursor.execute(
                    f"""
                    SELECT trade_date, row_seq, price, vol, amount, discount_ratio, buyer, seller
                    FROM {bt_src}
                    WHERE ts_code = ? AND trade_date <= ?
                    ORDER BY trade_date DESC, row_seq ASC
                    LIMIT 30
                    """,
                    [ts_code, eff_date],
                ).fetchall():
                    bt_rows.append(
                        {
                            "trade_date": r[0].isoformat() if r[0] else None,
                            "row_seq": int(r[1]) if r[1] is not None else 0,
                            "price": _clean_num(r[2]),
                            "vol": _clean_num(r[3]),
                            "amount": _clean_num(r[4]),
                            "discount_ratio": _clean_num(r[5]),
                            "buyer": r[6],
                            "seller": r[7],
                        }
                    )

            return build_v2_envelope(
                {
                    "ts_code": ts_code,
                    "tab": "chips",
                    "top10_note": "十大流通股东榜外不等于清仓",
                    "pledge_pit_caveat": "NON_PIT_END_DATE" if is_hist else None,
                    "holdernumber": hn_rows,
                    "top10_floatholders": top10_rows,
                    "holdertrade": ht_rows,
                    "pledge": pl_rows,
                    "repurchase": rp_rows,
                    "block_trade": bt_rows,
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=eff_date,
            )

    # ---------- GET /api/v2/market/overview ----------
    def _get_market_overview(self, query: dict[str, str]) -> dict[str, Any]:
        """首页总览：Radar（板块<=15、个股<=30）、Priority V1 Top 与 Near-Miss 摘要。"""
        as_of = _parse_date_param(query.get("trade_date"), "trade_date")
        with self.reader.leased_cursor() as leased:
            eff_date = as_of or leased.latest_trade_date
            if eff_date is None:
                raise LakeUninitializedError("当前快照暂无交易日数据")

            radar_stocks: list[dict[str, Any]] = []
            radar_sectors: list[dict[str, Any]] = []
            near_miss_top: list[dict[str, Any]] = []
            priority_top: list[dict[str, Any]] = []

            if leased.has_table("stock_radar_events") and leased.has_table(
                "dims/stock_basic"
            ):
                rd_src = leased.read_parquet_sql("stock_radar_events")
                sb_src = leased.read_parquet_sql("dims/stock_basic")
                for r in leased.cursor.execute(
                    f"""
                    SELECT r.entity_id, sb.name, r.event_type, r.scenario, r.priority_rank,
                           r.why_now, r.waiting_for, r.invalid_if, r.risk_level,
                           r.risk_lower_bound, r.risk_upper_bound, r.exposure_flags
                    FROM {rd_src} r
                    LEFT JOIN {sb_src} sb ON sb.ts_code = r.entity_id
                    WHERE r.trade_date = ? AND r.entity_type = 'STOCK' AND r.is_primary_event = TRUE
                    ORDER BY
                        CASE r.event_type
                            WHEN 'INVALIDATED' THEN 0
                            WHEN 'EXPIRED' THEN 1
                            WHEN 'EXITED' THEN 2
                            WHEN 'WEAKENED' THEN 3
                            WHEN 'UPGRADED' THEN 4
                            WHEN 'REENTERED' THEN 5
                            WHEN 'FIRST_ENROLLED' THEN 6
                            WHEN 'RISK_WORSENED' THEN 7
                            WHEN 'RISK_IMPROVED' THEN 8
                            ELSE 9
                        END ASC,
                        r.priority_group ASC,
                        COALESCE(r.priority_rank, 999999) ASC,
                        r.entity_id ASC
                    LIMIT 30
                    """,
                    [eff_date],
                ).fetchall():
                    radar_stocks.append(
                        {
                            "ts_code": str(r[0]),
                            "name": str(r[1] or r[0]),
                            "event_type": r[2],
                            "scenario": r[3],
                            "priority_rank": int(r[4]) if r[4] is not None else None,
                            "why_now": r[5],
                            "waiting_for": r[6],
                            "invalid_if": r[7],
                            "risk_level": r[8],
                            "risk_lower_bound": r[9],
                            "risk_upper_bound": r[10],
                            "exposure_flags": [
                                x for x in str(r[11] or "").split(",") if x
                            ],
                        }
                    )

            if leased.has_table("sector_daily_metrics"):
                sec_src = leased.read_parquet_sql("sector_daily_metrics")
                for s in leased.cursor.execute(
                    f"""
                    SELECT sector_code, sector_name, qual_tier, rotation_state,
                           rs5_pct, rs20_pct, wilson_lower, limit_up_count, excess_limit_up
                    FROM {sec_src}
                    WHERE trade_date = ? AND sector_level = 'L2'
                    ORDER BY
                        CASE qual_tier
                            WHEN 'CONFIRMED' THEN 0
                            WHEN 'WARM' THEN 1
                            WHEN 'PREWATCH' THEN 2
                            ELSE 3
                        END ASC,
                        COALESCE(rs20_pct, -1) DESC,
                        sector_code ASC
                    LIMIT 15
                    """,
                    [eff_date],
                ).fetchall():
                    radar_sectors.append(
                        {
                            "sector_code": str(s[0]),
                            "sector_name": str(s[1] or s[0]),
                            "qual_tier": s[2],
                            "rotation_state": s[3],
                            "rs5_pct": _clean_num(s[4]),
                            "rs20_pct": _clean_num(s[5]),
                            "wilson_lower": _clean_num(s[6]),
                            "limit_up_count": int(s[7] or 0),
                            "excess_limit_up": _clean_num(s[8]),
                        }
                    )

            if leased.has_table("stock_near_miss") and leased.has_table(
                "dims/stock_basic"
            ):
                nm_src = leased.read_parquet_sql("stock_near_miss")
                sb_src = leased.read_parquet_sql("dims/stock_basic")
                for n in leased.cursor.execute(
                    f"""
                    SELECT nm.ts_code, sb.name, nm.scenario, nm.failed_predicate_id,
                           nm.soft_kind, nm.actual_value, nm.threshold_value,
                           nm.distance, nm.tolerance, nm.normalized_distance
                    FROM {nm_src} nm
                    LEFT JOIN {sb_src} sb ON sb.ts_code = nm.ts_code
                    WHERE nm.trade_date = ?
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY nm.ts_code
                        ORDER BY nm.normalized_distance ASC, nm.scenario ASC
                    ) = 1
                    ORDER BY nm.normalized_distance ASC, nm.ts_code ASC
                    LIMIT 30
                    """,
                    [eff_date],
                ).fetchall():
                    near_miss_top.append(
                        {
                            "ts_code": str(n[0]),
                            "name": str(n[1] or n[0]),
                            "scenario": n[2],
                            "failed_predicate_id": n[3],
                            "soft_kind": n[4],
                            "actual_value": _clean_num(n[5]),
                            "threshold_value": _clean_num(n[6]),
                            "distance": _clean_num(n[7]),
                            "tolerance": _clean_num(n[8]),
                            "normalized_distance": _clean_num(n[9]),
                        }
                    )

            if leased.has_table("daily_cross_section") and leased.has_table(
                "dims/stock_basic"
            ):
                cs_src = leased.read_parquet_sql("daily_cross_section")
                sb_src = leased.read_parquet_sql("dims/stock_basic")
                for p in leased.cursor.execute(
                    f"""
                    SELECT cs.ts_code, sb.name, cs.priority_v1_rank, cs.d0_signal,
                           cs.d1_structure, cs.d2_state, cs.rps20, cs.rps5_chg3,
                           cs.risk_lower_bound, cs.risk_upper_bound
                    FROM {cs_src} cs
                    LEFT JOIN {sb_src} sb ON sb.ts_code = cs.ts_code
                    WHERE cs.trade_date = ? AND cs.priority_v1_rank IS NOT NULL
                    ORDER BY cs.priority_v1_rank ASC
                    LIMIT 30
                    """,
                    [eff_date],
                ).fetchall():
                    priority_top.append(
                        {
                            "ts_code": str(p[0]),
                            "name": str(p[1] or p[0]),
                            "priority_v1_rank": int(p[2]),
                            "d0_signal": p[3],
                            "d1_structure": p[4],
                            "d2_state": p[5],
                            "rps20": _clean_num(p[6]),
                            "rps5_chg3": _clean_num(p[7]),
                            "risk_lower_bound_rank": _clean_num(p[8]),
                            "risk_upper_bound_rank": _clean_num(p[9]),
                        }
                    )

            thermometer: dict[str, Any] | None = None
            if leased.has_table("market_thermometer"):
                th_src = leased.read_parquet_sql("market_thermometer")
                th_row = leased.cursor.execute(
                    f"""
                    SELECT regime_period, thermometer_eod, thermometer_full,
                           eod_dim_coverage, full_dim_coverage, mkt02_breadth_delta3,
                           market_env_label, raw_env_label, env_display_status,
                           trend_axis, breadth_axis, participation_axis, pressure_axis,
                           hsgt_channel_closed, hsgt_status, eod_ready, full_ready,
                           raw_hs300_trend, raw_style_scissor, raw_amount_ma20_yuan,
                           raw_advance_ratio, raw_seal_rate, raw_max_streak,
                           max_streak_is_lower_bound, raw_hsgt_net_m, raw_margin_delta_rzye,
                           pct_trend_scissor, pct_amount_ma20, pct_advance_ratio,
                           pct_limit_heat, pct_hsgt_net, pct_margin_delta, change_summary
                    FROM {th_src}
                    WHERE trade_date = ?
                    LIMIT 1
                    """,
                    [eff_date],
                ).fetchone()
                if th_row is not None:
                    thermometer = {
                        "regime_period": th_row[0],
                        "thermometer_eod": _clean_num(th_row[1]),
                        "thermometer_full": _clean_num(th_row[2]),
                        "eod_dim_coverage": th_row[3],
                        "full_dim_coverage": th_row[4],
                        "mkt02_breadth_delta3": _clean_num(th_row[5]),
                        "market_env_label": th_row[6],
                        "raw_env_label": th_row[7],
                        "env_display_status": th_row[8],
                        "axes": {
                            "trend": th_row[9],
                            "breadth": th_row[10],
                            "participation": th_row[11],
                            "pressure": th_row[12],
                        },
                        "hsgt_channel_closed": bool(th_row[13]),
                        "hsgt_status": th_row[14],
                        "eod_ready": bool(th_row[15]),
                        "full_ready": bool(th_row[16]),
                        "dimensions": {
                            "trend_scissor": {
                                "pct250": _clean_num(th_row[26]),
                                "raw_hs300_trend": _clean_num(th_row[17]),
                                "raw_style_scissor": _clean_num(th_row[18]),
                            },
                            "amount_ma20": {
                                "pct250": _clean_num(th_row[27]),
                                "raw_amount_ma20_yuan": _clean_num(th_row[19]),
                            },
                            "advance_ratio": {
                                "pct250": _clean_num(th_row[28]),
                                "raw_advance_ratio": _clean_num(th_row[20]),
                            },
                            "limit_heat": {
                                "pct250": _clean_num(th_row[29]),
                                "raw_seal_rate": _clean_num(th_row[21]),
                                "raw_max_streak": _clean_num(th_row[22]),
                                "max_streak_is_lower_bound": bool(th_row[23]),
                            },
                            "hsgt_net": {
                                "pct250": _clean_num(th_row[30]),
                                "raw_hsgt_net_m": _clean_num(th_row[24]),
                            },
                            "margin_delta": {
                                "pct250": _clean_num(th_row[31]),
                                "raw_margin_delta_rzye": _clean_num(th_row[25]),
                            },
                        },
                        "change_summary": th_row[32],
                    }

            inst_net_buy_top10: list[dict[str, Any]] = []
            if leased.has_table("symbol_details/top_list_inst") and leased.has_table(
                "dims/stock_basic"
            ):
                ti_src = leased.read_parquet_sql("symbol_details/top_list_inst")
                sb_src = leased.read_parquet_sql("dims/stock_basic")
                for ir in leased.cursor.execute(
                    f"""
                    WITH dedup_1d AS (
                        SELECT DISTINCT ts_code, trade_date, side, exalter,
                               ROUND(COALESCE(buy, 0), 4) AS buy_r,
                               ROUND(COALESCE(sell, 0), 4) AS sell_r
                        FROM {ti_src}
                        WHERE trade_date = ? AND board_span = '1D' AND exalter = '机构专用'
                    )
                    SELECT d.ts_code, sb.name,
                           SUM(d.buy_r) AS inst_buy_1d,
                           SUM(d.sell_r) AS inst_sell_1d,
                           SUM(d.buy_r - d.sell_r) AS inst_net_buy_1d,
                           COUNT(*) AS seat_count
                    FROM dedup_1d d
                    JOIN {sb_src} sb ON sb.ts_code = d.ts_code
                    WHERE COALESCE(sb.is_bj, FALSE) = FALSE
                    GROUP BY d.ts_code, sb.name
                    HAVING SUM(d.buy_r - d.sell_r) > 0
                    ORDER BY inst_net_buy_1d DESC, d.ts_code ASC
                    LIMIT 10
                    """,
                    [eff_date],
                ).fetchall():
                    inst_net_buy_top10.append(
                        {
                            "ts_code": str(ir[0]),
                            "name": str(ir[1] or ir[0]),
                            "inst_buy_1d": _clean_num(ir[2]),
                            "inst_sell_1d": _clean_num(ir[3]),
                            "inst_net_buy_1d": _clean_num(ir[4]),
                            "dedup_seat_count": int(ir[5] or 0),
                        }
                    )

            high_growth_turnaround: list[dict[str, Any]] = []
            if leased.has_table("symbol_details/forecast_express") and leased.has_table(
                "dims/stock_basic"
            ):
                fe_src = leased.read_parquet_sql("symbol_details/forecast_express")
                sb_src = leased.read_parquet_sql("dims/stock_basic")
                for gr in leased.cursor.execute(
                    f"""
                    WITH pref AS (
                        SELECT ts_code, source_kind, end_date, pit_ann_date,
                               forecast_type, recomputed_yoy, is_turnaround,
                               n_income, prior_net_profit,
                               ROW_NUMBER() OVER (
                                   PARTITION BY ts_code, end_date
                                   ORDER BY CASE WHEN source_kind = 'EXPRESS' THEN 0 ELSE 1 END ASC,
                                            pit_ann_date DESC
                               ) AS rn
                        FROM {fe_src}
                        WHERE pit_ann_date <= ?
                    )
                    SELECT p.ts_code, sb.name, p.source_kind, p.end_date, p.pit_ann_date,
                           p.forecast_type, p.recomputed_yoy, p.is_turnaround
                    FROM pref p
                    JOIN {sb_src} sb ON sb.ts_code = p.ts_code
                    WHERE p.rn = 1
                      AND p.pit_ann_date = ?
                      AND COALESCE(sb.is_bj, FALSE) = FALSE
                      AND (COALESCE(p.is_turnaround, FALSE) = TRUE OR COALESCE(p.recomputed_yoy, -999) >= 0.30)
                    ORDER BY COALESCE(p.is_turnaround, FALSE) DESC,
                             COALESCE(p.recomputed_yoy, -999) DESC,
                             p.ts_code ASC
                    LIMIT 30
                    """,
                    [eff_date, eff_date],
                ).fetchall():
                    high_growth_turnaround.append(
                        {
                            "ts_code": str(gr[0]),
                            "name": str(gr[1] or gr[0]),
                            "source_kind": gr[2],
                            "end_date": gr[3].isoformat() if gr[3] else None,
                            "pit_ann_date": gr[4].isoformat() if gr[4] else None,
                            "forecast_type": gr[5],
                            "recomputed_yoy": _clean_num(gr[6]),
                            "is_turnaround": bool(gr[7]),
                        }
                    )

            return build_v2_envelope(
                {
                    "limits": {"max_sectors": 15, "max_stocks": 30},
                    "thermometer": thermometer,
                    "inst_net_buy_top10": inst_net_buy_top10,
                    "high_growth_turnaround": high_growth_turnaround,
                    "radar_sectors": radar_sectors,
                    "radar_stocks": radar_stocks,
                    "priority_top": priority_top,
                    "near_miss_top": near_miss_top,
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=eff_date,
            )

    # ---------- POST /api/v2/stocks/screen ----------
    def _post_stocks_screen(self, body: dict[str, Any]) -> dict[str, Any]:
        as_of = _parse_date_param(body.get("trade_date"), "trade_date")
        q = str(body.get("q") or "").strip().upper()
        page = _parse_int_param(body.get("page"), 1, min_value=1, max_value=1000)
        page_size = _parse_int_param(
            body.get("page_size"), 50, min_value=1, max_value=200
        )
        only_universe = _parse_bool_param(body.get("only_research_universe"), False)
        only_ma_bull = _parse_bool_param(body.get("only_ma_bull"), False)
        sort_by = str(body.get("sort_by") or "rps20").strip()
        sort_dir = (
            "ASC"
            if str(body.get("sort_dir") or "desc").strip().lower() == "asc"
            else "DESC"
        )

        allowed_sorts = {
            "rps20": "cs.rps20",
            "rps5": "cs.rps5",
            "pct_chg": "cs.pct_chg",
            "raw_amount": "cs.raw_amount",
            "turnover_rate": "cs.turnover_rate",
            "pe_ttm": "cs.pe_ttm",
            "ts_code": "cs.ts_code",
        }
        if sort_by not in allowed_sorts:
            raise ValueError(
                f"不支持的排序字段 sort_by={sort_by}，允许值：{sorted(allowed_sorts)}"
            )
        order_col = allowed_sorts[sort_by]

        with self.reader.leased_cursor() as leased:
            eff_date = as_of or leased.latest_trade_date
            if eff_date is None:
                raise LakeUninitializedError("当前快照暂无交易日数据")
            cs_src = leased.read_parquet_sql("daily_cross_section")
            sb_src = leased.read_parquet_sql("dims/stock_basic")
            nc_src = leased.read_parquet_sql("dims/namechange")

            # 复用严格 PIT namechange CTE（ann_date <= eff_date），确保筛选列表名称与详情页及 ST 徽标一致
            nc_cte = f"""
                WITH nc AS (
                    SELECT ts_code, name AS eff_name
                    FROM {nc_src}
                    WHERE start_date <= ?
                      AND (end_date IS NULL OR end_date >= ?)
                      AND (ann_date IS NULL OR ann_date <= ?)
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY ts_code ORDER BY start_date DESC NULLS LAST, ann_date DESC NULLS LAST
                    ) = 1
                )
            """
            nc_params: list[Any] = [eff_date, eff_date, eff_date]

            where_parts = ["cs.trade_date = ?"]
            params: list[Any] = [eff_date]
            if only_universe:
                where_parts.append("cs.is_research_universe = TRUE")
            if only_ma_bull:
                where_parts.append("cs.ma_bull = TRUE")
            if q:
                where_parts.append(
                    "(UPPER(cs.ts_code) LIKE ? OR UPPER(COALESCE(nc.eff_name, sb.name, '')) LIKE ?)"
                )
                params.extend([f"%{q}%", f"%{q}%"])
            where_sql = " AND ".join(where_parts)

            total = int(
                leased.cursor.execute(
                    f"{nc_cte} SELECT COUNT(*) FROM {cs_src} cs "
                    f"LEFT JOIN {sb_src} sb ON cs.ts_code = sb.ts_code "
                    f"LEFT JOIN nc ON cs.ts_code = nc.ts_code "
                    f"WHERE {where_sql}",
                    [*nc_params, *params],
                ).fetchone()[0]
            )
            offset = (page - 1) * page_size
            rows = leased.cursor.execute(
                f"""
                {nc_cte}
                SELECT
                    cs.ts_code, COALESCE(nc.eff_name, sb.name, '') AS name, cs.bar_state,
                    cs.is_research_universe, cs.is_bj, cs.is_st,
                    cs.raw_close, cs.pct_chg, cs.raw_amount,
                    cs.turnover_rate, cs.turnover_pct60,
                    cs.pe_ttm, cs.pe_ttm_pct5y, cs.pb, cs.pb_pct5y,
                    cs.rps5, cs.rps20, cs.rps20_chg1, cs.ma_bull, cs.exclusion_reason
                FROM {cs_src} cs
                LEFT JOIN {sb_src} sb ON cs.ts_code = sb.ts_code
                LEFT JOIN nc ON cs.ts_code = nc.ts_code
                WHERE {where_sql}
                ORDER BY {order_col} {sort_dir} NULLS LAST, cs.ts_code ASC
                LIMIT ? OFFSET ?
                """,
                [*nc_params, *params, page_size, offset],
            ).fetchall()

            items = [
                {
                    "ts_code": str(r[0]),
                    "code": _pure_code(str(r[0])),
                    "name": str(r[1]),
                    "bar_state": str(r[2]),
                    "is_research_universe": bool(r[3]),
                    "is_bj": bool(r[4]),
                    "is_st": bool(r[5]),
                    "raw_close": _clean_num(r[6]),
                    "pct_chg": _clean_num(r[7]),
                    "raw_amount": _clean_num(r[8]),
                    "turnover_rate": _clean_num(r[9]),
                    "turnover_pct60": _clean_num(r[10]),
                    "pe_ttm": _clean_num(r[11]),
                    "pe_ttm_pct5y": _clean_num(r[12]),
                    "pb": _clean_num(r[13]),
                    "pb_pct5y": _clean_num(r[14]),
                    "rps5": _clean_num(r[15]),
                    "rps20": _clean_num(r[16]),
                    "rps20_chg1": _clean_num(r[17]),
                    "ma_bull": r[18],
                    "exclusion_reason": str(r[19] or ""),
                }
                for r in rows
            ]
            return build_v2_envelope(
                {
                    "items": items,
                    "total": total,
                    "page": page,
                    "page_size": page_size,
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=eff_date,
            )

    # ---------- GET /api/v2/limit-up/board ----------
    def _get_limit_up_board(self, query: dict[str, str]) -> dict[str, Any]:
        """涨停板汇总、双 ST 覆盖、事件下钻（1..30 期限截断防穿越）与分制度行业共性。"""
        td = _parse_date_param(query.get("trade_date"), "trade_date")
        as_of_param = _parse_date_param(query.get("as_of_date"), "as_of_date")
        horizon = _parse_int_param(query.get("horizon"), 5, min_value=1, max_value=30)
        exclude_st = _parse_bool_param(query.get("exclude_st"), default=False)
        board_group = (query.get("board_group") or "").strip().upper() or None
        raw_sym = (query.get("ts_code") or "").strip()
        ts_code = normalize_ts_code(raw_sym) if raw_sym else None

        with self.reader.leased_cursor() as leased:
            eff_date = td or leased.latest_trade_date
            # 防穿越截断日：显式传 as_of_date 则按该观察日截断；未传则默认取 latest_trade_date（查历史出生日可见已成熟收益）
            eff_as_of = as_of_param or leased.latest_trade_date or eff_date
            if eff_date is None:
                return build_v2_envelope(
                    {
                        "state": "LEGALLY_EMPTY",
                        "coverage": [],
                        "events": [],
                        "commonality": [],
                    },
                    snapshot_seq=leased.snapshot_seq,
                    trade_date=None,
                )

            cov_src = leased.read_parquet_sql("limit_board_coverage_day")
            ev_src = leased.read_parquet_sql("limit_events")
            sec_src = leased.read_parquet_sql("sector_daily_metrics")
            sb_src = leased.read_parquet_sql("dims/stock_basic")
            cal_src = leased.read_parquet_sql("dims/trade_cal")

            cov_rows = leased.cursor.execute(
                f"""
                SELECT board_group, n_total, k_limit_up, n_total_ex_st, k_limit_up_ex_st,
                       st_limit_up_count, excluded_st, touched_not_closed,
                       limit_data_missing, unknown_outside_roster
                FROM {cov_src}
                WHERE trade_date = ?
                ORDER BY board_group ASC
                """,
                [eff_date],
            ).fetchall()
            coverage = [
                {
                    "board_group": str(r[0]),
                    "n_total": int(r[1] or 0),
                    "k_limit_up": int(r[2] or 0),
                    "n_total_ex_st": int(r[3] or 0),
                    "k_limit_up_ex_st": int(r[4] or 0),
                    "st_limit_up_count": int(r[5] or 0),
                    "excluded_st": int(r[6] or 0),
                    "touched_not_closed": int(r[7] or 0),
                    "limit_data_missing": int(r[8] or 0),
                    "unknown_outside_roster": int(r[9] or 0),
                }
                for r in cov_rows
            ]

            # 按 eff_as_of 截断计算有效已过交易日数，严格隐藏 > eff_as_of 才成熟的未来收益
            cal_rows = leased.cursor.execute(
                f"""
                SELECT DISTINCT trade_date
                FROM {cal_src}
                WHERE is_open = 1 AND trade_date <= ?
                ORDER BY trade_date ASC
                """,
                [eff_as_of],
            ).fetchall()
            open_dates = [r[0] for r in cal_rows]
            sess_idx = {d: i for i, d in enumerate(open_dates)}
            as_of_idx = sess_idx.get(eff_as_of)
            if as_of_idx is None and open_dates:
                as_of_idx = len(open_dates) - 1

            where_parts = ["CAST(e.trade_date AS DATE) = ?"]
            params: list[Any] = [eff_date]
            if exclude_st:
                where_parts.append("(e.is_st IS NULL OR e.is_st = FALSE)")
            if board_group:
                where_parts.append("CAST(e.board_group AS VARCHAR) = ?")
                params.append(board_group)
            if ts_code:
                where_parts.append("CAST(e.ts_code AS VARCHAR) = ?")
                params.append(ts_code)

            ev_rows = leased.cursor.execute(
                f"""
                SELECT e.trade_date, e.ts_code, sb.name, e.board_group, e.is_st,
                       e.limit_regime_status, e.limit_reason, e.up_limit, e.down_limit,
                       e.raw_close, e.is_limit_up, e.is_limit_down,
                       e.is_broken_limit_up, e.is_one_word_up,
                       e.streak_days, e.streak_status, e.sw_l2_code,
                       e.prior_pattern, e.pre_ret5, e.pre_pos20,
                       e.fwd_ret_1d, e.fwd_ret_3d, e.fwd_ret_5d,
                       e.fwd_ret_10d, e.fwd_ret_20d, e.fwd_ret_30d,
                       e.fwd_maturity_mask, e.fwd_maturity_status, e.fwd_last_matured_date
                FROM {ev_src} e
                LEFT JOIN {sb_src} sb ON CAST(e.ts_code AS VARCHAR) = CAST(sb.ts_code AS VARCHAR)
                WHERE {" AND ".join(where_parts)}
                ORDER BY e.is_limit_up DESC NULLS LAST, e.streak_days DESC NULLS LAST, e.ts_code ASC
                LIMIT 500
                """,
                params,
            ).fetchall()

            events = []
            for r in ev_rows:
                ev_dt = r[0]
                ev_idx = sess_idx.get(ev_dt)
                avail_sessions = (
                    max(0, as_of_idx - ev_idx)
                    if (as_of_idx is not None and ev_idx is not None)
                    else 0
                )
                fwd_map = {
                    1: _clean_num(r[20]) if avail_sessions >= 1 else None,
                    3: _clean_num(r[21]) if avail_sessions >= 3 else None,
                    5: _clean_num(r[22]) if avail_sessions >= 5 else None,
                    10: _clean_num(r[23]) if avail_sessions >= 10 else None,
                    20: _clean_num(r[24]) if avail_sessions >= 20 else None,
                    30: _clean_num(r[25]) if avail_sessions >= 30 else None,
                }
                vis_mask = 0
                for bit_i, h_val in enumerate((1, 3, 5, 10, 20, 30)):
                    if avail_sessions >= h_val:
                        vis_mask |= 1 << bit_i
                vis_status = (
                    "NOT_APPLICABLE"
                    if r[10] is not True
                    else "NOT_DUE"
                    if vis_mask == 0
                    else "ALL_MATURED"
                    if vis_mask == 63
                    else "PARTIAL_MATURED"
                )
                events.append(
                    {
                        "trade_date": ev_dt.isoformat() if ev_dt else None,
                        "ts_code": str(r[1]),
                        "code": _pure_code(str(r[1])),
                        "name": str(r[2]) if r[2] else str(r[1]),
                        "board_group": str(r[3]) if r[3] else None,
                        "is_st": bool(r[4]) if r[4] is not None else None,
                        "limit_regime_status": str(r[5]) if r[5] else None,
                        "limit_reason": str(r[6]) if r[6] else None,
                        "up_limit": _clean_num(r[7]),
                        "down_limit": _clean_num(r[8]),
                        "raw_close": _clean_num(r[9]),
                        "is_limit_up": bool(r[10]) if r[10] is not None else None,
                        "is_limit_down": bool(r[11]) if r[11] is not None else None,
                        "is_broken_limit_up": bool(r[12])
                        if r[12] is not None
                        else None,
                        "is_one_word_up": bool(r[13]) if r[13] is not None else None,
                        "streak_days": int(r[14]) if r[14] is not None else None,
                        "streak_status": str(r[15]) if r[15] else None,
                        "sw_l2_code": str(r[16]) if r[16] else None,
                        "prior_pattern": str(r[17]) if r[17] else None,
                        "pre_ret5": _clean_num(r[18]),
                        "pre_pos20": _clean_num(r[19]),
                        "fwd_ret_1d": fwd_map[1],
                        "fwd_ret_3d": fwd_map[3],
                        "fwd_ret_5d": fwd_map[5],
                        "fwd_ret_10d": fwd_map[10],
                        "fwd_ret_20d": fwd_map[20],
                        "fwd_ret_30d": fwd_map[30],
                        "fwd_maturity_mask": vis_mask,
                        "fwd_maturity_status": vis_status,
                        "selected_horizon": horizon,
                    }
                )

            lift_col = "commonality_lift_ex_st" if exclude_st else "commonality_lift"
            count_col = "limit_up_count_ex_st" if exclude_st else "limit_up_count"
            comm_rows = leased.cursor.execute(
                f"""
                SELECT sector_code, sector_name, member_count,
                       limit_up_count, limit_up_count_ex_st,
                       expected_limit_up, excess_limit_up,
                       expected_limit_up_ex_st, excess_limit_up_ex_st,
                       commonality_lift, commonality_lift_ex_st,
                       evolution_continued, evolution_added, evolution_left,
                       evolution_migrated_in, evolution_migrated_out, evolution_streak_days
                FROM {sec_src}
                WHERE trade_date = ? AND CAST(sector_level AS VARCHAR) = 'L2'
                  AND COALESCE({count_col}, 0) > 0
                ORDER BY {lift_col} DESC NULLS LAST, {count_col} DESC NULLS LAST, sector_code ASC
                LIMIT 100
                """,
                [eff_date],
            ).fetchall()
            commonality = [
                {
                    "sector_code": str(r[0]),
                    "sector_name": str(r[1]) if r[1] else str(r[0]),
                    "member_count": int(r[2] or 0),
                    "limit_up_count": int(r[3] or 0),
                    "limit_up_count_ex_st": int(r[4] or 0),
                    "expected_limit_up": _clean_num(r[5]),
                    "excess_limit_up": _clean_num(r[6]),
                    "expected_limit_up_ex_st": _clean_num(r[7]),
                    "excess_limit_up_ex_st": _clean_num(r[8]),
                    "commonality_lift": _clean_num(r[9]),
                    "commonality_lift_ex_st": _clean_num(r[10]),
                    "evolution_continued": int(r[11]) if r[11] is not None else None,
                    "evolution_added": int(r[12]) if r[12] is not None else None,
                    "evolution_left": int(r[13]) if r[13] is not None else None,
                    "evolution_migrated_in": int(r[14]) if r[14] is not None else None,
                    "evolution_migrated_out": int(r[15]) if r[15] is not None else None,
                    "evolution_streak_days": int(r[16]) if r[16] is not None else None,
                }
                for r in comm_rows
            ]

            return build_v2_envelope(
                {
                    "state": "READY"
                    if (coverage or events or commonality)
                    else "LEGALLY_EMPTY",
                    "as_of_date": eff_as_of.isoformat() if eff_as_of else None,
                    "exclude_st": exclude_st,
                    "horizon": horizon,
                    "coverage": coverage,
                    "events": events,
                    "commonality": commonality,
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=eff_date,
            )

    # ---------- GET /api/v2/sectors/board ----------
    def _get_sectors_board(self, query: dict[str, str]) -> dict[str, Any]:
        """申万 L1/L2/L3 行业强度、Wilson/三档资格、轮动状态、冻结篮子下钻与指定股 LOO 下钻。"""
        td = _parse_date_param(query.get("trade_date"), "trade_date")
        level = (query.get("sector_level") or "L2").strip().upper()
        if level not in {"L1", "L2", "L3"}:
            raise ValueError("sector_level 必须为 L1 / L2 / L3")
        sector_code = (query.get("sector_code") or "").strip() or None
        raw_sym = (query.get("ts_code") or "").strip()
        ts_code = normalize_ts_code(raw_sym) if raw_sym else None

        with self.reader.leased_cursor() as leased:
            eff_date = td or leased.latest_trade_date
            if eff_date is None:
                return build_v2_envelope(
                    {
                        "state": "LEGALLY_EMPTY",
                        "sector_level": level,
                        "sectors": [],
                        "frozen_basket": [],
                        "stock_loo": None,
                    },
                    snapshot_seq=leased.snapshot_seq,
                    trade_date=None,
                )

            sec_src = leased.read_parquet_sql("sector_daily_metrics")
            bk_src = leased.read_parquet_sql("r03_frozen_baskets")
            cs_src = leased.read_parquet_sql("daily_cross_section")
            sb_src = leased.read_parquet_sql("dims/stock_basic")

            sec_where = ["trade_date = ?", "CAST(sector_level AS VARCHAR) = ?"]
            sec_params: list[Any] = [eff_date, level]
            if sector_code:
                sec_where.append("CAST(sector_code AS VARCHAR) = ?")
                sec_params.append(sector_code)

            sec_rows = leased.cursor.execute(
                f"""
                SELECT sector_code, sector_name, member_count, active_count,
                       rs5_pct, rs20_pct, breadth, ma20_width, top1_concentration,
                       wilson_lower, qual_tier, rotation_state,
                       has_suspended_birth_member, overlap_score, overlap_conflict_count,
                       limit_up_count, limit_up_count_ex_st,
                       expected_limit_up, excess_limit_up, commonality_lift, commonality_lift_ex_st,
                       evolution_continued, evolution_added, evolution_left,
                       evolution_migrated_in, evolution_migrated_out, evolution_streak_days,
                       median_pe_ttm_pct5y
                FROM {sec_src}
                WHERE {" AND ".join(sec_where)}
                ORDER BY
                    CASE CAST(qual_tier AS VARCHAR)
                        WHEN 'CONFIRMED' THEN 1
                        WHEN 'WARM' THEN 2
                        WHEN 'PREWATCH' THEN 3
                        WHEN 'NONE' THEN 4
                        ELSE 5
                    END ASC,
                    rs20_pct DESC NULLS LAST,
                    wilson_lower DESC NULLS LAST,
                    sector_code ASC
                """,
                sec_params,
            ).fetchall()
            sectors = [
                {
                    "sector_code": str(r[0]),
                    "sector_name": str(r[1]) if r[1] else str(r[0]),
                    "member_count": int(r[2] or 0),
                    "active_count": int(r[3] or 0),
                    "rs5_pct": _clean_num(r[4]),
                    "rs20_pct": _clean_num(r[5]),
                    "breadth": _clean_num(r[6]),
                    "ma20_width": _clean_num(r[7]),
                    "top1_concentration": _clean_num(r[8]),
                    "wilson_lower": _clean_num(r[9]),
                    "qual_tier": str(r[10]) if r[10] else "UNKNOWN",
                    "rotation_state": str(r[11]) if r[11] else "NONE",
                    "has_suspended_birth_member": bool(r[12])
                    if r[12] is not None
                    else False,
                    "overlap_score": _clean_num(r[13]),
                    "overlap_conflict_count": int(r[14] or 0),
                    "limit_up_count": int(r[15]) if r[15] is not None else None,
                    "limit_up_count_ex_st": int(r[16]) if r[16] is not None else None,
                    "expected_limit_up": _clean_num(r[17]),
                    "excess_limit_up": _clean_num(r[18]),
                    "commonality_lift": _clean_num(r[19]),
                    "commonality_lift_ex_st": _clean_num(r[20]),
                    "evolution_continued": int(r[21]) if r[21] is not None else None,
                    "evolution_added": int(r[22]) if r[22] is not None else None,
                    "evolution_left": int(r[23]) if r[23] is not None else None,
                    "evolution_migrated_in": int(r[24]) if r[24] is not None else None,
                    "evolution_migrated_out": int(r[25]) if r[25] is not None else None,
                    "evolution_streak_days": int(r[26]) if r[26] is not None else None,
                    "median_pe_ttm_pct5y": _clean_num(r[27]),
                }
                for r in sec_rows
            ]

            frozen_basket = []
            if sector_code:
                bk_rows = leased.cursor.execute(
                    f"""
                    SELECT b.event_id, b.ts_code, sb.name, b.birth_date, b.birth_price_source,
                           b.suspend_quote_age, b.weight, b.b_price, b.p_price,
                           b.in_s0_seed, b.in_u0_up, b.in_h0_strong,
                           b.seed_benchmark_ret, b.basket_benchmark_ret,
                           b.is_event_active, b.rotation_state, b.eval_age, b.accepted_once
                    FROM {bk_src} b
                    LEFT JOIN {sb_src} sb ON CAST(b.ts_code AS VARCHAR) = CAST(sb.ts_code AS VARCHAR)
                    WHERE b.trade_date = ? AND CAST(b.sector_level AS VARCHAR) = ?
                      AND CAST(b.sector_code AS VARCHAR) = ?
                    ORDER BY b.ts_code ASC
                    """,
                    [eff_date, level, sector_code],
                ).fetchall()
                frozen_basket = [
                    {
                        "event_id": str(r[0]),
                        "ts_code": str(r[1]),
                        "code": _pure_code(str(r[1])),
                        "name": str(r[2]) if r[2] else str(r[1]),
                        "birth_date": r[3].isoformat() if r[3] else None,
                        "birth_price_source": str(r[4]) if r[4] else None,
                        "suspend_quote_age": int(r[5] or 0),
                        "weight": _clean_num(r[6]),
                        "b_price": _clean_num(r[7]),
                        "p_price": _clean_num(r[8]),
                        "in_s0_seed": bool(r[9]) if r[9] is not None else None,
                        "in_u0_up": bool(r[10]) if r[10] is not None else None,
                        "in_h0_strong": bool(r[11]) if r[11] is not None else None,
                        "formation_r": _clean_num(r[12]),
                        "post_r": _clean_num(r[13]),
                        "is_event_active": bool(r[14]) if r[14] is not None else False,
                        "rotation_state": str(r[15]) if r[15] else None,
                        "eval_age": int(r[16]) if r[16] is not None else None,
                        "accepted_once": bool(r[17]) if r[17] is not None else False,
                    }
                    for r in bk_rows
                ]

            stock_loo = None
            if ts_code:
                loo_row = leased.cursor.execute(
                    f"""
                    SELECT cs.ts_code, sb.name, cs.sw_l1_code, cs.sw_l2_code, cs.sw_l3_code,
                           cs.sw_l2_loo_confirmed_raw, cs.r03_support_sector_code,
                           cs.r03_support_level, cs.r03_loo_qual_tier
                    FROM {cs_src} cs
                    LEFT JOIN {sb_src} sb ON CAST(cs.ts_code AS VARCHAR) = CAST(sb.ts_code AS VARCHAR)
                    WHERE cs.trade_date = ? AND CAST(cs.ts_code AS VARCHAR) = ?
                    LIMIT 1
                    """,
                    [eff_date, ts_code],
                ).fetchone()
                if loo_row is not None:
                    stock_loo = {
                        "ts_code": str(loo_row[0]),
                        "code": _pure_code(str(loo_row[0])),
                        "name": str(loo_row[1]) if loo_row[1] else str(loo_row[0]),
                        "sw_l1_code": str(loo_row[2]) if loo_row[2] else None,
                        "sw_l2_code": str(loo_row[3]) if loo_row[3] else None,
                        "sw_l3_code": str(loo_row[4]) if loo_row[4] else None,
                        "sw_l2_loo_confirmed_raw": _clean_num(loo_row[5]),
                        "r03_support_sector_code": str(loo_row[6])
                        if loo_row[6]
                        else None,
                        "r03_support_level": str(loo_row[7]) if loo_row[7] else None,
                        "r03_loo_qual_tier": str(loo_row[8]) if loo_row[8] else None,
                    }

            return build_v2_envelope(
                {
                    "state": "READY" if sectors else "LEGALLY_EMPTY",
                    "sector_level": level,
                    "sectors": sectors,
                    "frozen_basket": frozen_basket,
                    "stock_loo": stock_loo,
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=eff_date,
            )

    # ---------- POST /api/v2/initialize/run ----------
    def _post_initialize_run(self, body: dict[str, Any]) -> dict[str, Any]:
        today = date.today()
        end_d = _parse_date_param(body.get("end_date"), "end_date") or today
        start_d = _parse_date_param(body.get("start_date"), "start_date") or (
            end_d - timedelta(days=90)
        )
        raw_codes = body.get("ts_codes")
        ts_codes = (
            [str(c).strip() for c in raw_codes if str(c).strip()]
            if isinstance(raw_codes, list) and raw_codes
            else None
        )
        sync = _parse_bool_param(body.get("sync"), False)
        kwargs = {
            "start_date": start_d,
            "end_date": end_d,
            "ts_codes": ts_codes,
            "fetch_sw_industry": _parse_bool_param(
                body.get("fetch_sw_industry"), False
            ),
        }
        if sync:
            res = self.orchestrator.run_minimal_init(**kwargs)
            return build_v2_envelope(
                {
                    "job_run_id": res.job_run_id,
                    "status": res.status,
                    "processed_dates": [d.isoformat() for d in res.processed_dates],
                    "snapshot_dir": res.snapshot_dir,
                    "missing_sources": list(res.missing_sources),
                    "elapsed_ms": res.elapsed_ms,
                    "summary": res.summary,
                },
                snapshot_seq=res.snapshot_seq or 0,
                trade_date=res.processed_dates[-1] if res.processed_dates else end_d,
            )
        return self.orchestrator.start_async(mode="INITIALIZE", kwargs=kwargs)

    # ---------- GET /api/v2/jobs/runs ----------
    def _get_jobs_runs(self, query: dict[str, str]) -> dict[str, Any]:
        limit = _parse_int_param(query.get("limit"), 30, min_value=1, max_value=200)
        with connect_v2(config=self.config, dsn=self.dsn, read_only=True) as conn:
            active = get_active_snapshot(conn)
            runs = list_job_runs(conn, limit=limit)
        return build_v2_envelope(
            {
                "runs": runs,
                "running_async": self.orchestrator.is_running_async(),
            },
            snapshot_seq=active.snapshot_seq if active else 0,
            trade_date=active.latest_trade_date if active else None,
        )

    # ---------- POST /api/v2/jobs/trigger ----------
    def _post_jobs_trigger(self, body: dict[str, Any]) -> dict[str, Any]:
        end_d = (
            _parse_date_param(
                body.get("target_end_date") or body.get("end_date"), "target_end_date"
            )
            or date.today()
        )
        raw_codes = body.get("ts_codes")
        ts_codes = (
            [str(c).strip() for c in raw_codes if str(c).strip()]
            if isinstance(raw_codes, list) and raw_codes
            else None
        )
        sync = _parse_bool_param(body.get("sync"), False)
        kwargs = {"target_end_date": end_d, "ts_codes": ts_codes}
        if sync:
            res = self.orchestrator.run_daily_catchup(**kwargs)
            return build_v2_envelope(
                {
                    "job_run_id": res.job_run_id,
                    "status": res.status,
                    "processed_dates": [d.isoformat() for d in res.processed_dates],
                    "snapshot_dir": res.snapshot_dir,
                    "missing_sources": list(res.missing_sources),
                    "elapsed_ms": res.elapsed_ms,
                    "summary": res.summary,
                },
                snapshot_seq=res.snapshot_seq or 0,
                trade_date=res.processed_dates[-1] if res.processed_dates else end_d,
            )
        return self.orchestrator.start_async(mode="DAILY_CATCHUP", kwargs=kwargs)

    # ---------- GET /api/v2/diagnostics ----------
    def _get_diagnostics(self) -> dict[str, Any]:
        with connect_v2(config=self.config, dsn=self.dsn, read_only=True) as conn:
            active = get_active_snapshot(conn)
            missing = list_missing_wave_sources(conn)
            runs = list_job_runs(conn, limit=5)
        return build_v2_envelope(
            {
                "database": PRO_V2_TARGET_DB,
                "lake_root": str(self.config.lake_root),
                "work_root": str(self.config.work_root),
                "initialized": active is not None,
                "active_snapshot_dir": active.active_snapshot_dir if active else None,
                "latest_trade_date": (
                    active.latest_trade_date.isoformat()
                    if active and active.latest_trade_date
                    else None
                ),
                "missing_source_count": len(missing),
                "missing_sources": [
                    {
                        "trade_date": m["trade_date"].isoformat(),
                        "wave_code": m["wave_code"],
                        "source_name": m["source_name"],
                        "status": m["status"],
                        "missing_summary": m["missing_summary"],
                    }
                    for m in missing[:30]
                ],
                "recent_runs": runs,
            },
            snapshot_seq=active.snapshot_seq if active else 0,
            trade_date=active.latest_trade_date if active else None,
        )


class StocksScreenRequest(BaseModel):
    """POST /api/v2/stocks/screen 请求体。"""

    model_config = ConfigDict(extra="allow")
    trade_date: str | None = Field(default=None, description="交易日 YYYY-MM-DD")
    q: str | None = Field(default=None, description="代码或简称模糊过滤")
    page: int | str | None = Field(default=1, description="页码（>=1）")
    page_size: int | str | None = Field(default=50, description="每页条数（1..200）")
    only_research_universe: bool | str | None = Field(
        default=False, description="仅看沪深正式研究池"
    )
    only_ma_bull: bool | str | None = Field(default=False, description="仅看多头排列")
    sort_by: str | None = Field(default="rps20", description="排序字段")
    sort_dir: str | None = Field(default="desc", description="排序方向 asc/desc")


class InitializeRunRequest(BaseModel):
    """POST /api/v2/initialize/run 请求体。"""

    model_config = ConfigDict(extra="allow")
    start_date: str | None = Field(default=None, description="起始日 YYYY-MM-DD")
    end_date: str | None = Field(default=None, description="结束日 YYYY-MM-DD")
    ts_codes: list[str] | None = Field(
        default=None, description="可选股票代码列表，空表示全市场"
    )
    fetch_sw_industry: bool | str | None = Field(
        default=False, description="是否同步拉取申万行业"
    )
    sync: bool | str | None = Field(default=False, description="是否同步执行")


class JobsTriggerRequest(BaseModel):
    """POST /api/v2/jobs/trigger 请求体。"""

    model_config = ConfigDict(extra="allow")
    target_end_date: str | None = Field(
        default=None, description="补齐截止交易日 YYYY-MM-DD"
    )
    end_date: str | None = Field(default=None, description="target_end_date 兼容别名")
    ts_codes: list[str] | None = Field(default=None, description="可选股票代码列表")
    sync: bool | str | None = Field(default=False, description="是否同步执行")


def _strict_json(payload: Any, status_code: int = 200) -> Response:
    return Response(
        content=dumps_strict_json(payload),
        status_code=status_code,
        media_type="application/json; charset=utf-8",
        headers={"Cache-Control": "no-store"},
    )


def build_fastapi_router(
    get_router: Callable[[], ProV2ApiRouter],
    *,
    prefix: str = "/api/v2",
) -> APIRouter:
    """构建标准 FastAPI APIRouter，直接调用业务方法（Phase 6 去掉 v2 只需改 prefix="/api"）。"""
    api = APIRouter(prefix=prefix)

    def _q(**raw: str | None) -> dict[str, str]:
        return {k: v for k, v in raw.items() if v is not None}

    @api.get("/catalog", tags=["目录与状态"], summary="获取可用交易日与覆盖目录")
    def catalog() -> Response:
        return _strict_json(get_router()._get_catalog())

    @api.get("/status", tags=["目录与状态"], summary="获取单日波段与逐源健康状态")
    def status(
        trade_date: str | None = Query(default=None, description="交易日 YYYY-MM-DD"),
    ) -> Response:
        return _strict_json(get_router()._get_status(_q(trade_date=trade_date)))

    @api.get("/stocks/resolve", tags=["个股研究"], summary="证券代码/名称解析")
    def stocks_resolve(
        query: str | None = Query(default=None, description="代码/简称"),
        q: str | None = Query(default=None, description="query 兼容别名"),
        limit: str | None = Query(default=None, description="返回条数上限（1..50）"),
        trade_date: str | None = Query(
            default=None, description="观察交易日 YYYY-MM-DD"
        ),
    ) -> Response:
        return _strict_json(
            get_router()._get_stocks_resolve(
                _q(query=query, q=q, limit=limit, trade_date=trade_date)
            )
        )

    @api.get("/stock/kline", tags=["个股研究"], summary="个股双坐标日/周/月 K 线")
    def stock_kline(
        ts_code: str | None = Query(default=None, description="Tushare 规范代码"),
        symbol: str | None = Query(default=None, description="ts_code 兼容别名"),
        coord: str | None = Query(default=None, description="价格坐标 QFQ/RAW/HFQ"),
        period: str | None = Query(
            default=None, description="周期 daily/weekly/monthly"
        ),
        limit: str | None = Query(default=None, description="K 线条数（1..20000）"),
        trade_date: str | None = Query(
            default=None, description="截止交易日 YYYY-MM-DD"
        ),
    ) -> Response:
        return _strict_json(
            get_router()._get_stock_kline(
                _q(
                    ts_code=ts_code,
                    symbol=symbol,
                    coord=coord,
                    period=period,
                    limit=limit,
                    trade_date=trade_date,
                )
            )
        )

    @api.get("/stock/profile", tags=["个股研究"], summary="个股完整画像与落选原因")
    def stock_profile(
        ts_code: str | None = Query(default=None, description="Tushare 规范代码"),
        symbol: str | None = Query(default=None, description="ts_code 兼容别名"),
        trade_date: str | None = Query(
            default=None, description="研究交易日 YYYY-MM-DD"
        ),
    ) -> Response:
        return _strict_json(
            get_router()._get_stock_profile(
                _q(ts_code=ts_code, symbol=symbol, trade_date=trade_date)
            )
        )

    @api.get(
        "/stock/tab",
        tags=["个股研究"],
        summary="个股深度详情懒加载 Tab（fund / finance / chips）",
    )
    def stock_tab(
        ts_code: str | None = Query(default=None, description="Tushare 规范代码"),
        symbol: str | None = Query(default=None, description="ts_code 兼容别名"),
        name: str = Query(..., description="Tab 名称：fund | finance | chips"),
        trade_date: str | None = Query(
            default=None, description="研究交易日 YYYY-MM-DD"
        ),
        limit: str | None = Query(default=None, description="明细条数上限（1..250）"),
    ) -> Response:
        return _strict_json(
            get_router()._get_stock_tab(
                _q(
                    ts_code=ts_code,
                    symbol=symbol,
                    name=name,
                    trade_date=trade_date,
                    limit=limit,
                )
            )
        )

    @api.post("/stocks/screen", tags=["个股研究"], summary="全池截面筛选与分页")
    def stocks_screen(payload: StocksScreenRequest | None = None) -> Response:
        body = payload.model_dump(exclude_unset=True) if payload is not None else {}
        return _strict_json(get_router()._post_stocks_screen(body))

    @api.get("/limit-up/board", tags=["市场与板块"], summary="涨停复盘与分制度共性")
    def limit_up_board(
        trade_date: str | None = Query(default=None, description="交易日 YYYY-MM-DD"),
        as_of_date: str | None = Query(
            default=None, description="防未来截止日 YYYY-MM-DD"
        ),
        horizon: str | None = Query(default=None, description="后继收益期限（1..30）"),
        exclude_st: str | None = Query(
            default=None, description="剔除 ST 口径 true/false"
        ),
        board_group: str | None = Query(default=None, description="板别筛选"),
        ts_code: str | None = Query(default=None, description="按单股过滤"),
    ) -> Response:
        return _strict_json(
            get_router()._get_limit_up_board(
                _q(
                    trade_date=trade_date,
                    as_of_date=as_of_date,
                    horizon=horizon,
                    exclude_st=exclude_st,
                    board_group=board_group,
                    ts_code=ts_code,
                )
            )
        )

    @api.get(
        "/sectors/board", tags=["市场与板块"], summary="申万 PIT 行业板块与 R03 轮动"
    )
    def sectors_board(
        trade_date: str | None = Query(default=None, description="交易日 YYYY-MM-DD"),
        sector_level: str | None = Query(default=None, description="层级 L1/L2/L3"),
        sector_code: str | None = Query(
            default=None, description="行业代码（返回冻结篮子）"
        ),
        ts_code: str | None = Query(default=None, description="按个股反查行业"),
    ) -> Response:
        return _strict_json(
            get_router()._get_sectors_board(
                _q(
                    trade_date=trade_date,
                    sector_level=sector_level,
                    sector_code=sector_code,
                    ts_code=ts_code,
                )
            )
        )

    @api.get("/market/overview", tags=["市场与板块"], summary="市场总览快照")
    def market_overview(
        trade_date: str | None = Query(default=None, description="交易日 YYYY-MM-DD"),
    ) -> Response:
        return _strict_json(
            get_router()._get_market_overview(_q(trade_date=trade_date))
        )

    @api.get("/initialize/status", tags=["调度与运维"], summary="查询数据湖初始化状态")
    def initialize_status() -> Response:
        return _strict_json(get_router().orchestrator.get_initialize_status())

    @api.post("/initialize/run", tags=["调度与运维"], summary="触发最小初始化")
    def initialize_run(payload: InitializeRunRequest | None = None) -> Response:
        body = payload.model_dump(exclude_unset=True) if payload is not None else {}
        return _strict_json(get_router()._post_initialize_run(body))

    @api.get("/jobs/runs", tags=["调度与运维"], summary="任务运行审计流水")
    def jobs_runs(
        limit: str | None = Query(default=None, description="返回条数（1..200）"),
    ) -> Response:
        return _strict_json(get_router()._get_jobs_runs(_q(limit=limit)))

    @api.post("/jobs/trigger", tags=["调度与运维"], summary="触发一键补日任务")
    def jobs_trigger(payload: JobsTriggerRequest | None = None) -> Response:
        body = payload.model_dump(exclude_unset=True) if payload is not None else {}
        return _strict_json(get_router()._post_jobs_trigger(body))

    @api.get("/diagnostics", tags=["调度与运维"], summary="环境与单源缺口诊断")
    def diagnostics() -> Response:
        return _strict_json(get_router()._get_diagnostics())

    return api


__all__ = ["ProV2ApiRouter", "build_fastapi_router"]
