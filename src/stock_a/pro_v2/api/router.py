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
from datetime import date, timedelta
from typing import Any

from stock_a.pro_v2.api.serializers import build_v2_envelope, sanitize_json_value
from stock_a.pro_v2.client.tushare_market_fetcher import normalize_ts_code
from stock_a.pro_v2.config import PRO_V2_TARGET_DB, ProV2Config, load_pro_v2_config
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

    def handle(
        self,
        method: str,
        path: str,
        query: dict[str, str],
        body: dict[str, Any] | None = None,
    ) -> tuple[int, dict[str, Any]]:
        """统一分发 /api/v2/* 请求，返回 (http_status, json_dict)。"""
        m = method.upper()
        try:
            if m == "GET":
                if path == "/api/v2/catalog":
                    return 200, self._get_catalog()
                if path == "/api/v2/status":
                    return 200, self._get_status(query)
                if path == "/api/v2/stocks/resolve":
                    return 200, self._get_stocks_resolve(query)
                if path == "/api/v2/stock/kline":
                    return 200, self._get_stock_kline(query)
                if path == "/api/v2/stock/profile":
                    return 200, self._get_stock_profile(query)
                if path == "/api/v2/initialize/status":
                    return 200, self.orchestrator.get_initialize_status()
                if path == "/api/v2/jobs/runs":
                    return 200, self._get_jobs_runs(query)
                if path == "/api/v2/diagnostics":
                    return 200, self._get_diagnostics()
            elif m == "POST":
                payload = body or {}
                if path == "/api/v2/stocks/screen":
                    return 200, self._post_stocks_screen(payload)
                if path == "/api/v2/initialize/run":
                    return 200, self._post_initialize_run(payload)
                if path == "/api/v2/jobs/trigger":
                    return 200, self._post_jobs_trigger(payload)
            elif m == "DELETE":
                return 404, {
                    "ok": False,
                    "code": "V2_ROUTE_NOT_FOUND",
                    "message": f"未实现的 DELETE 路由：{path}",
                }
            return 404, {
                "ok": False,
                "code": "V2_ROUTE_NOT_FOUND",
                "message": f"未知 V2 接口路径：{m} {path}",
            }
        except LakeUninitializedError as exc:
            return 200, {
                "ok": True,
                "state": "LAKE_UNINITIALIZED",
                "initialized": False,
                "snapshot_seq": 0,
                "trade_date": None,
                "message": str(exc),
            }
        except ValueError as exc:
            return 400, {
                "ok": False,
                "code": "V2_PARAM_INVALID",
                "message": str(exc),
            }
        except Exception as exc:
            return 500, {
                "ok": False,
                "code": "V2_INTERNAL_ERROR",
                "message": f"V2 服务内部错误：{exc}",
            }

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
                    rps60, rps120, ma_bull, exclusion_reason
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

            return build_v2_envelope(
                {
                    "basic": basic_info,
                    "profile": profile_data,
                    "technical": technical,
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


__all__ = ["ProV2ApiRouter"]
