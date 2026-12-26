"""Pro V2 API 公共参数解析、严格 JSON 响应封装与 Pydantic 请求模型。"""

from __future__ import annotations

import math
from datetime import date
from typing import Any

from fastapi import Response
from pydantic import BaseModel, ConfigDict, Field

from stock_a.pro_v2.api.serializers import dumps_strict_json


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


def is_pit_latest_date(eff_date: date | None, latest_trade_date: date | None) -> bool:
    """判断当前查询日期是否为快照最新交易日（用于严格约束是否允许回退 stock_basic 最新名录简称）。"""
    if eff_date is None or latest_trade_date is None:
        return False
    return eff_date >= latest_trade_date


def build_pit_name_cte(
    leased: Any,
    eff_date: date | None,
    *,
    cte_alias: str = "nc",
) -> tuple[str, list[Any], bool]:
    """构建全站共享按日 PIT 证券简称 CTE（P1-03 单一真相）。

    返回 `(cte_sql_fragment, bind_params, is_latest_date)`：
    - `eff_name`：在 `eff_date` 严格满足 `start_date <= eff_date <= end_date` 且
      明确具公告证据 `ann_date IS NOT NULL AND ann_date <= eff_date` 的最新有效简称；
    - `has_future_change`：该股是否存在缺公告证据（`ann_date IS NULL`）或晚于 `eff_date`
      生效/公告的更名记录；
    - 当 `dims/namechange` 缺失但存在 `dims/security_alias_map` 时，按同一公告可见条件从
      `HISTORICAL_NAME` 推导；历史日缺证时严禁回退 `stock_basic.name`，统一以 `ts_code` 回退。
    """
    is_latest = is_pit_latest_date(eff_date, getattr(leased, "latest_trade_date", None))
    if eff_date is not None and leased.has_table("dims/namechange"):
        nc_src = leased.read_parquet_sql("dims/namechange")
        sql = f"""{cte_alias} AS (
            WITH _nc_eff AS (
                SELECT
                    CAST(ts_code AS VARCHAR) AS ts_code,
                    NULLIF(TRIM(CAST(name AS VARCHAR)), '') AS eff_name
                FROM {nc_src}
                WHERE start_date <= ?
                  AND (end_date IS NULL OR end_date >= ?)
                  AND ann_date IS NOT NULL
                  AND ann_date <= ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY CAST(ts_code AS VARCHAR)
                    ORDER BY start_date DESC NULLS LAST, ann_date DESC NULLS LAST
                ) = 1
            ),
            _nc_fut AS (
                SELECT DISTINCT CAST(ts_code AS VARCHAR) AS ts_code
                FROM {nc_src}
                WHERE ann_date IS NULL
                   OR ann_date > ?
                   OR (start_date IS NOT NULL AND start_date > ?)
            )
            SELECT
                COALESCE(e.ts_code, f.ts_code) AS ts_code,
                e.eff_name AS eff_name,
                (f.ts_code IS NOT NULL) AS has_future_change
            FROM _nc_eff e
            FULL OUTER JOIN _nc_fut f ON e.ts_code = f.ts_code
        )"""
        return sql, [eff_date, eff_date, eff_date, eff_date, eff_date], is_latest
    if eff_date is not None and leased.has_table("dims/security_alias_map"):
        al_src = leased.read_parquet_sql("dims/security_alias_map")
        al_cols = {
            str(c[0])
            for c in leased.cursor.execute(
                f"DESCRIBE SELECT * FROM {al_src}"
            ).fetchall()
        }
        if "ann_date" in al_cols:
            sql = f"""{cte_alias} AS (
                WITH _nc_eff AS (
                    SELECT
                        CAST(ts_code AS VARCHAR) AS ts_code,
                        NULLIF(TRIM(CAST(alias_name AS VARCHAR)), '') AS eff_name
                    FROM {al_src}
                    WHERE CAST(relation_kind AS VARCHAR) = 'HISTORICAL_NAME'
                      AND effective_start <= ?
                      AND (effective_end IS NULL OR effective_end >= ?)
                      AND ann_date IS NOT NULL
                      AND ann_date <= ?
                      AND COALESCE(TRIM(CAST(alias_name AS VARCHAR)), '') <> ''
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY CAST(ts_code AS VARCHAR)
                        ORDER BY effective_start DESC NULLS LAST, ann_date DESC NULLS LAST
                    ) = 1
                ),
                _nc_fut AS (
                    SELECT DISTINCT CAST(ts_code AS VARCHAR) AS ts_code
                    FROM {al_src}
                    WHERE CAST(relation_kind AS VARCHAR) = 'HISTORICAL_NAME'
                      AND (
                          ann_date IS NULL
                          OR ann_date > ?
                          OR (effective_start IS NOT NULL AND effective_start > ?)
                      )
                )
                SELECT
                    COALESCE(e.ts_code, f.ts_code) AS ts_code,
                    e.eff_name AS eff_name,
                    (f.ts_code IS NOT NULL) AS has_future_change
                FROM _nc_eff e
                FULL OUTER JOIN _nc_fut f ON e.ts_code = f.ts_code
            )"""
            return sql, [eff_date, eff_date, eff_date, eff_date, eff_date], is_latest
        sql = f"""{cte_alias} AS (
            SELECT DISTINCT
                CAST(ts_code AS VARCHAR) AS ts_code,
                NULL::VARCHAR AS eff_name,
                TRUE AS has_future_change
            FROM {al_src}
            WHERE CAST(relation_kind AS VARCHAR) = 'HISTORICAL_NAME'
        )"""
        return sql, [], is_latest
    return (
        f"{cte_alias} AS ("
        "SELECT NULL::VARCHAR AS ts_code, NULL::VARCHAR AS eff_name, FALSE AS has_future_change WHERE FALSE"
        ")",
        [],
        is_latest,
    )


def pit_display_name_sql(
    ts_code_expr: str,
    sb_name_expr: str,
    *,
    is_latest_date: bool,
    cte_alias: str = "nc",
) -> str:
    """与 build_pit_name_cte 配对的按日 PIT 简称展示/搜索统一 SQL 表达式（P1-03）。

    - 历史日（`not is_latest_date`）：仅采信 `nc.eff_name`，缺证直接回退证券代码 `ts_code_expr`（绝不读最新名录）；
    - 最新日（`is_latest_date`）：优先 `nc.eff_name`；仅当无未来未生效改名记录时才回退 `sb_name_expr`，再兜底 `ts_code_expr`。
    """
    if not is_latest_date:
        return f"COALESCE(NULLIF(TRIM({cte_alias}.eff_name), ''), CAST({ts_code_expr} AS VARCHAR))"
    return (
        f"COALESCE(NULLIF(TRIM({cte_alias}.eff_name), ''), "
        f"CASE WHEN COALESCE({cte_alias}.has_future_change, FALSE) THEN NULL "
        f"ELSE NULLIF(TRIM(CAST({sb_name_expr} AS VARCHAR)), '') END, "
        f"CAST({ts_code_expr} AS VARCHAR))"
    )


def q_dict(**raw: str | None) -> dict[str, str]:
    """过滤 None 查询参数，构造紧凑字符串字典。"""
    return {k: v for k, v in raw.items() if v is not None}


def strict_json(payload: Any, status_code: int = 200) -> Response:
    """严格 JSON 响应（拒绝 NaN/Inf，禁用缓存）。"""
    return Response(
        content=dumps_strict_json(payload),
        status_code=status_code,
        media_type="application/json; charset=utf-8",
        headers={"Cache-Control": "no-store"},
    )


class StocksScreenRequest(BaseModel):
    """POST /api/v2/stocks/screen 请求体（V3.2 全维筛选、双榜分离与 5 套预设）。"""

    model_config = ConfigDict(extra="allow")
    trade_date: str | None = Field(default=None, description="交易日 YYYY-MM-DD")
    q: str | None = Field(default=None, description="代码或简称模糊过滤")
    page: int | str | None = Field(default=1, description="页码（>=1）")
    page_size: int | str | None = Field(default=50, description="每页条数（1..200）")
    preset: str | None = Field(
        default="BALANCED",
        description="评分预设 BALANCED/MOMENTUM/FLOW_TREND/VALUE_QUALITY/LOW_RISK",
    )
    ranking_mode: str | None = Field(
        default="AUTO",
        description="榜单范围 AUTO/FULL_4D/PRICE_BASE/ALL",
    )
    only_research_universe: bool | str | None = Field(
        default=False, description="仅看沪深正式研究池"
    )
    exclude_st: bool | str | None = Field(
        default=False, description="严格剔除 ST 与 ST 未知股"
    )
    only_ma_bull: bool | str | None = Field(default=False, description="仅看多头排列")
    sw_l1_code: str | None = Field(default=None, description="申万一级行业代码")
    sw_l2_code: str | None = Field(default=None, description="申万二级行业代码")
    sw_l3_code: str | None = Field(default=None, description="申万三级行业代码")
    sw_l2_rrg_quadrant: str | None = Field(
        default=None, description="所属申万 L2 RRG 象限"
    )
    score_tier: str | None = Field(
        default=None, description="评分层级 FULL_4D/PARTIAL_COVERAGE/BASE_ONLY"
    )
    safety_eval_status: str | None = Field(
        default=None, description="安全评估态 ALL_VERIFIED/PARTIAL_UNKNOWN/ALL_UNKNOWN"
    )
    max_unknown_risk_count: int | str | None = Field(
        default=None, description="最大允许未知风险灯数量"
    )
    exclude_any_risk_hit: bool | str | None = Field(
        default=False, description="排除任意基本面或量价红灯命中标的"
    )
    is_margin_eligible: bool | str | None = Field(
        default=None, description="是否融资融券标的"
    )
    gn_code: str | None = Field(
        default=None,
        description="TDX 概念代码（仅限最新交易日且 observed_date==latest）",
    )
    sort_by: str | None = Field(default=None, description="排序字段")
    sort_dir: str | None = Field(default="desc", description="排序方向 asc/desc")
    decision_at: str | None = Field(
        default=None,
        description="决策时点 EOD_1720/EVENING_2110/NEXT_OPEN_0905（启用全链波段隔离）",
    )
    factor_id: str | None = Field(
        default=None, description="已注册原生因子 ID（如 core5_composite）"
    )
    factor_min: float | str | None = Field(default=None, description="因子值下限")
    factor_max: float | str | None = Field(default=None, description="因子值上限")
    factor_params: dict[str, Any] | None = Field(
        default=None, description="因子可选参数覆写"
    )
    neutralize: dict[str, Any] | None = Field(
        default=None, description="因子可选截面中性化配置"
    )
    strict_pit: bool | str | None = Field(
        default=False, description="因子严格波段 PIT 模式"
    )
    timeout_sec: float | None = Field(
        default=None, description="交互因子评估超时上限（<=10s）"
    )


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
    include_extended_waves: bool | str | None = Field(
        default=False, description="是否同步拉取 W1 指数与 W2/W3/W4 扩展波段"
    )
    include_stock_domains: bool | str | None = Field(
        default=False, description="是否同步拉取按股财报/筹码/披露日历域"
    )
    user_confirmed_g3: bool | str | None = Field(
        default=False, description="G3 Stage 3 全量历史初始化用户显式确认标记"
    )
    allow_overwrite_active: bool | str | None = Field(
        default=None, description="是否允许覆盖已有活跃快照（仅授权场景）"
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
    include_extended_waves: bool | str | None = Field(
        default=True, description="是否同步补齐 W1 指数与 W2/W3/W4 扩展波段"
    )
    include_stock_domains: bool | str | None = Field(
        default=None, description="是否同步推进按股财报/筹码/披露日历增量与周六游标"
    )
    daily_stock_batch_size: int | str | None = Field(
        default=None, description="按股域单批刷新家数（1..500）"
    )
    sync: bool | str | None = Field(default=False, description="是否同步执行")
