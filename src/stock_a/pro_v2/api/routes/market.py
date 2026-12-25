"""市场总览（温度计/RRG切换/综合强榜/机构Top10/高增长/观察池预警）、涨停复盘与申万板块子路由。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from fastapi import APIRouter, Query, Response

from stock_a.pro_v2.api.common import q_dict, strict_json


def build_market_routes(get_router: Callable[[], Any]) -> APIRouter:
    """挂载 /market/overview、/limit-up/board、/sectors/board。"""
    sub = APIRouter()

    @sub.get("/market/overview", tags=["市场与板块"], summary="市场总览快照（V3.2）")
    def market_overview(
        trade_date: str | None = Query(default=None, description="交易日 YYYY-MM-DD"),
    ) -> Response:
        return strict_json(
            get_router()._get_market_overview(q_dict(trade_date=trade_date))
        )

    @sub.get(
        "/limit-up/board", tags=["市场与板块"], summary="涨停复盘与按需有界路径/共性"
    )
    def limit_up_board(
        trade_date: str | None = Query(
            default=None, description="出生交易日 YYYY-MM-DD"
        ),
        as_of_date: str | None = Query(
            default=None,
            description="观察截止日 YYYY-MM-DD（默认等于 trade_date 严格防未来泄漏）",
        ),
        horizon: str | None = Query(default=None, description="后继收益期限（1..30）"),
        exclude_st: str | None = Query(
            default=None,
            description="剔除 ST 口径 true/false（严格排除 is_st IS NULL）",
        ),
        board_group: str | None = Query(default=None, description="板别筛选"),
        sector_level: str | None = Query(
            default=None, description="共性统计行业层级 L1/L2/L3（默认 L2）"
        ),
        ts_code: str | None = Query(default=None, description="按单股过滤"),
        page: str | None = Query(default=None, description="事件分页页码（>=1）"),
        page_size: str | None = Query(
            default=None, description="事件每页条数（1..200，默认 50）"
        ),
    ) -> Response:
        return strict_json(
            get_router()._get_limit_up_board(
                q_dict(
                    trade_date=trade_date,
                    as_of_date=as_of_date,
                    horizon=horizon,
                    exclude_st=exclude_st,
                    board_group=board_group,
                    sector_level=sector_level,
                    ts_code=ts_code,
                    page=page,
                    page_size=page_size,
                )
            )
        )

    @sub.get(
        "/sectors/board",
        tags=["市场与板块"],
        summary="申万 PIT 行业板块、自定义 RRG 与成分下钻",
    )
    def sectors_board(
        trade_date: str | None = Query(default=None, description="交易日 YYYY-MM-DD"),
        sector_level: str | None = Query(default=None, description="层级 L1/L2/L3"),
        sector_code: str | None = Query(
            default=None, description="行业代码（返回 RRG 尾迹与 PIT 成分下钻）"
        ),
        trail_days: str | None = Query(
            default=None, description="L1/L2 RRG 尾迹回看交易日数（1..60，默认 10）"
        ),
        exclude_st: str | None = Query(
            default=None, description="涨停共性排序是否采用剔 ST 口径"
        ),
        ts_code: str | None = Query(default=None, description="按个股反查所属申万行业"),
    ) -> Response:
        return strict_json(
            get_router()._get_sectors_board(
                q_dict(
                    trade_date=trade_date,
                    sector_level=sector_level,
                    sector_code=sector_code,
                    trail_days=trail_days,
                    exclude_st=exclude_st,
                    ts_code=ts_code,
                )
            )
        )

    return sub
