"""市场总览（温度计/机构Top10/高增长/Radar）、涨停复盘与申万板块子路由。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from fastapi import APIRouter, Query, Response

from stock_a.pro_v2.api.common import q_dict, strict_json


def build_market_routes(get_router: Callable[[], Any]) -> APIRouter:
    """挂载 /market/overview、/limit-up/board、/sectors/board。"""
    sub = APIRouter()

    @sub.get("/market/overview", tags=["市场与板块"], summary="市场总览快照")
    def market_overview(
        trade_date: str | None = Query(default=None, description="交易日 YYYY-MM-DD"),
    ) -> Response:
        return strict_json(
            get_router()._get_market_overview(q_dict(trade_date=trade_date))
        )

    @sub.get("/limit-up/board", tags=["市场与板块"], summary="涨停复盘与分制度共性")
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
        return strict_json(
            get_router()._get_limit_up_board(
                q_dict(
                    trade_date=trade_date,
                    as_of_date=as_of_date,
                    horizon=horizon,
                    exclude_st=exclude_st,
                    board_group=board_group,
                    ts_code=ts_code,
                )
            )
        )

    @sub.get(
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
        return strict_json(
            get_router()._get_sectors_board(
                q_dict(
                    trade_date=trade_date,
                    sector_level=sector_level,
                    sector_code=sector_code,
                    ts_code=ts_code,
                )
            )
        )

    return sub
