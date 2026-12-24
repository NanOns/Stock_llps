"""个股解析、K 线、画像、深度三 Tab 与截面筛选子路由。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from fastapi import APIRouter, Query, Response

from stock_a.pro_v2.api.common import StocksScreenRequest, q_dict, strict_json


def build_stocks_routes(get_router: Callable[[], Any]) -> APIRouter:
    """挂载 /stocks/resolve、/stock/kline、/stock/profile、/stock/tab、/stocks/screen。"""
    sub = APIRouter()

    @sub.get("/stocks/resolve", tags=["个股研究"], summary="证券代码/名称解析")
    def stocks_resolve(
        query: str | None = Query(default=None, description="代码/简称"),
        q: str | None = Query(default=None, description="query 兼容别名"),
        limit: str | None = Query(default=None, description="返回条数上限（1..50）"),
        trade_date: str | None = Query(
            default=None, description="观察交易日 YYYY-MM-DD"
        ),
    ) -> Response:
        return strict_json(
            get_router()._get_stocks_resolve(
                q_dict(query=query, q=q, limit=limit, trade_date=trade_date)
            )
        )

    @sub.get("/stock/kline", tags=["个股研究"], summary="个股双坐标日/周/月 K 线")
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
        return strict_json(
            get_router()._get_stock_kline(
                q_dict(
                    ts_code=ts_code,
                    symbol=symbol,
                    coord=coord,
                    period=period,
                    limit=limit,
                    trade_date=trade_date,
                )
            )
        )

    @sub.get("/stock/profile", tags=["个股研究"], summary="个股完整画像与落选原因")
    def stock_profile(
        ts_code: str | None = Query(default=None, description="Tushare 规范代码"),
        symbol: str | None = Query(default=None, description="ts_code 兼容别名"),
        trade_date: str | None = Query(
            default=None, description="研究交易日 YYYY-MM-DD"
        ),
    ) -> Response:
        return strict_json(
            get_router()._get_stock_profile(
                q_dict(ts_code=ts_code, symbol=symbol, trade_date=trade_date)
            )
        )

    @sub.get(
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
        return strict_json(
            get_router()._get_stock_tab(
                q_dict(
                    ts_code=ts_code,
                    symbol=symbol,
                    name=name,
                    trade_date=trade_date,
                    limit=limit,
                )
            )
        )

    @sub.post("/stocks/screen", tags=["个股研究"], summary="全池截面筛选与分页")
    def stocks_screen(payload: StocksScreenRequest | None = None) -> Response:
        body = payload.model_dump(exclude_unset=True) if payload is not None else {}
        return strict_json(get_router()._post_stocks_screen(body))

    return sub
