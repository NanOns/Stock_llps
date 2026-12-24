"""Tushare Pro V2 API 根路由器与上下文装配器（纯路由汇总，具体 SQL 均已拆分至 api/queries/）。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from fastapi import APIRouter

from stock_a.pro_v2.api.queries import (
    market_queries,
    stock_queries,
    stock_tab_queries,
    system_queries,
)
from stock_a.pro_v2.api.routes.market import build_market_routes
from stock_a.pro_v2.api.routes.stocks import build_stocks_routes
from stock_a.pro_v2.api.routes.system import build_system_routes
from stock_a.pro_v2.config import ProV2Config, load_pro_v2_config
from stock_a.pro_v2.lake.duckdb_reader import DuckDBReader
from stock_a.pro_v2.scheduler.wave_orchestrator import WaveOrchestrator


class ProV2ApiRouter:
    """进程级 V2 API 依赖上下文（持有 reader/orchestrator，业务查询全部委托至 api/queries/*）。"""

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

    def _get_catalog(self) -> dict[str, Any]:
        return system_queries.get_catalog(self)

    def _get_status(self, query: dict[str, str]) -> dict[str, Any]:
        return system_queries.get_status(self, query)

    def _get_stocks_resolve(self, query: dict[str, str]) -> dict[str, Any]:
        return stock_queries.get_stocks_resolve(self, query)

    def _get_stock_kline(self, query: dict[str, str]) -> dict[str, Any]:
        return stock_queries.get_stock_kline(self, query)

    def _get_stock_profile(self, query: dict[str, str]) -> dict[str, Any]:
        return stock_queries.get_stock_profile(self, query)

    def _get_stock_tab(self, query: dict[str, str]) -> dict[str, Any]:
        return stock_tab_queries.get_stock_tab(self, query)

    def _post_stocks_screen(self, body: dict[str, Any]) -> dict[str, Any]:
        return stock_queries.post_stocks_screen(self, body)

    def _get_market_overview(self, query: dict[str, str]) -> dict[str, Any]:
        return market_queries.get_market_overview(self, query)

    def _get_limit_up_board(self, query: dict[str, str]) -> dict[str, Any]:
        return market_queries.get_limit_up_board(self, query)

    def _get_sectors_board(self, query: dict[str, str]) -> dict[str, Any]:
        return market_queries.get_sectors_board(self, query)

    def _post_initialize_run(self, body: dict[str, Any]) -> dict[str, Any]:
        return system_queries.post_initialize_run(self, body)

    def _get_jobs_runs(self, query: dict[str, str]) -> dict[str, Any]:
        return system_queries.get_jobs_runs(self, query)

    def _post_jobs_trigger(self, body: dict[str, Any]) -> dict[str, Any]:
        return system_queries.post_jobs_trigger(self, body)

    def _get_diagnostics(self) -> dict[str, Any]:
        return system_queries.get_diagnostics(self)


def build_fastapi_router(
    get_router: Callable[[], ProV2ApiRouter],
    *,
    prefix: str = "/api/v2",
) -> APIRouter:
    """汇总挂载各领域 FastAPI 子路由（Phase 6 去掉 v2 只需改 prefix='/api'）。"""
    api = APIRouter(prefix=prefix)
    api.include_router(build_system_routes(get_router))
    api.include_router(build_stocks_routes(get_router))
    api.include_router(build_market_routes(get_router))
    return api


__all__ = ["ProV2ApiRouter", "build_fastapi_router"]
