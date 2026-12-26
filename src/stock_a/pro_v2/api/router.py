"""Tushare Pro V2 API 根路由器与上下文装配器（纯路由汇总，具体 SQL 均已拆分至 api/queries/）。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from fastapi import APIRouter
from psycopg import errors as pg_errors

from stock_a.pro_v2.api.queries import (
    assets_queries,
    market_queries,
    research_job_queries,
    stock_queries,
    stock_tab_queries,
    system_queries,
    watch_pool_queries,
)
from stock_a.pro_v2.api.routes.assets import build_assets_routes
from stock_a.pro_v2.api.routes.factors_backtest import build_factors_backtest_routes
from stock_a.pro_v2.api.routes.market import build_market_routes
from stock_a.pro_v2.api.routes.research_jobs import build_research_jobs_routes
from stock_a.pro_v2.api.routes.stocks import build_stocks_routes
from stock_a.pro_v2.api.routes.strategies import build_strategies_routes
from stock_a.pro_v2.api.routes.system import build_system_routes
from stock_a.pro_v2.api.routes.watch_pool import build_watch_pool_routes
from stock_a.pro_v2.backtest.async_runner import AsyncResearchRunner, ResearchJobStore
from stock_a.pro_v2.backtest.experiment_store import ExperimentStore
from stock_a.pro_v2.backtest.strategy_store import StrategyConfigStore
from stock_a.pro_v2.config import ProV2Config, load_pro_v2_config
from stock_a.pro_v2.factors.custom_store import (
    CustomFactorStore,
    compile_custom_definitions,
)
from stock_a.pro_v2.factors.engine import FactorEngine
from stock_a.pro_v2.lake.duckdb_reader import DuckDBReader
from stock_a.pro_v2.lake.schemas import SAMPLE_ORIGIN_REAL_LAKE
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
        factor_engine: FactorEngine | None = None,
        experiment_store: ExperimentStore | None = None,
        custom_factor_store: CustomFactorStore | None = None,
        strategy_store: StrategyConfigStore | None = None,
        research_job_store: ResearchJobStore | None = None,
        research_runner: AsyncResearchRunner | None = None,
        factor_sample_origin: str = SAMPLE_ORIGIN_REAL_LAKE,
    ) -> None:
        self.config = config or load_pro_v2_config(
            ensure_lake_dirs=True, validate_volume=True
        )
        self.dsn = dsn
        self.reader = reader or DuckDBReader(config=self.config, dsn=self.dsn)
        self.factor_engine = factor_engine or FactorEngine(
            lake_root=self.config.lake_root
        )
        self.factor_sample_origin = factor_sample_origin
        self.experiment_store = experiment_store or ExperimentStore(
            config=self.config, dsn=self.dsn
        )
        self.custom_factor_store = custom_factor_store or CustomFactorStore(
            config=self.config, dsn=self.dsn
        )
        self.strategy_store = strategy_store or StrategyConfigStore(
            config=self.config, dsn=self.dsn
        )
        if factor_engine is None:
            try:
                custom_rows = self.custom_factor_store.list_definitions(
                    include_archived=False
                )
                if custom_rows:
                    custom_plugins = compile_custom_definitions(
                        custom_rows, builtin_plugins=self.factor_engine.builtin_plugins
                    )
                    self.factor_engine.reload_custom_plugins(custom_plugins)
            except pg_errors.UndefinedTable:
                pass
        self.research_job_store = research_job_store or ResearchJobStore(
            config=self.config, dsn=self.dsn
        )
        self.research_runner = research_runner or AsyncResearchRunner(
            reader=self.reader, store=self.research_job_store
        )
        if research_runner is None:
            research_job_queries.register_default_research_handlers(self)
        self.orchestrator = orchestrator or WaveOrchestrator(
            config=self.config, dsn=self.dsn
        )

    def close(self) -> None:
        self.research_runner.close(wait=True)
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

    def _get_initialize_status(self) -> dict[str, Any]:
        return system_queries.get_initialize_status(self)

    def _post_initialize_run(self, body: dict[str, Any]) -> dict[str, Any]:
        return system_queries.post_initialize_run(self, body)

    def _get_jobs_runs(self, query: dict[str, str]) -> dict[str, Any]:
        return system_queries.get_jobs_runs(self, query)

    def _post_jobs_trigger(self, body: dict[str, Any]) -> dict[str, Any]:
        return system_queries.post_jobs_trigger(self, body)

    def _get_jobs_plan(self, query: dict[str, str]) -> dict[str, Any]:
        return system_queries.get_jobs_plan(self, query)

    def _post_jobs_cancel(self) -> dict[str, Any]:
        return system_queries.post_jobs_cancel(self)

    def _post_jobs_recover(self) -> dict[str, Any]:
        return system_queries.post_jobs_recover(self)

    def _get_diagnostics(self) -> dict[str, Any]:
        return system_queries.get_diagnostics(self)

    def _get_diagnostics_lineage(self, query: dict[str, str]) -> dict[str, Any]:
        return system_queries.get_diagnostics_lineage(self, query)

    def _get_watch_pool(self, query: dict[str, str]) -> dict[str, Any]:
        return watch_pool_queries.get_watch_pool(self, query)

    def _post_watch_pool(self, body: dict[str, Any]) -> dict[str, Any]:
        return watch_pool_queries.post_watch_pool_entry(self, body)

    def _post_watch_pool_exit(
        self, watch_id: int, body: dict[str, Any]
    ) -> dict[str, Any]:
        return watch_pool_queries.post_watch_pool_exit(self, watch_id, body)

    def _delete_watch_pool(
        self, watch_id: int, query: dict[str, str]
    ) -> dict[str, Any]:
        return watch_pool_queries.delete_watch_pool_entry(self, watch_id, query)

    def _get_watch_notes(self, watch_id: int, query: dict[str, str]) -> dict[str, Any]:
        return watch_pool_queries.get_watch_notes(self, watch_id, query)

    def _post_watch_note(self, watch_id: int, body: dict[str, Any]) -> dict[str, Any]:
        return watch_pool_queries.post_watch_note(self, watch_id, body)

    def _get_watchlist(self, query: dict[str, str]) -> dict[str, Any]:
        return watch_pool_queries.get_watchlist(self, query)

    def _post_watchlist(self, body: dict[str, Any]) -> dict[str, Any]:
        return watch_pool_queries.post_watchlist_item(self, body)

    def _delete_watchlist(self, query: dict[str, str]) -> dict[str, Any]:
        return watch_pool_queries.delete_watchlist_item(self, query)

    def _get_assets_backup(self) -> dict[str, Any]:
        return assets_queries.get_assets_backup(self)

    def _post_assets_restore(self, body: dict[str, Any]) -> dict[str, Any]:
        return assets_queries.post_assets_restore(self, body)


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
    api.include_router(build_watch_pool_routes(get_router))
    api.include_router(build_assets_routes(get_router))
    api.include_router(build_factors_backtest_routes(get_router))
    api.include_router(build_research_jobs_routes(get_router))
    api.include_router(build_strategies_routes(get_router))
    return api


__all__ = ["ProV2ApiRouter", "build_fastapi_router"]
