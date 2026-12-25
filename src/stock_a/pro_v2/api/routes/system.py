"""目录、状态、初始化、调度任务与环境诊断子路由。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from fastapi import APIRouter, Query, Response

from stock_a.pro_v2.api.common import (
    InitializeRunRequest,
    JobsTriggerRequest,
    q_dict,
    strict_json,
)


def build_system_routes(get_router: Callable[[], Any]) -> APIRouter:
    """挂载 /catalog、/status、/initialize/*、/jobs/*、/diagnostics。"""
    sub = APIRouter()

    @sub.get("/catalog", tags=["目录与状态"], summary="获取可用交易日与覆盖目录")
    def catalog() -> Response:
        return strict_json(get_router()._get_catalog())

    @sub.get("/status", tags=["目录与状态"], summary="获取单日波段与逐源健康状态")
    def status(
        trade_date: str | None = Query(default=None, description="交易日 YYYY-MM-DD"),
    ) -> Response:
        return strict_json(get_router()._get_status(q_dict(trade_date=trade_date)))

    @sub.get("/initialize/status", tags=["调度与运维"], summary="查询数据湖初始化状态")
    def initialize_status() -> Response:
        return strict_json(get_router().orchestrator.get_initialize_status())

    @sub.post("/initialize/run", tags=["调度与运维"], summary="触发最小初始化")
    def initialize_run(payload: InitializeRunRequest | None = None) -> Response:
        body = payload.model_dump(exclude_unset=True) if payload is not None else {}
        return strict_json(get_router()._post_initialize_run(body))

    @sub.get("/jobs/runs", tags=["调度与运维"], summary="任务运行审计流水")
    def jobs_runs(
        limit: str | None = Query(default=None, description="返回条数（1..200）"),
    ) -> Response:
        return strict_json(get_router()._get_jobs_runs(q_dict(limit=limit)))

    @sub.post("/jobs/trigger", tags=["调度与运维"], summary="触发一键补日任务")
    def jobs_trigger(payload: JobsTriggerRequest | None = None) -> Response:
        body = payload.model_dump(exclude_unset=True) if payload is not None else {}
        return strict_json(get_router()._post_jobs_trigger(body))

    @sub.get("/jobs/plan", tags=["调度与运维"], summary="日更与补缺计划预览（干跑）")
    def jobs_plan(
        target_end_date: str | None = Query(
            default=None, description="目标截止日 YYYY-MM-DD"
        ),
        include_extended_waves: str | None = Query(
            default=None, description="是否包含扩展波段 W2/W3/W4"
        ),
    ) -> Response:
        return strict_json(
            get_router()._get_jobs_plan(
                q_dict(
                    target_end_date=target_end_date,
                    include_extended_waves=include_extended_waves,
                )
            )
        )

    @sub.post("/jobs/cancel", tags=["调度与运维"], summary="协作式取消运行中任务")
    def jobs_cancel() -> Response:
        return strict_json(get_router()._post_jobs_cancel())

    @sub.post("/jobs/recover", tags=["调度与运维"], summary="跨重启恢复残留任务")
    def jobs_recover() -> Response:
        return strict_json(get_router()._post_jobs_recover())

    @sub.get("/diagnostics", tags=["调度与运维"], summary="环境与单源缺口诊断")
    def diagnostics() -> Response:
        return strict_json(get_router()._get_diagnostics())

    @sub.get(
        "/diagnostics/lineage",
        tags=["调度与运维"],
        summary="基于落盘质量证据的数据血缘与核验诊断",
    )
    def diagnostics_lineage(
        trade_date: str | None = Query(default=None, description="交易日 YYYY-MM-DD"),
        ts_code: str | None = Query(default=None, description="可选单股代码"),
    ) -> Response:
        return strict_json(
            get_router()._get_diagnostics_lineage(
                q_dict(trade_date=trade_date, ts_code=ts_code)
            )
        )

    return sub
