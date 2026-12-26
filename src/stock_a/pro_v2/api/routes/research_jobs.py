"""Phase 6 异步量化研究任务与历史多方案 A/B 对比路由。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from fastapi import APIRouter, Response
from pydantic import BaseModel, ConfigDict

from stock_a.pro_v2.api.common import q_dict, strict_json
from stock_a.pro_v2.api.queries import research_job_queries as queries


class ResearchJobSubmitRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    job_type: str
    title: str | None = None
    request: dict[str, Any]
    strategy_id: int | None = None
    factor_id: str | None = None
    decision_at: str | None = None
    note: str | None = None


class ResearchJobPatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    title: str | None = None
    is_starred: bool | None = None
    note: str | None = None


class ResearchJobCompareRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    job_ids: list[str]


def build_research_jobs_routes(get_router: Callable[[], Any]) -> APIRouter:
    sub = APIRouter()

    @sub.post("/research/jobs", tags=["异步研究任务"], summary="提交异步长周期研究任务")
    def submit_job(payload: ResearchJobSubmitRequest) -> Response:
        return strict_json(
            queries.post_research_job(
                get_router(), payload.model_dump(exclude_unset=True)
            ),
            status_code=202,
        )

    @sub.get("/research/jobs", tags=["异步研究任务"], summary="分页检索历史研究任务库")
    def list_jobs(
        job_type: str | None = None,
        status: str | None = None,
        factor_id: str | None = None,
        strategy_id: int | None = None,
        starred_only: str | None = None,
        page: int = 1,
        page_size: int = 20,
    ) -> Response:
        query = q_dict(
            job_type=job_type,
            status=status,
            factor_id=factor_id,
            strategy_id=str(strategy_id) if strategy_id is not None else None,
            starred_only=starred_only,
            page=str(page),
            page_size=str(page_size),
        )
        return strict_json(queries.get_research_jobs(get_router(), query))

    @sub.post(
        "/research/jobs/compare",
        tags=["异步研究任务"],
        summary="2-5 条历史回测任务对齐归一化 A/B 对比",
    )
    def compare_jobs(payload: ResearchJobCompareRequest) -> Response:
        return strict_json(
            queries.post_research_jobs_compare(get_router(), payload.model_dump())
        )

    @sub.get(
        "/research/jobs/{job_id}",
        tags=["异步研究任务"],
        summary="查询单个异步任务实时进度与完整报告",
    )
    def get_job(job_id: str, include_result: str | None = None) -> Response:
        query = q_dict(include_result=include_result)
        return strict_json(queries.get_research_job_detail(get_router(), job_id, query))

    @sub.post(
        "/research/jobs/{job_id}/cancel",
        tags=["异步研究任务"],
        summary="优雅取消排队或运行中的异步研究任务",
    )
    def cancel_job(job_id: str) -> Response:
        return strict_json(queries.post_research_job_cancel(get_router(), job_id))

    @sub.patch(
        "/research/jobs/{job_id}",
        tags=["异步研究任务"],
        summary="更新历史研究任务标题、星标或复盘备注",
    )
    def patch_job(job_id: str, payload: ResearchJobPatchRequest) -> Response:
        return strict_json(
            queries.patch_research_job(
                get_router(), job_id, payload.model_dump(exclude_unset=True)
            )
        )

    @sub.delete(
        "/research/jobs/{job_id}",
        tags=["异步研究任务"],
        summary="删除已终态的历史研究任务",
    )
    def delete_job(job_id: str) -> Response:
        return strict_json(queries.delete_research_job(get_router(), job_id))

    return sub
