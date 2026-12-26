"""工作项 35。因子读取、研究动作与交互回测路由。"""

from collections.abc import Callable
from typing import Any, Literal

from fastapi import APIRouter, Response
from pydantic import BaseModel, ConfigDict

from stock_a.pro_v2.api.common import q_dict, strict_json
from stock_a.pro_v2.api.queries import factor_backtest_queries as queries


class FactorRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    action: Literal[
        "evaluate",
        "register_plan",
        "run_pipeline",
        "push_shadow_watch",
        "promote",
        "retire",
    ]
    factor_id: str
    trade_date: str | None = None
    decision_at: str | None = None
    params: dict[str, Any] | None = None
    neutralize: dict[str, Any] | None = None
    snapshot_seq: int | None = None
    experiment_id: int | None = None
    plan_id: int | None = None
    timeout_sec: float | None = None


class BacktestRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    mode: str
    source_kind: str
    start_date: str
    end_date: str | None = None
    as_of_date: str | None = None
    decision_at: str | None = None
    timeout_sec: float | None = None
    snapshot_seq: int | None = None


def build_factors_backtest_routes(get_router: Callable[[], Any]) -> APIRouter:
    sub = APIRouter()

    @sub.get("/factors", tags=["因子与回测"], summary="原生因子目录、覆盖度和试验账本")
    def factors(
        factor_id: str | None = None,
        trade_date: str | None = None,
        decision_at: str | None = None,
        strict_pit: str | None = None,
        timeout_sec: float | None = None,
        page: int = 1,
        page_size: int = 50,
    ) -> Response:
        query: dict[str, Any] = q_dict(
            factor_id=factor_id,
            trade_date=trade_date,
            decision_at=decision_at,
            strict_pit=strict_pit,
            page=str(page),
            page_size=str(page_size),
        )
        if timeout_sec is not None:
            query["timeout_sec"] = timeout_sec
        return strict_json(queries.get_factors(get_router(), query))

    @sub.post("/factors", tags=["因子与回测"], summary="计算因子或执行显式研究动作")
    def factor_action(payload: FactorRequest) -> Response:
        return strict_json(
            queries.post_factors(get_router(), payload.model_dump(exclude_unset=True))
        )

    @sub.post(
        "/backtest/run", tags=["因子与回测"], summary="执行有界信号统计或组合回测"
    )
    def backtest_run(payload: BacktestRequest) -> Response:
        return strict_json(
            queries.post_backtest_run(
                get_router(), payload.model_dump(exclude_unset=True)
            )
        )

    return sub
