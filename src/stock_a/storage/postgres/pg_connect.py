"""PostgreSQL 建连超时有限退避重试辅助（仅在事务尚未开启的建连阶段重试，幂等无副作用）。"""

from __future__ import annotations

import time
from typing import Any

PG_CONNECT_TIMEOUT_SECONDS = 15
PG_CONNECT_RETRY_DELAYS = (0.5, 1.5)


def connect_with_retry(
    psycopg_mod: Any,
    *,
    base_parameters: dict[str, Any],
    statement_timeout_ms: int,
) -> Any:
    """建立固定 PG 连接；仅在事务尚未开启的建连阶段对瞬时 ConnectionTimeout 做有限退避重试。"""
    parameters = dict(base_parameters)
    parameters.update(
        connect_timeout=PG_CONNECT_TIMEOUT_SECONDS,
        options=(
            f"-c search_path=stock,pg_catalog -c statement_timeout={statement_timeout_ms} -c lock_timeout=1000"
        ),
    )
    timeout_exc_cls = getattr(
        getattr(psycopg_mod, "errors", None), "ConnectionTimeout", None
    )
    for attempt in range(len(PG_CONNECT_RETRY_DELAYS) + 1):
        try:
            return psycopg_mod.connect(**parameters)
        except Exception as error:
            is_connect_timeout = (
                timeout_exc_cls is not None and isinstance(error, timeout_exc_cls)
            ) or type(error).__name__ == "ConnectionTimeout"
            if is_connect_timeout and attempt < len(PG_CONNECT_RETRY_DELAYS):
                time.sleep(PG_CONNECT_RETRY_DELAYS[attempt])
                continue
            raise
