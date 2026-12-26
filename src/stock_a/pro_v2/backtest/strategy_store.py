"""stock.strategy_configs 实战选股策略方案库 PG 存储层（唯一连接 stock_a_v2）。"""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from datetime import datetime
from typing import Any

from psycopg.rows import dict_row

from stock_a.pro_v2.api.serializers import sanitize_json_value
from stock_a.pro_v2.backtest.strategy_engine import validate_strategy_config
from stock_a.pro_v2.config import ProV2Config, load_pro_v2_config
from stock_a.pro_v2.factors.engine import FactorEngine
from stock_a.pro_v2.scheduler.pg_state import connect_v2


def _json_text(value: Any) -> str:
    return json.dumps(
        sanitize_json_value(value),
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
    )


def _row_to_dict(row: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(row)
    for key in ("created_at", "updated_at"):
        val = out.get(key)
        if isinstance(val, datetime):
            out[key] = val.isoformat()
    return out


class StrategyConfigStore:
    """实战选股策略方案库事务化 PG CRUD。"""

    def __init__(
        self,
        *,
        config: ProV2Config | None = None,
        dsn: str | None = None,
    ) -> None:
        self.config = config or load_pro_v2_config(validate_volume=False)
        self.dsn = dsn

    @contextmanager
    def _conn(self) -> Iterator[Any]:
        with connect_v2(config=self.config, dsn=self.dsn, autocommit=False) as conn:
            yield conn

    def list_strategies(self, *, starred_only: bool = False) -> list[dict[str, Any]]:
        where = "WHERE is_starred = TRUE" if starred_only else ""
        with self._conn() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    f"""
                    SELECT
                        strategy_id, name, description, category_tag,
                        decision_at, config_json, config_hash,
                        is_starred, created_at, updated_at
                    FROM stock.strategy_configs
                    {where}
                    ORDER BY is_starred DESC, updated_at DESC, strategy_id DESC
                    """
                )
                return [_row_to_dict(r) for r in cur.fetchall()]

    def get_strategy(self, strategy_id: int) -> dict[str, Any]:
        with self._conn() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    """
                    SELECT
                        strategy_id, name, description, category_tag,
                        decision_at, config_json, config_hash,
                        is_starred, created_at, updated_at
                    FROM stock.strategy_configs
                    WHERE strategy_id = %s
                    """,
                    (int(strategy_id),),
                )
                row = cur.fetchone()
        if row is None:
            raise KeyError(f"未找到策略方案：{strategy_id}")
        return _row_to_dict(row)

    def create_strategy(
        self,
        payload: Mapping[str, Any],
        *,
        factor_engine: FactorEngine | None = None,
    ) -> dict[str, Any]:
        name = str(payload.get("name") or "").strip()
        if not name:
            raise ValueError("策略名称不能为空")
        description = str(payload.get("description") or "")
        category_tag = (
            str(payload.get("category_tag") or "实战选股").strip() or "实战选股"
        )
        is_starred = bool(payload.get("is_starred", False))
        raw_cfg = payload.get("config")
        if raw_cfg is None:
            raw_cfg = payload.get("config_json")
        if not isinstance(raw_cfg, Mapping):
            raise ValueError("缺少策略配置 config 对象")
        cfg, _ = validate_strategy_config(raw_cfg, factor_engine=factor_engine)

        with self._conn() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    """
                    INSERT INTO stock.strategy_configs (
                        name, description, category_tag, decision_at,
                        config_json, config_hash, is_starred
                    )
                    VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s)
                    RETURNING
                        strategy_id, name, description, category_tag,
                        decision_at, config_json, config_hash,
                        is_starred, created_at, updated_at
                    """,
                    (
                        name,
                        description,
                        category_tag,
                        cfg.decision_at,
                        _json_text(cfg.to_dict()),
                        cfg.config_hash,
                        is_starred,
                    ),
                )
                row = cur.fetchone()
            conn.commit()
        assert row is not None
        return _row_to_dict(row)

    def update_strategy(
        self,
        strategy_id: int,
        payload: Mapping[str, Any],
        *,
        factor_engine: FactorEngine | None = None,
    ) -> dict[str, Any]:
        current = self.get_strategy(strategy_id)
        name = str(payload.get("name", current["name"]) or "").strip()
        if not name:
            raise ValueError("策略名称不能为空")
        description = str(payload.get("description", current["description"]) or "")
        category_tag = (
            str(payload.get("category_tag", current["category_tag"]) or "").strip()
            or "实战选股"
        )
        is_starred = bool(payload.get("is_starred", current["is_starred"]))
        raw_cfg = payload.get(
            "config", payload.get("config_json", current["config_json"])
        )
        if not isinstance(raw_cfg, Mapping):
            raise ValueError("策略配置 config 必须为对象")
        cfg, _ = validate_strategy_config(raw_cfg, factor_engine=factor_engine)

        with self._conn() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    """
                    UPDATE stock.strategy_configs
                    SET name = %s,
                        description = %s,
                        category_tag = %s,
                        decision_at = %s,
                        config_json = %s::jsonb,
                        config_hash = %s,
                        is_starred = %s,
                        updated_at = NOW()
                    WHERE strategy_id = %s
                    RETURNING
                        strategy_id, name, description, category_tag,
                        decision_at, config_json, config_hash,
                        is_starred, created_at, updated_at
                    """,
                    (
                        name,
                        description,
                        category_tag,
                        cfg.decision_at,
                        _json_text(cfg.to_dict()),
                        cfg.config_hash,
                        is_starred,
                        int(strategy_id),
                    ),
                )
                row = cur.fetchone()
            conn.commit()
        if row is None:
            raise KeyError(f"未找到策略方案：{strategy_id}")
        return _row_to_dict(row)

    def delete_strategy(self, strategy_id: int) -> bool:
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM stock.strategy_configs WHERE strategy_id = %s RETURNING strategy_id",
                    (int(strategy_id),),
                )
                deleted = cur.fetchone() is not None
            conn.commit()
        if not deleted:
            raise KeyError(f"未找到策略方案：{strategy_id}")
        return True


__all__ = ["StrategyConfigStore"]
