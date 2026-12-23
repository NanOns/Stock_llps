"""第一层来源校验、覆盖度检查与名录/指数/TDX 采集执行阶段（M01）。

从 application/data_jobs.py 按真实职责迁出，保持唯一实现与单向依赖。
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
import re
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from stock_a.application.data_jobs_errors import (
    DataJobError,
    _ALL_SOURCE_MODULES,
    _BAOSTOCK_KNOWN_SECURITY_TYPES,
    _BAOSTOCK_SOURCE_BOARDS,
    _BAOSTOCK_SYMBOL_RE,
)
from stock_a.application.data_jobs_recovery import (
    _update_plan_sector_snapshots_after_membership_stage,
)
from stock_a.storage.postgres import data_jobs as data_job_pg


def _validated_baostock_symbol(value: Any, *, label: str) -> str:
    from stock_a.storage.postgres.baostock_universe import normalize_baostock_symbol

    parsed = normalize_baostock_symbol(value)
    if parsed is None:
        raise DataJobError(
            "BAOSTOCK_RESPONSE_SYMBOL_INVALID", f"{label}证券代码无法规范化"
        )
    return parsed[0]


def _validate_basic_catalog_response(rows: Any) -> tuple[str, ...]:
    """按响应字段合同独立核验本次主资料响应键，不推断权威在市总量。"""
    if not isinstance(rows, (tuple, list)) or not rows:
        raise DataJobError(
            "BAOSTOCK_STOCK_BASIC_RESPONSE_EMPTY", "BaoStock基本资料成功响应为空"
        )
    symbols = []
    required_fields = ("code", "code_name", "ipoDate", "outDate", "type", "status")
    for row in rows:
        if not isinstance(row, Mapping) or any(
            name not in row for name in required_fields
        ):
            raise DataJobError(
                "BAOSTOCK_STOCK_BASIC_RESPONSE_FIELDS_INVALID",
                "BaoStock基本资料行缺少SDK响应合同字段",
            )
        symbol = _validated_baostock_symbol(row.get("code"), label="基本资料")
        if not isinstance(row.get("code_name"), str):
            raise DataJobError(
                "BAOSTOCK_STOCK_BASIC_NAME_INVALID", f"{symbol}证券名称字段类型无效"
            )
        if str(row.get("type") or "").strip() not in _BAOSTOCK_KNOWN_SECURITY_TYPES:
            raise DataJobError(
                "BAOSTOCK_STOCK_BASIC_TYPE_INVALID", f"{symbol}证券类型代码无效"
            )
        if str(row.get("status") or "").strip() not in {"0", "1"}:
            raise DataJobError(
                "BAOSTOCK_STOCK_BASIC_STATUS_INVALID", f"{symbol}上市状态代码无效"
            )
        ipo_text = str(row.get("ipoDate") or "").strip()
        out_text = str(row.get("outDate") or "").strip()
        dates = []
        for text in (ipo_text, out_text):
            if not text:
                dates.append(None)
                continue
            try:
                parsed_date = date.fromisoformat(text)
            except ValueError as error:
                raise DataJobError(
                    "BAOSTOCK_STOCK_BASIC_DATE_INVALID",
                    f"{symbol}上市或退市日期格式无效",
                ) from error
            if parsed_date.isoformat() != text:
                raise DataJobError(
                    "BAOSTOCK_STOCK_BASIC_DATE_INVALID",
                    f"{symbol}上市或退市日期格式无效",
                )
            dates.append(parsed_date)
        if dates[0] is not None and dates[1] is not None and dates[1] < dates[0]:
            raise DataJobError(
                "BAOSTOCK_STOCK_BASIC_DATE_ORDER_INVALID",
                f"{symbol}退市日期早于上市日期",
            )
        symbols.append(symbol)
    if len(symbols) != len(set(symbols)):
        raise DataJobError(
            "BAOSTOCK_STOCK_BASIC_DUPLICATE_SYMBOL", "基本资料响应含重复证券代码"
        )
    return tuple(sorted(symbols))


def _validate_session_directory_response(
    rows_by_session: Any, *, requested_sessions: Sequence[date]
) -> dict[date, tuple[tuple[str, str], ...]]:
    """要求逐日响应键完整、每个官方会话有成员且身份/交易状态有效。"""
    if not isinstance(rows_by_session, Mapping):
        raise DataJobError(
            "BAOSTOCK_SESSION_DIRECTORY_RESPONSE_INVALID", "逐日名录响应不是按会话分组"
        )
    expected_keys = {session.isoformat() for session in requested_sessions}
    if set(rows_by_session) != expected_keys:
        raise DataJobError(
            "BAOSTOCK_SESSION_DIRECTORY_DATES_INCOMPLETE",
            "逐日名录响应会话键与本次官方请求范围不一致",
        )
    normalized: dict[date, tuple[tuple[str, str], ...]] = {}
    for session in requested_sessions:
        rows = rows_by_session[session.isoformat()]
        if not isinstance(rows, (tuple, list)) or not rows:
            raise DataJobError(
                "BAOSTOCK_SESSION_DIRECTORY_DAY_EMPTY",
                f"{session.isoformat()}逐日名录成功响应为空",
            )
        members: list[tuple[str, str]] = []
        for row in rows:
            if (
                not isinstance(row, Mapping)
                or any(name not in row for name in ("code", "tradeStatus", "code_name"))
                or not isinstance(row.get("code_name"), str)
            ):
                raise DataJobError(
                    "BAOSTOCK_SESSION_DIRECTORY_FIELDS_INVALID",
                    f"{session.isoformat()}名录行缺少必需字段",
                )
            symbol = _validated_baostock_symbol(row.get("code"), label="逐日名录")
            status = str(row.get("tradeStatus") or "").strip()
            if status not in {"0", "1"}:
                raise DataJobError(
                    "BAOSTOCK_SESSION_DIRECTORY_STATUS_INVALID",
                    f"{session.isoformat()} {symbol}交易状态无效",
                )
            members.append((symbol, "TRADING" if status == "1" else "SUSPENDED"))
        if len({symbol for symbol, _ in members}) != len(members):
            raise DataJobError(
                "BAOSTOCK_SESSION_DIRECTORY_DUPLICATE_SYMBOL",
                f"{session.isoformat()}逐日名录存在重复证券代码",
            )
        normalized[session] = tuple(sorted(members))
    return normalized


def _basic_cache_rows_valid(rows: Any) -> bool:
    """复用主资料实际消费者合同决定缓存准入。"""
    try:
        _validate_basic_catalog_response(rows)
    except DataJobError:
        return False
    return True


def _directory_cache_rows_valid(day: str, rows: Any) -> bool:
    """复用逐日名录实际消费者合同决定缓存准入。"""
    try:
        session = date.fromisoformat(day)
        _validate_session_directory_response({day: rows}, requested_sessions=(session,))
    except (DataJobError, ValueError):
        return False
    return True


def _index_decimal(value: Any, *, field: str, required: bool) -> Decimal | None:
    if value is None or isinstance(value, bool) or not str(value).strip():
        if required:
            raise DataJobError(
                "BAOSTOCK_INDEX_FIELD_MISSING", f"指数响应缺少必需数值字段{field}"
            )
        return None
    try:
        parsed = Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as error:
        raise DataJobError(
            "BAOSTOCK_INDEX_FIELD_INVALID", f"指数响应数值字段{field}格式无效"
        ) from error
    if not parsed.is_finite():
        raise DataJobError(
            "BAOSTOCK_INDEX_FIELD_INVALID", f"指数响应数值字段{field}不是有限值"
        )
    return parsed


def _require_persisted_baostock_session_rows(
    actual_rows_by_session: Mapping[date, int],
    expected_rows_by_session: Mapping[date, int],
) -> None:
    """要求PG来源行闭合；缺失的规范事实不能由外部文件补造。"""
    if actual_rows_by_session != expected_rows_by_session:
        raise DataJobError(
            "SOURCE_BLOCKED",
            "PG已存BaoStock双坐标价格行与有效证券×会话总体不一致；不能从外部文件补造。",
            status=409,
        )


def _identity_reference_complete(identity: Any, target_text: str) -> bool:
    if not isinstance(identity, Mapping):
        return False
    if (
        identity.get("status") != "RESPONSE_RECEIVED"
        or identity.get("login_attempted") is not True
        or identity.get("logout_attempted") is not True
        or identity.get("logout_error_code") != "0"
    ):
        return False
    calls = identity.get("calls")
    if not isinstance(calls, Mapping):
        return False
    basic = calls.get("stock_basic")
    daily_lists = calls.get("all_stock")
    target_list = (
        daily_lists.get(target_text) if isinstance(daily_lists, Mapping) else None
    )
    return (
        isinstance(basic, Mapping)
        and basic.get("status") == "RESPONSE_RECEIVED"
        and basic.get("complete") is True
        and isinstance(target_list, Mapping)
        and target_list.get("status") == "RESPONSE_RECEIVED"
        and target_list.get("complete") is True
    )


def _query_identity_reference_with_retry(
    query_fn: Any,
    target_text: str,
    *,
    max_retry_attempts: int = 0,
    retry_backoff_seconds: float = 0.0,
    live_progress_callback: Any = None,
    stage_code: str = "SOURCE_BAOSTOCK_UNIVERSE",
    stage_label: str = "核验 BaoStock 身份与全市场名录",
    **kwargs: Any,
) -> dict[str, Any]:
    """按预算对 BaoStock 身份与名录查询执行断连重连重试，并推送实时进度。"""
    import time

    total_attempts = max(1, int(max_retry_attempts) + 1)
    backoff = max(0.0, float(retry_backoff_seconds))
    last_result: dict[str, Any] | None = None
    last_error: Exception | None = None
    for attempt in range(total_attempts):
        if callable(live_progress_callback):
            attempt_suffix = (
                f"（第 {attempt + 1}/{total_attempts} 次）"
                if total_attempts > 1
                else ""
            )
            live_progress_callback(
                {
                    "stage_code": stage_code,
                    "stage_label": f"{stage_label}{attempt_suffix}",
                    "phase": "FETCHING",
                    "retry_count": attempt,
                }
            )
        try:
            result = query_fn((target_text,), **kwargs)
            last_result = result
            last_error = None
        except Exception as error:  # noqa: BLE001 - 外部网络异常在预算内自动重连重试
            last_error = error
            result = None
        if result is not None and _identity_reference_complete(result, target_text):
            return result
        if attempt + 1 < total_attempts:
            if callable(live_progress_callback):
                live_progress_callback(
                    {
                        "stage_code": stage_code,
                        "stage_label": f"{stage_label}失败，{backoff:g}秒后自动重连重试（第 {attempt + 2}/{total_attempts} 次）",
                        "phase": "FETCHING",
                        "retry_count": attempt + 1,
                    }
                )
            if backoff > 0:
                time.sleep(backoff)
    if last_error is not None:
        raise last_error
    return last_result if isinstance(last_result, dict) else {}


def _persist_sector_membership_stage(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: Mapping[str, Any],
    progress_callback: Any,
    begin_callback: Any,
    prepared_snapshots: Sequence[Any] | Mapping[str, Any] | None = None,
) -> dict[str, Any] | None:
    if "TDX_SECTOR_MEMBERS" not in set(plan.get("source_modules", ())):
        return None
    units = [
        unit
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "SOURCE_SECTOR_MEMBERS"
        and unit.get("status") == "NOT_STARTED"
    ]
    if not units:
        return None
    begin_callback(job_id=job_id, units=units)
    from stock_a.application.tdx_sector_members import (
        read_tdx_sector_source_snapshot_catalog,
        refresh_remote_tdx_sector_members,
    )
    from stock_a.storage.postgres.tdx_sector_members import (
        persist_sector_source_snapshots,
    )

    tdx_target_day = date.fromisoformat(plan["target_session"])
    tdx_cutoff_day = date.fromisoformat(plan["research_cutoff"])

    def _invalidate_tdx_revision_in_tx(cursor: Any) -> dict[str, Any]:
        return data_job_pg.invalidate_sector_derived_for_tdx_revision_in_cursor(
            cursor,
            target_session=tdx_target_day,
            cutoff=tdx_cutoff_day,
            current_job_id=job_id,
        )

    if prepared_snapshots is None:
        result = refresh_remote_tdx_sector_members(
            dict(config),
            validate_only=False,
            on_inserted_in_transaction=_invalidate_tdx_revision_in_tx,
            observation_day=tdx_target_day.isoformat(),
            bypass_cache=(plan.get("operation") == "RECOMPUTE"),
        )
    elif isinstance(prepared_snapshots, Mapping) and isinstance(
        prepared_snapshots.get("reuse_existing_snapshot_ids"), Mapping
    ):
        snapshot_ids = prepared_snapshots["reuse_existing_snapshot_ids"]
        if (
            set(snapshot_ids) != {"INDUSTRY", "CONCEPT"}
            or any(
                type(value) is not int or value <= 0 for value in snapshot_ids.values()
            )
            or snapshot_ids["INDUSTRY"] == snapshot_ids["CONCEPT"]
        ):
            raise DataJobError(
                "SECTOR_REUSE_SNAPSHOT_IDS_INVALID",
                "复用行业/GN来源快照必须提供一对不同的正整数PG身份。",
                status=409,
            )
        catalog = read_tdx_sector_source_snapshot_catalog(dict(config))
        catalog_by_id = {
            int(item["snapshot_id"]): item
            for item in catalog.get("snapshots", ())
            if isinstance(item, Mapping) and type(item.get("snapshot_id")) is int
        }
        source_kind = {
            "INDUSTRY": "TDX_TDXHY_CFG",
            "CONCEPT": "TDX_INFOHARBOR_BLOCK_DAT",
        }
        snapshots = []
        independent_readback: dict[str, dict[str, int]] = {}
        for kind in ("INDUSTRY", "CONCEPT"):
            snapshot = catalog_by_id.get(snapshot_ids[kind])
            if (
                not isinstance(snapshot, Mapping)
                or snapshot.get("source_kind") != source_kind[kind]
                or int(snapshot.get("catalog_rows", 0)) <= 0
                or int(snapshot.get("member_rows", 0)) <= 0
                or int(snapshot.get("invalid_membership_quality_rows", 0)) != 0
            ):
                raise DataJobError(
                    "SECTOR_REUSE_SNAPSHOT_READBACK_INCOMPLETE",
                    f"复用的{kind}行业/GN快照未通过独立PG目录与成员行读回。",
                    status=409,
                )
            snapshots.append(dict(snapshot))
            independent_readback[str(snapshot_ids[kind])] = {
                "catalog_rows": int(snapshot["catalog_rows"]),
                "member_rows": int(snapshot["member_rows"]),
            }
        # 核对同次观察配对一致性，并防止历史已受损快照（目录或成员行少于历史独立读回记录）被复用洗白为完成。
        if snapshots[0].get("observed_at") != snapshots[1].get("observed_at"):
            raise DataJobError(
                "SECTOR_REUSE_SNAPSHOT_PAIR_MISMATCH",
                "复用的行业与GN快照不是同一次来源观察配对，拒绝静默替换。",
                status=409,
            )
        actual_pair_catalog = sum(int(s["catalog_rows"]) for s in snapshots)
        actual_pair_members = sum(int(s["member_rows"]) for s in snapshots)
        from stock_a.storage.postgres import source_raw as _sr_tdx_reuse

        with _sr_tdx_reuse._transaction(
            config, write=False, statement_timeout_ms=5000
        ) as (_, _rcur, _):
            _rcur.execute(
                """SELECT business_table, max(expected_rows)::bigint
                   FROM stock.data_job_progress
                   WHERE stage_code='SOURCE_SECTOR_MEMBERS'
                     AND industry_snapshot_id=%s
                     AND concept_snapshot_id=%s
                     AND status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                     AND expected_rows IS NOT NULL
                     AND expected_rows > 0
                   GROUP BY business_table""",
                (snapshot_ids["INDUSTRY"], snapshot_ids["CONCEPT"]),
            )
            hist_expected = {str(r[0]): int(r[1]) for r in _rcur.fetchall()}
        if actual_pair_catalog < hist_expected.get(
            "stock.tdx_sector_catalog", 0
        ) or actual_pair_members < hist_expected.get("stock.tdx_sector_members", 0):
            raise DataJobError(
                "SECTOR_REUSE_SNAPSHOT_DAMAGED",
                "复用的历史行业/GN快照目录或成员行已受损且不可用当前远端伪造历史，保留未完成。",
                status=409,
            )
        result = {
            "status": "IDEMPOTENT_ZERO_WRITE",
            "snapshots": snapshots,
            "source_root": "PG_EXISTING_TDX_SOURCE_SNAPSHOTS",
            "source_modified": False,
            "source_downloaded": False,
            "source_files_persisted_to_disk": False,
            "tdx_install_modified": False,
            "write_summary": {
                "status": "IDEMPOTENT_READBACK",
                "independent_readback": independent_readback,
            },
        }
    else:
        persisted = persist_sector_source_snapshots(
            dict(config),
            prepared_snapshots,
            on_inserted_in_transaction=_invalidate_tdx_revision_in_tx,
        )
        result = {
            **persisted,
            "source_root": "TDX_REMOTE_PREVALIDATED_IN_MEMORY",
            "source_modified": False,
            "source_downloaded": True,
            "source_files_persisted_to_disk": False,
            "tdx_install_modified": False,
        }
    snapshots = result.get("snapshots", ())
    snapshot_ids = {
        "INDUSTRY": next(
            (
                int(item["snapshot_id"])
                for item in snapshots
                if item.get("source_kind") == "TDX_TDXHY_CFG"
            ),
            None,
        ),
        "CONCEPT": next(
            (
                int(item["snapshot_id"])
                for item in snapshots
                if item.get("source_kind") == "TDX_INFOHARBOR_BLOCK_DAT"
            ),
            None,
        ),
    }
    if any(value is None for value in snapshot_ids.values()):
        raise DataJobError(
            "SECTOR_SOURCE_SNAPSHOT_PAIR_INCOMPLETE",
            "行业与GN概念成员源快照没有在同一生产批次中闭合。",
            status=409,
        )
    if isinstance(plan, dict):
        old_sector_reason = plan.get("sector_snapshot_pair", {}).get("reason_code")
        stored_prev_snaps: dict[date, dict[str, int]] = {}
        transition_pairs = plan.get("sector_transition_pairs")
        if isinstance(plan.get("sector_snapshot_ids_by_session"), dict):
            from stock_a.storage.postgres.sector_pulse_facts import (
                read_stored_sector_pulse_snapshots_by_session,
            )

            target_day_text = plan.get("target_session")
            target_day_obj = (
                date.fromisoformat(target_day_text)
                if isinstance(target_day_text, str) and target_day_text
                else None
            )
            stored_check_days: set[date] = set()
            if isinstance(transition_pairs, Mapping):
                for prev_text in transition_pairs.values():
                    if isinstance(prev_text, str) and prev_text:
                        stored_check_days.add(date.fromisoformat(prev_text))
            for unit in units:
                u_day = unit.get("target_session")
                u_day_obj = (
                    u_day
                    if isinstance(u_day, date)
                    else (date.fromisoformat(str(u_day)) if u_day else None)
                )
                if u_day_obj is not None and (
                    target_day_obj is None or u_day_obj < target_day_obj
                ):
                    stored_check_days.add(u_day_obj)
            stored_prev_snaps = (
                read_stored_sector_pulse_snapshots_by_session(
                    config, sessions=sorted(stored_check_days)
                )
                if stored_check_days
                else {}
            )
        _update_plan_sector_snapshots_after_membership_stage(
            plan,
            snapshot_ids=snapshot_ids,
            units=units,
            stored_prev_snaps=stored_prev_snaps,
        )
        plan["sector_snapshot_pair"] = {
            "status": "AVAILABLE",
            "snapshot_ids": snapshot_ids,
            "source_kinds": {
                "INDUSTRY": "TDX_TDXHY_CFG",
                "CONCEPT": "TDX_INFOHARBOR_BLOCK_DAT",
            },
            "research_mode": "NON_PIT_RETROSPECTIVE_CURRENT_SNAPSHOT",
        }
        for unit in plan.get("stage_units", ()):
            if (
                unit.get("stage_code") in {"SECTOR_PULSE", "SECTOR_TRANSITION"}
                and unit.get("status") == "NOT_COMPUTED"
                and (
                    unit.get("error_code") == old_sector_reason
                    or str(unit.get("error_code") or "").startswith("SECTOR_SNAPSHOT")
                )
            ):
                unit.update(
                    {"status": "NOT_STARTED", "error_code": None, "error_message": None}
                )
        plan["unplanned_producers"] = [
            item
            for item in plan.get("unplanned_producers", ())
            if item.get("stage_code") != "SECTOR_PULSE"
        ]
    write_summary = result.get("write_summary", {})
    if not isinstance(write_summary, Mapping):
        write_summary = {}
    readback = result.get(
        "independent_readback",
        write_summary.get("independent_readback", {}),
    )
    if not isinstance(readback, Mapping):
        raise DataJobError(
            "SECTOR_SOURCE_READBACK_UNAVAILABLE",
            "行业与GN概念成员源缺少独立PG读回。",
            status=409,
        )
    catalog_rows = 0
    member_rows = 0
    for snapshot_id in snapshot_ids.values():
        counts = readback.get(str(snapshot_id), {})
        if not isinstance(counts, Mapping):
            raise DataJobError(
                "SECTOR_SOURCE_READBACK_INCOMPLETE",
                "行业或GN概念成员源缺少精确快照读回计数。",
                status=409,
            )
        catalog_rows += int(counts.get("catalog_rows", 0))
        member_rows += int(counts.get("member_rows", 0))
    table_counts = {
        "stock.tdx_sector_source_snapshots": len(snapshot_ids),
        "stock.tdx_sector_catalog": catalog_rows,
        "stock.tdx_sector_members": member_rows,
    }
    persistence = write_summary or result
    for unit in units:
        table = unit["business_table"]
        progress_callback(
            job_id=job_id,
            stage_code="SOURCE_SECTOR_MEMBERS",
            target_session=unit["target_session"],
            business_table=table,
            source_capture_id=None,
            profile_history_session_count=None,
            d1_history_session_count=None,
            expected_rows=table_counts[table],
            inserted_rows=int(
                persistence.get(
                    {
                        "stock.tdx_sector_source_snapshots": "inserted_snapshot_rows",
                        "stock.tdx_sector_catalog": "inserted_catalog_rows",
                        "stock.tdx_sector_members": "inserted_member_rows",
                    }[table],
                    0,
                )
            ),
            quality_status="COMPLETE_NON_PIT_CURRENT_MEMBERSHIP",
            no_change=(
                persistence.get("status") == "IDEMPOTENT_READBACK"
                or result.get("status") in {"IDEMPOTENT_ZERO_WRITE", "VALIDATED_ONLY"}
            ),
            producer_version="STOCK_A_TDX_SECTOR_SOURCE_MEMBERS_R1",
            sector_snapshot_ids=snapshot_ids,
        )
    return {**result, "sector_snapshot_ids": snapshot_ids}


def _baostock_universe_from_identity(
    identity: Mapping[str, Any],
    sessions: Sequence[date],
) -> dict[str, Any]:
    """按一次BaoStock基本资料与目标日名录构造动态股票有效窗口。"""
    from stock_a.sources.baostock.identity import (
        classify_baostock_board,
        normalize_baostock_symbol,
        parse_baostock_optional_date,
    )

    if not sessions:
        raise DataJobError(
            "BAOSTOCK_SESSION_WINDOW_EMPTY", "BaoStock股票池缺少官方会话范围。"
        )
    target_text = sessions[-1].isoformat()
    calls = identity.get("calls")
    basic = calls.get("stock_basic") if isinstance(calls, Mapping) else None
    all_stock = calls.get("all_stock") if isinstance(calls, Mapping) else None
    target_list = all_stock.get(target_text) if isinstance(all_stock, Mapping) else None
    session_ok = (
        identity.get("from_local_cache") is True
        and identity.get("login_attempted") is False
        and int(identity.get("query_calls") or 0) == 0
    ) or (
        identity.get("login_attempted") is True
        and identity.get("logout_attempted") is True
        and identity.get("logout_error_code") == "0"
    )
    if (
        identity.get("status") != "RESPONSE_RECEIVED"
        or not session_ok
        or not isinstance(basic, Mapping)
        or basic.get("status") != "RESPONSE_RECEIVED"
        or basic.get("complete") is not True
        or not isinstance(basic.get("response_fields"), list)
        or any(
            not isinstance(field, str) or not field
            for field in basic["response_fields"]
        )
        or len(set(basic["response_fields"])) != len(basic["response_fields"])
        or not {"code", "code_name", "ipoDate", "outDate", "type", "status"}.issubset(
            set(basic["response_fields"])
        )
        or not isinstance(basic.get("rows"), list)
        or not isinstance(target_list, Mapping)
        or target_list.get("status") != "RESPONSE_RECEIVED"
        or target_list.get("complete") is not True
        or not isinstance(target_list.get("response_fields"), list)
        or any(
            not isinstance(field, str) or not field
            for field in target_list["response_fields"]
        )
        or len(set(target_list["response_fields"]))
        != len(target_list["response_fields"])
        or not {"code", "code_name"}.issubset(set(target_list["response_fields"]))
        or not isinstance(target_list.get("rows"), list)
    ):
        raise DataJobError(
            "BAOSTOCK_IDENTITY_UNIVERSE_INCOMPLETE",
            "BaoStock基本资料或目标日all-stock响应未通过完整性核验。",
            status=503,
        )
    basic_by_symbol: dict[str, Mapping[str, Any]] = {}
    for row in basic["rows"]:
        if not isinstance(row, Mapping):
            raise DataJobError(
                "BAOSTOCK_BASIC_ROW_INVALID", "BaoStock基本资料包含非法行。", status=503
            )
        symbol = normalize_baostock_symbol(row.get("code"))
        if symbol is None:
            raise DataJobError(
                "BAOSTOCK_BASIC_CODE_INVALID",
                "BaoStock基本资料含无法规范化的来源代码；不能静默缩小身份分母。",
                status=503,
            )
        if row.get("type") not in _BAOSTOCK_KNOWN_SECURITY_TYPES:
            raise DataJobError(
                "BAOSTOCK_SECURITY_TYPE_UNKNOWN",
                f"BaoStock基本资料证券{symbol}类型缺失或不在已登记值域；不能从来源分母静默排除。",
                status=503,
            )
        if symbol in basic_by_symbol:
            raise DataJobError(
                "BAOSTOCK_BASIC_DUPLICATE", "BaoStock基本资料证券代码重复。", status=503
            )
        basic_by_symbol[symbol] = row
    target_symbols: set[str] = set()
    for row in target_list["rows"]:
        if not isinstance(row, Mapping):
            raise DataJobError(
                "BAOSTOCK_TARGET_LIST_ROW_INVALID",
                "BaoStock目标日名录包含非法行。",
                status=503,
            )
        symbol = normalize_baostock_symbol(row.get("code"))
        if symbol is None:
            raise DataJobError(
                "BAOSTOCK_TARGET_CODE_INVALID",
                "BaoStock目标日名录含无法规范化的来源代码；不能静默缩小身份分母。",
                status=503,
            )
        if symbol in target_symbols:
            raise DataJobError(
                "BAOSTOCK_TARGET_LIST_DUPLICATE",
                "BaoStock目标日名录证券代码重复。",
                status=503,
            )
        target_symbols.add(symbol)

    missing_basic_symbols = {
        symbol
        for symbol in (target_symbols - set(basic_by_symbol))
        if (classify_baostock_board(symbol) or (None, None))[1]
        in _BAOSTOCK_SOURCE_BOARDS
    }
    if missing_basic_symbols:
        raise DataJobError(
            "BAOSTOCK_TARGET_BASIC_MISMATCH",
            "BaoStock目标日名录中的A股代码缺少对应基本资料："
            + ",".join(sorted(missing_basic_symbols)[:10]),
            status=503,
        )

    symbols: list[str] = []
    eligible: dict[str, tuple[date, ...]] = {}
    boards: dict[str, str] = {}
    names: list[dict[str, str]] = []
    active_at_target: set[str] = set()
    unsupported_board_symbols: list[str] = []
    source_type_stock_count = 0
    known_nonstock_count = 0
    for symbol, row in sorted(basic_by_symbol.items()):
        if row["type"] != "1":
            known_nonstock_count += 1
            continue
        source_type_stock_count += 1
        board_identity = classify_baostock_board(symbol)
        if board_identity is None:
            raise DataJobError(
                "BAOSTOCK_BOARD_IDENTITY_UNKNOWN",
                f"BaoStock证券{symbol}无法分类板别；不能静默缩小来源分母。",
                status=503,
            )
        if board_identity[1] not in _BAOSTOCK_SOURCE_BOARDS:
            unsupported_board_symbols.append(symbol)
            continue
        try:
            ipo_date = parse_baostock_optional_date(row["ipoDate"])
            out_date = parse_baostock_optional_date(row.get("outDate"))
            if ipo_date is None:
                raise ValueError("ipoDate不得为空")
        except (KeyError, TypeError, ValueError) as error:
            raise DataJobError(
                "BAOSTOCK_LISTING_DATE_INVALID",
                f"BaoStock证券{symbol}上市区间日期无效。",
                status=503,
            ) from error
        if out_date is not None and ipo_date > out_date:
            raise DataJobError(
                "BAOSTOCK_LISTING_INTERVAL_CONFLICT",
                f"BaoStock证券{symbol}上市日晚于退市日。",
                status=503,
            )
        window = tuple(
            day
            for day in sessions
            if day >= ipo_date and (out_date is None or day < out_date)
        )
        if not window:
            continue
        name = row.get("code_name")
        if not isinstance(name, str) or not name.strip():
            raise DataJobError(
                "BAOSTOCK_BASIC_NAME_MISSING",
                f"BaoStock证券{symbol}缺少code_name。",
                status=503,
            )
        symbols.append(symbol)
        eligible[symbol] = window
        boards[symbol] = board_identity[1]
        names.append({"code": symbol.lower(), "code_name": name.strip()})
        if sessions[-1] in window:
            active_at_target.add(symbol)
    target_stock_symbols = {
        symbol
        for symbol in target_symbols
        if symbol in basic_by_symbol
        and basic_by_symbol[symbol]["type"] == "1"
        and classify_baostock_board(symbol) is not None
        and classify_baostock_board(symbol)[1] in _BAOSTOCK_SOURCE_BOARDS
    }
    if not symbols or target_stock_symbols != active_at_target:
        raise DataJobError(
            "BAOSTOCK_TARGET_LIST_CROSSCHECK_FAILED",
            "BaoStock截止日all-stock名录与基本资料有效type=1上市证券总体不一致。",
            status=503,
        )
    board_counts: dict[str, int] = {}
    for board in boards.values():
        board_counts[board] = board_counts.get(board, 0) + 1
    return {
        "source_symbols": tuple(symbols),
        "eligible_sessions_by_symbol": eligible,
        "board_by_symbol": boards,
        "board_counts": board_counts,
        "basic_names": tuple(names),
        "target_symbols": target_symbols,
        "identity_scope": {
            "basic_rows_received": len(basic["rows"]),
            "basic_codes_normalized": len(basic_by_symbol),
            "target_rows_received": len(target_list["rows"]),
            "target_codes_normalized": len(target_symbols),
            "source_type_stock_count": source_type_stock_count,
            "known_nonstock_count": known_nonstock_count,
            "source_candidate_count": len(symbols),
            "unsupported_board_count": len(unsupported_board_symbols),
            "unsupported_board_symbols": tuple(unsupported_board_symbols),
            "board_counts": board_counts,
        },
        "identity_snapshot": identity,
    }


def _allocate_baostock_aux_capture(
    config: Mapping[str, Any],
    *,
    job_id: UUID,
    stage_kind: str,
    range_start_session: date,
    range_end_session: date,
    requested_symbol_count: int,
    parser_contract: str,
) -> int:
    """为BaoStock主资料/名录或参考指数来源阶段幂等分配真实source_capture_id。"""
    from datetime import datetime, timezone

    from stock_a.sources.baostock.evidence import _UNITS as documented_units
    from stock_a.storage.postgres.source_raw import _transaction as _raw_tx

    capture_uuid = uuid5(
        NAMESPACE_URL,
        f"stock_a:{stage_kind}:{job_id}:{range_start_session.isoformat()}:{range_end_session.isoformat()}",
    )
    started = datetime.now(timezone.utc)
    with _raw_tx(config, write=True, statement_timeout_ms=30000) as (_, cursor, _):
        cursor.execute(
            """SELECT capture_id FROM stock.source_captures
               WHERE capture_uuid = %s""",
            (capture_uuid,),
        )
        existing = cursor.fetchone()
        if existing is not None:
            return int(existing[0])
        cursor.execute(
            """INSERT INTO stock.source_captures
                 (provider, capture_uuid, range_start_session, range_end_session,
                  price_coordinates, parser_contract, read_started_at, validated_at,
                  source_available_at, source_time_quality, source_clock_role,
                  normalized_count, requested_symbol_count, unit_contract_version)
               VALUES ('BAOSTOCK', %s, %s, %s, %s, %s, %s, %s, NULL,
                       'NON_PIT_OBSERVED', %s, 0, %s, %s)
               ON CONFLICT (capture_uuid) WHERE capture_uuid IS NOT NULL DO NOTHING
               RETURNING capture_id""",
            (
                capture_uuid,
                range_start_session,
                range_end_session,
                ["RAW_UNADJUSTED"],
                parser_contract,
                started,
                started,
                f"BAOSTOCK_{stage_kind}_OBSERVED_AT_CAPTURE",
                max(1, int(requested_symbol_count)),
                documented_units.version,
            ),
        )
        row = cursor.fetchone()
        if row is not None:
            return int(row[0])
        cursor.execute(
            "SELECT capture_id FROM stock.source_captures WHERE capture_uuid = %s",
            (capture_uuid,),
        )
        readback = cursor.fetchone()
        if readback is None:
            raise DataJobError(
                "BAOSTOCK_AUX_CAPTURE_ALLOCATION_FAILED",
                f"{stage_kind} 来源捕获记录写入后无法读回。",
                status=500,
            )
        return int(readback[0])


def _selected_source_modules(plan: Mapping[str, Any]) -> set[str]:
    """解析Coordinator现役扁平source_modules及旧阶段测试/适配器嵌套选择格式。"""
    source_modules = plan.get("source_modules")
    if isinstance(source_modules, Sequence) and not isinstance(
        source_modules, (str, bytes)
    ):
        return {value for value in source_modules if isinstance(value, str)}
    selected = plan.get("selected_modules", ())
    if isinstance(selected, Mapping):
        nested = selected.get("source", ())
        if isinstance(nested, Sequence) and not isinstance(nested, (str, bytes)):
            return {value for value in nested if isinstance(value, str)}
    if isinstance(selected, Sequence) and not isinstance(selected, (str, bytes)):
        return set(selected).intersection(_ALL_SOURCE_MODULES)
    return set()


def _resolve_authorized_source_window(
    plan: Mapping[str, Any], *, module_code: str | None = None
) -> tuple[date, ...]:
    """统一解析现役授权来源窗口：若模块显式定义了精确输出窗口（含空集）则严格遵循，否则回退 raw_history_sessions/target。"""
    mod_map = plan.get("module_output_sessions")
    if module_code and isinstance(mod_map, Mapping) and module_code in mod_map:
        return tuple(
            date.fromisoformat(d) if isinstance(d, str) else d
            for d in (mod_map.get(module_code) or ())
        )
    raw_sessions = tuple(
        date.fromisoformat(d) if isinstance(d, str) else d
        for d in plan.get("raw_history_sessions", ())
    )
    if raw_sessions:
        return raw_sessions
    target_val = plan.get("target_session")
    if isinstance(target_val, date):
        return (target_val,)
    if isinstance(target_val, str) and target_val:
        return (date.fromisoformat(target_val),)
    return ()


def _missing_baostock_market_index_sessions(
    config: Mapping[str, Any],
    *,
    sessions: Sequence[date],
) -> tuple[date, ...]:
    """返回合同启用参考指数在给定官方会话中实际缺失的日期键集合。"""
    from pathlib import Path

    from stock_a.contracts.loader import load_market_reference_indices_contract
    from stock_a.storage.postgres import source_raw as _sr_idx

    ordered_sessions = tuple(sorted(set(sessions)))
    if not ordered_sessions:
        return ()
    cfg_root = config.get("paths", {}).get("configuration_root")
    if not cfg_root:
        return ordered_sessions
    index_contract = load_market_reference_indices_contract(Path(cfg_root))
    enabled_symbols = tuple(
        str(item["source_symbol"])
        for item in index_contract.get("indices", ())
        if item.get("enabled")
    )
    if not enabled_symbols:
        return ordered_sessions
    with _sr_idx._transaction(config, write=False, statement_timeout_ms=10000) as (
        _,
        cur,
        _,
    ):
        from stock_a.storage.postgres.completeness_ledger import (
            read_source_session_completeness_in_cursor,
        )
        from stock_a.storage.postgres.market_indices import (
            verify_market_index_source_in_cursor,
        )

        ledger = read_source_session_completeness_in_cursor(
            cur,
            source_domain="BAOSTOCK_MARKET_INDICES",
            sessions=ordered_sessions,
        )
        statuses = {
            day: rec["completeness_status"] == "COMPLETE"
            and rec["input_through_session"] <= ordered_sessions[-1]
            for day, rec in ledger.items()
            if rec["input_through_session"] is not None
        }
        remaining = [day for day in ordered_sessions if day not in statuses]
        if remaining:
            statuses.update(
                {
                    day: proof["complete"]
                    for day, proof in verify_market_index_source_in_cursor(
                        cur,
                        sessions=remaining,
                        enabled_symbols=enabled_symbols,
                        cutoff=ordered_sessions[-1],
                    ).items()
                }
            )
    return tuple(day for day in ordered_sessions if not statuses[day])


def _check_baostock_market_indices_complete(
    config: Mapping[str, Any],
    *,
    sessions: Sequence[date],
) -> bool:
    """按合同启用指数列表与授权官方会话键集合核验指数日线真实完整。"""
    if not sessions:
        return False
    return not _missing_baostock_market_index_sessions(config, sessions=sessions)


def _check_baostock_universe_complete(
    config: Mapping[str, Any],
    *,
    sessions: Sequence[date],
    cutoff: date | None = None,
    exclude_job_id: UUID | None = None,
) -> dict[str, Any]:
    """按现役PG事实、来源捕获边界与完成证据独立核验BaoStock基本资料与逐日名录完整。"""
    from stock_a.storage.postgres import source_raw as _sr_univ
    from stock_a.storage.postgres.baostock_universe import (
        read_baostock_stock_basic_scope,
    )

    session_set = set(sessions)
    if not session_set:
        return {
            "basic_complete": False,
            "directory_complete": False,
            "directory_complete_by_day": {},
            "basic_capture_id": None,
            "basic_row_count": None,
            "directory_capture_ids": {},
            "directory_row_count": None,
        }
    window_end = max(session_set)
    effective_cutoff = cutoff if cutoff is not None else window_end
    complete_statuses = ("COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE")

    basic_ok = False
    basic_capture_id: int | None = None
    basic_row_count: int | None = None
    directory_ok = False
    directory_complete_by_day: dict[str, bool] = {
        d.isoformat(): False for d in sorted(session_set)
    }
    directory_capture_ids: dict[str, int] = {}
    directory_row_count: int | None = None

    with _sr_univ._transaction(config, write=False, statement_timeout_ms=10000) as (
        _,
        cur,
        _,
    ):
        # 1) 核验 stock.source_baostock_stock_basic：要求存在覆盖当前窗口末日的最新有效完成进度，
        #    且对应合法 BAOSTOCK 捕获在 PG 中实际读回行数严格等于 expected_rows（>0）。
        cur.execute(
            """SELECT p.status, p.completed_at, p.expected_rows, p.verified_rows,
                      p.source_capture_id, p.target_session,
                      c.provider, c.range_end_session
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               LEFT JOIN stock.source_captures c ON c.capture_id=p.source_capture_id
               WHERE p.stage_code='SOURCE_BAOSTOCK_UNIVERSE'
                 AND p.business_table='stock.source_baostock_stock_basic'
                 AND p.target_session<=%s
                 AND (%s::uuid IS NULL OR p.job_id<>%s::uuid)
                 AND NOT (
                     p.status IN ('NO_CHANGE', 'NOT_STARTED')
                     AND p.completed_at IS NULL
                     AND p.expected_rows IS NULL
                 )
               ORDER BY COALESCE(p.updated_at, j.updated_at) DESC, p.job_id DESC
               LIMIT 1""",
            (effective_cutoff, exclude_job_id, exclude_job_id),
        )
        basic_prog = cur.fetchone()

        # 2) 核验 stock.source_baostock_session_directory：
        #    按单日当前合法 BAOSTOCK 捕获（每官方日必须恰好唯一捕获）核验逐日完成证据；
        #    同时兼容未被滚动替换的既有历史整窗累计完成记录，杜绝旧捕获总数下降误判或单日多捕获假完成。
        cur.execute(
            """SELECT d.session_date, d.source_capture_id, count(*)::bigint
               FROM stock.source_baostock_session_directory d
               JOIN stock.source_captures c ON c.capture_id=d.source_capture_id
               WHERE d.session_date=ANY(%s::date[])
                 AND c.provider='BAOSTOCK'
                 AND c.range_start_session<=d.session_date
                 AND c.range_end_session>=d.session_date
                 AND c.range_end_session<=%s
               GROUP BY d.session_date, d.source_capture_id""",
            (sorted(session_set), effective_cutoff),
        )
        dir_day_rows = cur.fetchall()
        by_day_caps: dict[date, list[tuple[int, int]]] = {}
        involved_dir_caps: set[int] = set()
        for sess_d, cap_id_val, cnt_val in dir_day_rows:
            if sess_d is None or cap_id_val is None or int(cnt_val) <= 0:
                continue
            cap_int = int(cap_id_val)
            by_day_caps.setdefault(sess_d, []).append((cap_int, int(cnt_val)))
            involved_dir_caps.add(cap_int)

        if involved_dir_caps:
            cur.execute(
                """SELECT DISTINCT ON (p.target_session, p.source_capture_id)
                          p.target_session, p.status, p.completed_at,
                          p.expected_rows, p.verified_rows, p.source_capture_id
                   FROM stock.data_job_progress p
                   JOIN stock.data_jobs j ON j.job_id=p.job_id
                   WHERE p.stage_code='SOURCE_BAOSTOCK_UNIVERSE'
                     AND p.business_table='stock.source_baostock_session_directory'
                     AND p.source_capture_id=ANY(%s::bigint[])
                     AND p.target_session<=%s
                     AND NOT (
                         p.status='NO_CHANGE'
                         AND p.completed_at IS NULL
                         AND p.expected_rows IS NULL
                     )
                   ORDER BY p.target_session, p.source_capture_id,
                            COALESCE(p.updated_at, j.updated_at) DESC,
                            p.job_id DESC""",
                (sorted(involved_dir_caps), effective_cutoff),
            )
            valid_per_day_prog: dict[tuple[date, int], int] = {}
            valid_window_prog_by_cap: dict[int, tuple[date, int]] = {}
            for (
                prog_session,
                prog_status,
                prog_completed_at,
                prog_expected,
                prog_verified,
                prog_cap_id,
            ) in cur.fetchall():
                if (
                    prog_status in complete_statuses
                    and prog_completed_at is not None
                    and prog_expected is not None
                    and int(prog_expected) > 0
                    and prog_verified == prog_expected
                    and prog_cap_id is not None
                ):
                    cap_int = int(prog_cap_id)
                    exp_int = int(prog_expected)
                    valid_per_day_prog[(prog_session, cap_int)] = exp_int
                    prev = valid_window_prog_by_cap.get(cap_int)
                    if prev is None or prog_session > prev[0]:
                        valid_window_prog_by_cap[cap_int] = (prog_session, exp_int)

            cap_window_verified_cache: dict[int, bool] = {}
            total_verified_rows = 0
            all_days_ok = True
            for sess_d in sorted(session_set):
                entries = by_day_caps.get(sess_d, ())
                if len(entries) != 1:
                    all_days_ok = False
                    continue
                cap_int, day_actual_cnt = entries[0]
                day_ok = False
                # 路径1：逐日完成证据精确匹配
                day_expected = valid_per_day_prog.get((sess_d, cap_int))
                if day_expected is not None and day_expected == day_actual_cnt:
                    day_ok = True
                else:
                    # 路径2：兼容未被滚动替换的既有历史整窗累计完成证据
                    win_info = valid_window_prog_by_cap.get(cap_int)
                    if win_info is not None and win_info[0] >= sess_d:
                        if cap_int not in cap_window_verified_cache:
                            prog_session, expected_total = win_info
                            cur.execute(
                                """SELECT count(*)::bigint
                                   FROM stock.source_baostock_session_directory d
                                   JOIN stock.source_captures c ON c.capture_id=d.source_capture_id
                                   WHERE d.source_capture_id=%s
                                     AND d.session_date<=%s
                                     AND c.provider='BAOSTOCK'
                                     AND c.range_end_session<=%s""",
                                (cap_int, prog_session, effective_cutoff),
                            )
                            actual_total = int(cur.fetchone()[0])
                            cap_window_verified_cache[cap_int] = (
                                actual_total == expected_total
                            )
                        day_ok = cap_window_verified_cache[cap_int]
                directory_complete_by_day[sess_d.isoformat()] = day_ok
                if day_ok:
                    directory_capture_ids[sess_d.isoformat()] = cap_int
                    total_verified_rows += day_actual_cnt
                else:
                    all_days_ok = False

            if all_days_ok and len(directory_capture_ids) == len(session_set):
                directory_ok = True
                directory_row_count = total_verified_rows

    if basic_prog is not None:
        (
            b_status,
            b_completed_at,
            b_expected,
            b_verified,
            b_cap_id,
            b_target_session,
            b_provider,
            b_range_end,
        ) = basic_prog
        if (
            b_status in complete_statuses
            and b_completed_at is not None
            and b_expected is not None
            and int(b_expected) > 0
            and b_verified == b_expected
            and b_cap_id is not None
            and b_provider == "BAOSTOCK"
            and b_range_end is not None
            and b_range_end <= effective_cutoff
            and (b_range_end >= window_end or b_target_session >= window_end)
        ):
            actual_basic_rows = read_baostock_stock_basic_scope(
                config,
                source_capture_id=int(b_cap_id),
                cutoff=effective_cutoff,
            )
            if len(actual_basic_rows) == int(b_expected):
                basic_ok = True
                basic_capture_id = int(b_cap_id)
                basic_row_count = len(actual_basic_rows)

    display_names_ok = False
    if basic_ok and basic_capture_id is not None:
        with _sr_univ._transaction(config, write=False, statement_timeout_ms=10000) as (
            _,
            dn_cur,
            _,
        ):
            dn_cur.execute(
                """SELECT source_symbol, btrim(code_name)
                   FROM stock.source_baostock_stock_basic
                   WHERE source_capture_id=%s
                     AND security_type='STOCK'
                     AND board IN ('MAIN_BOARD','GEM','STAR_BOARD','BEIJING_BOARD')
                     AND code_name IS NOT NULL
                     AND btrim(code_name)<>''
                   ORDER BY source_symbol""",
                (basic_capture_id,),
            )
            expected_names = {str(r[0]): str(r[1]) for r in dn_cur.fetchall()}
            if not expected_names:
                display_names_ok = True
            else:
                dn_cur.execute(
                    """SELECT source_symbol, display_name, source_capture_id
                       FROM stock.source_symbol_display_names
                       WHERE source_symbol = ANY(%s::text[])
                       ORDER BY source_symbol""",
                    (list(expected_names.keys()),),
                )
                stored_dn = dn_cur.fetchall()
                stored_names = {str(r[0]): str(r[1]) for r in stored_dn}
                all_have_capture = all(
                    r[2] is not None and int(r[2]) > 0 for r in stored_dn
                )
                display_names_ok = stored_names == expected_names and all_have_capture

    return {
        "basic_complete": basic_ok,
        "display_names_complete": display_names_ok,
        "directory_complete": directory_ok,
        "directory_complete_by_day": directory_complete_by_day,
        "basic_capture_id": basic_capture_id,
        "basic_row_count": basic_row_count,
        "directory_capture_ids": directory_capture_ids,
        "directory_row_count": directory_row_count,
    }


def _check_tdx_sector_members_complete(
    config: Mapping[str, Any],
    *,
    target_session: date,
    cutoff: date,
    sector_pair: Mapping[str, Any],
    preloaded_watermarks: Mapping[str, Any] | None = None,
) -> bool:
    """复用现役水位与快照目录独立核验TDX三表完整且与本次合法行业/GN快照对一致。"""
    if not isinstance(sector_pair, Mapping) or sector_pair.get("status") != "AVAILABLE":
        return False
    snap_ids = sector_pair.get("snapshot_ids")
    if not isinstance(snap_ids, Mapping):
        return False
    ind_id = snap_ids.get("INDUSTRY")
    con_id = snap_ids.get("CONCEPT")
    if (
        type(ind_id) is not int
        or type(con_id) is not int
        or ind_id <= 0
        or con_id <= 0
        or ind_id == con_id
    ):
        return False

    from stock_a.storage.postgres import completeness_ledger as _tdx_ledger
    from stock_a.storage.postgres.tdx_sector_members import (
        TDX_CONCEPT_SOURCE_KIND,
        TDX_INDUSTRY_SOURCE_KIND,
        is_tdx_snapshot_side_complete,
    )

    # 优先读取第一层来源完整度台账：台账已有该日记录时，与写入/校准采用同一完成判断
    ledger_tdx = _tdx_ledger.read_source_session_completeness(
        config,
        source_domain="TDX_SECTOR_MEMBERS",
        sessions=(target_session,),
    ).get(target_session)
    if ledger_tdx is not None:
        if (
            ledger_tdx.get("completeness_status") == "COMPLETE"
            and ledger_tdx.get("industry_snapshot_id") == ind_id
            and ledger_tdx.get("concept_snapshot_id") == con_id
            and ledger_tdx.get("industry_completeness_status") == "COMPLETE"
            and ledger_tdx.get("concept_completeness_status") == "COMPLETE"
        ):
            return True
        if (
            ledger_tdx.get("completeness_status") in {"STALE", "INCOMPLETE"}
            and ledger_tdx.get("industry_snapshot_id") == ind_id
            and ledger_tdx.get("concept_snapshot_id") == con_id
        ):
            return False

    watermarks = (
        preloaded_watermarks
        if isinstance(preloaded_watermarks, Mapping)
        and isinstance(preloaded_watermarks.get("completed_units_by_module"), Mapping)
        else data_job_pg.read_module_completion_watermarks(
            config, cutoff=cutoff, fast_plan_mode=True
        )
    )
    completed_tdx = watermarks.get("completed_units_by_module", {}).get(
        "TDX_SECTOR_MEMBERS", ()
    )
    target_iso = target_session.isoformat()
    matched_unit = next(
        (
            unit
            for unit in completed_tdx
            if isinstance(unit, Mapping)
            and unit.get("target_session") == target_iso
            and unit.get("industry_snapshot_id") == ind_id
            and unit.get("concept_snapshot_id") == con_id
        ),
        None,
    )
    if matched_unit is None:
        return False
    # 确认三张业务表在完成单元中均存在且预期行数 > 0（实际PG行数已由 read_module_completion_watermarks 精确核对）
    tables_by_name = {
        str(tbl.get("business_table")): tbl
        for tbl in matched_unit.get("business_tables", ())
        if isinstance(tbl, Mapping)
    }
    required_tables = (
        "stock.tdx_sector_source_snapshots",
        "stock.tdx_sector_catalog",
        "stock.tdx_sector_members",
    )
    if any(
        tbl not in tables_by_name
        or int(tables_by_name[tbl].get("expected_rows") or 0) <= 0
        or int(tables_by_name[tbl].get("verified_rows") or 0)
        != int(tables_by_name[tbl].get("expected_rows") or 0)
        for tbl in required_tables
    ):
        return False

    from stock_a.application.tdx_sector_members import (
        read_tdx_sector_source_snapshot_catalog,
    )

    catalog = read_tdx_sector_source_snapshot_catalog(dict(config))
    if catalog.get("status") != "AVAILABLE":
        return False
    by_id = {
        int(item["snapshot_id"]): item
        for item in catalog.get("snapshots", ())
        if isinstance(item, Mapping) and type(item.get("snapshot_id")) is int
    }
    ind_snap = by_id.get(ind_id)
    con_snap = by_id.get(con_id)
    if (
        not isinstance(ind_snap, Mapping)
        or not isinstance(con_snap, Mapping)
        or ind_snap.get("source_kind") != TDX_INDUSTRY_SOURCE_KIND
        or con_snap.get("source_kind") != TDX_CONCEPT_SOURCE_KIND
        or not is_tdx_snapshot_side_complete(
            ind_snap.get("source_quality"),
            clock_quality=ind_snap.get("clock_quality"),
            catalog_rows=int(ind_snap.get("catalog_rows", 0)),
            member_rows=int(ind_snap.get("member_rows", 0)),
            invalid_membership_quality_rows=int(
                ind_snap.get("invalid_membership_quality_rows", 0)
            ),
        )
        or not is_tdx_snapshot_side_complete(
            con_snap.get("source_quality"),
            clock_quality=con_snap.get("clock_quality"),
            catalog_rows=int(con_snap.get("catalog_rows", 0)),
            member_rows=int(con_snap.get("member_rows", 0)),
            invalid_membership_quality_rows=int(
                con_snap.get("invalid_membership_quality_rows", 0)
            ),
        )
        or ind_snap.get("observed_at") != con_snap.get("observed_at")
    ):
        return False
    return int(ind_snap["catalog_rows"]) + int(con_snap["catalog_rows"]) == int(
        tables_by_name["stock.tdx_sector_catalog"]["expected_rows"]
    ) and int(ind_snap["member_rows"]) + int(con_snap["member_rows"]) == int(
        tables_by_name["stock.tdx_sector_members"]["expected_rows"]
    )


def _execute_baostock_universe_stage(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: Mapping[str, Any],
    official_sessions: Sequence[date],
    progress_callback: Any,
    begin_callback: Any,
) -> dict[str, Any] | None:
    """采集并持久化BaoStock证券基本资料与逐日全证券在市名录，独立完成不随研究失败回滚。"""
    from stock_a.sources.baostock.client import (
        query_session_directory_rows,
        query_stock_basic_catalog,
    )
    from stock_a.storage.postgres.baostock_universe import (
        persist_baostock_session_directory,
        persist_baostock_stock_basic,
        read_baostock_session_directory_scope,
        read_baostock_stock_basic_scope,
    )

    selected_sources = _selected_source_modules(plan)
    if "BAOSTOCK_UNIVERSE" not in selected_sources:
        return None
    stage_units = [
        unit
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "SOURCE_BAOSTOCK_UNIVERSE"
        and unit.get("status") == "NOT_STARTED"
    ]
    if not stage_units:
        return None

    target_day = date.fromisoformat(plan["target_session"])
    cutoff = date.fromisoformat(plan["research_cutoff"])
    eligible_sessions = [d for d in official_sessions if d <= min(target_day, cutoff)]
    if not eligible_sessions:
        raise DataJobError(
            "BAOSTOCK_UNIVERSE_SESSION_EMPTY",
            "BaoStock证券主资料与逐日名录没有合法官方会话范围。",
            status=409,
        )
    if target_day not in eligible_sessions:
        raise DataJobError(
            "BAOSTOCK_UNIVERSE_TARGET_NOT_OFFICIAL",
            "逐日名录目标日必须是截止内官方交易会话",
            status=409,
        )
    basic_unit = next(
        (
            u
            for u in stage_units
            if u["business_table"] == "stock.source_baostock_stock_basic"
        ),
        None,
    )
    dir_units = [
        u
        for u in stage_units
        if u["business_table"] == "stock.source_baostock_session_directory"
    ]
    approved_end = min(target_day, cutoff)
    if dir_units:
        dir_sessions = tuple(
            sorted(
                {
                    u["target_session"]
                    if isinstance(u["target_session"], date)
                    else date.fromisoformat(str(u["target_session"]))
                    for u in dir_units
                }
            )
        )
        if any(d not in official_sessions or d > approved_end for d in dir_sessions):
            raise DataJobError(
                "BAOSTOCK_DIRECTORY_WINDOW_OUTSIDE_AUTHORITY",
                "逐日名录窗口必须是目标日及其之前、截止内的唯一官方会话范围",
                status=409,
            )
    else:
        # 仅修复 basic/display_names 且无逐日名录待补单元时，不拉取任何名录
        dir_sessions = (target_day,)
    existing_univ_status = _check_baostock_universe_complete(
        config, sessions=dir_sessions, cutoff=cutoff, exclude_job_id=job_id
    )
    basic_names_only_repair = (
        basic_unit is not None
        and plan.get("operation") == "FILL_MISSING"
        and bool(existing_univ_status.get("basic_complete"))
        and not bool(existing_univ_status.get("display_names_complete"))
        and existing_univ_status.get("basic_capture_id") is not None
    )

    transport = plan.get("_baostock_transport")
    all_universe_units = [
        u
        for u in plan.get("stage_units", ())
        if u.get("stage_code") == "SOURCE_BAOSTOCK_UNIVERSE"
    ]
    reused_capture_id = next(
        (
            int(u["source_capture_id"])
            for u in all_universe_units
            if u.get("status") == "COMPLETED" and u.get("source_capture_id") is not None
        ),
        None,
    )
    if basic_names_only_repair and not dir_units:
        capture_id = int(existing_univ_status["basic_capture_id"])
    else:
        capture_id = (
            reused_capture_id
            if reused_capture_id is not None
            else _allocate_baostock_aux_capture(
                config,
                job_id=job_id,
                stage_kind="BAOSTOCK_UNIVERSE",
                range_start_session=dir_sessions[0],
                range_end_session=dir_sessions[-1],
                requested_symbol_count=len(dir_sessions),
                parser_contract="BAOSTOCK_UNIVERSE_BASIC_AND_DIRECTORY_R1",
            )
        )
    begin_callback(job_id=job_id, units=stage_units)
    basic_write: dict[str, Any] | None = None
    basic_row_count: int | None = None
    basic_source_capture_id: int | None = None
    universe_recompute_by_tbl: dict[str, set[str]] = {}
    universe_deleted_by_tbl: dict[str, int] = {}
    guard_days = 15 if plan.get("mode") == "MANUAL_DAILY" else None
    confirmed_fp = (
        plan.get("_large_invalidation_fingerprint")
        if isinstance(plan.get("_large_invalidation_fingerprint"), str)
        else None
    )

    def _merge_universe_invalidation(inv_report: Any) -> None:
        if not isinstance(inv_report, Mapping):
            return
        rec_map = inv_report.get("recompute_sessions_by_table")
        if isinstance(rec_map, Mapping):
            for tbl_k, days_v in rec_map.items():
                if days_v:
                    eligible_days = [
                        str(d)
                        for d in days_v
                        if d and date.fromisoformat(str(d)) <= cutoff
                    ]
                    if eligible_days:
                        universe_recompute_by_tbl.setdefault(str(tbl_k), set()).update(
                            eligible_days
                        )
        del_map = inv_report.get("deleted_by_table")
        if isinstance(del_map, Mapping):
            for tbl_k, cnt_v in del_map.items():
                if int(cnt_v or 0) > 0:
                    universe_deleted_by_tbl[str(tbl_k)] = universe_deleted_by_tbl.get(
                        str(tbl_k), 0
                    ) + int(cnt_v)
        inv_sessions = inv_report.get("actual_deleted_historical_sessions") or ()
        if inv_sessions and isinstance(plan, dict):
            acc_hist = plan.setdefault(
                "_cumulative_invalidation_deleted_hist_sessions", set()
            )
            for s_item in inv_sessions:
                try:
                    d_item = (
                        s_item
                        if type(s_item) is date
                        else date.fromisoformat(str(s_item))
                    )
                except ValueError:
                    continue
                if d_item != cutoff:
                    acc_hist.add(d_item)

    if basic_unit is not None and basic_names_only_repair:
        from stock_a.storage.postgres import baostock_price_facts

        reused_basic_cap = int(existing_univ_status["basic_capture_id"])
        baostock_price_facts.sync_display_names_from_stored_basic(
            dict(config), source_capture_id=reused_basic_cap
        )
        basic_row_count = int(existing_univ_status.get("basic_row_count") or 0)
        basic_source_capture_id = reused_basic_cap
        progress_callback(
            job_id=job_id,
            stage_code="SOURCE_BAOSTOCK_UNIVERSE",
            target_session=target_day,
            business_table="stock.source_baostock_stock_basic",
            source_capture_id=reused_basic_cap,
            profile_history_session_count=None,
            d1_history_session_count=None,
            expected_rows=basic_row_count,
            inserted_rows=0,
            quality_status="NON_PIT_OBSERVED_DISPLAY_NAMES_SYNCED",
            no_change=False,
            producer_version="BAOSTOCK_STOCK_BASIC_R1",
            calendar_revision=plan.get("calendar_revision"),
        )
    elif basic_unit is not None:
        from time import sleep

        basic_budget = config["source_policy"]["baostock_primary"]["request_budget"]
        basic_retry_limit = int(basic_budget["max_retry_attempts"])
        basic_retry_backoff = float(basic_budget["retry_backoff_seconds"])
        basic_timeout_seconds = float(basic_budget["query_timeout_seconds"])
        basic_res: dict[str, Any] = {}
        basic_attempt = 0
        for basic_attempt in range(basic_retry_limit + 1):
            basic_res = query_stock_basic_catalog(
                config=config,
                transport=transport,
                enforce_quota=True,
                timeout_seconds=basic_timeout_seconds,
                bypass_cache=(plan.get("operation") == "RECOMPUTE"),
                rows_valid=_basic_cache_rows_valid,
            )
            if (
                basic_res.get("complete")
                and basic_res.get("status") == "RESPONSE_RECEIVED"
            ):
                break
            b_status = str(basic_res.get("status") or "")
            b_reason = str(basic_res.get("reason") or "")
            retryable_basic_incomplete = (
                b_status == "RESPONSE_INCOMPLETE"
                and b_reason == "SDK_NEXT_PAGE_NOT_RECEIVED"
            )
            retryable_basic_network = b_status == "QUERY_FAILED" and any(
                token in b_reason.lower()
                for token in (
                    "网络接收错误",
                    "网络",
                    "timeout",
                    "timed out",
                    "connection",
                    "reset",
                    "broken pipe",
                    "eof",
                )
            )
            if basic_attempt == basic_retry_limit or not (
                retryable_basic_incomplete or retryable_basic_network
            ):
                break
            if basic_retry_backoff:
                sleep(basic_retry_backoff)
        if (
            not basic_res.get("complete")
            or basic_res.get("status") != "RESPONSE_RECEIVED"
        ):
            raise DataJobError(
                "BAOSTOCK_STOCK_BASIC_FETCH_FAILED",
                f"BaoStock证券基本资料采集未完成: {basic_res.get('status')} ({basic_res.get('reason')})；"
                f"已重连重试 {basic_attempt} 次。",
                status=502,
            )
        expected_basic_symbols = _validate_basic_catalog_response(basic_res.get("rows"))
        from stock_a.storage.postgres.data_jobs_invalidation import (
            LargeInvalidationConfirmationRequiredError,
        )

        try:
            basic_write = persist_baostock_stock_basic(
                config,
                source_capture_id=capture_id,
                rows=basic_res.get("rows", ()),
                expected_symbols=expected_basic_symbols,
                captured_at=datetime.fromisoformat(basic_res["request_completed_at"]),
                cutoff=cutoff,
                current_job_id=job_id,
                max_unconfirmed_invalidation_days=guard_days,
                confirmed_invalidation_fingerprint=confirmed_fp,
                prior_deleted_sessions=(
                    plan.get("_cumulative_invalidation_deleted_hist_sessions") or None
                ),
            )
        except LargeInvalidationConfirmationRequiredError as guard_err:
            raise DataJobError(
                "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                str(guard_err),
                status=409,
            ) from guard_err
        _merge_universe_invalidation(basic_write.get("invalidation"))
        if basic_write.get("invalidation"):
            data_job_pg.clear_watermark_caches()
        actual_basic_rows = read_baostock_stock_basic_scope(
            config, source_capture_id=capture_id, cutoff=cutoff
        )
        actual_basic_symbols = tuple(
            item["source_symbol"] for item in actual_basic_rows
        )
        if actual_basic_symbols != expected_basic_symbols:
            raise DataJobError(
                "BAOSTOCK_STOCK_BASIC_READBACK_MISMATCH",
                "证券基本资料PG读回代码集合与本次规范化响应不一致",
                status=409,
            )
        actual_basic = data_job_pg.read_business_table_count(
            config,
            business_table="stock.source_baostock_stock_basic",
            target_session=target_day,
            source_capture_id=capture_id,
            calendar_revision=plan.get("calendar_revision") or "",
            producer_version="BAOSTOCK_STOCK_BASIC_R1",
            research_cutoff=cutoff,
        )
        if actual_basic != len(expected_basic_symbols):
            raise DataJobError(
                "BAOSTOCK_STOCK_BASIC_READBACK_COUNT_MISMATCH",
                "证券基本资料独立读回总数与本次响应独立预期不一致",
                status=409,
            )
        basic_row_count = int(basic_write["row_count"])
        basic_source_capture_id = capture_id
        from datetime import timezone

        from stock_a.sources.baostock.identity import classify_baostock_board
        from stock_a.storage.postgres import baostock_price_facts

        universe_basic_names: list[dict[str, str]] = []
        seen_display_symbols: set[str] = set()
        for raw_row in basic_res.get("rows", ()):
            if not isinstance(raw_row, Mapping):
                continue
            if str(raw_row.get("type", "")).strip() != "1":
                continue
            raw_code = raw_row.get("code", raw_row.get("source_code"))
            norm_sym = (
                baostock_price_facts.normalize_baostock_symbol(raw_code)
                if raw_code is not None
                else None
            )
            if norm_sym is None or norm_sym in seen_display_symbols:
                continue
            board_info = classify_baostock_board(norm_sym)
            if board_info is None or board_info[1] not in _BAOSTOCK_SOURCE_BOARDS:
                continue
            raw_name = raw_row.get("code_name")
            if not isinstance(raw_name, str) or not raw_name.strip():
                continue
            seen_display_symbols.add(norm_sym)
            universe_basic_names.append(
                {"code": norm_sym.lower(), "code_name": raw_name.strip()}
            )
        if universe_basic_names:
            baostock_price_facts.persist_baostock_basic_names(
                dict(config),
                source_capture_id=capture_id,
                names=universe_basic_names,
                captured_at=datetime.fromisoformat(basic_res["request_completed_at"]),
                allow_replace_same_capture=True,
            )
        progress_callback(
            job_id=job_id,
            stage_code="SOURCE_BAOSTOCK_UNIVERSE",
            target_session=target_day,
            business_table="stock.source_baostock_stock_basic",
            source_capture_id=capture_id,
            profile_history_session_count=None,
            d1_history_session_count=None,
            expected_rows=len(expected_basic_symbols),
            inserted_rows=basic_row_count,
            quality_status="NON_PIT_OBSERVED",
            no_change=basic_write.get("status") == "NO_CHANGE",
            producer_version="BAOSTOCK_STOCK_BASIC_R1",
            calendar_revision=plan.get("calendar_revision") or "",
        )
    else:
        # basic 未列入本轮补缺时保留既有独立 basic 捕获，不用新分配的 directory capture_id 误读或重写。
        existing_basic_cap = (
            existing_univ_status.get("basic_capture_id")
            if isinstance(existing_univ_status, Mapping)
            else None
        )
        if type(existing_basic_cap) is int and existing_basic_cap > 0:
            actual_basic_rows = read_baostock_stock_basic_scope(
                config, source_capture_id=existing_basic_cap, cutoff=cutoff
            )
            basic_source_capture_id = existing_basic_cap
            basic_row_count = len(actual_basic_rows)
        else:
            actual_basic_rows = ()

    if not dir_units:
        existing_dir_count = (
            existing_univ_status.get("directory_row_count")
            if isinstance(existing_univ_status, Mapping)
            else None
        )
        return {
            "status": "COMPLETED",
            "source_capture_id": capture_id,
            "basic_source_capture_id": basic_source_capture_id,
            "basic_row_count": basic_row_count if basic_row_count is not None else 0,
            "directory_row_count": (
                int(existing_dir_count) if type(existing_dir_count) is int else 0
            ),
            "directory_sessions": [],
            "invalidation_recompute_sessions_by_table": {
                tbl: sorted(days)
                for tbl, days in sorted(universe_recompute_by_tbl.items())
                if days
            },
            "invalidation_deleted_by_table": dict(universe_deleted_by_tbl),
        }

    pending_dir_sessions = tuple(
        sorted(
            {
                u["target_session"]
                if isinstance(u["target_session"], date)
                else date.fromisoformat(str(u["target_session"]))
                for u in dir_units
            }
        )
    )
    live_callback = plan.get("_live_progress_callback")
    directory_progress = {
        "step": "RECEIVE",
        "total_sessions": len(pending_dir_sessions),
        "downloaded_sessions": 0,
        "cache_hit_sessions": 0,
        "verified_sessions": 0,
        "last_session": None,
    }

    def publish_directory_progress(**patch: Any) -> None:
        directory_progress.update(patch)
        if callable(live_callback):
            live_callback({"directory_progress": dict(directory_progress)})

    def on_directory_received(day: str, from_cache: bool) -> None:
        key = "cache_hit_sessions" if from_cache else "downloaded_sessions"
        publish_directory_progress(
            **{key: directory_progress[key] + 1},
            last_session=day,
            retry_session=(
                None
                if day == directory_progress.get("retry_session")
                else directory_progress.get("retry_session")
            ),
        )

    from time import sleep

    budget = config["source_policy"]["baostock_primary"]["request_budget"]
    retry_limit = budget["max_retry_attempts"]
    retry_backoff = float(budget["retry_backoff_seconds"])
    pending_days = tuple(d.isoformat() for d in pending_dir_sessions)
    received_rows: dict[str, Any] = {}
    publish_directory_progress()
    for attempt in range(retry_limit + 1):
        dir_res = query_session_directory_rows(
            session_dates=tuple(
                day for day in pending_days if day not in received_rows
            ),
            config=config,
            transport=transport,
            enforce_quota=True,
            timeout_seconds=float(budget["query_timeout_seconds"]),
            bypass_cache=(plan.get("operation") == "RECOMPUTE"),
            rows_valid=_directory_cache_rows_valid,
            on_session_received=on_directory_received,
        )
        received_rows.update(dir_res.get("rows_by_session", {}))
        status = dir_res.get("status")
        reason_text = str(dir_res.get("reason") or "")
        failed_day, _, reason = reason_text.partition(":")
        retryable_incomplete = (
            status == "RESPONSE_INCOMPLETE"
            and reason == "SDK_NEXT_PAGE_NOT_RECEIVED"
            and failed_day in pending_days
            and failed_day not in received_rows
        )
        retryable_network_query = (
            status == "QUERY_FAILED"
            and any(
                token in reason_text.lower()
                for token in (
                    "网络接收错误",
                    "网络",
                    "timeout",
                    "timed out",
                    "connection",
                    "reset",
                    "broken pipe",
                    "eof",
                )
            )
            and len(received_rows) < len(pending_days)
        )
        if attempt == retry_limit or not (
            retryable_incomplete or retryable_network_query
        ):
            break
        retry_day = (
            failed_day
            if retryable_incomplete
            else next((d for d in pending_days if d not in received_rows), None)
        )
        publish_directory_progress(
            retry_attempt=attempt + 1, retry_limit=retry_limit, retry_session=retry_day
        )
        if retry_backoff:
            sleep(retry_backoff)
    if not dir_res.get("complete") or dir_res.get("status") != "RESPONSE_RECEIVED":
        raise DataJobError(
            "BAOSTOCK_SESSION_DIRECTORY_FETCH_FAILED",
            f"BaoStock逐日名录采集未完成: {dir_res.get('status')} ({dir_res.get('reason')})；"
            f"已取得 {len(received_rows)}/{len(pending_days)} 日，已重连重试 {attempt} 次。",
            status=502,
        )
    expected_directory_members = _validate_session_directory_response(
        received_rows, requested_sessions=pending_dir_sessions
    )
    publish_directory_progress(step="VERIFY", last_session=None, retry_session=None)
    total_dir_rows = 0
    for verified_count, sess in enumerate(pending_dir_sessions, start=1):
        day_rows = received_rows[sess.isoformat()]
        expected_members = expected_directory_members[sess]
        from stock_a.storage.postgres.data_jobs_invalidation import (
            LargeInvalidationConfirmationRequiredError,
        )

        try:
            write_res = persist_baostock_session_directory(
                config,
                source_capture_id=capture_id,
                session_date=sess,
                rows=day_rows,
                complete_response=True,
                expected_members=expected_members,
                cutoff=cutoff,
                current_job_id=job_id,
                max_unconfirmed_invalidation_days=guard_days,
                confirmed_invalidation_fingerprint=confirmed_fp,
                prior_deleted_sessions=(
                    plan.get("_cumulative_invalidation_deleted_hist_sessions") or None
                ),
            )
        except LargeInvalidationConfirmationRequiredError as guard_err:
            raise DataJobError(
                "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                str(guard_err),
                status=409,
            ) from guard_err
        _merge_universe_invalidation(write_res.get("invalidation"))
        if write_res.get("invalidation"):
            data_job_pg.clear_watermark_caches()
        expected_symbols = {symbol for symbol, _ in expected_members}
        actual_members = read_baostock_session_directory_scope(
            config,
            source_capture_id=capture_id,
            session_date=sess,
            cutoff=cutoff,
        )
        actual_member_status = {
            (item["source_symbol"], item["trade_status"]) for item in actual_members
        }
        if actual_member_status != set(expected_members):
            raise DataJobError(
                "BAOSTOCK_SESSION_DIRECTORY_READBACK_MISMATCH",
                f"{sess.isoformat()}名录PG成员/状态集合与规范化响应不一致",
                status=409,
            )
        if len(actual_members) != len(expected_symbols):
            raise DataJobError(
                "BAOSTOCK_SESSION_DIRECTORY_READBACK_COUNT_MISMATCH",
                f"{sess.isoformat()}名录读回总数与独立预期不一致",
                status=409,
            )
        actual_day_cnt = data_job_pg.read_business_table_count(
            config,
            business_table="stock.source_baostock_session_directory",
            target_session=sess,
            source_capture_id=capture_id,
            calendar_revision=plan.get("calendar_revision") or "",
            producer_version="BAOSTOCK_SESSION_DIRECTORY_R1",
            research_cutoff=cutoff,
        )
        if actual_day_cnt != len(expected_members):
            raise DataJobError(
                "BAOSTOCK_SESSION_DIRECTORY_TOTAL_READBACK_MISMATCH",
                f"{sess.isoformat()}逐日名录PG读回总数与独立预期不一致",
                status=409,
            )
        total_dir_rows += len(expected_members)
        progress_callback(
            job_id=job_id,
            stage_code="SOURCE_BAOSTOCK_UNIVERSE",
            target_session=sess,
            business_table="stock.source_baostock_session_directory",
            source_capture_id=capture_id,
            profile_history_session_count=None,
            d1_history_session_count=None,
            expected_rows=len(expected_members),
            inserted_rows=len(expected_members),
            quality_status="NON_PIT_OBSERVED",
            no_change=(write_res.get("status") == "NO_CHANGE"),
            producer_version="BAOSTOCK_SESSION_DIRECTORY_R1",
            calendar_revision=plan.get("calendar_revision") or "",
        )
        publish_directory_progress(
            verified_sessions=verified_count, last_session=sess.isoformat()
        )
    return {
        "status": "COMPLETED",
        "source_capture_id": capture_id,
        "basic_source_capture_id": basic_source_capture_id,
        "directory_source_capture_id": capture_id,
        "basic_row_count": basic_row_count,
        "directory_row_count": total_dir_rows,
        "directory_sessions": [d.isoformat() for d in pending_dir_sessions],
        "invalidation_recompute_sessions_by_table": {
            tbl: sorted(days)
            for tbl, days in sorted(universe_recompute_by_tbl.items())
            if days
        },
        "invalidation_deleted_by_table": dict(universe_deleted_by_tbl),
    }


def _execute_baostock_market_indices_stage(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: Mapping[str, Any],
    official_sessions: Sequence[date],
    progress_callback: Any,
    begin_callback: Any,
) -> dict[str, Any] | None:
    """采集并持久化配置启用的通用参考指数日线（INDEX_POINT），独立完成。"""
    from pathlib import Path

    from stock_a.contracts.loader import load_market_reference_indices_contract
    from stock_a.sources.baostock.client import query_index_daily_range
    from stock_a.storage.postgres.market_indices import (
        persist_market_index_daily_bars,
        read_market_index_daily_scope,
    )

    selected_sources = _selected_source_modules(plan)
    if "BAOSTOCK_MARKET_INDICES" not in selected_sources:
        return None
    stage_units = [
        unit
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "SOURCE_BAOSTOCK_MARKET_INDICES"
        and unit.get("status") == "NOT_STARTED"
    ]
    if not stage_units:
        return None

    target_day = date.fromisoformat(plan["target_session"])
    cutoff = date.fromisoformat(plan["research_cutoff"])
    eligible_sessions = [d for d in official_sessions if d <= min(target_day, cutoff)]
    if not eligible_sessions:
        raise DataJobError(
            "BAOSTOCK_INDEX_SESSION_EMPTY",
            "参考指数日线没有合法官方会话范围。",
            status=409,
        )
    if target_day not in eligible_sessions:
        raise DataJobError(
            "BAOSTOCK_INDEX_TARGET_NOT_OFFICIAL",
            "参考指数目标日必须是截止内官方交易会话",
            status=409,
        )
    # 只请求明确获准的官方窗口（精确缺口日或初始化窗口）；无需强制包含最新 target。
    mod_idx_map = plan.get("module_output_sessions")
    if isinstance(mod_idx_map, Mapping) and "BAOSTOCK_MARKET_INDICES" in mod_idx_map:
        raw_window = [
            date.fromisoformat(d) if isinstance(d, str) else d
            for d in (mod_idx_map.get("BAOSTOCK_MARKET_INDICES") or ())
        ]
    else:
        raw_window = [
            date.fromisoformat(d) if isinstance(d, str) else d
            for d in plan.get("raw_history_sessions", ())
        ]
    if raw_window:
        approved_end = min(target_day, cutoff)
        if tuple(sorted(set(raw_window))) != tuple(raw_window) or any(
            d not in official_sessions or d > approved_end for d in raw_window
        ):
            raise DataJobError(
                "BAOSTOCK_INDEX_WINDOW_OUTSIDE_AUTHORITY",
                "参考指数窗口必须是目标日及其之前、截止内的唯一官方会话范围",
                status=409,
            )
        idx_window = tuple(raw_window)
    else:
        # 来源任务没有显式历史窗口时只取目标会话；历史因子按现有合同保留未知。
        idx_window = (target_day,)
    idx_query_span = {
        session
        for session in eligible_sessions
        if idx_window[0] <= session <= idx_window[-1]
    }
    index_contract = load_market_reference_indices_contract(
        Path(config["paths"]["configuration_root"])
    )
    enabled_indices = [
        item for item in index_contract.get("indices", ()) if item.get("enabled")
    ]
    if not enabled_indices:
        raise DataJobError(
            "NO_ENABLED_MARKET_REFERENCE_INDICES",
            "参考指数目录合同中没有启用的指数。",
            status=409,
        )
    symbols = tuple(str(item["source_symbol"]) for item in enabled_indices)
    if len(set(symbols)) != len(symbols) or any(
        re.fullmatch(r"(SH|SZ)\.[0-9]{6}", symbol) is None for symbol in symbols
    ):
        raise DataJobError(
            "BAOSTOCK_INDEX_CONTRACT_SYMBOLS_INVALID",
            "启用参考指数清单含重复或非法证券代码",
            status=409,
        )
    official_code_by_sym = {
        str(item["source_symbol"]): str(
            item.get("official_code") or str(item["source_symbol"]).split(".")[-1]
        )
        for item in enabled_indices
    }
    capture_id = _allocate_baostock_aux_capture(
        config,
        job_id=job_id,
        stage_kind="BAOSTOCK_MARKET_INDICES",
        range_start_session=idx_window[0],
        range_end_session=idx_window[-1],
        requested_symbol_count=len(symbols),
        parser_contract="BAOSTOCK_MARKET_INDEX_DAILY_R1",
    )
    begin_callback(job_id=job_id, units=stage_units)
    transport = plan.get("_baostock_transport")
    idx_res = query_index_daily_range(
        symbols=symbols,
        start_date=idx_window[0].isoformat(),
        end_date=idx_window[-1].isoformat(),
        expected_sessions=tuple(
            session.isoformat() for session in sorted(idx_query_span)
        ),
        config=config,
        transport=transport,
        enforce_quota=True,
        bypass_cache=(plan.get("operation") == "RECOMPUTE"),
    )
    if not idx_res.get("complete") or idx_res.get("status") != "RESPONSE_RECEIVED":
        raise DataJobError(
            "BAOSTOCK_MARKET_INDEX_FETCH_FAILED",
            f"BaoStock通用参考指数日线采集未完成: {idx_res.get('status')} ({idx_res.get('reason')})",
            status=502,
        )
    rows_by_symbol = idx_res.get("rows_by_symbol")
    if not isinstance(rows_by_symbol, Mapping) or set(rows_by_symbol) != set(symbols):
        raise DataJobError(
            "BAOSTOCK_INDEX_RESPONSE_SYMBOL_SCOPE_MISMATCH",
            "指数响应的分组代码集合与配置启用的请求代码不一致",
            status=409,
        )
    normalized_rows: list[dict[str, Any]] = []
    requested_sessions = set(idx_window)
    expected_index_keys = {
        (symbol, session) for symbol in symbols for session in idx_window
    }
    actual_index_keys: set[tuple[str, date]] = set()
    from stock_a.storage.postgres.baostock_universe import normalize_baostock_symbol

    for sym in symbols:
        raw_rows = rows_by_symbol[sym]
        if not isinstance(raw_rows, (tuple, list)):
            raise DataJobError(
                "BAOSTOCK_INDEX_RESPONSE_ROWS_INVALID",
                f"{sym}指数响应不是行列表",
                status=409,
            )
        official_code = official_code_by_sym.get(sym, sym.split(".")[-1])
        for raw in raw_rows:
            required = ("date", "code", "open", "high", "low", "close", "preclose")
            if not isinstance(raw, Mapping) or any(
                name not in raw for name in required
            ):
                raise DataJobError(
                    "BAOSTOCK_INDEX_RESPONSE_FIELDS_INVALID",
                    f"{sym}指数响应行缺少必需字段",
                    status=409,
                )
            parsed_code = normalize_baostock_symbol(str(raw.get("code") or ""))
            if parsed_code is None or parsed_code[0] != sym:
                raise DataJobError(
                    "BAOSTOCK_INDEX_RESPONSE_CODE_MISMATCH",
                    f"指数响应行内code与请求代码{sym}不一致",
                    status=409,
                )
            sess_text = str(raw.get("date") or "").strip()
            try:
                sess_day = date.fromisoformat(sess_text)
            except ValueError as error:
                raise DataJobError(
                    "BAOSTOCK_INDEX_RESPONSE_DATE_INVALID",
                    f"{sym}指数响应日期格式无效",
                    status=409,
                ) from error
            if (
                sess_day.isoformat() != sess_text
                or sess_day not in idx_query_span
                or sess_day > cutoff
            ):
                raise DataJobError(
                    "BAOSTOCK_INDEX_RESPONSE_DATE_OUTSIDE_REQUEST",
                    f"{sym}指数响应日期不属于本次获准官方会话范围",
                    status=409,
                )
            if sess_day not in requested_sessions:
                continue
            key = (sym, sess_day)
            if key in actual_index_keys:
                raise DataJobError(
                    "BAOSTOCK_INDEX_RESPONSE_DUPLICATE_KEY",
                    f"{sym} {sess_text}指数响应含重复日线键",
                    status=409,
                )
            actual_index_keys.add(key)
            price_values = {
                name: _index_decimal(raw.get(name), field=name, required=True)
                for name in ("open", "high", "low", "close", "preclose")
            }
            if (
                any(value <= 0 for value in price_values.values())
                or price_values["high"] < price_values["low"]
                or price_values["high"]
                < max(price_values["open"], price_values["close"])
                or price_values["low"]
                > min(price_values["open"], price_values["close"])
            ):
                raise DataJobError(
                    "BAOSTOCK_INDEX_RESPONSE_PRICE_INVALID",
                    f"{sym} {sess_text}指数OHLC关系或正值约束无效",
                    status=409,
                )
            volume = _index_decimal(raw.get("volume"), field="volume", required=False)
            amount = _index_decimal(raw.get("amount"), field="amount", required=False)
            pct_chg = _index_decimal(raw.get("pctChg"), field="pctChg", required=False)
            if (volume is not None and volume < 0) or (
                amount is not None and amount < 0
            ):
                raise DataJobError(
                    "BAOSTOCK_INDEX_RESPONSE_QUANTITY_INVALID",
                    f"{sym} {sess_text}指数成交量额不能为负数",
                    status=409,
                )
            normalized_rows.append(
                {
                    "source_symbol": sym,
                    "official_code": official_code,
                    "session_date": sess_day,
                    "bar_status": "TARGET_PRESENT",
                    "open_points": price_values["open"],
                    "high_points": price_values["high"],
                    "low_points": price_values["low"],
                    "close_points": price_values["close"],
                    "preclose_points": price_values["preclose"],
                    "volume_raw": volume,
                    "amount_raw": amount,
                    "pct_chg_reported": pct_chg,
                    "price_quality": "OBSERVED",
                    "price_reason": None,
                }
            )
    if actual_index_keys != expected_index_keys:
        missing_keys = sorted(expected_index_keys - actual_index_keys)
        extra_keys = sorted(actual_index_keys - expected_index_keys)
        raise DataJobError(
            "BAOSTOCK_INDEX_RESPONSE_COVERAGE_INCOMPLETE",
            "参考指数响应代码×官方会话键覆盖不完整："
            f"缺失{len(missing_keys)}个（示例={missing_keys[:5]}），"
            f"超出{len(extra_keys)}个（示例={extra_keys[:5]}）",
            status=409,
        )
    from stock_a.storage.postgres.data_jobs_invalidation import (
        LargeInvalidationConfirmationRequiredError,
    )

    idx_guard_days = 15 if plan.get("mode") == "MANUAL_DAILY" else None
    idx_confirmed_fp = (
        plan.get("_large_invalidation_fingerprint")
        if isinstance(plan.get("_large_invalidation_fingerprint"), str)
        else None
    )
    try:
        write_res = persist_market_index_daily_bars(
            config,
            source_capture_id=capture_id,
            rows=normalized_rows,
            primary_market_symbol=next(
                item["source_symbol"]
                for item in index_contract["indices"]
                if item["enabled"] and item["role"] == "PRIMARY_MARKET"
            ),
            cutoff=cutoff,
            current_job_id=job_id,
            max_unconfirmed_invalidation_days=idx_guard_days,
            confirmed_invalidation_fingerprint=idx_confirmed_fp,
        )
    except LargeInvalidationConfirmationRequiredError as guard_err:
        raise DataJobError(
            "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
            str(guard_err),
            status=409,
        ) from guard_err
    expected_index_readback = {(sym, day) for sym, day in expected_index_keys}
    actual_index_readback = read_market_index_daily_scope(
        config,
        source_capture_id=capture_id,
        session_dates=idx_window,
        cutoff=cutoff,
    )
    actual_index_readback_keys = {
        (item["source_symbol"], item["session_date"]) for item in actual_index_readback
    }
    if actual_index_readback_keys != expected_index_readback:
        raise DataJobError(
            "BAOSTOCK_INDEX_READBACK_SCOPE_MISMATCH",
            "指数日线PG读回键集合与规范化请求预期不一致",
            status=409,
        )
    actual_rows = data_job_pg.read_business_table_count(
        config,
        business_table="stock.source_market_index_daily",
        target_session=target_day,
        source_capture_id=capture_id,
        calendar_revision=plan.get("calendar_revision") or "",
        producer_version="BAOSTOCK_MARKET_INDEX_DAILY_R1",
        research_cutoff=cutoff,
    )
    if actual_rows != len(expected_index_keys):
        raise DataJobError(
            "BAOSTOCK_INDEX_READBACK_COUNT_MISMATCH",
            "指数日线PG读回总数与请求代码×官方会话独立预期不一致",
            status=409,
        )
    for unit in stage_units:
        progress_callback(
            job_id=job_id,
            stage_code="SOURCE_BAOSTOCK_MARKET_INDICES",
            target_session=target_day,
            business_table="stock.source_market_index_daily",
            source_capture_id=capture_id,
            profile_history_session_count=None,
            d1_history_session_count=None,
            expected_rows=len(expected_index_keys),
            inserted_rows=int(write_res["row_count"]),
            quality_status="NON_PIT_OBSERVED",
            no_change=write_res.get("status") == "NO_CHANGE",
            producer_version="BAOSTOCK_MARKET_INDEX_DAILY_R1",
            calendar_revision=plan.get("calendar_revision") or "",
        )
    idx_inv = write_res.get("invalidation")
    idx_recompute_by_tbl = (
        dict(idx_inv.get("recompute_sessions_by_table") or {})
        if isinstance(idx_inv, Mapping)
        else {}
    )
    idx_deleted_by_tbl = (
        dict(idx_inv.get("deleted_by_table") or {})
        if isinstance(idx_inv, Mapping)
        else {}
    )
    return {
        "status": "COMPLETED",
        "source_capture_id": capture_id,
        "row_count": int(write_res["row_count"]),
        "symbols": list(symbols),
        "invalidation_recompute_sessions_by_table": idx_recompute_by_tbl,
        "invalidation_deleted_by_table": idx_deleted_by_tbl,
    }
