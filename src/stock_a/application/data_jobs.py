"""数据初始化与手动日更的共享计划器和单后台执行协调器。"""

from __future__ import annotations

import gc
import threading
import hashlib
import json
import os
import re
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from typing import TYPE_CHECKING, Any
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from stock_a.domain import FieldValue
from stock_a.research.entry import _load_calendar
from stock_a.research.entry_context.sessions import CORE_MAX_ACTUAL_LOOKBACK
from stock_a.storage.postgres import data_jobs as data_job_pg
from stock_a.storage.postgres.source_raw import has_applied_migration
from stock_a.storage.postgres import business_reset as business_reset_pg

if TYPE_CHECKING:
    from stock_a.storage.postgres.catalysts import (
        SourceSearchReceipt,
        VerifiedExpectation,
        VerifiedPublicEvidence,
    )


from stock_a.application.data_jobs_errors import (
    DataJobError,
    _ALL_BASE_MODULES,
    _ALL_RESEARCH_MODULES,
    _ALL_SOURCE_MODULES,
    _ALL_SOURCE_MODULES_ORDERED,
    _BAOSTOCK_KNOWN_SECURITY_TYPES,
    _BAOSTOCK_SOURCE_BOARDS,
    _BAOSTOCK_SYMBOL_RE,
    _CLEANUP_OPERATIONS,
    _COMPLETED_PROGRESS_STATUSES,
    _DYNAMIC_RECOMPUTE_TABLE_TO_STAGE_MOD,
    _LIMIT_RESEARCH_STAGE_TABLES,
    _MAX_PRICE_HISTORY_SESSIONS,
    _MAX_SESSION_COUNT,
    _MODULES,
    _MODULE_DIRECT_DOWNSTREAM,
    _MODULE_ORDER,
    _OPERATIONS,
    _R03_TABLE_BY_MODULE,
    _R03_UPSTREAM_INVALIDATION_TRIGGERS,
    _RAW_JOB_SCOPE,
    _STAGE_LABELS,
    _STAGE_ORDER,
    _STAGE_TABLES,
    _UNCOORDINATED_RESEARCH_CONSUMERS,
    build_job_error_summary,
    classify_baostock_retry_error,
    extract_error_code,
    sanitize_error_text,
)
from stock_a.application.data_jobs_auto_scope import (
    _r03_stale_missing_metric_days,
    complete_plan,
    compute_auto_daily_scope,
)
from stock_a.application.data_jobs_planning import (
    _apply_fill_missing_completed_no_change,
    _blocked_plan,
    _canonical_formal_cohort_rule_ids,
    _canonical_observation_rule_ids,
    _forward_path_dependency_status,
    _job_request_key,
    _load_official_sessions,
    _module_output_sessions,
    _parse_session,
    _positive_integer,
    _preview_unplanned_r03_invalidation,
    _price_coordinate_versions,
    _request_fields,
    _summarize_planned_stages,
    build_data_job_plan,
    recent_official_sessions,
    resolve_downstream_modules,
    select_session_windows,
)
from stock_a.application.data_jobs_price_stage import (
    _check_baostock_prices_window_complete,
    _execute_baostock_source_stage,
)
from stock_a.application.data_jobs_recovery import (
    _append_formal_cohort_rule_units,
    _apply_dynamic_historical_r03_snapshot_bindings,
    _apply_dynamic_recompute_units_to_plan,
    _dynamic_recompute_progress_tables,
    _is_verified_completed_progress_row,
    _read_completed_r03_historical_snapshot_bindings,
    _read_completed_r03_historical_snapshot_bindings_in_cursor,
    _read_persisted_upstream_invalidated_r03_snapshot_bindings_in_cursor,
    _reduce_completed_r03_snapshot_binding_rows,
    _reduce_upstream_invalidated_r03_snapshot_binding_rows,
    _resolve_day_sector_snapshots_for_execution,
    _resolve_protected_dynamic_historical_snapshot_pair,
    _resolve_r03_session_snapshots_for_execution,
    _resolve_sector_transition_snapshots_for_execution,
    _restore_persisted_dynamic_historical_r03_snapshot_bindings,
    _unit,
    _update_plan_sector_snapshots_after_membership_stage,
    _valid_snapshot_pair_ids,
    sync_plan_with_persisted_progress,
)
from stock_a.application.data_jobs_sources import (
    _allocate_baostock_aux_capture,
    _baostock_universe_from_identity,
    _basic_cache_rows_valid,
    _check_baostock_market_indices_complete,
    _check_baostock_universe_complete,
    _check_tdx_sector_members_complete,
    _directory_cache_rows_valid,
    _execute_baostock_market_indices_stage,
    _execute_baostock_universe_stage,
    _identity_reference_complete,
    _index_decimal,
    _missing_baostock_market_index_sessions,
    _persist_sector_membership_stage,
    _query_identity_reference_with_retry,
    _require_persisted_baostock_session_rows,
    _resolve_authorized_source_window,
    _selected_source_modules,
    _validate_basic_catalog_response,
    _validate_session_directory_response,
    _validated_baostock_symbol,
)


def _formal_structure_events_fill_can_skip(
    maturity_day: Mapping[str, Any], completed_readback: Mapping[str, Any]
) -> bool:
    """仅在到期键集合与正式Reader读回均完整时复用结构事件结果。"""
    if (
        maturity_day.get("formal_structure_events_complete") is not True
        or completed_readback.get("status") != "AVAILABLE"
    ):
        return False
    expected_by_table = maturity_day.get("formal_structure_events_expected_rows")
    if not isinstance(expected_by_table, Mapping):
        return False
    expected_rows = expected_by_table.get("stock.formal_structure_first_events")
    readback_rows = completed_readback.get("expected_rows")
    return (
        type(expected_rows) is int
        and expected_rows >= 0
        and type(readback_rows) is int
        and expected_rows >= readback_rows
    )


def _formal_benchmark_m5_fill_can_skip(
    maturity_day: Mapping[str, Any], completed_readback: Mapping[str, Any]
) -> bool:
    """仅在固定基准/M5成熟且正式Reader读回可用（或已证诚实UNKNOWN/NOT_DUE终态）时复用结果。"""
    if maturity_day.get("formal_benchmark_m5_complete") is not True:
        return False
    expected_by_table = maturity_day.get("formal_benchmark_m5_expected_rows")
    required_tables = {
        "stock.formal_forward_benchmark_members",
        "stock.formal_forward_target_outcomes",
        "stock.formal_forward_benchmarks",
        "stock.formal_m5_matched_controls",
        "stock.formal_m5_control_outcomes",
    }
    if (
        not isinstance(expected_by_table, Mapping)
        or set(expected_by_table) != required_tables
        or not all(
            type(expected_by_table[table]) is int and expected_by_table[table] >= 0
            for table in required_tables
        )
    ):
        return False
    rb_status = completed_readback.get("status")
    if rb_status == "AVAILABLE":
        return True
    if rb_status == "NOT_DUE" and not maturity_day.get("due_horizons"):
        return True
    if rb_status == "INCOMPLETE":
        _honest_unknown_benchmark_reasons = {
            "SELF_BASKET_NO_T0_EFFECTIVE_MEMBERSHIP_SNAPSHOT",
            "PRIMARY_INDUSTRY_NO_T0_EFFECTIVE_MEMBERSHIP_SNAPSHOT",
            "SUPPORT_CONCEPT_NO_T0_EFFECTIVE_MEMBERSHIP_SNAPSHOT",
            "T0_ROTATION_EPISODE_ID_MISSING_OR_AMBIGUOUS",
        }
        benchmarks = completed_readback.get("benchmarks") or ()
        targets = completed_readback.get("target_outcomes") or ()
        outcomes = completed_readback.get("m5_outcomes") or ()
        if (
            completed_readback.get("result_count")
            == expected_by_table["stock.formal_forward_benchmarks"]
            and not any(
                r.get("read_status") in {"INCOMPLETE", "NOT_COMPUTED"}
                for r in (*targets, *outcomes)
            )
            and all(
                r.get("read_status") != "INCOMPLETE"
                or (
                    r.get("outcome_quality") == "UNKNOWN"
                    and bool(
                        set(r.get("reason_codes") or ())
                        & _honest_unknown_benchmark_reasons
                    )
                )
                for r in benchmarks
            )
            and not any(r.get("read_status") == "NOT_COMPUTED" for r in benchmarks)
        ):
            return True
    return False


def _market_breadth_symbol_readback_mismatches(
    expected: Any, actual: Any
) -> tuple[str, ...]:
    """逐代码核对QFQ宽度计算与跨事务PG Reader读取的全部typed值。"""
    fields = (
        "ret1_t",
        "ret1_t_minus_3",
        "positive_t",
        "positive_t_minus_3",
        "delta_indicator",
        "classification",
        "primary_unknown_reason",
        "unknown_reason_detail",
    )
    expected_rows = {row.source_symbol: row for row in getattr(expected, "symbols", ())}
    actual_rows = {row.source_symbol: row for row in getattr(actual, "symbols", ())}
    if not expected_rows or set(expected_rows) != set(actual_rows):
        return ("source_symbol_set",)
    mismatches = set()
    for symbol, expected_row in expected_rows.items():
        actual_row = actual_rows[symbol]
        mismatches.update(
            field
            for field in fields
            if getattr(expected_row, field) != getattr(actual_row, field)
        )
    return tuple(sorted(mismatches))


def _market_breadth_change_readback_mismatches(
    expected: Mapping[str, Any], actual: Mapping[str, Any]
) -> tuple[str, ...]:
    """核对相邻宽度事实的精确身份、集合、计数和有理数。"""
    scalar_fields = (
        "before_session",
        "target_session",
        "before_source_capture_id",
        "target_source_capture_id",
        "before_calendar_id",
        "target_calendar_id",
        "before_calendar_revision",
        "target_calendar_revision",
        "before_contract_version",
        "target_contract_version",
        "before_price_coordinate",
        "target_price_coordinate",
        "comparison_status",
        "reason_code",
        "source_sets_equal",
        "eligible_sets_equal",
        "unknown_sets_equal",
        "unknown_reason_mismatch_count",
        "source_count_before",
        "source_count_target",
        "common_source_count",
        "eligible_count_before",
        "eligible_count_target",
        "common_eligible_count",
        "unknown_count_before",
        "unknown_count_target",
        "breadth_direction",
        "improved_symbol_count",
        "deteriorated_symbol_count",
        "unchanged_symbol_count",
        "unknown_symbol_count",
    )
    mismatches = {
        name for name in scalar_fields if actual.get(name) != expected.get(name)
    }
    for name in ("breadth_before", "breadth_target", "breadth_delta"):
        ratio = expected.get(name)
        numerator = actual.get(f"{name}_numerator")
        denominator = actual.get(f"{name}_denominator")
        if ratio is None:
            if numerator is not None or denominator is not None:
                mismatches.add(name)
            continue
        if (
            not isinstance(ratio, Fraction)
            or numerator is None
            or denominator is None
            or int(numerator) != ratio.numerator
            or int(denominator) != ratio.denominator
        ):
            mismatches.add(name)
    return tuple(sorted(mismatches))


class DataJobCoordinator:
    """在单个预览服务进程中运行一项后台任务并持久化读回进度。"""

    def __init__(
        self,
        *,
        config: Mapping[str, Any],
        research_cutoff: date | None = None,
        execution_authorized: bool = False,
    ) -> None:
        self.config = config
        self._pinned_research_cutoff: date | None = research_cutoff
        self.execution_authorized = execution_authorized is True
        self._lock = threading.Lock()
        self._live_progress_lock = threading.Lock()
        self._live_progress: dict[str, dict[str, Any]] = {}
        self._job_trackers: dict[str, Any] = {}
        self._finished_cache_stats: dict[str, dict[str, Any]] = {}
        self._thread: threading.Thread | None = None
        self._cache_maintenance_op: str | None = None
        self._retry_wake_event = threading.Event()
        self._retry_cancel_requested = False
        self._retry_delay_schedule_seconds: tuple[float, ...] = (900.0, 1800.0, 1800.0)
        self._daily_schedule_lock = threading.Lock()
        self._daily_scheduler_stop_event = threading.Event()
        self._daily_scheduler_wake_event = threading.Event()
        self._daily_scheduler_thread: threading.Thread | None = None
        self._daily_schedule_runtime: dict[str, Any] = {
            "last_handled_session": None,
            "last_triggered_session": None,
            "last_triggered_on_date": None,
            "last_triggered_job_id": None,
            "last_check_at": None,
            "last_trigger_at": None,
            "last_outcome": "IDLE",
            "last_message": None,
            "last_deferred_monotonic": 0.0,
        }
        self.startup_recovery = data_job_pg.recover_interrupted_jobs(config)

    @property
    def research_cutoff(self) -> date:
        if getattr(self, "_pinned_research_cutoff", None) is not None:
            return self._pinned_research_cutoff  # type: ignore[return-value]
        from stock_a.application.trading_day_resolver import (
            resolve_effective_daily_session,
        )

        return resolve_effective_daily_session(pinned_cutoff=None, enable_probe=False)[
            "effective_session"
        ]

    @research_cutoff.setter
    def research_cutoff(self, value: date | None) -> None:
        self._pinned_research_cutoff = value

    @property
    def research_write_busy(self) -> bool:
        """报告当前写入窗口的瞬时状态，正式提交仍由同一把锁裁定。"""
        return self._lock.locked() or (
            self._thread is not None and self._thread.is_alive()
        )

    def admit_research_auto(
        self,
        payload: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """使用现役协调器单写窗口执行当日唯一有限准入（先于深研落库）。"""
        from stock_a.storage.postgres.auto_research_admission import (
            admit_daily_research,
        )

        if not has_applied_migration(self.config, 129):
            raise DataJobError(
                "EXTENSION_SCHEMA_NOT_APPLIED",
                "Auto日级准入迁移（0129）尚未部署。",
                status=409,
            )
        if not self.execution_authorized:
            raise DataJobError(
                "RESEARCH_AUTO_WRITE_NOT_AUTHORIZED",
                "当前服务没有研究准入写入授权。",
                status=403,
            )
        raw_payload = payload if isinstance(payload, Mapping) else {}
        unknown_fields = set(raw_payload) - {"theme_candidates"}
        if unknown_fields:
            raise DataJobError(
                "RESEARCH_AUTO_PAYLOAD_INVALID",
                "研究准入仅接受可选字段 theme_candidates。",
                status=400,
            )
        theme_candidates = raw_payload.get("theme_candidates")
        if theme_candidates is not None and (
            not isinstance(theme_candidates, list) or len(theme_candidates) > 24
        ):
            raise DataJobError(
                "RESEARCH_AUTO_PAYLOAD_INVALID",
                "theme_candidates 须为不超过 24 条的列表。",
                status=400,
            )
        if not self._lock.acquire(blocking=False):
            raise DataJobError(
                "DATA_JOB_BUSY", "现有任务正在占用写入窗口。", status=409
            )
        try:
            if self._thread is not None and self._thread.is_alive():
                raise DataJobError("DATA_JOB_BUSY", "现有任务正在执行。", status=409)
            try:
                return admit_daily_research(
                    self.config,
                    cutoff=self.research_cutoff,
                    submitted_theme_candidates=theme_candidates,
                )
            except ValueError as error:
                raise DataJobError(
                    "RESEARCH_AUTO_PAYLOAD_INVALID", str(error), status=400
                ) from error
        finally:
            self._lock.release()

    def submit_research_auto(
        self,
        payload: Mapping[str, Any],
        *,
        source_receipts: Mapping[tuple[str, str, str, str, str], SourceSearchReceipt]
        | None = None,
        verified_expectations: tuple[VerifiedExpectation, ...] = (),
        verified_evidence: tuple[VerifiedPublicEvidence, ...] = (),
    ) -> dict[str, Any]:
        """使用现役协调器的写入窗口接收真实研究提交。"""
        from stock_a.storage.postgres.catalysts import submit_research_facts

        if not has_applied_migration(self.config, 127):
            raise DataJobError(
                "EXTENSION_SCHEMA_NOT_APPLIED",
                "事件研究扩展迁移（0120-0127）尚未完整部署。",
                status=409,
            )
        if not self.execution_authorized:
            raise DataJobError(
                "RESEARCH_AUTO_WRITE_NOT_AUTHORIZED",
                "当前服务没有研究提交写入授权。",
                status=403,
            )
        if not self._lock.acquire(blocking=False):
            raise DataJobError(
                "DATA_JOB_BUSY", "现有任务正在占用写入窗口。", status=409
            )
        try:
            if self._thread is not None and self._thread.is_alive():
                raise DataJobError("DATA_JOB_BUSY", "现有任务正在执行。", status=409)
            try:
                return submit_research_facts(
                    self.config,
                    payload,
                    cutoff=self.research_cutoff,
                    source_receipts=source_receipts,
                    verified_expectations=verified_expectations,
                    verified_evidence=verified_evidence,
                )
            except ValueError as error:
                raise DataJobError(
                    "RESEARCH_AUTO_PAYLOAD_INVALID", str(error), status=400
                ) from error
        finally:
            self._lock.release()

    def _safe_quota_status(self) -> dict[str, Any] | None:
        try:
            from stock_a.storage.postgres.baostock_quota import (
                DEFAULT_DAILY_ENGINEERING_BUDGET,
                read_baostock_daily_quota_usage,
            )

            usage = read_baostock_daily_quota_usage(self.config)
            used = int(usage.get("total_calls") or 0)
            limit = int(DEFAULT_DAILY_ENGINEERING_BUDGET)
            return {
                "quota_date": usage.get("quota_date"),
                "daily_limit": limit,
                "used_calls": used,
                "remaining_calls": max(0, limit - used),
                "total_failed": int(usage.get("total_failed") or 0),
            }
        except Exception:  # noqa: BLE001
            return None

    def read_source_cache_settings(self) -> dict[str, Any]:
        """只读查询共享本地原始来源缓存配置与当前校验状态（不创建目录，不写文件）。"""
        from stock_a.sources import local_cache

        settings = local_cache.read_source_cache_settings(self.config)
        running_job = data_job_pg.read_running_job(self.config)
        with self._lock:
            thread_alive = self._thread is not None and self._thread.is_alive()
            maintenance_op = self._cache_maintenance_op
        settings["maintenance_running"] = maintenance_op is not None
        settings["maintenance_operation"] = maintenance_op
        settings["can_modify"] = (
            running_job is None and not thread_alive and maintenance_op is None
        )
        return settings

    def update_source_cache_settings(self, body: Any) -> dict[str, Any]:
        """校验并持久化保存共享本地原始来源缓存目录；运行中拒绝换根，不搬移不删旧文件。"""
        from stock_a.sources import local_cache

        if not isinstance(body, Mapping):
            raise DataJobError(
                "SOURCE_CACHE_REQUEST_INVALID",
                "来源缓存设置请求必须是JSON对象。",
                status=400,
            )
        raw_root = body.get("cache_root")
        enabled = body.get("enabled", True)
        if type(enabled) is not bool:
            raise DataJobError(
                "SOURCE_CACHE_REQUEST_INVALID",
                "enabled 必须是布尔值。",
                status=400,
            )
        with self._lock:
            if self._cache_maintenance_op is not None:
                raise DataJobError(
                    "SOURCE_CACHE_MAINTENANCE_IN_PROGRESS",
                    "来源缓存正在维护中，暂不允许修改缓存目录配置。",
                    status=409,
                )
            running_job = data_job_pg.read_running_job(self.config)
            if running_job is not None or (
                self._thread is not None and self._thread.is_alive()
            ):
                raise DataJobError(
                    "SOURCE_CACHE_CHANGE_WHILE_RUNNING",
                    "数据任务运行中禁止更换来源缓存目录，请等待当前任务结束后再修改。",
                    status=409,
                )
            try:
                saved = local_cache.save_source_cache_settings(
                    self.config,
                    cache_root=str(raw_root or ""),
                    enabled=enabled,
                )
            except local_cache.SourceCacheError as error:
                raise DataJobError(error.code, str(error), status=400) from error
        saved["can_modify"] = True
        return saved

    def reorganize_source_cache(self, body: Any = None) -> dict[str, Any]:
        """将历史平铺在 raw3/ 与 qfq2/ 根目录的日线缓存同盘原子归位至二级分桶子目录。"""
        from stock_a.sources import local_cache

        if body is None:
            body = {}
        if not isinstance(body, Mapping):
            raise DataJobError(
                "SOURCE_CACHE_REQUEST_INVALID",
                "缓存归位请求必须是 JSON 对象。",
                status=400,
            )
        dry_run = body.get("dry_run", False)
        if type(dry_run) is not bool:
            raise DataJobError(
                "SOURCE_CACHE_REQUEST_INVALID",
                "dry_run 必须是布尔值。",
                status=400,
            )
        if dry_run:
            try:
                return local_cache.reorganize_baostock_daily_cache_buckets(
                    self.config, dry_run=True
                )
            except local_cache.SourceCacheError as error:
                raise DataJobError(
                    error.code,
                    str(error),
                    status=409
                    if "RUNNING" in error.code or "BUSY" in error.code
                    else 400,
                ) from error
        with self._lock:
            if self._cache_maintenance_op is not None:
                raise DataJobError(
                    "SOURCE_CACHE_MAINTENANCE_BUSY",
                    "已有进行中的来源缓存维护操作，拒绝并发整理。",
                    status=409,
                )
            running_job = data_job_pg.read_running_job(self.config)
            if running_job is not None or (
                self._thread is not None and self._thread.is_alive()
            ):
                raise DataJobError(
                    "SOURCE_CACHE_MAINTENANCE_WHILE_RUNNING",
                    "数据任务运行中禁止整理来源缓存目录，请等待当前任务结束后再操作。",
                    status=409,
                )
            self._cache_maintenance_op = "reorganize"
        try:
            return local_cache.reorganize_baostock_daily_cache_buckets(
                self.config, dry_run=False
            )
        except local_cache.SourceCacheError as error:
            raise DataJobError(
                error.code,
                str(error),
                status=409 if "RUNNING" in error.code or "BUSY" in error.code else 400,
            ) from error
        finally:
            with self._lock:
                self._cache_maintenance_op = None

    def prune_source_cache(self, body: Any = None) -> dict[str, Any]:
        """清理过期 QFQ2 观察日缓存与被更大区间完全覆盖的冗余 RAW3 切片。"""
        from stock_a.sources import local_cache

        if body is None:
            body = {}
        if not isinstance(body, Mapping):
            raise DataJobError(
                "SOURCE_CACHE_REQUEST_INVALID",
                "缓存清理请求必须是 JSON 对象。",
                status=400,
            )
        dry_run = body.get("dry_run", False)
        if type(dry_run) is not bool:
            raise DataJobError(
                "SOURCE_CACHE_REQUEST_INVALID",
                "dry_run 必须是布尔值。",
                status=400,
            )
        keep_raw = body.get("keep_recent_qfq_obs_count", 5)
        if type(keep_raw) is not int or not (1 <= keep_raw <= 30):
            raise DataJobError(
                "SOURCE_CACHE_REQUEST_INVALID",
                "keep_recent_qfq_obs_count 必须是 1 到 30 之间的整数。",
                status=400,
            )
        prune_raw3 = body.get("prune_covered_raw3", True)
        if type(prune_raw3) is not bool:
            raise DataJobError(
                "SOURCE_CACHE_REQUEST_INVALID",
                "prune_covered_raw3 必须是布尔值。",
                status=400,
            )
        if dry_run:
            try:
                return local_cache.prune_baostock_daily_cache(
                    self.config,
                    keep_recent_qfq_obs_count=keep_raw,
                    prune_covered_raw3=prune_raw3,
                    dry_run=True,
                )
            except local_cache.SourceCacheError as error:
                raise DataJobError(
                    error.code,
                    str(error),
                    status=409
                    if "RUNNING" in error.code or "BUSY" in error.code
                    else 400,
                ) from error
        with self._lock:
            if self._cache_maintenance_op is not None:
                raise DataJobError(
                    "SOURCE_CACHE_MAINTENANCE_BUSY",
                    "已有进行中的来源缓存维护操作，拒绝并发清理。",
                    status=409,
                )
            running_job = data_job_pg.read_running_job(self.config)
            if running_job is not None or (
                self._thread is not None and self._thread.is_alive()
            ):
                raise DataJobError(
                    "SOURCE_CACHE_MAINTENANCE_WHILE_RUNNING",
                    "数据任务运行中禁止清理来源缓存文件，请等待当前任务结束后再操作。",
                    status=409,
                )
            self._cache_maintenance_op = "prune"
        try:
            return local_cache.prune_baostock_daily_cache(
                self.config,
                keep_recent_qfq_obs_count=keep_raw,
                prune_covered_raw3=prune_raw3,
                dry_run=False,
            )
        except local_cache.SourceCacheError as error:
            raise DataJobError(
                error.code,
                str(error),
                status=409 if "RUNNING" in error.code or "BUSY" in error.code else 400,
            ) from error
        finally:
            with self._lock:
                self._cache_maintenance_op = None

    def read_daily_schedule_status(
        self, *, now_dt: datetime | None = None
    ) -> dict[str, Any]:
        """只读读取盘后定时日更开关、触发时间与实时调度状态。"""
        from stock_a.application import daily_scheduler

        settings = daily_scheduler.read_daily_schedule_settings(self.config)
        pinned = getattr(self, "_pinned_research_cutoff", None)
        with self._daily_schedule_lock:
            rt = dict(self._daily_schedule_runtime)
            scheduler_running = (
                self._daily_scheduler_thread is not None
                and self._daily_scheduler_thread.is_alive()
            )
        last_triggered_job_id = rt.get("last_triggered_job_id")
        last_triggered_job_status: str | None = None
        if isinstance(last_triggered_job_id, str) and last_triggered_job_id:
            try:
                job_row = data_job_pg.read_job(
                    self.config,
                    job_id=UUID(last_triggered_job_id),
                    include_progress=False,
                )
                if isinstance(job_row, Mapping):
                    last_triggered_job_status = str(job_row.get("status") or "") or None
            except Exception:  # noqa: BLE001
                last_triggered_job_status = None
        next_trigger_at = (
            daily_scheduler.compute_next_trigger_at(
                trigger_time=settings["trigger_time"],
                now_dt=now_dt,
                last_handled_session=rt.get("last_handled_session"),
            )
            if settings["enabled"] and pinned is None
            else None
        )
        return {
            **settings,
            "cutoff_mode": "PINNED" if pinned is not None else "DYNAMIC",
            "execution_authorized": self.execution_authorized,
            "scheduler_running": scheduler_running,
            "effective_active": bool(
                settings["enabled"] and self.execution_authorized and pinned is None
            ),
            "next_trigger_at": next_trigger_at,
            "last_handled_session": rt.get("last_handled_session"),
            "last_triggered_session": rt.get("last_triggered_session"),
            "last_triggered_job_id": last_triggered_job_id,
            "last_triggered_job_status": last_triggered_job_status,
            "last_check_at": rt.get("last_check_at"),
            "last_trigger_at": rt.get("last_trigger_at"),
            "last_outcome": rt.get("last_outcome"),
            "last_message": rt.get("last_message"),
        }

    def update_daily_schedule_settings(self, body: Any) -> dict[str, Any]:
        """校验并持久化更新盘后定时日更开关与触发时间，同时唤醒调度器刷新。"""
        from stock_a.application import daily_scheduler

        if not isinstance(body, Mapping):
            raise DataJobError(
                "DAILY_SCHEDULE_REQUEST_INVALID",
                "定时日更设置请求必须是 JSON 对象。",
                status=400,
            )
        current = daily_scheduler.read_daily_schedule_settings(self.config)
        enabled = body.get("enabled", current["enabled"])
        trigger_time = body.get("trigger_time", current["trigger_time"])
        if type(enabled) is not bool:
            raise DataJobError(
                "DAILY_SCHEDULE_REQUEST_INVALID",
                "enabled 必须是布尔值。",
                status=400,
            )
        try:
            daily_scheduler.save_daily_schedule_settings(
                self.config,
                enabled=enabled,
                trigger_time=str(trigger_time) if trigger_time is not None else None,
            )
        except daily_scheduler.DailyScheduleError as error:
            raise DataJobError(error.code, str(error), status=400) from error
        with self._daily_schedule_lock:
            self._daily_schedule_runtime["last_deferred_monotonic"] = 0.0
            if not enabled:
                self._daily_schedule_runtime["last_outcome"] = "DISABLED"
                self._daily_schedule_runtime["last_message"] = (
                    "已由用户关闭定时自动日更。"
                )
            else:
                self._daily_schedule_runtime["last_outcome"] = "ARMED"
                self._daily_schedule_runtime["last_message"] = (
                    f"已开启定时自动日更（北京时间 {trigger_time}）。"
                )
        self._daily_scheduler_wake_event.set()
        return self.read_daily_schedule_status()

    def start_daily_scheduler(self) -> None:
        """随常驻服务启动盘后定时日更后台守护线程（幂等）。"""
        with self._daily_schedule_lock:
            if (
                self._daily_scheduler_thread is not None
                and self._daily_scheduler_thread.is_alive()
            ):
                return
            self._daily_scheduler_stop_event.clear()
            self._daily_scheduler_wake_event.clear()
            thread = threading.Thread(
                target=self._daily_scheduler_loop,
                name="stock-a-daily-scheduler",
                daemon=True,
            )
            self._daily_scheduler_thread = thread
            thread.start()

    def stop_daily_scheduler(self) -> None:
        """优雅停止盘后定时日更后台守护线程。"""
        self._daily_scheduler_stop_event.set()
        self._daily_scheduler_wake_event.set()
        thread = self._daily_scheduler_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=2.0)

    def _daily_scheduler_loop(self) -> None:
        while not self._daily_scheduler_stop_event.is_set():
            try:
                self._run_daily_schedule_tick()
            except Exception as error:  # noqa: BLE001
                with self._daily_schedule_lock:
                    self._daily_schedule_runtime["last_outcome"] = "CHECK_ERROR"
                    self._daily_schedule_runtime["last_message"] = (
                        f"定时日更检查异常：{type(error).__name__}: {error}"
                    )
            self._daily_scheduler_wake_event.wait(timeout=30.0)
            self._daily_scheduler_wake_event.clear()

    def _inspect_finished_daily_job_for_schedule(
        self, *, today_iso: str, sh_tz: Any
    ) -> dict[str, Any] | None:
        """复用现有 PG 任务状态与 error_code，核验当日归属的已结束 MANUAL_DAILY 任务。"""
        from stock_a.application.trading_day_resolver import (
            _is_baostock_risk_control_10001011,
        )

        def _date_iso(val: Any) -> str | None:
            if isinstance(val, datetime):
                dt = val if val.tzinfo is not None else val.replace(tzinfo=sh_tz)
                return dt.astimezone(sh_tz).date().isoformat()
            if isinstance(val, date):
                return val.isoformat()
            if isinstance(val, str) and val.strip():
                text = val.strip()
                if len(text) == 10:
                    return text
                try:
                    dt = datetime.fromisoformat(text)
                    dt = dt if dt.tzinfo is not None else dt.replace(tzinfo=sh_tz)
                    return dt.astimezone(sh_tz).date().isoformat()
                except ValueError:
                    return None
            return None

        def _ts_key(job: Mapping[str, Any]) -> str:
            for field in ("created_at", "started_at", "updated_at", "completed_at"):
                v = job.get(field)
                if isinstance(v, datetime):
                    dt = v if v.tzinfo is not None else v.replace(tzinfo=sh_tz)
                    return dt.astimezone(sh_tz).isoformat()
                if isinstance(v, str) and v.strip():
                    return v.strip()
            return ""

        def _belongs_to_today(job: Mapping[str, Any]) -> bool:
            if _date_iso(job.get("target_session")) == today_iso:
                return True
            if _date_iso(job.get("research_cutoff")) == today_iso:
                return True
            for field in ("completed_at", "updated_at", "started_at", "created_at"):
                if _date_iso(job.get(field)) == today_iso:
                    return True
            return False

        with self._daily_schedule_lock:
            tracked_id = self._daily_schedule_runtime.get("last_triggered_job_id")
            tracked_on = self._daily_schedule_runtime.get("last_triggered_on_date")

        tracked_job: dict[str, Any] | None = None
        if isinstance(tracked_id, str) and tracked_id and tracked_on == today_iso:
            try:
                row = data_job_pg.read_job(
                    self.config, job_id=UUID(tracked_id), include_progress=False
                )
                if isinstance(row, Mapping):
                    tracked_job = dict(row)
            except Exception:  # noqa: BLE001
                tracked_job = None

        latest_daily: dict[str, Any] | None = None
        try:
            row = data_job_pg.read_job(
                self.config, mode="MANUAL_DAILY", include_progress=False
            )
            if isinstance(row, Mapping) and _belongs_to_today(row):
                latest_daily = dict(row)
        except Exception:  # noqa: BLE001
            latest_daily = None

        candidate: dict[str, Any] | None = None
        if latest_daily is not None and tracked_job is not None:
            if str(latest_daily.get("job_id") or "") == str(
                tracked_job.get("job_id") or ""
            ):
                candidate = latest_daily
            elif _ts_key(latest_daily) >= _ts_key(tracked_job):
                candidate = latest_daily
            else:
                candidate = tracked_job
        elif latest_daily is not None:
            candidate = latest_daily
        elif tracked_job is not None:
            candidate = tracked_job

        if candidate is None:
            return None

        status = str(candidate.get("status") or "").upper()
        if not status or status == "RUNNING":
            return None
        job_id_str = str(candidate.get("job_id") or "") or None
        target_iso = _date_iso(candidate.get("target_session"))
        err_code = str(candidate.get("last_error_code") or "").upper()
        err_msg = str(candidate.get("last_error_message") or "")

        if status in {"COMPLETED", "NO_CHANGE", "ALREADY_COMPLETE"}:
            return {
                "category": (
                    "COMPLETED_TODAY"
                    if target_iso == today_iso
                    else "COMPLETED_PRIOR_SESSION"
                ),
                "job_id": job_id_str,
                "status": status,
                "target_session": target_iso,
                "error_code": err_code or None,
                "error_message": err_msg or None,
            }
        if _is_baostock_risk_control_10001011(err_code, err_msg):
            return {
                "category": "BLACKLIST_10001011",
                "job_id": job_id_str,
                "status": status,
                "target_session": target_iso,
                "error_code": "BAOSTOCK_IP_BLACKLIST_10001011",
                "error_message": err_msg
                or "BaoStock 触发风控黑名单限制（10001011），已立即长停保护。",
            }
        if err_code == "RETRY_CANCELLED_BY_USER" or status == "CANCELLED":
            return {
                "category": "USER_CANCELLED",
                "job_id": job_id_str,
                "status": status,
                "target_session": target_iso,
                "error_code": err_code or "RETRY_CANCELLED_BY_USER",
                "error_message": err_msg or "用户已取消等待自动续跑。",
            }
        if err_code == "BAOSTOCK_RETRY_EXHAUSTED" or "RETRY_EXHAUSTED" in err_code:
            return {
                "category": "RETRY_EXHAUSTED",
                "job_id": job_id_str,
                "status": status,
                "target_session": target_iso,
                "error_code": err_code or "BAOSTOCK_RETRY_EXHAUSTED",
                "error_message": err_msg or "自动断点续跑已达到重试上限并停止。",
            }
        # 服务重启导致的中断（INTERRUPTED / PROCESS_RESTARTED）属于可恢复断点，
        # 交回现有 plan/start 断点恢复机制从已核验单元继续执行，不得归为不可恢复错误。
        if status == "INTERRUPTED" and err_code in {"", "PROCESS_RESTARTED"}:
            return None
        # 上游变更、派生结果清理或部分单元待补齐造成的 INCOMPLETE（非显式阻断/合同致命错）
        # 应交由现役 plan 按实际业务完成水位与补缺计划判断，不得一律停止当日更新。
        if status == "INCOMPLETE" and not err_code.startswith(
            ("BLOCKED_", "NOT_AUTHORIZED", "DATA_JOB_")
        ):
            return None
        return {
            "category": "UNRECOVERABLE_ERROR",
            "job_id": job_id_str,
            "status": status,
            "target_session": target_iso,
            "error_code": err_code or status,
            "error_message": err_msg or f"日更任务以终态 {status} 停止。",
        }

    def _run_daily_schedule_tick(
        self, *, now_dt: datetime | None = None
    ) -> dict[str, Any]:
        """执行单次定时日更判定；纯时间与配置校验，满足条件时经权威 plan/start 启动。"""
        from zoneinfo import ZoneInfo
        import time as _time
        from stock_a.application import daily_scheduler
        from stock_a.application.trading_day_resolver import (
            _is_baostock_risk_control_10001011,
            record_baostock_risk_control_block,
        )

        sh_tz = ZoneInfo("Asia/Shanghai")
        now_sh = now_dt.astimezone(sh_tz) if now_dt is not None else datetime.now(sh_tz)
        now_iso = now_sh.isoformat()
        settings = daily_scheduler.read_daily_schedule_settings(self.config)
        if not settings["enabled"]:
            return {"action": "DISABLED"}
        pinned = getattr(self, "_pinned_research_cutoff", None)
        today = now_sh.date()
        today_iso = today.isoformat()
        if pinned is not None:
            with self._daily_schedule_lock:
                self._daily_schedule_runtime["last_check_at"] = now_iso
                self._daily_schedule_runtime["last_outcome"] = "DISABLED_PINNED_MODE"
                self._daily_schedule_runtime["last_message"] = (
                    f"服务处于历史锁定模式（research_cutoff={pinned.isoformat()}），已禁用自动定时日更。"
                )
            return {
                "action": "DISABLED_PINNED_MODE",
                "date": today_iso,
                "pinned_cutoff": pinned.isoformat(),
            }
        if not self.execution_authorized:
            with self._daily_schedule_lock:
                self._daily_schedule_runtime["last_check_at"] = now_iso
                self._daily_schedule_runtime["last_outcome"] = "BLOCKED_READ_ONLY"
                self._daily_schedule_runtime["last_message"] = (
                    "服务未开启写授权，定时开关已保存但暂不自动启动。"
                )
            return {"action": "BLOCKED_READ_ONLY"}

        if not daily_scheduler.is_official_trading_day(today):
            return {"action": "NON_TRADING_DAY", "date": today_iso}
        _, target_t = daily_scheduler.parse_trigger_time(settings["trigger_time"])
        if now_sh.time() < target_t:
            return {"action": "BEFORE_TRIGGER_TIME", "date": today_iso}

        now_mono = _time.monotonic()
        with self._daily_schedule_lock:
            if self._daily_schedule_runtime.get("last_handled_session") == today_iso:
                return {"action": "ALREADY_HANDLED", "date": today_iso}
            last_def = float(
                self._daily_schedule_runtime.get("last_deferred_monotonic") or 0.0
            )
            if last_def > 0.0 and (now_mono - last_def) < 300.0:
                return {"action": "DEFERRED_COOLDOWN", "date": today_iso}

        with self._lock:
            cache_maint_op = self._cache_maintenance_op
            thread_alive = self._thread is not None and self._thread.is_alive()
        if cache_maint_op is not None:
            with self._daily_schedule_lock:
                self._daily_schedule_runtime["last_check_at"] = now_iso
                self._daily_schedule_runtime["last_outcome"] = (
                    "SKIPPED_CACHE_MAINTENANCE"
                )
                self._daily_schedule_runtime["last_message"] = (
                    "当前正在执行来源缓存维护，跳过本次定时自动日更触发。"
                )
            return {"action": "SKIPPED_CACHE_MAINTENANCE", "date": today_iso}

        running_job = data_job_pg.read_running_job(self.config)
        if running_job is not None or thread_alive:
            with self._daily_schedule_lock:
                self._daily_schedule_runtime["last_check_at"] = now_iso
                self._daily_schedule_runtime["last_outcome"] = "SKIPPED_JOB_RUNNING"
                self._daily_schedule_runtime["last_message"] = (
                    "当前已有数据任务运行或等待重试，跳过本次定时触发。"
                )
            return {"action": "SKIPPED_JOB_RUNNING", "date": today_iso}

        finished = self._inspect_finished_daily_job_for_schedule(
            today_iso=today_iso, sh_tz=sh_tz
        )
        if finished is not None:
            cat = finished["category"]
            fin_job_id = finished.get("job_id")
            fin_err_code = finished.get("error_code")
            fin_err_msg = str(finished.get("error_message") or "")
            if cat == "COMPLETED_TODAY":
                with self._daily_schedule_lock:
                    self._daily_schedule_runtime["last_check_at"] = now_iso
                    self._daily_schedule_runtime["last_handled_session"] = today_iso
                    self._daily_schedule_runtime["last_triggered_job_id"] = fin_job_id
                    self._daily_schedule_runtime["last_outcome"] = "ALREADY_UP_TO_DATE"
                    self._daily_schedule_runtime["last_message"] = (
                        f"{today_iso} 全链日更任务已正常完成（{finished.get('status')}），本日不再重复启动。"
                    )
                return {
                    "action": "ALREADY_UP_TO_DATE",
                    "date": today_iso,
                    "job_id": fin_job_id,
                    "job_status": finished.get("status"),
                }
            if cat == "COMPLETED_PRIOR_SESSION":
                with self._daily_schedule_lock:
                    self._daily_schedule_runtime["last_triggered_job_id"] = None
                    self._daily_schedule_runtime["last_triggered_on_date"] = None
            elif cat == "BLACKLIST_10001011":
                record_baostock_risk_control_block(
                    now_shanghai=now_sh, error_message=fin_err_msg
                )
                reason = (
                    fin_err_msg
                    or "正式日更任务命中 BaoStock 风控黑名单（10001011），本日已暂停自动调度。"
                )
                with self._daily_schedule_lock:
                    self._daily_schedule_runtime["last_check_at"] = now_iso
                    self._daily_schedule_runtime["last_handled_session"] = today_iso
                    self._daily_schedule_runtime["last_triggered_job_id"] = fin_job_id
                    self._daily_schedule_runtime["last_outcome"] = (
                        "BLOCKED_RISK_CONTROL"
                    )
                    self._daily_schedule_runtime["last_message"] = reason
                return {
                    "action": "BLOCKED_RISK_CONTROL",
                    "date": today_iso,
                    "job_id": fin_job_id,
                    "error_code": "BAOSTOCK_IP_BLACKLIST_10001011",
                    "reason": reason,
                }
            elif cat == "USER_CANCELLED":
                reason = (
                    fin_err_msg
                    or "用户已手动取消当日日更自动续跑，调度器不再自动重启。"
                )
                with self._daily_schedule_lock:
                    self._daily_schedule_runtime["last_check_at"] = now_iso
                    self._daily_schedule_runtime["last_handled_session"] = today_iso
                    self._daily_schedule_runtime["last_triggered_job_id"] = fin_job_id
                    self._daily_schedule_runtime["last_outcome"] = (
                        "STOPPED_USER_CANCELLED"
                    )
                    self._daily_schedule_runtime["last_message"] = reason
                return {
                    "action": "STOPPED_USER_CANCELLED",
                    "date": today_iso,
                    "job_id": fin_job_id,
                    "error_code": fin_err_code,
                    "reason": reason,
                }
            elif cat == "RETRY_EXHAUSTED":
                reason = (
                    fin_err_msg
                    or "当日日更任务重试次数已耗尽并停止，调度器不再自动重启。"
                )
                with self._daily_schedule_lock:
                    self._daily_schedule_runtime["last_check_at"] = now_iso
                    self._daily_schedule_runtime["last_handled_session"] = today_iso
                    self._daily_schedule_runtime["last_triggered_job_id"] = fin_job_id
                    self._daily_schedule_runtime["last_outcome"] = (
                        "STOPPED_RETRY_EXHAUSTED"
                    )
                    self._daily_schedule_runtime["last_message"] = reason
                return {
                    "action": "STOPPED_RETRY_EXHAUSTED",
                    "date": today_iso,
                    "job_id": fin_job_id,
                    "error_code": fin_err_code,
                    "reason": reason,
                }
            else:
                reason = (
                    fin_err_msg
                    or f"当日日更任务因不可恢复错误停止（{finished.get('status')}/{fin_err_code}），调度器不再自动重启。"
                )
                with self._daily_schedule_lock:
                    self._daily_schedule_runtime["last_check_at"] = now_iso
                    self._daily_schedule_runtime["last_handled_session"] = today_iso
                    self._daily_schedule_runtime["last_triggered_job_id"] = fin_job_id
                    self._daily_schedule_runtime["last_outcome"] = (
                        "STOPPED_UNRECOVERABLE_ERROR"
                    )
                    self._daily_schedule_runtime["last_message"] = reason
                return {
                    "action": "STOPPED_UNRECOVERABLE_ERROR",
                    "date": today_iso,
                    "job_id": fin_job_id,
                    "job_status": finished.get("status"),
                    "error_code": fin_err_code,
                    "reason": reason,
                }

        plan = self.plan({"mode": "MANUAL_DAILY"})
        plan_status = str(plan.get("status") or "")
        scope_kind = str((plan.get("daily_scope_summary") or {}).get("kind") or "")
        plan_target = str(plan.get("target_session") or "")
        resolution = (
            plan.get("daily_cutoff_resolution")
            if isinstance(plan.get("daily_cutoff_resolution"), Mapping)
            else {}
        )
        source_ready_verified = bool(resolution.get("source_ready_verified"))
        target_is_today = bool(plan_target == today_iso)
        blocked_reason_str = str(resolution.get("blocked_reason") or "")
        is_blacklist_block = plan_status == "BLOCKED_RISK_CONTROL" or (
            resolution.get("auto_download_blocked") is True
            and _is_baostock_risk_control_10001011(
                blocked_reason_str, resolution.get("reason")
            )
        )

        if is_blacklist_block:
            reason = str(
                plan.get("reason")
                or resolution.get("reason")
                or "BaoStock 触发风控限制（10001011），已停止自动下载。"
            )
            record_baostock_risk_control_block(
                now_shanghai=now_sh, error_message=reason
            )
            with self._daily_schedule_lock:
                self._daily_schedule_runtime["last_check_at"] = now_iso
                self._daily_schedule_runtime["last_handled_session"] = today_iso
                self._daily_schedule_runtime["last_outcome"] = "BLOCKED_RISK_CONTROL"
                self._daily_schedule_runtime["last_message"] = reason
            return {
                "action": "BLOCKED_RISK_CONTROL",
                "date": today_iso,
                "error_code": "BAOSTOCK_IP_BLACKLIST_10001011",
                "reason": reason,
            }

        if (
            plan_status == "BLOCKED_NO_PROBE_SYMBOL"
            or resolution.get("auto_download_blocked") is True
        ):
            reason = str(
                plan.get("reason")
                or resolution.get("reason")
                or "缺少代表股真实来源就绪证据，已阻断自动下载。"
            )
            with self._daily_schedule_lock:
                self._daily_schedule_runtime["last_check_at"] = now_iso
                self._daily_schedule_runtime["last_deferred_monotonic"] = now_mono
                self._daily_schedule_runtime["last_outcome"] = "BLOCKED_NO_PROBE_SYMBOL"
                self._daily_schedule_runtime["last_message"] = reason
            return {
                "action": "BLOCKED_NO_PROBE_SYMBOL",
                "date": today_iso,
                "blocked_reason": blocked_reason_str or "PROBE_SYMBOL_UNRESOLVED",
                "reason": reason,
            }

        if plan_status == "WAITING_SOURCE_READY" or resolution.get(
            "waiting_for_source_ready"
        ):
            reason = str(
                plan.get("reason")
                or resolution.get("reason")
                or "BaoStock 来源尚未获得双坐标真实就绪证据。"
            )
            with self._daily_schedule_lock:
                self._daily_schedule_runtime["last_check_at"] = now_iso
                self._daily_schedule_runtime["last_deferred_monotonic"] = now_mono
                self._daily_schedule_runtime["last_outcome"] = "DEFERRED_NOT_READY"
                self._daily_schedule_runtime["last_message"] = (
                    f"{today_iso} 日更暂未就绪（{reason}），将在 5 分钟后再次检查。"
                )
            return {
                "action": "DEFERRED_NOT_READY",
                "date": today_iso,
                "reason": reason,
            }

        if plan.get("executable") is True:
            result = self.start({"mode": "MANUAL_DAILY"})
            accepted = bool(result.get("accepted"))
            start_status = str(result.get("status") or "")
            job_id_str = str(result.get("job_id") or "") or None
            completed_immediately = (
                start_status == "ALREADY_COMPLETE"
                or result.get("completed_from_verified_progress") is True
            )
            with self._daily_schedule_lock:
                self._daily_schedule_runtime["last_check_at"] = now_iso
                if (
                    accepted
                    and completed_immediately
                    and target_is_today
                    and source_ready_verified
                ):
                    self._daily_schedule_runtime["last_handled_session"] = today_iso
                    self._daily_schedule_runtime["last_triggered_session"] = today_iso
                    self._daily_schedule_runtime["last_triggered_on_date"] = today_iso
                    self._daily_schedule_runtime["last_triggered_job_id"] = job_id_str
                    self._daily_schedule_runtime["last_outcome"] = "ALREADY_UP_TO_DATE"
                    self._daily_schedule_runtime["last_message"] = (
                        f"{today_iso} 全链日更经 PG 任务核验已实际业务完成，无需重复执行。"
                    )
                elif accepted:
                    # 启动成功不等同于业务完成：不设置 last_handled_session，待后台任务在 PG 真实完成后再确认。
                    self._daily_schedule_runtime["last_triggered_session"] = (
                        plan_target or today_iso
                    )
                    self._daily_schedule_runtime["last_triggered_on_date"] = today_iso
                    self._daily_schedule_runtime["last_triggered_job_id"] = job_id_str
                    self._daily_schedule_runtime["last_trigger_at"] = now_iso
                    self._daily_schedule_runtime["last_deferred_monotonic"] = now_mono
                    self._daily_schedule_runtime["last_outcome"] = "TRIGGERED"
                    if target_is_today:
                        self._daily_schedule_runtime["last_message"] = (
                            f"已于 {now_sh.strftime('%H:%M:%S')} 自动启动 {today_iso} 全链日更任务（待后台执行并核验业务完成）。"
                        )
                    else:
                        self._daily_schedule_runtime["last_message"] = (
                            f"已于 {now_sh.strftime('%H:%M:%S')} 自动启动历史交易日 {plan_target} 补齐任务"
                            f"（今日 {today_iso} 尚未就绪，完成后将继续检查今日行情）。"
                        )
                else:
                    self._daily_schedule_runtime["last_deferred_monotonic"] = now_mono
                    self._daily_schedule_runtime["last_outcome"] = "START_REJECTED"
                    self._daily_schedule_runtime["last_message"] = (
                        "计划可运行但启动被拒绝，将在 5 分钟后重试检查。"
                    )
            if (
                accepted
                and completed_immediately
                and target_is_today
                and source_ready_verified
            ):
                return {
                    "action": "ALREADY_UP_TO_DATE",
                    "date": today_iso,
                    "target_session": plan_target,
                    "job_id": job_id_str,
                }
            return {
                "action": "TRIGGERED" if accepted else "START_REJECTED",
                "date": today_iso,
                "target_session": plan_target,
                "job_id": job_id_str,
            }

        if plan_status == "NO_CHANGE" or scope_kind == "NO_CHANGE":
            if target_is_today and source_ready_verified:
                with self._daily_schedule_lock:
                    self._daily_schedule_runtime["last_check_at"] = now_iso
                    self._daily_schedule_runtime["last_handled_session"] = today_iso
                    self._daily_schedule_runtime["last_outcome"] = "ALREADY_UP_TO_DATE"
                    self._daily_schedule_runtime["last_message"] = (
                        f"{today_iso} 数据经实测就绪且已完整无变化，本次无需重复启动。"
                    )
                return {
                    "action": "ALREADY_UP_TO_DATE",
                    "date": today_iso,
                    "target_session": plan_target,
                }
            reason = (
                f"当前探测目标仍为旧交易日 {plan_target}（该日虽已完整，但今日 {today_iso} 行情尚未就绪）"
                if plan_target and not target_is_today
                else f"今日 {today_iso} 尚未获得 BaoStock 来源真实就绪证据"
            )
            with self._daily_schedule_lock:
                self._daily_schedule_runtime["last_check_at"] = now_iso
                self._daily_schedule_runtime["last_deferred_monotonic"] = now_mono
                self._daily_schedule_runtime["last_outcome"] = "DEFERRED_NOT_READY"
                self._daily_schedule_runtime["last_message"] = (
                    f"{reason}，将在 5 分钟后继续检查。"
                )
            return {
                "action": "DEFERRED_NOT_READY",
                "date": today_iso,
                "target_session": plan_target,
                "reason": reason,
            }

        reason = str(
            plan.get("reason")
            or (plan.get("daily_scope_summary") or {}).get("reason")
            or plan_status
            or "暂未就绪"
        )
        with self._daily_schedule_lock:
            self._daily_schedule_runtime["last_check_at"] = now_iso
            self._daily_schedule_runtime["last_deferred_monotonic"] = now_mono
            self._daily_schedule_runtime["last_outcome"] = "DEFERRED_NOT_READY"
            self._daily_schedule_runtime["last_message"] = (
                f"{today_iso} 日更暂未就绪（{reason}），将在 5 分钟后再次检查。"
            )
        return {"action": "DEFERRED_NOT_READY", "date": today_iso, "reason": reason}

    def _set_live_progress(self, job_id: UUID, patch: Mapping[str, Any]) -> None:
        from datetime import datetime, timezone

        key = str(job_id)
        with self._live_progress_lock:
            current = dict(self._live_progress.get(key, {}))
            current.update(patch)
            current["updated_at"] = datetime.now(timezone.utc).isoformat()
            self._live_progress[key] = current

    def _clear_live_progress(self, job_id: UUID) -> None:
        key = str(job_id)
        with self._live_progress_lock:
            tracker = self._job_trackers.pop(key, None)
            if tracker is not None:
                self._finished_cache_stats[key] = tracker.snapshot()
                if len(self._finished_cache_stats) > 32:
                    oldest = next(iter(self._finished_cache_stats))
                    self._finished_cache_stats.pop(oldest, None)
            self._live_progress.pop(key, None)

    def _get_live_progress(self, job_id: UUID) -> dict[str, Any] | None:
        key = str(job_id)
        with self._live_progress_lock:
            item = self._live_progress.get(key)
            tracker = self._job_trackers.get(key)
            finished_stats = self._finished_cache_stats.get(key)
        if isinstance(item, Mapping):
            merged = dict(item)
            if tracker is not None:
                merged["source_cache_stats"] = tracker.snapshot()
            quota = self._safe_quota_status()
            if isinstance(quota, Mapping):
                merged["baostock_quota"] = {
                    "quota_date": quota.get("quota_date"),
                    "daily_limit": quota.get("daily_limit"),
                    "used_calls": quota.get("used_calls"),
                    "remaining_calls": quota.get("remaining_calls"),
                }
            return merged
        if finished_stats is not None:
            return {"phase": "FINISHED", "source_cache_stats": dict(finished_stats)}
        return None

    def _resolve_daily_cutoff_info(
        self,
        *,
        enable_probe: bool = False,
        force_probe: bool = False,
    ) -> dict[str, Any]:
        """解析自动日更有效截止日：
        - 常驻动态模式（未锁定 research_cutoff）：结合北京时间 18:30 门槛与代表股双坐标探测；
        - 显式锁定模式：若锁定日覆盖上海当日且早于 18:30，退回前一个交易日。
        """
        from stock_a.application.trading_day_resolver import (
            BAOSTOCK_READY_HOUR,
            BAOSTOCK_READY_MINUTE,
            BAOSTOCK_READY_TIME_TEXT,
            resolve_effective_daily_session,
        )

        pinned = getattr(self, "_pinned_research_cutoff", None)
        if pinned is None:
            return resolve_effective_daily_session(
                config=self.config,
                pinned_cutoff=None,
                enable_probe=enable_probe,
                force_probe=force_probe,
            )
        now_sh = _current_shanghai_datetime()
        today_sh = now_sh.date()
        effective = pinned
        adjusted = False
        reason = f"服务以显式锁定截止日 {pinned.isoformat()} 运行。"
        if pinned >= today_sh and (now_sh.hour, now_sh.minute) < (
            BAOSTOCK_READY_HOUR,
            BAOSTOCK_READY_MINUTE,
        ):
            effective = min(pinned, today_sh - timedelta(days=1))
            adjusted = effective < pinned
            reason = (
                f"当前早于 BaoStock 盘后缓冲门槛 {BAOSTOCK_READY_TIME_TEXT}，"
                f"目标日已自动对齐至 {effective.isoformat()}。"
            )
        return {
            "cutoff_mode": "PINNED",
            "effective_session": effective,
            "effective_session_iso": effective.isoformat(),
            "clock_session_iso": effective.isoformat(),
            "probe_session_iso": None,
            "resolution_source": "PINNED_CUTOFF",
            "ready_time_threshold": BAOSTOCK_READY_TIME_TEXT,
            "intraday_cutoff_adjusted": adjusted,
            "probe": None,
            "reason": reason,
        }

    def _effective_daily_cutoff(
        self,
        *,
        enable_probe: bool = False,
        force_probe: bool = False,
    ) -> date:
        """自动日更有效截止日。"""
        info = self._resolve_daily_cutoff_info(
            enable_probe=enable_probe, force_probe=force_probe
        )
        return info["effective_session"]

    def _coverage(
        self, *, cutoff: date | None = None, fast_plan_mode: bool = False
    ) -> dict[str, Any]:
        return data_job_pg.read_raw_coverage(
            self.config,
            cutoff=cutoff or self.research_cutoff,
            fast_plan_mode=fast_plan_mode,
        )

    @staticmethod
    def _contiguous_coverage(
        official_sessions: Sequence[date],
        completed_set: set[str],
        *,
        anchor_start: date | None,
        target: date,
    ) -> dict[str, Any]:
        eligible = [d for d in official_sessions if d <= target]
        if anchor_start is None or not eligible:
            return {
                "initialized": False,
                "anchor_start": None,
                "contiguous_through": None,
                "covered_count": len(completed_set),
                "expected_count": 0,
                "missing_sessions": [],
                "internal_gap_sessions": [],
                "tail_missing_sessions": [],
            }
        expected = [d for d in eligible if anchor_start <= d <= target]
        contiguous_through: str | None = None
        missing: list[str] = []
        hit_gap = False
        for d in expected:
            iso = d.isoformat()
            if iso in completed_set:
                if not hit_gap:
                    contiguous_through = iso
            else:
                hit_gap = True
                missing.append(iso)
        latest_complete_idx = -1
        for idx, d in enumerate(expected):
            if d.isoformat() in completed_set:
                latest_complete_idx = idx
        internal_gaps = [
            expected[idx].isoformat()
            for idx in range(0, max(0, latest_complete_idx))
            if expected[idx].isoformat() not in completed_set
        ]
        tail_missing = [
            expected[idx].isoformat()
            for idx in range(latest_complete_idx + 1, len(expected))
            if expected[idx].isoformat() not in completed_set
        ]
        return {
            "initialized": True,
            "anchor_start": anchor_start.isoformat(),
            "contiguous_through": contiguous_through,
            "covered_count": sum(1 for d in expected if d.isoformat() in completed_set),
            "expected_count": len(expected),
            "missing_sessions": missing,
            "internal_gap_sessions": internal_gaps,
            "tail_missing_sessions": tail_missing,
        }

    def _compute_auto_daily_scope(
        self,
        *,
        coverage: Mapping[str, Any],
        official_sessions: Sequence[date],
        target: date,
        cutoff: date | None = None,
    ) -> dict[str, Any]:
        return compute_auto_daily_scope(
            self,
            coverage=coverage,
            official_sessions=official_sessions,
            target=target,
            cutoff=cutoff,
        )

    def clear_capabilities_cache(self) -> None:
        """进程级 capabilities/plan 缓存已由台账替代并移除，保留无副作用兼容入口。"""
        return None

    def _clear_all_process_caches(self) -> None:
        data_job_pg.clear_raw_coverage_caches()

    def capabilities(self) -> dict[str, Any]:
        with data_job_pg.readonly_watermark_cache(self.config):
            return self._capabilities_impl()

    def _capabilities_impl(self) -> dict[str, Any]:
        coverage = self._coverage(fast_plan_mode=True)
        source_policy = self.config.get("source_policy", {})
        primary_policy = (
            source_policy.get("baostock_primary", {})
            if isinstance(source_policy, Mapping)
            else {}
        )
        primary_budget = (
            primary_policy.get("request_budget", {})
            if isinstance(primary_policy, Mapping)
            else {}
        )
        configured_history_limit = (
            primary_budget.get("max_history_session_count")
            if isinstance(primary_budget, Mapping)
            else None
        )
        history_session_limit = (
            configured_history_limit
            if type(configured_history_limit) is int
            and 1 <= configured_history_limit <= _MAX_PRICE_HISTORY_SESSIONS
            else None
        )
        recent_all = data_job_pg.read_recent_jobs(self.config, limit=8)
        recent_init = data_job_pg.read_recent_jobs(
            self.config, limit=8, mode="INITIALIZE"
        )
        recent_daily = data_job_pg.read_recent_jobs(
            self.config, limit=8, mode="MANUAL_DAILY"
        )
        running_job = data_job_pg.read_running_job(self.config)
        from stock_a.application.source_sector_pulse import (
            resolve_source_sector_snapshot_pair,
        )

        sector_pair = resolve_source_sector_snapshot_pair(self.config)
        daily_cutoff = self._effective_daily_cutoff()
        daily_coverage = (
            coverage
            if daily_cutoff == self.research_cutoff
            else self._coverage(cutoff=daily_cutoff, fast_plan_mode=True)
        )
        try:
            _calendar_id, _calendar_revision, all_sessions = _load_official_sessions(
                daily_cutoff
            )
            eligible_sessions = [item for item in all_sessions if item <= daily_cutoff]
            target_sessions = [item.isoformat() for item in eligible_sessions]
        except DataJobError:
            eligible_sessions = []
            target_sessions = list(daily_coverage.get("closed_sessions", ()))

        daily_scope_preview = (
            self._compute_auto_daily_scope(
                coverage=daily_coverage,
                official_sessions=eligible_sessions,
                target=eligible_sessions[-1],
                cutoff=daily_cutoff,
            )
            if eligible_sessions
            else {"kind": "NOT_INITIALIZED", "reason": "官方日历不可用。"}
        )
        if isinstance(daily_scope_preview, dict):
            daily_scope_preview.pop("_plan_reuse", None)
        modules = []
        sector_source_can_be_planned = True
        for code, (layer, label, implemented, available) in _MODULES.items():
            reason = None
            if (
                code in {"SECTOR_PULSE", "SECTOR_TRANSITION"}
                and sector_pair.get("status") != "AVAILABLE"
            ):
                reason = (
                    "PG当前没有已配对快照；在本次任务中选择行业/GN成员来源后，"
                    "可先生成同次快照再计算。"
                    if sector_source_can_be_planned
                    else sector_pair.get("reason_code") or "行业与概念快照对不可用。"
                )
            cleanup_allowed = _MODULES[code][0] != "SOURCE"
            modules.append(
                {
                    "code": code,
                    "label": label,
                    "layer": layer,
                    "implemented": implemented,
                    "available": available,
                    "reason": reason,
                    "cleanup_allowed": cleanup_allowed,
                    "direct_downstream_modules": list(
                        _MODULE_DIRECT_DOWNSTREAM.get(code, ())
                    ),
                    "transitive_downstream_modules": list(
                        resolve_downstream_modules([code])
                    ),
                    "default_selected": (
                        code in _ALL_SOURCE_MODULES if layer == "SOURCE" else True
                    ),
                    "default_output_session_count": 5,
                }
            )
        return {
            "status": "AVAILABLE",
            "execution_authorized": self.execution_authorized,
            "execution_reason": None
            if self.execution_authorized
            else "BLOCKED_NOT_AUTHORIZED",
            "research_cutoff": self.research_cutoff.isoformat(),
            "effective_daily_cutoff": daily_cutoff.isoformat(),
            "intraday_cutoff_adjusted": daily_cutoff < self.research_cutoff,
            "raw_coverage": coverage,
            "coverage_summary": {
                "target_session": target_sessions[-1] if target_sessions else None,
                "base_coverage": daily_scope_preview.get("base_coverage"),
                "business_coverage": daily_scope_preview.get("business_coverage"),
                "daily_kind": daily_scope_preview.get("kind"),
                "missing_base_sessions": daily_scope_preview.get(
                    "baostock_price_sessions", []
                ),
                "missing_business_sessions": daily_scope_preview.get(
                    "missing_business_sessions", []
                ),
                "internal_gap_sessions": daily_scope_preview.get(
                    "internal_gap_sessions", []
                ),
                "mature_followup_sessions": daily_scope_preview.get(
                    "mature_followup_sessions", []
                ),
            },
            "default_initialize_counts": {
                "base_sessions": 200,
                "business_sessions": 5,
            },
            "stage_labels": dict(_STAGE_LABELS),
            "history_session_count_required_for_initialize": False,
            "history_session_count_limits": {
                "minimum": 0,
                "maximum": history_session_limit,
            },
            "baostock_primary_policy": {
                key: primary_budget.get(key)
                for key in (
                    "max_login_batches",
                    "max_api_calls_per_batch",
                    "query_timeout_seconds",
                    "max_history_session_count",
                    "max_identity_total_seconds",
                    "max_retry_attempts",
                    "retry_backoff_seconds",
                )
            }
            if isinstance(primary_budget, Mapping)
            else {},
            "current_profile_history_session_count": coverage.get(
                "current_profile_history_session_count"
            ),
            "core_max_actual_lookback": CORE_MAX_ACTUAL_LOOKBACK,
            "modules": modules,
            "available_target_sessions": target_sessions,
            "sector_snapshot_pair": sector_pair,
            "running_job": running_job,
            "source_cache": self.read_source_cache_settings(),
            "baostock_quota": self._safe_quota_status(),
            "cutoff_mode": (
                "PINNED"
                if getattr(self, "_pinned_research_cutoff", None) is not None
                else "DYNAMIC"
            ),
            "daily_cutoff_resolution": {
                k: v
                for k, v in self._resolve_daily_cutoff_info(enable_probe=False).items()
                if k != "effective_session"
            },
            "latest_job": recent_all[0] if recent_all else None,
            "latest_initialize_job": recent_init[0] if recent_init else None,
            "latest_daily_job": recent_daily[0] if recent_daily else None,
            "recent_jobs": recent_all,
            "recent_initialize_jobs": recent_init,
            "recent_daily_jobs": recent_daily,
            "source_request_performed": False,
            "database_write_attempted": False,
        }

    def plan(self, body: Any) -> dict[str, Any]:
        import time as _plan_outer_time

        _t_req_start = _plan_outer_time.perf_counter()
        with data_job_pg.readonly_watermark_cache(self.config):
            payload = self._plan_impl(body)
        total_ms = round((_plan_outer_time.perf_counter() - _t_req_start) * 1000.0, 2)
        inner_timing = payload.get("plan_timing")
        if isinstance(inner_timing, Mapping):
            probe_performed = bool(inner_timing.get("source_probe_performed"))
            probe_ms = (
                round(float(inner_timing.get("source_probe_elapsed_ms") or 0.0), 2)
                if probe_performed
                else 0.0
            )
        else:
            probe_performed = False
            probe_ms = 0.0
        payload["plan_timing"] = {
            "total_elapsed_ms": total_ms,
            "pg_plan_elapsed_ms": round(max(0.0, total_ms - probe_ms), 2),
            "cache_check_elapsed_ms": 0.0,
            "source_probe_elapsed_ms": probe_ms,
            "source_probe_performed": probe_performed,
            "plan_cache_hit": False,
        }
        return payload

    def _plan_impl(self, body: Any, *, for_execution: bool = False) -> dict[str, Any]:
        import time as _plan_time

        _t_plan_start = _plan_time.perf_counter()
        request = _request_fields(body)
        is_auto_daily = bool(
            request.get("simplified_daily") and request["target_session"] is None
        )
        force_probe = bool(
            isinstance(body, Mapping) and body.get("force_probe") is True
        )
        _probe_enabled = bool(
            is_auto_daily
            and (for_execution or force_probe)
            and getattr(self, "_pinned_research_cutoff", None) is None
            and self.execution_authorized
        )
        _t_probe_start = _plan_time.perf_counter()
        daily_cutoff_info = (
            self._resolve_daily_cutoff_info(
                enable_probe=_probe_enabled,
                force_probe=force_probe,
            )
            if is_auto_daily
            else self._resolve_daily_cutoff_info(enable_probe=False)
        )
        _probe_raw_elapsed_ms = round(
            (_plan_time.perf_counter() - _t_probe_start) * 1000.0, 2
        )
        _probe_payload = (
            daily_cutoff_info.get("probe")
            if isinstance(daily_cutoff_info, Mapping)
            else None
        )
        _source_probe_performed = bool(
            _probe_enabled
            and daily_cutoff_info.get("resolution_source") != "PINNED_CUTOFF"
            and isinstance(_probe_payload, Mapping)
            and _probe_payload.get("cached") is not True
        )
        _probe_elapsed_ms = _probe_raw_elapsed_ms if _source_probe_performed else 0.0
        plan_cutoff = (
            daily_cutoff_info["effective_session"]
            if is_auto_daily
            else self.research_cutoff
        )
        cutoff_resolution_out = {
            k: v for k, v in daily_cutoff_info.items() if k != "effective_session"
        }
        cutoff_resolution_out["probe_elapsed_ms"] = _probe_elapsed_ms
        cutoff_resolution_out["probe_performed_in_request"] = _source_probe_performed

        # 提前短路：外部来源风控黑名单或来源未就绪时立即返回，禁止先执行大规模历史研究检查。
        if is_auto_daily and daily_cutoff_info.get("auto_download_blocked") is True:
            from stock_a.application.trading_day_resolver import (
                _is_baostock_risk_control_10001011,
            )

            blocked_reason = str(
                daily_cutoff_info.get("blocked_reason") or "AUTO_DOWNLOAD_BLOCKED"
            )
            reason_text = str(daily_cutoff_info.get("reason") or "")
            is_risk_control = _is_baostock_risk_control_10001011(
                blocked_reason, reason_text
            )
            total_ms = round((_plan_time.perf_counter() - _t_plan_start) * 1000.0, 2)
            return {
                "mode": request["mode"],
                "operation": request["operation"],
                "initialization_mode": request["initialization_mode"],
                "daily_mode": request["daily_mode"],
                "target_session": plan_cutoff.isoformat(),
                "research_cutoff": plan_cutoff.isoformat(),
                "executable": False,
                "status": (
                    "BLOCKED_RISK_CONTROL"
                    if is_risk_control
                    else "BLOCKED_NO_PROBE_SYMBOL"
                ),
                "reason": reason_text
                or (
                    "BaoStock 触发风控限制（10001011），已停止自动下载。"
                    if is_risk_control
                    else "尚未获得代表股真实来源就绪证据，已阻断自动下载。"
                ),
                "blocked_reasons": [blocked_reason],
                "daily_cutoff_resolution": cutoff_resolution_out,
                "plan_timing": {
                    "total_elapsed_ms": total_ms,
                    "source_probe_elapsed_ms": _probe_elapsed_ms,
                    "source_probe_performed": _source_probe_performed,
                    "pg_plan_elapsed_ms": round(
                        max(0.0, total_ms - _probe_elapsed_ms), 2
                    ),
                },
                "selected_modules": request["selected_modules"],
                "source_modules": request["source_modules"],
                "base_modules": request["base_modules"],
                "research_modules": request["research_modules"],
                "stage_units": [],
                "planned_unit_count": 0,
                "planned_stage_summary": [],
                "source_io_attempted": False,
                "database_write_attempted": False,
            }
        if is_auto_daily and daily_cutoff_info.get("waiting_for_source_ready") is True:
            total_ms = round((_plan_time.perf_counter() - _t_plan_start) * 1000.0, 2)
            return {
                "mode": request["mode"],
                "operation": request["operation"],
                "initialization_mode": request["initialization_mode"],
                "daily_mode": request["daily_mode"],
                "target_session": plan_cutoff.isoformat(),
                "research_cutoff": plan_cutoff.isoformat(),
                "executable": False,
                "status": "WAITING_SOURCE_READY",
                "reason": str(
                    daily_cutoff_info.get("reason")
                    or "尚未获得 BaoStock 双坐标真实就绪证据，请等待来源就绪后再执行日更。"
                ),
                "blocked_reasons": [
                    str(
                        daily_cutoff_info.get("blocked_reason")
                        or "BAOSTOCK_SOURCE_NOT_READY_UNVERIFIED"
                    )
                ],
                "daily_cutoff_resolution": cutoff_resolution_out,
                "plan_timing": {
                    "total_elapsed_ms": total_ms,
                    "source_probe_elapsed_ms": _probe_elapsed_ms,
                    "source_probe_performed": _source_probe_performed,
                    "pg_plan_elapsed_ms": round(
                        max(0.0, total_ms - _probe_elapsed_ms), 2
                    ),
                },
                "selected_modules": request["selected_modules"],
                "source_modules": request["source_modules"],
                "base_modules": request["base_modules"],
                "research_modules": request["research_modules"],
                "stage_units": [],
                "planned_unit_count": 0,
                "planned_stage_summary": [],
                "source_io_attempted": False,
                "database_write_attempted": False,
            }

        reset_preflight_required = (
            request["mode"] == "INITIALIZE"
            and request["initialization_mode"] == "RESET_ALL_BUSINESS_FACTS"
        )
        use_fast_plan = (
            not for_execution
            and not reset_preflight_required
            and request["operation"] not in _CLEANUP_OPERATIONS
        )
        coverage = self._coverage(cutoff=plan_cutoff, fast_plan_mode=use_fast_plan)
        _, _, _all_sess = _load_official_sessions(plan_cutoff)
        _eligible_through_cutoff = tuple(s for s in _all_sess if s <= plan_cutoff)
        auto_daily_scope: dict[str, Any] | None = None
        plan_reuse: dict[str, Any] | None = None
        if is_auto_daily and _eligible_through_cutoff:
            auto_daily_scope = self._compute_auto_daily_scope(
                coverage=coverage,
                official_sessions=_eligible_through_cutoff,
                target=_eligible_through_cutoff[-1],
                cutoff=plan_cutoff,
            )
            if isinstance(auto_daily_scope, dict):
                plan_reuse = auto_daily_scope.pop("_plan_reuse", None)
        sector_pair = {"status": "NOT_REQUESTED", "snapshot_ids": None}
        if {
            "SECTOR_PULSE",
            "SECTOR_TRANSITION",
            "SECTOR_FOLLOWUP",
            "R03_SECTOR_NATIVE",
            "R03_SECTOR_ROTATION",
            "R03_SECTOR_OVERLAP",
            "R03_SECTOR_LOO",
            "FOCUS_FORMAL",
        } & set(request["selected_modules"]):
            from stock_a.application.source_sector_pulse import (
                resolve_source_sector_snapshot_pair,
                resolve_source_sector_snapshot_pairs_by_session,
            )

            sector_pair = resolve_source_sector_snapshot_pair(self.config)
            if sector_pair.get("status") == "AVAILABLE" and _eligible_through_cutoff:
                needed_span = max(
                    30,
                    int(request.get("history_session_count") or 0),
                    int(request.get("business_output_session_count") or 0),
                    int(coverage.get("stored_session_count") or 0),
                    max(
                        (
                            int(v)
                            for v in (
                                request.get("module_output_session_counts") or {}
                            ).values()
                            if isinstance(v, int)
                        ),
                        default=0,
                    ),
                )
                if isinstance(auto_daily_scope, Mapping):
                    biz_cov = auto_daily_scope.get("business_coverage")
                    if isinstance(biz_cov, Mapping) and biz_cov.get("expected_count"):
                        needed_span = max(
                            needed_span, int(biz_cov["expected_count"]) + 5
                        )
                _needed_sess = recent_official_sessions(
                    _eligible_through_cutoff,
                    through=_eligible_through_cutoff[-1],
                    count=min(len(_eligible_through_cutoff), needed_span),
                )
                sector_pair = {
                    **sector_pair,
                    "snapshot_ids_by_session": resolve_source_sector_snapshot_pairs_by_session(
                        self.config, _needed_sess
                    ),
                }
        forward_path_seed_availability: dict[str, bool] = {}
        fundamental_policy = self.config.get("fundamental_source")
        plan = build_data_job_plan(
            body,
            cutoff=plan_cutoff,
            raw_coverage=coverage,
            execution_authorized=self.execution_authorized,
            sector_pair=sector_pair,
            _forward_path_seed_availability_out=forward_path_seed_availability,
            auto_daily_scope=auto_daily_scope,
            specialty_ready=has_applied_migration(self.config, 127),
            fundamental_source_authorized=(
                has_applied_migration(self.config, 127)
                and isinstance(fundamental_policy, Mapping)
                and fundamental_policy.get("network_authorized") is True
            ),
            valuation_source_authorized=(
                has_applied_migration(self.config, 120)
                and isinstance(fundamental_policy, Mapping)
                and fundamental_policy.get("valuation_network_authorized") is True
            ),
        )
        _restore_persisted_dynamic_historical_r03_snapshot_bindings(self.config, plan)
        if plan_cutoff < self.research_cutoff or daily_cutoff_info.get(
            "intraday_cutoff_adjusted"
        ):
            plan["intraday_cutoff_adjusted"] = True
            plan["configured_research_cutoff"] = self.research_cutoff.isoformat()
        plan["daily_cutoff_resolution"] = cutoff_resolution_out
        if plan.get("status") in {
            "NOT_INITIALIZED",
            "NO_CHANGE",
            "BLOCKED_INPUT_UNAVAILABLE",
        } and request.get("simplified_daily"):
            total_ms = round((_plan_time.perf_counter() - _t_plan_start) * 1000.0, 2)
            plan["plan_timing"] = {
                "total_elapsed_ms": total_ms,
                "source_probe_elapsed_ms": _probe_elapsed_ms,
                "source_probe_performed": _source_probe_performed,
                "pg_plan_elapsed_ms": round(max(0.0, total_ms - _probe_elapsed_ms), 2),
            }
            plan["selected_modules"] = request["selected_modules"]
            plan["source_modules"] = request["source_modules"]
            plan["base_modules"] = request["base_modules"]
            plan["research_modules"] = request["research_modules"]
            plan["operation"] = request["operation"]
            plan["daily_mode"] = request["daily_mode"]
            plan["source_io_attempted"] = False
            plan["database_write_attempted"] = False
            return plan
        source_policy = self.config.get("source_policy", {})
        primary_policy = (
            source_policy.get("baostock_primary", {})
            if isinstance(source_policy, Mapping)
            else {}
        )
        primary_budget = (
            primary_policy.get("request_budget", {})
            if isinstance(primary_policy, Mapping)
            else {}
        )
        if "BAOSTOCK_PRICES" in request["source_modules"]:
            required_policy_keys = (
                "max_login_batches",
                "max_api_calls_per_batch",
                "query_timeout_seconds",
                "max_history_session_count",
                "max_identity_total_seconds",
                "max_retry_attempts",
                "retry_backoff_seconds",
            )
            policy_valid = (
                isinstance(primary_budget, Mapping)
                and all(key in primary_budget for key in required_policy_keys)
                and type(primary_budget.get("max_login_batches")) is int
                and 1 <= primary_budget["max_login_batches"] <= 10000
                and type(primary_budget.get("max_api_calls_per_batch")) is int
                and 1 <= primary_budget["max_api_calls_per_batch"] <= 100
                and type(primary_budget.get("max_history_session_count")) is int
                and 1 <= primary_budget["max_history_session_count"] <= 250
                and type(primary_budget.get("max_retry_attempts")) is int
                and 0 <= primary_budget["max_retry_attempts"] <= 3
                and isinstance(
                    primary_budget.get("query_timeout_seconds"), (int, float)
                )
                and not isinstance(primary_budget.get("query_timeout_seconds"), bool)
                and 0.2 <= primary_budget["query_timeout_seconds"] <= 30
                and isinstance(
                    primary_budget.get("max_identity_total_seconds"), (int, float)
                )
                and not isinstance(
                    primary_budget.get("max_identity_total_seconds"), bool
                )
                and 0.5 <= primary_budget["max_identity_total_seconds"] <= 120
                and isinstance(
                    primary_budget.get("retry_backoff_seconds"), (int, float)
                )
                and not isinstance(primary_budget.get("retry_backoff_seconds"), bool)
                and 0 <= primary_budget["retry_backoff_seconds"] <= 60
            )
            policy_values = (
                {key: primary_budget.get(key) for key in required_policy_keys}
                if policy_valid
                else {}
            )
            universe_preview = coverage.get("baostock_universe_preview")
            symbol_count = (
                universe_preview.get("symbol_count")
                if isinstance(universe_preview, Mapping)
                else None
            )
            required_capture_pairs = {
                (session, coordinate)
                for session in plan.get("raw_history_sessions", ())
                for coordinate in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED")
            }
            capture_inputs = [
                item
                for item in plan.get("price_capture_inputs", ())
                if isinstance(item, Mapping)
            ]
            existing_capture_pairs = {
                (item.get("session_date"), item.get("price_coordinate"))
                for item in capture_inputs
            }
            existing_capture_ids = {
                item.get("source_capture_id")
                for item in capture_inputs
                if type(item.get("source_capture_id")) is int
                and item.get("source_capture_id") > 0
            }
            capture_reuse_ready = (
                not reset_preflight_required
                and plan.get("price_capture_reader_status") == "AVAILABLE"
                and bool(required_capture_pairs)
                and required_capture_pairs.issubset(existing_capture_pairs)
                and len(existing_capture_ids) == 1
            )
            budget_plan: dict[str, Any] = {
                "status": (
                    "PREFLIGHT_AT_EXECUTION"
                    if reset_preflight_required
                    else "READY_CAPTURE_REUSE"
                    if capture_reuse_ready
                    else "WAITING_FOR_SOURCE_UNIVERSE_READER"
                ),
                "api_calls_per_symbol_coordinate": 1,
                "coordinates": ["RAW_UNADJUSTED", "FORWARD_ADJUSTED"],
                "target_sessions": plan.get("baostock_price_output_sessions", []),
                "source_capture_inputs": plan.get("price_capture_inputs", []),
                "symbol_count": None,
                "identity_login_batches": 1,
                "identity_api_calls": 2,
                "planned_api_calls_total": None,
                "required_initial_login_batches": None,
                "configured": policy_values,
                "source_reader_status": coverage.get(
                    "baostock_universe_reader_status", "WAITING_FOR_SOURCE_READER"
                ),
                "network_requests_performed": False,
                "dynamic_universe_resolved_during": (
                    "RESET_SOURCE_PREFLIGHT_BEFORE_CLEAR"
                    if reset_preflight_required
                    else None
                ),
                "source_preflight_required_before_clear": reset_preflight_required,
            }
            if reset_preflight_required and policy_valid:
                budget_plan["status"] = "PREFLIGHT_AT_EXECUTION"
                if type(symbol_count) is int and symbol_count > 0:
                    max_api = int(primary_budget["max_api_calls_per_batch"])
                    budget_plan["estimated_symbol_count"] = symbol_count
                    budget_plan["estimated_price_api_calls"] = 2 * symbol_count
                    budget_plan["estimated_initial_login_batches"] = 1 + 2 * (
                        (symbol_count + max_api - 1) // max_api
                    )
            elif policy_valid and capture_reuse_ready:
                budget_plan.update(
                    {
                        "status": "READY_CAPTURE_REUSE",
                        "symbol_count": len(
                            {
                                str(item.get("source_symbol"))
                                for item in capture_inputs
                                if isinstance(item.get("source_symbol"), str)
                            }
                        )
                        or None,
                        "identity_login_batches": 0,
                        "identity_api_calls": 0,
                        "price_login_batches": 0,
                        "price_api_calls": 0,
                        "planned_api_calls_total": 0,
                        "required_initial_login_batches": 0,
                        "capture_reused": True,
                        "network_requests_performed": False,
                    }
                )
            elif policy_valid and type(symbol_count) is int and symbol_count > 0:
                max_api = int(primary_budget["max_api_calls_per_batch"])
                max_logins = int(primary_budget["max_login_batches"])
                identity_login_batches = 1
                identity_api_calls = 2
                price_login_batches = 2 * ((symbol_count + max_api - 1) // max_api)
                required_batches = identity_login_batches + price_login_batches
                price_api_calls = 2 * symbol_count
                planned_calls = identity_api_calls + price_api_calls
                budget_plan.update(
                    {
                        "status": (
                            "READY"
                            if required_batches <= max_logins
                            and planned_calls <= max_logins * max_api
                            else "BLOCKED_BUDGET"
                        ),
                        "symbol_count": symbol_count,
                        "identity_login_batches": identity_login_batches,
                        "identity_api_calls": identity_api_calls,
                        "price_login_batches": price_login_batches,
                        "price_api_calls": price_api_calls,
                        "planned_api_calls_total": planned_calls,
                        "required_initial_login_batches": required_batches,
                        "max_api_calls_per_batch": max_api,
                        "max_login_batches": max_logins,
                        "max_identity_total_seconds": primary_budget[
                            "max_identity_total_seconds"
                        ],
                        "max_retry_attempts": primary_budget["max_retry_attempts"],
                        "retry_backoff_seconds": primary_budget[
                            "retry_backoff_seconds"
                        ],
                    }
                )
            elif policy_valid and symbol_count in (None, 0):
                # 首次合法来源导入不能依赖尚未建立的PG目录名册。
                # 正常BaoStock来源阶段先读取身份/目标名录，再按整任务预算
                # 预检并开始价格请求；实际来源失败仍在执行阶段分类返回。
                budget_plan.update(
                    {
                        "status": "PREFLIGHT_AT_EXECUTION",
                        "symbol_count": None,
                        "dynamic_universe_resolved_during": (
                            "BAOSTOCK_PRICE_SOURCE_EXECUTION_BEFORE_PRICE_FETCH"
                        ),
                    }
                )
            plan["baostock_price_budget_plan"] = budget_plan
            plan["baostock_price_request_status"] = {
                "source_availability": "NOT_CHECKED_NO_NETWORK",
                "execution_authorized": self.execution_authorized,
                "network_requests_performed": False,
                "price_capture_reader_status": plan.get("price_capture_reader_status"),
            }
            if not policy_valid:
                plan.setdefault("blocked_reasons", []).append(
                    "BAOSTOCK_PRIMARY_POLICY_INVALID"
                )
                plan["executable"] = False
                plan["status"] = "BLOCKED_INPUT_UNAVAILABLE"
            elif budget_plan["status"] == "BLOCKED_BUDGET":
                plan.setdefault("blocked_reasons", []).append(
                    "BAOSTOCK_REQUEST_BUDGET_EXCEEDED"
                )
                plan["executable"] = False
                plan["status"] = "BLOCKED_REQUEST_BUDGET"
            elif budget_plan["status"] in {
                "WAITING_FOR_SOURCE_UNIVERSE_READER",
                "BLOCKED_EMPTY_SOURCE_UNIVERSE",
            }:
                wait_code = (
                    "BAOSTOCK_UNIVERSE_EMPTY"
                    if budget_plan["status"] == "BLOCKED_EMPTY_SOURCE_UNIVERSE"
                    else "BAOSTOCK_UNIVERSE_READER_NOT_CONNECTED"
                )
                plan.setdefault("blocked_reasons", []).append(wait_code)
                plan["executable"] = False
                plan["status"] = "WAITING_FOR_SOURCE_READER"
            if (
                policy_valid
                and request["mode"] == "INITIALIZE"
                and request["history_session_count"]
                > primary_budget.get("max_history_session_count", 0)
            ):
                plan.setdefault("blocked_reasons", []).append(
                    "HISTORY_SESSION_COUNT_EXCEEDS_BAOSTOCK_POLICY"
                )
                plan["executable"] = False
                plan["status"] = "BLOCKED_HISTORY_WINDOW"
        plan["sector_snapshot_pair"] = sector_pair
        plan["sector_snapshot_ids"] = sector_pair.get("snapshot_ids")
        completed = self._complete_plan(
            plan,
            request,
            coverage,
            sector_pair,
            forward_path_seed_availability,
            plan_reuse=plan_reuse,
        )
        total_ms = round((_plan_time.perf_counter() - _t_plan_start) * 1000.0, 2)
        completed["plan_timing"] = {
            "total_elapsed_ms": total_ms,
            "source_probe_elapsed_ms": _probe_elapsed_ms,
            "source_probe_performed": _source_probe_performed,
            "pg_plan_elapsed_ms": round(max(0.0, total_ms - _probe_elapsed_ms), 2),
        }
        if (
            request["mode"] == "INITIALIZE"
            and request["initialization_mode"] == "RESET_ALL_BUSINESS_FACTS"
            and isinstance(request.get("reset_preview_fingerprint"), str)
        ):
            for recent in data_job_pg.read_recent_jobs(self.config, limit=20):
                if (
                    recent.get("mode") != "INITIALIZE"
                    or recent.get("initialization_mode") != "RESET_ALL_BUSINESS_FACTS"
                    or recent.get("reset_preview_fingerprint")
                    != request["reset_preview_fingerprint"]
                    or recent.get("status")
                    not in {
                        "RUNNING",
                        "FAILED",
                        "INTERRUPTED",
                        "INCOMPLETE",
                        "BLOCKED",
                    }
                ):
                    continue
                if (
                    recent.get("target_session").isoformat()
                    != completed.get("target_session")
                    or recent.get("history_session_count")
                    != completed.get("history_session_count")
                    or recent.get("profile_history_session_count")
                    != completed.get("profile_history_session_count")
                    or recent.get("selected_modules")
                    != completed.get("selected_modules")
                    or recent.get("module_output_session_counts")
                    != [
                        completed["module_output_session_counts"][module]
                        for module in completed["selected_modules"]
                    ]
                ):
                    continue
                saved = data_job_pg.read_job(self.config, job_id=recent["job_id"])
                saved_reset_units = [
                    unit
                    for unit in (saved or {}).get("progress", ())
                    if unit.get("stage_code") == "BUSINESS_RESET"
                ]
                reset_already_cleared = bool(saved_reset_units) and all(
                    unit.get("status") == "CLEARED" for unit in saved_reset_units
                )
                if not (
                    reset_already_cleared
                    or recent.get("status") == "RUNNING"
                    or completed.get("reset_preview_fingerprint")
                    == request["reset_preview_fingerprint"]
                ):
                    continue
                completed["resume_existing_job"] = True
                completed["resume_request_key"] = recent["request_key"]
                completed["resume_job_id"] = str(recent["job_id"])
                completed["reset_preview_fingerprint"] = request[
                    "reset_preview_fingerprint"
                ]
                preview = completed.get("reset_preview")
                if isinstance(preview, dict):
                    preview["reset_preview_fingerprint"] = request[
                        "reset_preview_fingerprint"
                    ]
                    preview["resume_existing_reset"] = True
                    preview["resume_job_id"] = str(recent["job_id"])
                    preview["source_preflight_status"] = "REQUIRED_BEFORE_CONTINUE"
                    preview["source_preflight_message"] = (
                        "上次任务已提交清理事务；本次只会恢复尚未完成的来源/算法单元，不会再次清空业务事实。"
                    )
                    preview["irreversible_warning"] = (
                        "当前为既有任务恢复；不会再次执行全库清理。"
                    )
                source_reader_ready = (
                    completed.get("price_capture_reader_status")
                    == "RESET_PREFLIGHT_REQUIRED"
                    and completed.get("baostock_price_budget_plan", {}).get("status")
                    == "PREFLIGHT_AT_EXECUTION"
                    if request["mode"] == "INITIALIZE"
                    and request["initialization_mode"] == "RESET_ALL_BUSINESS_FACTS"
                    else completed.get("price_capture_reader_status") == "AVAILABLE"
                    and completed.get("baostock_price_budget_plan", {}).get("status")
                    == "READY"
                )
                completed["executable"] = (
                    self.execution_authorized and source_reader_ready
                )
                completed["status"] = (
                    "RESET_RESUME_READY"
                    if completed["executable"]
                    else "WAITING_FOR_SOURCE_READER"
                    if self.execution_authorized
                    else "BLOCKED_NOT_AUTHORIZED"
                )
                if completed["executable"]:
                    completed["blocked_reasons"] = [
                        reason
                        for reason in completed.get("blocked_reasons", ())
                        if reason != "DATA_EXECUTION_NOT_AUTHORIZED"
                    ]
                break
        return completed

    def _complete_plan(
        self,
        plan: dict[str, Any],
        request: Mapping[str, Any],
        coverage: Mapping[str, Any],
        sector_pair: Mapping[str, Any],
        forward_path_seed_availability: Mapping[str, bool],
        *,
        plan_reuse: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        return complete_plan(
            self,
            plan,
            request,
            coverage,
            sector_pair,
            forward_path_seed_availability,
            plan_reuse=plan_reuse,
        )

    @staticmethod
    def _summarize_progress(
        progress_rows: Sequence[Mapping[str, Any]],
    ) -> tuple[dict[str, int], list[dict[str, Any]]]:
        counts = {
            "total": len(progress_rows),
            "succeeded": 0,
            "no_change": 0,
            "not_due": 0,
            "skipped_by_user": 0,
            "skipped_not_implemented": 0,
            "skipped": 0,
            "failed": 0,
            "incomplete": 0,
            "running": 0,
            "not_started": 0,
        }
        by_stage: dict[str, dict[str, Any]] = {}
        stage_sessions: dict[str, dict[str, dict[str, Any]]] = {}
        done_statuses = {
            "COMPLETED",
            "ALREADY_COMPLETE",
            "CLEARED",
            "NO_CHANGE",
            "NOT_DUE",
            "SKIPPED_BY_USER",
            "SKIPPED_NOT_IMPLEMENTED",
        }
        for row in progress_rows:
            st = str(row.get("status") or "NOT_STARTED")
            if st in {"COMPLETED", "ALREADY_COMPLETE", "CLEARED"}:
                counts["succeeded"] += 1
            elif st == "NO_CHANGE":
                counts["succeeded"] += 1
                counts["no_change"] += 1
            elif st == "NOT_DUE":
                counts["not_due"] += 1
            elif st == "SKIPPED_BY_USER":
                counts["skipped_by_user"] += 1
                counts["skipped"] += 1
            elif st == "SKIPPED_NOT_IMPLEMENTED":
                counts["skipped_not_implemented"] += 1
                counts["skipped"] += 1
            elif st == "FAILED":
                counts["failed"] += 1
            elif st in {"INCOMPLETE", "BLOCKED", "NOT_COMPUTED", "INTERRUPTED"}:
                counts["incomplete"] += 1
            elif st == "RUNNING":
                counts["running"] += 1
            else:
                counts["not_started"] += 1
            stage_code = str(row.get("stage_code") or "UNKNOWN")
            base_stage = stage_code.split(":", 1)[0]
            group = by_stage.get(stage_code)
            if group is None:
                label = _STAGE_LABELS.get(stage_code) or (
                    f"{_STAGE_LABELS.get(base_stage, base_stage)}（{stage_code.split(':', 1)[1]}）"
                    if ":" in stage_code
                    else stage_code
                )
                group = {
                    "stage_order": int(row.get("stage_order") or 99),
                    "stage_code": stage_code,
                    "stage_label": label,
                    "layer": (
                        "BASE_SOURCE"
                        if base_stage
                        in {
                            "SOURCE_BAOSTOCK_PRICES",
                            "SOURCE_BAOSTOCK_UNIVERSE",
                            "SOURCE_BAOSTOCK_MARKET_INDICES",
                            "SOURCE_SECTOR_MEMBERS",
                        }
                        else "SYSTEM_BUSINESS"
                    ),
                    "total": 0,
                    "succeeded": 0,
                    "no_change": 0,
                    "not_due": 0,
                    "skipped_by_user": 0,
                    "skipped_not_implemented": 0,
                    "failed": 0,
                    "incomplete": 0,
                    "running": 0,
                    "not_started": 0,
                    "verified_rows": 0,
                    "inserted_rows": 0,
                    "updated_rows": 0,
                    "deleted_rows": 0,
                    "first_session": None,
                    "last_session": None,
                }
                by_stage[stage_code] = group
            group["total"] += 1
            if st in {"COMPLETED", "ALREADY_COMPLETE", "CLEARED"}:
                group["succeeded"] += 1
            elif st == "NO_CHANGE":
                group["succeeded"] += 1
                group["no_change"] += 1
            elif st == "NOT_DUE":
                group["not_due"] += 1
            elif st == "SKIPPED_BY_USER":
                group["skipped_by_user"] += 1
            elif st == "SKIPPED_NOT_IMPLEMENTED":
                group["skipped_not_implemented"] += 1
            elif st == "FAILED":
                group["failed"] += 1
            elif st in {"INCOMPLETE", "BLOCKED", "NOT_COMPUTED", "INTERRUPTED"}:
                group["incomplete"] += 1
            elif st == "RUNNING":
                group["running"] += 1
            else:
                group["not_started"] += 1
            group["verified_rows"] += int(row.get("verified_rows") or 0)
            group["inserted_rows"] += int(row.get("inserted_rows") or 0)
            group["updated_rows"] += int(row.get("updated_rows") or 0)
            group["deleted_rows"] += int(row.get("deleted_rows") or 0)
            sess = row.get("target_session")
            sess_iso = (
                sess.isoformat()
                if isinstance(sess, date)
                else (str(sess) if sess else None)
            )
            if sess_iso:
                if group["first_session"] is None or sess_iso < group["first_session"]:
                    group["first_session"] = sess_iso
                if group["last_session"] is None or sess_iso > group["last_session"]:
                    group["last_session"] = sess_iso
                s_map = stage_sessions.setdefault(stage_code, {})
                s_entry = s_map.get(sess_iso)
                if s_entry is None:
                    s_entry = {
                        "total": 0,
                        "done": 0,
                        "running": 0,
                        "failed": 0,
                        "incomplete": 0,
                        "started_at": None,
                        "completed_at": None,
                        "error": None,
                    }
                    s_map[sess_iso] = s_entry
                s_entry["total"] += 1
                if st in done_statuses:
                    s_entry["done"] += 1
                elif st == "RUNNING":
                    s_entry["running"] += 1
                elif st == "FAILED":
                    s_entry["failed"] += 1
                elif st in {"INCOMPLETE", "BLOCKED", "NOT_COMPUTED", "INTERRUPTED"}:
                    s_entry["incomplete"] += 1
                r_started = row.get("started_at")
                if isinstance(r_started, datetime) and (
                    s_entry["started_at"] is None or r_started < s_entry["started_at"]
                ):
                    s_entry["started_at"] = r_started
                r_completed = row.get("completed_at")
                if isinstance(r_completed, datetime) and (
                    s_entry["completed_at"] is None
                    or r_completed > s_entry["completed_at"]
                ):
                    s_entry["completed_at"] = r_completed
                if s_entry["error"] is None and (
                    row.get("error_code") or row.get("error_message")
                ):
                    ec = str(row.get("error_code") or "").strip()
                    em = str(row.get("error_message") or "").strip()
                    s_entry["error"] = f"[{ec}] {em}" if ec and em else (em or ec)

        for sc, group in by_stage.items():
            s_map = stage_sessions.get(sc, {})
            total_s = len(s_map)
            completed_s = 0
            running_s: list[str] = []
            failed_s: list[str] = []
            incomplete_s: list[str] = []
            cur_started: datetime | None = None
            last_done_sess: str | None = None
            last_done_at: datetime | None = None
            durations: list[float] = []
            first_err: str | None = None
            for s_iso in sorted(s_map):
                se = s_map[s_iso]
                if se["failed"] > 0:
                    failed_s.append(s_iso)
                    if first_err is None and se["error"]:
                        first_err = f"{s_iso}: {se['error']}"
                elif se["running"] > 0:
                    running_s.append(s_iso)
                    if se["started_at"] is not None and (
                        cur_started is None or se["started_at"] < cur_started
                    ):
                        cur_started = se["started_at"]
                elif se["incomplete"] > 0:
                    incomplete_s.append(s_iso)
                    if first_err is None and se["error"]:
                        first_err = f"{s_iso}: {se['error']}"
                elif se["total"] > 0 and se["done"] >= se["total"]:
                    completed_s += 1
                    c_at = se["completed_at"]
                    s_at = se["started_at"]
                    if c_at is not None and (
                        last_done_at is None or c_at > last_done_at
                    ):
                        last_done_at = c_at
                        last_done_sess = s_iso
                    if c_at is not None and s_at is not None:
                        dur = (c_at - s_at).total_seconds()
                        if 0.05 <= dur <= 1800.0:
                            durations.append(dur)
            avg_sec: float | None = None
            eta_sec: float | None = None
            if durations:
                durations.sort()
                mid = len(durations) // 2
                avg_sec = round(
                    durations[mid]
                    if len(durations) % 2 == 1
                    else (durations[mid - 1] + durations[mid]) / 2.0,
                    1,
                )
                remaining_s = max(0, total_s - completed_s)
                if remaining_s > 0:
                    eta_sec = round(remaining_s * avg_sec, 1)
            group["total_sessions"] = total_s
            group["completed_sessions"] = completed_s
            group["running_sessions"] = running_s
            group["failed_sessions"] = failed_s
            group["incomplete_sessions"] = incomplete_s
            group["current_session"] = running_s[0] if running_s else None
            group["current_started_at"] = (
                cur_started.isoformat() if cur_started is not None else None
            )
            group["last_completed_session"] = last_done_sess
            group["last_completed_at"] = (
                last_done_at.isoformat() if last_done_at is not None else None
            )
            group["avg_session_seconds"] = avg_sec
            group["eta_seconds"] = eta_sec
            group["first_error"] = first_err
        stage_summary = sorted(
            by_stage.values(),
            key=lambda item: (item["stage_order"], item["stage_code"]),
        )
        return counts, stage_summary

    @staticmethod
    def _recent_activity(
        progress_rows: Sequence[Mapping[str, Any]], *, limit: int = 8
    ) -> list[dict[str, Any]]:
        by_key: dict[tuple[str, str], dict[str, Any]] = {}
        for row in progress_rows:
            st = str(row.get("status") or "")
            if st not in {
                "COMPLETED",
                "NO_CHANGE",
                "ALREADY_COMPLETE",
                "FAILED",
                "INCOMPLETE",
            }:
                continue
            c_at = row.get("completed_at") or row.get("updated_at")
            if not isinstance(c_at, datetime):
                continue
            stage_code = str(row.get("stage_code") or "")
            base_stage = stage_code.split(":", 1)[0]
            label = _STAGE_LABELS.get(stage_code) or (
                f"{_STAGE_LABELS.get(base_stage, base_stage)}（{stage_code.split(':', 1)[1]}）"
                if ":" in stage_code
                else stage_code
            )
            sess = row.get("target_session")
            sess_iso = (
                sess.isoformat()
                if isinstance(sess, date)
                else (str(sess) if sess else "—")
            )
            key = (stage_code, sess_iso)
            item = by_key.get(key)
            s_at = row.get("started_at")
            if item is None:
                by_key[key] = {
                    "stage_code": stage_code,
                    "stage_label": label,
                    "target_session": sess_iso,
                    "status": st,
                    "started_at": s_at if isinstance(s_at, datetime) else None,
                    "completed_at": c_at,
                    "unit_count": 1,
                }
            else:
                item["unit_count"] += 1
                if c_at > item["completed_at"]:
                    item["completed_at"] = c_at
                if isinstance(s_at, datetime) and (
                    item["started_at"] is None or s_at < item["started_at"]
                ):
                    item["started_at"] = s_at
                if st in {"FAILED", "INCOMPLETE"}:
                    item["status"] = st
        events = sorted(by_key.values(), key=lambda x: x["completed_at"], reverse=True)[
            :limit
        ]
        out: list[dict[str, Any]] = []
        for ev in events:
            dur = None
            if ev["started_at"] is not None:
                d = (ev["completed_at"] - ev["started_at"]).total_seconds()
                if 0 <= d <= 3600:
                    dur = round(d, 1)
            out.append(
                {
                    "stage_code": ev["stage_code"],
                    "stage_label": ev["stage_label"],
                    "target_session": ev["target_session"],
                    "status": ev["status"],
                    "completed_at": ev["completed_at"].isoformat(),
                    "duration_seconds": dur,
                    "unit_count": ev["unit_count"],
                }
            )
        return out

    def read_job(
        self,
        job_id: UUID | None = None,
        *,
        mode: str | None = None,
        include_progress: bool = True,
        stage: str | None = None,
    ) -> dict[str, Any] | None:
        task = data_job_pg.read_job(
            self.config,
            job_id=job_id,
            mode=mode,
            include_progress=True,
        )
        if task is None:
            return None
        all_rows = task.get("progress") or []
        unit_counts, stage_summary = self._summarize_progress(all_rows)
        task["unit_counts"] = unit_counts
        task["stage_summary"] = stage_summary
        task["recent_activity"] = self._recent_activity(all_rows, limit=8)
        task["error_summary"] = self._build_job_error_summary(
            task, unit_counts=unit_counts, stage_summary=stage_summary
        )
        if task.get("status") == "RUNNING":
            live = self._get_live_progress(task["job_id"])
            if live is not None:
                task["live_progress"] = live
        if not include_progress:
            task["progress"] = []
            task["progress_omitted"] = True
        elif stage:
            task["progress"] = [
                r for r in all_rows if str(r.get("stage_code") or "") == stage
            ]
            task["progress_filtered_stage"] = stage
        return task

    def recent_jobs(
        self, *, limit: int = 8, mode: str | None = None
    ) -> list[dict[str, Any]]:
        return data_job_pg.read_recent_jobs(self.config, limit=limit, mode=mode)

    def read_running_job(self) -> dict[str, Any] | None:
        running = data_job_pg.read_running_job(self.config)
        if running is not None:
            live = self._get_live_progress(running["job_id"])
            if live is not None:
                running["live_progress"] = live
        return running

    def start(self, body: Any) -> dict[str, Any]:
        resume_job = None
        if isinstance(body, dict) and "resume_job_id" in body:
            if not self.execution_authorized:
                raise DataJobError(
                    "DATA_EXECUTION_NOT_AUTHORIZED",
                    "当前服务未开启数据任务写授权。",
                    status=403,
                )
            if (
                set(body)
                != {
                    "resume_job_id",
                    "confirm_large_invalidation",
                    "large_invalidation_fingerprint",
                }
                or body.get("confirm_large_invalidation") is not True
            ):
                raise DataJobError(
                    "DATA_JOB_RESUME_INVALID", "熔断恢复必须绑定原任务和确认范围。"
                )
            try:
                resume_id = UUID(str(body["resume_job_id"]))
            except (ValueError, TypeError) as error:
                raise DataJobError(
                    "DATA_JOB_RESUME_INVALID", "原任务编号无效。"
                ) from error
            resume_job = data_job_pg.read_job(self.config, job_id=resume_id)
            supplied = body.get("large_invalidation_fingerprint")
            guard_text = str((resume_job or {}).get("last_error_message") or "")
            tokens = re.findall(r"invfp:[0-9a-f]{16}\b", guard_text)
            if (
                resume_job is None
                or resume_job.get("last_error_code")
                != "LARGE_INVALIDATION_CONFIRMATION_REQUIRED"
                or not tokens
                or supplied != tokens[-1]
            ):
                raise DataJobError(
                    "DATA_JOB_RESUME_SCOPE_CHANGED",
                    "原任务或最新熔断范围已变化，请重新查看进度。",
                    status=409,
                )
            selected = resume_job["selected_modules"]
            body = {
                "mode": resume_job["mode"],
                "operation": resume_job["operation"],
                "daily_mode": resume_job["daily_mode"],
                "initialization_mode": resume_job["initialization_mode"],
                "target_session": resume_job["target_session"].isoformat(),
                "history_session_count": resume_job["history_session_count"],
                "profile_history_session_count": resume_job[
                    "profile_history_session_count"
                ],
                "confirm_large_invalidation": True,
                "large_invalidation_fingerprint": supplied,
            }
            if resume_job["daily_mode"] != "FULL_THREE_LAYERS":
                for layer, key in (
                    ("SOURCE", "source_modules"),
                    ("BASE", "base_modules"),
                    ("RESEARCH", "research_modules"),
                ):
                    body[key] = [
                        m for m in selected if m in _MODULES and _MODULES[m][0] == layer
                    ]
                body["module_output_session_counts"] = dict(
                    zip(
                        selected,
                        resume_job["module_output_session_counts"],
                        strict=True,
                    )
                )
        # 提前参数解析与明确阻断条件判定，避免无写授权/维护中/参数错误时先执行大规模计划检查。
        request = _request_fields(body)
        is_reset_mode = (
            request["mode"] == "INITIALIZE"
            and request["initialization_mode"] == "RESET_ALL_BUSINESS_FACTS"
        )
        with self._lock:
            if self._cache_maintenance_op is not None:
                raise DataJobError(
                    "SOURCE_CACHE_MAINTENANCE_IN_PROGRESS",
                    "来源缓存正在维护中，暂不允许启动数据任务，请等待维护完成后再试。",
                    status=409,
                )
            if not self.execution_authorized and not is_reset_mode:
                return {
                    "accepted": False,
                    "plan": {
                        "mode": request["mode"],
                        "operation": request["operation"],
                        "initialization_mode": request["initialization_mode"],
                        "daily_mode": request["daily_mode"],
                        "executable": False,
                        "status": "BLOCKED_NOT_AUTHORIZED",
                        "blocked_reasons": ["DATA_EXECUTION_NOT_AUTHORIZED"],
                        "reason": "当前服务未开启数据任务写授权（--authorize-data-jobs）。",
                        "source_io_attempted": False,
                        "database_write_attempted": False,
                    },
                }
        with data_job_pg.readonly_watermark_cache(self.config):
            plan = self._plan_impl(body, for_execution=True)
        if is_reset_mode:
            preview = plan.get("reset_preview")
            if not isinstance(preview, Mapping) or preview.get("complete") is not True:
                raise DataJobError(
                    "RESET_PREVIEW_INCOMPLETE",
                    "数据库身份或完整清理预览未通过，拒绝创建全库清理任务。",
                    status=409,
                )
            if request["reset_confirmed"] is not True:
                raise DataJobError(
                    "RESET_CONFIRMATION_REQUIRED",
                    "清理本项目全部业务事实前需要在菜单再次确认。",
                    status=409,
                )
            if not isinstance(preview, Mapping) or request[
                "reset_preview_fingerprint"
            ] != preview.get("reset_preview_fingerprint"):
                raise DataJobError(
                    "RESET_PREVIEW_STALE",
                    "重置影响范围自预览后发生变化；未创建任务，也未清理数据。请重新读取预览。",
                    status=409,
                )
        if not self.execution_authorized or not plan.get("executable"):
            return {"accepted": False, "plan": plan}
        request_key = plan.get("resume_request_key") or _job_request_key(plan)
        if resume_job is not None and request_key != resume_job["request_key"]:
            raise DataJobError(
                "DATA_JOB_RESUME_SCOPE_CHANGED",
                "重新核验的实际会话、模块或其他输入与原任务不同。原任务保留，需按当前范围重新确认。",
                status=409,
            )
        with self._lock:
            if self._cache_maintenance_op is not None:
                raise DataJobError(
                    "SOURCE_CACHE_MAINTENANCE_IN_PROGRESS",
                    "来源缓存正在维护中，暂不允许启动数据任务，请等待维护完成后再试。",
                    status=409,
                )
            if self._thread is not None and self._thread.is_alive():
                latest = data_job_pg.read_job(self.config)
                if latest is not None and latest.get("request_key") == request_key:
                    return {
                        "accepted": True,
                        "status": "RUNNING",
                        "job": latest,
                        "reused": True,
                    }
                raise DataJobError(
                    "DATA_JOB_BUSY",
                    "已有不同模块、来源版本或操作范围的任务运行中。",
                    status=409,
                )
            task_id = uuid4()
            job = {
                "job_id": task_id,
                "request_key": request_key,
                "mode": plan["mode"],
                "target_session": date.fromisoformat(plan["target_session"]),
                "research_cutoff": date.fromisoformat(plan["research_cutoff"]),
                "history_session_count": (
                    int(plan["history_session_count"])
                    if int(plan.get("history_session_count") or 0) > 0
                    else max(1, len(plan.get("raw_history_sessions") or ()))
                ),
                "profile_history_session_count": plan.get(
                    "profile_history_session_count"
                ),
                "d0_output_session_count": plan["d0_output_session_count"],
                "d1_output_session_count": plan["d1_output_session_count"],
                "operation": plan["operation"],
                "initialization_mode": plan["initialization_mode"],
                "daily_mode": plan["daily_mode"],
                "reset_preview_fingerprint": plan.get("reset_preview_fingerprint"),
                "selected_modules": plan["selected_modules"],
                "module_output_session_counts": [
                    plan["module_output_session_counts"][module]
                    for module in plan["selected_modules"]
                ],
                "calendar_id": plan["calendar_id"],
                "calendar_revision": plan["calendar_revision"],
                "planned_units": plan["planned_unit_count"],
            }
            can_reuse_completed = plan["operation"] == "FILL_MISSING" and not bool(
                plan.get("replace_known_incomplete_observation_successors")
            )
            source_stage_by_module = {
                "BAOSTOCK_PRICES": "SOURCE_BAOSTOCK_PRICES",
                "BAOSTOCK_UNIVERSE": "SOURCE_BAOSTOCK_UNIVERSE",
                "BAOSTOCK_MARKET_INDICES": "SOURCE_BAOSTOCK_MARKET_INDICES",
                "TDX_SECTOR_MEMBERS": "SOURCE_SECTOR_MEMBERS",
            }
            incomplete_unit_keys: set[tuple[str, date, str]] = set()
            if can_reuse_completed:
                for unit in plan.get("stage_units", ()):
                    if unit.get("status") != "NOT_STARTED":
                        continue
                    stage = str(unit["stage_code"])
                    sess = unit["target_session"]
                    tbl = str(unit["business_table"])
                    # 凡 _complete_plan 明确判为 NOT_STARTED（含缺失与上游D2/R03级联受影响单元），
                    # 均不可沿用旧任务已过期的 COMPLETED/verified_rows，须在续跑/补缺中重置为待执行。
                    incomplete_unit_keys.add((stage, sess, tbl))
                if incomplete_unit_keys:
                    can_reuse_completed = False
            if can_reuse_completed:
                selected_sources = set(plan.get("source_modules", ()))
                pending_sources = {
                    source_module
                    for source_module, source_stage in source_stage_by_module.items()
                    if source_module in selected_sources
                    and any(
                        unit.get("stage_code") == source_stage
                        and unit.get("status") == "NOT_STARTED"
                        for unit in plan.get("stage_units", ())
                    )
                }
                if pending_sources:
                    # An explicitly selected source stage must resolve its current
                    # identity roster before any prior date watermark can be reused.
                    # Reuse is decided by the source capture request roster later in
                    # the worker, not by date-only business row counts here.
                    for unit in plan.get("stage_units", ()):
                        if (
                            unit.get("stage_code")
                            in {
                                source_stage_by_module[module]
                                for module in pending_sources
                            }
                            and unit.get("status") == "NOT_STARTED"
                        ):
                            incomplete_unit_keys.add(
                                (
                                    str(unit["stage_code"]),
                                    unit["target_session"],
                                    str(unit["business_table"]),
                                )
                            )
                    derived_stages = set()
                    if pending_sources & {"BAOSTOCK_PRICES", "BAOSTOCK_UNIVERSE"}:
                        derived_stages.update(
                            str(unit.get("stage_code"))
                            for unit in plan.get("stage_units", ())
                            if unit.get("stage_code")
                            not in set(source_stage_by_module.values())
                            and unit.get("stage_code") != "BUSINESS_RESET"
                        )
                    if "BAOSTOCK_MARKET_INDICES" in pending_sources:
                        derived_stages.add("MARKET_INDICES_ENV")
                    if "TDX_SECTOR_MEMBERS" in pending_sources:
                        derived_stages.update(
                            {
                                "SECTOR_PULSE",
                                "SECTOR_TRANSITION",
                                "SECTOR_FOLLOWUP",
                                "T0_EARLY_OBSERVATIONS",
                                "R03_SECTOR_NATIVE",
                                "R03_SECTOR_ROTATION",
                                "R03_SECTOR_OVERLAP",
                                "R03_SECTOR_LOO",
                                "FORMAL_COHORT",
                                "FORMAL_BENCHMARK_M5",
                            }
                        )
                    for unit in plan.get("stage_units", ()):
                        if str(unit.get("stage_code")) in derived_stages and unit.get(
                            "status"
                        ) in {
                            "NOT_STARTED",
                            "COMPLETED",
                            "NO_CHANGE",
                            "ALREADY_COMPLETE",
                            "COMPLETED_EMPTY",
                            "COMPLETED_WITH_ROWS",
                        }:
                            unit["status"] = "NOT_STARTED"
                            unit["error_code"] = None
                            unit["error_message"] = None
                            incomplete_unit_keys.add(
                                (
                                    str(unit["stage_code"]),
                                    unit["target_session"],
                                    str(unit["business_table"]),
                                )
                            )
                    if incomplete_unit_keys:
                        # 来源待刷新时，至少重跑本计划实际选择的后继生产者；
                        # 真实值变化时下游按各自生产者触发精确级联，纯溯源变化保持幂等。
                        can_reuse_completed = False
            if not can_reuse_completed and not incomplete_unit_keys:
                # 非FILL执行必须真正重跑本计划的NOT_STARTED业务单元。
                # 否则同请求复用旧COMPLETED进度会在清理/替换前被短路为finish。
                incomplete_unit_keys = {
                    (
                        str(unit["stage_code"]),
                        unit["target_session"],
                        str(unit["business_table"]),
                    )
                    for unit in plan.get("stage_units", ())
                    if unit.get("status") == "NOT_STARTED"
                }
            result = data_job_pg.create_or_resume_job(
                self.config,
                job=job,
                progress=plan["stage_units"],
                can_reuse_completed=can_reuse_completed,
                incomplete_unit_keys=incomplete_unit_keys,
            )
            if result["status"] == "ALREADY_COMPLETE":
                return {"accepted": True, **result}
            if result.get("active") and result["status"] == "RUNNING":
                return {
                    "accepted": True,
                    **result,
                    "job": data_job_pg.read_job(self.config, job_id=result["job_id"]),
                }
            if result.get("reused") is True:
                resumed = data_job_pg.read_job(self.config, job_id=result["job_id"])
                closed_statuses = {
                    "COMPLETED",
                    "ALREADY_COMPLETE",
                    "NO_CHANGE",
                    "CLEARED",
                    "NOT_DUE",
                    "SKIPPED_BY_USER",
                    "SKIPPED_NOT_IMPLEMENTED",
                }
                persisted_progress = (
                    resumed.get("progress", ()) if isinstance(resumed, Mapping) else ()
                )
                if len(persisted_progress) == len(plan.get("stage_units", ())) and all(
                    isinstance(unit, Mapping) and unit.get("status") in closed_statuses
                    for unit in persisted_progress
                ):
                    completed = data_job_pg.finish_job(
                        self.config, job_id=result["job_id"]
                    )
                    return {
                        "accepted": True,
                        **completed,
                        "reused": True,
                        "completed_from_verified_progress": True,
                    }
                # 断点续跑（含未完成的 RECOMPUTE）：将本任务已核验落盘的完成状态同步回内存 plan，
                # 避免执行器把本轮已重算变绿的阶段/日期再从头重跑一遍。
                if persisted_progress and plan.get("stage_units"):
                    persisted_closed_map: dict[tuple[str, date, str], str] = {}
                    for p_unit in persisted_progress:
                        if not isinstance(p_unit, Mapping):
                            continue
                        p_status = p_unit.get("status")
                        if p_status in closed_statuses and (
                            p_status
                            in {"NOT_DUE", "SKIPPED_BY_USER", "SKIPPED_NOT_IMPLEMENTED"}
                            or p_unit.get("verified_at") is not None
                        ):
                            p_sess = p_unit.get("target_session")
                            if isinstance(p_sess, str):
                                p_sess = date.fromisoformat(p_sess)
                            if isinstance(p_sess, date):
                                persisted_closed_map[
                                    (
                                        str(p_unit.get("stage_code") or ""),
                                        p_sess,
                                        str(p_unit.get("business_table") or ""),
                                    )
                                ] = str(p_status)
                    if persisted_closed_map:
                        synced_units = []
                        for unit in plan.get("stage_units", ()):
                            if isinstance(unit, Mapping):
                                u_sess = unit.get("target_session")
                                if isinstance(u_sess, str):
                                    u_sess = date.fromisoformat(u_sess)
                                u_key = (
                                    str(unit.get("stage_code") or ""),
                                    u_sess,
                                    str(unit.get("business_table") or ""),
                                )
                                closed_st = persisted_closed_map.get(u_key)
                                if (
                                    closed_st is not None
                                    and unit.get("status") == "NOT_STARTED"
                                ):
                                    updated_unit = dict(unit)
                                    updated_unit["status"] = closed_st
                                    synced_units.append(updated_unit)
                                    continue
                            synced_units.append(unit)
                        plan = {**plan, "stage_units": synced_units}
            self._clear_all_process_caches()
            if request.get("confirm_large_invalidation") is True:
                plan = {**plan, "_confirm_large_invalidation": True}
            if request.get("large_invalidation_fingerprint"):
                plan = {
                    **plan,
                    "_large_invalidation_fingerprint": request[
                        "large_invalidation_fingerprint"
                    ],
                }
            self._thread = threading.Thread(
                target=self._execute_job,
                args=(result["job_id"], plan),
                name="stock-a-data-job",
                daemon=True,
            )
            self._thread.start()
        return {
            "accepted": True,
            "status": "RUNNING",
            "job_id": result["job_id"],
            "reused": result.get("reused", False),
        }

    def trigger_retry_now(self) -> dict[str, Any]:
        """立即唤醒处于 WAITING_RETRY 状态的后台任务，不等倒计时结束直接断点续跑。"""
        self._retry_cancel_requested = False
        self._retry_wake_event.set()
        return {"ok": True, "action": "RETRY_NOW", "message": "已触发立即断点续跑。"}

    def cancel_waiting_retry(self) -> dict[str, Any]:
        """取消处于 WAITING_RETRY 状态的延时等待并结束当前任务。"""
        self._retry_cancel_requested = True
        self._retry_wake_event.set()
        return {
            "ok": True,
            "action": "CANCEL_RETRY",
            "message": "已请求取消等待自动续跑。",
        }

    @staticmethod
    def _sanitize_error_message(raw_message: Any, *, max_len: int = 1000) -> str:
        return sanitize_error_text(raw_message, max_len=max_len)

    @classmethod
    def _build_job_error_summary(
        cls,
        task: Mapping[str, Any],
        *,
        unit_counts: Mapping[str, Any],
        stage_summary: Sequence[Mapping[str, Any]],
    ) -> dict[str, Any]:
        return build_job_error_summary(
            task, unit_counts=unit_counts, stage_summary=stage_summary
        )

    @staticmethod
    def _classify_baostock_retry_error(
        error_code: str, error_message: str
    ) -> tuple[str, str]:
        return classify_baostock_retry_error(error_code, error_message)

    def _sync_plan_with_persisted_progress(
        self, job_id: UUID, plan: Mapping[str, Any]
    ) -> dict[str, Any]:
        return sync_plan_with_persisted_progress(self.config, job_id=job_id, plan=plan)

    def _execute_job(self, job_id: UUID, plan: Mapping[str, Any]) -> None:
        from stock_a.sources import local_cache

        prepared_reset_inputs = None
        tracker = local_cache.SourceCacheRunTracker()
        pg_reused = sum(
            1
            for unit in plan.get("stage_units", ())
            if isinstance(unit, Mapping)
            and unit.get("status") in {"NO_CHANGE", "ALREADY_COMPLETE"}
        )
        tracker.inc("pg_reused_units", pg_reused)
        with self._live_progress_lock:
            self._job_trackers[str(job_id)] = tracker
        self._retry_cancel_requested = False
        self._retry_wake_event.clear()
        retry_schedule = tuple(
            getattr(self, "_retry_delay_schedule_seconds", (900.0, 1800.0, 1800.0))
        )
        retry_attempt = 0
        need_sync_before_retry = False
        current_plan = dict(plan)
        try:
            with local_cache.bind_source_cache_tracker(tracker):
                while True:
                    self._set_live_progress(
                        job_id,
                        {
                            "stage_code": "INITIALIZING",
                            "stage_label": (
                                f"正在断点续跑（第 {retry_attempt} 次自动重试）"
                                if retry_attempt > 0
                                else "正在准备执行任务"
                            ),
                            "phase": "STARTING",
                            "retry_state": None,
                        },
                    )
                    try:
                        if need_sync_before_retry:
                            current_plan = self._sync_plan_with_persisted_progress(
                                job_id, current_plan
                            )
                            need_sync_before_retry = False
                        execution_plan = dict(current_plan)
                        execution_plan["_live_progress_callback"] = lambda patch: (
                            self._set_live_progress(job_id, patch)
                        )
                        pending_dynamic_units = execution_plan.pop(
                            "_pending_dynamic_progress_units", None
                        )
                        if pending_dynamic_units:
                            data_job_pg.register_dynamic_progress_units(
                                self.config,
                                job_id=job_id,
                                units=pending_dynamic_units,
                            )
                            current_plan.pop("_pending_dynamic_progress_units", None)
                        if (
                            current_plan.get("mode") == "INITIALIZE"
                            and current_plan.get("initialization_mode")
                            == "RESET_ALL_BUSINESS_FACTS"
                        ):
                            progress_job = data_job_pg.read_job(
                                self.config, job_id=job_id
                            )
                            reset_progress = [
                                item
                                for item in (progress_job or {}).get("progress", ())
                                if item.get("stage_code") == "BUSINESS_RESET"
                            ]
                            reset_already_completed = bool(reset_progress) and all(
                                item.get("status") == "CLEARED"
                                for item in reset_progress
                            )
                            expected_input_fingerprint = (
                                None
                                if reset_already_completed
                                else data_job_pg.read_reset_preflight_fingerprint(
                                    self.config, job_id=job_id
                                )
                            )
                            prepared = _prepare_reset_source_inputs(
                                self.config,
                                current_plan,
                                job_id=job_id,
                                expected_preflight_fingerprint=expected_input_fingerprint,
                                reset_already_completed=reset_already_completed,
                                live_progress_callback=execution_plan[
                                    "_live_progress_callback"
                                ],
                            )
                            prepared_reset_inputs = prepared
                            if not reset_already_completed:
                                data_job_pg.bind_reset_preflight_fingerprint(
                                    self.config,
                                    job_id=job_id,
                                    fingerprint=prepared["preflight_fingerprint"],
                                )
                            execution_plan["_prepared_baostock_reset_inputs"] = (
                                prepared_reset_inputs
                            )
                            execution_plan["_prepared_sector_snapshots"] = prepared[
                                "sector_snapshots"
                            ]
                            if not reset_already_completed:
                                reset_units = [
                                    unit
                                    for unit in current_plan.get("stage_units", ())
                                    if unit.get("stage_code") == "BUSINESS_RESET"
                                ]
                                begin_callback = self._begin_units
                                begin_callback(job_id=job_id, units=reset_units)
                                preview = current_plan.get("reset_preview")
                                if not isinstance(preview, Mapping):
                                    raise DataJobError(
                                        "RESET_PREVIEW_REQUIRED",
                                        "清理前缺少完整业务事实影响预览。",
                                        status=409,
                                    )
                                self._set_live_progress(
                                    job_id,
                                    {
                                        "stage_code": "BUSINESS_RESET",
                                        "stage_label": f"正在事务清理业务事实表（共 {len(preview.get('affected_tables', ()))} 张）",
                                        "phase": "PERSISTING",
                                    },
                                )
                                expected_counts = {
                                    str(item["table"]): int(item["row_count"])
                                    for item in preview.get("affected_tables", ())
                                }
                                reset_result = business_reset_pg.clear_business_facts(
                                    self.config,
                                    job_id=job_id,
                                    expected_preview_fingerprint=str(
                                        preview.get("reset_preview_fingerprint") or ""
                                    ),
                                    expected_table_counts=expected_counts,
                                    target_sessions=tuple(
                                        preview.get("target_sessions", ())
                                    ),
                                    source_modules=tuple(
                                        preview.get("source_modules", ())
                                    ),
                                    history_session_count=int(
                                        preview.get("history_session_count") or 0
                                    ),
                                    module_output_session_counts=preview.get(
                                        "module_output_session_counts", {}
                                    ),
                                )
                                deleted_rows = reset_result.get(
                                    "deleted_rows_by_table", {}
                                )
                                for unit in reset_units:
                                    data_job_pg.mark_business_reset_progress(
                                        self.config,
                                        job_id=job_id,
                                        target_session=unit["target_session"],
                                        business_table=unit["business_table"],
                                        deleted_rows=int(
                                            deleted_rows.get(unit["business_table"], 0)
                                        ),
                                    )
                        if current_plan.get("operation") in _CLEANUP_OPERATIONS:
                            cleanup_result = _execute_derived_cleanup(
                                config=self.config,
                                job_id=job_id,
                                plan=current_plan,
                                begin_callback=self._begin_units,
                            )
                            self._clear_all_process_caches()
                            if current_plan.get("operation") == "CLEAR_DERIVED":
                                data_job_pg.finish_job(self.config, job_id=job_id)
                                return
                            # P05：CLEAR_AND_REGENERATE 消费 clear_derived_module 真实返回的涨停专题失效范围，
                            # 仅对确实被删/标待核的 <= cutoff 后继动态登记并传入后续生产链，不依赖旧 progress。
                            cleanup_limit_inv = (
                                cleanup_result.get("limit_invalidation")
                                if isinstance(cleanup_result, Mapping)
                                else None
                            )
                            cleanup_rec_map = (
                                cleanup_limit_inv.get("recompute_sessions_by_table")
                                if isinstance(cleanup_limit_inv, Mapping)
                                else None
                            )
                            if isinstance(cleanup_rec_map, Mapping) and cleanup_rec_map:
                                dyn_cleanup_units, _, _ = (
                                    _apply_dynamic_recompute_units_to_plan(
                                        execution_plan,
                                        recompute_sessions_by_table=cleanup_rec_map,
                                        base_modules=set(
                                            execution_plan.get("base_modules") or ()
                                        ),
                                        research_modules=set(
                                            execution_plan.get("research_modules") or ()
                                        ),
                                    )
                                )
                                if dyn_cleanup_units:
                                    data_job_pg.register_dynamic_progress_units(
                                        self.config,
                                        job_id=job_id,
                                        units=dyn_cleanup_units,
                                    )
                                execution_plan["_cleanup_limit_recompute_by_table"] = {
                                    str(k): list(v)
                                    for k, v in cleanup_rec_map.items()
                                    if v
                                }
                        effective_plan_cutoff = (
                            date.fromisoformat(str(execution_plan["research_cutoff"]))
                            if isinstance(execution_plan.get("research_cutoff"), str)
                            and execution_plan.get("research_cutoff")
                            else self.research_cutoff
                        )
                        _execute_shared_production_chain(
                            config=self.config,
                            job_id=job_id,
                            plan=execution_plan,
                            progress_callback=lambda **kwargs: (
                                self._record_verified_unit(
                                    research_cutoff=effective_plan_cutoff,
                                    **kwargs,
                                )
                            ),
                            begin_callback=self._begin_units,
                        )
                        data_job_pg.finish_job(self.config, job_id=job_id)
                        return
                    except Exception as error:  # noqa: BLE001
                        error_code = extract_error_code(error)
                        error_message = self._sanitize_error_message(
                            error, max_len=1000
                        )
                        err_kind, friendly_msg = self._classify_baostock_retry_error(
                            error_code, error_message
                        )
                        if err_kind == "BLACKLIST_STOP":
                            from stock_a.application.trading_day_resolver import (
                                record_baostock_risk_control_block,
                            )

                            record_baostock_risk_control_block(
                                error_message=friendly_msg
                            )
                            data_job_pg.fail_job(
                                self.config,
                                job_id=job_id,
                                status="FAILED",
                                error_code="BAOSTOCK_IP_BLACKLIST_10001011",
                                error_message=friendly_msg,
                            )
                            return
                        if err_kind == "TRANSIENT_RETRY" and retry_attempt < len(
                            retry_schedule
                        ):
                            delay_s = float(retry_schedule[retry_attempt])
                            retry_attempt += 1
                            next_at = (
                                _current_shanghai_datetime()
                                + timedelta(seconds=delay_s)
                            ).isoformat()
                            self._retry_wake_event.clear()
                            self._set_live_progress(
                                job_id,
                                {
                                    "stage_code": "WAITING_RETRY",
                                    "stage_label": (
                                        f"外部来源异常，等待自动断点续跑（第 {retry_attempt}/{len(retry_schedule)} 次）"
                                    ),
                                    "phase": "WAITING_RETRY",
                                    "detail": (
                                        f"将在约 {max(1, int(round(delay_s / 60)))} 分钟后自动续跑"
                                        if delay_s >= 60
                                        else f"将在 {int(round(delay_s))} 秒后自动续跑"
                                    ),
                                    "retry_state": {
                                        "waiting": True,
                                        "attempt": retry_attempt,
                                        "max_attempts": len(retry_schedule),
                                        "delay_seconds": delay_s,
                                        "next_retry_at": next_at,
                                        "last_error_code": error_code,
                                        "last_error_message": error_message,
                                    },
                                },
                            )
                            self._retry_wake_event.wait(timeout=delay_s)
                            if self._retry_cancel_requested:
                                data_job_pg.fail_job(
                                    self.config,
                                    job_id=job_id,
                                    status="FAILED",
                                    error_code="RETRY_CANCELLED_BY_USER",
                                    error_message=(
                                        f"用户已取消等待自动续跑（上次错误：[{error_code}] {error_message}）"
                                    )[:1000],
                                )
                                return
                            need_sync_before_retry = True
                            continue
                        if err_kind == "TRANSIENT_RETRY" and retry_attempt >= len(
                            retry_schedule
                        ):
                            data_job_pg.fail_job(
                                self.config,
                                job_id=job_id,
                                status="FAILED",
                                error_code="BAOSTOCK_RETRY_EXHAUSTED",
                                error_message=(
                                    f"自动断点续跑重试次数已耗尽（已重试 {retry_attempt}/{len(retry_schedule)} 次，"
                                    f"最后错误：[{error_code}] {error_message}）"
                                )[:1000],
                            )
                            return
                        status = (
                            "BLOCKED"
                            if error_code.startswith(("BLOCKED_", "NOT_AUTHORIZED"))
                            else "FAILED"
                        )
                        data_job_pg.fail_job(
                            self.config,
                            job_id=job_id,
                            status=status,
                            error_code=error_code,
                            error_message=error_message,
                        )
                        return
        finally:
            prepared_reset_inputs = None
            self._clear_live_progress(job_id)
            self._clear_all_process_caches()

    def _begin_units(self, *, job_id: UUID, units: Sequence[Mapping[str, Any]]) -> None:
        if units:
            first = units[0]
            stage_code = str(first.get("stage_code") or "")
            base_stage = stage_code.split(":", 1)[0]
            stage_label = _STAGE_LABELS.get(stage_code) or _STAGE_LABELS.get(
                base_stage, stage_code
            )
            sessions = sorted(
                {
                    u["target_session"].isoformat()
                    if isinstance(u.get("target_session"), date)
                    else str(u.get("target_session") or "")
                    for u in units
                    if u.get("target_session")
                }
            )
            self._set_live_progress(
                job_id,
                {
                    "stage_code": stage_code,
                    "stage_label": stage_label,
                    "business_table": str(first.get("business_table") or "") or None,
                    "phase": "RUNNING",
                    "current_session": sessions[-1] if sessions else None,
                    "session_range": (
                        f"{sessions[0]} 至 {sessions[-1]}"
                        if len(sessions) > 1
                        else (sessions[0] if sessions else None)
                    ),
                    "active_unit_count": len(units),
                    "directory_progress": None,
                },
            )
        data_job_pg.mark_progress_running_batch(self.config, job_id=job_id, units=units)

    def _record_verified_unit(
        self,
        *,
        job_id: UUID,
        stage_code: str,
        target_session: date,
        business_table: str,
        source_capture_id: int | None,
        profile_history_session_count: int | None,
        d1_history_session_count: int | None,
        expected_rows: int | None,
        inserted_rows: int,
        updated_rows: int = 0,
        quality_status: str | None,
        no_change: bool = False,
        profile_revision: str | None = None,
        producer_version: str | Sequence[str] | None = None,
        calendar_revision: str | None = None,
        sector_snapshot_ids: Mapping[str, int] | None = None,
        followup_target_sessions: Sequence[date] | None = None,
        rule_ids: Sequence[str] | None = None,
        time_lane: str | None = None,
        warning_code: str | None = None,
        warning_message: str | None = None,
        research_cutoff: date | None = None,
    ) -> None:
        scope_rule_ids = tuple(sorted(set(rule_ids))) if rule_ids is not None else None
        scope_followup_sessions = (
            tuple(sorted(set(followup_target_sessions)))
            if followup_target_sessions is not None
            else None
        )
        stored_producer_version = (
            "|".join(str(value) for value in producer_version)
            if isinstance(producer_version, Sequence)
            and not isinstance(producer_version, (str, bytes))
            else producer_version
        )
        ind_id = (
            sector_snapshot_ids.get("INDUSTRY")
            if isinstance(sector_snapshot_ids, Mapping)
            else None
        )
        con_id = (
            sector_snapshot_ids.get("CONCEPT")
            if isinstance(sector_snapshot_ids, Mapping)
            else None
        )
        running = data_job_pg.mark_progress_running(
            self.config,
            job_id=job_id,
            stage_code=stage_code,
            target_session=target_session,
            business_table=business_table,
            source_capture_id=source_capture_id,
            profile_revision=profile_revision,
            producer_version=stored_producer_version,
            calendar_revision=calendar_revision,
            industry_snapshot_id=ind_id,
            concept_snapshot_id=con_id,
        )
        actual_rows = data_job_pg.read_business_table_count(
            self.config,
            business_table=business_table,
            target_session=target_session,
            research_cutoff=research_cutoff or self.research_cutoff,
            # J03：stock.source_raw_daily 允许同日多合法捕获并存（如已退市股复用旧捕获、稀疏补缺、单股除权换基），
            # 双坐标覆盖完整性已由 _check_baostock_prices_window_complete 逐日核验，此处按业务日统计合法全集行数。
            source_capture_id=(
                None
                if business_table == "stock.source_raw_daily"
                else source_capture_id
            ),
            profile_history_session_count=profile_history_session_count,
            d1_history_session_count=d1_history_session_count,
            producer_version=producer_version,
            calendar_revision=calendar_revision,
            sector_snapshot_ids=sector_snapshot_ids,
            followup_target_sessions=followup_target_sessions,
            rule_ids=rule_ids,
            time_lane=time_lane,
        )
        if not running:
            previous = data_job_pg.read_progress_unit(
                self.config,
                job_id=job_id,
                stage_code=stage_code,
                target_session=target_session,
                business_table=business_table,
            )
            expected_identity = {
                "source_capture_id": source_capture_id,
                "profile_revision": profile_revision,
                "producer_version": stored_producer_version,
                "profile_history_session_count": profile_history_session_count,
                "d1_history_session_count": d1_history_session_count,
                "calendar_revision": calendar_revision,
                "industry_snapshot_id": (
                    sector_snapshot_ids.get("INDUSTRY")
                    if isinstance(sector_snapshot_ids, Mapping)
                    else None
                ),
                "concept_snapshot_id": (
                    sector_snapshot_ids.get("CONCEPT")
                    if isinstance(sector_snapshot_ids, Mapping)
                    else None
                ),
                "rule_ids": list(scope_rule_ids) if scope_rule_ids else None,
                "followup_target_sessions": (
                    list(scope_followup_sessions) if scope_followup_sessions else None
                ),
            }
            previous_rules = previous.get("rule_ids") if previous else None
            previous_followups = (
                previous.get("followup_target_sessions") if previous else None
            )
            if previous is not None:
                previous["rule_ids"] = (
                    list(sorted(set(previous_rules))) if previous_rules else None
                )
                previous["followup_target_sessions"] = (
                    list(sorted(set(previous_followups)))
                    if previous_followups
                    else None
                )
            identity_matches = previous is not None and all(
                previous.get(key) == value for key, value in expected_identity.items()
            )
            if (
                previous is None
                or previous.get("verified_rows") != actual_rows
                or not identity_matches
            ):
                identity_differences = {
                    key: {
                        "stored": str(previous.get(key))[:160]
                        if previous is not None
                        else None,
                        "current": str(value)[:160],
                    }
                    for key, value in expected_identity.items()
                    if previous is None or previous.get(key) != value
                }
                raise DataJobError(
                    "DATA_JOB_READBACK_IDENTITY_CHANGED",
                    "已核验进度与本次读回身份不一致："
                    f"stage={stage_code}，target={target_session.isoformat()}，"
                    f"table={business_table}，actual_rows={actual_rows}，"
                    f"stored_verified_rows={previous.get('verified_rows') if previous is not None else None}，"
                    f"identity_differences={identity_differences}。",
                    status=409,
                )
            return
        data_job_pg.mark_progress_verified(
            self.config,
            job_id=job_id,
            stage_code=stage_code,
            target_session=target_session,
            business_table=business_table,
            verified_rows=actual_rows,
            inserted_rows=inserted_rows,
            updated_rows=updated_rows,
            expected_rows=expected_rows,
            quality_status=quality_status,
            source_capture_id=source_capture_id,
            profile_revision=profile_revision,
            producer_version=stored_producer_version,
            profile_history_session_count=profile_history_session_count,
            d1_history_session_count=d1_history_session_count,
            calendar_revision=calendar_revision,
            industry_snapshot_id=ind_id,
            concept_snapshot_id=con_id,
            rule_ids=scope_rule_ids,
            followup_target_sessions=scope_followup_sessions,
            no_change=no_change,
            warning_code=warning_code,
            warning_message=warning_message,
        )


def _prepare_reset_resume_inputs_from_persisted_capture(
    config: Mapping[str, Any],
    plan: Mapping[str, Any],
    *,
    job_id: UUID,
    sessions: tuple[date, ...],
    cutoff: date,
    budget: Mapping[str, Any],
) -> dict[str, Any]:
    """在清理后的续跑中，仅从PG已闭合的捕获与价格行恢复。"""
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from stock_a.sources.baostock.identity import (
        classify_baostock_board,
        normalize_baostock_symbol,
        parse_baostock_optional_date,
    )
    from stock_a.sources.tdx.remote_sector import (
        fetch_remote_sector_files,
        remote_sector_source_inputs,
        validate_remote_sector_files,
    )
    from stock_a.sources.tdx.sector_members import (
        parse_remote_sector_source_inputs_with_status,
    )
    from stock_a.storage.postgres import baostock_price_facts, source_raw
    from stock_a.storage.postgres.tdx_sector_members import _validate_limits

    saved_job = data_job_pg.read_job(config, job_id=job_id)
    source_capture_id = (
        saved_job.get("source_capture_id") if isinstance(saved_job, Mapping) else None
    )
    if type(source_capture_id) is not int or source_capture_id <= 0:
        raise DataJobError(
            "RESET_RESUME_CAPTURE_MISSING",
            "既有重初始化任务没有已存BaoStock捕获；拒绝重复请求价格或推断证券池。",
            status=409,
        )
    roster = baostock_price_facts.read_baostock_capture_roster(
        dict(config), source_capture_id=source_capture_id, cutoff=cutoff
    )
    if (
        roster.get("status") != "AVAILABLE"
        or roster.get("source_capture_id") != source_capture_id
        or roster.get("range_start_session") != sessions[0].isoformat()
        or roster.get("range_end_session") != sessions[-1].isoformat()
        or roster.get("requested_symbol_count") != len(roster.get("symbols", ()))
    ):
        raise DataJobError(
            "RESET_RESUME_CAPTURE_SCOPE_INVALID",
            "已存BaoStock捕获证券池、会话范围或配对请求目录未闭合；不重发价格请求。",
            status=409,
        )

    roster_rows = tuple(roster.get("symbols", ()))
    universe = tuple(
        sorted(
            str(item.get("source_symbol"))
            for item in roster_rows
            if isinstance(item, Mapping) and isinstance(item.get("source_symbol"), str)
        )
    )
    if (
        len(universe) != len(roster_rows)
        or not universe
        or len(set(universe)) != len(universe)
        or any(normalize_baostock_symbol(symbol) != symbol for symbol in universe)
    ):
        raise DataJobError(
            "RESET_RESUME_CAPTURE_SYMBOLS_INVALID",
            "已存BaoStock捕获证券代码集合无效或重复；不重发价格请求。",
            status=409,
        )

    eligible_sessions_by_symbol: dict[str, tuple[date, ...]] = {}
    board_by_symbol: dict[str, str] = {}
    board_counts: dict[str, int] = {}
    for item in roster_rows:
        symbol = str(item["source_symbol"])
        board_identity = classify_baostock_board(symbol)
        coordinates = item.get("coordinates")
        if (
            board_identity is None
            or board_identity[1] not in {"MAIN_BOARD", "GEM", "STAR_BOARD"}
            or item.get("eligible_windows_match") is not True
            or item.get("request_complete") is not True
            or not isinstance(coordinates, Mapping)
            or set(coordinates) != {"RAW_UNADJUSTED", "FORWARD_ADJUSTED"}
            or any(
                coordinates[coordinate].get("request_status")
                not in {"COMPLETED", "NO_DATA"}
                for coordinate in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED")
            )
        ):
            raise DataJobError(
                "RESET_RESUME_CAPTURE_REQUESTS_INCOMPLETE",
                f"已存捕获{symbol}的板别、RAW/QFQ请求或有效窗口未闭合；不重发价格请求。",
                status=409,
            )
        try:
            eligible_start = date.fromisoformat(item["eligible_start_session"])
            eligible_end = date.fromisoformat(item["eligible_end_session"])
        except (KeyError, TypeError, ValueError) as error:
            raise DataJobError(
                "RESET_RESUME_ELIGIBLE_WINDOW_INVALID",
                f"已存捕获{symbol}的官方会话有效窗口无效。",
                status=409,
            ) from error
        eligible = tuple(
            day for day in sessions if eligible_start <= day <= eligible_end
        )
        if not eligible:
            raise DataJobError(
                "RESET_RESUME_ELIGIBLE_WINDOW_EMPTY",
                f"已存捕获{symbol}在当前价格会话窗口内没有有效交易会话。",
                status=409,
            )
        eligible_sessions_by_symbol[symbol] = eligible
        board_by_symbol[symbol] = board_identity[1]
        board_counts[board_identity[1]] = board_counts.get(board_identity[1], 0) + 1

    names_snapshot = baostock_price_facts.read_baostock_basic_names_for_capture(
        dict(config),
        source_capture_id=source_capture_id,
        expected_symbols=universe,
    )
    names = tuple(names_snapshot.get("names", ()))
    named_symbols = tuple(
        sorted(
            normalize_baostock_symbol(item.get("code"))
            for item in names
            if isinstance(item, Mapping)
        )
    )
    if (
        names_snapshot.get("status") != "AVAILABLE"
        or named_symbols != universe
        or len(names) != len(universe)
    ):
        raise DataJobError(
            "RESET_RESUME_BASIC_NAMES_INCOMPLETE",
            "已存BaoStock基本资料名称快照与捕获证券集合不一致。",
            status=409,
        )

    captured_at = names_snapshot.get("captured_at")
    if (
        not isinstance(captured_at, datetime)
        or captured_at.tzinfo is None
        or captured_at.utcoffset() is None
    ):
        raise DataJobError(
            "RESET_RESUME_BASIC_NAMES_CLOCK_INVALID",
            "已存BaoStock名称快照缺少真实带时区捕获时钟。",
            status=409,
        )

    capture_uuid = UUID(str(roster.get("capture_uuid")))
    from stock_a.storage.postgres.baostock_price_facts import (
        paired_baostock_capture_uuid,
    )

    expected_capture_uuid = paired_baostock_capture_uuid(
        sessions[0], sessions[-1], universe
    )
    if capture_uuid != expected_capture_uuid:
        raise DataJobError(
            "RESET_RESUME_CAPTURE_UUID_MISMATCH",
            "已存BaoStock捕获UUID与其会话窗口和证券总体不一致。",
            status=409,
        )

    expected_rows_by_session = {
        day: sum(day in eligible for eligible in eligible_sessions_by_symbol.values())
        for day in sessions
    }
    with source_raw._transaction(config, write=False, statement_timeout_ms=30000) as (
        _connection,
        cursor,
        _scope,
    ):
        cursor.execute(
            """SELECT session_date,count(*)::bigint
               FROM stock.source_raw_daily WHERE source_capture_id=%s
               GROUP BY session_date ORDER BY session_date""",
            (source_capture_id,),
        )
        actual_rows_by_session = {row[0]: int(row[1]) for row in cursor.fetchall()}
    _require_persisted_baostock_session_rows(
        actual_rows_by_session, expected_rows_by_session
    )
    # PG中的RAW/QFQ规范行和配对捕获目录是本路径唯一的来源事实与恢复依据。

    from stock_a.application.tdx_sector_members import (
        read_tdx_sector_source_snapshot_catalog,
    )

    planned_pair = plan.get("sector_snapshot_pair")
    snapshot_ids = (
        planned_pair.get("snapshot_ids") if isinstance(planned_pair, Mapping) else None
    )
    if (
        not isinstance(snapshot_ids, Mapping)
        or set(snapshot_ids) != {"INDUSTRY", "CONCEPT"}
        or any(type(value) is not int or value <= 0 for value in snapshot_ids.values())
        or snapshot_ids["INDUSTRY"] == snapshot_ids["CONCEPT"]
    ):
        raise DataJobError(
            "RESET_RESUME_SECTOR_SNAPSHOT_PAIR_INVALID",
            "既有PG恢复任务缺少已验证的行业/GN快照身份；不重复请求来源。",
            status=409,
        )
    try:
        catalog = read_tdx_sector_source_snapshot_catalog(dict(config))
        if catalog.get("status") != "AVAILABLE":
            raise ValueError("PG行业/GN快照目录不可用")
        catalog_by_id = {
            int(item["snapshot_id"]): item
            for item in catalog.get("snapshots", ())
            if isinstance(item, Mapping) and type(item.get("snapshot_id")) is int
        }
        expected_kind = {
            "INDUSTRY": "TDX_TDXHY_CFG",
            "CONCEPT": "TDX_INFOHARBOR_BLOCK_DAT",
        }
        snapshots = []
        for kind in ("INDUSTRY", "CONCEPT"):
            item = catalog_by_id.get(snapshot_ids[kind])
            if (
                not isinstance(item, Mapping)
                or item.get("source_kind") != expected_kind[kind]
                or int(item.get("catalog_rows", 0)) <= 0
                or int(item.get("member_rows", 0)) <= 0
                or int(item.get("invalid_membership_quality_rows", 0)) != 0
            ):
                raise ValueError(f"既有{kind}快照身份或PG读回不完整")
            snapshots.append(dict(item))
    except Exception as error:
        raise DataJobError(
            "RESET_RESUME_SECTOR_PREFLIGHT_FAILED",
            "既有PG行业/GN成员快照未闭合；恢复时不重复请求行业来源。",
            status=503,
        ) from error
    sector_file_fingerprint = {
        "reuse_existing_pg_snapshot_ids": {
            kind: snapshot_ids[kind] for kind in ("INDUSTRY", "CONCEPT")
        },
        "snapshots": [
            {
                key: item.get(key)
                for key in (
                    "snapshot_id",
                    "source_kind",
                    "observed_at",
                    "parse_contract_version",
                    "source_quality",
                    "catalog_rows",
                    "member_rows",
                )
            }
            for item in snapshots
        ],
    }
    max_api = int(budget["max_api_calls_per_batch"])
    max_logins = int(budget["max_login_batches"])
    preflight = {
        "mode": "PERSISTED_CAPTURE_RESUME",
        "status": "EXISTING_CAPTURE_COMPLETE",
        "completion_status": "PERSISTED_CAPTURE_COMPLETE",
        "identity_requests_performed": False,
        "price_requests_performed": False,
        "source_network_called": False,
        "requested_symbols": len(universe),
        "target_sessions": [day.isoformat() for day in sessions],
        "price_api_calls": 0,
        "planned_price_api_calls": 0,
        "identity_api_calls": 0,
        "planned_total_api_calls": 0,
        "identity_login_batches": 0,
        "price_login_batches": 0,
        "planned_initial_price_login_batches": 0,
        "planned_total_login_batches": 0,
        "max_login_batches": max_logins,
        "max_api_calls_per_batch": max_api,
        "effective_total_api_budget": max_logins * max_api,
        "effective_price_retry_attempts": 0,
        "full_capture_deferred_until_after_clear": True,
        "source_requests_repeated_after_clear": False,
        "capture_reused": True,
    }
    identity = {
        "status": "REUSED_PERSISTED_BAOSTOCK_CAPTURE",
        "request_completed_at": captured_at.isoformat(),
        "login_attempted": False,
        "verified_source_capture_id": None,
        "source_capture_id": source_capture_id,
        "capture_uuid": str(capture_uuid),
    }
    fingerprint_material = {
        "contract": "STOCK_A_RESET_PERSISTED_CAPTURE_RESUME_R1",
        "source_capture_id": source_capture_id,
        "capture_uuid": str(capture_uuid),
        "target_sessions": [day.isoformat() for day in sessions],
        "source_symbols": list(universe),
        "basic_names_capture_clock": captured_at.isoformat(),
        "sector_parse_contract": "|".join(
            sorted(str(item["parse_contract_version"]) for item in snapshots)
        ),
        "sector_sources": sector_file_fingerprint,
    }
    preflight_fingerprint = hashlib.sha256(
        json.dumps(
            fingerprint_material,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()
    return {
        "identity_snapshot": identity,
        "source_symbols": universe,
        "eligible_sessions_by_symbol": eligible_sessions_by_symbol,
        "board_by_symbol": board_by_symbol,
        "board_counts": board_counts,
        "basic_names": names,
        "price_preflight": preflight,
        "capture_uuid": capture_uuid,
        "price_preflight_symbols": universe,
        "preflight_login_batches": 0,
        "price_preflight_sessions": sessions,
        "sector_snapshots": {
            "reuse_existing_snapshot_ids": {
                kind: snapshot_ids[kind] for kind in ("INDUSTRY", "CONCEPT")
            }
        },
        "sector_source_root": "PG_EXISTING_TDX_SOURCE_SNAPSHOTS",
        "sector_source_fingerprint": sector_file_fingerprint,
        "preflight_fingerprint": preflight_fingerprint,
        "preflight_status": "REUSED_PERSISTED_PAIRED_CAPTURE",
        "source_request_performed": False,
    }


def _prepare_reset_source_inputs(
    config: Mapping[str, Any],
    plan: Mapping[str, Any],
    *,
    job_id: UUID,
    expected_preflight_fingerprint: str | None = None,
    reset_already_completed: bool = False,
    live_progress_callback: Any = None,
) -> dict[str, Any]:
    """清理前完成BaoStock双坐标小样本与TDX成员来源预检。"""
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from stock_a.application.baostock_daily_jobs import (
        BaoStockDailyJobError,
        fetch_baostock_price_window,
    )
    from stock_a.sources.baostock.client import query_identity_reference
    from stock_a.sources.baostock.evidence import _UNITS as documented_units
    from stock_a.sources.baostock.identity import (
        classify_baostock_board,
        normalize_baostock_symbol,
        parse_baostock_optional_date,
    )
    from stock_a.sources.tdx.remote_sector import (
        fetch_remote_sector_files,
        remote_sector_source_inputs,
        validate_remote_sector_files,
    )
    from stock_a.sources.tdx.sector_members import (
        parse_remote_sector_source_inputs_with_status,
    )
    from stock_a.storage.postgres.tdx_sector_members import _validate_limits

    sessions = tuple(
        date.fromisoformat(value) for value in plan.get("raw_history_sessions", ())
    )
    cutoff = date.fromisoformat(plan["research_cutoff"])
    if (
        not isinstance(job_id, UUID)
        or not sessions
        or tuple(sorted(set(sessions))) != sessions
        or sessions[-1] > cutoff
        or any(session > cutoff for session in sessions)
    ):
        raise DataJobError(
            "RESET_PRICE_WINDOW_INVALID",
            "清理预检要求完整、递增且不超过预算的BaoStock官方价格窗口。",
            status=409,
        )
    _calendar_id, _calendar_revision, official_sessions = _load_official_sessions(
        cutoff
    )
    if any(session not in official_sessions for session in sessions):
        raise DataJobError(
            "RESET_PRICE_WINDOW_NOT_OFFICIAL",
            "清理预检窗口包含非官方会话；现有业务事实保持不变。",
            status=409,
        )

    source_policy = config.get("source_policy")
    primary = (
        source_policy.get("baostock_primary")
        if isinstance(source_policy, Mapping)
        else None
    )
    request_budget = (
        primary.get("request_budget") if isinstance(primary, Mapping) else None
    )
    if not isinstance(request_budget, Mapping):
        raise DataJobError(
            "RESET_BAOSTOCK_POLICY_INVALID",
            "清理预检缺少BaoStock唯一来源请求预算；现有业务事实保持不变。",
            status=409,
        )
    budget = dict(request_budget)
    required_budget = {
        "max_login_batches",
        "max_api_calls_per_batch",
        "query_timeout_seconds",
        "max_identity_total_seconds",
        "max_history_session_count",
        "max_retry_attempts",
        "retry_backoff_seconds",
    }
    if (
        set(budget) != required_budget
        or type(budget.get("max_login_batches")) is not int
        or not 1 <= budget["max_login_batches"] <= 1000
        or type(budget.get("max_api_calls_per_batch")) is not int
        or not 1 <= budget["max_api_calls_per_batch"] <= 100
        or type(budget.get("max_history_session_count")) is not int
        or not 1 <= budget["max_history_session_count"] <= 250
        or len(sessions) > budget.get("max_history_session_count", 0)
        or type(budget.get("max_retry_attempts")) is not int
        or not 0 <= budget["max_retry_attempts"] <= 3
        or isinstance(budget.get("query_timeout_seconds"), bool)
        or not isinstance(budget.get("query_timeout_seconds"), (int, float))
        or not 0.2 <= float(budget["query_timeout_seconds"]) <= 30
        or isinstance(budget.get("max_identity_total_seconds"), bool)
        or not isinstance(budget.get("max_identity_total_seconds"), (int, float))
        or not 0.5 <= float(budget["max_identity_total_seconds"]) <= 120
        or isinstance(budget.get("retry_backoff_seconds"), bool)
        or not isinstance(budget.get("retry_backoff_seconds"), (int, float))
        or not 0 <= float(budget["retry_backoff_seconds"]) <= 60
    ):
        raise DataJobError(
            "RESET_BAOSTOCK_POLICY_INVALID",
            "清理预检的BaoStock来源预算超出有界合同；现有业务事实保持不变。",
            status=409,
        )

    if reset_already_completed:
        return _prepare_reset_resume_inputs_from_persisted_capture(
            config,
            plan,
            job_id=job_id,
            sessions=sessions,
            cutoff=cutoff,
            budget=budget,
        )

    target_text = sessions[-1].isoformat()
    try:
        identity = _query_identity_reference_with_retry(
            query_identity_reference,
            target_text,
            max_retry_attempts=int(budget["max_retry_attempts"]),
            retry_backoff_seconds=float(budget["retry_backoff_seconds"]),
            live_progress_callback=live_progress_callback,
            stage_code="BUSINESS_RESET",
            stage_label="清理前核验：BaoStock 身份与全市场名录",
            timeout_seconds=float(budget["query_timeout_seconds"]),
            max_total_seconds=float(budget["max_identity_total_seconds"]),
            config=config,
            basic_rows_valid=_basic_cache_rows_valid,
            directory_rows_valid=_directory_cache_rows_valid,
        )
    except Exception as error:
        raise DataJobError(
            "RESET_BAOSTOCK_IDENTITY_PREFLIGHT_FAILED",
            "清理前BaoStock身份与动态证券名录预检失败；现有业务事实保持不变。",
            status=503,
        ) from error
    calls = identity.get("calls") if isinstance(identity, Mapping) else None
    basic = calls.get("stock_basic") if isinstance(calls, Mapping) else None
    daily_lists = calls.get("all_stock") if isinstance(calls, Mapping) else None
    target_list = (
        daily_lists.get(target_text) if isinstance(daily_lists, Mapping) else None
    )

    def identity_stage_summary(value: Any) -> str:
        if not isinstance(value, Mapping):
            return "MISSING"
        return "/".join(
            (
                str(value.get("status", "UNKNOWN")),
                f"complete={value.get('complete')}",
                f"code={value.get('query_error_code')}",
                f"local={value.get('local_error')}",
                f"rows={value.get('rows_seen', len(value.get('rows', ())))}",
            )
        )

    if (
        not isinstance(identity, Mapping)
        or identity.get("status") != "RESPONSE_RECEIVED"
        or identity.get("login_attempted") is not True
        or identity.get("logout_attempted") is not True
        or identity.get("logout_error_code") != "0"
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
        or not {"code", "code_name", "tradeStatus"}.issubset(
            set(target_list["response_fields"])
        )
        or not isinstance(target_list.get("rows"), list)
    ):
        identity_summary = (
            f"status={identity.get('status', 'UNKNOWN') if isinstance(identity, Mapping) else 'MISSING'}; "
            f"reason={str(identity.get('reason', ''))[:180] if isinstance(identity, Mapping) else ''}; "
            f"login={identity.get('login_error_code') if isinstance(identity, Mapping) else None}; "
            f"logout={identity.get('logout_error_code') if isinstance(identity, Mapping) else None}; "
            f"verified_capture={identity.get('verified_source_capture_id') if isinstance(identity, Mapping) else None}; "
            f"basic[{identity_stage_summary(basic)}]; "
            f"all_stock[{identity_stage_summary(target_list)}]"
        )
        raise DataJobError(
            "RESET_BAOSTOCK_IDENTITY_PREFLIGHT_INCOMPLETE",
            "BaoStock身份、基本资料或目标日名录未完整真实返回；"
            f"现有业务事实保持不变。{identity_summary}",
            status=503,
        )

    identity_completed_at = identity.get("request_completed_at")
    try:
        identity_completed = datetime.fromisoformat(identity_completed_at)
    except (TypeError, ValueError) as error:
        raise DataJobError(
            "RESET_BAOSTOCK_IDENTITY_CLOCK_INVALID",
            "BaoStock清理前身份目录响应时钟无效，原业务事实保留。",
            status=503,
        ) from error
    if identity_completed.tzinfo is None or identity_completed.utcoffset() is None:
        raise DataJobError(
            "RESET_BAOSTOCK_IDENTITY_CLOCK_INVALID",
            "BaoStock清理前身份目录响应时钟缺少时区，原业务事实保留。",
            status=503,
        )

    basic_by_symbol: dict[str, Mapping[str, Any]] = {}
    for row in basic["rows"]:
        if not isinstance(row, Mapping):
            raise DataJobError(
                "RESET_BAOSTOCK_BASIC_ROW_INVALID",
                "BaoStock基本资料行无效。",
                status=503,
            )
        symbol = normalize_baostock_symbol(row.get("code"))
        if symbol is None:
            raise DataJobError(
                "RESET_BAOSTOCK_BASIC_CODE_INVALID",
                "BaoStock基本资料含无法规范化的来源代码；不能静默缩小身份分母。",
                status=503,
            )
        if row.get("type") not in _BAOSTOCK_KNOWN_SECURITY_TYPES:
            raise DataJobError(
                "RESET_BAOSTOCK_SECURITY_TYPE_UNKNOWN",
                f"BaoStock基本资料证券{symbol}类型缺失或不在已登记值域；不能从来源分母静默排除。",
                status=503,
            )
        if symbol in basic_by_symbol:
            raise DataJobError(
                "RESET_BAOSTOCK_BASIC_DUPLICATE",
                "BaoStock基本资料代码重复。",
                status=503,
            )
        basic_by_symbol[symbol] = row

    target_symbols: set[str] = set()
    target_trade_status_by_symbol: dict[str, str] = {}
    for row in target_list["rows"]:
        if not isinstance(row, Mapping):
            raise DataJobError(
                "RESET_BAOSTOCK_TARGET_LIST_ROW_INVALID",
                "BaoStock目标日名录行无效。",
                status=503,
            )
        symbol = normalize_baostock_symbol(row.get("code"))
        if symbol is None:
            raise DataJobError(
                "RESET_BAOSTOCK_TARGET_CODE_INVALID",
                "BaoStock目标日名录含无法规范化的来源代码；不能静默缩小身份分母。",
                status=503,
            )
        if symbol in target_symbols:
            raise DataJobError(
                "RESET_BAOSTOCK_TARGET_LIST_DUPLICATE",
                "BaoStock目标日名录代码重复。",
                status=503,
            )
        target_symbols.add(symbol)
        trade_status = row.get("tradeStatus")
        if trade_status not in {"0", "1"}:
            raise DataJobError(
                "RESET_BAOSTOCK_TARGET_TRADE_STATUS_INVALID",
                f"BaoStock目标日名录证券{symbol}交易状态不是0/1。",
                status=503,
            )
        target_trade_status_by_symbol[symbol] = trade_status

    missing_basic_symbols = target_symbols - set(basic_by_symbol)
    if missing_basic_symbols:
        from stock_a.sources import local_cache

        local_cache.invalidate_baostock_stock_basic_cache(config, target_symbol=None)
        raise DataJobError(
            "RESET_BAOSTOCK_TARGET_BASIC_MISMATCH",
            "BaoStock目标日名录中的代码缺少对应基本资料："
            + ",".join(sorted(missing_basic_symbols)[:10]),
            status=503,
        )

    universe: list[str] = []
    basic_names: list[dict[str, str]] = []
    eligible_sessions_by_symbol: dict[str, tuple[date, ...]] = {}
    board_by_symbol: dict[str, str] = {}
    active_universe_at_target: set[str] = set()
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
                "RESET_BAOSTOCK_BOARD_IDENTITY_UNKNOWN",
                f"BaoStock证券{symbol}无法分类板别；现有业务事实保持不变。",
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
                "RESET_BAOSTOCK_LISTING_DATE_INVALID",
                f"BaoStock基本资料证券{symbol}的上市区间无效；现有业务事实保持不变。",
                status=503,
            ) from error
        if out_date is not None and ipo_date > out_date:
            raise DataJobError(
                "RESET_BAOSTOCK_LISTING_INTERVAL_CONFLICT",
                f"BaoStock基本资料证券{symbol}上市日晚于退市日；现有业务事实保持不变。",
                status=503,
            )
        eligible = tuple(
            session
            for session in sessions
            if session >= ipo_date and (out_date is None or session < out_date)
        )
        if not eligible:
            continue
        display_name = row.get("code_name")
        if not isinstance(display_name, str) or not display_name.strip():
            raise DataJobError(
                "RESET_BAOSTOCK_NAME_MISSING",
                f"BaoStock基本资料证券{symbol}缺少名称。",
                status=503,
            )
        universe.append(symbol)
        eligible_sessions_by_symbol[symbol] = eligible
        board_by_symbol[symbol] = board_identity[1]
        basic_names.append({"code": symbol.lower(), "code_name": display_name.strip()})
        if sessions[-1] in eligible:
            active_universe_at_target.add(symbol)
    if not universe:
        raise DataJobError(
            "RESET_BAOSTOCK_UNIVERSE_EMPTY",
            "BaoStock类型、上市区间与目标日名录交集为空；现有业务事实保持不变。",
            status=503,
        )
    board_counts: dict[str, int] = {}
    for board in board_by_symbol.values():
        board_counts[board] = board_counts.get(board, 0) + 1
    identity_scope = {
        "basic_rows_received": len(basic["rows"]),
        "basic_codes_normalized": len(basic_by_symbol),
        "target_rows_received": len(target_list["rows"]),
        "target_codes_normalized": len(target_symbols),
        "source_type_stock_count": source_type_stock_count,
        "known_nonstock_count": known_nonstock_count,
        "source_candidate_count": len(universe),
        "unsupported_board_count": len(unsupported_board_symbols),
        "unsupported_board_symbols": tuple(unsupported_board_symbols),
        "board_counts": board_counts,
    }
    target_stock_symbols = {
        symbol
        for symbol in target_symbols
        if symbol in basic_by_symbol
        and basic_by_symbol[symbol].get("type") == "1"
        and classify_baostock_board(symbol) is not None
        and classify_baostock_board(symbol)[1] in _BAOSTOCK_SOURCE_BOARDS
    }
    if target_stock_symbols != active_universe_at_target:
        raise DataJobError(
            "RESET_BAOSTOCK_TARGET_UNIVERSE_MISMATCH",
            "BaoStock截止日all-stock名录与基本资料有效type=1上市证券总体不一致；现有业务事实保持不变。",
            status=503,
        )

    max_api_calls = int(budget["max_api_calls_per_batch"])
    max_login_batches = int(budget["max_login_batches"])
    identity_login_batches = int(identity.get("login_attempted") is True)
    identity_api_calls = 2
    probe_symbols = tuple(
        symbol
        for symbol in universe
        if symbol in active_universe_at_target
        and target_trade_status_by_symbol.get(symbol) == "1"
    )[: min(3, max_api_calls)]
    if not probe_symbols:
        raise DataJobError(
            "RESET_BAOSTOCK_PRICE_PROBE_UNAVAILABLE",
            "清理前没有可用于双坐标行情验证的目标日交易证券；现有业务事实保持不变。",
            status=503,
        )
    probe_login_batches = 2
    required_price_login_batches = 2 * (
        (len(universe) + max_api_calls - 1) // max_api_calls
    )
    planned_price_api_calls = 2 * len(universe)
    planned_total_api_calls = (
        identity_api_calls + 2 * len(probe_symbols) + planned_price_api_calls
    )
    planned_total_login_batches = (
        identity_login_batches + probe_login_batches + required_price_login_batches
    )
    effective_total_api_budget = max_login_batches * max_api_calls
    if (
        identity_login_batches != 1
        or planned_total_login_batches > max_login_batches
        or planned_total_api_calls > effective_total_api_budget
    ):
        raise DataJobError(
            "RESET_BAOSTOCK_REQUEST_BUDGET_EXCEEDED",
            "身份目录后完整RAW/QFQ捕获超出runtime请求预算，尚未清理原业务事实。",
            status=409,
        )
    if callable(live_progress_callback):
        live_progress_callback(
            {
                "stage_code": "BUSINESS_RESET",
                "stage_label": "清理前核验：BaoStock RAW3 行情探针",
                "phase": "FETCHING",
            }
        )
    try:
        probe = fetch_baostock_price_window(
            probe_symbols,
            (sessions[-1],),
            cutoff=cutoff,
            units=documented_units,
            max_api_calls_per_batch=max_api_calls,
            max_login_batches=probe_login_batches
            * (int(budget["max_retry_attempts"]) + 1),
            query_timeout_seconds=float(budget["query_timeout_seconds"]),
            max_history_session_count=int(budget["max_history_session_count"]),
            max_retry_attempts=int(budget["max_retry_attempts"]),
            retry_backoff_seconds=float(budget["retry_backoff_seconds"]),
            coordinates=("RAW_UNADJUSTED",),
            config=config,
        )
    except BaoStockDailyJobError as error:
        raise DataJobError(
            "RESET_BAOSTOCK_PRICE_PREFLIGHT_FAILED",
            "清理前BaoStock RAW3行情验证异常；现有业务事实保持不变。",
            status=503,
        ) from error
    valid_probe = any(
        record.raw_observation is not None
        and all(
            getattr(record.raw_observation, field).quality == "OBSERVED"
            for field in ("open", "high", "low", "close", "volume", "amount")
        )
        for record in probe.get("records", ())
    )
    if (
        probe.get("status") != "COMPLETED"
        or probe.get("source_network_called") is not True
        or not valid_probe
    ):
        raise DataJobError(
            "RESET_BAOSTOCK_PRICE_PREFLIGHT_FAILED",
            "清理前未能验证BaoStock目标日RAW/QFQ价格和量额字段；现有业务事实保持不变。",
            status=503,
        )
    preflight_login_batches = int(probe.get("login_budget_batches", 0))
    price_preflight = {
        "mode": "IDENTITY_AND_PRICE_PROBE",
        "status": "IDENTITY_AND_PRICE_PROBE_COMPLETE",
        "completion_status": "IDENTITY_AND_PRICE_PROBE_COMPLETE",
        "identity_requests_performed": True,
        "price_requests_performed": True,
        "source_network_called": True,
        "requested_symbols": len(universe),
        "target_sessions": [session.isoformat() for session in sessions],
        "price_api_calls": int(probe.get("api_calls", 0)),
        "planned_price_api_calls": planned_price_api_calls,
        "identity_api_calls": identity_api_calls,
        "planned_total_api_calls": planned_total_api_calls,
        "identity_login_batches": identity_login_batches,
        "price_login_batches": preflight_login_batches,
        "planned_initial_price_login_batches": required_price_login_batches,
        "planned_total_login_batches": planned_total_login_batches,
        "max_login_batches": max_login_batches,
        "max_api_calls_per_batch": max_api_calls,
        "effective_total_api_budget": effective_total_api_budget,
        "effective_price_retry_attempts": 0,
        "full_capture_deferred_until_after_clear": True,
        "source_requests_repeated_after_clear": True,
    }
    if callable(live_progress_callback):
        live_progress_callback(
            {
                "stage_code": "BUSINESS_RESET",
                "stage_label": "清理前核验：TDX 行业 / GN 概念成员来源",
                "phase": "FETCHING",
            }
        )
    try:
        remote_config = dict(config)
        remote_policy = dict(source_policy)
        remote_policy["configured_tdx_source_roots"] = []
        remote_config["source_policy"] = remote_policy
        remote = fetch_remote_sector_files(remote_config)
        validate_remote_sector_files(remote)
        inputs = remote_sector_source_inputs(host=remote.host, files=remote.files)
        parse_outcome = parse_remote_sector_source_inputs_with_status(
            inputs,
            observed_at=datetime.now(ZoneInfo("Asia/Shanghai")),
        )
        snapshots = parse_outcome.snapshots
        if parse_outcome.rejected_sources or {
            item.source_kind for item in snapshots
        } != {"TDX_TDXHY_CFG", "TDX_INFOHARBOR_BLOCK_DAT"}:
            raise ValueError("行业与GN概念来源未同时闭合")
        _validate_limits(snapshots)
    except Exception as error:
        raise DataJobError(
            "RESET_SECTOR_SOURCE_PREFLIGHT_FAILED",
            "清理前无法在线只读验证完整行业与GN概念成员来源；现有业务事实保持不变。",
            status=503,
        ) from error
    sector_file_fingerprint = {
        relative: {
            "size_bytes": evidence.size_bytes,
            "sha256": hashlib.sha256(evidence.raw).hexdigest(),
        }
        for relative, evidence in sorted(inputs.files.items())
    }
    from stock_a.storage.postgres.baostock_price_facts import (
        paired_baostock_capture_uuid,
    )

    capture_uuid = paired_baostock_capture_uuid(sessions[0], sessions[-1], universe)
    fingerprint_material = {
        "contract": "STOCK_A_RESET_BAOSTOCK_IDENTITY_PREFLIGHT_R1",
        "target_sessions": [session.isoformat() for session in sessions],
        "source_symbols": universe,
        "board_counts": board_counts,
        "identity_scope": identity_scope,
        "eligible_sessions_by_symbol": {
            symbol: [session.isoformat() for session in eligible]
            for symbol, eligible in sorted(eligible_sessions_by_symbol.items())
        },
        "identity_target_session": target_text,
        "capture_uuid": str(capture_uuid),
        "identity_api_calls": price_preflight["identity_api_calls"],
        "planned_price_api_calls": price_preflight["planned_price_api_calls"],
        "planned_total_api_calls": price_preflight["planned_total_api_calls"],
        "planned_total_login_batches": price_preflight["planned_total_login_batches"],
        "sector_parse_contract": snapshots[0].parse_contract_version,
        "sector_sources": sector_file_fingerprint,
    }
    preflight_fingerprint = hashlib.sha256(
        json.dumps(
            fingerprint_material,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()
    if (
        expected_preflight_fingerprint is not None
        and preflight_fingerprint != expected_preflight_fingerprint
    ):
        raise DataJobError(
            "RESET_INPUT_IDENTITY_CHANGED",
            "恢复任务时BaoStock身份股票池、有效上市窗或TDX成员来源已改变，拒绝使用旧预览。",
            status=409,
        )
    return {
        "identity_snapshot": identity,
        "source_symbols": tuple(universe),
        "eligible_sessions_by_symbol": eligible_sessions_by_symbol,
        "board_by_symbol": board_by_symbol,
        "board_counts": board_counts,
        "identity_scope": identity_scope,
        "basic_names": tuple(basic_names),
        "price_preflight": price_preflight,
        "capture_uuid": capture_uuid,
        "price_preflight_symbols": tuple(universe),
        "preflight_login_batches": preflight_login_batches,
        "price_preflight_sessions": sessions,
        "sector_snapshots": tuple(snapshots),
        "sector_source_root": inputs.root,
        "sector_source_fingerprint": sector_file_fingerprint,
        "preflight_fingerprint": preflight_fingerprint,
        "preflight_status": "COMPLETE_BEFORE_DELETE",
        "source_request_performed": True,
    }


def _execute_derived_cleanup(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: Mapping[str, Any],
    begin_callback: Any,
) -> dict[str, Any]:
    preview = plan.get("cleanup_preview")
    if not isinstance(preview, Mapping) or preview.get("complete") is not True:
        raise DataJobError(
            "DATA_JOB_CLEANUP_PREVIEW_REQUIRED",
            "精确清理预检缺失或不完整；未执行清理。",
            status=409,
        )
    derived_mods = list(plan.get("base_modules") or ()) + list(
        plan.get("research_modules") or ()
    )
    if preview.get("multi_module") is True or len(derived_mods) != 1:
        raise DataJobError(
            "DATA_JOB_CLEANUP_SCOPE_INVALID",
            "派生清理仅允许单模块内部精确维护，不支持多模块批量清除。",
            status=409,
        )
    module = derived_mods[0]
    targets = tuple(
        date.fromisoformat(item)
        for item in plan.get("module_output_sessions", {}).get(module, ())
    )
    affected_tables = set(preview.get("affected_tables", ()))
    progress_tables = set(preview.get("progress_tables") or affected_tables)
    target_set = set(targets)
    units = [
        unit
        for unit in plan["stage_units"]
        if unit["target_session"] in target_set
        and unit["business_table"] in progress_tables
    ]
    expected_rule_slices = (
        len(plan.get("formal_cohort_rule_ids") or ())
        if module == "FORMAL_COHORT"
        else 1
    )
    if (
        not targets
        or not progress_tables
        or len(units) != len(targets) * len(progress_tables) * expected_rule_slices
    ):
        raise DataJobError(
            "DATA_JOB_CLEANUP_PLAN_MISMATCH",
            "清理预览与当前任务进度单元不一致；未执行清理。",
            status=409,
        )
    begin_callback(job_id=job_id, units=units)
    result = data_job_pg.clear_derived_module(
        config,
        module,
        targets,
        date.fromisoformat(plan["research_cutoff"]),
        expected_preview_key=preview.get("preview_key"),
        current_job_id=job_id,
        formal_cohort_rule_ids=(
            plan.get("formal_cohort_rule_ids") if module == "FORMAL_COHORT" else None
        ),
    )
    deleted = result.get("deleted_rows_by_session", {})
    deleted_by_rule = result.get("deleted_rows_by_rule_session", {})
    for unit in units:
        session = unit["target_session"].isoformat()
        table = unit["business_table"]
        rule_id = unit.get("formal_cohort_rule_id")
        deleted_rows = int(
            deleted_by_rule.get(session, {}).get(str(rule_id), {}).get(table, 0)
            if rule_id
            else deleted.get(session, {}).get(table, 0)
        )
        data_job_pg.mark_progress_cleared(
            config,
            job_id=job_id,
            stage_code=unit["stage_code"],
            target_session=unit["target_session"],
            business_table=table,
            deleted_rows=deleted_rows,
            rule_ids=(
                (str(unit["formal_cohort_rule_id"]),)
                if unit.get("formal_cohort_rule_id")
                else None
            ),
        )
    return result


def _current_shanghai_datetime() -> datetime:
    """返回当前上海时区时间，用于区分收盘前与盘后以及当日TDX快照语义。"""
    from zoneinfo import ZoneInfo

    return datetime.now(ZoneInfo("Asia/Shanghai"))


def _current_shanghai_date() -> date:
    """返回当前上海时区自然日，用于区分历史日与当日TDX快照语义。"""
    return _current_shanghai_datetime().date()


def _execute_shared_production_chain(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: Mapping[str, Any],
    progress_callback: Any,
    begin_callback: Any,
) -> None:
    """运行唯一BaoStock paired capture、TDX成员和Core/Profile生产链（整任务共享BaoStock配额预算）。"""
    from stock_a.storage.postgres.baostock_quota import baostock_job_quota_scope

    with baostock_job_quota_scope():
        _execute_shared_production_chain_impl(
            config=config,
            job_id=job_id,
            plan=plan,
            progress_callback=progress_callback,
            begin_callback=begin_callback,
        )


def _execute_shared_production_chain_impl(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: Mapping[str, Any],
    progress_callback: Any,
    begin_callback: Any,
) -> None:
    """实际执行BaoStock来源、TDX成员、基础画像与研究全链路。"""
    from stock_a.application.pg_price_profiles import (
        SOURCE_SYMBOL_PROFILE_SCOPE,
        run_source_symbol_price_profile,
    )
    from stock_a.application.runtime_config import _CONFIG_ROOT
    from stock_a.contracts import load_price_profile_contract

    selected_sources = set(plan.get("source_modules", ()))
    base_modules = set(plan.get("base_modules", ()))
    research_modules = set(plan.get("research_modules", ()))
    resolved_unit_keys: set[tuple[str, date, str]] = set()
    incomplete_stage_errors: list[tuple[str, str]] = []
    baostock_prices_error: tuple[str, str] | None = None
    source_capture_id: int | None = None
    failed_sources: set[str] = set()
    complete_progress_statuses = {
        "COMPLETED",
        "ALREADY_COMPLETE",
        "NO_CHANGE",
        "CLEARED",
        "NOT_DUE",
        "SKIPPED_BY_USER",
        "SKIPPED_NOT_IMPLEMENTED",
    }

    def unit_key(unit: Mapping[str, Any]) -> tuple[str, date, str]:
        return (
            str(unit["stage_code"]),
            unit["target_session"],
            str(unit["business_table"]),
        )

    def mark_units_incomplete(
        units: Sequence[Mapping[str, Any]],
        *,
        stage_code: str | None,
        error: Exception,
        message_prefix: str,
        unit_source_capture_id: int | None = None,
        profile_revision: str | None = None,
        producer_version: str | None = None,
        industry_snapshot_id: int | None = None,
        concept_snapshot_id: int | None = None,
    ) -> None:
        if not units:
            return
        error_code = extract_error_code(error)
        batch_units = [
            {
                "stage_code": stage_code or str(unit["stage_code"]),
                "target_session": unit["target_session"],
                "business_table": str(unit["business_table"]),
                "rule_ids": (
                    (str(unit["formal_cohort_rule_id"]),)
                    if unit.get("formal_cohort_rule_id")
                    else None
                ),
            }
            for unit in units
        ]
        data_job_pg.mark_progress_unavailable_batch(
            config,
            job_id=job_id,
            units=batch_units,
            status="INCOMPLETE",
            error_code=error_code,
            error_message=f"{message_prefix}：{str(error)[:500]}",
            source_capture_id=unit_source_capture_id
            if unit_source_capture_id is not None
            else source_capture_id,
            profile_revision=profile_revision,
            producer_version=producer_version,
            industry_snapshot_id=industry_snapshot_id,
            concept_snapshot_id=concept_snapshot_id,
        )
        for unit in units:
            resolved_unit_keys.add(unit_key(unit))

    def _invalidate_r03_for_upstream_recompute_in_cursor(
        _cur: Any,
        from_session: date,
        *,
        upstream_module: str = "CORE_PROFILE",
        profile_revision_filter: str | None = None,
        universe_version_filter: str | None = None,
    ) -> None:
        """在接收上游新事实的同一短写事务内，精确标脏受影响 R03 后继台账（原子提交/回滚）。"""
        del profile_revision_filter, universe_version_filter
        from stock_a.application import data_jobs_exdiv as _exdiv_inv

        versions_arg = [{"target_session": from_session, "version_key": {}}]
        preserve_before_arg, preserve_evidence_arg = (
            _exdiv_inv.resolve_r03_upstream_cascade_preserve_bounds(
                _cur, plan=plan, from_session=from_session, cutoff=cutoff
            )
        )
        r03_plan = data_job_pg._resolve_r03_upstream_cascade_plan(
            _cur,
            module_code=upstream_module,
            versions=versions_arg,
            cutoff=cutoff,
            preserve_frozen_t0_before=preserve_before_arg,
        )
        _cand_r03_u_days = sorted(
            {
                *(r03_plan.get("sector_sessions") or ()),
                *(r03_plan.get("market_sessions") or ()),
            }
        )
        if _cand_r03_u_days:
            _cur.execute(
                """SELECT DISTINCT target_session FROM stock.module_session_completeness
                   WHERE module_code IN (
                       'R03_SECTOR_NATIVE', 'R03_SECTOR_ROTATION',
                       'R03_SECTOR_OVERLAP', 'R03_SECTOR_LOO',
                       'MARKET_BREADTH', 'MARKET_INDICES_ENV'
                   )
                     AND target_session = ANY(%s::date[])
                   UNION
                   SELECT DISTINCT trade_date FROM stock.r03_sector_native_day_facts
                   WHERE trade_date = ANY(%s::date[])
                   UNION
                   SELECT DISTINCT trade_date FROM stock.r03_formal_market_breadth_facts
                   WHERE trade_date = ANY(%s::date[])
                   UNION
                   SELECT DISTINCT target_session FROM stock.source_market_environment_day_facts
                   WHERE target_session = ANY(%s::date[])""",
                (
                    _cand_r03_u_days,
                    _cand_r03_u_days,
                    _cand_r03_u_days,
                    _cand_r03_u_days,
                ),
            )
            _existing_r03_u_days = {r[0] for r in _cur.fetchall() if type(r[0]) is date}
            r03_plan["sector_sessions"] = [
                d
                for d in (r03_plan.get("sector_sessions") or ())
                if d in _existing_r03_u_days
            ]
            r03_plan["market_sessions"] = [
                d
                for d in (r03_plan.get("market_sessions") or ())
                if d in _existing_r03_u_days
            ]
        if not (
            r03_plan["sector_sessions"]
            or r03_plan["rotation_episode_cutoffs"]
            or r03_plan["market_sessions"]
        ):
            return
        _cnts, _sess, inv_rows = data_job_pg.apply_r03_upstream_cascade_invalidation(
            _cur,
            r03_plan=r03_plan,
            cutoff=cutoff,
            current_job_id=job_id,
            error_code="UPSTREAM_RECOMPUTED",
            error_message="上游输入已修订重算，R03后继需按依赖重算。",
            preserve_frozen_t0_before=preserve_before_arg,
            preserve_frozen_evidence_before=preserve_evidence_arg,
            non_destructive=True,
        )
        if inv_rows:
            _cur.execute(
                """
                UPDATE stock.data_jobs j
                SET completed_units=(
                        SELECT count(*) FROM stock.data_job_progress p
                        WHERE p.job_id=j.job_id
                          AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE','CLEARED',
                                           'SKIPPED_BY_USER','SKIPPED_NOT_IMPLEMENTED')
                    ),
                    updated_at=clock_timestamp()
                WHERE job_id=%s
                """,
                (job_id,),
            )

    prepared_sector_snapshots = plan.get("_prepared_sector_snapshots")
    if (
        prepared_sector_snapshots is None
        and plan.get("mode") == "INITIALIZE"
        and plan.get("initialization_mode") == "REUSE_RAW"
        and int(plan.get("history_session_count") or 0) == 0
    ):
        snapshot_pair = plan.get("sector_snapshot_pair")
        snapshot_ids = (
            snapshot_pair.get("snapshot_ids")
            if isinstance(snapshot_pair, Mapping)
            else None
        )
        if isinstance(snapshot_ids, Mapping):
            prepared_sector_snapshots = {
                "reuse_existing_snapshot_ids": dict(snapshot_ids)
            }
    if prepared_sector_snapshots is None and plan.get("mode") == "MANUAL_DAILY":
        cutoff_day = date.fromisoformat(plan["research_cutoff"])
        if cutoff_day < _current_shanghai_date():
            snapshot_pair = plan.get("sector_snapshot_pair")
            snapshot_ids = (
                snapshot_pair.get("snapshot_ids")
                if isinstance(snapshot_pair, Mapping)
                else None
            )
            if isinstance(snapshot_ids, Mapping):
                prepared_sector_snapshots = {
                    "reuse_existing_snapshot_ids": dict(snapshot_ids)
                }
    try:
        tdx_res = _persist_sector_membership_stage(
            config=config,
            job_id=job_id,
            plan=plan,
            progress_callback=progress_callback,
            begin_callback=begin_callback,
            prepared_snapshots=prepared_sector_snapshots,
        )
        if isinstance(tdx_res, Mapping) and isinstance(plan, dict):
            ws = tdx_res.get("write_summary")
            ws_map = ws if isinstance(ws, Mapping) else tdx_res
            if (
                int(ws_map.get("inserted_snapshot_rows", 0) or 0) > 0
                or int(ws_map.get("inserted_member_rows", 0) or 0) > 0
            ):
                plan["_tdx_sector_membership_changed"] = True
                tdx_target_day = date.fromisoformat(plan["target_session"])
                tdx_cutoff_day = date.fromisoformat(plan["research_cutoff"])
                tdx_inv = ws_map.get("invalidation_result")
                if tdx_inv is None:
                    tdx_inv = tdx_res.get("invalidation_result")
                plan["_tdx_revision_invalidation"] = tdx_inv
                # 若本任务内已选板块派生在计划阶段曾被标记为 NO_CHANGE，修订后需复位为 NOT_STARTED 重新生成。
                sector_derived_stages = {
                    "R03_SECTOR_NATIVE",
                    "R03_SECTOR_ROTATION",
                    "R03_SECTOR_OVERLAP",
                    "R03_SECTOR_LOO",
                    "SECTOR_PULSE",
                    "SECTOR_TRANSITION",
                    "SECTOR_FOLLOWUP",
                }
                for unit in plan.get("stage_units", ()):
                    u_sess = unit.get("target_session")
                    u_date = (
                        u_sess
                        if isinstance(u_sess, date)
                        else (
                            date.fromisoformat(u_sess)
                            if isinstance(u_sess, str) and u_sess
                            else None
                        )
                    )
                    if (
                        unit.get("stage_code") in sector_derived_stages
                        and unit.get("status") == "NO_CHANGE"
                        and u_date is not None
                        and tdx_target_day <= u_date <= tdx_cutoff_day
                    ):
                        unit["status"] = "NOT_STARTED"
    except Exception as error:  # noqa: BLE001 - 独立来源失败仅阻断依赖它的板块派生，不阻断不相关的BaoStock来源。
        failed_sources.add("TDX_SECTOR_MEMBERS")
        tdx_units = [
            unit
            for unit in plan.get("stage_units", ())
            if unit.get("stage_code") == "SOURCE_SECTOR_MEMBERS"
            and unit.get("status") == "NOT_STARTED"
        ]
        mark_units_incomplete(
            tdx_units,
            stage_code="SOURCE_SECTOR_MEMBERS",
            error=error,
            message_prefix="TDX行业/GN板块成员来源未完成",
        )
        sector_dependent_units = [
            unit
            for unit in plan.get("stage_units", ())
            if unit.get("status") == "NOT_STARTED"
            and unit.get("stage_code")
            in {
                "R03_SECTOR_NATIVE",
                "R03_SECTOR_ROTATION",
                "R03_SECTOR_OVERLAP",
                "R03_SECTOR_LOO",
                "SECTOR_PULSE",
                "SECTOR_TRANSITION",
                "SECTOR_FOLLOWUP",
            }
        ]
        if sector_dependent_units:
            mark_units_incomplete(
                sector_dependent_units,
                stage_code=None,
                error=error,
                message_prefix="前置TDX行业/GN板块成员来源未完成，依赖板块派生保持未执行",
            )
        incomplete_stage_errors.append(
            (
                extract_error_code(error),
                f"TDX行业/GN板块成员来源未完成：{str(error)[:300]}",
            )
        )

    official_sessions_for_sources: Sequence[date] | None = None
    if selected_sources & {
        "BAOSTOCK_PRICES",
        "BAOSTOCK_UNIVERSE",
        "BAOSTOCK_MARKET_INDICES",
    }:
        _calendar_id, _calendar_revision, official_sessions_for_sources = (
            _load_official_sessions(date.fromisoformat(plan["research_cutoff"]))
        )

    if "BAOSTOCK_UNIVERSE" in selected_sources:
        assert official_sessions_for_sources is not None
        try:
            universe_result = _execute_baostock_universe_stage(
                config=config,
                job_id=job_id,
                plan=plan,
                official_sessions=official_sessions_for_sources,
                progress_callback=progress_callback,
                begin_callback=begin_callback,
            )
            if isinstance(universe_result, Mapping) and isinstance(plan, dict):
                plan["_universe_source_capture_id"] = int(
                    universe_result["source_capture_id"]
                )
                plan["_universe_written_directory_sessions"] = {
                    str(item)
                    for item in (universe_result.get("directory_sessions") or ())
                    if item
                }
                basic_cap_val = universe_result.get("basic_source_capture_id")
                plan["_universe_basic_source_capture_id"] = (
                    int(basic_cap_val) if type(basic_cap_val) is int else None
                )
                univ_recompute = universe_result.get(
                    "invalidation_recompute_sessions_by_table"
                )
                if isinstance(univ_recompute, Mapping) and univ_recompute:
                    (
                        univ_dyn_units,
                        univ_dyn_days,
                        _univ_extra_stage_mod,
                    ) = _apply_dynamic_recompute_units_to_plan(
                        plan,
                        recompute_sessions_by_table=univ_recompute,
                        base_modules=base_modules,
                        research_modules=research_modules,
                    )
                    if univ_dyn_units:
                        data_job_pg.register_dynamic_progress_units(
                            config,
                            job_id=job_id,
                            units=univ_dyn_units,
                        )
                    if univ_dyn_days:
                        univ_cutoff_d = date.fromisoformat(plan["research_cutoff"])
                        univ_dyn_px = _check_baostock_prices_window_complete(
                            config,
                            sessions=univ_dyn_days,
                            cutoff=univ_cutoff_d,
                        )
                        for ck, smap in univ_dyn_px[
                            "endpoint_capture_ids_by_session_coordinate"
                        ].items():
                            plan.setdefault(
                                "endpoint_capture_ids_by_session_coordinate",
                                {},
                            ).setdefault(ck, {}).update(smap)
                        plan.setdefault("endpoint_capture_ids_by_session", {}).update(
                            univ_dyn_px["endpoint_capture_ids_by_session"]
                        )
                        base_prof_win = int(
                            plan.get("profile_history_session_count") or 1
                        )
                        prof_win_map = plan.setdefault(
                            "profile_history_session_counts_by_session", {}
                        )
                        off_idx_map = {
                            d: idx
                            for idx, d in enumerate(official_sessions_for_sources)
                        }
                        for d_obj in univ_dyn_days:
                            d_iso = d_obj.isoformat()
                            if d_iso not in prof_win_map and d_obj in off_idx_map:
                                prof_win_map[d_iso] = min(
                                    base_prof_win, off_idx_map[d_obj] + 1
                                )
        except Exception as error:  # noqa: BLE001 - 独立来源失败隔离，不阻断其他无依赖来源；熔断保护须完整保留确认指纹并立即中断。
            failed_sources.add("BAOSTOCK_UNIVERSE")
            universe_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "SOURCE_BAOSTOCK_UNIVERSE"
                and unit.get("status") == "NOT_STARTED"
            ]
            err_code = extract_error_code(error)
            is_guard_err = err_code == "LARGE_INVALIDATION_CONFIRMATION_REQUIRED"
            mark_units_incomplete(
                universe_units,
                stage_code="SOURCE_BAOSTOCK_UNIVERSE",
                error=error,
                message_prefix="BaoStock全A名录与交易状态来源未完成",
            )
            if is_guard_err:
                guard_msg = str(error)
                dep_units = [
                    unit
                    for unit in plan.get("stage_units", ())
                    if unit.get("status") == "NOT_STARTED"
                    and unit.get("stage_code") != "SOURCE_BAOSTOCK_UNIVERSE"
                ]
                if dep_units:
                    mark_units_incomplete(
                        dep_units,
                        stage_code=None,
                        error=DataJobError(
                            "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                            guard_msg,
                            status=409,
                        ),
                        message_prefix="前置BaoStock名录/基础资料触发大范围清空熔断保护",
                    )
                raise DataJobError(
                    "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                    guard_msg,
                    status=409,
                ) from error
            incomplete_stage_errors.append(
                (
                    err_code,
                    f"BaoStock名录来源未完成：{str(error)[:300]}",
                )
            )

    if "BAOSTOCK_MARKET_INDICES" in selected_sources:
        assert official_sessions_for_sources is not None
        try:
            index_result = _execute_baostock_market_indices_stage(
                config=config,
                job_id=job_id,
                plan=plan,
                official_sessions=official_sessions_for_sources,
                progress_callback=progress_callback,
                begin_callback=begin_callback,
            )
            if isinstance(index_result, Mapping) and isinstance(plan, dict):
                plan["_index_source_capture_id"] = int(
                    index_result["source_capture_id"]
                )
                idx_recompute = index_result.get(
                    "invalidation_recompute_sessions_by_table"
                )
                if isinstance(idx_recompute, Mapping) and idx_recompute:
                    (
                        idx_dyn_units,
                        _idx_dyn_days,
                        _idx_extra_stage_mod,
                    ) = _apply_dynamic_recompute_units_to_plan(
                        plan,
                        recompute_sessions_by_table=idx_recompute,
                        base_modules=base_modules,
                        research_modules=research_modules,
                    )
                    if idx_dyn_units:
                        data_job_pg.register_dynamic_progress_units(
                            config,
                            job_id=job_id,
                            units=idx_dyn_units,
                        )
        except Exception as error:  # noqa: BLE001 - 指数来源失败不阻断独立股票价格来源；熔断保护须完整保留确认指纹并立即中断。
            failed_sources.add("BAOSTOCK_MARKET_INDICES")
            index_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "SOURCE_BAOSTOCK_MARKET_INDICES"
                and unit.get("status") == "NOT_STARTED"
            ]
            err_code = extract_error_code(error)
            is_guard_err = err_code == "LARGE_INVALIDATION_CONFIRMATION_REQUIRED"
            mark_units_incomplete(
                index_units,
                stage_code="SOURCE_BAOSTOCK_MARKET_INDICES",
                error=error,
                message_prefix="BaoStock大盘指数来源未完成",
            )
            if is_guard_err:
                guard_msg = str(error)
                dep_units = [
                    unit
                    for unit in plan.get("stage_units", ())
                    if unit.get("status") == "NOT_STARTED"
                    and unit.get("stage_code") != "SOURCE_BAOSTOCK_MARKET_INDICES"
                ]
                if dep_units:
                    mark_units_incomplete(
                        dep_units,
                        stage_code=None,
                        error=DataJobError(
                            "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                            guard_msg,
                            status=409,
                        ),
                        message_prefix="前置BaoStock大盘指数触发大范围清空熔断保护",
                    )
                raise DataJobError(
                    "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                    guard_msg,
                    status=409,
                ) from error
            incomplete_stage_errors.append(
                (
                    extract_error_code(error),
                    f"BaoStock大盘指数来源未完成：{str(error)[:300]}",
                )
            )

    if "BAOSTOCK_PRICES" in selected_sources:
        assert official_sessions_for_sources is not None
        try:
            source_result = _execute_baostock_source_stage(
                config=config,
                job_id=job_id,
                plan=plan,
                official_sessions=official_sessions_for_sources,
                progress_callback=progress_callback,
                begin_callback=begin_callback,
            )
            if not isinstance(source_result, Mapping) or source_result.get(
                "status"
            ) not in {
                "COMPLETED",
                "ALREADY_COMPLETE",
            }:
                raise DataJobError(
                    str(
                        (source_result or {}).get(
                            "reason_code", "BAOSTOCK_SOURCE_CAPTURE_INCOMPLETE"
                        )
                    ),
                    str(
                        (source_result or {}).get("reason_detail")
                        or "BaoStock paired capture未完成；依赖它的研究阶段保持未执行。"
                    ),
                    status=409,
                )
            source_sessions = tuple(plan.get("raw_history_sessions", ()))
            source_session_dates = tuple(
                date.fromisoformat(s) if isinstance(s, str) else s
                for s in source_sessions
            )
            px_state = (
                source_result.get("price_window_state")
                if isinstance(source_result.get("price_window_state"), Mapping)
                else _check_baostock_prices_window_complete(
                    config,
                    sessions=source_session_dates,
                    cutoff=date.fromisoformat(plan["research_cutoff"]),
                )
            )
            if not px_state.get("complete"):
                reasons = "; ".join(
                    str(r) for r in (px_state.get("incomplete_reasons") or ())
                )
                raise DataJobError(
                    "BAOSTOCK_PRICE_WINDOW_INCOMPLETE",
                    (
                        f"BaoStock双坐标价格窗口未通过独立完整性核验（{px_state.get('window_status')}）："
                        f"{reasons or '存在覆盖不完整或同日同坐标捕获冲突'}；依赖它的研究阶段保持未执行。"
                    ),
                    status=409,
                )
            resolved_target_cap = px_state.get("target_capture_id")
            source_capture_id = (
                int(resolved_target_cap)
                if type(resolved_target_cap) is int and resolved_target_cap > 0
                else (
                    int(source_result["source_capture_id"])
                    if type(source_result.get("source_capture_id")) is int
                    else None
                )
            )
            if isinstance(plan, dict):
                # 从当前PG真实目录事实逐日逐坐标合并捕获映射，保留既有历史日映射，严禁用单一capture覆盖全历史窗口。
                existing_ep_coord = plan.get(
                    "endpoint_capture_ids_by_session_coordinate"
                )
                merged_ep_coord: dict[str, dict[str, int]] = (
                    {
                        k: dict(v)
                        for k, v in existing_ep_coord.items()
                        if isinstance(v, Mapping)
                    }
                    if isinstance(existing_ep_coord, Mapping)
                    else {}
                )
                for coord_k, sess_map in px_state[
                    "endpoint_capture_ids_by_session_coordinate"
                ].items():
                    prev_map = merged_ep_coord.get(coord_k, {})
                    prev_map.update(sess_map)
                    merged_ep_coord[coord_k] = prev_map
                plan["endpoint_capture_ids_by_session_coordinate"] = merged_ep_coord

                existing_ep = plan.get("endpoint_capture_ids_by_session")
                merged_ep = (
                    dict(existing_ep) if isinstance(existing_ep, Mapping) else {}
                )
                merged_ep.update(px_state["endpoint_capture_ids_by_session"])
                plan["endpoint_capture_ids_by_session"] = merged_ep
                plan["price_capture_inputs"] = list(px_state["price_capture_inputs"])
                preview = plan.get("source_capture_preview")
                if isinstance(preview, dict):
                    preview["versions"] = plan["price_capture_inputs"]
                    preview["window_status"] = px_state["window_status"]
                    preview["source_capture_id"] = (
                        source_capture_id
                        if px_state["window_status"] == "PAIRED_CAPTURE_ID_AVAILABLE"
                        else None
                    )
        except Exception as error:  # noqa: BLE001 - 价格来源失败仅阻断依赖它的后继，不回滚已提交的独立来源。
            failed_sources.add("BAOSTOCK_PRICES")
            price_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "SOURCE_BAOSTOCK_PRICES"
                and unit.get("status") == "NOT_STARTED"
            ]
            mark_units_incomplete(
                price_units,
                stage_code="SOURCE_BAOSTOCK_PRICES",
                error=error,
                message_prefix="BaoStock双坐标日线价格来源未完成",
            )
            err_code_px = extract_error_code(error)
            baostock_prices_error = (
                err_code_px,
                str(error)
                if err_code_px == "LARGE_INVALIDATION_CONFIRMATION_REQUIRED"
                else f"BaoStock双坐标日线价格来源未完成：{str(error)[:300]}",
            )
            incomplete_stage_errors.append(baostock_prices_error)
        # E05：来源本身独立提交成功后，在独立 try 中完成价格修订与除权换基动态单元登记，
        # 绝不将派生失效/动态登记异常误归类为 BAOSTOCK_SOURCE_CAPTURE_INCOMPLETE。
        if "BAOSTOCK_PRICES" not in failed_sources and isinstance(plan, dict):
            try:
                px_rev_recompute = plan.get("_price_revision_invalidation_recompute")
                if isinstance(px_rev_recompute, Mapping) and px_rev_recompute:
                    px_rev_map = {
                        str(k): sorted(v) for k, v in px_rev_recompute.items() if v
                    }
                    if px_rev_map:
                        (
                            px_dyn_units,
                            px_dyn_days,
                            _px_extra_stage_mod,
                        ) = _apply_dynamic_recompute_units_to_plan(
                            plan,
                            recompute_sessions_by_table=px_rev_map,
                            base_modules=base_modules,
                            research_modules=research_modules,
                        )
                        if px_dyn_units:
                            data_job_pg.register_dynamic_progress_units(
                                config,
                                job_id=job_id,
                                units=px_dyn_units,
                            )
                        if px_dyn_days:
                            px_cutoff_d = date.fromisoformat(plan["research_cutoff"])
                            px_dyn_cov = _check_baostock_prices_window_complete(
                                config,
                                sessions=px_dyn_days,
                                cutoff=px_cutoff_d,
                            )
                            for ck, smap in px_dyn_cov[
                                "endpoint_capture_ids_by_session_coordinate"
                            ].items():
                                plan.setdefault(
                                    "endpoint_capture_ids_by_session_coordinate",
                                    {},
                                ).setdefault(ck, {}).update(smap)
                            plan.setdefault(
                                "endpoint_capture_ids_by_session", {}
                            ).update(px_dyn_cov["endpoint_capture_ids_by_session"])
                from stock_a.application.data_jobs_exdiv import (
                    register_ex_dividend_dynamic_recompute_units,
                )

                register_ex_dividend_dynamic_recompute_units(
                    config=config,
                    job_id=job_id,
                    plan=plan,
                    base_modules=base_modules,
                    research_modules=research_modules,
                )
            except Exception as dyn_error:  # noqa: BLE001
                err_code = str(
                    extract_error_code(dyn_error, "EX_DIVIDEND_POST_REBASE_PLAN_FAILED")
                )
                raise DataJobError(
                    err_code,
                    f"除权换基来源已提交，但动态重算单元登记失败（{err_code}）：{str(dyn_error)[:300]}",
                    status=409,
                ) from dyn_error
    financial_units = [
        unit
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "FUND_QUARTER"
        and unit.get("status") == "NOT_STARTED"
    ]
    if financial_units:
        from stock_a.application.fundamental import refresh_configured_quarters

        try:
            for unit in financial_units:
                begin_callback(job_id=job_id, units=(unit,))
            basic_capture = plan.get("_universe_basic_source_capture_id")
            daily_scope = plan.get("daily_scope_summary")
            if basic_capture is None and isinstance(daily_scope, Mapping):
                basic_capture = daily_scope.get("fundamental_basic_capture_id")
            fundamental_result = refresh_configured_quarters(
                config,
                target_session=date.fromisoformat(plan["target_session"]),
                cutoff=date.fromisoformat(plan["research_cutoff"]),
                stock_basic_capture_id=basic_capture,
            )
            if isinstance(plan, dict):
                plan["_fundamental_source_result"] = fundamental_result
            financial_progress = plan.get("_live_progress_callback")
            if callable(financial_progress):
                financial_progress({"fundamental_source": fundamental_result})
            for unit in financial_units:
                status = fundamental_result["status"]
                if status in {"COMPLETED", "NO_CHANGE"}:
                    verified_rows = fundamental_result.get("verified_checks", 0)
                    data_job_pg.mark_progress_verified(
                        config,
                        job_id=job_id,
                        stage_code=unit["stage_code"],
                        target_session=unit["target_session"],
                        business_table=unit["business_table"],
                        verified_rows=verified_rows,
                        expected_rows=verified_rows,
                        inserted_rows=0,
                        updated_rows=0,
                        quality_status="COMPLETE_BUSINESS_KEY_READBACK",
                        no_change=status == "NO_CHANGE",
                    )
                else:
                    data_job_pg.mark_progress_unavailable(
                        config,
                        job_id=job_id,
                        stage_code=unit["stage_code"],
                        target_session=unit["target_session"],
                        business_table=unit["business_table"],
                        status="INCOMPLETE" if status == "PARTIAL" else "NOT_COMPUTED",
                        error_code=fundamental_result.get(
                            "reason", "FUND_QUARTER_PENDING"
                        ),
                        error_message="季频财务检查仍有来源缺口、待检查键或请求失败。",
                    )
                resolved_unit_keys.add(unit_key(unit))
        except Exception as error:  # noqa: BLE001 - 财务失败不回滚独立来源。
            incomplete_stage_errors.append(
                (
                    extract_error_code(error),
                    f"季频财务来源未闭合：{str(error)[:300]}",
                )
            )
    for unit in plan.get("stage_units", ()):
        if (
            unit.get("stage_code") != "FUND_CHANGE"
            or unit.get("status") != "NOT_STARTED"
        ):
            continue
        from stock_a.storage.postgres.fundamental import repair_missing_fund_changes

        begin_callback(job_id=job_id, units=(unit,))
        try:
            through = unit["target_session"]
            result = repair_missing_fund_changes(
                config,
                through=through,
                budget=config["source_policy"]["baostock_primary"]["request_budget"][
                    "max_api_calls_per_batch"
                ],
            )
            stage_key = {
                "job_id": job_id,
                "stage_code": "FUND_CHANGE",
                "target_session": through,
                "business_table": unit["business_table"],
            }
            if (
                result["budget_exhausted"]
                and repair_missing_fund_changes(
                    config, through=through, budget=1, inspect_only=True
                )["pending"]
            ):
                data_job_pg.mark_progress_unavailable(
                    config,
                    **stage_key,
                    status="INCOMPLETE",
                    error_code="FUND_CHANGE_PENDING",
                    error_message="本批恢复预算已用完，已存季报仍有派生键待补。",
                )
            else:
                count = result["verified_rows"]
                data_job_pg.mark_progress_verified(
                    config,
                    **stage_key,
                    verified_rows=count,
                    expected_rows=count,
                    inserted_rows=0,
                    updated_rows=0,
                    quality_status="COMPLETE_BUSINESS_KEY_READBACK",
                    no_change=count == 0,
                )
            resolved_unit_keys.add(unit_key(unit))
        except Exception as error:  # noqa: BLE001
            incomplete_stage_errors.append(
                (
                    extract_error_code(error),
                    f"财务派生事实补缺未闭合：{str(error)[:300]}",
                )
            )
    valuation_units = [
        unit
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "FUND_VALUATION"
        and unit.get("status") == "NOT_STARTED"
    ]
    if valuation_units:
        from stock_a.application.fundamental import refresh_missing_valuations
        from stock_a.storage.postgres.fundamental import read_valuation_coverage

        daily_scope = plan.get("daily_scope_summary")
        repair_day = (
            daily_scope.get("valuation_pending_session")
            if isinstance(daily_scope, Mapping)
            else None
        )
        valuation_cutoff = date.fromisoformat(plan["research_cutoff"])
        for unit in valuation_units:
            day = unit["target_session"]
            try:
                begin_callback(job_id=job_id, units=(unit,))
                valuation_result = (
                    refresh_missing_valuations(
                        config, session=day, cutoff=valuation_cutoff
                    )
                    if day.isoformat() == repair_day
                    else None
                )
                coverage = read_valuation_coverage(
                    config, session=day, cutoff=valuation_cutoff
                )
                status = coverage["response_status"]
                if status == "COMPLETE":
                    verified = coverage["valuation_rows"]
                    data_job_pg.mark_progress_verified(
                        config,
                        job_id=job_id,
                        stage_code="FUND_VALUATION",
                        target_session=day,
                        business_table=unit["business_table"],
                        expected_rows=coverage["raw_keys"],
                        verified_rows=verified,
                        inserted_rows=valuation_result["verified_rows"]
                        if valuation_result
                        else 0,
                        updated_rows=0,
                        quality_status="COMPLETE_BUSINESS_KEY_READBACK",
                        no_change=valuation_result is not None
                        and valuation_result["status"] == "NO_CHANGE",
                    )
                else:
                    data_job_pg.mark_progress_unavailable(
                        config,
                        job_id=job_id,
                        stage_code="FUND_VALUATION",
                        target_session=day,
                        business_table=unit["business_table"],
                        status="INCOMPLETE" if status == "PARTIAL" else "NOT_COMPUTED",
                        error_code=(valuation_result or {}).get(
                            "reason", "FUND_VALUATION_PENDING"
                        ),
                        error_message="估值补缺仍有未返回或尚未尝试的证券日。",
                    )
                resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"估值补缺({day})未闭合：{str(error)[:300]}",
                    )
                )
    if "BAOSTOCK_PRICES" in failed_sources:
        dependent_units = [
            unit
            for unit in plan.get("stage_units", ())
            if unit.get("status") == "NOT_STARTED"
            and unit.get("stage_code")
            not in {
                "SOURCE_SECTOR_MEMBERS",
                "SOURCE_BAOSTOCK_UNIVERSE",
                "SOURCE_BAOSTOCK_MARKET_INDICES",
                "SOURCE_BAOSTOCK_PRICES",
                "BUSINESS_RESET",
                "FUND_QUARTER",
                "FUND_CHANGE",
                "FUND_VALUATION",
            }
        ]
        if dependent_units:
            root_code, root_msg = (
                baostock_prices_error
                if baostock_prices_error is not None
                else incomplete_stage_errors[-1]
            )
            dep_err_code = (
                root_code
                if str(root_code).startswith("EX_DIVIDEND_")
                else "BAOSTOCK_SOURCE_CAPTURE_INCOMPLETE"
            )
            mark_units_incomplete(
                dependent_units,
                stage_code=None,
                error=DataJobError(
                    dep_err_code,
                    f"前置BaoStock价格阶段异常（{root_code}：{root_msg[:260]}）；依赖它的基础与研究阶段保持未执行。",
                    status=409,
                ),
                message_prefix="前置BaoStock价格来源未完成",
            )
        code, message = (
            baostock_prices_error
            if baostock_prices_error is not None
            else incomplete_stage_errors[0]
        )
        raise DataJobError(code, message, status=409)
    elif (
        source_capture_id is None
        and (base_modules or research_modules)
        and any(
            unit.get("stage_code")
            not in {
                "SOURCE_BAOSTOCK_PRICES",
                "SOURCE_BAOSTOCK_UNIVERSE",
                "SOURCE_BAOSTOCK_MARKET_INDICES",
                "SOURCE_SECTOR_MEMBERS",
                "BUSINESS_RESET",
                "FUND_QUARTER",
                "FUND_CHANGE",
                "FUND_VALUATION",
            }
            and unit.get("status") == "NOT_STARTED"
            for unit in plan.get("stage_units", ())
        )
    ):
        capture_inputs = plan.get("price_capture_inputs", ())
        capture_ids = {
            item.get("source_capture_id")
            for item in capture_inputs
            if isinstance(item, Mapping)
            and item.get("price_coordinate") in {"RAW_UNADJUSTED", "FORWARD_ADJUSTED"}
            and type(item.get("source_capture_id")) is int
        }
        window_status = (
            plan.get("source_capture_preview", {}).get("window_status")
            if isinstance(plan.get("source_capture_preview"), Mapping)
            else None
        )
        ep_caps = plan.get("endpoint_capture_ids_by_session")
        target_cap = (
            ep_caps.get(plan.get("target_session"))
            if isinstance(ep_caps, Mapping)
            else None
        )
        if window_status == "PER_SESSION_COORDINATE_CAPTURES" and bool(capture_inputs):
            source_capture_id = int(target_cap) if type(target_cap) is int else None
        elif (
            len(capture_ids) != 1
            or type(next(iter(capture_ids), None)) is not int
            or not capture_inputs
        ):
            raise DataJobError(
                "BAOSTOCK_PAIRED_CAPTURE_REQUIRED",
                "派生任务必须解析到截止内实际坐标来源捕获。",
                status=409,
            )
        else:
            source_capture_id = int(next(iter(capture_ids)))
    if isinstance(plan, dict) and source_capture_id is not None:
        plan["_paired_source_capture_id"] = source_capture_id

    # 仅当本任务实际选择了派生业务（或已有未开始涨停专题单元）时才执行兜底刷新；
    # 纯来源/SOURCE_ONLY/业务输出M=0 与下方提前返回口径一致，不因存量画像错配动态加入未选业务。
    _fb_has_derived_scope = plan.get("daily_mode") != "SOURCE_ONLY" and bool(
        base_modules
        or research_modules
        or any(
            unit.get("stage_code") in _LIMIT_RESEARCH_STAGE_TABLES
            and unit.get("status") == "NOT_STARTED"
            for unit in plan.get("stage_units", ())
        )
    )
    if _fb_has_derived_scope and "BAOSTOCK_PRICES" not in failed_sources:
        from stock_a.application.data_jobs_exdiv import (
            _register_invalidation_recompute_to_plan,
            invalidate_profile_drift_and_register_recompute as _invalidate_profile_drift,
        )
        from stock_a.application.pg_price_profiles import (
            refresh_rebased_symbol_price_profiles,
        )
        from stock_a.storage.postgres.data_jobs_invalidation import (
            LargeInvalidationConfirmationRequiredError as _ProfileDriftGuardError,
        )

        # S04-P0/P1：在来源阶段全部独立提交完成后、派生业务提取前统一执行早期绝对画像精准刷新；
        # 写事务前先只读捕获冻结 R03 绑定，漂移失效在画像刷新同一写事务内原子落库，
        # 任何画像刷新异常绝不反污已独立完成的 BAOSTOCK_PRICES 来源状态。
        _fb_cutoff = date.fromisoformat(plan["research_cutoff"])
        if isinstance(plan, dict) and not isinstance(
            plan.get("_pre_exdiv_r03_bindings"), Mapping
        ):
            _fb_r03_bindings, _fb_r03_errors = (
                _read_completed_r03_historical_snapshot_bindings(
                    config,
                    cutoff=_fb_cutoff,
                    exclude_job_id=job_id,
                )
            )
            plan["_pre_exdiv_r03_bindings"] = _fb_r03_bindings
            plan["_pre_exdiv_r03_binding_errors"] = _fb_r03_errors
        _fb_guard_days = 15 if plan.get("mode") == "MANUAL_DAILY" else None
        _fb_confirmed_fp = (
            plan.get("_large_invalidation_fingerprint")
            if isinstance(plan.get("_large_invalidation_fingerprint"), str)
            else None
        )
        _fb_prior_hist = set(
            plan.get("_cumulative_invalidation_deleted_hist_sessions") or ()
        )
        try:
            _fallback_profile_refresh = refresh_rebased_symbol_price_profiles(
                config,
                research_cutoff=_fb_cutoff,
                profile_contract=load_price_profile_contract(_CONFIG_ROOT).document,
                on_non_proportional_drift="REPORT",
                current_job_id=job_id,
                max_unconfirmed_invalidation_days=_fb_guard_days,
                confirmed_invalidation_fingerprint=_fb_confirmed_fp,
                prior_deleted_sessions=_fb_prior_hist or None,
            )
        except _ProfileDriftGuardError as _fb_guard_err:
            raise DataJobError(
                "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                str(_fb_guard_err),
                status=409,
            ) from _fb_guard_err
        if isinstance(plan, dict):
            plan["_fallback_profile_refresh"] = _fallback_profile_refresh
            ex_div_meta = plan.get("_ex_dividend_qfq_backfill")
            if isinstance(ex_div_meta, dict):
                ex_div_meta["profile_capture_refresh"] = _fallback_profile_refresh
        if (
            _fallback_profile_refresh.get("refreshed_rows")
            or _fallback_profile_refresh.get("closed_stale_sessions")
            or _fallback_profile_refresh.get("drift_invalidation_reports")
        ):
            data_job_pg.clear_watermark_caches()
        if _fallback_profile_refresh.get("drifted_entries"):
            drift_inv_report = _invalidate_profile_drift(
                config,
                plan=plan,
                job_id=job_id,
                cutoff=_fb_cutoff,
                drift_result=_fallback_profile_refresh,
                base_modules=base_modules,
                research_modules=research_modules,
            )
            if isinstance(plan, dict) and drift_inv_report is not None:
                ex_div_meta = plan.get("_ex_dividend_qfq_backfill")
                if isinstance(ex_div_meta, dict):
                    ex_div_meta["profile_drift_invalidation"] = drift_inv_report
        _unclosed_pure_days = [
            date.fromisoformat(s)
            for s in (
                _fallback_profile_refresh.get("unclosed_pending_stale_sessions") or ()
            )
            if isinstance(s, str) and s
        ]
        if _unclosed_pure_days and isinstance(plan, dict):
            # 刷新后仍未闭合的早期画像 STALE 日，纳入当前任务普通 CORE_PROFILE 生产（若已选），
            # 绝不静默跳过导致任务假成功。
            _register_invalidation_recompute_to_plan(
                config,
                job_id=job_id,
                plan=plan,
                cutoff=_fb_cutoff,
                recompute_sessions_by_table={
                    "stock.source_symbol_price_profiles": sorted(_unclosed_pure_days)
                },
                base_modules=base_modules,
                research_modules=research_modules,
                pre_inv_r03_bindings=plan.get("_pre_exdiv_r03_bindings"),
                pre_inv_r03_binding_errors=plan.get("_pre_exdiv_r03_binding_errors"),
            )

    planned_limit_day_days = {
        unit["target_session"]
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "LIMIT_RESEARCH_DAY"
        and unit.get("status") == "NOT_STARTED"
    }
    planned_limit_outcome_days = {
        unit["target_session"]
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "LIMIT_RESEARCH_OUTCOME"
        and unit.get("status") == "NOT_STARTED"
    }
    planned_limit_days = planned_limit_day_days | planned_limit_outcome_days
    planned_limit_birth_days = {
        unit["target_session"]
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "LIMIT_RESEARCH_EVENTS"
        and unit.get("status") == "NOT_STARTED"
    }
    planned_limit_commonality_days = {
        unit["target_session"]
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "LIMIT_COMMONALITY"
        and unit.get("status") == "NOT_STARTED"
    }
    finish_limit_tracking = None
    daily_scope = plan.get("daily_scope_summary")
    limit_scope_error = (
        daily_scope.get("limit_scope_error")
        if isinstance(daily_scope, Mapping)
        else None
    )
    if limit_scope_error:
        incomplete_stage_errors.append(
            ("LIMIT_RESEARCH_SCOPE_UNAVAILABLE", limit_scope_error)
        )
    if isinstance(daily_scope, Mapping) and daily_scope.get("fundamental_plan_error"):
        incomplete_stage_errors.append(
            ("FUNDAMENTAL_SCOPE_UNAVAILABLE", daily_scope["fundamental_plan_error"])
        )
    if (
        not base_modules
        and not research_modules
        and not planned_limit_days
        and not planned_limit_birth_days
        and not planned_limit_commonality_days
    ):
        if selected_sources - _ALL_SOURCE_MODULES:
            raise DataJobError(
                "DATA_JOB_SOURCE_MODULE_INVALID",
                "来源层只能选择BaoStock价格、主资料/名录、参考指数和TDX行业/GN成员关系。",
                status=409,
            )
        if incomplete_stage_errors:
            code, message = incomplete_stage_errors[0]
            raise DataJobError(code, message, status=409)
        return
    cutoff = date.fromisoformat(plan["research_cutoff"])
    _, _, cal_revision, calendar_sessions = _load_calendar(cutoff)
    session_set_cal = set(calendar_sessions)
    session_index_cal = {
        session: index for index, session in enumerate(calendar_sessions)
    }
    from stock_a.storage.postgres.data_jobs_invalidation import (
        LargeInvalidationConfirmationRequiredError,
    )

    derived_guard_days = 15 if plan.get("mode") == "MANUAL_DAILY" else None
    derived_confirmed_fp = (
        plan.get("_large_invalidation_fingerprint")
        if isinstance(plan.get("_large_invalidation_fingerprint"), str)
        else None
    )
    specialty_ready = has_applied_migration(config, 127)
    limit_units: dict[tuple[str, date], dict[str, Any]] = {
        (unit["stage_code"], unit["target_session"]): unit
        for unit in plan.get("stage_units", ())
        if (
            unit.get("stage_code") in _LIMIT_RESEARCH_STAGE_TABLES
            or unit.get("stage_code") == "LIMIT_COMMONALITY"
        )
        and unit.get("status") == "NOT_STARTED"
    }
    started_limit_units: set[tuple[str, date]] = set()
    post_limit_births: set[date] = set()
    post_limit_tracking: set[date] = set()
    post_limit_outcomes: set[date] = set()
    post_limit_m5_due_check_days: set[date] = set()
    limit_birth_classifications: dict[str, Any] = {}
    _LIMIT_BIRTH_TABLES = frozenset(
        {
            "stock.limit_research_event",
            "stock.limit_research_coverage_day",
            "stock.limit_research_coverage_board_day",
        }
    )
    _LIMIT_DAY_TABLES = frozenset(
        {
            "stock.limit_tracking_day",
            "stock.limit_event_observation",
            "stock.limit_stock_day",
            "stock.limit_stock_board_change",
        }
    )

    def _begin_limit_stage_shared(stage: str, day: date) -> None:
        key = (stage, day)
        unit = limit_units.get(key)
        if unit is None or (
            key not in started_limit_units and unit.get("status") != "NOT_STARTED"
        ):
            new_units: list[dict[str, Any]] = []
            _unit(
                new_units,
                stage=stage,
                target_session=day,
                business_table=(
                    _LIMIT_RESEARCH_STAGE_TABLES.get(stage) or _STAGE_TABLES[stage][0]
                ),
            )
            (unit,) = new_units
            data_job_pg.register_dynamic_progress_units(
                config, job_id=job_id, units=new_units
            )
            plan["stage_units"] = [
                row
                for row in plan.get("stage_units", ())
                if unit_key(row) != unit_key(unit)
            ] + new_units
            plan["planned_unit_count"] = len(plan["stage_units"])
            limit_units[key] = unit
        if key not in started_limit_units:
            begin_callback(job_id=job_id, units=(unit,))
            unit["status"] = "RUNNING"
            started_limit_units.add(key)

    def _record_limit_stage_shared(
        stage: str,
        day: date,
        *,
        rows: int,
        expected_rows: int | None = None,
        quality: str,
        no_change: bool = False,
    ) -> None:
        _begin_limit_stage_shared(stage, day)
        unit = limit_units[stage, day]
        exp_val = rows if expected_rows is None else expected_rows
        data_job_pg.mark_progress_verified(
            config,
            job_id=job_id,
            stage_code=stage,
            target_session=day,
            business_table=unit["business_table"],
            verified_rows=rows,
            expected_rows=exp_val,
            inserted_rows=0,
            updated_rows=0,
            quality_status=(
                "COMPLETE_BUSINESS_KEY_READBACK" if quality == "COMPLETE" else quality
            ),
            no_change=no_change,
            calendar_revision=cal_revision,
        )
        final_status = "NO_CHANGE" if no_change else "COMPLETED"
        unit["status"] = final_status
        uk = unit_key(unit)
        for row in plan.get("stage_units", ()):
            if unit_key(row) == uk:
                row["status"] = final_status
        started_limit_units.discard((stage, day))
        resolved_unit_keys.add(uk)

    def _mark_limit_stage_failed(
        stage: str,
        day: date,
        *,
        error: Exception,
        message_prefix: str,
    ) -> None:
        key = (stage, day)
        unit = limit_units.get(key)
        if unit is not None:
            mark_units_incomplete(
                (unit,),
                stage_code=stage,
                error=error,
                message_prefix=message_prefix,
            )
            unit["status"] = "INCOMPLETE"
            uk = unit_key(unit)
            for row in plan.get("stage_units", ()):
                if unit_key(row) == uk:
                    row["status"] = "INCOMPLETE"
            resolved_unit_keys.discard(uk)
        started_limit_units.discard(key)

    def _absorb_limit_invalidation(
        inv_report: Any,
        *,
        into_planned: bool = False,
        births_target: set[date] | None = None,
        tracking_target: set[date] | None = None,
        outcomes_target: set[date] | None = None,
        exclude_active_keys: set[tuple[str, date]] | None = None,
    ) -> None:
        """消费真实 Writer 返回的涨停专题失效报告，直接登记动态计划并撤销已失效单元的内存完成态。"""
        if not specialty_ready or not isinstance(inv_report, Mapping):
            return
        rec_raw = inv_report.get("recompute_sessions_by_table")
        if not isinstance(rec_raw, Mapping) or not rec_raw:
            return
        active_exclude = exclude_active_keys or set()
        filtered_rec: dict[str, list[str]] = {}
        for ltbl, d_list in rec_raw.items():
            valid_isos: list[str] = []
            for ds in d_list or ():
                try:
                    d_obj = ds if type(ds) is date else date.fromisoformat(str(ds))
                except ValueError:
                    continue
                if d_obj > cutoff or d_obj not in session_set_cal:
                    continue
                if ltbl in _LIMIT_BIRTH_TABLES:
                    if ("LIMIT_RESEARCH_EVENTS", d_obj) in active_exclude:
                        continue
                    valid_isos.append(d_obj.isoformat())
                    post_limit_births.add(d_obj)
                    if into_planned:
                        planned_limit_birth_days.add(d_obj)
                    if births_target is not None:
                        births_target.add(d_obj)
                    uk = ("LIMIT_RESEARCH_EVENTS", d_obj, "stock.limit_research_event")
                    resolved_unit_keys.discard(uk)
                    started_limit_units.discard(("LIMIT_RESEARCH_EVENTS", d_obj))
                elif ltbl in _LIMIT_DAY_TABLES:
                    if ("LIMIT_RESEARCH_DAY", d_obj) in active_exclude:
                        continue
                    valid_isos.append(d_obj.isoformat())
                    post_limit_tracking.add(d_obj)
                    if into_planned:
                        planned_limit_day_days.add(d_obj)
                        planned_limit_days.add(d_obj)
                    if tracking_target is not None:
                        tracking_target.add(d_obj)
                    uk = ("LIMIT_RESEARCH_DAY", d_obj, "stock.limit_tracking_day")
                    resolved_unit_keys.discard(uk)
                    started_limit_units.discard(("LIMIT_RESEARCH_DAY", d_obj))
                elif ltbl == "stock.limit_research_outcome":
                    if ("LIMIT_RESEARCH_OUTCOME", d_obj) in active_exclude:
                        continue
                    valid_isos.append(d_obj.isoformat())
                    post_limit_outcomes.add(d_obj)
                    if into_planned:
                        planned_limit_outcome_days.add(d_obj)
                        planned_limit_days.add(d_obj)
                    if outcomes_target is not None:
                        outcomes_target.add(d_obj)
                    uk = (
                        "LIMIT_RESEARCH_OUTCOME",
                        d_obj,
                        "stock.limit_research_outcome",
                    )
                    resolved_unit_keys.discard(uk)
                    started_limit_units.discard(("LIMIT_RESEARCH_OUTCOME", d_obj))
                else:
                    valid_isos.append(d_obj.isoformat())
            if valid_isos:
                filtered_rec[str(ltbl)] = sorted(set(valid_isos))
        if not filtered_rec or not isinstance(plan, dict):
            return
        dyn_units, _, _ = _apply_dynamic_recompute_units_to_plan(
            plan,
            recompute_sessions_by_table=filtered_rec,
            base_modules=base_modules,
            research_modules=research_modules,
        )
        if dyn_units:
            data_job_pg.register_dynamic_progress_units(
                config, job_id=job_id, units=dyn_units
            )
            for u in dyn_units:
                if u.get("stage_code") in _LIMIT_RESEARCH_STAGE_TABLES:
                    limit_units[(u["stage_code"], u["target_session"])] = u

    if specialty_ready and isinstance(
        plan.get("_cleanup_limit_recompute_by_table"), Mapping
    ):
        _absorb_limit_invalidation(
            {"recompute_sessions_by_table": plan["_cleanup_limit_recompute_by_table"]},
            into_planned=True,
        )

    ep_caps = plan.get("endpoint_capture_ids_by_session")
    coordinate_caps = plan.get("endpoint_capture_ids_by_session_coordinate", {})
    raw_ep_caps = (
        coordinate_caps.get("RAW_UNADJUSTED", {})
        if isinstance(coordinate_caps, Mapping)
        else {}
    )
    if (
        plan.get("operation") == "FILL_MISSING"
        and plan.get("_fill_missing_prices_pending_at_plan") is True
        and not bool(plan.get("replace_known_incomplete_observation_successors"))
        and "BAOSTOCK_PRICES" not in failed_sources
        and not plan.get("_price_revision_invalidation_recompute")
    ):
        ex_div_info = plan.get("_ex_dividend_qfq_backfill")
        ex_div_changed = bool(
            isinstance(ex_div_info, Mapping)
            and (
                ex_div_info.get("affected_sessions")
                or ex_div_info.get("rebased_symbols")
            )
        )
        batch_written = False
        if isinstance(source_result, Mapping):
            for br in source_result.get("batch_results") or ():
                if isinstance(br, Mapping) and (
                    int(br.get("inserted_rows", 0) or 0) > 0
                    or int(br.get("updated_rows", 0) or 0) > 0
                ):
                    batch_written = True
                    break
        if not ex_div_changed and not batch_written:
            wm_after_px = data_job_pg.read_module_completion_watermarks(
                config,
                cutoff=cutoff,
                fast_plan_mode=True,
            ).get("completed_sessions_by_module", {})
            scope_summary_exec = plan.get("daily_scope_summary")
            auto_sched_exec = (
                scope_summary_exec.get("module_sessions")
                if isinstance(scope_summary_exec, Mapping)
                else None
            ) or {}
            tdx_changed_exec = any(
                u.get("stage_code") == "SOURCE_SECTOR_MEMBERS"
                and u.get("status") == "NOT_STARTED"
                for u in plan.get("stage_units", ())
            )
            idx_changed_exec = any(
                u.get("stage_code") == "SOURCE_BAOSTOCK_MARKET_INDICES"
                and u.get("status") == "NOT_STARTED"
                for u in plan.get("stage_units", ())
            )
            skipped_exec_units = _apply_fill_missing_completed_no_change(
                plan.get("stage_units", ()),
                completed_by_mod={},
                watermarks=wm_after_px,
                fep_forced_by_mod={},
                auto_sched_by_mod=auto_sched_exec,
                tdx_pending=tdx_changed_exec,
                idx_pending=idx_changed_exec,
            )
            if skipped_exec_units:
                data_job_pg.mark_progress_no_change_batch(
                    config, job_id=job_id, units=skipped_exec_units
                )
                for su in skipped_exec_units:
                    resolved_unit_keys.add(unit_key(su))

    if "PRICE_LIMITS" in base_modules:
        from stock_a.research.price_limits import PRICE_LIMIT_CONTRACT_VERSION
        from stock_a.storage.postgres.price_limits import (
            persist_source_price_limits_for_session,
        )

        limit_days = tuple(
            date.fromisoformat(day)
            for day in plan.get("module_output_sessions", {}).get("PRICE_LIMITS", ())
        )
        for day in limit_days:
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "PRICE_LIMITS"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            day_capture_id = (
                int(raw_ep_caps[day.isoformat()])
                if isinstance(raw_ep_caps, Mapping)
                and type(raw_ep_caps.get(day.isoformat())) is int
                else source_capture_id
            )
            begin_callback(job_id=job_id, units=day_units)
            try:
                report = persist_source_price_limits_for_session(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_capture_id,
                    current_job_id=job_id,
                    max_unconfirmed_invalidation_days=derived_guard_days,
                    confirmed_invalidation_fingerprint=derived_confirmed_fp,
                )
                _absorb_limit_invalidation(
                    report.get("limit_invalidation"), into_planned=True
                )
                if not report.get("universe_complete", True):
                    raise DataJobError(
                        "PRICE_LIMITS_RAW_UNIVERSE_INCOMPLETE",
                        f"涨跌停限价({day})权威RAW3总体未闭合（缺名录={not report.get('directory_available')}，缺股数={report.get('missing_directory_symbols_count', 0)}），已保旧行未清理。",
                        status=409,
                    )
                for unit in day_units:
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=day,
                        source_capture_id=day_capture_id,
                        calendar_revision=report["calendar_revision"],
                        producer_version=PRICE_LIMIT_CONTRACT_VERSION,
                        research_cutoff=cutoff,
                    )
                    if actual_rows != report["row_count"]:
                        raise DataJobError(
                            "PRICE_LIMITS_READBACK_MISMATCH",
                            f"涨跌停限价({day})独立PG读回行数({actual_rows})与预期({report['row_count']})不一致。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="PRICE_LIMITS",
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=day_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=report["row_count"],
                        inserted_rows=report["row_count"],
                        quality_status="COMPLETE_RAW_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=(report.get("status") == "NO_CHANGE"),
                        producer_version=PRICE_LIMIT_CONTRACT_VERSION,
                        calendar_revision=report["calendar_revision"],
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except LargeInvalidationConfirmationRequiredError as guard_err:
                mark_units_incomplete(
                    day_units,
                    stage_code="PRICE_LIMITS",
                    error=guard_err,
                    message_prefix="涨跌停限价触发大范围历史清空安全熔断保护",
                )
                raise DataJobError(
                    "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                    str(guard_err),
                    status=409,
                ) from guard_err
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    day_units,
                    stage_code="PRICE_LIMITS",
                    error=error,
                    message_prefix="涨跌停限价生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"涨跌停限价({day})未闭合：{str(error)[:300]}",
                    )
                )
    limit_candidate_day_set: set[date] = set()
    formal_limit_output_days: set[date] = set()
    if specialty_ready and plan.get("daily_mode") != "SOURCE_ONLY":
        formal_limit_output_days.update(
            date.fromisoformat(day) if isinstance(day, str) else day
            for day in plan.get("module_output_sessions", {}).get("LIMIT_UP_LADDER", ())
        )
        formal_limit_output_days.update(planned_limit_day_days)
        if isinstance(daily_scope, Mapping):
            raw_formal_sessions = daily_scope.get("limit_formal_output_sessions")
            if isinstance(raw_formal_sessions, Sequence) and not isinstance(
                raw_formal_sessions, (str, bytes)
            ):
                for item in raw_formal_sessions:
                    try:
                        d_obj = (
                            item
                            if type(item) is date
                            else date.fromisoformat(str(item))
                        )
                    except ValueError:
                        continue
                    if d_obj <= cutoff and d_obj in session_set_cal:
                        formal_limit_output_days.add(d_obj)
            else:
                biz_cov = daily_scope.get("business_coverage")
                anchor_raw = (
                    biz_cov.get("anchor_start")
                    if isinstance(biz_cov, Mapping)
                    else None
                )
                target_raw = daily_scope.get("target_session")
                if isinstance(anchor_raw, str) and isinstance(target_raw, str):
                    try:
                        anchor_d = date.fromisoformat(anchor_raw)
                        target_d = min(date.fromisoformat(target_raw), cutoff)
                    except ValueError:
                        anchor_d = None
                        target_d = None
                    if anchor_d is not None and target_d is not None:
                        formal_limit_output_days.update(
                            s for s in calendar_sessions if anchor_d <= s <= target_d
                        )
        formal_limit_output_days &= session_set_cal
    limit_refresh_tracking: set[date] = set()
    limit_refresh_outcomes: set[date] = set()
    limit_failed_birth_days: set[date] = set()
    limit_repair_scope: tuple[date, ...] | None = None
    limit_scope_basic_capture_id: int | None = None
    limit_explicit_recompute = specialty_ready and plan.get("operation") in {
        "RECOMPUTE",
        "CLEAR_AND_REGENERATE",
    }

    if (
        "LIMIT_UP_LADDER" in base_modules
        or planned_limit_days
        or planned_limit_birth_days
    ):
        from stock_a.research.limit_research import ACTIVE_SESSION_COUNT
        from stock_a.research.limit_up_ladder import LIMIT_UP_LADDER_CONTRACT_VERSION
        from stock_a.storage.postgres.limit_up_ladder import (
            persist_limit_up_streaks_for_session,
        )
        from stock_a.storage.postgres.price_limits import (
            persist_source_price_limits_for_session as persist_warmup_limits,
        )
        from stock_a.storage.postgres.limit_research import (
            persist_limit_birth_from_source,
            read_limit_birth_keys,
            read_limit_birth_warmup_days,
            read_limit_refresh_days,
        )

        refreshed_ladder_days = set()
        failed_ladder_days = set()
        ladder_days = tuple(
            date.fromisoformat(day)
            for day in plan.get("module_output_sessions", {}).get("LIMIT_UP_LADDER", ())
        )
        begin_limit_stage = _begin_limit_stage_shared
        record_limit_stage = _record_limit_stage_shared

        for day in ladder_days:
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "LIMIT_UP_LADDER"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            day_capture_id = (
                int(raw_ep_caps[day.isoformat()])
                if isinstance(raw_ep_caps, Mapping)
                and type(raw_ep_caps.get(day.isoformat())) is int
                else source_capture_id
            )
            begin_callback(job_id=job_id, units=day_units)
            try:
                report = persist_limit_up_streaks_for_session(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_capture_id,
                    current_job_id=job_id,
                    max_unconfirmed_invalidation_days=derived_guard_days,
                    confirmed_invalidation_fingerprint=derived_confirmed_fp,
                )
                _absorb_limit_invalidation(
                    report.get("limit_invalidation"), into_planned=True
                )
                if not report.get("universe_complete", True):
                    raise DataJobError(
                        "LIMIT_UP_LADDER_UNIVERSE_INCOMPLETE",
                        f"连板梯队({day})当日权威限价总体未闭合（缺名录={not report.get('directory_available')}，缺股数={report.get('missing_directory_symbols_count', 0)}），已保护旧行未清理，不假报完成。",
                        status=409,
                    )
                for unit in day_units:
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=day,
                        source_capture_id=day_capture_id,
                        calendar_revision=report["calendar_revision"],
                        producer_version=LIMIT_UP_LADDER_CONTRACT_VERSION,
                        research_cutoff=cutoff,
                    )
                    if actual_rows != report["row_count"]:
                        raise DataJobError(
                            "LIMIT_UP_LADDER_READBACK_MISMATCH",
                            f"连板梯队({day})独立PG读回行数({actual_rows})与预期({report['row_count']})不一致。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="LIMIT_UP_LADDER",
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=day_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=report["row_count"],
                        inserted_rows=report["row_count"],
                        quality_status="COMPLETE_RAW_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=(report.get("status") == "NO_CHANGE"),
                        producer_version=LIMIT_UP_LADDER_CONTRACT_VERSION,
                        calendar_revision=report["calendar_revision"],
                    )
                    resolved_unit_keys.add(unit_key(unit))
                refreshed_ladder_days.add(day)
            except LargeInvalidationConfirmationRequiredError as guard_err:
                failed_ladder_days.add(day)
                mark_units_incomplete(
                    day_units,
                    stage_code="LIMIT_UP_LADDER",
                    error=guard_err,
                    message_prefix="连板梯队触发大范围历史清空安全熔断保护",
                )
                raise DataJobError(
                    "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                    str(guard_err),
                    status=409,
                ) from guard_err
            except Exception as error:  # noqa: BLE001
                failed_ladder_days.add(day)
                mark_units_incomplete(
                    day_units,
                    stage_code="LIMIT_UP_LADDER",
                    error=error,
                    message_prefix="连板梯队生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"连板梯队({day})未闭合：{str(error)[:300]}",
                    )
                )
        explicit_limit_recompute = limit_explicit_recompute
        candidate_day_set = (
            set(ladder_days) | planned_limit_day_days if specialty_ready else set()
        )
        candidate_days = tuple(sorted(candidate_day_set | planned_limit_outcome_days))
        repair_scope = candidate_days if explicit_limit_recompute else None
        limit_candidate_day_set = set(candidate_day_set)
        limit_repair_scope = repair_scope
        refresh_births, refresh_tracking, refresh_outcomes = (
            read_limit_refresh_days(
                config,
                through=cutoff,
                cutoff=cutoff,
                candidates=tuple(sorted(candidate_day_set)),
                sessions=calendar_sessions,
                repair_scope=repair_scope,
                split_outcomes=True,
                outcome_candidates=tuple(
                    sorted(planned_limit_outcome_days & session_set_cal)
                ),
            )
            if specialty_ready
            else (set(), set(), set())
        )
        if specialty_ready:
            refresh_births.update(
                d for d in post_limit_births if d <= cutoff and d in session_set_cal
            )
            refresh_tracking.update(
                d
                for d in (planned_limit_day_days | post_limit_tracking)
                if d <= cutoff and d in session_set_cal
            )
            refresh_outcomes.update(
                d
                for d in (planned_limit_outcome_days | post_limit_outcomes)
                if d <= cutoff and d in session_set_cal
            )
        forced_days = (
            set(ladder_days) - failed_ladder_days if explicit_limit_recompute else set()
        )
        refresh_tracking.update(forced_days)
        refresh_outcomes.update(forced_days)
        output_days = candidate_day_set | refresh_tracking
        formal_active_limit_days = output_days | (
            (planned_limit_outcome_days | refresh_outcomes) & formal_limit_output_days
        )
        session_index = session_index_cal
        warmup_candidates = {
            pre
            for day in formal_active_limit_days
            if day in session_index
            for pre in calendar_sessions[
                max(0, session_index[day] - ACTIVE_SESSION_COUNT) : session_index[day]
            ]
        } - candidate_day_set
        warmup_days = (
            read_limit_birth_warmup_days(
                config, candidates=tuple(sorted(warmup_candidates)), cutoff=cutoff
            )
            if specialty_ready
            else {}
        )
        birth_days = (
            candidate_day_set
            | (planned_limit_birth_days if specialty_ready else set())
            | refresh_births
            | warmup_days.keys()
        )
        research_days = birth_days | refresh_tracking | refresh_outcomes
        if research_days:
            scope = _check_baostock_universe_complete(
                config, sessions=tuple(sorted(research_days)), cutoff=cutoff
            )
            limit_scope_basic_capture_id = scope["basic_capture_id"]
            directory_by_day = scope["directory_capture_ids"]
            failed_birth_days = set(failed_ladder_days)
            produced_warmup_limits = set()
            for day, has_limits in sorted(warmup_days.items()):
                if has_limits:
                    continue
                try:
                    begin_limit_stage("LIMIT_RESEARCH_EVENTS", day)
                    warmup_pl_rep = persist_warmup_limits(
                        config,
                        target_session=day,
                        research_cutoff=cutoff,
                        stock_basic_capture_id=scope["basic_capture_id"],
                        current_job_id=job_id,
                        max_unconfirmed_invalidation_days=derived_guard_days,
                        confirmed_invalidation_fingerprint=derived_confirmed_fp,
                    )
                    _absorb_limit_invalidation(
                        warmup_pl_rep.get("limit_invalidation"),
                        births_target=refresh_births,
                        tracking_target=refresh_tracking,
                        outcomes_target=refresh_outcomes,
                        exclude_active_keys={("LIMIT_RESEARCH_EVENTS", day)},
                    )
                    produced_warmup_limits.add(day)
                except LargeInvalidationConfirmationRequiredError as guard_err:
                    failed_birth_days.add(day)
                    _mark_limit_stage_failed(
                        "LIMIT_RESEARCH_EVENTS",
                        day,
                        error=guard_err,
                        message_prefix=f"涨停专题前置限价({day})触发安全熔断保护",
                    )
                    raise DataJobError(
                        "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                        str(guard_err),
                        status=409,
                    ) from guard_err
                except Exception as error:  # noqa: BLE001
                    failed_birth_days.add(day)
                    _mark_limit_stage_failed(
                        "LIMIT_RESEARCH_EVENTS",
                        day,
                        error=error,
                        message_prefix=f"涨停专题前置限价({day})未闭合",
                    )
                    incomplete_stage_errors.append(
                        (
                            extract_error_code(error),
                            f"涨停专题前置限价({day})未闭合：{str(error)[:300]}",
                        )
                    )
            for day in sorted(birth_days - failed_birth_days):
                try:
                    if day in warmup_days or (
                        day in output_days
                        and day in session_index
                        and any(
                            0
                            < session_index[day] - session_index[pre]
                            <= ACTIVE_SESSION_COUNT
                            for pre in produced_warmup_limits
                        )
                    ):
                        begin_limit_stage("LIMIT_RESEARCH_EVENTS", day)
                        warmup_lad_rep = persist_limit_up_streaks_for_session(
                            config,
                            target_session=day,
                            research_cutoff=cutoff,
                            current_job_id=job_id,
                            max_unconfirmed_invalidation_days=derived_guard_days,
                            confirmed_invalidation_fingerprint=derived_confirmed_fp,
                        )
                        _absorb_limit_invalidation(
                            warmup_lad_rep.get("limit_invalidation"),
                            births_target=refresh_births,
                            tracking_target=refresh_tracking,
                            outcomes_target=refresh_outcomes,
                            exclude_active_keys={("LIMIT_RESEARCH_EVENTS", day)},
                        )
                        refreshed_ladder_days.add(day)
                    existing = read_limit_birth_keys(config, session=day, cutoff=cutoff)
                    if (
                        day not in refreshed_ladder_days
                        and day not in forced_days
                        and existing is not None
                    ):
                        record_limit_stage(
                            "LIMIT_RESEARCH_EVENTS",
                            day,
                            rows=len(existing[1]),
                            quality=existing[0],
                            no_change=True,
                        )
                        continue
                    directory_id = directory_by_day.get(day.isoformat())
                    begin_limit_stage("LIMIT_RESEARCH_EVENTS", day)
                    birth_inv_out: dict[str, Any] = {}
                    coverage = persist_limit_birth_from_source(
                        config,
                        session=day,
                        sessions=calendar_sessions,
                        cutoff=cutoff,
                        directory_capture_id=directory_id,
                        stock_basic_capture_id=scope["basic_capture_id"],
                        directory_reconciled=scope["directory_complete_by_day"].get(
                            day.isoformat(), False
                        ),
                        current_job_id=job_id,
                        invalidation_out=birth_inv_out,
                        max_unconfirmed_invalidation_days=derived_guard_days,
                        confirmed_invalidation_fingerprint=derived_confirmed_fp,
                        classification_out=limit_birth_classifications,
                    )
                    # N04/P05/Q02：出生纠错产生的真实物理删除日期立即纳入本次合法补算，同时排除当前正在生产的自身单元。
                    _absorb_limit_invalidation(
                        birth_inv_out,
                        births_target=refresh_births,
                        tracking_target=refresh_tracking,
                        outcomes_target=refresh_outcomes,
                        exclude_active_keys={("LIMIT_RESEARCH_EVENTS", day)},
                    )
                    if read_limit_birth_keys(config, session=day, cutoff=cutoff) != (
                        coverage.assessment_status,
                        coverage.confirmed,
                    ):
                        raise DataJobError(
                            "LIMIT_RESEARCH_BIRTH_READBACK_MISMATCH",
                            f"涨停专题({day})独立读回与确认样本键不一致。",
                            status=409,
                        )
                    record_limit_stage(
                        "LIMIT_RESEARCH_EVENTS",
                        day,
                        rows=len(coverage.confirmed),
                        quality=coverage.assessment_status,
                    )
                    post_limit_births.discard(day)
                except LargeInvalidationConfirmationRequiredError as guard_err:
                    failed_birth_days.add(day)
                    _mark_limit_stage_failed(
                        "LIMIT_RESEARCH_EVENTS",
                        day,
                        error=guard_err,
                        message_prefix=f"涨停专题出生事实({day})触发安全熔断保护",
                    )
                    raise DataJobError(
                        "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                        str(guard_err),
                        status=409,
                    ) from guard_err
                except Exception as error:  # noqa: BLE001
                    failed_birth_days.add(day)
                    _mark_limit_stage_failed(
                        "LIMIT_RESEARCH_EVENTS",
                        day,
                        error=error,
                        message_prefix=f"涨停专题出生事实({day})未闭合",
                    )
                    incomplete_stage_errors.append(
                        (
                            extract_error_code(error),
                            f"涨停专题出生事实({day})未闭合：{str(error)[:300]}",
                        )
                    )
            _, dependent_tracking, dependent_outcomes = read_limit_refresh_days(
                config,
                through=cutoff,
                cutoff=cutoff,
                candidates=tuple(sorted(candidate_day_set)),
                sessions=calendar_sessions,
                repair_scope=tuple(sorted(birth_days))
                if explicit_limit_recompute
                else None,
                split_outcomes=True,
                outcome_candidates=tuple(
                    sorted(planned_limit_outcome_days & session_set_cal)
                ),
            )
            refresh_tracking.update(dependent_tracking)
            refresh_outcomes.update(dependent_outcomes)
            limit_refresh_tracking.update(refresh_tracking)
            limit_refresh_outcomes.update(refresh_outcomes)
            limit_failed_birth_days.update(failed_birth_days)

    def _run_limit_commonality_stage(extra_candidate_days: Sequence[date] = ()) -> None:
        """阶段 C：行业/GN 市场共性窄表独立离线生产（0132 未部署自动跳过；纯基础模式不暗中生产；消费 Writer 状态）。"""
        if not specialty_ready or not has_applied_migration(config, 132):
            return
        # 纯基础模式（无业务模块、无涨停计划且无共性独立补缺日）绝不暗中生产共性
        if not (
            planned_limit_commonality_days
            or limit_candidate_day_set
            or extra_candidate_days
            or ("R03_SECTOR_NATIVE" in research_modules)
        ):
            return
        from stock_a.storage.postgres.limit_commonality import (
            inspect_limit_commonality_days,
            persist_limit_board_commonality_for_session,
        )

        # 仅把已计划共性日与本轮显式触发日传入（首启严格限最近 30 会话 + 历史已产修订，绝不把旧 limit_candidate_day_set 全量扩窗）
        cand_days = sorted(
            (
                set(planned_limit_commonality_days)
                | {d for d in extra_candidate_days if d in session_set_cal}
            )
            & session_set_cal
        )
        commonality_states = inspect_limit_commonality_days(
            config,
            cutoff=cutoff,
            sessions=calendar_sessions,
            candidate_days=tuple(cand_days),
        )
        commonality_days = sorted(
            day
            for day, st in commonality_states.items()
            if st.get("status") == "NEED_REFRESH"
        )
        handled_commonality_days: set[date] = set()
        for c_day in commonality_days:
            if c_day in limit_failed_birth_days:
                if ("LIMIT_COMMONALITY", c_day) in limit_units:
                    dep_err = DataJobError(
                        "LIMIT_COMMONALITY_UPSTREAM_BIRTH_FAILED",
                        f"涨停市场共性({c_day})因上游出生未闭合而跳过",
                        status=409,
                    )
                    _mark_limit_stage_failed(
                        "LIMIT_COMMONALITY",
                        c_day,
                        error=dep_err,
                        message_prefix=f"涨停市场共性({c_day})未闭合",
                    )
                    handled_commonality_days.add(c_day)
                continue
            try:
                _begin_limit_stage_shared("LIMIT_COMMONALITY", c_day)
                handled_commonality_days.add(c_day)
                res = persist_limit_board_commonality_for_session(
                    config,
                    session=c_day,
                    cutoff=cutoff,
                    precomputed_classification=limit_birth_classifications.get(
                        c_day.isoformat()
                    ),
                )
                r_status = str(res.get("status") or "")
                if r_status in {"COMPLETED", "NO_CHANGE"}:
                    verified_cnt = int(
                        res.get("verified_rows", res.get("row_count") or 0)
                    )
                    expected_cnt = int(
                        res.get("expected_rows", res.get("row_count") or 0)
                    )
                    _record_limit_stage_shared(
                        "LIMIT_COMMONALITY",
                        c_day,
                        rows=verified_cnt,
                        expected_rows=expected_cnt,
                        quality="COMPLETE",
                        no_change=(r_status == "NO_CHANGE"),
                    )
                else:
                    # 缺 R03 绑定、对账失配、读回失配、未部署或覆盖缺失：绝不冒充 0 行 NO_CHANGE 完成，显式标未闭合且不拖坏上游基础
                    reasons = ",".join(res.get("reconciliation_reasons") or ())
                    err_msg = f"涨停市场共性({c_day})未闭合：status={r_status}" + (
                        f", reasons={reasons}" if reasons else ""
                    )
                    stage_err = DataJobError(
                        "LIMIT_COMMONALITY_INCOMPLETE",
                        err_msg,
                        status=409,
                    )
                    _mark_limit_stage_failed(
                        "LIMIT_COMMONALITY",
                        c_day,
                        error=stage_err,
                        message_prefix=f"涨停市场共性({c_day})未闭合",
                    )
                    incomplete_stage_errors.append(
                        ("LIMIT_COMMONALITY_INCOMPLETE", err_msg)
                    )
            except Exception as error:  # noqa: BLE001
                _mark_limit_stage_failed(
                    "LIMIT_COMMONALITY",
                    c_day,
                    error=error,
                    message_prefix=f"涨停专题市场共性({c_day})未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"涨停专题市场共性({c_day})未闭合：{str(error)[:300]}",
                    )
                )
        # 收口已计划但未落入 refresh_days 的 LIMIT_COMMONALITY 单元：严格复用同一完成判据，绝不将缺绑定/缺覆盖/超范围冒充 COMPLETE
        for p_day in sorted(planned_limit_commonality_days - handled_commonality_days):
            if ("LIMIT_COMMONALITY", p_day) not in limit_units:
                continue
            if p_day in limit_failed_birth_days:
                dep_err = DataJobError(
                    "LIMIT_COMMONALITY_UPSTREAM_BIRTH_FAILED",
                    f"涨停市场共性({p_day})因上游出生未闭合而跳过",
                    status=409,
                )
                _mark_limit_stage_failed(
                    "LIMIT_COMMONALITY",
                    p_day,
                    error=dep_err,
                    message_prefix=f"涨停市场共性({p_day})未闭合",
                )
                continue
            p_state = commonality_states.get(p_day) or {"status": "OUT_OF_SCOPE"}
            p_status = str(p_state.get("status") or "OUT_OF_SCOPE")
            if p_status == "ALREADY_COMPLETE":
                exp_rows = int(p_state.get("expected_rows") or 0)
                ver_rows = int(p_state.get("verified_rows") or 0)
                _record_limit_stage_shared(
                    "LIMIT_COMMONALITY",
                    p_day,
                    rows=ver_rows,
                    expected_rows=exp_rows,
                    quality="COMPLETE",
                    no_change=True,
                )
            else:
                err_msg = f"涨停市场共性({p_day})未闭合：state={p_status}"
                dep_err = DataJobError(
                    "LIMIT_COMMONALITY_INCOMPLETE",
                    err_msg,
                    status=409,
                )
                _mark_limit_stage_failed(
                    "LIMIT_COMMONALITY",
                    p_day,
                    error=dep_err,
                    message_prefix=f"涨停市场共性({p_day})未闭合",
                )
                incomplete_stage_errors.append(
                    ("LIMIT_COMMONALITY_INCOMPLETE", err_msg)
                )

    def _run_unified_limit_finish() -> None:
        """P02/P03 唯一统一后置刷新入口：先刷新真实待核出生，再精准刷新受影响 DAY 与 OUTCOME，最后执行独立共性生产。"""
        if not specialty_ready:
            return
        has_legacy_limit_work = bool(
            limit_candidate_day_set
            or planned_limit_outcome_days
            or limit_refresh_tracking
            or limit_refresh_outcomes
            or post_limit_births
            or post_limit_tracking
            or post_limit_outcomes
            or post_limit_m5_due_check_days
        )
        if not has_legacy_limit_work:
            _run_limit_commonality_stage()
            return
        from stock_a.research.limit_research import ACTIVE_SESSION_COUNT
        from stock_a.storage.postgres.limit_research import (
            mark_limit_tracking_current,
            persist_limit_birth_from_source,
            persist_limit_outcomes,
            persist_limit_stock_day,
            read_limit_birth_keys,
            read_limit_refresh_days,
            read_limit_stage_coverage,
        )

        # P02/P03/Q03：严格分离正式输出候选（candidates）与纯期限到期检查日（outcome_candidates），
        # M5 期限检查日绝不进入 candidates，不触发无关 due 日出生生成或无关 DAY 重建。
        scan_candidates = tuple(sorted(limit_candidate_day_set & session_set_cal))
        scan_outcome_candidates = tuple(
            sorted(
                (planned_limit_outcome_days | post_limit_m5_due_check_days)
                & session_set_cal
            )
        )
        effective_post_scope = (
            tuple(
                sorted(
                    set(limit_repair_scope or ())
                    | post_limit_births
                    | post_limit_tracking
                    | post_limit_outcomes
                    | post_limit_m5_due_check_days
                )
            )
            if limit_repair_scope is not None
            else None
        )
        post_scan_births, post_scan_tracking, post_scan_outcomes = (
            read_limit_refresh_days(
                config,
                through=cutoff,
                cutoff=cutoff,
                candidates=scan_candidates,
                sessions=calendar_sessions,
                repair_scope=effective_post_scope,
                split_outcomes=True,
                outcome_candidates=scan_outcome_candidates,
            )
        )
        effective_refresh_tracking = (
            limit_refresh_tracking | post_limit_tracking | post_scan_tracking
        ) - limit_failed_birth_days
        effective_refresh_outcomes = (
            limit_refresh_outcomes | post_limit_outcomes | post_scan_outcomes
        ) - limit_failed_birth_days
        # Q03：后置出生仅限明确失效/待核出生，绝不从历史到期日或 M5 检查日反推 1/3/5/10/20/30 扩大历史出生范围。
        post_births_to_run = (
            (post_limit_births | post_scan_births) & session_set_cal
        ) - limit_failed_birth_days

        # 阶段 A：先刷新真实待核出生（共享同一 persist_limit_birth_from_source 逻辑，绝不无条件重算全历史）
        basic_capture_id = limit_scope_basic_capture_id
        if post_births_to_run:
            post_scope = _check_baostock_universe_complete(
                config, sessions=tuple(sorted(post_births_to_run)), cutoff=cutoff
            )
            basic_capture_id = post_scope["basic_capture_id"]
            post_dir_by_day = post_scope["directory_capture_ids"]
            for b_day in sorted(post_births_to_run):
                try:
                    _begin_limit_stage_shared("LIMIT_RESEARCH_EVENTS", b_day)
                    b_inv_out: dict[str, Any] = {}
                    coverage = persist_limit_birth_from_source(
                        config,
                        session=b_day,
                        sessions=calendar_sessions,
                        cutoff=cutoff,
                        directory_capture_id=post_dir_by_day.get(b_day.isoformat()),
                        stock_basic_capture_id=basic_capture_id,
                        directory_reconciled=post_scope[
                            "directory_complete_by_day"
                        ].get(b_day.isoformat(), False),
                        current_job_id=job_id,
                        invalidation_out=b_inv_out,
                        max_unconfirmed_invalidation_days=derived_guard_days,
                        confirmed_invalidation_fingerprint=derived_confirmed_fp,
                        classification_out=limit_birth_classifications,
                    )
                    _absorb_limit_invalidation(
                        b_inv_out,
                        tracking_target=effective_refresh_tracking,
                        outcomes_target=effective_refresh_outcomes,
                        exclude_active_keys={("LIMIT_RESEARCH_EVENTS", b_day)},
                    )
                    if read_limit_birth_keys(config, session=b_day, cutoff=cutoff) != (
                        coverage.assessment_status,
                        coverage.confirmed,
                    ):
                        raise DataJobError(
                            "LIMIT_RESEARCH_BIRTH_READBACK_MISMATCH",
                            f"涨停专题后置出生({b_day})独立读回与确认样本键不一致。",
                            status=409,
                        )
                    _record_limit_stage_shared(
                        "LIMIT_RESEARCH_EVENTS",
                        b_day,
                        rows=len(coverage.confirmed),
                        quality=coverage.assessment_status,
                    )
                except LargeInvalidationConfirmationRequiredError as guard_err:
                    limit_failed_birth_days.add(b_day)
                    _mark_limit_stage_failed(
                        "LIMIT_RESEARCH_EVENTS",
                        b_day,
                        error=guard_err,
                        message_prefix=f"涨停专题后置出生事实({b_day})触发安全熔断保护",
                    )
                    raise DataJobError(
                        "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                        str(guard_err),
                        status=409,
                    ) from guard_err
                except Exception as error:  # noqa: BLE001
                    limit_failed_birth_days.add(b_day)
                    _mark_limit_stage_failed(
                        "LIMIT_RESEARCH_EVENTS",
                        b_day,
                        error=error,
                        message_prefix=f"涨停专题后置出生事实({b_day})未闭合",
                    )
                    incomplete_stage_errors.append(
                        (
                            extract_error_code(error),
                            f"涨停专题后置出生事实({b_day})未闭合：{str(error)[:300]}",
                        )
                    )
            # 后置出生刷新完毕后重查一次（单次，绝不循环），解锁原先因 coverage.needs_refresh 被跳过的后继
            _, post_track_after, post_out_after = read_limit_refresh_days(
                config,
                through=cutoff,
                cutoff=cutoff,
                candidates=scan_candidates,
                sessions=calendar_sessions,
                repair_scope=tuple(
                    sorted(set(effective_post_scope or ()) | post_births_to_run)
                )
                if effective_post_scope is not None
                else None,
                split_outcomes=True,
                outcome_candidates=scan_outcome_candidates,
            )
            effective_refresh_tracking.update(post_track_after)
            effective_refresh_outcomes.update(post_out_after)

        # 阶段 B：统一刷新受影响 DAY 与 OUTCOME 并独立读回核验
        affected_tracking_days: set[date] = set()
        if limit_failed_birth_days:
            affected_tracking_days = {
                observation
                for b_day in limit_failed_birth_days
                if b_day in session_index_cal
                for observation in calendar_sessions[
                    session_index_cal[b_day] : session_index_cal[b_day]
                    + ACTIVE_SESSION_COUNT
                    + 1
                ]
            }
            effective_refresh_tracking.difference_update(affected_tracking_days)
            effective_refresh_outcomes.difference_update(affected_tracking_days)

        day_stage_days = (
            limit_candidate_day_set | effective_refresh_tracking
        ) - limit_failed_birth_days
        outcome_stage_days = (
            limit_candidate_day_set
            | planned_limit_outcome_days
            | effective_refresh_outcomes
        ) - limit_failed_birth_days
        if limit_failed_birth_days:
            day_stage_days.difference_update(affected_tracking_days)
            outcome_stage_days.difference_update(affected_tracking_days)
        all_finish_days = sorted(
            (day_stage_days | outcome_stage_days) & session_set_cal
        )
        if not all_finish_days:
            _run_limit_commonality_stage(tuple(sorted(post_births_to_run)))
            return
        if basic_capture_id is None:
            fallback_scope = _check_baostock_universe_complete(
                config, sessions=tuple(all_finish_days), cutoff=cutoff
            )
            basic_capture_id = fallback_scope["basic_capture_id"]
        for day in all_finish_days:
            rebuild_day = day in effective_refresh_tracking
            rebuild_outcome = day in effective_refresh_outcomes
            failed_stages: set[str] = set()
            if rebuild_day:
                try:
                    _begin_limit_stage_shared("LIMIT_RESEARCH_DAY", day)
                    persist_limit_stock_day(
                        config,
                        sessions=calendar_sessions,
                        session=day,
                        cutoff=cutoff,
                        stock_basic_capture_id=basic_capture_id,
                    )
                    mark_limit_tracking_current(config, session=day)
                except Exception as error:  # noqa: BLE001
                    failed_stages.add("LIMIT_RESEARCH_DAY")
                    _mark_limit_stage_failed(
                        "LIMIT_RESEARCH_DAY",
                        day,
                        error=error,
                        message_prefix=f"涨停专题 LIMIT_RESEARCH_DAY({day})未闭合",
                    )
                    incomplete_stage_errors.append(
                        (
                            extract_error_code(error),
                            f"涨停专题 LIMIT_RESEARCH_DAY({day})未闭合：{str(error)[:300]}",
                        )
                    )
            if rebuild_outcome:
                try:
                    _begin_limit_stage_shared("LIMIT_RESEARCH_OUTCOME", day)
                    persist_limit_outcomes(
                        config,
                        sessions=calendar_sessions,
                        due=day,
                        cutoff=cutoff,
                        stock_basic_capture_id=basic_capture_id,
                    )
                except Exception as error:  # noqa: BLE001
                    failed_stages.add("LIMIT_RESEARCH_OUTCOME")
                    _mark_limit_stage_failed(
                        "LIMIT_RESEARCH_OUTCOME",
                        day,
                        error=error,
                        message_prefix=f"涨停专题 LIMIT_RESEARCH_OUTCOME({day})未闭合",
                    )
                    incomplete_stage_errors.append(
                        (
                            extract_error_code(error),
                            f"涨停专题 LIMIT_RESEARCH_OUTCOME({day})未闭合：{str(error)[:300]}",
                        )
                    )
            saved = read_limit_stage_coverage(
                config, session=day, sessions=calendar_sessions, cutoff=cutoff
            )
            stages_to_verify: list[tuple[str, bool, str, int, bool]] = []
            if day in day_stage_days:
                stages_to_verify.append(
                    (
                        "LIMIT_RESEARCH_DAY",
                        saved["tracking_status"] != "NOT_COMPUTED",
                        saved["tracking_status"],
                        1,
                        rebuild_day,
                    )
                )
            if day in outcome_stage_days:
                if day in formal_limit_output_days:
                    outcome_ready_for_day = bool(saved["outcome_ready"])
                else:
                    # Q03/S02：正式输出窗外已登记真实 T0 到期补算日或 M5 单期限补算日仅要求已存在有效出生覆盖的期限全部闭合，
                    # 绝不为了凑齐正式输出窗外未计划的出生日而向前递归扩张，同时缺任何有效出生或存在脏出生时诚实判未闭合。
                    active_terms = [
                        term
                        for term in saved["outcomes"]
                        if term["confirmed_due"] is not None
                    ]
                    has_stale_birth = any(
                        term.get("birth_needs_refresh") for term in saved["outcomes"]
                    )
                    outcome_ready_for_day = (
                        bool(active_terms)
                        and not has_stale_birth
                        and all(
                            term["status"] != "NOT_COMPUTED"
                            and term["generated"] == term["confirmed_due"]
                            and term["pending_refresh"] == 0
                            for term in active_terms
                        )
                    )
                stages_to_verify.append(
                    (
                        "LIMIT_RESEARCH_OUTCOME",
                        outcome_ready_for_day,
                        saved["outcome_status"],
                        sum(term["generated"] or 0 for term in saved["outcomes"]),
                        rebuild_outcome,
                    )
                )
            for stage, ready, quality, rows, did_rebuild in stages_to_verify:
                if stage in failed_stages:
                    continue
                if not ready:
                    readback_err = DataJobError(
                        "LIMIT_RESEARCH_STAGE_READBACK_INCOMPLETE",
                        f"涨停专题 {stage}({day})仍有未生产或待补的业务键。",
                        status=409,
                    )
                    _mark_limit_stage_failed(
                        stage,
                        day,
                        error=readback_err,
                        message_prefix=f"涨停专题 {stage}({day})独立读回未闭合",
                    )
                    incomplete_stage_errors.append(
                        (
                            "LIMIT_RESEARCH_STAGE_READBACK_INCOMPLETE",
                            f"涨停专题 {stage}({day})仍有未生产或待补的业务键。",
                        )
                    )
                    continue
                _record_limit_stage_shared(
                    stage,
                    day,
                    rows=rows,
                    quality=quality,
                    no_change=not did_rebuild,
                )

        # 阶段 C：独立调用市场共性生产（仅传真实出生/日级受影响日，绝不把纯 M5 到期日混入共性候选）
        _run_limit_commonality_stage(
            tuple(sorted((day_stage_days | post_births_to_run) & session_set_cal))
        )

    finish_limit_tracking = _run_unified_limit_finish

    def _day_universe_capture_id(target_day: date) -> int | None:
        """仅对本次实际新写入目录的会话锁定新目录捕获；历史会话返回 None 按单日唯一有效名录解析。"""
        written_days = plan.get("_universe_written_directory_sessions")
        if (
            isinstance(written_days, (set, frozenset, list, tuple))
            and target_day.isoformat() in written_days
        ):
            cap_val = plan.get("_universe_source_capture_id")
            return int(cap_val) if type(cap_val) is int else None
        return None

    # N01：滞后画像兜底刷新已前移至涨停专题计划集合提取之前（见 planned_limit_day_days 上方）。
    profile_contract = load_price_profile_contract(_CONFIG_ROOT).document

    if "CROSS_SECTION" in base_modules:
        from stock_a.application.source_cross_section import (
            persist_source_cross_section_for_session,
        )
        from stock_a.research.cross_section import CROSS_SECTION_CONTRACT_VERSION

        cross_days = tuple(
            date.fromisoformat(day)
            for day in plan.get("module_output_sessions", {}).get("CROSS_SECTION", ())
        )
        cs_shared_cache: dict[str, Any] = {}
        for day in cross_days:
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "CROSS_SECTION"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                day_dir_capture_id = _day_universe_capture_id(day)
                selected_basic_capture_id = plan.get(
                    "_universe_basic_source_capture_id"
                )
                report = persist_source_cross_section_for_session(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=source_capture_id,
                    directory_capture_id=day_dir_capture_id,
                    stock_basic_capture_id=selected_basic_capture_id,
                    shared_input_cache=cs_shared_cache,
                    on_changed_in_tx=lambda _cur, _d=day: (
                        _invalidate_r03_for_upstream_recompute_in_cursor(
                            _cur, _d, upstream_module="CROSS_SECTION"
                        )
                    ),
                )
                expected_by_table = {
                    "stock.source_cross_section_day_facts": report["row_count"],
                    "stock.source_cross_section_endpoints": report["endpoint_count"],
                }
                for unit in day_units:
                    table = unit["business_table"]
                    expected_rows = expected_by_table[table]
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=table,
                        target_session=day,
                        research_cutoff=cutoff,
                        source_capture_id=None,
                        calendar_revision=report["calendar_revision"],
                        producer_version=CROSS_SECTION_CONTRACT_VERSION,
                    )
                    if actual_rows != expected_rows:
                        raise DataJobError(
                            "CROSS_SECTION_READBACK_MISMATCH",
                            f"全市场横截面({day}, {table})独立PG读回行数({actual_rows})与预期({expected_rows})不一致。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="CROSS_SECTION",
                        target_session=day,
                        business_table=table,
                        source_capture_id=source_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=expected_rows,
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=(report.get("status") == "NO_CHANGE"),
                        producer_version=CROSS_SECTION_CONTRACT_VERSION,
                        calendar_revision=report["calendar_revision"],
                    )
                    resolved_unit_keys.add(unit_key(unit))
                # CROSS_SECTION 真实变更时已在 persist_cross_section_day_facts 同一写事务内原子完成 R03 后继标 STALE
            except Exception as error:  # noqa: BLE001
                cs_shared_cache.clear()
                mark_units_incomplete(
                    day_units,
                    stage_code="CROSS_SECTION",
                    error=error,
                    message_prefix="全市场横截面生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"全市场横截面({day})未闭合：{str(error)[:300]}",
                    )
                )
        cs_shared_cache.clear()
    if "MARKET_BREADTH" in base_modules:
        from stock_a.application.source_market_context import (
            compute_source_market_context,
            prepare_source_market_breadth_change,
            read_source_market_context,
        )
        from stock_a.research.source_market_breadth import (
            SOURCE_MARKET_BREADTH_CONTRACT,
        )
        from stock_a.storage.postgres.market_breadth import (
            persist_market_breadth,
            read_market_breadth_change,
        )

        target_days = tuple(
            date.fromisoformat(day)
            for day in plan.get("module_output_sessions", {}).get("MARKET_BREADTH", ())
        )
        for day in target_days:
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "MARKET_BREADTH"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            cap_mkt_t = source_capture_id
            cap_mkt_t3: int | None = source_capture_id
            cap_mkt_t4: int | None = None
            formal_prof_t: str | None = None
            formal_prof_t3: str | None = None
            mkt_u_ver_t: str | None = None
            mkt_u_ver_t3: str | None = None
            mkt_prev_t: date | None = None
            mkt_prev_t3: date | None = None
            try:
                ordered_mkt_days = [
                    date.fromisoformat(s) for s in plan.get("ordered_sessions", ())
                ]
                mkt_idx = ordered_mkt_days.index(day) if day in ordered_mkt_days else -1
                mkt_t3_day = ordered_mkt_days[mkt_idx - 3] if mkt_idx >= 3 else None
                mkt_prev_t = ordered_mkt_days[mkt_idx - 1] if mkt_idx >= 1 else None
                mkt_prev_t3 = ordered_mkt_days[mkt_idx - 4] if mkt_idx >= 4 else None
                cap_by_day_mkt = plan.get("endpoint_capture_ids_by_session")
                raw_capture_sessions_set = {
                    str(s) for s in (plan.get("raw_history_sessions") or ())
                }
                if (
                    isinstance(cap_by_day_mkt, Mapping)
                    and day.isoformat() in cap_by_day_mkt
                ):
                    cap_mkt_t = int(cap_by_day_mkt[day.isoformat()])
                elif (
                    source_capture_id is not None
                    and day.isoformat() in raw_capture_sessions_set
                ):
                    cap_mkt_t = source_capture_id
                else:
                    cap_mkt_t = None
                if cap_mkt_t is None:
                    from stock_a.storage.postgres.baostock_universe import (
                        resolve_date_effective_universe,
                    )

                    target_universe = resolve_date_effective_universe(
                        config,
                        session_date=day,
                        research_eligible_only=True,
                    )
                    target_symbols = tuple(
                        sorted(set(target_universe.get("members", ())))
                    )
                    if (
                        target_universe.get("status") == "AVAILABLE"
                        and target_symbols
                        and len(target_symbols) == target_universe.get("member_count")
                    ):
                        from stock_a.storage.postgres.source_raw import (
                            _transaction as _market_capture_tx,
                        )

                        with _market_capture_tx(
                            config, write=False, statement_timeout_ms=10000
                        ) as (_conn, capture_cursor, _):
                            capture_cursor.execute(
                                """SELECT count(DISTINCT qfq_source_capture_id),
                                          (SELECT qfq_source_capture_id
                                           FROM stock.source_raw_daily
                                           WHERE session_date=%s
                                             AND source_symbol=ANY(%s::text[])
                                             AND board IN ('MAIN_BOARD','GEM','STAR_BOARD')
                                             AND qfq_source_capture_id IS NOT NULL
                                           GROUP BY qfq_source_capture_id
                                           ORDER BY count(*) DESC, qfq_source_capture_id ASC
                                           LIMIT 1),
                                          count(DISTINCT source_symbol)
                                   FROM stock.source_raw_daily
                                   WHERE session_date=%s
                                     AND source_symbol=ANY(%s::text[])
                                     AND board IN ('MAIN_BOARD','GEM','STAR_BOARD')
                                     AND qfq_source_capture_id IS NOT NULL""",
                                (day, list(target_symbols), day, list(target_symbols)),
                            )
                            qfq_capture_count, candidate_capture, covered_symbols = (
                                capture_cursor.fetchone()
                            )
                        if (
                            qfq_capture_count >= 1
                            and type(candidate_capture) is int
                            and covered_symbols == len(target_symbols)
                        ):
                            from stock_a.application.pg_research import (
                                read_source_version_context,
                            )

                            candidate_context = read_source_version_context(
                                config,
                                target_session=day,
                                research_cutoff=cutoff,
                                source_capture_id=candidate_capture,
                                price_coordinate="FORWARD_ADJUSTED",
                            )
                            if (
                                candidate_context.get("status") == "AVAILABLE"
                                and candidate_context.get("version_status")
                                == "COMPLETE"
                                and candidate_context.get("source_capture_id")
                                == candidate_capture
                                and candidate_context.get("research_expected_row_count")
                                == len(target_symbols)
                            ):
                                cap_mkt_t = candidate_capture
                cap_mkt_t3 = (
                    int(cap_by_day_mkt[mkt_t3_day.isoformat()])
                    if isinstance(cap_by_day_mkt, Mapping)
                    and mkt_t3_day is not None
                    and mkt_t3_day.isoformat() in cap_by_day_mkt
                    else (
                        None
                        if mkt_t3_day is not None
                        and isinstance(cap_by_day_mkt, Mapping)
                        and cap_by_day_mkt
                        else (cap_mkt_t if mkt_t3_day is not None else None)
                    )
                )
                cap_mkt_t4 = (
                    int(cap_by_day_mkt[mkt_prev_t3.isoformat()])
                    if isinstance(cap_by_day_mkt, Mapping)
                    and mkt_prev_t3 is not None
                    and mkt_prev_t3.isoformat() in cap_by_day_mkt
                    else None
                )
                formal_prof_t = None
                formal_prof_t3 = None
                cs_t = (
                    plan.get("_cross_section_scope_by_day", {}).get(day.isoformat())
                    if isinstance(plan.get("_cross_section_scope_by_day"), Mapping)
                    else None
                )
                from stock_a.application.r03_formal_sector import (
                    R03_CONTRACT_VERSION,
                    produce_formal_market_breadth_for_session,
                )

                bound_day_units = []
                for u in day_units:
                    bu = dict(u)
                    if u["business_table"] == "stock.r03_formal_market_breadth_facts":
                        bu.update(
                            {
                                "source_capture_id": cap_mkt_t,
                                "profile_revision": formal_prof_t,
                                "producer_version": R03_CONTRACT_VERSION,
                                "calendar_revision": plan.get("calendar_revision"),
                                "overwrite_nulls": True,
                            }
                        )
                    else:
                        bu.update(
                            {
                                "source_capture_id": cap_mkt_t,
                                "calendar_revision": plan.get("calendar_revision"),
                                "producer_version": SOURCE_MARKET_BREADTH_CONTRACT,
                            }
                        )
                    bound_day_units.append(bu)
                begin_callback(job_id=job_id, units=bound_day_units)
                formal_breadth_res = None
                formal_unit = next(
                    (
                        unit
                        for unit in day_units
                        if unit.get("business_table")
                        == "stock.r03_formal_market_breadth_facts"
                    ),
                    None,
                )
                if cap_mkt_t is None and formal_unit is not None:
                    # R03 uses the date-effective market universe and coordinate
                    # facts; it remains independent when the source fixed-roster
                    # cohort has no unique capture identity.
                    formal_breadth_res = produce_formal_market_breadth_for_session(
                        config,
                        target_session=day,
                        t3_session=mkt_t3_day,
                        source_capture_id=None,
                        source_capture_id_t3=cap_mkt_t3,
                        prev_session_t=mkt_prev_t,
                        prev_session_t3=mkt_prev_t3,
                        allow_revision=bool(plan.get("allow_revision", False)),
                    )
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table="stock.r03_formal_market_breadth_facts",
                        target_session=day,
                        research_cutoff=cutoff,
                        producer_version=R03_CONTRACT_VERSION,
                    )
                    if actual_rows != 1:
                        raise DataJobError(
                            "FORMAL_MARKET_BREADTH_READBACK_MISMATCH",
                            "正式市场宽度按日期键独立读回没有唯一事实。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="MARKET_BREADTH",
                        target_session=day,
                        business_table="stock.r03_formal_market_breadth_facts",
                        source_capture_id=None,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=1,
                        inserted_rows=0,
                        quality_status=(
                            "COMPLETE_FORMAL_MARKET_"
                            f"{formal_breadth_res.get('status', 'UNKNOWN')}"
                        ),
                        no_change=False,
                        profile_revision=None,
                        calendar_revision=plan.get("calendar_revision"),
                        producer_version=R03_CONTRACT_VERSION,
                    )
                    resolved_unit_keys.add(unit_key(formal_unit))
                market = compute_source_market_context(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=cap_mkt_t,
                )
                breadth_change = prepare_source_market_breadth_change(config, market)
                persisted = persist_market_breadth(
                    config, market, breadth_change=breadth_change
                )
                if formal_breadth_res is None:
                    formal_breadth_res = produce_formal_market_breadth_for_session(
                        config,
                        target_session=day,
                        t3_session=mkt_t3_day,
                        source_capture_id=cap_mkt_t,
                        source_capture_id_t3=cap_mkt_t3,
                        prev_session_t=mkt_prev_t,
                        prev_session_t3=mkt_prev_t3,
                        allow_revision=bool(plan.get("allow_revision", False)),
                    )
                readback = read_source_market_context(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=cap_mkt_t,
                    include_symbols=True,
                )
                change_readback = read_market_breadth_change(
                    config,
                    target_session=day,
                    source_capture_id=cap_mkt_t,
                    calendar_revision=market.calendar["calendar_revision"],
                    contract_version=SOURCE_MARKET_BREADTH_CONTRACT,
                )
                stored_change = change_readback.get("change") or {}
                symbol_readback_mismatches = _market_breadth_symbol_readback_mismatches(
                    market.calculation, readback.calculation
                )
                change_readback_mismatches = _market_breadth_change_readback_mismatches(
                    breadth_change, stored_change
                )

                if (
                    readback.pg_result.get("storage_status") != "SAVED"
                    or readback.cohort.source_capture_id != cap_mkt_t
                    or readback.calculation.n_source != market.calculation.n_source
                    or readback.calculation.counts != market.calculation.counts
                    or readback.calculation.b_fixed_source
                    != market.calculation.b_fixed_source
                    or symbol_readback_mismatches
                    or change_readback.get("storage_status") != "SAVED"
                    or change_readback_mismatches
                ):
                    raise DataJobError(
                        "MARKET_BREADTH_CROSS_TRANSACTION_READBACK_MISMATCH",
                        "市场宽度或跨日变化事实独立读回与本次计算不一致："
                        f"逐股={symbol_readback_mismatches}，"
                        f"变化={change_readback_mismatches}。",
                        status=409,
                    )
                for unit in day_units:
                    table = unit["business_table"]
                    if table == "stock.r03_formal_market_breadth_facts":
                        from stock_a.application.r03_formal_sector import (
                            R03_CONTRACT_VERSION,
                        )

                        actual_rows = data_job_pg.read_business_table_count(
                            config,
                            business_table=table,
                            target_session=day,
                            research_cutoff=cutoff,
                            source_capture_id=cap_mkt_t,
                            producer_version=R03_CONTRACT_VERSION,
                        )
                        expected_rows = 1
                        f_pg = formal_breadth_res.get("pg_result", {})
                        inserted_rows = int(f_pg.get("inserted", 0)) + int(
                            f_pg.get("updated", 0)
                        )
                        if actual_rows != expected_rows:
                            raise DataJobError(
                                "MARKET_BREADTH_ROW_COUNT_MISMATCH",
                                "正式市场宽度日级事实行数与预期(1)不一致。",
                                status=409,
                            )
                        from stock_a.storage.postgres import source_raw as _sr_mkt

                        with _sr_mkt._transaction(
                            config, write=False, statement_timeout_ms=5000
                        ) as (_rc, _rcur, _):
                            _rcur.execute(
                                """
                                SELECT status, n_t, n_t3, n_common, n_eligible,
                                       exact_numerator, exact_denominator
                                FROM stock.r03_formal_market_breadth_facts
                                WHERE trade_date=%s
                                """,
                                (day,),
                            )
                            _rb_row = _rcur.fetchone()
                        _exp_ex = formal_breadth_res.get("exact") or {}
                        _exp_tup = (
                            str(formal_breadth_res["status"]),
                            int(formal_breadth_res["n_t"]),
                            int(formal_breadth_res["n_t3"]),
                            int(formal_breadth_res["n_common"]),
                            int(formal_breadth_res["n_eligible"]),
                            _exp_ex.get("numerator"),
                            _exp_ex.get("denominator"),
                        )
                        if _rb_row is None or tuple(_rb_row) != _exp_tup:
                            raise DataJobError(
                                "MARKET_BREADTH_CROSS_TRANSACTION_READBACK_MISMATCH",
                                f"正式市场宽度异连接读回与计算不一致：readback={_rb_row}, expected={_exp_tup}",
                                status=409,
                            )
                        progress_callback(
                            job_id=job_id,
                            stage_code="MARKET_BREADTH",
                            target_session=day,
                            business_table=table,
                            source_capture_id=cap_mkt_t,
                            profile_history_session_count=None,
                            d1_history_session_count=None,
                            expected_rows=expected_rows,
                            inserted_rows=inserted_rows,
                            quality_status=f"COMPLETE_FORMAL_MARKET_{formal_breadth_res.get('status', 'UNKNOWN')}",
                            no_change=(
                                inserted_rows == 0 and int(f_pg.get("skipped", 0)) > 0
                            ),
                            profile_revision=formal_prof_t,
                            calendar_revision=market.calendar["calendar_revision"],
                            producer_version=R03_CONTRACT_VERSION,
                        )
                        resolved_unit_keys.add(unit_key(unit))
                        continue
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=table,
                        target_session=day,
                        source_capture_id=cap_mkt_t,
                        calendar_revision=market.calendar["calendar_revision"],
                        producer_version=SOURCE_MARKET_BREADTH_CONTRACT,
                        research_cutoff=cutoff,
                    )
                    expected_rows = (
                        1
                        if table
                        in {
                            "stock.source_market_breadth_days",
                            "stock.source_market_breadth_change_days",
                        }
                        else market.calculation.n_source
                    )
                    inserted_rows = (
                        int(persisted.get("status") == "WRITTEN")
                        if table == "stock.source_market_breadth_days"
                        else int(
                            persisted.get("breadth_change", {}).get("inserted_rows", 0)
                            or 0
                        )
                        if table == "stock.source_market_breadth_change_days"
                        else int(persisted.get("inserted_rows", 0) or 0)
                    )
                    if actual_rows != expected_rows:
                        raise DataJobError(
                            "MARKET_BREADTH_ROW_COUNT_MISMATCH",
                            "市场宽度事实行数与精确QFQ来源分母不一致。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="MARKET_BREADTH",
                        target_session=day,
                        business_table=table,
                        source_capture_id=cap_mkt_t,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=inserted_rows,
                        quality_status=(
                            persisted.get("breadth_change", {}).get(
                                "comparison_status", "NOT_COMPUTED"
                            )
                            if table == "stock.source_market_breadth_change_days"
                            else "COMPLETE_QFQ_CAPTURE_READBACK"
                        ),
                        no_change=(
                            persisted.get("breadth_change", {}).get("status")
                            == "IDEMPOTENT_ALREADY_PRESENT"
                            if table == "stock.source_market_breadth_change_days"
                            else persisted.get("status") == "IDEMPOTENT_ALREADY_PRESENT"
                        ),
                        calendar_revision=market.calendar["calendar_revision"],
                        producer_version=SOURCE_MARKET_BREADTH_CONTRACT,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001 - 派生域保留确切失败原因。
                from stock_a.application.r03_formal_sector import (
                    R03_CONTRACT_VERSION,
                )

                for failed_mkt_unit in day_units:
                    if unit_key(failed_mkt_unit) in resolved_unit_keys:
                        continue
                    if (
                        failed_mkt_unit.get("business_table")
                        == "stock.r03_formal_market_breadth_facts"
                    ):
                        mark_units_incomplete(
                            [failed_mkt_unit],
                            stage_code="MARKET_BREADTH",
                            error=error,
                            message_prefix="正式市场宽度QFQ生产或独立读回未闭合",
                            unit_source_capture_id=cap_mkt_t,
                            profile_revision=formal_prof_t,
                            producer_version=R03_CONTRACT_VERSION,
                        )
                    else:
                        mark_units_incomplete(
                            [failed_mkt_unit],
                            stage_code="MARKET_BREADTH",
                            error=error,
                            message_prefix="市场宽度QFQ生产或独立读回未闭合",
                        )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"市场宽度({day.isoformat()})未闭合：{str(error)[:300]}",
                    )
                )

    profile_revision_by_session: dict[str, str] = {}
    profile_blocked = set(plan.get("profile_insufficient_history_sessions", ()))
    profile_days = set(plan.get("profile_output_sessions", ())) - profile_blocked
    profile_windows = plan.get("profile_history_session_counts_by_session", {})
    pending_profile_days = [
        day_text
        for day_text in sorted(profile_days)
        if any(
            item.get("stage_code") == "CORE_PROFILE"
            and item.get("target_session") == date.fromisoformat(day_text)
            and item.get("status") == "NOT_STARTED"
            for item in plan.get("stage_units", ())
        )
    ]
    pending_profile_days_set = set(pending_profile_days)
    shared_profile_pool = None
    prefetched_profile_histories: dict[str, list[dict[str, Any]]] | None = None
    if len(pending_profile_days) >= 2:
        import os as _os_prof
        from concurrent.futures import (
            ProcessPoolExecutor as _ProfPoolExecutor,
            ThreadPoolExecutor as _ProfReadExecutor,
        )
        from stock_a.application.pg_price_profiles import (
            _profile_contract_worker_init,
            _slim_profile_history_row as _slim_prof_row,
            resolve_date_effective_universe as _resolve_prof_univ,
            resolve_pg_history_window as _resolve_prof_win,
        )
        from stock_a.storage.postgres.baostock_price_facts import (
            read_baostock_price_history_bulk as _read_prof_bulk,
        )

        # 多日 CORE_PROFILE 共用一次历史并集预读，消除逐日重复扫 PG（如 8 天 600 次会话缩至 82 次并集）。
        try:
            union_sessions_set: set[date] = set()
            union_symbols_set: set[str] = set()
            for _pday_text in pending_profile_days:
                _pday = date.fromisoformat(_pday_text)
                _pwin = int(
                    profile_windows.get(
                        _pday_text, plan.get("profile_history_session_count") or 1
                    )
                )
                _, _psessions, _ = _resolve_prof_win(_pday_text, _pwin)
                union_sessions_set.update(_psessions)
                _puniv = _resolve_prof_univ(
                    config,
                    session_date=_pday,
                    directory_capture_id=_day_universe_capture_id(_pday),
                    research_eligible_only=False,
                )
                if _puniv.get("status") != "AVAILABLE":
                    _puniv = _resolve_prof_univ(
                        config,
                        session_date=_pday,
                        directory_capture_id=None,
                        research_eligible_only=False,
                    )
                if _puniv.get("status") != "AVAILABLE":
                    union_symbols_set.clear()
                    break
                union_symbols_set.update(_puniv.get("members", ()))
            if union_sessions_set and union_symbols_set:
                _union_sessions = tuple(sorted(union_sessions_set))
                _union_symbols = tuple(sorted(union_symbols_set))
                _union_chunks = [
                    _union_symbols[i : i + 250]
                    for i in range(0, len(_union_symbols), 250)
                ]

                def _prefetch_prof_chunk(
                    _syms: tuple[str, ...],
                ) -> dict[str, list[dict[str, Any]]] | None:
                    _bulk = _read_prof_bulk(
                        config,
                        source_symbols=_syms,
                        sessions=_union_sessions,
                        price_coordinate="FORWARD_ADJUSTED",
                        cutoff=cutoff,
                        chunk_size=len(_syms),
                        slim_qfq=True,
                    )
                    if _bulk.get("status") != "AVAILABLE" or any(
                        item.get("coverage_status") != "COMPLETE"
                        or item.get("row_count") != item.get("expected_symbol_count")
                        or item.get("completed_request_count")
                        != item.get("expected_symbol_count")
                        for item in _bulk.get("coverage", ())
                    ):
                        return None
                    return {
                        sym: [_slim_prof_row(r) for r in rs]
                        for sym, rs in _bulk["rows_by_symbol"].items()
                    }

                _merged_histories: dict[str, list[dict[str, Any]]] = {}
                _prefetch_ok = True
                with _ProfReadExecutor(
                    max_workers=min(2, max(1, len(_union_chunks)))
                ) as _rpool:
                    for _part in _rpool.map(_prefetch_prof_chunk, _union_chunks):
                        if _part is None:
                            _prefetch_ok = False
                            break
                        _merged_histories.update(_part)
                if _prefetch_ok and len(_merged_histories) == len(_union_symbols):
                    prefetched_profile_histories = _merged_histories
                else:
                    _merged_histories.clear()
                del _merged_histories
        except Exception:  # noqa: BLE001 - 预读失败时安全回退逐日读取，不改变业务语义。
            prefetched_profile_histories = None

        _prof_workers = min(6, max(1, (_os_prof.cpu_count() or 1) - 2))
        if _prof_workers > 1:
            shared_profile_pool = _ProfPoolExecutor(
                max_workers=_prof_workers,
                initializer=_profile_contract_worker_init,
                initargs=(profile_contract,),
            )
    shared_profile_pool_faulted = False
    try:
        for day_text in sorted(profile_days):
            day = date.fromisoformat(day_text)
            unit = next(
                (
                    item
                    for item in plan.get("stage_units", ())
                    if item.get("stage_code") == "CORE_PROFILE"
                    and item.get("target_session") == day
                    and item.get("status") == "NOT_STARTED"
                ),
                None,
            )
            if unit is None:
                continue
            history_count = int(
                profile_windows.get(
                    day_text, plan.get("profile_history_session_count") or 1
                )
            )
            begin_callback(job_id=job_id, units=[unit])
            day_cross_section_scope = (
                plan.get("_cross_section_scope_by_day", {}).get(day_text)
                if isinstance(plan.get("_cross_section_scope_by_day"), Mapping)
                else None
            )
            if not isinstance(day_cross_section_scope, Mapping):
                day_cross_section_scope = {}
            profile = run_source_symbol_price_profile(
                config,
                target_session=day,
                source_capture_id=source_capture_id,
                research_cutoff=cutoff,
                scope=SOURCE_SYMBOL_PROFILE_SCOPE,
                session_count=history_count,
                page_size=100,
                profile_contract=profile_contract,
                cross_section_universe_capture_id=_day_universe_capture_id(day),
                compute_pool=shared_profile_pool,
                prefetched_histories=prefetched_profile_histories,
                on_changed_in_tx=lambda _cur, _d=day: (
                    _invalidate_r03_for_upstream_recompute_in_cursor(
                        _cur, _d, upstream_module="CORE_PROFILE"
                    )
                ),
            )
            profile_revision = profile.get("profile_revision")
            if isinstance(profile_revision, str) and profile_revision:
                profile_revision_by_session[day_text] = profile_revision
            progress_callback(
                job_id=job_id,
                stage_code="CORE_PROFILE",
                target_session=day,
                business_table="stock.source_symbol_price_profiles",
                source_capture_id=source_capture_id,
                profile_history_session_count=history_count,
                d1_history_session_count=None,
                expected_rows=int(profile.get("source_candidate_count", 0)),
                inserted_rows=int(profile.get("inserted_count", 0) or 0),
                quality_status=profile.get("status"),
                no_change=profile.get("status") == "IDEMPOTENT_READBACK",
                profile_revision=profile.get("profile_revision"),
                calendar_revision=profile.get("calendar_revision"),
                producer_version="STOCK_A_CORE_PROFILE_BAOSTOCK_QFQ_R2",
            )
            resolved_unit_keys.add(unit_key(unit))
            # CORE_PROFILE 真实变更时已在 persist_profile_records 同一写事务内原子完成 R03 后继标 STALE
    except Exception:
        shared_profile_pool_faulted = True
        raise
    finally:
        if shared_profile_pool is not None:
            from stock_a.application.pg_price_profiles import (
                shutdown_process_pool_safely as _shutdown_prof_pool,
            )

            _shutdown_prof_pool(
                shared_profile_pool, force_terminate=shared_profile_pool_faulted
            )
            shared_profile_pool = None
        if prefetched_profile_histories is not None:
            prefetched_profile_histories.clear()
            prefetched_profile_histories = None
        gc.collect()

    def _resolve_unique_complete_profile_snapshot(
        day: date,
        *,
        fallback_window: int | None = None,
        catalog: Mapping[str, Any] | None = None,
        error_code: str = "SECTOR_PROFILE_REVISION_AMBIGUOUS",
        error_message: str | None = None,
    ) -> tuple[list[Mapping[str, Any]], int]:
        from stock_a.application.pg_price_profiles import (
            source_symbol_price_profile_snapshots,
        )

        day_text = day.isoformat()
        snap_catalog = (
            catalog
            if isinstance(catalog, Mapping)
            else source_symbol_price_profile_snapshots(config, max_target_session=day)
        )
        is_recomputed = (
            day_text in pending_profile_days_set
            or day_text in profile_revision_by_session
            or plan.get("operation") == "RECOMPUTE"
        )
        expected_window = fallback_window if is_recomputed else None
        candidates = [
            item
            for item in snap_catalog.get("snapshots", ())
            if item.get("target_session") == day_text
            and item.get("price_coordinate") == "FORWARD_ADJUSTED"
            and item.get("complete") is True
            and (
                expected_window is None
                or item.get("history_session_count") == expected_window
            )
        ]
        candidate_scopes = {
            (
                item.get("history_session_count"),
                item.get("history_calendar_id"),
                item.get("history_calendar_revision"),
                item.get("price_coordinate"),
            )
            for item in candidates
        }
        if (
            not candidates
            or len(candidate_scopes) != 1
            or any(item.get("complete") is not True for item in candidates)
        ):
            raise DataJobError(
                error_code,
                error_message or f"{day_text}没有唯一完整的Core/Profile与窗口。",
                status=409,
            )
        resolved_window = int(next(iter(candidate_scopes))[0])
        return candidates, resolved_window

    # Core/Profile 重算会按实际后继窗口失效正式市场宽度。市场宽度首次生产
    # 在前面的 MARKET_BREADTH 段；在同一任务内完成画像后，重产本请求选择的
    # 正式宽度输出，避免任务被标为完成但 GET 已无对应日事实。
    if "MARKET_BREADTH" in base_modules:
        from stock_a.application.r03_formal_sector import (
            R03_CONTRACT_VERSION,
            produce_formal_market_breadth_for_session,
        )

        _, final_calendar_revision, official_sessions = _load_official_sessions(cutoff)
        official_session_index = {
            session: index for index, session in enumerate(official_sessions)
        }
        market_output_days = tuple(
            date.fromisoformat(value)
            for value in plan.get("module_output_sessions", {}).get(
                "MARKET_BREADTH", ()
            )
        )
        for day in market_output_days:
            unit = next(
                (
                    item
                    for item in plan.get("stage_units", ())
                    if item.get("stage_code") == "MARKET_BREADTH"
                    and item.get("business_table")
                    == "stock.r03_formal_market_breadth_facts"
                    and item.get("target_session") == day
                ),
                None,
            )
            if unit is None:
                continue
            idx = official_session_index.get(day)
            t3_session = (
                official_sessions[idx - 3] if idx is not None and idx >= 3 else None
            )
            prev_session_t = (
                official_sessions[idx - 1] if idx is not None and idx >= 1 else None
            )
            prev_session_t3 = (
                official_sessions[idx - 4] if idx is not None and idx >= 4 else None
            )
            prior_progress = data_job_pg.read_progress_unit(
                config,
                job_id=job_id,
                stage_code="MARKET_BREADTH",
                target_session=day,
                business_table="stock.r03_formal_market_breadth_facts",
            )
            if isinstance(prior_progress, Mapping) and str(
                prior_progress.get("status") or ""
            ) in {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}:
                continue
            begin_callback(job_id=job_id, units=[unit])
            try:
                formal = produce_formal_market_breadth_for_session(
                    config,
                    target_session=day,
                    t3_session=t3_session,
                    source_capture_id=None,
                    prev_session_t=prev_session_t,
                    prev_session_t3=prev_session_t3,
                    allow_revision=bool(plan.get("allow_revision", False)),
                )
                verified_rows = data_job_pg.read_business_table_count(
                    config,
                    business_table="stock.r03_formal_market_breadth_facts",
                    target_session=day,
                    research_cutoff=cutoff,
                    producer_version=R03_CONTRACT_VERSION,
                )
                if verified_rows != 1:
                    raise DataJobError(
                        "FORMAL_MARKET_BREADTH_POST_PROFILE_READBACK_MISMATCH",
                        "画像失效级联后的正式市场宽度没有唯一有效日事实。",
                        status=409,
                    )
                from stock_a.storage.postgres import source_raw as _sr_post_profile

                with _sr_post_profile._transaction(
                    config, write=False, statement_timeout_ms=5000
                ) as (_read_conn, read_cursor, _scope):
                    read_cursor.execute(
                        """
                        SELECT status, n_t, n_t3, n_common, n_eligible,
                               exact_numerator, exact_denominator
                        FROM stock.r03_formal_market_breadth_facts
                        WHERE trade_date=%s
                        """,
                        (day,),
                    )
                    stored = read_cursor.fetchone()
                exact = formal.get("exact") or {}
                expected = (
                    str(formal["status"]),
                    int(formal["n_t"]),
                    int(formal["n_t3"]),
                    int(formal["n_common"]),
                    int(formal["n_eligible"]),
                    exact.get("numerator"),
                    exact.get("denominator"),
                )
                if stored is None or tuple(stored) != expected:
                    raise DataJobError(
                        "FORMAL_MARKET_BREADTH_POST_PROFILE_VALUE_MISMATCH",
                        f"画像失效级联后的正式市场宽度异连接读回不一致：stored={stored}, expected={expected}。",
                        status=409,
                    )
                pg = formal.get("pg_result", {})
                changed_rows = int(pg.get("inserted", 0)) + int(pg.get("updated", 0))
                progress_capture_id = (
                    prior_progress.get("source_capture_id")
                    if isinstance(prior_progress, Mapping)
                    and type(prior_progress.get("source_capture_id")) is int
                    else source_capture_id
                )
                progress_callback(
                    job_id=job_id,
                    stage_code="MARKET_BREADTH",
                    target_session=day,
                    business_table="stock.r03_formal_market_breadth_facts",
                    source_capture_id=progress_capture_id,
                    profile_history_session_count=None,
                    d1_history_session_count=None,
                    expected_rows=1,
                    inserted_rows=changed_rows,
                    quality_status=(
                        "COMPLETE_FORMAL_MARKET_POST_PROFILE_"
                        f"{formal.get('status', 'UNKNOWN')}"
                    ),
                    no_change=changed_rows == 0 and int(pg.get("skipped", 0)) > 0,
                    profile_revision=None,
                    calendar_revision=final_calendar_revision,
                    producer_version=R03_CONTRACT_VERSION,
                )
                resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001 - 逐输出日保留精确失败状态。
                mark_units_incomplete(
                    [unit],
                    stage_code="MARKET_BREADTH",
                    error=error,
                    message_prefix="Core/Profile级联后的正式市场宽度补产或读回未闭合",
                    producer_version=R03_CONTRACT_VERSION,
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"正式市场宽度({day.isoformat()})画像级联后未闭合：{str(error)[:300]}",
                    )
                )

    # 成交参与使用同捕获、同日完整宽度分母和已保存QFQ Profile中的CNY成交比值。
    if "MARKET_PARTICIPATION" in base_modules:
        from stock_a.application.source_market_context import (
            read_source_market_context,
        )
        from stock_a.application.source_market_participation import (
            produce_market_participation,
        )

        target_days = tuple(
            date.fromisoformat(day)
            for day in plan.get("module_output_sessions", {}).get(
                "MARKET_PARTICIPATION", ()
            )
        )
        shared_mp_profile_catalog: dict[str, Any] | None = None
        for day in target_days:
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "MARKET_PARTICIPATION"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                from stock_a.application.pg_price_profiles import (
                    source_symbol_price_profile_snapshots,
                )

                expected_profile_window = int(
                    profile_windows.get(
                        day.isoformat(),
                        plan.get("profile_history_session_count") or 1,
                    )
                )
                if shared_mp_profile_catalog is None:
                    shared_mp_profile_catalog = source_symbol_price_profile_snapshots(
                        config, max_target_session=max(target_days)
                    )
                day_profile_all, _ = _resolve_unique_complete_profile_snapshot(
                    day,
                    fallback_window=expected_profile_window,
                    catalog=shared_mp_profile_catalog,
                    error_code="MARKET_PARTICIPATION_PROFILE_SCOPE_AMBIGUOUS",
                    error_message="成交参与没有唯一绑定同日、同捕获、同窗口的完整Core/Profile。",
                )
                if len(day_profile_all) > 1 and source_capture_id is not None:
                    matched_same_cap = [
                        item
                        for item in day_profile_all
                        if item.get("source_capture_id") == source_capture_id
                    ]
                    if len(matched_same_cap) == 1:
                        day_profile_all = matched_same_cap
                if len(day_profile_all) != 1:
                    raise DataJobError(
                        "MARKET_PARTICIPATION_PROFILE_SCOPE_AMBIGUOUS",
                        "成交参与没有唯一绑定同日、同捕获、同窗口的完整Core/Profile。",
                        status=409,
                    )
                day_mp_capture_id = int(day_profile_all[0]["source_capture_id"])
                market = read_source_market_context(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_mp_capture_id,
                    include_symbols=True,
                )
                if market.pg_result.get("storage_status") != "SAVED":
                    market = read_source_market_context(
                        config,
                        target_session=day,
                        research_cutoff=cutoff,
                        source_capture_id=None,
                        include_symbols=True,
                    )
                if market.pg_result.get("storage_status") != "SAVED":
                    raise DataJobError(
                        "MARKET_PARTICIPATION_BREADTH_REQUIRED",
                        "成交参与依赖的精确市场宽度未保存。",
                        status=409,
                    )
                profile_revision = None
                outcome = produce_market_participation(
                    config,
                    market,
                    profile_revision=profile_revision,
                )
                readback = outcome.get("readback", {})
                profile_revision = outcome.get("profile_revision")
                producer_version = outcome.get("producer_version")
                unknown_count = len(
                    readback.get("denominator", {}).get("unknown_reason_counts", {})
                )
                mp_effective_capture_id = market.cohort.source_capture_id
                for unit in day_units:
                    table = unit["business_table"]
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=table,
                        target_session=day,
                        source_capture_id=mp_effective_capture_id,
                        producer_version=producer_version,
                        calendar_revision=market.calendar["calendar_revision"],
                        research_cutoff=cutoff,
                    )
                    expected_rows = (
                        1
                        if table == "stock.source_market_participation_days"
                        else unknown_count
                    )
                    inserted_rows = (
                        int(outcome["persistence"].get("status") == "WRITTEN")
                        if table == "stock.source_market_participation_days"
                        else int(
                            outcome["persistence"].get("inserted_reason_rows", 0) or 0
                        )
                    )
                    if actual_rows != expected_rows:
                        raise DataJobError(
                            "MARKET_PARTICIPATION_ROW_COUNT_MISMATCH",
                            "成交参与保存行数与UNKNOWN原因分解读回不一致。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="MARKET_PARTICIPATION",
                        target_session=day,
                        business_table=table,
                        source_capture_id=mp_effective_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=inserted_rows,
                        quality_status=str(readback.get("status") or "INCOMPLETE"),
                        no_change=outcome["persistence"].get("status")
                        == "IDEMPOTENT_ALREADY_PRESENT",
                        profile_revision=profile_revision,
                        producer_version=producer_version,
                        calendar_revision=outcome.get("calendar_revision"),
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001 - 派生域保留确切失败原因。
                mark_units_incomplete(
                    day_units,
                    stage_code="MARKET_PARTICIPATION",
                    error=error,
                    message_prefix="成交参与QFQ画像归约或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"成交参与({day.isoformat()})未闭合：{str(error)[:300]}",
                    )
                )

    # D0/Seed与D1共用同一日Capture键，算法窗口按各目标日显式选择。
    d0_days = (
        set(plan.get("d0_output_sessions", ())) if "D0" in research_modules else set()
    )
    d1_days = (
        set(plan.get("d1_output_sessions", ())) if "D1" in research_modules else set()
    )
    if d0_days or d1_days:
        from stock_a.application.source_research_day import run_source_research_day
        from stock_a.application.pg_price_profiles import (
            source_symbol_price_profile_snapshots,
        )

        d0_history_windows = plan.get(
            "d0_profile_history_session_counts_by_session", {}
        )
        d1_history_windows = plan.get("d1_history_session_counts_by_session", {})
        pending_d0_d1_days = [
            day_text
            for day_text in sorted(d0_days | d1_days)
            if any(
                unit.get("stage_code") in {"STATIC_RESEARCH", "D0_D1"}
                and unit.get("target_session") == date.fromisoformat(day_text)
                and unit.get("status") == "NOT_STARTED"
                for unit in plan.get("stage_units", ())
            )
        ]
        d0_d1_prefetched_histories: dict[str, list[dict[str, Any]]] | None = None
        d0_d1_prefetched_sessions: frozenset[date] = frozenset()
        if len(pending_d0_d1_days) >= 2:
            # 多日 D0/D1 + Seed 共享一次 QFQ 历史并集预读，消除 6 天 × (D1+Seed) 12 轮全池重复扫 PG。
            try:
                from concurrent.futures import ThreadPoolExecutor as _D0D1ReadExecutor
                from stock_a.application.pg_price_profiles import (
                    _PROFILE_SLIM_ROW_KEYS as _D0D1_BASE_SLIM_KEYS,
                    resolve_date_effective_universe as _resolve_d0d1_univ,
                    resolve_pg_history_window as _resolve_d0d1_win,
                )
                from stock_a.storage.postgres.baostock_price_facts import (
                    read_baostock_price_history_bulk as _read_d0d1_bulk,
                )

                _d0d1_slim_keys = _D0D1_BASE_SLIM_KEYS | {"source_available_at"}
                _union_d0d1_sessions: set[date] = set()
                _union_d0d1_symbols: set[str] = set()
                for _dt in pending_d0_d1_days:
                    _dd = date.fromisoformat(_dt)
                    if _dt in d0_days:
                        _pw = int(
                            d0_history_windows.get(
                                _dt,
                                profile_windows.get(
                                    _dt, plan.get("profile_history_session_count") or 1
                                ),
                            )
                        )
                        _, _ps, _ = _resolve_d0d1_win(_dt, _pw)
                        _union_d0d1_sessions.update(_ps)
                    if _dt in d1_days:
                        _dw = int(
                            d1_history_windows.get(
                                _dt, plan.get("d1_calculation_session_count") or 2
                            )
                        )
                        _, _ds, _ = _resolve_d0d1_win(_dt, _dw)
                        _union_d0d1_sessions.update(_ds)
                    _u = _resolve_d0d1_univ(
                        config,
                        session_date=_dd,
                        directory_capture_id=_day_universe_capture_id(_dd),
                        research_eligible_only=True,
                    )
                    if _u.get("status") != "AVAILABLE":
                        _u = _resolve_d0d1_univ(
                            config,
                            session_date=_dd,
                            directory_capture_id=None,
                            research_eligible_only=True,
                        )
                    if _u.get("status") != "AVAILABLE":
                        _union_d0d1_symbols.clear()
                        break
                    _union_d0d1_symbols.update(_u.get("members", ()))
                if _union_d0d1_sessions and _union_d0d1_symbols:
                    _u_sess = tuple(sorted(_union_d0d1_sessions))
                    _u_session_keys = [day.isoformat() for day in _u_sess]
                    _u_session_set = set(_u_session_keys)
                    _u_syms = tuple(sorted(_union_d0d1_symbols))
                    _u_chunks = [
                        _u_syms[i : i + 250] for i in range(0, len(_u_syms), 250)
                    ]

                    def _fetch_d0d1_chunk(
                        _syms: tuple[str, ...],
                    ) -> dict[str, list[dict[str, Any]]] | None:
                        _b = _read_d0d1_bulk(
                            config,
                            source_symbols=_syms,
                            sessions=_u_sess,
                            price_coordinate="FORWARD_ADJUSTED",
                            cutoff=cutoff,
                            chunk_size=len(_syms),
                            slim_qfq=True,
                        )
                        coverage = _b.get("coverage", ())
                        if (
                            _b.get("status") != "AVAILABLE"
                            or _b.get("price_coordinate") != "FORWARD_ADJUSTED"
                            or _b.get("target_sessions") != _u_session_keys
                            or len(coverage) != len(_u_session_keys)
                            or {it.get("session_date") for it in coverage}
                            != _u_session_set
                            or any(
                                it.get("coverage_status") != "COMPLETE"
                                for it in coverage
                            )
                            or _b["rows_by_symbol"].keys() != set(_syms)
                        ):
                            return None
                        return {
                            sym: [
                                {k: v for k, v in r.items() if k in _d0d1_slim_keys}
                                for r in rs
                            ]
                            for sym, rs in _b["rows_by_symbol"].items()
                        }

                    _merged_d0d1: dict[str, list[dict[str, Any]]] = {}
                    _ok_d0d1 = True
                    with _D0D1ReadExecutor(max_workers=2) as _rd_pool:
                        for _part in _rd_pool.map(_fetch_d0d1_chunk, _u_chunks):
                            if _part is None:
                                _ok_d0d1 = False
                                break
                            _merged_d0d1.update(_part)
                    if _ok_d0d1:
                        d0_d1_prefetched_histories = _merged_d0d1
                        d0_d1_prefetched_sessions = frozenset(_u_sess)
            except Exception as _prefetch_err:  # noqa: BLE001 - 预读失败时退回逐日读取，不影响正确性
                import logging as _logging

                d0_d1_prefetched_histories = None
                _logging.getLogger(__name__).warning(
                    "D0_D1 多日历史预读失败，退回逐日读取: %s", _prefetch_err
                )
        d0_d1_prefetched_rel_market_1: dict[date, dict[str, Any]] | None = None
        if pending_d0_d1_days and d1_days:
            try:
                from stock_a.application.pg_price_profiles import (
                    resolve_pg_history_window as _resolve_d1_cs_win,
                )
                from stock_a.storage.postgres.cross_section import (
                    read_cross_section_rel_market_1_bulk as _read_cs_rel1_bulk,
                )

                _union_cs_sessions: set[date] = set()
                for _dt in pending_d0_d1_days:
                    if _dt in d1_days:
                        _dw = int(
                            d1_history_windows.get(
                                _dt, plan.get("d1_calculation_session_count") or 2
                            )
                        )
                        _, _ds, _ = _resolve_d1_cs_win(_dt, _dw)
                        _union_cs_sessions.update(_ds)
                if _union_cs_sessions:
                    d0_d1_prefetched_rel_market_1 = _read_cs_rel1_bulk(
                        config,
                        sessions=tuple(sorted(_union_cs_sessions)),
                    )
            except Exception as _cs_err:  # noqa: BLE001 - 预读失败时退回单日批量读取
                import logging as _logging

                d0_d1_prefetched_rel_market_1 = None
                _logging.getLogger(__name__).warning(
                    "D0_D1 横截面 rel_market_1 批量预读失败，退回单日读取: %s",
                    _cs_err,
                )
        _d0_d1_worker_count = min(8, max(1, (os.cpu_count() or 1) - 2))
        _d0_d1_shared_pool = None
        if len(pending_d0_d1_days) >= 2 and _d0_d1_worker_count > 1:
            from concurrent.futures import ProcessPoolExecutor as _D0D1ProcPool
            import multiprocessing as _mp

            _d0_d1_shared_pool = _D0D1ProcPool(
                max_workers=_d0_d1_worker_count,
                mp_context=_mp.get_context("spawn"),
            )
        prev_day_launch_page: dict[str, Any] | None = None
        _d0_d1_pool_faulted = False
        for day_text in sorted(d0_days | d1_days):
            day = date.fromisoformat(day_text)
            include_d0 = day_text in d0_days
            include_d1 = day_text in d1_days
            ep_by_day_d0 = plan.get("endpoint_capture_ids_by_session")
            day_source_capture_id = (
                int(ep_by_day_d0[day_text])
                if isinstance(ep_by_day_d0, Mapping) and day_text in ep_by_day_d0
                else source_capture_id
            )
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") in {"STATIC_RESEARCH", "D0_D1"}
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
                and (unit.get("stage_code") != "STATIC_RESEARCH" or include_d0)
                and (
                    unit.get("stage_code") != "D0_D1"
                    or unit.get("business_table")
                    not in {
                        "stock.source_d0_launch_day_facts",
                        "stock.source_research_enrollments",
                    }
                    or include_d0
                )
                and (
                    unit.get("business_table")
                    not in {
                        "stock.source_d1_structure_day_facts",
                        "stock.source_d1_material_anchor_day_facts",
                        "stock.source_d1_anchor_day_observations",
                    }
                    or include_d1
                )
            ]
            if not day_units:
                continue
            d1_history_count = int(
                d1_history_windows.get(
                    day_text, plan.get("d1_calculation_session_count") or 2
                )
            )
            begin_callback(job_id=job_id, units=day_units)
            early_resolved_d0_d1_keys: set[tuple[Any, ...]] = set()
            day_after_launch_holder: dict[str, Any] = {}
            try:
                day_profile_fallback_window = int(
                    d0_history_windows.get(
                        day_text,
                        profile_windows.get(
                            day_text, plan.get("profile_history_session_count") or 1
                        ),
                    )
                )
                resolved_d0_profile_window = day_profile_fallback_window
                if include_d0 and day_text not in pending_profile_days_set:
                    exact_profiles, resolved_d0_profile_window = (
                        _resolve_unique_complete_profile_snapshot(
                            day,
                            fallback_window=day_profile_fallback_window,
                            error_code="D0_PROFILE_REVISION_AMBIGUOUS",
                            error_message=f"{day_text}没有唯一完整的Core/Profile事实。",
                        )
                    )
                else:
                    exact_profiles = []
                if day_source_capture_id is None and include_d0:
                    if not exact_profiles:
                        profile_snapshots = source_symbol_price_profile_snapshots(
                            config, max_target_session=day
                        )
                        exact_profiles = [
                            item
                            for item in profile_snapshots.get("snapshots", ())
                            if item.get("target_session") == day_text
                            and item.get("history_session_count")
                            == resolved_d0_profile_window
                            and item.get("complete") is True
                            and type(item.get("source_capture_id")) is int
                        ]
                    profile_capture_ids = {
                        item["source_capture_id"]
                        for item in exact_profiles
                        if type(item.get("source_capture_id")) is int
                    }
                    if len(profile_capture_ids) == 1:
                        # Recover the real target-day provenance from the already
                        # produced, complete Profile scope; never use another date's
                        # capture or an arbitrary maximum ID.
                        day_source_capture_id = next(iter(profile_capture_ids))
                profile_history_count = int(resolved_d0_profile_window)
                day_cross_section_scope = (
                    plan.get("_cross_section_scope_by_day", {}).get(day_text)
                    if isinstance(plan.get("_cross_section_scope_by_day"), Mapping)
                    else None
                )
                if not isinstance(day_cross_section_scope, Mapping):
                    day_cross_section_scope = {}

                def _emit_d0_d1_progress(
                    _write_result: Mapping[str, Any],
                    _prep_report: Mapping[str, Any],
                ) -> None:
                    _cal_rev = _prep_report.get("calendar", {}).get("calendar_revision")
                    if not isinstance(_cal_rev, str) or not _cal_rev:
                        return
                    for _u in day_units:
                        if _u["stage_code"] != "D0_D1":
                            continue
                        _tbl = _u["business_table"]
                        _tname = _tbl.rsplit(".", 1)[-1]
                        if _tname == "source_research_enrollments":
                            _enr = _write_result.get("research_enrollments", {})
                            _exp = _enr.get("expected")
                            _ins = _enr.get("inserted", 0)
                        else:
                            _exp = _write_result.get("rows_expected", {}).get(_tname)
                            _ins = _write_result.get("rows_inserted", {}).get(_tname, 0)
                        _pver = _write_result.get("producer_versions", {}).get(_tname)
                        if type(_exp) is not int or type(_ins) is not int:
                            continue
                        _act = data_job_pg.read_business_table_count(
                            config,
                            business_table=_tbl,
                            target_session=day,
                            research_cutoff=cutoff,
                            source_capture_id=day_source_capture_id,
                            profile_history_session_count=None,
                            d1_history_session_count=(
                                d1_history_count
                                if _tname
                                in {
                                    "source_d1_structure_day_facts",
                                    "source_d1_material_anchor_day_facts",
                                }
                                else None
                            ),
                            producer_version=_pver,
                            calendar_revision=_cal_rev,
                        )
                        if _act != _exp:
                            return
                        progress_callback(
                            job_id=job_id,
                            stage_code=_u["stage_code"],
                            target_session=day,
                            business_table=_tbl,
                            source_capture_id=day_source_capture_id,
                            profile_history_session_count=None,
                            d1_history_session_count=(
                                d1_history_count
                                if _tname
                                in {
                                    "source_d1_structure_day_facts",
                                    "source_d1_material_anchor_day_facts",
                                }
                                else None
                            ),
                            expected_rows=_exp,
                            inserted_rows=_ins,
                            quality_status=str(_write_result.get("status")),
                            no_change=_ins == 0,
                            profile_revision=None,
                            producer_version=_pver,
                            calendar_revision=_cal_rev,
                        )
                        _uk = unit_key(_u)
                        resolved_unit_keys.add(_uk)
                        early_resolved_d0_d1_keys.add(_uk)

                before_day_capture_id: int | None = None
                if include_d0 and isinstance(ep_by_day_d0, Mapping):
                    from stock_a.application.source_d0_raw import (
                        _official_calendar as _d0_cal,
                    )

                    _cal_sessions = _d0_cal(day)["sessions"]
                    if day in _cal_sessions:
                        _d_idx = _cal_sessions.index(day)
                        if _d_idx > 0:
                            _prev_iso = _cal_sessions[_d_idx - 1].isoformat()
                            if _prev_iso in ep_by_day_d0:
                                before_day_capture_id = int(ep_by_day_d0[_prev_iso])

                _d0_r03_invalidated_in_tx = [False]

                def _on_d0_changed_in_tx(_cur: Any, _d: date = day) -> None:
                    _invalidate_r03_for_upstream_recompute_in_cursor(
                        _cur, _d, upstream_module="D0"
                    )
                    _d0_r03_invalidated_in_tx[0] = True

                def _on_static_d0_changed_in_tx(_cur: Any, _d: date = day) -> None:
                    if not _d0_r03_invalidated_in_tx[0]:
                        _invalidate_r03_for_upstream_recompute_in_cursor(
                            _cur, _d, upstream_module="D0"
                        )
                        _d0_r03_invalidated_in_tx[0] = True

                report = run_source_research_day(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_source_capture_id,
                    before_source_capture_id=before_day_capture_id,
                    d1_history_session_count=d1_history_count,
                    persist=True,
                    history_session_count=(
                        profile_history_count if include_d0 else None
                    ),
                    include_d0=include_d0,
                    include_d1=include_d1,
                    include_static=include_d0,
                    worker_count=min(8, max(1, os.cpu_count() or 1)),
                    cross_section_universe_capture_id=_day_universe_capture_id(day),
                    _prefetched_before_launch_page=prev_day_launch_page,
                    _after_launch_page_out=day_after_launch_holder
                    if include_d0
                    else None,
                    on_d0_d1_persisted=_emit_d0_d1_progress,
                    prefetched_histories=d0_d1_prefetched_histories,
                    prefetched_history_sessions=d0_d1_prefetched_sessions,
                    prefetched_rel_market_1=d0_d1_prefetched_rel_market_1,
                    shared_compute_pool=_d0_d1_shared_pool,
                    on_d0_changed_in_tx=_on_d0_changed_in_tx if include_d0 else None,
                    on_static_changed_in_tx=(
                        _on_static_d0_changed_in_tx if include_d0 else None
                    ),
                )
                if "page" in day_after_launch_holder:
                    prev_day_launch_page = day_after_launch_holder["page"]
                else:
                    prev_day_launch_page = None
                if report.get("status") != "PERSISTED":
                    raise DataJobError(
                        "SOURCE_RESEARCH_DAY_NOT_PERSISTED",
                        "D0/D1单日生产器没有确认PG提交状态。",
                        status=409,
                    )
                persistence = report.get("persistence", {})
                static_result = report.get("static_persistence", {})
                profile_revision = static_result.get("profile_revision")
                if isinstance(profile_revision, str) and profile_revision:
                    profile_revision_by_session[day_text] = profile_revision
                calendar_revision = report.get("calendar", {}).get("calendar_revision")
                if not isinstance(calendar_revision, str) or not calendar_revision:
                    raise DataJobError(
                        "SOURCE_RESEARCH_DAY_CALENDAR_MISSING",
                        "D0/D1持久化回执缺少官方日历修订。",
                        status=409,
                    )
                source_result = static_result if include_d0 else persistence
                for unit in day_units:
                    if unit_key(unit) in early_resolved_d0_d1_keys:
                        continue
                    table = unit["business_table"]
                    table_name = table.rsplit(".", 1)[-1]
                    if unit["stage_code"] == "STATIC_RESEARCH":
                        source_result = static_result
                        expected_rows = source_result.get("rows_expected", {}).get(
                            table_name
                        )
                        inserted_rows = source_result.get("rows_inserted", {}).get(
                            table_name, 0
                        )
                        producer_version = source_result.get(
                            "producer_versions", {}
                        ).get(table_name)
                        table_calendar_revisions = source_result.get(
                            "calendar_revisions", {}
                        ).get(table_name)
                        if isinstance(
                            table_calendar_revisions, Sequence
                        ) and not isinstance(table_calendar_revisions, (str, bytes)):
                            unique_calendar_revisions = tuple(
                                sorted(set(table_calendar_revisions))
                            )
                        elif isinstance(table_calendar_revisions, str):
                            unique_calendar_revisions = (table_calendar_revisions,)
                        else:
                            unique_calendar_revisions = ()
                        if len(unique_calendar_revisions) != 1:
                            raise DataJobError(
                                "SOURCE_RESEARCH_DAY_STATIC_CALENDAR_SCOPE_INVALID",
                                f"{table_name}静态事实没有唯一官方日历修订身份。",
                                status=409,
                            )
                        unit_calendar_revision = unique_calendar_revisions[0]
                    else:
                        source_result = persistence
                        if table_name == "source_research_enrollments":
                            enrollment = source_result.get("research_enrollments", {})
                            expected_rows = enrollment.get("expected")
                            inserted_rows = enrollment.get("inserted", 0)
                        else:
                            expected_rows = source_result.get("rows_expected", {}).get(
                                table_name
                            )
                            inserted_rows = source_result.get("rows_inserted", {}).get(
                                table_name, 0
                            )
                        producer_version = source_result.get(
                            "producer_versions", {}
                        ).get(table_name)
                        unit_calendar_revision = calendar_revision
                    if type(expected_rows) is not int or type(inserted_rows) is not int:
                        raise DataJobError(
                            "SOURCE_RESEARCH_DAY_TYPED_COUNT_MISSING",
                            f"单日生产回执缺少{table_name}的独立预期行数。",
                            status=409,
                        )
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=table,
                        target_session=day,
                        research_cutoff=cutoff,
                        source_capture_id=day_source_capture_id,
                        profile_history_session_count=(
                            profile_history_count
                            if table_name == "source_pool_seed_day_facts"
                            else None
                        ),
                        d1_history_session_count=(
                            d1_history_count
                            if table_name
                            in {
                                "source_d1_structure_day_facts",
                                "source_d1_material_anchor_day_facts",
                            }
                            else None
                        ),
                        producer_version=producer_version,
                        calendar_revision=unit_calendar_revision,
                    )
                    if actual_rows != expected_rows:
                        raise DataJobError(
                            "SOURCE_RESEARCH_DAY_ROW_COUNT_MISMATCH",
                            f"{table_name}独立PG行数{actual_rows}不等于单日typed预期{expected_rows}。"
                            f" capture={day_source_capture_id}"
                            f" producer_version={producer_version!r}"
                            f" calendar_revision={unit_calendar_revision!r}",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code=unit["stage_code"],
                        target_session=day,
                        business_table=table,
                        source_capture_id=day_source_capture_id,
                        profile_history_session_count=(
                            profile_history_count
                            if table_name
                            in {
                                "source_d0_scenario_day_facts",
                                "source_pool_seed_day_facts",
                            }
                            else None
                        ),
                        d1_history_session_count=(
                            d1_history_count
                            if table_name
                            in {
                                "source_d1_structure_day_facts",
                                "source_d1_material_anchor_day_facts",
                            }
                            else None
                        ),
                        expected_rows=expected_rows,
                        inserted_rows=inserted_rows,
                        quality_status=str(source_result.get("status")),
                        no_change=inserted_rows == 0,
                        profile_revision=(
                            profile_revision
                            if table_name
                            in {
                                "source_d0_scenario_day_facts",
                                "source_pool_seed_day_facts",
                            }
                            else None
                        ),
                        producer_version=producer_version,
                        calendar_revision=unit_calendar_revision,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001 - 故障按真实单日域披露。
                remaining_units = [
                    u for u in day_units if unit_key(u) not in early_resolved_d0_d1_keys
                ]
                mark_units_incomplete(
                    remaining_units or day_units,
                    stage_code=None,
                    error=error,
                    message_prefix="D0/D1计算、typed写入或读回未闭合",
                )
                if (
                    extract_error_code(error, "")
                    in {
                        "D1_COMPUTE_WORKER_TIMEOUT",
                        "D1_COMPUTE_WORKER_BROKEN",
                        "SEED_COMPUTE_WORKER_TIMEOUT",
                        "SEED_COMPUTE_WORKER_BROKEN",
                    }
                    or getattr(_d0_d1_shared_pool, "_broken", False)
                    or getattr(_d0_d1_shared_pool, "_shutdown", False)
                ):
                    _d0_d1_pool_faulted = True
                    if _d0_d1_shared_pool is not None:
                        from stock_a.application.pg_price_profiles import (
                            shutdown_process_pool_safely as _shutdown_d0d1_pool,
                        )

                        _shutdown_d0d1_pool(_d0_d1_shared_pool, force_terminate=True)
                        _d0_d1_shared_pool = None
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"D0/D1({day.isoformat()})未闭合：{str(error)[:300]}",
                    )
                )
            finally:
                report = None
                day_after_launch_holder = {}
                gc.collect()
        prev_day_launch_page = None
        if _d0_d1_shared_pool is not None:
            from stock_a.application.pg_price_profiles import (
                shutdown_process_pool_safely as _shutdown_d0d1_pool,
            )

            _shutdown_d0d1_pool(_d0_d1_shared_pool, force_terminate=_d0_d1_pool_faulted)
            _d0_d1_shared_pool = None
        if d0_d1_prefetched_rel_market_1 is not None:
            d0_d1_prefetched_rel_market_1.clear()
            d0_d1_prefetched_rel_market_1 = None
        if d0_d1_prefetched_histories is not None:
            d0_d1_prefetched_histories.clear()
            d0_d1_prefetched_histories = None
            gc.collect()

    if "MARKET_INDICES_ENV" in base_modules:
        from stock_a.research.market_indices import MARKET_INDEX_CONTRACT_VERSION
        from stock_a.storage.postgres.market_indices import (
            persist_market_indices_and_environment_for_session,
        )
        from stock_a.storage.postgres.source_raw import _transaction as _raw_tx

        env_days = tuple(
            sorted(
                date.fromisoformat(day)
                for day in plan.get("module_output_sessions", {}).get(
                    "MARKET_INDICES_ENV", ()
                )
            )
        )
        for day in env_days:
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "MARKET_INDICES_ENV"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                idx_capture_id = plan.get("_index_source_capture_id")
                if idx_capture_id is None:
                    with _raw_tx(config, write=False, statement_timeout_ms=10000) as (
                        _,
                        cur,
                        _,
                    ):
                        cur.execute(
                            """SELECT DISTINCT source_capture_id
                               FROM stock.source_market_index_daily
                               WHERE session_date = %s
                               ORDER BY source_capture_id""",
                            (day,),
                        )
                        idx_cap_rows = [
                            int(r[0]) for r in cur.fetchall() if r[0] is not None
                        ]
                        if len(idx_cap_rows) == 1:
                            idx_capture_id = idx_cap_rows[0]
                        elif len(idx_cap_rows) > 1:
                            raise DataJobError(
                                "MARKET_INDEX_CAPTURE_AMBIGUOUS",
                                f"参考指数与市场环境({day})存在多个指数捕获 {idx_cap_rows}，禁止盲取最大捕获ID。",
                                status=409,
                            )
                        else:
                            idx_capture_id = None
                env_prof_rev: str | None = None
                ordered_env_sessions = tuple(
                    date.fromisoformat(s) if isinstance(s, str) else s
                    for s in plan.get("ordered_sessions", ())
                )
                cap_by_day_env = plan.get("endpoint_capture_ids_by_session")
                day_iso_env = day.isoformat()
                day_stock_cap = (
                    int(cap_by_day_env[day_iso_env])
                    if isinstance(cap_by_day_env, Mapping)
                    and day_iso_env in cap_by_day_env
                    and cap_by_day_env[day_iso_env] is not None
                    else source_capture_id
                )
                report = persist_market_indices_and_environment_for_session(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    stock_capture_id=day_stock_cap,
                    index_capture_id=idx_capture_id,
                )
                expected_by_table = {
                    "stock.source_market_index_day_facts": (
                        report["index_factor_rows"],
                        idx_capture_id,
                        MARKET_INDEX_CONTRACT_VERSION,
                    ),
                    "stock.source_market_environment_day_facts": (
                        report["environment_rows"],
                        day_stock_cap,
                        "MARKET_PRESENTATION_R1",
                    ),
                }
                for unit in day_units:
                    table = unit["business_table"]
                    exp_rows, cap_val, prod_ver = expected_by_table[table]
                    if (
                        table == "stock.source_market_index_day_facts"
                        and cap_val is None
                    ):
                        mark_units_incomplete(
                            [unit],
                            stage_code="MARKET_INDICES_ENV",
                            error=DataJobError(
                                "MARKET_INDEX_DAILY_NOT_AVAILABLE",
                                f"参考指数({day})缺少指数日线捕获，保留趋势轴未知但独立完成环境轴持久化。",
                                status=409,
                            ),
                            message_prefix="缺少参考指数捕获",
                        )
                        resolved_unit_keys.add(unit_key(unit))
                        continue
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=table,
                        target_session=day,
                        source_capture_id=cap_val,
                        calendar_revision=report["calendar_revision"],
                        producer_version=prod_ver,
                        research_cutoff=cutoff,
                    )
                    if actual_rows != exp_rows:
                        raise DataJobError(
                            "MARKET_INDICES_ENV_READBACK_MISMATCH",
                            f"市场指数与环境({day}, {table})独立PG读回行数({actual_rows})与预期({exp_rows})不一致。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="MARKET_INDICES_ENV",
                        target_session=day,
                        business_table=table,
                        source_capture_id=cap_val,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=exp_rows,
                        inserted_rows=exp_rows,
                        quality_status="COMPLETE_INDEX_ENV_CROSS_TRANSACTION_READBACK",
                        no_change=(report.get("status") == "NO_CHANGE"),
                        profile_revision=env_prof_rev
                        if table == "stock.source_market_environment_day_facts"
                        else None,
                        producer_version=prod_ver,
                        calendar_revision=report["calendar_revision"],
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    day_units,
                    stage_code="MARKET_INDICES_ENV",
                    error=error,
                    message_prefix="参考指数因子与市场复合环境未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"市场指数与环境({day})未闭合：{str(error)[:300]}",
                    )
                )
    # 市场宽度先绑定paired capture的QFQ历史坐标，保留既有B_fixed_source分类公式。
    if "FOCUS_FORMAL" in research_modules:
        from stock_a.application.batch_prefetch import (
            is_verified_prefetch_covering,
            prefetch_focus_formal_histories,
            slice_prefetched_history_rows,
        )
        from stock_a.application.source_formal_admission_production import (
            run_source_formal_admission_range_from_saved,
        )

        _focus_pending_days = [
            dt
            for dt in plan.get("module_output_sessions", {}).get("FOCUS_FORMAL", ())
            if any(
                item.get("stage_code") == "FOCUS_FORMAL"
                and item.get("target_session") == date.fromisoformat(dt)
                and item.get("business_table")
                == "stock.source_d0_formal_admission_day_facts"
                and item.get("status") == "NOT_STARTED"
                for item in plan.get("stage_units", ())
            )
        ]
        _focus_prefetch = prefetch_focus_formal_histories(
            config,
            pending_days=_focus_pending_days,
            cutoff=cutoff,
            plan=plan,
            resolve_day_universe_capture_id=_day_universe_capture_id,
        )
        _focus_prefetched_rows = (
            _focus_prefetch["rows_by_symbol"] if _focus_prefetch else None
        )
        _focus_prefetched_sessions = (
            _focus_prefetch["sessions"] if _focus_prefetch else None
        )
        for day_text in plan.get("module_output_sessions", {}).get("FOCUS_FORMAL", ()):
            day = date.fromisoformat(day_text)
            unit = next(
                (
                    item
                    for item in plan.get("stage_units", ())
                    if item.get("stage_code") == "FOCUS_FORMAL"
                    and item.get("target_session") == day
                    and item.get("business_table")
                    == "stock.source_d0_formal_admission_day_facts"
                    and item.get("status") == "NOT_STARTED"
                ),
                None,
            )
            if unit is None:
                continue
            begin_callback(job_id=job_id, units=[unit])
            try:
                expected_profile_window = int(
                    profile_windows.get(
                        day_text,
                        plan.get("profile_history_session_count") or 1,
                    )
                )
                cap_by_day_ff = plan.get("endpoint_capture_ids_by_session")
                day_ff_cap = (
                    int(cap_by_day_ff[day_text])
                    if isinstance(cap_by_day_ff, Mapping) and day_text in cap_by_day_ff
                    else source_capture_id
                )
                _resolve_unique_complete_profile_snapshot(
                    day,
                    fallback_window=expected_profile_window,
                    error_code="FOCUS_PROFILE_REVISION_AMBIGUOUS",
                    error_message=f"{day_text}没有唯一完整的Core/Profile事实。",
                )
                report = run_source_formal_admission_range_from_saved(
                    config,
                    start_session=day,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_ff_cap,
                    profile_revisions_by_session=None,
                    scenarios=(
                        "LAUNCH_CONFIRM",
                        "RECOVERY_TURN",
                    ),
                    prefetched_histories=_focus_prefetched_rows,
                    prefetched_history_sessions=_focus_prefetched_sessions,
                )
                reports = report.get("reports", ())
                if report.get("status") != "PERSISTED" or not reports:
                    raise DataJobError(
                        str(report.get("reason_code") or "FOCUS_FORMAL_NOT_PERSISTED"),
                        "Focus正式准入未从精确D0来源事实生成并读回。",
                        status=409,
                    )
                day_report = reports[0]
                profile_revision = day_report.get("profile_revision")
                producer_version = day_report.get("raw_producer_version")
                calendar_revision = day_report.get("calendar_revision")
                expected_rows = sum(
                    int(r.get("expected_source_count") or 0) for r in reports
                )
                actual_rows = data_job_pg.read_business_table_count(
                    config,
                    business_table=unit["business_table"],
                    target_session=day,
                    source_capture_id=day_ff_cap,
                    producer_version=producer_version,
                    calendar_revision=calendar_revision,
                    research_cutoff=cutoff,
                )
                if (
                    type(producer_version) is not str
                    or type(calendar_revision) is not str
                    or expected_rows <= 0
                    or actual_rows != expected_rows
                ):
                    raise DataJobError(
                        "FOCUS_FORMAL_READBACK_MISMATCH",
                        "Focus正式准入读取键或完整来源池行数未闭合。",
                        status=409,
                    )
                # 同日局部补齐动态MA5/MA20（含当日出生BIRTH_IDLE与历史动态MA锚今日T+1/T+2观察，并清理不再成立的幽灵锚）
                d1_win_for_ma = max(
                    25,
                    int(
                        plan.get("d1_history_session_counts_by_session", {}).get(
                            day_text
                        )
                        or plan.get("d1_calculation_session_count")
                        or 25
                    ),
                )
                from stock_a.application.source_research_day import (
                    load_ready_dynamic_ma_events,
                    prepare_dynamic_ma_backfill_facts,
                    resolve_pg_history_window,
                )
                from stock_a.storage.postgres.research_day_facts import (
                    persist_d1_active_anchors_and_observations,
                )
                from stock_a.storage.postgres import source_raw as _src_raw

                _t_ma, d1_ma_sessions, _cal_ma = resolve_pg_history_window(
                    day.isoformat(), d1_win_for_ma
                )
                ma_events_by_sym = load_ready_dynamic_ma_events(
                    config,
                    start_session=d1_ma_sessions[0],
                    end_session=day,
                )
                existing_ma_syms: set[str] = set()
                with _src_raw._transaction(config, write=False) as (
                    _ma_conn,
                    ma_cur,
                    _ma_scope,
                ):
                    ma_cur.execute(
                        """SELECT DISTINCT source_symbol
                           FROM stock.source_d1_anchors
                           WHERE created_session <= %s
                             AND structure_type IN ('DYNAMIC_MA5', 'DYNAMIC_MA20')""",
                        (day,),
                    )
                    existing_ma_syms = {str(r[0]) for r in ma_cur.fetchall()}
                scoped_ma_syms = sorted(set(ma_events_by_sym.keys()) | existing_ma_syms)
                if scoped_ma_syms:
                    _ma_prefetched_rows = (
                        slice_prefetched_history_rows(
                            _focus_prefetched_rows,
                            symbols=scoped_ma_syms,
                            sessions=d1_ma_sessions,
                        )
                        if is_verified_prefetch_covering(
                            _focus_prefetched_rows,
                            _focus_prefetched_sessions,
                            symbols=scoped_ma_syms,
                            sessions=d1_ma_sessions,
                            research_cutoff=cutoff,
                        )
                        else None
                    )
                    ma_backfill = prepare_dynamic_ma_backfill_facts(
                        config,
                        target_session=day,
                        research_cutoff=cutoff,
                        source_capture_id=day_ff_cap,
                        d1_history_session_count=d1_win_for_ma,
                        events_by_symbol={
                            sym: ma_events_by_sym.get(sym, ()) for sym in scoped_ma_syms
                        },
                        history_rows_by_symbol=_ma_prefetched_rows,
                        include_prior_observations=True,
                        scoped_symbols=scoped_ma_syms,
                    )
                    persist_d1_active_anchors_and_observations(
                        config,
                        target_session=day,
                        research_cutoff=cutoff,
                        active_anchors=ma_backfill.get("active_anchors", ()),
                        active_observations=ma_backfill.get("active_observations", ()),
                        replace_scope="SCOPED",
                        scoped_symbols=scoped_ma_syms,
                        scoped_structure_types=("DYNAMIC_MA5", "DYNAMIC_MA20"),
                        structure_day_updates=ma_backfill.get(
                            "structure_day_updates", ()
                        ),
                    )
                progress_callback(
                    job_id=job_id,
                    stage_code="FOCUS_FORMAL",
                    target_session=day,
                    business_table=unit["business_table"],
                    source_capture_id=day_ff_cap,
                    profile_history_session_count=None,
                    d1_history_session_count=None,
                    expected_rows=expected_rows,
                    inserted_rows=int(day_report.get("inserted_rows", 0) or 0),
                    quality_status="COMPLETE_QFQ_NON_PIT_CAPTURE_READBACK",
                    no_change=bool(day_report.get("idempotent_rerun")),
                    profile_revision=profile_revision,
                    producer_version=producer_version,
                    calendar_revision=calendar_revision,
                )
                resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001 - Focus缺口准确留在对应研究域。
                mark_units_incomplete(
                    [unit],
                    stage_code="FOCUS_FORMAL",
                    error=error,
                    message_prefix="Focus正式准入事实未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"Focus正式准入({day.isoformat()})未闭合：{str(error)[:300]}",
                    )
                )
        if _focus_prefetched_rows is not None:
            _focus_prefetched_rows.clear()
        _focus_prefetched_rows = None
        _focus_prefetched_sessions = None
        _focus_prefetch = None
        gc.collect()

    def paired_sector_snapshots() -> dict[str, int]:
        snapshot_pair = plan.get("sector_snapshot_pair", {})
        snapshot_ids = plan.get("sector_snapshot_ids")
        if not isinstance(snapshot_ids, Mapping):
            snapshot_ids = (
                snapshot_pair.get("snapshot_ids")
                if isinstance(snapshot_pair, Mapping)
                else None
            )
        if (
            not isinstance(snapshot_ids, Mapping)
            or set(snapshot_ids) != {"INDUSTRY", "CONCEPT"}
            or any(
                type(value) is not int or value <= 0 for value in snapshot_ids.values()
            )
            or snapshot_ids["INDUSTRY"] == snapshot_ids["CONCEPT"]
        ):
            raise DataJobError(
                "SECTOR_SNAPSHOT_PAIR_UNAVAILABLE",
                "板块研究必须绑定精确、互异的行业与GN概念成员快照。",
                status=409,
            )
        return {kind: int(snapshot_ids[kind]) for kind in ("INDUSTRY", "CONCEPT")}

    def profile_revision_for_session(
        day: date, *, capture_id: int | None = None
    ) -> str:
        day_text = day.isoformat()
        ep_cap = capture_id if capture_id is not None else source_capture_id
        from stock_a.application.pg_research import read_source_version_context
        from stock_a.storage.postgres.static_research_facts import (
            read_source_pool_seed_forward_scope,
        )

        source_version = read_source_version_context(
            config,
            target_session=day,
            research_cutoff=cutoff,
            source_capture_id=ep_cap,
            price_coordinate="FORWARD_ADJUSTED",
        )
        if (
            source_version.get("status") != "AVAILABLE"
            or source_version.get("version_status") != "COMPLETE"
            or source_version.get("source_capture_id") != ep_cap
            or source_version.get("price_coordinate") != "FORWARD_ADJUSTED"
            or source_version.get("time_role") != "NON_PIT_RETROSPECTIVE"
            or type(source_version.get("capture_expected_row_count")) is not int
            or source_version.get("capture_expected_row_count", 0) <= 0
        ):
            raise DataJobError(
                "SECTOR_PROFILE_SOURCE_NOT_CLOSED",
                f"{day_text}(capture={ep_cap})没有截止内闭合的BaoStock QFQ paired capture。",
                status=409,
            )
        expected_revision = (
            profile_revision_by_session.get(day_text)
            if ep_cap == source_capture_id
            else None
        )
        if expected_revision is None:
            expected_window = profile_windows.get(day_text)
            if expected_window is None and day_text in set(
                plan.get("profile_output_sessions", ())
            ):
                expected_window = plan.get("profile_history_session_count") or 1
            _resolve_unique_complete_profile_snapshot(
                day,
                fallback_window=expected_window,
                error_code="SECTOR_PROFILE_REVISION_AMBIGUOUS",
                error_message=f"{day_text}(capture={ep_cap})没有唯一完整的Core/Profile与窗口。",
            )
            # 当前短键下capture只作溯源；多行捕获元数据可折叠为同一
            # 日期/窗口/日历Profile scope。Seed Reader按该唯一scope读回。
            expected_revision = None
        seed_scope = read_source_pool_seed_forward_scope(
            config,
            target_session=day,
            source_capture_id=ep_cap,
            expected_source_count=source_version["research_expected_row_count"],
            profile_revision=expected_revision,
        )
        expected_seed_count = source_version.get("research_expected_row_count")
        seed_source_count = seed_scope.get("source_count")
        if (
            type(seed_source_count) is not int
            or seed_source_count <= 0
            or expected_seed_count is not None
            and seed_source_count != expected_seed_count
            or seed_scope.get("price_coordinate") != "FORWARD_ADJUSTED"
            or seed_scope.get("research_mode") != "NON_PIT_RETROSPECTIVE"
        ):
            raise DataJobError(
                "SECTOR_SEED_SCOPE_NOT_CLOSED",
                f"{day_text}(capture={ep_cap})的QFQ Seed或完整分母未闭合。",
                status=409,
            )
        return None

    def inserted_count(value: Any) -> int:
        if type(value) is int:
            return value
        if isinstance(value, Mapping):
            return sum(item for item in value.values() if type(item) is int)
        return 0

    snapshot_ids = None
    if {
        "SECTOR_PULSE",
        "SECTOR_TRANSITION",
        "SECTOR_FOLLOWUP",
        "R03_SECTOR_NATIVE",
        "R03_SECTOR_ROTATION",
        "R03_SECTOR_OVERLAP",
        "R03_SECTOR_LOO",
    } & research_modules:
        snapshot_ids = paired_sector_snapshots()

    _qfq_cap_cache: dict[str, int] = {}

    def _day_qfq_capture(day_key: str | date) -> int:
        day_key_str = day_key.isoformat() if isinstance(day_key, date) else str(day_key)
        if day_key_str in _qfq_cap_cache:
            return _qfq_cap_cache[day_key_str]
        cap_by_day = plan.get("endpoint_capture_ids_by_session")
        if isinstance(cap_by_day, Mapping) and day_key_str in cap_by_day:
            val = int(cap_by_day[day_key_str])
            _qfq_cap_cache[day_key_str] = val
            return val
        from stock_a.storage.postgres import baostock_price_facts

        cat = baostock_price_facts.read_baostock_price_catalog(
            config, cutoff=cutoff, source_capture_id=None
        )
        for item in cat.get("price_coordinate_versions", ()):
            if (
                isinstance(item, Mapping)
                and item.get("price_coordinate") == "FORWARD_ADJUSTED"
                and type(item.get("source_capture_id")) is int
            ):
                _qfq_cap_cache[str(item.get("session_date"))] = int(
                    item["source_capture_id"]
                )
        if day_key_str in _qfq_cap_cache:
            return _qfq_cap_cache[day_key_str]
        if day_key_str == plan.get("target_session") and source_capture_id is not None:
            return source_capture_id
        raise DataJobError(
            "DAY_QFQ_CAPTURE_MAPPING_MISSING",
            f"会话 {day_key_str} 缺少已闭合的当日 QFQ 捕获映射，拒绝盲回退至其他交易日最新捕获。",
            status=409,
        )

    def _day_sector_snapshots(day_key: str) -> dict[str, int]:
        return _resolve_day_sector_snapshots_for_execution(
            plan,
            day_key=day_key,
            fallback_snapshot_ids=snapshot_ids,
            fallback_resolver=paired_sector_snapshots,
        )

    if "SECTOR_PULSE" in research_modules:
        from stock_a.application.source_sector_pulse import run_source_sector_pulse_day
        from stock_a.storage.postgres.sector_pulse_facts import (
            read_source_sector_pulse_day,
        )

        for day_text in plan.get("sector_pulse_sessions", ()):
            day = date.fromisoformat(day_text)
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "SECTOR_PULSE"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            try:
                day_cap = _day_qfq_capture(day_text)
                day_snapshots = _day_sector_snapshots(day_text)
            except Exception as error:  # noqa: BLE001 - 受保护历史日缺证等异常仅影响该日 SECTOR_PULSE 未闭合单元。
                mark_units_incomplete(
                    day_units,
                    stage_code="SECTOR_PULSE",
                    error=error,
                    message_prefix="行业/GN PULSE QFQ生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"行业/GN PULSE({day_text})未闭合：{str(error)[:300]}",
                    )
                )
                continue
            previous_progress = data_job_pg.read_progress_unit(
                config,
                job_id=job_id,
                stage_code="SECTOR_PULSE",
                target_session=day,
                business_table=day_units[0]["business_table"],
            )
            if (
                isinstance(previous_progress, Mapping)
                and plan.get("operation") != "RECOMPUTE"
            ):
                try:
                    from stock_a.application.pg_research import (
                        read_source_version_context,
                    )

                    profile_revision = profile_revision_for_session(
                        day, capture_id=day_cap
                    )
                    day_source_ctx = read_source_version_context(
                        config,
                        target_session=day,
                        research_cutoff=cutoff,
                        source_capture_id=day_cap,
                        price_coordinate="FORWARD_ADJUSTED",
                    )
                    pulse_readback = read_source_sector_pulse_day(
                        config,
                        target_session=day,
                        source_capture_id=day_cap,
                        source_pool_count=int(
                            day_source_ctx.get("coordinate_row_count")
                            or day_source_ctx["capture_expected_row_count"]
                        ),
                        snapshot_ids=day_snapshots,
                    )
                    expected_by_kind = {
                        kind: int(
                            pulse_readback.get("by_kind", {})
                            .get(kind, {})
                            .get("read_board_count", 0)
                        )
                        for kind in ("INDUSTRY", "CONCEPT")
                    }
                    expected_rows = sum(expected_by_kind.values())
                    stored_fact_capture_ids = {
                        fact.get("source_capture_id")
                        for kind in ("INDUSTRY", "CONCEPT")
                        for fact in (
                            pulse_readback.get("by_kind", {})
                            .get(kind, {})
                            .get("facts", {})
                            .values()
                        )
                    }
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=day_units[0]["business_table"],
                        target_session=day,
                        source_capture_id=day_cap,
                        sector_snapshot_ids=day_snapshots,
                        research_cutoff=cutoff,
                    )
                    if (
                        pulse_readback.get("status") == "AVAILABLE"
                        and pulse_readback.get("source_capture_id") == day_cap
                        and stored_fact_capture_ids == {day_cap}
                        and all(value > 0 for value in expected_by_kind.values())
                        and actual_rows == expected_rows
                    ):
                        for unit in day_units:
                            progress_callback(
                                job_id=job_id,
                                stage_code="SECTOR_PULSE",
                                target_session=day,
                                business_table=unit["business_table"],
                                source_capture_id=day_cap,
                                profile_history_session_count=None,
                                d1_history_session_count=None,
                                expected_rows=expected_rows,
                                inserted_rows=0,
                                quality_status=(
                                    "COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK"
                                ),
                                no_change=True,
                                profile_revision=profile_revision,
                                producer_version="SOURCE_CROSS_PERIOD_PULSE_R1",
                                sector_snapshot_ids=day_snapshots,
                            )
                            resolved_unit_keys.add(unit_key(unit))
                        continue
                except Exception:  # noqa: BLE001 - 读回不满足时继续现役生产器重算。
                    pass
            begin_callback(job_id=job_id, units=day_units)
            try:
                profile_revision = profile_revision_for_session(day, capture_id=day_cap)
                report = run_source_sector_pulse_day(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_cap,
                    industry_snapshot_id=day_snapshots["INDUSTRY"],
                    concept_snapshot_id=day_snapshots["CONCEPT"],
                )
                if (
                    report.get("source_capture_id") != day_cap
                    or report.get("price_coordinate") != "FORWARD_ADJUSTED"
                    or report.get("time_role") != "NON_PIT_RETROSPECTIVE"
                    or report.get("status")
                    not in {
                        "WRITTEN_AND_TYPED_READBACK_VERIFIED",
                        "IDEMPOTENT_ALREADY_PRESENT",
                    }
                ):
                    raise DataJobError(
                        "SECTOR_PULSE_CAPTURE_IDENTITY_MISMATCH",
                        "PULSE结果没有绑定预期QFQ capture和坐标。",
                        status=409,
                    )
                readback = read_source_sector_pulse_day(
                    config,
                    target_session=day,
                    source_capture_id=day_cap,
                    source_pool_count=int(report["source_pool_count"]),
                    snapshot_ids=day_snapshots,
                )
                expected_by_kind = report.get("board_count_by_kind", {})
                if (
                    readback.get("status") != "AVAILABLE"
                    or set(readback.get("by_kind", {})) != {"INDUSTRY", "CONCEPT"}
                    or any(
                        readback["by_kind"][kind].get("status") != "AVAILABLE"
                        or readback["by_kind"][kind].get("read_board_count")
                        != expected_by_kind.get(kind)
                        or readback["by_kind"][kind].get("expected_board_count")
                        != expected_by_kind.get(kind)
                        for kind in ("INDUSTRY", "CONCEPT")
                    )
                ):
                    raise DataJobError(
                        "SECTOR_PULSE_CROSS_TRANSACTION_READBACK_MISMATCH",
                        "PULSE行业/GN两类事实在独立PG事务中未按快照、profile与分母闭合。",
                        status=409,
                    )
                readback_state_counts = {
                    state: 0 for state in ("TRUE", "FALSE", "UNKNOWN")
                }
                for group in readback["by_kind"].values():
                    for fact in group.get("facts", {}).values():
                        if fact.get("source_capture_id") != day_cap:
                            raise DataJobError(
                                "SECTOR_PULSE_READBACK_CAPTURE_MISMATCH",
                                "PULSE独立读回的已存事实source_capture_id与本次预期QFQ捕获不一致。",
                                status=409,
                            )
                        state = fact.get("state")
                        if state not in readback_state_counts:
                            raise DataJobError(
                                "SECTOR_PULSE_READBACK_STATE_INVALID",
                                "独立读回存在无效PULSE三态。",
                                status=409,
                            )
                        readback_state_counts[state] += 1
                if readback_state_counts != report.get("pulse_state_counts"):
                    raise DataJobError(
                        "SECTOR_PULSE_READBACK_VALUE_MISMATCH",
                        "PULSE独立读回三态数量与本次算法输出不一致。",
                        status=409,
                    )
                expected_rows = sum(
                    int(expected_by_kind[kind]) for kind in ("INDUSTRY", "CONCEPT")
                )
                actual_rows = data_job_pg.read_business_table_count(
                    config,
                    business_table=day_units[0]["business_table"],
                    target_session=day,
                    source_capture_id=day_cap,
                    sector_snapshot_ids=day_snapshots,
                    research_cutoff=cutoff,
                )
                if actual_rows != expected_rows:
                    raise DataJobError(
                        "SECTOR_PULSE_TYPED_ROW_COUNT_MISMATCH",
                        "PULSE表独立PG行数与行业/GN完整板块分母不一致。",
                        status=409,
                    )
                persistence = report.get("persistence", {})
                inserted_rows = inserted_count(
                    persistence.get("rows_inserted", {}).get(
                        "source_sector_cross_period_pulse_facts", 0
                    )
                    if isinstance(persistence.get("rows_inserted"), Mapping)
                    else persistence.get("rows_inserted", 0)
                )
                for unit in day_units:
                    progress_callback(
                        job_id=job_id,
                        stage_code="SECTOR_PULSE",
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=day_cap,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=inserted_rows,
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=persistence.get("status")
                        == "IDEMPOTENT_ALREADY_PRESENT",
                        profile_revision=profile_revision,
                        producer_version="SOURCE_CROSS_PERIOD_PULSE_R1",
                        sector_snapshot_ids=day_snapshots,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001 - 该派生域保留精确失败原因。
                mark_units_incomplete(
                    day_units,
                    stage_code="SECTOR_PULSE",
                    error=error,
                    message_prefix="行业/GN PULSE QFQ生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"行业/GN PULSE({day_text})未闭合：{str(error)[:300]}",
                    )
                )

    if "SECTOR_TRANSITION" in research_modules:
        from stock_a.application.source_sector_pulse import (
            run_source_sector_pulse_transition_day,
        )
        from stock_a.storage.postgres.sector_pulse_facts import (
            read_stored_sector_pulse_snapshots_by_session,
        )

        for target_text, previous_text in sorted(
            plan.get("sector_transition_pairs", {}).items()
        ):
            if previous_text is None:
                continue
            target_day = date.fromisoformat(target_text)
            previous_day = date.fromisoformat(previous_text)
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "SECTOR_TRANSITION"
                and unit.get("target_session") == target_day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            try:
                prev_cap = _day_qfq_capture(previous_text)
                target_cap = _day_qfq_capture(target_text)
                stored_prev = read_stored_sector_pulse_snapshots_by_session(
                    config, sessions=(previous_day,)
                ).get(previous_day)
                target_snapshots, prev_snapshots = (
                    _resolve_sector_transition_snapshots_for_execution(
                        plan,
                        target_text=target_text,
                        previous_text=previous_text,
                        stored_prev_snapshots=stored_prev,
                        fallback_snapshot_ids=snapshot_ids,
                        fallback_resolver=paired_sector_snapshots,
                    )
                )
            except Exception as error:  # noqa: BLE001 - 受保护历史日缺证等异常仅影响该日 SECTOR_TRANSITION 未闭合单元。
                mark_units_incomplete(
                    day_units,
                    stage_code="SECTOR_TRANSITION",
                    error=error,
                    message_prefix="行业/GN相邻变化QFQ生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"行业/GN相邻变化({target_text})未闭合：{str(error)[:300]}",
                    )
                )
                continue
            if prev_snapshots != target_snapshots:
                for unit in day_units:
                    data_job_pg.mark_progress_unavailable(
                        config,
                        job_id=job_id,
                        stage_code="SECTOR_TRANSITION",
                        target_session=target_day,
                        business_table=str(unit["business_table"]),
                        status="NOT_COMPUTED",
                        error_code="SECTOR_TRANSITION_SNAPSHOT_INCOMPARABLE",
                        error_message="相邻两日行业/GN成员快照不同，依合同不可比较；相邻变化保留未计算。",
                        source_capture_id=target_cap,
                        producer_version="SOURCE_CROSS_PERIOD_PULSE_TRANSITION_R1",
                        industry_snapshot_id=target_snapshots.get("INDUSTRY"),
                        concept_snapshot_id=target_snapshots.get("CONCEPT"),
                    )
                    resolved_unit_keys.add(unit_key(unit))
                continue
            try:
                from stock_a.application.pg_research import (
                    read_source_version_context,
                )
                from stock_a.storage.postgres.sector_pulse_facts import (
                    read_source_sector_pulse_day,
                )
                from stock_a.storage.postgres.sector_pulse_transitions import (
                    read_source_sector_pulse_transitions,
                )

                previous_source = read_source_version_context(
                    config,
                    target_session=previous_day,
                    research_cutoff=cutoff,
                    source_capture_id=prev_cap,
                    price_coordinate="FORWARD_ADJUSTED",
                )
                target_source = read_source_version_context(
                    config,
                    target_session=target_day,
                    research_cutoff=cutoff,
                    source_capture_id=target_cap,
                    price_coordinate="FORWARD_ADJUSTED",
                )
                previous_pulse = read_source_sector_pulse_day(
                    config,
                    target_session=previous_day,
                    source_capture_id=prev_cap,
                    source_pool_count=int(
                        previous_source.get("coordinate_row_count")
                        or previous_source["capture_expected_row_count"]
                    ),
                    snapshot_ids=prev_snapshots,
                )
                target_pulse = read_source_sector_pulse_day(
                    config,
                    target_session=target_day,
                    source_capture_id=target_cap,
                    source_pool_count=int(
                        target_source.get("coordinate_row_count")
                        or target_source["capture_expected_row_count"]
                    ),
                    snapshot_ids=target_snapshots,
                )
                previous_result = {
                    **previous_pulse,
                    "target_session": previous_day.isoformat(),
                    "profile_revision": None,
                    "source_version": previous_source,
                }
                target_result = {
                    **target_pulse,
                    "target_session": target_day.isoformat(),
                    "profile_revision": None,
                    "source_version": target_source,
                }
                _calendar_id, prior_calendar_revision, _ = _load_official_sessions(
                    target_day
                )
                stored_transition = read_source_sector_pulse_transitions(
                    config,
                    previous_result=previous_result,
                    target_result=target_result,
                    calendar_identity={
                        "calendar_id": plan["calendar_id"],
                        "calendar_revision": prior_calendar_revision,
                    },
                )
                transition_rows = {
                    kind: int(
                        stored_transition.get("by_kind", {})
                        .get(kind, {})
                        .get("read_board_count", 0)
                    )
                    for kind in ("INDUSTRY", "CONCEPT")
                }
                expected_rows = sum(transition_rows.values())
                actual_rows = data_job_pg.read_business_table_count(
                    config,
                    business_table=day_units[0]["business_table"],
                    target_session=target_day,
                    source_capture_id=target_cap,
                    calendar_revision=prior_calendar_revision,
                    sector_snapshot_ids=target_snapshots,
                    followup_target_sessions=(previous_day,),
                    research_cutoff=cutoff,
                )
                if (
                    stored_transition.get("status") == "AVAILABLE"
                    and all(value > 0 for value in transition_rows.values())
                    and actual_rows == expected_rows
                ):
                    for unit in day_units:
                        progress_callback(
                            job_id=job_id,
                            stage_code="SECTOR_TRANSITION",
                            target_session=target_day,
                            business_table=unit["business_table"],
                            source_capture_id=target_cap,
                            profile_history_session_count=None,
                            d1_history_session_count=None,
                            expected_rows=expected_rows,
                            inserted_rows=0,
                            quality_status=(
                                "COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK"
                            ),
                            no_change=True,
                            profile_revision=None,
                            producer_version=(
                                "SOURCE_CROSS_PERIOD_PULSE_TRANSITION_R1"
                            ),
                            calendar_revision=prior_calendar_revision,
                            sector_snapshot_ids=target_snapshots,
                            followup_target_sessions=(previous_day,),
                        )
                        resolved_unit_keys.add(unit_key(unit))
                    continue
            except Exception:  # noqa: BLE001 - 旧行读回不完整时走正式转折生产器。
                pass
            begin_callback(job_id=job_id, units=day_units)
            try:
                report = run_source_sector_pulse_transition_day(
                    config,
                    previous_session=previous_day,
                    target_session=target_day,
                    research_cutoff=cutoff,
                    source_capture_id=target_cap,
                    industry_snapshot_id=target_snapshots["INDUSTRY"],
                    concept_snapshot_id=target_snapshots["CONCEPT"],
                    previous_source_capture_id=prev_cap,
                    previous_industry_snapshot_id=prev_snapshots["INDUSTRY"],
                    previous_concept_snapshot_id=prev_snapshots["CONCEPT"],
                )
                expected_by_kind = report.get("transition_rows_expected", {})
                expected_rows = sum(
                    int(expected_by_kind.get(kind, 0))
                    for kind in ("INDUSTRY", "CONCEPT")
                )
                readback = report.get("readback", {})
                if (
                    report.get("source_capture_id") != target_cap
                    or report.get("price_coordinate") != "FORWARD_ADJUSTED"
                    or report.get("time_role") != "NON_PIT_RETROSPECTIVE"
                    or report.get("readback_status") != "AVAILABLE"
                    or readback.get("status") != "AVAILABLE"
                    or expected_rows <= 0
                ):
                    raise DataJobError(
                        "SECTOR_TRANSITION_CAPTURE_READBACK_INVALID",
                        "相邻PULSE变化缺少QFQ独立读回。",
                        status=409,
                    )
                calendar_revision = report.get("calendar_identity", {}).get(
                    "calendar_revision"
                )
                actual_rows = data_job_pg.read_business_table_count(
                    config,
                    business_table=day_units[0]["business_table"],
                    target_session=target_day,
                    source_capture_id=target_cap,
                    calendar_revision=calendar_revision,
                    sector_snapshot_ids=target_snapshots,
                    followup_target_sessions=(previous_day,),
                    research_cutoff=cutoff,
                )
                if actual_rows != expected_rows:
                    raise DataJobError(
                        "SECTOR_TRANSITION_TYPED_ROW_COUNT_MISMATCH",
                        "相邻变化typed表独立PG行数与两个板块快照分母不一致。",
                        status=409,
                    )
                persistence = report.get("persistence", {})
                for unit in day_units:
                    progress_callback(
                        job_id=job_id,
                        stage_code="SECTOR_TRANSITION",
                        target_session=target_day,
                        business_table=unit["business_table"],
                        source_capture_id=target_cap,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=inserted_count(
                            persistence.get("rows_inserted", 0)
                        ),
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=persistence.get("status")
                        == "IDEMPOTENT_ALREADY_PRESENT",
                        profile_revision=None,
                        producer_version="SOURCE_CROSS_PERIOD_PULSE_TRANSITION_R1",
                        calendar_revision=calendar_revision,
                        sector_snapshot_ids=target_snapshots,
                        followup_target_sessions=(previous_day,),
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001 - 相邻变化保留独立状态。
                mark_units_incomplete(
                    day_units,
                    stage_code="SECTOR_TRANSITION",
                    error=error,
                    message_prefix="行业/GN相邻变化QFQ生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"行业/GN相邻变化({target_text})未闭合：{str(error)[:300]}",
                    )
                )

    if "SECTOR_FOLLOWUP" in research_modules:
        from stock_a.application.source_sector_pulse_followup import (
            run_source_sector_pulse_followup_day,
        )

        due_by_session = plan.get("sector_followup_due_targets", {})
        for day_text in plan.get("sector_followup_sessions", ()):
            due_targets = due_by_session.get(day_text, {})
            if not due_targets:
                continue
            day = date.fromisoformat(day_text)
            t0_cap = _day_qfq_capture(day_text)
            cap_by_day_fu = plan.get("endpoint_capture_ids_by_session")
            due_target_capture_ids = {
                int(horizon): int(cap_by_day_fu[endpoint])
                for horizon, endpoint in due_targets.items()
                if isinstance(cap_by_day_fu, Mapping) and endpoint in cap_by_day_fu
            }
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "SECTOR_FOLLOWUP"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                report = run_source_sector_pulse_followup_day(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=t0_cap,
                    target_capture_ids=due_target_capture_ids or None,
                )
                persistence = report.get("persistence", {})
                input_scope = report.get("input", {})
                calendar_revision = input_scope.get("calendar_revision")
                profile_revision = input_scope.get("profile_revision")
                readback_status = report.get("readback_status")
                expected_by_table = {
                    "source_sector_pulse_followup_facts": persistence.get(
                        "rows_expected"
                    ),
                    "source_sector_pulse_cohort_group_facts": persistence.get(
                        "cohort_group_rows_expected"
                    ),
                    "source_sector_pulse_cohort_reason_facts": persistence.get(
                        "cohort_reason_rows_expected"
                    ),
                }
                due_sessions = tuple(
                    date.fromisoformat(value)
                    for _horizon, value in sorted(
                        (
                            (int(horizon), endpoint)
                            for horizon, endpoint in due_targets.items()
                        )
                    )
                )
                followup_checks = {
                    "producer_persisted": report.get("status") == "PERSISTED",
                    "source_capture": report.get("source_capture_id") == t0_cap,
                    "qfq_coordinate": report.get("price_coordinate")
                    == "FORWARD_ADJUSTED",
                    "non_pit_time_role": report.get("time_role")
                    == "NON_PIT_RETROSPECTIVE",
                    "independent_readback": report.get(
                        "independent_transaction_readback"
                    )
                    == "PASS",
                    "readback_status": readback_status in {"AVAILABLE", "NOT_DUE"},
                    "calendar_revision": bool(calendar_revision),
                    "due_horizons": bool(due_sessions),
                    "horizons_complete": not report.get("incomplete_horizons"),
                    "snapshot_ids": isinstance(
                        input_scope.get("snapshot_ids"), Mapping
                    ),
                }
                if not all(followup_checks.values()):
                    failed_checks = [
                        check for check, passed in followup_checks.items() if not passed
                    ]
                    raise DataJobError(
                        "SECTOR_FOLLOWUP_CAPTURE_READBACK_INVALID",
                        "PULSE后继独立闭合核验失败："
                        + "、".join(failed_checks)
                        + f"；producer={report.get('status')!r}，"
                        + f"capture={report.get('source_capture_id')!r}/{t0_cap!r}，"
                        + f"readback={report.get('independent_transaction_readback')!r}/"
                        + f"{readback_status!r}，"
                        + f"incomplete_horizons={len(report.get('incomplete_horizons') or ())}。",
                        status=409,
                    )
                for unit in day_units:
                    table_name = unit["business_table"].rsplit(".", 1)[-1]
                    expected_rows = expected_by_table.get(table_name)
                    if type(expected_rows) is not int:
                        raise DataJobError(
                            "SECTOR_FOLLOWUP_TYPED_COUNT_MISSING",
                            f"后继生产回执缺少{table_name}的typed预期行数。",
                            status=409,
                        )
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=day,
                        source_capture_id=t0_cap,
                        calendar_revision=calendar_revision,
                        sector_snapshot_ids=input_scope["snapshot_ids"],
                        followup_target_sessions=due_sessions,
                        research_cutoff=cutoff,
                    )
                    if actual_rows != expected_rows:
                        raise DataJobError(
                            "SECTOR_FOLLOWUP_TYPED_ROW_COUNT_MISMATCH",
                            f"{table_name}独立PG行数与到期QFQ后继typed预期不一致。",
                            status=409,
                        )
                    inserted_field = {
                        "source_sector_pulse_followup_facts": "rows_inserted",
                        "source_sector_pulse_cohort_group_facts": "cohort_group_rows_inserted",
                        "source_sector_pulse_cohort_reason_facts": "cohort_reason_rows_inserted",
                    }[table_name]
                    progress_callback(
                        job_id=job_id,
                        stage_code="SECTOR_FOLLOWUP",
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=t0_cap,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=inserted_count(
                            persistence.get(inserted_field, 0)
                        ),
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=persistence.get("status")
                        == "IDEMPOTENT_ALREADY_PRESENT",
                        profile_revision=profile_revision,
                        producer_version="SOURCE_SECTOR_PULSE_FOLLOWUP_CLOSE_R1",
                        calendar_revision=calendar_revision,
                        sector_snapshot_ids=input_scope["snapshot_ids"],
                        followup_target_sessions=due_sessions,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001 - 每张后继事实表各自标记未闭合。
                mark_units_incomplete(
                    day_units,
                    stage_code="SECTOR_FOLLOWUP",
                    error=error,
                    message_prefix="PULSE后继QFQ生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"PULSE后继({day_text})未闭合：{str(error)[:300]}",
                    )
                )

    r03_selected = research_modules & {
        "R03_SECTOR_NATIVE",
        "R03_SECTOR_ROTATION",
        "R03_SECTOR_OVERLAP",
        "R03_SECTOR_LOO",
    }
    if r03_selected:
        from stock_a.application.r03_formal_sector import (
            R03_CONTRACT_VERSION,
            run_r03_formal_sector_for_session,
        )

        all_r03_days = sorted(
            {
                day_text
                for mod in r03_selected
                for day_text in plan.get("module_output_sessions", {}).get(mod, ())
            }
        )
        for day_text in all_r03_days:
            day = date.fromisoformat(day_text)
            day_modules = {
                mod
                for mod in r03_selected
                if day_text in plan.get("module_output_sessions", {}).get(mod, ())
            }
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") in day_modules
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            cap_t = source_capture_id
            cap_t1: int | None = None
            cap_t3: int | None = None
            profile_revision = None
            prof_rev_t1: str | None = None
            prof_rev_t3: str | None = None
            u_ver_t: str | None = None
            u_ver_t1: str | None = None
            u_ver_t3: str | None = None
            resolved_snapshots: dict[str, int] | None = None
            try:
                cap_by_day = plan.get("endpoint_capture_ids_by_session")
                cap_t = (
                    int(cap_by_day[day_text])
                    if isinstance(cap_by_day, Mapping) and day_text in cap_by_day
                    else source_capture_id
                )
                _cal_id_r03, _cal_rev_r03, _off_r03_all = _load_official_sessions(
                    cutoff
                )
                official_r03_days = [s for s in _off_r03_all if s <= cutoff]
                idx_day = (
                    official_r03_days.index(day) if day in official_r03_days else -1
                )
                t1_day = official_r03_days[idx_day - 1] if idx_day >= 1 else None
                t3_day = official_r03_days[idx_day - 3] if idx_day >= 3 else None
                resolved_snapshots, snaps_for_endpoints = (
                    _resolve_r03_session_snapshots_for_execution(
                        plan,
                        day_text=day_text,
                        t1_day=t1_day,
                        t3_day=t3_day,
                        fallback_snapshot_ids=snapshot_ids,
                        fallback_resolver=paired_sector_snapshots,
                    )
                )
                profile_revision = profile_revision_for_session(day, capture_id=cap_t)
                cap_t1 = (
                    int(cap_by_day[t1_day.isoformat()])
                    if isinstance(cap_by_day, Mapping)
                    and t1_day is not None
                    and t1_day.isoformat() in cap_by_day
                    else (
                        None
                        if (
                            t1_day is not None
                            and isinstance(cap_by_day, Mapping)
                            and cap_by_day
                        )
                        else cap_t
                    )
                )
                cap_t3 = (
                    int(cap_by_day[t3_day.isoformat()])
                    if isinstance(cap_by_day, Mapping)
                    and t3_day is not None
                    and t3_day.isoformat() in cap_by_day
                    else (
                        None
                        if (
                            t3_day is not None
                            and isinstance(cap_by_day, Mapping)
                            and cap_by_day
                        )
                        else cap_t
                    )
                )

                def _safe_endpoint_profile_rev(
                    ep_day: date | None, *, ep_cap: int | None
                ) -> str | None:
                    if ep_day is None or ep_cap is None:
                        return None
                    try:
                        return profile_revision_for_session(ep_day, capture_id=ep_cap)
                    except Exception as err:  # noqa: BLE001
                        err_code = extract_error_code(err, "")
                        if err_code in {
                            "SECTOR_PROFILE_SOURCE_NOT_CLOSED",
                            "SECTOR_SEED_SCOPE_MISSING",
                            "STATIC_SEED_NOT_COMPUTED",
                            "STATIC_SEED_SCOPE_INCOMPLETE",
                        }:
                            return None
                        if err_code == "SECTOR_PROFILE_REVISION_AMBIGUOUS":
                            # 区分确实缺 Profile（0条）与多条完整 Profile 真歧义
                            from stock_a.application.pg_price_profiles import (
                                source_symbol_price_profile_snapshots,
                            )

                            cat = source_symbol_price_profile_snapshots(
                                config, max_target_session=ep_day
                            )
                            cands = {
                                (
                                    it.get("history_session_count"),
                                    it.get("history_calendar_id"),
                                    it.get("history_calendar_revision"),
                                    it.get("price_coordinate"),
                                )
                                for it in cat.get("snapshots", ())
                                if it.get("target_session") == ep_day.isoformat()
                                and it.get("price_coordinate") == "FORWARD_ADJUSTED"
                                and it.get("complete") is True
                            }
                            if not cands:
                                return None
                        raise

                prof_rev_t1 = _safe_endpoint_profile_rev(t1_day, ep_cap=cap_t1)
                prof_rev_t3 = _safe_endpoint_profile_rev(t3_day, ep_cap=cap_t3)
                bound_r03_units = []
                for unit in day_units:
                    bu = dict(unit)
                    bu.update(
                        {
                            "source_capture_id": cap_t,
                            "profile_revision": profile_revision,
                            "producer_version": R03_CONTRACT_VERSION,
                            "calendar_revision": plan.get("calendar_revision"),
                            "industry_snapshot_id": (
                                resolved_snapshots.get("INDUSTRY")
                                if isinstance(resolved_snapshots, Mapping)
                                else None
                            ),
                            "concept_snapshot_id": (
                                resolved_snapshots.get("CONCEPT")
                                if isinstance(resolved_snapshots, Mapping)
                                else None
                            ),
                            "overwrite_nulls": True,
                        }
                    )
                    bound_r03_units.append(bu)
                begin_callback(job_id=job_id, units=bound_r03_units)
                r03_res = run_r03_formal_sector_for_session(
                    config,
                    target_session=day,
                    t1_session=t1_day,
                    t3_session=t3_day,
                    source_capture_id=cap_t,
                    source_capture_id_t1=cap_t1,
                    source_capture_id_t3=cap_t3,
                    strict_endpoints=True,
                    snapshot_ids=resolved_snapshots,
                    snapshot_ids_by_session=snaps_for_endpoints,
                    modules=day_modules,
                    allow_revision=True,
                )
                expected_map = r03_res.get("expected_rows")
                if not isinstance(expected_map, Mapping):
                    raise DataJobError(
                        "R03_STAGE_EXPECTED_ROWS_MISSING",
                        f"R03生产({day_text})未返回独立expected_rows声明。",
                    )
                for unit in day_units:
                    mod = unit["stage_code"]
                    if mod not in expected_map:
                        raise DataJobError(
                            "R03_STAGE_EXPECTED_ROWS_MISSING",
                            f"{mod}({day_text})缺少独立expected_rows声明。",
                        )
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=day,
                        research_cutoff=cutoff,
                        source_capture_id=cap_t,
                        sector_snapshot_ids=resolved_snapshots,
                    )
                    if mod == "R03_SECTOR_NATIVE":
                        ins = (
                            int(r03_res["native_pg"]["inserted"])
                            + int(r03_res["native_pg"]["updated"])
                            + int(r03_res["native_pg"].get("deleted", 0))
                        )
                        no_chg = ins == 0 and int(r03_res["native_pg"]["skipped"]) > 0
                    elif mod == "R03_SECTOR_ROTATION":
                        ins = int(
                            r03_res["rotation_pg"].get("board_days_inserted", 0)
                        ) + int(r03_res["rotation_pg"].get("board_days_updated", 0))
                        no_chg = (
                            ins == 0
                            and int(r03_res["rotation_pg"].get("board_days_skipped", 0))
                            > 0
                        )
                    elif mod == "R03_SECTOR_OVERLAP":
                        ins = int(r03_res["overlap_pg"]["clusters_inserted"]) + int(
                            r03_res["overlap_pg"]["clusters_updated"]
                        )
                        no_chg = (
                            ins == 0
                            and int(r03_res["overlap_pg"]["clusters_skipped"]) > 0
                        )
                    else:
                        ins = int(r03_res["loo_written"])
                        no_chg = ins == 0
                    expected_rows = int(expected_map[mod])
                    if actual_rows != expected_rows:
                        raise DataJobError(
                            "R03_STAGE_ROW_COUNT_MISMATCH",
                            f"{mod}({day_text})预期行数{expected_rows}，实际读回{actual_rows}。",
                        )
                    expected_keys_map = r03_res.get("expected_keys") or {}
                    expected_sub_keys_map = r03_res.get("expected_sub_keys") or {}
                    if mod in expected_keys_map:
                        from stock_a.storage.postgres.r03_formal_sector import (
                            verify_r03_partition_keys,
                        )

                        key_check = verify_r03_partition_keys(
                            config,
                            module_code=mod,
                            trade_date=day,
                            expected_keys=set(expected_keys_map[mod]),
                            expected_sub_keys=expected_sub_keys_map.get(mod),
                        )
                        if not key_check.get("matched"):
                            raise DataJobError(
                                "R03_STAGE_KEY_SET_MISMATCH",
                                f"{mod}({day_text})业务键集合与预期不匹配：missing={key_check.get('missing')}, extra={key_check.get('extra')}, sub_missing={key_check.get('sub_missing')}, sub_extra={key_check.get('sub_extra')}。",
                            )
                    progress_callback(
                        job_id=job_id,
                        stage_code=mod,
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=cap_t,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=inserted_count(ins),
                        quality_status="COMPLETE_R03_FORMAL_SECTOR",
                        no_change=no_chg,
                        profile_revision=profile_revision,
                        producer_version=R03_CONTRACT_VERSION,
                        calendar_revision=plan.get("calendar_revision"),
                        sector_snapshot_ids=resolved_snapshots,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                for failed_unit in day_units:
                    mark_units_incomplete(
                        [failed_unit],
                        stage_code=str(failed_unit["stage_code"]),
                        error=error,
                        message_prefix="R03正式板块生产或独立读回未闭合",
                        unit_source_capture_id=cap_t,
                        profile_revision=profile_revision,
                        producer_version=R03_CONTRACT_VERSION,
                        industry_snapshot_id=(
                            resolved_snapshots.get("INDUSTRY")
                            if isinstance(resolved_snapshots, Mapping)
                            else None
                        ),
                        concept_snapshot_id=(
                            resolved_snapshots.get("CONCEPT")
                            if isinstance(resolved_snapshots, Mapping)
                            else None
                        ),
                    )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"R03正式板块({day_text})未闭合：{str(error)[:300]}",
                    )
                )
            finally:
                r03_res = None
                gc.collect()

    if "FOCUS_FORMAL" in research_modules:
        from stock_a.application.source_frozen_rules import (
            SourceFrozenRulesError,
            persist_source_computable_rules_from_saved,
        )

        unavailable_rule_codes = {
            "SOURCE_RULE_D0_SCOPE_NOT_CLOSED",
            "SOURCE_RULE_SOURCE_SCOPE_NOT_CLOSED",
            "SOURCE_RULE_SEED_SCOPE_NOT_CLOSED",
            "SOURCE_RULE_D1_SCOPE_NOT_CLOSED",
            "SOURCE_RULE_CALENDAR_REVISION_MISMATCH",
            "SOURCE_RULE_D1_WINDOW_INVALID",
            "SOURCE_RULE_RPS_SCOPE_NOT_CLOSED",
            "SOURCE_RULE_DIAGNOSTIC_SCOPE_NOT_CLOSED",
        }
        for day_text in plan.get("module_output_sessions", {}).get("FOCUS_FORMAL", ()):
            day = date.fromisoformat(day_text)
            unit = next(
                (
                    item
                    for item in plan.get("stage_units", ())
                    if item.get("stage_code") == "FOCUS_RESEARCH_CONTEXT"
                    and item.get("target_session") == day
                    and item.get("business_table") == "stock.source_rule_evaluations"
                    and item.get("status") == "NOT_STARTED"
                ),
                None,
            )
            if unit is None:
                continue
            begin_callback(job_id=job_id, units=[unit])
            day_cap: int | None = None
            try:
                day_cap = _day_qfq_capture(day_text)
                try:
                    context_snapshot_ids = _day_sector_snapshots(day_text)
                except DataJobError as snap_error:
                    if snap_error.code == "SECTOR_SNAPSHOT_PAIR_UNAVAILABLE":
                        context_snapshot_ids = None
                    else:
                        raise
                profile_revision = profile_revision_for_session(day, capture_id=day_cap)
                _, history_count = _resolve_unique_complete_profile_snapshot(
                    day,
                    fallback_window=int(
                        profile_windows.get(
                            day_text, plan.get("profile_history_session_count") or 1
                        )
                    ),
                    error_code="SECTOR_PROFILE_REVISION_AMBIGUOUS",
                    error_message=f"{day_text}(capture={day_cap})没有唯一完整的Core/Profile与窗口。",
                )
                report = persist_source_computable_rules_from_saved(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_cap,
                    profile_revision=profile_revision,
                    history_session_count=history_count,
                    snapshot_ids=context_snapshot_ids,
                )
                producer_version = report.get("persistence", {}).get("rule_version")
                if report.get("status") not in {"PERSISTED", "IDEMPOTENT"}:
                    raise DataJobError(
                        "SOURCE_RULE_PRODUCER_NOT_PERSISTED",
                        "冻结规则唯一生产者没有确认PG提交。",
                        status=409,
                    )
                expected_rows = int(report["persistence"]["expected_rows"])
                d1_history_count = int(report["d1_history_session_count"])
                calendar_revision = report["calendar_revision"]
                actual_rows = data_job_pg.read_business_table_count(
                    config,
                    business_table=unit["business_table"],
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_cap,
                    profile_history_session_count=history_count,
                    d1_history_session_count=d1_history_count,
                    producer_version=producer_version,
                    calendar_revision=calendar_revision,
                )
                if (
                    type(producer_version) is not str
                    or actual_rows != expected_rows
                    or report.get("source_symbol_count") <= 0
                    or expected_rows != sum(report["rule_scope_counts"].values())
                ):
                    raise DataJobError(
                        "SOURCE_RULE_TYPED_READBACK_MISMATCH",
                        "冻结规则事实独立PG读回未闭合到精确规则子集分母。",
                        status=409,
                    )
                progress_callback(
                    job_id=job_id,
                    stage_code="FOCUS_RESEARCH_CONTEXT",
                    target_session=day,
                    business_table=unit["business_table"],
                    source_capture_id=day_cap,
                    profile_history_session_count=history_count,
                    d1_history_session_count=d1_history_count,
                    expected_rows=expected_rows,
                    inserted_rows=int(
                        report["persistence"].get("inserted_rows", 0) or 0
                    ),
                    quality_status=(
                        f"PARTIAL_RULE_SET_{len(report['supported_rule_ids'])}_OF_9"
                    ),
                    no_change=int(report["persistence"].get("inserted_rows", 0) or 0)
                    == 0,
                    profile_revision=profile_revision,
                    producer_version=producer_version,
                    calendar_revision=calendar_revision,
                    sector_snapshot_ids=context_snapshot_ids,
                    rule_ids=report["supported_rule_ids"],
                )
                resolved_unit_keys.add(unit_key(unit))
            except SourceFrozenRulesError as error:
                if error.code in unavailable_rule_codes:
                    data_job_pg.mark_progress_unavailable(
                        config,
                        job_id=job_id,
                        stage_code="FOCUS_RESEARCH_CONTEXT",
                        target_session=day,
                        business_table=unit["business_table"],
                        status="NOT_COMPUTED",
                        error_code=error.code,
                        error_message=str(error)[:500],
                        source_capture_id=day_cap,
                    )
                    resolved_unit_keys.add(unit_key(unit))
                    continue
                mark_units_incomplete(
                    [unit],
                    stage_code="FOCUS_RESEARCH_CONTEXT",
                    error=error,
                    message_prefix="冻结规则计算或PG写入未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        error.code,
                        f"冻结规则({day_text})未闭合：{str(error)[:300]}",
                    )
                )
            except Exception as error:  # noqa: BLE001 - 冻结规则与其余Focus事实分开报告。
                mark_units_incomplete(
                    [unit],
                    stage_code="FOCUS_RESEARCH_CONTEXT",
                    error=error,
                    message_prefix="冻结规则计算或PG独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"冻结规则({day_text})未闭合：{str(error)[:300]}",
                    )
                )

    if "FOCUS_FORMAL" in research_modules:
        from stock_a.application.source_t0_early_observation import (
            HYPOTHESIS_VERSION,
            SourceT0EarlyObservationError,
            persist_source_t0_early_observations_from_saved,
        )

        for day_text in plan.get("module_output_sessions", {}).get("FOCUS_FORMAL", ()):
            day = date.fromisoformat(day_text)
            unit = next(
                (
                    item
                    for item in plan.get("stage_units", ())
                    if item.get("stage_code") == "FOCUS_RESEARCH_CONTEXT"
                    and item.get("target_session") == day
                    and item.get("business_table")
                    == "stock.source_t0_early_observation_facts"
                    and item.get("status") == "NOT_STARTED"
                ),
                None,
            )
            if unit is None:
                continue
            begin_callback(job_id=job_id, units=[unit])
            try:
                day_cap = _day_qfq_capture(day_text)
                day_snapshots = _day_sector_snapshots(day_text)
                profile_revision = profile_revision_for_session(day, capture_id=day_cap)
                report = persist_source_t0_early_observations_from_saved(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_cap,
                    snapshot_ids=day_snapshots,
                    allow_restatement=(
                        bool(plan.get("allow_revision", False))
                        or plan.get("operation") == "RECOMPUTE"
                        or plan.get("job_type") == "RECOMPUTE"
                    ),
                )
                seed_scope = report.get("seed_scope", {})
                expected_rows = report.get("context_rows_expected")
                zero_verified = bool(report.get("zero_enrollment_verified"))
                if (
                    report.get("status") not in {"PERSISTED", "IDEMPOTENT"}
                    or report.get("target_session") != day_text
                    or report.get("source_capture_id") != day_cap
                    or seed_scope.get("price_coordinate") != "FORWARD_ADJUSTED"
                    or seed_scope.get("research_mode") != "NON_PIT_RETROSPECTIVE"
                    or type(expected_rows) is not int
                    or expected_rows < 0
                    or (expected_rows == 0 and not zero_verified)
                ):
                    raise DataJobError(
                        "T0_EARLY_PRODUCER_SCOPE_INVALID",
                        "T0板内观察没有闭合到精确捕获、QFQ Seed修订和已存登记。",
                        status=409,
                    )
                actual_rows = data_job_pg.read_business_table_count(
                    config,
                    business_table=unit["business_table"],
                    target_session=day,
                    source_capture_id=day_cap,
                    profile_history_session_count=int(
                        seed_scope["history_session_count"]
                    ),
                    producer_version=HYPOTHESIS_VERSION,
                    sector_snapshot_ids=day_snapshots,
                    research_cutoff=cutoff,
                )
                if actual_rows != expected_rows:
                    raise DataJobError(
                        "T0_EARLY_TYPED_READBACK_MISMATCH",
                        "T0板内观察独立PG行数与本次保存的精确快照上下文不一致。",
                        status=409,
                    )
                progress_callback(
                    job_id=job_id,
                    stage_code="FOCUS_RESEARCH_CONTEXT",
                    target_session=day,
                    business_table=unit["business_table"],
                    source_capture_id=day_cap,
                    profile_history_session_count=int(
                        seed_scope["history_session_count"]
                    ),
                    d1_history_session_count=None,
                    expected_rows=expected_rows,
                    inserted_rows=int(
                        report.get("persistence", {}).get("rows_inserted", 0) or 0
                    ),
                    quality_status=(
                        "COMPLETE_QFQ_NON_PIT_T0_CONTEXT_ZERO_ENROLLMENTS"
                        if expected_rows == 0 and zero_verified
                        else "COMPLETE_QFQ_NON_PIT_T0_CONTEXT_READBACK"
                    ),
                    no_change=(
                        int(report.get("persistence", {}).get("rows_inserted", 0) or 0)
                        == 0
                    ),
                    profile_revision=profile_revision,
                    producer_version=HYPOTHESIS_VERSION,
                    calendar_revision=seed_scope["calendar_revision"],
                    sector_snapshot_ids=day_snapshots,
                )
                resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001 - Focus中T0研究维度独立保留状态。
                if getattr(error, "code", None) == "T0_EARLY_NO_STORED_ENROLLMENTS":
                    data_job_pg.mark_progress_unavailable(
                        config,
                        job_id=job_id,
                        stage_code="FOCUS_RESEARCH_CONTEXT",
                        target_session=day,
                        business_table=unit["business_table"],
                        status="NOT_COMPUTED",
                        error_code=str(
                            getattr(error, "code", "T0_EARLY_NO_STORED_ENROLLMENTS")
                        ),
                        error_message=(
                            "目标日没有已存T0登记；保留NOT_COMPUTED，不生成空范围观察。"
                        ),
                        source_capture_id=source_capture_id,
                    )
                    resolved_unit_keys.add(unit_key(unit))
                    continue
                mark_units_incomplete(
                    [unit],
                    stage_code="FOCUS_RESEARCH_CONTEXT",
                    error=error,
                    message_prefix="T0早期观察PG生产或异连接读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"T0早期观察({day_text})未闭合：{str(error)[:300]}",
                    )
                )

    if "D2_LIFECYCLE" in research_modules:
        from stock_a.application.r04_formal_coordinator import (
            run_r04_d2_and_downstream_day,
        )

        d2_prior_failed_day: str | None = None
        for day_text in sorted(
            plan.get("module_output_sessions", {}).get("D2_LIFECYCLE", ())
        ):
            day = date.fromisoformat(day_text)
            day_units = [
                item
                for item in plan.get("stage_units", ())
                if item.get("stage_code") == "D2_LIFECYCLE"
                and item.get("target_session") == day
                and item.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            if d2_prior_failed_day is not None:
                prior_err = RuntimeError(
                    f"前序交易日({d2_prior_failed_day})D2生命周期未完成，阻断后续交易日({day_text})"
                )
                mark_units_incomplete(
                    day_units,
                    stage_code="D2_LIFECYCLE",
                    error=prior_err,
                    message_prefix="D2生命周期与风险排序未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        "D2_PRIOR_SESSION_FAILED",
                        f"D2生命周期与风险排序({day_text})因前序交易日({d2_prior_failed_day})未闭合而阻断",
                    )
                )
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                day_source_capture_id = _day_qfq_capture(day_text)
                d2_report = run_r04_d2_and_downstream_day(
                    config,
                    target_session=day,
                    source_capture_id=day_source_capture_id,
                    research_cutoff=cutoff,
                )
                expected_map = d2_report.get("expected_counts_by_table") or {}
                for unit in day_units:
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=day,
                        research_cutoff=cutoff,
                    )
                    expected_rows = int(
                        expected_map.get(unit["business_table"], actual_rows)
                    )
                    progress_callback(
                        job_id=job_id,
                        stage_code="D2_LIFECYCLE",
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=day_source_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=actual_rows,
                        quality_status="COMPLETE_QFQ_NON_PIT_CAPTURE_READBACK",
                        no_change=False,
                        profile_revision=None,
                        producer_version=None,
                        calendar_revision=str(
                            d2_report.get("calendar_id") or "CN_A_SHARE_OFFICIAL"
                        ),
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                d2_prior_failed_day = day_text
                mark_units_incomplete(
                    day_units,
                    stage_code="D2_LIFECYCLE",
                    error=error,
                    message_prefix="D2生命周期与风险排序未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"D2生命周期与风险排序({day_text})未闭合：{str(error)[:300]}",
                    )
                )

    if "FORWARD_PATH" in research_modules:
        from stock_a.application.batch_prefetch import prefetch_forward_path_histories
        from stock_a.application.source_research_day import (
            persist_source_forward_horizons_from_saved,
        )
        from stock_a.storage.postgres.research_facts import PATH_VERSION

        calendar_data, _, cal_revision, cal_sessions = _load_calendar(cutoff)
        cal_id = str(calendar_data.get("calendar_id") or "CN_A_SHARE_OFFICIAL")
        _fp_pending_days = [
            dt
            for dt in plan.get("module_output_sessions", {}).get("FORWARD_PATH", ())
            if any(
                unit.get("stage_code") == "FORWARD_PATH"
                and unit.get("target_session") == date.fromisoformat(dt)
                and unit.get("status") == "NOT_STARTED"
                for unit in plan.get("stage_units", ())
            )
        ]
        _fp_prefetch = prefetch_forward_path_histories(
            config,
            pending_days=_fp_pending_days,
            cutoff=cutoff,
            cal_sessions=cal_sessions,
            resolve_day_universe_capture_id=_day_universe_capture_id,
        )
        _fp_prefetched_rows = _fp_prefetch["rows_by_symbol"] if _fp_prefetch else None
        _fp_prefetched_sessions = _fp_prefetch["sessions"] if _fp_prefetch else None
        for day_text in plan.get("module_output_sessions", {}).get("FORWARD_PATH", ()):
            day = date.fromisoformat(day_text)
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "FORWARD_PATH"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                idx = cal_sessions.index(day)
                due_horizons = [
                    h
                    for h in (1, 3, 5, 10, 20)
                    if idx + h < len(cal_sessions) and cal_sessions[idx + h] <= cutoff
                ]
                day_cap = _day_qfq_capture(day_text)
                batch_res = persist_source_forward_horizons_from_saved(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_cap,
                    horizons=due_horizons,
                    prefetched_histories=_fp_prefetched_rows,
                    prefetched_history_sessions=_fp_prefetched_sessions,
                )
                total_inserted = int(batch_res.get("inserted_paths", 0) or 0)
                expected_fp_rows = int(batch_res.get("expected_paths", 0) or 0)
                for unit in day_units:
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=day,
                        source_capture_id=day_cap,
                        calendar_revision=cal_revision,
                        research_cutoff=cutoff,
                    )
                    if expected_fp_rows <= 0 or actual_rows < expected_fp_rows:
                        raise DataJobError(
                            "FORWARD_PATH_READBACK_INCOMPLETE",
                            f"Forward路径({day_text})独立读回不完整（实际{actual_rows} < 预期{expected_fp_rows}）。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="FORWARD_PATH",
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=day_cap,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_fp_rows,
                        inserted_rows=total_inserted,
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=total_inserted == 0,
                        producer_version=PATH_VERSION,
                        calendar_revision=cal_revision,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    day_units,
                    stage_code="FORWARD_PATH",
                    error=error,
                    message_prefix="Forward路径生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"Forward路径({day_text})未闭合：{str(error)[:300]}",
                    )
                )
        if _fp_prefetched_rows is not None:
            _fp_prefetched_rows.clear()
        _fp_prefetched_rows = None
        _fp_prefetched_sessions = None
        _fp_prefetch = None
        gc.collect()

    if "COHORT_STATS" in research_modules:
        from stock_a.application.source_cohort_stats import persist_cohort_stats
        from stock_a.storage.postgres.research_facts import RULE_VERSION

        _, _, cal_revision, _ = _load_calendar(cutoff)
        for day_text in plan.get("module_output_sessions", {}).get("COHORT_STATS", ()):
            day = date.fromisoformat(day_text)
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "COHORT_STATS"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                from stock_a.application.source_cohort_stats import _COHORT_RULE_IDS

                day_cap = _day_qfq_capture(day_text)
                res = persist_cohort_stats(
                    config,
                    target=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_cap,
                    expected_rules=_COHORT_RULE_IDS,
                )
                expected_cs_rows = len(_COHORT_RULE_IDS) * 5 * 6
                for unit in day_units:
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=day,
                        source_capture_id=day_cap,
                        calendar_revision=cal_revision,
                        research_cutoff=cutoff,
                    )
                    if (
                        actual_rows < expected_cs_rows
                        or int(res.get("groups", 0)) < expected_cs_rows
                    ):
                        raise DataJobError(
                            "COHORT_STATS_READBACK_MISMATCH",
                            f"Cohort分组统计({day_text})独立读回行数不足（实际{actual_rows} < 预期{expected_cs_rows}）。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="COHORT_STATS",
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=day_cap,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_cs_rows,
                        inserted_rows=int(res.get("groups", 0)),
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=False,
                        producer_version=RULE_VERSION,
                        calendar_revision=cal_revision,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    day_units,
                    stage_code="COHORT_STATS",
                    error=error,
                    message_prefix="Cohort分组统计生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"Cohort分组统计({day_text})未闭合：{str(error)[:300]}",
                    )
                )

    if "FORMAL_FOCUS" in research_modules:
        from stock_a.application.formal_focus import produce_formal_focus_day

        for day_text in plan.get("module_output_sessions", {}).get("FORMAL_FOCUS", ()):
            day = date.fromisoformat(day_text)
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "FORMAL_FOCUS"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                res = produce_formal_focus_day(config, target_session=day)
                if res.get("status") == "NOT_COMPUTED":
                    raise DataJobError(
                        str(res.get("reason_code") or "FORMAL_FOCUS_UPSTREAM_MISSING"),
                        f"正式Focus({day_text})缺少上游D2事实。",
                        status=409,
                    )
                from stock_a.research.state import CONTRACT as D2_CONTRACT
                from stock_a.research.state import Rules as D2Rules

                calendar_data, _, _, _ = _load_calendar(day)
                focus_keyset = data_job_pg.read_formal_focus_expected_keys(
                    config,
                    target_session=day,
                    calendar_id=str(
                        calendar_data.get("calendar_id") or "CN_A_SHARE_OFFICIAL"
                    ),
                    rule_identity=D2Rules(D2_CONTRACT, 2, 10, 3, 3).identity,
                )
                if focus_keyset.get("status") != "AVAILABLE":
                    raise DataJobError(
                        str(
                            focus_keyset.get("reason_code")
                            or "FORMAL_FOCUS_KEYSET_UNAVAILABLE"
                        ),
                        f"正式Focus({day_text})独立D2队列键集合未闭合。",
                        status=409,
                    )
                for unit in day_units:
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=day,
                        source_capture_id=source_capture_id,
                        calendar_revision=cal_revision,
                        research_cutoff=cutoff,
                    )
                    expected_cnt = int(focus_keyset["expected_rows"])
                    if (
                        actual_rows != expected_cnt
                        or int(focus_keyset["actual_rows"]) != expected_cnt
                    ):
                        raise DataJobError(
                            "FORMAL_FOCUS_READBACK_MISMATCH",
                            f"正式Focus({day_text})独立读回行数不一致。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="FORMAL_FOCUS",
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=source_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_cnt,
                        inserted_rows=int(res.get("inserted_rows", 0) or 0),
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=False,
                        producer_version="TRACKING_COHORT_R1",
                        calendar_revision=cal_revision,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    day_units,
                    stage_code="FORMAL_FOCUS",
                    error=error,
                    message_prefix="正式Focus生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"正式Focus({day_text})未闭合：{str(error)[:300]}",
                    )
                )

    if "FORMAL_COHORT" in research_modules:
        from stock_a.application.formal_cohort import produce_formal_cohort_day

        for day_text in plan.get("module_output_sessions", {}).get("FORMAL_COHORT", ()):
            day = date.fromisoformat(day_text)
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if str(unit.get("stage_code", "")).startswith("FORMAL_COHORT:")
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                selected_rules = tuple(
                    sorted({str(unit["formal_cohort_rule_id"]) for unit in day_units})
                )
                evaluations_before_by_rule = {
                    rule_id: data_job_pg.read_business_table_count(
                        config,
                        business_table="stock.formal_cohort_evaluations",
                        target_session=day,
                        research_cutoff=cutoff,
                        rule_ids=(rule_id,),
                    )
                    for rule_id in selected_rules
                }
                subrows_before_by_rule = {
                    rule_id: data_job_pg.read_business_table_count(
                        config,
                        business_table="stock.formal_cohort_event_subrows",
                        target_session=day,
                        research_cutoff=cutoff,
                        rule_ids=(rule_id,),
                    )
                    for rule_id in selected_rules
                }
                observations_before_by_rule = {
                    rule_id: data_job_pg.read_business_table_count(
                        config,
                        business_table="stock.formal_research_observations",
                        target_session=day,
                        research_cutoff=cutoff,
                        rule_ids=(rule_id,),
                        time_lane="H",
                    )
                    for rule_id in selected_rules
                }
                res = produce_formal_cohort_day(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    selected_rules=selected_rules,
                    current_job_id=job_id,
                    max_unconfirmed_invalidation_days=derived_guard_days,
                    confirmed_invalidation_fingerprint=derived_confirmed_fp,
                )
                _absorb_limit_invalidation(res.get("limit_invalidation"))
                cohort_inv_days = sorted(
                    {
                        str(d_iso)
                        for d_iso in (res.get("invalidated_downstream_sessions") or ())
                        if isinstance(d_iso, str)
                        and d_iso
                        and d_iso <= cutoff.isoformat()
                    }
                )
                if cohort_inv_days:
                    cohort_downstream_recompute: dict[str, list[str]] = {}
                    selected_mod_set = set(plan.get("selected_modules") or ()) | set(
                        research_modules
                    )
                    if "FORMAL_BENCHMARK_M5" in selected_mod_set:
                        cohort_downstream_recompute[
                            "stock.formal_forward_benchmarks"
                        ] = cohort_inv_days
                    if "FORMAL_STRUCTURE_EVENTS" in selected_mod_set:
                        cohort_downstream_recompute[
                            "stock.formal_structure_first_events"
                        ] = cohort_inv_days
                    if cohort_downstream_recompute:
                        cohort_dyn_units, _, _ = _apply_dynamic_recompute_units_to_plan(
                            plan,
                            recompute_sessions_by_table=cohort_downstream_recompute,
                            base_modules=base_modules,
                            research_modules=research_modules,
                        )
                        if cohort_dyn_units:
                            data_job_pg.register_dynamic_progress_units(
                                config,
                                job_id=job_id,
                                units=cohort_dyn_units,
                            )
                            for dyn_u in cohort_dyn_units:
                                resolved_unit_keys.discard(unit_key(dyn_u))
                persisted_rules = tuple(
                    sorted(set(res.get("persisted_rule_ids") or ()))
                )
                incomplete_rules = tuple(
                    sorted(set(res.get("incomplete_rule_ids") or ()))
                )
                if (
                    set(persisted_rules) & set(incomplete_rules)
                    or set(persisted_rules) | set(incomplete_rules)
                    != set(selected_rules)
                    or res.get("status")
                    not in {"PERSISTED", "INCOMPLETE", "NOT_COMPUTED"}
                ):
                    raise DataJobError(
                        "FORMAL_COHORT_RULE_RESULT_SCOPE_INVALID",
                        f"正式Cohort({day_text})规则完成范围没有与请求切片精确闭合。",
                        status=409,
                    )
                for unit in day_units:
                    rule_id = str(unit["formal_cohort_rule_id"])
                    if rule_id in persisted_rules:
                        continue
                    reason = str(
                        res.get("reason_code") or "FORMAL_COHORT_RULE_INPUT_INCOMPLETE"
                    )
                    data_job_pg.mark_progress_unavailable(
                        config,
                        job_id=job_id,
                        stage_code=unit["stage_code"],
                        target_session=day,
                        business_table=unit["business_table"],
                        status="NOT_COMPUTED"
                        if res.get("status") == "NOT_COMPUTED"
                        else "INCOMPLETE",
                        error_code=reason,
                        error_message=f"正式Cohort({day_text})规则{rule_id}上游/规则切片不完整。",
                        source_capture_id=source_capture_id,
                        producer_version="TRACKING_COHORT_R1",
                        rule_ids=(rule_id,),
                    )
                    resolved_unit_keys.add(unit_key(unit))
                if incomplete_rules:
                    incomplete_stage_errors.append(
                        (
                            "FORMAL_COHORT_RULE_INPUT_INCOMPLETE",
                            f"正式Cohort({day_text})以下规则未完成：{', '.join(incomplete_rules)}。",
                        )
                    )
                evaluation_keys = (
                    data_job_pg.read_formal_cohort_evaluation_keys(
                        config,
                        target_session=day,
                        research_cutoff=cutoff,
                        rule_ids=persisted_rules,
                    )
                    if persisted_rules
                    else {
                        "status_by_rule": {},
                        "reason_by_rule": {},
                        "expected_rows_by_rule": {},
                    }
                )
                observation_oracle: dict[str, Any] = {
                    "status_by_rule": {},
                    "reason_codes_by_rule": {},
                    "expected_keys_by_rule": {},
                    "actual_keys_by_rule": {},
                    "expected_descriptors_by_rule": {},
                }
                if persisted_rules:
                    from stock_a.research.state import CONTRACT as D2_CONTRACT
                    from stock_a.research.state import Rules as D2Rules
                    from stock_a.storage.postgres.formal_cohort import (
                        read_formal_cohort_observation_manifest,
                    )

                    calendar_data, _, cohort_calendar_revision, official_sessions = (
                        _load_calendar(cutoff)
                    )
                    day_index = (
                        official_sessions.index(day) if day in official_sessions else -1
                    )
                    previous_session = (
                        official_sessions[day_index - 1] if day_index > 0 else None
                    )
                    cal_id = str(
                        calendar_data.get("calendar_id") or "CN_A_SHARE_OFFICIAL"
                    )
                    observation_eval_keys = {
                        rule_id: evaluation_keys.get("expected_keys_by_rule", {}).get(
                            rule_id
                        )
                        if evaluation_keys.get("status_by_rule", {}).get(rule_id)
                        == "AVAILABLE"
                        else None
                        for rule_id in persisted_rules
                    }
                    observation_oracle = read_formal_cohort_observation_manifest(
                        config,
                        target_session=day,
                        research_cutoff=cutoff,
                        rule_ids=persisted_rules,
                        expected_eval_keys_by_rule=observation_eval_keys,
                        calendar_id=cal_id,
                        calendar_revision=cohort_calendar_revision,
                        d2_rule_identity=D2Rules(D2_CONTRACT, 2, 10, 3, 3).identity,
                        previous_session=previous_session,
                        time_lane="H",
                    )
                independent_child_keyset_missing = False
                for unit in day_units:
                    rule_id = str(unit["formal_cohort_rule_id"])
                    if rule_id not in persisted_rules:
                        continue
                    tbl = unit["business_table"]
                    rule_status = evaluation_keys.get("status_by_rule", {}).get(rule_id)
                    if rule_status != "AVAILABLE":
                        data_job_pg.mark_progress_unavailable(
                            config,
                            job_id=job_id,
                            stage_code=unit["stage_code"],
                            target_session=day,
                            business_table=tbl,
                            status="NOT_COMPUTED"
                            if rule_status == "NOT_COMPUTED"
                            else "INCOMPLETE",
                            error_code=str(
                                evaluation_keys.get("reason_by_rule", {}).get(rule_id)
                                or "FORMAL_COHORT_EVALUATION_KEYSET_UNAVAILABLE"
                            ),
                            error_message=(
                                f"正式Cohort({day_text})规则{rule_id}评价键无法由闭合名录/完整TDX目录独立核验。"
                            ),
                            source_capture_id=source_capture_id,
                            producer_version="TRACKING_COHORT_R1",
                            rule_ids=(rule_id,),
                        )
                        resolved_unit_keys.add(unit_key(unit))
                        if tbl != "stock.formal_cohort_evaluations":
                            independent_child_keyset_missing = True
                        continue
                    if tbl == "stock.formal_cohort_event_subrows":
                        d0_subrow_rules = {
                            "STOCK_D0_LAUNCH_CONFIRM",
                            "STOCK_D0_RECOVERY_TURN",
                            "STOCK_D0_STRONG_PULLBACK",
                            "STOCK_D0_TREND_CONTINUE",
                        }
                        if rule_id in d0_subrow_rules:
                            subrow_keys = (
                                data_job_pg.read_formal_cohort_event_subrow_keys(
                                    config,
                                    target_session=day,
                                    research_cutoff=cutoff,
                                    rule_id=rule_id,
                                    calendar_id=cal_id,
                                    expected_evaluation_keys=evaluation_keys[
                                        "expected_keys_by_rule"
                                    ].get(rule_id, ()),
                                )
                            )
                            if subrow_keys.get("status") != "AVAILABLE":
                                data_job_pg.mark_progress_unavailable(
                                    config,
                                    job_id=job_id,
                                    stage_code=unit["stage_code"],
                                    target_session=day,
                                    business_table=tbl,
                                    status=(
                                        "NOT_COMPUTED"
                                        if subrow_keys.get("status") == "NOT_COMPUTED"
                                        else "INCOMPLETE"
                                    ),
                                    error_code=str(
                                        subrow_keys.get("reason_code")
                                        or "FORMAL_COHORT_SUBROW_KEYSET_UNAVAILABLE"
                                    ),
                                    error_message=(
                                        f"正式Cohort({day_text})规则{rule_id}子事件短键无法由D0上游明细独立重建。"
                                    ),
                                    source_capture_id=source_capture_id,
                                    producer_version="TRACKING_COHORT_R1",
                                    rule_ids=(rule_id,),
                                )
                                independent_child_keyset_missing = True
                                resolved_unit_keys.add(unit_key(unit))
                                continue
                            expected_rows = int(subrow_keys["expected_rows"])
                        else:
                            expected_rows = 0
                        actual_rows = data_job_pg.read_business_table_count(
                            config,
                            business_table=tbl,
                            target_session=day,
                            research_cutoff=cutoff,
                            rule_ids=(rule_id,),
                        )
                        if actual_rows != expected_rows:
                            data_job_pg.mark_progress_unavailable(
                                config,
                                job_id=job_id,
                                stage_code=unit["stage_code"],
                                target_session=day,
                                business_table=tbl,
                                status="INCOMPLETE",
                                error_code="FORMAL_COHORT_SUBROW_READBACK_MISMATCH",
                                error_message=(
                                    f"正式Cohort({day_text})规则{rule_id}子事件PG读回与独立上游键集不一致。"
                                ),
                                source_capture_id=source_capture_id,
                                producer_version="TRACKING_COHORT_R1",
                                rule_ids=(rule_id,),
                            )
                            independent_child_keyset_missing = True
                            resolved_unit_keys.add(unit_key(unit))
                            continue
                        progress_callback(
                            job_id=job_id,
                            stage_code=unit["stage_code"],
                            target_session=day,
                            business_table=tbl,
                            source_capture_id=source_capture_id,
                            profile_history_session_count=None,
                            d1_history_session_count=None,
                            expected_rows=expected_rows,
                            inserted_rows=max(
                                0, actual_rows - subrows_before_by_rule[rule_id]
                            ),
                            quality_status="COMPLETE_D0_UPSTREAM_SUBROW_KEYSET_READBACK",
                            no_change=actual_rows == subrows_before_by_rule[rule_id],
                            producer_version="TRACKING_COHORT_R1",
                            calendar_revision=cal_revision,
                            rule_ids=(rule_id,),
                        )
                        resolved_unit_keys.add(unit_key(unit))
                        continue
                    if tbl == "stock.formal_research_observations":
                        observation_status = observation_oracle.get(
                            "status_by_rule", {}
                        ).get(rule_id)
                        if observation_status != "AVAILABLE":
                            reason_codes = observation_oracle.get(
                                "reason_codes_by_rule", {}
                            ).get(rule_id, ())
                            data_job_pg.mark_progress_unavailable(
                                config,
                                job_id=job_id,
                                stage_code=unit["stage_code"],
                                target_session=day,
                                business_table=tbl,
                                status=(
                                    "NOT_COMPUTED"
                                    if observation_status == "NOT_COMPUTED"
                                    else "INCOMPLETE"
                                ),
                                error_code=str(
                                    next(
                                        iter(reason_codes),
                                        "FORMAL_COHORT_OBSERVATION_KEYSET_NOT_CLOSED",
                                    )
                                ),
                                error_message=(
                                    f"正式Cohort({day_text})规则{rule_id}观察短键或parent关系无法由独立typed上游闭合。"
                                ),
                                source_capture_id=source_capture_id,
                                producer_version="TRACKING_COHORT_R1|LANE_H",
                                rule_ids=(rule_id,),
                            )
                            independent_child_keyset_missing = True
                            resolved_unit_keys.add(unit_key(unit))
                            continue
                        expected_keys = tuple(
                            observation_oracle.get("expected_keys_by_rule", {}).get(
                                rule_id, ()
                            )
                        )
                        actual_keys = tuple(
                            observation_oracle.get("actual_keys_by_rule", {}).get(
                                rule_id, ()
                            )
                        )
                        if set(expected_keys) != set(actual_keys):
                            data_job_pg.mark_progress_unavailable(
                                config,
                                job_id=job_id,
                                stage_code=unit["stage_code"],
                                target_session=day,
                                business_table=tbl,
                                status="INCOMPLETE",
                                error_code="FORMAL_COHORT_OBSERVATION_KEYSET_READBACK_MISMATCH",
                                error_message=(
                                    f"正式Cohort({day_text})规则{rule_id}观察键集合跨事务读回不一致。"
                                ),
                                source_capture_id=source_capture_id,
                                producer_version="TRACKING_COHORT_R1|LANE_H",
                                rule_ids=(rule_id,),
                            )
                            independent_child_keyset_missing = True
                            resolved_unit_keys.add(unit_key(unit))
                            continue
                        observation_rows = len(actual_keys)
                        progress_callback(
                            job_id=job_id,
                            stage_code=unit["stage_code"],
                            target_session=day,
                            business_table=tbl,
                            source_capture_id=source_capture_id,
                            profile_history_session_count=None,
                            d1_history_session_count=None,
                            expected_rows=len(expected_keys),
                            inserted_rows=max(
                                0,
                                observation_rows - observations_before_by_rule[rule_id],
                            ),
                            quality_status="COMPLETE_TYPED_OBSERVATION_KEY_PARENT_READBACK",
                            no_change=False,
                            producer_version="TRACKING_COHORT_R1|LANE_H",
                            calendar_revision=cohort_calendar_revision,
                            rule_ids=(rule_id,),
                            time_lane="H",
                        )
                        resolved_unit_keys.add(unit_key(unit))
                        continue
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=tbl,
                        target_session=day,
                        source_capture_id=source_capture_id,
                        calendar_revision=cal_revision,
                        research_cutoff=cutoff,
                        rule_ids=(rule_id,),
                    )
                    expected_rows = int(
                        evaluation_keys["expected_rows_by_rule"].get(rule_id, -1)
                    )
                    if expected_rows < 0 or actual_rows != expected_rows:
                        raise DataJobError(
                            "FORMAL_COHORT_EVALUATION_READBACK_MISMATCH",
                            f"正式Cohort({day_text})规则{rule_id}评价键集合未闭合。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code=unit["stage_code"],
                        target_session=day,
                        business_table=tbl,
                        source_capture_id=source_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=max(
                            0,
                            expected_rows - evaluations_before_by_rule[rule_id],
                        ),
                        quality_status="COMPLETE_UPSTREAM_KEYSET_CROSS_TRANSACTION_READBACK",
                        no_change=False,
                        producer_version="TRACKING_COHORT_R1",
                        calendar_revision=cal_revision,
                        rule_ids=(rule_id,),
                    )
                    resolved_unit_keys.add(unit_key(unit))
                if independent_child_keyset_missing:
                    incomplete_stage_errors.append(
                        (
                            "FORMAL_COHORT_EXPECTED_KEYSET_UNAVAILABLE",
                            f"正式Cohort({day_text})子行与观察的独立短键预期不可用，进度保持NOT_COMPUTED。",
                        )
                    )
            except LargeInvalidationConfirmationRequiredError as guard_err:
                mark_units_incomplete(
                    day_units,
                    stage_code=None,
                    error=guard_err,
                    message_prefix="正式Cohort触发大范围历史清空安全熔断保护",
                )
                raise DataJobError(
                    "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                    str(guard_err),
                    status=409,
                ) from guard_err
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    day_units,
                    stage_code=None,
                    error=error,
                    message_prefix="正式Cohort生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"正式Cohort({day_text})未闭合：{str(error)[:300]}",
                    )
                )

    if "FORMAL_BENCHMARK_M5" in research_modules:
        from stock_a.application.formal_benchmark_m5 import (
            produce_formal_benchmarks_and_m5_for_t0,
        )

        for day_text in plan.get("module_output_sessions", {}).get(
            "FORMAL_BENCHMARK_M5", ()
        ):
            day = date.fromisoformat(day_text)
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "FORMAL_BENCHMARK_M5"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                res = produce_formal_benchmarks_and_m5_for_t0(
                    config,
                    t0_session=day,
                    research_cutoff=cutoff,
                    current_job_id=job_id,
                    max_unconfirmed_invalidation_days=derived_guard_days,
                    confirmed_invalidation_fingerprint=derived_confirmed_fp,
                )
                _calendar_id, _calendar_revision, official_sessions = (
                    _load_official_sessions(cutoff)
                )
                maturity = data_job_pg.read_formal_maturation_work_scope(
                    config,
                    cutoff=cutoff,
                    official_sessions=tuple(
                        session for session in official_sessions if session <= cutoff
                    ),
                    target_sessions=(day,),
                    include_all_prior_t0=False,
                )
                maturity_day = maturity.get("by_session", {}).get(day_text, {})
                if (
                    maturity.get("status") != "AVAILABLE"
                    or maturity_day.get("formal_benchmark_m5_complete") is not True
                ):
                    raise DataJobError(
                        "FORMAL_BENCHMARK_M5_KEYSET_INCOMPLETE",
                        "正式基准与M5未通过独立T0观察、官方期限和短业务键集合核验。",
                        status=409,
                    )
                expected_by_tbl = maturity_day["formal_benchmark_m5_expected_rows"]
                inserted_by_tbl = {
                    "stock.formal_forward_benchmark_members": int(
                        res.get("members_frozen", 0) or 0
                    ),
                    "stock.formal_forward_target_outcomes": int(
                        res.get("target_outcomes_inserted", 0) or 0
                    ),
                    "stock.formal_forward_benchmarks": int(
                        res.get("benchmarks_inserted", 0) or 0
                    ),
                    "stock.formal_m5_matched_controls": int(
                        res.get("controls_inserted", 0) or 0
                    ),
                    "stock.formal_m5_control_outcomes": int(
                        res.get("outcomes_inserted", 0) or 0
                    ),
                }
                for unit in day_units:
                    tbl = unit["business_table"]
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=tbl,
                        target_session=day,
                        source_capture_id=source_capture_id,
                        calendar_revision=cal_revision,
                        research_cutoff=cutoff,
                    )
                    exp_cnt = int(expected_by_tbl.get(tbl, -1))
                    if exp_cnt < 0 or actual_rows != exp_cnt:
                        raise DataJobError(
                            "FORMAL_BENCHMARK_M5_READBACK_MISMATCH",
                            f"正式基准与M5({day_text})表{tbl}独立读回行数不足。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="FORMAL_BENCHMARK_M5",
                        target_session=day,
                        business_table=tbl,
                        source_capture_id=source_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=exp_cnt,
                        inserted_rows=inserted_by_tbl[tbl],
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=False,
                        producer_version="FORWARD_COMPARISON_R1",
                        calendar_revision=cal_revision,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except LargeInvalidationConfirmationRequiredError as guard_err:
                mark_units_incomplete(
                    day_units,
                    stage_code="FORMAL_BENCHMARK_M5",
                    error=guard_err,
                    message_prefix="正式基准与M5触发大范围历史清空安全熔断保护",
                )
                raise DataJobError(
                    "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                    str(guard_err),
                    status=409,
                ) from guard_err
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    day_units,
                    stage_code="FORMAL_BENCHMARK_M5",
                    error=error,
                    message_prefix="正式基准与M5生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"正式基准与M5({day_text})未闭合：{str(error)[:300]}",
                    )
                )

            else:
                # P03/P05：仅消费 M5 真实失效与本次实际写入行业基准的到期日，
                # 绝不向 DAY/refresh_tracking 塞入期限日，也不另起第二套直接写期限分支。
                _absorb_limit_invalidation(res.get("limit_invalidation"))
                for due_iso in res.get("industry_benchmark_due_sessions") or ():
                    try:
                        due_d = date.fromisoformat(str(due_iso))
                    except ValueError:
                        continue
                    if due_d <= cutoff and due_d in session_set_cal:
                        post_limit_m5_due_check_days.add(due_d)

    if "FORMAL_STRUCTURE_EVENTS" in research_modules:
        from stock_a.application.formal_structure_events import (
            produce_formal_structure_first_events_for_t0,
        )

        for day_text in plan.get("module_output_sessions", {}).get(
            "FORMAL_STRUCTURE_EVENTS", ()
        ):
            day = date.fromisoformat(day_text)
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "FORMAL_STRUCTURE_EVENTS"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                res = produce_formal_structure_first_events_for_t0(
                    config,
                    t0_session=day,
                    research_cutoff=cutoff,
                )
                if res.get("status") == "NOT_DUE":
                    for unit in day_units:
                        data_job_pg.mark_progress_unavailable(
                            config,
                            job_id=job_id,
                            stage_code="FORMAL_STRUCTURE_EVENTS",
                            target_session=day,
                            business_table=unit["business_table"],
                            status="NOT_DUE",
                            error_code="FORMAL_STRUCTURE_EVENTS_NOT_DUE",
                            error_message="截止日内没有到期的官方结构观察期限。",
                            source_capture_id=source_capture_id,
                            producer_version="FORWARD_COMPARISON_R1",
                        )
                        resolved_unit_keys.add(unit_key(unit))
                    continue
                _calendar_id, _calendar_revision, official_sessions = (
                    _load_official_sessions(cutoff)
                )
                maturity = data_job_pg.read_formal_maturation_work_scope(
                    config,
                    cutoff=cutoff,
                    official_sessions=tuple(
                        session for session in official_sessions if session <= cutoff
                    ),
                    target_sessions=(day,),
                    include_all_prior_t0=False,
                )
                maturity_day = maturity.get("by_session", {}).get(day_text, {})
                if (
                    maturity.get("status") != "AVAILABLE"
                    or maturity_day.get("formal_structure_events_complete") is not True
                ):
                    raise DataJobError(
                        "FORMAL_STRUCTURE_EVENTS_KEYSET_INCOMPLETE",
                        "原T0结构首事件未通过独立观察ID×官方到期期限键集合核验。",
                        status=409,
                    )
                exp_cnt = int(
                    maturity_day["formal_structure_events_expected_rows"][
                        "stock.formal_structure_first_events"
                    ]
                )
                for unit in day_units:
                    tbl = unit["business_table"]
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=tbl,
                        target_session=day,
                        source_capture_id=source_capture_id,
                        calendar_revision=cal_revision,
                        research_cutoff=cutoff,
                    )
                    if actual_rows != exp_cnt:
                        raise DataJobError(
                            "FORMAL_STRUCTURE_EVENTS_READBACK_MISMATCH",
                            f"原T0结构首事件({day_text})独立读回行数不足。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="FORMAL_STRUCTURE_EVENTS",
                        target_session=day,
                        business_table=tbl,
                        source_capture_id=source_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=exp_cnt,
                        inserted_rows=int(res.get("inserted_rows", 0) or 0),
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=False,
                        producer_version="FORWARD_COMPARISON_R1",
                        calendar_revision=cal_revision,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    day_units,
                    stage_code="FORMAL_STRUCTURE_EVENTS",
                    error=error,
                    message_prefix="原T0结构首事件生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"原T0结构首事件({day_text})未闭合：{str(error)[:300]}",
                    )
                )

    if "FEP_BASELINE" in research_modules:
        from stock_a.application.fep_baseline import produce_fep_baseline
        from stock_a.storage.postgres.research_facts import RULE_VERSION
        from stock_a.storage.postgres import source_raw as _sr_fep_exec

        _, _, cal_revision, _ = _load_calendar(cutoff)
        fep_days_cfg = plan.get("module_output_sessions", {}).get("FEP_BASELINE", ())
        fep_target_sessions = (
            tuple(date.fromisoformat(d) for d in fep_days_cfg) if fep_days_cfg else None
        )
        fep_rule_ids = (
            "LAUNCH_CONFIRM",
            "RECOVERY_TURN",
            "s1",
            "s2",
            "seed",
        )
        fep_horizons = (1, 3, 5)
        fep_units = [
            unit
            for unit in plan.get("stage_units", ())
            if unit.get("stage_code") == "FEP_BASELINE"
            and unit.get("status") == "NOT_STARTED"
        ]
        if fep_units:
            begin_callback(job_id=job_id, units=fep_units)
            try:
                res = produce_fep_baseline(
                    config,
                    research_cutoff=cutoff,
                    source_capture_id=None,
                    # 仅使用已闭合到完整来源总体的现役规则键；对象级诊断不混入Cohort/FEP分母。
                    rule_ids=fep_rule_ids,
                    horizons=fep_horizons,
                    target_sessions=fep_target_sessions,
                )
                if res.get("status") == "NOT_COMPUTED":
                    raise DataJobError(
                        "FEP_BASELINE_UPSTREAM_NOT_COMPUTED",
                        "选定输出日期范围内缺少已保存的来源规则事实，无法生产FEP条件基线。",
                        status=409,
                    )
                write_result = res.get("write", {})
                inserted_rows = (
                    int(write_result.get("inserted_row_count", 0) or 0)
                    if isinstance(write_result, Mapping)
                    else 0
                )
                restated_rows = (
                    int(write_result.get("restated_row_count", 0) or 0)
                    if isinstance(write_result, Mapping)
                    else 0
                )
                verified_rows = (
                    write_result.get("verified_row_count")
                    if isinstance(write_result, Mapping)
                    else None
                )
                # A2: 统一复用独立只读范围完整性核验，禁止仅以 actual_rows >= verified_rows 判定完成。
                from stock_a.storage.postgres.fep_baseline import (
                    inspect_fep_baseline_scope_completeness,
                )

                readback_sessions = (
                    fep_target_sessions
                    if fep_target_sessions
                    else tuple(
                        date.fromisoformat(d)
                        for d in res.get("requested_target_sessions", ())
                    )
                )
                scope_check = inspect_fep_baseline_scope_completeness(
                    config,
                    research_cutoff=cutoff,
                    target_sessions=readback_sessions,
                    rule_ids=fep_rule_ids,
                    horizons=fep_horizons,
                )
                actual_rows = int(scope_check.get("existing_row_count", 0) or 0)
                if not res.get("request_scope_complete", True) or not scope_check.get(
                    "is_complete", False
                ):
                    missing_ctx = res.get("missing_contexts") or scope_check.get(
                        "missing_upstream_contexts", []
                    )
                    missing_t0 = scope_check.get("missing_t0_scopes", [])
                    missing_eq = scope_check.get("missing_equal_date_scopes", [])
                    detail_parts = []
                    if missing_ctx:
                        detail_parts.append(f"缺失上游上下文{len(missing_ctx)}项")
                    if missing_t0:
                        detail_parts.append(f"缺失T0统计范围{len(missing_t0)}项")
                    if missing_eq:
                        detail_parts.append(f"缺失区间汇总{len(missing_eq)}项")
                    if scope_check.get("reason_codes"):
                        detail_parts.append(
                            "原因=" + ",".join(scope_check["reason_codes"])
                        )
                    raise DataJobError(
                        "FEP_BASELINE_SCOPE_INCOMPLETE",
                        "FEP条件基线已保存合法部分结果，但完整请求范围未闭合："
                        + ("；".join(detail_parts) if detail_parts else "存在缺失范围"),
                        status=409,
                    )
                for unit in fep_units:
                    if actual_rows <= 0:
                        raise DataJobError(
                            "FEP_BASELINE_READBACK_EMPTY",
                            "FEP条件基线独立读回为空。",
                            status=409,
                        )
                    if type(verified_rows) is int and actual_rows < verified_rows:
                        raise DataJobError(
                            "FEP_BASELINE_READBACK_MISMATCH",
                            f"FEP条件基线独立读回({actual_rows})少于事务内核验({verified_rows})。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="FEP_BASELINE",
                        target_session=unit["target_session"],
                        business_table=unit["business_table"],
                        source_capture_id=source_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=actual_rows,
                        inserted_rows=inserted_rows + restated_rows,
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=(inserted_rows == 0 and restated_rows == 0),
                        producer_version=RULE_VERSION,
                        calendar_revision=cal_revision,
                        followup_target_sessions=readback_sessions,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    fep_units,
                    stage_code="FEP_BASELINE",
                    error=error,
                    message_prefix="FEP条件基线生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"FEP条件基线未闭合：{str(error)[:300]}",
                    )
                )

    if "OBSERVATION_SEGMENTS" in research_modules:
        from stock_a.application.source_observation_segments import (
            produce_source_observation_segments,
        )
        from stock_a.storage.postgres.research_facts import RULE_VERSION

        _, _, cal_revision, _ = _load_calendar(cutoff)
        seg_units = [
            unit
            for unit in plan.get("stage_units", ())
            if unit.get("stage_code") == "OBSERVATION_SEGMENTS"
            and unit.get("status") == "NOT_STARTED"
        ]
        if seg_units:
            begin_callback(job_id=job_id, units=seg_units)
            try:
                res = produce_source_observation_segments(
                    config,
                    research_cutoff=cutoff,
                    source_capture_id=source_capture_id,
                    rule_ids=plan.get("observation_rule_ids"),
                    target_sessions=tuple(
                        date.fromisoformat(day)
                        for day in plan.get("module_output_sessions", {}).get(
                            "OBSERVATION_SEGMENTS", ()
                        )
                    ),
                    replace_known_incomplete_successors=bool(
                        plan.get(
                            "replace_known_incomplete_observation_successors", False
                        )
                        or plan.get("operation")
                        in {"FILL_MISSING", "RECOMPUTE", "CLEAR_AND_REGENERATE"}
                    ),
                    cross_capture=True,
                    allow_revision=bool(
                        plan.get("allow_revision", False)
                        or plan.get("operation")
                        in {"FILL_MISSING", "RECOMPUTE", "CLEAR_AND_REGENERATE"}
                    ),
                )
                for unit in seg_units:
                    target_key = unit["target_session"].isoformat()
                    expected_rows = int(
                        res.get("target_session_counts", {}).get(target_key, 0)
                    )
                    inserted_rows = int(
                        res.get("target_session_inserted_counts", {}).get(target_key, 0)
                    )
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=unit["target_session"],
                        source_capture_id=source_capture_id,
                        calendar_revision=cal_revision,
                        producer_version=RULE_VERSION,
                        research_cutoff=cutoff,
                        rule_ids=plan.get("observation_rule_ids"),
                    )
                    if actual_rows != expected_rows:
                        raise DataJobError(
                            "OBSERVATION_SEGMENTS_READBACK_MISMATCH",
                            "观察持续分段独立读回行数"
                            f"({actual_rows})与本次目标键预期({expected_rows})不一致。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="OBSERVATION_SEGMENTS",
                        target_session=unit["target_session"],
                        business_table=unit["business_table"],
                        source_capture_id=source_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=inserted_rows,
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=(
                            inserted_rows == 0
                            and int(res.get("repaired_incomplete_successor_count", 0))
                            == 0
                            and int(res.get("corrected_deleted_count", 0)) == 0
                        ),
                        producer_version=RULE_VERSION,
                        calendar_revision=cal_revision,
                        rule_ids=plan.get("observation_rule_ids"),
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    seg_units,
                    stage_code="OBSERVATION_SEGMENTS",
                    error=error,
                    message_prefix="观察持续分段生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        extract_error_code(error),
                        f"观察持续分段未闭合：{str(error)[:300]}",
                    )
                )

    if "RPS_PULSE_GROUPS" in research_modules:
        from stock_a.application.source_rps_pulse_groups import (
            persist_source_rps_pulse_t0_groups_from_saved,
        )
        from stock_a.storage.postgres.source_rps_pulse_groups import (
            _CALCULATION_VERSION as RPS_PULSE_CALC_VERSION,
        )

        _, _, cal_revision, official_sessions = _load_calendar(cutoff)
        official_pos = {d: i for i, d in enumerate(official_sessions)}
        ep_caps_map = plan.get("endpoint_capture_ids_by_session")
        rps_units = [
            unit
            for unit in plan.get("stage_units", ())
            if unit.get("stage_code") == "RPS_PULSE_GROUPS"
            and unit.get("status") == "NOT_STARTED"
        ]
        if rps_units:
            for unit in rps_units:
                begin_callback(job_id=job_id, units=[unit])
                day = unit["target_session"]
                day_text = day.isoformat()
                day_cap = _day_qfq_capture(day_text)
                prev_day = (
                    official_sessions[official_pos[day] - 1]
                    if day in official_pos and official_pos[day] > 0
                    else None
                )
                prev_cap = (
                    int(ep_caps_map[prev_day.isoformat()])
                    if prev_day is not None
                    and isinstance(ep_caps_map, Mapping)
                    and prev_day.isoformat() in ep_caps_map
                    else None
                )
                try:
                    res = persist_source_rps_pulse_t0_groups_from_saved(
                        config,
                        target_session=day,
                        research_cutoff=cutoff,
                        source_capture_id=day_cap,
                        previous_source_capture_id=prev_cap,
                    )
                    res_status = str(res.get("status") or "")
                    if res_status not in {"PERSISTED", "LEGITIMATE_ZERO"}:
                        raise DataJobError(
                            str(
                                res.get("reason_code")
                                or "RPS_PULSE_GROUPS_UPSTREAM_INCOMPLETE"
                            ),
                            f"RPS×PULSE关系事实({day})上游输入未完成({res_status})，禁止按零行登记完成。",
                            status=409,
                        )
                    expected_rows = int(res.get("rows_expected", 0))
                    inserted_rows = int(res.get("rows_inserted_or_updated", 0))
                    deleted_stale = int(res.get("deleted_stale_rows", 0))
                    if res_status == "LEGITIMATE_ZERO" and expected_rows != 0:
                        raise DataJobError(
                            "RPS_PULSE_GROUPS_LEGITIMATE_ZERO_INVALID",
                            f"RPS×PULSE合法零结果({day})预期行数不为0。",
                            status=409,
                        )
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=day,
                        source_capture_id=day_cap,
                        calendar_revision=cal_revision,
                        producer_version=RPS_PULSE_CALC_VERSION,
                        research_cutoff=cutoff,
                    )
                    if actual_rows != expected_rows:
                        raise DataJobError(
                            "RPS_PULSE_GROUPS_READBACK_MISMATCH",
                            f"RPS×PULSE关系事实({day})独立读回行数({actual_rows})与预期({expected_rows})不一致。",
                            status=409,
                        )
                    quality_status = (
                        "COMPLETE_RPS_PULSE_LEGITIMATE_ZERO"
                        if res_status == "LEGITIMATE_ZERO"
                        else "COMPLETE_RPS_PULSE_CROSS_TRANSACTION_READBACK"
                    )
                    progress_callback(
                        job_id=job_id,
                        stage_code="RPS_PULSE_GROUPS",
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=day_cap,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=inserted_rows,
                        quality_status=quality_status,
                        no_change=(
                            res_status == "PERSISTED"
                            and inserted_rows == 0
                            and deleted_stale == 0
                        ),
                        producer_version=RPS_PULSE_CALC_VERSION,
                        calendar_revision=cal_revision,
                    )
                    resolved_unit_keys.add(unit_key(unit))
                except Exception as error:  # noqa: BLE001
                    mark_units_incomplete(
                        [unit],
                        stage_code="RPS_PULSE_GROUPS",
                        error=error,
                        message_prefix=f"RPS×PULSE关系事实({day})未闭合",
                    )
                    incomplete_stage_errors.append(
                        (
                            extract_error_code(error),
                            f"RPS×PULSE关系事实({day})未闭合：{str(error)[:300]}",
                        )
                    )

    if finish_limit_tracking is not None:
        finish_limit_tracking()
    pending_units = []
    for unit in plan.get("stage_units", ()):
        if (
            unit.get("status") not in {"NOT_STARTED", "RUNNING"}
            or unit_key(unit) in resolved_unit_keys
            or unit.get("stage_code")
            in {
                "SOURCE_BAOSTOCK_PRICES",
                "SOURCE_BAOSTOCK_UNIVERSE",
                "SOURCE_BAOSTOCK_MARKET_INDICES",
                "SOURCE_SECTOR_MEMBERS",
                "CORE_PROFILE",
            }
        ):
            continue
        stored = data_job_pg.read_progress_unit(
            config,
            job_id=job_id,
            stage_code=unit["stage_code"],
            target_session=unit["target_session"],
            business_table=unit["business_table"],
        )
        if (
            isinstance(stored, Mapping)
            and stored.get("status") in complete_progress_statuses
        ):
            resolved_unit_keys.add(unit_key(unit))
            continue
        pending_units.append(unit)
    if pending_units:
        for unit in pending_units:
            data_job_pg.mark_progress_unavailable(
                config,
                job_id=job_id,
                stage_code=unit["stage_code"],
                target_session=unit["target_session"],
                business_table=unit["business_table"],
                status="INCOMPLETE",
                error_code="DATA_JOB_STAGE_NOT_RESOLVED",
                error_message="本任务的现役处理器未闭合该事实单元；保留INCOMPLETE状态。",
                source_capture_id=source_capture_id,
            )
        raise DataJobError(
            "DATA_JOB_STAGE_NOT_RESOLVED",
            "本任务结束时仍有派生事实单元未完成或未读回。",
            status=409,
        )
    if incomplete_stage_errors:
        code, message = incomplete_stage_errors[0]
        raise DataJobError(
            code,
            message,
            status=409,
        )


__all__ = [
    "DataJobCoordinator",
    "DataJobError",
    "build_data_job_plan",
    "recent_official_sessions",
    "select_session_windows",
]
