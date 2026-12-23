"""板块跨日PULSE typed事实的PG原子写入与只读批量读取。"""

from __future__ import annotations

from datetime import date
from decimal import Decimal, ROUND_HALF_UP, localcontext
from fractions import Fraction
import time
from typing import Any, Mapping, Sequence

from stock_a.storage.postgres import source_raw
from stock_a.storage.postgres.research_day_facts import _row_matches

_TABLE = "source_sector_cross_period_pulse_facts"
_ALGORITHM = "SOURCE_CROSS_PERIOD_PULSE_R1"
_KINDS = ("INDUSTRY", "CONCEPT")
_COLUMNS = (
    "target_session",
    "source_capture_id",
    "catalog_id",
    "board_kind",
    "board_native_id",
    "board_name",
    "algorithm_contract",
    "prior_ret5_session",
    "prior_breadth_session",
    "source_pool_count",
    "snapshot_board_count",
    "snapshot_source_quality",
    "member_count",
    "mapped_count",
    "unmapped_count",
    "target_quote_count",
    "prior_ret5_quote_count",
    "prior_breadth_quote_count",
    "ret5_target_numerator",
    "ret5_target_denominator",
    "ret5_prior_numerator",
    "ret5_prior_denominator",
    "ret5_target_percentile_numerator",
    "ret5_target_percentile_denominator",
    "ret5_prior_percentile_numerator",
    "ret5_prior_percentile_denominator",
    "dq5_pp_numerator",
    "dq5_pp_denominator",
    "ret5_common_count",
    "ret5_denominator",
    "ret5_target_known_count",
    "ret5_prior_known_count",
    "ret5_target_peer_count",
    "ret5_prior_peer_count",
    "ret5_reason_codes",
    "breadth_target_numerator",
    "breadth_target_denominator",
    "breadth_prior_numerator",
    "breadth_prior_denominator",
    "breadth_delta1_numerator",
    "breadth_delta1_denominator",
    "breadth_common_count",
    "breadth_denominator",
    "breadth_target_known_count",
    "breadth_prior_known_count",
    "breadth_reason_codes",
    "pulse_state",
    "pulse_reason_codes",
    "calculation_status",
    "research_mode",
    "membership_mode",
    "price_coordinate",
    "source_time_quality",
    "source_clock_role",
    "source_available_at",
    "formal_rotation_state",
)
_KEY = ("target_session", "catalog_id")


def _upsert_rows(
    cursor: Any,
    table: str,
    columns: Sequence[str],
    key: Sequence[str],
    rows: Sequence[Sequence[Any]],
) -> int:
    if not rows:
        return 0
    placeholders = ", ".join(["%s"] * len(columns))
    update_columns = [col for col in columns if col not in key]
    update_clause = ", ".join(f"{col}=EXCLUDED.{col}" for col in update_columns)
    sql = (
        f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders}) "
        f"ON CONFLICT ({', '.join(key)}) DO UPDATE SET {update_clause}"
    )
    cursor.executemany(sql, rows)
    return len(rows)


class SectorPulsePgError(ValueError):
    """板块脉冲事实的稳定PG读写错误。"""

    def __init__(self, code: str, message: str):
        self.code = code
        self.preserve_transaction_error = True
        super().__init__(message)


def _parts(value: Any) -> tuple[int | None, int | None]:
    if value is None:
        return None, None
    fraction = value if isinstance(value, Fraction) else Fraction(str(value))
    return fraction.numerator, fraction.denominator


def _codes(values: Any) -> list[str]:
    if not isinstance(values, (list, tuple)):
        return []
    return sorted({item for item in values if isinstance(item, str) and item})


def _unknown_reasons(
    metric: Mapping[str, Any],
    endpoints: Mapping[str, Any],
    *,
    comparison_endpoint: str,
    label: str,
) -> list[str]:
    if metric.get("delta") is not None:
        return []
    denominator = int(metric.get("denominator") or 0)
    common_count = int(metric.get("common_count") or 0)
    reasons: set[str] = set()
    if denominator < 5:
        reasons.add("BOARD_MEMBER_COUNT_BELOW_FIVE")
    if common_count < 5:
        reasons.add("COMMON_MEMBER_COUNT_BELOW_FIVE")
    if denominator > 0 and 5 * common_count < 4 * denominator:
        reasons.add("COMMON_MEMBER_COVERAGE_BELOW_80_PERCENT")
    for endpoint_name, endpoint_label in (
        ("target", "TARGET"),
        (comparison_endpoint, "COMPARISON"),
    ):
        endpoint = endpoints.get(endpoint_name, {})
        quote_count = int(endpoint.get("actual_quote_count") or 0)
        if quote_count < 5:
            reasons.add(f"{endpoint_label}_QUOTE_COUNT_BELOW_FIVE")
        if denominator > 0 and 5 * quote_count < 4 * denominator:
            reasons.add(f"{endpoint_label}_QUOTE_COVERAGE_BELOW_80_PERCENT")
    if metric.get("target") is None:
        reasons.add(f"{label}_TARGET_VALUE_UNKNOWN")
    if metric.get("prior") is None:
        reasons.add(f"{label}_COMPARISON_VALUE_UNKNOWN")
    return sorted(reasons)


def _pulse_rows(
    *,
    target_session: date,
    source_capture_id: int,
    source_version: Mapping[str, Any],
    target_result: Mapping[str, Any],
) -> tuple[tuple[Any, ...], ...]:
    capture_id = source_version.get("source_capture_id")
    source_count = source_version.get("coordinate_row_count")
    if source_count is None:
        source_count = source_version.get("raw_row_count")
    if (
        type(capture_id) is not int
        or capture_id <= 0
        or type(source_count) is not int
        or source_count < 1
        or source_version.get("source_capture_id") != source_capture_id
        or source_version.get("source_time_quality") != "NON_PIT_OBSERVED"
        or source_version.get("source_clock_role") != "BAOSTOCK_QUERY_CAPTURED_NON_PIT"
        or source_version.get("source_available_at") is not None
        or target_result.get("source_capture_id") != source_capture_id
        or target_result.get("target_session") != target_session.isoformat()
        or target_result.get("membership_mode")
        != "CURRENT_MEMBERSHIP_RETROSPECTIVE_NON_PIT"
    ):
        raise SectorPulsePgError(
            "SECTOR_PULSE_SOURCE_BINDING_INVALID",
            "脉冲事实缺少唯一来源或后验快照绑定："
            f"arg_capture={source_capture_id!r} "
            f"version_capture={capture_id!r} source_count={source_count!r} "
            f"clock_quality={source_version.get('source_time_quality')!r} "
            f"clock_role={source_version.get('source_clock_role')!r} "
            f"available_at={source_version.get('source_available_at')!r} "
            f"result_capture={target_result.get('source_capture_id')!r} "
            f"result_session={target_result.get('target_session')!r} "
            f"membership={target_result.get('membership_mode')!r}",
        )
    snapshots = target_result.get("snapshots_by_kind")
    names = target_result.get("board_names_by_kind")
    catalog_ids = target_result.get("catalog_ids_by_kind")
    all_results = target_result.get("peer_target_by_kind")
    comparison_sessions = target_result.get("comparison_sessions")
    if (
        not isinstance(snapshots, Mapping)
        or set(snapshots) != set(_KINDS)
        or not isinstance(names, Mapping)
        or not isinstance(catalog_ids, Mapping)
        or set(catalog_ids) != set(_KINDS)
        or not isinstance(all_results, Mapping)
        or set(all_results) != set(_KINDS)
        or not isinstance(comparison_sessions, Mapping)
        or not isinstance(comparison_sessions.get("prior_ret5"), date)
        or not isinstance(comparison_sessions.get("prior_breadth"), date)
    ):
        raise SectorPulsePgError(
            "SECTOR_PULSE_PEER_SET_INCOMPLETE", "行业与GN同类板块全集或会话端点未闭合"
        )
    raw_rows: list[tuple[Any, ...]] = []
    for kind in _KINDS:
        snapshot = snapshots[kind]
        kind_results = all_results[kind]
        kind_names = names.get(kind)
        snapshot_id = snapshot.get("snapshot_id")
        source_quality = snapshot.get("source_quality")
        if (
            type(snapshot_id) is not int
            or snapshot_id <= 0
            or not isinstance(source_quality, str)
            or not source_quality
            or snapshot.get("research_mode") != "NON_PIT_RETROSPECTIVE_CURRENT_SNAPSHOT"
            or not isinstance(kind_results, Mapping)
            or not kind_results
            or not isinstance(kind_names, Mapping)
            or set(kind_results) != set(kind_names)
        ):
            raise SectorPulsePgError(
                "SECTOR_PULSE_PEER_SET_INCOMPLETE", f"{kind}同行目录或来源质量未闭合"
            )
        snapshot_board_count = len(kind_results)
        for board_id in sorted(kind_results):
            result = kind_results[board_id]
            if not isinstance(result, Mapping):
                raise SectorPulsePgError(
                    "SECTOR_PULSE_BOARD_RESULT_INVALID", "板块算法结果结构无效"
                )
            ret5 = result.get("ret5")
            breadth = result.get("ret1_delta1")
            rotation = result.get("rotation")
            endpoint_facts = result.get("endpoints")
            if not all(
                isinstance(item, Mapping)
                for item in (ret5, breadth, rotation, endpoint_facts)
            ):
                raise SectorPulsePgError(
                    "SECTOR_PULSE_BOARD_RESULT_INVALID",
                    "板块脉冲缺少跨日指标或端点质量",
                )
            pulse = rotation.get("pulse")
            if not isinstance(pulse, Mapping) or pulse.get("state") not in {
                "TRUE",
                "FALSE",
                "UNKNOWN",
            }:
                raise SectorPulsePgError(
                    "SECTOR_PULSE_STATE_INVALID", "现役板块算法没有返回合法PULSE三态"
                )
            target_quotes = int(endpoint_facts["target"]["actual_quote_count"])
            prior_ret5_quotes = int(
                endpoint_facts["three_official_sessions_before"]["actual_quote_count"]
            )
            prior_breadth_quotes = int(
                endpoint_facts["previous_official_session"]["actual_quote_count"]
            )
            ret5_reasons = _unknown_reasons(
                ret5,
                endpoint_facts,
                comparison_endpoint="three_official_sessions_before",
                label="RET5",
            )
            if ret5.get("target_percentile") is None and ret5.get("target") is not None:
                if int(ret5.get("target_peer_count") or 0) < 2:
                    ret5_reasons.append("TARGET_PEER_BOARD_COUNT_BELOW_TWO")
            if ret5.get("prior_percentile") is None and ret5.get("prior") is not None:
                if int(ret5.get("prior_peer_count") or 0) < 2:
                    ret5_reasons.append("COMPARISON_PEER_BOARD_COUNT_BELOW_TWO")
            if rotation.get("dq5_pp") is None and not ret5_reasons:
                ret5_reasons.append("DQ5_INPUT_UNKNOWN")
            breadth_reasons = _unknown_reasons(
                breadth,
                endpoint_facts,
                comparison_endpoint="previous_official_session",
                label="BREADTH_DELTA1",
            )
            if breadth.get("delta") is None and not breadth_reasons:
                breadth_reasons.append("BREADTH_DELTA1_INPUT_UNKNOWN")
            ret5_reasons = sorted(set(ret5_reasons))
            breadth_reasons = sorted(set(breadth_reasons))
            pulse_reasons = _codes(pulse.get("reasons"))
            if pulse.get("state") == "UNKNOWN":
                pulse_reasons = sorted(
                    set(pulse_reasons + ret5_reasons + breadth_reasons)
                )
            ret5_target = _parts(ret5.get("target"))
            ret5_prior = _parts(ret5.get("prior"))
            ret5_target_rank = _parts(ret5.get("target_percentile"))
            ret5_prior_rank = _parts(ret5.get("prior_percentile"))
            dq5 = _parts(rotation.get("dq5_pp"))
            breadth_target = _parts(breadth.get("target"))
            breadth_prior = _parts(breadth.get("prior"))
            breadth_delta = _parts(rotation.get("breadth_delta1"))
            mapped_count = int(result.get("mapped_count") or 0)
            member_count = int(result.get("member_count") or 0)
            unmapped_count = int(result.get("unmapped_count") or 0)
            catalog_id = catalog_ids[kind].get(board_id)
            if type(catalog_id) is not int or catalog_id <= 0:
                raise SectorPulsePgError(
                    "SECTOR_PULSE_CATALOG_ID_MISSING",
                    f"{kind}板块缺少唯一数字目录父键",
                )
            values = {
                "target_session": target_session,
                "source_capture_id": capture_id,
                "catalog_id": catalog_id,
                "board_kind": kind,
                "board_native_id": board_id,
                "board_name": kind_names[board_id],
                "algorithm_contract": _ALGORITHM,
                "prior_ret5_session": comparison_sessions["prior_ret5"],
                "prior_breadth_session": comparison_sessions["prior_breadth"],
                "source_pool_count": source_count,
                "snapshot_board_count": snapshot_board_count,
                "snapshot_source_quality": source_quality,
                "member_count": member_count,
                "mapped_count": mapped_count,
                "unmapped_count": unmapped_count,
                "target_quote_count": target_quotes,
                "prior_ret5_quote_count": prior_ret5_quotes,
                "prior_breadth_quote_count": prior_breadth_quotes,
                "ret5_target_numerator": ret5_target[0],
                "ret5_target_denominator": ret5_target[1],
                "ret5_prior_numerator": ret5_prior[0],
                "ret5_prior_denominator": ret5_prior[1],
                "ret5_target_percentile_numerator": ret5_target_rank[0],
                "ret5_target_percentile_denominator": ret5_target_rank[1],
                "ret5_prior_percentile_numerator": ret5_prior_rank[0],
                "ret5_prior_percentile_denominator": ret5_prior_rank[1],
                "dq5_pp_numerator": dq5[0],
                "dq5_pp_denominator": dq5[1],
                "ret5_common_count": int(ret5.get("common_count") or 0),
                "ret5_denominator": int(ret5.get("denominator") or 0),
                "ret5_target_known_count": int(ret5.get("target_known") or 0),
                "ret5_prior_known_count": int(ret5.get("prior_known") or 0),
                "ret5_target_peer_count": int(ret5.get("target_peer_count") or 0),
                "ret5_prior_peer_count": int(ret5.get("prior_peer_count") or 0),
                "ret5_reason_codes": ret5_reasons,
                "breadth_target_numerator": breadth_target[0],
                "breadth_target_denominator": breadth_target[1],
                "breadth_prior_numerator": breadth_prior[0],
                "breadth_prior_denominator": breadth_prior[1],
                "breadth_delta1_numerator": breadth_delta[0],
                "breadth_delta1_denominator": breadth_delta[1],
                "breadth_common_count": int(breadth.get("common_count") or 0),
                "breadth_denominator": int(breadth.get("denominator") or 0),
                "breadth_target_known_count": int(breadth.get("target_known") or 0),
                "breadth_prior_known_count": int(breadth.get("prior_known") or 0),
                "breadth_reason_codes": breadth_reasons,
                "pulse_state": pulse["state"],
                "pulse_reason_codes": pulse_reasons,
                "calculation_status": "COMPLETE",
                "research_mode": "NON_PIT_RETROSPECTIVE",
                "membership_mode": "CURRENT_MEMBERSHIP_RETROSPECTIVE_NON_PIT",
                "price_coordinate": "FORWARD_ADJUSTED",
                "source_time_quality": source_version.get("source_time_quality"),
                "source_clock_role": source_version.get("source_clock_role"),
                "source_available_at": source_version.get("source_available_at"),
                "formal_rotation_state": "NOT_EVALUATED",
            }
            if mapped_count + unmapped_count != member_count:
                raise SectorPulsePgError(
                    "SECTOR_PULSE_MEMBER_DENOMINATOR_INVALID",
                    "板块成员映射计数与完整成员分母不闭合",
                )
            raw_rows.append(tuple(values[name] for name in _COLUMNS))
    if not raw_rows:
        raise SectorPulsePgError(
            "SECTOR_PULSE_EMPTY_PEER_SET", "行业与GN同行目录没有可保存板块"
        )
    return tuple(raw_rows)


def _validate_write_scope(
    cursor: Any,
    *,
    target_session: date,
    source_capture_id: int,
    source_version: Mapping[str, Any],
    rows: Sequence[Sequence[Any]],
    target_result: Mapping[str, Any],
) -> None:
    capture_id = source_version.get("source_capture_id")
    cursor.execute(
        "SELECT capture_id,provider,range_start_session,range_end_session,price_coordinates, "
        "source_time_quality,source_clock_role,source_available_at "
        "FROM source_captures WHERE capture_id=%s",
        (capture_id,),
    )
    capture = cursor.fetchone()
    if capture is None or (
        int(capture[0]) != capture_id
        or capture[1] != "BAOSTOCK"
        or capture[2] > target_session
        or capture[3] < target_session
        or "FORWARD_ADJUSTED" not in set(capture[4] or ())
        or capture[5] != source_version["source_time_quality"]
        or capture[6] != source_version["source_clock_role"]
        or source_raw._db_scalar(capture[7])
        != source_version.get("source_available_at")
    ):
        raise SectorPulsePgError(
            "SECTOR_PULSE_CAPTURE_REVISION_MISMATCH", "目标QFQ捕获身份或时钟修订已变化"
        )
    cursor.execute(
        "SELECT count(*)::bigint,count(DISTINCT r.source_symbol)::bigint, "
        "count(*) FILTER (WHERE r.qfq_source_capture_id IS NOT NULL AND c.capture_id IS NOT NULL)::bigint, "
        "array_agg(DISTINCT r.qfq_source_capture_id ORDER BY r.qfq_source_capture_id) "
        "FROM source_raw_daily r "
        "LEFT JOIN stock.source_captures c ON c.capture_id = r.qfq_source_capture_id "
        "WHERE r.session_date=%s AND r.qfq_source_capture_id IS NOT NULL "
        "AND r.qfq_price_quality IS NOT NULL",
        (target_session,),
    )
    raw_count, unique_symbols, valid_capture_rows, qfq_cap_ids = cursor.fetchone()
    expected_count_value = source_version.get("coordinate_row_count")
    if expected_count_value is None:
        expected_count_value = source_version.get("raw_row_count")
    if type(expected_count_value) is not int or expected_count_value < 1:
        raise SectorPulsePgError(
            "SECTOR_PULSE_RAW_PARTITION_OPEN",
            "目标QFQ坐标来源分母缺失或非法",
        )
    expected_count = expected_count_value
    valid_qfq_caps = {int(v) for v in (qfq_cap_ids or ()) if v is not None}
    if (
        int(raw_count),
        int(unique_symbols),
        int(valid_capture_rows),
    ) != (
        expected_count,
        expected_count,
        expected_count,
    ) or source_capture_id not in valid_qfq_caps:
        raise SectorPulsePgError(
            "SECTOR_PULSE_RAW_PARTITION_OPEN", "目标QFQ来源池分区已变化或未完整闭合"
        )
    snapshots = target_result.get("snapshots_by_kind")
    all_results = target_result.get("peer_target_by_kind")
    names = target_result.get("board_names_by_kind")
    for kind in _KINDS:
        snapshot = snapshots[kind]
        snapshot_id = snapshot["snapshot_id"]
        expected_source_kind = (
            "TDX_TDXHY_CFG" if kind == "INDUSTRY" else "TDX_INFOHARBOR_BLOCK_DAT"
        )
        cursor.execute(
            "SELECT source_kind, research_mode, source_quality FROM "
            "tdx_sector_source_snapshots WHERE snapshot_id=%s",
            (snapshot_id,),
        )
        actual_snapshot = cursor.fetchone()
        if actual_snapshot != (
            expected_source_kind,
            "NON_PIT_RETROSPECTIVE_CURRENT_SNAPSHOT",
            snapshot.get("source_quality"),
        ):
            raise SectorPulsePgError(
                "SECTOR_PULSE_SNAPSHOT_REVISION_MISMATCH",
                f"{kind}成员快照身份或质量已变化",
            )
        from stock_a.sources.tdx.sector_members import EXCLUDED_NON_CONCEPT_GN_BOARD_IDS

        cursor.execute(
            "SELECT c.id, c.board_native_id, c.board_name, count(m.source_symbol)::integer "
            "FROM tdx_sector_catalog c LEFT JOIN tdx_sector_members m "
            "ON m.catalog_id=c.id AND m.board_kind=c.board_kind "
            "AND m.board_native_id=c.board_native_id "
            "AND LEFT(m.source_symbol, 3) <> 'BJ.' "
            "WHERE c.snapshot_id=%s AND c.board_kind=%s "
            "AND NOT (c.board_kind='CONCEPT' AND c.board_native_id = ANY(%s::text[])) "
            'GROUP BY c.id, c.board_native_id, c.board_name ORDER BY c.board_native_id COLLATE "C"',
            (snapshot_id, kind, sorted(EXCLUDED_NON_CONCEPT_GN_BOARD_IDS)),
        )
        actual_boards = cursor.fetchall()
        expected_boards = all_results[kind]
        expected_names = names[kind]
        if len(actual_boards) != len(expected_boards):
            raise SectorPulsePgError(
                "SECTOR_PULSE_SNAPSHOT_PARTITION_OPEN", f"{kind}完整板块目录行数不匹配"
            )
        expected_catalog_ids = target_result["catalog_ids_by_kind"][kind]
        for catalog_id, board_id, board_name, member_count in actual_boards:
            actual = expected_boards.get(board_id)
            if (
                actual is None
                or expected_catalog_ids.get(board_id) != int(catalog_id)
                or expected_names.get(board_id) != board_name
                or int(actual.get("member_count", -1)) != int(member_count)
            ):
                raise SectorPulsePgError(
                    "SECTOR_PULSE_SNAPSHOT_MEMBER_MISMATCH",
                    f"{kind}板块名称或成员快照与生产结果不匹配",
                )
    if any(len(row) != len(_COLUMNS) for row in rows):
        raise SectorPulsePgError(
            "SECTOR_PULSE_TYPED_ROW_INVALID", "脉冲typed行列数不符合现役schema"
        )


def _persist_once(
    config: Mapping[str, Any],
    *,
    target_session: date,
    source_capture_id: int,
    source_version: Mapping[str, Any],
    target_result: Mapping[str, Any],
    rows: Sequence[Sequence[Any]],
) -> dict[str, Any]:
    inserted: dict[str, int] = {}
    scopes = []
    with source_raw._transaction(config, write=True, statement_timeout_ms=90000) as (
        _,
        cursor,
        _connection_identity,
    ):
        cursor.execute(
            "SELECT EXISTS (SELECT 1 FROM migration_ledger "
            "WHERE migration_id=66 AND lineage='STOCK_A_INITIAL_R1')"
        )
        if cursor.fetchone() != (True,):
            raise SectorPulsePgError(
                "SECTOR_PULSE_KEY_MIGRATION_REQUIRED",
                "0066目标会话唯一键迁移未应用，拒绝写入多会话PULSE",
            )
        _validate_write_scope(
            cursor,
            target_session=target_session,
            source_capture_id=source_capture_id,
            source_version=source_version,
            rows=rows,
            target_result=target_result,
        )
        cursor.execute("SELECT to_regclass(%s) IS NOT NULL", (_TABLE,))
        if cursor.fetchone() != (True,):
            raise SectorPulsePgError(
                "SECTOR_PULSE_MIGRATION_MISSING", "0019板块脉冲事实迁移尚未应用"
            )
        all_catalog_ids = sorted({row[_COLUMNS.index("catalog_id")] for row in rows})
        active_snapshot_ids = sorted(
            {
                int(target_result["by_kind"][kind]["snapshot_id"])
                for kind in _KINDS
                if isinstance(target_result.get("by_kind", {}).get(kind), Mapping)
                and type(target_result["by_kind"][kind].get("snapshot_id")) is int
            }
        )
        cursor.execute(
            f"SELECT id FROM {_TABLE} WHERE target_session=%s "
            "AND NOT (catalog_id=ANY(%s::bigint[]))",
            (target_session, all_catalog_ids),
        )
        stale_pulse_ids = [int(row[0]) for row in cursor.fetchall()]
        if stale_pulse_ids:
            # 修订切换快照时，按精确外键拓扑清理该日已淘汰旧快照的下游陈旧行，避免同日双快照并存。
            stale_transition_ids: list[int] = []
            cursor.execute(
                "SELECT to_regclass('stock.source_sector_pulse_adjacent_transitions') IS NOT NULL"
            )
            has_transitions = cursor.fetchone() == (True,)
            if has_transitions:
                cursor.execute(
                    "SELECT id FROM stock.source_sector_pulse_adjacent_transitions "
                    "WHERE previous_pulse_id=ANY(%s::bigint[]) "
                    "OR target_pulse_id=ANY(%s::bigint[])",
                    (stale_pulse_ids, stale_pulse_ids),
                )
                stale_transition_ids = [int(row[0]) for row in cursor.fetchall()]
            cursor.execute(
                "SELECT to_regclass('stock.source_t0_early_observation_facts') IS NOT NULL"
            )
            if cursor.fetchone() == (True,):
                if stale_transition_ids:
                    cursor.execute(
                        "DELETE FROM stock.source_t0_early_observation_facts "
                        "WHERE pulse_fact_id=ANY(%s::bigint[]) "
                        "OR pulse_transition_id=ANY(%s::bigint[])",
                        (stale_pulse_ids, stale_transition_ids),
                    )
                else:
                    cursor.execute(
                        "DELETE FROM stock.source_t0_early_observation_facts "
                        "WHERE pulse_fact_id=ANY(%s::bigint[])",
                        (stale_pulse_ids,),
                    )
            if has_transitions and stale_transition_ids:
                cursor.execute(
                    "DELETE FROM stock.source_sector_pulse_adjacent_transitions "
                    "WHERE id=ANY(%s::bigint[])",
                    (stale_transition_ids,),
                )
            cursor.execute(
                "SELECT to_regclass('stock.source_sector_pulse_followup_facts') IS NOT NULL"
            )
            if cursor.fetchone() == (True,):
                cursor.execute(
                    "DELETE FROM stock.source_sector_pulse_followup_facts "
                    "WHERE pulse_fact_id=ANY(%s::bigint[])",
                    (stale_pulse_ids,),
                )
            cursor.execute(
                "SELECT to_regclass('stock.source_sector_pulse_cohort_group_facts') IS NOT NULL"
            )
            if cursor.fetchone() == (True,) and active_snapshot_ids:
                cursor.execute(
                    "DELETE FROM stock.source_sector_pulse_cohort_group_facts "
                    "WHERE t0_session=%s AND NOT (snapshot_id=ANY(%s::bigint[]))",
                    (target_session, active_snapshot_ids),
                )
            cursor.execute(
                f"DELETE FROM {_TABLE} WHERE id=ANY(%s::bigint[])",
                (stale_pulse_ids,),
            )
        for kind in _KINDS:
            group = [row for row in rows if row[_COLUMNS.index("board_kind")] == kind]
            group = sorted(
                group,
                key=lambda row: (
                    row[_COLUMNS.index("catalog_id")],
                    row[_COLUMNS.index("board_native_id")],
                ),
            )
            if not group:
                raise SectorPulsePgError(
                    "SECTOR_PULSE_PEER_SET_EMPTY", f"{kind}没有板块事实，拒绝部分写入"
                )
            catalog_ids = [row[_COLUMNS.index("catalog_id")] for row in group]
            predicate = "target_session=%s AND catalog_id=ANY(%s)"
            params = (target_session, catalog_ids)
            cursor.execute(
                f"SELECT {', '.join(_COLUMNS)} FROM {_TABLE} WHERE {predicate} "
                "ORDER BY catalog_id",
                params,
            )
            existing = cursor.fetchall()
            matched = len(existing) == len(group) and all(
                _row_matches(expected, actual)
                for expected, actual in zip(group, existing, strict=True)
            )
            scopes.append((kind, group, matched))
        if not all(scope[2] for scope in scopes):
            inserted[_TABLE.rsplit(".", 1)[-1]] = _upsert_rows(
                cursor, _TABLE, _COLUMNS, _KEY, rows
            )
        for kind, group, _ in scopes:
            catalog_ids = [row[_COLUMNS.index("catalog_id")] for row in group]
            cursor.execute(
                f"SELECT {', '.join(_COLUMNS)} FROM {_TABLE} WHERE "
                "target_session=%s AND catalog_id=ANY(%s) ORDER BY catalog_id",
                (target_session, catalog_ids),
            )
            persisted = cursor.fetchall()
            if len(persisted) != len(group) or any(
                not _row_matches(expected, actual)
                for expected, actual in zip(group, persisted, strict=True)
            ):
                raise SectorPulsePgError(
                    "SECTOR_PULSE_READBACK_MISMATCH",
                    "同一事务内板块脉冲typed事实读回不匹配",
                )
        cursor.execute(
            f"SELECT count(*)::bigint FROM {_TABLE} WHERE target_session=%s",
            (target_session,),
        )
        total_day_rows = int(cursor.fetchone()[0])
        if total_day_rows != len(rows):
            raise SectorPulsePgError(
                "SECTOR_PULSE_READBACK_MISMATCH",
                f"同一事务内目标日PULSE总行数{total_day_rows}不等于本批唯一快照预期{len(rows)}",
            )
        from stock_a.storage.postgres import completeness_ledger

        completeness_ledger.complete_module_write_in_cursor(
            cursor,
            module_code="SECTOR_PULSE",
            target_session=target_session,
            row_count=total_day_rows,
            expected_row_count=len(rows),
        )
    already_present = (not stale_pulse_ids) and all(scope[2] for scope in scopes)
    return {
        "status": "IDEMPOTENT_ALREADY_PRESENT"
        if already_present
        else "WRITTEN_AND_TYPED_READBACK_VERIFIED",
        "rows_expected": {kind: len(group) for kind, group, _ in scopes},
        "rows_inserted": inserted,
        "same_input_retry": "ZERO_INSERTS_TYPED_EQUALITY_VERIFIED"
        if already_present
        else None,
        "transaction": "SERIALIZABLE_ATOMIC_INDUSTRY_AND_CONCEPT_BOARD_SNAPSHOTS",
        "database_write_attempted": not already_present,
        "ddl_executed": False,
        "dml_executed": not already_present,
    }


def persist_source_sector_pulse_day(
    config: Mapping[str, Any],
    *,
    target_session: date,
    source_capture_id: int,
    source_version: Mapping[str, Any],
    target_result: Mapping[str, Any],
) -> dict[str, Any]:
    """原子保存完整行业与GN同类板块集合；同键重算替换。"""
    if (
        type(target_session) is not date
        or type(source_capture_id) is not int
        or source_capture_id <= 0
        or not isinstance(source_version, Mapping)
        or not isinstance(target_result, Mapping)
    ):
        raise SectorPulsePgError(
            "SECTOR_PULSE_ARGUMENT_INVALID", "目标日期、来源版本或同行结果不合法"
        )
    rows = _pulse_rows(
        target_session=target_session,
        source_capture_id=source_capture_id,
        source_version=source_version,
        target_result=target_result,
    )
    for attempt in range(5):
        try:
            return _persist_once(
                config,
                target_session=target_session,
                source_capture_id=source_capture_id,
                source_version=source_version,
                target_result=target_result,
                rows=rows,
            )
        except source_raw.RawSourcePgError as error:
            if getattr(error.__cause__, "sqlstate", None) != "40001" or attempt == 4:
                raise
            time.sleep(0.1 * (2**attempt))
    raise AssertionError("不可达的板块脉冲事务重试状态")


def _fraction_payload(row: Mapping[str, Any], prefix: str) -> dict[str, Any] | None:
    numerator = row.get(f"{prefix}_numerator")
    denominator = row.get(f"{prefix}_denominator")
    if numerator is None or denominator is None:
        return None
    exact = Fraction(int(numerator), int(denominator))
    with localcontext() as context:
        context.prec = 40
        decimal_4dp = str(
            (Decimal(exact.numerator) / Decimal(exact.denominator)).quantize(
                Decimal("0.0001"), rounding=ROUND_HALF_UP
            )
        )
    return {
        "numerator": str(exact.numerator),
        "denominator": str(exact.denominator),
        "fraction": str(exact),
        "decimal_4dp": decimal_4dp,
    }


def _pulse_payload(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "status": "AVAILABLE",
        "state": row["pulse_state"],
        "board_native_id": row["board_native_id"],
        "board_name": row["board_name"],
        "dq5_pp": _fraction_payload(row, "dq5_pp"),
        "breadth_delta1": _fraction_payload(row, "breadth_delta1"),
        "ret5_target": _fraction_payload(row, "ret5_target"),
        "ret5_prior": _fraction_payload(row, "ret5_prior"),
        "breadth_target": _fraction_payload(row, "breadth_target"),
        "breadth_prior": _fraction_payload(row, "breadth_prior"),
        "member_count": int(row["member_count"]),
        "mapped_count": int(row["mapped_count"]),
        "unmapped_count": int(row["unmapped_count"]),
        "ret5_common_count": int(row["ret5_common_count"]),
        "ret5_denominator": int(row["ret5_denominator"]),
        "ret5_target_peer_count": int(row["ret5_target_peer_count"]),
        "ret5_prior_peer_count": int(row["ret5_prior_peer_count"]),
        "breadth_common_count": int(row["breadth_common_count"]),
        "breadth_denominator": int(row["breadth_denominator"]),
        "ret5_reason_codes": list(row["ret5_reason_codes"]),
        "breadth_reason_codes": list(row["breadth_reason_codes"]),
        "reason_codes": list(row["pulse_reason_codes"]),
        "snapshot_source_quality": row["snapshot_source_quality"],
        "snapshot_id": int(row["snapshot_id"]),
        "catalog_id": int(row["catalog_id"]),
        "pulse_fact_id": int(row["id"]),
        "source_capture_id": int(row["source_capture_id"]),
        "algorithm_contract": row["algorithm_contract"],
        "research_mode": row["research_mode"],
        "membership_mode": row["membership_mode"],
        "price_coordinate": row["price_coordinate"],
        "source_time_quality": row["source_time_quality"],
        "source_clock_role": row["source_clock_role"],
        "source_available_at": row["source_available_at"],
        "formal_rotation_state": row["formal_rotation_state"],
        "calculation_status": row["calculation_status"],
    }


def read_source_sector_pulse_day(
    config: Mapping[str, Any],
    *,
    target_session: date,
    source_capture_id: int,
    source_pool_count: int,
    snapshot_ids: Mapping[str, int | None],
) -> dict[str, Any]:
    """按精确日期和双成员快照只读当前有效PULSE事实。"""
    if (
        type(target_session) is not date
        or type(source_capture_id) is not int
        or source_capture_id <= 0
        or type(source_pool_count) is not int
        or source_pool_count < 1
        or not isinstance(snapshot_ids, Mapping)
        or set(snapshot_ids) != set(_KINDS)
    ):
        raise SectorPulsePgError(
            "SECTOR_PULSE_READ_ARGUMENT_INVALID",
            "PG脉冲读取必须绑定精确日期、数字来源ID和双快照",
        )
    normalized_snapshots = dict(snapshot_ids)
    if any(
        value is not None and (type(value) is not int or value <= 0)
        for value in normalized_snapshots.values()
    ):
        raise SectorPulsePgError(
            "SECTOR_PULSE_READ_SNAPSHOT_ID_INVALID", "PG脉冲读取快照必须是正整数ID"
        )
    active_snapshots = [
        normalized_snapshots[kind]
        for kind in _KINDS
        if normalized_snapshots[kind] is not None
    ]
    if len(set(active_snapshots)) != len(active_snapshots):
        raise SectorPulsePgError(
            "SECTOR_PULSE_READ_SNAPSHOTS_NOT_DISTINCT", "行业与GN概念必须绑定不同快照"
        )
    result_by_kind: dict[str, dict[str, Any]] = {
        kind: {
            "status": "NOT_COMPUTED",
            "reason_codes": ["PULSE_FACTS_NOT_SAVED_FOR_EXACT_INPUT"],
            "snapshot_id": normalized_snapshots[kind],
            "facts": {},
        }
        for kind in _KINDS
    }
    if not active_snapshots:
        return {
            "status": "NOT_COMPUTED",
            "source_capture_id": source_capture_id,
            "by_kind": result_by_kind,
            "database_write_attempted": False,
            "cross_period_recalculated": False,
        }
    with source_raw._transaction(config, write=False, statement_timeout_ms=15000) as (
        _,
        cursor,
        _connection_identity,
    ):
        from stock_a.storage.postgres.completeness_ledger import (
            get_module_session_read_state_in_cursor,
        )

        state = get_module_session_read_state_in_cursor(
            cursor,
            module_code="SECTOR_PULSE",
            target_session=target_session,
            legacy_readback=True,
        )
        if state["blocked"]:
            for result in result_by_kind.values():
                result.update(
                    status=state["status"],
                    reason_codes=["PULSE_LEDGER_SCOPE_UNAVAILABLE"],
                )
            return {
                "status": state["status"],
                "source_capture_id": source_capture_id,
                "by_kind": result_by_kind,
                "database_write_attempted": False,
                "cross_period_recalculated": False,
            }
        cursor.execute(
            f"SELECT p.id, {', '.join('p.' + column for column in _COLUMNS)}, c.snapshot_id "
            f"FROM {_TABLE} p JOIN tdx_sector_catalog c ON c.id=p.catalog_id "
            "WHERE p.target_session=%s "
            "AND c.snapshot_id=ANY(%s) AND p.algorithm_contract=%s "
            'ORDER BY c.snapshot_id, p.board_kind, p.board_native_id COLLATE "C"',
            (
                target_session,
                active_snapshots,
                _ALGORITHM,
            ),
        )
        rows = []
        for values in cursor.fetchall():
            item = dict(zip(_COLUMNS, values[1:-1], strict=True))
            item["id"] = int(values[0])
            item["snapshot_id"] = int(values[-1])
            rows.append(item)
        for kind in _KINDS:
            snapshot_id = normalized_snapshots[kind]
            if snapshot_id is None:
                result_by_kind[kind] = {
                    "status": "NOT_COMPUTED",
                    "reason_codes": ["SECTOR_SNAPSHOT_UNAVAILABLE"],
                    "snapshot_id": None,
                    "facts": {},
                }
                continue
            group = [
                row
                for row in rows
                if row["snapshot_id"] == snapshot_id and row["board_kind"] == kind
            ]
            if not group:
                result_by_kind[kind] = {
                    "status": "NOT_COMPUTED",
                    "reason_codes": ["PULSE_FACTS_NOT_SAVED_FOR_EXACT_INPUT"],
                    "snapshot_id": snapshot_id,
                    "facts": {},
                }
                continue
            expected_counts = {int(row["snapshot_board_count"]) for row in group}
            unique_boards = {row["board_native_id"] for row in group}
            valid_group = (
                len(expected_counts) == 1
                and len(group) == next(iter(expected_counts))
                and len(unique_boards) == len(group)
                and all(
                    row["calculation_status"] == "COMPLETE"
                    and row["formal_rotation_state"] == "NOT_EVALUATED"
                    and row["research_mode"] == "NON_PIT_RETROSPECTIVE"
                    and row["membership_mode"]
                    == "CURRENT_MEMBERSHIP_RETROSPECTIVE_NON_PIT"
                    and row["price_coordinate"] == "FORWARD_ADJUSTED"
                    and row["source_time_quality"] == "NON_PIT_OBSERVED"
                    and row["source_clock_role"] == "BAOSTOCK_QUERY_CAPTURED_NON_PIT"
                    and row["source_available_at"] is None
                    and int(row["ret5_denominator"]) == int(row["member_count"])
                    and int(row["breadth_denominator"]) == int(row["member_count"])
                    for row in group
                )
            )
            if not valid_group:
                result_by_kind[kind] = {
                    "status": "INCOMPLETE",
                    "reason_codes": ["PULSE_SNAPSHOT_BOARD_PARTITION_NOT_CLOSED"],
                    "snapshot_id": snapshot_id,
                    "facts": {},
                }
                continue
            result_by_kind[kind] = {
                "status": "AVAILABLE",
                "reason_codes": [],
                "snapshot_id": snapshot_id,
                "expected_board_count": next(iter(expected_counts)),
                "read_board_count": len(group),
                "facts": {row["board_native_id"]: _pulse_payload(row) for row in group},
            }
    statuses = [result_by_kind[kind]["status"] for kind in _KINDS]
    overall = (
        "AVAILABLE"
        if all(item == "AVAILABLE" for item in statuses)
        else "INCOMPLETE"
        if any(item in {"AVAILABLE", "INCOMPLETE"} for item in statuses)
        else "NOT_COMPUTED"
    )
    return {
        "status": overall,
        "source_capture_id": source_capture_id,
        "by_kind": result_by_kind,
        "database_write_attempted": False,
        "cross_period_recalculated": False,
    }


def read_source_sector_pulse_for_boards(
    config: Mapping[str, Any],
    *,
    target_session: date,
    source_capture_id: int,
    source_pool_count: int,
    boards: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """仅读取观察页涉及板块的已存PULSE，不装载完整板块目录。"""
    if (
        type(target_session) is not date
        or type(source_capture_id) is not int
        or source_capture_id <= 0
        or type(source_pool_count) is not int
        or source_pool_count <= 0
        or isinstance(boards, (str, bytes))
        or not isinstance(boards, Sequence)
        or len(boards) > 2000
    ):
        raise SectorPulsePgError(
            "SECTOR_PULSE_PAGE_ARGUMENT_INVALID", "观察页PULSE读取范围无效"
        )
    normalized: list[tuple[int, str, str]] = []
    for board in boards:
        if not isinstance(board, Mapping):
            raise SectorPulsePgError(
                "SECTOR_PULSE_PAGE_BOARD_INVALID", "观察页板块身份无效"
            )
        snapshot_id = board.get("snapshot_id")
        kind = board.get("board_kind")
        native_id = board.get("board_native_id")
        if (
            type(snapshot_id) is not int
            or snapshot_id <= 0
            or kind not in _KINDS
            or not isinstance(native_id, str)
            or not native_id
            or len(native_id) > 64
        ):
            raise SectorPulsePgError(
                "SECTOR_PULSE_PAGE_BOARD_INVALID", "观察页板块身份无效"
            )
        normalized.append((snapshot_id, kind, native_id))
    if len(set(normalized)) != len(normalized):
        raise SectorPulsePgError(
            "SECTOR_PULSE_PAGE_BOARD_DUPLICATED", "观察页板块身份重复"
        )
    if not normalized:
        return {
            "status": "NOT_COMPUTED",
            "reason_codes": ["NO_MAPPED_BOARD_FOR_PAGE"],
            "source_capture_id": source_capture_id,
            "by_board": {},
            "board_count": 0,
            "database_write_attempted": False,
        }

    with source_raw._transaction(config, write=False, statement_timeout_ms=15000) as (
        _,
        cursor,
        _,
    ):
        from stock_a.storage.postgres.completeness_ledger import (
            get_module_session_read_state_in_cursor,
        )

        state = get_module_session_read_state_in_cursor(
            cursor,
            module_code="SECTOR_PULSE",
            target_session=target_session,
            legacy_readback=True,
        )
        if state["blocked"]:
            return {
                "status": state["status"],
                "reason_codes": ["PULSE_LEDGER_SCOPE_UNAVAILABLE"],
                "source_capture_id": source_capture_id,
                "by_board": {},
                "board_count": None,
                "database_write_attempted": False,
            }
        cursor.execute(
            f"""WITH requested(snapshot_id,board_kind,board_native_id) AS (
    SELECT * FROM unnest(%s::bigint[],%s::text[],%s::text[])
)
SELECT requested.snapshot_id,requested.board_kind,requested.board_native_id,
       catalog.id AS requested_catalog_id,p.id,{", ".join("p." + c for c in _COLUMNS)},
       catalog.snapshot_id
FROM requested
LEFT JOIN tdx_sector_catalog catalog
  ON catalog.snapshot_id=requested.snapshot_id
 AND catalog.board_kind=requested.board_kind
 AND catalog.board_native_id=requested.board_native_id
LEFT JOIN {_TABLE} p
  ON p.catalog_id=catalog.id
 AND p.target_session=%s
 AND p.algorithm_contract=%s
ORDER BY requested.board_kind,requested.board_native_id COLLATE "C" OFFSET 0""",
            (
                [item[0] for item in normalized],
                [item[1] for item in normalized],
                [item[2] for item in normalized],
                target_session,
                _ALGORITHM,
            ),
        )
        rows = cursor.fetchall()

    by_board: dict[str, dict[str, Any]] = {}
    for values in rows:
        snapshot_id, kind, native_id, catalog_id, fact_id = values[:5]
        key = f"{kind}:{native_id}"
        if catalog_id is None or fact_id is None:
            by_board[key] = {
                "status": "NOT_COMPUTED",
                "reason_codes": ["PULSE_FACTS_NOT_SAVED_FOR_EXACT_BOARD"],
                "snapshot_id": int(snapshot_id),
                "membership_mode": "CURRENT_MEMBERSHIP_RETROSPECTIVE_NON_PIT",
            }
            continue
        fact = dict(zip(_COLUMNS, values[5 : 5 + len(_COLUMNS)], strict=True))
        fact["id"] = int(fact_id)
        fact["catalog_id"] = int(catalog_id)
        fact["snapshot_id"] = int(values[-1])
        valid = (
            fact["target_session"] == target_session
            and fact["board_kind"] == kind
            and fact["board_native_id"] == native_id
            and fact["algorithm_contract"] == _ALGORITHM
            and fact["calculation_status"] == "COMPLETE"
            and fact["formal_rotation_state"] == "NOT_EVALUATED"
            and fact["research_mode"] == "NON_PIT_RETROSPECTIVE"
            and fact["membership_mode"] == "CURRENT_MEMBERSHIP_RETROSPECTIVE_NON_PIT"
            and fact["price_coordinate"] == "FORWARD_ADJUSTED"
            and fact["source_time_quality"] == "NON_PIT_OBSERVED"
            and fact["source_clock_role"] == "BAOSTOCK_QUERY_CAPTURED_NON_PIT"
            and fact["source_available_at"] is None
            and int(fact["snapshot_board_count"]) > 0
            and int(fact["source_pool_count"]) == source_pool_count
            and int(fact["ret5_denominator"]) == int(fact["member_count"])
            and int(fact["breadth_denominator"]) == int(fact["member_count"])
        )
        by_board[key] = {
            **(_pulse_payload(fact) if valid else {}),
            "status": "AVAILABLE" if valid else "INCOMPLETE",
            "reason_codes": [] if valid else ["PULSE_TYPED_FACT_CONTRACT_MISMATCH"],
            "snapshot_id": int(snapshot_id),
            "catalog_id": int(catalog_id),
            "membership_mode": "CURRENT_MEMBERSHIP_RETROSPECTIVE_NON_PIT",
        }
    statuses = [item.get("status") for item in by_board.values()]
    complete = bool(statuses) and all(status == "AVAILABLE" for status in statuses)
    return {
        "status": "AVAILABLE"
        if complete
        else "PARTIAL"
        if any(status == "AVAILABLE" for status in statuses)
        else "NOT_COMPUTED",
        "reason_codes": [] if complete else ["PULSE_SELECTED_BOARD_FACTS_INCOMPLETE"],
        "source_capture_id": source_capture_id,
        "by_board": by_board,
        "board_count": len(normalized),
        "database_write_attempted": False,
        "cross_period_recalculated": False,
    }


def read_stored_sector_pulse_snapshots_by_session(
    config: Mapping[str, Any],
    *,
    sessions: Sequence[date],
) -> dict[date, dict[str, int]]:
    """只读查询指定会话在PG中已落库的完整行业/GN PULSE快照ID对。"""
    unique_sessions = sorted({day for day in sessions if type(day) is date})
    if not unique_sessions:
        return {}
    with source_raw._transaction(config, write=False, statement_timeout_ms=10000) as (
        _,
        cursor,
        _,
    ):
        cursor.execute(
            f"""SELECT p.target_session, p.board_kind,
                       array_agg(DISTINCT c.snapshot_id ORDER BY c.snapshot_id)
                FROM {_TABLE} p
                JOIN tdx_sector_catalog c ON c.id=p.catalog_id
                WHERE p.target_session=ANY(%s::date[])
                  AND p.algorithm_contract=%s
                  AND p.calculation_status='COMPLETE'
                  AND p.price_coordinate='FORWARD_ADJUSTED'
                GROUP BY p.target_session, p.board_kind""",
            (unique_sessions, _ALGORITHM),
        )
        by_day: dict[date, dict[str, int]] = {}
        ambiguous_days: set[date] = set()
        for target_session, board_kind, snap_ids in cursor.fetchall():
            if target_session is None or board_kind not in _KINDS:
                continue
            valid_ids = [int(sid) for sid in (snap_ids or ()) if sid is not None]
            if len(valid_ids) != 1:
                ambiguous_days.add(target_session)
                continue
            by_day.setdefault(target_session, {})[str(board_kind)] = valid_ids[0]
    return {
        day: snaps
        for day, snaps in by_day.items()
        if day not in ambiguous_days and set(snaps) == set(_KINDS)
    }


def read_stored_sector_pulse_capture_ids_by_session(
    config: Mapping[str, Any],
    *,
    sessions: Sequence[date],
) -> dict[date, set[int]]:
    """只读查询指定会话在PG中已落库PULSE事实绑定的source_capture_id集合。"""
    unique_sessions = sorted({day for day in sessions if type(day) is date})
    if not unique_sessions:
        return {}
    with source_raw._transaction(config, write=False, statement_timeout_ms=10000) as (
        _,
        cursor,
        _,
    ):
        cursor.execute(
            f"""SELECT p.target_session,
                       array_agg(DISTINCT p.source_capture_id ORDER BY p.source_capture_id)
                FROM {_TABLE} p
                WHERE p.target_session=ANY(%s::date[])
                  AND p.algorithm_contract=%s
                  AND p.calculation_status='COMPLETE'
                  AND p.price_coordinate='FORWARD_ADJUSTED'
                GROUP BY p.target_session""",
            (unique_sessions, _ALGORITHM),
        )
        result: dict[date, set[int]] = {}
        for target_session, capture_ids in cursor.fetchall():
            if target_session is None:
                continue
            valid_caps = {int(cid) for cid in (capture_ids or ()) if cid is not None}
            if valid_caps:
                result[target_session] = valid_caps
    return result


__all__ = [
    "SectorPulsePgError",
    "persist_source_sector_pulse_day",
    "read_source_sector_pulse_day",
    "read_source_sector_pulse_for_boards",
    "read_stored_sector_pulse_capture_ids_by_session",
    "read_stored_sector_pulse_snapshots_by_session",
]
