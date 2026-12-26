"""轻量个人资产（user_watchlist / watch_pool / watch_notes）备份导出与事务化恢复服务（Phase 5 工作项 36）。

合同依据（TDD FINAL V3.2 §1.1 & §6、PRD §3.2）：
1. 仅导出与恢复用户不可再生资产：user_watchlist、watch_pool（含历史兼容 episode_id/d2_state 与 V3.2 透明退出配置）与 watch_notes；
2. 严禁导出或导入可重算的 watch_daily_track、request_idempotency_key、Token/密码凭据，严禁从老库 stock_a 导入数据；
3. 恢复时派生跟踪列（alert_flags / alert_valid_mask / track_signal_status / last_synced_snapshot_seq）重置为未评估态
   (0 / 0 / 'UNEVALUATED' / NULL)，防止在无对应日轨的新库中伪造已同步或 HEALTHY；
4. 恢复在单 PG 事务内以 SAVEPOINT 验证全部 CHECK/FK 约束：支持 dry_run 干跑预览、SKIP 幂等跳过冲突与 FAIL 遇冲突整事务回滚（409）。
"""

from __future__ import annotations

import hashlib
import json
import math
from datetime import date, datetime
from decimal import Decimal
from typing import Any, NoReturn
from zoneinfo import ZoneInfo

import psycopg

from stock_a.api.common import _parse_bool_param, _parse_date_param
from stock_a.api.queries.watch_pool_queries import (
    _validate_optional_exit_pct,
    _validate_optional_max_hold,
    _validate_optional_pos_price,
)
from stock_a.api.serializers import build_envelope, sanitize_json_value
from stock_a.client.tushare_market_fetcher import normalize_ts_code
from stock_a.compute.watch_pool_engine import (
    VALID_ENTRY_SOURCES,
    VALID_STRATEGY_TRACKS,
    VALID_WATCH_STATUSES,
)
from stock_a.scheduler.pg_state import connect_pg, get_active_snapshot

ASSETS_BACKUP_FORMAT_VERSION = "stock_a_assets_v1"
_COMPAT_ASSETS_BACKUP_VERSIONS: frozenset[str] = frozenset(
    {ASSETS_BACKUP_FORMAT_VERSION, "stock_a_pro_v2_assets_v1"}
)
_COMPAT_SOURCE_DATABASES: frozenset[str] = frozenset({"stock_a", "stock_a_v2"})
ASSETS_RESTORE_XACT_LOCK_KEY = 782601209
_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")

_EXCLUDED_DOMAINS: tuple[str, ...] = (
    "watch_daily_track",
    "request_idempotency_key",
    "credentials_and_tokens",
    "factor_experiments",
    "job_runs",
)

_FORBIDDEN_SECRET_KEYS: frozenset[str] = frozenset(
    {
        "token",
        "tushare_token",
        "api_token",
        "password",
        "passwd",
        "secret",
        "credentials",
        "pg_password",
        "dsn",
    }
)

_VALID_CONFLICT_MODES: frozenset[str] = frozenset({"SKIP", "FAIL"})


class AssetsRestoreConflictError(Exception):
    """恢复个人资产遇到唯一键冲突且 conflict_mode=FAIL 时抛出的领域异常（映射 HTTP 409）。"""

    def __init__(
        self,
        message: str,
        *,
        conflicts: list[dict[str, Any]],
        summary: dict[str, Any] | None = None,
        code: str = "ASSETS_RESTORE_CONFLICT",
    ) -> None:
        self.code = code
        self.conflicts = conflicts
        self.summary = summary or {}
        super().__init__(message)


def _canonicalize_for_checksum(obj: Any) -> Any:
    """将载荷规范化为 Python/JS 往返一致结构，遇到 NaN/±Inf 立即报错拒绝（绝不静默折成 null）。"""
    if obj is None or isinstance(obj, (bool, int, str)):
        return obj
    if isinstance(obj, float):
        if not math.isfinite(obj):
            raise ValueError("个人资产包包含非法 NaN/Infinity 数值，禁止计算校验和")
        if obj == 0.0:
            return 0
        if obj.is_integer():
            return int(obj)
        return obj
    if isinstance(obj, Decimal):
        if obj.is_nan() or obj.is_infinite():
            raise ValueError("个人资产包包含非法 Decimal NaN/Infinity，禁止计算校验和")
        fval = float(obj)
        if not math.isfinite(fval):
            raise ValueError("个人资产包包含溢出 Decimal 数值")
        if fval == 0.0:
            return 0
        return int(fval) if fval.is_integer() else fval
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    if isinstance(obj, (list, tuple)):
        return [_canonicalize_for_checksum(item) for item in obj]
    if isinstance(obj, dict):
        return {str(k): _canonicalize_for_checksum(v) for k, v in obj.items()}
    return str(obj)


def compute_assets_checksum(assets: dict[str, Any]) -> str:
    """对个人资产载荷计算确定性 SHA-256 十六进制摘要。"""
    canonical = _canonicalize_for_checksum(assets)
    encoded = json.dumps(
        canonical,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _invalid_param(msg: str) -> NoReturn:
    """统一抛出参数校验错误（由 FastAPI 异常处理器映射为 HTTP 400）。"""
    raise ValueError(msg)


def _parse_optional_timestamp(raw: Any, field_name: str) -> datetime | None:
    if raw is None or raw == "":
        return None
    if isinstance(raw, datetime):
        return raw if raw.tzinfo is not None else raw.replace(tzinfo=_SHANGHAI_TZ)
    if not isinstance(raw, str):
        _invalid_param(f"{field_name} 必须为 ISO 时间戳字符串")
    txt = raw.strip()
    if not txt:
        return None
    if txt.endswith("Z"):
        txt = txt[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(txt)
    except ValueError as exc:
        raise ValueError(f"{field_name} 时间戳格式非法：{raw}") from exc
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=_SHANGHAI_TZ)


def _check_no_forbidden_keys(obj: Any, path: str = "root") -> None:
    """递归拒绝包含凭据/密钥或可重算日轨的非法备份载荷。"""
    if isinstance(obj, dict):
        for k, v in obj.items():
            key_lower = str(k).strip().lower()
            if key_lower in _FORBIDDEN_SECRET_KEYS:
                raise ValueError(
                    f"个人资产包禁止包含敏感凭据字段 {path}.{k}（Token/密码严禁进出备份接口）"
                )
            if key_lower == "watch_daily_track":
                raise ValueError(
                    "个人资产包禁止包含可重算日轨表 watch_daily_track（仅允许恢复不可再生资产）"
                )
            _check_no_forbidden_keys(v, f"{path}.{k}")
    elif isinstance(obj, list):
        for idx, item in enumerate(obj):
            _check_no_forbidden_keys(item, f"{path}[{idx}]")


def _export_assets_with_conn(conn: psycopg.Connection[Any]) -> dict[str, Any]:
    active = get_active_snapshot(conn)
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT ts_code, group_name, sort_order, user_note, source_tag, created_at, updated_at
            FROM stock.user_watchlist
            ORDER BY group_name ASC, sort_order ASC, ts_code ASC
            """
        )
        watchlist_rows = [
            {
                "ts_code": str(r[0]),
                "group_name": str(r[1]),
                "sort_order": int(r[2]),
                "user_note": r[3],
                "source_tag": str(r[4]),
                "created_at": r[5].isoformat() if isinstance(r[5], datetime) else r[5],
                "updated_at": r[6].isoformat() if isinstance(r[6], datetime) else r[6],
            }
            for r in cur.fetchall()
        ]

        # 显式排除 request_idempotency_key、last_synced_snapshot_seq 及可重算派生警报列
        cur.execute(
            """
            SELECT watch_id, ts_code, episode_id, strategy_track, entry_source, strategy_id,
                   entry_date, entry_raw_close, entry_hfq_close, entry_reason, user_note,
                   watch_status, d2_state, exit_date, exit_hfq_close, exit_reason,
                   stop_loss_pct, max_drawdown_exit_pct, exit_on_ma20_break,
                   max_hold_sessions, exit_triggers_summary, created_at, updated_at
            FROM stock.watch_pool
            ORDER BY watch_id ASC
            """
        )
        watch_pool_rows = [
            {
                "backup_watch_ref": int(r[0]),
                "ts_code": str(r[1]),
                "episode_id": r[2],
                "strategy_track": str(r[3]),
                "entry_source": str(r[4]),
                "strategy_id": str(r[5] or ""),
                "entry_date": r[6].isoformat() if isinstance(r[6], date) else str(r[6]),
                "entry_raw_close": float(r[7]) if r[7] is not None else None,
                "entry_hfq_close": float(r[8]) if r[8] is not None else None,
                "entry_reason": str(r[9] or ""),
                "user_note": r[10],
                "watch_status": str(r[11]),
                "d2_state": str(r[12] or "NOT_APPLICABLE"),
                "exit_date": r[13].isoformat() if isinstance(r[13], date) else r[13],
                "exit_hfq_close": float(r[14]) if r[14] is not None else None,
                "exit_reason": r[15],
                "stop_loss_pct": float(r[16]) if r[16] is not None else None,
                "max_drawdown_exit_pct": float(r[17]) if r[17] is not None else None,
                "exit_on_ma20_break": bool(r[18]),
                "max_hold_sessions": int(r[19]) if r[19] is not None else None,
                "exit_triggers_summary": r[20],
                "created_at": r[21].isoformat()
                if isinstance(r[21], datetime)
                else r[21],
                "updated_at": r[22].isoformat()
                if isinstance(r[22], datetime)
                else r[22],
            }
            for r in cur.fetchall()
        ]

        cur.execute(
            """
            SELECT watch_id, note_date, content, created_at, updated_at
            FROM stock.watch_notes
            ORDER BY watch_id ASC, note_date ASC, note_id ASC
            """
        )
        watch_note_rows = [
            {
                "backup_watch_ref": int(r[0]),
                "note_date": r[1].isoformat() if isinstance(r[1], date) else str(r[1]),
                "content": str(r[2]),
                "created_at": r[3].isoformat() if isinstance(r[3], datetime) else r[3],
                "updated_at": r[4].isoformat() if isinstance(r[4], datetime) else r[4],
            }
            for r in cur.fetchall()
        ]

    assets = sanitize_json_value(
        {
            "user_watchlist": watchlist_rows,
            "watch_pool": watch_pool_rows,
            "watch_notes": watch_note_rows,
        }
    )
    checksum = compute_assets_checksum(assets)
    exported_at = datetime.now(_SHANGHAI_TZ).isoformat()
    counts = {
        "user_watchlist": len(watchlist_rows),
        "watch_pool": len(watch_pool_rows),
        "watch_notes": len(watch_note_rows),
    }
    return build_envelope(
        {
            "backup_format_version": ASSETS_BACKUP_FORMAT_VERSION,
            "exported_at": exported_at,
            "source_database": "stock_a",
            "excluded_domains": list(_EXCLUDED_DOMAINS),
            "checksum_sha256": checksum,
            "counts": counts,
            "assets": assets,
        },
        snapshot_seq=active.snapshot_seq if active is not None else 0,
        trade_date=active.latest_trade_date if active is not None else None,
        schema_contract_version=(
            active.schema_contract_version if active is not None else None
        ),
        state="READY",
    )


def get_assets_backup(
    ctx: Any, *, conn: psycopg.Connection[Any] | None = None
) -> dict[str, Any]:
    """GET /api/assets/backup：导出不可再生个人研究资产（自选股、观察池主记录与日期化笔记）。"""
    if conn is not None:
        return _export_assets_with_conn(conn)
    with connect_pg(config=ctx.config, dsn=ctx.dsn, read_only=True) as ro_conn:
        return _export_assets_with_conn(ro_conn)


def _validate_and_normalize_backup_payload(
    body: dict[str, Any],
) -> tuple[
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    str,
    bool,
    str,
]:
    if not isinstance(body, dict):
        _invalid_param("恢复请求体必须为 JSON 对象")

    conflict_mode = str(body.get("conflict_mode") or "SKIP").strip().upper()
    if conflict_mode not in _VALID_CONFLICT_MODES:
        raise ValueError(
            f"conflict_mode 非法：{conflict_mode}，仅支持 {sorted(_VALID_CONFLICT_MODES)}"
        )
    dry_run = _parse_bool_param(body.get("dry_run"), False)
    verify_checksum = _parse_bool_param(body.get("verify_checksum"), True)

    backup_doc = body.get("backup")
    if backup_doc is None and "assets" in body:
        backup_doc = body
    if not isinstance(backup_doc, dict):
        _invalid_param("缺少合法的 backup 个人资产包对象")

    _check_no_forbidden_keys(backup_doc, "backup")

    source_db = backup_doc.get("source_database")
    if source_db is not None and str(source_db).strip() not in _COMPAT_SOURCE_DATABASES:
        raise ValueError(f"拒绝恢复非 stock_a 来源备份（source_database={source_db}）")

    fmt_ver = str(backup_doc.get("backup_format_version") or "").strip()
    if fmt_ver not in _COMPAT_ASSETS_BACKUP_VERSIONS:
        raise ValueError(
            f"不支持的备份格式版本：{fmt_ver or '空'}，期望 {ASSETS_BACKUP_FORMAT_VERSION}"
        )

    assets = backup_doc.get("assets")
    if not isinstance(assets, dict):
        _invalid_param("backup.assets 必须为对象")

    unknown_sections = set(assets.keys()) - {
        "user_watchlist",
        "watch_pool",
        "watch_notes",
    }
    if unknown_sections:
        raise ValueError(f"backup.assets 包含未授权资产域：{sorted(unknown_sections)}")

    computed_checksum = compute_assets_checksum(assets)
    declared_checksum = backup_doc.get("checksum_sha256")
    if verify_checksum:
        if not isinstance(declared_checksum, str) or not declared_checksum.strip():
            raise ValueError("开启校验和核验时 backup.checksum_sha256 不能为空")
        if declared_checksum.strip().lower() != computed_checksum:
            raise ValueError("备份包 checksum_sha256 校验失败，内容可能已损坏或被篡改")

    raw_watchlist = assets.get("user_watchlist", [])
    raw_watch_pool = assets.get("watch_pool", [])
    raw_watch_notes = assets.get("watch_notes", [])
    if (
        not isinstance(raw_watchlist, list)
        or not isinstance(raw_watch_pool, list)
        or not isinstance(raw_watch_notes, list)
    ):
        _invalid_param("user_watchlist / watch_pool / watch_notes 必须均为列表")

    # 1. 校验 user_watchlist
    norm_watchlist: list[dict[str, Any]] = []
    seen_wl_keys: set[tuple[str, str]] = set()
    for idx, row in enumerate(raw_watchlist):
        if not isinstance(row, dict):
            _invalid_param(f"user_watchlist[{idx}] 必须为对象")
        raw_src_tag = str(row.get("source_tag") or "RESTORE").strip().upper()
        if raw_src_tag == "LEGACY_IMPORTED":
            raise ValueError(
                f"user_watchlist[{idx}] 含禁止来源 LEGACY_IMPORTED（不从老库导入）"
            )
        if raw_src_tag not in {"MANUAL", "RESTORE"}:
            raise ValueError(f"user_watchlist[{idx}].source_tag 非法：{raw_src_tag}")
        ts_code = normalize_ts_code(str(row.get("ts_code") or ""))
        if not ts_code:
            raise ValueError(f"user_watchlist[{idx}].ts_code 不能为空或格式非法")
        group_name = str(row.get("group_name") or "默认自选").strip()
        if not group_name:
            raise ValueError(f"user_watchlist[{idx}].group_name 不能为空")
        raw_sort = row.get("sort_order", 0)
        if isinstance(raw_sort, (bool, float)):
            _invalid_param(
                f"user_watchlist[{idx}].sort_order 必须为整数（禁止布尔或浮点截断）"
            )
        if isinstance(raw_sort, str):
            s_sort = raw_sort.strip()
            if not s_sort or not (
                s_sort.isdigit()
                or (
                    s_sort[0] in {"+", "-"} and len(s_sort) > 1 and s_sort[1:].isdigit()
                )
            ):
                raise ValueError(
                    f"user_watchlist[{idx}].sort_order 必须为整数，收到：{raw_sort}"
                )
            sort_order = int(s_sort)
        elif isinstance(raw_sort, int):
            sort_order = raw_sort
        else:
            _invalid_param(f"user_watchlist[{idx}].sort_order 必须为整数")
        user_note = row.get("user_note")
        if user_note is not None and not isinstance(user_note, str):
            raise ValueError(f"user_watchlist[{idx}].user_note 必须为字符串或 null")
        key = (ts_code, group_name)
        if key in seen_wl_keys:
            raise ValueError(f"备份包内 user_watchlist 存在重复键：{key}")
        seen_wl_keys.add(key)
        norm_watchlist.append(
            {
                "ts_code": ts_code,
                "group_name": group_name,
                "sort_order": sort_order,
                "user_note": user_note,
                "source_tag": "RESTORE",
                "created_at": _parse_optional_timestamp(
                    row.get("created_at"), f"user_watchlist[{idx}].created_at"
                ),
                "updated_at": _parse_optional_timestamp(
                    row.get("updated_at"), f"user_watchlist[{idx}].updated_at"
                ),
            }
        )

    # 2. 校验 watch_pool（逐项对齐迁移 0001–0006 全部 CHECK 约束，显式排除 request_idempotency_key）
    norm_watch_pool: list[dict[str, Any]] = []
    seen_refs: set[int] = set()
    seen_active_biz_keys: set[tuple[str, str, str, str, date, str]] = set()
    seen_undone_keys: set[tuple[tuple[str, str, str, str, date, str], str]] = set()
    for idx, row in enumerate(raw_watch_pool):
        if not isinstance(row, dict):
            _invalid_param(f"watch_pool[{idx}] 必须为对象")
        raw_ref = row.get("backup_watch_ref")
        if isinstance(raw_ref, bool) or not isinstance(raw_ref, int) or raw_ref <= 0:
            raise ValueError(f"watch_pool[{idx}].backup_watch_ref 必须为正整数")
        if raw_ref in seen_refs:
            raise ValueError(f"备份包内 watch_pool.backup_watch_ref 重复：{raw_ref}")
        seen_refs.add(raw_ref)

        ts_code = normalize_ts_code(str(row.get("ts_code") or ""))
        if not ts_code:
            raise ValueError(f"watch_pool[{idx}].ts_code 不能为空或格式非法")

        raw_ep = row.get("episode_id")
        if raw_ep is not None:
            if not isinstance(raw_ep, str) or not raw_ep.strip():
                raise ValueError(
                    f"watch_pool[{idx}].episode_id 必须为 null 或非空白字符串"
                )
            episode_id: str | None = raw_ep.strip()
        else:
            episode_id = None

        strategy_track = str(row.get("strategy_track") or "").strip().upper()
        if strategy_track not in VALID_STRATEGY_TRACKS:
            raise ValueError(f"watch_pool[{idx}].strategy_track 非法：{strategy_track}")

        entry_source = str(row.get("entry_source") or "").strip().upper()
        if entry_source == "LEGACY_IMPORTED":
            raise ValueError(
                f"watch_pool[{idx}] 含禁止来源 LEGACY_IMPORTED（不从老库导入）"
            )
        if entry_source not in VALID_ENTRY_SOURCES:
            raise ValueError(f"watch_pool[{idx}].entry_source 非法：{entry_source}")

        strategy_id = str(row.get("strategy_id") or "").strip()
        if entry_source == "FACTOR_SIGNAL" and not strategy_id:
            raise ValueError(
                f"watch_pool[{idx}] 当 entry_source=FACTOR_SIGNAL 时 strategy_id 必填非空"
            )

        entry_date = _parse_date_param(
            row.get("entry_date"), f"watch_pool[{idx}].entry_date", required=True
        )
        assert entry_date is not None

        entry_raw_close = _validate_optional_pos_price(
            row.get("entry_raw_close"), f"watch_pool[{idx}].entry_raw_close"
        )
        entry_hfq_close = _validate_optional_pos_price(
            row.get("entry_hfq_close"), f"watch_pool[{idx}].entry_hfq_close"
        )
        entry_reason = str(row.get("entry_reason") or "").strip()
        if entry_source != "MANUAL" and not entry_reason:
            raise ValueError(
                f"watch_pool[{idx}] 非 MANUAL 来源必须包含非空 entry_reason"
            )

        user_note = row.get("user_note")
        if user_note is not None and not isinstance(user_note, str):
            raise ValueError(f"watch_pool[{idx}].user_note 必须为字符串或 null")

        watch_status = str(row.get("watch_status") or "ACTIVE").strip().upper()
        if watch_status not in VALID_WATCH_STATUSES:
            raise ValueError(f"watch_pool[{idx}].watch_status 非法：{watch_status}")

        d2_state = (
            str(row.get("d2_state") or "NOT_APPLICABLE").strip() or "NOT_APPLICABLE"
        )
        exit_date = _parse_date_param(
            row.get("exit_date"), f"watch_pool[{idx}].exit_date", required=False
        )
        exit_hfq_close = _validate_optional_pos_price(
            row.get("exit_hfq_close"), f"watch_pool[{idx}].exit_hfq_close"
        )
        raw_exit_reason = row.get("exit_reason")
        if raw_exit_reason is not None and not isinstance(raw_exit_reason, str):
            raise ValueError(f"watch_pool[{idx}].exit_reason 必须为字符串或 null")
        exit_reason = (
            raw_exit_reason.strip()
            if isinstance(raw_exit_reason, str) and raw_exit_reason.strip()
            else None
        )

        if watch_status == "EXITED":
            if exit_date is None or exit_reason is None:
                raise ValueError(
                    f"watch_pool[{idx}] EXITED 状态必须同时具备 exit_date 与非空 exit_reason"
                )
            if exit_date < entry_date:
                raise ValueError(
                    f"watch_pool[{idx}] exit_date({exit_date}) 不能早于 entry_date({entry_date})"
                )
        else:
            if (
                exit_date is not None
                or exit_reason is not None
                or exit_hfq_close is not None
            ):
                raise ValueError(
                    f"watch_pool[{idx}] {watch_status} 状态禁止携带 exit_date / exit_reason / exit_hfq_close"
                )

        stop_loss_pct = _validate_optional_exit_pct(
            row.get("stop_loss_pct"), f"watch_pool[{idx}].stop_loss_pct"
        )
        max_drawdown_exit_pct = _validate_optional_exit_pct(
            row.get("max_drawdown_exit_pct"), f"watch_pool[{idx}].max_drawdown_exit_pct"
        )
        exit_on_ma20_break = _parse_bool_param(row.get("exit_on_ma20_break"), False)
        max_hold_sessions = _validate_optional_max_hold(row.get("max_hold_sessions"))
        exit_triggers_summary = row.get("exit_triggers_summary")
        if exit_triggers_summary is not None and not isinstance(
            exit_triggers_summary, str
        ):
            raise ValueError(
                f"watch_pool[{idx}].exit_triggers_summary 必须为字符串或 null"
            )

        # 如载荷携带可选警报掩码（非标准导出），先校验其范围与位图子集不变式；实际落库仍归零 UNEVALUATED
        if "alert_flags" in row or "alert_valid_mask" in row:
            af = row.get("alert_flags", 0)
            av = row.get("alert_valid_mask", 0)
            if (
                isinstance(af, bool)
                or isinstance(av, bool)
                or not isinstance(af, int)
                or not isinstance(av, int)
                or af < 0
                or av < 0
                or af > 2_147_483_647
                or av > 2_147_483_647
                or (af & ~av) != 0
            ):
                raise ValueError(
                    f"watch_pool[{idx}] 携带的 alert_flags/alert_valid_mask 违反 32 位整数或位图子集约束"
                )

        created_ts = _parse_optional_timestamp(
            row.get("created_at"), f"watch_pool[{idx}].created_at"
        )
        updated_ts = _parse_optional_timestamp(
            row.get("updated_at"), f"watch_pool[{idx}].updated_at"
        )

        biz_key = (
            ts_code,
            strategy_track,
            entry_source,
            strategy_id,
            entry_date,
            episode_id or "",
        )
        if watch_status != "UNDONE":
            if biz_key in seen_active_biz_keys:
                raise ValueError(f"备份包内 watch_pool 存在重复业务键：{biz_key}")
            seen_active_biz_keys.add(biz_key)
        else:
            if created_ts is None:
                raise ValueError(
                    f"watch_pool[{idx}] UNDONE 撤销记录必须包含 created_at 时间戳以保障恢复幂等"
                )
            undone_key = (biz_key, created_ts.astimezone(_SHANGHAI_TZ).isoformat())
            if undone_key in seen_undone_keys:
                raise ValueError(
                    f"备份包内 watch_pool 存在重复的 UNDONE 记录：{biz_key}"
                )
            seen_undone_keys.add(undone_key)

        norm_watch_pool.append(
            {
                "backup_watch_ref": raw_ref,
                "biz_key": biz_key,
                "ts_code": ts_code,
                "episode_id": episode_id,
                "strategy_track": strategy_track,
                "entry_source": entry_source,
                "strategy_id": strategy_id,
                "entry_date": entry_date,
                "entry_raw_close": entry_raw_close,
                "entry_hfq_close": entry_hfq_close,
                "entry_reason": entry_reason,
                "user_note": user_note,
                "watch_status": watch_status,
                "d2_state": d2_state,
                "exit_date": exit_date,
                "exit_hfq_close": exit_hfq_close,
                "exit_reason": exit_reason,
                "stop_loss_pct": stop_loss_pct,
                "max_drawdown_exit_pct": max_drawdown_exit_pct,
                "exit_on_ma20_break": exit_on_ma20_break,
                "max_hold_sessions": max_hold_sessions,
                "exit_triggers_summary": exit_triggers_summary,
                "created_at": created_ts,
                "updated_at": updated_ts,
            }
        )

    # 3. 校验 watch_notes（严格拦截孤儿笔记）
    norm_watch_notes: list[dict[str, Any]] = []
    for idx, row in enumerate(raw_watch_notes):
        if not isinstance(row, dict):
            _invalid_param(f"watch_notes[{idx}] 必须为对象")
        raw_ref = row.get("backup_watch_ref")
        if (
            isinstance(raw_ref, bool)
            or not isinstance(raw_ref, int)
            or raw_ref not in seen_refs
        ):
            raise ValueError(
                f"watch_notes[{idx}].backup_watch_ref({raw_ref}) 未匹配到备份包内的观察池记录（拒绝孤儿笔记）"
            )
        note_date = _parse_date_param(
            row.get("note_date"), f"watch_notes[{idx}].note_date", required=True
        )
        assert note_date is not None
        content = row.get("content")
        if not isinstance(content, str) or not content.strip():
            raise ValueError(f"watch_notes[{idx}].content 必须为非空白字符串")
        norm_watch_notes.append(
            {
                "backup_watch_ref": raw_ref,
                "note_date": note_date,
                "content": content.strip(),
                "created_at": _parse_optional_timestamp(
                    row.get("created_at"), f"watch_notes[{idx}].created_at"
                ),
                "updated_at": _parse_optional_timestamp(
                    row.get("updated_at"), f"watch_notes[{idx}].updated_at"
                ),
            }
        )

    return (
        norm_watchlist,
        norm_watch_pool,
        norm_watch_notes,
        conflict_mode,
        dry_run,
        computed_checksum,
    )


def _restore_assets_with_conn(
    conn: psycopg.Connection[Any],
    *,
    norm_watchlist: list[dict[str, Any]],
    norm_watch_pool: list[dict[str, Any]],
    norm_watch_notes: list[dict[str, Any]],
    conflict_mode: str,
    dry_run: bool,
    checksum_sha256: str,
    owns_transaction: bool,
) -> dict[str, Any]:
    active = get_active_snapshot(conn)
    conflicts: list[dict[str, Any]] = []
    summary = {
        "user_watchlist": {"inserted": 0, "skipped": 0},
        "watch_pool": {"inserted": 0, "skipped": 0},
        "watch_notes": {"inserted": 0, "skipped": 0},
    }

    with conn.cursor() as cur:
        # 事务级互斥锁防并发资产恢复竞态（事务结束自动释放）
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (ASSETS_RESTORE_XACT_LOCK_KEY,))

        # 读取目标库现存主键与业务键
        cur.execute("SELECT ts_code, group_name FROM stock.user_watchlist")
        existing_wl: set[tuple[str, str]] = {
            (str(r[0]), str(r[1])) for r in cur.fetchall()
        }

        cur.execute(
            """
            SELECT watch_id, ts_code, strategy_track, entry_source, strategy_id,
                   entry_date, COALESCE(episode_id, ''), watch_status, created_at
            FROM stock.watch_pool
            """
        )
        existing_active_wp: dict[tuple[str, str, str, str, date, str], int] = {}
        existing_undone_wp: dict[
            tuple[tuple[str, str, str, str, date, str], str], int
        ] = {}
        for r in cur.fetchall():
            wid = int(r[0])
            bkey = (
                str(r[1]),
                str(r[2]),
                str(r[3]),
                str(r[4] or ""),
                r[5],
                str(r[6] or ""),
            )
            st = str(r[7])
            if st != "UNDONE":
                existing_active_wp[bkey] = wid
            else:
                c_iso = (
                    r[8].astimezone(_SHANGHAI_TZ).isoformat()
                    if isinstance(r[8], datetime)
                    else str(r[8])
                )
                existing_undone_wp[(bkey, c_iso)] = wid

        # 预检测冲突
        for row in norm_watchlist:
            k = (row["ts_code"], row["group_name"])
            if k in existing_wl:
                conflicts.append(
                    {
                        "table": "user_watchlist",
                        "key": {
                            "ts_code": row["ts_code"],
                            "group_name": row["group_name"],
                        },
                        "reason": "SAME_WATCHLIST_KEY_EXISTS",
                    }
                )
        for row in norm_watch_pool:
            if row["watch_status"] != "UNDONE":
                if row["biz_key"] in existing_active_wp:
                    conflicts.append(
                        {
                            "table": "watch_pool",
                            "backup_watch_ref": row["backup_watch_ref"],
                            "key": {
                                "ts_code": row["ts_code"],
                                "strategy_track": row["strategy_track"],
                                "entry_source": row["entry_source"],
                                "strategy_id": row["strategy_id"],
                                "entry_date": row["entry_date"].isoformat(),
                                "episode_id": row["episode_id"],
                            },
                            "existing_watch_id": existing_active_wp[row["biz_key"]],
                            "reason": "SAME_WATCH_POOL_BIZ_KEY_EXISTS",
                        }
                    )
            else:
                c_ts = row["created_at"]
                c_iso = (
                    c_ts.astimezone(_SHANGHAI_TZ).isoformat()
                    if isinstance(c_ts, datetime)
                    else ""
                )
                if (row["biz_key"], c_iso) in existing_undone_wp:
                    conflicts.append(
                        {
                            "table": "watch_pool",
                            "backup_watch_ref": row["backup_watch_ref"],
                            "key": {
                                "ts_code": row["ts_code"],
                                "entry_date": row["entry_date"].isoformat(),
                                "watch_status": "UNDONE",
                            },
                            "existing_watch_id": existing_undone_wp[
                                (row["biz_key"], c_iso)
                            ],
                            "reason": "SAME_UNDONE_WATCH_EXISTS",
                        }
                    )

        if conflict_mode == "FAIL" and conflicts:
            if owns_transaction:
                conn.rollback()
            raise AssetsRestoreConflictError(
                f"检测到 {len(conflicts)} 处个人资产唯一键冲突，conflict_mode=FAIL 已整事务中止",
                conflicts=conflicts,
                summary=summary,
            )

        # 使用 SAVEPOINT 执行真实插入并验证全部 PG CHECK / FK 约束；dry_run 结束后回滚 SAVEPOINT
        cur.execute("SAVEPOINT sp_assets_restore")
        try:
            # 1. 恢复 user_watchlist
            for row in norm_watchlist:
                k = (row["ts_code"], row["group_name"])
                if k in existing_wl:
                    summary["user_watchlist"]["skipped"] += 1
                    continue
                cur.execute(
                    """
                    INSERT INTO stock.user_watchlist (
                        ts_code, group_name, sort_order, user_note, source_tag,
                        created_at, updated_at
                    ) VALUES (
                        %s, %s, %s, %s, 'RESTORE',
                        COALESCE(%s, NOW()), COALESCE(%s, NOW())
                    )
                    """,
                    (
                        row["ts_code"],
                        row["group_name"],
                        row["sort_order"],
                        row["user_note"],
                        row["created_at"],
                        row["updated_at"],
                    ),
                )
                existing_wl.add(k)
                summary["user_watchlist"]["inserted"] += 1

            # 2. 恢复 watch_pool 并建立 backup_watch_ref -> 目标库 watch_id 映射
            ref_to_watch_id: dict[int, int] = {}
            for row in norm_watch_pool:
                ref = row["backup_watch_ref"]
                if row["watch_status"] != "UNDONE":
                    if row["biz_key"] in existing_active_wp:
                        ref_to_watch_id[ref] = existing_active_wp[row["biz_key"]]
                        summary["watch_pool"]["skipped"] += 1
                        continue
                else:
                    c_ts = row["created_at"]
                    c_iso = (
                        c_ts.astimezone(_SHANGHAI_TZ).isoformat()
                        if isinstance(c_ts, datetime)
                        else ""
                    )
                    if (row["biz_key"], c_iso) in existing_undone_wp:
                        ref_to_watch_id[ref] = existing_undone_wp[
                            (row["biz_key"], c_iso)
                        ]
                        summary["watch_pool"]["skipped"] += 1
                        continue

                # 恢复时重置派生跟踪态为 UNEVALUATED 且不写入 request_idempotency_key
                cur.execute(
                    """
                    INSERT INTO stock.watch_pool (
                        ts_code, episode_id, strategy_track, entry_source, strategy_id,
                        entry_date, entry_raw_close, entry_hfq_close, entry_reason, user_note,
                        watch_status, d2_state, alert_flags, alert_valid_mask, track_signal_status,
                        exit_date, exit_hfq_close, exit_reason,
                        request_idempotency_key,
                        stop_loss_pct, max_drawdown_exit_pct, exit_on_ma20_break,
                        max_hold_sessions, last_synced_snapshot_seq, exit_triggers_summary,
                        created_at, updated_at
                    ) VALUES (
                        %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s,
                        %s, %s, 0, 0, 'UNEVALUATED',
                        %s, %s, %s,
                        NULL,
                        %s, %s, %s,
                        %s, NULL, %s,
                        COALESCE(%s, NOW()), COALESCE(%s, NOW())
                    )
                    RETURNING watch_id
                    """,
                    (
                        row["ts_code"],
                        row["episode_id"],
                        row["strategy_track"],
                        row["entry_source"],
                        row["strategy_id"],
                        row["entry_date"],
                        row["entry_raw_close"],
                        row["entry_hfq_close"],
                        row["entry_reason"],
                        row["user_note"],
                        row["watch_status"],
                        row["d2_state"],
                        row["exit_date"],
                        row["exit_hfq_close"],
                        row["exit_reason"],
                        row["stop_loss_pct"],
                        row["max_drawdown_exit_pct"],
                        row["exit_on_ma20_break"],
                        row["max_hold_sessions"],
                        row["exit_triggers_summary"],
                        row["created_at"],
                        row["updated_at"],
                    ),
                )
                new_wid = int(cur.fetchone()[0])
                ref_to_watch_id[ref] = new_wid
                if row["watch_status"] != "UNDONE":
                    existing_active_wp[row["biz_key"]] = new_wid
                else:
                    c_ts = row["created_at"]
                    c_iso = (
                        c_ts.astimezone(_SHANGHAI_TZ).isoformat()
                        if isinstance(c_ts, datetime)
                        else ""
                    )
                    existing_undone_wp[(row["biz_key"], c_iso)] = new_wid
                summary["watch_pool"]["inserted"] += 1

            # 3. 恢复 watch_notes（按 (target_watch_id, note_date, content) 精确幂等去重）
            target_wids = sorted(set(ref_to_watch_id.values()))
            existing_notes: set[tuple[int, date, str]] = set()
            if target_wids:
                cur.execute(
                    """
                    SELECT watch_id, note_date, content
                    FROM stock.watch_notes
                    WHERE watch_id = ANY(%s)
                    """,
                    (target_wids,),
                )
                existing_notes = {
                    (int(r[0]), r[1], str(r[2]).strip()) for r in cur.fetchall()
                }

            for note in norm_watch_notes:
                target_wid = ref_to_watch_id[note["backup_watch_ref"]]
                nkey = (target_wid, note["note_date"], note["content"])
                if nkey in existing_notes:
                    summary["watch_notes"]["skipped"] += 1
                    continue
                cur.execute(
                    """
                    INSERT INTO stock.watch_notes (
                        watch_id, note_date, content, created_at, updated_at
                    ) VALUES (
                        %s, %s, %s, COALESCE(%s, NOW()), COALESCE(%s, NOW())
                    )
                    """,
                    (
                        target_wid,
                        note["note_date"],
                        note["content"],
                        note["created_at"],
                        note["updated_at"],
                    ),
                )
                existing_notes.add(nkey)
                summary["watch_notes"]["inserted"] += 1

            if dry_run:
                cur.execute("ROLLBACK TO SAVEPOINT sp_assets_restore")
            cur.execute("RELEASE SAVEPOINT sp_assets_restore")
        except Exception:
            cur.execute("ROLLBACK TO SAVEPOINT sp_assets_restore")
            cur.execute("RELEASE SAVEPOINT sp_assets_restore")
            if owns_transaction:
                conn.rollback()
            raise

    if owns_transaction:
        if dry_run:
            conn.rollback()
        else:
            conn.commit()

    return build_envelope(
        {
            "backup_format_version": ASSETS_BACKUP_FORMAT_VERSION,
            "checksum_sha256": checksum_sha256,
            "conflict_mode": conflict_mode,
            "dry_run": dry_run,
            "committed": not dry_run,
            "summary": summary,
            "conflicts_count": len(conflicts),
            "conflicts": conflicts,
            "track_sync_notice": (
                "个人资产已通过事务恢复，派生日轨（watch_daily_track）与警报掩码按合同重置为 UNEVALUATED，"
                "将在下次盘后日更或同步时按最新数据湖重算。"
            ),
        },
        snapshot_seq=active.snapshot_seq if active is not None else 0,
        trade_date=active.latest_trade_date if active is not None else None,
        schema_contract_version=(
            active.schema_contract_version if active is not None else None
        ),
        state="READY",
    )


def post_assets_restore(
    ctx: Any,
    body: dict[str, Any],
    *,
    conn: psycopg.Connection[Any] | None = None,
) -> dict[str, Any]:
    """POST /api/assets/restore：校验并事务化恢复个人研究资产包。"""
    (
        norm_watchlist,
        norm_watch_pool,
        norm_watch_notes,
        conflict_mode,
        dry_run,
        checksum_sha256,
    ) = _validate_and_normalize_backup_payload(body)

    if conn is not None:
        return _restore_assets_with_conn(
            conn,
            norm_watchlist=norm_watchlist,
            norm_watch_pool=norm_watch_pool,
            norm_watch_notes=norm_watch_notes,
            conflict_mode=conflict_mode,
            dry_run=dry_run,
            checksum_sha256=checksum_sha256,
            owns_transaction=False,
        )

    with connect_pg(config=ctx.config, dsn=ctx.dsn, read_only=False) as rw_conn:
        return _restore_assets_with_conn(
            rw_conn,
            norm_watchlist=norm_watchlist,
            norm_watch_pool=norm_watch_pool,
            norm_watch_notes=norm_watch_notes,
            conflict_mode=conflict_mode,
            dry_run=dry_run,
            checksum_sha256=checksum_sha256,
            owns_transaction=True,
        )


__all__ = [
    "ASSETS_BACKUP_FORMAT_VERSION",
    "AssetsRestoreConflictError",
    "compute_assets_checksum",
    "get_assets_backup",
    "post_assets_restore",
]
