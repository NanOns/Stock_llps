"""Tushare Pro V2 运行配置加载、同盘强校验、制度日历读取与脱敏 Token 管理。"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from stock_a.application.runtime_config import load_runtime_config
from stock_a.contracts.loader import load_market_reference_indices_contract

PRO_V2_TARGET_DB = "stock_a_v2"
PRO_V2_TARGET_SCHEMA = "stock"
PRO_V2_RUNTIME_CONTRACT = "STOCK-A-PRO-V2-RUNTIME/R1"
PRO_V2_REGIME_CONTRACT = "STOCK-A-PRO-V2-REGIME-CALENDAR/R1"
_TOKEN_ENV_NAME = "STOCK_A_TUSHARE_TOKEN"


class ProV2ConfigError(ValueError):
    """Tushare Pro V2 配置校验失败异常，携带稳定错误码。"""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class RegimeCalendarContract:
    """制度变更日历与初始化起点强类型视图（零硬编码日期）。"""

    fundamentals_start: date
    dividend_start: date
    market_daily_start: date
    formal_research_start: date
    registration_main_board_effective: date
    stamp_duty_halved_effective: date
    hsgt_net_buy_discontinued_effective: date
    st_limit_10pct_effective: date
    open_end_date: date
    stamp_duty_before_halved: float
    stamp_duty_on_or_after_halved: float


@dataclass(frozen=True)
class ProV2PostgresConfig:
    """独立新库 stock_a_v2 连接参数（不含密码明文）。"""

    host: str
    port: int
    database: str
    business_schema: str
    business_login: str


@dataclass(frozen=True)
class ProV2TusharePolicy:
    """Tushare Pro 2000 积分限流与配额护栏配置。"""

    tier_points: int
    max_calls_per_minute: int
    daily_quota_limit: int
    timeout_seconds: int
    minute_cooldown_seconds: int


@dataclass(frozen=True)
class ProV2DuckDBPolicy:
    """进程唯一纯内存 DuckDB 游标池配置。"""

    threads: int
    memory_limit: str
    lease_ttl_seconds: int


@dataclass(frozen=True)
class ProV2SnapshotGCPolicy:
    """不可变快照延迟安全回收策略。"""

    min_keep_generations: int
    same_day_grace_minutes: int
    grace_hours: int


@dataclass(frozen=True)
class ProV2Config:
    """Tushare Pro V2 全局不可变运行配置。"""

    enabled: bool
    workspace_root: Path
    config_root: Path
    private_root: Path
    lake_root: Path
    raw_root: Path
    derived_root: Path
    snapshots_root: Path
    staging_root: Path
    inbox_root: Path
    trash_root: Path
    w1_freeze_root: Path
    duckdb_spill_root: Path
    tdx_root: Path
    postgresql: ProV2PostgresConfig
    tushare: ProV2TusharePolicy
    duckdb: ProV2DuckDBPolicy
    snapshot_gc: ProV2SnapshotGCPolicy
    regime_calendar: RegimeCalendarContract
    core_index_codes: tuple[str, ...]
    primary_index_code: str


def _parse_iso_date(raw: Any, label: str) -> date:
    if not isinstance(raw, str):
        raise ProV2ConfigError(
            "REGIME_DATE_INVALID", f"制度日历字段 {label} 必须为 ISO 日期字符串"
        )
    try:
        parsed = date.fromisoformat(raw)
    except ValueError as error:
        raise ProV2ConfigError(
            "REGIME_DATE_INVALID", f"制度日历字段 {label} 日期非法：{raw}"
        ) from error
    if parsed.isoformat() != raw:
        raise ProV2ConfigError(
            "REGIME_DATE_INVALID", f"制度日历字段 {label} 必须为 YYYY-MM-DD 格式"
        )
    return parsed


def _nearest_existing_ancestor(path: Path) -> Path:
    current = path.resolve(strict=False)
    while not current.exists():
        parent = current.parent
        if parent == current:
            raise ProV2ConfigError(
                "VOLUME_ROOT_MISSING", f"无法定位路径所属卷根：{path}"
            )
        current = parent
    return current


def validate_same_volume(staging_root: Path, snapshots_root: Path) -> tuple[int, int]:
    """强校验 _staging 与 snapshots 位于同一磁盘卷（st_dev 一致），保障原子 rename。"""
    staging_anchor = _nearest_existing_ancestor(staging_root)
    snapshots_anchor = _nearest_existing_ancestor(snapshots_root)
    staging_dev = os.stat(staging_anchor).st_dev
    snapshots_dev = os.stat(snapshots_anchor).st_dev
    if staging_dev != snapshots_dev:
        raise ProV2ConfigError(
            "CROSS_VOLUME_FORBIDDEN",
            f"_staging ({staging_root}) 与 snapshots ({snapshots_root}) 不在同一磁盘卷，禁止非原子跨盘发布",
        )
    return staging_dev, snapshots_dev


def load_regime_calendar_contract(config_root: Path) -> RegimeCalendarContract:
    """读取并校验 config/contracts/pro-v2-regime-calendar.json 制度日历合同。"""
    resolved_root = config_root.resolve(strict=True)
    target = (resolved_root / "contracts" / "pro-v2-regime-calendar.json").resolve(
        strict=True
    )
    try:
        target.relative_to(resolved_root)
    except ValueError as error:
        raise ProV2ConfigError(
            "REGIME_CONTRACT_OUTSIDE_ROOT", "制度日历合同路径跳出唯一配置根"
        ) from error
    doc = json.loads(target.read_text(encoding="utf-8"))
    if not isinstance(doc, dict) or doc.get("contract") != PRO_V2_REGIME_CONTRACT:
        raise ProV2ConfigError("REGIME_CONTRACT_INVALID", "制度日历合同标识不匹配")
    init_dates = doc.get("init_start_dates") or {}
    events = doc.get("regime_events") or {}
    sentinels = doc.get("sentinel_dates") or {}
    rates = doc.get("stamp_duty_rates") or {}
    return RegimeCalendarContract(
        fundamentals_start=_parse_iso_date(
            init_dates.get("fundamentals_start"), "fundamentals_start"
        ),
        dividend_start=_parse_iso_date(
            init_dates.get("dividend_start"), "dividend_start"
        ),
        market_daily_start=_parse_iso_date(
            init_dates.get("market_daily_start"), "market_daily_start"
        ),
        formal_research_start=_parse_iso_date(
            init_dates.get("formal_research_start"), "formal_research_start"
        ),
        registration_main_board_effective=_parse_iso_date(
            events.get("registration_main_board_effective"),
            "registration_main_board_effective",
        ),
        stamp_duty_halved_effective=_parse_iso_date(
            events.get("stamp_duty_halved_effective"), "stamp_duty_halved_effective"
        ),
        hsgt_net_buy_discontinued_effective=_parse_iso_date(
            events.get("hsgt_net_buy_discontinued_effective"),
            "hsgt_net_buy_discontinued_effective",
        ),
        st_limit_10pct_effective=_parse_iso_date(
            events.get("st_limit_10pct_effective"), "st_limit_10pct_effective"
        ),
        open_end_date=_parse_iso_date(sentinels.get("open_end_date"), "open_end_date"),
        stamp_duty_before_halved=float(rates["before_halved"]),
        stamp_duty_on_or_after_halved=float(rates["on_or_after_halved"]),
    )


def mask_secret(secret: str) -> str:
    """脱敏显示凭据前缀，绝不暴露完整密钥。"""
    if len(secret) <= 8:
        return "***"
    return f"{secret[:4]}***{secret[-2:]}"


def load_tushare_token(private_root: Path | None = None) -> str:
    """优先从环境变量 STOCK_A_TUSHARE_TOKEN 读取，否则从私密配置读取 Token（严禁打印明文）。"""
    env_token = os.environ.get(_TOKEN_ENV_NAME, "").strip()
    if env_token:
        return env_token
    if private_root is None:
        cfg = load_pro_v2_config(validate_volume=False)
        private_root = cfg.private_root
    resolved_private = private_root.resolve(strict=True)
    cred_path = (resolved_private / "tushare.credentials.json").resolve(strict=True)
    try:
        cred_path.relative_to(resolved_private)
    except ValueError as error:
        raise ProV2ConfigError(
            "TUSHARE_CRED_OUTSIDE_ROOT", "Tushare 凭据文件跳出私密配置目录"
        ) from error
    payload = json.loads(cred_path.read_text(encoding="utf-8"))
    token = str(payload.get("token") or "").strip() if isinstance(payload, dict) else ""
    if not token:
        raise ProV2ConfigError("TUSHARE_TOKEN_MISSING", "Tushare Token 缺失或为空")
    return token


def load_pro_v2_config(
    *,
    ensure_lake_dirs: bool = False,
    validate_volume: bool = True,
) -> ProV2Config:
    """加载并强校验 Tushare Pro V2 全套运行配置。"""
    runtime_cfg, _ = load_runtime_config()
    v2 = runtime_cfg.get("pro_v2")
    if not isinstance(v2, dict) or v2.get("contract") != PRO_V2_RUNTIME_CONTRACT:
        raise ProV2ConfigError(
            "PRO_V2_CONFIG_MISSING", "runtime.defaults.json 缺少有效的 pro_v2 配置节点"
        )
    paths = runtime_cfg["paths"]
    workspace_root = Path(paths["workspace_root"]).resolve(strict=True)
    config_root = Path(paths["configuration_root"]).resolve(strict=True)
    private_root = Path(paths["private_configuration_root"]).resolve(strict=True)
    lake_root = Path(v2["lake_root"])
    derived_root = lake_root / "derived"
    snapshots_root = derived_root / "snapshots"
    staging_root = derived_root / "_staging"
    if validate_volume:
        validate_same_volume(staging_root, snapshots_root)
    if ensure_lake_dirs:
        for directory in (
            lake_root / "raw",
            snapshots_root,
            staging_root,
            derived_root / "_inbox",
            derived_root / "_trash",
            derived_root / "w1_core_freeze",
            Path(v2["duckdb_spill_root"]),
        ):
            directory.mkdir(parents=True, exist_ok=True)
    pg_raw = v2["postgresql"]
    if (
        pg_raw.get("database") != PRO_V2_TARGET_DB
        or pg_raw.get("business_schema") != PRO_V2_TARGET_SCHEMA
    ):
        raise ProV2ConfigError(
            "PRO_V2_PG_TARGET_INVALID",
            "pro_v2.postgresql 必须固定指向 stock_a_v2.stock",
        )
    ts_raw = v2["tushare"]
    duck_raw = v2["duckdb"]
    gc_raw = v2["snapshot_gc"]
    regime_cal = load_regime_calendar_contract(config_root)
    idx_doc = load_market_reference_indices_contract(config_root)
    core_codes: list[str] = []
    primary_code = ""
    for entry in idx_doc["indices"]:
        if entry.get("enabled") and isinstance(entry.get("ts_code"), str):
            core_codes.append(entry["ts_code"])
            if entry.get("role") == "PRIMARY_MARKET":
                primary_code = entry["ts_code"]
    if not primary_code:
        raise ProV2ConfigError(
            "PRIMARY_INDEX_TS_CODE_MISSING", "核心参考指数目录缺少主指数 ts_code"
        )
    return ProV2Config(
        enabled=bool(v2.get("enabled", False)),
        workspace_root=workspace_root,
        config_root=config_root,
        private_root=private_root,
        lake_root=lake_root,
        raw_root=lake_root / "raw",
        derived_root=derived_root,
        snapshots_root=snapshots_root,
        staging_root=staging_root,
        inbox_root=derived_root / "_inbox",
        trash_root=derived_root / "_trash",
        w1_freeze_root=derived_root / "w1_core_freeze",
        duckdb_spill_root=Path(v2["duckdb_spill_root"]),
        tdx_root=Path(v2["tdx_root"]),
        postgresql=ProV2PostgresConfig(
            host=str(pg_raw["host"]),
            port=int(pg_raw["port"]),
            database=str(pg_raw["database"]),
            business_schema=str(pg_raw["business_schema"]),
            business_login=str(pg_raw["business_login"]),
        ),
        tushare=ProV2TusharePolicy(
            tier_points=int(ts_raw["tier_points"]),
            max_calls_per_minute=int(ts_raw["max_calls_per_minute"]),
            daily_quota_limit=int(ts_raw["daily_quota_limit"]),
            timeout_seconds=int(ts_raw["timeout_seconds"]),
            minute_cooldown_seconds=int(ts_raw["minute_cooldown_seconds"]),
        ),
        duckdb=ProV2DuckDBPolicy(
            threads=int(duck_raw["threads"]),
            memory_limit=str(duck_raw["memory_limit"]),
            lease_ttl_seconds=int(duck_raw["lease_ttl_seconds"]),
        ),
        snapshot_gc=ProV2SnapshotGCPolicy(
            min_keep_generations=int(gc_raw["min_keep_generations"]),
            same_day_grace_minutes=int(gc_raw["same_day_grace_minutes"]),
            grace_hours=int(gc_raw["grace_hours"]),
        ),
        regime_calendar=regime_cal,
        core_index_codes=tuple(core_codes),
        primary_index_code=primary_code,
    )
