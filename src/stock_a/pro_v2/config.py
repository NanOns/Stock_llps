"""Tushare Pro V2 运行配置加载、同盘强校验、制度日历读取与脱敏 Token 管理。"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import date
from functools import lru_cache
from pathlib import Path
from typing import Any

PRO_V2_TARGET_DB = "stock_a_v2"
PRO_V2_TARGET_SCHEMA = "stock"
PRO_V2_RUNTIME_CONTRACT = "STOCK-A-PRO-V2-RUNTIME/R1"
PRO_V2_REGIME_CONTRACT = "STOCK-A-PRO-V2-REGIME-CALENDAR/R1"
PRO_V2_INDICES_CONTRACT = "STOCK-A-MARKET-REFERENCE-INDICES/R1"
_RUNTIME_DEFAULTS_CONTRACT = "STOCK-A-RUNTIME-DEFAULTS/R10"
_TOKEN_ENV_NAME = "STOCK_A_TUSHARE_TOKEN"


def _locate_runtime_defaults_file() -> tuple[Path, Path]:
    """沿当前包目录向上定位唯一仓库配置槽位 config/runtime.defaults.json（零盘符硬编码、禁静默跨盘回退）。"""
    cursor = Path(__file__).resolve().parent
    while True:
        candidate_root = cursor / "config"
        candidate_file = candidate_root / "runtime.defaults.json"
        if candidate_file.is_file():
            return candidate_root, candidate_file
        if cursor.parent == cursor:
            raise ProV2ConfigError(
                "CONFIG_MISSING",
                "未能在当前程序根目录下找到唯一正式配置 config/runtime.defaults.json",
            )
        cursor = cursor.parent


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
    star_board_effective: date
    gem_registration_effective: date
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
    work_root: Path
    raw_root: Path
    derived_root: Path
    snapshots_root: Path
    staging_root: Path
    inbox_root: Path
    trash_root: Path
    duckdb_spill_root: Path
    tdx_root: Path
    postgresql: ProV2PostgresConfig
    tushare: ProV2TusharePolicy
    duckdb: ProV2DuckDBPolicy
    snapshot_gc: ProV2SnapshotGCPolicy
    regime_calendar: RegimeCalendarContract
    core_index_codes: tuple[str, ...]
    primary_index_code: str

    @property
    def raw_source_root(self) -> Path:
        """受控数据湖零损耗纯原始响应归档目录（Bronze：零删列/零删行/零改单位）。"""
        return self.lake_root / "raw_source"

    @property
    def raw_source_inbox_root(self) -> Path:
        """受控临时工作区内的原始响应无锁暂存分片目录。"""
        return self.inbox_root / "_raw_source"


def _parse_iso_date(raw: Any, label: str) -> date:
    if not isinstance(raw, str):
        raise ProV2ConfigError(
            "REGIME_DATE_INVALID", f"制度日历字段 {label} 须为 ISO 日期"
        )
    try:
        parsed = date.fromisoformat(raw)
    except ValueError as err:
        raise ProV2ConfigError(
            "REGIME_DATE_INVALID", f"制度日历日期非法：{label}={raw}"
        ) from err
    if parsed.isoformat() != raw:
        raise ProV2ConfigError(
            "REGIME_DATE_INVALID", f"制度日历日期须为 YYYY-MM-DD：{label}"
        )
    return parsed


def _nearest_existing_ancestor(path: Path) -> Path:
    cur = path.resolve(strict=False)
    while not cur.exists():
        if cur.parent == cur:
            raise ProV2ConfigError(
                "VOLUME_ROOT_MISSING", f"无法定位路径所属卷根：{path}"
            )
        cur = cur.parent
    return cur


def validate_same_volume(staging_root: Path, snapshots_root: Path) -> tuple[int, int]:
    """强校验临时目录（_staging/_trash）与 snapshots 位于同一磁盘卷（st_dev 一致），保障原子 rename。"""
    s_dev = os.stat(_nearest_existing_ancestor(staging_root)).st_dev
    t_dev = os.stat(_nearest_existing_ancestor(snapshots_root)).st_dev
    if s_dev != t_dev:
        raise ProV2ConfigError(
            "CROSS_VOLUME_FORBIDDEN",
            f"{staging_root.name} ({staging_root}) 与 {snapshots_root.name} ({snapshots_root}) 不在同一磁盘卷",
        )
    return s_dev, t_dev


def load_regime_calendar_contract(config_root: Path) -> RegimeCalendarContract:
    """读取并校验 config/contracts/pro-v2-regime-calendar.json 制度日历合同。"""
    root = config_root.resolve(strict=True)
    target = (root / "contracts" / "pro-v2-regime-calendar.json").resolve(strict=True)
    try:
        target.relative_to(root)
    except ValueError as err:
        raise ProV2ConfigError(
            "REGIME_CONTRACT_OUTSIDE_ROOT", "制度日历路径跳出配置根"
        ) from err
    doc = json.loads(target.read_text(encoding="utf-8"))
    if not isinstance(doc, dict) or doc.get("contract") != PRO_V2_REGIME_CONTRACT:
        raise ProV2ConfigError("REGIME_CONTRACT_INVALID", "制度日历合同标识不匹配")
    ini, ev, sen, r = (
        doc.get("init_start_dates") or {},
        doc.get("regime_events") or {},
        doc.get("sentinel_dates") or {},
        doc.get("stamp_duty_rates") or {},
    )
    return RegimeCalendarContract(
        fundamentals_start=_parse_iso_date(
            ini.get("fundamentals_start"), "fundamentals_start"
        ),
        dividend_start=_parse_iso_date(ini.get("dividend_start"), "dividend_start"),
        market_daily_start=_parse_iso_date(
            ini.get("market_daily_start"), "market_daily_start"
        ),
        formal_research_start=_parse_iso_date(
            ini.get("formal_research_start"), "formal_research_start"
        ),
        star_board_effective=_parse_iso_date(
            ev.get("star_board_effective"), "star_board_effective"
        ),
        gem_registration_effective=_parse_iso_date(
            ev.get("gem_registration_effective"), "gem_registration_effective"
        ),
        registration_main_board_effective=_parse_iso_date(
            ev.get("registration_main_board_effective"),
            "registration_main_board_effective",
        ),
        stamp_duty_halved_effective=_parse_iso_date(
            ev.get("stamp_duty_halved_effective"), "stamp_duty_halved_effective"
        ),
        hsgt_net_buy_discontinued_effective=_parse_iso_date(
            ev.get("hsgt_net_buy_discontinued_effective"),
            "hsgt_net_buy_discontinued_effective",
        ),
        st_limit_10pct_effective=_parse_iso_date(
            ev.get("st_limit_10pct_effective"), "st_limit_10pct_effective"
        ),
        open_end_date=_parse_iso_date(sen.get("open_end_date"), "open_end_date"),
        stamp_duty_before_halved=float(r["before_halved"]),
        stamp_duty_on_or_after_halved=float(r["on_or_after_halved"]),
    )


def mask_secret(secret: str) -> str:
    """脱敏显示凭据前缀，绝不暴露完整密钥。"""
    return "***" if len(secret) <= 8 else f"{secret[:4]}***{secret[-2:]}"


def load_tushare_token(private_root: Path | None = None) -> str:
    """优先从环境变量 STOCK_A_TUSHARE_TOKEN 读取，否则从私密配置读取 Token（严禁打印明文）。"""
    env_token = os.environ.get(_TOKEN_ENV_NAME, "").strip()
    if env_token:
        return env_token
    try:
        root = (
            private_root or load_pro_v2_config(validate_volume=False).private_root
        ).resolve(strict=True)
        cred_path = (root / "tushare.credentials.json").resolve(strict=True)
        cred_path.relative_to(root)
    except ValueError as err:
        raise ProV2ConfigError(
            "TUSHARE_CRED_OUTSIDE_ROOT", "Tushare 凭据文件跳出私密目录"
        ) from err
    except OSError as err:
        raise ProV2ConfigError(
            "TUSHARE_CRED_MISSING", f"Tushare 凭据文件无法访问：{err}"
        ) from err
    try:
        payload = json.loads(cred_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as err:
        raise ProV2ConfigError(
            "TUSHARE_CRED_INVALID", f"Tushare 凭据 JSON 无法解析：{err}"
        ) from err
    raw_token = payload.get("token") if isinstance(payload, dict) else None
    if not isinstance(raw_token, str) or not raw_token.strip():
        raise ProV2ConfigError(
            "TUSHARE_TOKEN_MISSING", "Tushare Token 缺失、非字符串或为空"
        )
    return raw_token.strip()


def _reject_json_constant(value: str) -> Any:
    raise ValueError(f"JSON 禁止非标准常量：{value}")


def _load_runtime_defaults_json() -> dict[str, Any]:
    """独立读取并核验唯一正式配置文件 config/runtime.defaults.json（零旧链应用层依赖）。"""
    raw_config_root, raw_config_file = _locate_runtime_defaults_file()
    try:
        config_root = raw_config_root.resolve(strict=True)
        config_path = raw_config_file.resolve(strict=True)
        config_path.relative_to(config_root)
    except ValueError as err:
        raise ProV2ConfigError(
            "CONFIG_PATH_REJECTED", "正式配置文件经链接跳出唯一配置根"
        ) from err
    except OSError as err:
        raise ProV2ConfigError(
            "CONFIG_MISSING", f"唯一正式运行配置无法访问：{err}"
        ) from err
    if not config_path.is_file():
        raise ProV2ConfigError("CONFIG_MISSING", "唯一正式运行配置不是普通文件")
    try:
        doc = json.loads(
            config_path.read_text(encoding="utf-8"),
            parse_constant=_reject_json_constant,
        )
    except (OSError, UnicodeError, ValueError) as err:
        raise ProV2ConfigError(
            "CONFIG_INVALID_JSON", f"正式运行配置 JSON 解析失败：{err}"
        ) from err
    if not isinstance(doc, dict) or doc.get("contract") != _RUNTIME_DEFAULTS_CONTRACT:
        raise ProV2ConfigError(
            "CONFIG_CONTRACT_INVALID",
            f"runtime.defaults.json 合同标识不匹配（期望 {_RUNTIME_DEFAULTS_CONTRACT}）",
        )
    return doc


def _load_market_reference_indices_json(config_root: Path) -> dict[str, Any]:
    """独立读取并核验 config/contracts/market-reference-indices.json（零旧链 contracts 依赖）。"""
    try:
        root = config_root.resolve(strict=True)
        target = (root / "contracts" / "market-reference-indices.json").resolve(
            strict=True
        )
        target.relative_to(root)
    except ValueError as err:
        raise ProV2ConfigError(
            "INDICES_CONTRACT_OUTSIDE_ROOT", "参考指数合同路径跳出配置根"
        ) from err
    except OSError as err:
        raise ProV2ConfigError(
            "INDICES_CONTRACT_MISSING", f"参考指数合同无法访问：{err}"
        ) from err
    try:
        doc = json.loads(
            target.read_text(encoding="utf-8"),
            parse_constant=_reject_json_constant,
        )
    except (OSError, UnicodeError, ValueError) as err:
        raise ProV2ConfigError(
            "INDICES_CONTRACT_INVALID", f"参考指数合同 JSON 解析失败：{err}"
        ) from err
    if (
        not isinstance(doc, dict)
        or doc.get("contract") != PRO_V2_INDICES_CONTRACT
        or not isinstance(doc.get("indices"), list)
    ):
        raise ProV2ConfigError(
            "INDICES_CONTRACT_INVALID",
            f"market-reference-indices.json 合同标识或 indices 节点非法",
        )
    return doc


def _require_pos_int(raw: Any, label: str, *, min_value: int = 1) -> int:
    if type(raw) is not int or raw < min_value:
        raise ProV2ConfigError(
            "PRO_V2_PARAM_INVALID", f"配置项 {label} 必须是 >= {min_value} 的整数"
        )
    return raw


def load_pro_v2_config(
    *, ensure_lake_dirs: bool = False, validate_volume: bool = True
) -> ProV2Config:
    """加载并强校验 Tushare Pro V2 全套运行配置。"""
    runtime_cfg = _load_runtime_defaults_json()
    v2 = runtime_cfg.get("pro_v2")
    if not isinstance(v2, dict) or v2.get("contract") != PRO_V2_RUNTIME_CONTRACT:
        raise ProV2ConfigError(
            "PRO_V2_CONFIG_MISSING", "runtime.defaults.json 缺少 pro_v2 节点"
        )
    paths = runtime_cfg["paths"]
    workspace_root = Path(paths["workspace_root"]).resolve(strict=True)
    config_root = Path(paths["configuration_root"]).resolve(strict=True)
    private_rel = (
        runtime_cfg.get("configuration_policy", {})
        .get("private_files", {})
        .get("root", "private")
    )
    private_root = (config_root / str(private_rel)).resolve(strict=True)
    lake_root_raw = v2.get("lake_root")
    if not isinstance(lake_root_raw, str) or not lake_root_raw.strip():
        raise ProV2ConfigError(
            "PRO_V2_LAKE_ROOT_MISSING",
            "runtime.defaults.json 缺少必填项 pro_v2.lake_root",
        )
    work_root_raw = v2.get("work_root")
    if not isinstance(work_root_raw, str) or not work_root_raw.strip():
        raise ProV2ConfigError(
            "PRO_V2_WORK_ROOT_MISSING",
            "runtime.defaults.json 缺少必填项 pro_v2.work_root（严禁静默回退）",
        )
    lake_root = Path(lake_root_raw.strip())
    work_root = Path(work_root_raw.strip())
    lake_resolved = lake_root.resolve(strict=False)
    work_resolved = work_root.resolve(strict=False)
    if (
        work_resolved == lake_resolved
        or work_resolved.is_relative_to(lake_resolved)
        or lake_resolved.is_relative_to(work_resolved)
    ):
        raise ProV2ConfigError(
            "PRO_V2_WORK_ROOT_OVERLAP",
            f"pro_v2.work_root ({work_root}) 与 pro_v2.lake_root ({lake_root}) 必须物理分离且不得互相包含",
        )
    derived = lake_root / "derived"
    snapshots_root = derived / "snapshots"
    staging_root = work_root / "_staging"
    inbox_root = work_root / "_inbox"
    trash_root = work_root / "_trash"
    if validate_volume:
        validate_same_volume(staging_root, snapshots_root)
        validate_same_volume(trash_root, snapshots_root)
    if ensure_lake_dirs:
        for d in (
            lake_root / "raw",
            lake_root / "raw_source",
            snapshots_root,
            staging_root,
            inbox_root,
            trash_root,
            Path(v2["duckdb_spill_root"]),
        ):
            d.mkdir(parents=True, exist_ok=True)
    pg_raw = v2["postgresql"]
    if (
        pg_raw.get("database") != PRO_V2_TARGET_DB
        or pg_raw.get("business_schema") != PRO_V2_TARGET_SCHEMA
    ):
        raise ProV2ConfigError(
            "PRO_V2_PG_TARGET_INVALID", "pro_v2.postgresql 须固定指向 stock_a_v2.stock"
        )
    idx_doc = _load_market_reference_indices_json(config_root)
    enabled_items = [
        x
        for x in idx_doc["indices"]
        if x.get("enabled") and isinstance(x.get("ts_code"), str)
    ]
    primary_code = next(
        (x["ts_code"] for x in enabled_items if x.get("role") == "PRIMARY_MARKET"), ""
    )
    if not primary_code:
        raise ProV2ConfigError(
            "PRIMARY_INDEX_TS_CODE_MISSING", "核心参考指数目录缺少主指数 ts_code"
        )
    ts, dk, gc = v2["tushare"], v2["duckdb"], v2["snapshot_gc"]
    return ProV2Config(
        enabled=bool(v2.get("enabled", False)),
        workspace_root=workspace_root,
        config_root=config_root,
        private_root=private_root,
        lake_root=lake_root,
        work_root=work_root,
        raw_root=lake_root / "raw",
        derived_root=derived,
        snapshots_root=snapshots_root,
        staging_root=staging_root,
        inbox_root=inbox_root,
        trash_root=trash_root,
        duckdb_spill_root=Path(v2["duckdb_spill_root"]),
        tdx_root=Path(v2["tdx_root"]),
        postgresql=ProV2PostgresConfig(
            str(pg_raw["host"]),
            int(pg_raw["port"]),
            str(pg_raw["database"]),
            str(pg_raw["business_schema"]),
            str(pg_raw["business_login"]),
        ),
        tushare=ProV2TusharePolicy(
            _require_pos_int(ts.get("tier_points"), "tushare.tier_points"),
            _require_pos_int(
                ts.get("max_calls_per_minute"), "tushare.max_calls_per_minute"
            ),
            _require_pos_int(ts.get("daily_quota_limit"), "tushare.daily_quota_limit"),
            _require_pos_int(ts.get("timeout_seconds"), "tushare.timeout_seconds"),
            _require_pos_int(
                ts.get("minute_cooldown_seconds"), "tushare.minute_cooldown_seconds"
            ),
        ),
        duckdb=ProV2DuckDBPolicy(
            _require_pos_int(dk.get("threads"), "duckdb.threads"),
            str(dk["memory_limit"]),
            _require_pos_int(dk.get("lease_ttl_seconds"), "duckdb.lease_ttl_seconds"),
        ),
        snapshot_gc=ProV2SnapshotGCPolicy(
            _require_pos_int(
                gc.get("min_keep_generations"), "snapshot_gc.min_keep_generations"
            ),
            _require_pos_int(
                gc.get("same_day_grace_minutes"),
                "snapshot_gc.same_day_grace_minutes",
                min_value=0,
            ),
            _require_pos_int(
                gc.get("grace_hours"), "snapshot_gc.grace_hours", min_value=0
            ),
        ),
        regime_calendar=load_regime_calendar_contract(config_root),
        core_index_codes=tuple(x["ts_code"] for x in enabled_items),
        primary_index_code=primary_code,
    )


@lru_cache(maxsize=1)
def get_default_regime_calendar() -> RegimeCalendarContract:
    """从官方合同文件读取默认制度变更日历（零硬编码日期）。"""
    runtime_cfg = _load_runtime_defaults_json()
    config_root = Path(runtime_cfg["paths"]["configuration_root"]).resolve(strict=True)
    return load_regime_calendar_contract(config_root)


@lru_cache(maxsize=1)
def get_primary_market_index_code() -> str:
    """从官方市场参考指数合同读取唯一 PRIMARY_MARKET 趋势主轴基准代码（零硬编码代码）。"""
    runtime_cfg = _load_runtime_defaults_json()
    config_root = Path(runtime_cfg["paths"]["configuration_root"]).resolve(strict=True)
    idx_contract = _load_market_reference_indices_json(config_root)
    for item in idx_contract.get("indices", []):
        if item.get("enabled", True) and item.get("role") == "PRIMARY_MARKET":
            code = str(item.get("ts_code") or "").strip()
            if code:
                return code
    raise ProV2ConfigError(
        "PRO_V2_PRIMARY_INDEX_CONTRACT_MISSING",
        "market-reference-indices.json 缺少启用的 PRIMARY_MARKET 指数定义",
    )


@lru_cache(maxsize=1)
def get_style_scissor_index_codes() -> tuple[str, str]:
    """从官方市场参考指数合同读取大盘/小盘风格剪刀差指数对 (HS300, CSI1000)。"""
    runtime_cfg = _load_runtime_defaults_json()
    config_root = Path(runtime_cfg["paths"]["configuration_root"]).resolve(strict=True)
    idx_contract = _load_market_reference_indices_json(config_root)
    by_official = {
        str(item["official_code"]): str(item["ts_code"])
        for item in idx_contract.get("indices", [])
        if item.get("official_code") and item.get("ts_code")
    }
    for pair in idx_contract.get("style_spread_pairs", []):
        if pair.get("pair_id") == "LARGE_VS_SMALL_300_1000":
            left = by_official.get(str(pair["left_official_code"]))
            right = by_official.get(str(pair["right_official_code"]))
            if left and right:
                return left, right
    raise ProV2ConfigError(
        "PRO_V2_STYLE_SCISSOR_CONTRACT_MISSING",
        "market-reference-indices.json 缺少 LARGE_VS_SMALL_300_1000 风格剪刀差指数对",
    )


@lru_cache(maxsize=1)
def load_dev_server_binding() -> tuple[str, int]:
    """从 runtime.defaults.json 读取 DEV 本地服务绑定地址与端口（零硬编码端口）。"""
    runtime_cfg = _load_runtime_defaults_json()
    dev_srv = runtime_cfg.get("services", {}).get("development", {})
    host = str(dev_srv.get("host") or "").strip()
    port = dev_srv.get("port")
    if not host or type(port) is not int or port <= 0:
        raise ProV2ConfigError(
            "PRO_V2_DEV_SERVICE_CONFIG_INVALID",
            "runtime.defaults.json 缺少合法的 services.development.host/port",
        )
    return host, port
