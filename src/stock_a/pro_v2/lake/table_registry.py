"""全湖派生表与原始域的分区、日期列、业务唯一键、排序及契约元数据注册表（物理契约 v3.1，26 表）。"""

from __future__ import annotations

# 快照内按 year=YYYY 分区的派生表集合（已物理退役基线 5 表，新增 limit_daily_status）
YEAR_PARTITIONED_SNAPSHOT_TABLES: frozenset[str] = frozenset(
    {
        "price_features_by_sym",
        "daily_cross_section",
        "limit_events",
        "limit_daily_status",
        "sector_daily_metrics",
        "symbol_details/moneyflow_margin",
        "symbol_details/top_list_inst",
        "symbol_details/block_trade",
        "symbol_details/top10",
    }
)

# 派生表显式主日期列注册表（严禁猜测或退化为全表/整分区覆写）
TABLE_DATE_COL: dict[str, str] = {
    "dims/trade_cal": "trade_date",
    "dims/index_daily": "trade_date",
    "dims/security_alias_map": "effective_start",
    "dims/namechange": "start_date",
    "dims/sw_industry_members": "in_date",
    "price_features_by_sym": "trade_date",
    "daily_cross_section": "trade_date",
    "limit_events": "trade_date",
    "limit_daily_status": "trade_date",
    "limit_board_coverage_day": "trade_date",
    "sector_daily_metrics": "trade_date",
    "tdx_gn_today_only": "observed_date",
    "market_thermometer": "trade_date",
    "symbol_details/moneyflow_margin": "trade_date",
    "symbol_details/top_list_inst": "trade_date",
    "symbol_details/block_trade": "trade_date",
    "symbol_details/top10": "end_date",
    "symbol_details/fundamentals_pit": "pit_ann_date",
    "symbol_details/dividend": "ann_date",
    "symbol_details/forecast_express": "pit_ann_date",
    "symbol_details/holdernumber": "ann_date",
    "symbol_details/holdertrade": "ann_date",
    "symbol_details/pledge": "end_date",
    "symbol_details/repurchase": "ann_date",
}

# UPSERT_SYMBOL_DAY 显式替换键（复合键表按真实业务键替换，避免误删同股同日他项）
TABLE_SYMBOL_DAY_KEYS: dict[str, tuple[str, ...]] = {
    "dims/stock_basic": ("ts_code",),
    "dims/security_alias_map": (
        "canonical_security_id",
        "ts_code",
        "alias_code",
        "alias_name",
        "effective_start",
        "relation_kind",
    ),
    "dims/namechange": ("ts_code", "start_date", "ann_date"),
    "dims/sw_industry_classify": ("index_code",),
    "dims/sw_industry_members": ("ts_code", "in_date"),
    "price_features_by_sym": ("ts_code", "trade_date"),
    "daily_cross_section": ("ts_code", "trade_date"),
    "limit_events": ("ts_code", "trade_date"),
    "limit_daily_status": ("ts_code", "trade_date"),
    "symbol_details/moneyflow_margin": ("ts_code", "trade_date"),
    "symbol_details/top_list_inst": ("ts_code", "trade_date"),
    "symbol_details/block_trade": ("ts_code", "trade_date"),
    "symbol_details/top10": ("ts_code", "end_date", "ann_date", "holder_name"),
    "symbol_details/fundamentals_pit": (
        "ts_code",
        "end_date",
        "pit_ann_date",
        "update_flag",
    ),
    "symbol_details/dividend": (
        "ts_code",
        "end_date",
        "ann_date",
        "div_proc",
        "ex_date",
    ),
    "symbol_details/forecast_express": (
        "ts_code",
        "source_kind",
        "end_date",
        "pit_ann_date",
    ),
    "symbol_details/holdernumber": ("ts_code", "ann_date", "end_date"),
    "symbol_details/holdertrade": (
        "ts_code",
        "ann_date",
        "holder_name",
        "in_de",
        "change_vol",
        "begin_date",
        "close_date",
        "avg_price",
    ),
    "symbol_details/pledge": ("ts_code", "end_date"),
    "symbol_details/repurchase": ("ts_code", "ann_date", "proc", "end_date"),
}

# 不属于快照目录内的独立表集合
EXTERNAL_SNAPSHOT_TABLES: frozenset[str] = frozenset()

# 基础维表与按股/低频明细表：在 UPSERT_DATES 模式下强制改用业务主键 anti-join，绝不按日期整日抹除他股历史记录
ENTITY_KEY_UPSERT_TABLES: frozenset[str] = frozenset(
    {
        "dims/stock_basic",
        "dims/security_alias_map",
        "dims/namechange",
        "dims/sw_industry_classify",
        "dims/sw_industry_members",
        "symbol_details/top10",
        "symbol_details/fundamentals_pit",
        "symbol_details/dividend",
        "symbol_details/forecast_express",
        "symbol_details/holdernumber",
        "symbol_details/holdertrade",
        "symbol_details/pledge",
        "symbol_details/repurchase",
    }
)

# 跨契约升级（v2.7 -> v3.x）发生结构变更的核心派生表（严格禁止硬链复用旧契约历史分区）
V3_SCHEMA_CHANGED_TABLES: frozenset[str] = frozenset(
    {
        "price_features_by_sym",
        "daily_cross_section",
        "sector_daily_metrics",
        "limit_events",
        "limit_daily_status",
    }
)

# E06 跨契约升级（v3.0 -> v3.1）发生结构变更的派生表（补齐分红四日期，严格阻断硬链复用并强制从原始层重建）
V31_SCHEMA_CHANGED_TABLES: frozenset[str] = frozenset({"symbol_details/dividend"})


def get_contract_changed_tables(from_contract: str, to_contract: str) -> frozenset[str]:
    """返回跨物理契约升级时必须阻断硬链接复用并从原始层重建的变更表集合。"""
    if from_contract == to_contract:
        return frozenset()
    if from_contract == "v3.0" and to_contract == "v3.1":
        return V31_SCHEMA_CHANGED_TABLES
    if from_contract == "v2.7":
        return V3_SCHEMA_CHANGED_TABLES | V31_SCHEMA_CHANGED_TABLES
    return V3_SCHEMA_CHANGED_TABLES | V31_SCHEMA_CHANGED_TABLES


# 正式退役的基线 5 张旧派生表（门禁核验必须物理不存在）
V3_RETIRED_BASELINE_TABLES: frozenset[str] = frozenset(
    {
        "d1_structure_anchors",
        "d2_episode_state",
        "stock_near_miss",
        "r03_frozen_baskets",
        "stock_radar_events",
    }
)

# 各派生表的显式排序键与 RowGroup 大小契约
TABLE_SORT_AND_ROWGROUP: dict[str, tuple[tuple[str, ...], int]] = {
    "price_features_by_sym": (("ts_code", "trade_date"), 25_000),
    "daily_cross_section": (("trade_date", "ts_code"), 15_000),
    "limit_events": (("trade_date", "ts_code"), 25_000),
    "limit_daily_status": (("ts_code", "trade_date"), 25_000),
    "sector_daily_metrics": (("trade_date", "sector_level", "sector_code"), 25_000),
    "symbol_details/moneyflow_margin": (("ts_code", "trade_date"), 25_000),
    "symbol_details/top_list_inst": (("ts_code", "trade_date", "seq_no"), 25_000),
    "symbol_details/block_trade": (("ts_code", "trade_date", "row_seq"), 25_000),
    "symbol_details/top10": (("ts_code", "end_date", "ann_date"), 25_000),
}

# raw/ 中按 year=YYYY 分区存储的时序域
YEAR_PARTITIONED_RAW_DOMAINS: frozenset[str] = frozenset(
    {
        "daily",
        "adj_factor",
        "daily_basic",
        "index_daily",
        "stk_limit",
        "suspend_d",
        "moneyflow",
        "margin",
        "margin_detail",
        "top_list",
        "top_inst",
        "block_trade",
    }
)

# raw/ 单文件维表与低频全局表
SINGLE_FILE_RAW_DOMAINS: dict[str, str] = {
    "trade_cal": "trade_cal.parquet",
    "hk_trade_cal": "hk_trade_cal.parquet",
    "stock_basic": "stock_basic.parquet",
    "namechange": "namechange.parquet",
    "sw_industry_classify": "sw_industry_classify.parquet",
    "sw_industry_members": "sw_industry_members.parquet",
    "tdx_gn_members": "tdx_gn_members.parquet",
    "disclosure_date": "disclosure_date.parquet",
    "moneyflow_hsgt": "moneyflow_hsgt.parquet",
}
