"""全湖派生表与原始域的分区、日期列、业务唯一键及排序元数据注册表。"""

from __future__ import annotations

# 快照内按 year=YYYY 分区的派生表集合
YEAR_PARTITIONED_SNAPSHOT_TABLES: frozenset[str] = frozenset(
    {
        "price_features_by_sym",
        "daily_cross_section",
        "d1_structure_anchors",
        "d2_episode_state",
        "stock_radar_events",
        "stock_near_miss",
        "r03_frozen_baskets",
        "limit_events",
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
    "d1_structure_anchors": "created_date",
    "d2_episode_state": "trade_date",
    "stock_radar_events": "trade_date",
    "stock_near_miss": "trade_date",
    "r03_frozen_baskets": "trade_date",
    "limit_events": "trade_date",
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
    "dims/namechange": ("ts_code", "start_date", "ann_date"),
    "dims/sw_industry_classify": ("index_code",),
    "dims/sw_industry_members": ("ts_code", "in_date"),
    "price_features_by_sym": ("ts_code", "trade_date"),
    "daily_cross_section": ("ts_code", "trade_date"),
    "d1_structure_anchors": ("ts_code", "anchor_id"),
    "d2_episode_state": ("ts_code", "trade_date", "episode_id"),
    "stock_radar_events": (
        "trade_date",
        "entity_type",
        "entity_id",
        "event_type",
        "episode_id",
    ),
    "stock_near_miss": ("trade_date", "ts_code", "scenario", "path_id"),
    "r03_frozen_baskets": ("trade_date", "event_id", "ts_code"),
    "limit_events": ("ts_code", "trade_date"),
    "symbol_details/moneyflow_margin": ("ts_code", "trade_date"),
    "symbol_details/top_list_inst": ("ts_code", "trade_date"),
    "symbol_details/block_trade": ("ts_code", "trade_date"),
    "symbol_details/top10": ("ts_code", "end_date"),
    "symbol_details/fundamentals_pit": ("ts_code", "pit_ann_date", "end_date"),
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
    "symbol_details/repurchase": ("ts_code", "ann_date"),
}


# 不属于快照目录内的独立表集合（已裁撤无消费者的 w1_core_freeze 死定义）
EXTERNAL_SNAPSHOT_TABLES: frozenset[str] = frozenset()

# 按实体生命周期原地演化的窄事件表与基础维表：在 UPSERT_DATES 模式下强制改用业务主键 anti-join，
# 绝不按日期整日抹除同日其他股票未触及的锚点或历史名录记录。
ENTITY_KEY_UPSERT_TABLES: frozenset[str] = frozenset(
    {
        "d1_structure_anchors",
        "dims/stock_basic",
        "dims/namechange",
        "dims/sw_industry_classify",
        "dims/sw_industry_members",
    }
)

# 各派生表的显式排序键与 RowGroup 大小契约
TABLE_SORT_AND_ROWGROUP: dict[str, tuple[tuple[str, ...], int]] = {
    "price_features_by_sym": (("ts_code", "trade_date"), 25_000),
    "daily_cross_section": (("trade_date", "ts_code"), 15_000),
    "d1_structure_anchors": (("created_date", "ts_code", "anchor_id"), 25_000),
    "d2_episode_state": (("trade_date", "ts_code", "episode_id"), 25_000),
    "stock_radar_events": (("trade_date", "entity_type", "entity_id"), 25_000),
    "stock_near_miss": (("trade_date", "ts_code", "scenario"), 25_000),
    "r03_frozen_baskets": (("trade_date", "event_id", "ts_code"), 25_000),
    "limit_events": (("trade_date", "ts_code"), 25_000),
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
    "stock_basic": "stock_basic.parquet",
    "namechange": "namechange.parquet",
    "sw_industry_classify": "sw_industry_classify.parquet",
    "sw_industry_members": "sw_industry_members.parquet",
    "tdx_gn_members": "tdx_gn_members.parquet",
    "disclosure_date": "disclosure_date.parquet",
    "moneyflow_hsgt": "moneyflow_hsgt.parquet",
}
