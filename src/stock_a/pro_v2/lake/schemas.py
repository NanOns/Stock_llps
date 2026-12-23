"""全湖强类型 PyArrow/Polars Schema、31 接口单位标准化字典、位掩码规范、0 行占位器与零 NaN/Inf 清洗器。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

OPEN_END_DATE_SENTINEL = date(9999, 12, 31)

_CAT = pa.dictionary(pa.int32(), pa.string())
_F64 = pa.float64()
_D32 = pa.date32()
_STR = pa.string()
_U8 = pa.uint8()
_I32 = pa.int32()
_I64 = pa.int64()
_BOOL = pa.bool_()


@dataclass(frozen=True)
class BitFlagSpec:
    """单一位掩码语义定义（供计算引擎与 latest_views.sql 唯一复用）。"""

    bit: int
    key: str
    label_cn: str
    description: str

    @property
    def mask(self) -> int:
        return 1 << self.bit


RISK_BIT_SPEC: tuple[BitFlagSpec, ...] = (
    BitFlagSpec(
        0,
        "high_pledge",
        "高比例质押",
        "股权质押比例 >= 30%（10 自然日有效期，历史标 NON_PIT_END_DATE）",
    ),
    BitFlagSpec(
        1,
        "heavy_reduction",
        "近90日大额减持",
        "近 90 自然日重要股东净减持比例达风险阈值",
    ),
    BitFlagSpec(
        2, "st_warning", "当日ST警示", "当日名称区间命中 ST/*ST/SST/S*ST/G*ST/PT"
    ),
    BitFlagSpec(
        3, "block_discount", "近30日大宗深折价", "近 30 自然日大宗交易折价率 >= 10%"
    ),
    BitFlagSpec(
        4,
        "cashflow_anomaly",
        "现金流质量异常",
        "同报告期三表齐备条件下经营现金流显著背离归母净利",
    ),
)

POSITIVE_BIT_SPEC: tuple[BitFlagSpec, ...] = (
    BitFlagSpec(
        0,
        "active_repurchase",
        "近90日有效回购",
        "近 90 日按 ann_date 披露有效回购（排除停止实施/未通过/取消）",
    ),
    BitFlagSpec(
        1,
        "inst_net_buy_5d",
        "近5日机构净买",
        "近 5 个交易日龙虎榜 1D 榜机构专用席位净买入为正",
    ),
    BitFlagSpec(
        2,
        "holder_num_decline_2q",
        "股东户数连降2期",
        "按 ann_date <= T、end_date DESC 连续 2 期股东户数下降",
    ),
)


@dataclass(frozen=True)
class ApiUnitSpec:
    """单个 Tushare 2000 积分接口的单位缩放、列重命名、去重键与单次行数上限。"""

    api_name: str
    row_limit: int
    scale_factors: dict[str, float]
    rename_cols: dict[str, str]
    dedup_keys: tuple[str, ...]
    float_string_cols: tuple[str, ...] = ()
    force_float_cols: tuple[str, ...] = ()
    note: str = ""


# T1 实测 600519.SH 逐列核验：fina_indicator 显式百分数列白名单（仅这些列 / 100.0，严禁误除比率/倍数/金额列）
FINA_INDICATOR_PERCENT_COLS: frozenset[str] = frozenset(
    {
        "netprofit_margin",
        "grossprofit_margin",
        "cogs_of_sales",
        "expense_of_sales",
        "profit_to_gr",
        "saleexp_to_gr",
        "adminexp_of_gr",
        "finaexp_of_gr",
        "gc_of_gr",
        "op_of_gr",
        "ebit_of_gr",
        "roe",
        "roe_waa",
        "roe_dt",
        "roa",
        "npta",
        "roic",
        "roe_yearly",
        "roa2_yearly",
        "debt_to_assets",
        "ca_to_assets",
        "nca_to_assets",
        "tbassets_to_totalassets",
        "int_to_talcap",
        "eqt_to_talcapital",
        "currentdebt_to_debt",
        "longdeb_to_debt",
        "roa_yearly",
        "roa_dp",
        "profit_to_op",
        "q_saleexp_to_gr",
        "q_gc_to_gr",
        "q_roe",
        "q_dt_roe",
        "q_npta",
        "q_ocf_to_sales",
        "basic_eps_yoy",
        "dt_eps_yoy",
        "cfps_yoy",
        "op_yoy",
        "ebt_yoy",
        "netprofit_yoy",
        "dt_netprofit_yoy",
        "ocf_yoy",
        "roe_yoy",
        "bps_yoy",
        "assets_yoy",
        "eqt_yoy",
        "tr_yoy",
        "or_yoy",
        "q_sales_yoy",
        "q_op_qoq",
        "equity_yoy",
    }
)

# 显式登记原值保留的比率/倍数/金额/天数/每股列（与百分数白名单严格互斥）
FINA_INDICATOR_KEEP_RAW_COLS: frozenset[str] = frozenset(
    {
        "eps",
        "dt_eps",
        "total_revenue_ps",
        "revenue_ps",
        "capital_rese_ps",
        "surplus_rese_ps",
        "undist_profit_ps",
        "extra_item",
        "profit_dedt",
        "gross_margin",
        "current_ratio",
        "quick_ratio",
        "cash_ratio",
        "ar_turn",
        "ca_turn",
        "fa_turn",
        "assets_turn",
        "op_income",
        "ebit",
        "ebitda",
        "fcff",
        "fcfe",
        "current_exint",
        "noncurrent_exint",
        "interestdebt",
        "netdebt",
        "tangible_asset",
        "working_capital",
        "networking_capital",
        "invest_capital",
        "retained_earnings",
        "diluted2_eps",
        "bps",
        "ocfps",
        "retainedps",
        "cfps",
        "ebit_ps",
        "fcff_ps",
        "fcfe_ps",
        "assets_to_eqt",
        "dp_assets_to_eqt",
        "ocf_to_shortdebt",
        "debt_to_eqt",
        "eqt_to_debt",
        "eqt_to_interestdebt",
        "tangibleasset_to_debt",
        "tangasset_to_intdebt",
        "tangibleasset_to_netdebt",
        "ocf_to_debt",
        "turn_days",
        "fixed_assets",
    }
)

TUSHARE_31_UNIT_SPECS: dict[str, ApiUnitSpec] = {
    "trade_cal": ApiUnitSpec(
        "trade_cal",
        6000,
        {},
        {"cal_date": "trade_date"},
        ("exchange", "trade_date"),
        note="T1: cal_date 重命名为 trade_date",
    ),
    "stock_basic": ApiUnitSpec(
        "stock_basic",
        6000,
        {},
        {},
        ("ts_code",),
        note="L/D/P 按 SSE/SZSE/BSE 分拉合并，兼容 T600018.SH",
    ),
    "namechange": ApiUnitSpec(
        "namechange",
        6000,
        {},
        {},
        ("ts_code", "start_date", "ann_date"),
        note="空 end_date 填 9999-12-31",
    ),
    "disclosure_date": ApiUnitSpec(
        "disclosure_date",
        3000,
        {},
        {},
        ("ts_code", "end_date", "ann_date"),
        note="含 modify_date，Wave 4 驱动",
    ),
    "daily": ApiUnitSpec(
        "daily",
        6000,
        {"vol": 100.0, "amount": 1000.0, "pct_chg": 0.01},
        {},
        ("ts_code", "trade_date"),
        note="手->股，千元->元，百分比->小数",
    ),
    "adj_factor": ApiUnitSpec(
        "adj_factor", 6000, {}, {}, ("ts_code", "trade_date"), note="原始官方复权因子"
    ),
    "daily_basic": ApiUnitSpec(
        "daily_basic",
        6000,
        {
            "turnover_rate": 0.01,
            "turnover_rate_f": 0.01,
            "dv_ratio": 0.01,
            "dv_ttm": 0.01,
            "total_share": 10000.0,
            "float_share": 10000.0,
            "free_share": 10000.0,
            "total_mv": 10000.0,
            "circ_mv": 10000.0,
        },
        {},
        ("ts_code", "trade_date"),
        note="万股->股，万元->元，换手/股息率->小数",
    ),
    "index_daily": ApiUnitSpec(
        "index_daily",
        6000,
        {"vol": 100.0, "amount": 1000.0, "pct_chg": 0.01},
        {},
        ("ts_code", "trade_date"),
        note="8 大核心指数",
    ),
    "stk_limit": ApiUnitSpec(
        "stk_limit",
        5800,
        {},
        {},
        ("ts_code", "trade_date"),
        note="单日逼近上限，超 90% 拆片",
    ),
    "suspend_d": ApiUnitSpec(
        "suspend_d",
        5000,
        {},
        {},
        ("ts_code", "trade_date", "suspend_type", "suspend_timing"),
        note="盘中停牌服从 daily 优先裁决",
    ),
    "moneyflow": ApiUnitSpec(
        "moneyflow",
        6000,
        {
            "buy_sm_vol": 100.0,
            "sell_sm_vol": 100.0,
            "buy_md_vol": 100.0,
            "sell_md_vol": 100.0,
            "buy_lg_vol": 100.0,
            "sell_lg_vol": 100.0,
            "buy_elg_vol": 100.0,
            "sell_elg_vol": 100.0,
            "net_mf_vol": 100.0,
            "buy_sm_amount": 10000.0,
            "sell_sm_amount": 10000.0,
            "buy_md_amount": 10000.0,
            "sell_md_amount": 10000.0,
            "buy_lg_amount": 10000.0,
            "sell_lg_amount": 10000.0,
            "buy_elg_amount": 10000.0,
            "sell_elg_amount": 10000.0,
            "net_mf_amount": 10000.0,
        },
        {},
        ("ts_code", "trade_date"),
        note="手->股，万元->元",
    ),
    "moneyflow_hsgt": ApiUnitSpec(
        "moneyflow_hsgt",
        300,
        {},
        {},
        ("trade_date",),
        float_string_cols=(
            "ggt_ss",
            "ggt_sz",
            "hgt",
            "sgt",
            "north_money",
            "south_money",
        ),
        note="T1 实测为字符串百万元，入湖强转 Float64，双轨按制度日物理隔离",
    ),
    "margin": ApiUnitSpec(
        "margin",
        6000,
        {},
        {},
        ("trade_date", "exchange_id"),
        note="含 BSE，温度计聚合强过滤 SSE/SZSE",
    ),
    "margin_detail": ApiUnitSpec(
        "margin_detail",
        6000,
        {},
        {},
        ("ts_code", "trade_date"),
        note="含 ETF，入湖半连接 stock_basic 剔除",
    ),
    "top_list": ApiUnitSpec(
        "top_list",
        6000,
        {
            "pct_change": 0.01,
            "turnover_rate": 0.01,
            "net_rate": 0.01,
            "amount_rate": 0.01,
        },
        {},
        ("ts_code", "trade_date", "reason"),
        note="金额单位本为元，比率->小数",
    ),
    "top_inst": ApiUnitSpec(
        "top_inst",
        6000,
        {"buy_rate": 0.01, "sell_rate": 0.01},
        {},
        ("ts_code", "trade_date", "reason", "side", "seq_no"),
        note="T1 实测 2000 档原生有权，单位元，保留多条机构专用 seq_no",
    ),
    "index_classify": ApiUnitSpec(
        "index_classify", 2000, {}, {}, ("index_code",), note="申万 SW2021 L1/L2/L3"
    ),
    "index_member_all": ApiUnitSpec(
        "index_member_all",
        2000,
        {},
        {},
        ("l1_code", "l2_code", "l3_code", "ts_code", "in_date"),
        note="Y/N 分拉合并，空 out_date 填哨兵",
    ),
    "income": ApiUnitSpec(
        "income",
        2000,
        {},
        {},
        ("ts_code", "end_date", "pit_ann_date", "update_flag"),
        note="report_type=1，单位元",
    ),
    "balancesheet": ApiUnitSpec(
        "balancesheet",
        2000,
        {},
        {},
        ("ts_code", "end_date", "pit_ann_date", "update_flag"),
        note="report_type=1，单位元",
    ),
    "cashflow": ApiUnitSpec(
        "cashflow",
        2000,
        {},
        {},
        ("ts_code", "end_date", "pit_ann_date", "update_flag"),
        force_float_cols=("free_cashflow",),
        note="T1: free_cashflow 全 null，显式强转 Float64",
    ),
    "fina_indicator": ApiUnitSpec(
        "fina_indicator",
        100,
        {col: 0.01 for col in sorted(FINA_INDICATOR_PERCENT_COLS)},
        {},
        ("ts_code", "end_date", "ann_date"),
        note="T1: 无 f_ann_date/update_flag，仅显式百分数白名单 /100.0",
    ),
    "dividend": ApiUnitSpec(
        "dividend",
        2000,
        {},
        {},
        ("ts_code", "end_date", "ann_date", "div_proc"),
        note="每股送转/现金分红",
    ),
    "forecast": ApiUnitSpec(
        "forecast",
        3500,
        {
            "p_change_min": 0.01,
            "p_change_max": 0.01,
            "net_profit_min": 10000.0,
            "net_profit_max": 10000.0,
            "last_parent_net": 10000.0,
        },
        {},
        ("ts_code", "end_date", "pit_ann_date", "update_flag"),
        note="万元->元，预告变动幅->小数",
    ),
    "express": ApiUnitSpec(
        "express",
        2000,
        {},
        {},
        ("ts_code", "end_date", "ann_date"),
        force_float_cols=("yoy_dedu_np",),
        note="T1: yoy_net_profit 为上年净利金额(元)非增速，绝不可/100",
    ),
    "stk_holdernumber": ApiUnitSpec(
        "stk_holdernumber",
        3000,
        {},
        {},
        ("ts_code", "end_date", "ann_date"),
        note="ann_date<=T 后按 end_date DESC",
    ),
    "top10_floatholders": ApiUnitSpec(
        "top10_floatholders",
        2000,
        {"hold_ratio": 0.01, "hold_float_ratio": 0.01},
        {},
        ("ts_code", "end_date", "ann_date", "holder_name"),
        note="持股比例->小数",
    ),
    "stk_holdertrade": ApiUnitSpec(
        "stk_holdertrade",
        3000,
        {"change_ratio": 0.01, "after_ratio": 0.01},
        {},
        ("ts_code", "ann_date", "holder_name", "in_de", "change_vol"),
        force_float_cols=("after_share", "after_ratio", "avg_price", "total_share"),
        note="T1: total_share/after_share/avg_price 常为 null，显式强转 Float64",
    ),
    "pledge_stat": ApiUnitSpec(
        "pledge_stat",
        1000,
        {
            "unrest_pledge": 10000.0,
            "rest_pledge": 10000.0,
            "total_share": 10000.0,
            "pledge_ratio": 0.01,
        },
        {},
        ("ts_code", "end_date"),
        note="万股->股，质押率->小数，历史标 NON_PIT_END_DATE",
    ),
    "repurchase": ApiUnitSpec(
        "repurchase",
        2000,
        {},
        {},
        ("ts_code", "ann_date", "proc", "end_date"),
        note="vol(股)/amount(元)本为标准单位",
    ),
    "block_trade": ApiUnitSpec(
        "block_trade",
        1000,
        {"vol": 10000.0, "amount": 10000.0},
        {},
        ("ts_code", "trade_date", "row_seq"),
        note="万股->股，万元->元，整日附 row_seq 替换",
    ),
}


def _schema(fields: list[tuple[str, pa.DataType]]) -> pa.Schema:
    return pa.schema([pa.field(name, dtype, nullable=True) for name, dtype in fields])


LAKE_TABLE_SCHEMAS: dict[str, pa.Schema] = {
    "dims/trade_cal": _schema(
        [
            ("exchange", _CAT),
            ("trade_date", _D32),
            ("is_open", _U8),
            ("pretrade_date", _D32),
        ]
    ),
    "dims/stock_basic": _schema(
        [
            ("ts_code", _CAT),
            ("symbol", _STR),
            ("name", _STR),
            ("area", _STR),
            ("industry", _STR),
            ("market", _CAT),
            ("exchange", _CAT),
            ("list_status", _CAT),
            ("list_date", _D32),
            ("delist_date", _D32),
            ("is_bj", _BOOL),
        ]
    ),
    "dims/security_alias_map": _schema(
        [
            ("canonical_security_id", _STR),
            ("ts_code", _CAT),
            ("alias_code", _STR),
            ("alias_name", _STR),
            ("effective_start", _D32),
            ("effective_end", _D32),
            ("relation_kind", _CAT),
        ]
    ),
    "dims/namechange": _schema(
        [
            ("ts_code", _CAT),
            ("name", _STR),
            ("start_date", _D32),
            ("end_date", _D32),
            ("ann_date", _D32),
            ("change_reason", _STR),
            ("is_st", _BOOL),
            ("is_delisting_period", _BOOL),
        ]
    ),
    "dims/sw_industry_classify": _schema(
        [
            ("index_code", _CAT),
            ("industry_name", _STR),
            ("level", _CAT),
            ("industry_code", _STR),
            ("is_pub", _STR),
            ("parent_code", _STR),
            ("src", _CAT),
        ]
    ),
    "dims/sw_industry_members": _schema(
        [
            ("l1_code", _CAT),
            ("l1_name", _STR),
            ("l2_code", _CAT),
            ("l2_name", _STR),
            ("l3_code", _CAT),
            ("l3_name", _STR),
            ("ts_code", _CAT),
            ("name", _STR),
            ("in_date", _D32),
            ("out_date", _D32),
            ("is_new", _CAT),
        ]
    ),
    "price_features_by_sym": _schema(
        [
            ("ts_code", _CAT),
            ("trade_date", _D32),
            ("bar_state", _CAT),
            ("is_intraday_suspend", _BOOL),
            ("missing_cumsum", _I32),
            ("adj_factor", _F64),
            ("raw_open", _F64),
            ("raw_high", _F64),
            ("raw_low", _F64),
            ("raw_close", _F64),
            ("raw_pre_close", _F64),
            ("raw_vol", _F64),
            ("raw_amount", _F64),
            ("hfq_open", _F64),
            ("hfq_high", _F64),
            ("hfq_low", _F64),
            ("hfq_close", _F64),
            ("hfq_ma5", _F64),
            ("hfq_ma10", _F64),
            ("hfq_ma20", _F64),
            ("hfq_ma60", _F64),
            ("hfq_ma120", _F64),
            ("hfq_ma250", _F64),
            ("hfq_atr20", _F64),
            ("hfq_atr20_prev", _F64),
            ("hfq_prior_high20", _F64),
            ("ret1", _F64),
            ("ret3", _F64),
            ("ret5", _F64),
            ("ret20", _F64),
            ("d0_ma5", _F64),
            ("d0_ma10", _F64),
            ("d0_ma20", _F64),
            ("d0_phc20", _F64),
            ("d0_phh20", _F64),
            ("d0_ols20_slope", _F64),
            ("d0_ols20_r2", _F64),
            ("d0_liq20_median", _F64),
            ("d0_amr20", _F64),
        ]
    ),
    "daily_cross_section": _schema(
        [
            ("trade_date", _D32),
            ("ts_code", _CAT),
            ("bar_state", _CAT),
            ("is_research_universe", _BOOL),
            ("is_bj", _BOOL),
            ("is_st", _BOOL),
            ("sw_l1_code", _CAT),
            ("sw_l2_code", _CAT),
            ("raw_close", _F64),
            ("pct_chg", _F64),
            ("raw_amount", _F64),
            ("turnover_rate", _F64),
            ("turnover_rate_f", _F64),
            ("turnover_pct60", _F64),
            ("total_mv", _F64),
            ("circ_mv", _F64),
            ("pe_ttm", _F64),
            ("pb", _F64),
            ("dv_ttm", _F64),
            ("pe_ttm_pct5y", _F64),
            ("pb_pct5y", _F64),
            ("dv_ttm_pct5y", _F64),
            ("rps20", _F64),
            ("rps60", _F64),
            ("rps120", _F64),
            ("d0_signal", _CAT),
            ("d1_structure", _CAT),
            ("d2_state", _CAT),
            ("risk_lower_bound", _F64),
            ("risk_upper_bound", _F64),
            ("improvement_age_status", _CAT),
            ("improvement_age_sessions", _I32),
            ("priority_v1_rank", _I32),
            ("enhanced_v2_score", _F64),
            ("sw_l2_loo_confirmed_raw", _F64),
            ("r03_support_sector_code", _CAT),
            ("r03_support_level", _CAT),
            ("r03_loo_qual_tier", _CAT),
            ("risk_flags", _U8),
            ("risk_valid_mask", _U8),
            ("positive_flags", _U8),
            ("positive_valid_mask", _U8),
            ("f_score", _U8),
            ("sue", _F64),
            ("sloan_accrual", _F64),
            ("moneyflow_net_yuan", _F64),
            ("moneyflow_net_ratio", _F64),
        ]
    ),
    "w1_core_freeze": _schema(
        [
            ("trade_date", _D32),
            ("ts_code", _CAT),
            ("bar_state", _CAT),
            ("is_research_universe", _BOOL),
            ("is_bj", _BOOL),
            ("is_st", _BOOL),
            ("sw_l1_code", _CAT),
            ("sw_l2_code", _CAT),
            ("raw_close", _F64),
            ("pct_chg", _F64),
            ("raw_amount", _F64),
            ("turnover_rate", _F64),
            ("turnover_rate_f", _F64),
            ("total_mv", _F64),
            ("circ_mv", _F64),
            ("pe_ttm", _F64),
            ("pb", _F64),
            ("pe_ttm_pct5y", _F64),
            ("pb_pct5y", _F64),
            ("d0_signal", _CAT),
            ("d1_structure", _CAT),
            ("d2_state", _CAT),
            ("priority_v1_rank", _I32),
            ("r03_support_sector_code", _CAT),
            ("r03_loo_qual_tier", _CAT),
            ("risk_flags", _U8),
            ("risk_valid_mask", _U8),
            ("positive_flags", _U8),
            ("positive_valid_mask", _U8),
            ("w1_snapshot_seq", _I64),
        ]
    ),
    "limit_events": _schema(
        [
            ("trade_date", _D32),
            ("ts_code", _CAT),
            ("board_group", _CAT),
            ("is_st", _BOOL),
            ("limit_regime_status", _CAT),
            ("up_limit", _F64),
            ("down_limit", _F64),
            ("raw_close", _F64),
            ("is_limit_up", _BOOL),
            ("is_limit_down", _BOOL),
            ("is_broken_limit_up", _BOOL),
            ("is_one_word_up", _BOOL),
            ("streak_days", _I32),
        ]
    ),
    "limit_board_coverage_day": _schema(
        [
            ("trade_date", _D32),
            ("board_group", _CAT),
            ("n_total", _I32),
            ("k_limit_up", _I32),
            ("excluded_st", _I32),
            ("touched_not_closed", _I32),
            ("limit_data_missing", _I32),
            ("unknown_outside_roster", _I32),
        ]
    ),
    "sector_daily_metrics": _schema(
        [
            ("trade_date", _D32),
            ("sector_level", _CAT),
            ("sector_code", _CAT),
            ("sector_name", _STR),
            ("member_count", _I32),
            ("active_count", _I32),
            ("wilson_lower", _F64),
            ("qual_tier", _CAT),
            ("rotation_state", _CAT),
            ("has_suspended_birth_member", _BOOL),
            ("overlap_score", _F64),
            ("moneyflow_net_yuan", _F64),
            ("median_pe_ttm_pct5y", _F64),
        ]
    ),
    "tdx_gn_today_only": _schema(
        [
            ("observed_date", _D32),
            ("gn_code", _CAT),
            ("gn_name", _STR),
            ("ts_code", _CAT),
        ]
    ),
    "market_thermometer": _schema(
        [
            ("trade_date", _D32),
            ("thermometer_eod", _F64),
            ("thermometer_full", _F64),
            ("mkt02_breadth_delta3", _F64),
            ("market_env_label", _CAT),
            ("hsgt_channel_closed", _BOOL),
            ("eod_ready", _BOOL),
            ("full_ready", _BOOL),
        ]
    ),
    "symbol_details/moneyflow_margin": _schema(
        [
            ("ts_code", _CAT),
            ("trade_date", _D32),
            ("moneyflow_net_yuan", _F64),
            ("moneyflow_net_ratio", _F64),
            ("rzye", _F64),
            ("rzmre", _F64),
            ("rzche", _F64),
            ("rqye", _F64),
            ("rzrqye", _F64),
        ]
    ),
    "symbol_details/top_list_inst": _schema(
        [
            ("ts_code", _CAT),
            ("trade_date", _D32),
            ("board_span", _CAT),
            ("seq_no", _I32),
            ("exalter", _STR),
            ("side", _CAT),
            ("buy", _F64),
            ("sell", _F64),
            ("net_buy", _F64),
            ("reason", _STR),
        ]
    ),
    "symbol_details/block_trade": _schema(
        [
            ("ts_code", _CAT),
            ("trade_date", _D32),
            ("row_seq", _I32),
            ("price", _F64),
            ("vol", _F64),
            ("amount", _F64),
            ("discount_ratio", _F64),
            ("buyer", _STR),
            ("seller", _STR),
        ]
    ),
    "symbol_details/top10": _schema(
        [
            ("ts_code", _CAT),
            ("end_date", _D32),
            ("ann_date", _D32),
            ("holder_name", _STR),
            ("hold_amount", _F64),
            ("hold_ratio", _F64),
            ("hold_float_ratio", _F64),
            ("hold_change", _F64),
            ("holder_type", _STR),
        ]
    ),
    "symbol_details/fundamentals_pit": _schema(
        [
            ("ts_code", _CAT),
            ("end_date", _D32),
            ("pit_ann_date", _D32),
            ("update_flag", _STR),
            ("revenue", _F64),
            ("n_income_attr_p", _F64),
            ("n_cashflow_act", _F64),
            ("total_assets", _F64),
            ("roe", _F64),
            ("debt_to_assets", _F64),
            ("current_ratio", _F64),
            ("grossprofit_margin", _F64),
            ("f_score", _U8),
            ("sue", _F64),
            ("sloan_accrual", _F64),
        ]
    ),
    "symbol_details/dividend": _schema(
        [
            ("ts_code", _CAT),
            ("end_date", _D32),
            ("ann_date", _D32),
            ("imp_ann_date", _D32),
            ("ex_date", _D32),
            ("div_proc", _STR),
            ("stk_div", _F64),
            ("cash_div_tax", _F64),
        ]
    ),
    "symbol_details/forecast_express": _schema(
        [
            ("ts_code", _CAT),
            ("source_kind", _CAT),
            ("end_date", _D32),
            ("pit_ann_date", _D32),
            ("forecast_type", _STR),
            ("p_change_min", _F64),
            ("p_change_max", _F64),
            ("revenue", _F64),
            ("n_income", _F64),
            ("prior_net_profit", _F64),
            ("recomputed_yoy", _F64),
            ("is_turnaround", _BOOL),
            ("dedu_status", _CAT),
        ]
    ),
    "symbol_details/holdernumber": _schema(
        [
            ("ts_code", _CAT),
            ("end_date", _D32),
            ("ann_date", _D32),
            ("holder_num", _I64),
        ]
    ),
    "symbol_details/holdertrade": _schema(
        [
            ("ts_code", _CAT),
            ("ann_date", _D32),
            ("holder_name", _STR),
            ("holder_type", _STR),
            ("in_de", _CAT),
            ("change_vol", _F64),
            ("change_ratio", _F64),
            ("total_share", _F64),
        ]
    ),
    "symbol_details/pledge": _schema(
        [
            ("ts_code", _CAT),
            ("end_date", _D32),
            ("pledge_count", _I32),
            ("unrest_pledge", _F64),
            ("rest_pledge", _F64),
            ("total_share", _F64),
            ("pledge_ratio", _F64),
        ]
    ),
    "symbol_details/repurchase": _schema(
        [
            ("ts_code", _CAT),
            ("ann_date", _D32),
            ("end_date", _D32),
            ("proc", _STR),
            ("vol", _F64),
            ("amount", _F64),
            ("high_limit", _F64),
            ("low_limit", _F64),
        ]
    ),
}


def get_table_schema(table_name: str) -> pa.Schema:
    """获取指定全湖表的 PyArrow 强类型 Schema。"""
    if table_name not in LAKE_TABLE_SCHEMAS:
        raise KeyError(f"未知全湖数据表 Schema：{table_name}")
    return LAKE_TABLE_SCHEMAS[table_name]


def _pa_to_pl_dtype(dtype: pa.DataType) -> pl.DataType:
    if pa.types.is_dictionary(dtype):
        return pl.Categorical()
    if pa.types.is_float64(dtype):
        return pl.Float64()
    if pa.types.is_date32(dtype):
        return pl.Date()
    if pa.types.is_uint8(dtype):
        return pl.UInt8()
    if pa.types.is_int32(dtype):
        return pl.Int32()
    if pa.types.is_int64(dtype):
        return pl.Int64()
    if pa.types.is_boolean(dtype):
        return pl.Boolean()
    return pl.String()


def create_empty_arrow_table(table_name: str) -> pa.Table:
    """构造 0 行强类型 PyArrow Table（用于冷启动与未就绪域占位）。"""
    schema = get_table_schema(table_name)
    arrays = [pa.array([], type=field.type) for field in schema]
    return pa.Table.from_arrays(arrays, schema=schema)


def create_empty_polars_df(table_name: str) -> pl.DataFrame:
    """构造 0 行强类型 Polars DataFrame。"""
    schema = get_table_schema(table_name)
    pl_schema = {field.name: _pa_to_pl_dtype(field.type) for field in schema}
    return pl.DataFrame(schema=pl_schema)


def write_empty_placeholder(table_name: str, output_path: Path) -> Path:
    """原子写出 0 行强类型 Parquet 占位文件（DuckDB 可零错查询）。"""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    table = create_empty_arrow_table(table_name)
    pq.write_table(table, output_path, compression="zstd")
    return output_path


def apply_unit_standardization(df: pl.DataFrame, api_name: str) -> pl.DataFrame:
    """按 TUSHARE_31_UNIT_SPECS 对原始 Tushare DataFrame 执行重命名、空串强转与单位标准化。"""
    if api_name not in TUSHARE_31_UNIT_SPECS:
        raise KeyError(f"未知 Tushare 接口单位规范：{api_name}")
    spec = TUSHARE_31_UNIT_SPECS[api_name]
    result = df
    if spec.rename_cols:
        active_renames = {
            old: new for old, new in spec.rename_cols.items() if old in result.columns
        }
        if active_renames:
            result = result.rename(active_renames)
    exprs: list[pl.Expr] = []
    for col in spec.float_string_cols:
        if col in result.columns:
            cleaned = pl.col(col).cast(pl.String).str.strip_chars()
            exprs.append(
                pl.when(cleaned.is_null() | (cleaned == ""))
                .then(None)
                .otherwise(cleaned)
                .cast(pl.Float64, strict=False)
                .alias(col)
            )
    for col in spec.force_float_cols:
        if col in result.columns and col not in spec.float_string_cols:
            exprs.append(pl.col(col).cast(pl.Float64, strict=False).alias(col))
    if exprs:
        result = result.with_columns(exprs)
    scale_exprs: list[pl.Expr] = []
    for col, factor in spec.scale_factors.items():
        if col in result.columns:
            scale_exprs.append(
                (pl.col(col).cast(pl.Float64, strict=False) * factor).alias(col)
            )
    if scale_exprs:
        result = result.with_columns(scale_exprs)
    return result


def sanitize_df(df: pl.DataFrame, table_name: str) -> pl.DataFrame:
    """按目标全湖 Schema 补齐缺失列、强转类型，并将全部浮点 NaN/±Inf 清洗为 None。"""
    schema = get_table_schema(table_name)
    exprs: list[pl.Expr] = []
    for field in schema:
        target_dtype = _pa_to_pl_dtype(field.type)
        if field.name not in df.columns:
            exprs.append(pl.lit(None).cast(target_dtype).alias(field.name))
            continue
        col_expr = pl.col(field.name)
        if isinstance(target_dtype, pl.Float64):
            casted = col_expr.cast(pl.Float64, strict=False)
            exprs.append(
                pl.when(casted.is_nan() | casted.is_infinite())
                .then(None)
                .otherwise(casted)
                .alias(field.name)
            )
        elif isinstance(target_dtype, pl.Categorical):
            exprs.append(
                col_expr.cast(pl.String, strict=False)
                .cast(pl.Categorical)
                .alias(field.name)
            )
        else:
            exprs.append(col_expr.cast(target_dtype, strict=False).alias(field.name))
    return df.select(exprs)
