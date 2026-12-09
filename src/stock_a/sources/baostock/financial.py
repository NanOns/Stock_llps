"""BaoStock 六族财务接口及原生字段解析。"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

from stock_a.sources.baostock.identity import normalize_baostock_symbol


_FAMILY_FIELDS = {
    "PROFIT": (
        "query_profit_data",
        {
            "roeAvg": "roe_avg",
            "npMargin": "np_margin",
            "gpMargin": "gp_margin",
            "netProfit": "net_profit",
            "epsTTM": "eps_ttm",
            "MBRevenue": "main_revenue",
            "totalShare": "total_shares",
            "liqaShare": "liquid_shares",
        },
    ),
    "OPERATION": (
        "query_operation_data",
        {
            "NRTurnRatio": "receivable_turnover",
            "NRTurnDays": "receivable_days",
            "INVTurnRatio": "inventory_turnover",
            "INVTurnDays": "inventory_days",
            "CATurnRatio": "current_asset_turnover",
            "AssetTurnRatio": "asset_turnover",
        },
    ),
    "GROWTH": (
        "query_growth_data",
        {
            "YOYEquity": "yoy_equity",
            "YOYAsset": "yoy_assets",
            "YOYNI": "yoy_ni",
            "YOYEPSBasic": "yoy_eps_basic",
            "YOYPNI": "yoy_pni",
            "YOYNetProfit": "yoy_net_profit",
        },
    ),
    "BALANCE": (
        "query_balance_data",
        {
            "currentRatio": "current_ratio",
            "quickRatio": "quick_ratio",
            "cashRatio": "cash_ratio",
            "YOYLiability": "yoy_liabilities",
            "liabilityToAsset": "liability_to_asset",
            "assetToEquity": "asset_to_equity",
        },
    ),
    "CASHFLOW": (
        "query_cash_flow_data",
        {
            "CAToAsset": "current_asset_to_asset",
            "NCAToAsset": "noncurrent_asset_to_asset",
            "tangibleAssetToAsset": "tangible_asset",
            "ebitToInterest": "ebit_to_interest",
            "CFOToOR": "cfo_to_revenue",
            "CFOToNP": "cfo_to_profit",
            "CFOToGr": "cfo_to_gross_revenue",
        },
    ),
    "DUPONT": (
        "query_dupont_data",
        {
            "dupontROE": "dupont_roe",
            "dupontAssetStoEquity": "asset_to_equity",
            "dupontAssetTurn": "asset_turnover",
            "dupontPnitoni": "parent_ni_to_ni",
            "dupontNitogr": "ni_to_revenue",
            "dupontTaxBurden": "tax_burden",
            "dupontIntburden": "interest_burden",
            "dupontEbittogr": "ebit_to_revenue",
        },
    ),
}

FINANCIAL_FIELDS = {family: fields for family, (_, fields) in _FAMILY_FIELDS.items()}
FINANCIAL_FAMILIES = {
    family: (method, tuple(fields))
    for family, (method, fields) in _FAMILY_FIELDS.items()
}
QUARTER_COLUMNS = {
    family: tuple(fields.values()) for family, fields in FINANCIAL_FIELDS.items()
}

# 已保存的 0.9.3 系列回包中，成长族五项源同比均在表头，
# YOYNetProfit 未出现。保留独立列供实际返回时使用，不与 YOYNI 互填。
OPTIONAL_QUARTER_FIELDS = {"GROWTH": frozenset({"YOYNetProfit"})}


# BaoStock 知识库的公式、回包示例和离线样本共同确认的标度。
# 这里只登记允许同一来源、上市段和相同报告期配对的字段。
QUARTER_COMPARISONS = {
    **dict.fromkeys(("netProfit", "MBRevenue"), "CNY"),
    "epsTTM": "CNY_PER_SHARE",
    **dict.fromkeys(("totalShare", "liqaShare"), "SHARES"),
    **dict.fromkeys(
        (
            "roeAvg",
            "npMargin",
            "dupontROE",
            "dupontPnitoni",
            "dupontNitogr",
            "dupontTaxBurden",
            "dupontIntburden",
            "dupontEbittogr",
            "CFOToOR",
            "CFOToNP",
            "CFOToGr",
            "liabilityToAsset",
            "CAToAsset",
            "NCAToAsset",
            "tangibleAssetToAsset",
        ),
        "PERCENTAGE_POINTS",
    ),
    **dict.fromkeys(("NRTurnDays", "INVTurnDays"), "DAYS"),
    **dict.fromkeys(
        (
            "NRTurnRatio",
            "INVTurnRatio",
            "CATurnRatio",
            "AssetTurnRatio",
            "assetToEquity",
            "ebitToInterest",
            "dupontAssetStoEquity",
            "dupontAssetTurn",
        ),
        "MULTIPLE",
    ),
}
ADJACENT_QUARTER_FIELDS = frozenset(
    {
        "totalShare",
        "liqaShare",
        "liabilityToAsset",
        "assetToEquity",
        "CAToAsset",
        "NCAToAsset",
        "tangibleAssetToAsset",
    }
)
SOURCE_YOY_FIELDS = frozenset(
    {"YOYEquity", "YOYAsset", "YOYNI", "YOYEPSBasic", "YOYPNI", "YOYLiability"}
)

# SDK 0.9.3 只解包服务端字段，未承诺单位、分母或会计期间。
# 原生字段保留在各 typed 列，显式限制随每项指标消费。
FIELD_LIMITS = {
    "roeAvg": "归母净利润除以期初期末归母权益均值，回包为小数比例",
    "netProfit": "BaoStock 报告净利润（元）。利润归属未细分，单季拆分暂无充分期间证据",
    "MBRevenue": "BaoStock 报告主营业务收入（元）。单季拆分暂无充分期间证据",
    "gpMargin": "销售毛利率，保留供应商原生标度，差值以原生单位展示",
    "epsTTM": "滚动每股收益（元/股），同报告期对比两期滚动值",
    "totalShare": "报告时点总股本（股），相邻比较要求紧邻报告期",
    "liqaShare": "报告时点流通股本（股），相邻比较要求紧邻报告期",
    "currentRatio": "流动比率，保留供应商原生标度",
    "quickRatio": "速动比率，保留供应商原生标度",
    "cashRatio": "现金比率，保留供应商原生标度",
    "YOYNetProfit": "已核对回包未提供该字段；独立于 YOYNI 和 YOYPNI",
    "tangibleAssetToAsset": "报告末有形资产除以总资产",
    "NRTurnDays": "按报告期累计天数除以对应周转率",
    "INVTurnDays": "按报告期累计天数除以对应周转率",
    "CFOToNP": "累计经营现金流净额除以净利润，回包为小数比例。实际利润分母的符号需另核，现金质量待判断",
    "CFOToGr": "累计经营现金流净额除以营业总收入，回包为小数比例",
    "dupontROE": "归母净利润除以期初期末归母权益均值，回包为小数比例",
}
NATIVE_LIMIT = "SDK 未提供可独立核证的单位、分母及会计期间定义"


def quarter_field_contract(field: str) -> tuple[str, str]:
    """返回来源指标的比较单位和口径，供派生与原始报告共用。"""
    if field in SOURCE_YOY_FIELDS:
        return "RATIO", "来源同比使用上年同期绝对值作分母"
    unit = QUARTER_COMPARISONS.get(field, "SOURCE_NATIVE")
    return unit, FIELD_LIMITS.get(
        field,
        NATIVE_LIMIT
        if unit == "SOURCE_NATIVE"
        else "按 BaoStock 文档定义比较同源报告值",
    )


VALUATION_FIELDS = ("peTTM", "pbMRQ", "psTTM", "pcfNcfTTM")


def daily_query_fields(
    price_fields: str, adjustflag: str, *, valuation_authorized: bool = False
) -> str:
    """原始价格请求可同时取得估值，复权请求沿用价格字段。"""
    if adjustflag == "3" and valuation_authorized:
        return ",".join((price_fields, *VALUATION_FIELDS))
    return price_fields


@dataclass(frozen=True)
class FinancialObservation:
    source_symbol: str
    report_end: date
    published_date: date | None
    native_values: dict[str, Decimal | None]
    field_issues: dict[str, str]


def parse_native_metrics(
    row: Mapping[str, str], fields: tuple[str, ...]
) -> tuple[dict[str, Decimal | None], dict[str, str]]:
    """保留合法负值与零，标记缺失和非有限值，不猜测单位。"""
    values = {}
    issues = {}
    for field in fields:
        raw = row.get(field)
        values[field] = None
        if raw is None or not raw.strip():
            issues[field] = "MISSING_FIELD" if field not in row else "EMPTY_VALUE"
            continue
        try:
            value = Decimal(raw)
        except InvalidOperation:
            issues[field] = "BAD_VALUE"
            continue
        if value.is_finite():
            values[field] = value
        else:
            issues[field] = "BAD_VALUE"
    return values, issues


def parse_financial_row(
    row: Mapping[str, str],
    *,
    family: str,
    source_symbol: str,
    report_end: date,
    captured_at: datetime,
) -> FinancialObservation:
    source_symbol = normalize_baostock_symbol(source_symbol)
    if (
        source_symbol is None
        or normalize_baostock_symbol(row.get("code")) != source_symbol
    ):
        raise ValueError("财务响应来源代码与请求不符")
    if row.get("statDate") != report_end.isoformat():
        raise ValueError("财务响应报告期与请求不符")
    _, fields = FINANCIAL_FAMILIES[family]
    values, issues = parse_native_metrics(row, fields)
    for field in OPTIONAL_QUARTER_FIELDS.get(family, ()):
        if issues.get(field) == "MISSING_FIELD":
            issues[field] = "NOT_RETURNED_BY_SOURCE"
    published_date = None
    published = row.get("pubDate")
    if published:
        try:
            published_date = date.fromisoformat(published)
            received_day = captured_at.astimezone(timezone(timedelta(hours=8))).date()
            if not report_end <= published_date <= received_day:
                raise ValueError("披露日超出报告截止至实际接收日")
        except ValueError:
            published_date = None
            issues["pubDate"] = "BAD_VALUE"
    else:
        issues["pubDate"] = "UNKNOWN"
    return FinancialObservation(
        source_symbol, report_end, published_date, values, issues
    )
