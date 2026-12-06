"""BaoStock 六族财务接口及原生字段解析。"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

from stock_a.sources.baostock.identity import normalize_baostock_symbol


FINANCIAL_FAMILIES = {
    "PROFIT": (
        "query_profit_data",
        (
            "roeAvg",
            "npMargin",
            "gpMargin",
            "netProfit",
            "epsTTM",
            "MBRevenue",
            "totalShare",
            "liqaShare",
        ),
    ),
    "OPERATION": (
        "query_operation_data",
        (
            "NRTurnRatio",
            "NRTurnDays",
            "INVTurnRatio",
            "INVTurnDays",
            "CATurnRatio",
            "AssetTurnRatio",
        ),
    ),
    "GROWTH": (
        "query_growth_data",
        ("YOYEquity", "YOYAsset", "YOYNI", "YOYEPSBasic", "YOYPNI", "YOYNetProfit"),
    ),
    "BALANCE": (
        "query_balance_data",
        (
            "currentRatio",
            "quickRatio",
            "cashRatio",
            "YOYLiability",
            "liabilityToAsset",
            "assetToEquity",
        ),
    ),
    "CASHFLOW": (
        "query_cash_flow_data",
        (
            "CAToAsset",
            "NCAToAsset",
            "tangibleAsset",
            "ebitToInterest",
            "CFOToOR",
            "CFOToNP",
            "CFOToGr",
        ),
    ),
    "DUPONT": (
        "query_dupont_data",
        (
            "dupontROE",
            "dupontAssetStoEquity",
            "dupontAssetTurn",
            "dupontPnitoni",
            "dupontNitogr",
            "dupontTaxBurden",
            "dupontIntburden",
            "dupontEbittogr",
        ),
    ),
}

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
