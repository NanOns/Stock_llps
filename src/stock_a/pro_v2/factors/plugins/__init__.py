"""Pro V2 原生内置因子插件库总入口（30 个：CORE_5_PRO_V2 6 项 + 多维扩展 24 项）。"""

from __future__ import annotations

from stock_a.pro_v2.factors.plugins.composite_presets import COMPOSITE_PRESET_FACTORS
from stock_a.pro_v2.factors.plugins.core5 import CORE_5_PRO_V2
from stock_a.pro_v2.factors.plugins.flow_sentiment import FLOW_SENTIMENT_FACTORS
from stock_a.pro_v2.factors.plugins.momentum_price import MOMENTUM_PRICE_FACTORS
from stock_a.pro_v2.factors.plugins.valuation_quality import VALUATION_QUALITY_FACTORS

BUILTIN_PRO_V2_FACTORS = (
    *CORE_5_PRO_V2,
    *MOMENTUM_PRICE_FACTORS,
    *VALUATION_QUALITY_FACTORS,
    *FLOW_SENTIMENT_FACTORS,
    *COMPOSITE_PRESET_FACTORS,
)

__all__ = [
    "BUILTIN_PRO_V2_FACTORS",
    "COMPOSITE_PRESET_FACTORS",
    "CORE_5_PRO_V2",
    "FLOW_SENTIMENT_FACTORS",
    "MOMENTUM_PRICE_FACTORS",
    "VALUATION_QUALITY_FACTORS",
]
