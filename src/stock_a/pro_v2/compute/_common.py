"""Pro V2 计算引擎共享纯函数与金融行业代码常量（零导入期磁盘 I/O）。"""

from __future__ import annotations

import math
from decimal import Decimal
from typing import Any

# 申万 2021 一级行业金融类代码（银行、非银金融）
SW_FINANCIAL_L1_CODES: frozenset[str] = frozenset({"801780.SI", "801790.SI"})


def safe_float(val: Any) -> float | None:
    """安全转为有限 float；None / NaN / Inf / 非法值返回 None。"""
    if val is None:
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    if math.isnan(f) or math.isinf(f):
        return None
    return f


def safe_int(val: Any) -> int | None:
    """安全转为 int（经有限浮点四舍五入）。"""
    f = safe_float(val)
    if f is None:
        return None
    return int(round(f))


def to_decimal(val: float | None) -> Decimal | None:
    """将有限 float 转为精确 Decimal。"""
    if val is None:
        return None
    return Decimal(str(val))
