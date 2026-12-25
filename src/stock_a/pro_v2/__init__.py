"""Stock A × Tushare Pro V2.3 独立数据湖与向量化研究引擎包。"""

from __future__ import annotations

import os
import sys

# Windows 下避免 Numba OpenMP(libiomp5md) 与 Polars Rayon 线程池并发堆冲突导致 0xC0000005，
# 默认使用 Numba 自身 20 核线程安全 workqueue 后端（不覆盖用户显式环境变量设置）
if sys.platform == "win32" and "NUMBA_THREADING_LAYER" not in os.environ:
    os.environ["NUMBA_THREADING_LAYER"] = "workqueue"
    if "numba" in sys.modules:
        try:
            _nb_cfg = getattr(sys.modules["numba"], "config", None)
            if (
                _nb_cfg is not None
                and getattr(_nb_cfg, "THREADING_LAYER", None) == "default"
            ):
                _nb_cfg.THREADING_LAYER = "workqueue"
        except Exception:
            pass

from stock_a.pro_v2.config import (
    PRO_V2_TARGET_DB,
    ProV2Config,
    ProV2ConfigError,
    load_pro_v2_config,
    load_regime_calendar_contract,
    load_tushare_token,
    validate_same_volume,
)

__all__ = [
    "PRO_V2_TARGET_DB",
    "ProV2Config",
    "ProV2ConfigError",
    "load_pro_v2_config",
    "load_regime_calendar_contract",
    "load_tushare_token",
    "validate_same_volume",
]
