"""Stock A 量化研究与数据湖业务内核；导入不读取配置、来源或数据库。"""

from __future__ import annotations

import os
import sys

__version__ = "1.0.0"

# Windows 下避免 Numba OpenMP(libiomp5md) 与 Polars Rayon 线程池并发堆冲突导致 0xC0000005，
# 默认使用 Numba 自身线程安全 workqueue 后端（不覆盖用户显式环境变量设置）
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
