"""读取固定白名单中的本机产品页面资源。"""

from pathlib import Path, PurePosixPath
import sys
from types import MappingProxyType
from typing import Mapping


_WORKSPACE = Path("G:/codex work/Stock A")
_ASSET_TYPES = {
    "index.html": "text/html; charset=utf-8",
    "app.js": "text/javascript; charset=utf-8",
    # 统一样式系统
    "styles/tokens.css": "text/css; charset=utf-8",
    "styles/base.css": "text/css; charset=utf-8",
    "styles/shell.css": "text/css; charset=utf-8",
    "styles/components.css": "text/css; charset=utf-8",
    # 公共核心层
    "core/api.js": "text/javascript; charset=utf-8",
    "core/state.js": "text/javascript; charset=utf-8",
    "core/router.js": "text/javascript; charset=utf-8",
    "core/date-context.js": "text/javascript; charset=utf-8",
    "core/format.js": "text/javascript; charset=utf-8",
    "core/labels.js": "text/javascript; charset=utf-8",
    "core/search.js": "text/javascript; charset=utf-8",
    "core/financial-display.js": "text/javascript; charset=utf-8",
    # 公共 UI 组件
    "components/data-table.js": "text/javascript; charset=utf-8",
    "components/status-view.js": "text/javascript; charset=utf-8",
    "components/evidence.js": "text/javascript; charset=utf-8",
    "components/catalyst-evidence.js": "text/javascript; charset=utf-8",
    "components/tabs.js": "text/javascript; charset=utf-8",
    "components/modal.js": "text/javascript; charset=utf-8",
    # 金融图表层
    "charts/chart-adapters.js": "text/javascript; charset=utf-8",
    "charts/price-chart.js": "text/javascript; charset=utf-8",
    "charts/series-chart.js": "text/javascript; charset=utf-8",
    # 市场总览
    "pages/overview/data.js": "text/javascript; charset=utf-8",
    "pages/overview/page.js": "text/javascript; charset=utf-8",
    "pages/overview/page.css": "text/css; charset=utf-8",
    # 板块研究
    "pages/sectors/data.js": "text/javascript; charset=utf-8",
    "pages/sectors/page.js": "text/javascript; charset=utf-8",
    "pages/sectors/page.css": "text/css; charset=utf-8",
    # 个股研究
    "pages/stocks/data.js": "text/javascript; charset=utf-8",
    "pages/stocks/directory.js": "text/javascript; charset=utf-8",
    "pages/stocks/detail.js": "text/javascript; charset=utf-8",
    "pages/stocks/page.js": "text/javascript; charset=utf-8",
    "pages/stocks/page.css": "text/css; charset=utf-8",
    "pages/limit-up/page.js": "text/javascript; charset=utf-8",
    "pages/limit-up/commonality.js": "text/javascript; charset=utf-8",
    "pages/limit-up/event-detail.js": "text/javascript; charset=utf-8",
    "pages/limit-up/page.css": "text/css; charset=utf-8",
    "pages/catalysts/page.js": "text/javascript; charset=utf-8",
    "pages/catalysts/page.css": "text/css; charset=utf-8",
    # 跟踪与验证
    "pages/focus/data.js": "text/javascript; charset=utf-8",
    "pages/focus/page.js": "text/javascript; charset=utf-8",
    "pages/focus/page.css": "text/css; charset=utf-8",
    # 数据运营与诊断
    "pages/operations/data.js": "text/javascript; charset=utf-8",
    "pages/operations/progress.js": "text/javascript; charset=utf-8",
    "pages/operations/daily.js": "text/javascript; charset=utf-8",
    "pages/operations/initialize.js": "text/javascript; charset=utf-8",
    "pages/operations/diagnostics.js": "text/javascript; charset=utf-8",
    "pages/operations/page.css": "text/css; charset=utf-8",
}
_STATIC_ROUTES = MappingProxyType(
    {
        "/": "index.html",
        **{f"/{name}": name for name in _ASSET_TYPES if name != "index.html"},
    }
)


class PreviewAssetError(RuntimeError):
    """固定页面资源缺失、越界或被链接替换。"""


def static_asset_routes() -> Mapping[str, str]:
    """返回页面服务允许访问的精确静态路由。"""
    return _STATIC_ROUTES


def _asset_root() -> Path:
    module_path = Path(__file__).resolve(strict=True)
    try:
        workspace = _WORKSPACE.resolve(strict=True)
    except (FileNotFoundError, OSError):
        workspace = None
    if workspace is not None and module_path.is_relative_to(workspace):
        root = workspace / "web" / "product"
        allowed_root = workspace
    else:
        allowed_root = Path(sys.prefix).resolve(strict=True)
        root = allowed_root / "product"
    try:
        resolved_root = root.resolve(strict=True)
        resolved_root.relative_to(allowed_root)
    except (FileNotFoundError, OSError, ValueError) as error:
        raise PreviewAssetError("固定产品资源目录不存在或越界") from error
    if not resolved_root.is_dir():
        raise PreviewAssetError("固定产品资源路径不是目录")
    return resolved_root


def read_static_asset(name: str) -> tuple[bytes, str]:
    """按固定相对路径白名单读取页面资产，拒绝任意路径穿越、目录扫描与符号链接。"""
    content_type = _ASSET_TYPES.get(name)
    if content_type is None:
        raise PreviewAssetError("产品资源不在固定白名单中")
    rel = PurePosixPath(name)
    if rel.is_absolute() or ".." in rel.parts:
        raise PreviewAssetError("产品资源路径不合法")
    root = _asset_root()
    # 逐级校验中间路径与目标文件，防止通过符号链接目录替换越界
    current = root
    for part in rel.parts:
        current = current / part
        if current.is_symlink():
            raise PreviewAssetError("产品资源及其中间目录不能是符号链接")
    try:
        resolved = current.resolve(strict=True)
        resolved.relative_to(root)
    except (FileNotFoundError, OSError, ValueError) as error:
        raise PreviewAssetError("固定产品资源缺失或越界") from error
    if not resolved.is_file():
        raise PreviewAssetError("产品资源不是普通文件")
    return resolved.read_bytes(), content_type
