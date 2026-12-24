"""Stock A本地Git准入维护器；持续用于提交/推送，不提交Git、不进入业务依赖。"""

from __future__ import annotations

import ast
import os
import json
from pathlib import PurePosixPath
import re
import subprocess
import sys

os.environ.update(
    TMP="G:/codex_tmp",
    TEMP="G:/codex_tmp",
    TMPDIR="G:/codex_tmp",
    PYTHONUTF8="1",
    PYTHONDONTWRITEBYTECODE="1",
)

ROOT_FILES = {
    ".gitignore",
    ".gitattributes",
    "AGENTS.md",
    "GEMINI.md",
    "PROJECT_SPEC.md",
    "README.md",
    "pyproject.toml",
    "uv.lock",
    "requirements.txt",
    "package.json",
    "package-lock.json",
    "pnpm-lock.yaml",
    "yarn.lock",
    "tsconfig.json",
    "vite.config.ts",
}
EXTENSIONS = {
    "src": {".py", ".pyi", ".js", ".jsx", ".ts", ".tsx", ".css", ".html", ".json"},
    "web": {".js", ".jsx", ".ts", ".tsx", ".css", ".html", ".json", ".svg"},
    "frontend": {".vue", ".js", ".jsx", ".ts", ".tsx", ".css", ".html", ".json", ".svg"},
    "config": {".json", ".toml", ".yaml", ".yml"},
    "migrations": {".sql"},
    "migrations_v2": {".sql"},
    "resources": {
        ".svg",
        ".png",
        ".jpg",
        ".jpeg",
        ".gif",
        ".webp",
        ".ico",
        ".woff",
        ".woff2",
        ".css",
    },
}
DENIED_PARTS = {
    "tests",
    "test",
    "__tests__",
    "__snapshots__",
    "fixtures",
    "fixture",
    "mocks",
    "scripts",
    "evidence",
    "artifacts",
    "outputs",
    "output",
    "data",
    "runtime",
    "logs",
    "cache",
    "__pycache__",
    "node_modules",
    "dist",
    "build",
    "coverage",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
    ".venv",
    "venv",
    ".idea",
    ".vscode",
}
DENIED_TEST_NAME = re.compile(r"^(?:test_|conftest\.)|_test\.|\.test\.|\.spec\.", re.I)
DENIED_PROCESS_NAME = re.compile(
    r"阶段任务|阶段报告|任务卡|执行报告|验收报告|测试|截图|快照"
)
DENIED_RECORD_NAME = re.compile(
    r"(?:^|[_-])(?:report|receipt|results|snapshot)(?:[_-].*)?$", re.I
)
FIXED_ISO_DATE = re.compile(
    r"(?<![0-9])20[0-9]{2}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12][0-9]|3[01])(?![0-9])"
)
FIXED_DATE_CALL = re.compile(
    r"\b(?:date|datetime)\(\s*20[0-9]{2}\s*,\s*(?:[1-9]|1[0-2])\s*,\s*(?:[1-9]|[12][0-9]|3[01])\s*\)"
)
FIXED_SYMBOL = re.compile(
    r"\b(?:(?:SH|SZ|BJ)[._ ]?[0-9]{6}|[0-9]{6}\.(?:SH|SZ|BJ)|T[0-9]{6}\.(?:SH|SZ))\b",
    re.I,
)
BARE_FIXED_SYMBOL = re.compile(
    r"(?i)\b(?:symbol|security|stock|证券|股票|来源代码|证券代码|代码)\b.{0,48}(?<![0-9])[0-9]{6}(?![0-9])"
)
FIXED_BOARD_SELECTOR = re.compile(
    r"""(?i)\b(?:board_filter|board_scope|default_board|selected_board)\b\s*=\s*["'](?:MAIN_BOARD|GEM|创业板|主板)["']"""
)
FIXED_BOARD_BRANCH = re.compile(
    r"""(?im)^\s*(?:if|elif)\s+(?:args\.)?board\s*==\s*["'](?:MAIN_BOARD|GEM|创业板|主板)["']\s*:"""
)
DAILY_FILE = re.compile(r"""(?ix)
    (?:
        \bdaily(?:[_-][a-z0-9]+)*\b
        |\btrade[_-]?date(?:[_-][a-z0-9]+)*\b
        |\btarget[_-]?session(?:[_-][a-z0-9]+)*\b
        |\bsession[_-]?date(?:[_-][a-z0-9]+)*\b
    )
    [^\r\n]{0,120}?
    \\?\.(?:json|csv|parquet|sqlite|db)\b
""")
BUSINESS_SUFFIXES = {
    ".py",
    ".pyi",
    ".js",
    ".jsx",
    ".ts",
    ".tsx",
    ".css",
    ".html",
    ".json",
    ".toml",
    ".yaml",
    ".yml",
}

DRIVE_PATH = re.compile(r"""(?i)(?<![A-Za-z0-9])([A-Z]:[\\/][^"'<>|;\r\n]+)""")
UNC_PATH = re.compile(
    r"""(?<![A-Za-z0-9:/])(?:\\\\|//)[A-Za-z0-9][A-Za-z0-9._-]*[\\/][^\s"'<>|]+"""
)
WIN_DEVICE_PREFIX = re.compile(r"""^(?:\\\\|//)[?.][\\/]""")
FILE_URI = re.compile(r"""(?i)\bfile://[^\s"'<>]+""")
PARENT_ESCAPE = re.compile(
    r"""(?:\.\./\.\./|\.\.\\\.\.\\|\.parents\[\s*[2-9]\d*\s*\])"""
)
FORBIDDEN_EXTERNAL_PART = re.compile(
    r"(?i)Stock A 交付|过程资料|(?:^|[/\\])test[_ -]?temp(?:[/\\]|$)"
    r"|Google driver|大A交易|codex_workspaces|codex-maintenance|codex-migration"
)
BUSINESS_FILE_HINT = re.compile(
    r"""(?ix)(?:response|archive|journal|checkpoint|resume|restore|capture|raw[_-]?source)"""
)
JSON_PATH_FIELD = re.compile(
    r"""(?ix)(?:^|[._-])(?:paths?|root|directories?|dirs?|files?|filenames?|uri|location|archive|journal|response|checkpoint|resume|restore|capture|raw[_-]?source)(?:$|[._-])"""
)
JSON_REGEX_FIELD = re.compile(r"(?i)(?:pattern|regex|regexp|expression)")
FORBIDDEN_CONFIG_PATH_ROLE = re.compile(
    r"""(?ix)(?:paths\s*\[\s*["'](?:delivery_root|release_root|runtime_data_root|private_configuration_root)["']\s*\]|(?:delivery_root|release_root|runtime_data_root|private_configuration_root))"""
)
PERSISTENT_SIDE_CAR_SUFFIXES = {
    ".jsonl",
    ".ndjson",
    ".csv",
    ".tsv",
    ".parquet",
    ".sqlite",
    ".sqlite3",
    ".db",
    ".duckdb",
    ".feather",
    ".arrow",
    ".pkl",
    ".pickle",
    ".xlsx",
    ".xls",
    ".h5",
    ".hdf5",
    ".npy",
    ".npz",
    ".lc1",
    ".lc5",
    ".gbbq",
}
RETIRED_IO_SUFFIXES = {".tnf"}
FORBIDDEN_SIDECAR_IMPORTS = {
    "sqlite3",
    "duckdb",
    "pandas",
    "pyarrow",
    "csv",
    "pickle",
    "shelve",
    "dbm",
    "openpyxl",
    "xlrd",
    "h5py",
}
PRO_V2_ALLOWED_IMPORTS = {"duckdb", "pyarrow", "polars", "numba"}
PRO_V2_ALLOWED_SUFFIXES = {".parquet"}
SQL_FILE_IO = re.compile(
    r"""(?i)\b(?:COPY\b[^;\r\n]*?\b(?:FROM|TO)\b|pg_read_file|pg_read_binary_file|pg_ls_dir|lo_import|lo_export)\b|\\copy\b"""
)
WEB_EXTERNAL_URL = re.compile(r"""(?i)\bhttps?://[^\s"'`<>]+""")
ALLOWED_WEB_XML_NAMESPACES = {
    "http://www.w3.org/2000/svg",
    "http://www.w3.org/1999/xlink",
}
FILE_IO_CALLS = {
    "open",
    "fdopen",
    "read_text",
    "read_bytes",
    "write_text",
    "write_bytes",
    "mkdir",
    "makedirs",
    "rename",
    "replace",
    "unlink",
    "remove",
    "rmdir",
    "glob",
    "rglob",
    "iterdir",
    "listdir",
    "scandir",
    "walk",
    "touch",
    "symlink_to",
    "hardlink_to",
    "to_csv",
    "to_json",
    "to_parquet",
    "to_pickle",
    "read_csv",
    "read_json",
    "read_parquet",
    "read_pickle",
    "connect",
    "mkstemp",
    "mkdtemp",
    "NamedTemporaryFile",
    "TemporaryDirectory",
    "ZipFile",
    "TarFile",
    "copyfile",
    "copy",
    "copy2",
    "copytree",
    "move",
    "rmtree",
    "dump",
    "load",
    "spec_from_file_location",
    "urlretrieve",
    "expanduser",
    "home",
    "Popen",
    "run",
    "check_output",
    "check_call",
    "system",
}
ALLOWED_SOURCE_PATHS = {
    "src/stock_a/application/runtime_config.py": {
        "G:/codex work/Stock A",
        "G:/codex_tmp",
        "G:/Postgres/data",
        "G:/Postgres/data/pg_wal",
        "G:/Postgres/log",
        "G:/Postgres/backups",
    },
    "src/stock_a/storage/postgres/binding.py": {
        "G:/codex work/Stock A",
        "G:/codex_tmp",
        "G:/codex work/Stock A/config/runtime.defaults.json",
    },
    "src/stock_a/storage/postgres/identity.py": {
        "G:/codex work/Stock A/config/private/postgresql.credentials.json",
        "G:/codex work/Stock A/config/private",
        "G:/",
    },
    # LEGACY_RETIRED：旧TDX价格模块尚未物理移除时的受控临时根登记，退役清理时同步移除。
    "src/stock_a/storage/postgres/source_raw.py": {"G:/codex_tmp"},
    "src/stock_a/sources/tdx/vipdata.py": {
        "G:/codex_tmp",
        "G:/codex_tmp/stock_a_vipdata",
    },
    "src/stock_a/application/cli_commands/parser.py": {"G:/codex_tmp"},
    "src/stock_a/service/static_assets.py": {"G:/codex work/Stock A"},
}
CONFIG_PATH_FIELDS = {
    "paths.workspace_root": "G:/codex work/Stock A",
    "paths.delivery_root": "G:/codex work/Stock A 交付",
    "paths.release_root": "G:/codex work/Stock A 交付/发布包",
    "paths.runtime_data_root": "G:/codex work/Stock A 交付/运行数据",
    "paths.private_configuration_root": "G:/codex work/Stock A/config/private",
    "paths.temporary_root": "G:/codex_tmp",
    "paths.configuration_root": "G:/codex work/Stock A/config",
    "postgresql.data_directory": "G:/Postgres/data",
    "postgresql.wal_directory": "G:/Postgres/data/pg_wal",
    "postgresql.log_directory": "G:/Postgres/log",
    "postgresql.manual_export_and_backup_directory": "G:/Postgres/backups",
    "source_policy.configured_tdx_source_roots.0": "D:/new_tdx",
    "configuration_policy.root": "G:/codex work/Stock A/config",
    "pro_v2.lake_root": "G:/Stock_A_Data/lake",
    "pro_v2.work_root": "G:/Stock_A_Data/work_tmp",
    "pro_v2.duckdb_spill_root": "G:/codex_tmp/duckdb_spill",
    "pro_v2.tdx_root": "D:/new_tdx",
}


def _normalise_path(value: str) -> str:
    normalized = value.replace("\\\\", "/").replace("\\", "/").rstrip(" .,;:)]}")
    if len(normalized) > 3:
        normalized = normalized.rstrip("/")
    return normalized


def _has_real_unc(text: str) -> bool:
    for match in UNC_PATH.finditer(text):
        token = match.group(0)
        if WIN_DEVICE_PREFIX.match(token):
            continue
        return True
    return False


def _is_allowed_drive_path(
    candidate: str, allowed: set[str], *, allow_inline_cn_suffix: bool = False
) -> bool:
    if candidate in allowed:
        return True
    if not allow_inline_cn_suffix:
        return False
    for prefix in allowed:
        if len(prefix) <= 3 or not candidate.startswith(prefix):
            continue
        tail = candidate[len(prefix) :]
        # 仅放行中文报错句中紧跟在已登记路径后的汉字说明，绝不放行分隔符、空格或ASCII路径延续。
        if tail and all("\u4e00" <= ch <= "\u9fff" for ch in tail):
            return True
    return False


def _external_path_errors(
    path: str, text: str, *, allow_inline_cn_suffix: bool = False
) -> list[str]:
    allowed = ALLOWED_SOURCE_PATHS.get(path, set())
    errors = []
    if FORBIDDEN_EXTERNAL_PART.search(text):
        errors.append("源码包含禁止引用的外部交付、过程资料、测试或旧项目目录")
    if FILE_URI.search(text):
        errors.append("源码包含file://本地文件URI")
    for match in DRIVE_PATH.finditer(text):
        candidate = _normalise_path(match.group(1))
        if not _is_allowed_drive_path(
            candidate, allowed, allow_inline_cn_suffix=allow_inline_cn_suffix
        ):
            errors.append(f"未登记的外部绝对路径：{candidate}")
    if _has_real_unc(text):
        errors.append("源码包含UNC或网络共享路径")
    return errors


def _config_path_errors(text: str) -> list[str]:
    try:
        value = json.loads(text)
    except (ValueError, UnicodeError):
        return ["运行配置无法解析，拒绝校验路径字段"]
    errors = []

    def visit(item, prefix: str) -> None:
        if isinstance(item, dict):
            for key, child in item.items():
                visit(child, f"{prefix}.{key}" if prefix else str(key))
        elif isinstance(item, list):
            for index, child in enumerate(item):
                visit(child, f"{prefix}.{index}")
        elif isinstance(item, str) and (
            DRIVE_PATH.search(item) or _has_real_unc(item) or FILE_URI.search(item)
        ):
            expected = CONFIG_PATH_FIELDS.get(prefix)
            if expected != item:
                errors.append(f"未登记的运行配置路径字段：{prefix}={item}")

    visit(value, "")
    return errors


def _call_name(node: ast.Call) -> str:
    function = node.func
    if isinstance(function, ast.Name):
        return function.id
    if isinstance(function, ast.Attribute):
        return function.attr
    return ""


def _file_io_path_errors(path: str, text: str) -> list[str]:
    is_pro_v2 = path.startswith("src/stock_a/pro_v2/")
    forbidden_imports = (
        FORBIDDEN_SIDECAR_IMPORTS - PRO_V2_ALLOWED_IMPORTS
        if is_pro_v2
        else FORBIDDEN_SIDECAR_IMPORTS
    )
    sidecar_suffixes = (
        (PERSISTENT_SIDE_CAR_SUFFIXES | RETIRED_IO_SUFFIXES) - PRO_V2_ALLOWED_SUFFIXES
        if is_pro_v2
        else (PERSISTENT_SIDE_CAR_SUFFIXES | RETIRED_IO_SUFFIXES)
    )
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return []
    lines = text.splitlines(keepends=True)

    def _source_segment(node: ast.AST | None) -> str:
        if node is None:
            return ""
        lineno = getattr(node, "lineno", None)
        end_lineno = getattr(node, "end_lineno", None)
        col = getattr(node, "col_offset", None)
        end_col = getattr(node, "end_col_offset", None)
        if lineno is None or end_lineno is None or col is None or end_col is None:
            return ""
        if lineno == end_lineno:
            return (
                lines[lineno - 1].encode("utf-8")[col:end_col].decode("utf-8", "ignore")
            )
        first = lines[lineno - 1].encode("utf-8")[col:].decode("utf-8", "ignore")
        middle = "".join(lines[lineno : end_lineno - 1])
        last = lines[end_lineno - 1].encode("utf-8")[:end_col].decode("utf-8", "ignore")
        return first + middle + last

    assignments: dict[str, str] = {}
    errors: set[str] = set()

    def remember_target(target: ast.AST, source: str) -> None:
        if isinstance(target, (ast.Name, ast.Attribute)):
            assignments[ast.unparse(target)] = source

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                top = alias.name.split(".", 1)[0]
                if top in forbidden_imports:
                    errors.add(f"业务源码禁止导入旁路持久化模块：{top}")
        elif isinstance(node, ast.ImportFrom):
            if node.module:
                top = node.module.split(".", 1)[0]
                if top in forbidden_imports:
                    errors.add(f"业务源码禁止导入旁路持久化模块：{top}")
                if node.module == "importlib.util" and any(
                    alias.name == "spec_from_file_location" for alias in node.names
                ):
                    errors.add(
                        "业务源码禁止通过spec_from_file_location动态加载外部文件"
                    )
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            # 全模块字符串字面量核验，防止跨文件常量定义外部绝对路径绕过单文件I/O展开。
            errors.update(
                _external_path_errors(path, node.value, allow_inline_cn_suffix=True)
            )
        elif isinstance(node, ast.Assign):
            source = _source_segment(node.value)
            for target in node.targets:
                remember_target(target, source)
        elif isinstance(node, ast.AnnAssign):
            remember_target(node.target, _source_segment(node.value))
        elif isinstance(node, ast.AugAssign):
            target = ast.unparse(node.target)
            previous = assignments.get(target, target)
            value = _source_segment(node.value)
            assignments[target] = f"{previous}\n{value}"

    _token_re = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*")

    def _referenced_keys(expr: str) -> list[str]:
        found: list[str] = []
        seen_local: set[str] = set()
        for match in _token_re.finditer(expr):
            token = match.group(0)
            if token in assignments and token not in seen_local:
                seen_local.add(token)
                found.append(token)
            if "." in token:
                parts = token.split(".")
                for start_idx in range(len(parts)):
                    prefix = parts[start_idx]
                    if prefix in assignments and prefix not in seen_local:
                        seen_local.add(prefix)
                        found.append(prefix)
                    for end_idx in range(start_idx + 1, len(parts)):
                        prefix = f"{prefix}.{parts[end_idx]}"
                        if prefix in assignments and prefix not in seen_local:
                            seen_local.add(prefix)
                            found.append(prefix)
        return found

    ref_graph: dict[str, list[str]] = {
        name: _referenced_keys(val) for name, val in assignments.items()
    }

    def expand_source(source: str) -> str:
        parts = [source]
        visited: set[str] = set()
        queue = _referenced_keys(source)
        while queue:
            name = queue.pop()
            if name in visited:
                continue
            visited.add(name)
            parts.append(assignments[name])
            for nxt in ref_graph.get(name, ()):
                if nxt not in visited:
                    queue.append(nxt)
        return "\n".join(parts)

    def expression_source(node: ast.AST) -> str:
        return expand_source(_source_segment(node))

    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        call_name = _call_name(node)
        if call_name == "spec_from_file_location":
            errors.add("业务源码禁止通过spec_from_file_location动态加载外部文件")
        if call_name in {"expanduser", "home"}:
            receiver = (
                ast.unparse(node.func.value)
                if isinstance(node.func, ast.Attribute)
                else ""
            )
            if call_name == "expanduser" or receiver.endswith(("Path", "pathlib")):
                errors.add("业务文件I/O禁止访问用户主目录（home/expanduser）")
        if call_name not in FILE_IO_CALLS:
            continue
        candidates = [expression_source(arg) for arg in node.args]
        candidates.extend(expression_source(keyword.value) for keyword in node.keywords)
        if isinstance(node.func, ast.Attribute):
            candidates.append(expression_source(node.func.value))
        for candidate in candidates:
            normalized = candidate.replace("\\", "/")
            errors.update(_external_path_errors(path, candidate))
            if PARENT_ESCAPE.search(candidate):
                errors.add("业务文件I/O包含多级父目录跳出路径（../..或parents[2+]）")
            if FORBIDDEN_CONFIG_PATH_ROLE.search(candidate):
                errors.add("业务文件I/O使用交付、运行数据或私密配置路径字段")
            suffixes = {
                suffix
                for suffix in sidecar_suffixes
                if re.search(re.escape(suffix) + r"(?![A-Za-z0-9_.])", normalized, re.I)
            }
            if suffixes:
                errors.add(
                    "业务文件I/O引用每日旁路或退役格式：" + ", ".join(sorted(suffixes))
                )
            if re.search(r"\.json(?![A-Za-z0-9])", normalized, re.I) and (
                DAILY_FILE.search(normalized) or BUSINESS_FILE_HINT.search(normalized)
            ):
                errors.add("业务文件I/O引用每日或响应JSON旁路")
            if FORBIDDEN_EXTERNAL_PART.search(normalized):
                errors.add("业务文件I/O指向交付、过程资料或测试目录")
    return sorted(errors)


def _json_path_errors(path: str, text: str) -> list[str]:
    """检查非运行配置JSON中的外部路径和业务旁路目标。"""
    try:
        value = json.loads(text)
    except (ValueError, UnicodeError):
        return ["JSON资源无法解析，拒绝校验路径"]

    errors: set[str] = set()

    def visit(item, key: str = "") -> None:
        if isinstance(item, dict):
            for child_key, child in item.items():
                full_key = f"{key}.{child_key}" if key else str(child_key)
                visit(child, full_key)
        elif isinstance(item, list):
            for child in item:
                visit(child, key)
        elif isinstance(item, str):
            candidate = item.strip()
            if not candidate or JSON_REGEX_FIELD.search(key):
                return
            if FILE_URI.search(candidate):
                errors.add("JSON资源包含file://本地文件URI")
                return
            if re.match(r"(?i)^[a-z][a-z0-9+.-]*://", candidate):
                return

            drive_path = bool(DRIVE_PATH.search(candidate))
            unc_path = _has_real_unc(candidate)
            if candidate.startswith("//"):
                host = candidate[2:].split("/", 1)[0].casefold()
                if JSON_PATH_FIELD.search(key) or "." in host or host == "localhost":
                    unc_path = False

            path_field = bool(JSON_PATH_FIELD.search(key))
            has_separator = "/" in candidate or "\\" in candidate
            path_like = drive_path or unc_path or path_field
            if not path_like and has_separator:
                path_like = any(
                    re.search(re.escape(suffix) + r"(?![A-Za-z0-9])", candidate, re.I)
                    for suffix in PERSISTENT_SIDE_CAR_SUFFIXES
                )
            if drive_path or unc_path:
                errors.update(_external_path_errors(path, candidate))
            if path_like and FORBIDDEN_EXTERNAL_PART.search(candidate):
                errors.add("JSON资源引用交付、过程资料或测试路径")
            if path_like:
                suffixes = {
                    suffix
                    for suffix in PERSISTENT_SIDE_CAR_SUFFIXES
                    if re.search(
                        re.escape(suffix) + r"(?![A-Za-z0-9])", candidate, re.I
                    )
                }
                if suffixes:
                    errors.add(
                        "JSON资源引用业务旁路文件格式：" + ", ".join(sorted(suffixes))
                    )
                if re.search(r"\.json(?![A-Za-z0-9])", candidate, re.I) and (
                    DAILY_FILE.search(candidate) or BUSINESS_FILE_HINT.search(candidate)
                ):
                    errors.add("JSON资源引用每日或响应JSON旁路")

    visit(value)
    return sorted(errors)


def _sql_content_errors(path: str, text: str) -> list[str]:
    """检查正式SQL迁移不得执行服务端/客户端外部文件读写，且V2迁移须附中文注释。"""
    errors: set[str] = set()
    if SQL_FILE_IO.search(text):
        errors.add("SQL迁移禁止COPY FROM/TO、\\copy或PG服务端文件读写函数")
    errors.update(_external_path_errors(path, text))
    if path.startswith("migrations_v2/") and re.search(r"(?i)\bCREATE\s+TABLE\b", text):
        if not re.search(
            r"(?i)COMMENT\s+ON\s+TABLE\b[\s\S]*?[\u4e00-\u9fff]", text
        ) or not re.search(r"(?i)COMMENT\s+ON\s+COLUMN\b[\s\S]*?[\u4e00-\u9fff]", text):
            errors.add(
                "V2 SQL迁移建表必须包含原生中文COMMENT ON TABLE与COMMENT ON COLUMN"
            )
    return sorted(errors)


def business_content_errors(path: str, raw: bytes) -> list[str]:
    """检查现役源码/配置/迁移中的固定样例及外部旁路文件引用。"""
    if (
        path.startswith(("migrations/", "migrations_v2/"))
        and PurePosixPath(path).suffix.casefold() == ".sql"
    ):
        try:
            text = raw.decode("utf-8-sig")
        except UnicodeError:
            return ["迁移SQL不是有效UTF-8"]
        return _sql_content_errors(path, text)
    if not path.startswith(("src/", "web/", "config/")):
        return []
    if PurePosixPath(path).suffix.casefold() not in BUSINESS_SUFFIXES:
        return []
    if (
        path.startswith("src/stock_a/research/calendars/cn_equity_sessions_")
        or path == "config/contracts/pro-v2-regime-calendar.json"
    ):
        # 仅对正式交易所日历与V2制度变更日历合同允许固定日期事实。
        date_exempt = True
    else:
        date_exempt = False
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeError:
        return ["业务文本不是有效UTF-8"]
    errors = []
    if not date_exempt and (
        FIXED_ISO_DATE.search(text) or FIXED_DATE_CALL.search(text)
    ):
        errors.append("固定交易日期进入现役源码/配置")
    is_official_index_catalog = path == "config/contracts/market-reference-indices.json"
    if not is_official_index_catalog and (
        FIXED_SYMBOL.search(text)
        or any(BARE_FIXED_SYMBOL.search(line) for line in text.splitlines())
    ):
        errors.append("固定证券样例进入现役源码/配置")
    if FIXED_BOARD_SELECTOR.search(text) or FIXED_BOARD_BRANCH.search(text):
        errors.append("固定板别进入现役源码/配置")
    if path == "config/runtime.defaults.json":
        errors.extend(_config_path_errors(text))
    elif path.endswith(".json"):
        errors.extend(_json_path_errors(path, text))
    if path.endswith((".py", ".pyi")):
        errors.extend(_file_io_path_errors(path, text))
    elif path.startswith("web/"):
        errors.extend(_external_path_errors(path, text))
        if re.search(
            r"""(?is)(?:fetch|XMLHttpRequest|FileReader|sendBeacon)\s*\([^)]*?\.(?:jsonl|ndjson|csv|tsv|parquet|sqlite|sqlite3|db|duckdb|feather|arrow|xlsx|xls|pkl|pickle)\b""",
            text,
        ):
            errors.append("页面API路径引用每日旁路文件格式")
        for match in WEB_EXTERNAL_URL.finditer(text):
            url = match.group(0).rstrip(".,;:)]}")
            if url not in ALLOWED_WEB_XML_NAMESPACES:
                errors.append(f"页面包含外部HTTP(S)链接：{url}")
    return sorted(set(errors))


def path_error(path: str) -> str | None:
    p = PurePosixPath(path)
    if p.is_absolute() or ".." in p.parts or "\\" in path:
        return "路径不合法"
    if path in ROOT_FILES:
        return None
    if path == "devtools/stock_a_git_guard.py":
        return None
    parts = p.parts
    lower = [x.casefold() for x in parts]
    if not parts or any(x in DENIED_PARTS for x in lower):
        return "测试、过程材料、数据、产物或缓存路径禁止提交"
    if parts[0] == "config" and len(parts) > 1 and lower[1] == "private":
        return "私密配置禁止提交"
    if DENIED_TEST_NAME.search(p.name) or DENIED_PROCESS_NAME.search(p.name):
        return "测试或阶段材料命名禁止提交"
    if p.suffix.casefold() in {".md", ".json", ".html", ".xml"} and (
        DENIED_RECORD_NAME.search(p.stem) or p.stem.endswith(("回执", "报告"))
    ):
        return "执行报告、回执、快照或结果文件禁止提交"
    if parts[0] == "docs":
        if (
            len(parts) >= 3
            and parts[1] in {"requirements", "design", "changes"}
            and p.suffix == ".md"
        ):
            return None
        return "文档仅允许正式需求、设计和明确需求变更"
    if parts[0] == ".agents":
        if len(parts) == 3 and parts[1] == "rules" and p.suffix == ".md":
            return None
        if len(parts) == 4 and parts[1] == "skills" and parts[3] == "SKILL.md":
            return None
        return ".agents 仅允许 rules/*.md 与 skills/<name>/SKILL.md"
    if parts[0] in EXTENSIONS and len(parts) >= 2 and p.suffix in EXTENSIONS[parts[0]]:
        return None
    return "不在业务与正式规范白名单内"


def git(*args: str) -> bytes:
    return subprocess.check_output(["git", *args], stderr=subprocess.PIPE)


def index_records():
    for raw in git("ls-files", "--stage", "-z").split(b"\0"):
        if not raw:
            continue
        meta, path = raw.split(b"\t", 1)
        mode, oid, stage = meta.decode("ascii").split()
        yield path.decode("utf-8"), mode, stage, oid


def index_changed_paths() -> set[str] | None:
    """返回本次暂存区相对 HEAD 新增/修改/重命名的路径；无 HEAD 时返回 None 表示全量检查。"""
    try:
        git("rev-parse", "--verify", "HEAD")
    except subprocess.CalledProcessError:
        return None
    raw = git("diff", "--cached", "--name-only", "-z", "--diff-filter=ACMR")
    return {item.decode("utf-8") for item in raw.split(b"\0") if item}


def tree_records(commit: str):
    for raw in git("ls-tree", "-rz", commit).split(b"\0"):
        if not raw:
            continue
        meta, path = raw.split(b"\t", 1)
        mode, kind, oid = meta.decode("ascii").split()
        yield path.decode("utf-8"), mode, "0", oid


def commit_changed_paths(commit: str) -> set[str]:
    """返回单个 commit 相对父提交实际新增/修改/重命名的路径集合。"""
    raw = git(
        "diff-tree",
        "--root",
        "--no-commit-id",
        "--name-only",
        "-r",
        "-z",
        "--diff-filter=ACMR",
        commit,
    )
    return {item.decode("utf-8") for item in raw.split(b"\0") if item}


def check_records(
    records,
    errors: set[str],
    read_blob=None,
    *,
    allow_legacy_catalog=False,
    content_paths: set[str] | None = None,
    checked_blobs: set[tuple[str, str]] | None = None,
):
    records = list(records)
    allowed_config = None
    need_config_catalog = read_blob is not None and (
        content_paths is None
        or "config/runtime.defaults.json" in content_paths
        or any(p.startswith("config/") for p in content_paths)
    )
    if need_config_catalog:
        try:
            defaults = json.loads(read_blob("config/runtime.defaults.json"))
            policy = defaults.get("configuration_policy")
            if policy is None and allow_legacy_catalog:
                # 兼容规则生效前的两份既有公共配置历史，不放行任意历史配置。
                allowed_config = {
                    "config/runtime.defaults.json",
                    "config/contracts/day-chain.contract.json",
                }
            else:
                if (
                    not policy
                    or policy["root"] != "G:/codex work/Stock A/config"
                    or not policy["root_only"]
                    or policy.get("test_configuration_or_fixture_allowed") is not False
                    or policy.get("unknown_files") != "REJECT"
                ):
                    raise ValueError("配置根或目录缺失")
                allowed_config = set()
                for entry in policy["public_files"]:
                    path = "config/" + entry["path"]
                    if (
                        path_error(path)
                        or (
                            entry["role"]
                            not in {
                                "BUSINESS_RUNTIME_CONFIGURATION",
                                "BUSINESS_PIPELINE_DESIGN_CONTRACT",
                                "BUSINESS_PIPELINE_DESIGN_CONTRACT_MODULE",
                                "BUSINESS_PARAMETER_CONTRACT",
                                "BUSINESS_SOURCE_CONTRACT",
                                "BUSINESS_CONFIGURATION_SCHEMA",
                                "PRICE_PROFILE_SEMANTICS_CONTRACT",
                                "PRICE_PROFILE_SEMANTICS_MODULE",
                            }
                            and not (
                                path == "config/research-auto/antigravity.template.json"
                                and entry["role"] == "RESEARCH_AUTO_TEMPLATE"
                                and entry.get("contract") == "STOCK-A-RESEARCH-AUTO/R1"
                            )
                        )
                        or not entry.get("contract")
                        or not entry.get("consumer")
                    ):
                        raise ValueError("公共配置登记不合法")
                    if path in allowed_config:
                        raise ValueError("公共配置重复登记")
                    allowed_config.add(path)
                present = {r[0] for r in records}
                if not allowed_config <= present:
                    raise ValueError("公共配置登记引用不存在的文件")
        except (
            KeyError,
            TypeError,
            ValueError,
            UnicodeError,
            subprocess.CalledProcessError,
        ):
            errors.add(
                "config/runtime.defaults.json：配置根/公共文件角色目录无法校验，拒绝提交/推送"
            )
            allowed_config = set()
    for rec in records:
        path, mode, stage = rec[0], rec[1], rec[2]
        oid = rec[3] if len(rec) > 3 else ""
        reason = path_error(path)
        check_content = read_blob is not None and (
            content_paths is None or path in content_paths
        )
        if allowed_config is not None and path.startswith("config/") and not reason:
            if path not in allowed_config:
                reason = "未在唯一公共业务配置目录登记，禁止测试/任务配置混入"
            elif check_content:
                try:
                    if path.endswith(".json"):
                        obj = json.loads(read_blob(path))
                        if isinstance(obj, dict) and any(
                            k in obj
                            for k in (
                                "test_cases",
                                "fixtures",
                                "oracle",
                                "expected_results",
                            )
                        ):
                            reason = "公共配置包含测试向量/fixture/Oracle内容"
                except (ValueError, UnicodeError, subprocess.CalledProcessError):
                    reason = "已登记公共JSON配置无法解析"
        if check_content and path.startswith("docs/") and not reason:
            lines = read_blob(path).decode("utf-8-sig").splitlines()
            heading = lines[0] if lines else ""
            if re.search(
                r"测试(?:报告|方案|计划|记录|说明)|阶段(?:任务|报告)|回执|执行报告|验收报告|test\s+(?:plan|report)",
                heading,
                re.I,
            ):
                reason = "实际测试/阶段材料标题不能包装为正式业务设计"
        if mode not in {"100644", "100755"}:
            reason = "禁止链接/子模块绕过当前业务工作空间"
        if stage != "0":
            reason = "存在未解决的索引冲突"
        if reason:
            errors.add(f"{path}：{reason}")
        if check_content and not reason:
            blob_key = (path, oid) if oid else None
            if checked_blobs is not None and blob_key is not None:
                if blob_key in checked_blobs:
                    continue
                checked_blobs.add(blob_key)
            try:
                content_errors = business_content_errors(path, read_blob(path))
            except (UnicodeError, subprocess.CalledProcessError):
                content_errors = ["无法读取业务内容"]
            for content_error in content_errors:
                errors.add(f"{path}：{content_error}")


def check_business_root(root_path: str, errors: set[str]) -> None:
    root = os.path.abspath(root_path)
    for family in ("src", "web", "config", "migrations", "migrations_v2"):
        base = os.path.join(root, family)
        if not os.path.isdir(base):
            continue
        for current, directories, files in os.walk(base, followlinks=False):
            directories[:] = [
                name
                for name in directories
                if not os.path.islink(os.path.join(current, name))
            ]
            for name in files:
                full_path = os.path.join(current, name)
                if os.path.islink(full_path):
                    continue
                relative = os.path.relpath(full_path, root).replace("\\", "/")
                try:
                    raw = open(full_path, "rb").read()
                except OSError:
                    errors.add(f"{relative}：无法读取业务内容")
                    continue
                for content_error in business_content_errors(relative, raw):
                    errors.add(f"{relative}：{content_error}")


def main():
    errors: set[str] = set()
    root = (
        git("rev-parse", "--show-toplevel").decode("utf-8").strip().replace("\\", "/")
    )
    mode = sys.argv[1] if len(sys.argv) > 1 else "index"
    if root.casefold() == "g:/codex work/stock a_ext":
        branch = git("branch", "--show-current").decode("utf-8").strip()
        if branch != "dev-ext":
            raise RuntimeError("EXT01工作树仅允许dev-ext分支")
    elif root.casefold() != "g:/codex work/stock a":
        raise RuntimeError("Stock A准入只适用于批准的唯一工作空间")
    if mode == "business-check":
        if len(sys.argv) != 4 or sys.argv[2] != "--root":
            raise RuntimeError("business-check必须提供--root目录")
        check_business_root(sys.argv[3], errors)
    elif mode == "index":
        check_records(
            index_records(),
            errors,
            lambda p: git("show", ":" + p),
            content_paths=index_changed_paths(),
        )
    elif mode == "pre-push":
        checked_blobs: set[tuple[str, str]] = set()
        for line in sys.stdin:
            fields = line.strip().split()
            if len(fields) != 4:
                raise RuntimeError("Git推送引用格式无效")
            local_ref, local_sha, remote_ref, remote_sha = fields
            if root.casefold() == "g:/codex work/stock a_ext" and (
                local_ref != "refs/heads/dev-ext" or remote_ref != "refs/heads/dev-ext"
            ):
                raise RuntimeError("EXT01工作树仅允许推送dev-ext")
            if set(local_sha) == {"0"}:
                continue
            is_new_remote = set(remote_sha) == {"0"}
            if is_new_remote:
                commits = (
                    git("rev-list", local_sha, "--not", "--remotes")
                    .decode("ascii")
                    .splitlines()
                )
            else:
                commits = (
                    git("rev-list", remote_sha + ".." + local_sha)
                    .decode("ascii")
                    .splitlines()
                )
            if not commits:
                # 无新提交时仅校验目标树路径白名单，不重复全量内容扫描。
                check_records(tree_records(local_sha), errors, read_blob=None)
                continue
            # 对待推送范围内的每个提交仅扫描实际变更文件内容，同一 (path, oid) 去重只扫一次。
            for commit in commits:
                changed = commit_changed_paths(commit)
                check_records(
                    tree_records(commit),
                    errors,
                    lambda p, c=commit: git("show", c + ":" + p),
                    allow_legacy_catalog=True,
                    content_paths=changed,
                    checked_blobs=checked_blobs,
                )
    else:
        raise RuntimeError("未知Git准入模式")
    if errors:
        print(
            "Stock A Git准入拒绝：仅允许业务代码/运行必需组成和正式需求、设计、需求变更。",
            file=sys.stderr,
        )
        for line in sorted(errors):
            print(" - " + line, file=sys.stderr)
        print(
            "请移出暂存区，按AGENTS将测试或过程材料保留在外部目录。禁止force-add/no-verify绕过。",
            file=sys.stderr,
        )
        return 1
    print("Stock A Git准入：通过路径/类型及动态日期、固定证券/板别和每日旁路文件检查。")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, subprocess.CalledProcessError, RuntimeError, UnicodeError) as exc:
        print(
            "Stock A Git准入未能完成：" + type(exc).__name__ + "；拒绝提交/推送。",
            file=sys.stderr,
        )
        raise SystemExit(1)
