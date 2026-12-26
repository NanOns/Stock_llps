"""安全 AST 自定义因子公式 DSL 编译器（严禁 eval/exec，编译期波段白名单与禁未来窗拦截）。

支持语法：
- 字段引用：直接写权威个股日级列名（如 `rps20`, `pe_ttm`, `hfq_close`, `flow_5d_ratio`），
  自动绑定权威表并经 `decision_contract` 拦截越界波段与 TDX GN；
- 上游因子引用：`factor("core5_lt_amihud_20")`；
- 算术与比较：`+`, `-`, `*`, `/`（自动除零保护）, `<`, `<=`, `>`, `>=`, `==`, `!=`, `and`, `or`；
- 标量函数：`abs`, `log`, `log1p`, `sqrt`, `sign`, `clip(x, lo, hi)`, `min2(a, b)`, `max2(a, b)`, `where(cond, a, b)`；
- 截面函数（研究池 ACTUAL 有效股内计算）：`cs_rank(x)` ([0,100]), `cs_pct(x)` ([0,1]), `cs_zscore(x)` (MAD去极值), `cs_demean(x)`；
- 时序函数（无 DATA_MISSING 断段、仅向过去正整数窗口 1..250）：
  `ts_delay(x, n)`, `ts_delta(x, n)`, `ts_mean(x, n)`, `ts_std(x, n)`, `ts_sum(x, n)`,
  `ts_min(x, n)`, `ts_max(x, n)`, `ts_rank(x, n)`, `ts_corr(x, y, n)`。
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

import polars as pl

from stock_a.pro_v2.compute.decision_contract import (
    DECISION_AT_ORDER,
    FIELD_EARLIEST_DECISION_AT,
    validate_decision_at_fields,
)
from stock_a.pro_v2.compute.thresholds import (
    FACTOR_SECTION_HARD_MIN,
    FACTOR_STD_EPSILON,
    RRG_MAD_SCALE,
    RRG_WINSOR_SIGMA,
)
from stock_a.pro_v2.factors.plugins._helpers import (
    LIMITS,
    MONEYFLOW,
    PRICE,
    SECTION,
    actual_windows,
    align_panel,
    over_segment,
)
from stock_a.pro_v2.factors.protocol import (
    PANEL_KEYS,
    FactorContext,
    FactorSpec,
    InputField,
)
from stock_a.pro_v2.factors.registry import canonical_hash
from stock_a.pro_v2.lake.schemas import (
    DECISION_AT_NEXT_OPEN_0905,
    LAKE_TABLE_SCHEMAS,
)

CUSTOM_FACTOR_ID_RE = re.compile(r"^custom_[a-z][a-z0-9_]{1,60}$")
DSL_VERSION = "2.0.0-custom-dsl"
MAX_EXPR_LENGTH = 2000
MAX_AST_NODES = 120
MAX_AST_DEPTH = 16
MAX_TS_WINDOW = 250
_DIV_EPS = 1e-12

# 优先按个股日级表的权威归属解析字段，避免同名列 join 冲突
_STOCK_DAILY_TABLES: tuple[str, ...] = (
    PRICE,
    SECTION,
    LIMITS,
    MONEYFLOW,
)

_COLUMN_TO_TABLE: dict[str, str] = {}
for _tbl in _STOCK_DAILY_TABLES:
    for _col in LAKE_TABLE_SCHEMAS[_tbl].names:
        if _col not in PANEL_KEYS and _col not in _COLUMN_TO_TABLE:
            _COLUMN_TO_TABLE[_col] = _tbl

_SCALAR_FUNCS: dict[str, int] = {
    "abs": 1,
    "log": 1,
    "log1p": 1,
    "sqrt": 1,
    "sign": 1,
    "clip": 3,
    "min2": 2,
    "max2": 2,
    "where": 3,
}
_CS_FUNCS: frozenset[str] = frozenset({"cs_rank", "cs_pct", "cs_zscore", "cs_demean"})
_TS_UNARY_FUNCS: frozenset[str] = frozenset(
    {
        "ts_delay",
        "ts_delta",
        "ts_mean",
        "ts_std",
        "ts_sum",
        "ts_min",
        "ts_max",
        "ts_rank",
    }
)
_TS_BINARY_FUNCS: frozenset[str] = frozenset({"ts_corr"})
_ALL_FUNCS = (
    set(_SCALAR_FUNCS)
    | set(_CS_FUNCS)
    | set(_TS_UNARY_FUNCS)
    | set(_TS_BINARY_FUNCS)
    | {"factor"}
)


def list_dsl_available_fields() -> list[dict[str, str]]:
    """返回自定义公式 DSL 可用的全部白名单字段及其所属表与最早决策波段。"""
    items: list[dict[str, str]] = []
    for col, table in sorted(_COLUMN_TO_TABLE.items()):
        if col not in FIELD_EARLIEST_DECISION_AT:
            continue
        items.append(
            {
                "field": col,
                "table": table,
                "minimum_decision_at": FIELD_EARLIEST_DECISION_AT[col],
            }
        )
    return items


@dataclass(frozen=True)
class CompiledExpressionMeta:
    formula_expr: str
    required_fields: tuple[InputField, ...]
    depends_on: tuple[str, ...]
    minimum_decision_at: str
    warmup_sessions: int
    uses_cross_section: bool
    uses_time_series: bool
    formula_hash: str


@dataclass(frozen=True)
class _DynamicFactorPlugin:
    spec: FactorSpec
    _compute_fn: object

    def compute(self, ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
        return self._compute_fn(ctx, params)  # type: ignore[operator]


def _extract_positive_window(node: ast.AST, func_name: str, *, min_win: int = 1) -> int:
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.USub):
        raise ValueError(f"函数 {func_name} 严禁使用负数未来窗口")
    if not isinstance(node, ast.Constant) or type(node.value) is not int:
        raise ValueError(f"函数 {func_name} 的窗口参数必须为静态正整数常量")
    n = node.value
    if n < min_win or n > MAX_TS_WINDOW:
        raise ValueError(
            f"函数 {func_name} 的窗口必须在 [{min_win}, {MAX_TS_WINDOW}] 之间，实得 {n}"
        )
    return n


def _analyze_ast(
    tree: ast.AST,
    *,
    self_factor_id: str | None,
    known_factor_ids: frozenset[str] | None,
) -> tuple[set[InputField], list[str], int, bool, bool]:
    fields: set[InputField] = {
        InputField(PRICE, "bar_state"),
        InputField(SECTION, "is_research_universe"),
    }
    deps: list[str] = []
    uses_cs = False
    uses_ts = False
    node_count = 0

    def _visit(node: ast.AST, depth: int) -> int:
        nonlocal node_count, uses_cs, uses_ts
        node_count += 1
        if node_count > MAX_AST_NODES:
            raise ValueError(f"公式过于复杂（AST 节点数超过上限 {MAX_AST_NODES}）")
        if depth > MAX_AST_DEPTH:
            raise ValueError(f"公式嵌套层级过深（超过上限 {MAX_AST_DEPTH}）")

        if isinstance(node, ast.Expression):
            return _visit(node.body, depth + 1)
        if isinstance(node, ast.Constant):
            if isinstance(node.value, (int, float, bool)):
                if isinstance(node.value, float) and (
                    node.value != node.value or abs(node.value) == float("inf")
                ):
                    raise ValueError("公式禁止包含 NaN/Inf 常量")
                return 0
            raise ValueError(f"公式不允许使用非数值常量：{node.value!r}")
        if isinstance(node, ast.Name):
            name = node.id
            if name.startswith("_"):
                raise ValueError(f"非法标识符：{name}")
            # 先过波段白名单拦截 TDX GN 与未登记字段
            validate_decision_at_fields(DECISION_AT_NEXT_OPEN_0905, (name,))
            if name not in _COLUMN_TO_TABLE:
                raise ValueError(f"字段 {name} 不属于个股日级可用数据列")
            fields.add(InputField(_COLUMN_TO_TABLE[name], name))
            return 0
        if isinstance(node, ast.UnaryOp):
            if not isinstance(node.op, (ast.UAdd, ast.USub)):
                raise ValueError(f"不支持的一元运算符：{type(node.op).__name__}")
            return _visit(node.operand, depth + 1)
        if isinstance(node, ast.BinOp):
            if not isinstance(node.op, (ast.Add, ast.Sub, ast.Mult, ast.Div)):
                raise ValueError(f"不支持的二元运算符：{type(node.op).__name__}")
            return max(_visit(node.left, depth + 1), _visit(node.right, depth + 1))
        if isinstance(node, ast.BoolOp):
            if not isinstance(node.op, (ast.And, ast.Or)):
                raise ValueError(f"不支持的逻辑运算符：{type(node.op).__name__}")
            return max(_visit(v, depth + 1) for v in node.values)
        if isinstance(node, ast.Compare):
            if len(node.ops) != 1 or len(node.comparators) != 1:
                raise ValueError("比较表达式请写为二元形式，如 (a > b) and (b > c)")
            if not isinstance(
                node.ops[0], (ast.Lt, ast.LtE, ast.Gt, ast.GtE, ast.Eq, ast.NotEq)
            ):
                raise ValueError(f"不支持的比较运算符：{type(node.ops[0]).__name__}")
            return max(
                _visit(node.left, depth + 1), _visit(node.comparators[0], depth + 1)
            )
        if isinstance(node, ast.Call):
            if not isinstance(node.func, ast.Name):
                raise ValueError("公式禁止属性方法调用或动态函数调用")
            if node.keywords:
                raise ValueError("公式函数仅支持位置参数")
            fname = node.func.id
            if fname not in _ALL_FUNCS:
                raise ValueError(f"不支持的公式函数：{fname}")
            if fname == "factor":
                if (
                    len(node.args) != 1
                    or not isinstance(node.args[0], ast.Constant)
                    or not isinstance(node.args[0].value, str)
                ):
                    raise ValueError(
                        'factor("factor_id") 必须传入单个因子 ID 字符串常量'
                    )
                ref_id = node.args[0].value.strip()
                if not ref_id:
                    raise ValueError("factor() 参数不能为空")
                if self_factor_id and ref_id == self_factor_id:
                    raise ValueError(f"因子不可自引用：{ref_id}")
                if known_factor_ids is not None and ref_id not in known_factor_ids:
                    raise ValueError(f"引用了未注册的上游因子：{ref_id}")
                if ref_id not in deps:
                    deps.append(ref_id)
                return 0
            if fname in _SCALAR_FUNCS:
                expected_argc = _SCALAR_FUNCS[fname]
                if len(node.args) != expected_argc:
                    raise ValueError(f"函数 {fname} 需要 {expected_argc} 个参数")
                return max(_visit(arg, depth + 1) for arg in node.args)
            if fname in _CS_FUNCS:
                if len(node.args) != 1:
                    raise ValueError(f"截面函数 {fname} 仅接受 1 个参数")
                uses_cs = True
                return _visit(node.args[0], depth + 1)
            if fname in _TS_UNARY_FUNCS:
                if len(node.args) != 2:
                    raise ValueError(f"时序函数 {fname} 需要 2 个参数：(expr, window)")
                min_w = 2 if fname in ("ts_std", "ts_rank") else 1
                win = _extract_positive_window(node.args[1], fname, min_win=min_w)
                uses_ts = True
                child_warm = _visit(node.args[0], depth + 1)
                extra = win + 1 if fname in ("ts_delay", "ts_delta") else win
                return child_warm + extra
            if fname in _TS_BINARY_FUNCS:
                if len(node.args) != 3:
                    raise ValueError(
                        f"时序相关函数 {fname} 需要 3 个参数：(x, y, window)"
                    )
                win = _extract_positive_window(node.args[2], fname, min_win=2)
                uses_ts = True
                return (
                    max(
                        _visit(node.args[0], depth + 1), _visit(node.args[1], depth + 1)
                    )
                    + win
                )
        raise ValueError(f"公式包含不允许的语法结构：{type(node).__name__}")

    warmup = _visit(tree, 0)
    return fields, deps, warmup, uses_cs, uses_ts


def _evaluate_ast_frame(
    tree: ast.AST,
    df: pl.DataFrame,
) -> tuple[pl.DataFrame, str]:
    """将安全 AST 分步求值为 Polars 列，完整支持截面与时序任意嵌套。"""
    work = df
    counter = 0

    def _next_col() -> str:
        nonlocal counter
        col = f"__dsl_{counter}"
        counter += 1
        return col

    def _finite_float(col_name: str) -> pl.Expr:
        c = pl.col(col_name).cast(pl.Float64)
        return pl.when(c.is_finite()).then(c)

    def _eval(node: ast.AST) -> str:
        nonlocal work
        if isinstance(node, ast.Expression):
            return _eval(node.body)
        if isinstance(node, ast.Constant):
            out = _next_col()
            if isinstance(node.value, bool):
                work = work.with_columns(
                    pl.lit(node.value, dtype=pl.Boolean).alias(out)
                )
            else:
                work = work.with_columns(
                    pl.lit(float(node.value), dtype=pl.Float64).alias(out)
                )
            return out
        if isinstance(node, ast.Name):
            out = _next_col()
            dtype = work.schema[node.id]
            if dtype == pl.Boolean:
                work = work.with_columns(pl.col(node.id).alias(out))
            else:
                work = work.with_columns(_finite_float(node.id).alias(out))
            return out
        if isinstance(node, ast.UnaryOp):
            src = _eval(node.operand)
            out = _next_col()
            expr = _finite_float(src)
            if isinstance(node.op, ast.USub):
                expr = -expr
            work = work.with_columns(expr.alias(out))
            return out
        if isinstance(node, ast.BinOp):
            left = _eval(node.left)
            right = _eval(node.right)
            out = _next_col()
            le, re_ = _finite_float(left), _finite_float(right)
            if isinstance(node.op, ast.Add):
                expr = le + re_
            elif isinstance(node.op, ast.Sub):
                expr = le - re_
            elif isinstance(node.op, ast.Mult):
                expr = le * re_
            else:
                expr = pl.when(re_.abs() > _DIV_EPS).then(le / re_)
            work = work.with_columns(pl.when(expr.is_finite()).then(expr).alias(out))
            return out
        if isinstance(node, ast.BoolOp):
            cols = [_eval(v) for v in node.values]
            out = _next_col()
            expr = pl.col(cols[0]).cast(pl.Boolean)
            for c in cols[1:]:
                rhs = pl.col(c).cast(pl.Boolean)
                expr = (expr & rhs) if isinstance(node.op, ast.And) else (expr | rhs)
            work = work.with_columns(expr.alias(out))
            return out
        if isinstance(node, ast.Compare):
            left = _eval(node.left)
            right = _eval(node.comparators[0])
            out = _next_col()
            le, re_ = _finite_float(left), _finite_float(right)
            op = node.ops[0]
            if isinstance(op, ast.Lt):
                cmp = le < re_
            elif isinstance(op, ast.LtE):
                cmp = le <= re_
            elif isinstance(op, ast.Gt):
                cmp = le > re_
            elif isinstance(op, ast.GtE):
                cmp = le >= re_
            elif isinstance(op, ast.Eq):
                cmp = le == re_
            else:
                cmp = le != re_
            work = work.with_columns(
                pl.when(le.is_not_null() & re_.is_not_null()).then(cmp).alias(out)
            )
            return out
        if isinstance(node, ast.Call):
            assert isinstance(node.func, ast.Name)
            fname = node.func.id
            if fname == "factor":
                assert isinstance(node.args[0], ast.Constant)
                dep_col = f"__dep_{node.args[0].value.strip()}"
                out = _next_col()
                work = work.with_columns(_finite_float(dep_col).alias(out))
                return out
            if fname in _SCALAR_FUNCS:
                arg_cols = [_eval(a) for a in node.args]
                out = _next_col()
                if fname == "abs":
                    expr = _finite_float(arg_cols[0]).abs()
                elif fname == "log":
                    x = _finite_float(arg_cols[0])
                    expr = pl.when(x > 0).then(x.log())
                elif fname == "log1p":
                    x = _finite_float(arg_cols[0])
                    expr = pl.when(x > -1.0).then(x.log1p())
                elif fname == "sqrt":
                    x = _finite_float(arg_cols[0])
                    expr = pl.when(x >= 0).then(x.sqrt())
                elif fname == "sign":
                    expr = _finite_float(arg_cols[0]).sign()
                elif fname == "clip":
                    x = _finite_float(arg_cols[0])
                    lo = _finite_float(arg_cols[1])
                    hi = _finite_float(arg_cols[2])
                    expr = pl.when(lo <= hi).then(
                        pl.max_horizontal(lo, pl.min_horizontal(x, hi))
                    )
                elif fname == "min2":
                    a, b = _finite_float(arg_cols[0]), _finite_float(arg_cols[1])
                    expr = pl.when(a.is_not_null() & b.is_not_null()).then(
                        pl.min_horizontal(a, b)
                    )
                elif fname == "max2":
                    a, b = _finite_float(arg_cols[0]), _finite_float(arg_cols[1])
                    expr = pl.when(a.is_not_null() & b.is_not_null()).then(
                        pl.max_horizontal(a, b)
                    )
                else:  # where(cond, a, b)
                    cond = pl.col(arg_cols[0]).cast(pl.Boolean)
                    a, b = _finite_float(arg_cols[1]), _finite_float(arg_cols[2])
                    expr = pl.when(cond.eq(True)).then(a).when(cond.eq(False)).then(b)
                work = work.with_columns(
                    pl.when(expr.is_finite()).then(expr).alias(out)
                )
                return out

            if fname in _CS_FUNCS:
                src = _eval(node.args[0])
                out = _next_col()
                eligible = (
                    (pl.col("bar_state") == "ACTUAL")
                    & pl.col("is_research_universe").eq(True)
                    & _finite_float(src).is_not_null()
                )
                masked = pl.when(eligible).then(_finite_float(src))
                cnt = masked.count().over("trade_date")
                if fname == "cs_rank":
                    expr = pl.when(eligible & (cnt >= FACTOR_SECTION_HARD_MIN)).then(
                        (masked.rank(method="average").over("trade_date") - 1.0)
                        * 100.0
                        / (cnt - 1.0)
                    )
                elif fname == "cs_pct":
                    expr = pl.when(eligible & (cnt >= FACTOR_SECTION_HARD_MIN)).then(
                        (masked.rank(method="average").over("trade_date") - 1.0)
                        / (cnt - 1.0)
                    )
                elif fname == "cs_demean":
                    expr = pl.when(eligible & (cnt >= FACTOR_SECTION_HARD_MIN)).then(
                        masked - masked.mean().over("trade_date")
                    )
                else:  # cs_zscore (MAD 去极值后标准分)
                    med = masked.median().over("trade_date")
                    mad = (masked - med).abs().median().over(
                        "trade_date"
                    ) * RRG_MAD_SCALE
                    lo = med - RRG_WINSOR_SIGMA * mad
                    hi = med + RRG_WINSOR_SIGMA * mad
                    wins = (
                        pl.when(mad > FACTOR_STD_EPSILON)
                        .then(pl.max_horizontal(lo, pl.min_horizontal(masked, hi)))
                        .otherwise(masked)
                    )
                    std = wins.std(ddof=1).over("trade_date")
                    expr = pl.when(
                        eligible
                        & (cnt >= FACTOR_SECTION_HARD_MIN)
                        & (std > FACTOR_STD_EPSILON)
                    ).then((wins - wins.mean().over("trade_date")) / std)
                work = work.with_columns(
                    pl.when(expr.is_finite()).then(expr).alias(out)
                )
                return out

            if fname in _TS_UNARY_FUNCS:
                src = _eval(node.args[0])
                win = int(node.args[1].value)  # type: ignore[attr-defined]
                out = _next_col()
                act = actual_windows(work.select(*PANEL_KEYS, "bar_state", src))
                x = _finite_float(src)
                if fname == "ts_delay":
                    expr = over_segment(x.shift(win))
                elif fname == "ts_delta":
                    expr = x - over_segment(x.shift(win))
                elif fname == "ts_mean":
                    expr = over_segment(x.rolling_mean(win))
                elif fname == "ts_std":
                    expr = over_segment(x.rolling_std(win, ddof=1))
                elif fname == "ts_sum":
                    expr = over_segment(x.rolling_sum(win))
                elif fname == "ts_min":
                    expr = over_segment(x.rolling_min(win))
                elif fname == "ts_max":
                    expr = over_segment(x.rolling_max(win))
                else:  # ts_rank
                    expr = over_segment(
                        x.rolling_map(
                            lambda s: (
                                float((s <= s[-1]).sum() - 1) / (len(s) - 1)
                                if s.null_count() == 0 and len(s) >= 2
                                else None
                            ),
                            window_size=win,
                            min_samples=win,
                        )
                    )
                computed = act.select(
                    *PANEL_KEYS, pl.when(expr.is_finite()).then(expr).alias(out)
                )
                work = work.join(computed, on=PANEL_KEYS, how="left", validate="1:1")
                return out

            if fname in _TS_BINARY_FUNCS:
                sx = _eval(node.args[0])
                sy = _eval(node.args[1])
                win = int(node.args[2].value)  # type: ignore[attr-defined]
                out = _next_col()
                act = actual_windows(work.select(*PANEL_KEYS, "bar_state", sx, sy))
                x, y = _finite_float(sx), _finite_float(sy)
                var_ok = (x.rolling_max(win) > x.rolling_min(win)) & (
                    y.rolling_max(win) > y.rolling_min(win)
                )
                corr = (
                    pl.when(over_segment(var_ok))
                    .then(
                        over_segment(
                            pl.rolling_corr(x, y, window_size=win, min_samples=win)
                        )
                    )
                    .clip(-1.0, 1.0)
                )
                computed = act.select(
                    *PANEL_KEYS, pl.when(corr.is_finite()).then(corr).alias(out)
                )
                work = work.join(computed, on=PANEL_KEYS, how="left", validate="1:1")
                return out
        raise ValueError(f"无法执行未支持的 AST 节点：{type(node).__name__}")

    final_col = _eval(tree)
    return work, final_col


def validate_custom_expression(
    formula_expr: str,
    *,
    factor_id: str | None = None,
    direction: int = 1,
    known_factor_ids: Iterable[str] | None = None,
    upstream_min_decision: Mapping[str, str] | None = None,
    upstream_warmup: Mapping[str, int] | None = None,
) -> CompiledExpressionMeta:
    """静态解析、校验并推导自定义公式的依赖列、最低波段、预热窗与规范哈希。"""
    if direction not in (-1, 1):
        raise ValueError("因子方向必须为 +1 或 -1")
    text = str(formula_expr or "").strip()
    if not text:
        raise ValueError("自定义公式不能为空")
    if len(text) > MAX_EXPR_LENGTH:
        raise ValueError(f"公式长度超过上限 {MAX_EXPR_LENGTH} 字符")
    try:
        tree = ast.parse(text, mode="eval")
    except SyntaxError as exc:
        raise ValueError(f"公式语法错误：{exc.msg}（第 {exc.offset or 0} 列）") from exc

    known_set = frozenset(known_factor_ids) if known_factor_ids is not None else None
    fields, deps, own_warmup, uses_cs, uses_ts = _analyze_ast(
        tree, self_factor_id=factor_id, known_factor_ids=known_set
    )
    ordered_fields = tuple(sorted(fields))
    ordered_deps = tuple(deps)

    waves = [FIELD_EARLIEST_DECISION_AT[f.column] for f in ordered_fields]
    if upstream_min_decision:
        for dep in ordered_deps:
            if dep in upstream_min_decision:
                waves.append(upstream_min_decision[dep])
    min_wave = max(waves, key=DECISION_AT_ORDER.__getitem__)

    dep_warm = (
        max((upstream_warmup.get(dep, 0) for dep in ordered_deps), default=0)
        if upstream_warmup
        else 0
    )
    total_warmup = own_warmup + dep_warm if uses_ts else max(own_warmup, dep_warm)

    fhash = canonical_hash(
        [
            "CUSTOM_EXPRESSION",
            DSL_VERSION,
            text,
            direction,
            [(f.table, f.column) for f in ordered_fields],
            list(ordered_deps),
        ]
    )
    return CompiledExpressionMeta(
        formula_expr=text,
        required_fields=ordered_fields,
        depends_on=ordered_deps,
        minimum_decision_at=min_wave,
        warmup_sessions=total_warmup,
        uses_cross_section=uses_cs,
        uses_time_series=uses_ts,
        formula_hash=fhash,
    )


def compile_custom_expression(
    *,
    factor_id: str,
    name_cn: str,
    formula_expr: str,
    direction: int = 1,
    group_cn: str = "自定义公式",
    description_cn: str = "",
    known_factor_ids: Iterable[str] | None = None,
    upstream_min_decision: Mapping[str, str] | None = None,
    upstream_warmup: Mapping[str, int] | None = None,
) -> tuple[_DynamicFactorPlugin, CompiledExpressionMeta]:
    """将安全公式编译为标准 FactorPlugin，无缝注册至 FactorRegistry。"""
    if not CUSTOM_FACTOR_ID_RE.fullmatch(factor_id):
        raise ValueError(
            "自定义因子 ID 必须以 custom_ 开头，仅含小写字母、数字和下划线"
        )
    clean_name = str(name_cn or "").strip()
    if not clean_name:
        raise ValueError("自定义因子中文名称不能为空")

    meta = validate_custom_expression(
        formula_expr,
        factor_id=factor_id,
        direction=direction,
        known_factor_ids=known_factor_ids,
        upstream_min_decision=upstream_min_decision,
        upstream_warmup=upstream_warmup,
    )
    tree = ast.parse(meta.formula_expr, mode="eval")
    tables_needed = sorted({f.table for f in meta.required_fields} - {PRICE})
    deps = meta.depends_on

    def _compute(ctx: FactorContext, params: Mapping[str, int]) -> pl.DataFrame:
        base = ctx.inputs[PRICE]
        frame = base
        for tbl in tables_needed:
            if tbl in ctx.inputs:
                extra_cols = [
                    c for c in ctx.inputs[tbl].columns if c not in frame.columns
                ]
                if extra_cols:
                    frame = frame.join(
                        ctx.inputs[tbl].select(*PANEL_KEYS, *extra_cols),
                        on=PANEL_KEYS,
                        how="left",
                        validate="1:1",
                    )
        for dep in deps:
            dep_df = ctx.dependencies[dep].select(
                *PANEL_KEYS, pl.col("factor_value").alias(f"__dep_{dep}")
            )
            frame = frame.join(dep_df, on=PANEL_KEYS, how="left", validate="1:1")

        evaluated, out_col = _evaluate_ast_frame(tree, frame)
        final = evaluated.select(
            *PANEL_KEYS,
            pl.when(pl.col("bar_state") == "ACTUAL")
            .then(pl.col(out_col).cast(pl.Float64))
            .alias("factor_value"),
        )
        return align_panel(base, final)

    win_type = "CROSS_SECTION" if meta.uses_cross_section else "TECH_ACTUAL_R1"
    spec = FactorSpec(
        factor_id=factor_id,
        name_cn=clean_name,
        version=DSL_VERSION,
        formula_hash=meta.formula_hash,
        category="CUSTOM_EXPRESSION",
        default_stage="DRAFT",
        direction=direction,
        window_type=win_type,
        warmup_sessions=meta.warmup_sessions,
        required_fields=meta.required_fields,
        depends_on=meta.depends_on,
        pit_price_mode=None,
        params_schema=(),
        actual_window_sessions=0 if meta.uses_cross_section else meta.warmup_sessions,
        prior_session=False,
        group_cn=str(group_cn or "自定义公式").strip() or "自定义公式",
        description_cn=str(description_cn or ""),
        formula_display=meta.formula_expr,
    )
    return _DynamicFactorPlugin(spec=spec, _compute_fn=_compute), meta


__all__ = [
    "CUSTOM_FACTOR_ID_RE",
    "CompiledExpressionMeta",
    "compile_custom_expression",
    "list_dsl_available_fields",
    "validate_custom_expression",
]
