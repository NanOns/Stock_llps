"""Phase 4 通用声明式条件筛选器 DSL 与 4 套现代多维共振基准模板（V3.2）。

职责边界：
1. 提供零 `eval`、真 Kleene 三态（`True / False / UNKNOWN(None)`）的条件筛选树编译与字段提取，
   所有浮点比较强制 `is_finite()` 守卫、位图算子强制联动 `*_valid_mask` 且全部走 `decision_contract` 白名单；
2. 晚间无 W3 综合分仅通过显式虚拟列 `evening_3d_composite_score` 现场三维合成（严禁读落盘 `partial_composite_score`）；
3. 集中注册并求值 4 套现代多维共振基准模板（① RRG+突破+主力资金、② 低估值+F-Score/SUE、
   ③ 户数连降+回购+机构、④ 五灯全核无雷+综合评分主榜 Top N），强制绑定各自 `decision_at` 锁定波段。
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import polars as pl

from stock_a.pro_v2.compute.decision_contract import VIRTUAL_EVENING_3D_COMPOSITE_FIELD
from stock_a.pro_v2.compute.thresholds import (
    SIGNAL_STATS_EVENING_3D_WEIGHTS,
    TEMPLATE1_MIN_AMOUNT_RATIO20,
    TEMPLATE1_MIN_DIST_HIGH20,
    TEMPLATE1_MIN_FLOW_5D_RATIO,
    TEMPLATE1_MIN_MONEYFLOW_NET_RATIO,
    TEMPLATE1_MIN_PCT_CHG,
    TEMPLATE1_RRG_TARGET_QUADRANTS,
    TEMPLATE2_MAX_PB_PCT5Y,
    TEMPLATE2_MAX_PE_TTM_PCT5Y,
    TEMPLATE2_MIN_F_SCORE,
    TEMPLATE2_MIN_SUE,
    TEMPLATE4_DEFAULT_TOP_N,
    TEMPLATE4_FULL_COVERAGE_MASK,
    TEMPLATE4_FUND_MASK_FINANCIAL,
    TEMPLATE4_FUND_MASK_NON_FINANCIAL,
)
from stock_a.pro_v2.lake.schemas import (
    DECISION_AT_EVENING_2110,
    DECISION_AT_NEXT_OPEN_0905,
    FUND_GROUP_FINANCIAL,
    FUND_GROUP_NON_FINANCIAL,
    POSITIVE_BIT_SPEC,
    RESONANCE_TEMPLATE_CHIPS_REPURCHASE_INST,
    RESONANCE_TEMPLATE_RRG_BREAKOUT_FLOW,
    RESONANCE_TEMPLATE_SAFETY_COMPOSITE_TOP_N,
    RESONANCE_TEMPLATE_VALUE_EARNINGS,
    RISK_BIT_SPEC,
    RRG_QUADRANT_UNKNOWN,
    SAFETY_EVAL_ALL_VERIFIED,
    SCORE_TIER_FULL_4D,
    TECH_RISK_BIT_SPEC,
    VALID_RRG_QUADRANTS,
)

# 位图列 -> 对应有效掩码列与位字典单一真相映射
BITFLAG_VALID_COL_MAP: dict[str, str] = {
    "risk_flags": "risk_valid_mask",
    "tech_risk_flags": "tech_risk_valid_mask",
    "positive_flags": "positive_valid_mask",
}
BITFLAG_KEY_MAP: dict[str, dict[str, int]] = {
    "risk_flags": {spec.key: spec.mask for spec in RISK_BIT_SPEC},
    "tech_risk_flags": {spec.key: spec.mask for spec in TECH_RISK_BIT_SPEC},
    "positive_flags": {spec.key: spec.mask for spec in POSITIVE_BIT_SPEC},
}

# 模板 ③ 所需的全部三正向催化位掩码（从 schemas.POSITIVE_BIT_SPEC 动态解析，禁写死位号）
TEMPLATE3_POSITIVE_REQUIRED_MASK: int = (
    BITFLAG_KEY_MAP["positive_flags"]["active_repurchase"]
    | BITFLAG_KEY_MAP["positive_flags"]["inst_net_buy_5d"]
    | BITFLAG_KEY_MAP["positive_flags"]["holder_num_decline_2q"]
)

_FLOAT_DTYPES = (pl.Float32, pl.Float64)
_NUMERIC_OPS: frozenset[str] = frozenset({"==", "!=", ">", ">=", "<", "<="})
_BIT_OPS: frozenset[str] = frozenset(
    {"bit_all_set", "bit_any_set", "bit_none_set_verified"}
)
_SUPPORTED_FILTER_OPS: frozenset[str] = (
    _NUMERIC_OPS
    | _BIT_OPS
    | frozenset({"between", "in", "not_in", "is_null", "is_not_null"})
)


def ensure_virtual_evening_3d_column(df: pl.DataFrame) -> pl.DataFrame:
    """在 EVENING_2110 / NEXT_OPEN_0905 下由三维子分现场合成晚间无 W3 综合分（不读落盘 partial_composite_score）。"""
    needed = ("score_momentum", "score_safety", "score_fundamental_group_pct")
    missing = [c for c in needed if c not in df.columns]
    if missing:
        raise ValueError(
            f"合成虚拟字段 {VIRTUAL_EVENING_3D_COMPOSITE_FIELD} 缺少必要三维子分列：{missing}"
        )
    wm, ws, wfd = SIGNAL_STATS_EVENING_3D_WEIGHTS
    w_sum = wm + ws + wfd
    cm = pl.col("score_momentum").cast(pl.Float64)
    cs = pl.col("score_safety").cast(pl.Float64)
    cf = pl.col("score_fundamental_group_pct").cast(pl.Float64)
    all_ok = (
        cm.is_not_null()
        & cm.is_finite()
        & cs.is_not_null()
        & cs.is_finite()
        & cf.is_not_null()
        & cf.is_finite()
    )
    return df.with_columns(
        pl.when(all_ok)
        .then((wm * cm + ws * cs + wfd * cf) / w_sum)
        .otherwise(None)
        .alias(VIRTUAL_EVENING_3D_COMPOSITE_FIELD)
    )


def _resolve_bit_mask_spec(field: str, node: Mapping[str, Any]) -> tuple[int, str]:
    """解析位图算子的掩码值与有效掩码列名。"""
    valid_field = str(
        node.get("valid_field") or BITFLAG_VALID_COL_MAP.get(field) or ""
    ).strip()
    if not valid_field:
        raise ValueError(
            f"位图条件对字段 {field!r} 必须显式指定 valid_field 或使用标准位图列"
        )
    if "mask" in node and node["mask"] is not None:
        raw_mask = node["mask"]
        if isinstance(raw_mask, bool) or not isinstance(raw_mask, int) or raw_mask <= 0:
            raise ValueError(f"位图 mask 必须为正整数，收到 {raw_mask!r}")
        return raw_mask, valid_field
    if "bits" in node and node["bits"] is not None:
        bits = node["bits"]
        if not isinstance(bits, (list, tuple)) or not bits:
            raise ValueError("位图 bits 必须为非空整数列表")
        mask = 0
        for b in bits:
            if isinstance(b, bool) or not isinstance(b, int) or b < 0 or b > 30:
                raise ValueError(f"非法位号 {b!r}")
            mask |= 1 << b
        return mask, valid_field
    if "flag_keys" in node and node["flag_keys"] is not None:
        keys = node["flag_keys"]
        if not isinstance(keys, (list, tuple)) or not keys:
            raise ValueError("位图 flag_keys 必须为非空字符串列表")
        key_map = BITFLAG_KEY_MAP.get(field)
        if not key_map:
            raise ValueError(f"字段 {field!r} 未注册标准 flag_keys 字典")
        mask = 0
        for k in keys:
            ks = str(k).strip()
            if ks not in key_map:
                raise ValueError(
                    f"字段 {field!r} 不存在位键 {ks!r}，允许值：{sorted(key_map)}"
                )
            mask |= key_map[ks]
        return mask, valid_field
    raise ValueError(f"位图条件必须提供 mask / bits / flag_keys 之一：{node!r}")


def extract_filter_fields(filter_spec: Mapping[str, Any]) -> set[str]:
    """递归提取声明式筛选树消费的全部字段名（含 other_field 与位图关联 valid_field）。"""
    if not isinstance(filter_spec, Mapping) or not filter_spec:
        raise ValueError("filter_spec 必须为非空字典")

    fields: set[str] = set()
    if "all" in filter_spec:
        children = filter_spec["all"]
        if not isinstance(children, (list, tuple)) or not children:
            raise ValueError("组合节点 'all' 必须为非空条件列表")
        for child in children:
            fields |= extract_filter_fields(child)
        return fields
    if "any" in filter_spec:
        children = filter_spec["any"]
        if not isinstance(children, (list, tuple)) or not children:
            raise ValueError("组合节点 'any' 必须为非空条件列表")
        for child in children:
            fields |= extract_filter_fields(child)
        return fields
    if "not" in filter_spec:
        fields |= extract_filter_fields(filter_spec["not"])
        return fields

    if "field" not in filter_spec or "op" not in filter_spec:
        raise ValueError(f"非法筛选条件节点：{filter_spec!r}")
    fld = str(filter_spec["field"]).strip()
    op = str(filter_spec["op"]).strip().lower()
    if not fld:
        raise ValueError("筛选条件 field 不能为空")
    if op not in _SUPPORTED_FILTER_OPS:
        raise ValueError(
            f"不支持的筛选算子 op={op!r}，允许值：{sorted(_SUPPORTED_FILTER_OPS)}"
        )
    fields.add(fld)
    if "other_field" in filter_spec and filter_spec["other_field"] is not None:
        other = str(filter_spec["other_field"]).strip()
        if not other:
            raise ValueError("other_field 不能为空字符串")
        fields.add(other)
    if op in _BIT_OPS:
        _, valid_field = _resolve_bit_mask_spec(fld, filter_spec)
        fields.add(valid_field)
    return fields


def _valid_value_expr(col_name: str, schema: Mapping[str, pl.DataType]) -> pl.Expr:
    """对任意列构造严格非空且浮点有限守卫表达式（防 NaN/±Inf 静默通过比较）。"""
    col = pl.col(col_name)
    dtype = schema[col_name]
    if dtype in _FLOAT_DTYPES:
        return col.is_not_null() & col.is_finite()
    return col.is_not_null()


def _compile_kleene_expr(
    filter_spec: Mapping[str, Any],
    schema: Mapping[str, pl.DataType],
) -> pl.Expr:
    """递归编译为真 Kleene 三态 Polars 布尔表达式（True / False / None=UNKNOWN）。

    关键防坑：
    - `NOT (is_st == True)` 在 `is_st IS NULL` 时保持 `None (UNKNOWN)`，最终折叠为 `False`，
      绝不把未知 ST 放行为非 ST；
    - `(pe_ttm_pct5y <= 30) OR (pb_pct5y <= 30)` 在 PE 缺失、PB=20 时为 `None | True = True`；
    - 浮点列 `NaN / ±Inf` 一律映为 `None (UNKNOWN)`，绝不通过 `!=` 或 `not_in`。
    """
    if "all" in filter_spec:
        expr: pl.Expr | None = None
        for child in filter_spec["all"]:
            ce = _compile_kleene_expr(child, schema)
            expr = ce if expr is None else (expr & ce)
        assert expr is not None
        return expr
    if "any" in filter_spec:
        expr = None
        for child in filter_spec["any"]:
            ce = _compile_kleene_expr(child, schema)
            expr = ce if expr is None else (expr | ce)
        assert expr is not None
        return expr
    if "not" in filter_spec:
        return ~_compile_kleene_expr(filter_spec["not"], schema)

    fld = str(filter_spec["field"]).strip()
    op = str(filter_spec["op"]).strip().lower()
    if fld not in schema:
        raise ValueError(f"筛选字段 {fld!r} 不在输入数据列中")

    col = pl.col(fld)
    dtype = schema[fld]
    lhs_valid = _valid_value_expr(fld, schema)

    if op == "is_null":
        if dtype in _FLOAT_DTYPES:
            return (col.is_null() | col.is_nan() | col.is_infinite()).fill_null(True)
        return col.is_null()
    if op == "is_not_null":
        return lhs_valid.fill_null(False)

    if op in _BIT_OPS:
        mask, valid_field = _resolve_bit_mask_spec(fld, filter_spec)
        if valid_field not in schema:
            raise ValueError(f"位图有效掩码列 {valid_field!r} 不在输入数据列中")
        f_col = col.cast(pl.Int64)
        v_col = pl.col(valid_field).cast(pl.Int64)
        both_ok = col.is_not_null() & pl.col(valid_field).is_not_null()
        verified_all = both_ok & ((v_col & mask) == mask)
        if op == "bit_all_set":
            # 已知任一位为 0 则确定 False；全位已核且全 1 为 True；否则含未核位保持 UNKNOWN(None)
            any_known_zero = both_ok & (((v_col & mask) & (~f_col)) != 0)
            return (
                pl.when(any_known_zero)
                .then(pl.lit(False))
                .when(verified_all & ((f_col & mask) == mask))
                .then(pl.lit(True))
                .otherwise(pl.lit(None, dtype=pl.Boolean))
            )
        if op == "bit_any_set":
            any_known_one = both_ok & ((f_col & v_col & mask) != 0)
            return (
                pl.when(any_known_one)
                .then(pl.lit(True))
                .when(verified_all)
                .then(pl.lit(False))
                .otherwise(pl.lit(None, dtype=pl.Boolean))
            )
        # bit_none_set_verified：全部适用位均已核且命中为 0 方为 True；已命中任意位为 False；缺核为 UNKNOWN(None)
        any_known_one = both_ok & ((f_col & v_col & mask) != 0)
        return (
            pl.when(any_known_one)
            .then(pl.lit(False))
            .when(verified_all)
            .then(pl.lit(True))
            .otherwise(pl.lit(None, dtype=pl.Boolean))
        )

    if op == "between":
        val = filter_spec.get("value")
        if not isinstance(val, (list, tuple)) or len(val) != 2:
            raise ValueError(f"between 算子需要长度为 2 的 [lo, hi]，收到 {val!r}")
        lo, hi = val[0], val[1]
        if lo is None or hi is None:
            raise ValueError("between 边界不可为 None")
        if isinstance(lo, bool) or isinstance(hi, bool):
            raise ValueError(f"between 边界不支持 bool 类型，收到 [{lo!r}, {hi!r}]")
        lo_is_num = isinstance(lo, (int, float))
        hi_is_num = isinstance(hi, (int, float))
        if lo_is_num != hi_is_num:
            raise ValueError(
                f"between 上下界类型不一致：lo={type(lo).__name__}, hi={type(hi).__name__}"
            )
        if lo_is_num and hi_is_num:
            if not math.isfinite(float(lo)) or not math.isfinite(float(hi)):
                raise ValueError("between 边界必须为有限数")
            if float(lo) > float(hi):
                raise ValueError(f"between 下界 {lo} 不得大于上界 {hi}")
        else:
            if type(lo) is not type(hi):
                raise ValueError(
                    f"between 上下界类型不一致：lo={type(lo).__name__}, hi={type(hi).__name__}"
                )
            try:
                if lo > hi:
                    raise ValueError(f"between 下界 {lo!r} 不得大于上界 {hi!r}")
            except TypeError as exc:
                raise ValueError(f"between 边界不可比较：[{lo!r}, {hi!r}]") from exc
        return (
            pl.when(lhs_valid)
            .then((col >= lo) & (col <= hi))
            .otherwise(pl.lit(None, dtype=pl.Boolean))
        )

    if op in ("in", "not_in"):
        vals = filter_spec.get("value")
        if not isinstance(vals, (list, tuple, set, frozenset)) or not vals:
            raise ValueError(f"{op} 算子需要非空集合值，收到 {vals!r}")
        val_list = list(vals)
        for item in val_list:
            if item is None:
                raise ValueError(
                    f"{op} 算子集合中禁止包含 None（空值判断请使用 is_null / is_not_null）"
                )
            if isinstance(item, float) and not math.isfinite(item):
                raise ValueError(f"{op} 算子集合中禁止包含 NaN/Inf")
        cmp_col = col.cast(pl.String) if dtype == pl.Categorical else col
        in_expr = cmp_col.is_in(val_list)
        target_expr = in_expr if op == "in" else (~in_expr)
        return (
            pl.when(lhs_valid)
            .then(target_expr)
            .otherwise(pl.lit(None, dtype=pl.Boolean))
        )

    # 二元比较算子（支持 value 或 other_field）
    if "other_field" in filter_spec and filter_spec["other_field"] is not None:
        other = str(filter_spec["other_field"]).strip()
        if other not in schema:
            raise ValueError(f"比较字段 {other!r} 不在输入数据列中")
        rhs_valid = _valid_value_expr(other, schema)
        if dtype == pl.Categorical or schema[other] == pl.Categorical:
            lhs_cmp = col.cast(pl.String)
            rhs_expr: Any = pl.col(other).cast(pl.String)
        else:
            lhs_cmp = col
            rhs_expr = pl.col(other)
        guard = lhs_valid & rhs_valid
    else:
        if "value" not in filter_spec or filter_spec["value"] is None:
            raise ValueError(
                f"算子 {op!r} 需要非空 value（空值判断请使用 is_null / is_not_null）"
            )
        val = filter_spec["value"]
        if isinstance(val, float) and not math.isfinite(val):
            raise ValueError(f"算子 {op!r} 拒绝 NaN/Inf 比较值")
        lhs_cmp = col.cast(pl.String) if dtype == pl.Categorical else col
        rhs_expr = val
        guard = lhs_valid

    if op == "==":
        cmp_res = lhs_cmp == rhs_expr
    elif op == "!=":
        cmp_res = lhs_cmp != rhs_expr
    elif op == ">":
        cmp_res = lhs_cmp > rhs_expr
    elif op == ">=":
        cmp_res = lhs_cmp >= rhs_expr
    elif op == "<":
        cmp_res = lhs_cmp < rhs_expr
    else:  # <=
        cmp_res = lhs_cmp <= rhs_expr
    return pl.when(guard).then(cmp_res).otherwise(pl.lit(None, dtype=pl.Boolean))


def compile_filter_kleene_expr(
    filter_spec: Mapping[str, Any],
    schema: Mapping[str, pl.DataType],
) -> pl.Expr:
    """将声明式筛选树编译为真 Kleene 三态 Polars 布尔表达式（True / False / None=UNKNOWN）。"""
    return _compile_kleene_expr(filter_spec, schema)


def compile_filter_expr(
    filter_spec: Mapping[str, Any],
    schema: Mapping[str, pl.DataType],
) -> pl.Expr:
    """将声明式筛选树按真 Kleene 三态编译并在顶层将 UNKNOWN 安全折叠为 False。"""
    return compile_filter_kleene_expr(filter_spec, schema).fill_null(False)


@dataclass(frozen=True)
class ResonanceTemplateSpec:
    """现代多维共振基准模板唯一契约定义。"""

    template_id: str
    name_cn: str
    description_cn: str
    locked_decision_at: str
    required_fields: tuple[str, ...]
    default_params: Mapping[str, Any]

    def to_metadata(self) -> dict[str, Any]:
        return {
            "template_id": self.template_id,
            "name_cn": self.name_cn,
            "description_cn": self.description_cn,
            "locked_decision_at": self.locked_decision_at,
            "required_fields": list(self.required_fields),
            "default_params": dict(self.default_params),
        }


RESONANCE_TEMPLATES: dict[str, ResonanceTemplateSpec] = {
    RESONANCE_TEMPLATE_RRG_BREAKOUT_FLOW: ResonanceTemplateSpec(
        template_id=RESONANCE_TEMPLATE_RRG_BREAKOUT_FLOW,
        name_cn="模板①：RRG领涨改善 + 放量突破 + 主力资金共振",
        description_cn=(
            "申万L2行业处于RRG领涨/改善象限 + 股价放量突破前20日高点区间（收涨确认）"
            " + 当日及近5日主力资金净流入占比均为正（零W3字段依赖）"
        ),
        locked_decision_at=DECISION_AT_EVENING_2110,
        required_fields=(
            "is_research_universe",
            "bar_state",
            "sw_l2_rrg_quadrant",
            "dist_to_high20",
            "amount_ratio20",
            "pct_chg",
            "flow_5d_ratio",
            "moneyflow_net_ratio",
        ),
        default_params={
            "target_quadrants": list(TEMPLATE1_RRG_TARGET_QUADRANTS),
            "min_dist_to_high20": TEMPLATE1_MIN_DIST_HIGH20,
            "min_amount_ratio20": TEMPLATE1_MIN_AMOUNT_RATIO20,
            "min_pct_chg": TEMPLATE1_MIN_PCT_CHG,
            "min_flow_5d_ratio": TEMPLATE1_MIN_FLOW_5D_RATIO,
            "min_moneyflow_net_ratio": TEMPLATE1_MIN_MONEYFLOW_NET_RATIO,
            "exclude_st": False,
        },
    ),
    RESONANCE_TEMPLATE_VALUE_EARNINGS: ResonanceTemplateSpec(
        template_id=RESONANCE_TEMPLATE_VALUE_EARNINGS,
        name_cn="模板②：低估值5年分位 + F-Score/SUE财报拐点",
        description_cn=(
            "PE_TTM或PB处于近5年中秩分位低位（<=30%）+ 改造F-Score>=6且SUE>0盈利超预期拐点"
            "（零W3字段依赖，历史日级ann_date标NON_PIT_WAVE_APPROX）"
        ),
        locked_decision_at=DECISION_AT_EVENING_2110,
        required_fields=(
            "is_research_universe",
            "bar_state",
            "pe_ttm_pct5y",
            "pb_pct5y",
            "f_score",
            "sue",
        ),
        default_params={
            "max_pe_ttm_pct5y": TEMPLATE2_MAX_PE_TTM_PCT5Y,
            "max_pb_pct5y": TEMPLATE2_MAX_PB_PCT5Y,
            "min_f_score": TEMPLATE2_MIN_F_SCORE,
            "min_sue": TEMPLATE2_MIN_SUE,
            "exclude_st": False,
        },
    ),
    RESONANCE_TEMPLATE_CHIPS_REPURCHASE_INST: ResonanceTemplateSpec(
        template_id=RESONANCE_TEMPLATE_CHIPS_REPURCHASE_INST,
        name_cn="模板③：户数连降 + 有效回购 + 机构席位三正向共振",
        description_cn=(
            "三正向催化位图均已核验且同时命中：股东户数按不同截止期连降2期 +"
            " 近90日有效回购 + 近5会话1D龙虎榜机构净买为正（零W3字段依赖）"
        ),
        locked_decision_at=DECISION_AT_EVENING_2110,
        required_fields=(
            "is_research_universe",
            "bar_state",
            "positive_flags",
            "positive_valid_mask",
        ),
        default_params={
            "exclude_st": False,
        },
    ),
    RESONANCE_TEMPLATE_SAFETY_COMPOSITE_TOP_N: ResonanceTemplateSpec(
        template_id=RESONANCE_TEMPLATE_SAFETY_COMPOSITE_TOP_N,
        name_cn="模板④：五灯全核无雷 + 综合评分主榜Top N",
        description_cn=(
            "非ST且金融/非金融适用基本面排雷灯全部已核无命中、全维未知风险为0（ALL_VERIFIED）、"
            "四维全齐主榜FULL_4D按稳定并列键取每日Top N（强制锁定NEXT_OPEN_0905）"
        ),
        locked_decision_at=DECISION_AT_NEXT_OPEN_0905,
        required_fields=(
            "is_research_universe",
            "bar_state",
            "is_st",
            "fundamental_applicable_group",
            "risk_flags",
            "risk_valid_mask",
            "unknown_risk_count",
            "safety_eval_status",
            "score_tier",
            "score_coverage_mask",
            "composite_score",
            "score_price_base",
            "rps20",
        ),
        default_params={
            "top_n": TEMPLATE4_DEFAULT_TOP_N,
        },
    ),
}


def list_resonance_templates() -> list[dict[str, Any]]:
    """返回全部 4 套现代多维共振基准模板的元信息定义。"""
    return [spec.to_metadata() for spec in RESONANCE_TEMPLATES.values()]


@dataclass(frozen=True)
class TemplateEvaluationResult:
    """共振模板三态求值结果（完整保留候选、可评价、触发、已知落选、未知与原因计数）。"""

    triggered_df: pl.DataFrame
    candidate_count: int
    evaluable_count: int
    triggered_count: int
    rejected_count: int
    unknown_count: int
    unknown_reasons: dict[str, int]


def _f64_cmp_tri(col_name: str, op: str, threshold: float) -> pl.Expr:
    col = pl.col(col_name).cast(pl.Float64)
    valid = col.is_not_null() & col.is_finite()
    if op == ">=":
        cmp_expr = col >= threshold
    elif op == ">":
        cmp_expr = col > threshold
    elif op == "<=":
        cmp_expr = col <= threshold
    else:
        cmp_expr = col < threshold
    return pl.when(valid).then(cmp_expr).otherwise(pl.lit(None, dtype=pl.Boolean))


def evaluate_resonance_template_with_tri_state(
    pruned_cs: pl.DataFrame,
    spec: ResonanceTemplateSpec,
    params: Mapping[str, Any] | None = None,
) -> TemplateEvaluationResult:
    """在已完成 decision_at 列裁剪的横截面表上按真 Kleene 三态求值共振模板。"""
    merged = dict(spec.default_params)
    if params:
        unknown_p = set(params.keys()) - set(spec.default_params.keys())
        if unknown_p:
            raise ValueError(
                f"模板 {spec.template_id} 不支持的参数：{sorted(unknown_p)}"
            )
        merged.update(params)

    base_ok = pl.col("is_research_universe").cast(pl.Boolean).eq(True).fill_null(
        False
    ) & (pl.col("bar_state").cast(pl.String) == "ACTUAL").fill_null(False)
    candidates = pruned_cs.filter(base_ok)
    cand_cnt = candidates.height
    empty_df = pl.DataFrame(schema={"trade_date": pl.Date, "ts_code": pl.String})
    if cand_cnt == 0:
        return TemplateEvaluationResult(
            triggered_df=empty_df,
            candidate_count=0,
            evaluable_count=0,
            triggered_count=0,
            rejected_count=0,
            unknown_count=0,
            unknown_reasons={},
        )

    ex_st_tri: pl.Expr | None = None
    if "exclude_st" in merged:
        ex_st = merged["exclude_st"]
        if not isinstance(ex_st, bool):
            raise ValueError(
                f"模板 {spec.template_id} 参数 exclude_st 必须为 bool，收到 {ex_st!r}"
            )
        if ex_st:
            st_col = pl.col("is_st").cast(pl.Boolean)
            ex_st_tri = (
                pl.when(st_col.is_not_null())
                .then(~st_col)
                .otherwise(pl.lit(None, dtype=pl.Boolean))
            )

    tid = spec.template_id
    unknown_reasons: dict[str, int] = {}

    if tid == RESONANCE_TEMPLATE_RRG_BREAKOUT_FLOW:
        quads = [str(q).strip().upper() for q in merged["target_quadrants"]]
        if not quads or any(
            q not in VALID_RRG_QUADRANTS or q == RRG_QUADRANT_UNKNOWN for q in quads
        ):
            raise ValueError(f"模板① target_quadrants 含非法或 UNKNOWN 象限：{quads!r}")
        q_col = pl.col("sw_l2_rrg_quadrant").cast(pl.String)
        rrg_known = q_col.is_not_null() & (q_col != RRG_QUADRANT_UNKNOWN)
        rrg_tri = (
            pl.when(rrg_known)
            .then(q_col.is_in(quads))
            .otherwise(pl.lit(None, dtype=pl.Boolean))
        )
        tri = (
            rrg_tri
            & _f64_cmp_tri("dist_to_high20", ">=", float(merged["min_dist_to_high20"]))
            & _f64_cmp_tri("amount_ratio20", ">=", float(merged["min_amount_ratio20"]))
            & _f64_cmp_tri("pct_chg", ">", float(merged["min_pct_chg"]))
            & _f64_cmp_tri("flow_5d_ratio", ">", float(merged["min_flow_5d_ratio"]))
            & _f64_cmp_tri(
                "moneyflow_net_ratio", ">", float(merged["min_moneyflow_net_ratio"])
            )
        )
        if ex_st_tri is not None:
            tri = ex_st_tri & tri
        eval_df = candidates.with_columns(
            [tri.alias("_tri"), (~rrg_known).alias("_rrg_unwarm")]
        )
        unk_df = eval_df.filter(pl.col("_tri").is_null())
        unk_cnt = unk_df.height
        if unk_cnt > 0:
            rrg_u = int(unk_df["_rrg_unwarm"].sum())
            if rrg_u > 0:
                unknown_reasons["RRG_WARMUP_NOT_READY"] = rrg_u
            other_u = unk_cnt - rrg_u
            if other_u > 0:
                unknown_reasons["INPUT_MISSING_OR_UNKNOWN"] = other_u
        trig_df = (
            eval_df.filter(pl.col("_tri").eq(True).fill_null(False))
            .select(
                [pl.col("trade_date").cast(pl.Date), pl.col("ts_code").cast(pl.String)]
            )
            .unique()
            .sort(["trade_date", "ts_code"])
        )
        rej_cnt = eval_df.filter(pl.col("_tri").eq(False).fill_null(False)).height
        return TemplateEvaluationResult(
            triggered_df=trig_df,
            candidate_count=cand_cnt,
            evaluable_count=trig_df.height + rej_cnt,
            triggered_count=trig_df.height,
            rejected_count=rej_cnt,
            unknown_count=unk_cnt,
            unknown_reasons=unknown_reasons,
        )

    if tid == RESONANCE_TEMPLATE_VALUE_EARNINGS:
        low_pe = _f64_cmp_tri("pe_ttm_pct5y", "<=", float(merged["max_pe_ttm_pct5y"]))
        low_pb = _f64_cmp_tri("pb_pct5y", "<=", float(merged["max_pb_pct5y"]))
        val_tri = low_pe | low_pb
        fs_col = pl.col("f_score").cast(pl.Int64)
        fs_tri = (
            pl.when(fs_col.is_not_null())
            .then(fs_col >= int(merged["min_f_score"]))
            .otherwise(pl.lit(None, dtype=pl.Boolean))
        )
        sue_tri = _f64_cmp_tri("sue", ">", float(merged["min_sue"]))
        tri = val_tri & fs_tri & sue_tri
        if ex_st_tri is not None:
            tri = ex_st_tri & tri
        eval_df = candidates.with_columns(
            [tri.alias("_tri"), val_tri.is_null().alias("_val_unwarm")]
        )
        unk_df = eval_df.filter(pl.col("_tri").is_null())
        unk_cnt = unk_df.height
        if unk_cnt > 0:
            val_u = int(unk_df["_val_unwarm"].sum())
            if val_u > 0:
                unknown_reasons["VALUATION_WARMUP_NOT_READY"] = val_u
            other_u = unk_cnt - val_u
            if other_u > 0:
                unknown_reasons["INPUT_MISSING_OR_UNKNOWN"] = other_u
        trig_df = (
            eval_df.filter(pl.col("_tri").eq(True).fill_null(False))
            .select(
                [pl.col("trade_date").cast(pl.Date), pl.col("ts_code").cast(pl.String)]
            )
            .unique()
            .sort(["trade_date", "ts_code"])
        )
        rej_cnt = eval_df.filter(pl.col("_tri").eq(False).fill_null(False)).height
        return TemplateEvaluationResult(
            triggered_df=trig_df,
            candidate_count=cand_cnt,
            evaluable_count=trig_df.height + rej_cnt,
            triggered_count=trig_df.height,
            rejected_count=rej_cnt,
            unknown_count=unk_cnt,
            unknown_reasons=unknown_reasons,
        )

    if tid == RESONANCE_TEMPLATE_CHIPS_REPURCHASE_INST:
        pf_col = pl.col("positive_flags").cast(pl.Int64)
        pv_col = pl.col("positive_valid_mask").cast(pl.Int64)
        req_mask = TEMPLATE3_POSITIVE_REQUIRED_MASK
        both_ok = pf_col.is_not_null() & pv_col.is_not_null()
        verified_all = both_ok & ((pv_col & req_mask) == req_mask)
        any_known_zero = both_ok & (((pv_col & req_mask) & (~pf_col)) != 0)
        tri = (
            pl.when(any_known_zero)
            .then(pl.lit(False))
            .when(verified_all & ((pf_col & req_mask) == req_mask))
            .then(pl.lit(True))
            .otherwise(pl.lit(None, dtype=pl.Boolean))
        )
        if ex_st_tri is not None:
            tri = ex_st_tri & tri
        eval_df = candidates.with_columns(tri.alias("_tri"))
        unk_cnt = eval_df.filter(pl.col("_tri").is_null()).height
        if unk_cnt > 0:
            unknown_reasons["POSITIVE_FLAGS_UNVERIFIED"] = unk_cnt
        trig_df = (
            eval_df.filter(pl.col("_tri").eq(True).fill_null(False))
            .select(
                [pl.col("trade_date").cast(pl.Date), pl.col("ts_code").cast(pl.String)]
            )
            .unique()
            .sort(["trade_date", "ts_code"])
        )
        rej_cnt = eval_df.filter(pl.col("_tri").eq(False).fill_null(False)).height
        return TemplateEvaluationResult(
            triggered_df=trig_df,
            candidate_count=cand_cnt,
            evaluable_count=trig_df.height + rej_cnt,
            triggered_count=trig_df.height,
            rejected_count=rej_cnt,
            unknown_count=unk_cnt,
            unknown_reasons=unknown_reasons,
        )

    if tid == RESONANCE_TEMPLATE_SAFETY_COMPOSITE_TOP_N:
        top_n = merged["top_n"]
        if isinstance(top_n, bool) or not isinstance(top_n, int) or top_n <= 0:
            raise ValueError(f"模板④ top_n 必须为正整数，收到 {top_n!r}")

        st_col = pl.col("is_st").cast(pl.Boolean)
        not_st_tri = (
            pl.when(st_col.is_not_null())
            .then(~st_col)
            .otherwise(pl.lit(None, dtype=pl.Boolean))
        )
        grp_col = pl.col("fundamental_applicable_group").cast(pl.String)
        rf_col = pl.col("risk_flags").cast(pl.Int64)
        rv_col = pl.col("risk_valid_mask").cast(pl.Int64)
        app_mask = (
            pl.when(grp_col == FUND_GROUP_FINANCIAL)
            .then(pl.lit(TEMPLATE4_FUND_MASK_FINANCIAL, dtype=pl.Int64))
            .when(grp_col == FUND_GROUP_NON_FINANCIAL)
            .then(pl.lit(TEMPLATE4_FUND_MASK_NON_FINANCIAL, dtype=pl.Int64))
            .otherwise(None)
        )
        risk_both_ok = (
            app_mask.is_not_null() & rf_col.is_not_null() & rv_col.is_not_null()
        )
        risk_any_hit = risk_both_ok & ((rf_col & rv_col & app_mask) != 0)
        risk_all_clean = (
            risk_both_ok
            & ((rv_col & app_mask) == app_mask)
            & ((rf_col & app_mask) == 0)
        )
        risk_tri = (
            pl.when(risk_any_hit)
            .then(pl.lit(False))
            .when(risk_all_clean)
            .then(pl.lit(True))
            .otherwise(pl.lit(None, dtype=pl.Boolean))
        )

        unk_risk_col = pl.col("unknown_risk_count").cast(pl.Int64)
        unk_risk_tri = (
            pl.when(unk_risk_col.is_not_null())
            .then(unk_risk_col == 0)
            .otherwise(pl.lit(None, dtype=pl.Boolean))
        )
        saf_col = pl.col("safety_eval_status").cast(pl.String)
        saf_tri = (
            pl.when(saf_col.is_not_null())
            .then(saf_col == SAFETY_EVAL_ALL_VERIFIED)
            .otherwise(pl.lit(None, dtype=pl.Boolean))
        )
        tier_col = pl.col("score_tier").cast(pl.String)
        tier_tri = (
            pl.when(tier_col.is_not_null())
            .then(tier_col == SCORE_TIER_FULL_4D)
            .otherwise(pl.lit(None, dtype=pl.Boolean))
        )
        cov_col = pl.col("score_coverage_mask").cast(pl.Int64)
        cov_tri = (
            pl.when(cov_col.is_not_null())
            .then(cov_col == TEMPLATE4_FULL_COVERAGE_MASK)
            .otherwise(pl.lit(None, dtype=pl.Boolean))
        )
        comp_col = pl.col("composite_score").cast(pl.Float64)
        comp_tri = (
            pl.when(comp_col.is_not_null() & comp_col.is_finite())
            .then(pl.lit(True))
            .otherwise(pl.lit(None, dtype=pl.Boolean))
        )

        tri = (
            not_st_tri
            & risk_tri
            & unk_risk_tri
            & saf_tri
            & tier_tri
            & cov_tri
            & comp_tri
        )
        eval_df = candidates.with_columns(tri.alias("_tri"))
        unk_cnt = eval_df.filter(pl.col("_tri").is_null()).height
        if unk_cnt > 0:
            unknown_reasons["SAFETY_OR_COMPOSITE_UNVERIFIED"] = unk_cnt
        base_rej_cnt = eval_df.filter(pl.col("_tri").eq(False).fill_null(False)).height
        elig = eval_df.filter(pl.col("_tri").eq(True).fill_null(False))
        if elig.is_empty():
            return TemplateEvaluationResult(
                triggered_df=empty_df,
                candidate_count=cand_cnt,
                evaluable_count=base_rej_cnt,
                triggered_count=0,
                rejected_count=base_rej_cnt,
                unknown_count=unk_cnt,
                unknown_reasons=unknown_reasons,
            )

        # 与 scoring_engine.py 100% 同构的每日稳定并列排序键；先清 NaN/Inf 防 Polars 排序错位
        def _clean_sort_f64(c: str) -> pl.Expr:
            expr = pl.col(c).cast(pl.Float64)
            return pl.when(expr.is_finite()).then(expr).otherwise(None).alias(c)

        trig_df = (
            elig.with_columns(
                [
                    pl.col("trade_date").cast(pl.Date),
                    pl.col("ts_code").cast(pl.String),
                    _clean_sort_f64("composite_score"),
                    _clean_sort_f64("score_price_base"),
                    _clean_sort_f64("rps20"),
                ]
            )
            .sort(
                [
                    "trade_date",
                    "composite_score",
                    "score_price_base",
                    "rps20",
                    "ts_code",
                ],
                descending=[False, True, True, True, False],
                nulls_last=[False, True, True, True, False],
            )
            .with_columns(
                pl.int_range(1, pl.len() + 1).over("trade_date").alias("_daily_rank")
            )
            .filter(pl.col("_daily_rank") <= top_n)
            .select(["trade_date", "ts_code"])
            .unique()
            .sort(["trade_date", "ts_code"])
        )
        ranked_out_cnt = elig.height - trig_df.height
        rej_cnt = base_rej_cnt + ranked_out_cnt
        return TemplateEvaluationResult(
            triggered_df=trig_df,
            candidate_count=cand_cnt,
            evaluable_count=trig_df.height + rej_cnt,
            triggered_count=trig_df.height,
            rejected_count=rej_cnt,
            unknown_count=unk_cnt,
            unknown_reasons=unknown_reasons,
        )

    raise ValueError(f"未实现的共振模板 ID：{tid!r}")


def evaluate_resonance_template_events(
    pruned_cs: pl.DataFrame,
    spec: ResonanceTemplateSpec,
    params: Mapping[str, Any] | None = None,
) -> pl.DataFrame:
    """在已完成 decision_at 物理列裁剪的横截面表上求值指定现代共振模板，返回唯一 (trade_date, ts_code)。"""
    return evaluate_resonance_template_with_tri_state(
        pruned_cs, spec, params
    ).triggered_df


__all__ = [
    "BITFLAG_KEY_MAP",
    "BITFLAG_VALID_COL_MAP",
    "RESONANCE_TEMPLATES",
    "ResonanceTemplateSpec",
    "TEMPLATE3_POSITIVE_REQUIRED_MASK",
    "TemplateEvaluationResult",
    "compile_filter_expr",
    "compile_filter_kleene_expr",
    "ensure_virtual_evening_3d_column",
    "evaluate_resonance_template_events",
    "evaluate_resonance_template_with_tri_state",
    "extract_filter_fields",
    "list_resonance_templates",
]
