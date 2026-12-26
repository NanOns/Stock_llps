"""Stage 2 门禁 2：物理契约四方对账、manifest 哈希、物理 Schema 与 E06 严格分红四日期硬核验。"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from stock_a.pro_v2.lake.schemas import (
    CURRENT_SCHEMA_CONTRACT_VERSION,
    STRICT_DIVIDEND_CONTRACT_VERSIONS,
    STRICT_DIVIDEND_REQUIRED_DATE_COLS,
    compute_all_table_schema_hashes,
    compute_arrow_schema_hash,
)
from stock_a.pro_v2.lake.snapshot_manager import read_snapshot_manifest
from stock_a.pro_v2.lake.table_registry import V3_RETIRED_BASELINE_TABLES


def verify_strict_dividend_table(
    dividend_files: list[Path],
) -> tuple[bool, list[str], dict[str, Any]]:
    """核验 `symbol_details/dividend` 物理 Parquet 具备严格四日交割所需 date32 列与日期时序自洽性。

    校验规则：
    1. 物理文件存在且 Schema 包含全部 4 个必需列（record_date, ex_date, pay_date, div_listdate），
       且物理类型均为 Arrow `date32`（拒绝缺失列或退化为 String）；
    2. 全表非空日期满足先后自洽不变量（允许合法 NULL，如纯送转无派息日、纯派息无上市日、预案未定日期）：
       - record_date <= ex_date
       - ex_date <= pay_date
       - ex_date <= div_listdate
    """
    errors: list[str] = []
    if not dividend_files:
        return (
            False,
            ["[G2] 严格分红契约缺少物理表 symbol_details/dividend"],
            {"ok": False, "missing_cols": list(STRICT_DIVIDEND_REQUIRED_DATE_COLS)},
        )

    missing_cols: list[str] = []
    bad_type_cols: list[str] = []
    order_violations = 0
    checked_rows = 0

    for pf in dividend_files:
        try:
            schema = pq.read_schema(pf)
        except (OSError, pa.ArrowInvalid) as exc:
            errors.append(f"[G2] 无法读取 symbol_details/dividend 物理 Schema：{exc}")
            return False, errors, {"ok": False}

        field_map = {f.name: f.type for f in schema}
        for col in STRICT_DIVIDEND_REQUIRED_DATE_COLS:
            if col not in field_map:
                if col not in missing_cols:
                    missing_cols.append(col)
            elif not pa.types.is_date32(field_map[col]):
                label = f"{col}({field_map[col]})"
                if label not in bad_type_cols:
                    bad_type_cols.append(label)

        if missing_cols or bad_type_cols:
            continue

        df = pl.read_parquet(
            pf, columns=["record_date", "ex_date", "pay_date", "div_listdate"]
        )
        checked_rows += df.height
        if df.is_empty():
            continue
        bad_df = df.filter(
            (
                pl.col("record_date").is_not_null()
                & pl.col("ex_date").is_not_null()
                & (pl.col("ex_date") < pl.col("record_date"))
            )
            | (
                pl.col("ex_date").is_not_null()
                & pl.col("pay_date").is_not_null()
                & (pl.col("pay_date") < pl.col("ex_date"))
            )
            | (
                pl.col("ex_date").is_not_null()
                & pl.col("div_listdate").is_not_null()
                & (pl.col("div_listdate") < pl.col("ex_date"))
            )
        )
        order_violations += bad_df.height

    if missing_cols:
        errors.append(
            f"[G2] 严格分红契约缺失必需日期列（symbol_details/dividend）：{missing_cols}"
        )
    if bad_type_cols:
        errors.append(
            f"[G2] 严格分红契约日期列物理类型非 date32（symbol_details/dividend）：{bad_type_cols}"
        )
    if order_violations > 0:
        errors.append(
            f"[G2] symbol_details/dividend 存在 {order_violations} 行分红日期时序自洽违规"
            f"（要求 record_date <= ex_date <= pay_date/div_listdate）"
        )

    ok = not errors
    return (
        ok,
        errors,
        {
            "ok": ok,
            "checked_rows": checked_rows,
            "missing_cols": missing_cols,
            "bad_type_cols": bad_type_cols,
            "order_violations": order_violations,
        },
    )


def run_gate2_contract_and_manifest_check(
    *,
    snap_path: Path | None,
    snap_seq: int,
    pg_contract_ver: str,
    expected_contract_version: str,
    list_table_files_fn: Callable[[Path, str], list[Path]],
) -> tuple[list[str], dict[str, Any]]:
    """执行门禁 2 四方对账：预期契约版本、PG 活跃快照、manifest.json（含 snapshot_seq）、26 表物理 Schema 与严格分红日期列。"""
    failures: list[str] = []
    manifest_ok = False
    retired_present: list[str] = []
    missing_hashes: list[str] = []
    mismatched_manifest_hashes: list[str] = []
    mismatched_physical_schemas: list[str] = []
    manifest_seq: int | None = None
    manifest_version: str = ""
    requires_strict_div = expected_contract_version in STRICT_DIVIDEND_CONTRACT_VERSIONS
    strict_dividend_detail: dict[str, Any] = {
        "required": requires_strict_div,
        "ok": not requires_strict_div,
    }

    if snap_path is not None:
        if expected_contract_version != CURRENT_SCHEMA_CONTRACT_VERSION:
            failures.append(
                f"[G2] 预期契约版本 {expected_contract_version!r} 与当前代码契约 "
                f"{CURRENT_SCHEMA_CONTRACT_VERSION!r} 不一致"
            )
        if pg_contract_ver != expected_contract_version:
            failures.append(
                f"[G2] PG 契约版本为 {pg_contract_ver!r}，要求 {expected_contract_version!r}"
            )
        if snap_seq <= 0:
            failures.append(f"[G2] 快照序号 snapshot_seq={snap_seq} 非法（须 > 0）")

        manifest = read_snapshot_manifest(snap_path)
        if manifest is None:
            failures.append(f"[G2] 快照缺失 manifest.json：{snap_path}")
        else:
            manifest_version = str(manifest.get("schema_contract_version") or "")
            raw_m_seq = manifest.get("snapshot_seq")
            manifest_seq = (
                int(raw_m_seq)
                if isinstance(raw_m_seq, int) and not isinstance(raw_m_seq, bool)
                else None
            )
            hashes = manifest.get("table_schema_hashes") or {}
            expected_hashes = compute_all_table_schema_hashes()

            if manifest_version != expected_contract_version:
                failures.append(
                    f"[G2] manifest.json 契约版本为 {manifest_version!r}，要求 {expected_contract_version!r}"
                )
            if manifest_seq is None or manifest_seq <= 0 or manifest_seq != snap_seq:
                failures.append(
                    f"[G2] manifest.json snapshot_seq={manifest_seq!r} 与目标 snapshot_seq={snap_seq!r} 不一致"
                )

            missing_hashes = sorted(t for t in expected_hashes if t not in hashes)
            if missing_hashes:
                failures.append(
                    f"[G2] manifest.json 缺少 {len(missing_hashes)} 张正式表哈希：{missing_hashes[:5]}"
                )
            mismatched_manifest_hashes = sorted(
                t
                for t, exp_h in expected_hashes.items()
                if t in hashes and str(hashes.get(t)) != exp_h
            )
            if mismatched_manifest_hashes:
                failures.append(
                    f"[G2] manifest.json 存在 {len(mismatched_manifest_hashes)} 张表哈希值与当前契约失配："
                    f"{mismatched_manifest_hashes[:5]}"
                )

            for tbl, exp_h in sorted(expected_hashes.items()):
                pfiles = list_table_files_fn(snap_path, tbl)
                if not pfiles:
                    mismatched_physical_schemas.append(f"{tbl}(MISSING_FILE)")
                    continue
                for pf in pfiles:
                    try:
                        phys_h = compute_arrow_schema_hash(pq.read_schema(pf))
                    except (OSError, pa.ArrowInvalid):
                        mismatched_physical_schemas.append(f"{tbl}(READ_ERR)")
                        break
                    if phys_h != exp_h:
                        mismatched_physical_schemas.append(tbl)
                        break
            if mismatched_physical_schemas:
                failures.append(
                    f"[G2] 物理 Parquet Schema 哈希与契约失配（{len(mismatched_physical_schemas)} 表）："
                    f"{mismatched_physical_schemas[:5]}"
                )

            for ret_t in V3_RETIRED_BASELINE_TABLES:
                if (snap_path / ret_t).exists() or (
                    snap_path / f"{ret_t}.parquet"
                ).exists():
                    retired_present.append(ret_t)
            if retired_present:
                failures.append(f"[G2] 快照残留已退役旧表文件/目录：{retired_present}")

            strict_ok = True
            if expected_contract_version in STRICT_DIVIDEND_CONTRACT_VERSIONS:
                div_files = list_table_files_fn(snap_path, "symbol_details/dividend")
                strict_ok, div_errs, div_info = verify_strict_dividend_table(div_files)
                strict_dividend_detail = {"required": True, **div_info}
                failures.extend(div_errs)

            manifest_ok = (
                expected_contract_version == CURRENT_SCHEMA_CONTRACT_VERSION
                and manifest_version == expected_contract_version
                and manifest_seq == snap_seq
                and snap_seq > 0
                and not missing_hashes
                and not mismatched_manifest_hashes
                and not mismatched_physical_schemas
                and not retired_present
                and strict_ok
            )

    detail = {
        "ok": (
            manifest_ok
            and pg_contract_ver == expected_contract_version
            and len(failures) == 0
        ),
        "expected_contract_version": expected_contract_version,
        "pg_contract_version": pg_contract_ver,
        "manifest_contract_version": manifest_version,
        "snapshot_seq": snap_seq,
        "manifest_snapshot_seq": manifest_seq,
        "missing_hashes": missing_hashes,
        "mismatched_manifest_hashes": mismatched_manifest_hashes,
        "mismatched_physical_schemas": mismatched_physical_schemas,
        "retired_present": retired_present,
        "strict_dividend_check": strict_dividend_detail,
    }
    return failures, detail


__all__ = [
    "run_gate2_contract_and_manifest_check",
    "verify_strict_dividend_table",
]
