"""R03 正式市场、板块、轮动、LOO 与 Overlap 离线协调器入口。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from concurrent.futures import ProcessPoolExecutor
from datetime import date, datetime, timezone
from fractions import Fraction
import inspect
import os
from typing import Any

from stock_a.application.source_market_context import (
    compute_formal_market_breadth_from_universes,
)
from stock_a.research.sector_native import (
    MemberSlot,
    compute_sector_loo_and_support,
    compute_sector_native_day,
    prepare_sector_loo_baseline,
)
from stock_a.research.sector_overlap import compute_sector_overlap
from stock_a.research.sector_rotation import (
    FrozenRotationBasket,
    create_frozen_basket,
    evaluate_basket_metrics,
    evaluate_pulse_raw,
    step_rotation_state_machine,
)
from stock_a.storage.postgres import source_raw
from stock_a.storage.postgres.r03_formal_sector import (
    R03FormalSectorPgError,
    read_r03_overlap_day,
    read_r03_previous_lifecycle_states,
    read_r03_rotation_recovery_states,
    write_r03_formal_market_breadth,
    write_r03_loo_day_batch,
    write_r03_loo_support_fact,
    write_r03_native_day_facts,
    write_r03_overlap_results,
    write_r03_rotation_day,
)

R03_CONTRACT_VERSION = "R03_FORMAL_SECTOR_V1"


_R03_LOO_WORKER_CTX: dict[str, Any] = {}


def _r03_loo_worker_init(
    loo_baselines: Mapping[str, Mapping[str, Any]],
    kind_membership_known_map: Mapping[str, bool],
) -> None:
    """子进程初始化：仅接收只读预计算基线，不连 PG。"""
    _R03_LOO_WORKER_CTX["baselines"] = loo_baselines
    _R03_LOO_WORKER_CTX["known_map"] = kind_membership_known_map


def _r03_loo_worker_chunk(
    chunk: Sequence[Mapping[str, Any]],
) -> list[tuple[str, dict[str, Any]]]:
    """子进程纯计算一批 LOO 目标，返回 (board_kind, loo_res) 列表。"""
    baselines = _R03_LOO_WORKER_CTX["baselines"]
    known_map = _R03_LOO_WORKER_CTX["known_map"]
    out: list[tuple[str, dict[str, Any]]] = []
    for target in chunk:
        bk = str(target.get("board_kind", "CONCEPT"))
        loo_res = compute_sector_loo_and_support(
            target_entity_id=str(target["entity_id"]),
            boards_t=(),
            boards_t1={},
            boards_t3={},
            primary_industry_id=target.get("primary_industry_id"),
            board_kind=bk,
            membership_known=known_map.get(bk, False),
            precomputed_baseline=baselines.get(bk),
        )
        out.append((bk, loo_res))
    return out


def _compute_r03_loo_batch_parallel(
    *,
    loo_target_list: Sequence[Mapping[str, Any]],
    loo_baselines: Mapping[str, Mapping[str, Any]],
    kind_membership_known_map: Mapping[str, bool],
) -> list[tuple[str, Mapping[str, Any]]]:
    """计算单日全部 LOO 目标；已具备 O(1) 增量基线时直接单进程高速执行，免去跨进程 pickle 与子进程内存开销。"""
    n_targets = len(loo_target_list)
    has_o1_state = bool(loo_baselines) and all(
        "loo_state_t" in bl for bl in loo_baselines.values()
    )
    cpu_count = os.cpu_count() or 1
    workers = 1 if has_o1_state else min(6, max(1, cpu_count - 2))
    if workers <= 1 or n_targets < 200:
        out: list[tuple[str, Mapping[str, Any]]] = []
        for target in loo_target_list:
            bk = str(target.get("board_kind", "CONCEPT"))
            loo_res = compute_sector_loo_and_support(
                target_entity_id=str(target["entity_id"]),
                boards_t=(),
                boards_t1={},
                boards_t3={},
                primary_industry_id=target.get("primary_industry_id"),
                board_kind=bk,
                membership_known=kind_membership_known_map.get(bk, False),
                precomputed_baseline=loo_baselines.get(bk),
            )
            out.append((bk, loo_res))
        return out

    # 按 4*workers 切细块，避免 CONCEPT(重) 与 INDUSTRY(轻) 负载不均
    chunk_size = max(32, (n_targets + workers * 4 - 1) // (workers * 4))
    chunks = [
        list(loo_target_list[i : i + chunk_size])
        for i in range(0, n_targets, chunk_size)
    ]
    results: list[tuple[str, Mapping[str, Any]]] = []
    with ProcessPoolExecutor(
        max_workers=workers,
        initializer=_r03_loo_worker_init,
        initargs=(loo_baselines, kind_membership_known_map),
    ) as executor:
        for part in executor.map(_r03_loo_worker_chunk, chunks):
            results.extend(part)
    return results


def _strict_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if text[0] in "+-":
            if len(text) == 1 or not text[1:].isdigit():
                return None
        elif not text.isdigit():
            return None
        return int(text)
    from decimal import Decimal

    if isinstance(value, Decimal):
        if not value.is_finite() or value != value.to_integral_value():
            return None
        return int(value)
    return None


def _frac_from_pair(num: Any, den: Any, quality: Any) -> Fraction | None:
    if quality != "OBSERVED" or num is None or den is None:
        return None
    num_int = _strict_int(num)
    den_int = _strict_int(den)
    if num_int is None or den_int is None or den_int <= 0:
        return None
    return Fraction(num_int, den_int)


def _is_valid_ohlc(o: Any, h: Any, l: Any, c: Any) -> bool:
    if o is None or h is None or l is None or c is None:
        return False
    fo, fh, fl, fc = (
        Fraction(str(o)),
        Fraction(str(h)),
        Fraction(str(l)),
        Fraction(str(c)),
    )
    if fo <= 0 or fh <= 0 or fl <= 0 or fc <= 0:
        return False
    return fh >= fo and fh >= fc and fl <= fo and fl <= fc and fh >= fl


def _check_captures_qfq_comparable(
    cur: Any,
    *,
    session_a: date | None,
    session_b: date | None,
    symbols: Sequence[str] | None = None,
) -> set[str]:
    """按证券核实两端实际QFQ来源；同捕获直接放行，跨捕获须沿区间逐相邻实际日满足无除权同基准不变式。"""
    from stock_a.research.d0_price_facts import qfq_pair_economically_comparable

    if session_a is None or session_b is None or not symbols:
        return set()
    required = {str(symbol) for symbol in symbols if symbol}
    if not required:
        return set()
    lo, hi = (
        (session_a, session_b) if session_a <= session_b else (session_b, session_a)
    )
    cur.execute(
        """
        SELECT source_symbol, session_date, qfq_source_capture_id,
               qfq_bar_status, qfq_price_quality, qfq_close,
               raw_close, raw_close_quality,
               raw_preclose, raw_preclose_quality,
               qfq_preclose, qfq_preclose_quality,
               raw_tradestatus_value, raw_tradestatus_quality
        FROM stock.source_raw_daily
        WHERE session_date BETWEEN %s AND %s
          AND source_symbol = ANY(%s)
        ORDER BY source_symbol, session_date
        """,
        (lo, hi, sorted(required)),
    )
    by_symbol: dict[str, dict[date, dict[str, Any]]] = {}
    for (
        symbol,
        session,
        capture_id,
        bar_status,
        quality,
        close,
        raw_close,
        raw_close_qual,
        raw_preclose,
        raw_preclose_qual,
        qfq_preclose,
        qfq_preclose_qual,
        raw_ts,
        raw_ts_qual,
    ) in cur.fetchall():
        by_symbol.setdefault(str(symbol), {})[session] = {
            "qfq_source_capture_id": capture_id,
            "qfq_bar_status": bar_status,
            "qfq_price_quality": quality,
            "qfq_close_quality": quality,
            "qfq_close": close,
            "raw_close": raw_close,
            "raw_close_quality": raw_close_qual,
            "raw_preclose": raw_preclose,
            "raw_preclose_quality": raw_preclose_qual,
            "qfq_preclose": qfq_preclose,
            "qfq_preclose_quality": qfq_preclose_qual,
            "raw_tradestatus_value": raw_ts,
            "raw_tradestatus_quality": raw_ts_qual,
        }
    if set(by_symbol) != required:
        required.intersection_update(by_symbol)
    comparable: set[str] = set()
    for symbol in required:
        rows_map = by_symbol[symbol]
        rec_a = rows_map.get(session_a)
        rec_b = rows_map.get(session_b)
        if rec_a is None or rec_b is None:
            continue
        cap_a = rec_a["qfq_source_capture_id"]
        cap_b = rec_b["qfq_source_capture_id"]
        if (
            type(cap_a) is not int
            or cap_a <= 0
            or type(cap_b) is not int
            or cap_b <= 0
            or rec_a["qfq_bar_status"] != "TARGET_PRESENT"
            or rec_b["qfq_bar_status"] != "TARGET_PRESENT"
            or rec_a["qfq_price_quality"] != "OBSERVED"
            or rec_b["qfq_price_quality"] != "OBSERVED"
            or rec_a["qfq_close"] is None
            or rec_b["qfq_close"] is None
            or Fraction(str(rec_a["qfq_close"])) <= 0
            or Fraction(str(rec_b["qfq_close"])) <= 0
        ):
            continue
        if cap_a == cap_b:
            comparable.add(symbol)
            continue
        ordered_days = sorted(rows_map.keys())
        actual_rows: list[dict[str, Any]] = []
        valid_chain = True
        for d in ordered_days:
            r = rows_map[d]
            if (
                r["raw_tradestatus_quality"] == "OBSERVED"
                and str(r["raw_tradestatus_value"]) == "0"
            ):
                continue
            if (
                r["qfq_bar_status"] != "TARGET_PRESENT"
                or r["qfq_price_quality"] != "OBSERVED"
            ):
                valid_chain = False
                break
            actual_rows.append(r)
        if (
            valid_chain
            and len(actual_rows) >= 2
            and all(
                qfq_pair_economically_comparable(actual_rows[i], actual_rows[i + 1])
                for i in range(len(actual_rows) - 1)
            )
        ):
            comparable.add(symbol)
    return comparable


def _load_endpoint_observations(
    cur: Any,
    *,
    session: date,
    symbols: Sequence[str],
    price_coordinate: str = "FORWARD_ADJUSTED",
) -> dict[str, dict[str, Any]]:
    if not symbols:
        return {}
    sym_list = sorted(set(symbols))
    cur.execute(
        """
        SELECT source_symbol, bar_status, raw_open, raw_high, raw_low, raw_close,
               raw_amount, raw_amount_quality, amount_quality,
               raw_volume,
               raw_tradestatus_value, raw_tradestatus_quality,
               qfq_bar_status, qfq_open, qfq_high, qfq_low, qfq_close, qfq_price_quality,
               raw_source_capture_id, qfq_source_capture_id
        FROM stock.source_raw_daily
        WHERE session_date=%s AND source_symbol=ANY(%s)
        """,
        (session, sym_list),
    )
    raw_by_sym = {r[0]: r for r in cur.fetchall()}

    cur.execute(
        """
        SELECT source_symbol, ret1_exact_numerator, ret1_exact_denominator, ret1_quality,
               ret5_exact_numerator, ret5_exact_denominator, ret5_quality,
               ret20_exact_numerator, ret20_exact_denominator, ret20_quality,
               amount_ratio20_exact_numerator, amount_ratio20_exact_denominator, amount_ratio20_quality,
               ma20_exact_numerator, ma20_exact_denominator, ma20_quality
        FROM stock.source_symbol_price_profiles
        WHERE target_session=%s AND price_coordinate=%s AND source_symbol=ANY(%s)
        """,
        (session, price_coordinate, sym_list),
    )
    prof_by_sym = {row[0]: row for row in cur.fetchall()}

    cur.execute(
        """
        SELECT source_symbol, formal_seed_state, source_seed_state
        FROM stock.source_pool_seed_day_facts
        WHERE target_session=%s AND price_coordinate=%s AND source_symbol=ANY(%s)
        """,
        (session, price_coordinate, sym_list),
    )
    seed_by_sym = {sym: (f_state, s_state) for sym, f_state, s_state in cur.fetchall()}

    cur.execute(
        """
        SELECT source_symbol, rps20, rps20_exact, rps20_quality
        FROM stock.source_cross_section_day_facts
        WHERE target_session=%s AND price_coordinate=%s AND source_symbol=ANY(%s)
        """,
        (session, price_coordinate, sym_list),
    )
    cs_by_sym = {row[0]: row for row in cur.fetchall()}

    obs: dict[str, dict[str, Any]] = {}
    for sym in sym_list:
        raw = raw_by_sym.get(sym)
        prof = prof_by_sym.get(sym)
        cs = cs_by_sym.get(sym)
        seed_pair = seed_by_sym.get(sym)
        seed_state = seed_pair[0] if seed_pair is not None else "UNKNOWN"
        source_seed_shape_state = seed_pair[1] if seed_pair is not None else "UNKNOWN"

        if raw is None:
            q_state = "UNKNOWN"
            raw_close = None
            raw_amount = None
            qfq_close = None
            suspension_trade_conflict = False
        else:
            (
                bar_status,
                r_open,
                r_high,
                r_low,
                r_close,
                r_amt,
                r_amt_q,
                amt_q,
                r_vol,
                r_ts,
                r_ts_q,
                qfq_bs,
                q_open,
                q_high,
                q_low,
                q_close,
                q_pq,
                raw_source_capture_id,
                qfq_source_capture_id,
            ) = raw[1:]
            raw_ohlc_ok = _is_valid_ohlc(r_open, r_high, r_low, r_close)
            qfq_ohlc_ok = _is_valid_ohlc(q_open, q_high, q_low, q_close)
            suspension_trade_conflict = False
            if (
                bar_status == "TARGET_PRESENT"
                and r_ts_q == "OBSERVED"
                and str(r_ts) == "1"
                and raw_ohlc_ok
            ):
                q_state = "TRUE"
                raw_close = Fraction(str(r_close))
            elif r_ts_q == "OBSERVED" and str(r_ts) == "0":
                q_state = "CONFIRMED_SUSPENSION"
                raw_close = None
                # 已确认停牌但存在正/负成交额或成交量时视为来源冲突，禁止在集中度中按 0 计入
                suspension_trade_conflict = (
                    r_amt is not None and Fraction(str(r_amt)) != 0
                ) or (r_vol is not None and Fraction(str(r_vol)) != 0)
            else:
                q_state = "UNKNOWN"
                raw_close = (
                    Fraction(str(r_close))
                    if bar_status == "TARGET_PRESENT"
                    and r_ts_q == "OBSERVED"
                    and str(r_ts) == "1"
                    and raw_ohlc_ok
                    else None
                )
            eff_amt_q = amt_q or r_amt_q
            raw_amount = (
                Fraction(str(r_amt))
                if bar_status == "TARGET_PRESENT"
                and r_ts_q == "OBSERVED"
                and str(r_ts) == "1"
                and r_amt is not None
                and eff_amt_q in {"OBSERVED", "RAW_SOURCE_VALUE_OBSERVED"}
                and Fraction(str(r_amt)) >= 0
                else None
            )
            qfq_close = (
                Fraction(str(q_close))
                if qfq_bs == "TARGET_PRESENT"
                and q_pq == "OBSERVED"
                and qfq_ohlc_ok
                and r_ts_q == "OBSERVED"
                and str(r_ts) == "1"
                else None
            )

        ret1 = ret5 = ret20 = amr20 = above_ma20 = None
        if prof is not None:
            ret1 = _frac_from_pair(prof[1], prof[2], prof[3])
            ret5 = _frac_from_pair(prof[4], prof[5], prof[6])
            ret20 = _frac_from_pair(prof[7], prof[8], prof[9])
            amr20 = _frac_from_pair(prof[10], prof[11], prof[12])
            ma20_val = _frac_from_pair(prof[13], prof[14], prof[15])
            if ma20_val is not None and qfq_close is not None:
                above_ma20 = qfq_close > ma20_val

        rps20 = None
        if cs is not None and cs[3] == "OBSERVED":
            if cs[2] is not None:
                rps20 = Fraction(str(cs[2]))
            elif cs[1] is not None:
                rps20 = Fraction(str(cs[1]))
        quote_age: int | None = (
            0 if q_state == "TRUE" and qfq_close is not None else None
        )
        obs[sym] = {
            "actual_quote_state": q_state,
            "raw_source_capture_id": raw_source_capture_id if raw else None,
            "qfq_source_capture_id": qfq_source_capture_id if raw else None,
            "raw_close": raw_close,
            "qfq_close": qfq_close,
            "last_actual_qfq_close": None,
            "quote_age": quote_age,
            "raw_amount": raw_amount,
            "suspension_trade_conflict": suspension_trade_conflict,
            "ret1": ret1,
            "ret5": ret5,
            "ret20": ret20,
            "above_ma20": above_ma20,
            "amr20": amr20,
            "seed_state": seed_state if seed_state in {"TRUE", "FALSE"} else "UNKNOWN",
            "source_seed_shape_state": (
                source_seed_shape_state
                if source_seed_shape_state in {"TRUE", "FALSE"}
                else "UNKNOWN"
            ),
            "rps20": rps20,
        }

    suspended_syms = [
        sym
        for sym in sym_list
        if obs[sym]["actual_quote_state"] == "CONFIRMED_SUSPENSION"
    ]
    if suspended_syms:
        from stock_a.application.data_jobs import _load_official_sessions

        _cal_id, _cal_rev, off_sessions = _load_official_sessions(session)
        prev_official = [d for d in off_sessions if d < session][-20:]
        expected_desc = list(reversed(prev_official))
        if expected_desc:
            cur.execute(
                """
                SELECT source_symbol, session_date, bar_status, raw_tradestatus_value,
                       raw_tradestatus_quality, qfq_bar_status, qfq_open, qfq_high,
                       qfq_low, qfq_close, qfq_price_quality, qfq_source_capture_id,
                       raw_close, raw_close_quality, price_quality,
                       raw_preclose, raw_preclose_quality,
                       qfq_preclose, qfq_preclose_quality
                FROM stock.source_raw_daily
                WHERE source_symbol=ANY(%s)
                  AND session_date >= %s
                  AND session_date <= %s
                """,
                (suspended_syms, expected_desc[-1], session),
            )
            hist_by_sym_day = {(str(r[0]), r[1]): r for r in cur.fetchall()}
            from stock_a.research.d0_price_facts import (
                BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE,
            )

            for sym in suspended_syms:
                cur_row = hist_by_sym_day.get((sym, session))
                cur_cap = obs[sym].get("qfq_source_capture_id")
                cur_raw_pre = (
                    Fraction(str(cur_row[15]))
                    if cur_row is not None
                    and cur_row[16] == "OBSERVED"
                    and cur_row[15] is not None
                    and Fraction(str(cur_row[15])) > 0
                    else None
                )
                cur_qfq_pre = (
                    Fraction(str(cur_row[17]))
                    if cur_row is not None
                    and cur_row[18] == "OBSERVED"
                    and cur_row[17] is not None
                    and Fraction(str(cur_row[17])) > 0
                    else None
                )
                for idx_age, exp_day in enumerate(expected_desc, start=1):
                    h_row = hist_by_sym_day.get((sym, exp_day))
                    if h_row is None:
                        # 官方会话存在真实缺行（非已证停牌），禁止跨缺日寻找旧价
                        break
                    (
                        _h_sym,
                        _h_day,
                        h_bs,
                        h_ts,
                        h_ts_q,
                        h_qbs,
                        h_qo,
                        h_qh,
                        h_ql,
                        h_qc,
                        h_qpq,
                        h_qfq_capture_id,
                        h_rc,
                        h_rc_q,
                        h_pq,
                        _h_rpc,
                        _h_rpc_q,
                        _h_qpc,
                        _h_qpc_q,
                    ) = h_row
                    if (
                        h_bs == "TARGET_PRESENT"
                        and h_ts_q == "OBSERVED"
                        and str(h_ts) == "1"
                        and h_qbs == "TARGET_PRESENT"
                        and h_qpq == "OBSERVED"
                        and _is_valid_ohlc(h_qo, h_qh, h_ql, h_qc)
                    ):
                        h_qc_f = Fraction(str(h_qc))
                        same_cap = (
                            h_qfq_capture_id is not None and h_qfq_capture_id == cur_cap
                        )
                        cross_cap_ok = False
                        if not same_cap and cur_qfq_pre is not None:
                            h_rc_f = (
                                Fraction(str(h_rc))
                                if h_rc is not None
                                and (h_rc_q == "OBSERVED" or h_pq == "OBSERVED")
                                and Fraction(str(h_rc)) > 0
                                else None
                            )
                            # 停牌期间无新除权：RAW3 精确相等，QFQ2 昨收连续在半分钱容差内
                            if (
                                cur_raw_pre is not None
                                and h_rc_f is not None
                                and cur_raw_pre == h_rc_f
                                and abs(h_qc_f - cur_qfq_pre)
                                <= BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE
                            ):
                                cross_cap_ok = True
                            elif (
                                cur_raw_pre is not None
                                and h_rc_f is not None
                                and cur_raw_pre != h_rc_f
                                and h_qc_f != h_rc_f
                                and abs(h_qc_f - cur_qfq_pre)
                                <= BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE
                            ):
                                cross_cap_ok = True
                        if same_cap or cross_cap_ok:
                            obs[sym]["last_actual_qfq_close"] = h_qc_f
                            obs[sym]["quote_age"] = idx_age
                        break
                    if not (h_ts_q == "OBSERVED" and str(h_ts) == "0"):
                        # 区间存在非已证停牌的未知缺口，禁止估值
                        break
    return obs


def _load_known_basic_symbols(cur: Any) -> set[str]:
    cur.execute(
        """
        SELECT DISTINCT source_symbol
        FROM stock.source_baostock_stock_basic
        """,
    )
    return {str(r[0]) for r in cur.fetchall() if r[0]}


_SNAPSHOT_SOURCE_KIND = {
    "INDUSTRY": "TDX_TDXHY_CFG",
    "CONCEPT": "TDX_INFOHARBOR_BLOCK_DAT",
}
_NON_PIT_SOURCE_QUALITIES = frozenset({"COMPLETE_NON_PIT", "PARTIAL_NON_PIT"})


def _parse_observed_at(val: Any) -> datetime | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        dt = val
    else:
        try:
            dt = datetime.fromisoformat(str(val))
        except (TypeError, ValueError):
            return None
    if dt.tzinfo is None or dt.utcoffset() is None:
        return None
    return dt


def _load_snapshot_boards(
    cur: Any,
    snap_map: Mapping[str, int] | None,
    *,
    known_symbols: set[str] | None = None,
) -> tuple[
    list[tuple[str, str, list[MemberSlot], bool]], set[str], dict[str, str | None]
]:
    """严格校验并加载 TDX 快照目录与成员槽位；保留 UNMAPPED 槽位并区分 COMPLETE_NON_PIT/PARTIAL_NON_PIT。"""
    boards_meta: list[tuple[str, str, list[MemberSlot], bool]] = []
    all_symbols: set[str] = set()
    primary_industry: dict[str, str | None] = {}
    industry_conflicts: set[str] = set()
    if not snap_map:
        return boards_meta, all_symbols, primary_industry

    ind_raw = snap_map.get("INDUSTRY")
    con_raw = snap_map.get("CONCEPT")
    if ind_raw is not None and con_raw is not None:
        if (
            type(ind_raw) is not int
            or ind_raw <= 0
            or type(con_raw) is not int
            or con_raw <= 0
            or ind_raw == con_raw
        ):
            raise R03FormalSectorPgError(
                "SECTOR_SNAPSHOT_PAIR_SCOPE_INVALID",
                "行业与GN概念快照ID必须是不同的正整数。",
            )

    observed_by_kind: dict[str, datetime] = {}
    for kind in ("INDUSTRY", "CONCEPT"):
        snap_id = snap_map.get(kind)
        if snap_id is None:
            continue
        if type(snap_id) is not int or snap_id <= 0:
            raise R03FormalSectorPgError(
                "SECTOR_SNAPSHOT_PAIR_SCOPE_INVALID",
                f"{kind} 快照ID必须是正整数。",
            )
        cur.execute(
            """
            SELECT s.snapshot_id, s.source_kind, s.observed_at,
                   s.source_valid_on, s.source_known_at, s.source_available_at,
                   s.clock_quality, s.research_mode, s.source_quality,
                   COALESCE(c.catalog_rows, 0)::bigint,
                   COALESCE(c.industry_catalog_rows, 0)::bigint,
                   COALESCE(c.concept_catalog_rows, 0)::bigint,
                   COALESCE(c.excluded_catalog_rows, 0)::bigint,
                   COALESCE(m.member_rows, 0)::bigint,
                   COALESCE(m.industry_member_rows, 0)::bigint,
                   COALESCE(m.concept_member_rows, 0)::bigint,
                   COALESCE(m.invalid_membership_quality_rows, 0)::bigint
            FROM stock.tdx_sector_source_snapshots s
            LEFT JOIN LATERAL (
                SELECT count(*)::bigint AS catalog_rows,
                       count(*) FILTER (WHERE board_kind='INDUSTRY')::bigint AS industry_catalog_rows,
                       count(*) FILTER (WHERE board_kind='CONCEPT')::bigint AS concept_catalog_rows,
                       count(*) FILTER (WHERE board_kind NOT IN ('INDUSTRY', 'CONCEPT'))::bigint AS excluded_catalog_rows
                FROM stock.tdx_sector_catalog
                WHERE snapshot_id = s.snapshot_id
            ) c ON TRUE
            LEFT JOIN LATERAL (
                SELECT count(*)::bigint AS member_rows,
                       count(*) FILTER (WHERE member.board_kind='INDUSTRY')::bigint AS industry_member_rows,
                       count(*) FILTER (WHERE member.board_kind='CONCEPT')::bigint AS concept_member_rows,
                       count(*) FILTER (WHERE member.membership_quality NOT IN ('OBSERVED_SOURCE_RELATION', 'UNMAPPED'))::bigint AS invalid_membership_quality_rows
                FROM stock.tdx_sector_members member
                JOIN stock.tdx_sector_catalog catalog ON catalog.id = member.catalog_id
                WHERE catalog.snapshot_id = s.snapshot_id
            ) m ON TRUE
            WHERE s.snapshot_id=%s
            """,
            (int(snap_id),),
        )
        snap_row = cur.fetchone()
        snapshot_complete = False
        quality_code = ""
        if snap_row is not None:
            (
                _sid,
                src_kind,
                obs_at_raw,
                src_valid_on,
                src_known_at,
                src_available_at,
                clock_q,
                res_mode,
                src_quality,
                cat_rows,
                ind_cat_rows,
                con_cat_rows,
                excl_cat_rows,
                mem_rows,
                ind_mem_rows,
                con_mem_rows,
                invalid_mq_rows,
            ) = snap_row
            obs_dt = _parse_observed_at(obs_at_raw)
            if obs_dt is not None:
                observed_by_kind[kind] = obs_dt.astimezone(timezone.utc)
            quality_parts = (
                str(src_quality).split(";") if isinstance(src_quality, str) else []
            )
            quality_code = quality_parts[0].strip().upper() if quality_parts else ""
            quality_counts: dict[str, int] = {}
            for part in quality_parts[1:]:
                name, sep, raw_val = part.partition("=")
                if sep and raw_val.isdecimal():
                    quality_counts[name] = int(raw_val)
            unmapped_decl = quality_counts.get("UNMAPPED_SOURCE_ROWS")
            other_cat_rows = con_cat_rows if kind == "INDUSTRY" else ind_cat_rows
            other_mem_rows = con_mem_rows if kind == "INDUSTRY" else ind_mem_rows
            unmapped_decl_ok = unmapped_decl is not None and (
                (quality_code == "COMPLETE_NON_PIT" and unmapped_decl == 0)
                or (quality_code == "PARTIAL_NON_PIT" and unmapped_decl > 0)
            )
            snapshot_complete = (
                src_kind == _SNAPSHOT_SOURCE_KIND.get(kind)
                and obs_dt is not None
                and res_mode == "NON_PIT_RETROSPECTIVE_CURRENT_SNAPSHOT"
                and clock_q == "UNKNOWN"
                and src_valid_on is None
                and src_known_at is None
                and src_available_at is None
                and quality_code in _NON_PIT_SOURCE_QUALITIES
                and unmapped_decl_ok
                and cat_rows > 0
                and mem_rows > 0
                and other_cat_rows == 0
                and other_mem_rows == 0
                and excl_cat_rows == 0
                and invalid_mq_rows == 0
            )

        cur.execute(
            """
            SELECT c.board_native_id, m.id, m.source_symbol, m.membership_quality
            FROM stock.tdx_sector_catalog c
            LEFT JOIN stock.tdx_sector_members m ON m.catalog_id = c.id
            WHERE c.snapshot_id=%s AND c.board_kind=%s
            ORDER BY c.board_native_id, m.source_record_ordinal, m.source_symbol, m.id
            """,
            (int(snap_id), kind),
        )
        from stock_a.sources.tdx.sector_members import EXCLUDED_NON_CONCEPT_GN_BOARD_IDS

        by_board: dict[str, list[MemberSlot]] = {}
        seen_slots: set[tuple[str, str]] = set()
        actual_has_unmapped = False
        for bid, m_id, sym, mq in cur.fetchall():
            bid_str = str(bid)
            # 正式确认排除的 7 个非题材 GN 板块不进入正式板块研究（绝不覆盖历史快照原表，动态决定合法目录）
            if kind == "CONCEPT" and bid_str in EXCLUDED_NON_CONCEPT_GN_BOARD_IDS:
                continue
            by_board.setdefault(bid_str, [])
            if m_id is None:
                continue
            if sym is not None and mq != "UNMAPPED":
                # 按 A06 规范，北交所（BJ.*）不进入沪深正式研究与选股范围，跳过而不构造未映射污染槽位。
                if str(sym).startswith("BJ."):
                    continue
                if (bid_str, sym) in seen_slots:
                    continue
                seen_slots.add((bid_str, sym))
                slot = MemberSlot(
                    slot_id=f"{kind}:{bid_str}:{sym}", entity_id=sym, symbol=sym
                )
                by_board[bid_str].append(slot)
                all_symbols.add(sym)
                if kind == "INDUSTRY":
                    if sym in industry_conflicts:
                        continue
                    if sym in primary_industry and primary_industry[sym] != bid_str:
                        primary_industry[sym] = None
                        industry_conflicts.add(sym)
                    else:
                        primary_industry[sym] = bid_str
            else:
                actual_has_unmapped = True
                slot = MemberSlot(
                    slot_id=f"{kind}:{bid_str}:row_{m_id}",
                    entity_id=None,
                    symbol=sym,
                )
                by_board[bid_str].append(slot)
        if quality_code == "COMPLETE_NON_PIT" and actual_has_unmapped:
            snapshot_complete = False
        for bid_str, slots in sorted(by_board.items()):
            # 保留完整名单中的 UNMAPPED 槽位，不因单个成员未映射而直接判整份快照不完整
            boards_meta.append((kind, bid_str, slots, snapshot_complete))

    if (
        "INDUSTRY" in observed_by_kind
        and "CONCEPT" in observed_by_kind
        and observed_by_kind["INDUSTRY"] != observed_by_kind["CONCEPT"]
    ):
        raise R03FormalSectorPgError(
            "SECTOR_SNAPSHOT_PAIR_OBSERVATION_MISMATCH",
            "行业与GN概念快照不是同一次来源观察。",
        )
    return boards_meta, all_symbols, primary_industry


def _resolve_session_universe_members(
    cur: Any,
    *,
    config: Mapping[str, Any] | None = None,
    session: date,
    universe_capture_id: int | None = None,
) -> tuple[bool, set[str]]:
    """解析日期有效 Research Universe 成员（含无归属股票）；返回 (是否就绪, 成员集合)。"""
    if config is not None:
        from stock_a.storage.postgres.baostock_universe import (
            resolve_date_effective_universe,
        )

        dir_cap = universe_capture_id
        if dir_cap is None:
            cur.execute(
                """
                SELECT DISTINCT source_capture_id
                FROM stock.source_baostock_session_directory
                WHERE session_date=%s
                ORDER BY source_capture_id DESC
                """,
                (session,),
            )
            dir_caps = [int(r[0]) for r in cur.fetchall() if r[0] is not None]
            # Price captures and daily directory observations are independent
            # sources.  Pick the current directory fact for this date; never
            # treat a matching capture number as evidence of identity.
            if dir_caps:
                dir_cap = dir_caps[0]
        if dir_cap is not None:
            resolved_u = resolve_date_effective_universe(
                config,
                session_date=session,
                directory_capture_id=dir_cap,
                # Stock basics describe security identity and have their own
                # capture lifecycle; a daily directory capture is not their key.
                stock_basic_capture_id=None,
                research_eligible_only=True,
            )
            if resolved_u.get("status") == "AVAILABLE":
                return True, {str(m) for m in resolved_u.get("members", ()) if m}

    # 权威日期有效 Universe 不可用时，禁止从 cross_section 现存行或虚构空总体推正式总体
    return False, set()


def assemble_r03_session_inputs(
    config: Mapping[str, Any],
    *,
    target_session: date,
    t1_session: date | None,
    t3_session: date | None,
    source_capture_id: int,
    snapshot_ids: Mapping[str, int],
    snapshot_ids_by_session: Mapping[str, Mapping[str, int] | None] | None = None,
    source_capture_id_t1: int | None = None,
    source_capture_id_t3: int | None = None,
    universe_capture_id: int | None = None,
    universe_capture_id_t1: int | None = None,
    universe_capture_id_t3: int | None = None,
    strict_endpoints: bool = False,
    extra_research_entities: Sequence[str] | None = None,
    extra_entities_by_board: Mapping[tuple[str, str], Sequence[str]] | None = None,
) -> dict[str, Any]:
    """从现役 PG 表组装 R03 板块三端独立输入、成员槽位、日期有效 Universe 与 LOO 目标列表（只读事务）。"""
    with source_raw._transaction(config, write=False, statement_timeout_ms=30000) as (
        _conn,
        cur,
        _,
    ):
        snaps_t = (
            snapshot_ids_by_session.get("t", snapshot_ids)
            if snapshot_ids_by_session is not None
            else snapshot_ids
        )
        snaps_t1 = (
            (
                snapshot_ids_by_session.get("t1")
                if snapshot_ids_by_session is not None
                else snapshot_ids
            )
            if t1_session is not None
            else None
        )
        snaps_t3 = (
            (
                snapshot_ids_by_session.get("t3")
                if snapshot_ids_by_session is not None
                else snapshot_ids
            )
            if t3_session is not None
            else None
        )

        # 主资料是证券身份事实，与逐日价格捕获、目录观察互相独立。
        known_t = _load_known_basic_symbols(cur)
        known_t1 = known_t if t1_session is not None else set()
        known_t3 = known_t if t3_session is not None else set()

        meta_t, syms_t, primary_industry = _load_snapshot_boards(
            cur, snaps_t, known_symbols=known_t
        )
        meta_t1, syms_t1, _ = _load_snapshot_boards(
            cur, snaps_t1, known_symbols=known_t1
        )
        meta_t3, syms_t3, _ = _load_snapshot_boards(
            cur, snaps_t3, known_symbols=known_t3
        )

        u_ready_t, u_syms_t = _resolve_session_universe_members(
            cur,
            config=config,
            session=target_session,
            universe_capture_id=universe_capture_id,
        )
        eff_u_cap_t1 = (
            universe_capture_id_t1
            if universe_capture_id_t1 is not None
            else universe_capture_id
        )
        eff_u_cap_t3 = (
            universe_capture_id_t3
            if universe_capture_id_t3 is not None
            else universe_capture_id
        )
        u_ready_t1, u_syms_t1 = (
            _resolve_session_universe_members(
                cur,
                config=config,
                session=t1_session,
                universe_capture_id=eff_u_cap_t1,
            )
            if t1_session is not None
            else (False, set())
        )
        u_ready_t3, u_syms_t3 = (
            _resolve_session_universe_members(
                cur,
                config=config,
                session=t3_session,
                universe_capture_id=eff_u_cap_t3,
            )
            if t3_session is not None
            else (False, set())
        )

        all_entities = (
            set(syms_t)
            | set(syms_t1)
            | set(syms_t3)
            | set(u_syms_t)
            | set(u_syms_t1)
            | set(u_syms_t3)
        )
        if extra_research_entities:
            all_entities.update(str(e) for e in extra_research_entities if e)
        sym_list = sorted(all_entities)

        # Capture is provenance only; each RAW/QFQ endpoint below carries its
        # own field quality and must not be globally rejected as an unpaired run.
        coord_t = True
        coord_t1 = t1_session is not None
        coord_t3 = t3_session is not None
        qfq_comparable_symbols_t1 = (
            _check_captures_qfq_comparable(
                cur,
                session_a=target_session,
                session_b=t1_session,
                symbols=sym_list,
            )
            if t1_session is not None and sym_list
            else set(sym_list)
            if t1_session is None
            else set()
        )
        t1_slots_by_board = {
            (str(kind), str(bid)): [
                s.entity_id for s in slots if s.entity_id is not None
            ]
            for kind, bid, slots, _mc in meta_t1
        }
        qfq_comparable_t1_by_board: dict[tuple[str, str], bool] = {}
        for kind, bid, _slots, _mc in meta_t:
            bk_key = (str(kind), str(bid))
            if t1_session is None:
                qfq_comparable_t1_by_board[bk_key] = True
                continue
            req_syms = set(t1_slots_by_board.get(bk_key, ()))
            if extra_entities_by_board and bk_key in extra_entities_by_board:
                req_syms.update(str(e) for e in extra_entities_by_board[bk_key] if e)
            if not req_syms:
                qfq_comparable_t1_by_board[bk_key] = True
            else:
                qfq_comparable_t1_by_board[bk_key] = req_syms.issubset(
                    qfq_comparable_symbols_t1
                )
        qfq_comparable_symbols_t3 = (
            _check_captures_qfq_comparable(
                cur,
                session_a=target_session,
                session_b=t3_session,
                symbols=sym_list,
            )
            if t3_session is not None and sym_list
            else set(sym_list)
            if t3_session is None
            else set()
        )
        qfq_comparable_t1 = set(sym_list).issubset(qfq_comparable_symbols_t1)
        qfq_comparable_t3 = set(sym_list).issubset(qfq_comparable_symbols_t3)

        obs_t = _load_endpoint_observations(
            cur,
            session=target_session,
            symbols=sym_list,
        )
        obs_t1 = (
            _load_endpoint_observations(
                cur,
                session=t1_session,
                symbols=sym_list,
            )
            if t1_session is not None
            else {}
        )
        obs_t3 = (
            _load_endpoint_observations(
                cur,
                session=t3_session,
                symbols=sym_list,
            )
            if t3_session is not None
            else {}
        )
        for symbol in sym_list:
            if symbol not in qfq_comparable_symbols_t1:
                if symbol in obs_t:
                    obs_t[symbol]["ret1"] = None
                if symbol in obs_t1:
                    obs_t1[symbol]["ret1"] = None
            if symbol not in qfq_comparable_symbols_t3:
                if symbol in obs_t:
                    obs_t[symbol]["ret1"] = None
                if symbol in obs_t3:
                    obs_t3[symbol]["ret1"] = None

        boards_t = [
            {
                "board_id": bid,
                "board_kind": kind,
                "members": slots,
                "observations": obs_t,
                "coordinate_ready": coord_t,
                "membership_complete": m_complete,
            }
            for kind, bid, slots, m_complete in meta_t
        ]
        boards_t1 = (
            {
                (kind, bid): {
                    "board_id": bid,
                    "board_kind": kind,
                    "members": slots,
                    "observations": obs_t1,
                    "coordinate_ready": coord_t1,
                    "membership_complete": m_complete,
                }
                for kind, bid, slots, m_complete in meta_t1
            }
            if t1_session is not None
            else {}
        )
        boards_t3 = (
            {
                (kind, bid): {
                    "board_id": bid,
                    "board_kind": kind,
                    "members": slots,
                    "observations": obs_t3,
                    "coordinate_ready": coord_t3,
                    "membership_complete": m_complete,
                }
                for kind, bid, slots, m_complete in meta_t3
            }
            if t3_session is not None
            else {}
        )
        present_kinds = ("INDUSTRY", "CONCEPT")
        # 仅使用真实日期有效 Research Universe 作为正式 LOO 目标（固定 B 额外实体仅用于估值）
        target_entities = sorted(u_syms_t)
        loo_targets = [
            {
                "entity_id": eid,
                "primary_industry_id": primary_industry.get(eid),
                "board_kind": bk,
            }
            for eid in target_entities
            for bk in present_kinds
        ]
        universe_ret1_t = {
            eid: obs_t.get(eid, {}).get("ret1") for eid in sorted(u_syms_t)
        }
        universe_ret1_t3 = {
            eid: obs_t3.get(eid, {}).get("ret1") for eid in sorted(u_syms_t3)
        }
        return {
            "boards_t": boards_t,
            "boards_t1": boards_t1,
            "boards_t3": boards_t3,
            "loo_targets": loo_targets,
            "universe_ready_t": u_ready_t,
            "universe_ready_t1": u_ready_t1,
            "universe_ready_t3": u_ready_t3,
            "universe_ret1_t": universe_ret1_t,
            "universe_ret1_t3": universe_ret1_t3,
            "qfq_comparable_t1": qfq_comparable_t1,
            "qfq_comparable_t1_by_board": qfq_comparable_t1_by_board,
            "qfq_comparable_t3": qfq_comparable_t3,
        }


def _extract_rotation_inputs(
    board_t: Mapping[str, Any],
    board_t1: Mapping[str, Any] | None,
    prev_basket: FrozenRotationBasket | None = None,
) -> dict[str, Any]:
    obs_t = board_t["observations"]
    obs_t1 = board_t1["observations"] if board_t1 is not None else {}
    t1_entities = {
        s.entity_id
        for s in (board_t1["members"] if board_t1 is not None else board_t["members"])
        if s.entity_id is not None
    }
    t_entities = {
        s.entity_id for s in board_t["members"] if s.entity_id is not None
    } | t1_entities
    if prev_basket is not None:
        t_entities.update(prev_basket.members)
        t1_entities.update(prev_basket.members)
    # 出生基准严格只取 ACTUAL 行情收盘价
    prices_t = {
        eid: (
            obs_t[eid].get("qfq_close")
            if eid in obs_t and obs_t[eid].get("actual_quote_state", "TRUE") == "TRUE"
            else None
        )
        for eid in sorted(t_entities)
    }
    prices_t1 = {
        eid: (
            obs_t1[eid].get("qfq_close")
            if eid in obs_t1 and obs_t1[eid].get("actual_quote_state", "TRUE") == "TRUE"
            else None
        )
        for eid in sorted(t1_entities)
    }
    quote_states_t = {
        eid: str(obs_t.get(eid, {}).get("actual_quote_state", "UNKNOWN"))
        for eid in sorted(t_entities)
    }
    last_actual_quotes_t = {
        eid: (obs_t[eid]["last_actual_qfq_close"], int(obs_t[eid]["quote_age"]))
        for eid in sorted(t_entities)
        if obs_t.get(eid, {}).get("last_actual_qfq_close") is not None
        and obs_t.get(eid, {}).get("quote_age") is not None
    }
    seed_t = {
        eid: obs_t.get(eid, {}).get("seed_state", "UNKNOWN")
        for eid in sorted(t_entities)
    }
    seed_t1 = {
        eid: obs_t1.get(eid, {}).get("seed_state", "UNKNOWN")
        for eid in sorted(t1_entities)
    }
    ret1_t = {eid: obs_t.get(eid, {}).get("ret1") for eid in sorted(t_entities)}
    rps20_t = {eid: obs_t.get(eid, {}).get("rps20") for eid in sorted(t_entities)}
    rps20_t1 = {eid: obs_t1.get(eid, {}).get("rps20") for eid in sorted(t1_entities)}
    return {
        "prices_t": prices_t,
        "prices_t1": prices_t1,
        "quote_states_t": quote_states_t,
        "last_actual_quotes_t": last_actual_quotes_t,
        "seed_t": seed_t,
        "seed_t1": seed_t1,
        "ret1_t": ret1_t,
        "rps20_t": rps20_t,
        "rps20_t1": rps20_t1,
    }


def _compute_session_gap(
    prev_trade_date: date | None,
    trade_date: date,
    official_sessions: Sequence[date] | None = None,
) -> int | None:
    """从官方交易日历计算 prev_trade_date 到 trade_date 的交易日间隔（>=1）。"""
    if prev_trade_date is None or prev_trade_date >= trade_date:
        return None
    sessions = official_sessions
    if sessions is None:
        from stock_a.application.data_jobs import _load_official_sessions

        _cal_id, _cal_rev, sessions = _load_official_sessions(trade_date)
    gap = sum(1 for d in sessions if prev_trade_date < d <= trade_date)
    return max(1, gap)


def _call_compute_sector_native_day(
    *,
    boards_t: Sequence[Mapping[str, Any]],
    boards_t1: Mapping[Any, Mapping[str, Any]],
    boards_t3: Mapping[Any, Mapping[str, Any]],
    previous_states: Mapping[Any, Mapping[str, Any]] | None = None,
    previous_session_missing: bool = False,
    prev_trade_date: date | None = None,
    session_gap: int | None = None,
) -> list[dict[str, Any]]:
    """调用 compute_sector_native_day，兼容可选前态缺失与间隔参数。"""
    params = inspect.signature(compute_sector_native_day).parameters
    kwargs: dict[str, Any] = {
        "boards_t": boards_t,
        "boards_t1": boards_t1,
        "boards_t3": boards_t3,
        "previous_states": previous_states,
    }
    if "previous_session_missing" in params:
        kwargs["previous_session_missing"] = previous_session_missing
    if "prev_trade_date" in params:
        kwargs["prev_trade_date"] = prev_trade_date
    if "session_gap" in params:
        kwargs["session_gap"] = session_gap
    return compute_sector_native_day(**kwargs)


def _compute_basket_formation_r_t0(
    basket: FrozenRotationBasket,
    *,
    incomparable_price_members: frozenset[str] | set[str] | None = None,
) -> Fraction | None:
    """基于同一合法评估篮子与相同经济坐标计算 t0 形成收益 formation_R(t0)。

    - 未换基时与原冻结篮子形成收益一致；
    - 合法供应方除权换基时基于内存新坐标评估篮子 (eval_b, eval_p) 计算分母，
      与 evaluate_basket_metrics 中的分子 formation_R(u) 严格同坐标，绝不修改原冻结表；
    - 若存在坐标不可比成员或缺少合法正价格/权重，诚实返回 None。
    """
    if not basket.members:
        return None
    incomp = incomparable_price_members or frozenset()
    acc = Fraction(0)
    for eid in basket.members:
        if eid in incomp:
            return None
        w = basket.weights.get(eid)
        bp = basket.b_prices.get(eid)
        pp = basket.p_prices.get(eid)
        if w is None or bp is None or bp <= 0 or pp is None or pp <= 0:
            return None
        acc += w * (pp / bp - 1)
    return acc


def _call_step_rotation(
    *,
    session_gap: int | None,
    **kwargs: Any,
) -> dict[str, Any]:
    """调用 step_rotation_state_machine，兼容可选 session_gap 参数。"""
    params = inspect.signature(step_rotation_state_machine).parameters
    if "session_gap" in params:
        kwargs["session_gap"] = session_gap if session_gap is not None else 1
    return step_rotation_state_machine(**kwargs)


def run_r03_formal_sector_day(
    config: Mapping[str, Any],
    *,
    trade_date: date,
    boards_t: Sequence[Mapping[str, Any]],
    boards_t1: Mapping[Any, Mapping[str, Any]],
    boards_t3: Mapping[Any, Mapping[str, Any]],
    previous_states: Mapping[Any, Mapping[str, Any]] | None = None,
    previous_clusters: Sequence[Mapping[str, Any]] | None = None,
    rotation_recovery: Mapping[tuple[str, str], Mapping[str, Any]] | None = None,
    loo_targets: Sequence[Mapping[str, Any]] | None = None,
    modules: set[str] | None = None,
    allow_revision: bool = False,
    coordinate_comparable_t1: bool = True,
    coordinate_comparable_t1_by_board: Mapping[tuple[str, str], bool] | None = None,
    previous_session_missing: bool = False,
    prev_trade_date: date | None = None,
    session_gap: int | None = None,
    existing_birth_baskets: Mapping[tuple[str, str], Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """执行单日 R03 正式 Native、资格、前态、Rotation、Overlap 与 LOO 离线生产并幂等落库。"""
    active_modules = modules or {
        "R03_SECTOR_NATIVE",
        "R03_SECTOR_ROTATION",
        "R03_SECTOR_OVERLAP",
        "R03_SECTOR_LOO",
    }

    native_rows = _call_compute_sector_native_day(
        boards_t=boards_t,
        boards_t1=boards_t1,
        boards_t3=boards_t3,
        previous_states=previous_states,
        previous_session_missing=previous_session_missing,
        prev_trade_date=prev_trade_date,
        session_gap=session_gap,
    )
    for nr in native_rows:
        bkey = (str(nr["board_kind"]), str(nr["board_id"]))
        ps = (
            previous_states.get(bkey) or previous_states.get(nr["board_id"])
            if previous_states
            else None
        )
        if "prev_trade_date" not in nr:
            nr["prev_trade_date"] = prev_trade_date if ps is not None else None
        if "session_gap" not in nr:
            nr["session_gap"] = session_gap if ps is not None else None
        if "prev_exhaustion_level" not in nr:
            nr["prev_exhaustion_level"] = (
                ps.get("exhaustion_level") if ps is not None else None
            )
    native_pg = {"inserted": 0, "updated": 0, "skipped": 0}
    if "R03_SECTOR_NATIVE" in active_modules:
        native_pg = write_r03_native_day_facts(
            config,
            trade_date=trade_date,
            rows=native_rows,
            allow_revision=allow_revision,
        )

    rotation_pg = {
        "episodes_inserted": 0,
        "states_inserted": 0,
        "states_updated": 0,
        "states_skipped": 0,
        "board_days_inserted": 0,
        "board_days_updated": 0,
        "board_days_skipped": 0,
    }
    expected_rotation_rows = 0
    if "R03_SECTOR_ROTATION" in active_modules:
        t_by_key = {(str(b["board_kind"]), str(b["board_id"])): b for b in boards_t}
        t1_by_key = {
            (str(b["board_kind"]), str(b["board_id"])): b for b in boards_t1.values()
        }
        official_sessions_cache: Sequence[date] | None = None
        if any(
            rec_prev.get("prev_trade_date") is not None
            for rec_prev in (rotation_recovery or {}).values()
        ):
            from stock_a.application.data_jobs import _load_official_sessions

            _cal_id, _cal_rev, official_sessions_cache = _load_official_sessions(
                trade_date
            )
        rot_records: list[dict[str, Any]] = []
        for nr in native_rows:
            bkey = (str(nr["board_kind"]), str(nr["board_id"]))
            bt = t_by_key[bkey]
            bt1 = t1_by_key.get(bkey)
            rec_prev = (rotation_recovery or {}).get(bkey)
            rec_prev_td: date | None = (
                rec_prev.get("prev_trade_date") if rec_prev else None
            )
            rot_session_gap = _compute_session_gap(
                rec_prev_td, trade_date, official_sessions_cache
            )
            missing_prev_session = (
                bool(rec_prev.get("missing_previous_session", False))
                if rec_prev
                else False
            )
            prev_ep_pg_id = rec_prev.get("episode_pg_id") if rec_prev else None
            prev_basket: FrozenRotationBasket | None = (
                rec_prev.get("basket") if rec_prev else None
            )
            eval_basket: FrozenRotationBasket | None = (
                rec_prev.get("eval_basket") or prev_basket if rec_prev else None
            )
            incomparable_price_members: frozenset[str] = (
                frozenset(rec_prev.get("incomparable_price_members") or ())
                if rec_prev
                else frozenset()
            )
            prev_state_dict = rec_prev.get("state_dict") if rec_prev else None
            prev_d2 = None
            if previous_states:
                ps = previous_states.get(bkey) or previous_states.get(nr["board_id"])
                if ps is not None:
                    prev_d2 = ps.get("effective_maturity")

            pulse_raw = evaluate_pulse_raw(
                dq5=nr.get("dq5"),
                breadth_delta1=nr.get("breadth_delta1"),
            )
            rot_in = _extract_rotation_inputs(bt, bt1, prev_basket=eval_basket)
            active_prev = prev_state_dict is not None and (
                prev_state_dict.get("last_known_state")
                if prev_state_dict.get("state") in {"UNKNOWN", "REJECTED"}
                else prev_state_dict.get(
                    "last_known_state", prev_state_dict.get("state")
                )
            ) not in {None, "NONE", "FAILED", "OUT", "REJECTED", "UNKNOWN"}
            basket_metrics = None
            origin_comparable = (
                bool(rec_prev.get("origin_coordinate_comparable", True))
                if rec_prev
                else True
            )
            board_comp_t1 = (
                bool(coordinate_comparable_t1_by_board[bkey])
                if coordinate_comparable_t1_by_board is not None
                and bkey in coordinate_comparable_t1_by_board
                else bool(coordinate_comparable_t1)
            )
            contract_ok = (
                bool(bt.get("coordinate_ready", True))
                and board_comp_t1
                and origin_comparable
            )
            if (
                active_prev
                and eval_basket is not None
                and not missing_prev_session
                and contract_ok
            ):
                eval_formation_r_t0 = _compute_basket_formation_r_t0(
                    eval_basket,
                    incomparable_price_members=incomparable_price_members,
                )
                basket_metrics = evaluate_basket_metrics(
                    eval_basket,
                    prices_u=rot_in["prices_t"],
                    seed_u=rot_in["seed_t"],
                    seed_prev=rot_in["seed_t1"],
                    rps20_u=rot_in["rps20_t"],
                    breadth_delta1=nr.get("breadth_delta1"),
                    top1_concentration=nr["concentration"].get("top1_concentration"),
                    quote_states_u=rot_in["quote_states_t"],
                    last_actual_quotes_u=rot_in["last_actual_quotes_t"],
                    formation_r_t0=eval_formation_r_t0,
                    incomparable_price_members=incomparable_price_members,
                )

            if missing_prev_session and prev_state_dict is not None and active_prev:
                st_res = _call_step_rotation(
                    session_gap=rot_session_gap,
                    contract_valid=contract_ok,
                    previous_episode_state=prev_state_dict,
                    t_minus_1_d2_maturity=prev_d2 if active_prev else "NONE",
                    dq5=None,
                    breadth_delta1=None,
                    pulse_raw={
                        "state": "UNKNOWN",
                        "reason": "ROTATION_MISSING_PREVIOUS_SESSION",
                    },
                    basket_metrics=None,
                    input_missing_reason="ROTATION_MISSING_PREVIOUS_SESSION",
                )
            else:
                st_res = _call_step_rotation(
                    session_gap=rot_session_gap,
                    contract_valid=contract_ok,
                    previous_episode_state=prev_state_dict,
                    t_minus_1_d2_maturity=prev_d2 if active_prev else "NONE",
                    dq5=nr.get("dq5"),
                    breadth_delta1=nr.get("breadth_delta1"),
                    pulse_raw=pulse_raw,
                    basket_metrics=basket_metrics,
                )
            if not origin_comparable and st_res.get("state") == "REJECTED":
                st_res = {**st_res, "reason": "ROTATION_COORDINATE_INCOMPARABLE"}
            if (
                st_res.get("state") == "REJECTED"
                and st_res.get("preserve_prior")
                and prev_state_dict is not None
            ):
                raw_prev_st = prev_state_dict.get("state")
                prev_lk = prev_state_dict.get("last_known_state")
                if prev_lk is None and raw_prev_st not in {None, "UNKNOWN", "REJECTED"}:
                    prev_lk = raw_prev_st
                st_res = {
                    **st_res,
                    "last_known_state": prev_lk,
                    "stale": True,
                    "market_age": int(prev_state_dict.get("market_age", 0)),
                    "eval_age": int(prev_state_dict.get("eval_age", 0)),
                    "accepted_once": bool(prev_state_dict.get("accepted_once", False)),
                    "armed": bool(prev_state_dict.get("armed", False)),
                    "out_neg_streak": int(prev_state_dict.get("out_neg_streak", 0)),
                    "prev_mature_true": bool(
                        prev_state_dict.get("prev_mature_true", False)
                    ),
                    "dq5": prev_state_dict.get("dq5"),
                }

            new_basket = None
            parent_ep_id = None
            if st_res["state"] == "PULSE" and not active_prev:
                existing_birth = (existing_birth_baskets or {}).get(bkey)
                if (
                    existing_birth is not None
                    and existing_birth.get("basket") is not None
                ):
                    # G03：历史冻结 Episode 与固定轮动篮子已受保护存在，复用原 episode_pg_id，
                    # 绝不覆写原冻结出生/成员或触发 R03_ROTATION_T0_EVIDENCE_IMMUTABLE；
                    # 仅在内存中按供应方一致坐标评估当日 basket_metrics。
                    prev_ep_pg_id = int(existing_birth["episode_pg_id"])
                    parent_ep_id = existing_birth.get("parent_episode_id")
                    eval_birth_basket = (
                        existing_birth.get("eval_basket") or existing_birth["basket"]
                    )
                    birth_incomp_members = (
                        existing_birth.get("incomparable_price_members") or frozenset()
                    )
                    birth_formation_r_t0 = _compute_basket_formation_r_t0(
                        eval_birth_basket,
                        incomparable_price_members=birth_incomp_members,
                    )
                    basket_metrics = evaluate_basket_metrics(
                        eval_birth_basket,
                        prices_u=rot_in["prices_t"],
                        seed_u=rot_in["seed_t"],
                        seed_prev=rot_in["seed_t1"],
                        rps20_u=rot_in["rps20_t"],
                        breadth_delta1=nr.get("breadth_delta1"),
                        top1_concentration=nr["concentration"].get(
                            "top1_concentration"
                        ),
                        quote_states_u=rot_in["quote_states_t"],
                        last_actual_quotes_u=rot_in["last_actual_quotes_t"],
                        formation_r_t0=birth_formation_r_t0,
                        incomparable_price_members=birth_incomp_members,
                    )
                else:
                    prev_lk = (
                        prev_state_dict.get("last_known_state")
                        if prev_state_dict is not None
                        else None
                    )
                    if bt1 is None:
                        st_res = {
                            **st_res,
                            "state": "UNKNOWN",
                            "last_known_state": prev_lk,
                            "reason": "BIRTH_T1_MISSING",
                        }
                    elif not bt1.get("membership_complete", True):
                        st_res = {
                            **st_res,
                            "state": "UNKNOWN",
                            "last_known_state": prev_lk,
                            "reason": "BIRTH_MEMBERSHIP_INCOMPLETE",
                        }
                    elif any(s.entity_id is None for s in bt1["members"]):
                        st_res = {
                            **st_res,
                            "state": "UNKNOWN",
                            "last_known_state": prev_lk,
                            "reason": "BIRTH_UNMAPPED_MEMBER",
                        }
                    elif not board_comp_t1:
                        st_res = {
                            **st_res,
                            "state": "UNKNOWN",
                            "last_known_state": prev_lk,
                            "reason": "ROTATION_COORDINATE_INCOMPARABLE",
                        }
                    else:
                        members_t1 = [
                            s.entity_id
                            for s in bt1["members"]
                            if s.entity_id is not None
                        ]
                        new_basket, err_reason = create_frozen_basket(
                            episode_id=f"{nr['board_kind']}:{nr['board_id']}:{trade_date.isoformat()}",
                            board_id=str(nr["board_id"]),
                            board_kind=str(nr["board_kind"]),
                            t0_session=trade_date.isoformat(),
                            members_t0_minus_1=members_t1,
                            prices_t0_minus_1=rot_in["prices_t1"],
                            prices_t0=rot_in["prices_t"],
                            seed_t0=rot_in["seed_t"],
                            ret1_t0=rot_in["ret1_t"],
                            rps20_t0_minus_1=rot_in["rps20_t1"],
                            left_censored=(prev_state_dict is None),
                        )
                        if new_basket is None:
                            st_res = {
                                **st_res,
                                "state": "UNKNOWN",
                                "last_known_state": prev_lk,
                                "reason": err_reason or "BIRTH_BASKET_INVALID",
                            }
                        else:
                            parent_ep_id = prev_ep_pg_id
                            prev_ep_pg_id = None
                            basket_metrics = evaluate_basket_metrics(
                                new_basket,
                                prices_u=rot_in["prices_t"],
                                seed_u=rot_in["seed_t"],
                                seed_prev=rot_in["seed_t1"],
                                rps20_u=rot_in["rps20_t"],
                                breadth_delta1=nr.get("breadth_delta1"),
                                top1_concentration=nr["concentration"].get(
                                    "top1_concentration"
                                ),
                                quote_states_u=rot_in["quote_states_t"],
                                last_actual_quotes_u=rot_in["last_actual_quotes_t"],
                            )

            rot_records.append(
                {
                    "board_kind": str(nr["board_kind"]),
                    "board_id": str(nr["board_id"]),
                    "pulse_raw": pulse_raw,
                    "episode_pg_id": prev_ep_pg_id,
                    "parent_episode_id": parent_ep_id,
                    "basket": new_basket,
                    "state_result": st_res,
                    "basket_metrics": basket_metrics,
                    "prev_trade_date": rec_prev_td,
                    "session_gap": rot_session_gap,
                }
            )
        seen_rot_keys = {(rec["board_kind"], rec["board_id"]) for rec in rot_records}
        for bkey, rec_prev in (rotation_recovery or {}).items():
            if bkey in seen_rot_keys:
                continue
            prev_sd = rec_prev.get("state_dict")
            if prev_sd is None:
                continue
            raw_prev_st = prev_sd.get("state")
            prev_lk = prev_sd.get("last_known_state")
            if prev_lk is None and raw_prev_st not in {None, "UNKNOWN", "REJECTED"}:
                prev_lk = raw_prev_st
            if prev_lk in {None, "NONE", "FAILED", "OUT", "UNKNOWN", "REJECTED"}:
                continue
            rec_prev_td = rec_prev.get("prev_trade_date")
            rot_session_gap = _compute_session_gap(
                rec_prev_td, trade_date, official_sessions_cache
            )
            # 整个板块缺目录时属于合法输入缺失 UNKNOWN，不走合同错误拒绝分支，保留原 last_known_state、accepted_once、market_age 与原篮子
            miss_res = _call_step_rotation(
                session_gap=rot_session_gap,
                contract_valid=True,
                previous_episode_state=prev_sd,
                t_minus_1_d2_maturity="NONE",
                dq5=None,
                breadth_delta1=None,
                pulse_raw={"state": "UNKNOWN", "reason": "BOARD_CATALOG_MISSING"},
                basket_metrics=None,
                input_missing_reason="BOARD_CATALOG_MISSING",
            )
            rot_records.append(
                {
                    "board_kind": bkey[0],
                    "board_id": bkey[1],
                    "pulse_raw": {
                        "state": "UNKNOWN",
                        "reason": "BOARD_CATALOG_MISSING",
                    },
                    "episode_pg_id": rec_prev.get("episode_pg_id"),
                    "parent_episode_id": None,
                    "basket": None,
                    "state_result": miss_res,
                    "basket_metrics": None,
                    "prev_trade_date": rec_prev_td,
                    "session_gap": rot_session_gap,
                }
            )
        expected_rotation_rows = len(rot_records)
        if rot_records:
            rotation_pg = write_r03_rotation_day(
                config,
                trade_date=trade_date,
                records=rot_records,
                allow_revision=allow_revision,
            )

    overlap_pg = {
        "clusters_inserted": 0,
        "clusters_updated": 0,
        "clusters_skipped": 0,
        "board_facts_inserted": 0,
        "board_facts_updated": 0,
        "board_facts_skipped": 0,
    }
    overlap_clusters_count = 0
    if "R03_SECTOR_OVERLAP" in active_modules:
        priority_rows = [r["priority"] for r in native_rows]
        overlap = compute_sector_overlap(
            boards=native_rows,
            priority_rows=priority_rows,
            previous_clusters=previous_clusters,
        )
        overlap_clusters_count = len(overlap["clusters"])
        overlap_pg = write_r03_overlap_results(
            config,
            trade_date=trade_date,
            overlap=overlap,
            native_rows=native_rows,
            allow_revision=allow_revision,
        )

    loo_target_list = list(loo_targets or ())
    expected_loo_rows = (
        len(
            {
                (str(t["entity_id"]), str(t.get("board_kind", "CONCEPT")))
                for t in loo_target_list
            }
        )
        if "R03_SECTOR_LOO" in active_modules
        else 0
    )
    loo_written = 0
    if "R03_SECTOR_LOO" in active_modules:
        kind_membership_known_map: dict[str, bool] = {}
        for bk in ("INDUSTRY", "CONCEPT"):
            scoped_t = [b for b in boards_t if str(b["board_kind"]) == bk]
            if not scoped_t or not all(
                bool(b.get("membership_complete", True)) for b in scoped_t
            ):
                kind_membership_known_map[bk] = False
                continue
            ok_t1 = True
            if boards_t1:
                scoped_t1 = [
                    b for b in boards_t1.values() if str(b["board_kind"]) == bk
                ]
                ok_t1 = bool(scoped_t1) and all(
                    bool(b.get("membership_complete", True)) for b in scoped_t1
                )
            elif prev_trade_date is not None or previous_session_missing:
                ok_t1 = False
            ok_t3 = True
            if boards_t3:
                scoped_t3 = [
                    b for b in boards_t3.values() if str(b["board_kind"]) == bk
                ]
                ok_t3 = bool(scoped_t3) and all(
                    bool(b.get("membership_complete", True)) for b in scoped_t3
                )
            elif prev_trade_date is not None or previous_session_missing:
                ok_t3 = False
            kind_membership_known_map[bk] = ok_t1 and ok_t3

        loo_baselines: dict[str, dict[str, Any]] = {}
        for bk in {str(t.get("board_kind", "CONCEPT")) for t in loo_target_list}:
            loo_baselines[bk] = prepare_sector_loo_baseline(
                boards_t=boards_t,
                boards_t1=boards_t1,
                boards_t3=boards_t3,
                board_kind=bk,
            )

        loo_batch = _compute_r03_loo_batch_parallel(
            loo_target_list=loo_target_list,
            loo_baselines=loo_baselines,
            kind_membership_known_map=kind_membership_known_map,
        )
        if loo_batch:
            res = write_r03_loo_day_batch(
                config,
                trade_date=trade_date,
                targets_and_results=loo_batch,
                allow_revision=allow_revision,
            )
            loo_written = res["inserted"] + res["updated"]

    expected_keys = {
        "R03_SECTOR_NATIVE": (
            {(str(b["board_kind"]), str(b["board_id"])) for b in boards_t}
            if "R03_SECTOR_NATIVE" in active_modules
            else set()
        ),
        "R03_SECTOR_ROTATION": (
            {(str(rec["board_kind"]), str(rec["board_id"])) for rec in rot_records}
            if "R03_SECTOR_ROTATION" in active_modules
            else set()
        ),
        "R03_SECTOR_OVERLAP": (
            {(str(c["board_kind"]), str(c["cluster_id"])) for c in overlap["clusters"]}
            if "R03_SECTOR_OVERLAP" in active_modules
            else set()
        ),
        "R03_SECTOR_LOO": (
            {
                (str(t["entity_id"]), str(t.get("board_kind", "CONCEPT")))
                for t in loo_target_list
            }
            if "R03_SECTOR_LOO" in active_modules
            else set()
        ),
    }

    expected_sub_keys: dict[str, dict[str, set[tuple[str, ...]]]] = {}
    if "R03_SECTOR_OVERLAP" in active_modules:
        ov_unique = overlap.get("unique_shares") or {}
        ov_cluster_boards = {
            (str(c["board_kind"]), str(mb))
            for c in overlap.get("clusters", ())
            for mb in c.get("member_board_ids", ())
        }
        expected_sub_keys["R03_SECTOR_OVERLAP"] = {
            "board_facts": {
                (str(nr["board_kind"]), str(nr["board_id"]))
                for nr in native_rows
                if (str(nr["board_kind"]), str(nr["board_id"])) in ov_unique
                or str(nr["board_id"]) in ov_unique
                or (str(nr["board_kind"]), str(nr["board_id"])) in ov_cluster_boards
            },
            "pair_facts": {
                (str(pf["board_kind"]), str(pf["board_id_a"]), str(pf["board_id_b"]))
                for pf in overlap.get("pairs", ())
            },
        }
    if "R03_SECTOR_LOO" in active_modules:
        expected_sub_keys["R03_SECTOR_LOO"] = {
            "candidates": {
                (str(res["target_entity_id"]), str(bk), str(cand["board_id"]))
                for bk, res in loo_batch
                for cand in res.get("loo_boards", ())
            }
        }

    return {
        "trade_date": trade_date.isoformat(),
        "prev_trade_date": prev_trade_date,
        "native_count": len(native_rows),
        "native_pg": native_pg,
        "rotation_pg": rotation_pg,
        "overlap_clusters_count": overlap_clusters_count,
        "overlap_pg": overlap_pg,
        "loo_written": loo_written,
        "expected_keys": expected_keys,
        "expected_sub_keys": expected_sub_keys,
        "expected_rows": {
            "R03_SECTOR_NATIVE": len(boards_t)
            if "R03_SECTOR_NATIVE" in active_modules
            else 0,
            "R03_SECTOR_ROTATION": expected_rotation_rows
            if "R03_SECTOR_ROTATION" in active_modules
            else 0,
            "R03_SECTOR_OVERLAP": overlap_clusters_count
            if "R03_SECTOR_OVERLAP" in active_modules
            else 0,
            "R03_SECTOR_LOO": expected_loo_rows,
        },
    }


def _load_qfq_ret1_from_raw(
    cur: Any,
    *,
    session: date,
    prev_session: date | None,
    symbols: Sequence[str],
) -> dict[str, Fraction | None]:
    """当 Profile 缺失时，直接从现役 source_raw_daily 的合法 QFQ 收盘价计算相邻官方会话 ret1。"""
    from stock_a.research.d0_price_facts import qfq_pair_economically_comparable

    if prev_session is None or not symbols:
        return {}
    sym_list = sorted(set(symbols))
    cur.execute(
        """
        SELECT source_symbol, session_date, bar_status, qfq_bar_status,
               qfq_open, qfq_high, qfq_low, qfq_close, qfq_price_quality,
               raw_tradestatus_value, raw_tradestatus_quality,
               qfq_source_capture_id,
               raw_close, raw_close_quality,
               raw_preclose, raw_preclose_quality,
               qfq_preclose, qfq_preclose_quality
        FROM stock.source_raw_daily
        WHERE session_date=ANY(%s) AND source_symbol=ANY(%s)
        """,
        ([prev_session, session], sym_list),
    )
    by_sym_day: dict[tuple[str, date], tuple[Any, ...]] = {}
    for row in cur.fetchall():
        by_sym_day[(str(row[0]), row[1])] = row[2:]

    def _endpoint_valid_close(rec: tuple[Any, ...] | None) -> Fraction | None:
        if rec is None:
            return None
        bs, q_bs, q_o, q_h, q_l, q_c, q_pq, r_ts, r_ts_q = rec[:9]
        if (
            bs == "TARGET_PRESENT"
            and q_bs == "TARGET_PRESENT"
            and r_ts_q == "OBSERVED"
            and str(r_ts) == "1"
            and q_pq == "OBSERVED"
            and _is_valid_ohlc(q_o, q_h, q_l, q_c)
        ):
            return Fraction(str(q_c))
        return None

    def _to_qfq_basis_row(rec: tuple[Any, ...]) -> dict[str, Any]:
        return {
            "qfq_source_capture_id": rec[9],
            "qfq_close": rec[5],
            "qfq_close_quality": rec[6],
            "raw_close": rec[10],
            "raw_close_quality": rec[11],
            "raw_preclose": rec[12],
            "raw_preclose_quality": rec[13],
            "qfq_preclose": rec[14],
            "qfq_preclose_quality": rec[15],
        }

    out: dict[str, Fraction | None] = {}
    for sym in sym_list:
        current = by_sym_day.get((sym, session))
        previous = by_sym_day.get((sym, prev_session))
        c_val = _endpoint_valid_close(current)
        p_val = _endpoint_valid_close(previous)
        if (
            current is not None
            and previous is not None
            and c_val is not None
            and p_val is not None
            and p_val > 0
            and (
                (current[9] is not None and current[9] == previous[9])
                or qfq_pair_economically_comparable(
                    _to_qfq_basis_row(previous), _to_qfq_basis_row(current)
                )
            )
        ):
            out[sym] = (c_val - p_val) / p_val
        else:
            out[sym] = None
    return out


def produce_formal_market_breadth_for_session(
    config: Mapping[str, Any],
    *,
    target_session: date,
    t3_session: date | None,
    source_capture_id: int,
    source_capture_id_t3: int | None = None,
    prev_session_t: date | None = None,
    prev_session_t3: date | None = None,
    universe_capture_id: int | None = None,
    universe_capture_id_t3: int | None = None,
    allow_revision: bool = False,
) -> dict[str, Any]:
    """独立生产并幂等持久化 R03 正式市场宽度（不依赖板块研究模块；缺 Profile 时复用合法 QFQ ret1，缺端点时诚实保存 UNKNOWN）。"""
    eff_u_cap_t3 = (
        universe_capture_id_t3
        if universe_capture_id_t3 is not None
        else universe_capture_id
    )
    with source_raw._transaction(config, write=False, statement_timeout_ms=30000) as (
        _conn,
        cur,
        _,
    ):
        u_ready_t, u_syms_t = _resolve_session_universe_members(
            cur,
            config=config,
            session=target_session,
            universe_capture_id=universe_capture_id,
        )
        if t3_session is None:
            res = {
                "status": "UNKNOWN",
                "reason": "MISSING_T3_SESSION",
                "n_t": len(u_syms_t),
                "n_t3": 0,
                "n_common": 0,
                "n_eligible": 0,
                "unknown_count": 0,
                "exact": None,
                "breadth_value": None,
            }
        else:
            u_ready_t3, u_syms_t3 = _resolve_session_universe_members(
                cur,
                config=config,
                session=t3_session,
                universe_capture_id=eff_u_cap_t3,
            )
            if not u_ready_t or not u_ready_t3:
                res = {
                    "status": "UNKNOWN",
                    "reason": "MISSING_UNIVERSE_ENDPOINT",
                    "n_t": len(u_syms_t),
                    "n_t3": len(u_syms_t3),
                    "n_common": 0,
                    "n_eligible": 0,
                    "unknown_count": 0,
                    "exact": None,
                    "breadth_value": None,
                }
            else:
                sym_list = sorted(u_syms_t | u_syms_t3)
                obs_t = _load_endpoint_observations(
                    cur,
                    session=target_session,
                    symbols=sym_list,
                )
                obs_t3 = _load_endpoint_observations(
                    cur,
                    session=t3_session,
                    symbols=sym_list,
                )
                ret1_t = _load_qfq_ret1_from_raw(
                    cur,
                    session=target_session,
                    prev_session=prev_session_t,
                    symbols=sorted(u_syms_t),
                )
                ret1_t3 = _load_qfq_ret1_from_raw(
                    cur,
                    session=t3_session,
                    prev_session=prev_session_t3,
                    symbols=sorted(u_syms_t3),
                )
                res = compute_formal_market_breadth_from_universes(
                    universe_t=ret1_t,
                    universe_t3=ret1_t3,
                )
    pg_res = write_r03_formal_market_breadth(
        config,
        trade_date=target_session,
        result=res,
        allow_revision=allow_revision,
    )
    return {**res, "pg_result": pg_res}


def _resolve_rotation_basket_coordinate_alignment(
    cur: Any,
    *,
    basket: FrozenRotationBasket,
    target_session: date,
    official_sessions: Sequence[date],
) -> tuple[FrozenRotationBasket, frozenset[str]]:
    """核验冻结篮子成员自 [t0-1, target_session] 的经济坐标对齐状态（绝不改写原冻结篮子表）。

    返回 (eval_basket, incomparable_price_members)：
    1) 未换基同坐标：PG 中 t0-1 / t0 合法 QFQ 实际收盘价在容差内匹配原冻结 (b_price, p_price)
       且 [t0-1, target_session] 全程满足 qfq_series_comparable_without_rebase -> 沿用原冻结价；
    2) 合法供应方除权换基：PG 中 t0-1 / t0 行均由 BAOSTOCK_EX_DIVIDEND_QFQ_REBASE_R1 捕获提供
       且 [t0-1, target_session] 全程满足 qfq_series_economically_comparable -> 仅在内存中以供应方
       同新坐标 (pg_b, pg_p) 评估收益与留存，原冻结表成员、固定权重与冻结基准价一字不改；
    3) 缺合法经济坐标证明：纳入 incomparable_price_members，由 evaluate_basket_metrics 将相应价格比较
       诚实标为 UNKNOWN，不拿旧冻结价除新价制造错误 FAILED/OUT。
    """
    from dataclasses import replace as _dc_replace

    from stock_a.research.d0_price_facts import (
        BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE,
        qfq_series_comparable_without_rebase,
        qfq_series_economically_comparable,
    )

    t0_day = date.fromisoformat(basket.t0_session)
    if t0_day not in official_sessions or target_session < t0_day:
        return basket, frozenset(basket.members)
    t0_idx = official_sessions.index(t0_day)
    if t0_idx <= 0:
        return basket, frozenset(basket.members)
    t0_minus_1_day = official_sessions[t0_idx - 1]
    window_sessions = tuple(
        d for d in official_sessions if t0_minus_1_day <= d <= target_session
    )
    if (
        not window_sessions
        or window_sessions[0] != t0_minus_1_day
        or window_sessions[-1] != target_session
    ):
        return basket, frozenset(basket.members)

    cur.execute(
        """
        SELECT r.source_symbol, r.session_date, r.qfq_source_capture_id,
               r.bar_status, r.qfq_bar_status, r.qfq_price_quality,
               r.qfq_close, r.qfq_close_quality,
               r.raw_close, r.raw_close_quality, r.price_quality,
               r.raw_preclose, r.raw_preclose_quality,
               r.qfq_preclose, r.qfq_preclose_quality,
               r.raw_tradestatus_value, r.raw_tradestatus_quality,
               r.qfq_tradestatus_value, r.qfq_tradestatus_quality,
               r.qfq_response_session_date, r.qfq_response_source_code,
               r.qfq_adjustflag,
               sc.parser_contract, sc.unit_contract_version
        FROM stock.source_raw_daily r
        LEFT JOIN stock.source_captures sc ON sc.capture_id = r.qfq_source_capture_id
        WHERE r.session_date BETWEEN %s AND %s
          AND r.source_symbol = ANY(%s::text[])
        ORDER BY r.source_symbol, r.session_date
        """,
        (t0_minus_1_day, target_session, sorted(basket.members)),
    )
    rows_by_sym: dict[str, dict[date, dict[str, Any]]] = {}
    for row in cur.fetchall():
        sym = str(row[0])
        sess = row[1]
        rows_by_sym.setdefault(sym, {})[sess] = {
            "source_symbol": sym,
            "session_date": sess,
            "qfq_source_capture_id": row[2],
            "bar_status": row[3],
            "qfq_bar_status": row[4],
            "qfq_price_quality": row[5],
            "qfq_close": row[6],
            "qfq_close_quality": row[7] or row[5],
            "raw_close": row[8],
            "raw_close_quality": row[9],
            "price_quality": row[10],
            "raw_preclose": row[11],
            "raw_preclose_quality": row[12],
            "qfq_preclose": row[13],
            "qfq_preclose_quality": row[14],
            "raw_tradestatus_value": row[15],
            "raw_tradestatus_quality": row[16],
            "qfq_tradestatus_value": row[17],
            "qfq_tradestatus_quality": row[18],
            "qfq_response_session_date": row[19],
            "qfq_response_source_code": row[20],
            "qfq_adjustflag": row[21],
            "parser_contract": row[22],
            "unit_contract_version": row[23],
        }

    eval_b_prices = dict(basket.b_prices)
    eval_p_prices = dict(basket.p_prices)
    incomparable_members: set[str] = set()
    any_rebased = False

    def _valid_actual_qfq_close(rec: Mapping[str, Any] | None) -> Fraction | None:
        if not isinstance(rec, Mapping):
            return None
        if (
            rec.get("bar_status") != "TARGET_PRESENT"
            or rec.get("qfq_bar_status") != "TARGET_PRESENT"
            or rec.get("qfq_price_quality") != "OBSERVED"
            or rec.get("raw_tradestatus_quality") != "OBSERVED"
            or str(rec.get("raw_tradestatus_value")) != "1"
            or rec.get("qfq_close") is None
        ):
            return None
        val = Fraction(str(rec["qfq_close"]))
        return val if val > 0 else None

    for eid in basket.members:
        sym_rows = rows_by_sym.get(eid)
        if not sym_rows:
            incomparable_members.add(eid)
            continue
        rec_b = sym_rows.get(t0_minus_1_day)
        rec_p = sym_rows.get(t0_day)
        pg_b = _valid_actual_qfq_close(rec_b)
        pg_p = _valid_actual_qfq_close(rec_p)
        if pg_b is None or pg_p is None or rec_b is None or rec_p is None:
            incomparable_members.add(eid)
            continue
        frozen_b = basket.b_prices[eid]
        frozen_p = basket.p_prices[eid]
        # 优先识别已证供应方除权换基，防止旧/新价格差 <= 0.005 元时误沿用旧冻结价
        is_supplier_rebased = (
            rec_b.get("parser_contract") == "BAOSTOCK_EX_DIVIDEND_QFQ_REBASE_R1"
            and bool(rec_b.get("unit_contract_version"))
            and rec_p.get("parser_contract") == "BAOSTOCK_EX_DIVIDEND_QFQ_REBASE_R1"
            and bool(rec_p.get("unit_contract_version"))
            and qfq_series_economically_comparable(
                sym_rows,
                t0_minus_1_day,
                target_session,
                official_sessions=window_sessions,
            )
        )
        if is_supplier_rebased:
            eval_b_prices[eid] = pg_b
            eval_p_prices[eid] = pg_p
            any_rebased = True
            continue
        matches_frozen = (
            abs(pg_b - frozen_b) <= BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE
            and abs(pg_p - frozen_p) <= BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE
        )
        if matches_frozen and qfq_series_comparable_without_rebase(
            sym_rows,
            t0_minus_1_day,
            target_session,
            official_sessions=window_sessions,
        ):
            continue
        incomparable_members.add(eid)

    if any_rebased:
        eval_basket = _dc_replace(
            basket,
            b_prices=eval_b_prices,
            p_prices=eval_p_prices,
        )
    else:
        eval_basket = basket
    return eval_basket, frozenset(incomparable_members)


def _read_existing_birth_rotation_baskets_in_cursor(
    cur: Any,
    *,
    trade_date: date,
    official_sessions: Sequence[date],
) -> dict[tuple[str, str], dict[str, Any]]:
    """批量只读查询当日已受保护保留的冻结 Rotation Episode 与固定篮子成员（G03）。"""
    cur.execute(
        """SELECT id, episode_key, board_kind, board_id, parent_episode_id,
                  frozen_member_count, s0_known, u0_known, h0_known, left_censored
           FROM stock.r03_sector_rotation_episodes
           WHERE t0_session=%s
           ORDER BY id""",
        (trade_date,),
    )
    ep_rows = cur.fetchall()
    if not ep_rows:
        return {}
    ep_ids = [int(r[0]) for r in ep_rows]
    cur.execute(
        """SELECT episode_id, entity_id, weight, b_price, p_price, in_s0, in_u0, in_h0
           FROM stock.r03_sector_rotation_basket_members
           WHERE episode_id = ANY(%s::bigint[])
           ORDER BY episode_id, entity_id""",
        (ep_ids,),
    )
    members_by_ep: dict[int, list[tuple[Any, ...]]] = {}
    for mr in cur.fetchall():
        members_by_ep.setdefault(int(mr[0]), []).append(mr)

    out: dict[tuple[str, str], dict[str, Any]] = {}
    for row in ep_rows:
        ep_id = int(row[0])
        ep_key = str(row[1])
        bk = str(row[2])
        bid = str(row[3])
        parent_ep_id = int(row[4]) if row[4] is not None else None
        exp_fc = int(row[5] or 0)
        m_rows = members_by_ep.get(ep_id, [])
        if exp_fc <= 0 or len(m_rows) != exp_fc:
            continue
        exact_eq_weight = Fraction(1, exp_fc)
        if any(
            abs(Fraction(mr[2]) - exact_eq_weight) > Fraction(1, 10**6) for mr in m_rows
        ):
            continue
        basket = FrozenRotationBasket(
            episode_id=ep_key,
            board_id=bid,
            board_kind=bk,
            t0_session=trade_date.isoformat(),
            members=tuple(str(mr[1]) for mr in m_rows),
            weights={str(mr[1]): exact_eq_weight for mr in m_rows},
            b_prices={str(mr[1]): Fraction(mr[3]) for mr in m_rows},
            p_prices={str(mr[1]): Fraction(mr[4]) for mr in m_rows},
            s0_seed=frozenset(str(mr[1]) for mr in m_rows if mr[5]),
            u0_up=frozenset(str(mr[1]) for mr in m_rows if mr[6]),
            h0_strong=frozenset(str(mr[1]) for mr in m_rows if mr[7]),
            s0_known=bool(row[6]),
            u0_known=bool(row[7]),
            h0_known=bool(row[8]),
            left_censored=bool(row[9]),
        )
        eval_basket, incomp_members = _resolve_rotation_basket_coordinate_alignment(
            cur,
            basket=basket,
            target_session=trade_date,
            official_sessions=official_sessions,
        )
        out[(bk, bid)] = {
            "episode_pg_id": ep_id,
            "parent_episode_id": parent_ep_id,
            "basket": basket,
            "eval_basket": eval_basket,
            "incomparable_price_members": incomp_members,
        }
    return out


def run_r03_formal_sector_for_session(
    config: Mapping[str, Any],
    *,
    target_session: date,
    t1_session: date | None,
    t3_session: date | None,
    source_capture_id: int,
    snapshot_ids: Mapping[str, int],
    snapshot_ids_by_session: Mapping[str, Mapping[str, int] | None] | None = None,
    source_capture_id_t1: int | None = None,
    source_capture_id_t3: int | None = None,
    universe_capture_id: int | None = None,
    universe_capture_id_t1: int | None = None,
    universe_capture_id_t3: int | None = None,
    strict_endpoints: bool = False,
    modules: set[str] | None = None,
    allow_revision: bool = False,
) -> dict[str, Any]:
    """正常业务入口：从 PG 读取组装全部上游三端独立输入并恢复前态后执行 R03 正式生产。"""
    active_mods = modules or {
        "R03_SECTOR_NATIVE",
        "R03_SECTOR_ROTATION",
        "R03_SECTOR_OVERLAP",
        "R03_SECTOR_LOO",
    }
    rot_recovery = (
        read_r03_rotation_recovery_states(
            config,
            previous_trade_date=t1_session,
        )
        if t1_session is not None
        else {}
    )
    existing_birth_baskets: dict[tuple[str, str], dict[str, Any]] = {}
    if rot_recovery or "R03_SECTOR_ROTATION" in active_mods:
        from stock_a.application.data_jobs import _load_official_sessions

        _cal_id_rot, _cal_rev_rot, official_rot_sessions = _load_official_sessions(
            target_session
        )
        with source_raw._transaction(
            config, write=False, statement_timeout_ms=10000
        ) as (
            _conn,
            _cur_chk,
            _,
        ):
            for _bk_k, _rec in rot_recovery.items():
                _bask = _rec.get("basket")
                if _bask is None:
                    continue
                _eval_bask, _incomp_members = (
                    _resolve_rotation_basket_coordinate_alignment(
                        _cur_chk,
                        basket=_bask,
                        target_session=target_session,
                        official_sessions=official_rot_sessions,
                    )
                )
                _rec["eval_basket"] = _eval_bask
                _rec["incomparable_price_members"] = _incomp_members
                _rec["origin_coordinate_comparable"] = True
            if "R03_SECTOR_ROTATION" in active_mods:
                existing_birth_baskets = (
                    _read_existing_birth_rotation_baskets_in_cursor(
                        _cur_chk,
                        trade_date=target_session,
                        official_sessions=official_rot_sessions,
                    )
                )

    extra_entities_by_board: dict[tuple[str, str], tuple[str, ...]] = {}
    for _bk_k, _rec in rot_recovery.items():
        if _rec.get("basket") is not None:
            extra_entities_by_board[_bk_k] = tuple(_rec["basket"].members)
    for _bk_k, _rec in existing_birth_baskets.items():
        if _rec.get("basket") is not None:
            prev_m = extra_entities_by_board.get(_bk_k, ())
            extra_entities_by_board[_bk_k] = tuple(
                dict.fromkeys((*prev_m, *_rec["basket"].members))
            )
    active_frozen_entities = sorted(
        {eid for members in extra_entities_by_board.values() for eid in members}
    )
    assembled = assemble_r03_session_inputs(
        config,
        target_session=target_session,
        t1_session=t1_session,
        t3_session=t3_session,
        source_capture_id=source_capture_id,
        snapshot_ids=snapshot_ids,
        snapshot_ids_by_session=snapshot_ids_by_session,
        source_capture_id_t1=source_capture_id_t1,
        source_capture_id_t3=source_capture_id_t3,
        universe_capture_id=universe_capture_id,
        universe_capture_id_t1=universe_capture_id_t1,
        universe_capture_id_t3=universe_capture_id_t3,
        strict_endpoints=strict_endpoints,
        extra_research_entities=active_frozen_entities,
        extra_entities_by_board=extra_entities_by_board,
    )
    if "R03_SECTOR_LOO" in active_mods and not assembled.get("universe_ready_t", False):
        raise R03FormalSectorPgError(
            "R03_UNIVERSE_MISSING",
            f"交易日 {target_session} 缺少权威日期有效 Research Universe，禁止将 LOO 空结果标记为已完成。",
        )
    if t1_session is None:
        prev_states = {}
        native_previous_session_missing = False
        native_prev_trade_date: date | None = None
        native_session_gap: int | None = None
    else:
        prev_meta = read_r03_previous_lifecycle_states(
            config,
            previous_trade_date=t1_session,
            return_metadata=True,
        )
        prev_states = prev_meta["items"]
        native_previous_session_missing = bool(prev_meta["previous_session_missing"])
        native_prev_trade_date = prev_meta.get("previous_trade_date")
        native_session_gap = (
            _compute_session_gap(native_prev_trade_date, target_session)
            if native_prev_trade_date is not None
            else None
        )
    prev_clusters_res = (
        read_r03_overlap_day(
            config,
            trade_date=t1_session,
        )
        if t1_session is not None
        else {"status": "NOT_COMPUTED", "clusters": []}
    )

    day_res = run_r03_formal_sector_day(
        config,
        trade_date=target_session,
        boards_t=assembled["boards_t"],
        boards_t1=assembled["boards_t1"],
        boards_t3=assembled["boards_t3"],
        previous_states=prev_states,
        previous_clusters=prev_clusters_res.get("clusters", []),
        rotation_recovery=rot_recovery,
        loo_targets=assembled["loo_targets"],
        modules=modules,
        allow_revision=allow_revision,
        coordinate_comparable_t1=bool(assembled.get("qfq_comparable_t1", True)),
        coordinate_comparable_t1_by_board=assembled.get("qfq_comparable_t1_by_board"),
        previous_session_missing=native_previous_session_missing,
        prev_trade_date=native_prev_trade_date,
        session_gap=native_session_gap,
        existing_birth_baskets=existing_birth_baskets,
    )
    day_res["formal_market_breadth"] = None
    day_res["prev_trade_date"] = native_prev_trade_date
    return day_res
