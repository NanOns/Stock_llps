/**
 * 板块研究数据访问层：
 * - 列表默认传 include_overlap=0，彻底消除 6.46MB 全量重叠边加载
 * - Rotation、PULSE 历史、单板块 Overlap、成员列表均按选中板块按需读取
 */

import { requestRead } from "../../core/api.js";
import { appState } from "../../core/state.js";

export async function fetchSectorDirectory({
  tradeDate,
  boardKind = "",
  search = "",
  sortBy = "",
  sortDir = "desc",
  limit = 50,
  offset = 0,
  signal = null,
}) {
  return requestRead("/api/product/r03-sectors", {
    params: {
      trade_date: tradeDate,
      board_kind: boardKind || undefined,
      search: search || undefined,
      sort_by: sortBy || undefined,
      sort_dir: sortDir || undefined,
      limit,
      offset,
      include_overlap: 0,
    },
    priority: "high",
    domain: "sectors",
    tradeDate,
    signal,
  });
}

export async function fetchSectorRotation({
  tradeDate,
  boardKind,
  boardId,
  signal = null,
}) {
  return requestRead("/api/product/r03-sector-rotation", {
    params: {
      as_of_date: tradeDate,
      board_kind: boardKind,
      board_id: boardId,
    },
    priority: "normal",
    domain: "sector-detail",
    tradeDate,
    signal,
  });
}

export async function fetchSectorPulseHistory({
  tradeDate,
  boardKind,
  boardId,
  signal = null,
}) {
  return requestRead("/api/product/sector-pulse-history", {
    params: {
      target_session: tradeDate,
      research_cutoff: appState.researchCutoff || tradeDate,
      board_kind: boardKind,
      board_native_id: boardId,
    },
    priority: "normal",
    domain: "sector-detail",
    tradeDate,
    signal,
  });
}

export async function fetchSectorMembers({
  tradeDate,
  boardKind,
  boardId,
  limit = 50,
  offset = 0,
  signal = null,
}) {
  return requestRead("/api/product/r03-sectors", {
    params: {
      trade_date: tradeDate,
      board_kind: boardKind,
      board_id: boardId,
      include_members: 1,
      include_overlap: 0,
      limit,
      offset,
    },
    priority: "high",
    domain: "sector-members",
    tradeDate,
    signal,
  });
}

export async function fetchSectorOverlapForBoard({
  tradeDate,
  boardKind,
  boardId,
  signal = null,
}) {
  return requestRead("/api/product/r03-sectors", {
    params: {
      trade_date: tradeDate,
      board_kind: boardKind || undefined,
      board_id: boardId,
      limit: 1,
      offset: 0,
      include_overlap: 1,
    },
    priority: "normal",
    domain: "sector-overlap",
    tradeDate,
    signal,
  });
}
