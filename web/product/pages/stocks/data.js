/**
 * 个股研究数据访问层（只读 PG Reader 封装，不混合不同价格坐标）。
 */

import { requestRead } from "../../core/api.js";
import { appState } from "../../core/state.js";

export function fetchStockFundamental({ tradeDate, symbol, view, signal }) {
  return requestRead("/api/product/fundamental/stock", {
    params: { symbol, as_of: tradeDate, view },
    priority: "normal",
    domain: "stocks",
    tradeDate,
    cache: false,
    signal,
  });
}

/**
 * 读取全市场正式 Priority 排序与当日研究列表（服务端分页）。
 */
export async function fetchStockRanking({
  tradeDate,
  page = 1,
  pageSize = 50,
  priorityStatus = "RANKABLE",
  scenario = "",
  riskLevel = "",
  q = "",
  sortBy = "rps20",
  sortDir = "desc",
  structureType = "",
  materialChangeReason = "",
  signal = null,
}) {
  const useFastRanking = !structureType && !materialChangeReason;
  return requestRead("/api/product/research-day", {
    params: {
      target_session: tradeDate,
      d1_history_session_count: appState.d1HistorySessionCount || 40,
      ranking_only: useFastRanking ? 1 : undefined,
      offset: (page - 1) * pageSize,
      limit: Math.min(pageSize, 50),
      priority_page: page,
      priority_page_size: pageSize,
      priority_status: priorityStatus || undefined,
      scenario: scenario || undefined,
      risk_level: riskLevel || undefined,
      q: q ? q.trim() : undefined,
      sort_by: sortBy || undefined,
      sort_dir: sortDir || undefined,
      structure_type: structureType || undefined,
      material_change_reason: materialChangeReason || undefined,
    },
    priority: "high",
    domain: "stocks",
    tradeDate,
    signal,
  });
}

/**
 * 读取当日真实变化个股列表（独立去重、服务端分页、变化范围与强度排序筛选，不以静态排名补满）。
 */
export async function fetchStockChanges({
  tradeDate,
  page = 1,
  pageSize = 50,
  changeScope = "OBSERVABLE",
  priorityStatus = "RANKABLE",
  scenario = "",
  riskLevel = "",
  q = "",
  sortBy = "rps20",
  sortDir = "desc",
  signal = null,
}) {
  return requestRead("/api/product/research-day", {
    params: {
      target_session: tradeDate,
      d1_history_session_count: appState.d1HistorySessionCount || 40,
      changes_only: 1,
      change_scope: changeScope || "OBSERVABLE",
      offset: (page - 1) * pageSize,
      limit: Math.min(pageSize, 50),
      priority_status: priorityStatus || undefined,
      scenario: scenario || undefined,
      risk_level: riskLevel || undefined,
      q: q ? q.trim() : undefined,
      sort_by: sortBy || undefined,
      sort_dir: sortDir || undefined,
    },
    priority: "high",
    domain: "stocks",
    tradeDate,
    signal,
  });
}

/**
 * 读取单股当日正式研究事实（场景、D1结构、D2、Priority、Risk、Radar、Near-Miss）。
 */
export async function fetchStockResearchDay({
  tradeDate,
  symbol,
  signal = null,
}) {
  return requestRead("/api/product/research-day", {
    params: {
      target_session: tradeDate,
      d1_history_session_count: appState.d1HistorySessionCount || 40,
      symbol,
      limit: 10,
      offset: 0,
    },
    priority: "high",
    domain: "stock-detail",
    tradeDate,
    signal,
  });
}

/**
 * 读取单股日线轨迹（支持 compact 模式裁剪冗余大对象，保持 RAW/QFQ 严格分离）。
 */
export async function fetchStockTimeline({
  tradeDate,
  symbol,
  coordinate = "FORWARD_ADJUSTED",
  sessionCount = 80,
  compact = true,
  signal = null,
}) {
  return requestRead("/api/preview/stock-timeline", {
    method: "POST",
    body: {
      symbol,
      target_session: tradeDate,
      session_count: Math.min(1500, Math.max(1, sessionCount)),
      price_coordinate: coordinate,
      compact,
    },
    priority: "high",
    domain: "stock-chart",
    tradeDate,
    signal,
  });
}

/**
 * 读取单股在当前研究日的正式 Focus 跟踪记录（用于个股详情「历史跟踪」标签）。
 */
export async function fetchStockFocusHistory({
  tradeDate,
  symbol,
  signal = null,
}) {
  return requestRead("/api/product/formal-focus", {
    params: {
      target_session: tradeDate,
      symbol,
      include_exited: "true",
      offset: 0,
      limit: 20,
    },
    priority: "normal",
    domain: "focus",
    tradeDate,
    signal,
  });
}

/**
 * 读取单股周K/月K 闭合与未闭合周期序列（点击周/月标签时才按需加载）。
 */
export async function fetchStockPeriods({
  tradeDate,
  symbol,
  coordinate = "FORWARD_ADJUSTED",
  sessionCount = 1250,
  signal = null,
}) {
  return requestRead("/api/source-symbol/raw-periods", {
    params: {
      symbol,
      target_session: tradeDate,
      price_coordinate: coordinate,
      session_count: Math.min(1500, Math.max(1, sessionCount)),
    },
    priority: "normal",
    domain: "stock-chart",
    tradeDate,
    signal,
  });
}

/**
 * 读取单股真实 LOO 板块支持（行业与概念独立查询，不将普通成员关系冒充算法支持）。
 */
export async function fetchStockLooSupport({
  tradeDate,
  symbol,
  boardKind,
  signal = null,
}) {
  return requestRead("/api/product/r03-sector-loo", {
    params: {
      trade_date: tradeDate,
      target_entity_id: symbol,
      board_kind: boardKind,
    },
    priority: "normal",
    domain: "stock-loo",
    tradeDate,
    signal,
  });
}

/**
 * 读取单股精确身份解析（检查正式研究范围、ST、当日是否有 Bar）。
 */
export async function fetchStockIdentity({ tradeDate, symbol, signal = null }) {
  return requestRead("/api/product/resolve-stock-code", {
    params: {
      target_session: tradeDate,
      query: symbol,
    },
    priority: "high",
    domain: "stock-detail",
    tradeDate,
    signal,
  });
}
