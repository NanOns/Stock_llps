/**
 * 市场总览数据访问层：首屏仅并发加载必要轻量摘要（≤3 请求，绝不拉取全量 Overlap 或隐藏页数据）。
 */

import { requestRead } from "../../core/api.js";
import { appState } from "../../core/state.js";

export async function fetchMarketSummary({ tradeDate, signal = null }) {
  return requestRead("/api/product/market", {
    params: { target_session: tradeDate },
    priority: "high",
    domain: "market",
    tradeDate,
    signal,
  });
}

export async function fetchOverviewTopSectors({ tradeDate, signal = null }) {
  return requestRead("/api/product/r03-sectors", {
    params: {
      trade_date: tradeDate,
      limit: 15,
      offset: 0,
      include_overlap: 0,
      changes_only: 1,
      sort_by: "dq5",
      sort_dir: "desc",
    },
    priority: "high",
    domain: "sectors",
    tradeDate,
    signal,
  });
}

export async function fetchOverviewTopStocks({ tradeDate, signal = null }) {
  return requestRead("/api/product/research-day", {
    params: {
      target_session: tradeDate,
      d1_history_session_count: appState.d1HistorySessionCount || 75,
      changes_only: 1,
      limit: 30,
      offset: 0,
      priority_page: 1,
      priority_page_size: 30,
    },
    priority: "high",
    domain: "stocks",
    tradeDate,
    signal,
  });
}
