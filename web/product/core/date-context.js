/**
 * 全站单一研究日控制器：
 * - 启动时加载合法日期目录，自动选择最新唯一完整 RAW 交易日
 * - 切换日期时递增 dateGeneration、取消旧日期在途请求、按需加载轻量上下文
 */

import { requestRead } from "./api.js";
import { appState, emit } from "./state.js";

let activeContextController = null;

function pickEntryForDate(dateStr) {
  return appState.versions.find((v) => v?.session_date === dateStr) || null;
}

function findPreviousSession(dateStr) {
  const idx = appState.availableDates.indexOf(dateStr);
  if (idx > 0) return appState.availableDates[idx - 1];
  return null;
}

/**
 * 加载全部可用官方会话目录（单次轻量请求，不再循环翻页拖慢首屏）。
 */
export async function loadDateCatalog({ force = false, signal = null } = {}) {
  const versions = [];
  let offset = 0;
  let serverCutoff = null;
  let serverD1History = null;
  for (let page = 0; page < 10; page += 1) {
    const data = await requestRead("/api/preview/catalog", {
      params: { offset, limit: 100 },
      priority: "high",
      cache: !force,
      domain: "catalog",
      signal,
    });
    if (data?.research_cutoff) {
      serverCutoff = data.research_cutoff;
    }
    if (Number.isInteger(data?.d1_history_session_count)) {
      serverD1History = data.d1_history_session_count;
    }
    const batch = Array.isArray(data?.versions) ? data.versions : [];
    versions.push(...batch);
    if (
      data?.next_offset === undefined ||
      data?.next_offset === null ||
      batch.length === 0
    ) {
      break;
    }
    offset = Number(data.next_offset);
  }
  versions.sort((a, b) =>
    String(a.session_date || "").localeCompare(String(b.session_date || "")),
  );
  appState.versions = versions;
  appState.availableDates = versions.map((v) => v.session_date).filter(Boolean);
  appState.catalogLoaded = true;

  // 默认选择最新完整唯一 RAW 交易日
  const completeRaw = versions.filter(
    (v) => v.raw_coverage_status === "COMPLETE" && v.raw_source_capture_id,
  );
  const latestEntry =
    completeRaw[completeRaw.length - 1] ||
    versions[versions.length - 1] ||
    null;
  if (serverCutoff) {
    appState.researchCutoff = serverCutoff;
  } else if (latestEntry && !appState.researchCutoff) {
    appState.researchCutoff = latestEntry.session_date;
  }
  if (serverD1History) {
    appState.d1HistorySessionCount = serverD1History;
  }
  emit("catalog-loaded", {
    versions,
    latestDate: latestEntry?.session_date || null,
  });
  return latestEntry?.session_date || null;
}

/**
 * 切换全站研究日期（带世代号与请求取消）。
 * 默认直接复用已验证的目录元数据立即就绪，不再在首页与常规切日路径阻塞/争抢请求
 * 昂贵的 /api/preview/sector-change-context；如需完整上下文，可显式传入 loadContext=true
 * 或按需调用 loadDateContext()。
 */
export async function selectTradeDate(
  targetDate,
  { force = false, loadContext = false } = {},
) {
  if (!targetDate) return null;
  const entry = pickEntryForDate(targetDate);
  if (!entry) return null;

  if (activeContextController) {
    activeContextController.abort();
    activeContextController = null;
  }

  appState.dateGeneration += 1;
  const generation = appState.dateGeneration;

  appState.tradeDate = targetDate;
  appState.previousDate = findPreviousSession(targetDate);
  appState.rawCaptureId =
    entry.raw_source_capture_id ?? entry.source_capture_id ?? null;
  appState.qfqCaptureId = entry.qfq_source_capture_id ?? null;
  appState.qfqCoverageStatus = entry.qfq_coverage_status || "UNKNOWN";
  appState.industrySnapshotId = null;
  appState.conceptSnapshotId = null;

  // 立即通知 UI 更新日期与清除旧日期数值
  emit("date-changing", {
    tradeDate: targetDate,
    generation,
    entry,
  });

  if (!loadContext) {
    emit("date-ready", {
      tradeDate: targetDate,
      generation,
      context: null,
      entry,
    });
    return null;
  }

  return loadDateContext(targetDate, { force, generation, entry });
}

/**
 * 按需加载单日板块快照绑定上下文（带世代号与请求取消）。
 */
export async function loadDateContext(
  targetDate = appState.tradeDate,
  { force = false, generation = appState.dateGeneration, entry = null } = {},
) {
  if (!targetDate) return null;
  const resolvedEntry = entry || pickEntryForDate(targetDate);
  if (activeContextController) {
    activeContextController.abort();
  }
  activeContextController = new AbortController();
  const { signal } = activeContextController;

  try {
    const ctx = await requestRead("/api/preview/sector-change-context", {
      params: {
        target_session: targetDate,
        price_coordinate: "FORWARD_ADJUSTED",
      },
      priority: "high",
      cache: !force,
      domain: "context",
      tradeDate: targetDate,
      signal,
    });
    if (generation !== appState.dateGeneration) return null;

    if (ctx?.research_cutoff) {
      appState.researchCutoff = ctx.research_cutoff;
    }
    if (ctx?.previous_session) {
      appState.previousDate = ctx.previous_session;
    }
    if (ctx?.qfq_source_capture_id) {
      appState.qfqCaptureId = ctx.qfq_source_capture_id;
    }
    if (ctx?.qfq_coverage_status) {
      appState.qfqCoverageStatus = ctx.qfq_coverage_status;
    }
    if (ctx?.industry_snapshot_id) {
      appState.industrySnapshotId = ctx.industry_snapshot_id;
    } else if (
      Array.isArray(ctx?.industry_snapshots) &&
      ctx.industry_snapshots.length > 0
    ) {
      appState.industrySnapshotId =
        ctx.industry_snapshots[0].snapshot_id ?? null;
    }
    if (ctx?.concept_snapshot_id) {
      appState.conceptSnapshotId = ctx.concept_snapshot_id;
    } else if (
      Array.isArray(ctx?.concept_snapshots) &&
      ctx.concept_snapshots.length > 0
    ) {
      appState.conceptSnapshotId = ctx.concept_snapshots[0].snapshot_id ?? null;
    }
    if (Number.isInteger(ctx?.d1_history_session_count)) {
      appState.d1HistorySessionCount = ctx.d1_history_session_count;
    }
    if (Number.isInteger(ctx?.stock_history_session_count)) {
      appState.stockHistorySessionCount = ctx.stock_history_session_count;
    }
    emit("date-ready", {
      tradeDate: targetDate,
      generation,
      context: ctx,
      entry: resolvedEntry,
    });
    return ctx;
  } catch (err) {
    if (err?.name === "AbortError") return null;
    if (generation !== appState.dateGeneration) return null;
    emit("date-ready", {
      tradeDate: targetDate,
      generation,
      context: null,
      entry: resolvedEntry,
      error: err,
    });
    return null;
  }
}

export function stepTradeDate(delta) {
  const idx = appState.availableDates.indexOf(appState.tradeDate);
  if (idx < 0) return;
  const nextIdx = idx + delta;
  if (nextIdx >= 0 && nextIdx < appState.availableDates.length) {
    selectTradeDate(appState.availableDates[nextIdx]);
  }
}

export function jumpLatestTradeDate() {
  if (appState.availableDates.length === 0) return;
  const latest = appState.availableDates[appState.availableDates.length - 1];
  if (latest && latest !== appState.tradeDate) {
    selectTradeDate(latest);
  }
}
