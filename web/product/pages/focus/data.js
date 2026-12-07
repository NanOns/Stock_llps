/**
 * 跟踪与验证域数据访问层：
 * - 严格按当前可见标签按需请求，消除旧版首屏 8 并发阻塞
 */

import { requestRead } from "../../core/api.js";
import { appState } from "../../core/state.js";

export async function fetchFormalFocus({
  tradeDate,
  symbol = "",
  q = "",
  trackingStatus = "",
  scenario = "",
  riskTier = "",
  dedupByStock = true,
  sortBy = "rps20",
  includeExited = false,
  offset = 0,
  limit = 50,
  signal = null,
}) {
  return requestRead("/api/product/formal-focus", {
    params: {
      target_session: tradeDate,
      symbol: symbol || undefined,
      q: q ? q.trim() : undefined,
      tracking_status: trackingStatus || undefined,
      scenario: scenario || undefined,
      risk_tier: riskTier || undefined,
      dedup_by_stock: dedupByStock ? "true" : undefined,
      sort_by: sortBy || undefined,
      include_exited: includeExited ? "true" : undefined,
      offset,
      limit,
    },
    priority: "high",
    domain: "focus",
    tradeDate,
    signal,
  });
}

export async function fetchFormalCohort({ tradeDate, signal = null }) {
  return requestRead("/api/product/formal-cohort", {
    params: { target_session: tradeDate },
    priority: "high",
    domain: "validation",
    tradeDate,
    signal,
  });
}

export async function fetchFormalObservations({
  t0Session = null,
  episodeId = null,
  entityType = null,
  ruleId = null,
  enrollmentKind = null,
  q = "",
  sortBy = "strength",
  offset = 0,
  limit = 50,
  signal = null,
}) {
  return requestRead("/api/product/formal-observations", {
    params: {
      t0_session: t0Session || undefined,
      episode_id: episodeId || undefined,
      entity_type: entityType || undefined,
      rule_id: ruleId || undefined,
      enrollment_kind: enrollmentKind || undefined,
      q: q ? q.trim() : undefined,
      sort_by: sortBy || undefined,
      offset,
      limit,
    },
    priority: "normal",
    domain: "validation",
    tradeDate: t0Session || appState.tradeDate,
    signal,
  });
}

export async function fetchFormalBenchmarksM5({
  t0Session = null,
  observationId,
  signal = null,
}) {
  const session = t0Session || appState.tradeDate;
  return requestRead("/api/product/formal-benchmarks-m5", {
    params: {
      t0_session: session,
      observation_id: observationId,
      as_of_date: appState.tradeDate || undefined,
    },
    priority: "normal",
    domain: "validation",
    tradeDate: session,
    signal,
  });
}

export async function fetchFormalStructureEvents({
  t0Session = null,
  observationId,
  signal = null,
}) {
  const session = t0Session || appState.tradeDate;
  return requestRead("/api/product/formal-structure-events", {
    params: {
      t0_session: session,
      observation_id: observationId,
      as_of_date: appState.tradeDate || undefined,
    },
    priority: "normal",
    domain: "validation",
    tradeDate: session,
    signal,
  });
}

export async function fetchExplorationSegments({
  tradeDate,
  rule = "ALL",
  status = "ACTIVE",
  event = "ALL",
  offset = 0,
  limit = 30,
  signal = null,
}) {
  return requestRead("/api/product/source-observation-segments", {
    params: {
      as_of: tradeDate,
      research_cutoff: appState.researchCutoff || tradeDate,
      source_capture_id: appState.qfqCaptureId || undefined,
      rule: rule || "ALL",
      status: status || "ALL",
      event: event || "ALL",
      include_daily_events: "false",
      include_outcomes: "false",
      offset,
      limit,
    },
    priority: "normal",
    domain: "exploration",
    tradeDate,
    signal,
  });
}

export async function fetchExplorationCohortKeys({ tradeDate, signal = null }) {
  return requestRead("/api/product/cohort-keys", {
    params: {
      target_session: tradeDate,
    },
    priority: "normal",
    domain: "exploration",
    tradeDate,
    signal,
  });
}

export async function fetchExplorationFepBaseline({
  tradeDate,
  rule = "LAUNCH_CONFIRM",
  horizon = "5",
  lane = "ENTRY",
  signal = null,
}) {
  return requestRead("/api/product/fep-baseline", {
    params: {
      target_session: tradeDate,
      rule,
      horizon,
      lane,
    },
    priority: "normal",
    domain: "exploration",
    tradeDate,
    signal,
  });
}
