/**
 * 跟踪与验证域数据访问层：
 * - 严格按当前可见标签按需请求，消除旧版首屏 8 并发阻塞
 */

import { requestRead } from "../../core/api.js";
import { appState } from "../../core/state.js";

export async function fetchFormalFocus({
  tradeDate,
  symbol = "",
  offset = 0,
  limit = 50,
  signal = null,
}) {
  return requestRead("/api/product/formal-focus", {
    params: {
      target_session: tradeDate,
      symbol: symbol || undefined,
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
  offset = 0,
  limit = 50,
  signal = null,
}) {
  return requestRead("/api/product/formal-observations", {
    params: {
      t0_session: t0Session || undefined,
      episode_id: episodeId || undefined,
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
  observationId,
  signal = null,
}) {
  return requestRead("/api/product/formal-benchmarks-m5", {
    params: { observation_id: observationId },
    priority: "normal",
    domain: "validation",
    tradeDate: appState.tradeDate,
    signal,
  });
}

export async function fetchFormalStructureEvents({
  observationId,
  signal = null,
}) {
  return requestRead("/api/product/formal-structure-events", {
    params: { observation_id: observationId },
    priority: "normal",
    domain: "validation",
    tradeDate: appState.tradeDate,
    signal,
  });
}

export async function fetchExplorationSegments({
  tradeDate,
  offset = 0,
  limit = 30,
  signal = null,
}) {
  return requestRead("/api/product/source-observation-segments", {
    params: {
      as_of: tradeDate,
      research_cutoff: appState.researchCutoff || tradeDate,
      source_capture_id: appState.qfqCaptureId || undefined,
      rule: "ALL",
      status: "ALL",
      event: "ALL",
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
