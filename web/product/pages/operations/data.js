/**
 * 数据运营域 API 层：严格区分只读状态检查与写操作 POST。
 */

import { requestRead, requestWrite } from "../../core/api.js";

export async function fetchDataJobCapabilities({ signal = null } = {}) {
  return requestRead("/api/product/data-jobs/capabilities", {
    priority: "normal",
    domain: "operations",
    cache: true,
    ttlMs: 30_000,
    signal,
  });
}

export async function fetchLatestDataJob({
  mode,
  includeProgress = 0,
  signal = null,
}) {
  return requestRead("/api/product/data-jobs/latest", {
    params: {
      mode,
      include_progress: includeProgress,
    },
    priority: "low",
    cache: false,
    signal,
  });
}

export async function fetchDataJobDetail({
  jobId,
  includeProgress = 1,
  signal = null,
}) {
  return requestRead("/api/product/data-jobs", {
    params: {
      id: jobId,
      include_progress: includeProgress,
    },
    priority: "normal",
    cache: false,
    signal,
  });
}

export async function previewDataJobPlan(payload, { signal = null } = {}) {
  return requestWrite("/api/product/data-jobs/plan", {
    body: payload,
    signal,
  });
}

export async function startDataJob(payload, { signal = null } = {}) {
  return requestWrite("/api/product/data-jobs/start", {
    body: payload,
    signal,
  });
}

export async function fetchSourceCacheStatus({ signal = null } = {}) {
  return requestRead("/api/product/data-jobs/source-cache", {
    priority: "normal",
    domain: "operations",
    cache: false,
    signal,
  });
}

export async function reorganizeSourceCache(
  payload = {},
  { signal = null } = {},
) {
  return requestWrite("/api/product/data-jobs/source-cache/reorganize", {
    body: payload,
    signal,
  });
}

export async function pruneSourceCache(payload = {}, { signal = null } = {}) {
  return requestWrite("/api/product/data-jobs/source-cache/prune", {
    body: payload,
    signal,
  });
}

export async function fetchDailyScheduleStatus({ signal = null } = {}) {
  return requestRead("/api/product/data-jobs/daily-schedule", {
    priority: "normal",
    domain: "operations",
    cache: false,
    signal,
  });
}

export function fetchValuationCoverage({ targetSession, signal = null }) {
  return requestRead("/api/product/data-jobs/valuation-coverage", {
    params: { target_session: targetSession },
    priority: "normal",
    domain: "operations",
    cache: false,
    signal,
  });
}

export async function updateDailyScheduleSettings(
  payload,
  { signal = null } = {},
) {
  return requestWrite("/api/product/data-jobs/daily-schedule", {
    body: payload,
    signal,
  });
}

export async function triggerJobRetryNow({ signal = null } = {}) {
  return requestWrite("/api/product/data-jobs/retry-now", {
    body: {},
    signal,
  });
}

export async function cancelWaitingJobRetry({ signal = null } = {}) {
  return requestWrite("/api/product/data-jobs/cancel-retry", {
    body: {},
    signal,
  });
}

export function fetchResearchAutoStatus({ signal }) {
  return requestRead("/api/product/research-auto/status", {
    domain: "operations",
    cache: false,
    signal,
  });
}
