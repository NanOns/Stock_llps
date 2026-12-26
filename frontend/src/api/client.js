/**
 * Stock A 统一 HTTP 请求层：
 * - 支持 AbortSignal 防切日/切股竞态；
 * - 统一错误对象与耗时记录。
 */

export class ApiError extends Error {
  constructor(message, { status = 0, code = "REQUEST_FAILED", payload = null } = {}) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
    this.payload = payload;
  }
}

export const networkMetrics = {
  lastLatencyMs: 0,
  totalCalls: 0,
};

function buildUrl(path, params = null) {
  if (!params) return path;
  const sp = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== null && v !== "") {
      sp.set(k, String(v));
    }
  }
  const qs = sp.toString();
  return qs ? `${path}?${qs}` : path;
}

export async function apiGet(path, params = null, { signal = null } = {}) {
  const url = buildUrl(path, params);
  const t0 = performance.now();
  const resp = await fetch(url, { method: "GET", signal });
  networkMetrics.lastLatencyMs = Math.round(performance.now() - t0);
  networkMetrics.totalCalls += 1;
  const data = await resp.json().catch(() => null);
  if (!resp.ok || (data && data.ok === false)) {
    throw new ApiError(data?.message || `请求失败 (${resp.status})`, {
      status: resp.status,
      code: data?.code || `HTTP_${resp.status}`,
      payload: data,
    });
  }
  return data;
}

export async function apiPost(path, body = {}, { signal = null } = {}) {
  const t0 = performance.now();
  const resp = await fetch(path, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
    signal,
  });
  networkMetrics.lastLatencyMs = Math.round(performance.now() - t0);
  networkMetrics.totalCalls += 1;
  const data = await resp.json().catch(() => null);
  if (!resp.ok || (data && data.ok === false)) {
    throw new ApiError(data?.message || `请求失败 (${resp.status})`, {
      status: resp.status,
      code: data?.code || `HTTP_${resp.status}`,
      payload: data,
    });
  }
  return data;
}

export async function apiPut(path, body = {}, { signal = null } = {}) {
  const t0 = performance.now();
  const resp = await fetch(path, {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
    signal,
  });
  networkMetrics.lastLatencyMs = Math.round(performance.now() - t0);
  networkMetrics.totalCalls += 1;
  const data = await resp.json().catch(() => null);
  if (!resp.ok || (data && data.ok === false)) {
    throw new ApiError(data?.message || `请求失败 (${resp.status})`, {
      status: resp.status,
      code: data?.code || `HTTP_${resp.status}`,
      payload: data,
    });
  }
  return data;
}

export async function apiPatch(path, body = {}, { signal = null } = {}) {
  const t0 = performance.now();
  const resp = await fetch(path, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
    signal,
  });
  networkMetrics.lastLatencyMs = Math.round(performance.now() - t0);
  networkMetrics.totalCalls += 1;
  const data = await resp.json().catch(() => null);
  if (!resp.ok || (data && data.ok === false)) {
    throw new ApiError(data?.message || `请求失败 (${resp.status})`, {
      status: resp.status,
      code: data?.code || `HTTP_${resp.status}`,
      payload: data,
    });
  }
  return data;
}

export async function apiDelete(path, params = null, { signal = null } = {}) {
  const url = buildUrl(path, params);
  const t0 = performance.now();
  const resp = await fetch(url, { method: "DELETE", signal });
  networkMetrics.lastLatencyMs = Math.round(performance.now() - t0);
  networkMetrics.totalCalls += 1;
  const data = await resp.json().catch(() => null);
  if (!resp.ok || (data && data.ok === false)) {
    throw new ApiError(data?.message || `请求失败 (${resp.status})`, {
      status: resp.status,
      code: data?.code || `HTTP_${resp.status}`,
      payload: data,
    });
  }
  return data;
}

/**
 * 查询已注册原生因子目录、当日覆盖度、留出计划与分页试验账本（GET /api/factors）。
 */
export function fetchFactors(params = null, options = {}) {
  return apiGet("/api/factors", params, options);
}

/**
 * 执行显式因子动作：evaluate / register_plan / run_pipeline / push_shadow_watch / promote / retire（POST /api/factors）。
 */
export function runFactorAction(payload, options = {}) {
  return apiPost("/api/factors", payload, options);
}

/**
 * 执行有界交互回测：SIGNAL_STATS 或 PORTFOLIO_SIM（POST /api/backtest/run，硬顶 <=10s）。
 */
export function runBacktest(payload, options = {}) {
  return apiPost("/api/backtest/run", payload, options);
}

/**
 * 全池截面筛选与分页（POST /api/stocks/screen），支持全链波段 decision_at 与已注册因子 factor_id / factor_min / factor_max / sort_by="factor_value"。
 */
export function screenStocks(payload = {}, options = {}) {
  return apiPost("/api/stocks/screen", payload, options);
}

/**
 * 导出轻量个人研究资产包（GET /api/assets/backup）：仅含自选股、观察池主记录与日期化笔记，排除日轨与 Token。
 */
export function exportPersonalAssets(options = {}) {
  return apiGet("/api/assets/backup", null, options);
}

/**
 * 事务化恢复个人研究资产包（POST /api/assets/restore）：支持 dry_run 预览与 SKIP / FAIL 冲突策略。
 */
export function restorePersonalAssets(payload = {}, options = {}) {
  return apiPost("/api/assets/restore", payload, options);
}

/** Phase 6 自定义公式因子与多因子合成器 API */
export function fetchCustomFactors(options = {}) {
  return apiGet("/api/factors/custom", null, options);
}

export function validateCustomFactor(payload, options = {}) {
  return apiPost("/api/factors/custom/validate", payload, options);
}

export function createCustomFactor(payload, options = {}) {
  return apiPost("/api/factors/custom", payload, options);
}

export function updateCustomFactor(factorId, payload, options = {}) {
  return apiPut(`/api/factors/custom/${encodeURIComponent(factorId)}`, payload, options);
}

export function deleteCustomFactor(factorId, options = {}) {
  return apiDelete(`/api/factors/custom/${encodeURIComponent(factorId)}`, null, options);
}

/** Phase 6 实战选股策略方案库 API */
export function fetchStrategies(params = null, options = {}) {
  return apiGet("/api/strategies", params, options);
}

export function validateStrategyConfigApi(payload, options = {}) {
  return apiPost("/api/strategies/validate", payload, options);
}

export function createStrategy(payload, options = {}) {
  return apiPost("/api/strategies", payload, options);
}

export function updateStrategy(strategyId, payload, options = {}) {
  return apiPut(`/api/strategies/${encodeURIComponent(strategyId)}`, payload, options);
}

export function deleteStrategy(strategyId, options = {}) {
  return apiDelete(`/api/strategies/${encodeURIComponent(strategyId)}`, null, options);
}

export function pushStrategyWatchPool(strategyId, payload = {}, options = {}) {
  return apiPost(
    `/api/strategies/${encodeURIComponent(strategyId)}/push-watch-pool`,
    payload,
    options,
  );
}

/** Phase 6 单机异步长周期研究任务与多方案 A/B 对比 API */
export function submitResearchJob(payload, options = {}) {
  return apiPost("/api/research/jobs", payload, options);
}

export function fetchResearchJobs(params = null, options = {}) {
  return apiGet("/api/research/jobs", params, options);
}

export function fetchResearchJobDetail(jobId, params = null, options = {}) {
  return apiGet(`/api/research/jobs/${encodeURIComponent(jobId)}`, params, options);
}

export function cancelResearchJob(jobId, options = {}) {
  return apiPost(`/api/research/jobs/${encodeURIComponent(jobId)}/cancel`, {}, options);
}

export function patchResearchJob(jobId, payload, options = {}) {
  return apiPatch(`/api/research/jobs/${encodeURIComponent(jobId)}`, payload, options);
}

export function deleteResearchJob(jobId, options = {}) {
  return apiDelete(`/api/research/jobs/${encodeURIComponent(jobId)}`, null, options);
}

export function compareResearchJobs(jobIds, options = {}) {
  return apiPost("/api/research/jobs/compare", { job_ids: jobIds }, options);
}

/** 单股 K 线（供交易复盘抽屉复用现役 K 线组件，路由为单数 /api/stock/kline） */
export function fetchStockKline(tsCode, params = null, options = {}) {
  return apiGet("/api/stock/kline", { ts_code: tsCode, ...(params || {}) }, options);
}
