/**
 * Tushare Pro V2 统一 HTTP 请求层：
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
