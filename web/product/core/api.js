/**
 * 统一 HTTP 请求层：
 * - 匹配服务端 4 并发槽位，内置优先级队列（high / normal / low）
 * - 支持 AbortSignal 取消、同参数在途只读请求合并（消费者全部取消才 Abort）
 * - 有界内存 LRU 读缓存（按域/日期/全量失效），写操作永不缓存/不重试
 * - 遇 503 服务繁忙时，只读请求释放槽位后最多有界退避重试 2 次
 */

const MAX_CONCURRENCY = 4;
const MAX_CACHE_ENTRIES = 160;
const DEFAULT_CACHE_TTL_MS = 5 * 60 * 1000;

const PRIORITY_RANK = { high: 0, normal: 1, low: 2 };

let activeSlots = 0;
const waitQueue = [];
const inflightMap = new Map();
const readCache = new Map();

export const apiMetrics = {
  totalRequests: 0,
  cacheHits: 0,
  dedupHits: 0,
  aborted: 0,
  errors: 0,
  recent: [],
};

function recordMetric(entry) {
  apiMetrics.recent.push(entry);
  if (apiMetrics.recent.length > 60) {
    apiMetrics.recent.shift();
  }
}

export class ApiError extends Error {
  constructor(
    message,
    { status = 0, code = "REQUEST_FAILED", payload = null } = {},
  ) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
    this.payload = payload;
  }
}

export function buildQueryString(params = {}) {
  const entries = Object.entries(params)
    .filter(([, v]) => v !== undefined && v !== null && v !== "")
    .sort(([a], [b]) => a.localeCompare(b));
  const sp = new URLSearchParams();
  for (const [k, v] of entries) {
    sp.set(k, String(v));
  }
  return sp.toString();
}

function stableBodyString(body) {
  if (!body || typeof body !== "object") return "";
  const sorted = {};
  for (const k of Object.keys(body).sort()) {
    const v = body[k];
    if (v !== undefined && v !== null && v !== "") {
      sorted[k] = v;
    }
  }
  return JSON.stringify(sorted);
}

function makeCacheKey(method, path, params, body) {
  const qs = buildQueryString(params);
  const fullPath = qs ? `${path}?${qs}` : path;
  const bodyKey = method === "POST" ? stableBodyString(body) : "";
  return `${method}:${fullPath}${bodyKey ? `:${bodyKey}` : ""}`;
}

function cacheGet(key) {
  const entry = readCache.get(key);
  if (!entry) return null;
  if (Date.now() > entry.expiresAt) {
    readCache.delete(key);
    return null;
  }
  // LRU 刷新
  readCache.delete(key);
  readCache.set(key, entry);
  return entry.data;
}

function cacheSet(
  key,
  data,
  { ttlMs = DEFAULT_CACHE_TTL_MS, domain = "general", tradeDate = null } = {},
) {
  if (readCache.has(key)) {
    readCache.delete(key);
  } else if (readCache.size >= MAX_CACHE_ENTRIES) {
    const oldestKey = readCache.keys().next().value;
    if (oldestKey !== undefined) readCache.delete(oldestKey);
  }
  readCache.set(key, {
    data,
    domain,
    tradeDate,
    expiresAt: Date.now() + ttlMs,
  });
}

/**
 * 按域、日期或全量失效内存读缓存（例如数据日更/重算完成后调用）。
 */
export function invalidateCache({
  domain = null,
  tradeDate = null,
  all = false,
} = {}) {
  if (all) {
    readCache.clear();
    return;
  }
  for (const [key, entry] of readCache.entries()) {
    const domainHit = !domain || entry.domain === domain;
    const dateHit = !tradeDate || entry.tradeDate === tradeDate;
    if (domainHit && dateHit) {
      readCache.delete(key);
    }
  }
}

function acquireSlot(priority, signal) {
  if (signal?.aborted) {
    return Promise.reject(new DOMException("Aborted", "AbortError"));
  }
  if (activeSlots < MAX_CONCURRENCY) {
    activeSlots += 1;
    return Promise.resolve();
  }
  return new Promise((resolve, reject) => {
    const rank = PRIORITY_RANK[priority] ?? 1;
    const item = { rank, resolve, reject, signal, onAbort: null };
    if (signal) {
      item.onAbort = () => {
        const idx = waitQueue.indexOf(item);
        if (idx >= 0) waitQueue.splice(idx, 1);
        reject(new DOMException("Aborted", "AbortError"));
      };
      signal.addEventListener("abort", item.onAbort, { once: true });
    }
    let insertAt = waitQueue.length;
    for (let i = 0; i < waitQueue.length; i += 1) {
      if (rank < waitQueue[i].rank) {
        insertAt = i;
        break;
      }
    }
    waitQueue.splice(insertAt, 0, item);
  });
}

function releaseSlot() {
  activeSlots = Math.max(0, activeSlots - 1);
  while (waitQueue.length > 0 && activeSlots < MAX_CONCURRENCY) {
    const next = waitQueue.shift();
    if (next.signal && next.onAbort) {
      next.signal.removeEventListener("abort", next.onAbort);
    }
    if (next.signal?.aborted) {
      next.reject(new DOMException("Aborted", "AbortError"));
      continue;
    }
    activeSlots += 1;
    next.resolve();
  }
}

function sleep(ms, signal) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new DOMException("Aborted", "AbortError"));
      return;
    }
    const timer = setTimeout(() => {
      if (signal) signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(new DOMException("Aborted", "AbortError"));
    };
    if (signal) signal.addEventListener("abort", onAbort, { once: true });
  });
}

async function executeFetch(
  url,
  { method, body, priority, signal, allowRetry },
) {
  const maxAttempts = allowRetry ? 3 : 1;
  for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
    await acquireSlot(priority, signal);
    const t0 = performance.now();
    try {
      const headers = {};
      let serialized = undefined;
      if (body !== undefined && body !== null) {
        headers["Content-Type"] = "application/json";
        serialized = JSON.stringify(body);
      }
      const resp = await fetch(url, {
        method,
        headers,
        body: serialized,
        signal,
      });
      const text = await resp.text();
      const elapsed = Math.round(performance.now() - t0);
      let payload = null;
      try {
        payload = text ? JSON.parse(text) : null;
      } catch {
        payload = { raw: text };
      }

      if (resp.status === 503 && allowRetry && attempt < maxAttempts) {
        releaseSlot();
        await sleep(350 * attempt, signal);
        continue;
      }

      releaseSlot();
      recordMetric({
        method,
        url,
        status: resp.status,
        ms: elapsed,
        bytes: text.length,
        ts: Date.now(),
      });

      if (!resp.ok || (payload && payload.ok === false)) {
        apiMetrics.errors += 1;
        throw new ApiError(
          payload?.message ||
            payload?.error ||
            `请求失败（HTTP ${resp.status}）`,
          {
            status: resp.status,
            code: payload?.code || `HTTP_${resp.status}`,
            payload,
          },
        );
      }
      return payload;
    } catch (err) {
      releaseSlot();
      if (err?.name === "AbortError") {
        apiMetrics.aborted += 1;
        throw err;
      }
      if (err instanceof ApiError) {
        throw err;
      }
      apiMetrics.errors += 1;
      throw new ApiError(err?.message || "网络连接失败", {
        status: 0,
        code: "NETWORK_ERROR",
      });
    }
  }
  throw new ApiError("服务繁忙，请稍后重试", {
    status: 503,
    code: "SERVICE_BUSY",
  });
}

/**
 * 只读业务请求（支持缓存、在途合并、消费者级取消）。
 * 适用于 GET 以及后端已登记的只读 POST 研究查询。
 */
export function requestRead(
  path,
  {
    method = "GET",
    params = null,
    body = null,
    priority = "normal",
    signal = null,
    cache = true,
    ttlMs = DEFAULT_CACHE_TTL_MS,
    domain = "general",
    tradeDate = null,
  } = {},
) {
  if (signal?.aborted) {
    return Promise.reject(new DOMException("Aborted", "AbortError"));
  }

  const key = makeCacheKey(method, path, params || {}, body);
  if (cache) {
    const hit = cacheGet(key);
    if (hit !== null) {
      apiMetrics.cacheHits += 1;
      return Promise.resolve(hit);
    }
  }

  const qs = buildQueryString(params || {});
  const url = qs ? `${path}?${qs}` : path;

  let shared = inflightMap.get(key);
  if (!shared) {
    apiMetrics.totalRequests += 1;
    const sharedCtrl = new AbortController();
    const promise = executeFetch(url, {
      method,
      body,
      priority,
      signal: sharedCtrl.signal,
      allowRetry: true,
    })
      .then((data) => {
        if (cache) {
          cacheSet(key, data, { ttlMs, domain, tradeDate });
        }
        return data;
      })
      .finally(() => {
        if (inflightMap.get(key) === shared) {
          inflightMap.delete(key);
        }
      });
    shared = { controller: sharedCtrl, promise, consumers: 0 };
    inflightMap.set(key, shared);
  } else {
    apiMetrics.dedupHits += 1;
  }

  shared.consumers += 1;
  return new Promise((resolve, reject) => {
    let settled = false;
    const onAbort = () => {
      if (settled) return;
      settled = true;
      shared.consumers -= 1;
      if (shared.consumers <= 0) {
        shared.controller.abort();
      }
      reject(new DOMException("Aborted", "AbortError"));
    };
    if (signal) {
      signal.addEventListener("abort", onAbort, { once: true });
    }
    shared.promise.then(
      (data) => {
        if (settled) return;
        settled = true;
        if (signal) signal.removeEventListener("abort", onAbort);
        resolve(data);
      },
      (err) => {
        if (settled) return;
        settled = true;
        if (signal) signal.removeEventListener("abort", onAbort);
        reject(err);
      },
    );
  });
}

/**
 * 写/运营类 POST 请求：永不缓存、永不去重、永不自动重试。
 */
export function requestWrite(
  path,
  { params = null, body = null, signal = null } = {},
) {
  const qs = buildQueryString(params || {});
  const url = qs ? `${path}?${qs}` : path;
  apiMetrics.totalRequests += 1;
  return executeFetch(url, {
    method: "POST",
    body,
    priority: "high",
    signal,
    allowRetry: false,
  });
}
