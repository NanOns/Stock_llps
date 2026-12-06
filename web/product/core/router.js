/**
 * Hash 路由器：
 * 逻辑路由：
 *   #/overview      市场总览（tab=changes|detail）
 *   #/sectors       板块研究（boardKind, boardId, tab=members|rotation|compare|evidence）
 *   #/stocks        个股研究（symbol, tab=ranking|changes|detail, detailTab=...）
 *   #/focus         跟踪与验证（tab=tracking|validation|exploration）
 *   #/daily         数据日更
 *   #/initialize    数据初始化
 *   #/diagnostics   数据质量
 */

export const VALID_ROUTES = new Set([
  "overview",
  "sectors",
  "stocks",
  "focus",
  "catalysts",
  "limit-up",
  "daily",
  "initialize",
  "diagnostics",
]);

export function parseHash(hashStr = window.location.hash) {
  const cleaned = (hashStr || "").replace(/^#\/?/, "");
  const [rawPath, rawQuery = ""] = cleaned.split("?");
  const route = VALID_ROUTES.has(rawPath) ? rawPath : "overview";
  const params = {};
  if (rawQuery) {
    const sp = new URLSearchParams(rawQuery);
    for (const [k, v] of sp.entries()) {
      params[k] = v;
    }
  }
  return { route, params };
}

export function buildHash(route, params = {}) {
  const safeRoute = VALID_ROUTES.has(route) ? route : "overview";
  const sp = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== null && v !== "") {
      sp.set(k, String(v));
    }
  }
  const qs = sp.toString();
  return qs ? `#/${safeRoute}?${qs}` : `#/${safeRoute}`;
}

export function navigateTo(route, params = {}, { replace = false } = {}) {
  const nextHash = buildHash(route, params);
  if (window.location.hash === nextHash) {
    window.dispatchEvent(new HashChangeEvent("hashchange"));
    return;
  }
  if (replace) {
    window.history.replaceState(null, "", nextHash);
    window.dispatchEvent(new HashChangeEvent("hashchange"));
  } else {
    window.location.hash = nextHash;
  }
}

export function navigateToStock(
  symbol,
  {
    from = null,
    boardKind = null,
    boardId = null,
    t0Date = null,
    tradeDate = null,
  } = {},
) {
  navigateTo("stocks", {
    symbol,
    from,
    boardKind,
    boardId,
    t0Date,
    tradeDate,
  });
}

export function navigateToSector(
  boardKind,
  boardId,
  { tab = "members", from = null, tradeDate = null } = {},
) {
  navigateTo("sectors", {
    boardKind,
    boardId,
    tab,
    from,
    tradeDate,
  });
}

export function navigateBackOr(fallbackRoute, fallbackParams = {}) {
  if (window.history.length > 1) {
    window.history.back();
  } else {
    navigateTo(fallbackRoute, fallbackParams);
  }
}
