import { reactive } from "vue";
import { apiGet } from "../api/client.js";

const THEME_KEY = "stock_a_v2_theme";

function initTheme() {
  try {
    const saved = localStorage.getItem(THEME_KEY);
    return saved === "light" ? "light" : "dark";
  } catch {
    return "dark";
  }
}

export const terminalState = reactive({
  // 导航与主题
  route: "stocks", // stocks | overview | operations
  opsTab: "daily", // initialize | daily | diagnostics
  theme: initTheme(),

  // 目录与日期上下文
  catalogLoaded: false,
  initialized: false,
  database: "stock_a_v2",
  snapshotSeq: 0,
  snapshotVersion: 0,
  snapshotDir: null,
  availableDates: [],
  versions: [],
  tradeDate: null,
  latestTradeDate: null,
  dateGeneration: 0,

  // 当日逐源状态
  dayStatus: "UNKNOWN",
  waves: [],
  sources: [],
  missingSourceCount: 0,
  runningAsync: false,

  // 全局选中的个股
  selectedSymbol: null,
});

let statusController = null;

export function applyTheme(mode) {
  const next = mode === "light" ? "light" : "dark";
  terminalState.theme = next;
  document.documentElement.setAttribute("data-theme", next);
  try {
    localStorage.setItem(THEME_KEY, next);
  } catch {
    // 忽略本地存储受限
  }
}

export function toggleTheme() {
  applyTheme(terminalState.theme === "dark" ? "light" : "dark");
}

export function navigateTo(route, { symbol = null, opsTab = null } = {}) {
  terminalState.route = route;
  if (symbol) terminalState.selectedSymbol = symbol;
  if (opsTab) terminalState.opsTab = opsTab;
  const hash =
    route === "operations"
      ? `#/${terminalState.opsTab}`
      : route === "stocks" && terminalState.selectedSymbol
        ? `#/stocks?symbol=${encodeURIComponent(terminalState.selectedSymbol)}`
        : `#/${route}`;
  if (window.location.hash !== hash) {
    window.history.replaceState(null, "", hash);
  }
}

export function syncRouteFromHash() {
  const raw = (window.location.hash || "").replace(/^#\/?/, "");
  const [path, qs] = raw.split("?");
  const params = new URLSearchParams(qs || "");
  const sym = params.get("symbol");
  if (sym) terminalState.selectedSymbol = sym;
  if (path === "overview") {
    terminalState.route = "overview";
  } else if (path === "sectors") {
    terminalState.route = "sectors";
  } else if (path === "limit-up") {
    terminalState.route = "limit-up";
  } else if (path === "initialize" || path === "daily" || path === "diagnostics") {
    terminalState.route = "operations";
    terminalState.opsTab = path;
  } else {
    terminalState.route = "stocks";
  }
}

export async function loadCatalog() {
  const data = await apiGet("/api/v2/catalog");
  terminalState.catalogLoaded = true;
  terminalState.initialized = Boolean(data?.initialized);
  terminalState.database = data?.database || "stock_a_v2";
  terminalState.snapshotSeq = Number(data?.snapshot_seq || 0);
  terminalState.snapshotDir = data?.snapshot_dir || null;
  terminalState.versions = Array.isArray(data?.versions) ? data.versions : [];
  terminalState.availableDates = Array.isArray(data?.dates) ? data.dates : [];
  terminalState.latestTradeDate = data?.latest_trade_date || null;

  if (!terminalState.initialized) {
    terminalState.tradeDate = null;
    terminalState.dayStatus = "LAKE_UNINITIALIZED";
    terminalState.waves = [];
    terminalState.sources = [];
    return null;
  }

  const target =
    terminalState.tradeDate &&
    terminalState.availableDates.includes(terminalState.tradeDate)
      ? terminalState.tradeDate
      : terminalState.latestTradeDate ||
        terminalState.availableDates[terminalState.availableDates.length - 1] ||
        null;

  if (target) {
    await selectTradeDate(target);
  }
  return target;
}

export async function selectTradeDate(dateStr) {
  if (!dateStr) return;
  if (statusController) {
    statusController.abort();
    statusController = null;
  }
  terminalState.dateGeneration += 1;
  const gen = terminalState.dateGeneration;
  terminalState.tradeDate = dateStr;

  statusController = new AbortController();
  try {
    const [st, diag] = await Promise.all([
      apiGet("/api/v2/status", { trade_date: dateStr }, { signal: statusController.signal }),
      apiGet("/api/v2/diagnostics", null, { signal: statusController.signal }).catch(() => null),
    ]);
    if (gen !== terminalState.dateGeneration) return;
    terminalState.dayStatus = st?.day_status || "UNKNOWN";
    terminalState.waves = Array.isArray(st?.waves) ? st.waves : [];
    terminalState.sources = Array.isArray(st?.sources) ? st.sources : [];
    terminalState.runningAsync = Boolean(st?.running_async);
    if (st?.snapshot_seq) {
      terminalState.snapshotSeq = Number(st.snapshot_seq);
    }
    if (diag) {
      terminalState.missingSourceCount = Number(diag.missing_source_count || 0);
    }
  } catch (err) {
    if (err?.name === "AbortError") return;
    terminalState.dayStatus = "ERROR";
  }
}

export function reconcileSnapshotSeq(nextSeq) {
  const num = Number(nextSeq || 0);
  if (num > 0 && terminalState.snapshotSeq > 0 && num !== terminalState.snapshotSeq) {
    terminalState.snapshotSeq = num;
    terminalState.snapshotVersion += 1;
    return true;
  }
  if (num > 0 && terminalState.snapshotSeq === 0) {
    terminalState.snapshotSeq = num;
  }
  return false;
}

export function stepTradeDate(delta) {
  const idx = terminalState.availableDates.indexOf(terminalState.tradeDate);
  if (idx < 0) return;
  const next = terminalState.availableDates[idx + delta];
  if (next) selectTradeDate(next);
}

export function jumpLatestTradeDate() {
  const list = terminalState.availableDates;
  if (list.length === 0) return;
  const latest = list[list.length - 1];
  if (latest && latest !== terminalState.tradeDate) {
    selectTradeDate(latest);
  }
}
