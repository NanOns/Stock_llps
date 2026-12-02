/**
 * 全局单一应用状态：仅保存研究日期、截止日、目录元数据、路由与 UI 偏好。
 * 不存放大块业务列表或行情数据，也不在 localStorage 持久化任何业务事实。
 */

import { invalidateCache } from "./api.js";

const PREF_KEY = "stock_a_ui_prefs_v1";

function loadPrefs() {
  try {
    const raw = localStorage.getItem(PREF_KEY);
    if (!raw) return {};
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" ? parsed : {};
  } catch {
    return {};
  }
}

function savePrefs(prefs) {
  try {
    localStorage.setItem(PREF_KEY, JSON.stringify(prefs));
  } catch {
    // 忽略本地存储受限环境
  }
}

const initialPrefs = loadPrefs();

const listeners = new Map();

export const appState = {
  // 日期与目录元数据
  versions: [],
  availableDates: [],
  formalDates: new Set(),
  tradeDate: null,
  previousDate: null,
  researchCutoff: null,
  rawCaptureId: null,
  qfqCaptureId: null,
  qfqCoverageStatus: "UNKNOWN",
  industrySnapshotId: null,
  conceptSnapshotId: null,
  d1HistorySessionCount: 75,
  stockHistorySessionCount: 75,
  catalogLoaded: false,

  // 世代号：每次切日期递增，防过期异步响应覆盖页面
  dateGeneration: 0,

  // 运营任务轻量状态
  runningJob: null,

  // UI 偏好（仅视觉/布局偏好，不存业务事实）
  prefs: {
    theme: initialPrefs.theme === "dark" ? "dark" : "light",
    sidebarCollapsed: Boolean(initialPrefs.sidebarCollapsed),
    opsExpanded: initialPrefs.opsExpanded !== false,
    sectorSplitWidth: Number(initialPrefs.sectorSplitWidth) || 490,
  },

  // 跨页返回上下文（保留内存中的滚动/页码/筛选，以便返回原列表）
  pageMemory: new Map(),
};

export function subscribe(event, handler) {
  if (!listeners.has(event)) listeners.set(event, new Set());
  listeners.get(event).add(handler);
  return () => listeners.get(event)?.delete(handler);
}

export function emit(event, detail) {
  const set = listeners.get(event);
  if (!set) return;
  for (const fn of set) {
    try {
      fn(detail);
    } catch (err) {
      console.error(`[state:${event}] listener error`, err);
    }
  }
}

export function updatePref(key, value) {
  appState.prefs[key] = value;
  savePrefs(appState.prefs);
  emit("pref-change", { key, value });
}

export function applyTheme(theme) {
  const normalized = theme === "dark" ? "dark" : "light";
  document.documentElement.setAttribute("data-theme", normalized);
  updatePref("theme", normalized);
}

export function rememberPageState(pageKey, patch) {
  const prev = appState.pageMemory.get(pageKey) || {};
  appState.pageMemory.set(pageKey, { ...prev, ...patch });
}

export function getPageState(pageKey) {
  return appState.pageMemory.get(pageKey) || {};
}

export function setRunningJob(job) {
  appState.runningJob = job || null;
  emit("running-job-change", appState.runningJob);
}

export function notifyBusinessDataUpdated({
  tradeDate = null,
  domain = null,
} = {}) {
  if (tradeDate || domain) {
    invalidateCache({ tradeDate, domain });
  } else {
    invalidateCache({ all: true });
  }
  emit("business-data-updated", { tradeDate, domain });
}
