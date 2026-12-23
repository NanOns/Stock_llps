/**
 * Stock A 正式前端应用总入口：
 * 仅负责壳初始化、全局日期/搜索/主题绑定与按路由动态挂载页面模块。
 * 不承载任何具体业务计算或业务 DOM 渲染。
 */

import { invalidateCache, requestRead } from "./core/api.js";
import {
  jumpLatestTradeDate,
  loadDateCatalog,
  selectTradeDate,
  stepTradeDate,
} from "./core/date-context.js";
import { JOB_MODE_LABELS } from "./core/labels.js";
import { parseHash } from "./core/router.js";
import { mountGlobalSearch } from "./core/search.js";
import {
  appState,
  applyTheme,
  notifyBusinessDataUpdated,
  setRunningJob,
  subscribe,
  updatePref,
} from "./core/state.js";

const ROUTE_LOADERS = {
  overview: () => import("./pages/overview/page.js"),
  sectors: () => import("./pages/sectors/page.js"),
  stocks: () => import("./pages/stocks/page.js"),
  focus: () => import("./pages/focus/page.js"),
  catalysts: () => import("./pages/catalysts/page.js"),
  "limit-up": () => import("./pages/limit-up/page.js"),
  daily: () => import("./pages/operations/daily.js"),
  initialize: () => import("./pages/operations/initialize.js"),
  diagnostics: () => import("./pages/operations/diagnostics.js"),
};

let currentRouteName = null;
let currentPageHandle = null;
let routeSeq = 0;
let lastRenderedHash = null;
let globalJobTimer = null;
let globalJobWasRunning = false;

const ACTIVE_JOB_STATUSES = new Set(["RUNNING", "PENDING", "QUEUED"]);

function isGlobalJobActive(job) {
  return Boolean(
    job && ACTIVE_JOB_STATUSES.has(String(job.status || "").toUpperCase()),
  );
}

function scheduleGlobalJobPoll(delayMs = 4000) {
  clearTimeout(globalJobTimer);
  if (document.hidden) return;
  if (currentRouteName === "daily" || currentRouteName === "initialize") return;
  if (!isGlobalJobActive(appState.runningJob)) return;
  globalJobTimer = setTimeout(pollGlobalRunningJob, delayMs);
}

async function pollGlobalRunningJob() {
  clearTimeout(globalJobTimer);
  try {
    const resp = await requestRead("/api/product/data-jobs/latest", {
      params: { include_progress: 0 },
      priority: "low",
      cache: false,
    });
    const running = resp?.running_job || null;
    const active = isGlobalJobActive(running);
    if (globalJobWasRunning && !active) {
      notifyBusinessDataUpdated({});
    }
    globalJobWasRunning = active;
    setRunningJob(active ? running : null);
    if (active) {
      scheduleGlobalJobPoll(4000);
    }
  } catch {
    if (globalJobWasRunning) {
      scheduleGlobalJobPoll(6000);
    }
  }
}

function updateNavActive(route) {
  for (const el of document.querySelectorAll(".sidebar-nav .nav-item")) {
    el.classList.toggle("active", el.dataset.route === route);
  }
}

function updateDateControls() {
  const select = document.getElementById("global-date-select");
  const prevBtn = document.getElementById("date-prev-btn");
  const nextBtn = document.getElementById("date-next-btn");
  const latestBtn = document.getElementById("date-latest-btn");
  const badge = document.getElementById("date-status-badge");
  const stDate = document.getElementById("status-date-text");
  const stCutoff = document.getElementById("status-cutoff-text");

  const dates = appState.availableDates;
  if (select && select.options.length !== dates.length) {
    select.innerHTML = "";
    for (let i = dates.length - 1; i >= 0; i -= 1) {
      const opt = document.createElement("option");
      opt.value = dates[i];
      opt.textContent = dates[i];
      select.appendChild(opt);
    }
  }
  if (select && appState.tradeDate) {
    select.value = appState.tradeDate;
  }

  const idx = dates.indexOf(appState.tradeDate);
  if (prevBtn) prevBtn.disabled = idx <= 0;
  if (nextBtn) nextBtn.disabled = idx < 0 || idx >= dates.length - 1;
  if (latestBtn) latestBtn.disabled = idx < 0 || idx >= dates.length - 1;

  if (badge) {
    const qfqReady = appState.qfqCoverageStatus === "COMPLETE";
    badge.className = `date-badge ${qfqReady ? "is-formal" : "is-raw-only"}`;
    badge.textContent = qfqReady
      ? "RAW+QFQ 完整"
      : `QFQ ${appState.qfqCoverageStatus}`;
  }
  if (stDate) stDate.textContent = `研究日：${appState.tradeDate || "—"}`;
  if (stCutoff)
    stCutoff.textContent = `研究截止：${appState.researchCutoff || "—"}`;
}

async function renderRoute() {
  const hash = window.location.hash;
  const ctx = parseHash(hash);
  const requestedDate = ctx.params.tradeDate;
  if (
    hash !== lastRenderedHash &&
    requestedDate !== appState.tradeDate &&
    appState.availableDates.includes(requestedDate)
  ) {
    selectTradeDate(requestedDate);
  }
  lastRenderedHash = hash;
  updateNavActive(ctx.route);

  const mainEl = document.getElementById("app-main");
  if (!mainEl) return;

  if (currentRouteName === ctx.route && currentPageHandle?.updateContext) {
    currentPageHandle.updateContext(ctx);
    return;
  }

  const seq = ++routeSeq;
  if (currentPageHandle?.unmount) {
    try {
      currentPageHandle.unmount();
    } catch (err) {
      console.error("[app] unmount error", err);
    }
  }
  currentPageHandle = null;
  currentRouteName = ctx.route;

  const loader = ROUTE_LOADERS[ctx.route] || ROUTE_LOADERS.overview;
  const mod = await loader();
  if (seq !== routeSeq) return;

  mainEl.scrollTop = 0;
  currentPageHandle = mod.mount(mainEl, ctx) || null;
}

function bindShellControls() {
  const shell = document.getElementById("app-shell");
  const sidebarToggle = document.getElementById("sidebar-toggle-btn");
  const opsToggle = document.getElementById("ops-group-toggle");
  const opsSublist = document.getElementById("ops-sublist");
  const opsArrow = document.getElementById("ops-group-arrow");
  const themeBtn = document.getElementById("theme-toggle-btn");
  const refreshBtn = document.getElementById("refresh-page-btn");
  const dateSelect = document.getElementById("global-date-select");

  // 恢复 UI 偏好
  applyTheme(appState.prefs.theme);
  if (themeBtn) {
    themeBtn.textContent = appState.prefs.theme === "dark" ? "浅色" : "深色";
  }
  if (shell && appState.prefs.sidebarCollapsed) {
    shell.classList.add("sidebar-collapsed");
  }
  if (opsSublist && !appState.prefs.opsExpanded) {
    opsSublist.classList.add("collapsed");
    opsToggle?.setAttribute("aria-expanded", "false");
    if (opsArrow) opsArrow.textContent = "▸";
  }

  sidebarToggle?.addEventListener("click", () => {
    const collapsed = shell.classList.toggle("sidebar-collapsed");
    updatePref("sidebarCollapsed", collapsed);
  });

  opsToggle?.addEventListener("click", () => {
    const collapsed = opsSublist.classList.toggle("collapsed");
    opsToggle.setAttribute("aria-expanded", collapsed ? "false" : "true");
    if (opsArrow) opsArrow.textContent = collapsed ? "▸" : "▾";
    updatePref("opsExpanded", !collapsed);
  });

  themeBtn?.addEventListener("click", () => {
    const next = appState.prefs.theme === "dark" ? "light" : "dark";
    applyTheme(next);
    themeBtn.textContent = next === "dark" ? "浅色" : "深色";
  });

  refreshBtn?.addEventListener("click", () => {
    invalidateCache({ tradeDate: appState.tradeDate });
    if (currentPageHandle?.onDateChanged) {
      currentPageHandle.onDateChanged();
    } else {
      currentRouteName = null;
      renderRoute();
    }
  });

  dateSelect?.addEventListener("change", () => {
    if (dateSelect.value) selectTradeDate(dateSelect.value);
  });
  document
    .getElementById("date-prev-btn")
    ?.addEventListener("click", () => stepTradeDate(-1));
  document
    .getElementById("date-next-btn")
    ?.addEventListener("click", () => stepTradeDate(1));
  document
    .getElementById("date-latest-btn")
    ?.addEventListener("click", () => jumpLatestTradeDate());

  mountGlobalSearch({
    inputEl: document.getElementById("global-search-input"),
    modeSelectEl: document.getElementById("global-search-mode"),
    dropdownEl: document.getElementById("global-search-dropdown"),
  });

  subscribe("date-changing", () => {
    updateDateControls();
    currentPageHandle?.onDateChanged?.();
  });
  subscribe("date-ready", () => {
    updateDateControls();
  });
  subscribe("running-job-change", (job) => {
    const el = document.getElementById("status-job-text");
    const active = isGlobalJobActive(job);
    globalJobWasRunning = active;
    if (el) {
      if (active) {
        const modeLabel = JOB_MODE_LABELS[job.mode] || job.mode || "数据任务";
        const done =
          typeof job.completed_units === "number" ? job.completed_units : null;
        const planned =
          typeof job.planned_units === "number" ? job.planned_units : null;
        const unitPart =
          done !== null && planned !== null && planned > 0
            ? ` ${done}/${planned} (${Math.min(100, Math.round((done / planned) * 100))}%)`
            : "";
        const stagePart = job.live_progress?.stage_label
          ? ` · ${job.live_progress.stage_label}`
          : "";
        el.textContent = `${modeLabel}运行中${unitPart}${stagePart}（点击查看）`;
        el.style.cursor = "pointer";
        el.onclick = () => {
          window.location.hash =
            job.mode === "INITIALIZE" ? "#/initialize" : "#/daily";
        };
      } else {
        el.textContent = "";
        el.style.cursor = "";
        el.onclick = null;
      }
    }
    if (active) {
      scheduleGlobalJobPoll(4000);
    } else {
      clearTimeout(globalJobTimer);
    }
  });
  document.addEventListener("visibilitychange", () => {
    if (!document.hidden && isGlobalJobActive(appState.runningJob)) {
      scheduleGlobalJobPoll(1000);
    } else if (document.hidden) {
      clearTimeout(globalJobTimer);
    }
  });
  subscribe("business-data-updated", () => {
    loadDateCatalog({ force: true }).catch(() => {});
  });

  window.addEventListener("hashchange", () => {
    renderRoute();
    if (isGlobalJobActive(appState.runningJob)) {
      scheduleGlobalJobPoll(2000);
    }
  });
}

async function bootstrap() {
  bindShellControls();
  // 与日期目录加载并行预加载当前路由 ES 模块，避免目录返回后再串行拉取首屏脚本
  const initialCtx = parseHash(window.location.hash);
  const initialLoader =
    ROUTE_LOADERS[initialCtx.route] || ROUTE_LOADERS.overview;
  const preloadPromise = initialLoader().catch(() => null);
  try {
    const latestDate = await loadDateCatalog();
    if (latestDate) {
      selectTradeDate(latestDate);
    }
  } catch (err) {
    console.error("[app] catalog init failed", err);
  }
  await preloadPromise;
  await renderRoute();
  if (currentRouteName !== "daily" && currentRouteName !== "initialize") {
    pollGlobalRunningJob();
  }
}

bootstrap();
