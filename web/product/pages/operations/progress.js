/**
 * 运营任务实时进度看板与自适应轮询控制器：
 * - 默认使用 include_progress=0 轻摘要（后端返回 unit_counts / stage_summary / live_progress / recent_activity）
 * - 仅在任务 RUNNING/PENDING/QUEUED 时轮询（2s）；同时运行 1s 本地计时器刷新“已运行/当前日耗时/距上次心跳”，确保页面实时可见未假死
 * - 任务从运行中变为完成或失败时，自动通知全局失效业务读缓存
 */

import { createEvidenceBlock } from "../../components/evidence.js";
import { openConfirmModal } from "../../components/modal.js";
import { createStatusView } from "../../components/status-view.js";
import { formatDurationMs, formatInt } from "../../core/format.js";
import {
  JOB_MODE_LABELS,
  statusLabel,
  statusTagClass,
} from "../../core/labels.js";
import {
  appState,
  notifyBusinessDataUpdated,
  setRunningJob,
  subscribe,
} from "../../core/state.js";
import {
  cancelWaitingJobRetry,
  fetchLatestDataJob,
  fetchResearchAutoStatus,
  fetchValuationCoverage,
  startDataJob,
  triggerJobRetryNow,
} from "./data.js";

const ACTIVE_JOB_STATUSES = new Set(["RUNNING", "PENDING", "QUEUED"]);

const SUB_RULE_LABELS = {
  ROTATION_ACCEPTED: "板块轮动·已确认",
  ROTATION_EXPANDING: "板块轮动·扩散",
  ROTATION_REACCELERATING: "板块轮动·再加速",
  SECTOR_CONFIRMED_RAW: "板块·原始确认",
  SECTOR_PREWATCH: "板块·预观察",
  SECTOR_WARM: "板块·预热",
  STOCK_CONFIRMED: "个股·已确认",
  STOCK_D0_LAUNCH_CONFIRM: "个股·D0启动确认",
  STOCK_D0_RECOVERY_TURN: "个股·D0修复转折",
  STOCK_D0_STRONG_PULLBACK: "个股·D0强势回踩",
  STOCK_D0_TREND_CONTINUE: "个股·D0趋势延续",
  STOCK_SEED: "个股·Seed",
  STOCK_WARM: "个股·预热",
};

function isJobActive(job) {
  return Boolean(
    job && ACTIVE_JOB_STATUSES.has(String(job.status || "").toUpperCase()),
  );
}

function resolvePlannedUnits(job) {
  const planned =
    job?.planned_units ?? job?.total_units ?? job?.unit_counts?.total;
  return typeof planned === "number" && Number.isFinite(planned)
    ? planned
    : null;
}

function resolveCompletedUnits(job) {
  if (
    typeof job?.completed_units === "number" &&
    Number.isFinite(job.completed_units)
  ) {
    return job.completed_units;
  }
  const counts = job?.unit_counts;
  if (counts && typeof counts.succeeded === "number") {
    return (
      (counts.succeeded || 0) + (counts.not_due || 0) + (counts.skipped || 0)
    );
  }
  return null;
}

function resolveDurationMs(job) {
  if (
    typeof job?.duration_ms === "number" &&
    Number.isFinite(job.duration_ms)
  ) {
    return job.duration_ms;
  }
  const startRaw = job?.started_at || job?.created_at;
  if (!startRaw) return null;
  const startMs = Date.parse(startRaw);
  if (!Number.isFinite(startMs)) return null;
  const endRaw = job?.completed_at || job?.finished_at;
  const endMs = endRaw
    ? Date.parse(endRaw)
    : isJobActive(job)
      ? Date.now()
      : Date.parse(job?.updated_at || "");
  if (!Number.isFinite(endMs)) return null;
  return Math.max(0, endMs - startMs);
}

function formatSecondsShort(sec) {
  if (typeof sec !== "number" || !Number.isFinite(sec) || sec < 0) return "—";
  if (sec < 60) return `${sec.toFixed(sec < 10 ? 1 : 0)}秒`;
  const totalSec = Math.round(sec);
  const h = Math.floor(totalSec / 3600);
  const m = Math.floor((totalSec % 3600) / 60);
  const s = totalSec % 60;
  if (h > 0) return `${h}小时${m}分`;
  return s > 0 ? `${m}分${s}秒` : `${m}分`;
}

function formatClockElapsed(startedIso) {
  if (!startedIso) return "";
  const ms = Date.parse(startedIso);
  if (!Number.isFinite(ms)) return "";
  const sec = Math.max(0, Math.floor((Date.now() - ms) / 1000));
  const h = Math.floor(sec / 3600);
  const m = Math.floor((sec % 3600) / 60);
  const s = sec % 60;
  const pad = (n) => String(n).padStart(2, "0");
  return h > 0 ? `${h}:${pad(m)}:${pad(s)}` : `${pad(m)}:${pad(s)}`;
}

function formatTimeOnly(raw) {
  if (!raw) return "—";
  const d = new Date(raw);
  if (Number.isNaN(d.getTime())) return String(raw);
  return d.toLocaleTimeString("zh-CN", { hour12: false });
}

function formatTimestamp(raw) {
  if (!raw) return "—";
  const str = String(raw);
  return str.replace("T", " ").replace(/\.\d+/, "").replace("+08:00", "");
}

function resolveErrorText(job) {
  const code = job?.last_error_code || "";
  const msg =
    job?.last_error_message || job?.first_error || job?.error_message || "";
  if (code && msg) return `[${code}] ${msg}`;
  return msg || code || "";
}

function getStageState(st) {
  const done = (st.succeeded || 0) + (st.not_due || 0);
  if ((st.failed || 0) > 0) return "failed";
  if ((st.running || 0) > 0) return "running";
  if ((st.incomplete || 0) > 0) return "incomplete";
  if (st.total > 0 && done >= st.total) return "done";
  return "pending";
}

function formatDateRange(first, last) {
  if (!first && !last) return "—";
  if (!first) return last;
  if (!last || first === last) return first;
  return `${first} ~ ${last}`;
}

/**
 * 将同族子规则阶段（如 FORMAL_COHORT:* 共13条）聚合为一条可展开摘要，
 * 同时汇总交易日维度进度与当前运行日。
 */
function aggregateStages(stages) {
  const result = [];
  const grouped = new Map();
  for (const st of stages) {
    const code = String(st.stage_code || "");
    const colonIdx = code.indexOf(":");
    if (colonIdx > 0) {
      const prefix = code.slice(0, colonIdx);
      let entry = grouped.get(prefix);
      if (!entry) {
        const baseLabel = String(st.stage_label || prefix).split("（")[0];
        entry = {
          stage_order: st.stage_order ?? 99,
          stage_code: prefix,
          stage_label: baseLabel,
          layer: st.layer || "SYSTEM_BUSINESS",
          total: 0,
          succeeded: 0,
          no_change: 0,
          not_due: 0,
          failed: 0,
          incomplete: 0,
          running: 0,
          not_started: 0,
          first_session: null,
          last_session: null,
          total_sessions: 0,
          completed_sessions: 0,
          running_sessions: [],
          failed_sessions: [],
          incomplete_sessions: [],
          current_session: null,
          current_started_at: null,
          last_completed_session: null,
          last_completed_at: null,
          avg_session_seconds: null,
          eta_seconds: null,
          first_error: null,
          children: [],
        };
        grouped.set(prefix, entry);
        result.push(entry);
      }
      entry.total += st.total || 0;
      entry.succeeded += st.succeeded || 0;
      entry.no_change += st.no_change || 0;
      entry.not_due += st.not_due || 0;
      entry.failed += st.failed || 0;
      entry.incomplete += st.incomplete || 0;
      entry.running += st.running || 0;
      entry.not_started += st.not_started || 0;
      entry.total_sessions = Math.max(
        entry.total_sessions,
        st.total_sessions || 0,
      );
      if (
        st.first_session &&
        (!entry.first_session || st.first_session < entry.first_session)
      ) {
        entry.first_session = st.first_session;
      }
      if (
        st.last_session &&
        (!entry.last_session || st.last_session > entry.last_session)
      ) {
        entry.last_session = st.last_session;
      }
      if (Array.isArray(st.running_sessions)) {
        for (const rs of st.running_sessions) {
          if (!entry.running_sessions.includes(rs)) {
            entry.running_sessions.push(rs);
          }
        }
      }
      if (
        st.current_started_at &&
        (!entry.current_started_at ||
          st.current_started_at < entry.current_started_at)
      ) {
        entry.current_started_at = st.current_started_at;
      }
      if (
        st.last_completed_at &&
        (!entry.last_completed_at ||
          st.last_completed_at > entry.last_completed_at)
      ) {
        entry.last_completed_at = st.last_completed_at;
        entry.last_completed_session = st.last_completed_session;
      }
      if (!entry.first_error && st.first_error) {
        entry.first_error = st.first_error;
      }
      entry.children.push(st);
    } else {
      result.push(st);
    }
  }
  for (const entry of grouped.values()) {
    entry.running_sessions.sort();
    entry.current_session = entry.running_sessions[0] || null;
    if (entry.children.length > 0 && entry.total_sessions > 0) {
      entry.completed_sessions = Math.min(
        ...entry.children.map((c) => c.completed_sessions || 0),
      );
    }
  }
  return result;
}

function describeDirectoryProgress(live) {
  const progress = live?.directory_progress;
  if (live?.stage_code !== "SOURCE_BAOSTOCK_UNIVERSE" || !progress) return "";
  const total = formatInt(progress.total_sessions);
  const last = progress.last_session
    ? ` · 最近完成 ${progress.last_session}`
    : "";
  if (progress.step === "VERIFY") {
    return `写入并核验 PostgreSQL · 已核验 ${formatInt(progress.verified_sessions)} / ${total} 个交易日${last}`;
  }
  const { downloaded_sessions: downloaded, cache_hit_sessions: cached } =
    progress;
  const retry = progress.retry_session
    ? ` · ${progress.retry_session} 分页接收失败，重连重试 ${progress.retry_attempt}/${progress.retry_limit}`
    : "";
  return `读取逐日名录 · 已取得 ${formatInt(downloaded + cached)} / ${total} 个交易日（下载 ${formatInt(downloaded)}，缓存 ${formatInt(cached)}）${last}${retry}`;
}

function resolveLiveSubDetail(live) {
  if (!live) return "";
  const dirText = describeDirectoryProgress(live);
  if (dirText) return dirText;
  if (
    live.stage_code === "SOURCE_BAOSTOCK_PRICES" &&
    typeof live.processed_symbols === "number" &&
    typeof live.total_symbols === "number" &&
    live.total_symbols > 0
  ) {
    const coordLabel =
      live.phase === "FETCHING_ADJUST_FACTORS"
        ? "获取官方复权因子"
        : live.coordinate === "RAW_UNADJUSTED"
          ? "未复权"
          : live.coordinate === "FORWARD_ADJUSTED"
            ? "本地计算前复权"
            : live.coordinate || "";
    const batchPart =
      typeof live.batch_index === "number" &&
      typeof live.total_batches === "number"
        ? `（第 ${formatInt(live.batch_index)}/${formatInt(live.total_batches)} 批）`
        : "";
    return `${coordLabel ? `${coordLabel} ` : ""}${formatInt(live.processed_symbols)} / ${formatInt(live.total_symbols)} 只${batchPart}`;
  }
  return String(live.detail || live.message || "");
}

function buildStageCard(st, { expandedGroups, onToggleGroup }) {
  const state = getStageState(st);
  const doneUnits = (st.succeeded || 0) + (st.not_due || 0);
  const totalUnits = st.total || 0;
  const totalDays = st.total_sessions || 0;
  const doneDays = st.completed_sessions || 0;
  const pct =
    totalUnits > 0
      ? Math.min(100, Math.round((doneUnits / totalUnits) * 100))
      : 0;

  const card = document.createElement("div");
  card.className = `ops-stage-card is-${state}`;

  // 头部：序号 + 名称 + 状态胶囊 + 百分比
  const top = document.createElement("div");
  top.className = "ops-stage-card-top";

  const titleWrap = document.createElement("div");
  titleWrap.className = "ops-stage-title-wrap";

  const dot = document.createElement("span");
  dot.className = `ops-stage-dot is-${state}`;

  const orderTag = document.createElement("span");
  orderTag.className = "ops-stage-order mono";
  orderTag.textContent = `#${st.stage_order ?? "—"}`;

  const nameEl = document.createElement("span");
  nameEl.className = "ops-stage-name";
  const hasChildren = Array.isArray(st.children) && st.children.length > 0;
  nameEl.textContent = hasChildren
    ? `${st.stage_label}（${st.children.length}项规则）`
    : st.stage_label || st.stage_code;
  nameEl.title = `${nameEl.textContent} (${st.stage_code})`;

  titleWrap.append(dot, orderTag, nameEl);

  const rightWrap = document.createElement("div");
  rightWrap.className = "ops-stage-badge-wrap mono";

  const pill = document.createElement("span");
  pill.className = `ops-stage-pill is-${state}`;
  if (state === "running") {
    pill.textContent = st.current_session
      ? `执行中 · ${st.current_session}`
      : `运行中`;
  } else if (state === "failed") {
    pill.textContent = `失败 ${formatInt(st.failed_sessions?.length || st.failed)}`;
  } else if (state === "incomplete") {
    pill.textContent = `未完成 ${formatInt(st.incomplete_sessions?.length || st.incomplete)}`;
  } else if (state === "done") {
    pill.textContent = "已完成";
  } else {
    pill.textContent = "待执行";
  }

  const pctEl = document.createElement("span");
  pctEl.className = "ops-stage-pct";
  pctEl.textContent = `${pct}%`;

  rightWrap.append(pill, pctEl);
  top.append(titleWrap, rightWrap);

  // 进度条
  const barTrack = document.createElement("div");
  barTrack.className = "ops-mini-track";
  const barFill = document.createElement("div");
  barFill.className = `ops-mini-fill is-${state}`;
  barFill.style.width = `${pct}%`;
  barTrack.appendChild(barFill);

  // 核心明细行：交易日维度 + 表单元 + 速度/ETA/当前计时
  const detailRow = document.createElement("div");
  detailRow.className = "ops-stage-detail-row";

  const dayMetric = document.createElement("span");
  dayMetric.className = "ops-stage-metric mono";
  if (totalDays > 0 && totalUnits > totalDays) {
    dayMetric.textContent = `单元 ${formatInt(doneUnits)} / ${formatInt(totalUnits)}（已闭合 ${formatInt(doneDays)} / ${formatInt(totalDays)} 天）`;
  } else if (totalDays > 0) {
    dayMetric.textContent = `进度 ${formatInt(doneDays)} / ${formatInt(totalDays)} 天`;
  } else {
    dayMetric.textContent = `单元 ${formatInt(doneUnits)} / ${formatInt(totalUnits)}`;
  }
  detailRow.appendChild(dayMetric);

  const rightMetrics = document.createElement("div");
  rightMetrics.className = "ops-stage-right-metrics mono";

  if (state === "running" && st.current_started_at) {
    const tickEl = document.createElement("span");
    tickEl.className = "ops-stage-live-clock";
    tickEl.dataset.startedAt = st.current_started_at;
    tickEl.textContent = `当前日耗时 ${formatClockElapsed(st.current_started_at)}`;
    rightMetrics.appendChild(tickEl);
  }
  if (typeof st.avg_session_seconds === "number") {
    const speedEl = document.createElement("span");
    speedEl.className = "ops-stage-meta-chip";
    speedEl.textContent = `均速 ${formatSecondsShort(st.avg_session_seconds)}/天`;
    rightMetrics.appendChild(speedEl);
  }
  if (state === "running" && typeof st.eta_seconds === "number") {
    const etaEl = document.createElement("span");
    etaEl.className = "ops-stage-meta-chip is-eta";
    etaEl.textContent = `剩余约 ${formatSecondsShort(st.eta_seconds)}`;
    rightMetrics.appendChild(etaEl);
  } else if (st.last_completed_session) {
    const lastEl = document.createElement("span");
    lastEl.className = "ops-stage-meta-chip";
    lastEl.textContent =
      state === "done"
        ? `完成于 ${formatTimeOnly(st.last_completed_at)}`
        : `最近完成 ${st.last_completed_session}`;
    rightMetrics.appendChild(lastEl);
  }
  detailRow.appendChild(rightMetrics);

  // 底部：日期区间 + 展开子规则按钮
  const bottom = document.createElement("div");
  bottom.className = "ops-stage-card-bottom";

  const rangeEl = document.createElement("span");
  rangeEl.className = "ops-stage-range mono";
  rangeEl.textContent = `日期范围：${formatDateRange(st.first_session, st.last_session)}`;
  bottom.appendChild(rangeEl);

  if (hasChildren) {
    const isOpen = expandedGroups.has(st.stage_code);
    if (isOpen) {
      card.classList.add("is-expanded");
    }
    const toggleBtn = document.createElement("button");
    toggleBtn.type = "button";
    toggleBtn.className = "ops-stage-expand-btn";
    toggleBtn.textContent = isOpen
      ? "收起子规则 ▴"
      : `展开 ${st.children.length} 项子规则 ▾`;
    toggleBtn.addEventListener("click", () => onToggleGroup(st.stage_code));
    bottom.appendChild(toggleBtn);
  }

  card.append(top, barTrack, detailRow, bottom);

  // 阶段级错误提示
  if ((state === "failed" || state === "incomplete") && st.first_error) {
    const errLine = document.createElement("div");
    errLine.className = "ops-stage-error-line mono";
    errLine.textContent = st.first_error;
    card.appendChild(errLine);
  }

  // 子规则展开区
  if (hasChildren && expandedGroups.has(st.stage_code)) {
    const childWrap = document.createElement("div");
    childWrap.className = "ops-stage-children";
    for (const child of st.children) {
      const cState = getStageState(child);
      const cDoneDays = child.completed_sessions || 0;
      const cTotalDays = child.total_sessions || 0;
      const cDoneUnits = (child.succeeded || 0) + (child.not_due || 0);
      const cTotalUnits = child.total || 0;
      const cRow = document.createElement("div");
      cRow.className = `ops-stage-child-row is-${cState}`;
      const suffix =
        String(child.stage_code || "").split(":")[1] || child.stage_label || "";
      const zhLabel = SUB_RULE_LABELS[suffix] || "";

      const cLeft = document.createElement("div");
      cLeft.className = "ops-stage-child-left";

      const cDot = document.createElement("span");
      cDot.className = `ops-stage-dot is-${cState}`;

      const cTitleBox = document.createElement("div");
      cTitleBox.className = "ops-stage-child-titles";

      const cName = document.createElement("span");
      cName.className = "ops-stage-child-name";
      cName.textContent = zhLabel || suffix;
      cName.title = zhLabel ? `${zhLabel} (${suffix})` : suffix;
      cTitleBox.appendChild(cName);

      if (child.current_session) {
        const cRun = document.createElement("span");
        cRun.className = "ops-stage-child-code mono";
        cRun.textContent = `正在算 ${child.current_session}`;
        cTitleBox.appendChild(cRun);
      } else if (zhLabel && suffix) {
        const cCode = document.createElement("span");
        cCode.className = "ops-stage-child-code mono";
        cCode.textContent = suffix;
        cCode.title = suffix;
        cTitleBox.appendChild(cCode);
      }

      cLeft.append(cDot, cTitleBox);

      const cStat = document.createElement("span");
      cStat.className = "ops-stage-child-stat mono";
      cStat.textContent =
        cTotalDays > 0
          ? `${formatInt(cDoneDays)}/${formatInt(cTotalDays)}天`
          : `${formatInt(cDoneUnits)}/${formatInt(cTotalUnits)}`;

      cRow.append(cLeft, cStat);
      childWrap.appendChild(cRow);
    }
    card.appendChild(childWrap);
  }

  return card;
}

export function renderLimitProduction(limit) {
  return createEvidenceBlock({
    summary: "涨停专题确定性生产",
    open: true,
    rows: [
      ["T0 发现状态", statusLabel(limit.birth_status)],
      ["已确认 T0", formatInt(limit.confirmed_t0)],
      ["观察状态", statusLabel(limit.tracking_status)],
      ["覆盖完整的观察会话", formatInt(limit.observed_sessions)],
      [
        "活动证券 / 身份未决样本",
        `${formatInt(limit.active_stocks)} / ${formatInt(limit.unresolved_events)}`,
      ],
      ["期限状态", statusLabel(limit.outcome_status)],
      ...limit.outcomes.map((term) => [
        `T+${term.horizon} · ${term.birth_session}`,
        `${statusLabel(term.status)} · 已生成 ${formatInt(term.generated)} / 确认到期 ${formatInt(term.confirmed_due)} · 指标待补 ${formatInt(term.pending_refresh)}`,
      ]),
    ],
  });
}

export function mountJobProgressPanel(container, { mode }) {
  let destroyed = false;
  let timer = null;
  let tickTimer = null;
  let ctrl = null;
  let coverageCtrl = null;
  let prevRunningId = null;
  let backoffMs = 2000;
  let stageFilter = "all"; // all | active | pending | done
  let lastData = null;
  let lastRefreshAt = null;
  let lastRefreshError = null;
  const expandedGroups = new Set();

  container.innerHTML = "";
  const panel = document.createElement("div");
  panel.className = "panel ops-progress-panel";

  const head = document.createElement("div");
  head.className = "panel-header";
  const headLeft = document.createElement("div");
  headLeft.className = "ops-head-left";
  const title = document.createElement("h3");
  title.className = "panel-title";
  title.textContent = `最近${JOB_MODE_LABELS[mode] || mode}任务监控`;
  const heartbeatEl = document.createElement("span");
  heartbeatEl.className = "ops-heartbeat mono";
  heartbeatEl.textContent = "等待同步…";
  headLeft.append(title, heartbeatEl);

  const refreshBtn = document.createElement("button");
  refreshBtn.type = "button";
  refreshBtn.className = "btn btn-sm";
  refreshBtn.textContent = "立即刷新";
  refreshBtn.addEventListener("click", () => {
    pollOnce();
    loadResearchCoverage();
  });
  head.append(headLeft, refreshBtn);

  const body = document.createElement("div");
  body.className = "panel-body";
  body.appendChild(
    createStatusView({
      kind: "loading",
      inline: true,
      title: "正在读取最新任务实时状态…",
    }),
  );
  const coverageHost = document.createElement("div");
  coverageHost.className = "panel-body";
  panel.append(head, body, coverageHost);
  container.appendChild(panel);

  /** 每秒本地跳动计时器，刷新所有带 data-started-at / 心跳时间的节点，避免界面静态假死 */
  function updateLiveClocks() {
    if (destroyed) return;
    if (lastRefreshAt) {
      const ago = Math.max(
        0,
        Math.floor((Date.now() - lastRefreshAt.getTime()) / 1000),
      );
      const active =
        isJobActive(lastData?.job) || isJobActive(lastData?.running_job);
      heartbeatEl.textContent = active
        ? `自动同步中（2s）· 上次同步 ${ago}秒前`
        : `上次同步 ${formatTimeOnly(lastRefreshAt)}`;
    }
    const clockNodes = body.querySelectorAll("[data-started-at]");
    for (const node of clockNodes) {
      const iso = node.dataset.startedAt;
      const prefix = node.dataset.clockPrefix || "当前日耗时 ";
      const text = formatClockElapsed(iso);
      if (text) node.textContent = `${prefix}${text}`;
    }
    const totalClock = body.querySelector("[data-job-started-at]");
    if (totalClock) {
      const iso = totalClock.dataset.jobStartedAt;
      const startMs = Date.parse(iso);
      if (Number.isFinite(startMs)) {
        totalClock.textContent = formatDurationMs(
          Math.max(0, Date.now() - startMs),
        );
      }
    }
  }

  tickTimer = setInterval(updateLiveClocks, 1000);

  async function loadResearchCoverage() {
    coverageCtrl?.abort();
    coverageCtrl = new AbortController();
    const { signal } = coverageCtrl;
    const targetSession = appState.tradeDate;
    coverageHost.replaceChildren();
    if (!targetSession) return;
    const [valuation, auto] = await Promise.allSettled([
      fetchValuationCoverage({ targetSession, signal }),
      fetchResearchAutoStatus({ signal }),
    ]);
    if (destroyed || signal.aborted) return;
    if (valuation.status === "fulfilled") {
      const coverage = valuation.value;
      coverageHost.append(
        createEvidenceBlock({
          summary: `财务覆盖 · ${targetSession}`,
          rows: [
            [
              "RAW3 已取得估值响应 / 已落库价格键",
              `${formatInt(coverage.valuation_rows)} / ${formatInt(coverage.raw_keys)}`,
            ],
            ["估值状态", statusLabel(coverage.status)],
            ["估值响应覆盖", statusLabel(coverage.response_status)],
            ["已发起请求仍待补的估值键", formatInt(coverage.pending_retries)],
            ["季频检查状态", statusLabel(coverage.quarter_checks.status)],
            ...coverage.quarter_checks.items.map((item) => [
              `${item.family} · ${statusLabel(item.last_result)}`,
              `已检查 ${formatInt(item.checked_keys)} · 已到复查时间 ${formatInt(item.due_checked_keys)}`,
            ]),
          ],
        }),
      );
      if (coverage.limit_research)
        coverageHost.append(renderLimitProduction(coverage.limit_research));
    } else {
      coverageHost.append(
        createStatusView({
          kind: "error",
          inline: true,
          title: "财务和涨停生产覆盖读取失败",
        }),
      );
    }
    if (auto.status === "fulfilled") {
      coverageHost.append(
        createEvidenceBlock({
          summary: "事件研究覆盖",
          rows: [
            ["提交状态", statusLabel(auto.value.status)],
            ["最近研究结果接收", auto.value.last_submission_accepted_at],
            ["研究自然日", auto.value.last_submission_research_date],
            ["待核涨停样本", formatInt(auto.value.pending_limit_events)],
            ...auto.value.coverage.map((range) => [
              range.source_domain,
              `${statusLabel(range.status)} · ${formatInt(range.ranges)} 个范围`,
            ]),
          ],
        }),
      );
    } else {
      coverageHost.append(
        createStatusView({
          kind: "error",
          inline: true,
          title: "事件研究覆盖读取失败",
        }),
      );
    }
  }
  function renderJob(data, error = lastRefreshError) {
    body.innerHTML = "";
    if (error) {
      body.appendChild(
        createStatusView({
          kind: "error",
          inline: true,
          title: lastRefreshAt
            ? "状态刷新失败，以下为上次同步结果"
            : "状态读取失败",
          detail: lastRefreshAt
            ? `最后同步 ${formatTimeOnly(lastRefreshAt)} · ${error.message}`
            : error.message,
          actionLabel: "重试",
          onAction: () => pollOnce(),
        }),
      );
      if (!data) return;
    }

    const job = data?.job || null;
    const running = data?.running_job || null;
    const activeJob = isJobActive(running) ? running : null;
    setRunningJob(
      activeJob
        ? {
            ...activeJob,
            live_progress:
              activeJob.live_progress || job?.live_progress || null,
          }
        : null,
    );

    const runningId = running?.job_id ?? running?.id ?? "";
    if (running && running.mode !== mode) {
      body.appendChild(
        createStatusView({
          kind: "unknown",
          inline: true,
          title: `当前有另一模式任务运行中（${JOB_MODE_LABELS[running.mode] || running.mode}${runningId ? ` #${String(runningId).slice(0, 8)}` : ""}）`,
          detail:
            resolveLiveSubDetail(running.live_progress) ||
            running.live_progress?.stage_label ||
            "待该任务结束后再启动新任务。",
        }),
      );
    }

    if (!job) {
      body.appendChild(
        createStatusView({
          kind: "empty",
          inline: true,
          title: `尚无${JOB_MODE_LABELS[mode] || mode}任务记录`,
        }),
      );
      return;
    }

    const jobId = job.job_id ?? job.id ?? "—";
    const jobStatus = String(job.status || "").toUpperCase();
    const isActive = isJobActive(job);
    const live =
      job.live_progress ||
      (running && runningId === jobId ? running.live_progress : null) ||
      null;
    const plannedUnits = resolvePlannedUnits(job);
    const completedUnits = resolveCompletedUnits(job);
    const durationMs = resolveDurationMs(job);
    const errorText = resolveErrorText(job);
    const pctExact =
      plannedUnits && plannedUnits > 0 && completedUnits !== null
        ? Math.min(100, Math.max(0, (completedUnits / plannedUnits) * 100))
        : jobStatus === "COMPLETED"
          ? 100
          : 0;
    const pctDisplay =
      pctExact >= 100 || pctExact === 0
        ? `${Math.round(pctExact)}%`
        : `${pctExact.toFixed(1)}%`;

    const rawStages = Array.isArray(job.stage_summary) ? job.stage_summary : [];
    const stages = aggregateStages(rawStages);
    const runningStages = stages.filter((s) => getStageState(s) === "running");
    const activeStage = runningStages[0] || null;
    const currentStageLabel =
      live?.stage_label ||
      activeStage?.stage_label ||
      (jobStatus === "COMPLETED" ? "全部阶段已完成" : "等待调度");
    const currentDay =
      activeStage?.current_session ||
      live?.current_session ||
      live?.session_range ||
      "—";
    const currentStartedIso = activeStage?.current_started_at || null;
    const subDetail = resolveLiveSubDetail(live);

    // 1. 顶部实时运行态势大卡片（Hero Card）
    const hero = document.createElement("div");
    hero.className = `ops-hero-card is-${jobStatus.toLowerCase()}`;

    const heroTop = document.createElement("div");
    heroTop.className = "ops-hero-top";

    const heroLeft = document.createElement("div");
    heroLeft.className = "ops-hero-status-wrap";
    if (isActive) {
      const pulse = document.createElement("span");
      pulse.className = "ops-pulse-dot";
      heroLeft.appendChild(pulse);
    }
    const statusTag = document.createElement("span");
    statusTag.className = statusTagClass(job.status);
    statusTag.textContent = statusLabel(job.status);

    const jobMeta = document.createElement("span");
    jobMeta.className = "ops-hero-meta mono";
    jobMeta.textContent = `任务 #${String(jobId).slice(0, 8)} · 目标日 ${job.target_session || "—"}`;
    heroLeft.append(statusTag, jobMeta);

    const heroRight = document.createElement("div");
    heroRight.className = "ops-hero-pct mono";
    heroRight.textContent = pctDisplay;

    heroTop.append(heroLeft, heroRight);

    // 总进度条
    const barTrack = document.createElement("div");
    barTrack.className = "ops-progress-track";
    const barFill = document.createElement("div");
    barFill.className = `ops-progress-fill${isActive ? " is-running" : ""}${jobStatus === "FAILED" ? " is-failed" : ""}${jobStatus === "COMPLETED" ? " is-completed" : ""}`;
    barFill.style.width = `${Math.min(100, pctExact)}%`;
    barTrack.appendChild(barFill);

    // 关键实时指标网格（4格）
    const kpiGrid = document.createElement("div");
    kpiGrid.className = "ops-hero-kpis";

    const makeKpi = (
      label,
      value,
      sub,
      { startedIso, clockPrefix, jobStartedIso } = {},
    ) => {
      const box = document.createElement("div");
      box.className = "ops-kpi-box";
      const lbl = document.createElement("div");
      lbl.className = "ops-kpi-label";
      lbl.textContent = label;
      const val = document.createElement("div");
      val.className = "ops-kpi-value mono";
      val.textContent = value;
      if (jobStartedIso) {
        val.dataset.jobStartedAt = jobStartedIso;
      }
      box.append(lbl, val);
      if (sub || startedIso) {
        const s = document.createElement("div");
        s.className = "ops-kpi-sub mono";
        if (startedIso) {
          s.dataset.startedAt = startedIso;
          s.dataset.clockPrefix = clockPrefix || "已耗时 ";
          s.textContent = `${clockPrefix || "已耗时 "}${formatClockElapsed(startedIso)}`;
        } else {
          s.textContent = sub;
        }
        box.appendChild(s);
      }
      return box;
    };

    const activeDoneUnits = activeStage
      ? (activeStage.succeeded || 0) + (activeStage.not_due || 0)
      : 0;
    const activeTotalUnits = activeStage?.total || 0;
    const activeTotalDays = activeStage?.total_sessions || 0;
    const activeTableHint = live?.business_table
      ? ` · 当前表 ${String(live.business_table).replace(/^stock\./, "")}`
      : "";
    const stageDaySub = activeStage
      ? (activeTotalDays > 0 && activeTotalUnits > activeTotalDays
          ? `已完成 ${formatInt(activeDoneUnits)} / ${formatInt(activeTotalUnits)} 单元（闭合 ${formatInt(activeStage.completed_sessions || 0)}/${formatInt(activeTotalDays)} 天）`
          : `已完成 ${formatInt(activeStage.completed_sessions || 0)} / ${formatInt(activeTotalDays)} 天`) +
        activeTableHint +
        (typeof activeStage.eta_seconds === "number"
          ? ` · 剩余约 ${formatSecondsShort(activeStage.eta_seconds)}`
          : "")
      : subDetail || `共 ${stages.length} 个阶段`;

    kpiGrid.append(
      makeKpi("当前执行阶段", currentStageLabel, stageDaySub),
      makeKpi(
        "正在处理交易日",
        currentDay,
        currentStartedIso
          ? ""
          : activeStage?.last_completed_session
            ? `上一日 ${activeStage.last_completed_session}`
            : "等待启动",
        isActive && currentStartedIso
          ? { startedIso: currentStartedIso, clockPrefix: "本交易日已跑 " }
          : {},
      ),
      makeKpi(
        "任务单元总进度",
        `${formatInt(completedUnits)} / ${formatInt(plannedUnits)}`,
        `已完成阶段 ${stages.filter((s) => getStageState(s) === "done").length} / ${stages.length}`,
      ),
      makeKpi(
        "累计运行时长",
        formatDurationMs(durationMs),
        job.updated_at ? `最近推进 ${formatTimeOnly(job.updated_at)}` : "—",
        isActive && (job.started_at || job.created_at)
          ? { jobStartedIso: job.started_at || job.created_at }
          : {},
      ),
    );

    hero.append(heroTop, barTrack, kpiGrid);

    const cacheStats = live?.source_cache_stats || null;
    const hasCacheStats =
      cacheStats &&
      ((cacheStats.cache_hits || 0) > 0 ||
        (cacheStats.cache_misses || 0) > 0 ||
        (cacheStats.pg_reused_units || 0) > 0);
    if (isActive && (subDetail || live?.baostock_quota || hasCacheStats)) {
      const subBar = document.createElement("div");
      subBar.className = "ops-hero-subbar mono";
      const parts = [];
      if (subDetail) parts.push(`实时子进度：${subDetail}`);
      if (hasCacheStats) {
        const hits = cacheStats.cache_hits || 0;
        const misses = cacheStats.cache_misses || 0;
        const pgReused = cacheStats.pg_reused_units || 0;
        const cacheParts = [];
        if (hits > 0 || misses > 0) {
          cacheParts.push(
            `本地缓存命中 ${formatInt(hits)} / 回源 ${formatInt(misses)}`,
          );
        }
        if (pgReused > 0) {
          cacheParts.push(`PG复用 ${formatInt(pgReused)} 单元`);
        }
        if (cacheParts.length > 0) parts.push(cacheParts.join(" · "));
      }
      if (
        live?.baostock_quota &&
        typeof live.baostock_quota.used_calls === "number"
      ) {
        parts.push(
          `BaoStock配额 ${formatInt(live.baostock_quota.used_calls)} / ${formatInt(live.baostock_quota.daily_limit)}`,
        );
      }
      subBar.textContent = parts.join("  ｜  ");
      hero.appendChild(subBar);
    }

    // B2: WAITING_RETRY 延时等待续跑控制条
    if (
      isActive &&
      live?.phase === "WAITING_RETRY" &&
      live?.retry_state?.waiting
    ) {
      const rs = live.retry_state;
      const retryBar = document.createElement("div");
      retryBar.className = "ops-hero-subbar ops-retry-bar";
      const infoSpan = document.createElement("span");
      infoSpan.className = "mono";
      infoSpan.textContent = `外部来源暂不可用，等待第 ${rs.attempt}/${rs.max_attempts} 次自动断点续跑（预计 ${formatTimeOnly(rs.next_retry_at)}）· ${rs.last_error_message || rs.last_error_code || ""}`;
      const btnWrap = document.createElement("div");
      btnWrap.style.display = "inline-flex";
      btnWrap.style.gap = "8px";
      btnWrap.style.marginLeft = "12px";
      const nowBtn = document.createElement("button");
      nowBtn.type = "button";
      nowBtn.className = "btn btn-sm btn-primary";
      nowBtn.textContent = "立即续跑";
      nowBtn.addEventListener("click", async () => {
        nowBtn.disabled = true;
        try {
          await triggerJobRetryNow();
          pollOnce();
        } finally {
          nowBtn.disabled = false;
        }
      });
      const cancelBtn = document.createElement("button");
      cancelBtn.type = "button";
      cancelBtn.className = "btn btn-sm";
      cancelBtn.textContent = "取消等待";
      cancelBtn.addEventListener("click", async () => {
        cancelBtn.disabled = true;
        try {
          await cancelWaitingJobRetry();
          pollOnce();
        } finally {
          cancelBtn.disabled = false;
        }
      });
      btnWrap.append(nowBtn, cancelBtn);
      retryBar.append(infoSpan, btnWrap);
      hero.appendChild(retryBar);
    }

    body.appendChild(hero);

    // 失败或部分未完成时醒目报错条（含分类、失败范围、已完成范围、可重试建议及大范围清空熔断确认入口）
    const errSummary = job.error_summary || null;
    if (errorText || errSummary?.has_error) {
      const errBox = document.createElement("div");
      errBox.className = "ops-error-banner text-sm";
      const displayErrText =
        errorText ||
        (errSummary?.error_code && errSummary?.message
          ? `[${errSummary.error_code}] ${errSummary.message}`
          : errSummary?.message || errSummary?.error_code || "存在未完成阶段");
      const isLargeInvalidationGuard =
        job.last_error_code === "LARGE_INVALIDATION_CONFIRMATION_REQUIRED" ||
        errSummary?.category === "CONFIRMATION_REQUIRED" ||
        String(displayErrText).includes(
          "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
        ) ||
        String(displayErrText).includes("安全熔断保护");
      if (isLargeInvalidationGuard) {
        const msgSpan = document.createElement("span");
        msgSpan.textContent = `⚠️ ${displayErrText}`;
        const confirmBtn = document.createElement("button");
        confirmBtn.type = "button";
        confirmBtn.className = "btn btn-sm btn-danger";
        confirmBtn.style.marginLeft = "12px";
        confirmBtn.textContent = "确认大范围清空并继续";
        const fpMatch = String(displayErrText).match(/invfp:[0-9a-f]{16}/i);
        const invalidationFingerprint = fpMatch ? fpMatch[0] : null;
        confirmBtn.addEventListener("click", () => {
          openConfirmModal({
            title: "⚠️ 确认继续执行大范围历史清空与重算",
            bodyText: `${displayErrText}\n\n点击「确认继续」将按以上确认指纹放行本次大范围历史下游清空并继续恢复原任务范围（若实际范围或对象变化将自动重新拦截）；若怀疑存在异常，请点击「取消」先排查。`,
            confirmLabel: "确认继续",
            cancelLabel: "取消（先排查）",
            danger: true,
            onConfirm: async () => {
              if (!job.job_id || !invalidationFingerprint) return;
              await startDataJob({
                resume_job_id: job.job_id,
                confirm_large_invalidation: true,
                large_invalidation_fingerprint: invalidationFingerprint,
              });
              pollOnce();
            },
          });
        });
        errBox.append(msgSpan, confirmBtn);
      } else {
        const topLine = document.createElement("div");
        const isContractNotComputed =
          errSummary?.category === "CONTRACT_NOT_COMPUTED";
        const retryPill = document.createElement("span");
        retryPill.className = `ops-stage-pill ${
          errSummary?.retryable || isContractNotComputed
            ? "is-incomplete"
            : "is-failed"
        }`;
        retryPill.style.marginRight = "8px";
        retryPill.textContent = isContractNotComputed
          ? "合同保留未计算"
          : errSummary?.category === "RATE_LIMIT_OR_RISK"
            ? "风控保护·勿频繁重试"
            : errSummary?.retryable
              ? "可断点续跑"
              : "需排查修复";
        const reasonSpan = document.createElement("span");
        reasonSpan.textContent = `${isContractNotComputed ? "合同边界说明" : "失败/未完原因"}：${displayErrText}`;
        topLine.append(retryPill, reasonSpan);
        errBox.appendChild(topLine);
        const metaParts = [];
        if (
          Array.isArray(errSummary?.failed_stages) &&
          errSummary.failed_stages.length > 0
        ) {
          const scopeText = errSummary.failed_stages
            .slice(0, 3)
            .map(
              (s) =>
                `${s.stage_label || s.stage_code}（${formatDateRange(s.first_session, s.last_session)}）`,
            )
            .join("、");
          metaParts.push(`受影响范围：${scopeText}`);
        }
        if (errSummary?.completed_summary) {
          metaParts.push(errSummary.completed_summary);
        }
        if (errSummary?.action_hint) {
          metaParts.push(`建议：${errSummary.action_hint}`);
        }
        if (metaParts.length > 0) {
          const hintLine = document.createElement("div");
          hintLine.className = "mono";
          hintLine.style.marginTop = "4px";
          hintLine.style.opacity = "0.9";
          hintLine.textContent = metaParts.join(" ｜ ");
          errBox.appendChild(hintLine);
        }
      }
      body.appendChild(errBox);
    }

    // 2. 最近实时完成流水（证明任务正在推进）
    const activity = Array.isArray(job.recent_activity)
      ? job.recent_activity
      : [];
    if (activity.length > 0) {
      const actWrap = document.createElement("div");
      actWrap.className = "ops-activity-strip";
      const actTitle = document.createElement("div");
      actTitle.className = "ops-activity-title";
      actTitle.textContent = "最近完成动态";
      const actList = document.createElement("div");
      actList.className = "ops-activity-list mono";
      for (const ev of activity.slice(0, 6)) {
        const chip = document.createElement("span");
        const isErr = ev.status === "FAILED" || ev.status === "INCOMPLETE";
        chip.className = `ops-activity-chip${isErr ? " is-err" : ""}`;
        const durTxt =
          typeof ev.duration_seconds === "number"
            ? ` (${formatSecondsShort(ev.duration_seconds)})`
            : "";
        chip.textContent = `${formatTimeOnly(ev.completed_at)} · ${ev.stage_label} ${ev.target_session}${durTxt}`;
        actList.appendChild(chip);
      }
      actWrap.append(actTitle, actList);
      body.appendChild(actWrap);
    }

    // 3. 分阶段详细进度卡片网格（运行中/异常置顶）
    const sortedStages = [...stages].sort((a, b) => {
      const rank = (s) => {
        const st = getStageState(s);
        if (st === "running") return 0;
        if (st === "failed" || st === "incomplete") return 1;
        if (st === "pending") return 2;
        return 3;
      };
      const diff = rank(a) - rank(b);
      return diff !== 0 ? diff : (a.stage_order ?? 99) - (b.stage_order ?? 99);
    });

    if (sortedStages.length > 0) {
      const counts = {
        done: 0,
        running: 0,
        failed: 0,
        incomplete: 0,
        pending: 0,
      };
      for (const st of sortedStages) {
        counts[getStageState(st)] += 1;
      }

      const toolbar = document.createElement("div");
      toolbar.className = "ops-stage-toolbar";

      const statsEl = document.createElement("div");
      statsEl.className = "ops-stage-stats text-sm";
      statsEl.innerHTML =
        `<span>共 <b>${sortedStages.length}</b> 阶段</span>` +
        `<span class="is-running">运行中 <b>${counts.running}</b></span>` +
        `<span class="is-done">已完成 <b>${counts.done}</b></span>` +
        (counts.failed > 0
          ? `<span class="is-failed">失败 <b>${counts.failed}</b></span>`
          : "") +
        (counts.incomplete > 0
          ? `<span class="is-incomplete">未完成 <b>${counts.incomplete}</b></span>`
          : "") +
        `<span>待执行 <b>${counts.pending}</b></span>`;

      const filterWrap = document.createElement("div");
      filterWrap.className = "ops-stage-filters";
      for (const [key, label] of [
        ["all", "全部"],
        ["active", "进行中/异常"],
        ["pending", "待执行"],
        ["done", "已完成"],
      ]) {
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = `ops-filter-btn${stageFilter === key ? " is-active" : ""}`;
        btn.textContent = label;
        btn.addEventListener("click", () => {
          stageFilter = key;
          renderJob(lastData);
        });
        filterWrap.appendChild(btn);
      }

      toolbar.append(statsEl, filterWrap);
      body.appendChild(toolbar);

      const visibleStages = sortedStages.filter((st) => {
        const s = getStageState(st);
        if (stageFilter === "active") {
          return s === "running" || s === "failed" || s === "incomplete";
        }
        if (stageFilter === "pending") return s === "pending";
        if (stageFilter === "done") return s === "done";
        return true;
      });

      if (visibleStages.length === 0) {
        const emptyHint = document.createElement("div");
        emptyHint.className = "ops-stage-empty text-sm text-secondary";
        emptyHint.textContent = "当前筛选条件下没有阶段。";
        body.appendChild(emptyHint);
      } else {
        const grid = document.createElement("div");
        grid.className = "ops-stage-grid";
        const onToggleGroup = (code) => {
          if (expandedGroups.has(code)) expandedGroups.delete(code);
          else expandedGroups.add(code);
          renderJob(lastData);
        };
        for (const st of visibleStages) {
          grid.appendChild(
            buildStageCard(st, { expandedGroups, onToggleGroup }),
          );
        }
        body.appendChild(grid);
      }
    }

    body.appendChild(
      createEvidenceBlock({
        summary: "任务详细元数据与首错信息（展开查看）",
        open: jobStatus === "FAILED",
        rows: [
          [
            "任务 ID / 模式",
            `#${jobId} / ${JOB_MODE_LABELS[job.mode] || job.mode}`,
          ],
          ["状态", statusLabel(job.status)],
          [
            "目标日期 / 截止日",
            `${job.target_session || "—"} / ${job.research_cutoff || "—"}`,
          ],
          [
            "单元进度",
            `${formatInt(completedUnits)} / ${formatInt(plannedUnits)}`,
          ],
          ["创建时间", formatTimestamp(job.created_at)],
          ["开始时间", formatTimestamp(job.started_at)],
          ["完成时间", formatTimestamp(job.completed_at || job.finished_at)],
          ["首错信息", errorText || "无"],
          [
            "错误分类 / 重试建议",
            errSummary?.has_error
              ? `${errSummary.category}（${
                  errSummary.category === "CONTRACT_NOT_COMPUTED"
                    ? "合同保留未计算，无需重试"
                    : errSummary.retryable
                      ? "可断点续跑"
                      : "不可盲目重试"
                }）${errSummary.action_hint ? ` · ${errSummary.action_hint}` : ""}`
              : "无异常",
          ],
        ],
      }),
    );

    updateLiveClocks();
  }

  async function pollOnce() {
    if (destroyed) return;
    clearTimeout(timer);
    if (ctrl) ctrl.abort();
    ctrl = new AbortController();

    try {
      const data = await fetchLatestDataJob({
        mode,
        includeProgress: 0,
        signal: ctrl.signal,
      });
      if (destroyed) return;
      backoffMs = 2000;
      lastRefreshAt = new Date();
      lastRefreshError = null;
      lastData = data;
      renderJob(data);

      const running = data?.running_job;
      const runningActive = isJobActive(running);
      const runningJobId = running?.job_id ?? running?.id ?? null;
      if (prevRunningId && !runningActive) {
        notifyBusinessDataUpdated({});
      }
      prevRunningId = runningActive ? runningJobId : null;

      if (runningActive && !document.hidden) {
        timer = setTimeout(pollOnce, 2000);
      }
    } catch (err) {
      if (err?.name === "AbortError" || destroyed) return;
      lastRefreshError = err;
      renderJob(lastData);
      backoffMs = Math.min(10000, backoffMs * 2);
      if (prevRunningId && !document.hidden) {
        timer = setTimeout(pollOnce, backoffMs);
      }
    }
  }

  const onVisibility = () => {
    if (!document.hidden && prevRunningId) {
      pollOnce();
    }
  };
  document.addEventListener("visibilitychange", onVisibility);
  const unsubscribeDate = subscribe("date-changing", loadResearchCoverage);
  const unsubscribeData = subscribe(
    "business-data-updated",
    loadResearchCoverage,
  );
  pollOnce();
  loadResearchCoverage();

  return {
    refresh: pollOnce,
    destroy() {
      destroyed = true;
      clearTimeout(timer);
      clearInterval(tickTimer);
      if (ctrl) ctrl.abort();
      coverageCtrl?.abort();
      unsubscribeDate();
      unsubscribeData();
      document.removeEventListener("visibilitychange", onVisibility);
    },
  };
}
