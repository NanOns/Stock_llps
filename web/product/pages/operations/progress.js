/**
 * 运营任务轻量进度面板与自适应轮询控制器：
 * - 默认使用 include_progress=0 轻摘要（后端仍返回 unit_counts / stage_summary / live_progress）
 * - 仅在任务 RUNNING/PENDING/QUEUED 时轮询；完成/失败/离开页面/标签页隐藏立即停轮询
 * - 任务从运行中变为完成或失败时，自动通知全局失效业务读缓存
 */

import { createEvidenceBlock } from "../../components/evidence.js";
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
  fetchLatestDataJob,
  fetchResearchAutoStatus,
  fetchValuationCoverage,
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

function resolveCurrentStageText(job, live) {
  if (live?.stage_label || live?.stage_code) {
    return live.stage_label || live.stage_code;
  }
  if (job?.current_stage) {
    return job.current_stage;
  }
  const stages = Array.isArray(job?.stage_summary) ? job.stage_summary : [];
  const runningStage = stages.find((s) => (s.running || 0) > 0);
  if (runningStage) {
    return runningStage.stage_label || runningStage.stage_code;
  }
  const failedStage = stages.find((s) => (s.failed || 0) > 0);
  if (failedStage) {
    return `${failedStage.stage_label || failedStage.stage_code}（失败）`;
  }
  if (String(job?.status || "").toUpperCase() === "COMPLETED") {
    return "全部阶段已完成";
  }
  const incompleteStage = stages.find((s) => (s.incomplete || 0) > 0);
  if (incompleteStage) {
    return `${incompleteStage.stage_label || incompleteStage.stage_code}（未完成）`;
  }
  return "—";
}

function resolveErrorText(job) {
  const code = job?.last_error_code || "";
  const msg =
    job?.last_error_message || job?.first_error || job?.error_message || "";
  if (code && msg) return `[${code}] ${msg}`;
  return msg || code || "";
}

function formatTimestamp(raw) {
  if (!raw) return "—";
  const str = String(raw);
  return str.replace("T", " ").replace(/\.\d+/, "").replace("+08:00", "");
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
 * 避免宽屏下数十条同名阶段刷屏。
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
      entry.children.push(st);
    } else {
      result.push(st);
    }
  }
  return result;
}

function buildStageCard(st, { expandedGroups, onToggleGroup }) {
  const state = getStageState(st);
  const done = (st.succeeded || 0) + (st.not_due || 0);
  const total = st.total || 0;
  const pct = total > 0 ? Math.min(100, Math.round((done / total) * 100)) : 0;

  const card = document.createElement("div");
  card.className = `ops-stage-card is-${state}`;

  const top = document.createElement("div");
  top.className = "ops-stage-card-top";

  const titleWrap = document.createElement("div");
  titleWrap.className = "ops-stage-title-wrap";

  const dot = document.createElement("span");
  dot.className = `ops-stage-dot is-${state}`;
  dot.title =
    state === "running"
      ? "运行中"
      : state === "done"
        ? "已完成"
        : state === "failed"
          ? "失败"
          : state === "incomplete"
            ? "未完成"
            : "待执行";

  const nameEl = document.createElement("span");
  nameEl.className = "ops-stage-name";
  const hasChildren = Array.isArray(st.children) && st.children.length > 0;
  nameEl.textContent = hasChildren
    ? `${st.stage_label}（${st.children.length}项规则）`
    : st.stage_label || st.stage_code;
  nameEl.title = nameEl.textContent;

  titleWrap.append(dot, nameEl);

  const badgeWrap = document.createElement("div");
  badgeWrap.className = "ops-stage-badge-wrap mono";

  if (state === "running") {
    const b = document.createElement("span");
    b.className = "ops-stage-pill is-running";
    b.textContent = `运行中 ${formatInt(st.running)}`;
    badgeWrap.appendChild(b);
  } else if (state === "failed") {
    const b = document.createElement("span");
    b.className = "ops-stage-pill is-failed";
    b.textContent = `失败 ${formatInt(st.failed)}`;
    badgeWrap.appendChild(b);
  } else if (state === "incomplete") {
    const b = document.createElement("span");
    b.className = "ops-stage-pill is-incomplete";
    b.textContent = `未完成 ${formatInt(st.incomplete)}`;
    badgeWrap.appendChild(b);
  } else if (state === "done") {
    const b = document.createElement("span");
    b.className = "ops-stage-pill is-done";
    b.textContent = "已完成";
    badgeWrap.appendChild(b);
  }

  const countEl = document.createElement("span");
  countEl.className = "ops-stage-count";
  countEl.textContent = `${formatInt(done)} / ${formatInt(total)}`;
  badgeWrap.appendChild(countEl);

  top.append(titleWrap, badgeWrap);

  const bottom = document.createElement("div");
  bottom.className = "ops-stage-card-bottom";

  const rangeEl = document.createElement("span");
  rangeEl.className = "ops-stage-range mono";
  rangeEl.textContent = formatDateRange(st.first_session, st.last_session);

  const miniTrack = document.createElement("div");
  miniTrack.className = "ops-mini-track";
  const miniFill = document.createElement("div");
  miniFill.className = `ops-mini-fill is-${state}`;
  miniFill.style.width = `${pct}%`;
  miniTrack.appendChild(miniFill);

  bottom.append(rangeEl, miniTrack);
  card.append(top, bottom);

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

    if (isOpen) {
      const childWrap = document.createElement("div");
      childWrap.className = "ops-stage-children";
      for (const child of st.children) {
        const cState = getStageState(child);
        const cDone = (child.succeeded || 0) + (child.not_due || 0);
        const cTotal = child.total || 0;
        const cRow = document.createElement("div");
        cRow.className = `ops-stage-child-row is-${cState}`;
        const suffix =
          String(child.stage_code || "").split(":")[1] ||
          child.stage_label ||
          "";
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

        if (zhLabel && suffix) {
          const cCode = document.createElement("span");
          cCode.className = "ops-stage-child-code mono";
          cCode.textContent = suffix;
          cCode.title = suffix;
          cTitleBox.appendChild(cCode);
        }

        cLeft.append(cDot, cTitleBox);

        const cStat = document.createElement("span");
        cStat.className = "ops-stage-child-stat mono";
        cStat.textContent = `${formatInt(cDone)} / ${formatInt(cTotal)}`;

        cRow.append(cLeft, cStat);
        childWrap.appendChild(cRow);
      }
      card.appendChild(childWrap);
    }
  }

  return card;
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
  let ctrl = null;
  let coverageCtrl = null;
  let prevRunningId = null;
  let backoffMs = 2000;
  let stageFilter = "all"; // all | active
  let lastData = null;
  let lastRefreshAt = null;
  let lastRefreshError = null;
  const expandedGroups = new Set();

  container.innerHTML = "";
  const panel = document.createElement("div");
  panel.className = "panel";

  const head = document.createElement("div");
  head.className = "panel-header";
  const title = document.createElement("h3");
  title.className = "panel-title";
  title.textContent = `最近${JOB_MODE_LABELS[mode] || mode}任务状态`;
  const refreshBtn = document.createElement("button");
  refreshBtn.type = "button";
  refreshBtn.className = "btn btn-sm";
  refreshBtn.textContent = "刷新状态";
  refreshBtn.addEventListener("click", () => {
    pollOnce();
    loadResearchCoverage();
  });
  head.append(title, refreshBtn);

  const body = document.createElement("div");
  body.className = "panel-body";
  body.appendChild(
    createStatusView({
      kind: "loading",
      inline: true,
      title: "正在读取最新任务摘要…",
    }),
  );
  const coverageHost = document.createElement("div");
  coverageHost.className = "panel-body";
  panel.append(head, body, coverageHost);
  container.appendChild(panel);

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
            ? "状态刷新失败，以下为上次结果"
            : "状态读取失败",
          detail: lastRefreshAt
            ? `最后刷新 ${lastRefreshAt.toLocaleTimeString("zh-CN")} · ${error.message}`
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
          title: `当前有另一模式任务运行中（${JOB_MODE_LABELS[running.mode] || running.mode}${runningId ? ` #${runningId}` : ""}）`,
          detail:
            describeDirectoryProgress(running.live_progress) ||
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
    const live =
      job.live_progress ||
      (running && runningId === jobId ? running.live_progress : null) ||
      null;
    const plannedUnits = resolvePlannedUnits(job);
    const completedUnits = resolveCompletedUnits(job);
    const durationMs = resolveDurationMs(job);
    const stageText = resolveCurrentStageText(job, live);
    const errorText = resolveErrorText(job);
    const pct =
      plannedUnits && plannedUnits > 0 && completedUnits !== null
        ? Math.min(
            100,
            Math.max(0, Math.round((completedUnits / plannedUnits) * 100)),
          )
        : jobStatus === "COMPLETED"
          ? 100
          : 0;

    const summary = document.createElement("div");
    summary.className = "ops-job-summary";
    const tag = document.createElement("span");
    tag.className = statusTagClass(job.status);
    tag.textContent = statusLabel(job.status);

    const meta = document.createElement("span");
    meta.className = "text-sm text-secondary mono";
    meta.textContent = `任务 #${String(jobId).slice(0, 8)} · 目标日: ${job.target_session || "—"} · 已完成任务单元 ${formatInt(completedUnits)} / ${formatInt(plannedUnits)} · 耗时 ${formatDurationMs(durationMs)}`;

    summary.append(tag, meta);
    body.appendChild(summary);

    // 可视化总进度条
    const barWrap = document.createElement("div");
    barWrap.className = "ops-progress-bar-wrap";
    const track = document.createElement("div");
    track.className = "ops-progress-track";
    const fill = document.createElement("div");
    fill.className = `ops-progress-fill${isJobActive(job) ? " is-running" : ""}${jobStatus === "FAILED" ? " is-failed" : ""}${jobStatus === "COMPLETED" ? " is-completed" : ""}`;
    fill.style.width = `${pct}%`;
    track.appendChild(fill);
    const pctLabel = document.createElement("span");
    pctLabel.className = "ops-progress-pct mono";
    pctLabel.textContent = `${pct}%`;
    barWrap.append(track, pctLabel);
    body.appendChild(barWrap);

    // 运行中实时子进度提示
    if (isJobActive(job) && live) {
      const liveBox = document.createElement("div");
      liveBox.className = "ops-live-banner text-sm";
      const liveParts = [];
      liveParts.push(`当前执行：${stageText}`);
      const directoryText = describeDirectoryProgress(live);
      if (directoryText) {
        liveParts.push(directoryText);
      } else if (live.session_range || live.current_session) {
        liveParts.push(`交易日：${live.session_range || live.current_session}`);
      }
      if (
        live.stage_code === "SOURCE_BAOSTOCK_PRICES" &&
        typeof live.processed_symbols === "number" &&
        typeof live.total_symbols === "number" &&
        live.total_symbols > 0
      ) {
        const coordLabel =
          live.coordinate === "RAW_UNADJUSTED"
            ? "未复权"
            : live.coordinate === "FORWARD_ADJUSTED"
              ? "前复权"
              : live.coordinate || "";
        const batchPart =
          typeof live.batch_index === "number" &&
          typeof live.total_batches === "number"
            ? `（第 ${formatInt(live.batch_index)}/${formatInt(live.total_batches)} 批）`
            : "";
        liveParts.push(
          `${coordLabel ? `${coordLabel} ` : ""}${formatInt(live.processed_symbols)} / ${formatInt(live.total_symbols)} 只${batchPart}`,
        );
      }
      if (live.detail || live.message) {
        liveParts.push(String(live.detail || live.message));
      }
      const lastActivity = Math.max(
        Date.parse(live.updated_at) || 0,
        Date.parse(job.updated_at) || 0,
      );
      if (lastActivity) {
        const activityTime = new Date(lastActivity).toLocaleTimeString("zh-CN");
        liveParts.push(
          (lastRefreshAt?.getTime() ?? lastActivity) - lastActivity >= 120000
            ? `自 ${activityTime} 起暂无新进展`
            : `最近活动 ${activityTime}`,
        );
      }
      if (
        live.baostock_quota &&
        typeof live.baostock_quota.used_calls === "number"
      ) {
        liveParts.push(
          `BaoStock 今日配额：已用 ${formatInt(live.baostock_quota.used_calls)} / ${formatInt(live.baostock_quota.daily_limit)}`,
        );
      }
      liveBox.textContent = liveParts.join(" ｜ ") || "任务正在后台执行中…";
      body.insertBefore(liveBox, barWrap);
    }

    // 失败时直接展示醒目错误信息
    if (errorText) {
      const errBox = document.createElement("div");
      errBox.className = "ops-error-banner text-sm";
      errBox.textContent = `失败原因：${errorText}`;
      body.appendChild(errBox);
    }

    // 分阶段进度卡片网格（双栏自适应 + 同族规则聚合 + 状态筛选）
    const rawStages = Array.isArray(job.stage_summary) ? job.stage_summary : [];
    const stages = aggregateStages(rawStages).sort(
      (a, b) => Number(b.running > 0) - Number(a.running > 0),
    );
    if (stages.length > 0) {
      const counts = {
        done: 0,
        running: 0,
        failed: 0,
        incomplete: 0,
        pending: 0,
      };
      for (const st of stages) {
        counts[getStageState(st)] += 1;
      }

      const toolbar = document.createElement("div");
      toolbar.className = "ops-stage-toolbar";

      const statsEl = document.createElement("div");
      statsEl.className = "ops-stage-stats text-sm";
      statsEl.innerHTML =
        `<span>共 <b>${stages.length}</b> 阶段</span>` +
        `<span class="is-done">已完成 <b>${counts.done}</b></span>` +
        (counts.running > 0
          ? `<span class="is-running">运行中 <b>${counts.running}</b></span>`
          : "") +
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
        ["all", "全部阶段"],
        ["active", "仅看进行中/异常"],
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

      const visibleStages =
        stageFilter === "active"
          ? stages.filter((st) => {
              const s = getStageState(st);
              return s === "running" || s === "failed" || s === "incomplete";
            })
          : stages;

      if (visibleStages.length === 0) {
        const emptyHint = document.createElement("div");
        emptyHint.className = "ops-stage-empty text-sm text-secondary";
        emptyHint.textContent = "当前没有进行中或异常阶段。";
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
        ],
      }),
    );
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
      if (ctrl) ctrl.abort();
      coverageCtrl?.abort();
      unsubscribeDate();
      unsubscribeData();
      document.removeEventListener("visibilitychange", onVisibility);
    },
  };
}
