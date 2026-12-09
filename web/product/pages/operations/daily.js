/**
 * 数据日更页面：
 * - 一键全链日更，不暴露逐模块复选或 N/M 参数
 * - 先走 /api/product/data-jobs/plan 只读检查计划，再按后端授权启用启动按钮
 */

import { createEvidenceBlock } from "../../components/evidence.js";
import { openConfirmModal } from "../../components/modal.js";
import { createStatusView } from "../../components/status-view.js";
import { statusLabel } from "../../core/labels.js";
import {
  fetchDailyScheduleStatus,
  fetchDataJobCapabilities,
  previewDataJobPlan,
  startDataJob,
  updateDailyScheduleSettings,
} from "./data.js";
import { mountJobProgressPanel } from "./progress.js";

const LARGE_RECOMPUTE_GUARD_DAYS = 15;

function summarizePlanPendingScope(plan) {
  const daySet = new Set();
  const stageSet = new Set();
  if (Array.isArray(plan?.stage_units)) {
    for (const u of plan.stage_units) {
      if (!u || u.status !== "NOT_STARTED") continue;
      if (u.target_session) daySet.add(String(u.target_session));
      if (u.stage_code) stageSet.add(String(u.stage_code).split(":", 1)[0]);
    }
  }
  if (
    daySet.size === 0 &&
    Array.isArray(plan?.daily_scope_summary?.missing_sessions)
  ) {
    for (const d of plan.daily_scope_summary.missing_sessions) {
      if (d) daySet.add(String(d));
    }
  }
  const days = Array.from(daySet).sort();
  return {
    dayCount: days.length,
    firstSession: days[0] || null,
    lastSession: days[days.length - 1] || null,
    stageCount: stageSet.size,
  };
}

export function mount(root) {
  let destroyed = false;
  let ctrl = new AbortController();
  let progressHandle = null;
  let lastPlan = null;
  let caps = null;
  let capsPromise = null;

  function ensureCapabilities({ force = false } = {}) {
    if (!force && caps) return Promise.resolve(caps);
    if (!force && capsPromise) return capsPromise;
    const pending = fetchDataJobCapabilities({ signal: ctrl.signal })
      .then((res) => {
        if (!destroyed) caps = res;
        return res;
      })
      .catch(() => null)
      .finally(() => {
        if (capsPromise === pending) capsPromise = null;
      });
    capsPromise = pending;
    return pending;
  }

  root.innerHTML = "";
  const header = document.createElement("div");
  header.className = "page-header";
  header.innerHTML =
    '<div class="page-header-left"><h1 class="page-title">数据日更</h1><span class="page-subtitle">自动判定连续日更、断档补齐、内部缺口或已完整无变化</span></div>';

  const schedulePanel = document.createElement("div");
  schedulePanel.className = "panel";
  const scheduleHead = document.createElement("div");
  scheduleHead.className = "panel-header";
  scheduleHead.innerHTML = '<h3 class="panel-title">盘后定时自动日更</h3>';

  const scheduleTools = document.createElement("div");
  scheduleTools.className = "panel-tools ops-schedule-tools";

  const scheduleBadge = document.createElement("span");
  scheduleBadge.className = "ops-stage-pill is-pending";
  scheduleBadge.textContent = "加载中…";

  const switchLabel = document.createElement("label");
  switchLabel.className = "ops-switch";
  switchLabel.title = "开启或关闭盘后定时自动日更";
  const switchInput = document.createElement("input");
  switchInput.type = "checkbox";
  switchInput.disabled = true;
  const switchTrack = document.createElement("span");
  switchTrack.className = "ops-switch-track";
  const switchText = document.createElement("span");
  switchText.className = "ops-switch-text";
  switchText.textContent = "定时开关";
  switchLabel.append(switchInput, switchTrack, switchText);

  scheduleTools.append(scheduleBadge, switchLabel);
  scheduleHead.appendChild(scheduleTools);

  const scheduleBody = document.createElement("div");
  scheduleBody.className = "panel-body ops-form-body";

  const scheduleRow = document.createElement("div");
  scheduleRow.className = "ops-input-row";

  const timeLabel = document.createElement("label");
  timeLabel.className = "filter-field";
  timeLabel.textContent = "每日触发时间（北京时间，不早于 18:30）";
  const timeInput = document.createElement("input");
  timeInput.type = "time";
  timeInput.min = "18:30";
  timeInput.max = "23:59";
  timeInput.value = "18:35";
  timeInput.className = "input-sm";
  timeLabel.appendChild(timeInput);

  const saveTimeBtn = document.createElement("button");
  saveTimeBtn.type = "button";
  saveTimeBtn.className = "btn btn-sm";
  saveTimeBtn.textContent = "保存触发时间";
  saveTimeBtn.disabled = true;

  scheduleRow.append(timeLabel, saveTimeBtn);

  const scheduleInfo = document.createElement("div");
  scheduleInfo.className = "ops-local-summary";
  scheduleInfo.textContent = "正在读取定时日更配置…";

  scheduleBody.append(scheduleRow, scheduleInfo);
  schedulePanel.append(scheduleHead, scheduleBody);

  const planPanel = document.createElement("div");
  planPanel.className = "panel";
  const planHead = document.createElement("div");
  planHead.className = "panel-header";
  planHead.innerHTML = '<h3 class="panel-title">本次更新计划检查</h3>';

  const tools = document.createElement("div");
  tools.className = "panel-tools";
  const checkBtn = document.createElement("button");
  checkBtn.type = "button";
  checkBtn.className = "btn btn-sm";
  checkBtn.textContent = "检查更新计划";
  const startBtn = document.createElement("button");
  startBtn.type = "button";
  startBtn.className = "btn btn-sm btn-primary";
  startBtn.textContent = "开始一键日更";
  startBtn.disabled = true;
  tools.append(checkBtn, startBtn);
  planHead.appendChild(tools);

  const planBody = document.createElement("div");
  planBody.className = "panel-body";
  planBody.appendChild(
    createStatusView({
      kind: "empty",
      inline: true,
      title: "点击「检查更新计划」以只读方式核对官方交易日与模块水位。",
    }),
  );
  planPanel.append(planHead, planBody);

  const progressHost = document.createElement("div");
  root.append(header, schedulePanel, planPanel, progressHost);

  progressHandle = mountJobProgressPanel(progressHost, {
    mode: "MANUAL_DAILY",
  });

  async function runPlanCheck() {
    planBody.innerHTML = "";
    planBody.appendChild(
      createStatusView({
        kind: "loading",
        inline: true,
        title: "正在生成日更只读计划…",
      }),
    );
    startBtn.disabled = true;
    try {
      const [resp] = await Promise.all([
        previewDataJobPlan({ mode: "MANUAL_DAILY" }, { signal: ctrl.signal }),
        ensureCapabilities(),
      ]);
      if (destroyed) return;
      const plan = resp?.plan || resp || {};
      lastPlan = plan;
      planBody.innerHTML = "";

      const planAuthorized =
        caps != null
          ? Boolean(caps.execution_authorized)
          : !(
              Array.isArray(plan.blocked_reasons) &&
              plan.blocked_reasons.includes("DATA_EXECUTION_NOT_AUTHORIZED")
            );
      const executable = Boolean(plan.executable) && planAuthorized;
      startBtn.disabled = !executable;

      const planKind =
        plan.daily_scope_summary?.kind ||
        plan.daily_plan_kind ||
        plan.plan_kind ||
        plan.status;
      const blockedReasons = Array.isArray(plan.blocked_reasons)
        ? plan.blocked_reasons.join("；")
        : "";
      const cutoffInfo =
        plan.daily_cutoff_resolution || caps?.daily_cutoff_resolution || null;
      const resolutionText = cutoffInfo
        ? cutoffInfo.resolution_source === "BAOSTOCK_PROBE" ||
          cutoffInfo.resolution_source === "BAOSTOCK_PROBE_CACHED"
          ? `代表股探测（${cutoffInfo.probe?.probe_symbol_name || "代表股"}${cutoffInfo.probe?.probe_symbol ? ` ${cutoffInfo.probe.probe_symbol}` : ""} 双坐标最新：${cutoffInfo.probe_session_iso || cutoffInfo.effective_session_iso || "—"}）`
          : cutoffInfo.resolution_source === "CLOCK_1830_FALLBACK"
            ? `18:30 时钟回退（探测异常：${cutoffInfo.probe?.error_message || "暂不可用"}）`
            : cutoffInfo.resolution_source === "PINNED_CUTOFF"
              ? `锁定截止日模式（${cutoffInfo.effective_session_iso || "—"}）`
              : `18:30 时钟门槛（${cutoffInfo.clock_session_iso || "—"}）`
        : "—";
      const summaryNote =
        plan.reason ||
        plan.daily_scope_summary?.reason ||
        plan.summary ||
        plan.message ||
        blockedReasons ||
        cutoffInfo?.reason ||
        (plan.intraday_cutoff_adjusted
          ? `当前早于 18:30 缓冲门槛或非交易日，目标日已自动对齐至最近可用交易日 ${plan.target_session || plan.research_cutoff || "—"}`
          : "—");
      const researchScope = plan.daily_scope_summary;

      const planTiming = plan.plan_timing || null;
      let timingText = "—";
      if (planTiming) {
        const modeTag = planTiming.plan_cache_hit
          ? "服务端缓存命中"
          : "服务端实时检查";
        const totalMs = Math.round(Number(planTiming.total_elapsed_ms || 0));
        const pgMs = Math.round(Number(planTiming.pg_plan_elapsed_ms || 0));
        const probeText = planTiming.source_probe_performed
          ? `${Math.round(Number(planTiming.source_probe_elapsed_ms || 0))}ms`
          : "未执行";
        timingText = `${modeTag} ${totalMs}ms（本地 PG/缓存 ${pgMs}ms ｜ 外部来源探测 ${probeText}，不含浏览器等待）`;
      }

      const pendingScope = summarizePlanPendingScope(plan);
      const pendingDaysText =
        pendingScope.dayCount > 0
          ? `${pendingScope.dayCount} 个交易日（${pendingScope.firstSession}${
              pendingScope.lastSession &&
              pendingScope.lastSession !== pendingScope.firstSession
                ? ` ～ ${pendingScope.lastSession}`
                : ""
            }）${
              pendingScope.dayCount >= LARGE_RECOMPUTE_GUARD_DAYS
                ? " ⚠️ 触发大范围重算保护"
                : ""
            }`
          : "0 天（无需补算）";

      const depBoundaryText =
        plan.status === "BLOCKED_INPUT_UNAVAILABLE" || blockedReasons
          ? `必要依赖受阻（${blockedReasons || summaryNote}）`
          : planKind === "NO_CHANGE"
            ? "当日已完整、无待补缺口"
            : planKind === "INTERNAL_GAP_FILL" ||
                planKind === "GAP_FILL" ||
                pendingScope.dayCount > 1
              ? `当日可运行（含历史/连续缺口共 ${pendingScope.dayCount} 天，按现行自动补缺策略顺序补齐）`
              : executable
                ? "当日可运行（必要依赖已就绪）"
                : statusLabel(planKind);

      planBody.appendChild(
        createEvidenceBlock({
          summary: `计划判定：${statusLabel(planKind)}（${executable ? "可执行" : "当前只读或无需执行"}）`,
          open: true,
          rows: [
            ["计划类别", statusLabel(planKind)],
            ["依赖与缺口状态", depBoundaryText],
            [
              "目标交易日",
              plan.target_session ||
                plan.research_cutoff ||
                caps?.effective_daily_cutoff ||
                caps?.research_cutoff ||
                "—",
            ],
            ["待算交易日范围", pendingDaysText],
            ["最新日期判定", resolutionText],
            ["检查耗时拆分", timingText],
            [
              "计划执行单元",
              typeof plan.planned_unit_count === "number"
                ? `${plan.planned_unit_count} 项`
                : "—",
            ],
            [
              "服务写授权状态",
              planAuthorized
                ? "已授权"
                : caps == null
                  ? "未获取到服务授权状态（请重试检查）"
                  : `只读保护（${caps?.execution_reason || "未开启写授权"}）`,
            ],
            ["说明", summaryNote],
            ...(researchScope
              ? [
                  ["已到期季报检查数", researchScope.fundamental_due_checks],
                  [
                    "已存季报派生待补",
                    researchScope.fund_change_pending ? "有待补记录" : null,
                  ],
                  ["估值待补会话", researchScope.valuation_pending_session],
                  ["财务计划检查", researchScope.fundamental_plan_error],
                  ["涨停专题计划检查", researchScope.limit_scope_error],
                ]
              : []),
          ],
        }),
      );
    } catch (err) {
      if (err?.name === "AbortError" || destroyed) return;
      planBody.innerHTML = "";
      planBody.appendChild(
        createStatusView({
          kind: "error",
          inline: true,
          title: "日更计划检查失败",
          detail: err.message,
          actionLabel: "重试",
          onAction: runPlanCheck,
        }),
      );
    }
  }

  checkBtn.addEventListener("click", runPlanCheck);
  startBtn.addEventListener("click", () => {
    const canStart =
      Boolean(lastPlan?.executable) &&
      (caps != null
        ? Boolean(caps.execution_authorized)
        : !(
            Array.isArray(lastPlan?.blocked_reasons) &&
            lastPlan.blocked_reasons.includes("DATA_EXECUTION_NOT_AUTHORIZED")
          ));
    if (!lastPlan || !canStart) return;
    const scope = summarizePlanPendingScope(lastPlan);
    if (scope.dayCount >= LARGE_RECOMPUTE_GUARD_DAYS) {
      const warnNode = document.createElement("div");
      warnNode.style.display = "flex";
      warnNode.style.flexDirection = "column";
      warnNode.style.gap = "8px";
      const p1 = document.createElement("div");
      p1.textContent = `检测到本次日更计划将重新计算/补齐 ${scope.dayCount} 个交易日（${scope.firstSession} ～ ${scope.lastSession}，涉及 ${scope.stageCount || "多个"} 个阶段），已超过单次常规保护阈值（${LARGE_RECOMPUTE_GUARD_DAYS} 天）。`;
      const p2 = document.createElement("div");
      p2.className = "text-muted text-sm";
      p2.textContent =
        "正常盘后日更通常仅处理 1～2 个交易日。如果本次并非你预期的历史大范围补算或清空重算，可能是未覆盖到的除权换基或上游边界问题导致，继续执行耗时极长。请确认是否继续？";
      warnNode.append(p1, p2);
      openConfirmModal({
        title: "⚠️ 大范围历史重算保护提醒",
        bodyNode: warnNode,
        confirmLabel: "确认继续执行",
        cancelLabel: "取消（先排查）",
        danger: true,
        onConfirm: async () => {
          await startDataJob({
            mode: "MANUAL_DAILY",
          });
          progressHandle?.refresh();
        },
      });
      return;
    }
    openConfirmModal({
      title: "确认启动一键数据日更",
      bodyText:
        "将按最新只读检查计划执行全链日更（已有合法事实不重复采集；若运行中触发大范围历史清空将自动熔断并提示确认）。",
      confirmLabel: "启动日更",
      onConfirm: async () => {
        await startDataJob({ mode: "MANUAL_DAILY" });
        progressHandle?.refresh();
      },
    });
  });

  function formatTriggerTimeText(isoText) {
    if (!isoText) return "—";
    return String(isoText)
      .replace("T", " ")
      .replace(/\+08:00$/, "（北京时间）");
  }

  function renderScheduleState(ds, errorMsg = "") {
    if (errorMsg) {
      scheduleBadge.className = "ops-stage-pill is-failed";
      scheduleBadge.textContent = "读取异常";
      scheduleInfo.textContent = errorMsg;
      return;
    }
    const enabled = Boolean(ds?.enabled);
    const authorized = Boolean(ds?.execution_authorized);
    switchInput.checked = enabled;
    switchInput.disabled = false;
    saveTimeBtn.disabled = false;
    if (ds?.trigger_time) {
      timeInput.value = ds.trigger_time;
    }
    if (!enabled) {
      scheduleBadge.className = "ops-stage-pill is-pending";
      scheduleBadge.textContent = "已关闭";
    } else if (!authorized) {
      scheduleBadge.className = "ops-stage-pill is-incomplete";
      scheduleBadge.textContent = "已开启（只读保护）";
    } else {
      scheduleBadge.className = "ops-stage-pill is-done";
      scheduleBadge.textContent = "已开启";
    }

    const parts = [];
    if (!enabled) {
      parts.push("当前已关闭自动定时日更，仅支持下方手动触发。");
    } else if (!authorized) {
      parts.push(
        "开关已保存为开启，但当前服务未开启写授权（--authorize-data-jobs），暂不会自动启动。",
      );
    } else {
      parts.push(
        `每个官方交易日 ${ds.trigger_time || "18:35"} 后自动核对计划并在有新增交易日时启动全链日更。`,
      );
    }
    if (enabled && ds?.next_trigger_at) {
      parts.push(`下次预计检查：${formatTriggerTimeText(ds.next_trigger_at)}`);
    }
    if (ds?.last_message) {
      parts.push(`最近状态：${ds.last_message}`);
    }
    scheduleInfo.textContent = parts.join(" ｜ ");
  }

  async function persistSchedule(nextEnabled, nextTime) {
    switchInput.disabled = true;
    saveTimeBtn.disabled = true;
    try {
      const resp = await updateDailyScheduleSettings(
        {
          enabled: nextEnabled,
          trigger_time: nextTime,
        },
        { signal: ctrl.signal },
      );
      if (destroyed) return;
      renderScheduleState(resp?.daily_schedule || resp);
    } catch (err) {
      if (err?.name === "AbortError" || destroyed) return;
      scheduleInfo.textContent = `保存定时日更设置失败：${err.message || err}`;
      switchInput.disabled = false;
      saveTimeBtn.disabled = false;
      // 恢复后端最新值，避免开关状态与持久化脱节
      fetchDailyScheduleStatus({ signal: ctrl.signal })
        .then((res) => {
          if (!destroyed) renderScheduleState(res?.daily_schedule || res);
        })
        .catch(() => {});
    }
  }

  switchInput.addEventListener("change", () => {
    persistSchedule(switchInput.checked, timeInput.value || "18:35");
  });

  saveTimeBtn.addEventListener("click", () => {
    persistSchedule(switchInput.checked, timeInput.value || "18:35");
  });

  fetchDailyScheduleStatus({ signal: ctrl.signal })
    .then((res) => {
      if (!destroyed) renderScheduleState(res?.daily_schedule || res);
    })
    .catch((err) => {
      if (err?.name !== "AbortError" && !destroyed) {
        renderScheduleState(
          null,
          `读取定时日更配置失败：${err.message || err}`,
        );
      }
    });

  ensureCapabilities();

  return {
    unmount() {
      destroyed = true;
      ctrl.abort();
      progressHandle?.destroy();
    },
  };
}
