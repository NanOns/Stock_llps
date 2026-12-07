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
  fetchDataJobCapabilities,
  previewDataJobPlan,
  startDataJob,
} from "./data.js";
import { mountJobProgressPanel } from "./progress.js";

export function mount(root) {
  let destroyed = false;
  let ctrl = new AbortController();
  let progressHandle = null;
  let lastPlan = null;
  let caps = null;

  root.innerHTML = "";
  const header = document.createElement("div");
  header.className = "page-header";
  header.innerHTML =
    '<div class="page-header-left"><h1 class="page-title">数据日更</h1><span class="page-subtitle">自动判定连续日更、断档补齐、内部缺口或已完整无变化</span></div>';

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
  root.append(header, planPanel, progressHost);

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
      const resp = await previewDataJobPlan(
        { mode: "MANUAL_DAILY" },
        { signal: ctrl.signal },
      );
      if (destroyed) return;
      const plan = resp?.plan || resp || {};
      lastPlan = plan;
      planBody.innerHTML = "";

      const executable =
        Boolean(plan.executable) && Boolean(caps?.execution_authorized);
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

      planBody.appendChild(
        createEvidenceBlock({
          summary: `计划判定：${statusLabel(planKind)}（${executable ? "可执行" : "当前只读或无需执行"}）`,
          open: true,
          rows: [
            ["计划类别", statusLabel(planKind)],
            [
              "目标交易日",
              plan.target_session ||
                plan.research_cutoff ||
                caps?.effective_daily_cutoff ||
                caps?.research_cutoff ||
                "—",
            ],
            ["最新日期判定", resolutionText],
            [
              "计划执行单元",
              typeof plan.planned_unit_count === "number"
                ? `${plan.planned_unit_count} 项`
                : "—",
            ],
            [
              "服务写授权状态",
              caps?.execution_authorized
                ? "已授权"
                : `只读保护（${caps?.execution_reason || "未开启写授权"}）`,
            ],
            ["说明", summaryNote],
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
    if (!lastPlan || !caps?.execution_authorized) return;
    openConfirmModal({
      title: "确认启动一键数据日更",
      bodyText: "将按最新只读检查计划执行全链日更（已有合法事实不重复采集）。",
      confirmLabel: "启动日更",
      onConfirm: async () => {
        await startDataJob({ mode: "MANUAL_DAILY" });
        progressHandle?.refresh();
      },
    });
  });

  fetchDataJobCapabilities({ signal: ctrl.signal })
    .then((res) => {
      if (!destroyed) caps = res;
    })
    .catch(() => {});

  return {
    unmount() {
      destroyed = true;
      ctrl.abort();
      progressHandle?.destroy();
    },
  };
}
