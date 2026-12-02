/**
 * 运营任务轻量进度面板与自适应轮询控制器：
 * - 默认使用 include_progress=0 轻摘要
 * - 仅在任务 RUNNING 时轮询；完成/失败/离开页面/标签页隐藏立即停轮询
 * - 任务从运行中变为完成时，自动通知全局失效业务读缓存
 */

import { createEvidenceBlock } from "../../components/evidence.js";
import { createStatusView } from "../../components/status-view.js";
import { formatDurationMs, formatInt } from "../../core/format.js";
import {
  JOB_MODE_LABELS,
  statusLabel,
  statusTagClass,
} from "../../core/labels.js";
import { notifyBusinessDataUpdated, setRunningJob } from "../../core/state.js";
import { fetchLatestDataJob } from "./data.js";

export function mountJobProgressPanel(container, { mode }) {
  let destroyed = false;
  let timer = null;
  let ctrl = null;
  let prevRunningId = null;
  let backoffMs = 2000;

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
  refreshBtn.addEventListener("click", () => pollOnce());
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
  panel.append(head, body);
  container.appendChild(panel);

  function renderJob(data, error = null) {
    body.innerHTML = "";
    if (error) {
      body.appendChild(
        createStatusView({
          kind: "error",
          inline: true,
          title: "状态读取失败，若已有后台任务则可能仍在运行",
          detail: error.message,
          actionLabel: "重试",
          onAction: () => pollOnce(),
        }),
      );
      return;
    }

    const job = data?.job || null;
    const running = data?.running_job || null;
    setRunningJob(running);

    const runningId = running?.job_id ?? running?.id ?? "";
    if (running && running.mode !== mode) {
      body.appendChild(
        createStatusView({
          kind: "unknown",
          inline: true,
          title: `当前有另一模式任务运行中（${JOB_MODE_LABELS[running.mode] || running.mode}${runningId ? ` #${runningId}` : ""}）`,
          detail: "系统保持单一有效业务写入任务，待该任务结束后再启动新任务。",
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
    const summary = document.createElement("div");
    summary.className = "ops-job-summary";
    const tag = document.createElement("span");
    tag.className = statusTagClass(job.status);
    tag.textContent = statusLabel(job.status);

    const meta = document.createElement("span");
    meta.className = "text-sm text-secondary mono";
    meta.textContent = `任务 #${jobId} · 阶段: ${job.current_stage || "—"} · 完成单元 ${formatInt(job.completed_units)} / ${formatInt(job.total_units)} · 耗时 ${formatDurationMs(job.duration_ms)}`;

    summary.append(tag, meta);
    body.appendChild(summary);

    body.appendChild(
      createEvidenceBlock({
        summary: "任务详细元数据与首错信息（展开查看）",
        open: job.status === "FAILED",
        rows: [
          [
            "任务 ID / 模式",
            `#${jobId} / ${JOB_MODE_LABELS[job.mode] || job.mode}`,
          ],
          ["状态", statusLabel(job.status)],
          ["创建时间", job.created_at || "—"],
          ["完成时间", job.finished_at || "—"],
          ["目标日期", job.target_session || "—"],
          ["首错信息", job.first_error || job.error_message || "无"],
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
      renderJob(data);

      const running = data?.running_job;
      const isRunning = running && running.status === "RUNNING";
      if (prevRunningId && !isRunning) {
        // 任务刚结束：失效前端业务读缓存，让用户读取最新已完成事实
        notifyBusinessDataUpdated({});
      }
      prevRunningId = isRunning ? running.id : null;

      if (isRunning && !document.hidden) {
        timer = setTimeout(pollOnce, 2000);
      }
    } catch (err) {
      if (err?.name === "AbortError" || destroyed) return;
      renderJob(null, err);
      backoffMs = Math.min(10000, backoffMs * 2);
    }
  }

  const onVisibility = () => {
    if (!document.hidden && prevRunningId) {
      pollOnce();
    }
  };
  document.addEventListener("visibilitychange", onVisibility);
  pollOnce();

  return {
    refresh: pollOnce,
    destroy() {
      destroyed = true;
      clearTimeout(timer);
      if (ctrl) ctrl.abort();
      document.removeEventListener("visibilitychange", onVisibility);
    },
  };
}
