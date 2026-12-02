/**
 * 数据质量与诊断页面（只读按需加载，不挤占主研究页面首屏）。
 */

import { createEvidenceBlock } from "../../components/evidence.js";
import { createStatusView } from "../../components/status-view.js";
import { apiMetrics } from "../../core/api.js";
import { formatDurationMs, formatInt } from "../../core/format.js";
import { statusLabel } from "../../core/labels.js";
import { appState } from "../../core/state.js";
import { fetchDataJobCapabilities, fetchSourceCacheStatus } from "./data.js";

export function mount(root) {
  let destroyed = false;
  let ctrl = new AbortController();

  root.innerHTML = "";
  const header = document.createElement("div");
  header.className = "page-header";
  header.innerHTML =
    '<div class="page-header-left"><h1 class="page-title">数据质量与诊断</h1><span class="page-subtitle">来源覆盖、价格坐标完整性、服务身份与本机会话性能观测</span></div>';

  const body = document.createElement("div");
  body.className = "ops-diag-body";
  root.append(header, body);

  function renderLocalSessionMetrics() {
    return createEvidenceBlock({
      summary: "当前浏览器会话请求与缓存统计（实时内存观测）",
      open: true,
      rows: [
        [
          "当前研究日 / 研究截止",
          `${appState.tradeDate || "—"} / ${appState.researchCutoff || "—"}`,
        ],
        ["已加载基础交易日数", formatInt(appState.availableDates.length)],
        ["累计 HTTP 请求数", formatInt(apiMetrics.totalRequests)],
        ["内存缓存命中次数", formatInt(apiMetrics.cacheHits)],
        ["在途去重合并次数", formatInt(apiMetrics.dedupHits)],
        ["过期取消请求次数", formatInt(apiMetrics.aborted)],
        ["请求错误次数", formatInt(apiMetrics.errors)],
      ],
    });
  }

  async function loadDiag() {
    body.innerHTML = "";
    body.appendChild(renderLocalSessionMetrics());

    const loadingBox = createStatusView({
      kind: "loading",
      inline: true,
      title: "正在按需读取后端覆盖与来源缓存状态…",
    });
    body.appendChild(loadingBox);

    const [capRes, cacheRes] = await Promise.allSettled([
      fetchDataJobCapabilities({ signal: ctrl.signal }),
      fetchSourceCacheStatus({ signal: ctrl.signal }),
    ]);
    if (destroyed) return;
    loadingBox.remove();

    if (capRes.status === "fulfilled") {
      const c = capRes.value;
      body.appendChild(
        createEvidenceBlock({
          summary: "PG 基础与业务数据覆盖摘要",
          open: true,
          rows: [
            ["服务状态", statusLabel(c.status)],
            ["研究截止日", c.research_cutoff || "—"],
            [
              "写授权状态",
              c.execution_authorized
                ? "已授权"
                : statusLabel(c.execution_reason || "BLOCKED_NOT_AUTHORIZED"),
            ],
            [
              "RAW 覆盖会话数",
              formatInt(
                c.raw_coverage?.raw_complete_session_count ??
                  c.raw_coverage?.session_count,
              ),
            ],
            [
              "QFQ 覆盖会话数",
              formatInt(c.raw_coverage?.qfq_complete_session_count),
            ],
          ],
        }),
      );
    } else {
      body.appendChild(
        createStatusView({
          kind: "error",
          inline: true,
          title: "覆盖摘要读取失败",
          detail: capRes.reason?.message || "",
        }),
      );
    }

    if (cacheRes.status === "fulfilled") {
      const sc = cacheRes.value;
      body.appendChild(
        createEvidenceBlock({
          summary: "本机共享原始来源缓存状态（只读查看）",
          open: false,
          rows: [
            ["缓存状态", statusLabel(sc.status || "AVAILABLE")],
            ["缓存启用", String(sc.enabled ?? "—")],
            ["缓存根目录", sc.cache_root || "—"],
            [
              "最近耗时",
              formatDurationMs(
                apiMetrics.recent[apiMetrics.recent.length - 1]?.ms,
              ),
            ],
          ],
        }),
      );
    }
  }

  loadDiag();

  return {
    unmount() {
      destroyed = true;
      ctrl.abort();
    },
  };
}
