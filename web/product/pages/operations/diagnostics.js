/**
 * 数据质量与诊断页面（只读按需加载，不挤占主研究页面首屏）。
 */

import { createEvidenceBlock } from "../../components/evidence.js";
import { createStatusView } from "../../components/status-view.js";
import { apiMetrics } from "../../core/api.js";
import { formatDurationMs, formatInt } from "../../core/format.js";
import { statusLabel } from "../../core/labels.js";
import { appState, subscribe } from "../../core/state.js";
import {
  fetchDataJobCapabilities,
  fetchSourceCacheStatus,
  fetchValuationCoverage,
  fetchResearchAutoStatus,
} from "./data.js";
import { renderLimitProduction } from "./progress.js";

export function mount(root) {
  let destroyed = false;
  let ctrl = null;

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
    ctrl?.abort();
    ctrl = new AbortController();
    const { signal } = ctrl;
    body.innerHTML = "";
    body.appendChild(renderLocalSessionMetrics());

    const loadingBox = createStatusView({
      kind: "loading",
      inline: true,
      title: "正在按需读取后端覆盖与来源缓存状态…",
    });
    body.appendChild(loadingBox);

    const targetSession = appState.tradeDate;
    const [capRes, cacheRes, valuationRes, autoRes] = await Promise.allSettled([
      fetchDataJobCapabilities({ signal }),
      fetchSourceCacheStatus({ signal }),
      targetSession ? fetchValuationCoverage({ targetSession, signal }) : null,
      fetchResearchAutoStatus({ signal }),
    ]);
    if (destroyed || signal.aborted) return;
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

    if (autoRes.status === "fulfilled") {
      const auto = autoRes.value;
      body.append(
        createEvidenceBlock({
          summary: "事件催化与涨停研究提交",
          open: true,
          rows: [
            ["研究记录状态", statusLabel(auto.status)],
            ["本机提交权限", auto.submit_authorized ? "已配置" : "未启用"],
            ["最近事件接收时钟", auto.last_event_accepted_at],
            ["最近研究结果接收时钟", auto.last_submission_accepted_at],
            ["研究自然日", auto.last_submission_research_date],
            ["最近实际行情锚", auto.market_session],
            ["当前研究自然日", auto.research_date],
            ["待核涨停样本", formatInt(auto.pending_limit_events)],
            ["最早待核 T0", auto.earliest_pending_t0_session],
            ...(auto.market_source_gaps || []).map((range) => [
              `${range.source_domain} · 市场待查`,
              range.requested_from
                ? `${range.requested_from} 至 ${range.requested_through} · ${statusLabel(range.coverage_status)}`
                : statusLabel(range.coverage_status),
            ]),
            ...auto.coverage.map((range) => [
              range.source_domain,
              `${statusLabel(range.status)} · ${formatInt(range.ranges)} 个范围`,
            ]),
          ],
        }),
      );
    } else {
      body.append(
        createStatusView({
          kind: "error",
          inline: true,
          title: "研究提交与覆盖状态读取失败",
          detail: autoRes.reason?.message || "",
        }),
      );
    }

    if (valuationRes.status === "fulfilled" && valuationRes.value) {
      const coverage = valuationRes.value;
      const checks = coverage.quarter_checks;
      const limit = coverage.limit_research;
      if (limit) body.appendChild(renderLimitProduction(limit));
      body.appendChild(
        createEvidenceBlock({
          summary: "RAW3 日频估值覆盖",
          open: true,
          rows: [
            ["观察日", coverage.target_session],
            ["已入库价格范围内的状态", statusLabel(coverage.status)],
            ["估值响应覆盖", statusLabel(coverage.response_status)],
            ["已入库 RAW3 键", formatInt(coverage.raw_keys)],
            ["已取得估值响应", formatInt(coverage.valuation_rows)],
            ["已发起请求仍待补的估值键", formatInt(coverage.pending_retries)],
            ...[
              ["pe_ttm", "滚动市盈率"],
              ["pb_mrq", "市净率"],
              ["ps_ttm", "滚动市销率"],
              ["pcf_ncf_ttm", "滚动市现率"],
            ].map(([key, label]) => [
              `${label}有效值 / 字段响应`,
              `${formatInt(coverage.fields?.[key])} / ${formatInt(coverage.field_responses?.[key])}`,
            ]),
          ],
        }),
      );
      body.appendChild(
        createEvidenceBlock({
          summary: "季频财务检查",
          rows: [
            ["检查状态", statusLabel(checks.status)],
            ["来源授权", checks.network_authorized ? "已授权" : "未启用"],
            ...checks.items.map((item) => [
              `${item.family} · ${statusLabel(item.last_result)}`,
              `已检查 ${formatInt(item.checked_keys)} · 已到复查时间 ${formatInt(item.due_checked_keys)} · 最近 ${item.last_checked_at}`,
            ]),
          ],
        }),
      );
    } else if (valuationRes.status === "rejected") {
      body.appendChild(
        createStatusView({
          kind: "error",
          inline: true,
          title: "估值覆盖读取失败",
          detail: valuationRes.reason?.message || "",
        }),
      );
    }
  }

  const unsubscribeDate = subscribe("date-changing", loadDiag);
  const unsubscribeData = subscribe("business-data-updated", loadDiag);
  loadDiag();

  return {
    unmount() {
      destroyed = true;
      ctrl?.abort();
      unsubscribeDate();
      unsubscribeData();
    },
  };
}
