import { requestRead } from "../core/api.js";
import { statusLabel } from "../core/labels.js";
import { createEvidenceBlock } from "./evidence.js";

export function sourceLink(parent, source) {
  if (!source?.url) return;
  const url = new URL(source.url);
  if (!["http:", "https:"].includes(url.protocol)) return;
  const link = document.createElement("a");
  link.className = "link-btn";
  link.href = url.href;
  link.target = "_blank";
  link.rel = "noopener noreferrer";
  link.textContent = source.title || source.source_name || "公开原文";
  const host = parent.querySelector?.(".evidence-content") || parent;
  let actions = host.querySelector?.(":scope > .evidence-actions");
  if (!actions) {
    actions = document.createElement("div");
    actions.className = "evidence-actions";
    host.append(actions);
  }
  actions.append(link);
}

export function appendHypotheses(parent, hypotheses = [], sources = []) {
  const byId = new Map(sources.map((source) => [source.evidence_id, source]));
  for (const hypothesis of hypotheses || []) {
    const block = createEvidenceBlock({
      summary: hypothesis.claim,
      rows: [
        ["传导机制", hypothesis.mechanism],
        ["研究方向", statusLabel(hypothesis.direction)],
        ["判断核证", statusLabel(hypothesis.status)],
      ],
    });
    const blockContent = block.querySelector(".evidence-content") || block;
    for (const [label, ids] of [
      ["支持", hypothesis.supporting_evidence_ids],
      ["反证", hypothesis.counter_evidence_ids],
    ]) {
      for (const id of ids) {
        const source = byId.get(id);
        const evidence = createEvidenceBlock({
          summary: source
            ? `${label} · ${source.title}`
            : `${label}证据当前不可见`,
          rows: source
            ? [
                ["引用事实", source.supports_fact],
                ["公开时间", source.published_at || source.published_date],
                ["首次发现", source.first_seen_at],
                ["原文核查", statusLabel(source.access_status)],
              ]
            : [],
        });
        evidence.classList.add("evidence-nested");
        sourceLink(evidence, source);
        blockContent.append(evidence);
      }
    }
    parent.append(block);
  }
}

export async function readCurrentResearchStatus(signal) {
  try {
    return await requestRead("/api/product/research-auto/status", {
      signal,
      cache: false,
    });
  } catch {
    return null;
  }
}

export function currentResearchStatusBlock(auto) {
  const rows = auto
    ? [
        ["研究自然日", auto.research_date],
        ["最新已保存研究", auto.last_submission_accepted_at || "暂无"],
        ["最近市场检索完成", auto.last_market_search_completed_at || "待核"],
        ["已就绪行情锚", auto.market_session || "未就绪"],
        [
          "四域市场覆盖（截至检索时钟）",
          statusLabel(auto.market_coverage_status),
        ],
        [
          "当前候选",
          [
            auto.has_theme_research_candidates && "主题待核",
            auto.has_financial_review_candidates && "财务变化",
            auto.has_market_change_candidates && "市场变化",
          ]
            .filter(Boolean)
            .join(" · ") || "未检出待研究候选",
        ],
        [
          "当日确证待查 / 已处置",
          `${auto.new_t0_pending || (auto.new_t0_birth_coverage === "COMPLETE" ? 0 : "未知")} / ${auto.new_t0_reviewed || (auto.new_t0_birth_coverage === "COMPLETE" ? 0 : "未知")} · ${statusLabel(auto.new_t0_birth_coverage)}`,
        ],
        [
          "较早待查 / 已处置",
          `${auto.backlog_t0_pending} / ${auto.backlog_t0_reviewed}`,
        ],
        [
          "提交入口",
          auto.write_window_busy
            ? "忙"
            : auto.submit_authorized
              ? "已授权"
              : "未授权",
        ],
        [
          "工具证据",
          auto.trusted_tool_capability === "UNCONFIRMED"
            ? "独立工具回执能力待实机确认，候选仍可提交"
            : statusLabel(auto.trusted_tool_capability),
        ],
      ]
    : [["研究状态", "当前无法读取"]];
  return createEvidenceBlock({ summary: "当前联合研究", rows });
}
