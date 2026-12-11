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
  const budget = auto?.daily_research_budget;
  const limits = budget?.budget_limits;
  const used = budget?.budget_used;
  const budgetRows =
    budget && limits && used
      ? [
          [
            "单日深研硬上限",
            `市场 ${used.market_overview ?? 0}/${limits.market_overview_max} · 主线 ${used.themes ?? 0}/${limits.themes_max}（每线≤${limits.stocks_per_theme_max}股） · 深研股 ${used.total_deep_research_stocks ?? 0}/${limits.total_deep_research_stocks_max}（独立≤${limits.independent_catalyst_stocks_max} · 历史复核≤${limits.historical_reviews ?? 0}/${limits.historical_review_max}）`,
          ],
          [
            "全量确证 / 选中深研 / 未入选",
            `${budget.confirmed_total_count ?? auto.confirmed_t0_total ?? 0} / ${budget.selected_t0_target ?? budget.selected_stock_count ?? 0} / ${budget.not_selected_count ?? auto.not_selected_t0_count ?? 0}${budget.budget_exhausted ? "（当日额度已用尽）" : ""}`,
          ],
          [
            "预算说明",
            budget.budget_policy_note ||
              "预算限额内择重点深研，未入选或预算耗尽不等于数据缺失，全量涨停与量化期限仍完整保留。",
          ],
        ]
      : [];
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
        ...budgetRows,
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
