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

export function currentResearchStatusBlock(auto, options = {}) {
  const budget = auto?.daily_research_budget;
  const limits = budget?.budget_limits;
  const used = budget?.budget_used;
  const admissionStatus =
    budget?.admission_status || auto?.admission_status || "NOT_STARTED";
  const selectedThemes = Array.isArray(budget?.selected_themes)
    ? budget.selected_themes
    : [];
  const marketOverviewStatus =
    budget?.market_overview_status ||
    auto?.market_overview_status ||
    "NOT_SELECTED";
  const marketOverviewSummary =
    budget?.market_overview_summary || auto?.market_overview_summary || null;

  const budgetRows =
    budget && limits && used
      ? [
          ["当日准入状态", statusLabel(admissionStatus)],
          [
            "当日市场复盘",
            marketOverviewSummary
              ? `${statusLabel(marketOverviewStatus)} · ${marketOverviewSummary.slice(0, 120)}`
              : statusLabel(marketOverviewStatus),
          ],
          [
            "单日深研硬上限（实时占用）",
            `市场 ${used.market_overview ?? 0}/${limits.market_overview_max} · 主线 ${used.themes ?? 0}/${limits.themes_max}（每线≤${limits.stocks_per_theme_max}股） · 深研股 ${used.total_deep_research_stocks ?? 0}/${limits.total_deep_research_stocks_max}（独立 ${used.independent_catalyst_stocks ?? 0}/${limits.independent_catalyst_stocks_max} · 历史复核 ${used.historical_reviews ?? 0}/${limits.historical_review_max}）`,
          ],
          [
            "全量确证（事件 / 去重股）",
            `${budget.confirmed_total_count ?? auto.confirmed_t0_total ?? 0} 事件 / ${budget.confirmed_distinct_stock_count ?? auto.confirmed_t0_stock_count ?? 0} 股`,
          ],
          [
            "当日入选深研（主线 / 去重股 / 关联事件）",
            admissionStatus === "NOT_STARTED"
              ? "尚未选定（0）"
              : `${budget.selected_theme_count ?? 0} 条主线 / ${budget.selected_stock_count ?? 0} 股 / ${budget.selected_event_count ?? 0} 事件${budget.budget_exhausted ? "（当日个股额度已用尽）" : ""}`,
          ],
          [
            "AI 深研进度（已研究或复用 / 入选待查 / 部分或失败 / 未入选）",
            `${budget.reviewed_or_reused_stock_count ?? 0} 股 / ${budget.selected_pending_stock_count ?? 0} 股 / ${budget.partial_or_failed_stock_count ?? 0} 股 / ${budget.not_selected_stock_count ?? 0} 股（未入选事件 ${budget.not_selected_count ?? auto.not_selected_t0_count ?? 0}）`,
          ],
          [
            "全量未核证 vs AI 入选待查",
            `全量未核证 ${budget.unverified_event_count ?? auto.unverified_t0_total ?? 0} 事件（不等于必须研究） · AI 入选待查 ${budget.ai_pending_event_count ?? auto.ai_pending_total ?? 0} 事件 / ${budget.ai_pending_stock_count ?? auto.ai_pending_stock_count ?? 0} 股`,
          ],
          [
            "预算说明",
            budget.budget_policy_note ||
              "按服务端北京时间单研究自然日硬上限先准入再深研（不强制凑数），未入选（NOT_SELECTED）不入永久待查，全量涨停与量化期限仍完整保留。",
          ],
        ]
      : [];
  const rows = auto
    ? [
        ["研究自然日（北京时间）", auto.research_date],
        ["最新已保存研究", auto.last_submission_accepted_at || "暂无"],
        ["最近市场检索完成", auto.last_market_search_completed_at || "待核"],
        ["已就绪行情锚", auto.market_session || "未就绪"],
        [
          "四域市场覆盖（截至检索时钟）",
          statusLabel(auto.market_coverage_status),
        ],
        ...budgetRows,
        [
          "当前候选线索",
          [
            auto.has_theme_research_candidates && "主题待核",
            auto.has_financial_review_candidates && "财务变化",
            auto.has_market_change_candidates && "市场变化",
          ]
            .filter(Boolean)
            .join(" · ") || "未检出待研究候选",
        ],
        [
          "当日确证出生覆盖",
          `${statusLabel(auto.new_t0_birth_coverage)} · AI 待查 ${auto.ai_pending_stock_count ?? 0} 股（当日涨停 ${auto.ai_pending_total ?? auto.new_t0_pending ?? 0} 事件 · 历史复核待查 ${auto.backlog_t0_pending ?? 0}）`,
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
  const block = createEvidenceBlock({ summary: "当前联合研究", rows });
  if (selectedThemes.length) {
    const content = block.querySelector(".evidence-content") || block;
    const themeBlock = createEvidenceBlock({
      summary: `当日选中主线与代表股（${selectedThemes.length} 条）`,
      rows: selectedThemes.map((theme) => {
        const reps = (theme.representative_stocks || [])
          .map((item) => item.source_symbol)
          .filter(Boolean);
        return [
          theme.name || theme.theme_key,
          `${reps.length ? reps.join("、") : "暂无代表股"}${theme.is_historical_review ? "（历史复核）" : ""}`,
        ];
      }),
    });
    themeBlock.classList.add("evidence-nested");
    if (typeof options.onSelectTheme === "function") {
      const actions = document.createElement("div");
      actions.className = "evidence-actions";
      for (const theme of selectedThemes) {
        if (theme.theme_id != null) {
          const btn = document.createElement("button");
          btn.type = "button";
          btn.className = "link-btn";
          btn.textContent = `查看主线：${theme.name || theme.theme_key}`;
          btn.addEventListener("click", () => options.onSelectTheme(theme.theme_id));
          actions.append(btn);
        }
      }
      if (actions.childNodes.length) {
        (themeBlock.querySelector(".evidence-content") || themeBlock).append(
          actions,
        );
      }
    }
    content.append(themeBlock);
  }
  return block;
}
