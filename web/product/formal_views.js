/**
 * Stock A 正式研究消费视图模块（工作包 A/B/C）。
 * 严格只读消费已保存 PG 正式业务事实，与后端真实字段 1:1 绑定：
 * - 四场景正式 D0 准入与 R04（D2 / Risk / Priority / Radar / Near-Miss）
 * - 正式 Focus Episodes (/api/product/formal-focus)
 * - 正式 Cohort 13 规则汇总与成员明细 (/api/product/formal-cohort)
 * - 正式观察 (/api/product/formal-observations)
 * - 正式四类基准与 M5 对照 (/api/product/formal-benchmarks-m5)
 * - 正式结构首事件 (/api/product/formal-structure-events)
 */

const SCENARIO_LABELS = {
  LAUNCH_CONFIRM: "LAUNCH",
  RECOVERY_TURN: "RECOVERY",
  STRONG_PULLBACK: "PULLBACK",
  TREND_CONTINUE: "CONTINUE",
};

const QUALITY_LABELS = {
  OBSERVED: "已观测",
  UNKNOWN: "未知",
  NOT_COMPUTED: "未计算",
  NOT_DUE: "未到期",
  INCOMPLETE: "不完整",
  MARKED_ESTIMATE: "估值标记",
  PARTIAL_UNVALUED: "部分未估值",
  NOT_APPLICABLE: "不适用",
  NON_PIT: "非PIT",
  AVAILABLE: "可用",
  EMPTY: "无记录",
  RANKABLE: "可排序",
  EXCLUDED: "已排除",
  SELECTED: "已选主",
  NO_ACTIVE_EPISODE: "无活跃周期",
  NO_QUALIFIED_EPISODE: "无合格周期",
};

const NUMERIC_OK_QUALITIES = new Set([
  "OBSERVED",
  "MARKED_ESTIMATE",
  "PARTIAL_UNVALUED",
]);

function el(tag, text = null, className = null) {
  const item = document.createElement(tag);
  if (className) item.className = className;
  if (text !== null && text !== undefined) item.textContent = String(text);
  return item;
}

/**
 * 解析合法有理数（{numerator, denominator}、"a/b" 串、十进制串或有限数字）。
 * 零分母或非法格式返回 null，绝不返回 NaN 或虚构值。
 */
export function parseRational(val) {
  if (val === null || val === undefined || val === "") return null;
  if (typeof val === "number") {
    if (!Number.isFinite(val)) return null;
    return { value: val, exact: String(val), isFraction: false };
  }
  if (
    typeof val === "object" &&
    val.numerator !== undefined &&
    val.denominator !== undefined
  ) {
    const n = Number(val.numerator);
    const d = Number(val.denominator);
    if (!Number.isFinite(n) || !Number.isFinite(d) || d === 0) return null;
    return {
      value: n / d,
      exact: `${val.numerator}/${val.denominator}`,
      isFraction: true,
    };
  }
  if (typeof val === "string") {
    const trimmed = val.trim();
    if (!trimmed) return null;
    if (trimmed.includes("/")) {
      const parts = trimmed.split("/");
      if (parts.length !== 2) return null;
      const n = Number(parts[0].trim());
      const d = Number(parts[1].trim());
      if (!Number.isFinite(n) || !Number.isFinite(d) || d === 0) return null;
      return {
        value: n / d,
        exact: `${parts[0].trim()}/${parts[1].trim()}`,
        isFraction: true,
      };
    }
    const num = Number(trimmed);
    if (!Number.isFinite(num)) return null;
    return { value: num, exact: trimmed, isFraction: false };
  }
  return null;
}

export function fmtPct(val, { showExact = true } = {}) {
  const parsed = parseRational(val);
  if (!parsed) return "—";
  const pct = `${(parsed.value * 100).toFixed(2)}%`;
  if (showExact && parsed.isFraction) {
    return `${pct} (${parsed.exact})`;
  }
  return pct;
}

function fmtExact(val, digits = 4) {
  const parsed = parseRational(val);
  if (!parsed) return "—";
  if (parsed.isFraction) {
    return `${parsed.exact} (${parsed.value.toFixed(digits)})`;
  }
  return parsed.value.toFixed(digits);
}

function canShowNumeric(readStatus, outcomeQuality) {
  if (readStatus !== "AVAILABLE") return false;
  if (outcomeQuality && !NUMERIC_OK_QUALITIES.has(outcomeQuality)) return false;
  return true;
}

function statusZh(code) {
  if (!code) return "未知";
  return QUALITY_LABELS[code] || String(code);
}

function formatPriorityAxes(pri) {
  if (!pri) return "—";
  const parts = [];
  if (pri.bucket) parts.push(`桶 ${pri.bucket}`);
  if (pri.emergence_rank != null) parts.push(`E#${pri.emergence_rank}`);
  if (pri.structure_rank != null) parts.push(`S#${pri.structure_rank}`);
  if (pri.risk_rank != null) parts.push(`R#${pri.risk_rank}`);
  if (pri.rps5_delta3_pp != null) {
    parts.push(`ΔRPS5 ${fmtExact(pri.rps5_delta3_pp, 2)}`);
  }
  if (pri.improvement_age != null) {
    parts.push(
      `Age ${pri.improvement_age}${pri.improvement_age_category ? `(${pri.improvement_age_category})` : ""}`,
    );
  }
  return parts.join(" · ") || "—";
}

function formatPriorityReasons(pri) {
  if (!pri) return "—";
  const reasons = Array.isArray(pri.exclusion_reasons)
    ? pri.exclusion_reasons.filter(Boolean)
    : [];
  if (reasons.length) return reasons.join("、");
  return pri.priority_status === "RANKABLE" ? "可排序" : "—";
}

function formatRiskInline(risk) {
  if (!risk) return "—";
  const levelOrQuality =
    risk.risk_quality === "OBSERVED" && risk.risk_level
      ? `${risk.risk_level} (${risk.risk_quality})`
      : `${risk.risk_quality || "UNKNOWN"}${risk.risk_level ? ` / ${risk.risk_level}` : ""}`;
  const reason = risk.primary_reason || risk.risk_reason || "";
  return reason ? `${levelOrQuality} · ${reason}` : levelOrQuality;
}

export function formatFormalD0AdmissionSummary(admission) {
  if (!admission) {
    return "正式D0准入 NOT_COMPUTED · 正式 Episode / D2 / Risk / Priority 未计算。";
  }
  const states = admission.scenarios || {};
  const launch = states.LAUNCH_CONFIRM || {};
  const scenarios = Object.entries(states).map(([name, item]) => {
    const raw = item.raw_state || item.raw_status || "NOT_COMPUTED";
    const formal = item.formal_state || "NOT_COMPUTED";
    const reasons = [
      ...new Set([
        item.reason_code,
        ...(item.reason_codes || []),
        ...(item.raw_reason_codes || []),
      ]),
    ]
      .filter(Boolean)
      .join("、");
    const line = item.frozen_line;
    const lineText = line?.value
      ? ` · 冻结${line.source || "T0_LINE"} ${line.value.numerator}/${line.value.denominator} ${line.coordinate || "FORWARD_ADJUSTED"} · 生效 ${line.effective_from_session || "UNKNOWN"}`
      : "";
    return `${SCENARIO_LABELS[name] || name} ${item.message_zh || `Raw ${raw} → 正式 ${formal}/${item.admission_status || "NOT_COMPUTED"}`}${reasons ? ` · ${reasons}` : ""}${lineText}`;
  });
  const r04 = admission.r04_formal || {};
  const pri = r04.stock_priority;
  const risk = r04.stock_risk;
  const d2 = r04.d2_primary;
  const r04Line =
    r04.status === "AVAILABLE"
      ? `正式 Episode ${admission.formal_episode_status || "NO_ACTIVE_EPISODE"}${d2?.primary_episode_id ? `（${d2.primary_episode_id}，出生 ${d2.birth_session || "—"}）` : ""} · D2 ${admission.d2_status || "AVAILABLE"} · Risk ${admission.risk_status || "UNKNOWN"}${risk?.primary_reason ? `（主因 ${risk.primary_reason}）` : ""} · Priority ${admission.priority_status || "UNKNOWN"}${pri?.priority_rank != null ? `（排名 #${pri.priority_rank}）` : ""}`
      : `正式 Episode ${admission.formal_episode_status || "NOT_COMPUTED"} · D2 ${admission.d2_status || "NOT_COMPUTED"} · Risk ${admission.risk_status || "NOT_COMPUTED"} · Priority ${admission.priority_status || "NOT_COMPUTED"}`;
  return [
    scenarios.join("；") || "四场景正式准入 NOT_COMPUTED",
    r04Line,
    `来源捕获 ${launch.source_capture_id ?? admission.source_capture_id ?? "UNKNOWN"} · ${admission.price_coordinate || "FORWARD_ADJUSTED"} · ${admission.research_mode || "NON_PIT_EXPLORATORY"}`,
  ].join("；");
}

export function formatFormalD0AdmissionHeadline(admission) {
  if (!admission) return "正式D0 / D2 / Risk / Priority NOT_COMPUTED";
  const states = admission.scenarios || {};
  const scParts = [
    "LAUNCH_CONFIRM",
    "RECOVERY_TURN",
    "STRONG_PULLBACK",
    "TREND_CONTINUE",
  ]
    .filter((k) => states[k])
    .map((k) => {
      const it = states[k];
      return `${SCENARIO_LABELS[k]} ${it.raw_state || "NOT_COMPUTED"}→${it.admission_status || "NOT_COMPUTED"}`;
    });
  const r04 = admission.r04_formal || {};
  const r04Part =
    r04.status === "AVAILABLE"
      ? `Episode ${admission.formal_episode_status} · Risk ${admission.risk_status} · Priority ${admission.priority_status}${r04.stock_priority?.priority_rank != null ? ` #${r04.stock_priority.priority_rank}` : ""}`
      : `Episode/D2/Risk/Priority ${admission.d2_status || "NOT_COMPUTED"}`;
  return `正式D0 ${scParts.join(" / ") || "NOT_COMPUTED"}；${r04Part}`;
}

export function renderFormalStockResearchPanel(
  admission,
  root,
  { onOpenFocus } = {},
) {
  const panel = el("section", null, "rule formal-stock-panel");
  panel.setAttribute("data-testid", "formal-stock-panel");
  panel.append(
    el(
      "strong",
      "正式研究结果（D0四场景 / D2 / Risk / Priority / Radar / Near-Miss）",
    ),
  );

  if (!admission) {
    panel.append(
      el("p", "当前日期与坐标的正式研究事实未计算（NOT_COMPUTED）。"),
    );
    root.append(panel);
    return;
  }

  const scGrid = el("div", null, "formal-scenario-grid");
  for (const key of [
    "LAUNCH_CONFIRM",
    "RECOVERY_TURN",
    "STRONG_PULLBACK",
    "TREND_CONTINUE",
  ]) {
    const sc = admission.scenarios?.[key];
    if (!sc) continue;
    const item = el("div", null, "formal-scenario-item");
    const line = sc.frozen_line;
    const lineStr = line?.value
      ? `冻结线 ${line.value.numerator}/${line.value.denominator} (${line.effective_from_session || "—"})`
      : sc.frozen_line_status || "NOT_CREATED";
    const reasons = [...new Set([sc.reason_code, ...(sc.reason_codes || [])])]
      .filter(Boolean)
      .join("、");
    item.append(
      el(
        "div",
        `${SCENARIO_LABELS[key]}：原始 ${sc.raw_state || "NOT_COMPUTED"} → 准入 ${sc.admission_status || "NOT_COMPUTED"}`,
      ),
      el(
        "small",
        `${sc.message_zh || ""}${reasons ? ` · 原因：${reasons}` : ""} · ${lineStr}`,
      ),
    );
    scGrid.append(item);
  }
  panel.append(scGrid);

  const r04 = admission.r04_formal;
  if (!r04 || r04.status !== "AVAILABLE") {
    panel.append(
      el(
        "p",
        `正式生命周期（D2 / Risk / Priority / Radar / Near-Miss）：${r04?.status || "NOT_COMPUTED"}（${r04?.reason || "当日尚未生产 R04 正式事实"}）`,
      ),
    );
  } else {
    const d2 = r04.d2_primary;
    const risk = r04.stock_risk;
    const pri = r04.stock_priority;
    const summaryList = el("div", null, "formal-r04-facts");
    if (d2) {
      const d2Status = d2.primary_status || "UNKNOWN";
      const epParts = [
        `状态 ${d2Status}`,
        d2.primary_reason ? `原因 ${d2.primary_reason}` : null,
        d2.primary_episode_id
          ? `主 Episode ${d2.primary_episode_id}`
          : "无主 Episode",
        d2.candidate_count != null ? `候选数 ${d2.candidate_count}` : null,
        d2.scenario ? `场景 ${d2.scenario}` : null,
        d2.birth_session ? `出生日 ${d2.birth_session}` : null,
        d2.display_maturity ? `成熟度 ${d2.display_maturity}` : null,
        d2.linked_anchor_id ? `锚点 ${d2.linked_anchor_id}` : null,
      ]
        .filter(Boolean)
        .join(" · ");
      summaryList.append(el("p", `D2 主周期：${epParts}`));
    } else {
      summaryList.append(
        el(
          "p",
          "D2 主周期：已计算，当日无活跃正式 Episode（NO_ACTIVE_EPISODE）。",
        ),
      );
    }

    if (risk) {
      const confirmed = Array.isArray(risk.confirmed_reasons)
        ? risk.confirmed_reasons.filter(Boolean).join("、")
        : "";
      const possible = Array.isArray(risk.possible_reasons)
        ? risk.possible_reasons.filter(Boolean).join("、")
        : "";
      summaryList.append(
        el(
          "p",
          `正式风险：级别 ${risk.risk_level || "—"} · 质量 ${risk.risk_quality || "UNKNOWN"} · 主因 ${risk.primary_reason || risk.risk_reason || "无"} · 已确认 ${confirmed || "无"} · 可能原因 ${possible || "无"}`,
        ),
      );
    } else {
      summaryList.append(
        el(
          "p",
          `正式风险：${r04.risk_status || "NOT_IN_FORMAL_UNIVERSE"}（非正式选股池范围）。`,
        ),
      );
    }

    if (pri) {
      summaryList.append(
        el(
          "p",
          `正式 Priority：${pri.priority_status || "UNKNOWN"} · 排名 ${pri.priority_rank != null ? `#${pri.priority_rank}` : "未入选"} · 排序轴 ${formatPriorityAxes(pri)} · 原因 ${formatPriorityReasons(pri)}`,
        ),
      );
    } else {
      summaryList.append(
        el(
          "p",
          `正式 Priority：${r04.priority_status || "NOT_IN_FORMAL_UNIVERSE"}。`,
        ),
      );
    }

    if (Array.isArray(r04.radar_events) && r04.radar_events.length) {
      summaryList.append(
        el(
          "p",
          `雷达事件（${r04.radar_events.length}）：${r04.radar_events
            .map((e) => {
              const parts = [
                `${e.event_type || "事件"}${e.episode_id ? `[${e.episode_id}]` : ""}`,
                e.why_now ? `为何此刻：${e.why_now}` : null,
                e.waiting_for ? `等待：${e.waiting_for}` : null,
                e.invalid_if ? `失效：${e.invalid_if}` : null,
              ].filter(Boolean);
              return parts.join(" / ");
            })
            .join("；")}`,
        ),
      );
    }
    if (Array.isArray(r04.near_miss_items) && r04.near_miss_items.length) {
      summaryList.append(
        el(
          "p",
          `近失解释（${r04.near_miss_items.length}）：${r04.near_miss_items
            .map(
              (n) =>
                `${n.scenario || "场景"} 失败谓词 ${n.failed_predicate || "—"}（差值 ${fmtExact(n.gap, 4)} / 容差 ${fmtExact(n.tolerance, 4)} / 比例 ${fmtExact(n.gap_ratio, 4)}）`,
            )
            .join("；")}`,
        ),
      );
    }
    panel.append(summaryList);
  }

  if (typeof onOpenFocus === "function" && admission.source_symbol) {
    const btn = el("button", "在关注跟踪查看正式验证 ↗", "button subtle");
    btn.type = "button";
    btn.addEventListener("click", () => onOpenFocus(admission.source_symbol));
    panel.append(btn);
  }
  root.append(panel);
}

export function createFormalViewsController({
  api,
  byId,
  openStock,
  openFocusForSymbol,
}) {
  const fState = {
    context: null,
    dateToken: 0,
    priorityPage: 1,
    priorityStatus: "",
    priorityRequest: 0,
    priorityController: null,
    focusOffset: 0,
    focusLimit: 30,
    focusIncludeExited: false,
    focusIncludeArchived: false,
    focusSymbol: "",
    focusRequest: 0,
    focusController: null,
    cohortRuleId: "",
    cohortEntityType: "",
    cohortMemberRuleId: "",
    cohortMemberState: "",
    cohortMemberOffset: 0,
    cohortMemberLimit: 20,
    cohortRequest: 0,
    cohortController: null,
    cohortMembersRequest: 0,
    cohortMembersController: null,
    obsOffset: 0,
    obsLimit: 20,
    obsT0Override: null,
    obsEpisodeId: "",
    obsTimeLane: "",
    obsEntityId: "",
    obsRequest: 0,
    obsController: null,
    selectedObs: null,
    detailRequest: 0,
    detailController: null,
  };

  function abortAll() {
    for (const k of [
      "priorityController",
      "focusController",
      "cohortController",
      "cohortMembersController",
      "obsController",
      "detailController",
    ]) {
      fState[k]?.abort();
      fState[k] = null;
    }
  }

  function setText(id, text) {
    const target = byId(id);
    if (target) target.textContent = text;
  }

  function clearObservationDetail(
    message = "选择一条正式观察以查看目标收益、四类基准、M5 对照与结构首事件。",
  ) {
    fState.detailController?.abort();
    fState.detailController = null;
    fState.detailRequest += 1;
    fState.selectedObs = null;
    byId("formalObsDetail")?.replaceChildren();
    setText("formalObsDetailStatus", message);
  }

  async function loadFormalPriorityPanel(page = 1) {
    const ctx = fState.context;
    const root = byId("formalPriorityList");
    const statusEl = byId("formalPriorityStatus");
    if (!root || !statusEl) return;
    if (!ctx?.target_session) {
      statusEl.textContent = "等待交易日上下文。";
      root.replaceChildren();
      return;
    }
    fState.priorityController?.abort();
    const controller = new AbortController();
    fState.priorityController = controller;
    const token = ++fState.priorityRequest;
    const dToken = fState.dateToken;
    fState.priorityPage = Math.max(1, page);
    statusEl.textContent = `正在读取 ${ctx.target_session} 全市场正式 Priority / 风险 / 雷达 / 近失…`;

    try {
      const q = new URLSearchParams({
        target_session: ctx.target_session,
        d1_history_session_count: String(ctx.d1_history_session_count || 60),
        limit: "1",
        priority_page: String(fState.priorityPage),
        priority_page_size: "15",
      });
      if (fState.priorityStatus) {
        q.set("priority_status", fState.priorityStatus);
      }
      const data = await api(
        `/api/product/research-day?${q}`,
        undefined,
        controller.signal,
      );
      if (token !== fState.priorityRequest || dToken !== fState.dateToken) {
        return;
      }

      const r04 = data.r04_formal_summary;
      if (!r04 || r04.status !== "AVAILABLE") {
        statusEl.textContent = `全市场正式 Priority：NOT_COMPUTED（${r04?.reason || "当日尚未完成 R04 正式生命周期计算"}）。`;
        root.replaceChildren(
          el(
            "div",
            "当前交易日尚未保存正式 R04（D2 / Risk / Priority）事实，不以来源级排名替代。",
            "list-empty",
          ),
        );
        if (byId("formalPriorityPrev"))
          byId("formalPriorityPrev").disabled = true;
        if (byId("formalPriorityNext"))
          byId("formalPriorityNext").disabled = true;
        setText("formalPriorityPage", "—");
        return;
      }

      const pri = r04.stock_priority || {};
      const items = Array.isArray(pri.items) ? pri.items : [];
      const total = Number(pri.total ?? items.length);
      const pageSize = Number(pri.page_size ?? 15);
      const risk = r04.stock_risk_summary || {};
      const radarEvents = Array.isArray(r04.radar_events)
        ? r04.radar_events
        : [];
      const nearMissItems = Array.isArray(r04.near_miss_items)
        ? r04.near_miss_items
        : [];

      statusEl.textContent = `已读取全市场正式 Priority ${total} 条（静态排序，非今日变化；全市场风险覆盖 ${risk.known ?? 0}/${risk.total ?? 0}，未知 ${risk.unknown ?? 0}；雷达 ${radarEvents.length}；近失 ${nearMissItems.length}）。`;

      root.replaceChildren();
      if (!items.length) {
        root.append(
          el(
            "div",
            `已完成计算（AVAILABLE），当前筛选条件下合法零结果（0 / ${total}）。`,
            "list-empty",
          ),
        );
      } else {
        const table = el("table");
        const thead = el("thead");
        const trH = el("tr");
        for (const h of [
          "排名",
          "股票",
          "Priority 状态",
          "桶位 / 排序轴",
          "风险（对应本行证券）",
          "原因 / 解释",
          "",
        ]) {
          trH.append(el("th", h));
        }
        thead.append(trH);
        const tbody = el("tbody");
        for (const row of items) {
          const sym = row.source_symbol || "—";
          const riskRow = risk.by_symbol?.[sym];
          const tr = el("tr");
          tr.append(
            el("td", row.priority_rank != null ? `#${row.priority_rank}` : "—"),
            el("td", sym),
            el("td", row.priority_status || "UNKNOWN"),
            el("td", formatPriorityAxes(row)),
            el("td", formatRiskInline(riskRow)),
            el("td", formatPriorityReasons(row)),
          );
          const actionTd = el("td");
          if (sym && sym !== "—") {
            const btn = el("button", "个股详情", "button subtle");
            btn.type = "button";
            btn.addEventListener("click", () => openStock(sym));
            actionTd.append(btn);
          }
          tr.append(actionTd);
          tbody.append(tr);
        }
        table.append(thead, tbody);
        const wrap = el("div", null, "table-scroll");
        wrap.append(table);
        root.append(wrap);
      }

      if (radarEvents.length) {
        const radarSec = el("div", null, "formal-detail-block");
        radarSec.append(
          el("h4", `正式 Radar 雷达事件（全市场 ${radarEvents.length} 条）`),
        );
        const ul = el("ul");
        for (const ev of radarEvents.slice(0, 15)) {
          const text = [
            `${ev.source_symbol || "—"} · ${ev.event_type || "事件"}${ev.episode_id ? ` [${ev.episode_id}]` : ""}`,
            ev.why_now ? `为何此刻：${ev.why_now}` : null,
            ev.waiting_for ? `等待：${ev.waiting_for}` : null,
            ev.invalid_if ? `失效：${ev.invalid_if}` : null,
          ]
            .filter(Boolean)
            .join(" · ");
          ul.append(el("li", text));
        }
        radarSec.append(ul);
        root.append(radarSec);
      }

      if (nearMissItems.length) {
        const nmSec = el("div", null, "formal-detail-block");
        nmSec.append(
          el(
            "h4",
            `正式 Near-Miss 近失解释（全市场 ${nearMissItems.length} 条）`,
          ),
        );
        const ul = el("ul");
        for (const n of nearMissItems.slice(0, 15)) {
          ul.append(
            el(
              "li",
              `${n.source_symbol || "—"} · ${n.scenario || "—"} · 失败谓词 ${n.failed_predicate || "—"} · 差值 ${fmtExact(n.gap, 4)} / 容差 ${fmtExact(n.tolerance, 4)} / 比例 ${fmtExact(n.gap_ratio, 4)}`,
            ),
          );
        }
        nmSec.append(ul);
        root.append(nmSec);
      }

      const maxPage = Math.max(1, Math.ceil(total / pageSize));
      setText(
        "formalPriorityPage",
        `第 ${fState.priorityPage} / ${maxPage} 页（共 ${total} 条）`,
      );
      if (byId("formalPriorityPrev"))
        byId("formalPriorityPrev").disabled = fState.priorityPage <= 1;
      if (byId("formalPriorityNext"))
        byId("formalPriorityNext").disabled = fState.priorityPage >= maxPage;
    } catch (error) {
      if (error.name === "AbortError") return;
      if (token !== fState.priorityRequest || dToken !== fState.dateToken) {
        return;
      }
      statusEl.textContent = `正式 Priority 读取失败：${error.message}`;
    }
  }

  async function loadFormalFocusPanel(offset = 0) {
    const ctx = fState.context;
    const root = byId("formalFocusRows");
    const statusEl = byId("formalFocusStatus");
    if (!root || !statusEl) return;
    if (!ctx?.target_session) {
      statusEl.textContent = "等待交易日上下文。";
      root.replaceChildren();
      return;
    }
    fState.focusController?.abort();
    const controller = new AbortController();
    fState.focusController = controller;
    const token = ++fState.focusRequest;
    const dToken = fState.dateToken;
    fState.focusOffset = Math.max(0, offset);
    statusEl.textContent = `正在读取 ${ctx.target_session} 正式 Focus Episodes…`;

    try {
      const q = new URLSearchParams({
        target_session: ctx.target_session,
        include_exited: String(fState.focusIncludeExited),
        include_archived: String(fState.focusIncludeArchived),
        offset: String(fState.focusOffset),
        limit: String(fState.focusLimit),
      });
      if (fState.focusSymbol) q.set("symbol", fState.focusSymbol);
      const data = await api(
        `/api/product/formal-focus?${q}`,
        undefined,
        controller.signal,
      );
      if (token !== fState.focusRequest || dToken !== fState.dateToken) return;

      const status = data.status || "NOT_COMPUTED";
      const rows = Array.isArray(data.items) ? data.items : [];
      const total = Number(data.total ?? rows.length);

      if (status !== "AVAILABLE" && status !== "EMPTY") {
        statusEl.textContent = `正式 Focus：${statusZh(status)}（${status} · ${data.reason_code || data.reason || "该交易日尚未计算正式 Focus"}）。`;
        root.replaceChildren(
          el(
            "div",
            `截至 ${ctx.target_session} 尚无已完成正式 Focus 事实（${status}）。`,
            "list-empty",
          ),
        );
        if (byId("formalFocusPrev")) byId("formalFocusPrev").disabled = true;
        if (byId("formalFocusNext")) byId("formalFocusNext").disabled = true;
        setText("formalFocusPage", "—");
        return;
      }

      statusEl.textContent = `正式 Focus（截至 ${ctx.target_session}，按 ${data.order || "FOCUS_RECENCY_ORDER_R1"} 排序，股票 Episode 独立于研究排名）：状态 ${status} · 共 ${total} 条 Episode。`;
      root.replaceChildren();
      if (!rows.length) {
        root.append(
          el(
            "div",
            `已完成计算（${status}），当前筛选条件下合法零结果（0 条正式 Episode）。`,
            "list-empty",
          ),
        );
      } else {
        const table = el("table");
        const thead = el("thead");
        const trH = el("tr");
        for (const h of [
          "代码 / 实体",
          "Episode / 场景",
          "跟踪状态 / 成熟度 / 风险",
          "出生日 / 最后核实事件",
          "父子关系 / 锚点",
          "退出信息",
          "操作",
        ]) {
          trH.append(el("th", h));
        }
        thead.append(trH);
        const tbody = el("tbody");
        for (const item of rows) {
          const sym = item.source_symbol || "";
          const entityId = item.entity_id || "—";
          const epId = item.episode_id || "—";
          const tr = el("tr");
          tr.append(
            el(
              "td",
              sym && sym !== entityId
                ? `${sym} (${entityId})`
                : sym || entityId,
            ),
            el("td", `${epId}${item.scenario ? ` · ${item.scenario}` : ""}`),
            el(
              "td",
              `${item.tracking_status || "UNKNOWN"} · 成熟度 ${item.display_maturity || "—"} · 风险 ${item.risk_tier || "—"}`,
            ),
            el(
              "td",
              `出生 ${item.birth_session || "—"} · 最后事件 ${item.last_verified_event_date || "—"} (${item.last_verified_event_type || "—"})`,
            ),
            el(
              "td",
              `${item.parent_episode_id ? `父 ${item.parent_episode_id}` : "首代"}${item.linked_anchor_id ? ` · 锚点 ${item.linked_anchor_id}` : ""}`,
            ),
            el(
              "td",
              item.exit_session
                ? `退出 ${item.exit_session} (${item.exit_reason || "—"})`
                : "未退出",
            ),
          );
          const actionTd = el("td");
          if (sym) {
            const btnStock = el("button", "个股", "button subtle");
            btnStock.type = "button";
            btnStock.addEventListener("click", () => openStock(sym));
            actionTd.append(btnStock);
          }
          const btnObs = el("button", "查看观察", "button subtle");
          btnObs.type = "button";
          btnObs.addEventListener("click", () => {
            clearObservationDetail();
            fState.cohortRuleId = "";
            fState.obsEpisodeId = epId !== "—" ? epId : "";
            fState.obsEntityId = "";
            fState.obsT0Override = null;
            if (byId("formalObsEntity")) {
              byId("formalObsEntity").value = "";
            }
            void loadFormalObservations(0, {
              episodeId: fState.obsEpisodeId,
              t0Override: null,
              ruleIdOverride: "",
            });
          });
          actionTd.append(btnObs);
          tr.append(actionTd);
          tbody.append(tr);
        }
        table.append(thead, tbody);
        const wrap = el("div", null, "table-scroll");
        wrap.append(table);
        root.append(wrap);
      }

      const pageNo = Math.floor(fState.focusOffset / fState.focusLimit) + 1;
      const totalPages = Math.max(1, Math.ceil(total / fState.focusLimit));
      setText(
        "formalFocusPage",
        `第 ${pageNo} / ${totalPages} 页（共 ${total} 条）`,
      );
      if (byId("formalFocusPrev"))
        byId("formalFocusPrev").disabled = fState.focusOffset <= 0;
      if (byId("formalFocusNext"))
        byId("formalFocusNext").disabled =
          fState.focusOffset + rows.length >= total;
    } catch (error) {
      if (error.name === "AbortError") return;
      if (token !== fState.focusRequest || dToken !== fState.dateToken) return;
      statusEl.textContent = `正式 Focus 读取失败：${error.message}`;
    }
  }

  async function loadFormalCohortSummary() {
    const ctx = fState.context;
    const summaryRoot = byId("formalCohortSummary");
    const statusEl = byId("formalCohortStatus");
    if (!summaryRoot || !statusEl) return;
    if (!ctx?.target_session) {
      statusEl.textContent = "等待交易日上下文。";
      summaryRoot.replaceChildren();
      return;
    }
    fState.cohortController?.abort();
    const controller = new AbortController();
    fState.cohortController = controller;
    const token = ++fState.cohortRequest;
    const dToken = fState.dateToken;
    statusEl.textContent = `正在读取 ${ctx.target_session} 正式 13 规则 Cohort 汇总…`;

    try {
      const q = new URLSearchParams({ target_session: ctx.target_session });
      if (fState.cohortEntityType) {
        q.set("entity_type", fState.cohortEntityType);
      }
      const data = await api(
        `/api/product/formal-cohort?${q}`,
        undefined,
        controller.signal,
      );
      if (token !== fState.cohortRequest || dToken !== fState.dateToken) return;

      const status = data.status || "NOT_COMPUTED";
      const rules = Array.isArray(data.rules) ? data.rules : [];
      const completedCount = Array.isArray(data.completed_rules)
        ? data.completed_rules.length
        : rules.length;
      const totalRuleCount = Number(data.total_rule_count ?? 13);
      const incompleteMap = data.incomplete_rules || {};
      const incompleteCount = Object.keys(incompleteMap).length;

      if (
        status === "NOT_COMPUTED" ||
        (status === "INCOMPLETE" && !rules.length)
      ) {
        statusEl.textContent = `正式 Cohort：${statusZh(status)}（${status} · ${data.reason_code || data.reason || "该日尚未保存正式 Cohort 事实"}）。`;
        summaryRoot.replaceChildren(
          el(
            "div",
            `截至 ${ctx.target_session} 尚无已完成正式 Cohort 规则事实（${status}）。`,
            "list-empty",
          ),
        );
        return;
      }

      if (status === "INCOMPLETE") {
        statusEl.textContent = `正式 Cohort（局部完成，仅展示已核实规则）：${status} · 已完成 ${completedCount}/${totalRuleCount} 规则（未完成 ${incompleteCount} 条已隐去未核实数据）。`;
      } else {
        statusEl.textContent = `正式 Cohort（13 规则体系，独立于源级 5 规则）：${status} · 已完成 ${completedCount}/${totalRuleCount} 规则，共 ${rules.length} 条汇总。`;
      }

      summaryRoot.replaceChildren();
      if (!rules.length) {
        summaryRoot.append(
          el(
            "div",
            "已完成计算（AVAILABLE），当前筛选条件下无规则汇总记录。",
            "list-empty",
          ),
        );
        return;
      }

      const table = el("table");
      const thead = el("thead");
      const trH = el("tr");
      for (const h of [
        "正式规则 ID",
        "实体类型",
        "分母总数",
        "MATCH",
        "NO_MATCH",
        "UNKNOWN",
        "未映射 / 排除",
        "事件数",
        "操作",
      ]) {
        trH.append(el("th", h));
      }
      thead.append(trH);
      const tbody = el("tbody");
      for (const r of rules) {
        const rid = r.rule_id || "—";
        const tr = el("tr");
        tr.append(
          el("td", rid),
          el("td", r.entity_type || "—"),
          el("td", r.total != null ? r.total : "—"),
          el("td", r.match_count != null ? r.match_count : "—"),
          el("td", r.no_match_count != null ? r.no_match_count : "—"),
          el("td", r.unknown_count != null ? r.unknown_count : "—"),
          el(
            "td",
            `${r.unmapped_unknown_count != null ? r.unmapped_unknown_count : "—"} / ${r.excluded_count != null ? r.excluded_count : "—"}`,
          ),
          el("td", r.event_count != null ? r.event_count : "—"),
        );
        const tdAct = el("td");
        const btnMembers = el("button", "规则成员", "button subtle");
        btnMembers.type = "button";
        btnMembers.addEventListener("click", () => {
          void loadFormalCohortMembers(rid, 0);
        });
        const btnObs = el("button", "查看观察", "button subtle");
        btnObs.type = "button";
        btnObs.addEventListener("click", () => {
          clearObservationDetail();
          fState.obsEpisodeId = "";
          fState.obsEntityId = "";
          if (byId("formalObsEntity")) byId("formalObsEntity").value = "";
          void loadFormalObservations(0, {
            t0Override: ctx.target_session,
            ruleIdOverride: rid,
            episodeId: "",
          });
        });
        tdAct.append(btnMembers, btnObs);
        tr.append(tdAct);
        tbody.append(tr);
      }
      table.append(thead, tbody);
      const wrap = el("div", null, "table-scroll");
      wrap.append(table);
      summaryRoot.append(wrap);
    } catch (error) {
      if (error.name === "AbortError") return;
      if (token !== fState.cohortRequest || dToken !== fState.dateToken) return;
      statusEl.textContent = `正式 Cohort 读取失败：${error.message}`;
    }
  }

  async function loadFormalCohortMembers(ruleId, offset = 0) {
    const ctx = fState.context;
    const root = byId("formalCohortMembersRows");
    const statusEl = byId("formalCohortMembersStatus");
    if (!root || !statusEl) return;
    if (!ctx?.target_session || !ruleId) {
      root.replaceChildren();
      setText("formalCohortMembersPage", "—");
      if (byId("formalCohortMembersPrev"))
        byId("formalCohortMembersPrev").disabled = true;
      if (byId("formalCohortMembersNext"))
        byId("formalCohortMembersNext").disabled = true;
      return;
    }
    fState.cohortMembersController?.abort();
    const controller = new AbortController();
    fState.cohortMembersController = controller;
    const token = ++fState.cohortMembersRequest;
    const dToken = fState.dateToken;
    fState.cohortMemberRuleId = ruleId;
    fState.cohortMemberOffset = Math.max(0, offset);
    statusEl.textContent = `正在读取规则 ${ruleId}（${ctx.target_session}）全部成员评价…`;

    try {
      const q = new URLSearchParams({
        target_session: ctx.target_session,
        rule_id: ruleId,
        offset: String(fState.cohortMemberOffset),
        limit: String(fState.cohortMemberLimit),
      });
      if (fState.cohortEntityType) {
        q.set("entity_type", fState.cohortEntityType);
      }
      if (fState.cohortMemberState) {
        q.set("state", fState.cohortMemberState);
      }
      const data = await api(
        `/api/product/formal-cohort?${q}`,
        undefined,
        controller.signal,
      );
      if (
        token !== fState.cohortMembersRequest ||
        dToken !== fState.dateToken
      ) {
        return;
      }

      const status = data.status || "NOT_COMPUTED";
      const rows = Array.isArray(data.items) ? data.items : [];
      const total = Number(data.total ?? rows.length);
      statusEl.textContent = `规则成员明细（${ruleId} · ${ctx.target_session}${fState.cohortMemberState ? ` · 状态 ${fState.cohortMemberState}` : ""}）：${status} · 共 ${total} 条。`;
      root.replaceChildren();
      if (!rows.length) {
        root.append(
          el(
            "div",
            `状态 ${status}，当前条件下无成员评价记录（0 / ${total}）。`,
            "list-empty",
          ),
        );
      } else {
        const table = el("table");
        const thead = el("thead");
        const trH = el("tr");
        for (const h of [
          "实体",
          "类型",
          "池状态",
          "评价状态",
          "事件数",
          "原因 / 子事件",
          "操作",
        ]) {
          trH.append(el("th", h));
        }
        thead.append(trH);
        const tbody = el("tbody");
        for (const item of rows) {
          const tr = el("tr");
          const sym = item.source_symbol || "";
          const label =
            sym && sym !== item.entity_id
              ? `${sym} (${item.entity_id})`
              : item.entity_id || "—";
          const reasons = (item.reasons || []).filter(Boolean).join("、");
          const subText = (item.subrows || [])
            .map(
              (s) =>
                `${s.sub_event_key || "子事件"}:${s.sub_state || "—"}/${s.admission_status || "—"}${s.event_id ? `[${s.event_id}]` : ""}`,
            )
            .join("；");
          tr.append(
            el("td", label),
            el(
              "td",
              `${item.entity_type || "—"}${item.board_kind ? `/${item.board_kind}` : ""}`,
            ),
            el("td", item.universe_status || "—"),
            el("td", item.state || "UNKNOWN"),
            el("td", item.event_count != null ? item.event_count : "—"),
            el("td", [reasons, subText].filter(Boolean).join(" | ") || "—"),
          );
          const tdAct = el("td");
          if (item.entity_type === "STOCK" && sym) {
            const btnStock = el("button", "个股", "button subtle");
            btnStock.type = "button";
            btnStock.addEventListener("click", () => openStock(sym));
            tdAct.append(btnStock);
          }
          if (item.state === "TRUE" && item.entity_id) {
            const btnObs = el("button", "观察", "button subtle");
            btnObs.type = "button";
            btnObs.addEventListener("click", () => {
              clearObservationDetail();
              fState.obsEntityId = item.entity_id;
              fState.obsEpisodeId = "";
              if (byId("formalObsEntity")) {
                byId("formalObsEntity").value = item.entity_id;
              }
              void loadFormalObservations(0, {
                t0Override: ctx.target_session,
                ruleIdOverride: ruleId,
                episodeId: "",
              });
            });
            tdAct.append(btnObs);
          }
          tr.append(tdAct);
          tbody.append(tr);
        }
        table.append(thead, tbody);
        const wrap = el("div", null, "table-scroll");
        wrap.append(table);
        root.append(wrap);
      }

      const pageNo =
        Math.floor(fState.cohortMemberOffset / fState.cohortMemberLimit) + 1;
      const totalPages = Math.max(
        1,
        Math.ceil(total / fState.cohortMemberLimit),
      );
      setText(
        "formalCohortMembersPage",
        `第 ${pageNo} / ${totalPages} 页（共 ${total} 条）`,
      );
      if (byId("formalCohortMembersPrev"))
        byId("formalCohortMembersPrev").disabled =
          fState.cohortMemberOffset <= 0;
      if (byId("formalCohortMembersNext"))
        byId("formalCohortMembersNext").disabled =
          fState.cohortMemberOffset + rows.length >= total;
    } catch (error) {
      if (error.name === "AbortError") return;
      if (
        token !== fState.cohortMembersRequest ||
        dToken !== fState.dateToken
      ) {
        return;
      }
      statusEl.textContent = `规则成员明细读取失败：${error.message}`;
    }
  }

  async function loadFormalObservations(offset = 0, options = {}) {
    const ctx = fState.context;
    const root = byId("formalObsRows");
    const statusEl = byId("formalObsStatus");
    if (!root || !statusEl) return;

    const opts =
      typeof options === "string" ? { t0Override: options } : options || {};
    if (opts.ruleIdOverride !== undefined) {
      fState.cohortRuleId = opts.ruleIdOverride;
    }
    if (opts.episodeId !== undefined) {
      fState.obsEpisodeId = opts.episodeId;
    }
    if (opts.t0Override !== undefined) {
      fState.obsT0Override = opts.t0Override;
    }

    const useEpisodeMode = Boolean(
      fState.obsEpisodeId && !fState.obsT0Override,
    );
    const t0 = useEpisodeMode
      ? null
      : fState.obsT0Override || ctx?.target_session;
    if (!t0 && !fState.obsEpisodeId) {
      statusEl.textContent = "等待交易日上下文。";
      root.replaceChildren();
      return;
    }

    fState.obsController?.abort();
    const controller = new AbortController();
    fState.obsController = controller;
    const token = ++fState.obsRequest;
    const dToken = fState.dateToken;
    fState.obsOffset = Math.max(0, offset);
    statusEl.textContent = useEpisodeMode
      ? `正在读取 Episode ${fState.obsEpisodeId}（截至 ${ctx?.target_session || "—"}）关联正式观察…`
      : `正在读取 T0=${t0} 正式观察列表…`;

    try {
      const q = new URLSearchParams({
        offset: String(fState.obsOffset),
        limit: String(fState.obsLimit),
      });
      if (t0) {
        q.set("t0_session", t0);
      } else if (ctx?.target_session) {
        q.set("as_of_date", ctx.target_session);
      }
      if (fState.obsEpisodeId) q.set("episode_id", fState.obsEpisodeId);
      if (fState.cohortRuleId) q.set("rule_id", fState.cohortRuleId);
      if (fState.obsTimeLane) q.set("time_lane", fState.obsTimeLane);
      if (fState.obsEntityId) q.set("entity_id", fState.obsEntityId);

      const data = await api(
        `/api/product/formal-observations?${q}`,
        undefined,
        controller.signal,
      );
      if (token !== fState.obsRequest || dToken !== fState.dateToken) return;

      const status = data.status || "NOT_COMPUTED";
      const rows = Array.isArray(data.items) ? data.items : [];
      const total = Number(data.total ?? rows.length);

      const scopeLabel = [
        t0 ? `T0=${t0}` : `截至 ${ctx?.target_session || "—"}`,
        fState.obsEpisodeId ? `Episode ${fState.obsEpisodeId}` : null,
        fState.cohortRuleId ? `规则 ${fState.cohortRuleId}` : null,
        fState.obsEntityId ? `实体 ${fState.obsEntityId}` : null,
        fState.obsTimeLane ? `Lane ${fState.obsTimeLane}` : null,
      ]
        .filter(Boolean)
        .join(" · ");

      const incompleteScopes = Array.isArray(data.incomplete_scopes)
        ? data.incomplete_scopes
        : [];
      const incompleteNote =
        status === "INCOMPLETE" && incompleteScopes.length
          ? ` · 未完成范围 ${incompleteScopes.length} 项（仅展示已完成规则观察）`
          : "";
      statusEl.textContent = `正式观察（${scopeLabel}）：${status}${incompleteNote} · 共 ${total} 条（NON_PIT 事后观察）。`;
      root.replaceChildren();
      if (!rows.length) {
        root.append(
          el(
            "div",
            `状态 ${status}，当前条件下无正式观察记录（0 / ${total}）。`,
            "list-empty",
          ),
        );
      } else {
        const table = el("table");
        const thead = el("thead");
        const trH = el("tr");
        for (const h of [
          "Obs ID",
          "实体",
          "规则",
          "Lane",
          "登记类型",
          "T0",
          "Episode / 父观察 / Event / Anchor",
          "捕获时钟 / NON_PIT",
          "操作",
        ]) {
          trH.append(el("th", h));
        }
        thead.append(trH);
        const tbody = el("tbody");
        for (const obs of rows) {
          const oid = obs.observation_id;
          const obsT0 = obs.t0_session || t0 || "";
          const lineage = [
            obs.episode_id ? `Ep:${obs.episode_id}` : null,
            obs.parent_observation_id != null
              ? `父Obs:#${obs.parent_observation_id}`
              : null,
            obs.event_id ? `Ev:${obs.event_id}` : null,
            obs.linked_anchor_id ? `Anc:${obs.linked_anchor_id}` : null,
          ]
            .filter(Boolean)
            .join(" · ");
          const clockText = [
            obs.first_captured_at ? `捕获 ${obs.first_captured_at}` : null,
            "NON_PIT",
          ]
            .filter(Boolean)
            .join(" · ");
          const tr = el("tr");
          tr.append(
            el("td", `#${oid}`),
            el(
              "td",
              obs.source_symbol && obs.source_symbol !== obs.entity_id
                ? `${obs.source_symbol} (${obs.entity_id})`
                : obs.entity_id || "—",
            ),
            el("td", obs.rule_id || "—"),
            el("td", obs.time_lane || "—"),
            el("td", obs.enrollment_kind || "—"),
            el("td", obsT0 || "—"),
            el("td", lineage || "—"),
            el("td", clockText),
          );
          const tdAct = el("td");
          const btn = el("button", "基准与M5 / 结构事件", "button primary");
          btn.type = "button";
          btn.addEventListener("click", () => {
            if (dToken !== fState.dateToken) return;
            fState.selectedObs = obs;
            void loadObservationVerificationDetail(obsT0, oid);
          });
          tdAct.append(btn);
          tr.append(tdAct);
          tbody.append(tr);
        }
        table.append(thead, tbody);
        const wrap = el("div", null, "table-scroll");
        wrap.append(table);
        root.append(wrap);
      }

      const pageNo = Math.floor(fState.obsOffset / fState.obsLimit) + 1;
      const totalPages = Math.max(1, Math.ceil(total / fState.obsLimit));
      setText(
        "formalObsPage",
        `第 ${pageNo} / ${totalPages} 页（共 ${total} 条）`,
      );
      if (byId("formalObsPrev"))
        byId("formalObsPrev").disabled = fState.obsOffset <= 0;
      if (byId("formalObsNext"))
        byId("formalObsNext").disabled =
          fState.obsOffset + rows.length >= total;
    } catch (error) {
      if (error.name === "AbortError") return;
      if (token !== fState.obsRequest || dToken !== fState.dateToken) return;
      statusEl.textContent = `正式观察读取失败：${error.message}`;
    }
  }

  async function loadObservationVerificationDetail(t0Session, observationId) {
    const ctx = fState.context;
    const root = byId("formalObsDetail");
    const statusEl = byId("formalObsDetailStatus");
    if (!root || !statusEl) return;
    fState.detailController?.abort();
    const controller = new AbortController();
    fState.detailController = controller;
    const token = ++fState.detailRequest;
    const dToken = fState.dateToken;
    // 历史回看严格默认 as_of = 全站所选交易日，绝不以 research_cutoff 泄漏未来成熟收益
    const asOf = ctx?.target_session || t0Session;
    if (!t0Session || !asOf || t0Session > asOf) {
      statusEl.textContent = `观察 #${observationId} 时点无效（T0=${t0Session || "—"} > 所选日 as_of=${asOf || "—"}）。`;
      root.replaceChildren();
      return;
    }
    statusEl.textContent = `正在读取观察 #${observationId}（T0=${t0Session}, as_of=${asOf}）的四类基准、M5 对照与结构首事件…`;
    root.replaceChildren();

    const q = new URLSearchParams({
      t0_session: t0Session,
      observation_id: String(observationId),
      as_of_date: asOf,
    });
    const [bmSettled, structSettled] = await Promise.allSettled([
      api(
        `/api/product/formal-benchmarks-m5?${q}`,
        undefined,
        controller.signal,
      ),
      api(
        `/api/product/formal-structure-events?${q}`,
        undefined,
        controller.signal,
      ),
    ]);
    if (token !== fState.detailRequest || dToken !== fState.dateToken) return;

    const bmOk = bmSettled.status === "fulfilled";
    const structOk = structSettled.status === "fulfilled";
    if (!bmOk && bmSettled.reason?.name === "AbortError") return;
    if (!structOk && structSettled.reason?.name === "AbortError") return;

    const bmData = bmOk ? bmSettled.value : null;
    const structData = structOk ? structSettled.value : null;
    const bmStatusLabel = bmOk
      ? bmData.status || "—"
      : `ERROR (${bmSettled.reason?.message || "读取失败"})`;
    const structStatusLabel = structOk
      ? structData.status || "—"
      : `ERROR (${structSettled.reason?.message || "读取失败"})`;

    statusEl.textContent = `观察 #${observationId} 验证结果（T0=${t0Session} · 截至所选日 as_of=${asOf} · NON_PIT 事后描述，非事前预测）：基准/M5=${bmStatusLabel} · 结构首事件=${structStatusLabel}`;

    // 1. 目标绝对端点收益（合同不伪造目标路径 MFE/MAE/MDD）
    const secTarget = el("div", null, "formal-detail-block");
    secTarget.append(
      el("h4", "目标绝对端点收益（按官方期限；目标不含路径 MFE/MAE/MDD）"),
    );
    if (!bmOk) {
      secTarget.append(
        el(
          "p",
          `基准与目标收益接口读取失败：${bmSettled.reason?.message || "未知错误"}（不影响下方独立结构首事件读取）。`,
        ),
      );
    } else {
      const outcomes = Array.isArray(bmData.target_outcomes)
        ? bmData.target_outcomes
        : [];
      if (!outcomes.length) {
        secTarget.append(
          el(
            "p",
            `无已存目标端点结局（状态 ${bmData.status || "NOT_COMPUTED"}）。`,
          ),
        );
      } else {
        const tbl = el("table");
        const thead = el("thead");
        const hr = el("tr");
        for (const h of [
          "期限",
          "端点日",
          "读取状态",
          "结局质量",
          "目标收益",
          "报价延迟",
          "终值 / 质量",
          "原因码",
        ]) {
          hr.append(el("th", h));
        }
        thead.append(hr);
        const tbody = el("tbody");
        for (const o of outcomes) {
          const allowNum = canShowNumeric(o.read_status, o.outcome_quality);
          const tr = el("tr");
          tr.append(
            el("td", o.horizon != null ? `T+${o.horizon}` : "—"),
            el("td", o.endpoint_session || "—"),
            el("td", `${o.read_status || "—"} (${statusZh(o.read_status)})`),
            el(
              "td",
              o.outcome_quality
                ? `${o.outcome_quality} (${statusZh(o.outcome_quality)})`
                : "—",
            ),
            el("td", allowNum ? fmtPct(o.target_return) : "—"),
            el(
              "td",
              o.quote_age_sessions != null ? `${o.quote_age_sessions}日` : "—",
            ),
            el(
              "td",
              o.terminal_value != null
                ? `${fmtExact(o.terminal_value, 4)} (${o.terminal_value_quality || "—"})`
                : o.terminal_value_quality || "—",
            ),
            el(
              "td",
              Array.isArray(o.reason_codes) && o.reason_codes.length
                ? o.reason_codes.join("、")
                : "—",
            ),
          );
          tbody.append(tr);
        }
        tbl.append(thead, tbody);
        const wrap = el("div", null, "table-scroll");
        wrap.append(tbl);
        secTarget.append(wrap);
      }
    }
    root.append(secTarget);

    // 2. 四类固定成员基准对照 + 固定篮子成员原权重
    const secBm = el("div", null, "formal-detail-block");
    secBm.append(
      el("h4", "四类固定成员基准对照（市场 / 行业 / 概念 / Rotation）"),
    );
    if (!bmOk) {
      secBm.append(el("p", "基准接口不可用。"));
    } else {
      const benchmarks = Array.isArray(bmData.benchmarks)
        ? bmData.benchmarks
        : [];
      if (!benchmarks.length) {
        secBm.append(el("p", "暂无已存四类基准对照记录。"));
      } else {
        const tbl = el("table");
        const thead = el("thead");
        const hr = el("tr");
        for (const h of [
          "基准类型",
          "基准对象",
          "期限",
          "端点日",
          "状态 / 质量",
          "基准收益",
          "相对收益",
          "基准收盘路径 MFE/MAE/MDD",
          "固定成员覆盖 / 估值",
          "原因码",
        ]) {
          hr.append(el("th", h));
        }
        thead.append(hr);
        const tbody = el("tbody");
        for (const b of benchmarks) {
          const allowNum = canShowNumeric(b.read_status, b.outcome_quality);
          const pathText = allowNum
            ? `${fmtPct(b.mfe_close, { showExact: false })} / ${fmtPct(b.mae_close, { showExact: false })} / ${fmtPct(b.mdd_close, { showExact: false })}`
            : "—";
          const covText =
            b.basket_member_count != null
              ? `${b.evaluable_member_count ?? 0}/${b.basket_member_count}${b.coverage_ratio != null ? ` (${fmtPct(b.coverage_ratio, { showExact: false })})` : ""}${b.estimated_member_count ? ` · 估值 ${b.estimated_member_count}` : ""}`
              : "—";
          const tr = el("tr");
          tr.append(
            el("td", b.benchmark_kind || "—"),
            el("td", b.benchmark_ref_id || "—"),
            el("td", b.horizon != null ? `T+${b.horizon}` : "—"),
            el("td", b.endpoint_session || "—"),
            el("td", `${b.read_status || "—"} / ${b.outcome_quality || "—"}`),
            el("td", allowNum ? fmtPct(b.benchmark_return) : "—"),
            el("td", allowNum ? fmtPct(b.relative_return) : "—"),
            el("td", pathText),
            el("td", covText),
            el(
              "td",
              Array.isArray(b.reason_codes) && b.reason_codes.length
                ? b.reason_codes.join("、")
                : "—",
            ),
          );
          tbody.append(tr);
        }
        tbl.append(thead, tbody);
        const wrap = el("div", null, "table-scroll");
        wrap.append(tbl);
        secBm.append(wrap);
      }

      const bmMembers = Array.isArray(bmData.benchmark_members)
        ? bmData.benchmark_members
        : [];
      if (bmMembers.length) {
        const details = el("details");
        details.append(
          el(
            "summary",
            `查看固定基准篮子成员与原权重（共 ${bmMembers.length} 条）`,
          ),
        );
        const tbl = el("table");
        const thead = el("thead");
        const hr = el("tr");
        for (const h of [
          "基准类型",
          "基准对象",
          "成员实体",
          "来源代码",
          "原权重",
          "T0 P0",
          "P0 质量",
        ]) {
          hr.append(el("th", h));
        }
        thead.append(hr);
        const tbody = el("tbody");
        for (const m of bmMembers) {
          const tr = el("tr");
          tr.append(
            el("td", m.benchmark_kind || "—"),
            el("td", m.benchmark_ref_id || "—"),
            el("td", m.member_entity_id || "—"),
            el("td", m.source_symbol || "—"),
            el("td", fmtPct(m.weight)),
            el("td", fmtExact(m.t0_p0, 4)),
            el("td", m.t0_p0_quality || "—"),
          );
          tbody.append(tr);
        }
        tbl.append(thead, tbody);
        const wrap = el("div", null, "table-scroll");
        wrap.append(tbl);
        details.append(wrap);
        secBm.append(details);
      }
    }
    root.append(secBm);

    // 3. M5 ITT 与 CLEAN_SENSITIVITY 对照 + 冻结对照成员集合
    const secM5 = el("div", null, "formal-detail-block");
    secM5.append(el("h4", "M5 匹配对照（ITT 与 CLEAN_SENSITIVITY）"));
    if (!bmOk) {
      secM5.append(el("p", "M5 对照接口不可用。"));
    } else {
      const m5Rows = Array.isArray(bmData.m5_outcomes)
        ? bmData.m5_outcomes
        : [];
      if (!m5Rows.length) {
        secM5.append(el("p", "暂无已存 M5 对照结局记录。"));
      } else {
        const tbl = el("table");
        const thead = el("thead");
        const hr = el("tr");
        for (const h of [
          "口径 (variant)",
          "期限",
          "匹配状态",
          "对照数 k",
          "读取状态 / 质量",
          "对照收益",
          "超额差值",
          "原因码",
        ]) {
          hr.append(el("th", h));
        }
        thead.append(hr);
        const tbody = el("tbody");
        for (const m of m5Rows) {
          const allowNum = canShowNumeric(m.read_status, m.outcome_quality);
          const tr = el("tr");
          tr.append(
            el("td", m.variant || "—"),
            el("td", m.horizon != null ? `T+${m.horizon}` : "—"),
            el("td", m.match_status || "—"),
            el("td", m.match_k != null ? m.match_k : "—"),
            el("td", `${m.read_status || "—"} / ${m.outcome_quality || "—"}`),
            el("td", allowNum ? fmtPct(m.control_return) : "—"),
            el("td", allowNum ? fmtPct(m.excess_return) : "—"),
            el(
              "td",
              Array.isArray(m.reason_codes) && m.reason_codes.length
                ? m.reason_codes.join("、")
                : "—",
            ),
          );
          tbody.append(tr);
        }
        tbl.append(thead, tbody);
        const wrap = el("div", null, "table-scroll");
        wrap.append(tbl);
        secM5.append(wrap);
      }

      const m5Controls = Array.isArray(bmData.m5_controls)
        ? bmData.m5_controls
        : [];
      if (m5Controls.length) {
        const details = el("details");
        details.append(
          el(
            "summary",
            `查看 M5 冻结对照成员集合（共 ${m5Controls.length} 条）`,
          ),
        );
        const tbl = el("table");
        const thead = el("thead");
        const hr = el("tr");
        for (const h of [
          "排名",
          "对照实体",
          "对照代码",
          "匹配状态",
          "距离",
          "权重",
          "T0 P0",
        ]) {
          hr.append(el("th", h));
        }
        thead.append(hr);
        const tbody = el("tbody");
        for (const c of m5Controls) {
          const tr = el("tr");
          tr.append(
            el("td", c.control_rank != null ? c.control_rank : "—"),
            el("td", c.control_entity_id || "—"),
            el("td", c.control_symbol || "—"),
            el("td", c.match_status || "—"),
            el("td", fmtExact(c.distance, 4)),
            el("td", fmtPct(c.weight)),
            el("td", fmtExact(c.t0_p0, 4)),
          );
          tbody.append(tr);
        }
        tbl.append(thead, tbody);
        const wrap = el("div", null, "table-scroll");
        wrap.append(tbl);
        details.append(wrap);
        secM5.append(details);
      }
    }
    root.append(secM5);

    // 4. 正式原结构首事件（独立于基准/M5，不因基准失败而被遮蔽）
    const secStruct = el("div", null, "formal-detail-block");
    secStruct.append(el("h4", "正式原结构首事件"));
    if (!structOk) {
      secStruct.append(
        el(
          "p",
          `结构首事件接口读取失败：${structSettled.reason?.message || "未知错误"}。`,
        ),
      );
    } else {
      const structItems = Array.isArray(structData.items)
        ? structData.items
        : [];
      if (!structItems.length) {
        secStruct.append(
          el(
            "p",
            `无已存结构首事件（状态 ${structData.status || "NOT_COMPUTED"}${structData.reason_code ? ` · ${structData.reason_code}` : ""}）。`,
          ),
        );
      } else {
        const tbl = el("table");
        const thead = el("thead");
        const hr = el("tr");
        for (const h of [
          "期限",
          "端点日",
          "首次退出（类型 / 日期 / 质量）",
          "已知上界（类型 / 日期）",
          "首次结构事件（类型 / 日期）",
          "期内全部事件",
          "原因码",
        ]) {
          hr.append(el("th", h));
        }
        thead.append(hr);
        const tbody = el("tbody");
        for (const ev of structItems) {
          const exitStr = ev.first_exit_type
            ? `${ev.first_exit_type} · ${ev.first_exit_session || "—"} (${ev.first_exit_quality || "—"})`
            : `无 (${ev.first_exit_quality || "—"})`;
          const ubStr = ev.known_upper_bound_type
            ? `${ev.known_upper_bound_type} · ${ev.known_upper_bound_session || "—"}`
            : "—";
          const structStr = ev.first_structure_event_type
            ? `${ev.first_structure_event_type} · ${ev.first_structure_event_session || "—"}`
            : "无";
          const tr = el("tr");
          tr.append(
            el("td", ev.horizon != null ? `T+${ev.horizon}` : "—"),
            el("td", ev.endpoint_session || "—"),
            el("td", exitStr),
            el("td", ubStr),
            el("td", structStr),
            el(
              "td",
              Array.isArray(ev.any_events) && ev.any_events.length
                ? ev.any_events.join("、")
                : "无",
            ),
            el(
              "td",
              Array.isArray(ev.reason_codes) && ev.reason_codes.length
                ? ev.reason_codes.join("、")
                : "—",
            ),
          );
          tbody.append(tr);
        }
        tbl.append(thead, tbody);
        const wrap = el("div", null, "table-scroll");
        wrap.append(tbl);
        secStruct.append(wrap);
      }
    }
    root.append(secStruct);
  }

  function bindEvents() {
    byId("formalPriorityStatusFilter")?.addEventListener("change", (e) => {
      fState.priorityStatus = e.target.value;
      void loadFormalPriorityPanel(1);
    });
    byId("formalPriorityPrev")?.addEventListener("click", () => {
      if (fState.priorityPage > 1) {
        void loadFormalPriorityPanel(fState.priorityPage - 1);
      }
    });
    byId("formalPriorityNext")?.addEventListener("click", () => {
      void loadFormalPriorityPanel(fState.priorityPage + 1);
    });

    byId("formalFocusIncludeExited")?.addEventListener("change", (e) => {
      fState.focusIncludeExited = Boolean(e.target.checked);
      void loadFormalFocusPanel(0);
    });
    byId("formalFocusIncludeArchived")?.addEventListener("change", (e) => {
      fState.focusIncludeArchived = Boolean(e.target.checked);
      void loadFormalFocusPanel(0);
    });
    byId("formalFocusRefresh")?.addEventListener("click", () => {
      fState.focusSymbol = (byId("formalFocusSymbol")?.value || "")
        .trim()
        .toUpperCase();
      void loadFormalFocusPanel(0);
    });
    byId("formalFocusPrev")?.addEventListener("click", () => {
      void loadFormalFocusPanel(
        Math.max(0, fState.focusOffset - fState.focusLimit),
      );
    });
    byId("formalFocusNext")?.addEventListener("click", () => {
      void loadFormalFocusPanel(fState.focusOffset + fState.focusLimit);
    });

    byId("formalCohortEntityType")?.addEventListener("change", (e) => {
      fState.cohortEntityType = e.target.value;
      fState.cohortMemberOffset = 0;
      void loadFormalCohortSummary();
      if (fState.cohortMemberRuleId) {
        void loadFormalCohortMembers(fState.cohortMemberRuleId, 0);
      }
    });
    byId("formalCohortMemberState")?.addEventListener("change", (e) => {
      fState.cohortMemberState = e.target.value;
      if (fState.cohortMemberRuleId) {
        void loadFormalCohortMembers(fState.cohortMemberRuleId, 0);
      }
    });
    byId("formalCohortMembersPrev")?.addEventListener("click", () => {
      if (fState.cohortMemberRuleId) {
        void loadFormalCohortMembers(
          fState.cohortMemberRuleId,
          Math.max(0, fState.cohortMemberOffset - fState.cohortMemberLimit),
        );
      }
    });
    byId("formalCohortMembersNext")?.addEventListener("click", () => {
      if (fState.cohortMemberRuleId) {
        void loadFormalCohortMembers(
          fState.cohortMemberRuleId,
          fState.cohortMemberOffset + fState.cohortMemberLimit,
        );
      }
    });

    byId("formalObsRefresh")?.addEventListener("click", () => {
      clearObservationDetail();
      fState.obsTimeLane = byId("formalObsLane")?.value || "";
      fState.obsEntityId = (byId("formalObsEntity")?.value || "")
        .trim()
        .toUpperCase();
      void loadFormalObservations(0);
    });
    byId("formalObsResetRule")?.addEventListener("click", () => {
      clearObservationDetail();
      fState.cohortRuleId = "";
      fState.obsEntityId = "";
      fState.obsEpisodeId = "";
      fState.obsT0Override = null;
      fState.obsTimeLane = "";
      if (byId("formalObsEntity")) byId("formalObsEntity").value = "";
      if (byId("formalObsLane")) byId("formalObsLane").value = "";
      void loadFormalObservations(0);
    });
    byId("formalObsPrev")?.addEventListener("click", () => {
      clearObservationDetail();
      void loadFormalObservations(
        Math.max(0, fState.obsOffset - fState.obsLimit),
      );
    });
    byId("formalObsNext")?.addEventListener("click", () => {
      clearObservationDetail();
      void loadFormalObservations(fState.obsOffset + fState.obsLimit);
    });
  }

  bindEvents();

  return {
    onDateChange(context, activePage) {
      fState.dateToken += 1;
      abortAll();
      fState.context = context;
      fState.priorityPage = 1;
      fState.focusOffset = 0;
      fState.cohortRuleId = "";
      fState.cohortMemberRuleId = "";
      fState.cohortMemberOffset = 0;
      fState.obsOffset = 0;
      fState.obsEpisodeId = "";
      fState.obsT0Override = null;
      byId("formalPriorityList")?.replaceChildren();
      byId("formalFocusRows")?.replaceChildren();
      byId("formalCohortSummary")?.replaceChildren();
      byId("formalCohortMembersRows")?.replaceChildren();
      setText(
        "formalCohortMembersStatus",
        "选择一条已完成规则的“规则成员”以查看全部 MATCH / NO_MATCH / UNKNOWN 评价及子事件。",
      );
      setText("formalCohortMembersPage", "—");
      if (byId("formalCohortMembersPrev"))
        byId("formalCohortMembersPrev").disabled = true;
      if (byId("formalCohortMembersNext"))
        byId("formalCohortMembersNext").disabled = true;
      byId("formalObsRows")?.replaceChildren();
      setText("formalObsPage", "—");
      if (byId("formalObsPrev")) byId("formalObsPrev").disabled = true;
      if (byId("formalObsNext")) byId("formalObsNext").disabled = true;
      clearObservationDetail();
      if (context?.contextReady) {
        void loadFormalPriorityPanel(1);
        if (activePage === "focus") {
          void loadFormalFocusPanel(0);
          void loadFormalCohortSummary();
          void loadFormalObservations(0);
        }
      }
    },
    onPageActive(page, context) {
      fState.context = context;
      if (!context?.contextReady) return;
      if (page === "overview" || page === "stocks") {
        void loadFormalPriorityPanel(fState.priorityPage);
      } else if (page === "focus") {
        void loadFormalFocusPanel(fState.focusOffset);
        void loadFormalCohortSummary();
        void loadFormalObservations(fState.obsOffset);
      }
    },
    focusOnSymbol(symbol) {
      clearObservationDetail();
      fState.focusSymbol = symbol;
      fState.obsEntityId = symbol;
      fState.obsEpisodeId = "";
      fState.obsT0Override = null;
      if (byId("formalFocusSymbol")) byId("formalFocusSymbol").value = symbol;
      if (byId("formalObsEntity")) byId("formalObsEntity").value = symbol;
      if (typeof openFocusForSymbol === "function") openFocusForSymbol(symbol);
      void loadFormalFocusPanel(0);
      void loadFormalObservations(0);
    },
  };
}
