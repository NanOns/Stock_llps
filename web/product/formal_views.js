/**
 * Stock A 正式研究消费视图模块（工作包 B/C/D）。
 * 严格只读消费已保存 PG 正式业务事实：
 * - 四场景正式 D0 准入与 R04（D2 / Risk / Priority / Radar / Near-Miss）
 * - 正式 Focus Episodes (/api/product/formal-focus)
 * - 正式 Cohort 13 规则 (/api/product/formal-cohort)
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
};

function el(tag, text = null, className = null) {
  const item = document.createElement(tag);
  if (className) item.className = className;
  if (text !== null && text !== undefined) item.textContent = String(text);
  return item;
}

function fmtPct(val) {
  if (val === null || val === undefined || val === "") return "—";
  if (
    typeof val === "object" &&
    val.numerator !== undefined &&
    val.denominator
  ) {
    const n = Number(val.numerator);
    const d = Number(val.denominator);
    if (Number.isFinite(n) && Number.isFinite(d) && d !== 0) {
      return `${((n / d) * 100).toFixed(2)}%`;
    }
  }
  const num = Number(val);
  if (Number.isFinite(num)) return `${(num * 100).toFixed(2)}%`;
  return String(val);
}

function fmtNum(val, digits = 4) {
  if (val === null || val === undefined || val === "") return "—";
  if (
    typeof val === "object" &&
    val.numerator !== undefined &&
    val.denominator
  ) {
    return `${val.numerator}/${val.denominator}`;
  }
  const num = Number(val);
  if (Number.isFinite(num)) return num.toFixed(digits);
  return String(val);
}

function statusZh(code) {
  if (!code) return "未知";
  return QUALITY_LABELS[code] || String(code);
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
      ? `正式 Episode ${admission.formal_episode_status || "NO_ACTIVE_EPISODE"}${d2?.anchor_session ? `（Anchor ${d2.anchor_session}）` : ""} · D2 ${admission.d2_status || "AVAILABLE"} · Risk ${admission.risk_status || "AVAILABLE"}${risk?.primary_reason ? `（主因 ${risk.primary_reason}）` : ""} · Priority ${admission.priority_status || "AVAILABLE"}${pri?.rank_in_universe != null ? `（排名 #${pri.rank_in_universe}）` : ""}`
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
      ? `Episode ${admission.formal_episode_status} · Risk ${admission.risk_status} · Priority ${admission.priority_status}${r04.stock_priority?.rank_in_universe != null ? ` #${r04.stock_priority.rank_in_universe}` : ""}`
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
    summaryList.append(
      el(
        "p",
        d2
          ? `D2 主周期：状态 ${d2.primary_state || "ACTIVE"} · 场景 ${d2.scenario || "—"} · Episode #${d2.episode_id ?? "—"} · 锚点日 ${d2.anchor_session || "—"} · 阶段 ${d2.stage || "—"}`
          : "D2 主周期：已计算，当日无活跃正式 Episode（NO_ACTIVE_EPISODE）。",
      ),
      el(
        "p",
        risk
          ? `正式风险：${risk.risk_status || "—"} · 主因 ${risk.primary_reason || "无"} · 其余原因 ${(risk.secondary_reasons || []).join("、") || "无"}`
          : `正式风险：${r04.risk_status || "NOT_IN_FORMAL_UNIVERSE"}（非正式选股池范围）。`,
      ),
      el(
        "p",
        pri
          ? `正式 Priority：${pri.priority_status || "—"} · 排名 ${pri.rank_in_universe != null ? `#${pri.rank_in_universe}` : "未入选"} · 分数 ${fmtNum(pri.priority_score, 4)} · 原因 ${pri.exclusion_reason || pri.primary_reason || "—"}`
          : `正式 Priority：${r04.priority_status || "NOT_IN_FORMAL_UNIVERSE"}。`,
      ),
    );
    if (Array.isArray(r04.radar_events) && r04.radar_events.length) {
      summaryList.append(
        el(
          "p",
          `雷达事件（${r04.radar_events.length}）：${r04.radar_events.map((e) => `${e.event_type || e.rule_id || "事件"}(${e.reason_code || e.status || "—"})`).join("；")}`,
        ),
      );
    }
    if (Array.isArray(r04.near_miss_items) && r04.near_miss_items.length) {
      summaryList.append(
        el(
          "p",
          `近失解释（${r04.near_miss_items.length}）：${r04.near_miss_items.map((n) => `${n.scenario || n.rule_id || "场景"} 差项 ${n.missing_condition || n.reason_code || "—"}`).join("；")}`,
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
    cohortMemberOffset: 0,
    cohortRequest: 0,
    cohortController: null,
    obsOffset: 0,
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
    statusEl.textContent = `正在读取 ${ctx.target_session} 正式 Priority / 风险 / 雷达 / 近失…`;

    try {
      const q = new URLSearchParams({
        target_session: ctx.target_session,
        d1_history_session_count: String(ctx.d1_history_session_count || 60),
        limit: "1",
        priority_page: String(fState.priorityPage),
        priority_page_size: "15",
      });
      if (fState.priorityStatus)
        q.set("priority_status", fState.priorityStatus);
      const data = await api(
        `/api/product/research-day?${q}`,
        undefined,
        controller.signal,
      );
      if (token !== fState.priorityRequest || dToken !== fState.dateToken)
        return;

      const r04 = data.r04_formal_summary;
      if (!r04 || r04.status !== "AVAILABLE") {
        statusEl.textContent = `正式选股与 Priority：NOT_COMPUTED（${r04?.reason || "当日尚未完成 R04 正式生命周期计算"}）。`;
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
      const radarCount = (r04.radar_events || []).length;
      const nmCount = (r04.near_miss_items || []).length;

      statusEl.textContent = `已读取正式 Priority ${total} 条（风险覆盖 ${risk.known ?? 0}/${risk.total ?? 0}，未知 ${risk.unknown ?? 0}；雷达 ${radarCount}；近失 ${nmCount}）。`;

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
          "分数",
          "风险",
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
            el(
              "td",
              row.rank_in_universe != null ? `#${row.rank_in_universe}` : "—",
            ),
            el("td", sym),
            el("td", row.priority_status || "—"),
            el("td", fmtNum(row.priority_score, 4)),
            el(
              "td",
              riskRow
                ? `${riskRow.risk_status || "—"}${riskRow.primary_reason ? ` (${riskRow.primary_reason})` : ""}`
                : "—",
            ),
            el("td", row.exclusion_reason || row.primary_reason || "—"),
          );
          const actionTd = el("td");
          const btn = el("button", "个股详情", "button subtle");
          btn.type = "button";
          btn.addEventListener("click", () => openStock(sym));
          actionTd.append(btn);
          tr.append(actionTd);
          tbody.append(tr);
        }
        table.append(thead, tbody);
        root.append(el("div", null, "table-scroll"));
        root.lastChild.append(table);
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
      if (token !== fState.priorityRequest || dToken !== fState.dateToken)
        return;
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
      const rows = Array.isArray(data.items)
        ? data.items
        : Array.isArray(data.rows)
          ? data.rows
          : [];
      const total = Number(data.total ?? rows.length);

      if (status !== "AVAILABLE" && status !== "EMPTY") {
        statusEl.textContent = `正式 Focus：${statusZh(status)}（${status} · ${data.reason || "该交易日尚未计算正式 Focus"}）。`;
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

      statusEl.textContent = `正式 Focus（截至 ${ctx.target_session}，按既定 Focus 默认顺序，独立于研究排名）：状态 ${status} · 共 ${total} 条 Episode。`;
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
          "实体",
          "类型",
          "状态 / 原因",
          "Anchor / 首次观测",
          "父子重入",
          "退出 / 失效",
          "操作",
        ]) {
          trH.append(el("th", h));
        }
        thead.append(trH);
        const tbody = el("tbody");
        for (const item of rows) {
          const entityId = item.entity_id || item.source_symbol || "—";
          const entityType = item.entity_type || "STOCK";
          const tr = el("tr");
          tr.append(
            el("td", entityId),
            el("td", entityType),
            el(
              "td",
              `${item.focus_state || item.episode_state || "—"} · ${item.state_reason || item.reason_code || "—"}`,
            ),
            el(
              "td",
              `T0 ${item.anchor_session || item.entry_session || "—"} · Obs #${item.observation_id ?? "—"}`,
            ),
            el(
              "td",
              item.parent_episode_id
                ? `子重入 ← #${item.parent_episode_id}`
                : item.reentry_count
                  ? `重入 ${item.reentry_count} 次`
                  : "主周期",
            ),
            el(
              "td",
              item.exit_session
                ? `退出 ${item.exit_session} (${item.exit_reason || "—"})`
                : item.invalidation_session
                  ? `失效 ${item.invalidation_session}`
                  : "跟踪中",
            ),
          );
          const actionTd = el("td");
          if (entityType === "STOCK" && /^(SH|SZ|BJ)\.\d{6}$/.test(entityId)) {
            const btnStock = el("button", "个股", "button subtle");
            btnStock.type = "button";
            btnStock.addEventListener("click", () => openStock(entityId));
            actionTd.append(btnStock);
          }
          const btnObs = el("button", "查看验证", "button subtle");
          btnObs.type = "button";
          btnObs.addEventListener("click", () => {
            fState.obsEntityId = entityId;
            if (byId("formalObsEntity"))
              byId("formalObsEntity").value = entityId;
            void loadFormalObservations(
              0,
              item.anchor_session || ctx.target_session,
            );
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
      if (fState.cohortEntityType)
        q.set("entity_type", fState.cohortEntityType);
      const data = await api(
        `/api/product/formal-cohort?${q}`,
        undefined,
        controller.signal,
      );
      if (token !== fState.cohortRequest || dToken !== fState.dateToken) return;

      const status = data.status || "NOT_COMPUTED";
      const rules = Array.isArray(data.rules)
        ? data.rules
        : Array.isArray(data.items)
          ? data.items
          : [];
      if (status !== "AVAILABLE" && status !== "EMPTY") {
        statusEl.textContent = `正式 Cohort：${statusZh(status)}（${status} · ${data.reason || "该日尚未保存正式 Cohort 事实"}）。`;
        summaryRoot.replaceChildren(
          el(
            "div",
            `截至 ${ctx.target_session} 尚无正式 13 规则 Cohort 事实。`,
            "list-empty",
          ),
        );
        return;
      }

      statusEl.textContent = `正式 Cohort（13 规则体系，独立于源级 5 规则）：${status} · 共 ${rules.length} 条规则汇总。`;
      summaryRoot.replaceChildren();
      if (!rules.length) {
        summaryRoot.append(
          el(
            "div",
            "已完成计算（AVAILABLE），当日无规则汇总记录。",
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
          el("td", r.total_count ?? r.denominator ?? "—"),
          el("td", r.match_count ?? 0),
          el("td", r.no_match_count ?? 0),
          el("td", r.unknown_count ?? 0),
        );
        const tdAct = el("td");
        const btn = el("button", "查看观察", "button subtle");
        btn.type = "button";
        btn.addEventListener("click", () => {
          fState.cohortRuleId = rid;
          void loadFormalObservations(0, ctx.target_session, rid);
        });
        tdAct.append(btn);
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

  async function loadFormalObservations(
    offset = 0,
    t0Override = null,
    ruleIdOverride = undefined,
  ) {
    const ctx = fState.context;
    const root = byId("formalObsRows");
    const statusEl = byId("formalObsStatus");
    if (!root || !statusEl) return;
    const t0 = t0Override || ctx?.target_session;
    if (!t0) {
      statusEl.textContent = "等待交易日上下文。";
      root.replaceChildren();
      return;
    }
    if (ruleIdOverride !== undefined) fState.cohortRuleId = ruleIdOverride;
    fState.obsController?.abort();
    const controller = new AbortController();
    fState.obsController = controller;
    const token = ++fState.obsRequest;
    const dToken = fState.dateToken;
    fState.obsOffset = Math.max(0, offset);
    statusEl.textContent = `正在读取 T0=${t0} 正式观察列表…`;

    try {
      const q = new URLSearchParams({
        t0_session: t0,
        offset: String(fState.obsOffset),
        limit: "20",
      });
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
      const rows = Array.isArray(data.items)
        ? data.items
        : Array.isArray(data.observations)
          ? data.observations
          : [];
      const total = Number(data.total ?? rows.length);

      statusEl.textContent = `正式观察（T0=${t0}${fState.cohortRuleId ? ` · 规则 ${fState.cohortRuleId}` : ""}）：${status} · 共 ${total} 条。`;
      root.replaceChildren();
      if (!rows.length) {
        root.append(
          el(
            "div",
            `状态 ${status}，当前条件下无正式观察记录（0 / ${total}）。`,
            "list-empty",
          ),
        );
        return;
      }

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
        "操作",
      ]) {
        trH.append(el("th", h));
      }
      thead.append(trH);
      const tbody = el("tbody");
      for (const obs of rows) {
        const oid = obs.observation_id ?? obs.id;
        const tr = el("tr");
        tr.append(
          el("td", `#${oid}`),
          el("td", obs.entity_id || "—"),
          el("td", obs.rule_id || "—"),
          el("td", obs.time_lane || "—"),
          el("td", obs.enrollment_kind || obs.observation_kind || "—"),
          el("td", obs.t0_session || t0),
        );
        const tdAct = el("td");
        const btn = el("button", "基准与M5 / 结构事件", "button primary");
        btn.type = "button";
        btn.addEventListener("click", () => {
          fState.selectedObs = obs;
          void loadObservationVerificationDetail(obs.t0_session || t0, oid);
        });
        tdAct.append(btn);
        tr.append(tdAct);
        tbody.append(tr);
      }
      table.append(thead, tbody);
      const wrap = el("div", null, "table-scroll");
      wrap.append(table);
      root.append(wrap);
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
    const asOf = ctx?.research_cutoff || ctx?.target_session || t0Session;
    statusEl.textContent = `正在读取观察 #${observationId}（T0=${t0Session}, as_of=${asOf}）的四类基准、M5 对照与结构首事件…`;
    root.replaceChildren();

    try {
      const q = new URLSearchParams({
        t0_session: t0Session,
        observation_id: String(observationId),
        as_of_date: asOf,
      });
      const [bmData, structData] = await Promise.all([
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

      statusEl.textContent = `观察 #${observationId} 验证结果（T0=${t0Session} · 截至 ${asOf} · NON_PIT 事后描述，非事前预测）：基准/M5=${bmData.status || "—"} · 结构首事件=${structData.status || "—"}`;

      // 1. 目标收益与期限矩阵
      const outcomes = Array.isArray(bmData.target_outcomes)
        ? bmData.target_outcomes
        : [];
      const secTarget = el("div", null, "formal-detail-block");
      secTarget.append(el("h4", "目标收益 / MFE / MAE / MDD（按官方期限）"));
      if (!outcomes.length) {
        secTarget.append(
          el(
            "p",
            `无已存目标结局（状态 ${bmData.status || "NOT_COMPUTED"}）。`,
          ),
        );
      } else {
        const tbl = el("table");
        const thead = el("thead");
        const hr = el("tr");
        for (const h of [
          "期限",
          "到期日",
          "状态",
          "目标收益",
          "MFE",
          "MAE",
          "MDD",
          "估值/质量",
        ]) {
          hr.append(el("th", h));
        }
        thead.append(hr);
        const tbody = el("tbody");
        for (const o of outcomes) {
          const tr = el("tr");
          tr.append(
            el("td", `T+${o.horizon_sessions}`),
            el("td", o.target_session || "—"),
            el(
              "td",
              `${o.outcome_status || o.status || "—"} (${statusZh(o.outcome_status || o.status)})`,
            ),
            el("td", fmtPct(o.target_return)),
            el("td", fmtPct(o.mfe)),
            el("td", fmtPct(o.mae)),
            el("td", fmtPct(o.mdd)),
            el(
              "td",
              `${o.valuation_status || o.return_quality || "—"} ${o.reason_code || ""}`,
            ),
          );
          tbody.append(tr);
        }
        tbl.append(thead, tbody);
        secTarget.append(tbl);
      }
      root.append(secTarget);

      // 2. 四类基准（市场/行业/概念/Rotation）
      const benchmarks = Array.isArray(bmData.benchmarks)
        ? bmData.benchmarks
        : [];
      const secBm = el("div", null, "formal-detail-block");
      secBm.append(
        el("h4", "四类固定成员基准对照（市场 / 行业 / 概念 / Rotation）"),
      );
      if (!benchmarks.length) {
        secBm.append(el("p", "暂无已存四类基准对照记录。"));
      } else {
        const tbl = el("table");
        const thead = el("thead");
        const hr = el("tr");
        for (const h of [
          "基准类型",
          "期限",
          "状态",
          "基准收益",
          "相对收益",
          "固定成员覆盖",
          "原因/质量",
        ]) {
          hr.append(el("th", h));
        }
        thead.append(hr);
        const tbody = el("tbody");
        for (const b of benchmarks) {
          const tr = el("tr");
          tr.append(
            el("td", b.benchmark_kind || b.benchmark_type || "—"),
            el("td", `T+${b.horizon_sessions}`),
            el(
              "td",
              `${b.status || b.benchmark_status || "—"} (${statusZh(b.status || b.benchmark_status)})`,
            ),
            el("td", fmtPct(b.benchmark_return)),
            el("td", fmtPct(b.relative_return ?? b.excess_return)),
            el(
              "td",
              b.member_count != null
                ? `${b.valued_member_count ?? b.observed_member_count ?? "—"}/${b.member_count}`
                : "—",
            ),
            el("td", b.reason_code || b.quality_status || "—"),
          );
          tbody.append(tr);
        }
        tbl.append(thead, tbody);
        secBm.append(tbl);
      }
      root.append(secBm);

      // 3. M5 ITT 与 CLEAN 对照
      const m5Rows = Array.isArray(bmData.m5_outcomes)
        ? bmData.m5_outcomes
        : Array.isArray(bmData.m5_controls)
          ? bmData.m5_controls
          : [];
      const secM5 = el("div", null, "formal-detail-block");
      secM5.append(el("h4", "M5 匹配对照（ITT 与 CLEAN）"));
      if (!m5Rows.length) {
        secM5.append(el("p", "暂无已存 M5 对照记录。"));
      } else {
        const tbl = el("table");
        const thead = el("thead");
        const hr = el("tr");
        for (const h of [
          "口径",
          "期限",
          "状态",
          "对照收益",
          "超额差值",
          "对照数 k",
          "原因",
        ]) {
          hr.append(el("th", h));
        }
        thead.append(hr);
        const tbody = el("tbody");
        for (const m of m5Rows) {
          const tr = el("tr");
          tr.append(
            el("td", m.control_mode || m.eval_mode || "—"),
            el("td", `T+${m.horizon_sessions}`),
            el(
              "td",
              `${m.status || m.outcome_status || "—"} (${statusZh(m.status || m.outcome_status)})`,
            ),
            el("td", fmtPct(m.control_return ?? m.mean_return)),
            el("td", fmtPct(m.excess_return ?? m.return_diff)),
            el("td", m.control_count ?? m.k ?? "—"),
            el("td", m.reason_code || "—"),
          );
          tbody.append(tr);
        }
        tbl.append(thead, tbody);
        secM5.append(tbl);
      }
      root.append(secM5);

      // 4. 结构首事件
      const structEvents = Array.isArray(structData.events)
        ? structData.events
        : Array.isArray(structData.items)
          ? structData.items
          : [];
      const secStruct = el("div", null, "formal-detail-block");
      secStruct.append(el("h4", "正式原结构首事件"));
      if (!structEvents.length) {
        secStruct.append(
          el(
            "p",
            `无已存结构首事件（状态 ${structData.status || "NOT_COMPUTED"}）。`,
          ),
        );
      } else {
        const ul = el("ul");
        for (const ev of structEvents) {
          ul.append(
            el(
              "li",
              `${ev.event_type || ev.structure_event_type || "事件"} · 状态 ${ev.event_status || ev.status || "—"} · 发生日 ${ev.event_session || "—"} · 原因 ${ev.reason_code || "—"}`,
            ),
          );
        }
        secStruct.append(ul);
      }
      root.append(secStruct);
    } catch (error) {
      if (error.name === "AbortError") return;
      if (token !== fState.detailRequest || dToken !== fState.dateToken) return;
      statusEl.textContent = `观察验证明细读取失败：${error.message}`;
    }
  }

  function bindEvents() {
    byId("formalPriorityStatusFilter")?.addEventListener("change", (e) => {
      fState.priorityStatus = e.target.value;
      void loadFormalPriorityPanel(1);
    });
    byId("formalPriorityPrev")?.addEventListener("click", () => {
      if (fState.priorityPage > 1)
        void loadFormalPriorityPanel(fState.priorityPage - 1);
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
      void loadFormalCohortSummary();
    });
    byId("formalObsRefresh")?.addEventListener("click", () => {
      fState.obsTimeLane = byId("formalObsLane")?.value || "";
      fState.obsEntityId = (byId("formalObsEntity")?.value || "")
        .trim()
        .toUpperCase();
      void loadFormalObservations(0);
    });
    byId("formalObsResetRule")?.addEventListener("click", () => {
      fState.cohortRuleId = "";
      fState.obsEntityId = "";
      if (byId("formalObsEntity")) byId("formalObsEntity").value = "";
      void loadFormalObservations(0);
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
      fState.obsOffset = 0;
      fState.selectedObs = null;
      byId("formalObsDetail")?.replaceChildren();
      setText(
        "formalObsDetailStatus",
        "选择一条正式观察以查看目标收益、四类基准、M5 对照与结构首事件。",
      );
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
      fState.focusSymbol = symbol;
      fState.obsEntityId = symbol;
      if (byId("formalFocusSymbol")) byId("formalFocusSymbol").value = symbol;
      if (byId("formalObsEntity")) byId("formalObsEntity").value = symbol;
      if (typeof openFocusForSymbol === "function") openFocusForSymbol(symbol);
      void loadFormalFocusPanel(0);
      void loadFormalObservations(0);
    },
  };
}
