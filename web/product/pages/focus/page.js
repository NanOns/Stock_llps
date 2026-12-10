/**
 * 跟踪与验证主页面：
 * - 三独立标签：「持续跟踪（正式 Focus）」「结果验证（正式 Cohort/Forward/M5/基准）」「探索研究（来源级 NON_PIT）」
 * - 首次进入只加载当前激活标签；切换标签后按需加载并复用当日缓存
 */

import { renderDataTable } from "../../components/data-table.js";
import { createEvidenceBlock } from "../../components/evidence.js";
import { createStatusView } from "../../components/status-view.js";
import { createTabBar } from "../../components/tabs.js";
import {
  displayStockCode,
  displayStockName,
  formatInt,
  formatPercent,
  formatRankScore,
  normalizeSourceSymbol,
} from "../../core/format.js";
import {
  entityTypeLabel,
  fepConditionLabel,
  fepGroupLabel,
  fepMetricLabel,
  fepScopeLabel,
  profileRevisionLabel,
  reasonLabel,
  riskLabel,
  ruleLabel,
  scenarioDescription,
  scenarioLabel,
  statusLabel,
  statusTagClass,
} from "../../core/labels.js";
import {
  navigateTo,
  navigateToSector,
  navigateToStock,
} from "../../core/router.js";
import { appState } from "../../core/state.js";
import {
  fetchExplorationCohortKeys,
  fetchExplorationFepBaseline,
  fetchExplorationSegments,
  fetchFormalBenchmarksM5,
  fetchFormalCohort,
  fetchFormalFocus,
  fetchFormalObservations,
  fetchFormalStructureEvents,
} from "./data.js";

export function mount(root, routeContext) {
  let destroyed = false;
  let activeCtrl = null;

  let obsCtrl = null;
  let obsDetailCtrl = null;

  const state = {
    tab: ["tracking", "validation", "exploration"].includes(
      routeContext.params.tab,
    )
      ? routeContext.params.tab
      : "tracking",
    filterSymbol: routeContext.params.symbol || "",
    focusKeyword: "",
    focusStatus: "",
    focusScenario: "",
    focusRisk: "",
    focusDedup: true,
    focusSortBy: "rps20",
    focusOffset: 0,
    focusData: null,
    selectedFocus: null,
    selectedFocusObs: null,
    cohortData: null,
    valEntityType: "STOCK",
    valRuleId: "",
    valEnrollmentKind: "ALL",
    valKeyword: "",
    obsOffset: 0,
    obsLimit: 30,
    obsData: null,
    selectedObs: null,
    selectedObsDetail: null,
    exploreTopic: "segments",
    exploreRule: "ALL",
    exploreStatus: "ACTIVE",
    exploreOffset: 0,
    exploreFepRule: "LAUNCH_CONFIRM",
    exploreFepHorizon: "5",
    exploreData: null,
  };

  function formatFractionPrice(frac) {
    if (!frac || frac.numerator == null || frac.denominator == null) return "—";
    const num = Number(frac.numerator);
    const den = Number(frac.denominator);
    if (!Number.isFinite(num) || !Number.isFinite(den) || den === 0) return "—";
    return (num / den).toFixed(2);
  }

  function extractSubEventHint(obs) {
    const raw = String(obs?.observation_sub_key || "");
    if (!raw || raw.length < 16) return "";
    const scMatch = raw.match(
      /'(LAUNCH_CONFIRM|RECOVERY_TURN|REPAIR_STRENGTHEN|STRONG_PULLBACK|TREND_CONTINUE|TREND_CONTINUATION)'/,
    );
    const dateMatch = raw.match(/PG:(\d{4}-\d{2}-\d{2}):/);
    const parts = [];
    if (scMatch) parts.push(scenarioLabel(scMatch[1]));
    if (dateMatch) parts.push(`源于 ${dateMatch[1].slice(5)}`);
    return parts.join(" · ");
  }

  function enrollmentTagClass(kind) {
    const k = String(kind || "").toUpperCase();
    if (k === "ENTRY") return "tag tag-up";
    if (k === "REENTRY") return "tag tag-accent";
    if (k === "UNKNOWN_PAUSED") return "tag tag-warn";
    return "tag";
  }

  root.innerHTML = "";

  const header = document.createElement("div");
  header.className = "page-header";
  const left = document.createElement("div");
  left.className = "page-header-left";
  const h1 = document.createElement("h1");
  h1.className = "page-title";
  h1.textContent = "跟踪与验证";

  const tabBar = createTabBar({
    tabs: [
      { id: "tracking", label: "持续跟踪" },
      { id: "validation", label: "结果验证" },
      { id: "exploration", label: "探索研究（NON_PIT）" },
    ],
    activeId: state.tab,
    onChange: (id) => {
      state.tab = id;
      loadCurrentTab();
    },
  });
  left.append(h1, tabBar.el);

  const note = document.createElement("span");
  note.className = "page-subtitle";
  note.textContent = "正式 Focus、全量冻结 Cohort 与来源级探索严格分离";
  header.append(left, note);

  const bodyHost = document.createElement("div");
  bodyHost.className = "focus-body";
  root.append(header, bodyHost);

  function buildFocusNarrative(sel) {
    const sc = String(
      sel.scenario || sel.primary_scenario || "NONE",
    ).toUpperCase();
    const st = String(
      sel.tracking_status || sel.focus_state || sel.status || "UNKNOWN",
    ).toUpperCase();
    const desc = scenarioDescription(sc);
    const failPrice = formatFractionPrice(sel.failure_level);
    const hasFail = failPrice !== "—";
    const evLabel = statusLabel(sel.last_verified_event_type || "UNKNOWN");

    const whyNow =
      sel.why_now ||
      `${scenarioLabel(sc)}（${statusLabel(sel.display_maturity || "UNKNOWN")}），最近核验事件为「${evLabel}」：${desc.summary}`;

    let waitingFor = sel.waiting_for;
    if (!waitingFor) {
      if (st === "PAUSED_NOT_QUALIFIED") {
        waitingFor = `当前状态为条件暂不满足（暂停），等待走势重新满足${scenarioLabel(sc)}条件后恢复活跃跟踪。`;
      } else if (st === "PAUSED_UNKNOWN") {
        waitingFor =
          "关键指标或停牌状态暂未明朗，系统暂缓判定并等待下一有效交易日补齐证据。";
      } else if (sc === "CORE_EARLY") {
        waitingFor = desc.watch;
      } else {
        waitingFor = desc.watch;
      }
    }

    let invalidIf =
      sel.invalid_if || (sel.exit_reason ? reasonLabel(sel.exit_reason) : "");
    if (!invalidIf) {
      if (hasFail) {
        invalidIf = `收盘价触及或跌破冻结失效位 ${failPrice} 元（C ≤ ${failPrice}），或连续转弱降级 / 长期无已证改善到期退出。`;
      } else if (sc === "CORE_EARLY") {
        invalidIf =
          "早期结构阶段尚未锁定硬失效价；若连续转弱降级或长期无已证改善达到到期上限，将自动退出跟踪。";
      } else {
        invalidIf =
          "跌破关联结构支撑位、连续降级转弱或达到周期到期上限时退出跟踪。";
      }
    }

    const failText = hasFail
      ? `${failPrice} 元（冻结参考位）`
      : sc === "CORE_EARLY"
        ? "早期阶段未冻结（升级正式确认后锁定）"
        : "—";

    return { whyNow, waitingFor, invalidIf, failText };
  }

  function renderTrackingTab() {
    bodyHost.innerHTML = "";
    const data = state.focusData;
    if (!data) {
      bodyHost.appendChild(
        createStatusView({
          kind: "loading",
          title: "正在加载正式自动跟踪列表…",
        }),
      );
      return;
    }

    const facets = data.facets || {};
    const byStatus = facets.by_status || {};
    const byScenario = facets.by_scenario || {};
    const byRisk = facets.by_risk || {};
    const allActiveTotal = Object.values(byStatus).reduce(
      (acc, v) => acc + Number(v || 0),
      0,
    );

    // 顶部筛选栏（支持状态快捷切换、场景/风险下拉与股票名称/代码搜索）
    const filterBar = document.createElement("div");
    filterBar.className = "filter-bar";
    filterBar.style.flexDirection = "column";
    filterBar.style.alignItems = "stretch";

    const fRow1 = document.createElement("div");
    fRow1.className = "val-filter-row";
    const statusPills = document.createElement("div");
    statusPills.className = "val-kind-pills";
    const statusOpts = [
      { id: "", label: "全部活跃", count: allActiveTotal },
      { id: "ACTIVE", label: "跟踪中", count: Number(byStatus.ACTIVE || 0) },
      {
        id: "PAUSED_NOT_QUALIFIED",
        label: "条件暂不满足",
        count: Number(byStatus.PAUSED_NOT_QUALIFIED || 0),
      },
      {
        id: "PAUSED_UNKNOWN",
        label: "未知暂停",
        count: Number(byStatus.PAUSED_UNKNOWN || 0),
      },
    ];
    for (const opt of statusOpts) {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className =
        "val-pill-btn" + (state.focusStatus === opt.id ? " active" : "");
      btn.innerHTML = `<span>${opt.label}</span><span class="val-pill-count">${formatInt(opt.count)}</span>`;
      btn.addEventListener("click", () => {
        if (state.focusStatus === opt.id) return;
        state.focusStatus = opt.id;
        state.focusOffset = 0;
        state.selectedFocus = null;
        loadCurrentTab();
      });
      statusPills.appendChild(btn);
    }

    const dedupWrap = document.createElement("div");
    dedupWrap.className = "val-kind-pills";
    const totalStocks = Number(facets.total_stocks ?? allActiveTotal);
    const totalEpisodes = Number(facets.total_episodes ?? allActiveTotal);
    for (const [isDedup, label] of [
      [true, `按个股合并（${formatInt(totalStocks)} 只）`],
      [false, `展开全部周期（${formatInt(totalEpisodes)} 条）`],
    ]) {
      const dBtn = document.createElement("button");
      dBtn.type = "button";
      dBtn.className =
        "val-pill-btn" + (state.focusDedup === isDedup ? " active" : "");
      dBtn.textContent = label;
      dBtn.addEventListener("click", () => {
        if (state.focusDedup === isDedup) return;
        state.focusDedup = isDedup;
        state.focusOffset = 0;
        state.selectedFocus = null;
        loadCurrentTab();
      });
      dedupWrap.appendChild(dBtn);
    }

    const badge = document.createElement("span");
    badge.className = "tag tag-warn";
    badge.textContent = "自动研究跟踪 · 非持仓";
    dedupWrap.appendChild(badge);
    fRow1.append(statusPills, dedupWrap);

    const fRow2 = document.createElement("div");
    fRow2.className = "val-filter-controls";

    const scField = document.createElement("label");
    scField.className = "filter-field";
    scField.textContent = "场景";
    const scSel = document.createElement("select");
    scSel.className = "select-sm";
    const scList = [
      ["", "全部场景"],
      ["LAUNCH_CONFIRM", "启动确认"],
      ["RECOVERY_TURN", "修复转强"],
      ["STRONG_PULLBACK", "强势回踩"],
      ["TREND_CONTINUE", "趋势延续"],
      ["CORE_EARLY", "早期结构"],
    ];
    for (const [val, label] of scList) {
      const o = document.createElement("option");
      o.value = val;
      const cnt = val ? byScenario[val] : null;
      o.textContent = cnt != null ? `${label}（${formatInt(cnt)}）` : label;
      if (state.focusScenario === val) o.selected = true;
      scSel.appendChild(o);
    }
    scSel.addEventListener("change", () => {
      state.focusScenario = scSel.value;
      state.focusOffset = 0;
      state.selectedFocus = null;
      loadCurrentTab();
    });
    scField.appendChild(scSel);

    const riskField = document.createElement("label");
    riskField.className = "filter-field";
    riskField.textContent = "风险";
    const riskSel = document.createElement("select");
    riskSel.className = "select-sm";
    const riskList = [
      ["", "全部风险"],
      ["LOW", "低风险"],
      ["MEDIUM", "中风险"],
      ["HIGH", "高风险"],
      ["EXTREME", "极高风险"],
      ["UNKNOWN", "风险未知"],
    ];
    for (const [val, label] of riskList) {
      const o = document.createElement("option");
      o.value = val;
      const cnt = val ? byRisk[val] : null;
      o.textContent = cnt != null ? `${label}（${formatInt(cnt)}）` : label;
      if (state.focusRisk === val) o.selected = true;
      riskSel.appendChild(o);
    }
    riskSel.addEventListener("change", () => {
      state.focusRisk = riskSel.value;
      state.focusOffset = 0;
      state.selectedFocus = null;
      loadCurrentTab();
    });
    riskField.appendChild(riskSel);

    const kwInput = document.createElement("input");
    kwInput.type = "search";
    kwInput.className = "input-sm";
    kwInput.style.width = "210px";
    kwInput.placeholder = "搜股票代码或中文名，回车筛选…";
    kwInput.value = state.focusKeyword;

    const kwBtn = document.createElement("button");
    kwBtn.type = "button";
    kwBtn.className = "btn btn-sm btn-primary";
    kwBtn.textContent = "筛选";
    const applyFocusSearch = () => {
      const next = kwInput.value.trim();
      if (next === state.focusKeyword) return;
      state.focusKeyword = next;
      state.focusOffset = 0;
      state.selectedFocus = null;
      loadCurrentTab();
    };
    kwBtn.addEventListener("click", applyFocusSearch);
    kwInput.addEventListener("keydown", (e) => {
      if (e.key === "Enter") {
        e.preventDefault();
        applyFocusSearch();
      }
    });

    const sortField = document.createElement("label");
    sortField.className = "filter-field";
    sortField.textContent = "排序";
    const sortSel = document.createElement("select");
    sortSel.className = "select-sm";
    for (const [val, lbl] of [
      ["rps20", "20日强度(RPS20)降序"],
      ["priority_rank", "正式综合排名"],
      ["recency", "最近核验日"],
    ]) {
      const o = document.createElement("option");
      o.value = val;
      o.textContent = lbl;
      if (state.focusSortBy === val) o.selected = true;
      sortSel.appendChild(o);
    }
    sortSel.addEventListener("change", () => {
      state.focusSortBy = sortSel.value;
      state.focusOffset = 0;
      loadCurrentTab();
    });
    sortField.appendChild(sortSel);

    fRow2.append(scField, riskField, sortField, kwInput, kwBtn);

    if (
      state.filterSymbol ||
      state.focusKeyword ||
      state.focusStatus ||
      state.focusScenario ||
      state.focusRisk
    ) {
      const resetBtn = document.createElement("button");
      resetBtn.type = "button";
      resetBtn.className = "btn btn-sm";
      resetBtn.textContent = "重置筛选";
      resetBtn.addEventListener("click", () => {
        state.filterSymbol = "";
        state.focusKeyword = "";
        state.focusStatus = "";
        state.focusScenario = "";
        state.focusRisk = "";
        state.focusOffset = 0;
        state.selectedFocus = null;
        loadCurrentTab();
      });
      fRow2.appendChild(resetBtn);
    }

    filterBar.append(fRow1, fRow2);
    bodyHost.appendChild(filterBar);

    const split = document.createElement("div");
    split.className = "focus-split";

    // 左：正式 Focus 列表
    const leftPanel = document.createElement("div");
    leftPanel.className = "panel";
    const leftHead = document.createElement("div");
    leftHead.className = "panel-header";
    const filterTitle = state.filterSymbol
      ? ` · 已按 ${state.filterSymbol} 筛选`
      : "";
    const unitLabel = state.focusDedup ? "只" : "条";
    leftHead.innerHTML = `<h3 class="panel-title">正式 Focus 跟踪（共 ${formatInt(data.total)} ${unitLabel}${filterTitle}）</h3>`;
    const headTools = document.createElement("div");
    headTools.className = "panel-tools";
    const limitTracking = document.createElement("button");
    limitTracking.type = "button";
    limitTracking.className = "btn btn-sm";
    limitTracking.textContent = "查看涨停专题追踪池";
    limitTracking.addEventListener("click", () =>
      navigateTo("limit-up", {
        tab: "tracking",
        symbol: state.filterSymbol,
        tradeDate: appState.tradeDate,
      }),
    );
    headTools.appendChild(limitTracking);
    if (state.filterSymbol) {
      const clearBtn = document.createElement("button");
      clearBtn.type = "button";
      clearBtn.className = "btn btn-sm";
      clearBtn.textContent = "清除个股筛选";
      clearBtn.addEventListener("click", () => {
        state.filterSymbol = "";
        state.focusOffset = 0;
        loadCurrentTab();
      });
      headTools.appendChild(clearBtn);
    }
    const headBadge = document.createElement("span");
    headBadge.className = "tag tag-warn";
    headBadge.textContent = "自动研究跟踪 · 非持仓";
    headTools.appendChild(headBadge);
    leftHead.appendChild(headTools);
    const leftBody = document.createElement("div");
    leftPanel.append(leftHead, leftBody);

    const items = Array.isArray(data.items) ? data.items : [];

    renderDataTable(leftBody, {
      rows: items,
      total: data.total ?? items.length,
      offset: state.focusOffset,
      limit: 50,
      selectedKey: state.selectedFocus
        ? String(
            state.selectedFocus.episode_id ||
              normalizeSourceSymbol(state.selectedFocus),
          )
        : null,
      getRowKey: (r) => String(r.episode_id || normalizeSourceSymbol(r)),
      maxHeight: "calc(100vh - 280px)",
      emptyState: {
        kind: data.status === "NOT_COMPUTED" ? "not_computed" : "empty",
        title:
          data.status === "NOT_COMPUTED"
            ? "该日期尚未计算正式 Focus"
            : "当前筛选条件下无活跃正式跟踪记录",
        detail: data.reason || "正式 Focus 为自动规则跟踪，不以静态排名顶替。",
      },
      columns: [
        {
          key: "name",
          label: "研究对象",
          sticky: true,
          render: (r) => {
            const wrap = document.createElement("div");
            wrap.className = "val-target-cell";
            const isBoard = r.object_type === "SECTOR" || Boolean(r.board_id);
            const btn = document.createElement("button");
            btn.type = "button";
            btn.className = "link-btn";
            const stockName = r.stock_name || displayStockName(r);
            btn.textContent = isBoard
              ? r.board_name || r.board_id || "板块"
              : `${stockName}（${displayStockCode(r)}）`;
            btn.addEventListener("click", () => {
              if (isBoard) {
                navigateToSector(r.board_kind || "INDUSTRY", r.board_id, {
                  from: "focus",
                });
              } else {
                navigateToStock(normalizeSourceSymbol(r), {
                  from: "focus",
                  t0Date: r.birth_session || r.t0_session,
                });
              }
            });
            wrap.appendChild(btn);
            if (state.focusDedup && Number(r.episode_count || 1) > 1) {
              const cntTag = document.createElement("span");
              cntTag.className = "val-sub-tag";
              cntTag.title = `该股当日共 ${r.episode_count} 条并发跟踪周期，当前展示主周期`;
              cntTag.textContent = `共${r.episode_count}周期`;
              wrap.appendChild(cntTag);
            }
            return wrap;
          },
        },
        {
          key: "t0",
          label: "首次发现 T0",
          render: (r) =>
            r.birth_session || r.t0_session || r.first_observed_date || "—",
        },
        {
          key: "state",
          label: "当前状态",
          render: (r) => {
            const st =
              r.tracking_status ||
              r.focus_state ||
              r.episode_state ||
              r.status ||
              "UNKNOWN";
            const tag = document.createElement("span");
            tag.className = statusTagClass(st);
            tag.textContent = statusLabel(st);
            return tag;
          },
        },
        {
          key: "scenario",
          label: "场景 / 阶段",
          render: (r) => {
            const sc =
              r.scenario || r.primary_scenario || r.rule_code || "NONE";
            const mat = r.display_maturity
              ? statusLabel(r.display_maturity)
              : "";
            const wrap = document.createElement("span");
            wrap.textContent = scenarioLabel(sc);
            if (mat) {
              const sub = document.createElement("span");
              sub.className = "val-sub-tag";
              sub.textContent = `· ${mat}`;
              wrap.appendChild(sub);
            }
            return wrap;
          },
        },
        {
          key: "rps20",
          label: "20日强度",
          numeric: true,
          render: (r) => formatRankScore(r.rps20),
        },
        {
          key: "fail",
          label: "失效参考位",
          numeric: true,
          render: (r) => {
            const p = formatFractionPrice(r.failure_level);
            return p !== "—" ? p : r.scenario === "CORE_EARLY" ? "未冻结" : "—";
          },
        },
        {
          key: "risk",
          label: "风险",
          render: (r) => {
            const lv = r.risk_tier || r.risk_level || "UNKNOWN";
            const tag = document.createElement("span");
            tag.className = statusTagClass(lv);
            tag.textContent = riskLabel(lv);
            return tag;
          },
        },
      ],
      onRowClick: (r) => {
        state.selectedFocus = r;
        state.selectedFocusObs = null;
        renderTrackingTab();
        if (r.episode_id) {
          loadEpisodeObservations(r.episode_id);
        }
      },
      onPageChange: (nextOffset) => {
        state.focusOffset = nextOffset;
        loadCurrentTab();
      },
    });

    // 右：选中对象详情
    const rightPanel = document.createElement("div");
    rightPanel.className = "panel";
    const rHead = document.createElement("div");
    rHead.className = "panel-header";
    rHead.innerHTML = '<h3 class="panel-title">跟踪详情与 T0 冻结证据</h3>';
    const rBody = document.createElement("div");
    rBody.className = "panel-body";
    rightPanel.append(rHead, rBody);

    const sel = state.selectedFocus || items[0] || null;
    if (!sel) {
      rBody.appendChild(
        createStatusView({
          kind: "empty",
          title: "点击左侧任意跟踪记录查看详情",
        }),
      );
    } else {
      const narrative = buildFocusNarrative(sel);
      rBody.appendChild(
        createEvidenceBlock({
          summary: "跟踪状态、等待与失效条件",
          open: true,
          rows: [
            [
              "研究对象",
              sel.source_symbol
                ? `${sel.stock_name || displayStockName(sel)}（${displayStockCode(sel)}）`
                : sel.board_name || sel.entity_id || "—",
            ],
            [
              "首次发现日 (T0)",
              sel.birth_session ||
                sel.t0_session ||
                sel.first_observed_date ||
                "—",
            ],
            [
              "当前状态",
              statusLabel(
                sel.tracking_status ||
                  sel.focus_state ||
                  sel.episode_state ||
                  sel.status,
              ),
            ],
            [
              "成熟度阶段",
              statusLabel(
                sel.display_maturity || sel.maturity_stage || "UNKNOWN",
              ),
            ],
            [
              "主场景",
              scenarioLabel(
                sel.scenario || sel.primary_scenario || sel.rule_code,
              ),
            ],
            ...(Number(sel.episode_count || 1) > 1
              ? [
                  [
                    "并发跟踪周期",
                    `共 ${formatInt(sel.episode_count)} 条（含 ${(Array.isArray(sel.scenarios) ? sel.scenarios : [sel.scenario]).map((s) => scenarioLabel(s)).join("、")}，列表已合并展示主周期）`,
                  ],
                ]
              : []),
            [
              "风险等级",
              riskLabel(sel.risk_tier || sel.risk_level || "UNKNOWN"),
            ],
            [
              "最近核验日",
              sel.last_verified_event_date || sel.target_session || "—",
            ],
            [
              "最近核验事件",
              statusLabel(sel.last_verified_event_type || "UNKNOWN"),
            ],
            ["失效参考位", narrative.failText],
            ["为什么关注", narrative.whyNow],
            ["等待条件", narrative.waitingFor],
            ["失效 / 退出条件", narrative.invalidIf],
          ],
        }),
      );
    }

    split.append(leftPanel, rightPanel);
    bodyHost.appendChild(split);
  }

  function renderValidationTab() {
    bodyHost.innerHTML = "";
    const cData = state.cohortData;
    if (!cData) {
      bodyHost.appendChild(
        createStatusView({
          kind: "loading",
          title: "正在加载正式 Cohort 验证汇总…",
        }),
      );
      return;
    }

    const allRules = Array.isArray(cData.rules) ? cData.rules : [];
    const entityRules = allRules.filter(
      (r) => (r.entity_type || r.object_type) === state.valEntityType,
    );
    const facetsByEntity = state.obsData?.facets?.by_entity_type || {};
    const facetsByKind = state.obsData?.facets?.by_enrollment_kind || {};

    const completedCnt = Array.isArray(cData.completed_rules)
      ? cData.completed_rules.length
      : Number(cData.completed_rules ?? 0);
    const incompleteCnt = Array.isArray(cData.incomplete_rules)
      ? cData.incomplete_rules.length
      : cData.incomplete_rules && typeof cData.incomplete_rules === "object"
        ? Object.keys(cData.incomplete_rules).length
        : Number(cData.incomplete_rules ?? 0);

    // 1. 顶部对象域分段切换栏（彻底拆分个股 / 行业板块 / 概念板块）
    const topBar = document.createElement("div");
    topBar.className = "val-topbar";

    const entityTabs = document.createElement("div");
    entityTabs.className = "val-entity-tabs";
    const entityOptions = [
      { id: "STOCK", label: "个股" },
      { id: "INDUSTRY", label: "行业板块" },
      { id: "CONCEPT", label: "概念板块" },
    ];
    for (const opt of entityOptions) {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className =
        "val-entity-btn" + (state.valEntityType === opt.id ? " active" : "");
      btn.dataset.entityType = opt.id;
      const cnt = facetsByEntity[opt.id];
      btn.innerHTML = `<span>${opt.label}</span><span class="val-count-pill">${
        cnt != null ? formatInt(cnt) : "—"
      }</span>`;
      btn.addEventListener("click", () => {
        if (state.valEntityType === opt.id) return;
        state.valEntityType = opt.id;
        state.valRuleId = "";
        state.valEnrollmentKind = "ALL";
        state.obsOffset = 0;
        state.selectedObs = null;
        state.selectedObsDetail = null;
        loadValidationObservations();
      });
      entityTabs.appendChild(btn);
    }

    const honestNote = document.createElement("div");
    honestNote.className = "val-honest-note";
    honestNote.innerHTML = `<span class="tag tag-warn">全量冻结样本 · ${formatInt(completedCnt)}/${formatInt(cData.total_rule_count)} 规则已完成${incompleteCnt > 0 ? ` · 未完整 ${formatInt(incompleteCnt)}` : ""}</span><span>缺身份证明或未到期时如实标明，绝不填 0% 或后验伪造</span>`;

    topBar.append(entityTabs, honestNote);
    bodyHost.appendChild(topBar);

    // 2. 当前对象域的 4 张紧凑汇总指标卡
    const totalObsForEntity = Object.values(facetsByKind).reduce(
      (acc, v) => acc + Number(v || 0),
      0,
    );
    const entryCount = Number(facetsByKind.ENTRY || 0);
    const reentryCount = Number(facetsByKind.REENTRY || 0);
    const newInCount = entryCount + reentryCount;
    const landmarkCount = Number(facetsByKind.DAILY_LANDMARK || 0);
    const exitCount = Number(facetsByKind.EXIT_PROVED || 0);
    const pausedCount = Number(facetsByKind.UNKNOWN_PAUSED || 0);
    const entityLabel = entityTypeLabel(state.valEntityType);

    const strip = document.createElement("div");
    strip.className = "metric-strip";
    strip.innerHTML = `
      <div class="metric-card">
        <div class="metric-label"><span>${entityLabel}正式规则</span><span class="tag">${state.valRuleId ? "已筛选 1 条" : "全部"}</span></div>
        <div class="metric-value">${formatInt(entityRules.length)}</div>
        <div class="metric-sub">点击下方规则行即可联动筛选观察明细</div>
      </div>
      <div class="metric-card">
        <div class="metric-label"><span>当日 T0 观察总数</span><span>${appState.tradeDate || ""}</span></div>
        <div class="metric-value">${state.obsData ? formatInt(totalObsForEntity) : "—"}</div>
        <div class="metric-sub">${state.valRuleId ? `当前规则：${ruleLabel(state.valRuleId)}` : `当前${entityLabel}全部规则汇总`}</div>
      </div>
      <div class="metric-card">
        <div class="metric-label"><span>新进 / 重入信号</span><span class="tag tag-up">重点关注</span></div>
        <div class="metric-value">${state.obsData ? formatInt(newInCount) : "—"}</div>
        <div class="metric-sub">首次进入 ${formatInt(entryCount)} · 再次重入 ${formatInt(reentryCount)}</div>
      </div>
      <div class="metric-card">
        <div class="metric-label"><span>跟踪流转分布</span></div>
        <div class="metric-value">${state.obsData ? formatInt(landmarkCount) : "—"}</div>
        <div class="metric-sub">持续观察 ${formatInt(landmarkCount)} · 已证退出 ${formatInt(exitCount)} · 未知暂停 ${formatInt(pausedCount)}</div>
      </div>
    `;
    bodyHost.appendChild(strip);

    // 3. 上方：当前对象域的正式规则汇总表（可点击联动筛选下方明细）
    const rulesPanel = document.createElement("div");
    rulesPanel.className = "panel";
    const rulesHead = document.createElement("div");
    rulesHead.className = "panel-header";
    rulesHead.innerHTML = `<h3 class="panel-title">${entityLabel}正式规则汇总（共 ${formatInt(entityRules.length)} 条 · 点击规则可筛选下方明细）</h3>`;
    const rulesTools = document.createElement("div");
    rulesTools.className = "panel-tools";
    if (state.valRuleId) {
      const clearRuleBtn = document.createElement("button");
      clearRuleBtn.type = "button";
      clearRuleBtn.className = "btn btn-sm";
      clearRuleBtn.textContent = `清除规则筛选：${ruleLabel(state.valRuleId)}`;
      clearRuleBtn.addEventListener("click", () => {
        state.valRuleId = "";
        state.obsOffset = 0;
        state.selectedObs = null;
        state.selectedObsDetail = null;
        loadValidationObservations();
      });
      rulesTools.appendChild(clearRuleBtn);
    }
    rulesHead.appendChild(rulesTools);
    const rulesBody = document.createElement("div");
    rulesPanel.append(rulesHead, rulesBody);

    renderDataTable(rulesBody, {
      rows: entityRules,
      selectedKey: state.valRuleId || null,
      getRowKey: (r) => String(r.rule_id || r.rule_code || ""),
      maxHeight: "290px",
      emptyState: {
        kind: cData.status === "NOT_COMPUTED" ? "not_computed" : "empty",
        title: `暂无${entityLabel}正式规则验证汇总`,
        detail: cData.reason_code || "",
      },
      columns: [
        {
          key: "rule",
          label: "正式规则",
          render: (r) => {
            const rid = r.rule_id || r.rule_name || r.rule_code;
            const wrap = document.createElement("span");
            wrap.style.fontWeight = state.valRuleId === rid ? "700" : "500";
            wrap.textContent = ruleLabel(rid);
            return wrap;
          },
        },
        {
          key: "total",
          label: "总样本",
          numeric: true,
          render: (r) => formatInt(r.total ?? r.total_count ?? r.sample_count),
        },
        {
          key: "match",
          label: "匹配（占比）",
          numeric: true,
          render: (r) => {
            const m = Number(r.match_count ?? 0);
            const t = Number(r.total ?? r.total_count ?? 0);
            const ratio = t > 0 ? ` (${((m / t) * 100).toFixed(1)}%)` : "";
            return `${formatInt(m)}${ratio}`;
          },
        },
        {
          key: "no_match",
          label: "未匹配",
          numeric: true,
          render: (r) => formatInt(r.no_match_count),
        },
        {
          key: "unknown",
          label: "无法判断",
          numeric: true,
          render: (r) => formatInt(r.unknown_count),
        },
        {
          key: "status",
          label: "评价状态",
          render: (r) => {
            const st =
              r.status ||
              (r.unknown_count > 0 ? "PARTIAL_WITH_UNKNOWN" : "AVAILABLE");
            const tag = document.createElement("span");
            tag.className = statusTagClass(st);
            tag.textContent = statusLabel(st);
            return tag;
          },
        },
        {
          key: "action",
          label: "联动",
          render: (r) => {
            const rid = r.rule_id || r.rule_code;
            const isSelected = state.valRuleId === rid;
            const btn = document.createElement("button");
            btn.type = "button";
            btn.className = isSelected
              ? "btn btn-sm btn-primary"
              : "btn btn-sm";
            btn.textContent = isSelected ? "已筛选" : "看明细";
            btn.addEventListener("click", (e) => {
              e.stopPropagation();
              state.valRuleId = isSelected ? "" : rid;
              state.obsOffset = 0;
              state.selectedObs = null;
              state.selectedObsDetail = null;
              loadValidationObservations();
            });
            return btn;
          },
        },
      ],
      onRowClick: (r) => {
        const rid = r.rule_id || r.rule_code;
        state.valRuleId = state.valRuleId === rid ? "" : rid;
        state.obsOffset = 0;
        state.selectedObs = null;
        state.selectedObsDetail = null;
        loadValidationObservations();
      },
    });

    // 4. 下方：T0 观察明细（带完整多维筛选栏 + 右侧按需详情）
    const obsSplit = document.createElement("div");
    obsSplit.className =
      "val-obs-split" + (state.selectedObs ? "" : " no-detail");

    const obsPanel = document.createElement("div");
    obsPanel.className = "panel";

    const obsHead = document.createElement("div");
    obsHead.className = "panel-header";
    const obsTotal = state.obsData?.total ?? 0;
    const ruleSuffix = state.valRuleId
      ? ` · ${ruleLabel(state.valRuleId)}`
      : "";
    obsHead.innerHTML = `<h3 class="panel-title">${entityLabel} T0 观察明细（${appState.tradeDate}${ruleSuffix} · 共 ${formatInt(obsTotal)} 条）</h3>`;
    const obsHeadTools = document.createElement("div");
    obsHeadTools.className = "panel-tools";
    const hasFilter =
      Boolean(state.valRuleId) ||
      state.valEnrollmentKind !== "ALL" ||
      Boolean(state.valKeyword);
    if (hasFilter) {
      const resetBtn = document.createElement("button");
      resetBtn.type = "button";
      resetBtn.className = "btn btn-sm";
      resetBtn.textContent = "重置筛选";
      resetBtn.addEventListener("click", () => {
        state.valRuleId = "";
        state.valEnrollmentKind = "ALL";
        state.valKeyword = "";
        state.obsOffset = 0;
        state.selectedObs = null;
        state.selectedObsDetail = null;
        loadValidationObservations();
      });
      obsHeadTools.appendChild(resetBtn);
    }
    obsHead.appendChild(obsHeadTools);

    // 筛选栏
    const filterBar = document.createElement("div");
    filterBar.className = "val-filter-bar";

    // 第一行：登记类型快捷分段按钮
    const row1 = document.createElement("div");
    row1.className = "val-filter-row";
    const kindPills = document.createElement("div");
    kindPills.className = "val-kind-pills";
    const kindOptions = [
      { id: "ALL", label: "全部", count: totalObsForEntity },
      { id: "ENTRY,REENTRY", label: "新进/重入", count: newInCount },
      { id: "ENTRY", label: "首次进入", count: entryCount },
      { id: "REENTRY", label: "再次重入", count: reentryCount },
      { id: "DAILY_LANDMARK", label: "持续观察", count: landmarkCount },
      { id: "EXIT_PROVED", label: "已证退出", count: exitCount },
      { id: "UNKNOWN_PAUSED", label: "未知暂停", count: pausedCount },
    ];
    for (const opt of kindOptions) {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className =
        "val-pill-btn" + (state.valEnrollmentKind === opt.id ? " active" : "");
      btn.dataset.enrollmentKind = opt.id;
      btn.innerHTML = `<span>${opt.label}</span><span class="val-pill-count">${
        state.obsData ? formatInt(opt.count) : "—"
      }</span>`;
      btn.addEventListener("click", () => {
        if (state.valEnrollmentKind === opt.id) return;
        state.valEnrollmentKind = opt.id;
        state.obsOffset = 0;
        state.selectedObs = null;
        state.selectedObsDetail = null;
        loadValidationObservations();
      });
      kindPills.appendChild(btn);
    }
    row1.appendChild(kindPills);

    // 第二行：规则下拉 + 关键词搜索 + 每页条数
    const row2 = document.createElement("div");
    row2.className = "val-filter-controls";

    const ruleField = document.createElement("label");
    ruleField.className = "filter-field";
    ruleField.textContent = "规则";
    const ruleSelect = document.createElement("select");
    ruleSelect.className = "select-sm";
    ruleSelect.setAttribute("aria-label", "按正式规则筛选");
    const allOpt = document.createElement("option");
    allOpt.value = "";
    allOpt.textContent = `全部${entityLabel}规则（${entityRules.length}）`;
    ruleSelect.appendChild(allOpt);
    for (const r of entityRules) {
      const rid = r.rule_id || r.rule_code;
      const opt = document.createElement("option");
      opt.value = rid;
      opt.textContent = `${ruleLabel(rid)}（匹配 ${formatInt(r.match_count)}）`;
      if (state.valRuleId === rid) opt.selected = true;
      ruleSelect.appendChild(opt);
    }
    ruleSelect.addEventListener("change", () => {
      state.valRuleId = ruleSelect.value;
      state.obsOffset = 0;
      state.selectedObs = null;
      state.selectedObsDetail = null;
      loadValidationObservations();
    });
    ruleField.appendChild(ruleSelect);

    const searchInput = document.createElement("input");
    searchInput.type = "search";
    searchInput.className = "input-sm";
    searchInput.style.width = "210px";
    searchInput.placeholder =
      state.valEntityType === "STOCK"
        ? "搜股票代码或名称，回车筛选…"
        : `搜${entityLabel}名称或代码，回车筛选…`;
    searchInput.value = state.valKeyword;

    const searchBtn = document.createElement("button");
    searchBtn.type = "button";
    searchBtn.className = "btn btn-sm btn-primary";
    searchBtn.textContent = "筛选";
    const applySearch = () => {
      const nextKw = searchInput.value.trim();
      if (nextKw === state.valKeyword) return;
      state.valKeyword = nextKw;
      state.obsOffset = 0;
      state.selectedObs = null;
      state.selectedObsDetail = null;
      loadValidationObservations();
    };
    searchBtn.addEventListener("click", applySearch);
    searchInput.addEventListener("keydown", (e) => {
      if (e.key === "Enter") {
        e.preventDefault();
        applySearch();
      }
    });

    const limitField = document.createElement("label");
    limitField.className = "filter-field";
    limitField.textContent = "每页";
    const limitSelect = document.createElement("select");
    limitSelect.className = "select-sm";
    for (const sz of [20, 30, 50, 100]) {
      const opt = document.createElement("option");
      opt.value = String(sz);
      opt.textContent = `${sz} 条`;
      if (state.obsLimit === sz) opt.selected = true;
      limitSelect.appendChild(opt);
    }
    limitSelect.addEventListener("change", () => {
      state.obsLimit = Number(limitSelect.value) || 30;
      state.obsOffset = 0;
      loadValidationObservations();
    });
    limitField.appendChild(limitSelect);

    row2.append(ruleField, searchInput, searchBtn, limitField);
    filterBar.append(row1, row2);

    const obsBody = document.createElement("div");
    obsPanel.append(obsHead, filterBar, obsBody);

    const isStockMode = state.valEntityType === "STOCK";
    const obsColumns = [
      {
        key: "target",
        label: isStockMode ? "个股（代码）" : entityLabel,
        sticky: true,
        render: (o) => {
          const wrap = document.createElement("div");
          wrap.className = "val-target-cell";
          const sym = normalizeSourceSymbol(o);
          const btn = document.createElement("button");
          btn.type = "button";
          btn.className = "link-btn";
          if (isStockMode && sym) {
            const name = o.stock_name || displayStockName(o);
            btn.textContent = `${name}（${displayStockCode(o)}）`;
            btn.addEventListener("click", () =>
              navigateToStock(sym, { from: "focus", t0Date: o.t0_session }),
            );
            wrap.appendChild(btn);
            if (o.t0_is_st === true) {
              const stTag = document.createElement("span");
              stTag.className = "tag tag-warn";
              stTag.textContent = "ST";
              wrap.appendChild(stTag);
            }
          } else {
            btn.textContent = o.board_name || o.entity_id || "—";
            btn.addEventListener("click", () =>
              navigateToSector(
                o.entity_type || state.valEntityType,
                o.entity_id,
                { from: "focus" },
              ),
            );
            wrap.appendChild(btn);
            if (o.board_name && o.entity_id) {
              const idSpan = document.createElement("span");
              idSpan.className = "val-sub-tag mono";
              idSpan.textContent = o.entity_id;
              wrap.appendChild(idSpan);
            }
          }
          return wrap;
        },
      },
      {
        key: "rule",
        label: "规则 / 触发来源",
        render: (o) => {
          const wrap = document.createElement("span");
          wrap.textContent = ruleLabel(o.rule_id || o.rule_code || o.rule_key);
          const hint = extractSubEventHint(o);
          if (hint) {
            const sub = document.createElement("span");
            sub.className = "val-sub-tag";
            sub.textContent = `· ${hint}`;
            wrap.appendChild(sub);
          }
          return wrap;
        },
      },
      {
        key: "kind",
        label: "登记类型",
        render: (o) => {
          const kind = o.enrollment_kind || "ENTRY";
          const tag = document.createElement("span");
          tag.className = enrollmentTagClass(kind);
          tag.textContent = statusLabel(kind);
          return tag;
        },
      },
      ...(isStockMode
        ? [
            {
              key: "rps20",
              label: "20日强度",
              numeric: true,
              render: (o) => formatRankScore(o.rps20),
            },
            {
              key: "t0_p0",
              label: "T0 冻结价",
              numeric: true,
              render: (o) => formatFractionPrice(o.t0_p0),
            },
            {
              key: "t0_fail",
              label: "失效参考位",
              numeric: true,
              render: (o) => formatFractionPrice(o.t0_failure_level),
            },
          ]
        : [
            {
              key: "rs5_pct",
              label: "5日强度",
              numeric: true,
              render: (o) => formatRankScore(o.rs5_pct),
            },
            {
              key: "rs20_pct",
              label: "20日强度",
              numeric: true,
              render: (o) => formatRankScore(o.rs20_pct),
            },
          ]),
      {
        key: "reason",
        label: "登记说明（真实原因）",
        className: "val-reason-cell",
        render: (o) => {
          const codes = Array.isArray(o.reason_codes) ? o.reason_codes : [];
          if (codes.length > 0) return reasonLabel(codes);
          return "—";
        },
      },
    ];

    const obsItems = state.obsData?.items || [];
    renderDataTable(obsBody, {
      loading: !state.obsData,
      rows: obsItems,
      total: state.obsData?.total ?? obsItems.length,
      offset: state.obsOffset,
      limit: state.obsLimit,
      selectedKey: state.selectedObs
        ? String(state.selectedObs.observation_id)
        : null,
      getRowKey: (o) => String(o.observation_id),
      maxHeight: "460px",
      emptyState: {
        kind: "empty",
        title: "当前筛选条件下无 T0 观察明细",
        detail: "可尝试切换登记类型、清空规则筛选或更换搜索词。",
      },
      columns: obsColumns,
      onRowClick: (o) => {
        if (state.selectedObs?.observation_id === o.observation_id) {
          state.selectedObs = null;
          state.selectedObsDetail = null;
          renderValidationTab();
          return;
        }
        state.selectedObs = o;
        state.selectedObsDetail = { loading: true };
        renderValidationTab();
        loadObservationDetail(o);
      },
      onPageChange: (nextOffset) => {
        state.obsOffset = nextOffset;
        loadValidationObservations();
      },
    });

    obsSplit.appendChild(obsPanel);

    // 右侧按需详情卡片（仅选中某条观察时展开）
    if (state.selectedObs) {
      const sel = state.selectedObs;
      const det = state.selectedObsDetail;
      const detailPanel = document.createElement("div");
      detailPanel.className = "panel val-detail-card";
      const dHead = document.createElement("div");
      dHead.className = "panel-header";
      const titleText =
        sel.entity_type === "STOCK"
          ? `${sel.stock_name || displayStockName(sel)}（${displayStockCode(sel)}）`
          : sel.board_name || sel.entity_id || "观察详情";
      dHead.innerHTML = `<h3 class="panel-title">观察详情 · ${titleText}</h3>`;
      const closeBtn = document.createElement("button");
      closeBtn.type = "button";
      closeBtn.className = "btn btn-sm";
      closeBtn.textContent = "收起";
      closeBtn.addEventListener("click", () => {
        state.selectedObs = null;
        state.selectedObsDetail = null;
        renderValidationTab();
      });
      dHead.appendChild(closeBtn);

      const dBody = document.createElement("div");
      dBody.className = "panel-body val-detail-section";

      const frozenRows = [
        ["观察 ID", String(sel.observation_id ?? "—")],
        ["研究对象类型", entityTypeLabel(sel.entity_type)],
        ["正式规则", ruleLabel(sel.rule_id)],
        ["触发来源", extractSubEventHint(sel) || "当日截面"],
        ["登记类型", statusLabel(sel.enrollment_kind)],
        ["T0 交易日", sel.t0_session || "—"],
        [
          "时间通道",
          sel.time_lane === "H" ? "历史回放线 (H)" : sel.time_lane || "—",
        ],
      ];
      if (sel.entity_type === "STOCK") {
        frozenRows.push(
          ["T0 冻结收盘价", formatFractionPrice(sel.t0_p0)],
          ["T0 失效参考位", formatFractionPrice(sel.t0_failure_level)],
          [
            "安全闸门",
            sel.t0_safety_gate_passed === true
              ? "通过"
              : sel.t0_safety_gate_passed === false
                ? "未通过"
                : "未知",
          ],
          ["身份质量", statusLabel(sel.quality?.identity || "UNKNOWN")],
        );
      }
      frozenRows.push([
        "登记原因",
        Array.isArray(sel.reason_codes) && sel.reason_codes.length > 0
          ? reasonLabel(sel.reason_codes)
          : "—",
      ]);

      dBody.appendChild(
        createEvidenceBlock({
          summary: "T0 冻结观察快照",
          open: true,
          rows: frozenRows,
        }),
      );

      if (!det || det.loading) {
        dBody.appendChild(
          createStatusView({
            kind: "loading",
            inline: true,
            title: "正在查询后续基准/M5与结构首事件…",
          }),
        );
      } else {
        const bm = det.benchmarks;
        const st = det.structure;
        const bmRows = [];
        if (bm && !bm.__error) {
          bmRows.push([
            "基准/M5 评价状态",
            statusLabel(bm.status || "NOT_DUE"),
          ]);
          if (bm.reason_code) {
            bmRows.push(["说明", reasonLabel(bm.reason_code)]);
          }
          const bmItems = Array.isArray(bm.items) ? bm.items : [];
          bmRows.push(["已落库基准条数", `${formatInt(bmItems.length)} 条`]);
        } else if (bm?.__error) {
          bmRows.push(["基准/M5 读取", bm.__error]);
        }
        if (st && !st.__error) {
          bmRows.push(["结构首事件状态", statusLabel(st.status || "NOT_DUE")]);
          if (st.reason_code) {
            bmRows.push(["结构说明", reasonLabel(st.reason_code)]);
          }
          const stItems = Array.isArray(st.items) ? st.items : [];
          bmRows.push(["已观测结构事件", `${formatInt(stItems.length)} 条`]);
        } else if (st?.__error) {
          bmRows.push(["结构事件读取", st.__error]);
        }
        if (bmRows.length > 0) {
          dBody.appendChild(
            createEvidenceBlock({
              summary: "后续验证（基准 / M5 / 结构首事件）",
              open: true,
              rows: bmRows,
            }),
          );
        }
      }

      detailPanel.append(dHead, dBody);
      obsSplit.appendChild(detailPanel);
    }

    bodyHost.append(rulesPanel, obsSplit);
  }

  function renderExplorationTab() {
    bodyHost.innerHTML = "";
    const bar = document.createElement("div");
    bar.className = "filter-bar";

    const topicTabs = createTabBar({
      tabs: [
        { id: "segments", label: "跨日来源观察段" },
        { id: "cohort_keys", label: "来源规则组" },
        { id: "fep", label: "FEP 描述基线" },
      ],
      activeId: state.exploreTopic,
      onChange: (id) => {
        state.exploreTopic = id;
        state.exploreOffset = 0;
        state.exploreData = null;
        loadExplorationTopic();
      },
    });

    const warnTag = document.createElement("span");
    warnTag.className = "tag tag-warn";
    warnTag.textContent = "探索性来源观察（NON_PIT 后验描述，不替代正式研究）";

    bar.append(topicTabs.el);

    if (state.exploreTopic === "segments") {
      const ruleSel = document.createElement("select");
      ruleSel.className = "select-sm";
      for (const [v, lbl] of [
        ["ALL", "全部规则"],
        ["LAUNCH_CONFIRM", "启动确认"],
        ["RECOVERY_TURN", "修复转强"],
        ["STRONG_PULLBACK", "强势回踩"],
        ["TREND_CONTINUE", "趋势延续"],
      ]) {
        const o = document.createElement("option");
        o.value = v;
        o.textContent = lbl;
        if (state.exploreRule === v) o.selected = true;
        ruleSel.appendChild(o);
      }
      ruleSel.addEventListener("change", () => {
        state.exploreRule = ruleSel.value;
        state.exploreOffset = 0;
        state.exploreData = null;
        loadExplorationTopic();
      });

      const stCounts = state.exploreData?.status_counts || {};
      const activeCnt = stCounts.ACTIVE?.enrollment_count;
      const exitedCnt = stCounts.EXITED?.enrollment_count;
      const allSegCnt = Object.values(stCounts).reduce(
        (acc, v) => acc + Number(v?.enrollment_count || 0),
        0,
      );
      const stSel = document.createElement("select");
      stSel.className = "select-sm";
      for (const [v, lbl] of [
        [
          "ACTIVE",
          activeCnt != null
            ? `观察中/活跃（${formatInt(activeCnt)}）`
            : "观察中/活跃",
        ],
        [
          "EXITED",
          exitedCnt != null
            ? `历史已退出（${formatInt(exitedCnt)}）`
            : "历史已退出",
        ],
        [
          "ALL",
          allSegCnt > 0 ? `全部状态（${formatInt(allSegCnt)}）` : "全部状态",
        ],
      ]) {
        const o = document.createElement("option");
        o.value = v;
        o.textContent = lbl;
        if (state.exploreStatus === v) o.selected = true;
        stSel.appendChild(o);
      }
      stSel.addEventListener("change", () => {
        state.exploreStatus = stSel.value;
        state.exploreOffset = 0;
        state.exploreData = null;
        loadExplorationTopic();
      });
      bar.append(ruleSel, stSel);
    } else if (state.exploreTopic === "fep") {
      const fRuleSel = document.createElement("select");
      fRuleSel.className = "select-sm";
      for (const [v, lbl] of [
        ["LAUNCH_CONFIRM", "启动确认"],
        ["RECOVERY_TURN", "修复转强"],
        ["STRONG_PULLBACK", "强势回踩"],
        ["TREND_CONTINUE", "趋势延续"],
      ]) {
        const o = document.createElement("option");
        o.value = v;
        o.textContent = lbl;
        if (state.exploreFepRule === v) o.selected = true;
        fRuleSel.appendChild(o);
      }
      fRuleSel.addEventListener("change", () => {
        state.exploreFepRule = fRuleSel.value;
        state.exploreData = null;
        loadExplorationTopic();
      });

      const hSel = document.createElement("select");
      hSel.className = "select-sm";
      for (const h of ["1", "3", "5", "10", "20"]) {
        const o = document.createElement("option");
        o.value = h;
        o.textContent = `未来 ${h} 日`;
        if (state.exploreFepHorizon === h) o.selected = true;
        hSel.appendChild(o);
      }
      hSel.addEventListener("change", () => {
        state.exploreFepHorizon = hSel.value;
        state.exploreData = null;
        loadExplorationTopic();
      });
      bar.append(fRuleSel, hSel);
    }

    bar.append(warnTag);
    bodyHost.appendChild(bar);

    const panel = document.createElement("div");
    panel.className = "panel";
    const pb = document.createElement("div");
    pb.className = "panel-body";
    panel.appendChild(pb);

    if (!state.exploreData) {
      pb.appendChild(
        createStatusView({
          kind: "loading",
          title: "正在按需加载所选探索主题…",
        }),
      );
    } else if (state.exploreData.__error) {
      pb.appendChild(
        createStatusView({
          kind: "error",
          title: "探索主题读取失败",
          detail: state.exploreData.__error,
          actionLabel: "重试",
          onAction: loadExplorationTopic,
        }),
      );
    } else {
      const d = state.exploreData;
      const list =
        d.results ||
        d.segments ||
        d.keys ||
        d.baselines ||
        d.rows ||
        d.items ||
        [];
      if (Array.isArray(list) && list.length > 0) {
        let columns = [];
        if (state.exploreTopic === "segments") {
          columns = [
            {
              key: "symbol",
              label: "证券名称 / 代码",
              render: (row) => {
                const sym = normalizeSourceSymbol(row);
                const btn = document.createElement("button");
                btn.type = "button";
                btn.className = "link-btn";
                btn.textContent = `${row.display_name || displayStockName(row)}（${displayStockCode(row)}）`;
                btn.addEventListener("click", () => {
                  if (sym) {
                    navigateToStock(sym, {
                      from: "focus",
                      t0Date: row.t0_session,
                    });
                  }
                });
                return btn;
              },
            },
            {
              key: "rule_id",
              label: "研究规则",
              render: (row) => ruleLabel(row.rule_id || row.rule),
            },
            {
              key: "segment_status",
              label: "观察段状态",
              render: (row) => {
                const st =
                  row.status ||
                  row.latest_lifecycle ||
                  row.segment_status ||
                  "UNKNOWN";
                const tag = document.createElement("span");
                tag.className = statusTagClass(st);
                tag.textContent = statusLabel(st);
                return tag;
              },
            },
            {
              key: "entry_session",
              label: "入段日期 (T0)",
              render: (row) =>
                row.t0_session || row.entry_session || row.start_session || "—",
            },
            {
              key: "latest_session",
              label: "最新观察日",
              render: (row) =>
                row.latest_observation_session ||
                row.latest_session ||
                row.as_of ||
                "—",
            },
            {
              key: "session_count",
              label: "持续会话数",
              numeric: true,
              render: (row) =>
                formatInt(
                  Array.isArray(row.history)
                    ? row.history.length
                    : (row.session_count ?? row.observed_sessions),
                ),
            },
            {
              key: "latest_event",
              label: "最新事件 / 原因",
              render: (row) => {
                const ev = statusLabel(
                  row.latest_event || row.enrollment_kind || row.event_code,
                );
                const rsn = row.latest_reason || row.enrollment_reason;
                return rsn ? `${ev} · ${reasonLabel(rsn)}` : ev;
              },
            },
          ];
        } else if (state.exploreTopic === "cohort_keys") {
          columns = [
            {
              key: "rule",
              label: "规则名称",
              render: (row) => ruleLabel(row.rule || row.rule_id),
            },
            {
              key: "history",
              label: "历史预热窗口",
              numeric: true,
              render: (row) =>
                row.history != null ? `${formatInt(row.history)} 日` : "—",
            },
            {
              key: "d1_history",
              label: "D1 结构窗口",
              numeric: true,
              render: (row) =>
                row.d1_history != null
                  ? `${formatInt(row.d1_history)} 日`
                  : "—",
            },
            {
              key: "window",
              label: "窗口起始日",
              render: (row) => row.window || "—",
            },
            {
              key: "profile_revision",
              label: "画像口径",
              render: (row) => profileRevisionLabel(row.profile_revision),
            },
            {
              key: "count",
              label: "覆盖样本数",
              numeric: true,
              render: (row) => formatInt(row.count),
            },
            {
              key: "capture_count",
              label: "来源捕获数",
              numeric: true,
              render: (row) => formatInt(row.capture_count),
            },
          ];
        } else {
          // FEP 描述基线（全中文业务列，隐藏英文元数据键）
          columns = [
            {
              key: "summary_scope",
              label: "统计维度",
              render: (row) => fepScopeLabel(row.summary_scope),
            },
            {
              key: "group_code",
              label: "样本分组",
              render: (row) => fepGroupLabel(row.group_code),
            },
            {
              key: "metric_code",
              label: "评价指标",
              render: (row) => fepMetricLabel(row.metric_code),
            },
            {
              key: "condition_code",
              label: "市场条件",
              render: (row) => {
                const c1 = fepConditionLabel(row.condition_code);
                const c2 = row.market_condition_code
                  ? fepConditionLabel(row.market_condition_code)
                  : "";
                return c2 && c2 !== c1 ? `${c1} · ${c2}` : c1;
              },
            },
            {
              key: "status",
              label: "评价状态",
              render: (row) => {
                const st = row.status || "UNKNOWN";
                const tag = document.createElement("span");
                tag.className = statusTagClass(st);
                tag.textContent = statusLabel(st);
                return tag;
              },
            },
            {
              key: "member_count",
              label: "样本成员数",
              numeric: true,
              render: (row) => formatInt(row.member_count),
            },
            {
              key: "observed_count",
              label: "已观测数",
              numeric: true,
              render: (row) => formatInt(row.observed_count),
            },
            {
              key: "positive_count",
              label: "正收益数",
              numeric: true,
              render: (row) => formatInt(row.positive_count),
            },
            {
              key: "p50",
              label: "中位数 (P50)",
              numeric: true,
              render: (row) => {
                const val = row.p50?.decimal ?? row.p50;
                return val != null
                  ? formatPercent(val, { signed: true, alreadyPercent: false })
                  : "—";
              },
            },
          ];
        }
        const isSegments = state.exploreTopic === "segments";
        const segTotal = d.pagination?.total_count ?? list.length;
        renderDataTable(pb, {
          rows: isSegments ? list : list.slice(0, 50),
          total: isSegments ? segTotal : null,
          offset: isSegments ? state.exploreOffset : 0,
          limit: 30,
          maxHeight: "480px",
          columns,
          onPageChange: isSegments
            ? (nextOffset) => {
                state.exploreOffset = nextOffset;
                state.exploreData = null;
                loadExplorationTopic();
              }
            : null,
        });
      } else {
        pb.appendChild(
          createStatusView({
            kind: d.status === "NOT_COMPUTED" ? "not_computed" : "empty",
            title: `当前主题状态：${statusLabel(d.status || "EMPTY")}`,
            detail: d.reason || "该研究日下当前探索主题无记录。",
          }),
        );
      }
    }
    bodyHost.appendChild(panel);
  }

  async function loadEpisodeObservations(episodeId) {
    try {
      const res = await fetchFormalObservations({
        episodeId,
        limit: 20,
        offset: 0,
        signal: activeCtrl?.signal,
      });
      if (!destroyed) state.selectedFocusObs = res;
    } catch {
      // 忽略取消
    }
  }

  async function loadObservationDetail(obs) {
    if (!obs?.observation_id) return;
    if (obsDetailCtrl) obsDetailCtrl.abort();
    obsDetailCtrl = new AbortController();
    const { signal } = obsDetailCtrl;
    const obsId = obs.observation_id;
    const t0Session = obs.t0_session || appState.tradeDate;

    const [bmRes, stRes] = await Promise.allSettled([
      fetchFormalBenchmarksM5({ t0Session, observationId: obsId, signal }),
      fetchFormalStructureEvents({ t0Session, observationId: obsId, signal }),
    ]);
    if (destroyed || state.selectedObs?.observation_id !== obsId) return;
    state.selectedObsDetail = {
      loading: false,
      benchmarks:
        bmRes.status === "fulfilled"
          ? bmRes.value
          : { __error: bmRes.reason?.message || "读取失败" },
      structure:
        stRes.status === "fulfilled"
          ? stRes.value
          : { __error: stRes.reason?.message || "读取失败" },
    };
    if (state.tab === "validation") renderValidationTab();
  }

  async function loadValidationObservations() {
    if (obsCtrl) obsCtrl.abort();
    obsCtrl = new AbortController();
    const { signal } = obsCtrl;
    const gen = appState.dateGeneration;
    state.obsData = null;
    if (state.tab === "validation") renderValidationTab();
    try {
      const res = await fetchFormalObservations({
        t0Session: appState.tradeDate,
        entityType: state.valEntityType,
        ruleId: state.valRuleId || null,
        enrollmentKind:
          state.valEnrollmentKind && state.valEnrollmentKind !== "ALL"
            ? state.valEnrollmentKind
            : null,
        q: state.valKeyword || "",
        limit: state.obsLimit,
        offset: state.obsOffset,
        signal,
      });
      if (!destroyed && gen === appState.dateGeneration) {
        state.obsData = res;
        if (state.tab === "validation") renderValidationTab();
      }
    } catch (err) {
      if (err?.name !== "AbortError" && !destroyed) {
        state.obsData = { items: [], total: 0, facets: {} };
        if (state.tab === "validation") renderValidationTab();
      }
    }
  }

  async function loadExplorationTopic() {
    renderExplorationTab();
    if (!appState.tradeDate) return;
    if (activeCtrl) activeCtrl.abort();
    activeCtrl = new AbortController();
    const { signal } = activeCtrl;
    const gen = appState.dateGeneration;

    try {
      let data = null;
      if (state.exploreTopic === "segments") {
        data = await fetchExplorationSegments({
          tradeDate: appState.tradeDate,
          rule: state.exploreRule,
          status: state.exploreStatus,
          offset: state.exploreOffset,
          limit: 30,
          signal,
        });
      } else if (state.exploreTopic === "cohort_keys") {
        data = await fetchExplorationCohortKeys({
          tradeDate: appState.tradeDate,
          signal,
        });
      } else {
        data = await fetchExplorationFepBaseline({
          tradeDate: appState.tradeDate,
          rule: state.exploreFepRule,
          horizon: state.exploreFepHorizon,
          signal,
        });
      }
      if (destroyed || gen !== appState.dateGeneration) return;
      state.exploreData = data;
      renderExplorationTab();
    } catch (err) {
      if (err?.name === "AbortError" || destroyed) return;
      state.exploreData = { __error: err.message };
      renderExplorationTab();
    }
  }

  async function loadCurrentTab() {
    if (!appState.tradeDate) return;
    if (activeCtrl) activeCtrl.abort();
    activeCtrl = new AbortController();
    const { signal } = activeCtrl;
    const gen = appState.dateGeneration;

    if (state.tab === "tracking") {
      state.focusData = null;
      renderTrackingTab();
      try {
        const res = await fetchFormalFocus({
          tradeDate: appState.tradeDate,
          symbol: state.filterSymbol || "",
          q: state.focusKeyword || "",
          trackingStatus: state.focusStatus || "",
          scenario: state.focusScenario || "",
          riskTier: state.focusRisk || "",
          dedupByStock: state.focusDedup,
          sortBy: state.focusSortBy,
          offset: state.focusOffset,
          limit: 50,
          signal,
        });
        if (destroyed || gen !== appState.dateGeneration) return;
        state.focusData = res;
        renderTrackingTab();
      } catch (err) {
        if (err?.name === "AbortError" || destroyed) return;
        bodyHost.innerHTML = "";
        bodyHost.appendChild(
          createStatusView({
            kind: "error",
            title: "正式 Focus 读取失败",
            detail: err.message,
            actionLabel: "重试",
            onAction: loadCurrentTab,
          }),
        );
      }
      return;
    }

    if (state.tab === "validation") {
      state.cohortData = null;
      state.obsData = null;
      state.selectedObs = null;
      state.selectedObsDetail = null;
      renderValidationTab();
      const [cRes, oRes] = await Promise.allSettled([
        fetchFormalCohort({ tradeDate: appState.tradeDate, signal }),
        fetchFormalObservations({
          t0Session: appState.tradeDate,
          entityType: state.valEntityType,
          ruleId: state.valRuleId || null,
          enrollmentKind:
            state.valEnrollmentKind && state.valEnrollmentKind !== "ALL"
              ? state.valEnrollmentKind
              : null,
          q: state.valKeyword || "",
          limit: state.obsLimit,
          offset: state.obsOffset,
          signal,
        }),
      ]);
      if (destroyed || gen !== appState.dateGeneration) return;
      if (cRes.status === "fulfilled") state.cohortData = cRes.value;
      if (oRes.status === "fulfilled") state.obsData = oRes.value;
      renderValidationTab();
      return;
    }

    loadExplorationTopic();
  }

  loadCurrentTab();

  return {
    updateContext(nextCtx) {
      const nextTab = ["tracking", "validation", "exploration"].includes(
        nextCtx?.params?.tab,
      )
        ? nextCtx.params.tab
        : state.tab;
      state.filterSymbol = nextCtx?.params?.symbol || "";
      if (nextTab !== state.tab) {
        state.tab = nextTab;
        tabBar.setActive(nextTab, { silent: true });
      }
      loadCurrentTab();
    },
    onDateChanged() {
      state.focusOffset = 0;
      state.obsOffset = 0;
      state.selectedFocus = null;
      state.selectedObs = null;
      state.selectedObsDetail = null;
      loadCurrentTab();
    },
    unmount() {
      destroyed = true;
      if (activeCtrl) activeCtrl.abort();
      if (obsCtrl) obsCtrl.abort();
      if (obsDetailCtrl) obsDetailCtrl.abort();
    },
  };
}
