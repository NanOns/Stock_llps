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
  fetchFormalCohort,
  fetchFormalFocus,
  fetchFormalObservations,
} from "./data.js";

export function mount(root, routeContext) {
  let destroyed = false;
  let activeCtrl = null;

  const state = {
    tab: ["tracking", "validation", "exploration"].includes(
      routeContext.params.tab,
    )
      ? routeContext.params.tab
      : "tracking",
    filterSymbol: routeContext.params.symbol || "",
    focusOffset: 0,
    focusData: null,
    selectedFocus: null,
    selectedFocusObs: null,
    cohortData: null,
    obsOffset: 0,
    obsData: null,
    exploreTopic: "segments",
    exploreData: null,
  };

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
    leftHead.innerHTML = `<h3 class="panel-title">正式 Focus 跟踪（共 ${formatInt(data.total)} 条${filterTitle}）</h3>`;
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
    const badge = document.createElement("span");
    badge.className = "tag tag-warn";
    badge.textContent = "自动研究跟踪 · 非持仓";
    headTools.appendChild(badge);
    leftHead.appendChild(headTools);
    const leftBody = document.createElement("div");
    leftPanel.append(leftHead, leftBody);

    let items = Array.isArray(data.items) ? data.items : [];
    if (state.filterSymbol) {
      items = items.filter(
        (it) => normalizeSourceSymbol(it) === state.filterSymbol.toUpperCase(),
      );
    }

    renderDataTable(leftBody, {
      rows: items,
      total: state.filterSymbol ? items.length : (data.total ?? items.length),
      offset: state.focusOffset,
      limit: 50,
      selectedKey: state.selectedFocus
        ? String(
            state.selectedFocus.episode_id ||
              normalizeSourceSymbol(state.selectedFocus),
          )
        : null,
      getRowKey: (r) => String(r.episode_id || normalizeSourceSymbol(r)),
      maxHeight: "calc(100vh - 220px)",
      emptyState: {
        kind: data.status === "NOT_COMPUTED" ? "not_computed" : "empty",
        title:
          data.status === "NOT_COMPUTED"
            ? "该日期尚未计算正式 Focus"
            : "当前无活跃正式跟踪记录（合法零结果）",
        detail: data.reason || "正式 Focus 为自动规则跟踪，不以静态排名顶替。",
      },
      columns: [
        {
          key: "name",
          label: "研究对象",
          sticky: true,
          render: (r) => {
            const isBoard = r.object_type === "SECTOR" || Boolean(r.board_id);
            const btn = document.createElement("button");
            btn.type = "button";
            btn.className = "link-btn";
            btn.textContent = isBoard
              ? r.board_name || r.board_id || "板块"
              : `${displayStockName(r)}（${displayStockCode(r)}）`;
            btn.addEventListener("click", () => {
              if (isBoard) {
                navigateToSector(r.board_kind || "INDUSTRY", r.board_id, {
                  from: "focus",
                });
              } else {
                navigateToStock(normalizeSourceSymbol(r), {
                  from: "focus",
                  t0Date: r.t0_session,
                });
              }
            });
            return btn;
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
          label: "场景 / 规则",
          render: (r) =>
            scenarioLabel(
              r.scenario || r.primary_scenario || r.rule_code || "NONE",
            ),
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
      rBody.appendChild(
        createEvidenceBlock({
          summary: "跟踪状态、等待与失效条件",
          open: true,
          rows: [
            [
              "研究对象",
              sel.source_symbol
                ? `${displayStockName(sel)}（${displayStockCode(sel)}）`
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
            [
              "失效参考位",
              sel.failure_level?.numerator && sel.failure_level?.denominator
                ? (
                    Number(sel.failure_level.numerator) /
                    Number(sel.failure_level.denominator)
                  ).toFixed(2)
                : "—",
            ],
            [
              "为什么关注",
              sel.why_now || statusLabel(sel.last_verified_event_type) || "—",
            ],
            ["等待条件", sel.waiting_for || "尚无已保存等待条件"],
            [
              "失效条件",
              sel.invalid_if ||
                sel.exit_reason ||
                sel.invalidation_reason ||
                "尚无已保存失效条件",
            ],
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

    const completedCnt = Array.isArray(cData.completed_rules)
      ? cData.completed_rules.length
      : Number(cData.completed_rules ?? 0);
    const incompleteCnt = Array.isArray(cData.incomplete_rules)
      ? cData.incomplete_rules.length
      : cData.incomplete_rules && typeof cData.incomplete_rules === "object"
        ? Object.keys(cData.incomplete_rules).length
        : Number(cData.incomplete_rules ?? 0);
    const banner = createStatusView({
      kind: "unknown",
      inline: true,
      title: `正式验证全量冻结样本（共 ${formatInt(cData.total_rule_count)} 条规则 · 已完成 ${formatInt(completedCnt)} / 未完整 ${formatInt(incompleteCnt)}）`,
      detail:
        "缺身份稳定性证明或缺 T0 成员篮子时，正式收益/基准/M5 如实标明原因与未到期状态，绝不填充 0% 或后验伪造。",
    });
    bodyHost.appendChild(banner);

    const rulesPanel = document.createElement("div");
    rulesPanel.className = "panel";
    rulesPanel.innerHTML =
      '<div class="panel-header"><h3 class="panel-title">正式规则汇总（全量样本，独立于 Focus）</h3></div>';
    const rulesBody = document.createElement("div");
    rulesPanel.appendChild(rulesBody);

    renderDataTable(rulesBody, {
      rows: Array.isArray(cData.rules) ? cData.rules : [],
      maxHeight: "320px",
      emptyState: {
        kind: cData.status === "NOT_COMPUTED" ? "not_computed" : "empty",
        title: "暂无正式规则验证汇总",
        detail: cData.reason_code || "",
      },
      columns: [
        {
          key: "rule",
          label: "正式规则",
          render: (r) => ruleLabel(r.rule_id || r.rule_name || r.rule_code),
        },
        {
          key: "obj",
          label: "对象类型",
          render: (r) => entityTypeLabel(r.entity_type || r.object_type),
        },
        {
          key: "total",
          label: "总样本",
          numeric: true,
          render: (r) => formatInt(r.total ?? r.total_count ?? r.sample_count),
        },
        {
          key: "match",
          label: "匹配",
          numeric: true,
          render: (r) => formatInt(r.match_count),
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
      ],
    });

    const obsPanel = document.createElement("div");
    obsPanel.className = "panel";
    obsPanel.innerHTML = `<div class="panel-header"><h3 class="panel-title">T0 观察明细（${appState.tradeDate}）</h3></div>`;
    const obsBody = document.createElement("div");
    obsPanel.appendChild(obsBody);

    const obsItems = state.obsData?.items || [];
    renderDataTable(obsBody, {
      loading: !state.obsData,
      rows: obsItems,
      total: state.obsData?.total ?? obsItems.length,
      offset: state.obsOffset,
      limit: 20,
      maxHeight: "300px",
      columns: [
        {
          key: "id",
          label: "观察ID",
          numeric: true,
          render: (o) => o.observation_id ?? "—",
        },
        {
          key: "target",
          label: "研究对象",
          render: (o) => {
            const sym = normalizeSourceSymbol(o);
            if (!sym) {
              return `${entityTypeLabel(o.entity_type)} · ${o.board_name || o.entity_id || "—"}`;
            }
            const btn = document.createElement("button");
            btn.type = "button";
            btn.className = "link-btn";
            btn.textContent = `${displayStockName(o)}（${displayStockCode(o)}）`;
            btn.addEventListener("click", () =>
              navigateToStock(sym, { from: "focus" }),
            );
            return btn;
          },
        },
        {
          key: "rule",
          label: "规则",
          render: (o) => ruleLabel(o.rule_id || o.rule_code || o.rule_key),
        },
        {
          key: "kind",
          label: "登记类型",
          render: (o) => statusLabel(o.enrollment_kind || "ENTRY"),
        },
        {
          key: "eval",
          label: "收益评价状态",
          render: (o) => {
            const st = o.forward_status || o.evaluation_status || "NOT_DUE";
            const tag = document.createElement("span");
            tag.className = statusTagClass(st);
            tag.textContent = statusLabel(st);
            return tag;
          },
        },
        {
          key: "reason",
          label: "原因 / 缺口",
          render: (o) =>
            reasonLabel(
              o.reason || o.pause_reason || "IDENTITY_STABILITY_UNPROVEN",
            ),
        },
      ],
      onPageChange: (nextOffset) => {
        state.obsOffset = nextOffset;
        loadValidationObservations();
      },
    });

    bodyHost.append(rulesPanel, obsPanel);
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
        state.exploreData = null;
        loadExplorationTopic();
      },
    });

    const warnTag = document.createElement("span");
    warnTag.className = "tag tag-warn";
    warnTag.textContent = "探索性来源观察（NON_PIT 后验描述，不替代正式研究）";

    bar.append(topicTabs.el, warnTag);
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
        d.segments || d.keys || d.baselines || d.rows || d.items || [];
      if (Array.isArray(list) && list.length > 0) {
        let columns = [];
        if (state.exploreTopic === "segments") {
          columns = [
            {
              key: "symbol",
              label: "证券名称 / 代码",
              render: (row) =>
                `${displayStockName(row)}（${displayStockCode(row)}）`,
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
                const st = row.segment_status || row.status || "UNKNOWN";
                const tag = document.createElement("span");
                tag.className = statusTagClass(st);
                tag.textContent = statusLabel(st);
                return tag;
              },
            },
            {
              key: "entry_session",
              label: "入段日期",
              render: (row) => row.entry_session || row.start_session || "—",
            },
            {
              key: "latest_session",
              label: "最新日期",
              render: (row) => row.latest_session || row.as_of || "—",
            },
            {
              key: "session_count",
              label: "持续会话数",
              numeric: true,
              render: (row) =>
                formatInt(row.session_count ?? row.observed_sessions),
            },
            {
              key: "latest_event",
              label: "最新事件",
              render: (row) => statusLabel(row.latest_event || row.event_code),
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
        renderDataTable(pb, {
          rows: list.slice(0, 50),
          maxHeight: "420px",
          columns,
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

  async function loadValidationObservations() {
    try {
      const res = await fetchFormalObservations({
        t0Session: appState.tradeDate,
        limit: 20,
        offset: state.obsOffset,
        signal: activeCtrl?.signal,
      });
      if (!destroyed) {
        state.obsData = res;
        if (state.tab === "validation") renderValidationTab();
      }
    } catch (err) {
      if (err?.name !== "AbortError" && !destroyed) {
        state.obsData = { items: [], total: 0 };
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
      renderValidationTab();
      const [cRes, oRes] = await Promise.allSettled([
        fetchFormalCohort({ tradeDate: appState.tradeDate, signal }),
        fetchFormalObservations({
          t0Session: appState.tradeDate,
          limit: 20,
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
      loadCurrentTab();
    },
    unmount() {
      destroyed = true;
      if (activeCtrl) activeCtrl.abort();
    },
  };
}
