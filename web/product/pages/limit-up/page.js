import {
  currentResearchStatusBlock,
  readCurrentResearchStatus,
  appendHypotheses,
  sourceLink,
} from "../../components/catalyst-evidence.js";
import {
  renderCommonalityWorkspace,
  renderDailyCommonalityTopBar,
} from "./commonality.js";
import { renderDataTable } from "../../components/data-table.js";
import { createEvidenceBlock } from "../../components/evidence.js";
import { createStatusView } from "../../components/status-view.js";
import { createTabBar } from "../../components/tabs.js";
import { StockPriceChart } from "../../charts/price-chart.js";
import { adaptDailyTimeline } from "../../charts/chart-adapters.js";
import { requestRead } from "../../core/api.js";
import { formatInt, formatPercent, formatRatio } from "../../core/format.js";
import { statusLabel } from "../../core/labels.js";
import {
  FINANCIAL_CHANGE_LABELS,
  FINANCIAL_FAMILY_LABELS,
} from "../../core/labels.js";
import { financialChangeEvidence } from "../../core/financial-display.js";
import { navigateTo, navigateToStock } from "../../core/router.js";
import { appState, subscribe } from "../../core/state.js";

const BOARDS = { MAIN_BOARD: "主板", GEM: "创业板", STAR_BOARD: "科创板" };
const ENDPOINT_LABELS = {
  ACTUAL_CLOSE: "实际收盘",
  VERIFIED_TERMINAL_VALUE: "已证退市终值",
  SUSPENSION_ESTIMATE: "已证停牌估值",
};
const PAGE_SIZE = 50;
const LAST_TAB_STORAGE_KEY = "stock_a_limit_up_last_tab";
const VALID_TABS = new Set([
  "daily",
  "tracking",
  "changes",
  "clusters",
  "history",
]);
function loadSavedTab() {
  try {
    const saved = window.localStorage.getItem(LAST_TAB_STORAGE_KEY);
    return VALID_TABS.has(saved) ? saved : "daily";
  } catch {
    return "daily";
  }
}
function saveLastTab(tab) {
  try {
    window.localStorage.setItem(LAST_TAB_STORAGE_KEY, tab);
  } catch {
    // 忽略本地存储受限场景
  }
}
function dailyContextRows(facts) {
  const metric = (value, quality) =>
    value == null ? statusLabel(quality || "NOT_COMPUTED") : String(value);
  return [
    [
      "QFQ 趋势 / 扩张",
      `${metric(facts?.trend, facts?.trend_quality)} / ${metric(facts?.extension, facts?.extension_quality)}`,
    ],
    [
      "QFQ MA20 / ATR20",
      `${metric(facts?.ma20, facts?.ma20_quality)} / ${metric(facts?.atr20, facts?.atr20_quality)}`,
    ],
    [
      "RAW 成交量 / 成交额 / 换手",
      [facts?.raw_volume, facts?.raw_amount, facts?.raw_turnover]
        .map((v) => metric(v))
        .join(" / "),
    ],
    [
      "RPS5 / RPS20",
      `${metric(facts?.rps5, facts?.rps5_quality)} / ${metric(facts?.rps20, facts?.rps20_quality)}`,
    ],
    [
      "RPS5 / RPS20 变化",
      `${statusLabel(facts?.rps5_change_state || "NOT_COMPUTED")} / ${statusLabel(facts?.rps20_change_state || "NOT_COMPUTED")}`,
    ],
    [
      "D1 活跃锚",
      facts?.anchor_states?.join("、") ||
        statusLabel(facts?.anchor_quality || "NOT_COMPUTED"),
    ],
    [
      "主 Episode 风险",
      [
        metric(facts?.risk_level, facts?.risk_quality),
        facts?.selected_episode_id,
        ...(facts?.confirmed_reasons || []),
        ...(facts?.possible_reasons || []),
      ]
        .filter(Boolean)
        .join(" · "),
    ],
    [
      "前一会话风险证据",
      statusLabel(facts?.previous_risk_quality || "NOT_COMPUTED"),
    ],
  ];
}

function boardCoverageLabel(value) {
  return value == null
    ? "缺少可比变化证据"
    : value
      ? "已证变化"
      : "可比且无变化";
}

function looLabel(loo) {
  if (!loo) return "缺少已完成的剔除自身证据";
  return [loo.board_id, statusLabel(loo.status), loo.reason]
    .filter(Boolean)
    .join(" · ");
}

function birthLabelRows(event) {
  const tri = (value) =>
    statusLabel(value == null ? "UNKNOWN" : value ? "TRUE" : "FALSE");
  return [
    ["出生 D1 平台突破", tri(event.birth_platform_breakout)],
    ["出生趋势中加速", tri(event.birth_trend_acceleration)],
    [
      "出生 D2 场景",
      event.birth_d2_scenario ||
        statusLabel(event.birth_d2_status || "UNKNOWN"),
    ],
    ["出生广义板块共振", tri(event.birth_board_resonance)],
    ["出生标签保存时间", event.birth_labels_recorded_at],
  ];
}

const CHANGES = {
  BOARD_CHANGE: "关联板块变化",
  NEW_LIMIT: "当日新涨停",
  RE_LIMIT: "活动期内再次涨停",
  TOUCH_NOT_CLOSE: "触板未封",
  STRUCTURE_BREAK: "结构破坏",
  RECOVERY: "结构恢复",
  PULLBACK: "结构回踩",
  RESTART_CANDIDATE: "二次启动候选",
  PLATFORM_BREAKOUT: "D1 平台突破",
  RPS_IMPROVE: "RPS 改善",
  RPS_WEAKEN: "RPS 转弱",
  RISK_WORSENED: "风险升高",
  RISK_IMPROVED: "风险缓和",
  PRIMARY_EPISODE_INVALIDATED: "主跟踪段失效",
  LIMIT_DOWN: "收盘跌停",
};

function temporalLabel(value) {
  return (
    {
      BEFORE_T0: "T0 前",
      T0_DAY: "T0 当日收盘前",
      AFTER_T0: "T0 收盘后（后验）",
    }[value] || "时序待核"
  );
}

export function mount(root, context = {}) {
  let controller = null;
  let detailRequest = null;
  let detailChart = null;
  let showUnresolved = false;
  let pendingCommonalityBoard = null;
  let historyBoardFilter = null;
  let historyThemeFilter = context.params?.themeId
    ? {
        theme_id: context.params.themeId,
        name: `#${context.params.themeId}`,
      }
    : null;
  let trackingBoardFilter = null;
  let trackingThemeFilter = context.params?.themeId
    ? {
        theme_id: context.params.themeId,
        name: `#${context.params.themeId}`,
      }
    : null;
  let trackingThemeScope = "VERIFIED_INDUSTRY";
  const themeId = context.params?.themeId;
  const symbolFilter = context.params?.symbol;
  let activeTab = themeId
    ? "clusters"
    : context.params?.tab && VALID_TABS.has(context.params.tab)
      ? context.params.tab
      : loadSavedTab();
  function createField(labelText, control) {
    const field = document.createElement("label");
    field.className = "filter-field";
    field.append(labelText, control);
    return field;
  }

  const header = document.createElement("div");
  header.className = "page-header";
  const headerLeft = document.createElement("div");
  headerLeft.className = "page-header-left";
  const title = document.createElement("h1");
  title.className = "page-title";
  title.textContent = "涨停专题";

  const filterBar = document.createElement("div");
  filterBar.className = "filter-bar";

  const board = document.createElement("select");
  board.className = "select-sm";
  board.setAttribute("aria-label", "样本板别");
  board.add(new Option("全部板别", ""));
  for (const [key, label] of Object.entries(BOARDS)) {
    board.add(new Option(label, key));
  }
  const boardField = createField("板别", board);

  const streakFilter = document.createElement("select");
  streakFilter.className = "select-sm";
  streakFilter.setAttribute("aria-label", "连板梯队");
  for (const [key, label] of [
    ["", "全部梯队"],
    ["FIRST", "确切首板"],
    ["MULTI", "连板"],
    ["UNKNOWN", "梯队未知"],
  ]) {
    streakFilter.add(new Option(label, key));
  }
  const streakField = createField("梯队", streakFilter);

  const oneWordFilter = document.createElement("select");
  oneWordFilter.className = "select-sm";
  oneWordFilter.setAttribute("aria-label", "一字涨停");
  for (const [key, label] of [
    ["", "全部一字形态"],
    ["TRUE", "一字涨停"],
    ["FALSE", "非一字涨停"],
    ["UNKNOWN", "一字未知"],
  ]) {
    oneWordFilter.add(new Option(label, key));
  }
  const oneWordField = createField("一字", oneWordFilter);

  const reviewFilter = document.createElement("select");
  reviewFilter.className = "select-sm";
  reviewFilter.setAttribute("aria-label", "催化处置状态");
  for (const [key, label] of [
    ["", "全部催化处置"],
    ["PENDING", "已入选待 AI 核查"],
    ["NOT_SELECTED", "未入选深研（量化完整）"],
    ["PARTIAL", "部分核查"],
    ["REVIEWED", "已核查"],
    ["SHARED_REVIEW", "共享主题核查"],
    ["NO_FINDING", "范围内未检出"],
    ["FAILED", "核查失败"],
  ]) {
    reviewFilter.add(new Option(label, key));
  }
  const reviewField = createField("催化处置", reviewFilter);

  const summary = document.createElement("div");
  summary.className = "limit-up-stack";
  const samples = document.createElement("div");
  samples.className = "panel";
  const details = document.createElement("div");
  details.className = "limit-up-stack";

  const change = document.createElement("select");
  change.className = "select-sm";
  change.setAttribute("aria-label", "变化类别");
  change.add(new Option("全部已证变化", ""));
  for (const [key, label] of Object.entries(CHANGES)) {
    change.add(new Option(label, key));
  }
  const changeField = createField("变化类别", change);

  const trackingSort = document.createElement("select");
  trackingSort.className = "select-sm";
  trackingSort.setAttribute("aria-label", "追踪池排序");
  for (const [value, label] of [
    ["LATEST", "最近 T0"],
    ["DAILY_RETURN", "当日收益"],
    ["T0_RETURN", "自最新 T0 累计收益"],
    ["AGE", "最新 T0 日龄"],
  ]) {
    trackingSort.add(new Option(label, value));
  }
  const trackingSortField = createField("排序", trackingSort);

  const ageMin = document.createElement("input");
  ageMin.type = "number";
  ageMin.className = "input-sm limit-up-age-input";
  ageMin.min = "0";
  ageMin.max = "30";
  ageMin.placeholder = "0";
  ageMin.setAttribute("aria-label", "最小日龄");
  const ageMinField = createField("最小日龄", ageMin);

  const ageMax = document.createElement("input");
  ageMax.type = "number";
  ageMax.className = "input-sm limit-up-age-input";
  ageMax.min = "0";
  ageMax.max = "30";
  ageMax.placeholder = "30";
  ageMax.setAttribute("aria-label", "最大日龄");
  const ageMaxField = createField("最大日龄", ageMax);

  const fromDate = document.createElement("input");
  fromDate.type = "date";
  fromDate.className = "input-sm";
  fromDate.setAttribute("aria-label", "样本起始日");
  const fromDateField = createField("起始日", fromDate);

  const untilDate = document.createElement("input");
  untilDate.type = "date";
  untilDate.className = "input-sm";
  untilDate.setAttribute("aria-label", "样本结束日");
  const untilDateField = createField("结束日", untilDate);

  const group = document.createElement("select");
  group.className = "select-sm";
  group.setAttribute("aria-label", "历史样本分组");
  for (const [key, label] of [
    ["board", "按板别"],
    [
      "commonality_intensity",
      "按 T0 聚集强度（选定板块为同组超额，未选定为多板块重叠）",
    ],
    ["participation_kind", "按参与性质（选定板块为同组新增/延续/成员变化）"],
    ["streak", "按梯队证据"],
    ["one_word", "按一字涨停"],
    ["early", "按提前发现证据（含双分母对照）"],
    ["catalyst", "按独立 T0 催化归因（依研究时钟）"],
    ["industry_evidence", "按产业关系核证证据（区分 T0 可见与后验）"],
    ["post_event_behavior", "按 T0 后发回踩/二次启动/风险演变（非 T0 预测）"],
    ["structure", "出生结构标签（分组可重叠）"],
    ["board_resonance", "出生板块共振"],
    ["financial", "按 T0 收盘已可得的利润变化"],
    ["market", "按 T0 当日市场环境"],
    ["risk", "按 T0 前一官方会话风险"],
    ["industry", "按 T0 固定行业基准"],
    ["all", "全部样本"],
  ]) {
    group.add(new Option(label, key));
  }
  const groupField = createField("分组", group);

  const statUnit = document.createElement("select");
  statUnit.className = "select-sm";
  statUnit.setAttribute("aria-label", "历史统计口径");
  statUnit.add(new Option("按独立 T0 事件统计", "EVENT"));
  statUnit.add(new Option("按去重已证公司等权统计", "COMPANY"));
  const statUnitField = createField("统计口径", statUnit);

  const horizon = document.createElement("select");
  horizon.className = "select-sm";
  horizon.setAttribute("aria-label", "到期期限");
  for (const term of [1, 3, 5, 10, 20, 30]) {
    horizon.add(new Option(`T+${term}`, String(term)));
  }
  horizon.value = "5";
  const horizonField = createField("期限", horizon);

  const researchView = document.createElement("select");
  researchView.className = "select-sm";
  researchView.setAttribute("aria-label", "历史研究视角");
  researchView.add(
    new Option("当前复盘（证据截至于观察日 as_of）", "RETROSPECTIVE"),
  );
  researchView.add(new Option("截至观察日已保存（AS_SAVED）", "AS_SAVED"));
  const researchViewField = createField("研究视角", researchView);

  const historyClockMode = document.createElement("select");
  historyClockMode.className = "select-sm";
  historyClockMode.setAttribute("aria-label", "研究证据时钟");
  historyClockMode.add(new Option("与观察日 as_of 一致", "AS_OF"));
  historyClockMode.add(new Option("当前最新后验研究日（NON_PIT）", "CURRENT"));
  const historyClockField = createField("证据时钟", historyClockMode);

  filterBar.append(
    boardField,
    streakField,
    oneWordField,
    reviewField,
    changeField,
    trackingSortField,
    ageMinField,
    ageMaxField,
    fromDateField,
    untilDateField,
    horizonField,
    groupField,
    statUnitField,
    researchViewField,
    historyClockField,
  );

  function syncFilters(id) {
    const isDaily = id === "daily";
    const isChanges = id === "changes";
    const inTracking = ["tracking", "changes"].includes(id);
    const isHistory = id === "history";
    boardField.hidden = !isDaily;
    streakField.hidden = !isDaily;
    oneWordField.hidden = !isDaily;
    reviewField.hidden = !isDaily;
    changeField.hidden = !isChanges;
    trackingSortField.hidden = !inTracking;
    ageMinField.hidden = !inTracking;
    ageMaxField.hidden = !inTracking;
    fromDateField.hidden = !isHistory;
    untilDateField.hidden = !isHistory;
    horizonField.hidden = !isHistory;
    groupField.hidden = !isHistory;
    statUnitField.hidden = !isHistory;
    researchViewField.hidden = !isHistory;
    historyClockField.hidden = !isHistory || researchView.value === "AS_SAVED";
    filterBar.hidden = id === "clusters";
  }

  const tabs = createTabBar({
    tabs: [
      { id: "daily", label: "今日涨停" },
      { id: "tracking", label: "30日追踪池" },
      { id: "changes", label: "变化发现" },
      { id: "clusters", label: "市场共性" },
      { id: "history", label: "历史研究" },
    ],
    activeId: activeTab,
    onChange(id) {
      activeTab = id;
      saveLastTab(id);
      syncFilters(id);
      load();
    },
  });
  headerLeft.append(title, tabs.el);
  header.append(headerLeft);
  syncFilters(activeTab);
  root.replaceChildren(header, filterBar, summary, samples, details);

  async function load(offset = 0) {
    controller?.abort();
    detailRequest?.abort();
    detailChart?.destroy();
    detailChart = null;
    controller = new AbortController();
    const { signal } = controller;
    const target = appState.tradeDate;
    const tab = activeTab;
    summary.replaceChildren();
    details.replaceChildren();
    samples.replaceChildren(
      createStatusView({
        kind: target ? "loading" : "empty",
        title: target ? "读取当日涨停…" : "请选择研究交易日",
      }),
    );
    if (!target) return;
    try {
      const todayIso = new Date(Date.now() + 8 * 3600 * 1000)
        .toISOString()
        .slice(0, 10);
      const historyResearchDate =
        researchView.value === "AS_SAVED"
          ? target
          : historyClockMode.value === "CURRENT"
            ? todayIso
            : target;
      const params =
        tab === "history"
          ? {
              from: fromDate.value || appState.availableDates.at(-1) || target,
              to: untilDate.value || target,
              as_of: target,
              research_date: historyResearchDate,
              horizon: horizon.value,
              group_by: group.value,
              view: researchView.value,
              board_kind: historyBoardFilter?.board_kind || undefined,
              board_native_id: historyBoardFilter?.board_native_id || undefined,
              theme_id: historyThemeFilter?.theme_id || undefined,
            }
          : {
              target_session: target,
              board: tab === "daily" ? board.value || undefined : undefined,
              streak:
                tab === "daily" ? streakFilter.value || undefined : undefined,
              one_word:
                tab === "daily" ? oneWordFilter.value || undefined : undefined,
              review_status:
                tab === "daily" ? reviewFilter.value || undefined : undefined,
              symbol:
                tab !== "clusters" ? symbolFilter || undefined : undefined,
              theme_id:
                tab === "clusters"
                  ? themeId
                  : ["tracking", "changes"].includes(tab) && !showUnresolved
                    ? trackingThemeFilter?.theme_id || undefined
                    : undefined,
              theme_scope:
                ["tracking", "changes"].includes(tab) &&
                !showUnresolved &&
                trackingThemeFilter?.theme_id
                  ? trackingThemeScope
                  : undefined,
              board_kind:
                ["tracking", "changes"].includes(tab) && !showUnresolved
                  ? trackingBoardFilter?.board_kind || undefined
                  : undefined,
              board_native_id:
                ["tracking", "changes"].includes(tab) && !showUnresolved
                  ? trackingBoardFilter?.board_native_id || undefined
                  : undefined,
              research_date: ["clusters", "daily"].includes(tab)
                ? context.params?.researchDate
                : undefined,
              change: tab === "changes" ? change.value || undefined : undefined,
              sort: ["tracking", "changes"].includes(tab)
                ? trackingSort.value
                : undefined,
              age_min:
                ["tracking", "changes"].includes(tab) && ageMin.value !== ""
                  ? ageMin.value
                  : undefined,
              age_max:
                ["tracking", "changes"].includes(tab) && ageMax.value !== ""
                  ? ageMax.value
                  : undefined,
              unresolved:
                tab === "tracking" && showUnresolved ? "1" : undefined,
              offset,
              limit: PAGE_SIZE,
            };
      const result = await requestRead(`/api/product/limit-up/${tab}`, {
        params,
        domain: "limit-up",
        tradeDate: target,
        cache: false,
        signal,
      });
      if (signal.aborted) return;
      if ((tab === "daily" || tab === "clusters") && offset === 0) {
        const auto = await readCurrentResearchStatus(signal);
        if (signal.aborted) return;
        if (
          auto &&
          (context.params?.researchDate
            ? result.research_date === auto.research_date
            : target === auto.market_session)
        ) {
          summary.append(currentResearchStatusBlock(auto));
        }
      }
      if (tab === "clusters") {
        renderClusters(result, offset);
        return;
      }
      if (tab === "history") {
        renderHistory(result, params);
        return;
      }
      if (tab === "tracking" || tab === "changes") {
        renderTracking(result, offset, tab === "changes");
        return;
      }
      if (tab === "daily" && offset === 0) {
        renderDailyCommonalityTopBar(summary, {
          targetSession: target,
          researchDate: result.research_date || context.params?.researchDate,
          signal,
          onSelectBoard(boardRow) {
            pendingCommonalityBoard = boardRow;
            tabs.setActive("clusters");
          },
        });
      }
      const coverage = result.coverage;
      if (coverage) {
        summary.append(
          createEvidenceBlock({
            summary: "来源名录与涨停判定覆盖",
            open: true,
            rows: [
              ["交易日", target],
              ["证券筛选", symbolFilter || "全部证券"],
              ["名录对账", statusLabel(coverage.directory_status)],
              ["判定覆盖", statusLabel(coverage.assessment_status)],
              ["时间质量", statusLabel(coverage.source_scope_quality)],
              ["来源名录证券数", formatInt(coverage.roster_total)],
              ["目标板别候选（含ST）", formatInt(coverage.target_board)],
              [
                "北交所排除 / 其他非目标",
                `${formatInt(coverage.excluded_bj)} / ${formatInt(coverage.outside_scope)}`,
              ],
              ["当日资格未知", formatInt(coverage.unknown_eligibility)],
              [
                "ST 已知排除 / ST 未知",
                `${formatInt(coverage.excluded_st)} / ${formatInt(coverage.unknown_st)}`,
              ],
              ["停牌或无涨跌幅不适用", formatInt(coverage.not_applicable)],
              [
                "缺 RAW 或限价 / 限价未知",
                `${formatInt(coverage.missing_raw_or_limit)} / ${formatInt(coverage.unknown_limit)}`,
              ],
              ["已评估", formatInt(coverage.assessable)],
              ["确认非涨停", formatInt(coverage.close_not_limit_up)],
              ["触板未封", formatInt(coverage.touched_not_closed)],
              [
                "名录外独立确证",
                coverage.confirmed_outside_roster == null
                  ? "未知（名录不可枚举）"
                  : formatInt(coverage.confirmed_outside_roster),
              ],
              ["确认涨停合计", formatInt(coverage.confirmed_total)],
              ...result.boards.map((item) => [
                BOARDS[item.board],
                `涨停 ${formatInt(item.close_limit_up)} · 可评估 ${formatInt(item.assessable)} · 板别范围 ${formatInt(item.target_board)} · ST排除 ${formatInt(item.excluded_st)} · ST未知 ${formatInt(item.unknown_st)} · 缺RAW/限价 ${formatInt(item.missing_raw_or_limit)} · 限价未知 ${formatInt(item.unknown_limit)}`,
              ]),
            ],
          }),
        );
      }
      renderDataTable(samples, {
        columns: [
          {
            key: "source_symbol",
            label: "证券",
            render: (row) =>
              row.display_name
                ? `${row.source_symbol} · ${row.display_name}`
                : row.source_symbol,
          },
          {
            key: "board_at_t0",
            label: "板别",
            render: (row) => BOARDS[row.board_at_t0],
          },
          { key: "raw_limit_price", label: "涨停价（元）", numeric: true },
          { key: "raw_t0_close", label: "收盘价（元）", numeric: true },
          {
            key: "raw_volume",
            label: "成交量（股）",
            render: (row) => formatInt(row.raw_volume),
          },
          {
            key: "raw_amount",
            label: "成交额（元）",
            render: (row) => formatInt(row.raw_amount),
          },
          {
            key: "raw_turn",
            label: "换手率",
            render: (row) => formatPercent(row.raw_turn),
          },
          { key: "t0_streak_exact", label: "确切连板", numeric: true },
          { key: "t0_streak_lower_bound", label: "连板下界", numeric: true },
          {
            key: "t0_one_word",
            label: "一字涨停",
            render: (row) => statusLabel(row.t0_one_word),
          },
          {
            key: "birth_platform_breakout",
            label: "出生形态",
            render(row) {
              const label = document.createElement("span");
              const tags = [
                row.birth_platform_breakout && "平台突破",
                row.birth_trend_acceleration && "趋势中加速",
                row.birth_d2_scenario,
                row.birth_board_resonance && "板块共振",
              ].filter(Boolean);
              label.textContent = tags.join("、") || "暂无已证标签";
              label.title = "复盘出生标签，点击样本查看独立证据";
              return label;
            },
          },
          {
            key: "t0_evidence_quality",
            label: "证据质量",
            render: (row) => statusLabel(row.t0_evidence_quality),
          },
          {
            key: "review_status",
            label: "催化处置",
            render(row) {
              const label = document.createElement("span");
              label.textContent = statusLabel(row.review_status);
              if (row.review_summary)
                label.title = `${row.review_date} · ${row.review_summary}`;
              return label;
            },
          },
        ],
        rows: result.items,
        total: result.total,
        offset,
        limit: PAGE_SIZE,
        getRowKey: (item) => String(item.limit_event_id),
        emptyState: {
          kind: "empty",
          title:
            result.status === "COMPLETE"
              ? "选定范围确认零只涨停"
              : "暂无已确认样本",
          detail:
            result.status === "NOT_COMPUTED" ? "当日专题覆盖尚未生产" : "",
        },
        onPageChange: load,
        onRowClick: (item) =>
          loadEvent(item.limit_event_id, {
            as_of: result.target_session,
            research_date: result.research_date,
            view: "RETROSPECTIVE",
          }),
      });
    } catch (error) {
      if (signal.aborted) return;
      samples.replaceChildren(
        createStatusView({
          kind: "error",
          title: "涨停专题读取失败",
          detail: error.message,
          actionLabel: "重试",
          onAction: () => load(offset),
        }),
      );
    }
  }

  async function loadEvent(eventId, historyParams = null) {
    detailRequest?.abort();
    detailChart?.destroy();
    detailChart = null;
    detailRequest = new AbortController();
    const { signal } = detailRequest;
    details.replaceChildren(createStatusView({ kind: "loading" }));
    try {
      const result = await requestRead("/api/product/limit-up/event", {
        params: {
          limit_event_id: eventId,
          as_of: historyParams?.as_of ?? appState.tradeDate,
          ...(historyParams && {
            view: historyParams.view,
            research_date: historyParams.research_date ?? historyParams.as_of,
          }),
        },
        cache: false,
        signal,
      });
      if (signal.aborted) return;
      const event = result.event;
      if (!event) {
        details.replaceChildren(
          createStatusView({
            kind: "empty",
            title:
              result.status === "HISTORY_UNAVAILABLE"
                ? "该样本的当时版本已无法还原"
                : "暂无该T0样本",
          }),
        );
        return;
      }
      if (result.status === "WITHDRAWN") {
        details.replaceChildren(
          createEvidenceBlock({
            summary: `${event.source_symbol} · T0 ${event.t0_session}`,
            open: true,
            rows: [
              ["样本状态", statusLabel(result.status)],
              ["首次登记", event.first_recorded_at],
              ["撤回时钟", event.evidence_changed_at],
            ],
          }),
        );
        return;
      }
      const openStock = document.createElement("button");
      openStock.type = "button";
      openStock.className = "btn btn-sm btn-primary";
      openStock.textContent = "打开个股研究";
      openStock.onclick = () =>
        navigateToStock(event.source_symbol, {
          from: "limit-up",
          t0Date: event.t0_session,
          tradeDate: result.as_of,
        });
      const currentView = historyParams?.view || "RETROSPECTIVE";
      const detailViewSelect = document.createElement("select");
      detailViewSelect.className = "select-sm";
      detailViewSelect.setAttribute("aria-label", "样本详情研究视角");
      detailViewSelect.add(new Option("当前复盘", "RETROSPECTIVE"));
      detailViewSelect.add(new Option("截至观察日已保存", "AS_SAVED"));
      detailViewSelect.value = currentView;
      detailViewSelect.onchange = () =>
        loadEvent(eventId, {
          as_of: result.as_of,
          research_date: historyParams?.research_date ?? result.as_of,
          view: detailViewSelect.value,
        });
      const detailToolbar = document.createElement("div");
      detailToolbar.className = "panel";
      const detailToolbarHead = document.createElement("div");
      detailToolbarHead.className = "panel-header";
      const detailToolbarTitle = document.createElement("h3");
      detailToolbarTitle.className = "panel-title";
      detailToolbarTitle.textContent = `${event.source_symbol} · T0 ${event.t0_session} 样本详情`;
      const detailToolbarTools = document.createElement("div");
      detailToolbarTools.className = "panel-tools";
      detailToolbarTools.append(
        createField("研究视角", detailViewSelect),
        openStock,
      );
      detailToolbarHead.append(detailToolbarTitle, detailToolbarTools);
      const chartHost = document.createElement("div");
      chartHost.className = "stock-chart-canvas-host";
      const chartBody = document.createElement("div");
      chartBody.className = "panel-body limit-up-chart-panel";
      chartBody.append(chartHost);
      detailToolbar.append(detailToolbarHead, chartBody);

      details.replaceChildren(
        detailToolbar,
        createEvidenceBlock({
          summary: `${event.source_symbol} · T0 ${event.t0_session}`,
          open: true,
          rows: [
            ["涨停价（RAW3元）", event.raw_limit_price],
            ["出生收盘价（RAW3元）", event.raw_t0_close],
            ["成交量（股）", formatInt(event.raw_volume)],
            ["成交额（元）", formatInt(event.raw_amount)],
            ["成交额 / 前20个实际成交日均额", event.t0_amount_ratio20],
            ["成交额比质量", statusLabel(event.t0_amount_ratio20_quality)],
            ["换手率", formatPercent(event.raw_turn)],
            ["证据质量", statusLabel(event.t0_evidence_quality)],
            ["实际记录时钟", event.first_recorded_at],
            ["身份状态", statusLabel(event.identity_quality)],
            ["T0 前5会话收益", formatPercent(event.pre_ret5)],
            ["T0 前10会话收益", formatPercent(event.pre_ret10)],
            ["T0 前20会话收益", formatPercent(event.pre_ret20)],
            ["T0 前30会话收益", formatPercent(event.pre_ret30)],
            [
              "前复权画像窗口",
              [event.profile_window_start, event.profile_window_end]
                .filter(Boolean)
                .join(" 至 "),
            ],
            ["T0 前20会话价格位置", formatPercent(event.pre_position20)],
            ["价格位置质量", statusLabel(event.pre_position20_quality)],
            ["T0 前20会话最高收盘价（前复权元）", event.pre_highest_close20],
            ["原系统发现交易日", event.early_discovery_session],
            ["距 T0 的会话数", event.early_discovery_age],
            ["原系统发现证据", statusLabel(event.early_discovery_quality)],
          ],
        }),
      );
      detailChart = new StockPriceChart(chartHost, {
        showMA: { ma5: false, ma10: false, ma20: false, ma60: false },
      });
      const coordinate = result.price_coordinate;
      detailChart.setSeries(
        adaptDailyTimeline(
          {
            price_coordinate: coordinate,
            points: result.candles.map((row) => ({
              session_date: row.session_date,
              qfq_bar_status: row.status || "TARGET_PRESENT",
              qfq_ohlc: {
                open: row.qfq_open,
                high: row.qfq_high,
                low: row.qfq_low,
                close: row.qfq_close,
              },
            })),
          },
          coordinate,
        ),
      );
      const chartEvents = [
        { time: event.t0_session, label: "T0", kind: "event" },
      ];
      for (const row of result.observations || []) {
        const kinds = [
          ...(row.event_change_kinds || []),
          ...(row.shared_change_kinds || []),
        ];
        if (kinds.includes("RESTART_CANDIDATE")) {
          chartEvents.push({
            time: row.trade_date,
            label: "二次启动",
            kind: "event",
          });
        } else if (kinds.includes("RE_LIMIT")) {
          chartEvents.push({
            time: row.trade_date,
            label: "再涨停",
            kind: "event",
          });
        } else if (kinds.includes("PULLBACK")) {
          chartEvents.push({
            time: row.trade_date,
            label: "回踩",
            kind: "event",
          });
        } else if (kinds.includes("RECOVERY")) {
          chartEvents.push({
            time: row.trade_date,
            label: "恢复",
            kind: "event",
          });
        }
      }
      detailChart.setOverlays({
        zones: [],
        lines: [],
        events: chartEvents,
      });
      details.append(
        createEvidenceBlock({
          summary: "催化归因",
          rows: [
            [
              "处置状态",
              statusLabel(result.assessment?.review_status || "NOT_SELECTED"),
            ],
            [
              "归因等级",
              statusLabel(result.assessment?.attribution_grade || "UNKNOWN"),
            ],
            [
              "资料公开时序",
              temporalLabel(result.assessment?.temporal_relation),
            ],
            [
              "系统发现时序",
              temporalLabel(result.assessment?.discovery_relation),
            ],
            ["研究截止", result.assessment?.analysis_cutoff],
            ["已保存判断", result.assessment?.summary],
            ["竞争解释", result.assessment?.counterpoints],
            ["归因行情锚", result.assessment?.market_session],
            ["下一验证时钟", result.assessment?.next_check_at],
            ["下一验证会话", result.assessment?.next_check_session],
            ["下一验证条件", result.assessment?.next_check_condition],
          ],
        }),
      );
      if (result.company_review) {
        const review = result.company_review;
        details.append(
          createEvidenceBlock({
            summary: "共享公司研究",
            rows: [
              ["实际研究日", review.research_date],
              ["行情锚", review.market_session],
              ["处置状态", statusLabel(review.review_status)],
              ["业务与基本面解释", review.summary],
              [
                "风险与反证（按独立证据）",
                review.risk_summary || "暂无已保存的风险核查结论",
              ],
            ],
          }),
        );
        appendHypotheses(details, review.hypotheses, review.hypothesis_sources);
      }
      details.append(
        createEvidenceBlock({
          summary: "出生形态（当前复盘）",
          rows: birthLabelRows(result.event),
        }),
      );
      const pre = result.pre_t0_inputs;
      if (pre?.industry_support) {
        const industry = pre.industry_support;
        details.append(
          createEvidenceBlock({
            summary: "涨停前行业与排除自身支持",
            rows: [
              ["观察会话", pre.trade_date],
              ["主行业", industry.primary_industry_id],
              ["排除自身后的支持行业", industry.algorithm_support_board_id],
              [
                "支持判定",
                statusLabel(industry.support_status || industry.status),
              ],
              ["缺证原因", industry.reason],
            ],
          }),
        );
      }
      const financial = result.t0_fundamental;
      if (financial) {
        details.append(
          createEvidenceBlock({
            summary: "T0 收盘前可得的基本面",
            rows: [
              ["可用截止", financial.cutoff],
              ["历史限制", financial.historical_limitation],
              ...[
                ["滚动市盈率", "pe_ttm"],
                ["市净率", "pb_mrq"],
                ["滚动市销率", "ps_ttm"],
                ["现金净增加额市现率", "pcf_ncf_ttm"],
              ].map(([label, metric]) => [
                `${label}（倍）`,
                financial.valuation.current?.[metric],
              ]),
              ...Object.entries(financial.reports).map(([family, reports]) => [
                FINANCIAL_FAMILY_LABELS[family],
                reports.length
                  ? `${reports[0].report_end} · ${statusLabel(reports[0].quality)}`
                  : "缺少当时可得报告",
              ]),
            ],
          }),
        );
        for (const item of financial.changes || []) {
          details.append(createEvidenceBlock(financialChangeEvidence(item)));
        }
      }
      if (pre?.facts) {
        details.append(
          createEvidenceBlock({
            summary: "涨停前一官方会话的已存画像",
            rows: [
              ["画像会话", pre.trade_date],
              ["时态", statusLabel(pre.quality)],
              [
                "MA20（前复权）",
                pre.facts.ma20 ?? statusLabel(pre.facts.ma20_quality),
              ],
              [
                "ATR20（前复权）",
                pre.facts.atr20 ?? statusLabel(pre.facts.atr20_quality),
              ],
              [
                "既有最高价参考",
                pre.facts.prior_high20 ??
                  statusLabel(pre.facts.prior_high20_quality),
              ],
              ["趋势", statusLabel(pre.facts.trend)],
              ["延伸", statusLabel(pre.facts.extension)],
              ["RPS5", pre.facts.rps5 ?? statusLabel(pre.facts.rps5_quality)],
              [
                "RPS20",
                pre.facts.rps20 ?? statusLabel(pre.facts.rps20_quality),
              ],
              [
                "风险等级",
                statusLabel(pre.facts.risk_level || pre.facts.risk_quality),
              ],
              [
                "已证风险",
                pre.facts.confirmed_reasons
                  ?.map((reason) => statusLabel(reason))
                  .join("、"),
              ],
            ],
          }),
        );
      }
      appendHypotheses(details, result.assessment?.hypotheses, result.evidence);
      for (const evidence of result.evidence) {
        const block = createEvidenceBlock({
          summary: evidence.event_title || evidence.title,
          rows: [
            ["证据角色", statusLabel(evidence.role)],
            ["引用事实", evidence.supports_fact],
            [
              "事实公开",
              evidence.event_published_at || evidence.event_published_date,
            ],
            ["原文公开", evidence.published_at || evidence.published_date],
            ["事实首次发现", evidence.event_first_seen_at],
            ["原文首次发现", evidence.first_seen_at],
            ["原文实际取得", evidence.retrieved_at || "未知"],
            ["原文核查", statusLabel(evidence.access_status)],
          ],
        });
        sourceLink(block, evidence);
        details.append(block);
      }
      if (result.observations.length) {
        details.append(
          createEvidenceBlock({
            summary: "每日观察",
            rows: result.observations.map((row) => [
              row.trade_date,
              [
                `T+${row.age}`,
                statusLabel(row.identity_state),
                `单日 ${
                  row.day_return == null
                    ? statusLabel(row.day_return_quality || "UNKNOWN")
                    : formatPercent(row.day_return)
                }`,
                `该 T0 累计 ${
                  row.return_since_t0 == null
                    ? statusLabel(row.return_since_t0_quality)
                    : formatPercent(row.return_since_t0)
                }`,
                ...(row.event_change_kinds || []).map(
                  (kind) => CHANGES[kind] || statusLabel(kind),
                ),
                ...(row.shared_change_kinds || []).map(
                  (kind) => `股票观察 ${CHANGES[kind] || statusLabel(kind)}`,
                ),
              ].join(" · "),
            ]),
          }),
          ...result.observations
            .filter((row) => row.daily_context)
            .map((row) =>
              createEvidenceBlock({
                summary: `${row.trade_date} 画像与风险`,
                rows: [
                  ...dailyContextRows(row.daily_context),
                  ["行业变化", boardCoverageLabel(row.industry_changed)],
                  ["概念变化", boardCoverageLabel(row.concept_changed)],
                  ["行业独立支持", looLabel(row.board_context?.loo.INDUSTRY)],
                  ["概念独立支持", looLabel(row.board_context?.loo.CONCEPT)],
                  ...(row.board_context?.changes || []).map((change) => [
                    change.board_id,
                    [change.native_direction, change.rotation_state]
                      .filter(Boolean)
                      .join(" · "),
                  ]),
                ],
              }),
            ),
        );
      }
      const restartProofs = result.observations.filter(
        (row) => row.restart_anchor_id != null,
      );
      if (restartProofs.length) {
        details.append(
          createEvidenceBlock({
            summary: "该 T0 的二次启动证据",
            rows: restartProofs.map((row) => [
              row.trade_date,
              `同锚回踩 ${row.restart_pullback_session} · D1 锚 ${row.restart_anchor_id}`,
            ]),
          }),
        );
      }
      for (const row of result.outcomes) {
        const outcomeStatusLabel =
          {
            EVALUATED: "已评价",
            PARTIAL_PENDING_REFRESH: "部分指标待刷新（其余有效值已保留）",
            INVALIDATED_PENDING_REFRESH: "整行已失效待刷新（旧值已隐藏）",
            NOT_DUE: "未到期",
            HISTORY_UNAVAILABLE: "历史已替换不可还原",
            NOT_COMPUTED: "已到期缺行（未计算）",
          }[row.status] || statusLabel(row.status || "UNKNOWN");
        const metricValOrPending = (metricKey, formatted) =>
          row.metric_statuses?.[metricKey] === "PENDING_REFRESH"
            ? "待刷新"
            : formatted;
        details.append(
          createEvidenceBlock({
            summary: `T+${row.horizon} · ${row.due_session || "到期日未覆盖"} · ${outcomeStatusLabel}`,
            rows: [
              ["期限状态", outcomeStatusLabel],
              [
                "路径说明",
                row.path_note || "涨停收盘市场路径，不是可成交策略收益",
              ],
              ...(row.pending_metrics?.length
                ? [["待刷新指标", row.pending_metrics.join("、")]]
                : []),
              [
                "端点类型",
                ENDPOINT_LABELS[row.endpoint_kind] || outcomeStatusLabel,
              ],
              [
                "端点状态",
                row.metric_statuses?.end_return === "PENDING_REFRESH"
                  ? "待刷新"
                  : statusLabel(row.endpoint_quality || row.status),
              ],
              [
                "端点收益",
                metricValOrPending("end_return", formatPercent(row.end_return)),
              ],
              ...(row.quote_age_sessions != null
                ? [
                    [
                      "距最近实际收盘的会话数",
                      formatInt(row.quote_age_sessions),
                    ],
                  ]
                : []),
              [
                "最大有利波动",
                metricValOrPending("mfe", formatPercent(row.mfe)),
              ],
              ["最大有利波动质量", statusLabel(row.mfe_quality)],
              [
                "最大不利波动",
                metricValOrPending("mae", formatPercent(row.mae)),
              ],
              ["最大不利波动质量", statusLabel(row.mae_quality)],
              [
                "最大回撤（正幅度）",
                metricValOrPending("mdd", formatPercent(row.mdd)),
              ],
              ["最大回撤质量", statusLabel(row.mdd_quality)],
              [
                "首次达峰日龄",
                metricValOrPending("peak_age", formatInt(row.peak_age)),
              ],
              ["达峰质量", statusLabel(row.peak_age_quality)],
              ["市场参照指数", row.market_benchmark_symbol],
              [
                "市场收益",
                row.market_quality === "NOT_COMPUTED"
                  ? "待刷新"
                  : formatPercent(row.market_return),
              ],
              [
                "市场超额",
                metricValOrPending(
                  "market_excess",
                  formatPercent(row.market_excess),
                ),
              ],
              ["市场基准质量", statusLabel(row.market_quality)],
              ["固定行业参照", row.sector_benchmark_ref],
              [
                "行业收益",
                row.sector_quality === "NOT_COMPUTED"
                  ? "待刷新"
                  : formatPercent(row.sector_return),
              ],
              [
                "行业超额",
                metricValOrPending(
                  "sector_excess",
                  formatPercent(row.sector_excess),
                ),
              ],
              ["行业基准质量", statusLabel(row.sector_quality)],
              [
                "再次涨停",
                row.relimit_quality === "NOT_COMPUTED"
                  ? "待刷新"
                  : statusLabel(row.ever_relimit),
              ],
              [
                "再次涨停精确次数",
                metricValOrPending(
                  "relimit_count",
                  formatInt(row.relimit_count),
                ),
              ],
              [
                "再次涨停次数下界",
                row.relimit_quality === "NOT_COMPUTED"
                  ? "待刷新"
                  : formatInt(row.relimit_count_lower_bound),
              ],
              ["再次涨停质量", statusLabel(row.relimit_quality)],
              ...[
                ["端点原因", "endpoint"],
                ["达峰缺证原因", "peak_age"],
                ["市场比较限制", "market"],
                ["行业比较限制", "sector"],
              ]
                .filter(([, key]) => row.metric_issues?.[key])
                .map(([label, key]) => [
                  label,
                  statusLabel(row.metric_issues[key]),
                ]),
            ],
          }),
        );
      }
    } catch (error) {
      if (!signal.aborted)
        details.replaceChildren(
          createStatusView({
            kind: "error",
            title: "T0 详情读取失败",
            detail: error.message,
            actionLabel: "重试",
            onAction: () => loadEvent(eventId, historyParams),
          }),
        );
    }
  }

  function renderClusters(result, offset) {
    const initialBoard = pendingCommonalityBoard;
    pendingCommonalityBoard = null;

    const commonalitySection = document.createElement("div");
    commonalitySection.className = "limit-up-stack";
    summary.append(commonalitySection);
    renderCommonalityWorkspace(commonalitySection, {
      targetSession: result.target_session,
      researchDate: result.research_date,
      signal: controller?.signal,
      initialBoard,
      onOpenEvent: (eventId, ctx) => loadEvent(eventId, ctx),
      onOpenHistoryForBoard: (boardRow) => {
        historyBoardFilter = {
          board_kind: boardRow.board_kind,
          board_native_id: boardRow.board_native_id,
          board_name: boardRow.board_name || boardRow.board_native_id,
        };
        tabs.setActive("history");
      },
      onOpenTrackingForBoard: (boardRow) => {
        showUnresolved = false;
        trackingBoardFilter = {
          board_kind: boardRow.board_kind,
          board_native_id: boardRow.board_native_id,
          board_name: boardRow.board_name || boardRow.board_native_id,
        };
        tabs.setActive("tracking");
      },
      onOpenChangesForBoard: (boardRow) => {
        showUnresolved = false;
        trackingBoardFilter = {
          board_kind: boardRow.board_kind,
          board_native_id: boardRow.board_native_id,
          board_name: boardRow.board_name || boardRow.board_native_id,
        };
        tabs.setActive("changes");
      },
      onOpenTrackingForTheme: (themeRow) => {
        showUnresolved = false;
        trackingThemeFilter = {
          theme_id: themeRow.theme_id,
          name: themeRow.name || `#${themeRow.theme_id}`,
        };
        trackingThemeScope = "VERIFIED_INDUSTRY";
        tabs.setActive("tracking");
      },
      onOpenHistoryForTheme: (themeRow) => {
        historyThemeFilter = {
          theme_id: themeRow.theme_id,
          name: themeRow.name || `#${themeRow.theme_id}`,
        };
        tabs.setActive("history");
      },
    });

    summary.append(
      createEvidenceBlock({
        summary:
          "已查证事件证据聚类（/clusters 原有功能保留，与上方确定性市场共性分区独立）",
        open: Boolean(themeId || (result.items && result.items.length > 0)),
        rows: [
          ["交易日", result.target_session],
          ["截至研究自然日", result.research_date],
          ["归因覆盖", statusLabel(result.status)],
          ["确认T0", formatInt(result.confirmed_t0_count)],
          [
            "全量未核证T0（不等于必须研究）",
            formatInt(result.unverified_t0_count),
          ],
          ["AI 入选待查T0", formatInt(result.pending_t0_count)],
          [
            "深研范围说明",
            "仅在单日预算硬上限内择重点深研，未入选不等于数据缺失，全量涨停与量化期限完整保留。",
          ],
        ],
      }),
    );
    renderDataTable(samples, {
      columns: [
        { key: "title", label: "关联事件" },
        { key: "samples", label: "关联T0数", numeric: true },
        { key: "reviewed_samples", label: "已处置T0数", numeric: true },
        { key: "stocks", label: "独立证券数", numeric: true },
        {
          key: "role",
          label: "证据角色",
          render: (row) => statusLabel(row.role),
        },
        { key: "evidence_count", label: "证据数", numeric: true },
        {
          key: "verification_status",
          label: "核证状态",
          render: (row) => statusLabel(row.verification_status),
        },
      ],
      rows: result.items,
      total: result.total,
      offset,
      limit: PAGE_SIZE,
      emptyState: { kind: "empty", title: "当前没有可读的涨停催化关联" },
      onPageChange: load,
      onRowClick: (row) => loadClusterSamples(result, row),
    });
  }

  async function loadClusterSamples(scope, cluster, offset = 0) {
    detailRequest?.abort();
    detailChart?.destroy();
    detailChart = null;
    detailRequest = new AbortController();
    const { signal } = detailRequest;
    details.replaceChildren(createStatusView({ kind: "loading" }));
    const context = {
      as_of: scope.target_session,
      research_date: scope.research_date,
      view: "RETROSPECTIVE",
    };
    try {
      const result = await requestRead("/api/product/limit-up/clusters", {
        params: {
          target_session: scope.target_session,
          research_date: scope.research_date,
          theme_id: themeId,
          event_id: cluster.catalyst_event_id,
          role: cluster.role,
          offset,
          limit: PAGE_SIZE,
        },
        cache: false,
        signal,
      });
      if (signal.aborted) return;
      details.replaceChildren(
        createEvidenceBlock({
          summary: cluster.title,
          open: true,
          rows: [
            ["来源域", cluster.source_domain],
            ["证据角色", statusLabel(cluster.role)],
            ["核证状态", statusLabel(cluster.verification_status)],
          ],
        }),
      );
      if (cluster.themes?.length) {
        const themeBar = document.createElement("div");
        themeBar.className = "panel-tools";
        for (const theme of cluster.themes) {
          const button = document.createElement("button");
          button.type = "button";
          button.className = "btn btn-sm";
          button.textContent = `关联主题：${theme.name}`;
          button.onclick = () =>
            navigateTo("catalysts", {
              themeId: theme.theme_id,
              tradeDate: scope.target_session,
              researchDate: scope.research_date,
            });
          themeBar.append(button);
        }
        details.append(themeBar);
      }
      const host = document.createElement("div");
      host.className = "panel";
      details.append(host);
      renderDataTable(host, {
        columns: [
          { key: "source_symbol", label: "证券" },
          { key: "t0_session", label: "出生交易日" },
          {
            key: "disposition_valid",
            label: "研究处置",
            render: (row) => (row.disposition_valid ? "已处置" : "待核"),
          },
          {
            key: "evidence",
            label: "归因引用",
            render(row) {
              const links = document.createElement("div");
              links.className = "limit-up-links";
              for (const evidence of row.evidence) {
                const url = new URL(evidence.url);
                if (!["http:", "https:"].includes(url.protocol)) continue;
                const link = document.createElement("a");
                link.className = "link-btn";
                link.href = url.href;
                link.target = "_blank";
                link.rel = "noopener noreferrer";
                link.textContent = evidence.title;
                link.onclick = (event) => event.stopPropagation();
                links.append(link);
              }
              return links;
            },
          },
        ],
        rows: result.items,
        total: result.total,
        offset,
        limit: PAGE_SIZE,
        onPageChange: (next) => loadClusterSamples(scope, cluster, next),
        onRowClick: (row) => loadEvent(row.limit_event_id, context),
        emptyState: { kind: "empty", title: "该证据角色下暂无可读样本" },
      });
    } catch (error) {
      if (!signal.aborted)
        details.replaceChildren(
          createStatusView({
            kind: "error",
            title: "聚类样本读取失败",
            detail: error.message,
            actionLabel: "重试",
            onAction: () => loadClusterSamples(scope, cluster, offset),
          }),
        );
    }
  }

  function renderHistory(result, params) {
    const comparison = result.scope_comparison;
    const historyBody = document.createElement("div");
    historyBody.className = "panel-body limit-up-stack";
    if (historyBoardFilter || historyThemeFilter) {
      const filterNotice = document.createElement("div");
      filterNotice.className = "panel-tools";
      if (historyBoardFilter) {
        const badge = document.createElement("span");
        badge.className = "text-muted";
        badge.textContent = `当前板块筛选：${historyBoardFilter.board_kind} · ${historyBoardFilter.board_name}`;
        const clearBtn = document.createElement("button");
        clearBtn.type = "button";
        clearBtn.className = "btn btn-sm";
        clearBtn.textContent = "清除板块筛选";
        clearBtn.onclick = () => {
          historyBoardFilter = null;
          load(0);
        };
        filterNotice.append(badge, clearBtn);
      }
      if (historyThemeFilter) {
        const tBadge = document.createElement("span");
        tBadge.className = "text-muted";
        tBadge.textContent = `当前产业主题筛选（已证正向）：${historyThemeFilter.name}`;
        const clearTBtn = document.createElement("button");
        clearTBtn.type = "button";
        clearTBtn.className = "btn btn-sm";
        clearTBtn.textContent = "清除主题筛选";
        clearTBtn.onclick = () => {
          historyThemeFilter = null;
          load(0);
        };
        filterNotice.append(tBadge, clearTBtn);
      }
      historyBody.append(filterNotice);
    }
    const priorComp = comparison?.prior_signal_comparison;
    if (priorComp) {
      historyBody.append(
        createEvidenceBlock({
          summary: `前置 FOCUS_FORMAL / D1 信号双分母对照（${statusLabel(priorComp.status)}）`,
          open: true,
          rows: [
            ...(priorComp.signal_definition
              ? [["规则口径", priorComp.signal_definition]]
              : []),
            ["双分母说明", priorComp.denominator_note || "—"],
            ...(priorComp.board_filter_pit_note
              ? [["板块筛选质量", priorComp.board_filter_pit_note]]
              : []),
            [
              "有效评价会话（含双模块完整）",
              `${formatInt(priorComp.evaluated_sessions)}${priorComp.window_sessions ? ` / ${formatInt(priorComp.window_sessions)}` : ""}${priorComp.both_modules_complete_sessions != null ? `（双模块完整 ${formatInt(priorComp.both_modules_complete_sessions)} 日）` : ""}`,
            ],
            [
              "前置信号总体（可评估 / 次日涨停 / 非涨停对照 / 涨停发生率）",
              priorComp.prior_signal_assessable_total == null
                ? `未计算（${priorComp.reason || "缺合法输入"}）`
                : `${formatInt(priorComp.prior_signal_assessable_total)} / ${formatInt(priorComp.prior_signal_limit_up_count)} / ${formatInt(priorComp.prior_signal_non_limit_up_count)} / ${priorComp.prior_signal_limit_up_rate == null ? "NA" : formatPercent(priorComp.prior_signal_limit_up_rate)}`,
            ],
            [
              "同期已证无前置信号对照（可评估 / 次日涨停 / 涨停发生率）",
              priorComp.non_signal_assessable_total == null
                ? "未计算"
                : `${formatInt(priorComp.non_signal_assessable_total)} / ${formatInt(priorComp.non_signal_limit_up_count)} / ${priorComp.non_signal_limit_up_rate == null ? "NA" : formatPercent(priorComp.non_signal_limit_up_rate)}`,
            ],
            ...(priorComp.unknown_signal_assessable_total != null
              ? [
                  [
                    "前置信号未知单列（可评估 / 其中次日涨停；不归入无信号对照）",
                    `${formatInt(priorComp.unknown_signal_assessable_total)} / ${formatInt(priorComp.unknown_signal_limit_up_count)}`,
                  ],
                ]
              : []),
            [
              "未涨停对照路径结局",
              "未计算（全市场未涨停个股无同域 30 日结局表，不生成伪收益）",
            ],
          ],
        }),
      );
    }
    historyBody.append(
      createEvidenceBlock({
        summary: `T+${result.horizon} · 描述性历史收益`,
        open: true,
        rows: [
          ["市场结果观察日 as_of", result.as_of],
          [
            "研究证据截止日 / 时钟模式",
            `${result.effective_research_date || result.as_of} · ${result.evidence_clock_mode || "—"}`,
          ],
          ["分组口径质量", result.group_quality || "—"],
          ["覆盖状态", statusLabel(result.status)],
          [
            "研究视角",
            result.view === "AS_SAVED" ? "截至观察日已保存" : "当前复盘",
          ],
          [
            "历史限制",
            result.saved_before
              ? "仅显示仍可读的已保存结果，后续替换的旧值无法还原"
              : result.path_note || "采用当前有效的后验事实（NON_PIT）",
          ],
          [
            "统计口径",
            statUnit.value === "COMPANY"
              ? "去重已证公司等权（先按 (symbol, listing_start) 求有效事件均值，再对公司等权；未知上市段单列不入分母）"
              : "独立 T0 事件统计（同时提供去重已证公司等权切换与 T0 日等权均值）",
          ],
          [
            "对照范围说明",
            comparison.control_scope_note ||
              "来源名录范围的描述性计数，未进行样本匹配",
          ],
          [
            "全市场完整覆盖 / 已评价 / 应覆盖会话（背景）",
            `${formatInt(comparison.complete_sessions)} / ${formatInt(comparison.evaluated_sessions)} / ${formatInt(comparison.expected_sessions)}`,
          ],
          ...(comparison.scope_coverage?.board_filter
            ? [
                [
                  "选定板块绑定 / 目录命中 / 可评估完整 / 请求窗口",
                  `${comparison.scope_coverage.board_filter.binding_status} · 绑定 ${formatInt(comparison.scope_coverage.board_filter.bound_sessions)} / 目录 ${formatInt(comparison.scope_coverage.board_filter.catalog_found_sessions)} / 可评估完整 ${formatInt(comparison.scope_coverage.board_filter.evaluable_complete_sessions)} / 窗口 ${formatInt(comparison.scope_coverage.requested_window_sessions)}`,
                ],
                [
                  "选定板块覆盖说明",
                  comparison.scope_coverage.board_filter.pit_note,
                ],
              ]
            : []),
          ...(comparison.scope_coverage?.theme_filter
            ? [
                [
                  "选定产业主题范围说明",
                  comparison.scope_coverage.theme_filter.note,
                ],
              ]
            : []),
          ...(result.saved_before
            ? [
                [
                  "历史值不可还原会话",
                  formatInt(comparison.history_unavailable_sessions),
                ],
              ]
            : []),
          [
            "全市场可枚举名录会话（背景）",
            formatInt(comparison.sessions_with_roster_counts),
          ],
          [
            "全市场名录内可评估证券日（背景）",
            formatInt(comparison.assessable_stock_days),
          ],
          [
            "全市场名录内确认未涨停证券日（背景）",
            formatInt(comparison.confirmed_non_limit_stock_days),
          ],
          ["对照口径", "同域非涨停对照与全市场背景分列，未进行样本匹配"],
          [
            "同域非涨停 Cohort 证券日（对照）",
            formatInt(comparison.non_limit_cohort_candidates),
          ],
          [
            "同期非涨停 Cohort 实际收盘收益",
            comparison.non_limit_cohort_status === "NOT_APPLICABLE"
              ? "正式 Forward 无同期限结果"
              : `${formatPercent(comparison.non_limit_cohort_return_mean)} · 有效 ${formatInt(comparison.non_limit_cohort_return_n)}`,
          ],
          [
            "非涨停对照覆盖",
            comparison.non_limit_cohort_status === "NOT_APPLICABLE"
              ? "该期限不适用"
              : `${statusLabel(comparison.non_limit_cohort_status)} · 到期 ${comparison.non_limit_cohort_mature} · 缺端点 ${comparison.non_limit_cohort_mature_missing} · 未到期 ${comparison.non_limit_cohort_not_due} · 有效日 ${comparison.non_limit_cohort_return_sessions} · 覆盖日 ${comparison.non_limit_cohort_covered_sessions}`,
          ],
          [
            "同期正式 Cohort 样本证券日",
            formatInt(comparison.cohort_stock_days),
          ],
          [
            "同期正式 Cohort 证券 / 会话",
            `${formatInt(comparison.cohort_stocks)} / ${formatInt(comparison.cohort_sessions)}`,
          ],
          ...(result.group_by === "catalyst"
            ? [
                [
                  "归因时间口径",
                  result.view === "AS_SAVED"
                    ? "T0 收盘前已保存且证据可得"
                    : "截至观察日的后验归因",
                ],
              ]
            : []),
          ...(result.group_by === "structure"
            ? [["出生结构样本", "同一 T0 可进入多个结构组，各组独立下钻"]]
            : []),
          ...(result.group_by === "financial"
            ? [
                [
                  "利润分组口径",
                  result.view === "AS_SAVED"
                    ? "历史保存视角下的利润分组无法还原"
                    : "当前复盘按 T0 收盘可得的最新报告及上年同期净利润分组",
                ],
              ]
            : []),
          ...(result.group_by === "market"
            ? [
                [
                  "市场环境依据",
                  result.group_quality === "HISTORY_UNAVAILABLE"
                    ? "旧标签可能已被覆盖，历史保存视角无法还原"
                    : "当前已存正式市场宽度复合标签，后验分组（NON_PIT）",
                ],
              ]
            : []),
          ...(result.group_by === "risk"
            ? [
                [
                  "风险口径",
                  result.group_quality === "HISTORY_UNAVAILABLE"
                    ? "旧风险标签无法还原"
                    : "同一上市段 T0 前一官方会话的正式综合风险",
                ],
              ]
            : []),
        ],
      }),
    );
    const isCompanyMode = statUnit.value === "COMPANY";
    const groupLabelMap = {
      ALL: "全部样本",
      EXACT: "连板数确切",
      LOWER_BOUND_ONLY: "仅连板下界",
      UNKNOWN: "缺证",
      TRUE: "一字涨停",
      FALSE: "其他涨停",
      OBSERVED: "提前发现有实证",
      NO_HIT: "规则覆盖齐全且无提前命中",
      RETROSPECTIVE_MATCH: "后验匹配",
      NOT_COMPUTED: "未评价",
      GROUP_EXCESS_POSITIVE: "同组制度超额 > 0",
      GROUP_EXCESS_ZERO: "同组制度超额 = 0",
      GROUP_EXCESS_NEGATIVE: "同组制度超额 < 0",
      GROUP_METRICS_UNKNOWN: "同组聚集指标未知（缺绑定/缺分母/未部署0132）",
      MARKET_MULTI_STOCK_CLUSTER: "未定组多板块重叠（最大确认 >= 2）",
      MARKET_SINGLE_STOCK_IN_BOARD: "未定组单股板块（最大确认 = 1）",
      GROUP_NEW_PARTICIPATION: "同组已证新参与（前日同组成员且已证非涨停）",
      GROUP_CONTINUED_PARTICIPATION: "同组延续涨停（前日同组成员且确证涨停）",
      GROUP_MEMBER_ADDED: "板块成员变更（前日不在本板块）",
      GROUP_PRIOR_INELIGIBLE: "前日资格不适用（ST/停牌/无制度）",
      MARKET_NEW_PARTICIPATION: "市场层已证新涨停（前日已证非涨停）",
      MARKET_CONTINUED_PARTICIPATION: "市场层延续涨停（前日确证涨停）",
      MARKET_PRIOR_INELIGIBLE: "市场层前日资格不适用（ST/停牌/无制度）",
      T0_VERIFIED_POSITIVE: "T0 当日已公开且已核证正向产业关系",
      T0_VERIFIED_NEGATIVE: "T0 当日已公开且已核证负向产业关系",
      T0_UNVERIFIED_OR_NONE: "T0 当日无已证产业关系",
      POST_T0_RETRO_VERIFIED_POSITIVE: "T0 后核证正向产业关系（后验 NON_PIT）",
      RETRO_VERIFIED_NEGATIVE: "后验已核证负向产业关系（NON_PIT）",
      UNVERIFIED_OR_NONE: "无已证产业关系或待核",
      UNKNOWN_IDENTITY: "上市段未知",
      NO_POST_OBSERVATION: "无 T0 后观察记录",
      POST_RISK_WORSENED_OR_LIMIT_DOWN_NO_RESTART:
        "后发风险恶化/跌停且无二次启动（后发特征）",
      POST_OBSERVED_NO_RESTART_OR_RISK_WORSENED:
        "窗口成熟完整且无二次启动或风险恶化/跌停（后发特征）",
      POST_WINDOW_NOT_DUE_NO_EVENT_YET:
        "观察窗口未到期且暂未发生启动或风险恶化（未成熟）",
      POST_OBSERVATION_INCOMPLETE_OR_UNKNOWN:
        "后发观察缺日/身份断裂或风险/结构证据不足（未知）",
      ...FINANCIAL_CHANGE_LABELS,
      DEFENSIVE: "防御",
      EXPANSIVE: "扩张",
      IMPROVING: "改善",
      MIXED: "分化",
      LOW: "低风险",
      MEDIUM: "中风险",
      HIGH: "高风险",
      EXTREME: "极高风险",
    };
    for (const item of result.items) {
      const drilldown = document.createElement("button");
      drilldown.type = "button";
      drilldown.className = "btn btn-sm btn-primary";
      drilldown.textContent = `查看 ${item.samples} 条独立事件样本`;
      drilldown.onclick = () => loadHistorySamples(params, item.group_key);
      const cs = item.company_stats || {};
      const cm = cs.metrics || {};
      const groupBlock = createEvidenceBlock({
        summary:
          BOARDS[item.group_key] ||
          groupLabelMap[item.group_key] ||
          item.group_key,
        open: true,
        rows: [
          [
            "独立事件 / 已证公司 / 未知上市段事件 / T0日",
            `${item.samples} / ${item.stocks} / ${formatInt(item.unknown_identity_samples || 0)} / ${item.sessions}`,
          ],
          ["已到期 / 已计算", `${item.mature} / ${item.generated}`],
          ...(isCompanyMode
            ? [
                [
                  "去重公司等权收益均值 / 中位数",
                  `${formatPercent(cm.end_return?.mean)} / ${formatPercent(cm.end_return?.median)} · 有效公司 ${formatInt(cm.end_return?.n || 0)}`,
                ],
                [
                  "去重公司收益四分位区间",
                  `${formatPercent(cm.end_return?.p25)} 至 ${formatPercent(cm.end_return?.p75)}`,
                ],
                [
                  "去重公司市场超额 / 板块超额中位数",
                  `${formatPercent(cm.market_excess?.median)}（n=${formatInt(cm.market_excess?.n || 0)}） / ${formatPercent(cm.sector_excess?.median)}（n=${formatInt(cm.sector_excess?.n || 0)}）`,
                ],
                [
                  "去重公司 MFE / MAE / MDD 中位数",
                  `${formatPercent(cm.mfe?.median)} / ${formatPercent(cm.mae?.median)} / ${formatPercent(cm.mdd?.median)}`,
                ],
                [
                  "去重公司再次涨停均值",
                  `${formatPercent(cs.ever_relimit_mean)} · 有效公司 ${formatInt(cs.ever_relimit_n || 0)}`,
                ],
              ]
            : [
                ["实际收盘收益均值", formatPercent(item.end_return_mean)],
                ["实际收盘收益中位数", formatPercent(item.end_return_median)],
                [
                  "实际收盘收益四分位区间",
                  `${formatPercent(item.end_return_p25)} 至 ${formatPercent(item.end_return_p75)}`,
                ],
                [
                  "市场超额 / 板块超额中位数",
                  `${formatPercent(item.market_excess_median)} / ${formatPercent(item.sector_excess_median)}`,
                ],
                [
                  "MFE / MAE / MDD（正幅度）中位数",
                  `${formatPercent(item.mfe_median)} / ${formatPercent(item.mae_median)} / ${formatPercent(item.mdd_median)}`,
                ],
              ]),
          [
            "前20会话价格位置中位数",
            `${formatPercent(item.pre_position20_median)} · 有效 ${item.pre_position20_n}`,
          ],
          [
            "实证提前发现 / 后验匹配 / 未评价",
            `${item.early_observed} / ${item.early_retrospective} / ${item.early_uncomputed}`,
          ],
          [
            "实证提前发现率",
            `${formatPercent(item.early_discovery_rate)} · 可评估 ${item.early_evaluable} / ${item.samples}`,
          ],
          ["未计算 / 未到期", `${item.uncomputed} / ${item.not_due}`],
          [
            "T0日等权收益均值",
            `${formatPercent(item.equal_day_return_mean)} · 有效日 ${item.equal_day_return_n}`,
          ],
          ["正收益比例", formatPercent(item.positive_end_return_rate)],
          ["再次涨停比例", formatPercent(item.ever_relimit_rate)],
          [
            "再次涨停已知分母 / 未知",
            `${item.ever_relimit_true + item.ever_relimit_false} / ${item.ever_relimit_unknown}`,
          ],
          ["再次涨停精确次数样本", formatInt(item.relimit_count_n)],
          ["再次涨停精确次数均值", formatRatio(item.relimit_count_mean)],
          [
            "再次涨停下界均值与分母",
            `${formatRatio(item.relimit_lower_bound_mean)} · 有效 ${formatInt(item.relimit_lower_bound_n)}`,
          ],
          ["再次涨停待补算", formatInt(item.relimit_needs_refresh)],
          ["达峰日龄有效样本", formatInt(item.peak_age_n)],
          ["达峰日龄均值", formatRatio(item.peak_age_mean)],
          [
            "已证终值收益",
            `${formatPercent(item.terminal_return_mean)} · 有效 ${item.terminal_return_n}`,
          ],
          [
            "停牌估值收益",
            `${formatPercent(item.estimated_return_mean)} · 有效 ${item.estimated_return_n}`,
          ],
          ...[
            ["end_return", "端点收益"],
            ["mfe", "最大有利波动"],
            ["mae", "最大不利波动"],
            ["mdd", "最大收盘回撤"],
            ["market_excess", "市场超额收益"],
            ["sector_excess", "板块超额收益"],
            ["peak_age", "达峰日龄"],
            ["relimit_count", "再次涨停精确次数"],
            ["ever_relimit_value", "再次涨停判定"],
          ].map(([key, label]) => [
            label,
            (() => {
              const c = item.metric_coverage[key];
              return `到期 ${c.mature} · 已生成 ${c.generated} · 有效 ${c.n} · 缺证 ${c.unknown} · 待补 ${c.pending_refresh} · 缺行 ${c.missing} · 历史不可还原 ${c.history_unavailable} · 未到期 ${c.not_due}`;
            })(),
          ]),
        ],
      });
      const actionBar = document.createElement("div");
      actionBar.className = "evidence-actions";
      actionBar.append(drilldown);
      (groupBlock.querySelector(".evidence-content") || groupBlock).append(
        actionBar,
      );
      historyBody.append(groupBlock);
    }
    samples.replaceChildren(historyBody);
  }

  async function loadHistorySamples(params, sampleGroup, offset = 0) {
    detailRequest?.abort();
    detailChart?.destroy();
    detailChart = null;
    detailRequest = new AbortController();
    const { signal } = detailRequest;
    details.replaceChildren(createStatusView({ kind: "loading" }));
    try {
      const result = await requestRead("/api/product/limit-up/history", {
        params: {
          ...params,
          sample_group: sampleGroup,
          offset,
          limit: PAGE_SIZE,
        },
        cache: false,
        signal,
      });
      if (signal.aborted) return;
      const tablePanel = document.createElement("div");
      tablePanel.className = "panel";
      details.replaceChildren(tablePanel);
      renderDataTable(tablePanel, {
        columns: [
          { key: "source_symbol", label: "证券" },
          { key: "t0_session", label: "T0" },
          {
            key: "pre_position20",
            label: "T0 前位置",
            render: (row) =>
              row.pre_position20 == null
                ? statusLabel(row.pre_position20_quality)
                : formatPercent(row.pre_position20),
          },
          {
            key: "endpoint_kind",
            label: "端点",
            render: (row) => ENDPOINT_LABELS[row.endpoint_kind] || "—",
          },
          {
            key: "end_return",
            label: "实际收盘收益",
            render: (row) => formatPercent(row.end_return),
          },
          {
            label: "期限状态",
            render: (row) =>
              row.generated_id ? "已评价" : row.due ? "未计算" : "未到期",
          },
        ],
        rows: result.items,
        total: result.total,
        offset,
        limit: PAGE_SIZE,
        onPageChange: (next) => loadHistorySamples(params, sampleGroup, next),
        onRowClick: (row) => loadEvent(row.limit_event_id, params),
      });
    } catch (error) {
      if (!signal.aborted)
        details.replaceChildren(
          createStatusView({
            kind: "error",
            title: "历史样本读取失败",
            detail: error.message,
            actionLabel: "重试",
            onAction: () => loadHistorySamples(params, sampleGroup, offset),
          }),
        );
    }
  }

  function renderTracking(result, offset, changesOnly) {
    const fc = result.filter_coverage;
    if (!showUnresolved && (trackingBoardFilter || trackingThemeFilter)) {
      const filterBarBox = document.createElement("div");
      filterBarBox.className = "panel-tools";
      if (trackingBoardFilter) {
        const bSpan = document.createElement("span");
        bSpan.className = "text-muted";
        bSpan.textContent = `板块追踪筛选（按各 T0 当日 R03 历史成员）：${trackingBoardFilter.board_kind} · ${trackingBoardFilter.board_name}`;
        const clearB = document.createElement("button");
        clearB.type = "button";
        clearB.className = "btn btn-sm";
        clearB.textContent = "清除板块筛选";
        clearB.onclick = () => {
          trackingBoardFilter = null;
          load(0);
        };
        filterBarBox.append(bSpan, clearB);
      }
      if (trackingThemeFilter) {
        const tSpan = document.createElement("span");
        tSpan.className = "text-muted";
        tSpan.textContent = `主题筛选：${trackingThemeFilter.name}`;
        const scopeSel = document.createElement("select");
        scopeSel.className = "select-sm";
        scopeSel.setAttribute("aria-label", "主题追踪筛选口径");
        scopeSel.add(new Option("仅已核证正向产业关系", "VERIFIED_INDUSTRY"));
        scopeSel.add(new Option("有效已归因事件聚类", "ATTRIBUTED_EVENT"));
        scopeSel.value = trackingThemeScope;
        scopeSel.onchange = () => {
          trackingThemeScope = scopeSel.value;
          load(0);
        };
        const clearT = document.createElement("button");
        clearT.type = "button";
        clearT.className = "btn btn-sm";
        clearT.textContent = "清除主题筛选";
        clearT.onclick = () => {
          trackingThemeFilter = null;
          load(0);
        };
        filterBarBox.append(tSpan, scopeSel, clearT);
      }
      summary.append(filterBarBox);
    }
    const coverageRows = [
      ["观察日", result.target_session],
      ["状态", statusLabel(result.status)],
      [
        changesOnly ? "发现变化的证券" : "活动证券",
        result.total == null ? "未知（筛选绑定缺失）" : formatInt(result.total),
      ],
      ["完整覆盖会话", formatInt(result.observed_sessions)],
      ["独立身份缺口", formatInt(result.unresolved_event_count)],
    ];
    if (fc?.board_filter) {
      const bf = fc.board_filter;
      coverageRows.push([
        "板块筛选历史绑定覆盖",
        `${bf.binding_status} · 绑定 ${formatInt(bf.bound_sessions)}/${formatInt(bf.window_sessions)} 会话（目录存在 ${formatInt(bf.catalog_found_sessions)} 日）`,
      ]);
      coverageRows.push(["板块筛选说明", bf.pit_note]);
    }
    if (fc?.theme_filter) {
      const tf = fc.theme_filter;
      coverageRows.push([
        "主题关系分列（正向已证 / 负向已证 / 反证争议 / 待核）",
        `${formatInt(tf.verified_positive_events)} / ${formatInt(tf.verified_negative_events)} / ${formatInt(tf.disputed_or_counter_events)} / ${formatInt(tf.candidate_unverified_events)}（截至 ${tf.effective_research_date}）`,
      ]);
      coverageRows.push(["主题筛选口径", tf.pit_note]);
    }
    summary.append(
      createEvidenceBlock({
        summary: "观察窗口覆盖",
        open: true,
        rows: coverageRows,
      }),
    );
    if (!changesOnly) {
      const toggleTools = document.createElement("div");
      toggleTools.className = "panel-tools";
      const toggle = document.createElement("button");
      toggle.type = "button";
      toggle.className = "btn btn-sm";
      toggle.textContent = showUnresolved
        ? "查看活动证券"
        : "查看身份缺证或已断裂的 T0";
      toggle.onclick = () => {
        showUnresolved = !showUnresolved;
        load();
      };
      toggleTools.append(toggle);
      summary.append(toggleTools);
    }
    if (!changesOnly && showUnresolved) {
      renderDataTable(samples, {
        columns: [
          { key: "source_symbol", label: "出生证券代码" },
          { key: "t0_session", label: "出生交易日" },
          { key: "age", label: "会话日龄", numeric: true },
          {
            key: "identity_state",
            label: "连续性",
            render: (row) => statusLabel(row.identity_state),
          },
        ],
        rows: result.items,
        total: result.total,
        offset,
        limit: PAGE_SIZE,
        onPageChange: load,
        onRowClick: (row) => loadEvent(row.limit_event_id),
        emptyState: { kind: "empty", title: "该范围暂无独立身份缺口记录" },
      });
      return;
    }
    renderDataTable(samples, {
      columns: [
        { key: "source_symbol", label: "证券" },
        {
          key: "latest_t0_session",
          label: "最新全局T0",
          render: (row) =>
            row.group_filter_active && row.latest_t0_matches_filter === false
              ? `${row.latest_t0_session}（非当前组；组内匹配 ${row.latest_matched_t0_session || "—"}）`
              : row.latest_t0_session,
        },
        { key: "earliest_active_t0_session", label: "最早活动T0" },
        {
          key: "active_event_count",
          label: "活动样本",
          numeric: true,
          render: (row) =>
            row.group_filter_active
              ? `${formatInt(row.matched_event_count || 0)} / ${formatInt(row.active_event_count)}`
              : formatInt(row.active_event_count),
        },
        { key: "age_latest", label: "最新日龄", numeric: true },
        {
          key: "day_return",
          label: "单日收益",
          render: (row) => formatPercent(row.day_return),
        },
        {
          key: "latest_t0_return",
          label: "自最新T0收益",
          render: (row) => formatPercent(row.latest_t0_return),
        },
        ...(changesOnly
          ? [
              {
                key: "change_kinds",
                label: "已证变化",
                render: (row) =>
                  row.change_kinds.map((key) => CHANGES[key]).join("、"),
              },
            ]
          : []),
      ],
      rows: result.items,
      total: result.total,
      offset,
      limit: PAGE_SIZE,
      emptyState: {
        kind: "empty",
        title:
          result.status === "COMPLETE"
            ? "观察窗口内没有活跃样本"
            : "当前暂无已确认活动证券",
      },
      onPageChange: load,
      onRowClick(item) {
        detailRequest?.abort();
        detailChart?.destroy();
        detailChart = null;
        const boards = item.board_context;
        const boardEvidence = createEvidenceBlock({
          summary: "行业与概念变化及独立支持",
          rows: [
            ...["INDUSTRY", "CONCEPT"].flatMap((kind) => {
              const name = kind === "INDUSTRY" ? "行业" : "概念";
              const changes =
                boards?.changes.filter(
                  (change) => change.board_kind === kind,
                ) || [];
              const loo = boards?.loo[kind];
              return [
                [
                  name,
                  changes.length
                    ? changes
                        .map((change) =>
                          [
                            change.board_id,
                            change.native_direction === "UP"
                              ? "成熟度上升"
                              : change.native_direction === "DOWN"
                                ? "成熟度下降"
                                : null,
                            change.rotation_state,
                          ]
                            .filter(Boolean)
                            .join(" "),
                        )
                        .join("、")
                    : boardCoverageLabel(
                        kind === "INDUSTRY"
                          ? item.industry_changed
                          : item.concept_changed,
                      ),
                ],
                [`${name}独立支持`, looLabel(loo)],
              ];
            }),
          ],
        });
        if (boards?.changes?.length) {
          const actionBar = document.createElement("div");
          actionBar.className = "evidence-actions";
          for (const change of boards.changes) {
            const link = document.createElement("a");
            link.className = "btn btn-sm";
            link.href = `#/sectors?${new URLSearchParams({ boardKind: change.board_kind, boardId: change.board_id, tradeDate: item.trade_date })}`;
            link.textContent = `查看板块 ${change.board_id}`;
            actionBar.append(link);
          }
          (
            boardEvidence.querySelector(".evidence-content") || boardEvidence
          ).append(actionBar);
        }
        const eventBlocks = item.events.map((event) => {
          const matchBadge = item.group_filter_active
            ? event.matches_group_filter
              ? " · [命中当前筛选]"
              : " · [同股其他活动T0，非当前筛选组]"
            : "";
          const evBlock = createEvidenceBlock({
            summary: `${event.birth_symbol} · T0 ${event.t0_session}${matchBadge}`,
            open: true,
            rows: [
              ...(item.group_filter_active
                ? [
                    [
                      "筛选归属",
                      event.matches_group_filter
                        ? "命中当前板块/主题筛选"
                        : "非当前筛选组（同股全局活动样本，不计为组内事件）",
                    ],
                  ]
                : []),
              ["官方会话日龄", event.age],
              ["剩余会话", 30 - event.age],
              ["身份状态", statusLabel(event.identity_state)],
              ["出生涨停价（元）", event.raw_limit_price],
              ["自此 T0 累计收益", formatPercent(event.return_since_t0)],
              ["收益质量", statusLabel(event.return_since_t0_quality)],
              ...(event.restart_anchor_id != null
                ? [
                    ["结构变化", "该 T0 的二次启动候选"],
                    ["同锚回踩日", event.restart_pullback_session],
                    ["D1 锚", event.restart_anchor_id],
                  ]
                : []),
            ],
          });
          const actionBar = document.createElement("div");
          actionBar.className = "evidence-actions";
          const button = document.createElement("button");
          button.type = "button";
          button.className = "btn btn-sm btn-primary";
          button.textContent = `查看 ${event.t0_session} 样本`;
          button.onclick = () => loadEvent(event.limit_event_id);
          actionBar.append(button);
          (evBlock.querySelector(".evidence-content") || evBlock).append(
            actionBar,
          );
          return evBlock;
        });
        details.replaceChildren(
          boardEvidence,
          createEvidenceBlock({
            summary: "当日画像与风险",
            rows: dailyContextRows(item.daily_context),
          }),
          ...eventBlocks,
        );
      },
    });
  }

  const refresh = () => {
    syncFilters(activeTab);
    load();
  };
  trackingSort.addEventListener("change", refresh);
  ageMin.addEventListener("change", refresh);
  ageMax.addEventListener("change", refresh);
  board.addEventListener("change", refresh);
  streakFilter.addEventListener("change", refresh);
  oneWordFilter.addEventListener("change", refresh);
  reviewFilter.addEventListener("change", refresh);
  change.addEventListener("change", refresh);
  fromDate.addEventListener("change", refresh);
  untilDate.addEventListener("change", refresh);
  group.addEventListener("change", refresh);
  statUnit.addEventListener("change", refresh);
  researchView.addEventListener("change", refresh);
  historyClockMode.addEventListener("change", refresh);
  horizon.addEventListener("change", refresh);
  const unbindDate = subscribe("date-changing", refresh);
  const unbindData = subscribe("business-data-updated", refresh);
  refresh();
  return {
    unmount() {
      controller?.abort();
      detailRequest?.abort();
      detailChart?.destroy();
      unbindDate();
      unbindData();
      trackingSort.removeEventListener("change", refresh);
      ageMin.removeEventListener("change", refresh);
      ageMax.removeEventListener("change", refresh);
      board.removeEventListener("change", refresh);
      streakFilter.removeEventListener("change", refresh);
      oneWordFilter.removeEventListener("change", refresh);
      reviewFilter.removeEventListener("change", refresh);
      change.removeEventListener("change", refresh);
      fromDate.removeEventListener("change", refresh);
      untilDate.removeEventListener("change", refresh);
      group.removeEventListener("change", refresh);
      statUnit.removeEventListener("change", refresh);
      researchView.removeEventListener("change", refresh);
      historyClockMode.removeEventListener("change", refresh);
      horizon.removeEventListener("change", refresh);
    },
  };
}
