/**
 * 涨停专题主工作台（唯一正式前端 web/product）：
 * - 全 5 个 Tab 统一「左列表 + 右联动」Master-Detail 架构，告别上下反复翻页；
 * - 顶部只留紧凑 KPI 摘要条，底层名录对账与 AI 配额/准入进度收进诊断弹窗；
 * - 今日涨停顶部改为固定占位「当日聚集方向」胶囊条，点击直接筛当前列表，不误触跳走；
 * - 右侧 T0 详情直出 K 线、量价、强度趋势结构、催化与 T+N 6 行横表。
 */

import { readCurrentResearchStatus } from "../../components/catalyst-evidence.js";
import { renderDataTable } from "../../components/data-table.js";
import { createEvidenceBlock } from "../../components/evidence.js";
import { createStatusView } from "../../components/status-view.js";
import { createTabBar } from "../../components/tabs.js";
import { requestRead } from "../../core/api.js";
import { formatInt } from "../../core/format.js";
import { FINANCIAL_CHANGE_LABELS, statusLabel } from "../../core/labels.js";
import { appState, subscribe } from "../../core/state.js";
import {
  renderCommonalityWorkspace,
  renderDailyCommonalityTopBar,
} from "./commonality.js";
import {
  BOARDS,
  CHANGES,
  formatAmountYuan,
  formatPrice,
  formatSignedPct,
  formatUnsignedPct,
  localizeText,
  mountEventDetail,
  openLimitUpModal,
  pctToneClass,
  stockDisplayName,
} from "./event-detail.js";

const PAGE_SIZE = 50;
const LAST_TAB_STORAGE_KEY = "stock_a_limit_up_last_tab";
const VALID_TABS = new Set([
  "daily",
  "tracking",
  "changes",
  "clusters",
  "history",
]);

const QUICK_CHANGES = [
  ["", "全部变化"],
  ["RESTART_CANDIDATE", "二次启动候选"],
  ["PULLBACK", "结构回踩"],
  ["TOUCH_NOT_CLOSE", "触板未封"],
  ["RE_LIMIT", "再次涨停"],
  ["PLATFORM_BREAKOUT", "平台突破"],
  ["LIMIT_DOWN", "收盘跌停"],
  ["RISK_WORSENED", "风险升高"],
];

const HISTORY_GROUP_LABELS = {
  ALL: "全部样本",
  EXACT: "连板数确切",
  LOWER_BOUND_ONLY: "仅连板下界",
  UNKNOWN: "缺证",
  TRUE: "一字涨停",
  FALSE: "非一字涨停",
  OBSERVED: "提前发现有实证",
  NO_HIT: "无提前命中",
  RETROSPECTIVE_MATCH: "后验匹配",
  NOT_COMPUTED: "未评价",
  GROUP_EXCESS_POSITIVE: "同组制度超额 > 0",
  GROUP_EXCESS_ZERO: "同组制度超额 = 0",
  GROUP_EXCESS_NEGATIVE: "同组制度超额 < 0",
  GROUP_METRICS_UNKNOWN: "同组聚集指标未知",
  MARKET_MULTI_STOCK_CLUSTER: "多板块重叠聚集",
  MARKET_SINGLE_STOCK_IN_BOARD: "单股板块",
  GROUP_NEW_PARTICIPATION: "同组新参与涨停",
  GROUP_CONTINUED_PARTICIPATION: "同组延续涨停",
  GROUP_MEMBER_ADDED: "新进板块成员",
  GROUP_PRIOR_INELIGIBLE: "前日资格不适用",
  MARKET_NEW_PARTICIPATION: "市场新涨停",
  MARKET_CONTINUED_PARTICIPATION: "市场延续涨停",
  MARKET_PRIOR_INELIGIBLE: "前日资格不适用",
  T0_VERIFIED_POSITIVE: "T0 已证正向产业",
  T0_VERIFIED_NEGATIVE: "T0 已证负向产业",
  T0_UNVERIFIED_OR_NONE: "T0 无已证产业",
  POST_T0_RETRO_VERIFIED_POSITIVE: "后验已证正向产业",
  RETRO_VERIFIED_NEGATIVE: "后验已证负向产业",
  UNVERIFIED_OR_NONE: "无已证产业关系",
  UNKNOWN_IDENTITY: "上市段未知",
  NO_POST_OBSERVATION: "无后续观察",
  POST_RISK_WORSENED_OR_LIMIT_DOWN_NO_RESTART: "后发风险升高/跌停无二启",
  POST_OBSERVED_NO_RESTART_OR_RISK_WORSENED: "窗口完整无二启无恶化",
  POST_WINDOW_NOT_DUE_NO_EVENT_YET: "窗口未到期暂无事件",
  POST_OBSERVATION_INCOMPLETE_OR_UNKNOWN: "后发观察不完整",
  ...FINANCIAL_CHANGE_LABELS,
  DEFENSIVE: "防御环境",
  EXPANSIVE: "扩张环境",
  IMPROVING: "改善环境",
  MIXED: "分化环境",
  LOW: "低风险",
  MEDIUM: "中风险",
  HIGH: "高风险",
  EXTREME: "极高风险",
};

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
    // 忽略本地存储受限
  }
}

export function mount(root, context = {}) {
  let controller = null;
  let activeDetailHandle = null;
  let historySampleController = null;
  let dailyBoardController = null;

  let showUnresolved = false;
  let pendingCommonalityBoard = null;
  let dailyBoardFilter = null;
  let dailyBoardSymbolSet = null;
  let dailyRawResult = null;
  let dailySelectedEventId = null;

  let historyBoardFilter = null;
  let historyThemeFilter = context.params?.themeId
    ? { theme_id: context.params.themeId, name: `#${context.params.themeId}` }
    : null;
  let trackingBoardFilter = null;
  let trackingThemeFilter = context.params?.themeId
    ? { theme_id: context.params.themeId, name: `#${context.params.themeId}` }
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

  function destroyActiveDetail() {
    activeDetailHandle?.destroy();
    activeDetailHandle = null;
  }

  function openEventInModal(
    eventId,
    historyParams = null,
    highlightChanges = null,
  ) {
    openLimitUpModal({
      title: "涨停样本详情",
      wide: true,
      renderContent(body) {
        const handle = mountEventDetail(body, {
          eventId,
          historyParams,
          highlightChanges,
          inModal: true,
        });
        return () => handle.destroy();
      },
    });
  }

  // ==================== 页面头部 ====================
  const header = document.createElement("div");
  header.className = "page-header";
  const headerLeft = document.createElement("div");
  headerLeft.className = "page-header-left";
  const title = document.createElement("h1");
  title.className = "page-title";
  title.textContent = "涨停专题";

  const headerRight = document.createElement("div");
  headerRight.className = "panel-tools";

  // ==================== 筛选控件 ====================
  const filterBar = document.createElement("div");
  filterBar.className = "filter-bar lu-filter-bar";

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
    ["FIRST", "首板"],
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
    ["", "全部形态"],
    ["TRUE", "一字板"],
    ["FALSE", "非一字板"],
    ["UNKNOWN", "形态未知"],
  ]) {
    oneWordFilter.add(new Option(label, key));
  }
  const oneWordField = createField("一字", oneWordFilter);

  const dailySort = document.createElement("select");
  dailySort.className = "select-sm";
  dailySort.setAttribute("aria-label", "今日涨停排序");
  for (const [key, label] of [
    ["COMPOSITE", "综合排序（推荐）"],
    ["STREAK", "连板高度优先"],
    ["AMOUNT", "成交额优先"],
    ["TURNOVER", "换手率优先"],
    ["FIRST_STRUCTURE", "首板结构优先"],
  ]) {
    dailySort.add(new Option(label, key));
  }
  const dailySortField = createField("排序", dailySort);

  const reviewFilter = document.createElement("select");
  reviewFilter.className = "select-sm";
  reviewFilter.setAttribute("aria-label", "催化状态");
  for (const [key, label] of [
    ["", "全部催化"],
    ["REVIEWED", "已核查"],
    ["SHARED_REVIEW", "共享主题核查"],
    ["PENDING", "待 AI 核查"],
    ["NOT_SELECTED", "未入选深研"],
    ["NO_FINDING", "未检出"],
  ]) {
    reviewFilter.add(new Option(label, key));
  }
  const reviewField = createField("催化", reviewFilter);

  const change = document.createElement("select");
  change.className = "select-sm";
  change.setAttribute("aria-label", "变化类别");
  change.add(new Option("全部变化", ""));
  for (const [key, label] of Object.entries(CHANGES)) {
    change.add(new Option(label, key));
  }
  const changeField = createField("更多变化", change);

  const trackingSort = document.createElement("select");
  trackingSort.className = "select-sm";
  trackingSort.setAttribute("aria-label", "追踪排序");
  for (const [value, label] of [
    ["LATEST", "最近涨停"],
    ["DAILY_RETURN", "当日涨跌"],
    ["T0_RETURN", "自T0累计收益"],
    ["AGE", "日龄"],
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
  const ageMinField = createField("日龄 ≥", ageMin);

  const ageMax = document.createElement("input");
  ageMax.type = "number";
  ageMax.className = "input-sm limit-up-age-input";
  ageMax.min = "0";
  ageMax.max = "30";
  ageMax.placeholder = "30";
  ageMax.setAttribute("aria-label", "最大日龄");
  const ageMaxField = createField("日龄 ≤", ageMax);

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
    ["commonality_intensity", "按 T0 聚集强度"],
    ["participation_kind", "按参与性质"],
    ["streak", "按连板梯队"],
    ["one_word", "按是否一字"],
    ["structure", "按出生结构"],
    ["board_resonance", "按板块共振"],
    ["early", "按提前发现证据"],
    ["catalyst", "按催化归因"],
    ["industry_evidence", "按产业关系核证"],
    ["post_event_behavior", "按后续回踩/二启演变"],
    ["financial", "按T0可得利润变化"],
    ["market", "按当日市场环境"],
    ["risk", "按前一日风险"],
    ["industry", "按固定行业"],
    ["all", "全部样本"],
  ]) {
    group.add(new Option(label, key));
  }
  const groupField = createField("分组", group);

  const statUnit = document.createElement("select");
  statUnit.className = "select-sm";
  statUnit.setAttribute("aria-label", "统计口径");
  statUnit.add(new Option("按独立 T0 事件", "EVENT"));
  statUnit.add(new Option("按去重公司等权", "COMPANY"));
  const statUnitField = createField("口径", statUnit);

  const horizon = document.createElement("select");
  horizon.className = "select-sm";
  horizon.setAttribute("aria-label", "观察期限");
  for (const term of [1, 3, 5, 10, 20, 30]) {
    horizon.add(new Option(`T+${term}`, String(term)));
  }
  horizon.value = "5";
  const horizonField = createField("期限", horizon);

  const researchView = document.createElement("select");
  researchView.className = "select-sm";
  researchView.setAttribute("aria-label", "研究视角");
  researchView.add(new Option("当前复盘", "RETROSPECTIVE"));
  researchView.add(new Option("当时已保存", "AS_SAVED"));
  const researchViewField = createField("视角", researchView);

  const historyClockMode = document.createElement("select");
  historyClockMode.className = "select-sm";
  historyClockMode.setAttribute("aria-label", "证据时钟");
  historyClockMode.add(new Option("截至观察日", "AS_OF"));
  historyClockMode.add(new Option("最新后验", "CURRENT"));
  const historyClockField = createField("时钟", historyClockMode);

  filterBar.append(
    boardField,
    streakField,
    oneWordField,
    dailySortField,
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
    dailySortField.hidden = !isDaily;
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
  header.append(headerLeft, headerRight);

  const topRegion = document.createElement("div");
  topRegion.className = "lu-top-region";
  const mainRegion = document.createElement("div");
  mainRegion.className = "lu-main-region";

  syncFilters(activeTab);
  root.className = "app-main lu-page-root";
  root.replaceChildren(header, topRegion, filterBar, mainRegion);

  // ==================== 主加载逻辑 ====================
  async function load(offset = 0) {
    controller?.abort();
    historySampleController?.abort();
    dailyBoardController?.abort();
    destroyActiveDetail();

    controller = new AbortController();
    const { signal } = controller;
    const target = appState.tradeDate;
    const tab = activeTab;

    headerRight.replaceChildren();
    topRegion.replaceChildren();
    mainRegion.replaceChildren(
      createStatusView({
        kind: target ? "loading" : "empty",
        title: target ? "加载涨停专题数据…" : "请在顶部选择研究交易日",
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

      const defaultHistoryFrom = (() => {
        if (fromDate.value) return fromDate.value;
        const dates = appState.availableDates || [];
        if (dates.length > 1) {
          const idx = Math.min(dates.length - 1, 19);
          fromDate.value = dates[idx];
          return dates[idx];
        }
        return dates.at(-1) || target;
      })();
      if (tab === "history" && !untilDate.value) {
        untilDate.value = target;
      }

      const params =
        tab === "history"
          ? {
              from: defaultHistoryFrom,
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

      if (tab === "daily") {
        renderDailyTab(result, offset, target, signal);
      } else if (tab === "clusters") {
        renderClustersTab(result, signal);
      } else if (tab === "tracking" || tab === "changes") {
        renderTrackingTab(result, offset, tab === "changes", signal);
      } else if (tab === "history") {
        renderHistoryTab(result, params, signal);
      }
    } catch (error) {
      if (signal.aborted) return;
      mainRegion.replaceChildren(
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

  // ==================== TAB 1：今日涨停 ====================
  function renderDailyTab(result, offset, target, signal) {
    dailyRawResult = result;
    const coverage = result.coverage || {};
    const boardsMap = {};
    for (const b of result.boards || []) {
      boardsMap[b.board] = b;
    }

    // 1. 顶部精简 KPI 概览条（置顶，零重复日期，零底层噪音）
    const kpiBar = document.createElement("div");
    kpiBar.className = "lu-kpi-bar";

    const mkKpi = (label, value, sub = "", tone = "") => {
      const card = document.createElement("div");
      card.className = `lu-kpi-card ${tone}`.trim();
      const k = document.createElement("div");
      k.className = "lu-kpi-label";
      k.textContent = label;
      const v = document.createElement("div");
      v.className = "lu-kpi-value";
      v.textContent = value;
      card.append(k, v);
      if (sub) {
        const s = document.createElement("div");
        s.className = "lu-kpi-sub";
        s.textContent = sub;
        card.append(s);
      }
      return card;
    };

    const items = result.items || [];
    const firstCnt = items.filter((r) => r.t0_streak_exact === 1).length;
    const multiCnt = items.filter(
      (r) =>
        (r.t0_streak_exact != null && r.t0_streak_exact >= 2) ||
        (r.t0_streak_lower_bound != null && r.t0_streak_lower_bound >= 2),
    ).length;
    const oneWordCnt = items.filter(
      (r) => r.t0_one_word === "TRUE" || r.t0_one_word === true,
    ).length;

    const totalSub =
      result.total <= PAGE_SIZE
        ? `首板 ${firstCnt} · 连板 ${multiCnt} · 一字 ${oneWordCnt}`
        : `当前页首板 ${firstCnt} · 连板 ${multiCnt}`;

    kpiBar.append(
      mkKpi(
        "确认涨停",
        `${formatInt(coverage.confirmed_total ?? result.total)} 只`,
        totalSub,
        "lu-kpi-primary",
      ),
      mkKpi(
        "触板未封",
        coverage.touched_not_closed != null
          ? `${formatInt(coverage.touched_not_closed)} 只`
          : "—",
        "盘中触及涨停未封住",
      ),
      mkKpi(
        "主板",
        `${formatInt(boardsMap.MAIN_BOARD?.close_limit_up ?? 0)} 只`,
        boardsMap.MAIN_BOARD?.assessable
          ? `可评 ${formatInt(boardsMap.MAIN_BOARD.assessable)}`
          : "",
      ),
      mkKpi(
        "创业板",
        `${formatInt(boardsMap.GEM?.close_limit_up ?? 0)} 只`,
        boardsMap.GEM?.assessable
          ? `可评 ${formatInt(boardsMap.GEM.assessable)}`
          : "",
      ),
      mkKpi(
        "科创板",
        `${formatInt(boardsMap.STAR_BOARD?.close_limit_up ?? 0)} 只`,
        boardsMap.STAR_BOARD?.assessable
          ? `可评 ${formatInt(boardsMap.STAR_BOARD.assessable)}`
          : "",
      ),
    );
    topRegion.append(kpiBar);

    // 覆盖与研究状态收进顶部右上角诊断弹窗按钮
    const diagBtn = document.createElement("button");
    diagBtn.type = "button";
    diagBtn.className = "btn btn-sm";
    diagBtn.textContent = "覆盖与 AI 状态 ⓘ";
    diagBtn.onclick = async () => {
      const auto = await readCurrentResearchStatus().catch(() => null);
      openLimitUpModal({
        title: `${target} 数据覆盖与 AI 研究状态`,
        renderContent(body) {
          body.append(
            createEvidenceBlock({
              summary: "来源名录与涨停判定覆盖",
              open: true,
              rows: [
                ["名录对账", localizeText(coverage.directory_status)],
                ["判定覆盖", localizeText(coverage.assessment_status)],
                ["来源名录总数", formatInt(coverage.roster_total)],
                ["目标板别候选（含ST）", formatInt(coverage.target_board)],
                [
                  "ST 排除 / 未知",
                  `${formatInt(coverage.excluded_st)} / ${formatInt(coverage.unknown_st)}`,
                ],
                ["停牌或无涨跌幅", formatInt(coverage.not_applicable)],
                [
                  "已评估 / 确认非涨停",
                  `${formatInt(coverage.assessable)} / ${formatInt(coverage.close_not_limit_up)}`,
                ],
              ],
            }),
          );
          if (auto) {
            body.append(
              createEvidenceBlock({
                summary: "当日 AI 催化深研状态",
                open: true,
                rows: [
                  ["研究自然日", auto.research_date || "—"],
                  ["准入状态", localizeText(auto.admission_status)],
                  [
                    "深研进度（已研究 / 待查 / 未入选）",
                    `${formatInt(auto.reviewed_or_reused_stocks ?? 0)} / ${formatInt(auto.selected_pending_stocks ?? 0)} / ${formatInt(auto.not_selected_stocks ?? 0)} 股`,
                  ],
                  [
                    "当日全量确证涨停",
                    `${formatInt(auto.confirmed_events ?? 0)} 次 / ${formatInt(auto.confirmed_stocks ?? 0)} 股`,
                  ],
                ],
              }),
            );
          }
        },
      });
    };
    headerRight.append(diagBtn);

    // 2. 当日聚集方向紧凑标签条（固定占位，点击直接筛选当前列表，不误触跳走）
    renderDailyCommonalityTopBar(topRegion, {
      targetSession: target,
      researchDate: result.research_date || context.params?.researchDate,
      signal,
      activeBoard: dailyBoardFilter,
      onFilterBoard: async (boardRow) => {
        dailyBoardController?.abort();
        dailyBoardFilter = boardRow;
        if (!boardRow) {
          dailyBoardSymbolSet = null;
          renderDailySplit(offset, target, signal);
          return;
        }
        dailyBoardController = new AbortController();
        try {
          const membersRes = await requestRead(
            "/api/product/limit-up/commonality",
            {
              params: {
                target_session: target,
                view: "members",
                board_kind: boardRow.board_kind,
                board_native_id: boardRow.board_native_id,
                member_scope: "LIMIT_UP",
                offset: 0,
                limit: 100,
              },
              domain: "limit-up",
              tradeDate: target,
              cache: false,
              signal: dailyBoardController.signal,
            },
          );
          if (dailyBoardController.signal.aborted) return;
          dailyBoardSymbolSet = new Set(
            (membersRes.items || []).map((m) => m.source_symbol),
          );
          renderDailySplit(offset, target, signal);
        } catch {
          // 忽略取消或错误
        }
      },
      onGoCommonality: (boardRow) => {
        pendingCommonalityBoard = boardRow;
        tabs.setActive("clusters");
      },
    });

    // 3. 左列表 + 右联动详情
    renderDailySplit(offset, target, signal);
  }

  function renderDailySplit(offset, target, signal) {
    destroyActiveDetail();
    const result = dailyRawResult;
    if (!result) return;

    const allRows = result.items || [];
    const filteredRows = dailyBoardSymbolSet
      ? allRows.filter((r) => dailyBoardSymbolSet.has(r.source_symbol))
      : allRows;

    // 基于确定性字段的透明综合排序（不造黑盒评分、不混入正式 Priority）
    const streakVal = (r) => r.t0_streak_exact ?? r.t0_streak_lower_bound ?? 0;
    const structureScore = (r) =>
      (r.birth_board_resonance ? 3 : 0) +
      (r.birth_platform_breakout ? 2 : 0) +
      (r.birth_trend_acceleration ? 2 : 0) +
      (r.birth_d2_scenario ? 1 : 0);
    const amountVal = (r) => Number(r.raw_amount) || 0;
    const turnVal = (r) => Number(r.raw_turn) || 0;
    const isOneWord = (r) => r.t0_one_word === "TRUE" || r.t0_one_word === true;

    const displayRows = [...filteredRows].sort((a, b) => {
      const mode = dailySort.value;
      if (mode === "STREAK") {
        return (
          streakVal(b) - streakVal(a) ||
          structureScore(b) - structureScore(a) ||
          amountVal(b) - amountVal(a)
        );
      }
      if (mode === "AMOUNT") {
        return amountVal(b) - amountVal(a) || streakVal(b) - streakVal(a);
      }
      if (mode === "TURNOVER") {
        return turnVal(b) - turnVal(a) || amountVal(b) - amountVal(a);
      }
      if (mode === "FIRST_STRUCTURE") {
        const aFirst = streakVal(a) === 1 ? 1 : 0;
        const bFirst = streakVal(b) === 1 ? 1 : 0;
        return (
          bFirst - aFirst ||
          structureScore(b) - structureScore(a) ||
          (isOneWord(a) ? 1 : 0) - (isOneWord(b) ? 1 : 0) ||
          amountVal(b) - amountVal(a)
        );
      }
      // 默认综合排序：连板梯队 > 出生结构共振/突破/加速 > 非一字可参与 > 成交额
      return (
        streakVal(b) - streakVal(a) ||
        structureScore(b) - structureScore(a) ||
        (isOneWord(a) ? 1 : 0) - (isOneWord(b) ? 1 : 0) ||
        amountVal(b) - amountVal(a)
      );
    });

    const split = document.createElement("div");
    split.className = "lu-split";

    const leftPane = document.createElement("div");
    leftPane.className = "panel lu-pane-left";

    if (dailyBoardFilter) {
      const filterNotice = document.createElement("div");
      filterNotice.className = "lu-pane-toolbar";
      const tag = document.createElement("span");
      tag.className = "text-muted";
      tag.textContent = `当前方向筛选：${dailyBoardFilter.board_name}（共 ${displayRows.length} 只涨停股）`;
      const btnGroup = document.createElement("div");
      btnGroup.className = "panel-tools";
      const clearBtn = document.createElement("button");
      clearBtn.type = "button";
      clearBtn.className = "btn btn-sm";
      clearBtn.textContent = "清除筛选";
      clearBtn.onclick = () => {
        dailyBoardFilter = null;
        dailyBoardSymbolSet = null;
        load(offset);
      };
      const goBtn = document.createElement("button");
      goBtn.type = "button";
      goBtn.className = "btn btn-sm btn-primary";
      goBtn.textContent = "去市场共性深看";
      goBtn.onclick = () => {
        pendingCommonalityBoard = dailyBoardFilter;
        tabs.setActive("clusters");
      };
      btnGroup.append(clearBtn, goBtn);
      filterNotice.append(tag, btnGroup);
      leftPane.append(filterNotice);
    }

    const listScroll = document.createElement("div");
    listScroll.className = "lu-pane-scroll";
    leftPane.append(listScroll);

    const rightPane = document.createElement("div");
    rightPane.className = "panel lu-pane-right";
    const rightScroll = document.createElement("div");
    rightScroll.className = "lu-pane-scroll lu-detail-pad";
    rightPane.append(rightScroll);

    split.append(leftPane, rightPane);
    mainRegion.replaceChildren(split);

    if (
      !dailySelectedEventId ||
      !displayRows.some((r) => r.limit_event_id === dailySelectedEventId)
    ) {
      dailySelectedEventId = displayRows[0]?.limit_event_id ?? null;
    }

    const loadRightEvent = (eventId) => {
      destroyActiveDetail();
      if (!eventId) {
        rightScroll.replaceChildren(
          createStatusView({ kind: "empty", title: "点击左侧涨停股查看详情" }),
        );
        return;
      }
      const ctx = {
        as_of: result.target_session || target,
        research_date: result.research_date,
        view: "RETROSPECTIVE",
      };
      activeDetailHandle = mountEventDetail(rightScroll, {
        eventId,
        historyParams: ctx,
        signal,
        onExpandModal: (id, params) => openEventInModal(id, params),
      });
    };

    renderDataTable(listScroll, {
      columns: [
        {
          key: "source_symbol",
          label: "股票",
          render: (row) => stockDisplayName(row),
        },
        {
          key: "raw_t0_close",
          label: "收盘 / 换手 / 额",
          numeric: true,
          render: (row) =>
            `${formatPrice(row.raw_t0_close)} · ${formatUnsignedPct(row.raw_turn)} · ${formatAmountYuan(row.raw_amount)}`,
        },
        {
          key: "t0_streak_exact",
          label: "梯队",
          render: (row) => {
            const streak =
              row.t0_streak_exact != null
                ? row.t0_streak_exact <= 1
                  ? "首板"
                  : `${row.t0_streak_exact}连板`
                : row.t0_streak_lower_bound != null
                  ? `≥${row.t0_streak_lower_bound}连板`
                  : "—";
            const oneWord =
              row.t0_one_word === "TRUE" || row.t0_one_word === true
                ? " · 一字"
                : "";
            return `${streak}${oneWord}`;
          },
        },
        {
          key: "birth_platform_breakout",
          label: "出生结构",
          render: (row) => {
            const tags = [
              row.birth_platform_breakout && "突破",
              row.birth_trend_acceleration && "加速",
              row.birth_d2_scenario && localizeText(row.birth_d2_scenario),
              row.birth_board_resonance && "共振",
            ].filter(Boolean);
            return tags.join("·") || "—";
          },
        },
        {
          key: "review_status",
          label: "催化",
          render: (row) => {
            if (row.review_status === "REVIEWED") return "已核查";
            if (row.review_status === "SHARED_REVIEW") return "共享主题";
            if (row.review_status === "PENDING") return "待核";
            return "—";
          },
        },
      ],
      rows: displayRows,
      total: dailyBoardSymbolSet ? displayRows.length : result.total,
      offset: dailyBoardSymbolSet ? 0 : offset,
      limit: PAGE_SIZE,
      selectedKey: dailySelectedEventId ? String(dailySelectedEventId) : null,
      getRowKey: (item) => String(item.limit_event_id),
      emptyState: {
        kind: "empty",
        title: dailyBoardFilter
          ? `「${dailyBoardFilter.board_name}」在当前筛选下无涨停股`
          : "当前筛选下无涨停股",
      },
      onPageChange: dailyBoardSymbolSet ? null : load,
      onRowClick: (item) => {
        dailySelectedEventId = item.limit_event_id;
        listScroll
          .querySelectorAll("tr.selected")
          .forEach((tr) => tr.classList.remove("selected"));
        listScroll
          .querySelector(
            `tr[data-row-key="${CSS.escape(String(item.limit_event_id))}"]`,
          )
          ?.classList.add("selected");
        loadRightEvent(item.limit_event_id);
      },
    });

    loadRightEvent(dailySelectedEventId);
  }

  // ==================== TAB 2：市场共性 ====================
  function renderClustersTab(result, signal) {
    const initialBoard = pendingCommonalityBoard;
    pendingCommonalityBoard = null;

    renderCommonalityWorkspace(mainRegion, {
      targetSession: result.target_session,
      researchDate: result.research_date,
      clustersResult: result,
      themeId,
      signal,
      initialBoard,
      onOpenEventModal: (eventId, ctx) => openEventInModal(eventId, ctx),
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
  }

  // ==================== TAB 3 & 4：30日追踪池 / 变化发现 ====================
  function renderTrackingTab(result, offset, changesOnly, signal) {
    // 顶部精简状态与带入筛选条
    const statusBar = document.createElement("div");
    statusBar.className = "lu-status-strip";

    const statText = document.createElement("span");
    statText.textContent = `${changesOnly ? "今日变化证券" : "近30日活跃证券"} ${result.total == null ? "—" : formatInt(result.total)} 只 · 窗口覆盖 ${formatInt(result.observed_sessions)} 个交易日`;
    statusBar.append(statText);

    if (!showUnresolved && trackingBoardFilter) {
      const chip = document.createElement("button");
      chip.type = "button";
      chip.className = "lu-chip active";
      chip.textContent = `板块：${trackingBoardFilter.board_name} ×`;
      chip.onclick = () => {
        trackingBoardFilter = null;
        load(0);
      };
      statusBar.append(chip);
    }
    if (!showUnresolved && trackingThemeFilter) {
      const chip = document.createElement("button");
      chip.type = "button";
      chip.className = "lu-chip active";
      chip.textContent = `主题：${trackingThemeFilter.name} ×`;
      chip.onclick = () => {
        trackingThemeFilter = null;
        load(0);
      };
      statusBar.append(chip);
    }

    if (!changesOnly && result.unresolved_event_count > 0) {
      const toggleBtn = document.createElement("button");
      toggleBtn.type = "button";
      toggleBtn.className = "btn btn-sm";
      toggleBtn.textContent = showUnresolved
        ? "返回活动证券"
        : `身份缺证 (${formatInt(result.unresolved_event_count)})`;
      toggleBtn.onclick = () => {
        showUnresolved = !showUnresolved;
        load(0);
      };
      headerRight.append(toggleBtn);
    }

    topRegion.append(statusBar);

    // 变化发现：增加高频变化快捷胶囊
    if (changesOnly) {
      const quickBar = document.createElement("div");
      quickBar.className = "lu-direction-bar";
      const lbl = document.createElement("span");
      lbl.className = "lu-direction-label";
      lbl.textContent = "快捷筛选";
      const chipsWrap = document.createElement("div");
      chipsWrap.className = "lu-direction-chips";
      for (const [key, label] of QUICK_CHANGES) {
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = `lu-chip ${change.value === key ? "active" : ""}`;
        btn.textContent = label;
        btn.onclick = () => {
          change.value = key;
          load(0);
        };
        chipsWrap.append(btn);
      }
      quickBar.append(lbl, chipsWrap);
      topRegion.append(quickBar);
    }

    // 左列表 + 右联动详情
    const split = document.createElement("div");
    split.className = "lu-split";
    const leftPane = document.createElement("div");
    leftPane.className = "panel lu-pane-left";
    const listScroll = document.createElement("div");
    listScroll.className = "lu-pane-scroll";
    leftPane.append(listScroll);

    const rightPane = document.createElement("div");
    rightPane.className = "panel lu-pane-right";
    const rightScroll = document.createElement("div");
    rightScroll.className = "lu-pane-scroll lu-detail-pad";
    rightPane.append(rightScroll);

    split.append(leftPane, rightPane);
    mainRegion.replaceChildren(split);

    const rows = result.items || [];

    if (!changesOnly && showUnresolved) {
      let selectedId = rows[0]?.limit_event_id ?? null;
      const openUnresolved = (id) => {
        destroyActiveDetail();
        if (!id) {
          rightScroll.replaceChildren(
            createStatusView({ kind: "empty", title: "暂无身份缺证样本" }),
          );
          return;
        }
        activeDetailHandle = mountEventDetail(rightScroll, {
          eventId: id,
          signal,
          onExpandModal: (eid, p) => openEventInModal(eid, p),
        });
      };

      renderDataTable(listScroll, {
        columns: [
          {
            key: "source_symbol",
            label: "股票",
            render: (r) => stockDisplayName(r),
          },
          { key: "t0_session", label: "涨停日" },
          { key: "age", label: "日龄", numeric: true },
          {
            key: "identity_state",
            label: "连续性",
            render: (r) => localizeText(r.identity_state),
          },
        ],
        rows,
        total: result.total,
        offset,
        limit: PAGE_SIZE,
        selectedKey: selectedId ? String(selectedId) : null,
        getRowKey: (r) => String(r.limit_event_id),
        onPageChange: load,
        onRowClick: (r) => {
          selectedId = r.limit_event_id;
          listScroll
            .querySelectorAll("tr.selected")
            .forEach((tr) => tr.classList.remove("selected"));
          listScroll
            .querySelector(
              `tr[data-row-key="${CSS.escape(String(selectedId))}"]`,
            )
            ?.classList.add("selected");
          openUnresolved(selectedId);
        },
        emptyState: { kind: "empty", title: "暂无身份缺证记录" },
      });
      openUnresolved(selectedId);
      return;
    }

    let selectedSymbol = rows[0]?.source_symbol ?? null;

    const showTrackingItem = (item) => {
      destroyActiveDetail();
      if (!item || !item.events?.length) {
        rightScroll.replaceChildren(
          createStatusView({
            kind: "empty",
            title: "点击左侧证券查看涨停走势与追踪详情",
          }),
        );
        return;
      }

      const events = item.events;
      let currentEvent = events[0];

      const renderSelectedEvent = () => {
        destroyActiveDetail();
        rightScroll.replaceChildren();

        // 若该股近 30 日有多次涨停，顶部提供一行 T0 切换胶囊
        if (events.length > 1) {
          const switcher = document.createElement("div");
          switcher.className = "lu-t0-switcher";
          const lbl = document.createElement("span");
          lbl.className = "text-muted";
          lbl.textContent = `近30日共 ${events.length} 次涨停：`;
          switcher.append(lbl);
          for (const ev of events) {
            const btn = document.createElement("button");
            btn.type = "button";
            btn.className = `lu-chip ${ev.limit_event_id === currentEvent.limit_event_id ? "active" : ""}`;
            btn.textContent = `T0 ${ev.t0_session} (T+${ev.age} · ${formatSignedPct(ev.return_since_t0)})`;
            btn.onclick = () => {
              currentEvent = ev;
              renderSelectedEvent();
            };
            switcher.append(btn);
          }
          rightScroll.append(switcher);
        }

        const detailHost = document.createElement("div");
        rightScroll.append(detailHost);
        activeDetailHandle = mountEventDetail(detailHost, {
          eventId: currentEvent.limit_event_id,
          historyParams: {
            as_of: result.target_session || appState.tradeDate,
            view: "RETROSPECTIVE",
          },
          highlightChanges: changesOnly ? item.change_kinds : null,
          signal,
          onExpandModal: (id, params) =>
            openEventInModal(
              id,
              params,
              changesOnly ? item.change_kinds : null,
            ),
        });
      };

      renderSelectedEvent();
    };

    renderDataTable(listScroll, {
      columns: [
        {
          key: "source_symbol",
          label: "股票",
          render: (r) => stockDisplayName(r),
        },
        { key: "latest_t0_session", label: "最新涨停日" },
        {
          key: "age_latest",
          label: "日龄",
          numeric: true,
          render: (r) => `T+${r.age_latest}`,
        },
        {
          key: "day_return",
          label: "当日涨跌",
          numeric: true,
          render: (r) => {
            const span = document.createElement("span");
            span.className = pctToneClass(r.day_return);
            span.textContent = formatSignedPct(r.day_return);
            return span;
          },
        },
        {
          key: "latest_t0_return",
          label: "自T0累计",
          numeric: true,
          render: (r) => {
            const span = document.createElement("span");
            span.className = pctToneClass(r.latest_t0_return);
            span.textContent = formatSignedPct(r.latest_t0_return);
            return span;
          },
        },
        ...(changesOnly
          ? [
              {
                key: "change_kinds",
                label: "今日变化",
                className: "lu-wrap-cell",
                render: (r) =>
                  (r.change_kinds || []).map((k) => localizeText(k)).join("、"),
              },
            ]
          : [
              {
                key: "active_event_count",
                label: "次数",
                numeric: true,
                render: (r) => `${formatInt(r.active_event_count)}次`,
              },
            ]),
      ],
      rows,
      total: result.total,
      offset,
      limit: PAGE_SIZE,
      selectedKey: selectedSymbol,
      getRowKey: (r) => r.source_symbol,
      emptyState: {
        kind: "empty",
        title: changesOnly ? "当前筛选下暂无变化证券" : "近30日暂无活动证券",
      },
      onPageChange: load,
      onRowClick: (item) => {
        selectedSymbol = item.source_symbol;
        listScroll
          .querySelectorAll("tr.selected")
          .forEach((tr) => tr.classList.remove("selected"));
        listScroll
          .querySelector(`tr[data-row-key="${CSS.escape(item.source_symbol)}"]`)
          ?.classList.add("selected");
        showTrackingItem(item);
      },
    });

    showTrackingItem(rows[0] || null);
  }

  // ==================== TAB 5：历史研究（左分组对比 + 右样本明细 + 弹窗详情） ====================
  function renderHistoryTab(result, params, signal) {
    const comparison = result.scope_comparison || {};
    const isCompanyMode = statUnit.value === "COMPANY";

    // 顶部筛选胶囊 + 对照说明弹窗按钮
    if (historyBoardFilter || historyThemeFilter) {
      const strip = document.createElement("div");
      strip.className = "lu-status-strip";
      if (historyBoardFilter) {
        const chip = document.createElement("button");
        chip.type = "button";
        chip.className = "lu-chip active";
        chip.textContent = `板块：${historyBoardFilter.board_name} ×`;
        chip.onclick = () => {
          historyBoardFilter = null;
          load(0);
        };
        strip.append(chip);
      }
      if (historyThemeFilter) {
        const chip = document.createElement("button");
        chip.type = "button";
        chip.className = "lu-chip active";
        chip.textContent = `主题：${historyThemeFilter.name} ×`;
        chip.onclick = () => {
          historyThemeFilter = null;
          load(0);
        };
        strip.append(chip);
      }
      topRegion.append(strip);
    }

    const infoBtn = document.createElement("button");
    infoBtn.type = "button";
    infoBtn.className = "btn btn-sm";
    infoBtn.textContent = "对照基准与覆盖说明 ⓘ";
    infoBtn.onclick = () => {
      openLimitUpModal({
        title: `T+${result.horizon} 历史研究覆盖与对照基准`,
        renderContent(body) {
          body.append(
            createEvidenceBlock({
              summary: "覆盖范围与非涨停对照",
              open: true,
              rows: [
                [
                  "观察日 / 视角",
                  `${result.as_of} · ${result.view === "AS_SAVED" ? "当时已保存" : "当前复盘"}`,
                ],
                [
                  "完整覆盖 / 已评价 / 应覆盖日",
                  `${formatInt(comparison.complete_sessions)} / ${formatInt(comparison.evaluated_sessions)} / ${formatInt(comparison.expected_sessions)}`,
                ],
                [
                  "同期非涨停对照均值",
                  comparison.non_limit_cohort_status === "NOT_APPLICABLE"
                    ? "该期限无对照"
                    : `${formatSignedPct(comparison.non_limit_cohort_return_mean)}（有效 ${formatInt(comparison.non_limit_cohort_return_n)}）`,
                ],
                [
                  "路径说明",
                  (
                    result.path_note ||
                    "以涨停收盘价为基准的市场路径描述，不代表实盘成交收益。"
                  ).replace(/NON_PIT/g, "后验回看"),
                ],
              ],
            }),
          );
        },
      });
    };
    headerRight.append(infoBtn);

    // 左分组卡片列表 + 右样本明细表
    const split = document.createElement("div");
    split.className = "lu-split";

    const leftPane = document.createElement("div");
    leftPane.className = "panel lu-pane-left";
    const leftScroll = document.createElement("div");
    leftScroll.className = "lu-pane-scroll lu-history-groups";
    leftPane.append(leftScroll);

    const rightPane = document.createElement("div");
    rightPane.className = "panel lu-pane-right";
    const rightHead = document.createElement("div");
    rightHead.className = "panel-header";
    const rightTitle = document.createElement("h3");
    rightTitle.className = "panel-title";
    rightTitle.textContent = "分组样本明细";
    rightHead.append(rightTitle);
    const rightScroll = document.createElement("div");
    rightScroll.className = "lu-pane-scroll";
    rightPane.append(rightHead, rightScroll);

    split.append(leftPane, rightPane);
    mainRegion.replaceChildren(split);

    const groups = result.items || [];
    if (!groups.length) {
      leftScroll.replaceChildren(
        createStatusView({ kind: "empty", title: "当前区间暂无历史样本" }),
      );
      rightScroll.replaceChildren(
        createStatusView({ kind: "empty", title: "暂无样本明细" }),
      );
      return;
    }

    let selectedGroupKey = groups[0].group_key;

    const loadGroupSamples = async (groupKey, groupName, sampleOffset = 0) => {
      historySampleController?.abort();
      historySampleController = new AbortController();
      const activeSignal = historySampleController.signal;
      rightTitle.textContent = `${groupName} · 独立事件样本（点击行弹窗查看详情）`;
      rightScroll.replaceChildren(
        createStatusView({ kind: "loading", title: "读取分组样本…" }),
      );
      try {
        const res = await requestRead("/api/product/limit-up/history", {
          params: {
            ...params,
            sample_group: groupKey,
            offset: sampleOffset,
            limit: PAGE_SIZE,
          },
          cache: false,
          signal: activeSignal,
        });
        if (activeSignal.aborted || signal.aborted) return;

        renderDataTable(rightScroll, {
          columns: [
            {
              key: "source_symbol",
              label: "股票",
              render: (r) => stockDisplayName(r),
            },
            { key: "t0_session", label: "涨停日" },
            {
              key: "pre_position20",
              label: "T0前位置",
              numeric: true,
              render: (r) => formatUnsignedPct(r.pre_position20),
            },
            {
              key: "end_return",
              label: `T+${result.horizon} 收益`,
              numeric: true,
              render: (r) => {
                const span = document.createElement("span");
                span.className = pctToneClass(r.end_return);
                span.textContent = formatSignedPct(r.end_return);
                return span;
              },
            },
            {
              label: "状态",
              render: (r) =>
                r.generated_id ? "已到期" : r.due ? "待计算" : "未到期",
            },
          ],
          rows: res.items || [],
          total: res.total || 0,
          offset: sampleOffset,
          limit: PAGE_SIZE,
          onPageChange: (next) => loadGroupSamples(groupKey, groupName, next),
          onRowClick: (row) => openEventInModal(row.limit_event_id, params),
          emptyState: { kind: "empty", title: "该分组暂无样本" },
        });
      } catch (err) {
        if (!activeSignal.aborted) {
          rightScroll.replaceChildren(
            createStatusView({
              kind: "error",
              title: "历史样本读取失败",
              detail: err.message,
            }),
          );
        }
      }
    };

    const renderGroupCards = () => {
      leftScroll.replaceChildren();
      for (const item of groups) {
        const label =
          BOARDS[item.group_key] ||
          HISTORY_GROUP_LABELS[item.group_key] ||
          localizeText(item.group_key);
        const cs = item.company_stats || {};
        const cm = cs.metrics || {};

        const meanRet = isCompanyMode
          ? cm.end_return?.mean
          : item.end_return_mean;
        const medRet = isCompanyMode
          ? cm.end_return?.median
          : item.end_return_median;
        const mktExcess = isCompanyMode
          ? cm.market_excess?.median
          : item.market_excess_median;
        const mfeMed = isCompanyMode ? cm.mfe?.median : item.mfe_median;
        const mddMed = isCompanyMode ? cm.mdd?.median : item.mdd_median;
        const relimitRate = isCompanyMode
          ? cs.ever_relimit_mean
          : item.ever_relimit_rate;

        const card = document.createElement("button");
        card.type = "button";
        card.className = `lu-history-card ${selectedGroupKey === item.group_key ? "selected" : ""}`;
        card.innerHTML = `
          <div class="lu-history-card-head">
            <span class="lu-history-card-title">${label}</span>
            <span class="lu-history-card-meta">${formatInt(item.samples)} 次 / ${formatInt(item.stocks)} 股</span>
          </div>
          <div class="lu-history-card-grid">
            <div><span class="lu-metric-k">收益均值/中位</span><span class="lu-metric-v ${pctToneClass(medRet)}">${formatSignedPct(meanRet)} / ${formatSignedPct(medRet)}</span></div>
            <div><span class="lu-metric-k">市场超额中位</span><span class="lu-metric-v ${pctToneClass(mktExcess)}">${formatSignedPct(mktExcess)}</span></div>
            <div><span class="lu-metric-k">最大涨 / 回撤</span><span class="lu-metric-v">${formatSignedPct(mfeMed)} / ${formatUnsignedPct(mddMed)}</span></div>
            <div><span class="lu-metric-k">再次涨停率</span><span class="lu-metric-v">${formatUnsignedPct(relimitRate)}</span></div>
          </div>
        `;
        card.onclick = () => {
          selectedGroupKey = item.group_key;
          renderGroupCards();
          loadGroupSamples(item.group_key, label, 0);
        };
        leftScroll.append(card);
      }
    };

    renderGroupCards();
    const firstLabel =
      BOARDS[groups[0].group_key] ||
      HISTORY_GROUP_LABELS[groups[0].group_key] ||
      localizeText(groups[0].group_key);
    loadGroupSamples(groups[0].group_key, firstLabel, 0);
  }

  const refresh = () => {
    dailyBoardFilter = null;
    dailyBoardSymbolSet = null;
    syncFilters(activeTab);
    load();
  };

  const onDailySortChange = () => {
    if (activeTab === "daily" && dailyRawResult) {
      renderDailySplit(0, appState.tradeDate, controller?.signal);
    }
  };
  dailySort.addEventListener("change", onDailySortChange);

  const controls = [
    trackingSort,
    ageMin,
    ageMax,
    board,
    streakFilter,
    oneWordFilter,
    reviewFilter,
    change,
    fromDate,
    untilDate,
    group,
    statUnit,
    researchView,
    historyClockMode,
    horizon,
  ];
  for (const el of controls) el.addEventListener("change", refresh);
  const unbindDate = subscribe("date-changing", refresh);
  const unbindData = subscribe("business-data-updated", refresh);
  refresh();

  return {
    unmount() {
      controller?.abort();
      historySampleController?.abort();
      dailyBoardController?.abort();
      destroyActiveDetail();
      unbindDate();
      unbindData();
      dailySort.removeEventListener("change", onDailySortChange);
      for (const el of controls) el.removeEventListener("change", refresh);
      root.classList.remove("lu-page-root");
    },
  };
}
