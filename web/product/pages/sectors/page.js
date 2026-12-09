/**
 * 板块研究主工作台：
 * - 左栏：行业/概念联合全目录（379+ 板块全部可达，支持类型切换、搜索、服务端排序与分页）
 * - 右栏：选中板块 Native 概况 + 历史强度/DQ5 图表 + 成员/轮动/重叠/证据 4 标签
 */

import { SeriesChart } from "../../charts/series-chart.js";
import { renderDataTable } from "../../components/data-table.js";
import { createEvidenceBlock } from "../../components/evidence.js";
import { createStatusView } from "../../components/status-view.js";
import { createTabBar } from "../../components/tabs.js";
import {
  changeToneClass,
  displayBoardName,
  displayStockCode,
  displayStockName,
  formatInt,
  formatPercent,
  formatPercentagePoint,
  formatRankScore,
  formatRawPrice,
  normalizeSourceSymbol,
  toFiniteNumber,
} from "../../core/format.js";
import {
  boardKindLabel,
  reasonLabel,
  riskLabel,
  scenarioLabel,
  sectorMaturityDescription,
  statusLabel,
  statusTagClass,
} from "../../core/labels.js";
import {
  navigateTo,
  navigateToSector,
  navigateToStock,
} from "../../core/router.js";
import { requestRead } from "../../core/api.js";
import { appState, getPageState, rememberPageState } from "../../core/state.js";
import {
  fetchSectorDirectory,
  fetchSectorMembers,
  fetchSectorOverlapForBoard,
  fetchSectorPulseHistory,
  fetchSectorRotation,
} from "./data.js";

export function mount(root, routeContext) {
  let destroyed = false;
  let dirCtrl = null;
  let detailCtrl = null;
  let chart = null;

  const saved = getPageState("sectors");
  const hasIncomingBoard = Boolean(routeContext.params.boardId);
  const state = {
    boardKind: hasIncomingBoard
      ? routeContext.params.boardKind || ""
      : saved.boardKind || "",
    search: hasIncomingBoard ? "" : saved.search || "",
    sortBy: saved.sortBy || "rs5",
    sortDir: saved.sortDir || "desc",
    offset: hasIncomingBoard ? 0 : saved.offset || 0,
    limit: saved.limit || 50,
    selected: hasIncomingBoard
      ? {
          board_kind: routeContext.params.boardKind || "INDUSTRY",
          board_id: routeContext.params.boardId,
        }
      : saved.selected || null,
    detailTab: routeContext.params.tab || "members",
    memberOffset: 0,
    dirItems: [],
    dirTotal: 0,
    selectedDetailRow: null,
    rotationData: null,
    pulseData: null,
    membersData: null,
    overlapData: null,
  };
  if (hasIncomingBoard) {
    rememberPageState("sectors", {
      boardKind: state.boardKind,
      search: "",
      offset: 0,
      selected: state.selected,
    });
  }

  root.innerHTML = "";

  // 页面顶部栏（仅保留简洁标题与默认排序口径说明）
  const header = document.createElement("div");
  header.className = "page-header";
  header.innerHTML =
    '<div class="page-header-left"><h1 class="page-title">板块研究</h1><span class="page-subtitle">行业与概念联合目录 · 默认按系统计算板块强度（RS5 位次）降序</span></div>';

  // 主体左右分栏
  const split = document.createElement("div");
  split.className = "sectors-split";

  // 左栏：目录表（顶部紧邻放置「全部/行业/概念」分类切换与中文名称搜索框）
  const leftPanel = document.createElement("div");
  leftPanel.className = "panel sectors-left-panel";

  const leftToolbar = document.createElement("div");
  leftToolbar.className = "sectors-left-toolbar";

  const kindTabs = createTabBar({
    tabs: [
      { id: "", label: "全部" },
      { id: "INDUSTRY", label: "行业" },
      { id: "CONCEPT", label: "概念" },
    ],
    activeId: state.boardKind,
    onChange: (id) => {
      state.boardKind = id;
      state.offset = 0;
      rememberPageState("sectors", { boardKind: id, offset: 0 });
      loadDirectory();
    },
  });

  const searchInput = document.createElement("input");
  searchInput.type = "search";
  searchInput.className = "input-sm sectors-search-input";
  searchInput.placeholder = "按板块中文名称筛选…";
  searchInput.setAttribute("aria-label", "按板块中文名称筛选");
  searchInput.value = state.search;
  let searchTimer = null;
  searchInput.addEventListener("input", () => {
    clearTimeout(searchTimer);
    searchTimer = setTimeout(() => {
      state.search = searchInput.value.trim();
      state.offset = 0;
      rememberPageState("sectors", { search: state.search, offset: 0 });
      loadDirectory();
    }, 200);
  });

  leftToolbar.append(kindTabs.el, searchInput);

  const leftBody = document.createElement("div");
  leftBody.id = "sectors-dir-host";
  leftPanel.append(leftToolbar, leftBody);

  // 右栏：选中板块详情
  const rightPanel = document.createElement("div");
  rightPanel.className = "sectors-right-panel";

  const summaryPanel = document.createElement("div");
  summaryPanel.className = "panel";
  const summaryHeader = document.createElement("div");
  summaryHeader.className = "panel-header";
  const summaryTitle = document.createElement("h3");
  summaryTitle.className = "panel-title";
  summaryTitle.textContent = "请选择左侧板块";
  const summaryBadges = document.createElement("div");
  summaryBadges.className = "panel-tools";
  summaryHeader.append(summaryTitle, summaryBadges);
  const summaryMetrics = document.createElement("div");
  summaryMetrics.className = "panel-body";
  const themeLinks = document.createElement("div");
  themeLinks.className = "panel-tools";
  summaryPanel.append(summaryHeader, summaryMetrics, themeLinks);

  // 中部历史图表
  const chartPanel = document.createElement("div");
  chartPanel.className = "panel";
  const chartHead = document.createElement("div");
  chartHead.className = "panel-header";
  chartHead.innerHTML =
    '<h3 class="panel-title">板块演变（RS5 / RS20 相对强度与 DQ5）</h3><span class="panel-meta">仅按真实业务日绘制，缺口断线</span>';
  const chartHost = document.createElement("div");
  chartHost.className = "sector-chart-host";
  chartPanel.append(chartHead, chartHost);

  // 底部 4 标签
  const tabPanel = document.createElement("div");
  tabPanel.className = "panel";
  const tabHeader = document.createElement("div");
  tabHeader.className = "panel-header";
  const detailTabs = createTabBar({
    tabs: [
      { id: "members", label: "成员股票" },
      { id: "rotation", label: "演变与轮动" },
      { id: "compare", label: "重叠与关联" },
      { id: "evidence", label: "口径与证据" },
    ],
    activeId: state.detailTab,
    onChange: (id) => {
      state.detailTab = id;
      renderDetailTab();
    },
  });
  tabHeader.appendChild(detailTabs.el);
  const tabBody = document.createElement("div");
  tabBody.className = "panel-body";
  tabPanel.append(tabHeader, tabBody);

  rightPanel.append(summaryPanel, chartPanel, tabPanel);
  split.append(leftPanel, rightPanel);
  root.append(header, split);

  chart = new SeriesChart(chartHost, { yMin: 0, yMax: 100 });

  function getSelectedRow() {
    if (!state.selected) return null;
    const dirMatch = state.dirItems.find(
      (b) =>
        b.board_kind === state.selected.board_kind &&
        String(b.board_id) === String(state.selected.board_id),
    );
    if (dirMatch) return dirMatch;
    if (
      state.selectedDetailRow &&
      state.selectedDetailRow.board_kind === state.selected.board_kind &&
      String(state.selectedDetailRow.board_id) ===
        String(state.selected.board_id)
    ) {
      return state.selectedDetailRow;
    }
    return state.selected;
  }

  function renderDirectoryTable(
    loading = false,
    error = null,
    { scrollSelected = false } = {},
  ) {
    if (error) {
      renderDataTable(leftBody, {
        loading: false,
        rows: [],
        emptyState: {
          kind: "error",
          title: "板块目录读取失败",
          detail: error.message,
          actionLabel: "重试",
          onAction: loadDirectory,
        },
      });
      return;
    }

    const selKey = state.selected
      ? `${state.selected.board_kind}:${state.selected.board_id}`
      : null;

    // 若目标板块不在当前分页中且已有完整详情行，则置顶展示并高亮，保证左右视图严格一致
    const inDir =
      selKey !== null &&
      state.dirItems.some((b) => `${b.board_kind}:${b.board_id}` === selKey);
    const pinnedRow =
      !loading &&
      !inDir &&
      state.selectedDetailRow &&
      selKey ===
        `${state.selectedDetailRow.board_kind}:${state.selectedDetailRow.board_id}`
        ? state.selectedDetailRow
        : null;
    const displayRows = pinnedRow
      ? [pinnedRow, ...state.dirItems]
      : state.dirItems;

    renderDataTable(leftBody, {
      loading,
      rows: displayRows,
      total: state.dirTotal,
      offset: state.offset,
      limit: state.limit,
      sortBy: state.sortBy,
      sortDir: state.sortDir,
      selectedKey: selKey,
      getRowKey: (b) => `${b.board_kind}:${b.board_id}`,
      maxHeight: "calc(100vh - 205px)",
      columns: [
        {
          key: "name",
          label: "板块名称",
          sticky: true,
          render: (b) => {
            const box = document.createElement("div");
            const nm = document.createElement("span");
            nm.style.fontWeight = "600";
            nm.textContent = displayBoardName(b);
            const kd = document.createElement("span");
            kd.className = "tag";
            kd.style.marginLeft = "6px";
            kd.textContent = boardKindLabel(b.board_kind);
            box.append(nm, kd);
            if (pinnedRow && b === pinnedRow) {
              const pin = document.createElement("span");
              pin.className = "tag tag-accent";
              pin.style.marginLeft = "4px";
              pin.textContent = "已定位";
              box.appendChild(pin);
            }
            return box;
          },
        },
        {
          key: "rs5",
          label: "5日强度",
          numeric: true,
          sortable: true,
          render: (b) =>
            formatRankScore(b.rs5_pct ?? b.rs5_rank_pct ?? b.rs5_percentile),
        },
        {
          key: "dq5",
          label: "动量变化",
          numeric: true,
          sortable: true,
          render: (b) => formatPercentagePoint(b.dq5 ?? b.dq5_delta),
        },
        {
          key: "breadth",
          label: "MA20宽度",
          numeric: true,
          sortable: true,
          render: (b) =>
            formatPercent(
              b.ma20_width ??
                b.breadth ??
                b.ma20_breadth_ratio ??
                b.breadth_ratio,
              {
                signed: false,
              },
            ),
        },
        {
          key: "risk",
          label: "风险",
          render: (b) => {
            const lv = b.exhaustion_level || b.risk_level || "UNKNOWN";
            const tag = document.createElement("span");
            tag.className = statusTagClass(lv);
            tag.textContent = riskLabel(lv);
            return tag;
          },
        },
      ],
      onSort: (colKey, dir) => {
        state.sortBy = colKey;
        state.sortDir = dir;
        state.offset = 0;
        rememberPageState("sectors", {
          sortBy: colKey,
          sortDir: dir,
          offset: 0,
        });
        loadDirectory();
      },
      onRowClick: (b) => {
        selectBoard(b);
      },
      onPageChange: (nextOffset, nextLimit) => {
        state.offset = nextOffset;
        state.limit = nextLimit;
        rememberPageState("sectors", { offset: nextOffset, limit: nextLimit });
        loadDirectory();
      },
    });

    if (scrollSelected && selKey) {
      requestAnimationFrame(() => {
        const selectedTr = leftBody.querySelector("tr.selected");
        if (selectedTr && typeof selectedTr.scrollIntoView === "function") {
          selectedTr.scrollIntoView({ block: "nearest" });
        }
      });
    }
  }

  function renderSelectedSummary() {
    const b = getSelectedRow();
    summaryMetrics.innerHTML = "";
    summaryBadges.innerHTML = "";
    if (!b) {
      summaryTitle.textContent = "请选择左侧板块";
      summaryMetrics.appendChild(
        createStatusView({
          kind: "empty",
          inline: true,
          title: "点击左侧任意行业或概念查看详情",
        }),
      );
      return;
    }

    summaryTitle.textContent = displayBoardName(b);
    const kindTag = document.createElement("span");
    kindTag.className = "tag tag-accent";
    kindTag.textContent = boardKindLabel(b.board_kind);
    const nonPitTag = document.createElement("span");
    nonPitTag.className = "tag tag-warn";
    nonPitTag.textContent = "当前快照（后验回看）";
    summaryBadges.append(kindTag, nonPitTag);

    const strip = document.createElement("div");
    strip.className = "metric-strip";
    const cards = [
      [
        "5日强度同类位次 (RS5)",
        formatRankScore(b.rs5_pct ?? b.rs5_rank_pct ?? b.rs5_percentile),
        "同类型全集分母",
      ],
      [
        "20日强度同类位次 (RS20)",
        formatRankScore(b.rs20_pct ?? b.rs20_rank_pct ?? b.rs20_percentile),
        "同类型全集分母",
      ],
      [
        "5日动量变化 (DQ5)",
        formatPercentagePoint(b.dq5 ?? b.dq5_delta),
        "前序不足时为空",
      ],
      [
        "20日均线宽度 (MA20)",
        formatPercent(
          b.ma20_width ?? b.breadth ?? b.ma20_breadth_ratio ?? b.breadth_ratio,
          {
            signed: false,
          },
        ),
        `有效成员 ${formatInt(b.member_count ?? b.evaluable_member_count)}`,
      ],
      [
        "所处阶段",
        statusLabel(
          b.display_maturity ||
            b.effective_maturity ||
            b.maturity_stage ||
            "NONE",
        ),
        `正式资格：${statusLabel(b.eligibility_status || b.formal_status || "UNKNOWN")}`,
      ],
      [
        "衰竭 / 风险",
        riskLabel(b.exhaustion_level || b.risk_level || "UNKNOWN"),
        "独立风险族",
      ],
    ];
    for (const [k, v, sub] of cards) {
      const card = document.createElement("div");
      card.className = "metric-card";
      card.innerHTML = `<div class="metric-label">${k}</div><div class="metric-value">${v}</div><div class="metric-sub">${sub}</div>`;
      strip.appendChild(card);
    }
    summaryMetrics.appendChild(strip);
    const limitFeedback = state.membersData?.members?.limit_up_feedback;
    if (limitFeedback) {
      summaryMetrics.append(
        createEvidenceBlock({
          summary: "板块成员涨停反馈",
          rows: [
            ["已确认涨停证券", limitFeedback.count],
            ["所选快照成员数", limitFeedback.member_count],
            ["涨停判定覆盖", statusLabel(limitFeedback.status)],
            ["成员时间质量", statusLabel(limitFeedback.membership_quality)],
          ],
        }),
      );
    }

    // 板块风险判定与外部健康因素拆解（2 列直观卡片）
    const makeFactorRow = (name, desc, badgeText, badgeClass = "tag") => {
      const item = document.createElement("div");
      item.className = "factor-item";
      const left = document.createElement("div");
      left.className = "factor-left";
      const nm = document.createElement("div");
      nm.className = "factor-name";
      nm.textContent = name;
      const ds = document.createElement("div");
      ds.className = "factor-desc";
      ds.textContent = desc;
      left.append(nm, ds);
      const right = document.createElement("div");
      right.className = "factor-right";
      const tag = document.createElement("span");
      tag.className = badgeClass;
      tag.textContent = badgeText;
      right.appendChild(tag);
      item.append(left, right);
      return item;
    };

    const explainGrid = document.createElement("div");
    explainGrid.className = "explain-grid explain-grid-2";
    explainGrid.style.marginTop = "10px";

    // 卡片 1：高位衰竭风险判定依据
    const exhCard = document.createElement("div");
    exhCard.className = "explain-card";
    const exhLv = String(
      b.exhaustion_level || b.risk_level || "UNKNOWN",
    ).toUpperCase();
    const prevExh = String(b.prev_exhaustion_level || "").toUpperCase();

    const exhHead = document.createElement("div");
    exhHead.className = "explain-card-head";
    const exhTitle = document.createElement("span");
    exhTitle.className = "explain-card-title";
    exhTitle.textContent = "一、板块高位衰竭风险判定依据";
    const exhBadges = document.createElement("div");
    exhBadges.className = "factor-right";
    if (
      prevExh &&
      prevExh !== "UNKNOWN" &&
      exhLv !== "UNKNOWN" &&
      prevExh !== exhLv
    ) {
      const chgTag = document.createElement("span");
      chgTag.className = "tag";
      chgTag.textContent = `前日 ${riskLabel(prevExh)} → 今日`;
      exhBadges.appendChild(chgTag);
    }
    const exhBadge = document.createElement("span");
    exhBadge.className = statusTagClass(exhLv);
    exhBadge.textContent = riskLabel(exhLv);
    exhBadges.appendChild(exhBadge);
    exhHead.append(exhTitle, exhBadges);

    const rs20Val = toFiniteNumber(
      b.rs20_pct ?? b.rs20_rank_pct ?? b.rs20_percentile,
    );
    const dq5Val = toFiniteNumber(b.dq5 ?? b.dq5_delta);
    const bd3Val = toFiniteNumber(b.breadth_delta3);

    const exhConcl = document.createElement("div");
    exhConcl.className = "explain-conclusion";
    if (exhLv === "HIGH") {
      exhConcl.textContent =
        "当前判定为「高风险」：板块已处高位（RS20 ≥ 80），同时 5 日强度位次较 3 日前明显回落（DQ5 ≤ -5 个百分点）且近 3 日上涨占比变化收缩（breadth_delta3 ≤ -5 个百分点），高位退潮迹象明显。";
    } else if (exhLv === "MEDIUM") {
      exhConcl.textContent =
        "当前判定为「中风险」：板块已处高位（RS20 ≥ 80），且 5 日强度位次较 3 日前转弱（DQ5 < 0），但尚未出现上涨占比大幅收缩，属于高位降温预警。";
    } else if (exhLv === "LOW") {
      const lowReason = b.exhaustion_reason
        ? reasonLabel(b.exhaustion_reason)
        : rs20Val !== null && rs20Val < 80
          ? "板块尚未达到高位区（RS20 < 80），暂不构成高位衰竭"
          : "板块 5 日强度位次未转负，暂未出现高位衰竭迹象";
      exhConcl.textContent = `当前判定为「低风险」：${lowReason}。`;
    } else {
      const unkReason = b.exhaustion_reason
        ? reasonLabel(b.exhaustion_reason)
        : "部分历史强度或宽度指标缺失";
      exhConcl.textContent = `当前风险「无法判断」：${unkReason}。系统不猜低风险，缺项补齐后自动判定。`;
    }

    const exhFactors = document.createElement("div");
    exhFactors.className = "factor-list";
    exhFactors.appendChild(
      makeFactorRow(
        "1. 是否已处高位（RS20 位次 ≥ 80）",
        `当前 20 日强度同类位次：${rs20Val !== null ? formatRankScore(rs20Val) : "缺失"}（达到 80 即进入高位警戒区）`,
        rs20Val === null ? "数据缺失" : rs20Val >= 80 ? "已处高位" : "未达高位",
        rs20Val === null
          ? "tag tag-warn"
          : rs20Val >= 80
            ? "tag tag-warn"
            : "tag tag-down",
      ),
    );
    exhFactors.appendChild(
      makeFactorRow(
        "2. 5 日强度位次 3 日变化（DQ5）",
        `RS5 同类位次较 3 个交易日前变化：${dq5Val !== null ? formatPercentagePoint(dq5Val) : "缺失"}（< 0 触发中风险，≤ -5 个百分点满足高风险条件）`,
        dq5Val === null
          ? "数据缺失"
          : dq5Val <= -5
            ? "明显掉头"
            : dq5Val < 0
              ? "开始转弱"
              : "保持向上",
        dq5Val === null
          ? "tag tag-warn"
          : dq5Val <= -5
            ? "tag tag-err"
            : dq5Val < 0
              ? "tag tag-warn"
              : "tag tag-down",
      ),
    );
    exhFactors.appendChild(
      makeFactorRow(
        "3. 近 3 日上涨占比变化（breadth_delta3）",
        `近 3 个交易日成分股上涨占比变化：${bd3Val !== null ? formatPercentagePoint(bd3Val * 100) : "缺失"}（下降 ≥ 5 个百分点，即 ≤ -5 个百分点说明参与面明显收缩）`,
        bd3Val === null
          ? "数据缺失"
          : bd3Val <= -0.05
            ? "明显收缩"
            : bd3Val < 0
              ? "小幅回落"
              : "保持扩散",
        bd3Val === null
          ? "tag tag-warn"
          : bd3Val <= -0.05
            ? "tag tag-err"
            : bd3Val < 0
              ? "tag tag-warn"
              : "tag tag-down",
      ),
    );
    exhCard.append(exhHead, exhConcl, exhFactors);

    // 卡片 2：板块所处阶段与外部健康因素
    const extCard = document.createElement("div");
    extCard.className = "explain-card";
    const maturity = String(
      b.display_maturity || b.effective_maturity || b.maturity_stage || "NONE",
    ).toUpperCase();

    const extHead = document.createElement("div");
    extHead.className = "explain-card-head";
    const extTitle = document.createElement("span");
    extTitle.className = "explain-card-title";
    extTitle.textContent = "二、板块所处阶段与外部健康因素";
    const matBadge = document.createElement("span");
    matBadge.className =
      maturity === "CONFIRMED"
        ? "tag tag-accent"
        : maturity === "WARM" || maturity === "PREWATCH"
          ? "tag tag-warn"
          : "tag";
    matBadge.textContent = statusLabel(maturity);
    extHead.append(extTitle, matBadge);

    const extConcl = document.createElement("div");
    extConcl.className = "explain-conclusion";
    const extraReason = b.reason_code
      ? `（补充原因：${reasonLabel(b.reason_code)}）`
      : "";
    extConcl.textContent = `${sectorMaturityDescription(maturity)}${extraReason}`;

    const extFactors = document.createElement("div");
    extFactors.className = "factor-list";

    const top1 = toFiniteNumber(b.top1_concentration);
    const top3 = toFiniteNumber(b.top3_concentration);
    const concText =
      top1 !== null || top3 !== null
        ? `前1股占 ${formatPercent(top1, { signed: false })}，前3股占 ${formatPercent(top3, { signed: false })}（占比过高说明只靠少数龙头硬撑）`
        : "当前无集中度数值";
    extFactors.appendChild(
      makeFactorRow(
        "领涨集中度（是否只靠龙头硬撑）",
        concText,
        statusLabel(
          b.concentration_status || (top3 !== null ? "AVAILABLE" : "UNKNOWN"),
        ),
        statusTagClass(b.concentration_status || ""),
      ),
    );

    const ma20W = toFiniteNumber(b.ma20_width ?? b.breadth);
    const ma20D3 = toFiniteNumber(b.ma20_delta3);
    const amrMed = toFiniteNumber(b.amr20_median);
    const emgMap = {
      HIGH: "强萌芽",
      MEDIUM: "中等萌芽",
      LOW: "弱萌芽",
      NONE: "无萌芽",
      UNKNOWN: "萌芽未知",
    };
    const emgKey = String(b.emergence_level || "").toUpperCase();
    extFactors.appendChild(
      makeFactorRow(
        "参与面与资金活跃度",
        `站上20日线占比 ${formatPercent(ma20W, { signed: false })}（近3日 ${ma20D3 !== null ? formatPercent(ma20D3, { signed: true }) : "—"}）；中位20日量比 ${amrMed !== null ? amrMed.toFixed(2) + "x" : "—"}`,
        emgMap[emgKey] || "常规观察",
        emgKey === "HIGH"
          ? "tag tag-accent"
          : emgKey === "MEDIUM"
            ? "tag tag-warn"
            : "tag",
      ),
    );

    const actCnt = b.actual_quote_count;
    const suspCnt = b.suspended_count;
    const memCnt = b.member_count ?? b.evaluable_member_count;
    const covText =
      memCnt != null
        ? `共 ${formatInt(memCnt)} 只成分股（正常交易 ${formatInt(actCnt)}、停牌 ${formatInt(suspCnt)}）`
        : "成员覆盖统计暂缺";
    extFactors.appendChild(
      makeFactorRow(
        "安全状态与成员行情覆盖",
        `${covText}${b.safety_reason ? `；安全说明：${reasonLabel(b.safety_reason)}` : ""}`,
        statusLabel(b.safety_state || "UNKNOWN"),
        statusTagClass(b.safety_state || ""),
      ),
    );

    extCard.append(extHead, extConcl, extFactors);
    explainGrid.append(exhCard, extCard);
    summaryMetrics.appendChild(explainGrid);
  }

  function renderChartFromRotation() {
    const days =
      state.rotationData?.native_history ||
      state.rotationData?.board_day_facts ||
      [];
    if (!Array.isArray(days) || days.length === 0) {
      chart.setData({ labels: [], series: [] });
      return;
    }
    const sorted = [...days].sort((a, b) =>
      String(a.trade_date || "").localeCompare(String(b.trade_date || "")),
    );
    const labels = sorted.map((d) => d.trade_date);
    chart.setData({
      labels,
      series: [
        {
          name: "RS5位次",
          color: "#275a91",
          values: sorted.map((d) =>
            toFiniteNumber(d.rs5_pct ?? d.rs5_rank_pct ?? d.rs5_percentile),
          ),
        },
        {
          name: "RS20位次",
          color: "#9333ea",
          values: sorted.map((d) =>
            toFiniteNumber(d.rs20_pct ?? d.rs20_rank_pct ?? d.rs20_percentile),
          ),
        },
        {
          name: "MA20宽度(%)",
          color: "#1d7750",
          values: sorted.map((d) => {
            const w = toFiniteNumber(d.ma20_width ?? d.breadth);
            return w !== null ? w * 100 : null;
          }),
        },
      ],
    });
  }

  async function renderDetailTab() {
    tabBody.innerHTML = "";
    const b = getSelectedRow();
    if (!b) return;

    if (state.detailTab === "members") {
      const mData = state.membersData;
      if (!mData) {
        tabBody.appendChild(
          createStatusView({ kind: "loading", title: "正在加载板块成员股票…" }),
        );
        return;
      }
      const list =
        mData.members?.items ||
        mData.results?.stock_priority_items ||
        mData.results?.items ||
        mData.results?.stocks ||
        [];
      const total =
        mData.members?.total ??
        mData.results?.stock_priority_total ??
        mData.results?.total ??
        list.length;
      const mBlock = mData.members || {};
      const mUnavailable = mBlock.status === "UNAVAILABLE";
      const filteredBj = Number(mBlock.filtered_bj_count || 0);
      const snapId = mBlock.snapshot_id;
      const pitTag = mBlock.pit_status || "NON_PIT";
      if (mUnavailable) {
        tabBody.appendChild(
          createStatusView({
            kind: "not_computed",
            title: "该研究日缺少可证明的成员快照绑定",
            detail:
              mBlock.reason ||
              "严格遵守防前视原则，不以最新现行成员快照冒充该历史研究日成员。",
          }),
        );
        return;
      }
      const noteBar = document.createElement("div");
      noteBar.className = "text-xs text-muted";
      noteBar.style.marginBottom = "6px";
      const snapText = snapId ? `绑定成员快照 #${snapId}（${pitTag}）` : "";
      const bjText =
        filteredBj > 0
          ? `；已按展示规则过滤非正式研究池的北交所成员 ${filteredBj} 只（底层 PG 成员快照与算法分母保持原样）`
          : "";
      noteBar.textContent = `${snapText}，沪深主板、创业板与科创板同级参与正式研究${bjText}。`;
      tabBody.appendChild(noteBar);
      const memTableHost = document.createElement("div");
      tabBody.appendChild(memTableHost);

      renderDataTable(memTableHost, {
        rows: list,
        total,
        offset: state.memberOffset,
        limit: 50,
        maxHeight: "340px",
        emptyState: {
          kind: "empty",
          title: "当前板块暂无匹配成员记录",
          detail: "可核对当前研究日与成员快照覆盖。",
        },
        columns: [
          {
            key: "name",
            label: "证券名称 / 代码",
            sticky: true,
            render: (s) => {
              const sym = normalizeSourceSymbol(s);
              const wrap = document.createElement("div");
              const btn = document.createElement("button");
              btn.type = "button";
              btn.className = "link-btn";
              btn.textContent = displayStockName(s);
              btn.addEventListener("click", () =>
                navigateToStock(sym, {
                  from: "sectors",
                  boardKind: b.board_kind,
                  boardId: b.board_id,
                }),
              );
              const code = document.createElement("span");
              code.className = "text-muted mono text-sm";
              code.style.marginLeft = "6px";
              code.textContent = displayStockCode(s);
              wrap.append(btn, code);
              return wrap;
            },
          },
          {
            key: "close",
            label: "未复权收",
            numeric: true,
            render: (s) => formatRawPrice(s.raw_close ?? s.close),
          },
          {
            key: "pct",
            label: "涨跌",
            numeric: true,
            render: (s) => {
              const v = s.raw_pct_chg ?? s.pct_chg ?? s.return_1d;
              const sp = document.createElement("span");
              sp.className = changeToneClass(v);
              // 后端 raw_pct_chg=(close-preclose)/preclose 明确为小数比例
              sp.textContent = formatPercent(v, {
                alreadyPercent: false,
              });
              return sp;
            },
          },
          {
            key: "rps20",
            label: "20日相对强度(RPS20)",
            numeric: true,
            render: (s) => formatRankScore(s.rps20 ?? s.rps_20),
          },
          {
            key: "limit_up_feedback",
            label: "涨停专题",
            render(row) {
              if (row.limit_up_feedback !== "CONFIRMED") return "—";
              const button = document.createElement("button");
              button.type = "button";
              button.textContent = "已确认涨停";
              button.onclick = (event) => {
                event.stopPropagation();
                navigateTo("limit-up", {
                  symbol: row.source_symbol,
                  tradeDate: mData.trade_date,
                });
              };
              return button;
            },
          },
          {
            key: "scenario",
            label: "正式场景 / 范围",
            render: (s) => {
              if (s.formal_research_eligible === false) {
                const tag = document.createElement("span");
                tag.className = "tag tag-warn";
                tag.textContent = s.out_of_scope_label || "范围外（基础可读）";
                return tag;
              }
              return scenarioLabel(
                s.primary_scenario || s.scenario_type || s.d2_state || "NONE",
              );
            },
          },
          {
            key: "risk",
            label: "风险",
            render: (s) => {
              if (s.formal_research_eligible === false) {
                const tag = document.createElement("span");
                tag.className = "tag";
                tag.textContent = "不适用（范围外）";
                return tag;
              }
              const lv = s.risk_level || s.stock_risk_level || "UNKNOWN";
              const tag = document.createElement("span");
              tag.className = statusTagClass(lv);
              tag.textContent = riskLabel(lv);
              return tag;
            },
          },
        ],
        onRowClick: (s) =>
          navigateToStock(normalizeSourceSymbol(s), {
            from: "sectors",
            boardKind: b.board_kind,
            boardId: b.board_id,
          }),
        onPageChange: (nextOffset) => {
          state.memberOffset = nextOffset;
          loadSelectedBoard(b, { onlyMembers: true });
        },
      });
      return;
    }

    if (state.detailTab === "rotation") {
      const rot = state.rotationData;
      const pulse = state.pulseData;
      const episodes = rot?.episodes || [];
      tabBody.appendChild(
        createEvidenceBlock({
          summary: `正式轮动 Rotation（独立事实：${episodes.length} 条 Episode）`,
          open: true,
          rows: [
            ["轮动状态", statusLabel(rot?.status || "UNKNOWN")],
            [
              "说明原因",
              rot?.reason ||
                (episodes.length === 0
                  ? "当前无 ACCEPTED 正式轮动周期（不以 PULSE 替代）"
                  : "存在正式轮动周期"),
            ],
            ["已记录业务日数", formatInt(rot?.board_day_facts?.length || 0)],
          ],
        }),
      );
      const pulseRows = pulse?.history || pulse?.sessions || pulse?.items || [];
      const spacer = document.createElement("div");
      spacer.style.height = "8px";
      tabBody.appendChild(spacer);
      tabBody.appendChild(
        createEvidenceBlock({
          summary: `来源级 PULSE 历史演变（独立泳道：${pulseRows.length} 个会话）`,
          open: true,
          rows:
            pulseRows.length > 0
              ? pulseRows
                  .slice(-8)
                  .map((p) => [
                    p.session_date || p.trade_date || "会话",
                    `${statusLabel(p.pulse_status || p.status)} · 成员变化 ${formatInt(p.member_delta ?? p.new_count)}`,
                  ])
              : [["状态", statusLabel(pulse?.status || "NOT_COMPUTED")]],
        }),
      );
      return;
    }

    if (state.detailTab === "compare") {
      if (!state.overlapData) {
        tabBody.appendChild(
          createStatusView({
            kind: "loading",
            title: "正在按需加载该板块重叠关系…",
          }),
        );
        try {
          const ov = await fetchSectorOverlapForBoard({
            tradeDate: appState.tradeDate,
            boardKind: b.board_kind,
            boardId: b.board_id,
            signal: detailCtrl?.signal,
          });
          if (destroyed) return;
          state.overlapData = ov;
          renderDetailTab();
        } catch (err) {
          if (err?.name === "AbortError" || destroyed) return;
          tabBody.innerHTML = "";
          tabBody.appendChild(
            createStatusView({
              kind: "error",
              title: "重叠关系加载失败",
              detail: err.message,
            }),
          );
        }
        return;
      }
      const pairs =
        state.overlapData?.overlap?.pairs ||
        state.overlapData?.overlap?.items ||
        [];
      renderDataTable(tabBody, {
        rows: pairs.slice(0, 30),
        maxHeight: "300px",
        emptyState: {
          kind: "empty",
          title: "该板块无显著重叠边",
          detail: "主题簇仅说明成员重叠，不改变原板块独立事实。",
        },
        columns: [
          {
            key: "other",
            label: "关联板块",
            render: (p) => {
              const otherId =
                String(p.board_a_id) === String(b.board_id)
                  ? p.board_b_id
                  : p.board_a_id;
              const otherKind =
                String(p.board_a_id) === String(b.board_id)
                  ? p.board_b_kind
                  : p.board_a_kind;
              const otherName =
                String(p.board_a_id) === String(b.board_id)
                  ? p.board_b_name || otherId
                  : p.board_a_name || otherId;
              const btn = document.createElement("button");
              btn.type = "button";
              btn.className = "link-btn";
              btn.textContent = String(otherName);
              btn.addEventListener("click", () =>
                navigateToSector(otherKind || b.board_kind, otherId, {
                  from: "sectors",
                }),
              );
              return btn;
            },
          },
          {
            key: "jaccard",
            label: "Jaccard 重叠度",
            numeric: true,
            render: (p) =>
              formatPercent(p.jaccard_similarity ?? p.jaccard, {
                signed: false,
              }),
          },
          {
            key: "shared",
            label: "共享成员数",
            numeric: true,
            render: (p) => formatInt(p.shared_member_count ?? p.overlap_count),
          },
        ],
      });
      return;
    }

    // evidence
    tabBody.appendChild(
      createEvidenceBlock({
        summary: "板块原生口径、快照覆盖与机器标识",
        open: true,
        rows: [
          ["板块业务键", `${b.board_kind}:${b.board_id}`],
          ["板块名称", displayBoardName(b)],
          ["研究日期", appState.tradeDate],
          ["成员快照时态", "NON_PIT（TDX 当前分类快照）"],
          [
            "正式资格状态",
            statusLabel(b.eligibility_status || b.formal_status),
          ],
          ["健康/成熟度", statusLabel(b.maturity_stage || b.health_status)],
        ],
      }),
    );
  }

  async function loadSelectedBoard(b, { onlyMembers = false } = {}) {
    if (!b || !appState.tradeDate) return;
    if (detailCtrl) detailCtrl.abort();
    detailCtrl = new AbortController();
    const { signal } = detailCtrl;
    const gen = appState.dateGeneration;

    if (!onlyMembers) {
      const researchDate = appState.tradeDate;
      themeLinks.replaceChildren();
      requestRead("/api/product/catalysts/board", {
        params: {
          research_date: researchDate,
          board_kind: b.board_kind,
          board_native_id: b.board_id,
        },
        signal,
        cache: false,
      })
        .then((result) => {
          if (destroyed || signal.aborted || gen !== appState.dateGeneration)
            return;
          for (const theme of result.items) {
            const button = document.createElement("button");
            button.type = "button";
            button.className = "btn btn-sm";
            button.textContent = theme.name;
            button.title = theme.mechanism;
            button.onclick = () =>
              navigateTo("catalysts", {
                themeId: theme.theme_id,
                researchDate,
                tradeDate: researchDate,
              });
            themeLinks.append(button);
          }
        })
        .catch(() => {
          // 关联研究缺失不影响板块本身的行情与成员视图。
        });
      state.selectedDetailRow = null;
      state.rotationData = null;
      state.pulseData = null;
      state.membersData = null;
      state.overlapData = null;
      state.memberOffset = 0;
      renderSelectedSummary();
      renderDetailTab();
    }

    const tasks = [
      fetchSectorMembers({
        tradeDate: appState.tradeDate,
        boardKind: b.board_kind,
        boardId: b.board_id,
        limit: 50,
        offset: state.memberOffset,
        signal,
      }),
    ];
    if (!onlyMembers) {
      const inCurrentDir = state.dirItems.some(
        (item) =>
          item.board_kind === b.board_kind &&
          String(item.board_id) === String(b.board_id),
      );
      tasks.push(
        fetchSectorRotation({
          tradeDate: appState.tradeDate,
          boardKind: b.board_kind,
          boardId: b.board_id,
          signal,
        }),
        fetchSectorPulseHistory({
          tradeDate: appState.tradeDate,
          boardKind: b.board_kind,
          boardId: b.board_id,
          signal,
        }),
      );
      if (!inCurrentDir) {
        tasks.push(
          fetchSectorDirectory({
            tradeDate: appState.tradeDate,
            boardKind: b.board_kind,
            search: String(b.board_id),
            limit: 10,
            offset: 0,
            signal,
          }),
        );
      }
    }

    const settled = await Promise.allSettled(tasks);
    if (destroyed || gen !== appState.dateGeneration) return;

    let hydratedDetail = false;
    if (settled[0].status === "fulfilled") {
      state.membersData = settled[0].value;
      const memberNativeItem = state.membersData?.native?.items?.[0] || null;
      if (
        memberNativeItem &&
        state.selected &&
        memberNativeItem.board_kind === state.selected.board_kind &&
        String(memberNativeItem.board_id) === String(state.selected.board_id)
      ) {
        state.selectedDetailRow = memberNativeItem;
        if (!state.selected.board_name) {
          state.selected.board_name = memberNativeItem.board_name;
        }
        hydratedDetail = true;
      }
    }
    if (!onlyMembers && settled[1]?.status === "fulfilled") {
      state.rotationData = settled[1].value;
      renderChartFromRotation();
    }
    if (!onlyMembers && settled[2]?.status === "fulfilled") {
      state.pulseData = settled[2].value;
    }
    if (!onlyMembers && !hydratedDetail && settled[3]?.status === "fulfilled") {
      const lookupItems = settled[3].value?.native?.items || [];
      const exactRow =
        lookupItems.find(
          (item) =>
            item.board_kind === b.board_kind &&
            String(item.board_id) === String(b.board_id),
        ) || null;
      if (exactRow) {
        state.selectedDetailRow = exactRow;
        if (state.selected && !state.selected.board_name) {
          state.selected.board_name = exactRow.board_name;
        }
        hydratedDetail = true;
      }
    }
    if (hydratedDetail) {
      renderSelectedSummary();
      renderDirectoryTable(false, null, { scrollSelected: true });
    } else if (!onlyMembers && settled[0].status === "fulfilled") {
      renderSelectedSummary();
    }
    renderDetailTab();
  }

  function selectBoard(b) {
    state.selected = {
      board_kind: b.board_kind,
      board_id: b.board_id,
      board_name: b.board_name,
    };
    rememberPageState("sectors", { selected: state.selected });
    renderDirectoryTable(false);
    loadSelectedBoard(b);
  }

  async function loadDirectory() {
    if (!appState.tradeDate) return;
    if (dirCtrl) dirCtrl.abort();
    dirCtrl = new AbortController();
    const { signal } = dirCtrl;
    const gen = appState.dateGeneration;

    renderDirectoryTable(true);
    try {
      const res = await fetchSectorDirectory({
        tradeDate: appState.tradeDate,
        boardKind: state.boardKind,
        search: state.search,
        sortBy: state.sortBy,
        sortDir: state.sortDir,
        limit: state.limit,
        offset: state.offset,
        signal,
      });
      if (destroyed || gen !== appState.dateGeneration) return;

      state.dirItems = res?.native?.items || [];
      state.dirTotal = res?.native?.total_count ?? state.dirItems.length;

      // 无选中对象时自动选当前页首个合法板块
      if (!state.selected && state.dirItems.length > 0) {
        state.selected = {
          board_kind: state.dirItems[0].board_kind,
          board_id: state.dirItems[0].board_id,
          board_name: state.dirItems[0].board_name,
        };
      }
      renderDirectoryTable(false, null, { scrollSelected: true });
      if (state.selected) {
        loadSelectedBoard(getSelectedRow());
      } else {
        renderSelectedSummary();
      }
    } catch (err) {
      if (err?.name === "AbortError" || destroyed) return;
      renderDirectoryTable(false, err);
    }
  }

  loadDirectory();

  return {
    updateContext(nextCtx) {
      if (nextCtx?.params?.boardId) {
        const nextKind = nextCtx.params.boardKind || "";
        state.boardKind = nextKind;
        state.search = "";
        state.offset = 0;
        searchInput.value = "";
        kindTabs.setActive(state.boardKind, { silent: true });
        state.selected = {
          board_kind: nextCtx.params.boardKind || "INDUSTRY",
          board_id: nextCtx.params.boardId,
        };
        state.selectedDetailRow = null;
        if (nextCtx.params.tab) {
          state.detailTab = nextCtx.params.tab;
          detailTabs.setActive(state.detailTab, { silent: true });
        }
        rememberPageState("sectors", {
          boardKind: state.boardKind,
          search: "",
          offset: 0,
          selected: state.selected,
        });
        loadDirectory();
      }
    },
    onDateChanged() {
      loadDirectory();
    },
    unmount() {
      destroyed = true;
      clearTimeout(searchTimer);
      if (dirCtrl) dirCtrl.abort();
      if (detailCtrl) detailCtrl.abort();
      chart?.destroy();
    },
  };
}
