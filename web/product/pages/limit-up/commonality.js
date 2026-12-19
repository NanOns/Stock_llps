/**
 * 涨停专题「市场共性」与「当日聚集方向条」前端模块：
 * 1. 当日聚集方向条：紧凑占位、无页面跳动、点击在当前列表筛选板块，不误触跳走。
 * 2. 市场共性主工作区：顶部三级切换（板块共性 / 跨行业主题 / 事件聚类），统一左列表 + 右联动分栏，
 *    全量中文化，只展示对判断强度、趋势、结构有用的指标，底层覆盖对账收进诊断弹窗。
 */

import { renderDataTable } from "../../components/data-table.js";
import { createEvidenceBlock } from "../../components/evidence.js";
import { createStatusView } from "../../components/status-view.js";
import { createTabBar } from "../../components/tabs.js";
import { requestRead } from "../../core/api.js";
import { formatInt } from "../../core/format.js";
import { navigateTo, navigateToStock } from "../../core/router.js";
import {
  createBadge,
  formatAmountYuan,
  formatSignedPct,
  formatTrendMetric,
  formatUnsignedPct,
  localizeText,
  openLimitUpModal,
  stockDisplayName,
} from "./event-detail.js";

const COMMONALITY_PAGE_SIZE = 30;
const KIND_LABELS = { INDUSTRY: "行业", CONCEPT: "概念" };

const PEER_CATEGORY_LABELS = {
  PEER_WITH_STRUCTURE_SIGNAL: "有结构信号",
  PEER_WITHOUT_STRUCTURE_SIGNAL: "无结构信号",
  PEER_STRUCTURE_INPUT_UNKNOWN: "结构未知",
};

const CROSS_INDUSTRY_STATUS_LABELS = {
  CONFIRMED_CROSS_INDUSTRY: "跨行业共同样本",
  CONFIRMED_CROSS_INDUSTRY_MIXED_DIRECTION: "跨行业（含负向）",
  SINGLE_INDUSTRY_VERIFIED: "同行业主题",
  INDUSTRY_MAPPING_UNKNOWN: "行业待核",
  SINGLE_SUBJECT_ONLY: "单只主体",
  CANDIDATE_OR_DISPUTED_ONLY: "待核或争议",
};

const RELATION_TIER_LABELS = {
  VERIFIED: "已核证",
  CANDIDATE_UNVERIFIED: "待核线索",
  DISPUTED_OR_COUNTER: "争议/反证",
};

const DIRECTION_LABELS = {
  POSITIVE: "正向受益",
  NEGATIVE: "负向暴露",
  MIXED: "混合暴露",
  UNKNOWN: "方向未知",
};

function formatNum(value, digits = 2) {
  if (value === null || value === undefined || value === "") return "—";
  const n = Number(value);
  return Number.isFinite(n) ? n.toFixed(digits) : "—";
}

function formatSingleStockTag(row) {
  if (row.single_stock_streak_only) return "单股连板";
  if (row.single_stock_first_board_only) return "单股首板";
  if (row.single_stock_streak_unknown) return "单股驱动";
  return "";
}

const IGNORED_BOARD_TAGS = new Set([
  "",
  "—",
  "无",
  "无状态",
  "无正式场景",
  "无入选场景",
  "无法判断",
  "暂不可评",
]);

function formatBoardTags(row) {
  const parts = [];
  if (row.new_cluster_signal) parts.push("新增聚集");
  const singleTag = formatSingleStockTag(row);
  if (singleTag) parts.push(singleTag);
  if (row.sector_context?.native_maturity) {
    const label = localizeText(row.sector_context.native_maturity, "");
    if (!IGNORED_BOARD_TAGS.has(label) && !parts.includes(label)) {
      parts.push(label);
    }
  }
  if (row.sector_context?.rotation_state) {
    const rot = localizeText(row.sector_context.rotation_state, "");
    if (!IGNORED_BOARD_TAGS.has(rot) && !parts.includes(rot)) {
      parts.push(rot);
    }
  }
  return parts.join(" · ") || "观察中";
}

/**
 * 在「今日涨停」顶部渲染一行紧凑的「当日聚集方向」快捷筛选条：
 * - 同步挂载固定占位，避免异步返回后把下方内容顶下去；
 * - 点击某个方向胶囊直接触发 onFilterBoard，在当前涨停列表过滤，不再误触跳走；
 * - 最右侧提供明确的「去市场共性深看 →」按钮。
 */
export function renderDailyCommonalityTopBar(
  container,
  {
    targetSession,
    researchDate,
    signal,
    activeBoard = null,
    onFilterBoard,
    onGoCommonality,
  },
) {
  const bar = document.createElement("div");
  bar.className = "lu-direction-bar";

  const label = document.createElement("span");
  label.className = "lu-direction-label";
  label.textContent = "当日聚集方向";

  const chipsWrap = document.createElement("div");
  chipsWrap.className = "lu-direction-chips";
  const loadingHint = document.createElement("span");
  loadingHint.className = "text-muted";
  loadingHint.textContent = "加载当日方向…";
  chipsWrap.append(loadingHint);

  const goBtn = document.createElement("button");
  goBtn.type = "button";
  goBtn.className = "btn btn-sm lu-direction-more";
  goBtn.textContent = "去市场共性深看 →";
  goBtn.onclick = () => onGoCommonality?.(null);

  bar.append(label, chipsWrap, goBtn);
  container.append(bar);

  if (!targetSession) return;

  let currentActiveKey = activeBoard
    ? `${activeBoard.board_kind}:${activeBoard.board_native_id}`
    : null;
  let cachedItems = [];

  const renderChips = () => {
    chipsWrap.replaceChildren();
    if (!cachedItems.length) {
      const empty = document.createElement("span");
      empty.className = "text-muted";
      empty.textContent = "当日暂无显著聚集方向";
      chipsWrap.append(empty);
      return;
    }

    if (currentActiveKey) {
      const clearBtn = document.createElement("button");
      clearBtn.type = "button";
      clearBtn.className = "lu-chip lu-chip-clear";
      clearBtn.textContent = "全部方向";
      clearBtn.onclick = () => {
        currentActiveKey = null;
        renderChips();
        onFilterBoard?.(null);
      };
      chipsWrap.append(clearBtn);
    }

    for (const row of cachedItems) {
      const key = `${row.board_kind}:${row.board_native_id}`;
      const chip = document.createElement("button");
      chip.type = "button";
      chip.className = `lu-chip ${currentActiveKey === key ? "active" : ""}`;
      const cnt =
        row.confirmed_total_count != null
          ? `${formatInt(row.confirmed_total_count)}只`
          : "";
      const excessText =
        row.excess != null && Number(row.excess) > 0
          ? ` · 超额+${formatNum(row.excess, 1)}`
          : "";
      chip.textContent = `${row.board_name} ${cnt}${excessText}`;
      chip.title = `点击筛选「${row.board_name}」当日涨停股（${KIND_LABELS[row.board_kind] || ""}）`;
      chip.onclick = () => {
        if (currentActiveKey === key) {
          currentActiveKey = null;
          renderChips();
          onFilterBoard?.(null);
        } else {
          currentActiveKey = key;
          renderChips();
          onFilterBoard?.(row);
        }
      };
      chipsWrap.append(chip);
    }
  };

  requestRead("/api/product/limit-up/commonality", {
    params: {
      target_session: targetSession,
      research_date: researchDate || undefined,
      view: "groups",
      sort: "EXCESS",
      only_active: "1",
      offset: 0,
      limit: 8,
    },
    domain: "limit-up",
    tradeDate: targetSession,
    cache: false,
    signal,
  })
    .then((result) => {
      if (signal?.aborted) return;
      if (result.status !== "AVAILABLE") {
        chipsWrap.replaceChildren();
        const hint = document.createElement("span");
        hint.className = "text-muted";
        hint.textContent = "当日尚无市场共性数据";
        chipsWrap.append(hint);
        return;
      }
      cachedItems = result.items || [];
      renderChips();
    })
    .catch(() => {
      if (signal?.aborted) return;
      chipsWrap.replaceChildren();
      const hint = document.createElement("span");
      hint.className = "text-muted";
      hint.textContent = "方向摘要暂不可用";
      chipsWrap.append(hint);
    });
}

/**
 * 渲染「市场共性」主工作区：
 * 顶部三级同级切换：板块共性（行业/GN） | 跨行业产业主题 | 事件证据聚类
 * 统一采用「左列表 + 右联动详情」分栏，零上下翻页。
 */
export function renderCommonalityWorkspace(
  container,
  {
    targetSession,
    researchDate,
    clustersResult = null,
    themeId = null,
    signal,
    onOpenEventModal,
    onOpenHistoryForBoard,
    onOpenTrackingForBoard,
    onOpenChangesForBoard,
    onOpenTrackingForTheme,
    onOpenHistoryForTheme,
    initialBoard = null,
  },
) {
  const state = {
    subView: themeId ? "themes" : "boards",
    boardKind: "",
    sort: "EXCESS",
    onlyActive: true,
    offset: 0,
    themeOffset: 0,
    selectedBoard: initialBoard,
    boardRightTab: "limit_up",
    peerCategory: "",
    memberOffset: 0,
    selectedTheme: null,
    themeMemberScope: "LIMIT_UP",
    themePeerCategory: "",
    themeMemberOffset: 0,
    selectedCluster: null,
    lastGroupsResult: null,
  };

  let localController = null;
  let drillController = null;
  let themeDrillController = null;
  let clusterDrillController = null;

  if (signal) {
    signal.addEventListener(
      "abort",
      () => {
        localController?.abort();
        drillController?.abort();
        themeDrillController?.abort();
        clusterDrillController?.abort();
      },
      { once: true },
    );
  }

  const wrapper = document.createElement("div");
  wrapper.className = "lu-workspace";

  // 顶部子视图切换 + 诊断入口
  const topStrip = document.createElement("div");
  topStrip.className = "lu-subbar";

  const subTabs = createTabBar({
    tabs: [
      { id: "boards", label: "板块共性（行业/概念）" },
      { id: "themes", label: "跨行业产业主题" },
      { id: "events", label: "事件证据聚类" },
    ],
    activeId: state.subView,
    onChange(id) {
      state.subView = id;
      renderSubView();
    },
  });

  const diagBtn = document.createElement("button");
  diagBtn.type = "button";
  diagBtn.className = "btn btn-sm";
  diagBtn.textContent = "覆盖与基准说明 ⓘ";
  diagBtn.onclick = () => {
    const r = state.lastGroupsResult;
    const s = r?.summary || {};
    openLimitUpModal({
      title: "市场共性覆盖与三板别基准",
      renderContent(body) {
        body.append(
          createEvidenceBlock({
            summary: "当日共性覆盖摘要（AI 未运行照常可用）",
            open: true,
            rows: [
              ["有效板块组", formatInt(s.total_groups)],
              ["有涨停板块组", formatInt(s.active_groups)],
              ["新增聚集板块", formatInt(s.new_cluster_groups)],
              ["当日确证涨停去重数", formatInt(s.confirmed_t0_total)],
              [
                "数据口径说明",
                "制度超额按主板/创业板/科创板分别折算基准；所有统计与未涨停同类仅限涨停专题内部观察，不写入正式选股。",
              ],
            ],
          }),
        );
      },
    });
  };

  topStrip.append(subTabs.el, diagBtn);

  const stageHost = document.createElement("div");
  stageHost.className = "lu-stage";
  wrapper.append(topStrip, stageHost);
  container.replaceChildren(wrapper);

  function renderSubView() {
    if (state.subView === "boards") {
      renderBoardsView();
    } else if (state.subView === "themes") {
      renderThemesView();
    } else {
      renderEventsClusterView();
    }
  }

  // ==================== 子视图 1：板块共性（左列表 + 右联动） ====================
  function renderBoardsView() {
    stageHost.replaceChildren();

    const split = document.createElement("div");
    split.className = "lu-split";

    // 左侧面板
    const leftPane = document.createElement("div");
    leftPane.className = "panel lu-pane-left";

    const toolbar = document.createElement("div");
    toolbar.className = "lu-pane-toolbar";

    const kindSelect = document.createElement("select");
    kindSelect.className = "select-sm";
    kindSelect.setAttribute("aria-label", "板块类型");
    for (const [val, label] of [
      ["", "行业 + 概念"],
      ["INDUSTRY", "仅行业"],
      ["CONCEPT", "仅概念"],
    ]) {
      kindSelect.add(new Option(label, val));
    }
    kindSelect.value = state.boardKind;

    const sortSelect = document.createElement("select");
    sortSelect.className = "select-sm";
    sortSelect.setAttribute("aria-label", "排序方式");
    for (const [val, label] of [
      ["EXCESS", "制度超额优先"],
      ["CONFIRMED", "涨停数优先"],
      ["DENSITY", "板内密度优先"],
      ["LIFT", "相对倍数优先"],
    ]) {
      sortSelect.add(new Option(label, val));
    }
    sortSelect.value = state.sort;

    const activeToggle = document.createElement("input");
    activeToggle.type = "checkbox";
    activeToggle.checked = state.onlyActive;
    const activeLabel = document.createElement("label");
    activeLabel.className = "filter-field";
    activeLabel.append(activeToggle, "仅看有涨停");

    toolbar.append(kindSelect, sortSelect, activeLabel);

    const listHost = document.createElement("div");
    listHost.className = "lu-pane-scroll";
    leftPane.append(toolbar, listHost);

    // 右侧面板
    const rightPane = document.createElement("div");
    rightPane.className = "panel lu-pane-right";
    const rightScroll = document.createElement("div");
    rightScroll.className = "lu-pane-scroll lu-detail-pad";
    rightPane.append(rightScroll);

    split.append(leftPane, rightPane);
    stageHost.append(split);

    async function loadGroups(offset = 0) {
      localController?.abort();
      localController = new AbortController();
      const activeSignal = localController.signal;
      state.offset = offset;
      listHost.replaceChildren(
        createStatusView({ kind: "loading", title: "读取板块共性…" }),
      );

      try {
        const result = await requestRead("/api/product/limit-up/commonality", {
          params: {
            target_session: targetSession,
            research_date: researchDate || undefined,
            view: "groups",
            board_kind: state.boardKind || undefined,
            sort: state.sort,
            only_active: state.onlyActive ? "1" : "0",
            offset,
            limit: COMMONALITY_PAGE_SIZE,
            theme_offset: state.themeOffset,
            theme_limit: 30,
          },
          domain: "limit-up",
          tradeDate: targetSession,
          cache: false,
          signal: activeSignal,
        });
        if (activeSignal.aborted || signal?.aborted) return;
        state.lastGroupsResult = result;

        if (result.status !== "AVAILABLE") {
          listHost.replaceChildren(
            createStatusView({
              kind: "empty",
              title: "当日尚无市场共性聚合",
              detail: "请先完成当日数据日更后再查看。",
            }),
          );
          rightScroll.replaceChildren(
            createStatusView({ kind: "empty", title: "暂无选中板块" }),
          );
          return;
        }

        const rows = result.items || [];
        if (
          !state.selectedBoard ||
          !rows.some(
            (r) =>
              r.board_kind === state.selectedBoard.board_kind &&
              r.board_native_id === state.selectedBoard.board_native_id,
          )
        ) {
          state.selectedBoard = rows[0] || null;
          state.memberOffset = 0;
        }

        const selectedKey = state.selectedBoard
          ? `${state.selectedBoard.board_kind}:${state.selectedBoard.board_native_id}`
          : null;

        renderDataTable(listHost, {
          columns: [
            {
              key: "board_name",
              label: "行业 / 概念",
              render: (row) =>
                `${KIND_LABELS[row.board_kind] || ""} · ${row.board_name}`,
            },
            {
              key: "confirmed_total_count",
              label: "涨停 / 分母",
              numeric: true,
              render: (row) => {
                const k =
                  row.confirmed_total_count == null
                    ? "—"
                    : formatInt(row.confirmed_total_count);
                const n =
                  row.assessable_count == null
                    ? "—"
                    : formatInt(row.assessable_count);
                return `${k} / ${n}`;
              },
            },
            {
              key: "density",
              label: "密度",
              numeric: true,
              render: (row) =>
                row.density != null ? formatUnsignedPct(row.density) : "—",
            },
            {
              key: "excess",
              label: "超额 / 倍数",
              numeric: true,
              render: (row) => {
                const ex = row.excess != null ? formatNum(row.excess, 2) : "—";
                const lf =
                  row.lift != null ? `${formatNum(row.lift, 1)}x` : "—";
                return `${ex} / ${lf}`;
              },
            },
            {
              key: "evolution",
              label: "状态",
              render: (row) => formatBoardTags(row),
            },
          ],
          rows,
          total: result.total || 0,
          offset: state.offset,
          limit: COMMONALITY_PAGE_SIZE,
          selectedKey,
          getRowKey: (row) => `${row.board_kind}:${row.board_native_id}`,
          emptyState: {
            kind: "empty",
            title: state.onlyActive ? "当前筛选下无涨停板块" : "暂无板块记录",
          },
          onPageChange: (next) => loadGroups(next),
          onRowClick: (row) => {
            state.selectedBoard = row;
            state.memberOffset = 0;
            // 更新高亮行
            listHost
              .querySelectorAll("tr.selected")
              .forEach((tr) => tr.classList.remove("selected"));
            const key = `${row.board_kind}:${row.board_native_id}`;
            listHost
              .querySelector(`tr[data-row-key="${CSS.escape(key)}"]`)
              ?.classList.add("selected");
            loadBoardRightPane();
          },
        });

        if (state.selectedBoard) {
          loadBoardRightPane();
        } else {
          rightScroll.replaceChildren(
            createStatusView({
              kind: "empty",
              title: "点击左侧板块查看成员与走势",
            }),
          );
        }
      } catch (error) {
        if (activeSignal.aborted) return;
        listHost.replaceChildren(
          createStatusView({
            kind: "error",
            title: "板块共性读取失败",
            detail: error.message,
            actionLabel: "重试",
            onAction: () => loadGroups(state.offset),
          }),
        );
      }
    }

    async function loadBoardRightPane() {
      const board = state.selectedBoard;
      if (!board) return;
      drillController?.abort();
      drillController = new AbortController();
      const activeSignal = drillController.signal;

      rightScroll.replaceChildren(
        createStatusView({
          kind: "loading",
          title: `读取「${board.board_name}」详情…`,
        }),
      );

      const memberScope =
        state.boardRightTab === "peers" ? "NON_LIMIT_UP" : "LIMIT_UP";
      try {
        const [seriesRes, membersRes] = await Promise.all([
          requestRead("/api/product/limit-up/commonality", {
            params: {
              target_session: targetSession,
              view: "series",
              board_kind: board.board_kind,
              board_native_id: board.board_native_id,
              window: 30,
            },
            domain: "limit-up",
            tradeDate: targetSession,
            cache: false,
            signal: activeSignal,
          }),
          requestRead("/api/product/limit-up/commonality", {
            params: {
              target_session: targetSession,
              research_date: researchDate || undefined,
              view: "members",
              board_kind: board.board_kind,
              board_native_id: board.board_native_id,
              member_scope: memberScope,
              peer_category:
                memberScope === "NON_LIMIT_UP" && state.peerCategory
                  ? state.peerCategory
                  : undefined,
              offset: state.memberOffset,
              limit: COMMONALITY_PAGE_SIZE,
            },
            domain: "limit-up",
            tradeDate: targetSession,
            cache: false,
            signal: activeSignal,
          }),
        ]);
        if (activeSignal.aborted || signal?.aborted) return;

        const root = document.createElement("div");
        root.className = "lu-detail-root";

        // 顶部板块标题 + 联动按钮
        const head = document.createElement("div");
        head.className = "lu-detail-header";

        const titleWrap = document.createElement("div");
        titleWrap.className = "lu-detail-title-group";
        const h3 = document.createElement("h3");
        h3.className = "lu-detail-title";
        h3.textContent = `${seriesRes.board_name || board.board_name}`;
        const badges = document.createElement("div");
        badges.className = "lu-badge-row";
        badges.append(
          createBadge(KIND_LABELS[board.board_kind] || board.board_kind),
        );
        if (seriesRes.sector_context?.native_maturity) {
          const nm = localizeText(seriesRes.sector_context.native_maturity, "");
          if (!IGNORED_BOARD_TAGS.has(nm)) {
            badges.append(createBadge(nm, "lu-badge-accent"));
          }
        }
        if (seriesRes.sector_context?.rotation_state) {
          const rs = localizeText(seriesRes.sector_context.rotation_state, "");
          if (!IGNORED_BOARD_TAGS.has(rs)) {
            badges.append(createBadge(rs, "lu-badge-ok"));
          }
        }
        if (seriesRes.sector_context?.breadth_up_ratio != null) {
          badges.append(
            createBadge(
              `上涨占比 ${formatUnsignedPct(seriesRes.sector_context.breadth_up_ratio)}`,
            ),
          );
        }
        titleWrap.append(h3, badges);

        const actions = document.createElement("div");
        actions.className = "panel-tools";
        const mkBtn = (text, onClick, primary = false) => {
          const b = document.createElement("button");
          b.type = "button";
          b.className = `btn btn-sm ${primary ? "btn-primary" : ""}`;
          b.textContent = text;
          b.onclick = onClick;
          return b;
        };
        actions.append(
          mkBtn("30日追踪", () => onOpenTrackingForBoard?.(board)),
          mkBtn("变化发现", () => onOpenChangesForBoard?.(board)),
          mkBtn("历史研究", () => onOpenHistoryForBoard?.(board)),
          mkBtn(
            "原板块详情",
            () =>
              navigateTo("sectors", {
                boardKind: board.board_kind,
                boardNativeId: board.board_native_id,
                tradeDate: targetSession,
              }),
            true,
          ),
        );
        head.append(titleWrap, actions);
        root.append(head);

        // 右侧内嵌 3 个轻量 Tab
        const rightTabRow = document.createElement("div");
        rightTabRow.className = "lu-subbar";
        const rightTabs = createTabBar({
          tabs: [
            { id: "limit_up", label: "当日涨停成员" },
            { id: "peers", label: "未涨停同类观察" },
            { id: "evolution", label: "近30日演化" },
          ],
          activeId: state.boardRightTab,
          onChange(id) {
            state.boardRightTab = id;
            state.memberOffset = 0;
            loadBoardRightPane();
          },
        });
        rightTabRow.append(rightTabs.el);

        if (state.boardRightTab === "peers") {
          const peerSel = document.createElement("select");
          peerSel.className = "select-sm";
          peerSel.setAttribute("aria-label", "未涨停同类结构筛选");
          for (const [val, label] of [
            ["", "全部未涨停同类"],
            ["PEER_WITH_STRUCTURE_SIGNAL", "仅看有结构信号"],
            ["PEER_WITHOUT_STRUCTURE_SIGNAL", "仅看无结构信号"],
            ["PEER_STRUCTURE_INPUT_UNKNOWN", "仅看结构未知"],
          ]) {
            peerSel.add(new Option(label, val));
          }
          peerSel.value = state.peerCategory;
          peerSel.onchange = () => {
            state.peerCategory = peerSel.value;
            state.memberOffset = 0;
            loadBoardRightPane();
          };
          rightTabRow.append(peerSel);
        }
        root.append(rightTabRow);

        const ps = membersRes.profile_summary || {};
        if (state.boardRightTab === "limit_up") {
          // 精简全组涨停画像 KPI 条
          const gp = ps.group_profile || {};
          const fd = gp.frozen_t0_distributions || {};
          const ar = gp.activity_ratio || {};
          const kpiRow = document.createElement("div");
          kpiRow.className = "lu-mini-kpi-grid";
          const mkKpi = (k, v) => {
            const box = document.createElement("div");
            box.className = "lu-metric-tile";
            box.innerHTML = `<div class="lu-metric-k">${k}</div><div class="lu-metric-v">${v}</div>`;
            return box;
          };
          const multiCnt =
            (ps.group_exact_multi_streak_count || 0) +
            (ps.group_lower_bound_multi_streak_count || 0);
          kpiRow.append(
            mkKpi(
              "涨停梯队（首板 / 连板）",
              `${formatInt(ps.group_exact_first_count || 0)} / ${formatInt(multiCnt)}`,
            ),
            mkKpi(
              "全组成交额",
              ps.group_raw_amount_sum != null
                ? formatAmountYuan(ps.group_raw_amount_sum)
                : "—",
            ),
            mkKpi(
              "成交占板比",
              ar.t0_to_assessable_amount_ratio != null
                ? formatUnsignedPct(ar.t0_to_assessable_amount_ratio)
                : "—",
            ),
            mkKpi(
              "T0前20日涨幅中位",
              fd.pre_ret20?.median != null
                ? formatSignedPct(fd.pre_ret20.median)
                : "—",
            ),
            mkKpi(
              "20日价格位置中位",
              fd.pre_position20?.median != null
                ? formatUnsignedPct(fd.pre_position20.median)
                : "—",
            ),
          );
          root.append(kpiRow);

          const tableHost = document.createElement("div");
          renderDataTable(tableHost, {
            columns: [
              {
                key: "source_symbol",
                label: "股票",
                render: (r) => stockDisplayName(r),
              },
              {
                key: "t0_streak_exact",
                label: "连板",
                render: (r) =>
                  r.t0_streak_exact != null
                    ? r.t0_streak_exact <= 1
                      ? "首板"
                      : `${r.t0_streak_exact}板`
                    : r.t0_streak_lower_bound != null
                      ? `≥${r.t0_streak_lower_bound}板`
                      : "—",
              },
              {
                key: "pre_ret20",
                label: "前20日涨幅",
                numeric: true,
                render: (r) => formatSignedPct(r.pre_ret20),
              },
              {
                key: "raw_amount",
                label: "成交额 / 换手",
                numeric: true,
                render: (r) =>
                  `${formatAmountYuan(r.raw_amount)} / ${formatUnsignedPct(r.raw_turn)}`,
              },
              {
                key: "rps20",
                label: "RPS20 / 趋势",
                render: (r) =>
                  `${r.daily_context?.rps20 ?? "—"} / ${formatTrendMetric(r.daily_context?.trend)}`,
              },
              {
                key: "risk_level",
                label: "风险",
                render: (r) => localizeText(r.daily_context?.risk_level),
              },
            ],
            rows: membersRes.items || [],
            total: membersRes.total || 0,
            offset: state.memberOffset,
            limit: COMMONALITY_PAGE_SIZE,
            emptyState: { kind: "empty", title: "该板块当日无涨停成员" },
            onPageChange: (next) => {
              state.memberOffset = next;
              loadBoardRightPane();
            },
            onRowClick: (row) =>
              onOpenEventModal?.(row.limit_event_id, {
                as_of: targetSession,
                research_date: researchDate || targetSession,
                view: "RETROSPECTIVE",
              }),
          });
          root.append(tableHost);
        } else if (state.boardRightTab === "peers") {
          const peerHint = document.createElement("div");
          peerHint.className = "lu-quiet-strip";
          peerHint.textContent = `未涨停同类共 ${formatInt(ps.group_non_limit_total || 0)} 只 · 有结构信号 ${formatInt(ps.group_with_signal || 0)} 只 · 无信号 ${formatInt(ps.group_without_signal || 0)} 只（点击个股可直达个股研究）`;
          root.append(peerHint);

          const tableHost = document.createElement("div");
          renderDataTable(tableHost, {
            columns: [
              {
                key: "source_symbol",
                label: "股票",
                render: (r) => stockDisplayName(r),
              },
              {
                key: "peer_category",
                label: "结构信号",
                render: (r) =>
                  PEER_CATEGORY_LABELS[r.peer_category] ||
                  localizeText(r.peer_category),
              },
              {
                key: "rps20",
                label: "RPS20 / 趋势",
                render: (r) =>
                  `${r.daily_context?.rps20 ?? "—"} / ${formatTrendMetric(r.daily_context?.trend)}`,
              },
              {
                key: "risk_level",
                label: "风险等级",
                render: (r) => localizeText(r.daily_context?.risk_level),
              },
              {
                key: "raw_amount",
                label: "成交额 / 换手",
                numeric: true,
                render: (r) =>
                  `${formatAmountYuan(r.raw_amount)} / ${formatUnsignedPct(r.raw_turn)}`,
              },
            ],
            rows: membersRes.items || [],
            total: membersRes.total || 0,
            offset: state.memberOffset,
            limit: COMMONALITY_PAGE_SIZE,
            emptyState: { kind: "empty", title: "当前筛选下无未涨停同类" },
            onPageChange: (next) => {
              state.memberOffset = next;
              loadBoardRightPane();
            },
            onRowClick: (row) =>
              navigateToStock(row.source_symbol, {
                from: "limit-up",
                tradeDate: targetSession,
              }),
          });
          root.append(tableHost);
        } else {
          // 近30日演化：相邻日变化摘要 + 六窗口表 + 近30日逐日表
          const evo = seriesRes.adjacent_evolution || {};
          const evoStrip = document.createElement("div");
          evoStrip.className = "lu-mini-kpi-grid";
          const mkKpi = (k, v, cls = "") => {
            const box = document.createElement("div");
            box.className = "lu-metric-tile";
            box.innerHTML = `<div class="lu-metric-k">${k}</div><div class="lu-metric-v ${cls}">${v}</div>`;
            return box;
          };
          const net = evo.net_change;
          evoStrip.append(
            mkKpi(
              "近30日涨停次数 / 去重股",
              seriesRes.recent_events_count != null
                ? `${formatInt(seriesRes.recent_events_count)}次 / ${formatInt(seriesRes.recent_unique_symbol_count)}只`
                : "—",
            ),
            mkKpi(
              "较前日延续 / 新增 / 离开",
              evo.status === "COMPLETE"
                ? `${formatInt(evo.continued_count)} / ${evo.added_count > 0 ? `+${formatInt(evo.added_count)}` : "0"} / ${evo.left_count > 0 ? `-${formatInt(evo.left_count)}` : "0"}`
                : "—",
            ),
            mkKpi(
              "较前日净变化",
              evo.status === "COMPLETE" && net != null
                ? net > 0
                  ? `+${net}`
                  : String(net)
                : "—",
              net > 0 ? "lu-up" : net < 0 ? "lu-down" : "",
            ),
            mkKpi(
              "前20日密度中位",
              seriesRes.rolling?.baseline_prior_20?.median_density != null
                ? formatUnsignedPct(
                    seriesRes.rolling.baseline_prior_20.median_density,
                  )
                : "—",
            ),
          );
          root.append(evoStrip);

          const sixRows = ["1", "3", "5", "10", "20", "30"]
            .map((wk) => {
              const w = seriesRes.rolling?.windows?.[wk];
              return w ? { window_key: wk, ...w } : null;
            })
            .filter(Boolean);
          const sixHost = document.createElement("div");
          renderDataTable(sixHost, {
            columns: [
              {
                key: "window_sessions",
                label: "窗口",
                render: (w) => `近 ${formatInt(w.window_sessions)} 日`,
              },
              {
                key: "window_events_count",
                label: "涨停次数 / 去重股",
                render: (w) => {
                  const evCnt = w.window_events_count ?? w.confirmed_events_sum;
                  if (evCnt == null) return "—";
                  return `${formatInt(evCnt)}次 / ${w.unique_identity_count == null ? "—" : `${formatInt(w.unique_identity_count)}只`}`;
                },
              },
              {
                key: "pooled_density",
                label: "合并密度",
                numeric: true,
                render: (w) =>
                  w.pooled_density == null
                    ? "—"
                    : formatUnsignedPct(w.pooled_density),
              },
              {
                key: "median_daily_excess",
                label: "日均超额中位",
                numeric: true,
                render: (w) => formatNum(w.median_daily_excess, 2),
              },
            ],
            rows: sixRows,
            total: sixRows.length,
            offset: 0,
            limit: 6,
            emptyState: { kind: "empty", title: "暂无滚动窗口统计" },
          });
          root.append(sixHost);

          const validPoints = [...(seriesRes.points || [])]
            .reverse()
            .filter(
              (r) =>
                r.confirmed_total_count != null || r.assessable_count != null,
            );
          const seriesHost = document.createElement("div");
          renderDataTable(seriesHost, {
            columns: [
              { key: "trade_date", label: "有效交易日" },
              {
                key: "confirmed_total_count",
                label: "涨停数",
                numeric: true,
                render: (r) =>
                  r.confirmed_total_count == null
                    ? "—"
                    : formatInt(r.confirmed_total_count),
              },
              {
                key: "assessable_count",
                label: "分母",
                numeric: true,
                render: (r) =>
                  r.assessable_count == null
                    ? "—"
                    : formatInt(r.assessable_count),
              },
              {
                key: "density",
                label: "密度",
                numeric: true,
                render: (r) =>
                  r.density == null ? "—" : formatUnsignedPct(r.density),
              },
              {
                key: "excess",
                label: "超额",
                numeric: true,
                render: (r) =>
                  r.excess == null ? "—" : formatNum(r.excess, 2),
              },
            ],
            rows: validPoints,
            total: validPoints.length,
            offset: 0,
            limit: 30,
            emptyState: { kind: "empty", title: "近30日无有效共性记录" },
          });
          root.append(seriesHost);
        }

        rightScroll.replaceChildren(root);
      } catch (error) {
        if (activeSignal.aborted) return;
        rightScroll.replaceChildren(
          createStatusView({
            kind: "error",
            title: "板块详情读取失败",
            detail: error.message,
            actionLabel: "重试",
            onAction: loadBoardRightPane,
          }),
        );
      }
    }

    kindSelect.onchange = () => {
      state.boardKind = kindSelect.value;
      state.selectedBoard = null;
      loadGroups(0);
    };
    sortSelect.onchange = () => {
      state.sort = sortSelect.value;
      loadGroups(0);
    };
    activeToggle.onchange = () => {
      state.onlyActive = activeToggle.checked;
      state.selectedBoard = null;
      loadGroups(0);
    };

    loadGroups(state.offset);
  }

  // ==================== 子视图 2：跨行业产业主题（左列表 + 右联动） ====================
  function renderThemesView() {
    stageHost.replaceChildren();
    const split = document.createElement("div");
    split.className = "lu-split";

    const leftPane = document.createElement("div");
    leftPane.className = "panel lu-pane-left";
    const listHost = document.createElement("div");
    listHost.className = "lu-pane-scroll";
    leftPane.append(listHost);

    const rightPane = document.createElement("div");
    rightPane.className = "panel lu-pane-right";
    const rightScroll = document.createElement("div");
    rightScroll.className = "lu-pane-scroll lu-detail-pad";
    rightPane.append(rightScroll);

    split.append(leftPane, rightPane);
    stageHost.append(split);

    const loadThemes = async () => {
      let res = state.lastGroupsResult;
      if (!res) {
        listHost.replaceChildren(
          createStatusView({ kind: "loading", title: "读取跨行业产业主题…" }),
        );
        try {
          res = await requestRead("/api/product/limit-up/commonality", {
            params: {
              target_session: targetSession,
              research_date: researchDate || undefined,
              view: "groups",
              sort: "EXCESS",
              only_active: "1",
              offset: 0,
              limit: 1,
              theme_offset: state.themeOffset,
              theme_limit: 30,
            },
            domain: "limit-up",
            tradeDate: targetSession,
            cache: false,
            signal,
          });
          state.lastGroupsResult = res;
        } catch (err) {
          if (!signal?.aborted) {
            listHost.replaceChildren(
              createStatusView({
                kind: "error",
                title: "产业主题读取失败",
                detail: err.message,
              }),
            );
          }
          return;
        }
      }
      const items = res.cross_industry_themes || [];
      const total = res.cross_industry_themes_total ?? items.length;
      if (!items.length) {
        stageHost.replaceChildren(
          createStatusView({
            kind: "empty",
            title: "当日暂无关联跨行业产业主题",
            detail:
              "跨行业产业主题由 AI 深研产出，不影响左侧「板块共性」使用。",
          }),
        );
        return;
      }
      if (
        !state.selectedTheme ||
        !items.some((t) => t.theme_id === state.selectedTheme.theme_id)
      ) {
        state.selectedTheme =
          (themeId &&
            items.find((t) => String(t.theme_id) === String(themeId))) ||
          items[0];
      }

      renderDataTable(listHost, {
        columns: [
          {
            key: "name",
            label: "产业主题",
            render: (t) => t.name || `#${t.theme_id}`,
          },
          {
            key: "cross_industry_status",
            label: "跨行业判定",
            render: (t) =>
              CROSS_INDUSTRY_STATUS_LABELS[t.cross_industry_status] ||
              localizeText(t.cross_industry_status),
          },
          {
            key: "verified",
            label: "已证受益 / 负向",
            render: (t) =>
              `${formatInt(t.verified_beneficiary_symbol_count || 0)}正 / ${formatInt(t.verified_negative_symbol_count || 0)}负`,
          },
          {
            key: "industries",
            label: "涉及行业",
            render: (t) =>
              (t.industry_names || []).slice(0, 2).join("、") || "—",
          },
        ],
        rows: items,
        total,
        offset: state.themeOffset,
        limit: 30,
        selectedKey: state.selectedTheme
          ? String(state.selectedTheme.theme_id)
          : null,
        getRowKey: (t) => String(t.theme_id),
        onRowClick: (row) => {
          state.selectedTheme = row;
          state.themeMemberOffset = 0;
          listHost
            .querySelectorAll("tr.selected")
            .forEach((tr) => tr.classList.remove("selected"));
          listHost
            .querySelector(
              `tr[data-row-key="${CSS.escape(String(row.theme_id))}"]`,
            )
            ?.classList.add("selected");
          loadThemeRightPane();
        },
      });
      loadThemeRightPane();
    };

    async function loadThemeRightPane() {
      const theme = state.selectedTheme;
      if (!theme) return;
      themeDrillController?.abort();
      themeDrillController = new AbortController();
      const activeSignal = themeDrillController.signal;

      rightScroll.replaceChildren(
        createStatusView({
          kind: "loading",
          title: `读取主题「${theme.name}」成员与证据…`,
        }),
      );
      try {
        const res = await requestRead("/api/product/limit-up/commonality", {
          params: {
            target_session: targetSession,
            research_date: researchDate || undefined,
            view: "theme_members",
            theme_id: theme.theme_id,
            member_scope: state.themeMemberScope,
            peer_category:
              state.themeMemberScope === "NON_LIMIT_UP" &&
              state.themePeerCategory
                ? state.themePeerCategory
                : undefined,
            offset: state.themeMemberOffset,
            limit: COMMONALITY_PAGE_SIZE,
          },
          domain: "limit-up",
          tradeDate: targetSession,
          cache: false,
          signal: activeSignal,
        });
        if (activeSignal.aborted || signal?.aborted) return;

        const root = document.createElement("div");
        root.className = "lu-detail-root";

        const head = document.createElement("div");
        head.className = "lu-detail-header";
        const h3 = document.createElement("h3");
        h3.className = "lu-detail-title";
        h3.textContent = res.theme?.name || theme.name;
        const actions = document.createElement("div");
        actions.className = "panel-tools";
        const btnTrack = document.createElement("button");
        btnTrack.type = "button";
        btnTrack.className = "btn btn-sm";
        btnTrack.textContent = "30日追踪";
        btnTrack.onclick = () => onOpenTrackingForTheme?.(theme);
        const btnHist = document.createElement("button");
        btnHist.type = "button";
        btnHist.className = "btn btn-sm";
        btnHist.textContent = "历史研究";
        btnHist.onclick = () => onOpenHistoryForTheme?.(theme);
        actions.append(btnTrack, btnHist);
        head.append(h3, actions);
        root.append(head);

        const scopeTabs = createTabBar({
          tabs: [
            { id: "LIMIT_UP", label: "关联涨停股" },
            { id: "NON_LIMIT_UP", label: "未涨停产业同类" },
          ],
          activeId: state.themeMemberScope,
          onChange(id) {
            state.themeMemberScope = id;
            state.themeMemberOffset = 0;
            loadThemeRightPane();
          },
        });
        root.append(scopeTabs.el);

        const tableHost = document.createElement("div");
        renderDataTable(tableHost, {
          columns: [
            {
              key: "source_symbol",
              label: "股票 / 行业",
              render: (r) =>
                `${stockDisplayName(r)}${r.industry_name ? ` · ${r.industry_name}` : ""}`,
            },
            {
              key: "relation_tier",
              label: "关系 / 方向",
              render: (r) =>
                `${RELATION_TIER_LABELS[r.relation_tier] || localizeText(r.relation_tier)} · ${DIRECTION_LABELS[r.exposure_direction] || localizeText(r.exposure_direction)}`,
            },
            {
              key: "mechanism",
              label: "逻辑说明",
              render: (r) => r.mechanism || r.evidence_title || "—",
            },
          ],
          rows: res.items || [],
          total: res.total || 0,
          offset: state.themeMemberOffset,
          limit: COMMONALITY_PAGE_SIZE,
          emptyState: { kind: "empty", title: "该分组下暂无关联成员" },
          onPageChange: (next) => {
            state.themeMemberOffset = next;
            loadThemeRightPane();
          },
          onRowClick: (row) => {
            if (row.limit_event_id) {
              onOpenEventModal?.(row.limit_event_id, {
                as_of: targetSession,
                research_date: researchDate || targetSession,
                view: "RETROSPECTIVE",
              });
            } else {
              navigateToStock(row.source_symbol, {
                from: "limit-up",
                tradeDate: targetSession,
              });
            }
          },
        });
        root.append(tableHost);
        rightScroll.replaceChildren(root);
      } catch (err) {
        if (!activeSignal.aborted) {
          rightScroll.replaceChildren(
            createStatusView({
              kind: "error",
              title: "主题成员读取失败",
              detail: err.message,
            }),
          );
        }
      }
    }

    loadThemes();
  }

  // ==================== 子视图 3：事件证据聚类（左事件 + 右关联个股） ====================
  function renderEventsClusterView() {
    stageHost.replaceChildren();
    const items = clustersResult?.items || [];
    if (!items.length) {
      stageHost.append(
        createStatusView({
          kind: "empty",
          title: "当日暂无已查证的涨停催化事件聚类",
          detail:
            "AI 催化深研未运行或当日未检出共享事件，不影响左侧「板块共性」使用。",
        }),
      );
      return;
    }

    const split = document.createElement("div");
    split.className = "lu-split";
    const leftPane = document.createElement("div");
    leftPane.className = "panel lu-pane-left";
    const listHost = document.createElement("div");
    listHost.className = "lu-pane-scroll";
    leftPane.append(listHost);

    const rightPane = document.createElement("div");
    rightPane.className = "panel lu-pane-right";
    const rightScroll = document.createElement("div");
    rightScroll.className = "lu-pane-scroll lu-detail-pad";
    rightPane.append(rightScroll);

    split.append(leftPane, rightPane);
    stageHost.append(split);

    if (!state.selectedCluster) state.selectedCluster = items[0];

    renderDataTable(listHost, {
      columns: [
        { key: "title", label: "关联催化事件" },
        { key: "samples", label: "涨停数", numeric: true },
        {
          key: "role",
          label: "角色",
          render: (r) => localizeText(r.role),
        },
      ],
      rows: items,
      total: clustersResult.total || items.length,
      offset: 0,
      limit: 50,
      selectedKey: state.selectedCluster
        ? `${state.selectedCluster.catalyst_event_id}:${state.selectedCluster.role}`
        : null,
      getRowKey: (r) => `${r.catalyst_event_id}:${r.role}`,
      onRowClick: (row) => {
        state.selectedCluster = row;
        listHost
          .querySelectorAll("tr.selected")
          .forEach((tr) => tr.classList.remove("selected"));
        const key = `${row.catalyst_event_id}:${row.role}`;
        listHost
          .querySelector(`tr[data-row-key="${CSS.escape(key)}"]`)
          ?.classList.add("selected");
        loadClusterRightPane(row);
      },
    });

    async function loadClusterRightPane(cluster) {
      clusterDrillController?.abort();
      clusterDrillController = new AbortController();
      const activeSignal = clusterDrillController.signal;
      rightScroll.replaceChildren(
        createStatusView({ kind: "loading", title: "读取事件关联个股…" }),
      );
      try {
        const res = await requestRead("/api/product/limit-up/clusters", {
          params: {
            target_session: clustersResult.target_session,
            research_date: clustersResult.research_date,
            theme_id: themeId || undefined,
            event_id: cluster.catalyst_event_id,
            role: cluster.role,
            offset: 0,
            limit: 50,
          },
          cache: false,
          signal: activeSignal,
        });
        if (activeSignal.aborted || signal?.aborted) return;
        const root = document.createElement("div");
        root.className = "lu-detail-root";
        const head = document.createElement("div");
        head.className = "lu-detail-header";
        const h3 = document.createElement("h3");
        h3.className = "lu-detail-title";
        h3.textContent = cluster.title;
        head.append(h3);
        root.append(head);

        const tableHost = document.createElement("div");
        renderDataTable(tableHost, {
          columns: [
            {
              key: "source_symbol",
              label: "股票",
              render: (r) => stockDisplayName(r),
            },
            { key: "t0_session", label: "涨停日" },
            {
              key: "evidence",
              label: "原文引用",
              render(row) {
                const links = document.createElement("div");
                links.className = "limit-up-links";
                for (const ev of row.evidence || []) {
                  if (!ev.url || !/^https?:\/\//.test(ev.url)) continue;
                  const a = document.createElement("a");
                  a.className = "link-btn";
                  a.href = ev.url;
                  a.target = "_blank";
                  a.rel = "noopener noreferrer";
                  a.textContent = ev.title || "查看原文";
                  a.onclick = (e) => e.stopPropagation();
                  links.append(a);
                }
                return links;
              },
            },
          ],
          rows: res.items || [],
          total: res.total || 0,
          offset: 0,
          limit: 50,
          emptyState: { kind: "empty", title: "暂无关联样本" },
          onRowClick: (row) =>
            onOpenEventModal?.(row.limit_event_id, {
              as_of: clustersResult.target_session,
              research_date: clustersResult.research_date,
              view: "RETROSPECTIVE",
            }),
        });
        root.append(tableHost);
        rightScroll.replaceChildren(root);
      } catch (err) {
        if (!activeSignal.aborted) {
          rightScroll.replaceChildren(
            createStatusView({
              kind: "error",
              title: "事件样本读取失败",
              detail: err.message,
            }),
          );
        }
      }
    }

    if (state.selectedCluster) {
      loadClusterRightPane(state.selectedCluster);
    }
  }

  renderSubView();
}
