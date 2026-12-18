/**
 * 涨停专题「市场共性」前端职责模块（唯一正式前端 web/product）。
 *
 * 职责边界：
 * 1. 只读消费 /api/product/limit-up/commonality（groups / series / members），
 *    与原 /api/product/limit-up/clusters（事件证据聚类）严格分区、各自分页；
 * 2. 0132 未部署（NOT_DEPLOYED）或当日未计算（NOT_COMPUTED）时诚实展示状态，
 *    不阻断今日全量涨停、30日追踪或事件证据聚类；
 * 3. 专题内未涨停同类观察仅限涨停专题内部只读浏览，支持跳转原板块/个股详情，
 *    绝不向正式选股、Priority、Focus 或 Cohort 写入任何候选。
 */

import { createEvidenceBlock } from "../../components/evidence.js";
import { renderDataTable } from "../../components/data-table.js";
import { createStatusView } from "../../components/status-view.js";
import { requestRead } from "../../core/api.js";
import { formatInt, formatPercent, formatRatio } from "../../core/format.js";
import { statusLabel } from "../../core/labels.js";
import { navigateTo, navigateToStock } from "../../core/router.js";

const KIND_LABELS = { INDUSTRY: "行业", CONCEPT: "概念" };
const PEER_CATEGORY_LABELS = {
  PEER_WITH_STRUCTURE_SIGNAL: "同类且有结构变化",
  PEER_WITHOUT_STRUCTURE_SIGNAL: "同类无结构信号",
  PEER_STRUCTURE_INPUT_UNKNOWN: "结构输入未知",
};
const COMMONALITY_PAGE_SIZE = 50;

function formatNum(value, digits = 2) {
  if (value == null || Number.isNaN(Number(value))) return "未知";
  return Number(value).toFixed(digits);
}

function formatCommonalityStatus(status) {
  if (status === "NOT_DEPLOYED") return "未部署（0132迁移待应用）";
  if (status === "NOT_COMPUTED") return "当日未计算或缺少R03目标日绑定";
  if (status === "AVAILABLE") return "已就绪";
  return statusLabel(status || "UNKNOWN");
}

/**
 * 在「今日涨停」首屏顶部渲染近期聚集方向轻量摘要，点击可跳转市场共性 Tab 下钻。
 */
export async function renderDailyCommonalityTopBar(
  container,
  { targetSession, researchDate, signal, onSelectBoard },
) {
  if (!targetSession) return;
  try {
    const result = await requestRead("/api/product/limit-up/commonality", {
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
    });
    if (signal?.aborted) return;

    const panel = document.createElement("div");
    panel.className = "panel";
    const head = document.createElement("div");
    head.className = "panel-header";
    const h3 = document.createElement("h3");
    h3.className = "panel-title";
    h3.textContent = "近期聚集方向（确定性市场共性摘要）";
    const meta = document.createElement("span");
    meta.className = "text-muted";
    meta.textContent = formatCommonalityStatus(result.status);
    head.append(h3, meta);
    panel.append(head);

    if (result.status !== "AVAILABLE") {
      const body = document.createElement("div");
      body.className = "panel-body";
      body.append(
        createStatusView({
          kind: "empty",
          title:
            result.status === "NOT_DEPLOYED"
              ? "市场共性窄表尚未部署"
              : "当日尚无市场共性聚合",
          detail:
            result.status === "NOT_DEPLOYED"
              ? "0132 迁移尚未应用，不影响今日全量涨停与既有追踪功能。"
              : "可能缺少当日 R03 合法目标日绑定或尚未执行共性生产。",
        }),
      );
      panel.append(body);
      container.prepend(panel);
      return;
    }

    const s = result.summary || {};
    const body = document.createElement("div");
    body.className = "panel-body limit-up-stack";
    body.append(
      createEvidenceBlock({
        summary: `全量有效组 ${formatInt(s.total_groups)} · 有涨停组 ${formatInt(s.active_groups)} · 新增聚集 ${formatInt(s.new_cluster_groups)} · 未映射T0 ${s.unmapped_t0_count == null ? "未知" : formatInt(s.unmapped_t0_count)}`,
        open: false,
        rows: [
          [
            "时间质量",
            `${statusLabel(result.source_time_quality)}（TDX回溯成员，非PIT）`,
          ],
          ["分母完整组数", formatInt(s.denominator_complete_groups)],
          ["当日确证T0去重总数", formatInt(s.confirmed_t0_total)],
        ],
      }),
    );

    const tableHost = document.createElement("div");
    renderDataTable(tableHost, {
      columns: [
        {
          key: "board_name",
          label: "方向（行业/GN）",
          render: (row) =>
            `${KIND_LABELS[row.board_kind] || row.board_kind} · ${row.board_name}`,
        },
        {
          key: "confirmed_total_count",
          label: "确认涨停",
          numeric: true,
          render: (row) =>
            row.confirmed_extra_count
              ? `${formatInt(row.confirmed_total_count)}（名录外+${formatInt(row.confirmed_extra_count)}）`
              : formatInt(row.confirmed_total_count),
        },
        {
          key: "density",
          label: "当日密度 / 近5日合并",
          render: (row) =>
            `${row.density == null ? "分母未知" : formatPercent(row.density)} / ${row.rolling?.windows?.["5"]?.pooled_density == null ? "未知" : formatPercent(row.rolling.windows["5"].pooled_density)}`,
        },
        {
          key: "excess",
          label: "制度超额 / 倍数",
          render: (row) =>
            row.excess == null
              ? "分母未知"
              : `${formatNum(row.excess, 2)} / ${row.lift == null ? "NA" : `${formatNum(row.lift, 2)}x`}`,
        },
        {
          key: "sector_context",
          label: "原子变化 / Rotation",
          render: (row) => {
            const tags = [];
            if (row.new_cluster_signal) tags.push("新增聚集");
            if (row.single_stock_streak_only) tags.push("单股连板");
            if (row.confirmed_delta_vs_prev != null) {
              const d = row.confirmed_delta_vs_prev;
              tags.push(`较前日 ${d > 0 ? `+${d}` : d}`);
            }
            if (row.sector_context?.rotation_state) {
              tags.push(`Rotation:${row.sector_context.rotation_state}`);
            }
            return tags.join(" · ") || "观察中";
          },
        },
      ],
      rows: result.items || [],
      total: result.items?.length || 0,
      offset: 0,
      limit: 8,
      emptyState: { kind: "empty", title: "当日无涨停聚集方向" },
      onRowClick: (row) => onSelectBoard?.(row),
    });
    body.append(tableHost);
    panel.append(body);
    container.prepend(panel);
  } catch {
    // 顶部共性摘要失败绝不阻断今日全量涨停列表
  }
}

/**
 * 渲染「市场共性」主工作区（独立于事件证据聚类 /clusters，独立分页、轨迹与成员下钻）。
 */
export function renderCommonalityWorkspace(
  container,
  {
    targetSession,
    researchDate,
    signal,
    onOpenEvent,
    onOpenHistoryForBoard,
    initialBoard = null,
  },
) {
  let state = {
    boardKind: "",
    sort: "EXCESS",
    onlyActive: true,
    offset: 0,
    selectedBoard: initialBoard,
    memberScope: "LIMIT_UP",
    memberOffset: 0,
  };
  let localController = null;
  let drillController = null;
  if (signal) {
    signal.addEventListener(
      "abort",
      () => {
        localController?.abort();
        drillController?.abort();
      },
      { once: true },
    );
  }

  const wrapper = document.createElement("div");
  wrapper.className = "limit-up-stack";

  const toolbar = document.createElement("div");
  toolbar.className = "filter-bar";

  const kindSelect = document.createElement("select");
  kindSelect.className = "select-sm";
  kindSelect.setAttribute("aria-label", "共性板块类型");
  for (const [val, label] of [
    ["", "行业 + 概念（联合）"],
    ["INDUSTRY", "仅行业"],
    ["CONCEPT", "仅概念"],
  ]) {
    kindSelect.add(new Option(label, val));
  }

  const sortSelect = document.createElement("select");
  sortSelect.className = "select-sm";
  sortSelect.setAttribute("aria-label", "共性排序");
  for (const [val, label] of [
    ["EXCESS", "制度超额优先（推荐）"],
    ["CONFIRMED", "确认涨停数优先"],
    ["DENSITY", "名录内密度优先"],
    ["LIFT", "相对倍数优先"],
  ]) {
    sortSelect.add(new Option(label, val));
  }

  const activeToggle = document.createElement("input");
  activeToggle.type = "checkbox";
  activeToggle.checked = state.onlyActive;
  const activeLabel = document.createElement("label");
  activeLabel.className = "filter-field";
  activeLabel.append(
    activeToggle,
    "仅看当日有涨停组（取消可查看全量零涨停组）",
  );

  toolbar.append(kindSelect, sortSelect, activeLabel);

  const summaryHost = document.createElement("div");
  summaryHost.className = "limit-up-stack";
  const groupsHost = document.createElement("div");
  groupsHost.className = "panel";
  const crossThemeHost = document.createElement("div");
  crossThemeHost.className = "limit-up-stack";
  const drillHost = document.createElement("div");
  drillHost.className = "limit-up-stack";

  wrapper.append(toolbar, summaryHost, groupsHost, crossThemeHost, drillHost);
  container.replaceChildren(wrapper);

  async function loadGroups(nextOffset = 0) {
    state.offset = nextOffset;
    localController?.abort();
    localController = new AbortController();
    const activeSignal = localController.signal;
    if (signal?.aborted) return;

    groupsHost.replaceChildren(
      createStatusView({ kind: "loading", title: "读取确定性市场共性…" }),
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
          offset: state.offset,
          limit: COMMONALITY_PAGE_SIZE,
        },
        domain: "limit-up",
        tradeDate: targetSession,
        cache: false,
        signal: activeSignal,
      });
      if (activeSignal.aborted || signal?.aborted) return;

      summaryHost.replaceChildren();
      crossThemeHost.replaceChildren();

      if (result.status !== "AVAILABLE") {
        groupsHost.replaceChildren(
          createStatusView({
            kind: "empty",
            title: formatCommonalityStatus(result.status),
            detail:
              result.status === "NOT_DEPLOYED"
                ? "0132 迁移尚未部署，下方「事件证据聚类」仍可正常浏览。"
                : "当日缺少合法 R03 目标日绑定或尚未离线生产共性窄表。",
          }),
        );
        return;
      }

      const s = result.summary || {};
      const mcov = result.market_board_coverage || {};
      const boardCovText = ["MAIN_BOARD", "GEM", "STAR_BOARD"]
        .map((b) => {
          const item = mcov[b];
          const label =
            b === "MAIN_BOARD" ? "主板" : b === "GEM" ? "创业板" : "科创板";
          return item
            ? `${label} ${formatInt(item.close_limit_up)}/${formatInt(item.assessable)}`
            : `${label} 未知`;
        })
        .join(" · ");

      summaryHost.append(
        createEvidenceBlock({
          summary: "确定性市场共性覆盖与三板别基准（AI 未运行照常可用）",
          open: true,
          rows: [
            [
              "目标交易日 / 时间质量",
              `${result.target_session} · ${statusLabel(result.source_time_quality)}（不冒充历史PIT）`,
            ],
            ["全局三板别基准（K_r / N_r）", boardCovText],
            [
              "有效组 / 有涨停组 / 新增聚集",
              `${formatInt(s.total_groups)} / ${formatInt(s.active_groups)} / ${formatInt(s.new_cluster_groups)}`,
            ],
            [
              "分母完整组 / 未映射板块T0 / 确证T0去重总数",
              `${formatInt(s.denominator_complete_groups)} / ${s.unmapped_t0_count == null ? "未知" : formatInt(s.unmapped_t0_count)} / ${formatInt(s.confirmed_t0_total)}`,
            ],
            [
              "边界声明",
              "所有统计与同类观察仅限涨停专题内部使用，不写入正式选股、Priority、Focus 或 Cohort；不展示自创主力资金净流入。",
            ],
          ],
        }),
      );

      renderDataTable(groupsHost, {
        columns: [
          {
            key: "board_name",
            label: "行业 / GN 板块",
            render: (row) =>
              `${KIND_LABELS[row.board_kind] || row.board_kind} · ${row.board_name}`,
          },
          {
            key: "confirmed_total_count",
            label: "确认涨停（名录内/外）",
            numeric: true,
            render: (row) => {
              const totalText = formatInt(row.confirmed_total_count);
              if (!row.denominator_complete) return `${totalText}（分母待核）`;
              return row.confirmed_extra_count
                ? `${totalText}（${formatInt(row.confirmed_roster_count)}+${formatInt(row.confirmed_extra_count)}外）`
                : totalText;
            },
          },
          {
            key: "assessable_count",
            label: "可评估分母 n",
            numeric: true,
            render: (row) =>
              row.assessable_count == null
                ? "未知"
                : formatInt(row.assessable_count),
          },
          {
            key: "density",
            label: "密度 ρ",
            numeric: true,
            render: (row) => {
              if (row.density != null) return formatPercent(row.density);
              if (row.observed_roster_density != null) {
                return `${formatPercent(row.observed_roster_density)}（子集）`;
              }
              return "NA";
            },
          },
          {
            key: "expected",
            label: "期望 E",
            numeric: true,
            render: (row) => formatNum(row.expected, 2),
          },
          {
            key: "excess",
            label: "超额 excess",
            numeric: true,
            render: (row) => formatNum(row.excess, 2),
          },
          {
            key: "lift",
            label: "倍数 lift",
            numeric: true,
            render: (row) =>
              row.lift == null ? "NA" : `${formatNum(row.lift, 2)}x`,
          },
          {
            key: "baseline",
            label: "前20日基线密度（覆盖）",
            render: (row) => {
              const base = row.rolling?.baseline_prior_20;
              if (!base) return "未知";
              return `${base.median_density == null ? "未知" : formatPercent(base.median_density)} (${base.coverage_label})`;
            },
          },
          {
            key: "evolution",
            label: "原子变化 / Native / Rotation",
            render: (row) => {
              const parts = [];
              if (row.new_cluster_signal) parts.push("新增聚集");
              if (row.single_stock_streak_only) parts.push("单股连板");
              if (row.snapshot_changed_vs_prev) parts.push("成员快照变动");
              if (row.sector_context?.native_maturity) {
                parts.push(`Native:${row.sector_context.native_maturity}`);
              }
              if (row.sector_context?.rotation_state) {
                parts.push(row.sector_context.rotation_state);
              }
              return parts.join(" · ") || statusLabel(row.assessment_status);
            },
          },
          {
            key: "themes",
            label: "已绑定产业主题",
            render: (row) =>
              (row.linked_themes || []).map((t) => t.name).join("、") ||
              "待寻因/未绑定",
          },
        ],
        rows: result.items || [],
        total: result.total || 0,
        offset: state.offset,
        limit: COMMONALITY_PAGE_SIZE,
        getRowKey: (row) => `${row.board_kind}:${row.board_native_id}`,
        emptyState: {
          kind: "empty",
          title: state.onlyActive ? "当前筛选下无涨停组" : "暂无共性分组",
        },
        onPageChange: (next) => loadGroups(next),
        onRowClick: (row) => {
          state.selectedBoard = row;
          state.memberOffset = 0;
          loadBoardDrilldown();
        },
      });

      if (result.cross_industry_themes?.length) {
        crossThemeHost.append(
          createEvidenceBlock({
            summary: `跨行业已证产业主题（${result.cross_industry_themes.length} 条；无市场全体分母，仅报支持样本数）`,
            open: false,
            rows: result.cross_industry_themes.map((t) => [
              t.name,
              `当日关联T0 ${formatInt(t.matched_t0_count)}（去重股 ${formatInt(t.matched_symbol_count)}） · 阶段 ${t.lifecycle_stage || "未知"} · 不计算伪密度`,
            ]),
          }),
        );
      }

      if (state.selectedBoard) {
        loadBoardDrilldown();
      }
    } catch (error) {
      if (activeSignal.aborted) return;
      groupsHost.replaceChildren(
        createStatusView({
          kind: "error",
          title: "市场共性读取失败",
          detail: error.message,
          actionLabel: "重试",
          onAction: () => loadGroups(state.offset),
        }),
      );
    }
  }

  async function loadBoardDrilldown() {
    const board = state.selectedBoard;
    if (!board) return;
    drillController?.abort();
    drillController = new AbortController();
    const activeSignal = drillController.signal;

    drillHost.replaceChildren(
      createStatusView({
        kind: "loading",
        title: `读取 ${board.board_name || board.board_native_id} 近30会话演化与成员明细…`,
      }),
    );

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
            member_scope: state.memberScope,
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

      const evo = seriesRes.adjacent_evolution || {};
      const base20 = seriesRes.rolling?.baseline_prior_20 || {};
      const win5 = seriesRes.rolling?.windows?.["5"] || {};
      const win20 = seriesRes.rolling?.windows?.["20"] || {};

      const headerBar = document.createElement("div");
      headerBar.className = "panel-tools";
      const openSectorBtn = document.createElement("button");
      openSectorBtn.type = "button";
      openSectorBtn.className = "btn btn-sm";
      openSectorBtn.textContent = "打开原板块详情";
      openSectorBtn.onclick = () =>
        navigateTo("sectors", {
          boardKind: board.board_kind,
          boardNativeId: board.board_native_id,
          tradeDate: targetSession,
        });

      const limitUpTabBtn = document.createElement("button");
      limitUpTabBtn.type = "button";
      limitUpTabBtn.className = `btn btn-sm ${state.memberScope === "LIMIT_UP" ? "btn-primary" : ""}`;
      limitUpTabBtn.textContent = "当日涨停 T0 成员";
      limitUpTabBtn.onclick = () => {
        state.memberScope = "LIMIT_UP";
        state.memberOffset = 0;
        loadBoardDrilldown();
      };

      const peerTabBtn = document.createElement("button");
      peerTabBtn.type = "button";
      peerTabBtn.className = `btn btn-sm ${state.memberScope === "NON_LIMIT_UP" ? "btn-primary" : ""}`;
      peerTabBtn.textContent = "未涨停同类观察（专题内）";
      peerTabBtn.onclick = () => {
        state.memberScope = "NON_LIMIT_UP";
        state.memberOffset = 0;
        loadBoardDrilldown();
      };

      const openHistoryBtn = document.createElement("button");
      openHistoryBtn.type = "button";
      openHistoryBtn.className = "btn btn-sm";
      openHistoryBtn.textContent = "查看该板块历史研究";
      openHistoryBtn.onclick = () => onOpenHistoryForBoard?.(board);

      headerBar.append(
        limitUpTabBtn,
        peerTabBtn,
        openHistoryBtn,
        openSectorBtn,
      );

      const evoBlock = createEvidenceBlock({
        summary: `${seriesRes.board_name || board.board_native_id} · 近30会话统计与相邻日原子演化`,
        open: true,
        rows: [
          [
            "近30会话事件次数 / 去重主体数",
            `${formatInt(seriesRes.recent_events_count)} 次 / ${formatInt(seriesRes.recent_unique_symbol_count)} 只${seriesRes.recent_unresolved_identity_events ? `（另身份未证 ${formatInt(seriesRes.recent_unresolved_identity_events)} 次）` : ""}（不互换）`,
          ],
          [
            "近5日 / 近20日合并密度（证券-日）",
            `${win5.pooled_density == null ? "未知" : formatPercent(win5.pooled_density)} (${win5.coverage_label || "0/5"}) · ${win20.pooled_density == null ? "未知" : formatPercent(win20.pooled_density)} (${win20.coverage_label || "0/20"})`,
          ],
          [
            "前20日基线（不含当日）",
            `密度中位 ${base20.median_density == null ? "未知" : formatPercent(base20.median_density)} · 超额中位 ${formatNum(base20.median_excess, 2)} · 覆盖 ${base20.coverage_label || "0/20"}`,
          ],
          [
            "相邻会话原子演化（延续 / 新增 / 离开 / 净变化）",
            evo.status === "UNKNOWN"
              ? `未知（${evo.reason || "前一官方会话缺失"}）`
              : evo.status === "COMPLETE"
                ? `${formatInt(evo.continued_count)} / +${formatInt(evo.added_count)} / -${formatInt(evo.left_count)} / 净 ${evo.net_change > 0 ? `+${evo.net_change}` : evo.net_change}`
                : `部分可证：观察差 ${formatInt(evo.observed_continued_count)}/+${formatInt(evo.observed_added_count)}/-${formatInt(evo.observed_left_count)} · 可证下界 ${formatInt(evo.proven_continued_count)}/+${formatInt(evo.proven_added_count)}/-${formatInt(evo.proven_left_count)}（未知不作确定性增减）`,
          ],
          ...(evo.status !== "UNKNOWN"
            ? [
                [
                  "新增拆解（既有成员 / 新进板块 / 前日未知未证 / 身份未证）",
                  `${formatInt(evo.added_existing_member_symbols?.length)} / ${formatInt(evo.added_new_member_symbols?.length)} / ${formatInt(evo.added_unproven_prev_unknown_symbols?.length)} / ${formatInt(evo.added_identity_unresolved_symbols?.length)}`,
                ],
                [
                  "离开拆解（已证不涨停 / 移出板块 / 停牌或ST / 限价未知 / 身份未证 / 同码身份未知重叠）",
                  `${formatInt(evo.left_assessed_not_limit_up_symbols?.length)} / ${formatInt(evo.left_removed_from_board_symbols?.length)} / ${formatInt(evo.left_ineligible_or_suspended_symbols?.length)} / ${formatInt(evo.left_unknown_limit_or_eligibility_symbols?.length)} / ${formatInt(evo.left_identity_unresolved_symbols?.length)} / ${formatInt(evo.identity_unresolved_overlap_symbols?.length)}`,
                ],
              ]
            : []),
          [
            "现役板块 Native / 宽度 / 行情覆盖 / Rotation",
            `${seriesRes.sector_context?.native_maturity || "未知"} / ${seriesRes.sector_context?.breadth_up_ratio == null ? "未知" : formatPercent(seriesRes.sector_context.breadth_up_ratio)} / ${seriesRes.sector_context?.quote_coverage == null ? "未知" : formatPercent(seriesRes.sector_context.quote_coverage)} / ${seriesRes.sector_context?.rotation_state || "未知"}`,
          ],
        ],
      });

      const seriesHost = document.createElement("div");
      seriesHost.className = "panel";
      renderDataTable(seriesHost, {
        columns: [
          { key: "trade_date", label: "官方会话" },
          {
            key: "status",
            label: "覆盖",
            render: (r) =>
              r.status === "NOT_COMPUTED"
                ? "缺绑定/断点（不补0）"
                : statusLabel(r.status),
          },
          {
            key: "confirmed_total_count",
            label: "确认涨停",
            numeric: true,
            render: (r) =>
              r.confirmed_total_count == null
                ? "—"
                : formatInt(r.confirmed_total_count),
          },
          {
            key: "assessable_count",
            label: "可评估 n",
            numeric: true,
            render: (r) =>
              r.assessable_count == null ? "—" : formatInt(r.assessable_count),
          },
          {
            key: "density",
            label: "密度",
            numeric: true,
            render: (r) => (r.density == null ? "—" : formatPercent(r.density)),
          },
          {
            key: "excess",
            label: "超额",
            numeric: true,
            render: (r) => (r.excess == null ? "—" : formatNum(r.excess, 2)),
          },
        ],
        rows: [...(seriesRes.points || [])].reverse(),
        total: seriesRes.points?.length || 0,
        offset: 0,
        limit: 30,
        emptyState: { kind: "empty", title: "近30会话无共性记录" },
      });

      const membersSummaryBlock = (() => {
        const ps = membersRes.profile_summary;
        if (!ps) return null;
        const commWarnRows =
          membersRes.status === "COMMONALITY_NOT_COMPUTED"
            ? [
                [
                  "共性聚合有效性",
                  membersRes.commonality_note ||
                    "该板块共性聚合未完成或待刷新，当前仅展示独立现役事实。",
                ],
              ]
            : [];
        if (state.memberScope === "LIMIT_UP") {
          return createEvidenceBlock({
            summary: `全组涨停画像统计（共 ${formatInt(ps.group_total_count)} 只）与当前页统计分列${membersRes.status === "COMMONALITY_NOT_COMPUTED" ? " · 共性待刷新" : ""}`,
            open: membersRes.status === "COMMONALITY_NOT_COMPUTED",
            rows: [
              ...commWarnRows,
              [
                "全组连板分布（精确首板 / 连板≥2 / 未知）",
                `${formatInt(ps.group_exact_first_count)} / ${formatInt(ps.group_multi_streak_count)} / ${formatInt(ps.group_unknown_streak_count)}`,
              ],
              [
                "全组 RAW 成交额合计（非净流入）",
                `${ps.group_raw_amount_sum == null ? "未知" : formatInt(ps.group_raw_amount_sum)}（已知 ${formatInt(ps.group_raw_amount_known)} · 未知 ${formatInt(ps.group_raw_amount_unknown)}）`,
              ],
              [
                "当前页连板分布（精确首板 / 连板≥2 / 未知）",
                `${formatInt(ps.page_exact_first_count)} / ${formatInt(ps.page_multi_streak_count)} / ${formatInt(ps.page_unknown_streak_count)}`,
              ],
              [
                "当前页 RAW 成交额合计",
                `${ps.page_raw_amount_sum == null ? "未知" : formatInt(ps.page_raw_amount_sum)}（已知 ${formatInt(ps.page_raw_amount_known)} · 未知 ${formatInt(ps.page_raw_amount_unknown)}）`,
              ],
            ],
          });
        }
        return createEvidenceBlock({
          summary: `专题内未涨停同类统计（全组已证可评估 ${formatInt(ps.group_non_limit_total)} 只）${membersRes.status === "COMMONALITY_NOT_COMPUTED" ? " · 共性待刷新" : ""}`,
          open: membersRes.status === "COMMONALITY_NOT_COMPUTED",
          rows: [
            ...commWarnRows,
            [
              "当前页结构分类（有信号 / 无信号 / 输入未知）",
              `${formatInt(ps.page_with_signal)} / ${formatInt(ps.page_without_signal)} / ${formatInt(ps.page_structure_unknown)}`,
            ],
            [
              "范围说明",
              membersRes.scope_note || "仅限涨停专题内部观察，不写入正式选股。",
            ],
          ],
        });
      })();

      const membersHost = document.createElement("div");
      membersHost.className = "panel";
      if (state.memberScope === "LIMIT_UP") {
        renderDataTable(membersHost, {
          columns: [
            {
              key: "source_symbol",
              label: "涨停 T0 证券",
              render: (r) =>
                r.display_name
                  ? `${r.source_symbol} · ${r.display_name}`
                  : r.source_symbol,
            },
            { key: "board_at_t0", label: "板别" },
            {
              key: "t0_streak_exact",
              label: "连板（精确/下界）",
              render: (r) =>
                r.t0_streak_exact != null
                  ? `${r.t0_streak_exact}板`
                  : r.t0_streak_lower_bound != null
                    ? `≥${r.t0_streak_lower_bound}板`
                    : "未知",
            },
            {
              key: "pre_ret20",
              label: "T0前20日收益",
              render: (r) =>
                r.pre_ret20 == null ? "未知" : formatPercent(r.pre_ret20),
            },
            {
              key: "raw_amount",
              label: "RAW成交额 / 换手",
              render: (r) =>
                `${r.raw_amount == null ? "未知" : formatInt(r.raw_amount)} / ${r.raw_turn == null ? "未知" : formatPercent(r.raw_turn)}`,
            },
            {
              key: "rps20",
              label: "RPS20 / 趋势",
              render: (r) =>
                `${r.daily_context?.rps20 ?? "未知"} / ${r.daily_context?.trend || "未知"}`,
            },
            {
              key: "risk_level",
              label: "风险 / D1 锚",
              render: (r) =>
                `${r.daily_context?.risk_level || "未知"} / ${(r.daily_context?.anchor_states || []).join("、") || "无"}`,
            },
            {
              key: "review_status",
              label: "T0 独立归因",
              render: (r) => statusLabel(r.review_status || "PENDING"),
            },
          ],
          rows: membersRes.items || [],
          total: membersRes.total || 0,
          offset: state.memberOffset,
          limit: COMMONALITY_PAGE_SIZE,
          emptyState: { kind: "empty", title: "该板块当日无确证涨停成员" },
          onPageChange: (next) => {
            state.memberOffset = next;
            loadBoardDrilldown();
          },
          onRowClick: (row) =>
            onOpenEvent?.(row.limit_event_id, {
              as_of: targetSession,
              research_date: researchDate || targetSession,
              view: "RETROSPECTIVE",
            }),
        });
      } else {
        renderDataTable(membersHost, {
          columns: [
            {
              key: "source_symbol",
              label: "未涨停可评估同类（专题内）",
              render: (r) =>
                r.display_name
                  ? `${r.source_symbol} · ${r.display_name}`
                  : r.source_symbol,
            },
            {
              key: "peer_category",
              label: "结构分类",
              render: (r) =>
                PEER_CATEGORY_LABELS[r.peer_category] || r.peer_category,
            },
            {
              key: "touched_limit_up",
              label: "触板未封",
              render: (r) => statusLabel(r.touched_limit_up || "UNKNOWN"),
            },
            {
              key: "rps20",
              label: "RPS20 / 趋势",
              render: (r) =>
                `${r.daily_context?.rps20 ?? "未知"} / ${r.daily_context?.trend || "未知"}`,
            },
            {
              key: "risk",
              label: "风险 / D1 锚",
              render: (r) =>
                `${r.daily_context?.risk_level || "未知"} / ${(r.daily_context?.anchor_states || []).join("、") || "无"}`,
            },
          ],
          rows: membersRes.items || [],
          total: membersRes.total || 0,
          offset: state.memberOffset,
          limit: COMMONALITY_PAGE_SIZE,
          emptyState: { kind: "empty", title: "该板块当日无可评估未涨停成员" },
          onPageChange: (next) => {
            state.memberOffset = next;
            loadBoardDrilldown();
          },
          onRowClick: (row) =>
            navigateToStock(row.source_symbol, {
              from: "limit-up",
              tradeDate: targetSession,
            }),
        });
      }

      drillHost.replaceChildren(
        evoBlock,
        headerBar,
        ...(membersSummaryBlock ? [membersSummaryBlock] : []),
        membersHost,
        seriesHost,
      );
    } catch (error) {
      if (activeSignal.aborted) return;
      drillHost.replaceChildren(
        createStatusView({
          kind: "error",
          title: "板块共性下钻读取失败",
          detail: error.message,
          actionLabel: "重试",
          onAction: () => loadBoardDrilldown(),
        }),
      );
    }
  }

  kindSelect.onchange = () => {
    state.boardKind = kindSelect.value;
    loadGroups(0);
  };
  sortSelect.onchange = () => {
    state.sort = sortSelect.value;
    loadGroups(0);
  };
  activeToggle.onchange = () => {
    state.onlyActive = activeToggle.checked;
    loadGroups(0);
  };

  loadGroups(0);
}
