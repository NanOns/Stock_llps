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

function formatDistSummary(dist, formatter) {
  if (!dist) return "未知";
  const known = formatInt(dist.known_count);
  const unk = formatInt(dist.unknown_count);
  if (!dist.known_count) return `全部未知（未知 ${unk}）`;
  const med = formatter(dist.median);
  const p25 = formatter(dist.p25);
  const p75 = formatter(dist.p75);
  return `中位 ${med}（P25 ${p25} ~ P75 ${p75} · 已知 ${known} / 未知 ${unk}）`;
}

function formatCatSummary(dist) {
  if (!dist) return "未知";
  const entries = Object.entries(dist.counts || {});
  const body = entries.length
    ? entries.map(([k, v]) => `${k}:${formatInt(v)}`).join(" · ")
    : "无已证项";
  return `${body}（已知 ${formatInt(dist.known_count)} / 未知 ${formatInt(dist.unknown_count)}）`;
}

function formatMappingSummary(summary) {
  const s = summary || {};
  const missing = s.missing_board_kinds || [];
  if (s.mapping_coverage_status === "COMPLETE") {
    return `行业+概念双侧已绑定 · 未映射T0 ${s.unmapped_t0_count == null ? "未知" : formatInt(s.unmapped_t0_count)}`;
  }
  if (s.mapping_coverage_status === "PARTIAL") {
    const missText = missing.map((k) => KIND_LABELS[k] || k).join("、");
    return `单侧绑定（缺${missText}） · 未匹配T0为映射未知 ${formatInt(s.mapping_unknown_t0_count)}（不判全量未映射）`;
  }
  return `行业/概念均未绑定 · 映射未知 ${s.mapping_unknown_t0_count == null ? "未知" : formatInt(s.mapping_unknown_t0_count)}`;
}

function formatSingleStockTag(row) {
  if (row.single_stock_streak_only) return "单股连板";
  if (row.single_stock_first_board_only) return "单股首板";
  if (row.single_stock_streak_unknown) return "单股(连板未知)";
  return null;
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
        summary: `全量有效组 ${formatInt(s.total_groups)} · 有涨停组 ${formatInt(s.active_groups)} · 新增聚集 ${formatInt(s.new_cluster_groups)} · ${formatMappingSummary(s)}`,
        open: false,
        rows: [
          [
            "时间质量",
            `${statusLabel(result.source_time_quality)}（TDX回溯成员，非PIT）`,
          ],
          ["分母完整组数", formatInt(s.denominator_complete_groups)],
          ["当日确证T0去重总数", formatInt(s.confirmed_t0_total)],
          ["板块映射覆盖", formatMappingSummary(s)],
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
          render: (row) => {
            if (row.confirmed_total_count == null) return "未知";
            const totalText = formatInt(row.confirmed_total_count);
            if (row.confirmed_extra_count) {
              return `${totalText}（名录外+${formatInt(row.confirmed_extra_count)}）`;
            }
            return row.assessable_count == null
              ? `≥${totalText}（下界）`
              : totalText;
          },
        },
        {
          key: "density",
          label: "当日密度 / 近5日合并",
          render: (row) => {
            const dText =
              row.density != null
                ? formatPercent(row.density)
                : row.observed_roster_density != null
                  ? `${formatPercent(row.observed_roster_density)}（子集）`
                  : "分母未知";
            const w5Text =
              row.rolling?.windows?.["5"]?.pooled_density == null
                ? "未知"
                : formatPercent(row.rolling.windows["5"].pooled_density);
            return `${dText} / ${w5Text}`;
          },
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
            const singleTag = formatSingleStockTag(row);
            if (singleTag) tags.push(singleTag);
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
    onOpenTrackingForBoard,
    onOpenChangesForBoard,
    onOpenTrackingForTheme,
    onOpenHistoryForTheme,
    initialBoard = null,
  },
) {
  let state = {
    boardKind: "",
    sort: "EXCESS",
    onlyActive: true,
    offset: 0,
    themeOffset: 0,
    selectedBoard: initialBoard,
    selectedTheme: null,
    themeMemberScope: "LIMIT_UP",
    themePeerCategory: "",
    themeMemberOffset: 0,
    memberScope: "LIMIT_UP",
    peerCategory: "",
    memberOffset: 0,
  };
  let localController = null;
  let drillController = null;
  let themeDrillController = null;
  if (signal) {
    signal.addEventListener(
      "abort",
      () => {
        localController?.abort();
        drillController?.abort();
        themeDrillController?.abort();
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
  const themeDrillHost = document.createElement("div");
  themeDrillHost.className = "limit-up-stack";
  const drillHost = document.createElement("div");
  drillHost.className = "limit-up-stack";

  wrapper.append(
    toolbar,
    summaryHost,
    groupsHost,
    crossThemeHost,
    themeDrillHost,
    drillHost,
  );
  container.replaceChildren(wrapper);

  const CROSS_INDUSTRY_STATUS_LABELS = {
    CONFIRMED_CROSS_INDUSTRY: "已证跨行业共同样本",
    CONFIRMED_CROSS_INDUSTRY_MIXED_DIRECTION: "已证跨行业（含负向暴露）",
    SINGLE_INDUSTRY_VERIFIED: "同行业已证主题",
    INDUSTRY_MAPPING_UNKNOWN: "行业映射缺证（不称跨行业）",
    SINGLE_SUBJECT_ONLY: "仅单只已证主体",
    CANDIDATE_OR_DISPUTED_ONLY: "仅待核线索或反证",
  };

  const RELATION_TIER_LABELS = {
    VERIFIED: "已核证产业关系",
    CANDIDATE_UNVERIFIED: "待核线索（未证）",
    DISPUTED_OR_COUNTER: "存在争议/反证",
  };

  const DIRECTION_LABELS = {
    POSITIVE: "正向暴露",
    NEGATIVE: "负向暴露（非受益）",
    MIXED: "混合暴露",
    UNKNOWN: "方向未知",
  };

  const FIN_DIR_LABELS = {
    POSITIVE_YOY: "同比为正",
    NEGATIVE_YOY: "同比为负",
    FLAT_YOY: "同比持平",
    UNKNOWN: "缺证/未知",
  };

  function renderCrossIndustryThemesSection(result) {
    crossThemeHost.replaceChildren();
    const items = result.cross_industry_themes || [];
    const total = result.cross_industry_themes_total ?? items.length;
    if (!items.length && total === 0) return;

    const panel = document.createElement("div");
    panel.className = "panel";
    const heading = document.createElement("div");
    heading.className = "panel-header";
    const titleEl = document.createElement("h3");
    titleEl.textContent = `跨行业产业主题与证据线索（共 ${formatInt(total)} 条；无市场全体分母，与TDX板块分列）`;
    heading.append(titleEl);
    const tableHost = document.createElement("div");
    renderDataTable(tableHost, {
      columns: [
        {
          key: "name",
          label: "产业主题",
          render: (t) => t.name || `#${t.theme_id}`,
        },
        {
          key: "cross_industry_status",
          label: "跨行业核证判定",
          render: (t) =>
            CROSS_INDUSTRY_STATUS_LABELS[t.cross_industry_status] ||
            t.cross_industry_status ||
            "未知",
        },
        {
          key: "verified",
          label: "已证T0（受益/负向）",
          render: (t) =>
            `${formatInt(t.verified_symbol_count || 0)}股（${formatInt(t.verified_beneficiary_symbol_count || 0)}正 / ${formatInt(t.verified_negative_symbol_count || 0)}负）`,
        },
        {
          key: "industries",
          label: "已证行业分布",
          render: (t) =>
            t.distinct_industry_count == null
              ? "行业未知"
              : `${formatInt(t.distinct_industry_count)}行业（${(t.industry_names || []).slice(0, 3).join("、") || "-"}）`,
        },
        {
          key: "pending",
          label: "待核线索 / 反证",
          render: (t) =>
            `待核 ${formatInt(t.candidate_unverified_symbol_count || 0)} / 反证 ${formatInt(t.disputed_symbol_count || 0)}`,
        },
        {
          key: "state",
          label: "研究状态 / 覆盖 / PIT",
          render: (t) =>
            `${t.lifecycle_stage || "未研究"} · ${statusLabel(t.coverage_status || "UNKNOWN")} · ${t.pit_status === "NON_PIT_CURRENT_RELATION" ? "NON_PIT" : "当日时钟"}`,
        },
      ],
      rows: items,
      total,
      offset: state.themeOffset,
      limit: 30,
      getRowKey: (t) => String(t.theme_id),
      emptyState: { kind: "empty", title: "当日无关联产业主题" },
      onPageChange: (next) => {
        state.themeOffset = next;
        loadGroups(state.offset);
      },
      onRowClick: (row) => {
        state.selectedTheme = row;
        state.themeMemberOffset = 0;
        loadThemeDrilldown();
      },
    });
    panel.append(heading, tableHost);
    crossThemeHost.append(panel);
    if (state.selectedTheme) {
      loadThemeDrilldown();
    }
  }

  async function loadThemeDrilldown() {
    const theme = state.selectedTheme;
    if (!theme) return;
    themeDrillController?.abort();
    themeDrillController = new AbortController();
    const activeSignal = themeDrillController.signal;

    themeDrillHost.replaceChildren(
      createStatusView({
        kind: "loading",
        title: `读取产业主题「${theme.name}」证据、成员与财务对照…`,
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
            state.themeMemberScope === "NON_LIMIT_UP" && state.themePeerCategory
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

      const tmeta = res.theme || {};
      const sum = res.summary || {};
      const finDist = Object.entries(sum.page_financial_directions || {})
        .map(([k, v]) => `${FIN_DIR_LABELS[k] || k}: ${formatInt(v)}`)
        .join(" · ");

      const evidenceRows = [
        [
          "跨行业判定",
          `${CROSS_INDUSTRY_STATUS_LABELS[sum.cross_industry_status] || sum.cross_industry_status || "未知"} · ${sum.status_note || ""}`,
        ],
        [
          "传导机制与覆盖",
          `${tmeta.mechanism || "待研究"}（覆盖：${statusLabel(tmeta.coverage_status || "NOT_RESEARCHED")} · ${tmeta.pit_status === "NON_PIT_CURRENT_RELATION" ? "NON_PIT 后验关系" : "按研究时钟"}）`,
        ],
        [
          "反证与竞争解释",
          tmeta.counterpoints ||
            (tmeta.hypotheses?.length
              ? `已记录 ${formatInt(tmeta.hypotheses.length)} 条竞争解释`
              : "暂无已记录反证或竞争解释"),
        ],
        [
          "验证节点",
          [
            tmeta.next_check_status ? `状态:${tmeta.next_check_status}` : "",
            tmeta.next_check_session ? `会话:${tmeta.next_check_session}` : "",
            tmeta.next_check_condition
              ? `条件:${tmeta.next_check_condition}`
              : "",
          ]
            .filter(Boolean)
            .join(" · ") || "未设验证节点",
        ],
        [
          "已关联事件与原文",
          (res.events || []).length
            ? (res.events || [])
                .slice(0, 5)
                .map(
                  (ev) =>
                    `[#${ev.catalyst_event_id} ${ev.role}/${ev.verification_status}] ${ev.title}（原文 ${formatInt((ev.evidences || []).length)} 条）`,
                )
                .join("；")
            : "暂无已登记原文事件",
        ],
        [
          "当前页财务方向分布",
          finDist ||
            "暂无可用财务数据（不同公司财务方向独立展示，不合并强归为共同改善）",
        ],
      ];
      if (state.themeMemberScope === "NON_LIMIT_UP") {
        const unknownCnt =
          sum.non_limit_unknown_eligibility_excluded_count || 0;
        const covAvail = sum.non_limit_coverage_available;
        const eligText =
          covAvail === false
            ? `缺当日有效涨停覆盖（${res.status || "NOT_COMPUTED"}），${formatInt(unknownCnt)} 只待评价已证关系暂无法判定当日资格，绝不混作已证未涨停或确证为 0`
            : covAvail === true && unknownCnt > 0
              ? `${res.status === "UNKNOWN" ? "全部资格未知（UNKNOWN）" : "部分覆盖（PARTIAL）"}，${formatInt(unknownCnt)} 只已证关系当日资格未知（未知ST/缺限价/跨上市段）未纳入已证统计`
              : covAvail === true
                ? "当日覆盖完整（AVAILABLE），全部待评价已证关系已完成当日资格判定"
                : "无待评价已证非涨停产业关系（AVAILABLE）";
        evidenceRows.push(
          ["未涨停资格覆盖状态", eligText],
          [
            "未涨停已证产业同类排除说明",
            `已排除待核/未证关系 ${formatInt(sum.non_limit_candidate_unverified_excluded_count || 0)} 只、争议/反证 ${formatInt(sum.non_limit_disputed_excluded_count || 0)} 只、当日不具备资格 ${formatInt(sum.non_limit_ineligible_excluded_count || 0)} 只、当日资格未知 ${formatInt(unknownCnt)} 只；仅限专题内观察，不入正式选股/Focus/Cohort`,
          ],
        );
      }

      const infoBlock = createEvidenceBlock({
        summary: `产业主题下钻：${tmeta.name || theme.name}（独立 T0 归因与公司研究分列）`,
        open: true,
        rows: evidenceRows,
      });

      const bar = document.createElement("div");
      bar.className = "filter-bar";
      const scopeSel = document.createElement("select");
      scopeSel.className = "select-sm";
      scopeSel.setAttribute("aria-label", "主题成员视角");
      scopeSel.add(
        new Option("主题当日涨停 T0（含已证/待核/反证）", "LIMIT_UP"),
      );
      scopeSel.add(
        new Option(
          "未涨停已证产业同类（跨行业/跨板块，专题内）",
          "NON_LIMIT_UP",
        ),
      );
      scopeSel.value = state.themeMemberScope;
      scopeSel.onchange = () => {
        state.themeMemberScope = scopeSel.value;
        state.themeMemberOffset = 0;
        loadThemeDrilldown();
      };
      bar.append(scopeSel);

      if (state.themeMemberScope === "NON_LIMIT_UP") {
        const pSel = document.createElement("select");
        pSel.className = "select-sm";
        pSel.setAttribute("aria-label", "产业同类结构筛选");
        const pCounts = sum.peer_category_counts || {};
        pSel.add(new Option("全部已证产业同类", ""));
        pSel.add(
          new Option(
            `同类且有结构变化 (${formatInt(pCounts.PEER_WITH_STRUCTURE_SIGNAL || 0)})`,
            "PEER_WITH_STRUCTURE_SIGNAL",
          ),
        );
        pSel.add(
          new Option(
            `同类无结构信号 (${formatInt(pCounts.PEER_WITHOUT_STRUCTURE_SIGNAL || 0)})`,
            "PEER_WITHOUT_STRUCTURE_SIGNAL",
          ),
        );
        pSel.add(
          new Option(
            `结构输入未知 (${formatInt(pCounts.PEER_STRUCTURE_INPUT_UNKNOWN || 0)})`,
            "PEER_STRUCTURE_INPUT_UNKNOWN",
          ),
        );
        pSel.value = state.themePeerCategory;
        pSel.onchange = () => {
          state.themePeerCategory = pSel.value;
          state.themeMemberOffset = 0;
          loadThemeDrilldown();
        };
        bar.append(pSel);
      }

      const openThemeTrackingBtn = document.createElement("button");
      openThemeTrackingBtn.type = "button";
      openThemeTrackingBtn.className = "btn btn-sm";
      openThemeTrackingBtn.textContent = "进入30日追踪";
      openThemeTrackingBtn.onclick = () =>
        onOpenTrackingForTheme?.({
          theme_id: theme.theme_id,
          name: tmeta.name || theme.name || `#${theme.theme_id}`,
        });

      const openThemeHistoryBtn = document.createElement("button");
      openThemeHistoryBtn.type = "button";
      openThemeHistoryBtn.className = "btn btn-sm";
      openThemeHistoryBtn.textContent = "查看该主题历史研究";
      openThemeHistoryBtn.onclick = () =>
        onOpenHistoryForTheme?.({
          theme_id: theme.theme_id,
          name: tmeta.name || theme.name || `#${theme.theme_id}`,
        });

      bar.append(openThemeTrackingBtn, openThemeHistoryBtn);

      const closeBtn = document.createElement("button");
      closeBtn.type = "button";
      closeBtn.className = "btn-secondary btn-sm";
      closeBtn.textContent = "关闭主题下钻";
      closeBtn.onclick = () => {
        state.selectedTheme = null;
        themeDrillHost.replaceChildren();
      };
      bar.append(closeBtn);

      const tableHost = document.createElement("div");
      tableHost.className = "panel";
      renderDataTable(tableHost, {
        columns: [
          {
            key: "source_symbol",
            label: "证券 / 行业",
            render: (r) => {
              const inds = (r.industries || [])
                .map((x) => x.board_name)
                .join("、");
              return `${r.source_symbol} · ${r.stock_name || ""}（${inds || "行业未知"}）`;
            },
          },
          {
            key: "relation_tier",
            label: "关系核证 / 方向 / 机制",
            render: (r) =>
              `${RELATION_TIER_LABELS[r.relation_tier] || r.relation_tier} · ${r.relation_kind}/${DIRECTION_LABELS[r.direction] || r.direction}`,
          },
          {
            key: "evidences",
            label: "原文证据 / 机制说明",
            render: (r) => {
              const evs = r.relation_evidences || [];
              const first = evs[0];
              const evText = first
                ? `证据#${first.evidence_id}(${first.access_status}) ${first.source_name || ""}`
                : "无原文";
              return `${evText} · ${(r.mechanism || "").slice(0, 40)}`;
            },
          },
          {
            key: "disposition",
            label:
              state.themeMemberScope === "LIMIT_UP"
                ? "独立T0归因 / 公司研究"
                : "正式结构三态（D0/D1/D2）",
            render: (r) =>
              state.themeMemberScope === "LIMIT_UP"
                ? `T0:${statusLabel(r.t0_review_status || "NOT_ASSESSED")}(${r.t0_attribution_grade || "UNKNOWN"}) / 公司:${statusLabel(r.company_review_status || "NOT_RESEARCHED")}`
                : `${PEER_CATEGORY_LABELS[r.peer_category] || r.peer_category || "未知"}（D0:${r.d0_state}/D1:${r.d1_state}/D2:${r.d2_state}）`,
          },
          {
            key: "financial",
            label: "财务披露对照（报告期/同比/估值）",
            render: (r) => {
              const f = r.financial || {};
              if (f.financial_status === "NOT_AVAILABLE") {
                return "缺证/无分析时点前可用披露";
              }
              const yoy = f.yoy_pni ?? f.yoy_ni ?? f.yoy_net_profit;
              const yoyText =
                yoy == null ? "同比未知" : `净利同比 ${formatNum(yoy, 2)}`;
              const peText =
                f.pe_ttm == null ? "PE未知" : `PE ${formatNum(f.pe_ttm, 1)}`;
              return `${f.latest_report_end || "报告期未知"}(披${f.published_date || "未知"}) · ${yoyText}(${FIN_DIR_LABELS[f.financial_direction] || "未知"}) · ${peText}`;
            },
          },
        ],
        rows: res.items || [],
        total: res.total || 0,
        offset: state.themeMemberOffset,
        limit: COMMONALITY_PAGE_SIZE,
        emptyState: (() => {
          if (state.themeMemberScope === "LIMIT_UP") {
            return { kind: "empty", title: "该主题当日无关联涨停 T0" };
          }
          const unknownCnt =
            sum.non_limit_unknown_eligibility_excluded_count || 0;
          if (sum.non_limit_coverage_available === false) {
            return {
              kind: "empty",
              title: "当日缺少有效涨停覆盖，无法判定未涨停已证产业同类",
              detail: `存在 ${formatInt(unknownCnt)} 只已证产业关系，因当日缺有效涨停覆盖暂不可评价（非确证无同类）。`,
            };
          }
          if (unknownCnt > 0 && !state.themePeerCategory) {
            return {
              kind: "empty",
              title: "当日无可确认的未涨停已证产业同类（存在资格未知）",
              detail: `另有 ${formatInt(unknownCnt)} 只已证产业关系当日资格未知（未知ST/缺限价/跨上市段）未纳入统计，非确证无同类。`,
            };
          }
          if (state.themePeerCategory) {
            return {
              kind: "empty",
              title: "当前结构筛选下无已证未涨停产业同类",
            };
          }
          return {
            kind: "empty",
            title: "该主题当日确证无已证未涨停产业同类",
          };
        })(),
        onPageChange: (next) => {
          state.themeMemberOffset = next;
          loadThemeDrilldown();
        },
        onRowClick: (row) => {
          if (state.themeMemberScope === "LIMIT_UP" && row.limit_event_id) {
            onOpenEvent?.(row.limit_event_id, {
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

      themeDrillHost.replaceChildren(infoBlock, bar, tableHost);
    } catch (error) {
      if (activeSignal.aborted) return;
      themeDrillHost.replaceChildren(
        createStatusView({
          kind: "error",
          title: "产业主题下钻读取失败",
          detail: error.message,
          actionLabel: "重试",
          onAction: () => loadThemeDrilldown(),
        }),
      );
    }
  }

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
          theme_offset: state.themeOffset,
          theme_limit: 30,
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
                ? "0132 迁移尚未部署，下方「跨行业产业主题」与「事件证据聚类」仍可正常浏览。"
                : "当日缺少合法 R03 目标日绑定或尚未离线生产共性窄表，独立可见的产业主题证据仍在下方展示。",
          }),
        );
        renderCrossIndustryThemesSection(result);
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
              "分母完整组 / 确证T0去重总数",
              `${formatInt(s.denominator_complete_groups)} / ${formatInt(s.confirmed_t0_total)}`,
            ],
            [
              "行业/概念映射覆盖（不将单侧缺失当全量未映射）",
              formatMappingSummary(s),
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
              if (row.confirmed_total_count == null) return "未知";
              const totalText = formatInt(row.confirmed_total_count);
              const hasExtraSplit =
                row.confirmed_roster_count != null &&
                row.confirmed_extra_count != null &&
                row.confirmed_extra_count > 0;
              if (!row.denominator_complete) {
                if (hasExtraSplit) {
                  return `${totalText}（${formatInt(row.confirmed_roster_count)}+${formatInt(row.confirmed_extra_count)}外·分母待核）`;
                }
                if (row.assessable_count == null) {
                  return `≥${totalText}（无名录下界）`;
                }
                return `${totalText}（分母待核）`;
              }
              return hasExtraSplit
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
              const singleTag = formatSingleStockTag(row);
              if (singleTag) parts.push(singleTag);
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

      renderCrossIndustryThemesSection(result);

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
            peer_category:
              state.memberScope === "NON_LIMIT_UP" && state.peerCategory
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

      const evo = seriesRes.adjacent_evolution || {};
      const base20 = seriesRes.rolling?.baseline_prior_20 || {};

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

      const openTrackingBtn = document.createElement("button");
      openTrackingBtn.type = "button";
      openTrackingBtn.className = "btn btn-sm";
      openTrackingBtn.textContent = "进入30日追踪";
      openTrackingBtn.onclick = () => onOpenTrackingForBoard?.(board);

      const openChangesBtn = document.createElement("button");
      openChangesBtn.type = "button";
      openChangesBtn.className = "btn btn-sm";
      openChangesBtn.textContent = "进入变化发现";
      openChangesBtn.onclick = () => onOpenChangesForBoard?.(board);

      const openHistoryBtn = document.createElement("button");
      openHistoryBtn.type = "button";
      openHistoryBtn.className = "btn btn-sm";
      openHistoryBtn.textContent = "查看该板块历史研究";
      openHistoryBtn.onclick = () => onOpenHistoryForBoard?.(board);

      const peerCategorySelect = document.createElement("select");
      peerCategorySelect.className = "select-sm";
      peerCategorySelect.setAttribute("aria-label", "未涨停同类结构筛选");
      for (const [val, label] of [
        ["", "全部未涨停同类"],
        ["PEER_WITH_STRUCTURE_SIGNAL", "仅看有正式结构信号"],
        ["PEER_WITHOUT_STRUCTURE_SIGNAL", "仅看确证无结构信号"],
        ["PEER_STRUCTURE_INPUT_UNKNOWN", "仅看结构输入未知"],
      ]) {
        peerCategorySelect.add(new Option(label, val));
      }
      peerCategorySelect.value = state.peerCategory;
      peerCategorySelect.onchange = () => {
        state.peerCategory = peerCategorySelect.value;
        state.memberOffset = 0;
        loadBoardDrilldown();
      };

      headerBar.append(
        limitUpTabBtn,
        peerTabBtn,
        ...(state.memberScope === "NON_LIMIT_UP" ? [peerCategorySelect] : []),
        openTrackingBtn,
        openChangesBtn,
        openHistoryBtn,
        openSectorBtn,
      );

      const looSummary = membersRes.loo_summary;
      const looText = !looSummary
        ? "未加载"
        : looSummary.status === "NOT_COMPUTED"
          ? "当日 R03_SECTOR_LOO 未完成"
          : `支持本板块 ${formatInt(looSummary.supports_current_board_count)} / 他板块 ${formatInt(looSummary.supports_other_board_count)} / 未选中 ${formatInt(looSummary.not_selected_count)} / 未知 ${formatInt(looSummary.unknown_count)}（证券日级事实，非板块指标）`;

      const evoBlock = createEvidenceBlock({
        summary: `${seriesRes.board_name || board.board_native_id} · 近30会话统计、六窗口与相邻日原子演化`,
        open: true,
        rows: [
          [
            "近30会话事件次数 / 去重主体数",
            seriesRes.recent_events_count == null
              ? "未计算（窗口内无有效会话，不补0）"
              : `${formatInt(seriesRes.recent_events_count)} 次 / ${formatInt(seriesRes.recent_unique_symbol_count)} 只${seriesRes.recent_unresolved_identity_events ? `（另身份未证 ${formatInt(seriesRes.recent_unresolved_identity_events)} 次）` : ""}（有效会话 ${formatInt(seriesRes.valid_window_sessions)}/${formatInt(seriesRes.window_sessions)}，不互换）`,
          ],
          [
            "前20日基线（不含当日）",
            `密度中位 ${base20.median_density == null ? "未知" : formatPercent(base20.median_density)} · 超额中位 ${formatNum(base20.median_excess, 2)} · 覆盖 ${base20.coverage_label || "0/20"}（密度定义样本 ${formatInt(base20.density_defined_sessions)} 日）`,
          ],
          [
            "相邻会话原子演化（延续 / 新增 / 离开 / 净变化）",
            evo.status === "UNKNOWN"
              ? `未知（${evo.reason || "前一官方会话缺失"}）`
              : evo.status === "COMPLETE"
                ? `${formatInt(evo.continued_count)} / +${formatInt(evo.added_count)} / -${formatInt(evo.left_count)} / 净 ${evo.net_change > 0 ? `+${evo.net_change}` : evo.net_change}${evo.new_cluster_signal ? " · 可证新增聚集" : ""}`
                : `部分可证：观察差 ${formatInt(evo.observed_continued_count)}/+${formatInt(evo.observed_added_count)}/-${formatInt(evo.observed_left_count)} · 可证下界 ${formatInt(evo.proven_continued_count)}/+${formatInt(evo.proven_added_count)}/-${formatInt(evo.proven_left_count)}（未知不作确定性增减）`,
          ],
          ...(evo.status !== "UNKNOWN"
            ? [
                [
                  "新增拆解（可比原成员 / 前日ST或停牌 / 新进板块 / 同码换段 / 前日未知 / 身份未证）",
                  `${formatInt(evo.added_existing_member_symbols?.length)} / ${formatInt(evo.added_prev_ineligible_or_suspended_symbols?.length)} / ${formatInt(evo.added_new_member_symbols?.length)} / ${formatInt(evo.identity_changed_symbols?.length)} / ${formatInt(evo.added_unproven_prev_unknown_symbols?.length)} / ${formatInt(evo.added_identity_unresolved_symbols?.length)}（可比原成员合计 ${formatInt(evo.comparable_curr_count)}）`,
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
          ["证券日级 R03_SECTOR_LOO 支持汇总", looText],
        ],
      });

      // M04-02 六窗口统计表（1/3/5/10/20/30 官方会话：事件次数、去重主体、覆盖、合并密度与密度定义样本）
      const sixWindowRows = ["1", "3", "5", "10", "20", "30"]
        .map((wk) => {
          const w = seriesRes.rolling?.windows?.[wk];
          return w ? { window_key: wk, ...w } : null;
        })
        .filter(Boolean);
      const sixWindowsHost = document.createElement("div");
      sixWindowsHost.className = "panel";
      renderDataTable(sixWindowsHost, {
        columns: [
          {
            key: "window_sessions",
            label: "滚动窗口",
            render: (w) => `近 ${formatInt(w.window_sessions)} 会话`,
          },
          {
            key: "status",
            label: "覆盖（有效分母 / 有效确证 / 密度定义）",
            render: (w) =>
              `${statusLabel(w.status)} · ${w.coverage_label || `0/${w.window_sessions}`}（确证 ${formatInt(w.valid_confirmed_sessions)} · 密度定义 ${formatInt(w.density_defined_sessions)}）`,
          },
          {
            key: "window_events_count",
            label: "事件次数 / 去重主体",
            render: (w) => {
              const evCnt =
                w.window_events_count != null
                  ? w.window_events_count
                  : w.confirmed_events_sum;
              if (evCnt == null) return "未计算（不补0）";
              const uCnt =
                w.unique_identity_count == null
                  ? "未知"
                  : formatInt(w.unique_identity_count);
              const unres = w.unresolved_identity_events
                ? `（身份未证 ${formatInt(w.unresolved_identity_events)}）`
                : "";
              return `${formatInt(evCnt)} 次 / ${uCnt} 主体${unres}`;
            },
          },
          {
            key: "pooled_density",
            label: "合并密度 Σk/Σn",
            numeric: true,
            render: (w) =>
              w.pooled_density == null ? "—" : formatPercent(w.pooled_density),
          },
          {
            key: "median_daily_density",
            label: "日度密度中位 / 超额中位",
            render: (w) =>
              `${w.median_daily_density == null ? "—" : formatPercent(w.median_daily_density)} / ${formatNum(w.median_daily_excess, 2)}`,
          },
        ],
        rows: sixWindowRows,
        total: sixWindowRows.length,
        offset: 0,
        limit: 6,
        emptyState: { kind: "empty", title: "暂无六窗口统计" },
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
          const gp = ps.group_profile || {};
          const fd = gp.frozen_t0_distributions || {};
          const cd = gp.current_signal_distributions || {};
          const ar = gp.activity_ratio || {};
          const arText =
            ar.t0_to_assessable_amount_ratio != null
              ? `${formatPercent(ar.t0_to_assessable_amount_ratio)}（名录内T0 ${formatInt(ar.roster_t0_amount_sum)} / 可评估总体 ${formatInt(ar.assessable_amount_sum)}；配对成交非净流入）`
              : `不可计算（${ar.reason || "输入不完整"} · 名录内T0已知 ${formatInt(ar.roster_t0_amount_known)}/未知 ${formatInt(ar.roster_t0_amount_unknown)} · 可评估已知 ${ar.assessable_amount_known == null ? "未知" : formatInt(ar.assessable_amount_known)}）`;
          return createEvidenceBlock({
            summary: `全组涨停共同属性画像（共 ${formatInt(ps.group_total_count)} 只，换页不变）与当前页统计分列${membersRes.status === "COMMONALITY_NOT_COMPUTED" ? " · 共性待刷新" : ""}`,
            open: true,
            rows: [
              ...commWarnRows,
              [
                "全组连板分布（精确首板 / 精确连板≥2 / 下界连板≥2 / 未知）",
                `${formatInt(ps.group_exact_first_count)} / ${formatInt(ps.group_exact_multi_streak_count)} / ${formatInt(ps.group_lower_bound_multi_streak_count)} / ${formatInt(ps.group_unknown_streak_count)}`,
              ],
              ["全组一字板分布（冻结T0）", formatCatSummary(fd.one_word)],
              [
                "全组出生前收益（QFQ冻结：5 / 10 / 20 / 30日）",
                `5日 ${formatDistSummary(fd.pre_ret5, formatPercent)} ｜ 10日 ${formatDistSummary(fd.pre_ret10, formatPercent)} ｜ 20日 ${formatDistSummary(fd.pre_ret20, formatPercent)} ｜ 30日 ${formatDistSummary(fd.pre_ret30, formatPercent)}`,
              ],
              [
                "全组20日价格位置 / 量能活动基准（冻结T0）",
                `位置 ${formatDistSummary(fd.pre_position20, formatPercent)} ｜ 20日额比 ${formatDistSummary(fd.t0_amount_ratio20, formatRatio)}`,
              ],
              [
                "全组 RAW 成交额 / 换手分布（非净流入）",
                `合计 ${ps.group_raw_amount_sum == null ? "未知" : formatInt(ps.group_raw_amount_sum)}（已知 ${formatInt(ps.group_raw_amount_known)} / 未知 ${formatInt(ps.group_raw_amount_unknown)}） · 换手 ${formatDistSummary(fd.raw_turn, formatPercent)}`,
              ],
              ["同域成交活动占比（R2 §12.3）", arText],
              [
                "同日现役正式信号分布（D0 / D1 / D2）",
                `D0: ${formatCatSummary(cd.d0_state)} ｜ D1: ${formatCatSummary(cd.d1_state)} ｜ D2: ${formatCatSummary(cd.d2_state)}`,
              ],
              [
                "同日现役 RPS / 趋势 / 风险 / Priority 分布",
                `RPS20 ${formatDistSummary(cd.rps20, (v) => formatNum(v, 1))} ｜ 风险 ${formatCatSummary(cd.risk_level)} ｜ Priority ${formatCatSummary(cd.priority_status)}`,
              ],
              [
                "当前页摘要（连板首/连/未知 · RAW成交额）",
                `${formatInt(ps.page_exact_first_count)} / ${formatInt(ps.page_multi_streak_count)} / ${formatInt(ps.page_unknown_streak_count)} · ${ps.page_raw_amount_sum == null ? "未知" : formatInt(ps.page_raw_amount_sum)}（已知 ${formatInt(ps.page_raw_amount_known)} / 未知 ${formatInt(ps.page_raw_amount_unknown)}）`,
              ],
            ],
          });
        }
        return createEvidenceBlock({
          summary: `专题内未涨停同类统计（全组已证可评估 ${formatInt(ps.group_non_limit_total)} 只 · 名录${membersRes.roster_enumerable ? "可枚举" : "不可枚举/独立子集"}）${membersRes.status === "COMMONALITY_NOT_COMPUTED" ? " · 共性待刷新" : ""}`,
          open: true,
          rows: [
            ...commWarnRows,
            [
              "全组正式结构分类（有D0/D1/D2正向 / 三项全负 / 输入未知）",
              `${formatInt(ps.group_with_signal)} / ${formatInt(ps.group_without_signal)} / ${formatInt(ps.group_structure_unknown)}`,
            ],
            [
              "当前页结构分类（有信号 / 无信号 / 输入未知）",
              `${formatInt(ps.page_with_signal)} / ${formatInt(ps.page_without_signal)} / ${formatInt(ps.page_structure_unknown)}`,
            ],
            [
              "范围与关系边界",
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
              label: "正式结构三态（D0/D1/D2）",
              render: (r) => {
                const c = r.daily_context || {};
                const base =
                  PEER_CATEGORY_LABELS[r.peer_category] || r.peer_category;
                return `${base}（D0:${c.d0_state || "未知"}/D1:${c.d1_state || "未知"}/D2:${c.d2_state || "未知"}）`;
              },
            },
            {
              key: "relation_origin",
              label: "关联来源",
              render: (r) =>
                r.relation_origin === "BOARD_MEMBER_AND_VERIFIED_INDUSTRY"
                  ? `板块成员 + 已证产业(${(r.verified_industry_relations || []).map((x) => x.theme_name).join("、")})`
                  : "仅TDX板块成员（未证产业）",
            },
            {
              key: "touched_limit_up",
              label: "触板未封",
              render: (r) => statusLabel(r.touched_limit_up || "UNKNOWN"),
            },
            {
              key: "rps20",
              label: "RPS20 / 相邻日变化 / 趋势",
              render: (r) => {
                const c = r.daily_context || {};
                return `${c.rps20 ?? "未知"} (${c.rps20_change_state || "未知"}) / ${c.trend || "未知"}`;
              },
            },
            {
              key: "risk",
              label: "风险 / Priority / LOO",
              render: (r) => {
                const c = r.daily_context || {};
                const pri =
                  c.priority_status === "RANKABLE" && c.priority_rank != null
                    ? `#${c.priority_rank}`
                    : c.priority_status || "未知";
                const loo =
                  c.loo?.supports_current_board === true
                    ? "LOO支持本板"
                    : c.loo?.status || "未知";
                return `${c.risk_level || "未知"} / ${pri} / ${loo}`;
              },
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
        sixWindowsHost,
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
