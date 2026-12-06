import { renderDataTable } from "../../components/data-table.js";
import { createEvidenceBlock } from "../../components/evidence.js";
import { createStatusView } from "../../components/status-view.js";
import { createTabBar } from "../../components/tabs.js";
import { StockPriceChart } from "../../charts/price-chart.js";
import { adaptDailyTimeline } from "../../charts/chart-adapters.js";
import { requestRead } from "../../core/api.js";
import { formatInt, formatPercent } from "../../core/format.js";
import { statusLabel } from "../../core/labels.js";
import { navigateTo, navigateToStock } from "../../core/router.js";
import { appState, subscribe } from "../../core/state.js";

const BOARDS = { MAIN_BOARD: "主板", GEM: "创业板", STAR_BOARD: "科创板" };
const ENDPOINT_LABELS = {
  ACTUAL_CLOSE: "实际收盘",
  VERIFIED_TERMINAL_VALUE: "已证退市终值",
  SUSPENSION_ESTIMATE: "已证停牌估值",
};
const PAGE_SIZE = 50;
const CHANGES = {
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
  LIMIT_DOWN: "收盘跌停",
};

export function mount(root, context = {}) {
  let controller = null;
  let detailRequest = null;
  let detailChart = null;
  const themeId = context.params?.themeId;
  const symbolFilter = context.params?.symbol;
  let activeTab = themeId
    ? "clusters"
    : context.params?.tab === "tracking"
      ? "tracking"
      : "daily";
  const header = document.createElement("div");
  header.className = "page-header";
  const title = document.createElement("h1");
  title.className = "page-title";
  title.textContent = "涨停专题";
  const board = document.createElement("select");
  board.hidden = activeTab !== "daily";
  board.setAttribute("aria-label", "样本板别");
  board.add(new Option("全部板别", ""));
  for (const [key, label] of Object.entries(BOARDS)) {
    board.add(new Option(label, key));
  }
  header.append(title, board);
  const summary = document.createElement("div");
  const samples = document.createElement("div");
  samples.className = "panel";
  const details = document.createElement("div");
  const change = document.createElement("select");
  change.hidden = true;
  change.setAttribute("aria-label", "变化类别");
  change.add(new Option("全部已证变化", ""));
  for (const [key, label] of Object.entries(CHANGES)) {
    change.add(new Option(label, key));
  }
  header.append(change);
  const historyFilters = document.createElement("div");
  historyFilters.hidden = true;
  const fromDate = document.createElement("input");
  fromDate.type = "date";
  fromDate.setAttribute("aria-label", "样本起始日");
  const untilDate = document.createElement("input");
  untilDate.type = "date";
  untilDate.setAttribute("aria-label", "样本结束日");
  const group = document.createElement("select");
  group.setAttribute("aria-label", "历史样本分组");
  for (const [key, label] of [
    ["board", "按板别"],
    ["streak", "按梯队证据"],
    ["one_word", "按一字涨停"],
    ["early", "按提前发现证据"],
    ["catalyst", "按截至观察日已保存的归因等级"],
    ["financial", "按 T0 收盘已可得的利润变化"],
    ["market", "按 T0 当日市场环境"],
    ["all", "全部样本"],
  ]) {
    group.add(new Option(label, key));
  }
  const horizon = document.createElement("select");
  horizon.setAttribute("aria-label", "到期期限");
  for (const term of [1, 3, 5, 10, 20, 30]) {
    horizon.add(new Option(`T+${term}`, String(term)));
  }
  horizon.value = "5";
  const researchView = document.createElement("select");
  researchView.setAttribute("aria-label", "历史研究视角");
  researchView.add(new Option("当前复盘", "RETROSPECTIVE"));
  researchView.add(new Option("截至观察日已保存", "AS_SAVED"));
  historyFilters.append(fromDate, untilDate, horizon, group, researchView);
  const tabs = createTabBar({
    tabs: [
      { id: "daily", label: "今日涨停" },
      { id: "tracking", label: "30日追踪池" },
      { id: "changes", label: "变化发现" },
      { id: "clusters", label: "催化聚类" },
      { id: "history", label: "历史研究" },
    ],
    activeId: activeTab,
    onChange(id) {
      activeTab = id;
      board.hidden = id !== "daily";
      change.hidden = id !== "changes";
      historyFilters.hidden = id !== "history";
      load();
    },
  });
  root.replaceChildren(
    header,
    tabs.el,
    historyFilters,
    summary,
    samples,
    details,
  );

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
      const params =
        tab === "history"
          ? {
              from: fromDate.value || appState.availableDates.at(-1) || target,
              to: untilDate.value || target,
              as_of: target,
              horizon: horizon.value,
              group_by: group.value,
              view: researchView.value,
            }
          : {
              target_session: target,
              board: tab === "daily" ? board.value || undefined : undefined,
              symbol:
                tab !== "clusters" ? symbolFilter || undefined : undefined,
              theme_id: tab === "clusters" ? themeId : undefined,
              change: tab === "changes" ? change.value || undefined : undefined,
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
              ["已评估", formatInt(coverage.assessable)],
              ["确认非涨停", formatInt(coverage.close_not_limit_up)],
              ["触板未封", formatInt(coverage.touched_not_closed)],
              ["名录外独立确证", formatInt(coverage.confirmed_outside_roster)],
              ["确认涨停合计", formatInt(coverage.confirmed_total)],
              ...result.boards.map((item) => [
                BOARDS[item.board],
                `涨停 ${formatInt(item.close_limit_up)} · 可评估 ${formatInt(item.assessable)} · 板别范围 ${formatInt(item.target_board)}`,
              ]),
            ],
          }),
        );
      }
      renderDataTable(samples, {
        columns: [
          { key: "source_symbol", label: "证券" },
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
            key: "t0_evidence_quality",
            label: "证据质量",
            render: (row) => statusLabel(row.t0_evidence_quality),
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
        onRowClick: (item) => loadEvent(item.limit_event_id),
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

  async function loadEvent(eventId) {
    detailRequest?.abort();
    detailChart?.destroy();
    detailChart = null;
    detailRequest = new AbortController();
    const { signal } = detailRequest;
    details.replaceChildren(createStatusView({ kind: "loading" }));
    try {
      const result = await requestRead("/api/product/limit-up/event", {
        params: { limit_event_id: eventId, as_of: appState.tradeDate },
        cache: false,
        signal,
      });
      if (signal.aborted) return;
      const event = result.event;
      if (!event) {
        details.replaceChildren(
          createStatusView({ kind: "empty", title: "暂无该T0样本" }),
        );
        return;
      }
      const openStock = document.createElement("button");
      openStock.type = "button";
      openStock.textContent = "打开个股研究";
      openStock.onclick = () =>
        navigateToStock(event.source_symbol, {
          from: "limit-up",
          t0Date: event.t0_session,
        });
      details.replaceChildren(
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
            ["原系统发现交易日", event.early_discovery_session],
            ["距 T0 的会话数", event.early_discovery_age],
            ["原系统发现证据", statusLabel(event.early_discovery_quality)],
          ],
        }),
        openStock,
      );
      const chartHost = document.createElement("div");
      chartHost.className = "stock-chart-canvas-host";
      details.append(chartHost);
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
      detailChart.setOverlays({
        zones: [],
        lines: [],
        events: [{ time: event.t0_session, label: "T0", kind: "event" }],
      });
      details.append(
        createEvidenceBlock({
          summary: "催化归因",
          rows: [
            [
              "处置状态",
              statusLabel(result.assessment?.review_status || "PENDING"),
            ],
            ["已保存判断", result.assessment?.summary],
            ["竞争解释", result.assessment?.counterpoints],
          ],
        }),
      );
      for (const evidence of result.evidence) {
        const link = document.createElement("a");
        const url = new URL(evidence.url);
        if (!["http:", "https:"].includes(url.protocol)) continue;
        link.href = url.href;
        link.target = "_blank";
        link.rel = "noopener noreferrer";
        link.textContent = evidence.title;
        details.append(link);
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
        details.append(
          createEvidenceBlock({
            summary: `T+${row.horizon} · ${row.due_session || "到期日未覆盖"}`,
            rows: [
              [
                "端点类型",
                ENDPOINT_LABELS[row.endpoint_kind] ||
                  statusLabel(row.status || "UNKNOWN"),
              ],
              ["端点状态", statusLabel(row.endpoint_quality || row.status)],
              ["端点收益", formatPercent(row.end_return)],
              ...(row.quote_age_sessions != null
                ? [
                    [
                      "距最近实际收盘的会话数",
                      formatInt(row.quote_age_sessions),
                    ],
                  ]
                : []),
              ["最大有利波动", formatPercent(row.mfe)],
              ["最大不利波动", formatPercent(row.mae)],
              ["最大回撤", formatPercent(row.mdd)],
              [
                "再次涨停",
                statusLabel(
                  row.relimit_quality === "NOT_COMPUTED"
                    ? "NOT_COMPUTED"
                    : row.ever_relimit,
                ),
              ],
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
            onAction: () => loadEvent(eventId),
          }),
        );
    }
  }

  function renderClusters(result, offset) {
    summary.append(
      createEvidenceBlock({
        summary: "当日涨停催化聚类",
        open: true,
        rows: [
          ["交易日", result.target_session],
          ["截至研究自然日", result.research_date],
          ["归因覆盖", statusLabel(result.status)],
          ["确认T0", formatInt(result.confirmed_t0_count)],
          ["仍待核证T0", formatInt(result.pending_t0_count)],
        ],
      }),
    );
    renderDataTable(samples, {
      columns: [
        { key: "title", label: "关联事件" },
        { key: "samples", label: "去重T0数", numeric: true },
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
      onRowClick(row) {
        details.replaceChildren(
          createEvidenceBlock({
            summary: row.title,
            open: true,
            rows: [
              ["来源域", row.source_domain],
              ["核证状态", statusLabel(row.verification_status)],
            ],
          }),
        );
        for (const theme of row.themes) {
          const button = document.createElement("button");
          button.type = "button";
          button.textContent = theme.name;
          button.onclick = () =>
            navigateTo("catalysts", { themeId: theme.theme_id });
          details.append(button);
        }
      },
    });
  }

  function renderHistory(result, params) {
    const comparison = result.scope_comparison;
    samples.replaceChildren(
      createEvidenceBlock({
        summary: `T+${result.horizon} · 描述性历史收益`,
        open: true,
        rows: [
          ["观察日", result.as_of],
          ["覆盖状态", statusLabel(result.status)],
          [
            "研究视角",
            result.view === "AS_SAVED" ? "截至观察日已保存" : "当前复盘",
          ],
          [
            "历史限制",
            result.saved_before
              ? "仅显示仍可读的已保存结果，后续替换的旧值无法还原"
              : "采用当前有效的后验事实",
          ],
          ["样本解释", "重复个股与重叠窗口可能相关"],
          [
            "已评价 / 完整覆盖会话",
            `${formatInt(comparison.evaluated_sessions)} / ${formatInt(comparison.complete_sessions)}`,
          ],
          ["可枚举名录会话", formatInt(comparison.sessions_with_roster_counts)],
          ["名录内可评估证券日", formatInt(comparison.assessable_stock_days)],
          [
            "名录内确认未涨停证券日",
            formatInt(comparison.confirmed_non_limit_stock_days),
          ],
          ["对照口径", "来源名录范围的描述性计数，未进行样本匹配"],
          [
            "同期正式 Cohort 样本证券日",
            formatInt(comparison.cohort_stock_days),
          ],
          [
            "同期正式 Cohort 证券 / 会话",
            `${formatInt(comparison.cohort_stocks)} / ${formatInt(comparison.cohort_sessions)}`,
          ],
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
        ],
      }),
    );
    for (const item of result.items) {
      const drilldown = document.createElement("button");
      drilldown.type = "button";
      drilldown.textContent = `查看 ${item.samples} 条样本`;
      drilldown.onclick = () => loadHistorySamples(params, item.group_key);
      samples.append(
        createEvidenceBlock({
          summary:
            BOARDS[item.group_key] ||
            {
              ALL: "全部样本",
              EXACT: "连板数确切",
              LOWER_BOUND_ONLY: "仅连板下界",
              UNKNOWN: "缺证",
              TRUE: "一字涨停",
              FALSE: "其他涨停",
              OBSERVED: "提前发现有实证",
              RETROSPECTIVE_MATCH: "后验匹配",
              NOT_COMPUTED: "未评价",
              TURN_PROFIT: "扭亏",
              TURN_LOSS: "转亏",
              BREAK_EVEN: "涉及盈亏平衡",
              NO_SIGN_TRANSITION: "同期原生利润未发生符号切换",
              DEFENSIVE: "防御",
              EXPANSIVE: "扩张",
              IMPROVING: "改善",
              MIXED: "分化",
            }[item.group_key] ||
            item.group_key,
          open: true,
          rows: [
            [
              "样本 / 证券 / T0日",
              `${item.samples} / ${item.stocks} / ${item.sessions}`,
            ],
            ["已到期 / 已计算", `${item.mature} / ${item.generated}`],
            [
              "实证提前发现 / 后验匹配 / 未评价",
              `${item.early_observed} / ${item.early_retrospective} / ${item.early_uncomputed}`,
            ],
            ["未计算 / 未到期", `${item.uncomputed} / ${item.not_due}`],
            ["实际收盘收益均值", formatPercent(item.end_return_mean)],
            ["实际收盘收益中位数", formatPercent(item.end_return_median)],
            [
              "实际收盘收益四分位区间",
              `${formatPercent(item.end_return_p25)} 至 ${formatPercent(item.end_return_p75)}`,
            ],
            ["T0日等权收益均值", formatPercent(item.equal_day_return_mean)],
            ["正收益比例", formatPercent(item.positive_end_return_rate)],
            ["再次涨停比例", formatPercent(item.ever_relimit_rate)],
            [
              "再次涨停已知分母 / 未知",
              `${item.ever_relimit_true + item.ever_relimit_false} / ${item.ever_relimit_unknown}`,
            ],
            ["再次涨停精确次数样本", formatInt(item.relimit_count_n)],
            ["再次涨停待补算", formatInt(item.relimit_needs_refresh)],
            ["达峰日龄有效样本", formatInt(item.peak_age_n)],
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
            ].map(([key, label]) => [
              label,
              `均值 ${formatPercent(item[`${key}_mean`])} · 有效 ${item[`${key}_n`]} · 缺证 ${item[`${key}_unknown`]}`,
            ]),
          ],
        }),
      );
      samples.append(drilldown);
    }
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
      renderDataTable(details, {
        columns: [
          { key: "source_symbol", label: "证券" },
          { key: "t0_session", label: "T0" },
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
        onRowClick: (row) => loadEvent(row.limit_event_id),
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
    summary.append(
      createEvidenceBlock({
        summary: "观察窗口覆盖",
        open: true,
        rows: [
          ["观察日", result.target_session],
          ["状态", statusLabel(result.status)],
          [
            changesOnly ? "发现变化的证券" : "活动证券",
            formatInt(result.total),
          ],
          ["完整覆盖会话", formatInt(result.observed_sessions)],
          ["独立身份缺口", formatInt(result.unresolved_event_count)],
        ],
      }),
    );
    renderDataTable(samples, {
      columns: [
        { key: "source_symbol", label: "证券" },
        { key: "latest_t0_session", label: "最新T0" },
        { key: "earliest_active_t0_session", label: "最早活动T0" },
        { key: "active_event_count", label: "活动样本", numeric: true },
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
        details.replaceChildren(
          ...item.events.map((event) =>
            createEvidenceBlock({
              summary: `${event.birth_symbol} · T0 ${event.t0_session}`,
              open: true,
              rows: [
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
            }),
          ),
        );
        for (const event of item.events) {
          const button = document.createElement("button");
          button.type = "button";
          button.textContent = `查看 ${event.t0_session} 样本`;
          button.onclick = () => loadEvent(event.limit_event_id);
          details.append(button);
        }
      },
    });
  }

  const refresh = () => load();
  board.addEventListener("change", refresh);
  change.addEventListener("change", refresh);
  fromDate.addEventListener("change", refresh);
  untilDate.addEventListener("change", refresh);
  group.addEventListener("change", refresh);
  researchView.addEventListener("change", refresh);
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
      board.removeEventListener("change", refresh);
      change.removeEventListener("change", refresh);
      fromDate.removeEventListener("change", refresh);
      untilDate.removeEventListener("change", refresh);
      group.removeEventListener("change", refresh);
      researchView.removeEventListener("change", refresh);
      horizon.removeEventListener("change", refresh);
    },
  };
}
