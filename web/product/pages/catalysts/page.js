import { renderDataTable } from "../../components/data-table.js";
import {
  currentResearchStatusBlock,
  readCurrentResearchStatus,
  appendHypotheses,
  sourceLink,
} from "../../components/catalyst-evidence.js";
import { createEvidenceBlock } from "../../components/evidence.js";
import { createStatusView } from "../../components/status-view.js";
import { createTabBar } from "../../components/tabs.js";
import { requestRead } from "../../core/api.js";
import { formatPercent } from "../../core/format.js";
import { FINANCIAL_CHANGE_LABELS, statusLabel } from "../../core/labels.js";
import { financialChangeEvidence } from "../../core/financial-display.js";
import {
  navigateTo,
  navigateToSector,
  navigateToStock,
} from "../../core/router.js";
import { subscribe } from "../../core/state.js";

const PAGE_LIMIT = 24;
const VIEWS = [
  { id: "discoveries", label: "今日发现" },
  { id: "themes", label: "主线追踪" },
  { id: "stock", label: "个股与基本面变化" },
  { id: "history", label: "历史与研究依据" },
];

function todayInChina() {
  const fields = new Intl.DateTimeFormat("en", {
    timeZone: "Asia/Shanghai",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  }).formatToParts();
  const part = (name) => fields.find(({ type }) => type === name).value;
  return `${part("year")}-${part("month")}-${part("day")}`;
}

export function mount(root, context = {}) {
  let selectedCompany = context.params?.symbol || "";
  let activeThemeId = null;
  let view = context.params?.symbol
    ? "stock"
    : context.params?.themeId
      ? "themes"
      : "discoveries";
  let controller = null;
  let detailController = null;

  function createField(labelText, control) {
    const field = document.createElement("label");
    field.className = "filter-field";
    field.append(labelText, control);
    return field;
  }

  function appendEvidenceAction(block, actionEl) {
    const host = block.querySelector(".evidence-content") || block;
    let actions = host.querySelector(":scope > .evidence-actions");
    if (!actions) {
      actions = document.createElement("div");
      actions.className = "evidence-actions";
      host.append(actions);
    }
    actions.append(actionEl);
  }

  const header = document.createElement("div");
  header.className = "page-header";
  const headerLeft = document.createElement("div");
  headerLeft.className = "page-header-left";
  const title = document.createElement("h1");
  title.className = "page-title";
  title.textContent = "事件催化";
  const headerTools = document.createElement("div");
  headerTools.className = "panel-tools";
  const day = document.createElement("input");
  day.type = "date";
  day.className = "input-sm";
  day.max = todayInChina();
  day.value = context.params?.researchDate || day.max;
  day.setAttribute("aria-label", "研究自然日");
  const dayField = createField("研究自然日", day);
  const historyView = document.createElement("select");
  historyView.className = "select-sm";
  historyView.setAttribute("aria-label", "事件历史研究视图");
  historyView.add(new Option("当时已知", "AS_KNOWN"));
  historyView.add(new Option("当前复盘", "RETROSPECTIVE"));
  const historyViewField = createField("研究视角", historyView);
  headerTools.append(dayField, historyViewField);
  const form = document.createElement("form");
  form.className = "filter-bar";
  form.hidden = view !== "stock";
  const symbol = document.createElement("input");
  symbol.className = "input-sm catalysts-symbol-input";
  symbol.setAttribute("aria-label", "来源证券代码");
  symbol.placeholder = "输入证券代码筛选";
  symbol.value = context.params?.symbol || "";
  const relationKind = document.createElement("select");
  relationKind.className = "select-sm";
  relationKind.setAttribute("aria-label", "公司关系类别");
  for (const [key, label] of [
    ["", "全部关系"],
    ["DIRECT", "直接业务"],
    ["INDIRECT", "间接产业链"],
    ["CONCEPT", "仅概念映射"],
    ["UNKNOWN", "关系未知"],
  ]) {
    relationKind.add(new Option(label, key));
  }
  const reportEnd = document.createElement("input");
  reportEnd.type = "date";
  reportEnd.className = "input-sm";
  reportEnd.setAttribute("aria-label", "财务报告期");
  reportEnd.title = "按财务报告期筛选（可选）";
  const find = document.createElement("button");
  find.type = "submit";
  find.className = "btn btn-sm btn-primary";
  find.textContent = "筛选候选";
  const browseCompany = document.createElement("button");
  browseCompany.type = "button";
  browseCompany.className = "btn btn-sm";
  browseCompany.textContent = "查看公司历史";
  browseCompany.addEventListener("click", () => {
    if (!symbol.value.trim()) {
      symbol.focus();
      return;
    }
    selectedCompany = symbol.value.trim();
    load();
  });
  form.append(
    createField("证券代码", symbol),
    createField("关系类别", relationKind),
    createField("财务报告期", reportEnd),
    find,
    browseCompany,
  );
  const filters = document.createElement("form");
  filters.className = "filter-bar";
  const search = document.createElement("input");
  search.type = "search";
  search.className = "input-sm catalysts-search-input";
  search.maxLength = 120;
  const sourceDomain = document.createElement("select");
  sourceDomain.className = "select-sm";
  sourceDomain.setAttribute("aria-label", "事件来源域");
  for (const [key, label] of [
    ["", "全部来源域"],
    ["POLICY", "政策"],
    ["INDUSTRY", "产业"],
    ["COMPANY_DISCLOSURE", "公司披露"],
    ["OVERSEAS", "海外"],
  ]) {
    sourceDomain.add(new Option(label, key));
  }
  const sourceDomainField = createField("来源域", sourceDomain);
  const direction = document.createElement("select");
  direction.className = "select-sm";
  direction.setAttribute("aria-label", "事件传导方向");
  for (const [key, label] of [
    ["", "全部方向"],
    ["POSITIVE", "正向"],
    ["NEGATIVE", "负向"],
    ["MIXED", "混合"],
    ["UNKNOWN", "未知"],
  ]) {
    direction.add(new Option(label, key));
  }
  const directionField = createField("方向", direction);
  const verification = document.createElement("select");
  verification.className = "select-sm";
  verification.setAttribute("aria-label", "事件核证状态");
  for (const [key, label] of [
    ["", "全部核证状态"],
    ["UNVERIFIED", "待核证"],
    ["PARTIAL", "部分核证"],
    ["VERIFIED", "已核证"],
    ["DISPUTED", "有争议"],
  ]) {
    verification.add(new Option(label, key));
  }
  const verificationField = createField("核证", verification);
  const themeState = document.createElement("select");
  themeState.className = "select-sm";
  themeState.setAttribute("aria-label", "主题研究状态");
  for (const [key, label] of [
    ["", "全部主题状态"],
    ["EARLY", "初始线索"],
    ["DEVELOPING", "逐步形成"],
    ["UPGRADING", "实质强化"],
    ["REALIZING", "有落实证据"],
    ["MIXED", "分歧"],
    ["WEAKENING", "证据弱化"],
    ["INACTIVE", "暂无进展"],
    ["REFUTED", "已有反证"],
  ]) {
    themeState.add(new Option(label, key));
  }
  const themeStateField = createField("主题状态", themeState);
  const filterButton = document.createElement("button");
  filterButton.type = "submit";
  filterButton.className = "btn btn-sm btn-primary";
  filterButton.textContent = "筛选";
  const material = document.createElement("select");
  material.className = "select-sm";
  material.setAttribute("aria-label", "主题实质变化");
  material.add(new Option("全部研究", "0"));
  material.add(new Option("有实质变化", "1"));
  const materialField = createField("变化筛选", material);
  filters.append(
    search,
    sourceDomainField,
    directionField,
    verificationField,
    themeStateField,
    materialField,
    filterButton,
  );

  function syncFilters() {
    form.hidden = view !== "stock";
    filters.hidden = view === "stock";
    sourceDomainField.hidden = view === "themes";
    directionField.hidden = view === "themes";
    verificationField.hidden = view === "themes";
    themeStateField.hidden = view !== "themes";
    materialField.hidden = view !== "themes";
    historyViewField.hidden = view === "discoveries";
    const label = view === "themes" ? "主题名称" : "事件类别";
    search.placeholder = label;
    search.setAttribute("aria-label", label);
  }
  const summary = document.createElement("div");
  summary.className = "catalysts-stack";
  const list = document.createElement("div");
  list.className = "panel";
  const details = document.createElement("div");
  details.className = "catalysts-stack";
  const tabs = createTabBar({
    tabs: VIEWS,
    activeId: view,
    onChange(id) {
      view = id;
      activeThemeId = null;
      search.value = "";
      sourceDomain.value = "";
      direction.value = "";
      verification.value = "";
      themeState.value = "";
      syncFilters();
      load();
    },
  });
  headerLeft.append(title, tabs.el);
  header.append(headerLeft, headerTools);
  syncFilters();
  root.replaceChildren(header, form, filters, summary, list, details);

  function read(kind, params, signal) {
    return requestRead(`/api/product/catalysts/${kind}`, {
      params,
      domain: "catalysts",
      cache: false,
      signal,
    });
  }

  function showError(host, error, retry) {
    host.replaceChildren(
      createStatusView({
        kind: "error",
        title: "研究结果读取失败",
        detail: error.message,
        actionLabel: "重试",
        onAction: retry,
      }),
    );
  }

  function showEvent(event, back) {
    detailController?.abort();
    details.replaceChildren(
      createEvidenceBlock({
        summary: event.title,
        open: true,
        rows: [
          ["事实", event.fact_summary],
          ["研究状态", statusLabel(event.verification_status)],
          ["事实发生", event.occurred_at || event.occurred_date],
          ["公开时间", event.published_at || event.published_date],
          ["应用首次收到", event.first_seen_at],
          ["应用接受", event.accepted_at],
          ["事实关联", statusLabel(event.relation_type)],
          ["原事件编号", event.related_event_id],
        ],
      }),
    );
    if (back) {
      const topActions = document.createElement("div");
      topActions.className = "panel-tools";
      const previous = document.createElement("button");
      previous.type = "button";
      previous.className = "btn btn-sm";
      previous.textContent = "← 返回主题";
      previous.onclick = back;
      topActions.append(previous);
      details.prepend(topActions);
    }
    for (const evidence of event.evidence || []) {
      const block = createEvidenceBlock({
        summary: evidence.title,
        rows: [
          ["来源", evidence.source_name],
          ["证据立场", statusLabel(evidence.stance)],
          ["引用说明", evidence.supports_fact],
          ["公开时间", evidence.published_at || evidence.published_date],
          ["首次发现", evidence.first_seen_at || evidence.accepted_at],
          ["可核状态", statusLabel(evidence.access_status)],
          ["原文实际访问", evidence.retrieved_at],
          ["应用核证时钟", evidence.access_attested_at],
        ],
      });
      sourceLink(block, evidence);
      details.append(block);
    }
    const feedback = document.createElement("div");
    feedback.className = "catalysts-stack";
    const feedbackTools = document.createElement("div");
    feedbackTools.className = "panel-tools";
    const button = document.createElement("button");
    button.type = "button";
    button.className = "btn btn-sm btn-primary";
    button.textContent = "查看关联证券首次市场观察";
    const selectedDay = day.value;
    const selectedView =
      view === "discoveries" ? "RETROSPECTIVE" : historyView.value;
    const eventController = new AbortController();
    detailController = eventController;
    let feedbackController = null;
    eventController.signal.addEventListener("abort", () =>
      feedbackController?.abort(),
    );
    button.onclick = () => loadFeedback();
    feedbackTools.append(button);
    feedback.append(feedbackTools);
    details.append(feedback);

    async function loadFeedback(offset = 0) {
      if (eventController.signal.aborted) return;
      feedbackController?.abort();
      feedbackController = new AbortController();
      const { signal } = feedbackController;
      feedback.replaceChildren(createStatusView({ kind: "loading" }));
      try {
        const result = await read(
          "market-feedback",
          {
            event_id: event.catalyst_event_id,
            research_date: selectedDay,
            view: selectedView,
            offset,
            limit: PAGE_LIMIT,
          },
          signal,
        );
        if (signal.aborted) return;
        renderDataTable(feedback, {
          columns: [
            { key: "source_symbol", label: "证券" },
            {
              key: "relation_kind",
              label: "关联类别",
              render: (row) => statusLabel(row.relation_kind),
            },
            { key: "session_date", label: "首个已证可观察日" },
            {
              key: "response_quality",
              label: "观察质量",
              render: (row) =>
                statusLabel(row.response_quality, {
                  EARLIER_SESSION_UNKNOWN: `前序缺证（身份 ${row.identity_unknown} 日，行情 ${row.source_unknown} 日）`,
                  SUSPENDED: "已证停牌",
                }),
            },
            {
              key: "stock_return",
              label: "未复权单日涨跌幅",
              render: (row) => formatPercent(row.stock_return),
            },
            {
              key: "market_excess",
              label: "前复权相对市场",
              render: (row) => formatPercent(row.market_excess),
            },
            {
              key: "trend",
              label: "当日趋势 / 延伸",
              render: (row) =>
                [
                  statusLabel(row.trend || row.trend_quality || "UNKNOWN"),
                  statusLabel(
                    row.extension || row.extension_quality || "UNKNOWN",
                  ),
                ].join(" / "),
            },
            {
              key: "anchor_states",
              label: "当日结构",
              render: (row) =>
                row.anchor_states
                  ?.map((state) => statusLabel(state))
                  .join("、") || statusLabel(row.anchor_quality || "UNKNOWN"),
            },
            {
              key: "limit_event_id",
              label: "涨停专题",
              render: (row) => (row.limit_event_id ? "已确认涨停" : "—"),
            },
          ],
          rows: result.items,
          total: result.total,
          offset,
          limit: PAGE_LIMIT,
          onPageChange: loadFeedback,
          onRowClick(row) {
            if (row.session_date)
              navigateToStock(row.source_symbol, {
                from: "catalysts",
                tradeDate: row.session_date,
              });
          },
          emptyState: { kind: "empty", title: "该视角暂无可读的证券反馈" },
        });
        feedback.prepend(
          createEvidenceBlock({
            summary: "响应范围",
            rows: [
              ["观察起点", result.first_eligible_session],
              [
                "已证可评估 / 关联证券",
                result.total == null
                  ? null
                  : `${result.evaluable} / ${result.total}`,
              ],
              ["已证首次响应", result.first_proven],
              ["结果", statusLabel(result.status)],
              [
                "时点视角",
                result.pit_status === "NON_PIT"
                  ? "当前复盘（NON_PIT）"
                  : "当时已知",
              ],
            ],
          }),
        );
        if (result.timing === "DATE_ONLY") {
          const note = document.createElement("p");
          note.className = "catalysts-note";
          note.textContent =
            "同日公开时点缺少可信证据，从公开日期后的下一官方会话观察。";
          feedback.prepend(note);
        }
      } catch (error) {
        if (!signal.aborted)
          showError(feedback, error, () => loadFeedback(offset));
      }
    }
  }

  async function showTheme(themeId, offsets = {}) {
    activeThemeId = themeId;
    detailController?.abort();
    detailController = new AbortController();
    const { signal } = detailController;
    details.replaceChildren(createStatusView({ kind: "loading" }));
    try {
      const result = await read(
        "theme",
        {
          research_date: day.value,
          theme_id: themeId,
          view: historyView.value,
          ...offsets,
        },
        signal,
      );
      if (signal.aborted) return;
      const theme = result.theme;
      function addPager(label, page, parameter) {
        if (page.total === 0) return;
        const limit = result.pagination.limit;
        const nav = document.createElement("div");
        nav.className = "pager-bar";
        const caption = document.createElement("span");
        caption.textContent = `${label} ${page.offset + 1}–${Math.min(page.offset + limit, page.total)} / ${page.total}`;
        const actions = document.createElement("div");
        actions.className = "pager-actions";
        for (const [text, target, disabled] of [
          ["上一页", Math.max(0, page.offset - limit), page.offset === 0],
          ["下一页", page.offset + limit, page.offset + limit >= page.total],
        ]) {
          const button = document.createElement("button");
          button.type = "button";
          button.className = "btn btn-sm";
          button.textContent = text;
          button.disabled = disabled;
          button.onclick = () =>
            showTheme(themeId, { ...offsets, [parameter]: target });
          actions.append(button);
        }
        nav.append(caption, actions);
        details.append(nav);
      }
      details.replaceChildren(
        createEvidenceBlock({
          summary: theme?.name || "主题日报尚未生产",
          open: true,
          rows: [
            ["查看日期", result.research_date],
            [
              "研究视角",
              result.pit_status === "NON_PIT"
                ? "当前复盘（NON_PIT）"
                : "当时已知",
            ],
            ["最近实际研究日", theme?.research_date],
            ["最近实质变化日", result.latest_change_date],
            ["所选行情会话", result.market_session],
            ["上次研究行情锚", theme?.market_session],
            ["覆盖", statusLabel(theme?.coverage_status || "NOT_COMPUTED")],
            [
              "当日研究",
              theme?.researched_on_date
                ? statusLabel(theme.change_kind)
                : "当日尚无研究记录",
            ],
            ["产业链传导", theme?.mechanism],
            ["判断", theme?.assessment],
            ["竞争解释与反证", theme?.counterpoints],
            [
              "预期基准状态",
              statusLabel(theme?.expectation_status, {
                QUALITATIVE_BASELINE: "定性基准，来源核证状态见原文",
                NOT_COMPARABLE: "无法证明基准早于对照事实",
              }),
            ],
            ["预期差研究", theme?.expectation_summary],
            ["下一验证节点", theme?.next_check_condition],
            ["验证时钟", theme?.next_check_at],
            ["验证会话", theme?.next_check_session],
            [
              "节点核查状态",
              statusLabel(theme?.next_check_status, {
                NONE: "未设节点",
                PENDING: theme?.next_check_due ? "已到期，待证据" : "待验证",
                OCCURRED_PENDING_REVIEW: "已有事实待复核",
                CONFIRMED: "已有证据证实",
                REFUTED: "已有证据证伪",
                EXPIRED: "节点失效",
              }),
            ],
          ],
        }),
      );
      const market = result.market;
      if (market?.company_count) {
        details.append(
          createEvidenceBlock({
            summary: "主题市场交叉验证",
            rows: [
              ["行情会话", result.market_session],
              [
                "独立公司 / 关联事件",
                `${market.company_count} / ${market.related_event_count}`,
              ],
              [
                "可评估 / 已证停牌 / 未知",
                `${market.evaluable_count} / ${market.suspended_count} / ${market.unknown_count}`,
              ],
              [
                "上涨 / 下跌 / 平盘",
                market.evaluable_count
                  ? `${market.gainers} / ${market.decliners} / ${market.unchanged}`
                  : "缺少可评估行情",
              ],
              ["当日已确认新涨停", market.new_t0_count ?? "未计算"],
              [
                "当日涨停覆盖",
                statusLabel(market.birth_coverage || "NOT_COMPUTED"),
              ],
              ["活跃涨停样本", market.active_t0_count ?? "未计算"],
              [
                "追踪窗起点 / 已完整会话",
                market.tracking_window_start
                  ? `${market.tracking_window_start} / ${market.tracking_observed_sessions}`
                  : "未计算",
              ],
              ...(market.relation_counts || []).map((row) => [
                `${statusLabel(row.relation_kind)} · ${statusLabel(row.direction)}`,
                row.company_count,
              ]),
            ],
          }),
        );
      }
      for (const source of result.node_evidence || []) {
        const block = createEvidenceBlock({
          summary: source.event_title,
          rows: [
            ["主题角色", statusLabel(source.role)],
            ["原文立场", statusLabel(source.stance)],
            ["公开时间", source.published_at || source.published_date],
            ["首次发现", source.first_seen_at],
          ],
        });
        sourceLink(block, source);
        details.append(block);
      }
      if (result.expectation_evidence) {
        const source = result.expectation_evidence;
        const baseline = createEvidenceBlock({
          summary: "定性预期基准原文",
          rows: [
            ["来源", source.source_name],
            ["公开时间", source.published_at || source.published_date],
            ["核证状态", statusLabel(source.access_status)],
          ],
        });
        sourceLink(baseline, source);
        details.append(baseline);
      }
      if (result.quantitative_expectation) {
        const q = result.quantitative_expectation;
        const baseline = createEvidenceBlock({
          summary: "量化预期与实际值",
          rows: [
            ["证券", q.source_symbol],
            ["期间", `${q.period_start} 至 ${q.period_end}`],
            ["原文公开时钟", q.published_at],
            ["预期范围", `${q.low_value} 至 ${q.high_value} ${q.unit}`],
            [
              "口径",
              q.accounting_basis === "BAOSTOCK_REPORT"
                ? "BaoStock 报告口径"
                : q.accounting_basis,
            ],
            [
              "实际值",
              q.actual_value == null ? null : `${q.actual_value} ${q.unit}`,
            ],
            ["实际值可得时钟", q.actual_available_at],
            [
              "比较结果",
              statusLabel(q.comparison, {
                ABOVE: "高于预期",
                BELOW: "低于预期",
                IN_RANGE: "在预期范围内",
              }),
            ],
          ],
        });
        sourceLink(baseline, q);
        details.append(baseline);
      }
      appendHypotheses(details, theme?.hypotheses, result.hypothesis_sources);
      for (const event of result.timeline) {
        const block = createEvidenceBlock({
          summary: event.title,
          rows: [
            ["关联角色", statusLabel(event.role)],
            ["事实", event.fact_summary],
            ["公开时间", event.published_at || event.published_date],
            ["首次发现", event.first_seen_at],
            ["关系时钟", event.linked_at],
          ],
        });
        const blockContent = block.querySelector(".evidence-content") || block;
        for (const source of event.evidence) {
          const evidence = createEvidenceBlock({
            summary: source.title,
            rows: [
              ["来源", source.source_name],
              ["立场", statusLabel(source.stance)],
              ["支撑或反驳的事实", source.supports_fact],
              ["公开时间", source.published_at || source.published_date],
              ["应用接受", source.accepted_at],
              ["核证状态", statusLabel(source.access_status)],
            ],
          });
          evidence.classList.add("evidence-nested");
          sourceLink(evidence, source);
          blockContent.append(evidence);
        }
        const response = document.createElement("button");
        response.type = "button";
        response.className = "btn btn-sm";
        response.textContent = "查看事件与市场观察";
        response.onclick = () =>
          showEvent(event, () => showTheme(themeId, offsets));
        appendEvidenceAction(block, response);
        details.append(block);
      }
      addPager("关联事件", result.pagination.timeline, "timeline_offset");
      if (result.research_history.length) {
        details.append(
          createEvidenceBlock({
            summary: "实际研究时间轴",
            rows: result.research_history.map((row) => [
              row.research_date,
              [
                statusLabel(row.state),
                statusLabel(row.change_kind),
                statusLabel(row.coverage_status),
                row.market_session && `行情锚 ${row.market_session}`,
                `接受 ${row.accepted_at}`,
              ]
                .filter(Boolean)
                .join(" · "),
            ]),
          }),
        );
        addPager("实际研究日报", result.pagination.research, "research_offset");
      }
      for (const relation of result.stock_relations) {
        const block = createEvidenceBlock({
          summary: `${relation.source_symbol} · ${relation.event_title}`,
          rows: [
            ["关系", statusLabel(relation.relation_kind)],
            ["关联上市段", relation.listing_start],
            ["方向", statusLabel(relation.direction)],
            ["传导机制", relation.mechanism],
            ["关系核证", statusLabel(relation.confidence)],
            ["原文核证", statusLabel(relation.access_status)],
            ["证据公开", relation.published_at || relation.published_date],
            ["证据发现", relation.first_seen_at],
            ["关系修订时间", relation.updated_at],
            [
              "同会话未复权涨跌幅",
              formatPercent(relation.market?.stock_return),
            ],
            ["相对强度 RPS20", relation.market?.rps20 ?? "未知"],
            [
              "剔除个股后的行业支持",
              statusLabel(
                relation.market?.independent_support?.INDUSTRY || "UNKNOWN",
              ),
            ],
            [
              "剔除个股后的概念支持",
              statusLabel(
                relation.market?.independent_support?.CONCEPT || "UNKNOWN",
              ),
            ],
          ],
        });
        sourceLink(block, relation);
        const stockButton = document.createElement("button");
        stockButton.type = "button";
        stockButton.className = "btn btn-sm";
        stockButton.textContent = "查看个股";
        stockButton.onclick = () =>
          navigateToStock(relation.source_symbol, {
            from: "catalysts",
            tradeDate: result.market_session,
          });
        appendEvidenceAction(block, stockButton);
        details.append(block);
      }
      addPager("公司关联", result.pagination.stocks, "stock_offset");
      if (theme) {
        for (const board of result.boards) {
          const block = createEvidenceBlock({
            summary: board.board_name,
            rows: [
              ["传导机制", board.mechanism],
              ["关系登记时钟", board.linked_at],
              [
                "板块状态",
                statusLabel(
                  board.market?.display_maturity ||
                    board.market?.display_quality ||
                    "NOT_COMPUTED",
                ),
              ],
              [
                "轮动状态",
                statusLabel(board.market?.rotation_state || "NOT_COMPUTED"),
              ],
              [
                "5 / 20 日相对强度",
                [
                  formatPercent(board.market?.rs5),
                  formatPercent(board.market?.rs20),
                ].join(" / "),
              ],
              ["板块确认涨停", board.limit_market?.confirmed_count ?? "未计算"],
              [
                "板块涨停覆盖",
                statusLabel(board.limit_market?.coverage || "NOT_COMPUTED"),
              ],
              [
                "目录观测时钟（NON_PIT）",
                board.limit_market?.membership_observed_at,
              ],
            ],
          });
          sourceLink(block, board);
          const boardButton = document.createElement("button");
          boardButton.type = "button";
          boardButton.className = "btn btn-sm";
          boardButton.textContent = "查看板块";
          boardButton.onclick = () =>
            navigateToSector(board.board_kind, board.board_native_id, {
              from: "catalysts",
              tradeDate: result.market_session,
            });
          appendEvidenceAction(block, boardButton);
          details.append(block);
        }
        addPager("板块关联", result.pagination.boards, "board_offset");
        const clusterActions = document.createElement("div");
        clusterActions.className = "panel-tools";
        const button = document.createElement("button");
        button.type = "button";
        button.className = "btn btn-sm btn-primary";
        button.textContent = "查看该主题的涨停聚类";
        button.onclick = () =>
          navigateTo("limit-up", {
            themeId,
            tradeDate: result.market_session,
            researchDate: result.research_date,
          });
        clusterActions.append(button);
        details.append(clusterActions);
      }
    } catch (error) {
      if (!signal.aborted)
        showError(details, error, () => showTheme(themeId, offsets));
    }
  }

  async function load(offset = 0, keepDetails = false) {
    controller?.abort();
    if (!keepDetails) {
      activeThemeId = null;
      detailController?.abort();
      detailController = null;
      details.replaceChildren();
    }
    controller = new AbortController();
    const { signal } = controller;
    const tab = view;
    const researchDate = day.value;
    summary.replaceChildren();
    list.replaceChildren(createStatusView({ kind: "loading" }));
    if (!day.value) {
      list.replaceChildren(
        createStatusView({
          kind: "empty",
          title: "请选择研究自然日",
        }),
      );
      return;
    }
    try {
      const companyCandidates = tab === "stock" && !selectedCompany;
      const kind = companyCandidates ? "company-candidates" : tab;
      const result = await read(
        kind,
        {
          research_date: researchDate,
          ...(tab === "stock" && !companyCandidates
            ? {
                symbol: selectedCompany,
                view: historyView.value,
                relation_kind: relationKind.value || undefined,
                report_end: reportEnd.value || undefined,
                offset,
                limit: PAGE_LIMIT,
              }
            : { offset, limit: PAGE_LIMIT }),
          ...(tab === "themes"
            ? {
                state: themeState.value || undefined,
                query: search.value.trim() || undefined,
                material_only: material.value,
                view: historyView.value,
              }
            : tab !== "stock"
              ? {
                  event_type: search.value.trim() || undefined,
                  source_domain: sourceDomain.value || undefined,
                  direction: direction.value || undefined,
                  verification: verification.value || undefined,
                }
              : {}),
          ...(tab === "history" ? { view: historyView.value } : {}),
          ...(companyCandidates
            ? { query: symbol.value.trim() || undefined }
            : {}),
        },
        signal,
      );
      if (signal.aborted) return;
      if (companyCandidates) {
        renderDataTable(list, {
          columns: [
            { key: "source_symbol", label: "证券" },
            { key: "listing_start", label: "上市段起点" },
            { key: "available_at", label: "最近可用时钟" },
            { key: "event_count", label: "事件关系", numeric: true },
            {
              key: "report_count",
              label: "披露或修订涉及的报告期",
              numeric: true,
            },
            {
              key: "report_family_count",
              label: "报告期·财务族",
              numeric: true,
            },
            { key: "change_count", label: "实际变化", numeric: true },
            {
              key: "latest_change_kind",
              label: "最近实际变化",
              render: (row) =>
                row.latest_change_at
                  ? `${FINANCIAL_CHANGE_LABELS[row.latest_change_kind] || statusLabel(row.latest_change_kind)} · ${row.latest_change_at}`
                  : "—",
            },
            {
              key: "pending_financial_count",
              label: "财务待核事实",
              numeric: true,
            },
            {
              key: "reviewed_financial_count",
              label: "财务已核事实",
              numeric: true,
            },
          ],
          rows: result.items,
          total: result.total,
          offset,
          limit: PAGE_LIMIT,
          onPageChange: (page) => load(page, true),
          onRowClick(row) {
            selectedCompany = row.source_symbol;
            symbol.value = row.source_symbol;
            load();
          },
          emptyState: { kind: "empty", title: "暂无可读公司关系或财务候选" },
        });
        return;
      }
      if (tab === "stock") {
        const panelHead = document.createElement("div");
        panelHead.className = "panel-header";
        const panelTitle = document.createElement("h3");
        panelTitle.className = "panel-title";
        panelTitle.textContent = `${result.source_symbol} · 事件与基本面变化`;
        const panelTools = document.createElement("div");
        panelTools.className = "panel-tools";
        const stockLink = document.createElement("button");
        stockLink.type = "button";
        stockLink.className = "btn btn-sm btn-primary";
        stockLink.textContent = "打开个股与基本面";
        const marketSession =
          result.review?.market_session || result.market_session;
        stockLink.disabled = !marketSession;
        if (!marketSession) stockLink.title = "该研究日暂无可用行情锚";
        stockLink.onclick = () =>
          navigateToStock(result.source_symbol, {
            from: "catalysts",
            tradeDate: marketSession,
          });
        panelTools.append(stockLink);
        panelHead.append(panelTitle, panelTools);

        const panelBody = document.createElement("div");
        panelBody.className = "panel-body catalysts-stack";
        if (result.review) {
          const review = result.review;
          panelBody.append(
            createEvidenceBlock({
              summary: "共享公司研究",
              open: true,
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
          appendHypotheses(
            panelBody,
            review.hypotheses,
            review.hypothesis_sources,
          );
        }
        if (!result.items.length) {
          panelBody.append(
            createStatusView({
              kind: "empty",
              title: "当日尚无可读的公司关系",
            }),
          );
        }
        for (const item of result.items) {
          const block = createEvidenceBlock({
            summary: item.title,
            rows: [
              ["传导类别", statusLabel(item.relation_kind)],
              ["机制", item.mechanism],
              ["关系质量", statusLabel(item.confidence)],
              ["公开时间", item.published_at || item.published_date],
              ["首次发现", item.first_seen_at],
              ["核查状态", statusLabel(item.verification_status)],
            ],
          });
          sourceLink(block, item);
          panelBody.append(block);
        }
        for (const item of result.financial_changes || []) {
          panelBody.append(createEvidenceBlock(financialChangeEvidence(item)));
        }
        const pager = document.createElement("div");
        pager.className = "pager-bar";
        const totals = document.createElement("span");
        totals.textContent = `事件关系 ${result.event_total} 条 · 财务变化 ${result.financial_total} 条`;
        const pagerActions = document.createElement("div");
        pagerActions.className = "pager-actions";
        for (const [label, next, disabled] of [
          ["上一页", Math.max(0, offset - PAGE_LIMIT), offset === 0],
          [
            "下一页",
            offset + PAGE_LIMIT,
            offset + PAGE_LIMIT >=
              Math.max(result.event_total, result.financial_total),
          ],
        ]) {
          const button = document.createElement("button");
          button.type = "button";
          button.className = "btn btn-sm";
          button.textContent = label;
          button.disabled = disabled;
          button.onclick = () => load(next);
          pagerActions.append(button);
        }
        pager.append(totals, pagerActions);
        list.replaceChildren(panelHead, panelBody, pager);
        return;
      }
      renderDataTable(list, {
        columns:
          tab === "themes"
            ? [
                { key: "name", label: "主题" },
                { key: "state", label: "状态" },
                { key: "research_date", label: "最近实际研究日" },
                { key: "latest_change_date", label: "最近实质变化日" },
                {
                  key: "coverage_status",
                  label: "最近研究覆盖",
                  render: (row) => statusLabel(row.coverage_status),
                },
                {
                  key: "change_kind",
                  label: "当日变化",
                  render: (row) =>
                    row.researched_on_date
                      ? statusLabel(row.change_kind)
                      : "当日尚未研究",
                },
              ]
            : [
                { key: "title", label: "事件" },
                { key: "source_domain", label: "来源域" },
                { key: "verification_status", label: "核证状态" },
                ...(tab === "history"
                  ? [{ key: "accepted_at", label: "应用接受时钟" }]
                  : [{ key: "change_at", label: "本次变化时钟" }]),
              ],
        rows: result.items,
        total: result.total,
        offset,
        limit: PAGE_LIMIT,
        onPageChange: (page) => load(page, true),
        onRowClick: (row) =>
          tab === "themes" ? showTheme(row.theme_id) : showEvent(row),
        emptyState: {
          kind: "empty",
          title:
            result.status === "NOT_COMPUTED"
              ? "该研究日尚未取得覆盖"
              : tab === "discoveries" &&
                  result.status === "COMPLETE" &&
                  !search.value.trim() &&
                  !verification.value
                ? "四域市场范围已完成，当前时窗零发现"
                : tab === "themes"
                  ? "当前筛选下没有主题"
                  : "当前筛选下没有可读事件变化",
        },
      });
      if (tab === "discoveries" && researchDate === day.max && offset === 0) {
        const auto = await readCurrentResearchStatus(signal);
        if (signal.aborted) return;
        summary.prepend(
          currentResearchStatusBlock(auto, {
            onSelectTheme: (themeId) => showTheme(themeId),
          }),
        );
      }
      if (result.coverage) {
        summary.prepend(
          createEvidenceBlock({
            summary: "分域来源覆盖",
            rows: [
              ["研究时窗起点", result.window_start],
              ["研究截止时钟", result.cutoff],
              ["四域市场搜索", statusLabel(result.status)],
              [
                "主题与公司搜索",
                "下方按实际登记对象显示覆盖，缺少记录的对象待核",
              ],
              ...(result.market_coverage || []).map((row) => [
                statusLabel(row.source_domain),
                [
                  `${row.window_start} 至 ${row.requested_through}`,
                  statusLabel(row.coverage_status),
                  row.window_basis === "INITIAL_BACKFILL_UNCONFIRMED" &&
                    "首次范围缺证，按请求日回补",
                  row.completed_at &&
                    `连续完成至 ${row.completed_through}（${row.completed_at}）`,
                  row.requested_from &&
                    !row.natural_day_complete &&
                    `下一次从 ${row.requested_from} 起（日期检索重叠末日）`,
                ]
                  .filter(Boolean)
                  .join(" · "),
              ]),
              ...(tab === "history" && !result.historical_coverage_recoverable
                ? [["历史覆盖", "已被原位更新的覆盖记录无法还原"]]
                : []),
              ["已就绪行情锚", result.market_session || "未证明"],
              ["全量未核证涨停样本（不等于必须研究）", result.unverified_t0_count],
              ["AI 入选待查涨停样本", result.pending_t0_count],
              ...(result.coverage.length
                ? result.coverage.map((row) => [
                    `${row.source_domain} · ${row.scope_key}`,
                    [
                      `${row.requested_from} 至 ${row.requested_through}`,
                      statusLabel(row.coverage_status),
                      row.completed_through &&
                        `核证覆盖至 ${row.completed_through}`,
                      row.completed_at && `实际完成 ${row.completed_at}`,
                      row.query_count != null &&
                        `实际请求 ${row.query_count} 次 · 结果 ${row.result_count} 条`,
                      row.query_scope,
                      row.failure_reason,
                    ]
                      .filter(Boolean)
                      .join(" · "),
                  ])
                : [["覆盖", "暂无覆盖记录"]]),
            ],
          }),
        );
      }
    } catch (error) {
      if (!signal.aborted)
        showError(list, error, () => load(offset, keepDetails));
    }
  }

  const refresh = () => load();
  day.addEventListener("change", refresh);
  form.addEventListener("submit", (event) => {
    event.preventDefault();
    selectedCompany = "";
    refresh();
  });
  filters.addEventListener("submit", (event) => {
    event.preventDefault();
    refresh();
  });
  sourceDomain.addEventListener("change", refresh);
  direction.addEventListener("change", refresh);
  verification.addEventListener("change", refresh);
  themeState.addEventListener("change", refresh);
  relationKind.addEventListener("change", () => {
    if (selectedCompany) refresh();
  });
  reportEnd.addEventListener("change", () => {
    if (selectedCompany) refresh();
  });
  historyView.addEventListener("change", () => {
    const reopenTheme = view === "themes" ? activeThemeId : null;
    load(0, Boolean(reopenTheme));
    if (reopenTheme) showTheme(reopenTheme);
  });
  material.addEventListener("change", refresh);
  const unsubscribe = subscribe("business-data-updated", refresh);
  const initialLoad = load();
  const initialController = controller;
  initialLoad.then(() => {
    if (
      context.params?.themeId &&
      controller === initialController &&
      !initialController?.signal.aborted &&
      !detailController &&
      view === "themes"
    ) {
      showTheme(context.params.themeId);
    }
  });
  return {
    unmount() {
      controller?.abort();
      detailController?.abort();
      unsubscribe();
    },
  };
}
