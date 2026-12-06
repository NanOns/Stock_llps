import { renderDataTable } from "../../components/data-table.js";
import { createEvidenceBlock } from "../../components/evidence.js";
import { createStatusView } from "../../components/status-view.js";
import { createTabBar } from "../../components/tabs.js";
import { requestRead } from "../../core/api.js";
import { formatPercent } from "../../core/format.js";
import { statusLabel } from "../../core/labels.js";
import { FINANCIAL_CHANGE_LABELS } from "../../core/labels.js";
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

function sourceLink(parent, source) {
  if (!source.url) return;
  const url = new URL(source.url);
  if (!["http:", "https:"].includes(url.protocol)) return;
  const link = document.createElement("a");
  link.href = url.href;
  link.target = "_blank";
  link.rel = "noopener noreferrer";
  link.textContent = source.title || source.source_name || "公开原文";
  parent.append(link);
}

export function mount(root, context = {}) {
  let selectedCompany = context.params?.symbol || "";
  let view = context.params?.symbol
    ? "stock"
    : context.params?.themeId
      ? "themes"
      : "discoveries";
  let controller = null;
  let detailController = null;

  const header = document.createElement("div");
  header.className = "page-header";
  const title = document.createElement("h1");
  title.className = "page-title";
  title.textContent = "事件催化";
  const day = document.createElement("input");
  day.type = "date";
  day.max = todayInChina();
  day.value = context.params?.researchDate || day.max;
  day.setAttribute("aria-label", "研究自然日");
  header.append(title, day);
  const form = document.createElement("form");
  form.hidden = view !== "stock";
  const symbol = document.createElement("input");
  symbol.setAttribute("aria-label", "来源证券代码");
  symbol.placeholder = "输入证券代码筛选";
  symbol.value = context.params?.symbol || "";
  const find = document.createElement("button");
  find.type = "submit";
  find.textContent = "筛选候选";
  form.append(symbol, find);
  const filters = document.createElement("form");
  const search = document.createElement("input");
  search.type = "search";
  search.maxLength = 120;
  const verification = document.createElement("select");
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
  const filterButton = document.createElement("button");
  filterButton.type = "submit";
  filterButton.textContent = "筛选";
  const historyView = document.createElement("select");
  historyView.setAttribute("aria-label", "事件历史研究视图");
  historyView.add(new Option("当时已知", "AS_KNOWN"));
  historyView.add(new Option("当前复盘", "RETROSPECTIVE"));
  const material = document.createElement("select");
  material.setAttribute("aria-label", "主题实质变化");
  material.add(new Option("全部研究", "0"));
  material.add(new Option("有实质变化", "1"));
  filters.append(search, verification, historyView, material, filterButton);

  function syncFilters() {
    form.hidden = view !== "stock";
    filters.hidden = view === "stock";
    verification.hidden = view === "themes";
    material.hidden = view !== "themes";
    historyView.hidden = view !== "history";
    const label = view === "themes" ? "主题名称" : "事件类别";
    search.placeholder = label;
    search.setAttribute("aria-label", label);
  }
  const list = document.createElement("div");
  list.className = "panel";
  const details = document.createElement("div");
  const tabs = createTabBar({
    tabs: VIEWS,
    activeId: view,
    onChange(id) {
      view = id;
      search.value = "";
      verification.value = "";
      syncFilters();
      load();
    },
  });
  syncFilters();
  root.replaceChildren(header, tabs.el, form, filters, list, details);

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

  function showEvent(event) {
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
    for (const evidence of event.evidence || []) {
      const block = createEvidenceBlock({
        summary: evidence.title,
        rows: [
          ["来源", evidence.source_name],
          ["证据立场", statusLabel(evidence.stance)],
          ["引用说明", evidence.supports_fact],
          ["可核状态", statusLabel(evidence.access_status)],
          ["原文实际访问", evidence.retrieved_at],
          ["应用核证时钟", evidence.access_attested_at],
        ],
      });
      sourceLink(block, evidence);
      details.append(block);
    }
    const feedback = document.createElement("div");
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = "查看关联证券首次市场观察";
    const selectedDay = day.value;
    const selectedView =
      view === "history" ? historyView.value : "RETROSPECTIVE";
    button.onclick = () => loadFeedback();
    feedback.append(button);
    details.append(feedback);

    async function loadFeedback(offset = 0) {
      detailController?.abort();
      detailController = new AbortController();
      const { signal } = detailController;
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
            { key: "session_date", label: "首个可评估会话" },
            {
              key: "stock_return",
              label: "实际涨跌幅",
              render: (row) => formatPercent(row.stock_return),
            },
            {
              key: "market_excess",
              label: "相对市场",
              render: (row) => formatPercent(row.market_excess),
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
        if (result.timing === "DATE_ONLY") {
          const note = document.createElement("p");
          note.textContent =
            "原文只有公开日期，同日先后缺证，从下一官方会话观察。";
          feedback.prepend(note);
        }
      } catch (error) {
        if (!signal.aborted)
          showError(feedback, error, () => loadFeedback(offset));
      }
    }
  }

  async function showTheme(themeId, offsets = {}) {
    detailController?.abort();
    detailController = new AbortController();
    const { signal } = detailController;
    details.replaceChildren(createStatusView({ kind: "loading" }));
    try {
      const result = await read(
        "theme",
        { research_date: day.value, theme_id: themeId, ...offsets },
        signal,
      );
      if (signal.aborted) return;
      const theme = result.theme;
      function addPager(label, page, parameter) {
        if (page.total === 0) return;
        const limit = result.pagination.limit;
        const nav = document.createElement("div");
        const caption = document.createElement("span");
        caption.textContent = `${label} ${page.offset + 1}–${Math.min(page.offset + limit, page.total)} / ${page.total}`;
        nav.append(caption);
        for (const [text, target, disabled] of [
          ["上一页", Math.max(0, page.offset - limit), page.offset === 0],
          ["下一页", page.offset + limit, page.offset + limit >= page.total],
        ]) {
          const button = document.createElement("button");
          button.type = "button";
          button.textContent = text;
          button.disabled = disabled;
          button.onclick = () =>
            showTheme(themeId, { ...offsets, [parameter]: target });
          nav.append(button);
        }
        details.append(nav);
      }
      details.replaceChildren(
        createEvidenceBlock({
          summary: theme?.name || "主题日报尚未生产",
          open: true,
          rows: [
            ["查看日期", result.research_date],
            ["最近实际研究日", theme?.research_date],
            ["行情锚", theme?.market_session],
            ["研究状态", statusLabel(result.status)],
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
            [
              "下一验证节点",
              theme?.next_check_condition ||
                theme?.next_check_at ||
                theme?.next_check_session,
            ],
            [
              "节点核查状态",
              statusLabel(theme?.next_check_status, {
                NONE: "未设节点",
                PENDING: "待验证",
                OCCURRED_PENDING_REVIEW: "已有事实待复核",
                CONFIRMED: "已有证据证实",
                REFUTED: "已有证据证伪",
                EXPIRED: "节点失效",
              }),
            ],
          ],
        }),
      );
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
            ["实际值", q.actual_value],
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
      for (const hypothesis of theme?.hypotheses || []) {
        details.append(
          createEvidenceBlock({
            summary: hypothesis.claim,
            rows: [
              ["传导机制", hypothesis.mechanism],
              ["研究方向", statusLabel(hypothesis.direction)],
              ["核证状态", statusLabel(hypothesis.status)],
              ["支持证据编号", hypothesis.supporting_evidence_ids.join("、")],
              ["反证编号", hypothesis.counter_evidence_ids.join("、")],
            ],
          }),
        );
      }
      for (const event of result.timeline) {
        const block = createEvidenceBlock({
          summary: event.title,
          rows: [
            ["关联角色", statusLabel(event.role)],
            ["事实", event.fact_summary],
            ["关系时钟", event.linked_at],
          ],
        });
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
          sourceLink(evidence, source);
          block.append(evidence);
        }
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
            ["关系修订时间", relation.updated_at],
          ],
        });
        sourceLink(block, relation);
        const stockButton = document.createElement("button");
        stockButton.type = "button";
        stockButton.textContent = "查看个股";
        stockButton.onclick = () =>
          navigateToStock(relation.source_symbol, {
            from: "catalysts",
            tradeDate: theme?.market_session,
          });
        block.append(stockButton);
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
            ],
          });
          sourceLink(block, board);
          const boardButton = document.createElement("button");
          boardButton.type = "button";
          boardButton.textContent = "查看板块";
          boardButton.onclick = () =>
            navigateToSector(board.board_kind, board.board_native_id, {
              from: "catalysts",
              tradeDate: theme.market_session,
            });
          block.append(boardButton);
          details.append(block);
        }
        addPager("板块关联", result.pagination.boards, "board_offset");
        const button = document.createElement("button");
        button.type = "button";
        button.textContent = "查看该主题的涨停聚类";
        button.onclick = () =>
          navigateTo("limit-up", {
            themeId,
            tradeDate: theme.market_session,
            researchDate: result.research_date,
          });
        details.append(button);
      }
    } catch (error) {
      if (!signal.aborted)
        showError(details, error, () => showTheme(themeId, offsets));
    }
  }

  async function load(offset = 0) {
    controller?.abort();
    detailController?.abort();
    controller = new AbortController();
    const { signal } = controller;
    const tab = view;
    details.replaceChildren();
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
          research_date: day.value,
          ...(tab === "stock" && !companyCandidates
            ? { symbol: selectedCompany, offset, limit: PAGE_LIMIT }
            : { offset, limit: PAGE_LIMIT }),
          ...(tab === "themes"
            ? {
                query: search.value.trim() || undefined,
                material_only: material.value,
              }
            : tab !== "stock"
              ? {
                  event_type: search.value.trim() || undefined,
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
            { key: "report_count", label: "季度报告", numeric: true },
          ],
          rows: result.items,
          total: result.total,
          offset,
          limit: PAGE_LIMIT,
          onPageChange: load,
          onRowClick(row) {
            selectedCompany = row.source_symbol;
            symbol.value = row.source_symbol;
            load();
          },
          emptyState: { kind: "empty", title: "暂无已证公司或财务候选" },
        });
        return;
      }
      if (tab === "stock") {
        const stockLink = document.createElement("button");
        stockLink.type = "button";
        stockLink.textContent = "打开个股与基本面";
        stockLink.onclick = () =>
          navigateToStock(result.source_symbol, {
            from: "catalysts",
            tradeDate: result.review?.market_session || result.research_date,
          });
        list.replaceChildren(stockLink);
        if (result.review) {
          const review = result.review;
          list.append(
            createEvidenceBlock({
              summary: "共享公司研究",
              rows: [
                ["实际研究日", review.research_date],
                ["行情锚", review.market_session],
                ["处置状态", statusLabel(review.review_status)],
                ["业务与基本面解释", review.summary],
                ["风险与反证", review.risk_summary],
              ],
            }),
          );
        }
        if (!result.items.length) {
          list.append(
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
            ],
          });
          sourceLink(block, item);
          list.append(block);
        }
        for (const item of result.financial_changes || []) {
          list.append(
            createEvidenceBlock({
              summary: `${item.report_end} · ${statusLabel(item.change_kind, FINANCIAL_CHANGE_LABELS)}`,
              rows: [
                ["来源族", item.family],
                ["指标", item.metric_code],
                [
                  "当前值",
                  item.delta_unit === "RATIO"
                    ? formatPercent(item.current_value)
                    : item.current_value,
                ],
                ["比较基期", item.prior_report_end],
                ["基期值", item.prior_value],
                [
                  "比较类型",
                  statusLabel(item.comparison_kind, FINANCIAL_CHANGE_LABELS),
                ],
                ["差值", item.delta_value],
                [
                  item.comparison_kind === "SOURCE_YOY"
                    ? "来源单位"
                    : "差值单位",
                  statusLabel(item.delta_unit, FINANCIAL_CHANGE_LABELS),
                ],
                ["相对变动率", formatPercent(item.native_relative_change)],
                ["可用时钟", item.available_at],
                ["质量与限制", item.reason || statusLabel(item.quality)],
              ],
            }),
          );
        }
        const pager = document.createElement("div");
        const totals = document.createElement("span");
        totals.textContent = `事件关系 ${result.event_total} 条 · 财务变化 ${result.financial_total} 条`;
        pager.append(totals);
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
          button.textContent = label;
          button.disabled = disabled;
          button.onclick = () => load(next);
          pager.append(button);
        }
        list.append(pager);
        return;
      }
      renderDataTable(list, {
        columns:
          tab === "themes"
            ? [
                { key: "name", label: "主题" },
                { key: "state", label: "状态" },
                { key: "research_date", label: "最近实际研究日" },
                { key: "change_kind", label: "变化" },
              ]
            : [
                { key: "title", label: "事件" },
                { key: "source_domain", label: "来源域" },
                { key: "verification_status", label: "核证状态" },
                ...(tab === "history"
                  ? [{ key: "accepted_at", label: "应用接受时钟" }]
                  : []),
              ],
        rows: result.items,
        total: result.total,
        offset,
        limit: PAGE_LIMIT,
        onPageChange: load,
        onRowClick: (row) =>
          tab === "themes" ? showTheme(row.theme_id) : showEvent(row),
        emptyState: {
          kind: "empty",
          title:
            result.status === "NOT_COMPUTED"
              ? "该研究日尚未取得覆盖"
              : "当前筛选下没有已接收事件",
        },
      });
      if (result.coverage) {
        list.prepend(
          createEvidenceBlock({
            summary: "分域来源覆盖",
            rows: [
              ["研究截止时钟", result.cutoff],
              ["已就绪行情锚", result.market_session || "未证明"],
              ["待核涨停样本", result.pending_t0_count],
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
      if (!signal.aborted) showError(list, error, () => load(offset));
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
  verification.addEventListener("change", refresh);
  historyView.addEventListener("change", refresh);
  material.addEventListener("change", refresh);
  const unsubscribe = subscribe("business-data-updated", refresh);
  load().then(() => {
    if (
      context.params?.themeId &&
      !controller?.signal.aborted &&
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
