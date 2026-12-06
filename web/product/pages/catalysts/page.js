import { renderDataTable } from "../../components/data-table.js";
import { createEvidenceBlock } from "../../components/evidence.js";
import { createStatusView } from "../../components/status-view.js";
import { createTabBar } from "../../components/tabs.js";
import { requestRead } from "../../core/api.js";
import { formatPercent } from "../../core/format.js";
import { statusLabel } from "../../core/labels.js";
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
  symbol.placeholder = "交易所及证券代码";
  symbol.value = context.params?.symbol || "";
  const find = document.createElement("button");
  find.type = "submit";
  find.textContent = "查看个股";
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
  filters.append(search, verification, filterButton);

  function syncFilters() {
    form.hidden = view !== "stock";
    filters.hidden = view === "stock";
    verification.hidden = view === "themes";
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
    details.replaceChildren(
      createEvidenceBlock({
        summary: event.title,
        open: true,
        rows: [
          ["事实", event.fact_summary],
          ["研究状态", statusLabel(event.verification_status)],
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
        ],
      });
      sourceLink(block, evidence);
      details.append(block);
    }
  }

  async function showTheme(themeId) {
    detailController?.abort();
    detailController = new AbortController();
    const { signal } = detailController;
    details.replaceChildren(createStatusView({ kind: "loading" }));
    try {
      const result = await read(
        "theme",
        { research_date: day.value, theme_id: themeId },
        signal,
      );
      if (signal.aborted) return;
      const theme = result.theme;
      details.replaceChildren(
        createEvidenceBlock({
          summary: theme?.name || "主题日报尚未生产",
          open: true,
          rows: [
            ["研究日", result.research_date],
            ["研究状态", statusLabel(result.status)],
            ["产业链传导", theme?.mechanism],
            ["判断", theme?.assessment],
            ["竞争解释与反证", theme?.counterpoints],
            [
              "预期差",
              theme?.expectation_summary ||
                statusLabel(theme?.expectation_status),
            ],
            [
              "下一验证节点",
              theme?.next_check_condition ||
                theme?.next_check_at ||
                theme?.next_check_session,
            ],
          ],
        }),
      );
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
      for (const relation of result.stock_relations) {
        const block = createEvidenceBlock({
          summary: `${relation.source_symbol} · ${relation.event_title}`,
          rows: [
            ["关系", statusLabel(relation.relation_kind)],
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
          navigateToStock(relation.source_symbol, { from: "catalysts" });
        block.append(stockButton);
        details.append(block);
      }
      if (result.stock_relations_truncated) {
        details.append(
          createStatusView({
            kind: "empty",
            inline: true,
            title: "此处展示最近 100 条个股关联",
          }),
        );
      }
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
            });
          block.append(boardButton);
          details.append(block);
        }
        const button = document.createElement("button");
        button.type = "button";
        button.textContent = "查看该主题的涨停聚类";
        button.onclick = () => navigateTo("limit-up", { themeId });
        details.append(button);
      }
    } catch (error) {
      if (!signal.aborted) showError(details, error, () => showTheme(themeId));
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
    if (!day.value || (tab === "stock" && !symbol.value.trim())) {
      list.replaceChildren(
        createStatusView({
          kind: "empty",
          title: day.value ? "请输入来源证券代码" : "请选择研究自然日",
        }),
      );
      return;
    }
    try {
      const kind = tab === "history" ? "discoveries" : tab;
      const result = await read(
        kind,
        {
          research_date: day.value,
          ...(tab === "stock"
            ? { symbol: symbol.value.trim() }
            : { offset, limit: PAGE_LIMIT }),
          ...(tab === "themes"
            ? { query: search.value.trim() || undefined }
            : tab !== "stock"
              ? {
                  event_type: search.value.trim() || undefined,
                  verification: verification.value || undefined,
                }
              : {}),
        },
        signal,
      );
      if (signal.aborted) return;
      if (tab === "stock") {
        const stockLink = document.createElement("button");
        stockLink.type = "button";
        stockLink.textContent = "打开个股与基本面";
        stockLink.onclick = () =>
          navigateToStock(result.source_symbol, { from: "catalysts" });
        list.replaceChildren(stockLink);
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
              summary: `${item.report_end} · ${statusLabel(item.change_kind)}`,
              rows: [
                ["来源族", item.family],
                ["指标", item.metric_code],
                ["原生值", item.current_value],
                ["同期基期", item.prior_report_end],
                ["基期原生值", item.prior_value],
                ["原生差值", item.delta_value],
                [
                  "原生值变动率（口径待核）",
                  formatPercent(item.native_relative_change),
                ],
                ["可用时钟", item.available_at],
                ["质量与限制", item.reason || statusLabel(item.quality)],
              ],
            }),
          );
        }
        return;
      }
      renderDataTable(list, {
        columns:
          tab === "themes"
            ? [
                { key: "name", label: "主题" },
                { key: "state", label: "状态" },
                { key: "change_kind", label: "变化" },
              ]
            : [
                { key: "title", label: "事件" },
                { key: "source_domain", label: "来源域" },
                { key: "verification_status", label: "核证状态" },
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
                    `${row.requested_from} 至 ${row.requested_through} · ${statusLabel(row.coverage_status)}`,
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
    refresh();
  });
  filters.addEventListener("submit", (event) => {
    event.preventDefault();
    refresh();
  });
  verification.addEventListener("change", refresh);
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
