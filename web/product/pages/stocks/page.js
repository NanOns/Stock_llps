/**
 * 个股研究域主页面控制器：
 * - 统一管理「全市场排序」「今日变化」「个股详情」三种页内状态
 * - 支持返回原列表时恢复筛选、页码与选中对象
 */

import { createTabBar } from "../../components/tabs.js";
import { normalizeSourceSymbol } from "../../core/format.js";
import { navigateTo, navigateToStock } from "../../core/router.js";
import { appState, getPageState, rememberPageState } from "../../core/state.js";
import { fetchStockChanges, fetchStockRanking } from "./data.js";
import { mountStockDetailView } from "./detail.js";
import { renderStockDirectory } from "./directory.js";

export function mount(root, routeContext) {
  let destroyed = false;
  let activeCtrl = null;
  let detailHandle = null;

  const saved = getPageState("stocks");
  const state = {
    mode: routeContext.params.symbol
      ? "detail"
      : routeContext.params.tab || saved.mode || "ranking",
    symbol: routeContext.params.symbol || null,
    page: saved.page || 1,
    pageSize: saved.pageSize || 50,
    priorityStatus: saved.priorityStatus || "",
    siblings: saved.siblings || [],
    rows: [],
    total: 0,
  };

  function cleanupDetail() {
    if (detailHandle) {
      detailHandle.destroy();
      detailHandle = null;
    }
  }

  function renderListShell() {
    cleanupDetail();
    root.innerHTML = "";

    const header = document.createElement("div");
    header.className = "page-header";

    const left = document.createElement("div");
    left.className = "page-header-left";
    const h1 = document.createElement("h1");
    h1.className = "page-title";
    h1.textContent = "个股研究";

    const modeTabs = createTabBar({
      tabs: [
        { id: "ranking", label: "全市场排序" },
        { id: "changes", label: "今日变化" },
      ],
      activeId: state.mode === "changes" ? "changes" : "ranking",
      onChange: (id) => {
        state.mode = id;
        state.page = 1;
        rememberPageState("stocks", { mode: id, page: 1 });
        loadList();
      },
    });
    left.append(h1, modeTabs.el);

    const statusSelect = document.createElement("select");
    statusSelect.className = "select-sm";
    statusSelect.setAttribute("aria-label", "排序状态筛选");
    statusSelect.innerHTML =
      '<option value="">全部状态</option><option value="RANKABLE">可排序</option><option value="EXCLUDED">已排除</option><option value="UNKNOWN">无法判断</option>';
    statusSelect.value = state.priorityStatus;
    statusSelect.addEventListener("change", () => {
      state.priorityStatus = statusSelect.value;
      state.page = 1;
      rememberPageState("stocks", {
        priorityStatus: state.priorityStatus,
        page: 1,
      });
      loadList();
    });

    const tools = document.createElement("div");
    tools.className = "panel-tools";
    tools.appendChild(statusSelect);
    header.append(left, tools);

    const tablePanel = document.createElement("div");
    tablePanel.className = "panel";
    const tableHost = document.createElement("div");
    tableHost.id = "stocks-table-host";
    tablePanel.appendChild(tableHost);

    root.append(header, tablePanel);
    loadList();
  }

  async function loadList() {
    const tableHost = root.querySelector("#stocks-table-host");
    if (!tableHost || !appState.tradeDate) return;
    if (activeCtrl) activeCtrl.abort();
    activeCtrl = new AbortController();
    const { signal } = activeCtrl;
    const reqGen = appState.dateGeneration;
    const currentMode = state.mode === "changes" ? "changes" : "ranking";

    renderStockDirectory(tableHost, {
      mode: currentMode,
      loading: true,
      page: state.page,
      pageSize: state.pageSize,
    });

    try {
      let items = [];
      let total = 0;
      let status = "";

      if (currentMode === "changes") {
        const res = await fetchStockChanges({
          tradeDate: appState.tradeDate,
          page: state.page,
          pageSize: state.pageSize,
          priorityStatus: state.priorityStatus,
          signal,
        });
        if (destroyed || reqGen !== appState.dateGeneration) return;
        const ch = res?.today_changes || {};
        items = Array.isArray(ch.items) ? ch.items : [];
        total = Number(ch.total ?? items.length);
        status = ch.status || res?.status || "";
      } else {
        const res = await fetchStockRanking({
          tradeDate: appState.tradeDate,
          page: state.page,
          pageSize: state.pageSize,
          priorityStatus: state.priorityStatus,
          signal,
        });
        if (destroyed || reqGen !== appState.dateGeneration) return;

        const sp = res?.r04_formal_summary?.stock_priority;
        items =
          sp?.items ||
          res?.results?.stock_priority_items ||
          res?.results?.items ||
          res?.results?.stocks ||
          [];
        total =
          sp?.total ??
          res?.results?.stock_priority_total ??
          res?.results?.total ??
          items.length;
        status = sp?.status || res?.status || "";
      }

      state.rows = items;
      state.total = total;
      state.siblings = items
        .map((r) => normalizeSourceSymbol(r))
        .filter(Boolean);
      rememberPageState("stocks", {
        mode: currentMode,
        page: state.page,
        pageSize: state.pageSize,
        siblings: state.siblings,
      });

      renderStockDirectory(tableHost, {
        mode: currentMode,
        status,
        hasFilter: Boolean(state.priorityStatus),
        rows: items,
        total,
        page: state.page,
        pageSize: state.pageSize,
        loading: false,
        onOpenStock: (sym) => navigateToStock(sym, { from: "stocks" }),
        onPageChange: (nextPage, nextSize) => {
          state.page = nextPage;
          state.pageSize = nextSize;
          rememberPageState("stocks", { page: nextPage, pageSize: nextSize });
          loadList();
        },
      });
    } catch (err) {
      if (err?.name === "AbortError" || destroyed) return;
      renderStockDirectory(tableHost, {
        mode: currentMode,
        loading: false,
        error: err,
        onRetry: loadList,
      });
    }
  }

  function renderDetail(symbol) {
    if (activeCtrl) activeCtrl.abort();
    cleanupDetail();
    state.symbol = symbol;
    state.mode = "detail";
    if (!appState.tradeDate) return;

    detailHandle = mountStockDetailView(root, {
      symbol,
      tradeDate: appState.tradeDate,
      siblings: state.siblings,
      onBack: () =>
        navigateTo("stocks", {
          tab: getPageState("stocks").mode || "ranking",
        }),
      onSelectSibling: (nextSym) =>
        navigateToStock(nextSym, { from: "stocks" }),
    });
  }

  function syncView(ctx) {
    const sym = ctx?.params?.symbol || null;
    if (sym) {
      renderDetail(sym);
    } else {
      state.symbol = null;
      state.mode =
        ctx?.params?.tab || getPageState("stocks").mode || "ranking";
      renderListShell();
    }
  }

  syncView(routeContext);

  return {
    updateContext(nextCtx) {
      syncView(nextCtx);
    },
    onDateChanged() {
      if (state.symbol) {
        renderDetail(state.symbol);
      } else {
        loadList();
      }
    },
    unmount() {
      destroyed = true;
      if (activeCtrl) activeCtrl.abort();
      cleanupDetail();
    },
  };
}
