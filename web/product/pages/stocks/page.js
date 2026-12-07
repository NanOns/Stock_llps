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

  const DEFAULT_PRIORITY_STATUS = "RANKABLE";
  const saved = getPageState("stocks");
  const state = {
    mode: routeContext.params.symbol
      ? "detail"
      : routeContext.params.tab || saved.mode || "ranking",
    symbol: routeContext.params.symbol || null,
    page: saved.page || 1,
    pageSize: saved.pageSize || 50,
    changeScope: saved.changeScope || "OBSERVABLE",
    priorityStatus:
      saved.priorityStatus !== undefined
        ? saved.priorityStatus
        : DEFAULT_PRIORITY_STATUS,
    scenario: saved.scenario || "",
    riskLevel: saved.riskLevel || "",
    keyword: saved.keyword || "",
    sortBy: saved.sortBy || "rps20",
    sortDir: saved.sortDir || "desc",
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
    const isChanges = state.mode === "changes";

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
      activeId: isChanges ? "changes" : "ranking",
      onChange: (id) => {
        state.mode = id;
        state.page = 1;
        rememberPageState("stocks", { mode: id, page: 1 });
        renderListShell();
      },
    });
    left.append(h1, modeTabs.el);

    const subNote = document.createElement("span");
    subNote.className = "page-subtitle";
    subNote.textContent = isChanges
      ? "默认仅看可排序且可观察的正向变化（自动隐藏已排除与退出），按 RPS20 降序"
      : "沪深正式研究池 · 默认仅看「可排序」正式有效个股（自动隐藏已排除），按 RPS20 降序";
    header.append(left, subNote);

    // 统一筛选栏（支持变化范围、排序状态、正式场景、风险等级、排序方式与代码/中文名搜索）
    const filterBar = document.createElement("div");
    filterBar.className = "filter-bar";
    filterBar.style.flexDirection = "column";
    filterBar.style.alignItems = "stretch";
    filterBar.style.marginBottom = "10px";

    if (isChanges) {
      const scopeRow = document.createElement("div");
      scopeRow.className = "val-filter-row";
      const scopePills = document.createElement("div");
      scopePills.className = "val-kind-pills";
      for (const [id, label] of [
        ["OBSERVABLE", "可观察变化（新进/升级/重入/准入/结构变化）"],
        ["EXIT_OR_RISK", "退出与风险警示"],
        ["ALL", "全部变化"],
      ]) {
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className =
          "val-pill-btn" + (state.changeScope === id ? " active" : "");
        btn.textContent = label;
        btn.addEventListener("click", () => {
          if (state.changeScope === id) return;
          state.changeScope = id;
          // 切换到“退出与风险警示”时，退出股当日通常为 EXCLUDED，自动放开状态筛选；切回“可观察变化”时恢复仅看可排序
          if (id === "EXIT_OR_RISK" && state.priorityStatus === "RANKABLE") {
            state.priorityStatus = "";
          } else if (id === "OBSERVABLE" && state.priorityStatus === "") {
            state.priorityStatus = DEFAULT_PRIORITY_STATUS;
          }
          state.page = 1;
          rememberPageState("stocks", {
            changeScope: id,
            priorityStatus: state.priorityStatus,
            page: 1,
          });
          renderListShell();
        });
        scopePills.appendChild(btn);
      }
      scopeRow.appendChild(scopePills);
      filterBar.appendChild(scopeRow);
    }

    const ctrlRow = document.createElement("div");
    ctrlRow.className = "val-filter-controls";

    const statusField = document.createElement("label");
    statusField.className = "filter-field";
    statusField.textContent = "排序状态";
    const statusSelect = document.createElement("select");
    statusSelect.className = "select-sm";
    statusSelect.setAttribute("aria-label", "排序状态筛选");
    statusSelect.innerHTML =
      '<option value="RANKABLE">可排序（默认）</option><option value="">全部状态（含已排除）</option><option value="EXCLUDED">仅已排除</option><option value="UNKNOWN">无法判断</option>';
    statusSelect.value = state.priorityStatus;
    statusSelect.addEventListener("change", () => {
      state.priorityStatus = statusSelect.value;
      state.page = 1;
      rememberPageState("stocks", {
        priorityStatus: state.priorityStatus,
        page: 1,
      });
      renderListShell();
    });
    statusField.appendChild(statusSelect);

    const scField = document.createElement("label");
    scField.className = "filter-field";
    scField.textContent = "场景";
    const scSelect = document.createElement("select");
    scSelect.className = "select-sm";
    scSelect.innerHTML =
      '<option value="">全部场景</option><option value="LAUNCH_CONFIRM">启动确认</option><option value="RECOVERY_TURN">修复转强</option><option value="STRONG_PULLBACK">强势回踩</option><option value="TREND_CONTINUE">趋势延续</option><option value="CORE_EARLY">早期结构</option><option value="NONE">无入选场景</option>';
    scSelect.value = state.scenario;
    scSelect.addEventListener("change", () => {
      state.scenario = scSelect.value;
      state.page = 1;
      rememberPageState("stocks", { scenario: state.scenario, page: 1 });
      loadList();
    });
    scField.appendChild(scSelect);

    const riskField = document.createElement("label");
    riskField.className = "filter-field";
    riskField.textContent = "风险";
    const riskSelect = document.createElement("select");
    riskSelect.className = "select-sm";
    riskSelect.innerHTML =
      '<option value="">全部风险</option><option value="LOW">低风险</option><option value="MEDIUM">中风险</option><option value="HIGH">高风险</option><option value="EXTREME">极高风险</option><option value="UNKNOWN">风险未知</option>';
    riskSelect.value = state.riskLevel;
    riskSelect.addEventListener("change", () => {
      state.riskLevel = riskSelect.value;
      state.page = 1;
      rememberPageState("stocks", { riskLevel: state.riskLevel, page: 1 });
      loadList();
    });
    riskField.appendChild(riskSelect);

    const sortField = document.createElement("label");
    sortField.className = "filter-field";
    sortField.textContent = "排序";
    const sortSelect = document.createElement("select");
    sortSelect.className = "select-sm";
    sortSelect.innerHTML =
      '<option value="rps20">20日强度(RPS20)降序</option><option value="priority_rank">正式综合排名</option><option value="pct_chg">当日涨跌幅降序</option><option value="amount">当日成交额降序</option>';
    sortSelect.value = state.sortBy;
    sortSelect.addEventListener("change", () => {
      state.sortBy = sortSelect.value;
      state.sortDir = state.sortBy === "priority_rank" ? "asc" : "desc";
      state.page = 1;
      rememberPageState("stocks", {
        sortBy: state.sortBy,
        sortDir: state.sortDir,
        page: 1,
      });
      loadList();
    });
    sortField.appendChild(sortSelect);

    const kwInput = document.createElement("input");
    kwInput.type = "search";
    kwInput.className = "input-sm";
    kwInput.style.width = "200px";
    kwInput.placeholder = "搜股票代码或中文名，回车…";
    kwInput.value = state.keyword;

    const kwBtn = document.createElement("button");
    kwBtn.type = "button";
    kwBtn.className = "btn btn-sm btn-primary";
    kwBtn.textContent = "筛选";
    const applySearch = () => {
      const next = kwInput.value.trim();
      if (next === state.keyword) return;
      state.keyword = next;
      state.page = 1;
      rememberPageState("stocks", { keyword: next, page: 1 });
      loadList();
    };
    kwBtn.addEventListener("click", applySearch);
    kwInput.addEventListener("keydown", (e) => {
      if (e.key === "Enter") {
        e.preventDefault();
        applySearch();
      }
    });

    ctrlRow.append(statusField, scField, riskField, sortField, kwInput, kwBtn);

    const hasAnyFilter = Boolean(
      state.priorityStatus !== DEFAULT_PRIORITY_STATUS ||
      state.scenario ||
      state.riskLevel ||
      state.keyword ||
      (isChanges && state.changeScope !== "OBSERVABLE"),
    );
    if (hasAnyFilter) {
      const resetBtn = document.createElement("button");
      resetBtn.type = "button";
      resetBtn.className = "btn btn-sm";
      resetBtn.textContent = "重置筛选";
      resetBtn.addEventListener("click", () => {
        state.priorityStatus = DEFAULT_PRIORITY_STATUS;
        state.scenario = "";
        state.riskLevel = "";
        state.keyword = "";
        state.changeScope = "OBSERVABLE";
        state.page = 1;
        rememberPageState("stocks", {
          priorityStatus: DEFAULT_PRIORITY_STATUS,
          scenario: "",
          riskLevel: "",
          keyword: "",
          changeScope: "OBSERVABLE",
          page: 1,
        });
        renderListShell();
      });
      ctrlRow.appendChild(resetBtn);
    }

    filterBar.appendChild(ctrlRow);

    const tablePanel = document.createElement("div");
    tablePanel.className = "panel";
    const tableHost = document.createElement("div");
    tableHost.id = "stocks-table-host";
    tablePanel.appendChild(tableHost);

    root.append(header, filterBar, tablePanel);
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
      sortBy: state.sortBy,
      sortDir: state.sortDir,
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
          changeScope: state.changeScope,
          priorityStatus: state.priorityStatus,
          scenario: state.scenario,
          riskLevel: state.riskLevel,
          q: state.keyword,
          sortBy: state.sortBy,
          sortDir: state.sortDir,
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
          scenario: state.scenario,
          riskLevel: state.riskLevel,
          q: state.keyword,
          sortBy: state.sortBy,
          sortDir: state.sortDir,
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
        hasFilter: Boolean(
          state.priorityStatus !== DEFAULT_PRIORITY_STATUS ||
          state.scenario ||
          state.riskLevel ||
          state.keyword,
        ),
        rows: items,
        total,
        page: state.page,
        pageSize: state.pageSize,
        sortBy: state.sortBy,
        sortDir: state.sortDir,
        loading: false,
        onOpenStock: (sym) => navigateToStock(sym, { from: "stocks" }),
        onSort: (colKey, nextDir) => {
          state.sortBy = colKey;
          state.sortDir = nextDir;
          state.page = 1;
          rememberPageState("stocks", {
            sortBy: colKey,
            sortDir: nextDir,
            page: 1,
          });
          renderListShell();
        },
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
      state.mode = ctx?.params?.tab || getPageState("stocks").mode || "ranking";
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
