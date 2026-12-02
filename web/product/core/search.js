/**
 * 顶栏全局搜索控制器：
 * - 支持股票（代码/中文名）与板块双模式切换
 * - 200ms 防抖、仅最近请求生效、键盘上下/Enter/Esc 操作
 * - 精确股票解析调用 /api/product/resolve-stock-code，支持模糊建议列表与板块筛选
 */

import { requestRead } from "./api.js";
import { appState } from "./state.js";
import { navigateToSector, navigateToStock } from "./router.js";
import { boardKindLabel } from "./labels.js";
import {
  displayBoardName,
  displayStockCode,
  displayStockName,
} from "./format.js";

export function mountGlobalSearch({ inputEl, modeSelectEl, dropdownEl }) {
  let debounceTimer = null;
  let activeCtrl = null;
  let items = [];
  let activeIndex = -1;

  function closeDropdown() {
    dropdownEl.classList.remove("open");
    dropdownEl.innerHTML = "";
    items = [];
    activeIndex = -1;
  }

  function renderDropdown(message = null) {
    dropdownEl.innerHTML = "";
    if (message) {
      const empty = document.createElement("div");
      empty.className = "search-empty";
      empty.textContent = message;
      dropdownEl.appendChild(empty);
      dropdownEl.classList.add("open");
      return;
    }
    if (items.length === 0) {
      const empty = document.createElement("div");
      empty.className = "search-empty";
      empty.textContent = "未找到匹配对象";
      dropdownEl.appendChild(empty);
      dropdownEl.classList.add("open");
      return;
    }
    const frag = document.createDocumentFragment();
    items.forEach((item, idx) => {
      const row = document.createElement("div");
      row.className = `search-item${idx === activeIndex ? " active" : ""}`;
      row.dataset.index = String(idx);

      const main = document.createElement("div");
      main.className = "search-item-main";
      const nameSpan = document.createElement("span");
      nameSpan.className = "search-item-name";
      nameSpan.textContent = item.title;
      const codeSpan = document.createElement("span");
      codeSpan.className = "search-item-code";
      codeSpan.textContent = item.code;
      main.append(nameSpan, codeSpan);

      const badge = document.createElement("span");
      badge.className = item.badgeClass || "tag";
      badge.textContent = item.badge || "";

      row.append(main, badge);
      row.addEventListener("mousedown", (e) => {
        e.preventDefault();
        chooseItem(idx);
      });
      frag.appendChild(row);
    });
    dropdownEl.appendChild(frag);
    dropdownEl.classList.add("open");
  }

  function chooseItem(idx) {
    const item = items[idx];
    if (!item) return;
    closeDropdown();
    inputEl.blur();
    if (item.kind === "stock") {
      navigateToStock(item.sourceSymbol, { from: "search" });
    } else if (item.kind === "sector") {
      navigateToSector(item.boardKind, item.boardId, { from: "search" });
    }
  }

  async function runSearch(rawQuery) {
    const query = rawQuery.trim();
    if (!query) {
      closeDropdown();
      return;
    }
    if (!appState.tradeDate) {
      renderDropdown("研究日期尚未就绪");
      return;
    }
    if (activeCtrl) activeCtrl.abort();
    activeCtrl = new AbortController();
    const { signal } = activeCtrl;
    const mode = modeSelectEl.value;

    renderDropdown("正在搜索…");
    try {
      if (mode === "sector") {
        const res = await requestRead("/api/product/r03-sectors", {
          params: {
            trade_date: appState.tradeDate,
            limit: 15,
            offset: 0,
            include_overlap: 0,
            search: query,
          },
          priority: "high",
          domain: "sectors",
          tradeDate: appState.tradeDate,
          signal,
        });
        const list = res?.native?.items || [];
        items = list.map((b) => ({
          kind: "sector",
          boardKind: b.board_kind,
          boardId: b.board_id,
          title: displayBoardName(b),
          code: String(b.board_id || ""),
          badge: boardKindLabel(b.board_kind),
          badgeClass: "tag tag-accent",
        }));
        activeIndex = items.length > 0 ? 0 : -1;
        renderDropdown();
        return;
      }

      // 股票搜索：走 resolve-stock-code（支持 suggest 候选或精确单条）
      const res = await requestRead("/api/product/resolve-stock-code", {
        params: {
          target_session: appState.tradeDate,
          query,
          suggest: 1,
          limit: 12,
        },
        priority: "high",
        domain: "search",
        tradeDate: appState.tradeDate,
        signal,
      });

      const candidates = Array.isArray(res?.candidates)
        ? res.candidates
        : res?.source_symbol
          ? [res]
          : [];
      items = candidates.map((s) => {
        const eligible = s.formal_research_eligible;
        const hasBar = s.target_bar_present;
        let badge = eligible === false ? "范围外（基础可读）" : "正式研究池";
        let badgeClass = eligible === false ? "tag tag-warn" : "tag tag-accent";
        if (hasBar === false) {
          badge = `${badge} · 当日无Bar`;
        }
        return {
          kind: "stock",
          sourceSymbol: s.source_symbol,
          title: displayStockName(s),
          code: displayStockCode(s),
          badge,
          badgeClass,
        };
      });
      activeIndex = items.length > 0 ? 0 : -1;
      renderDropdown();
    } catch (err) {
      if (err?.name === "AbortError") return;
      if (
        err?.code === "STOCK_CODE_AMBIGUOUS" &&
        Array.isArray(err?.payload?.candidates)
      ) {
        items = err.payload.candidates.map((s) => ({
          kind: "stock",
          sourceSymbol: s.source_symbol,
          title: displayStockName(s),
          code: displayStockCode(s),
          badge: s.formal_research_eligible === false ? "范围外" : "候选",
          badgeClass: "tag tag-warn",
        }));
        activeIndex = 0;
        renderDropdown();
        return;
      }
      renderDropdown(err?.message || "未找到匹配对象");
    }
  }

  inputEl.addEventListener("input", () => {
    clearTimeout(debounceTimer);
    debounceTimer = setTimeout(() => runSearch(inputEl.value), 200);
  });

  modeSelectEl.addEventListener("change", () => {
    inputEl.placeholder =
      modeSelectEl.value === "sector"
        ? "搜索行业或概念板块名称…"
        : "搜索股票代码或中文名称…";
    if (inputEl.value.trim()) {
      runSearch(inputEl.value);
    }
  });

  inputEl.addEventListener("keydown", (e) => {
    if (e.key === "Escape") {
      closeDropdown();
      inputEl.blur();
      return;
    }
    if (e.key === "ArrowDown") {
      e.preventDefault();
      if (items.length > 0) {
        activeIndex = (activeIndex + 1) % items.length;
        renderDropdown();
      }
      return;
    }
    if (e.key === "ArrowUp") {
      e.preventDefault();
      if (items.length > 0) {
        activeIndex = (activeIndex - 1 + items.length) % items.length;
        renderDropdown();
      }
      return;
    }
    if (e.key === "Enter") {
      e.preventDefault();
      if (activeIndex >= 0 && items[activeIndex]) {
        chooseItem(activeIndex);
      } else if (inputEl.value.trim()) {
        runSearch(inputEl.value);
      }
    }
  });

  document.addEventListener("click", (e) => {
    if (!dropdownEl.contains(e.target) && e.target !== inputEl) {
      closeDropdown();
    }
  });

  return { closeDropdown };
}
