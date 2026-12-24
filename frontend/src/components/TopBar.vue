<script setup>
import { onBeforeUnmount, onMounted, ref } from "vue";
import { apiGet } from "../api/client.js";
import {
  jumpLatestTradeDate,
  navigateTo,
  selectTradeDate,
  stepTradeDate,
  terminalState,
  toggleTheme,
} from "../stores/terminal.js";

const searchInput = ref(null);
const query = ref("");
const dropdownOpen = ref(false);
const searching = ref(false);
const candidates = ref([]);
const activeIdx = ref(-1);

let debounceTimer = null;
let searchCtrl = null;

const navTabs = [
  { key: "stocks", label: "行情与K线" },
  { key: "sectors", label: "行业板块" },
  { key: "limit-up", label: "涨停复盘" },
  { key: "overview", label: "驾驶舱" },
  { key: "daily", route: "operations", opsTab: "daily", label: "一键补日" },
  { key: "initialize", route: "operations", opsTab: "initialize", label: "初始化" },
  { key: "diagnostics", route: "operations", opsTab: "diagnostics", label: "诊断" },
];

function isTabActive(tab) {
  if (tab.route === "operations") {
    return terminalState.route === "operations" && terminalState.opsTab === tab.opsTab;
  }
  return terminalState.route === tab.key;
}

function goTab(tab) {
  if (tab.route === "operations") {
    navigateTo("operations", { opsTab: tab.opsTab });
  } else {
    navigateTo(tab.key);
  }
}

function isPrevDisabled() {
  const idx = terminalState.availableDates.indexOf(terminalState.tradeDate);
  return idx <= 0;
}

function isNextDisabled() {
  const idx = terminalState.availableDates.indexOf(terminalState.tradeDate);
  return idx < 0 || idx >= terminalState.availableDates.length - 1;
}

function closeSearch() {
  if (searchCtrl) {
    searchCtrl.abort();
    searchCtrl = null;
  }
  searching.value = false;
  dropdownOpen.value = false;
  candidates.value = [];
  activeIdx.value = -1;
}

async function runSearch(raw) {
  const text = raw.trim();
  if (!text) {
    closeSearch();
    return;
  }
  if (!terminalState.initialized) {
    if (searchCtrl) {
      searchCtrl.abort();
      searchCtrl = null;
    }
    searching.value = false;
    dropdownOpen.value = true;
    candidates.value = [];
    return;
  }
  if (searchCtrl) searchCtrl.abort();
  const ctrl = new AbortController();
  searchCtrl = ctrl;
  searching.value = true;
  dropdownOpen.value = true;
  try {
    const res = await apiGet(
      "/api/v2/stocks/resolve",
      { query: text, trade_date: terminalState.tradeDate, limit: 12 },
      { signal: ctrl.signal },
    );
    if (searchCtrl !== ctrl) return;
    candidates.value = Array.isArray(res?.candidates) ? res.candidates : [];
    activeIdx.value = candidates.value.length > 0 ? 0 : -1;
  } catch (err) {
    if (err?.name === "AbortError" || searchCtrl !== ctrl) return;
    candidates.value = [];
  } finally {
    if (searchCtrl === ctrl) {
      searching.value = false;
    }
  }
}

function onInput() {
  clearTimeout(debounceTimer);
  debounceTimer = setTimeout(() => runSearch(query.value), 150);
}

function choose(item) {
  if (!item) return;
  query.value = "";
  closeSearch();
  searchInput.value?.blur();
  navigateTo("stocks", { symbol: item.ts_code });
}

function onKeydown(e) {
  if (e.key === "Escape") {
    closeSearch();
    searchInput.value?.blur();
    return;
  }
  if (e.key === "ArrowDown" && candidates.value.length > 0) {
    e.preventDefault();
    activeIdx.value = (activeIdx.value + 1) % candidates.value.length;
    return;
  }
  if (e.key === "ArrowUp" && candidates.value.length > 0) {
    e.preventDefault();
    activeIdx.value =
      (activeIdx.value - 1 + candidates.value.length) % candidates.value.length;
    return;
  }
  if (e.key === "Enter") {
    e.preventDefault();
    if (activeIdx.value >= 0 && candidates.value[activeIdx.value]) {
      choose(candidates.value[activeIdx.value]);
    } else if (query.value.trim()) {
      runSearch(query.value);
    }
  }
}

function onGlobalKey(e) {
  if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "k") {
    e.preventDefault();
    searchInput.value?.focus();
    searchInput.value?.select();
  }
}

function onDocClick(e) {
  if (!e.target?.closest?.(".nav-search")) {
    closeSearch();
  }
}

onMounted(() => {
  window.addEventListener("keydown", onGlobalKey);
  document.addEventListener("click", onDocClick);
});

onBeforeUnmount(() => {
  window.removeEventListener("keydown", onGlobalKey);
  document.removeEventListener("click", onDocClick);
  if (searchCtrl) searchCtrl.abort();
});
</script>

<template>
  <header class="floating-nav-wrap">
    <nav class="floating-nav">
      <!-- 品牌极光徽标 -->
      <div class="nav-brand" @click="navigateTo('stocks')">
        <div class="brand-orb">
          <svg viewBox="0 0 24 24" fill="none">
            <path
              d="M4 16L9.5 10.5L13.2 14L20 7"
              stroke="white"
              stroke-width="2.2"
              stroke-linecap="round"
              stroke-linejoin="round"
            />
          </svg>
        </div>
        <div class="brand-copy">
          <span class="brand-name">Stock A</span>
          <span class="brand-sub mono">QUANT V2</span>
        </div>
      </div>

      <!-- 居中胶囊主导航 -->
      <div class="m-pill-group nav-tabs">
        <button
          v-for="tab in navTabs"
          :key="tab.key"
          :class="{ active: isTabActive(tab) }"
          @click="goTab(tab)"
        >
          {{ tab.label }}
          <span
            v-if="tab.key === 'daily' && terminalState.missingSourceCount > 0"
            class="tab-dot"
          ></span>
        </button>
      </div>

      <!-- 快捷搜索胶囊 -->
      <div class="nav-search">
        <svg class="s-icon" viewBox="0 0 16 16" fill="none">
          <circle cx="7" cy="7" r="4.8" stroke="currentColor" stroke-width="1.5" />
          <path d="M10.8 10.8L14 14" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" />
        </svg>
        <input
          id="global-search-input"
          ref="searchInput"
          v-model="query"
          type="text"
          class="s-input"
          placeholder="搜索股票代码 / 中文简称…"
          autocomplete="off"
          @input="onInput"
          @keydown="onKeydown"
          @focus="query.trim() && runSearch(query)"
        />
        <kbd class="s-kbd mono">Ctrl K</kbd>

        <div v-if="dropdownOpen" class="s-dropdown">
          <div v-if="searching" class="s-empty">检索中…</div>
          <div v-else-if="!terminalState.initialized" class="s-empty">数据湖尚未初始化</div>
          <div v-else-if="!candidates.length" class="s-empty">未找到匹配证券</div>
          <div
            v-for="(item, idx) in candidates"
            :key="item.ts_code"
            class="s-item"
            :class="{ active: idx === activeIdx }"
            @mousedown.prevent="choose(item)"
          >
            <div class="s-item-l">
              <span class="s-name">{{ item.name || item.ts_code }}</span>
              <span class="s-code mono">{{ item.ts_code }}</span>
            </div>
            <div class="s-item-r">
              <span v-if="item.is_st" class="chip chip-warn">ST</span>
              <span class="chip" :class="item.is_bj ? 'chip-warn' : 'chip-accent'">
                {{ item.is_bj ? "北交所" : "沪深" }}
              </span>
            </div>
          </div>
        </div>
      </div>

      <!-- 右侧日期控制器 + 状态胶囊 + 主题切换 -->
      <div class="nav-right">
        <div class="date-capsule">
          <button
            id="date-prev-btn"
            class="dc-btn"
            title="前一日"
            :disabled="isPrevDisabled()"
            @click="stepTradeDate(-1)"
          >
            ‹
          </button>
          <select
            id="global-date-select"
            class="dc-select num"
            :value="terminalState.tradeDate || ''"
            :disabled="!terminalState.availableDates.length"
            @change="selectTradeDate($event.target.value)"
          >
            <option v-if="!terminalState.availableDates.length" value="">空湖</option>
            <option
              v-for="d in [...terminalState.availableDates].reverse()"
              :key="d"
              :value="d"
            >
              {{ d }}
            </option>
          </select>
          <button
            id="date-next-btn"
            class="dc-btn"
            title="后一日"
            :disabled="isNextDisabled()"
            @click="stepTradeDate(1)"
          >
            ›
          </button>
          <button
            id="date-latest-btn"
            class="dc-latest"
            :disabled="isNextDisabled()"
            @click="jumpLatestTradeDate()"
          >
            最新
          </button>
        </div>

        <span
          id="date-status-badge"
          class="chip"
          :class="
            !terminalState.initialized
              ? 'chip-warn'
              : terminalState.dayStatus === 'CORE_READY' ||
                  terminalState.dayStatus === 'READY'
                ? 'chip-ok'
                : 'chip-warn'
          "
          :title="`独立新库：${terminalState.database} | 快照 seq=${terminalState.snapshotSeq}`"
        >
          <span
            class="pulse-dot"
            :class="
              !terminalState.initialized
                ? 'warn'
                : terminalState.dayStatus === 'CORE_READY' ||
                    terminalState.dayStatus === 'READY'
                  ? 'ok'
                  : 'warn'
            "
          ></span>
          {{
            !terminalState.initialized
              ? "待初始化"
              : `v${terminalState.snapshotSeq} · ${terminalState.database}`
          }}
        </span>

        <button
          class="theme-btn"
          :title="terminalState.theme === 'dark' ? '切换晨光浅色' : '切换极光暗夜'"
          @click="toggleTheme()"
        >
          {{ terminalState.theme === "dark" ? "☀" : "☾" }}
        </button>
      </div>
    </nav>
  </header>
</template>

<style scoped>
.floating-nav-wrap {
  position: relative;
  z-index: 40;
  padding: 10px 14px 8px 14px;
  flex-shrink: 0;
}
.floating-nav {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 14px;
  height: 52px;
  padding: 0 14px;
  border-radius: 16px;
  background: var(--bg-glass-strong);
  backdrop-filter: blur(22px);
  -webkit-backdrop-filter: blur(22px);
  border: 1px solid var(--border-glass);
  box-shadow: var(--shadow-bento);
}

.nav-brand {
  display: flex;
  align-items: center;
  gap: 10px;
  cursor: pointer;
  user-select: none;
  flex-shrink: 0;
}
.brand-orb {
  width: 30px;
  height: 30px;
  border-radius: 10px;
  background: var(--accent-grad);
  display: flex;
  align-items: center;
  justify-content: center;
  box-shadow: var(--shadow-glow);
}
.brand-orb svg {
  width: 18px;
  height: 18px;
}
.brand-copy {
  display: flex;
  flex-direction: column;
  line-height: 1.1;
}
.brand-name {
  font-size: 14.5px;
  font-weight: 700;
  letter-spacing: 0.2px;
}
.brand-sub {
  font-size: 9.5px;
  font-weight: 600;
  color: var(--accent-text);
  letter-spacing: 0.8px;
}

.nav-tabs {
  flex-shrink: 0;
}
.tab-dot {
  display: inline-block;
  width: 6px;
  height: 6px;
  margin-left: 4px;
  border-radius: 50%;
  background: var(--warn);
}

.nav-search {
  position: relative;
  display: flex;
  align-items: center;
  flex: 1 1 260px;
  max-width: 320px;
}
.s-icon {
  position: absolute;
  left: 11px;
  width: 14px;
  height: 14px;
  color: var(--text-muted);
  pointer-events: none;
}
.s-input {
  width: 100%;
  height: 32px;
  padding: 0 58px 0 32px;
  border-radius: 11px;
  border: 1px solid var(--border-glass);
  background: var(--bg-input);
  color: var(--text-primary);
  font-size: 12.5px;
  outline: none;
  transition: all 0.16s ease;
}
.s-input:focus {
  border-color: var(--accent);
  box-shadow: 0 0 0 3px rgba(99, 102, 241, 0.2);
}
.s-kbd {
  position: absolute;
  right: 7px;
  font-size: 10px;
  padding: 2px 6px;
  border-radius: 6px;
  background: var(--bg-pill);
  border: 1px solid var(--border-glass);
  color: var(--text-muted);
  pointer-events: none;
}
.s-dropdown {
  position: absolute;
  top: calc(100% + 8px);
  left: 0;
  right: 0;
  background: var(--bg-glass-strong);
  backdrop-filter: blur(22px);
  border: 1px solid var(--border-glass-hover);
  border-radius: 14px;
  box-shadow: 0 18px 40px rgba(0, 0, 0, 0.5);
  padding: 6px;
  max-height: 320px;
  overflow-y: auto;
  z-index: 80;
}
.s-empty {
  padding: 14px;
  text-align: center;
  color: var(--text-secondary);
  font-size: 12px;
}
.s-item {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 8px 10px;
  border-radius: 10px;
  cursor: pointer;
  transition: background 0.12s;
}
.s-item:hover,
.s-item.active {
  background: var(--bg-glass-active);
}
.s-item-l {
  display: flex;
  align-items: center;
  gap: 8px;
}
.s-name {
  font-weight: 600;
}
.s-code {
  font-size: 11.5px;
  color: var(--text-secondary);
}
.s-item-r {
  display: flex;
  gap: 4px;
}

.nav-right {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-shrink: 0;
}
.date-capsule {
  display: inline-flex;
  align-items: center;
  height: 32px;
  padding: 2px 4px;
  border-radius: 11px;
  background: var(--bg-pill);
  border: 1px solid var(--border-glass);
  gap: 2px;
}
.dc-btn,
.dc-latest {
  height: 24px;
  border: none;
  border-radius: 7px;
  background: transparent;
  color: var(--text-secondary);
  cursor: pointer;
  font-size: 12px;
  padding: 0 7px;
  transition: all 0.12s;
}
.dc-btn:hover:not(:disabled),
.dc-latest:hover:not(:disabled) {
  background: var(--bg-glass-hover);
  color: var(--text-primary);
}
.dc-btn:disabled,
.dc-latest:disabled {
  opacity: 0.35;
  cursor: not-allowed;
}
.dc-select {
  border: none;
  background: transparent;
  color: var(--text-primary);
  font-size: 12px;
  font-weight: 600;
  outline: none;
  cursor: pointer;
  padding: 0 4px;
}
.dc-select option {
  background: #0f172a;
  color: #f1f5f9;
}
[data-theme="light"] .dc-select option {
  background: #ffffff;
  color: #0f172a;
}
.theme-btn {
  width: 32px;
  height: 32px;
  border-radius: 10px;
  border: 1px solid var(--border-glass);
  background: var(--bg-pill);
  color: var(--text-primary);
  font-size: 14px;
  cursor: pointer;
  display: flex;
  align-items: center;
  justify-content: center;
  transition: all 0.16s;
}
.theme-btn:hover {
  background: var(--bg-glass-hover);
  border-color: var(--border-glass-hover);
}
</style>
