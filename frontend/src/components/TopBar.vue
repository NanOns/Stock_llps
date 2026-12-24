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

function isPrevDisabled() {
  const idx = terminalState.availableDates.indexOf(terminalState.tradeDate);
  return idx <= 0;
}

function isNextDisabled() {
  const idx = terminalState.availableDates.indexOf(terminalState.tradeDate);
  return idx < 0 || idx >= terminalState.availableDates.length - 1;
}

function closeSearch() {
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
    dropdownOpen.value = true;
    candidates.value = [];
    return;
  }
  if (searchCtrl) searchCtrl.abort();
  searchCtrl = new AbortController();
  searching.value = true;
  dropdownOpen.value = true;
  try {
    const res = await apiGet(
      "/api/v2/stocks/resolve",
      { query: text, trade_date: terminalState.tradeDate, limit: 12 },
      { signal: searchCtrl.signal },
    );
    candidates.value = Array.isArray(res?.candidates) ? res.candidates : [];
    activeIdx.value = candidates.value.length > 0 ? 0 : -1;
  } catch (err) {
    if (err?.name === "AbortError") return;
    candidates.value = [];
  } finally {
    searching.value = false;
  }
}

function onInput() {
  clearTimeout(debounceTimer);
  debounceTimer = setTimeout(() => runSearch(query.value), 160);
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
  if (!e.target?.closest?.(".tb-search-wrap")) {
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
  <header class="terminal-topbar">
    <div class="tb-left">
      <div class="tb-brand" @click="navigateTo('stocks')">
        <svg class="tb-logo" viewBox="0 0 24 24" fill="none">
          <rect x="2" y="2" width="20" height="20" rx="4" fill="#2962ff" fill-opacity="0.16" stroke="#2962ff" stroke-width="1.5" />
          <path d="M5.5 15.5L9.5 11.5L12.5 13.8L18.5 7.5" stroke="#2962ff" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" />
          <circle cx="18.5" cy="7.5" r="1.8" fill="#f23645" />
        </svg>
        <span class="tb-title">Stock A</span>
        <span class="tb-ver mono">PRO V2</span>
      </div>

      <div class="tb-divider"></div>

      <!-- 研究日切换器 -->
      <div class="tb-date-group">
        <button
          id="date-prev-btn"
          class="t-btn t-btn-xs"
          title="前一个交易日"
          :disabled="isPrevDisabled()"
          @click="stepTradeDate(-1)"
        >
          ◀
        </button>
        <select
          id="global-date-select"
          class="t-select num tb-date-select"
          :value="terminalState.tradeDate || ''"
          :disabled="!terminalState.availableDates.length"
          @change="selectTradeDate($event.target.value)"
        >
          <option v-if="!terminalState.availableDates.length" value="">
            空湖（未初始化）
          </option>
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
          class="t-btn t-btn-xs"
          title="后一个交易日"
          :disabled="isNextDisabled()"
          @click="stepTradeDate(1)"
        >
          ▶
        </button>
        <button
          id="date-latest-btn"
          class="t-btn t-btn-xs"
          :disabled="isNextDisabled()"
          @click="jumpLatestTradeDate()"
        >
          最新
        </button>
      </div>
    </div>

    <!-- 全局股票快捷搜索 -->
    <div class="tb-search-wrap">
      <svg class="tb-search-icon" viewBox="0 0 16 16" fill="none">
        <circle cx="7" cy="7" r="4.8" stroke="currentColor" stroke-width="1.4" />
        <path d="M10.8 10.8L14 14" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" />
      </svg>
      <input
        id="global-search-input"
        ref="searchInput"
        v-model="query"
        type="text"
        class="tb-search-input"
        placeholder="搜索股票代码 / 中文简称…"
        autocomplete="off"
        @input="onInput"
        @keydown="onKeydown"
        @focus="query.trim() && runSearch(query)"
      />
      <kbd class="tb-kbd mono">Ctrl K</kbd>

      <div v-if="dropdownOpen" class="tb-dropdown">
        <div v-if="searching" class="tb-drop-msg">检索中…</div>
        <div v-else-if="!terminalState.initialized" class="tb-drop-msg">
          数据湖尚未初始化
        </div>
        <div v-else-if="!candidates.length" class="tb-drop-msg">
          未找到匹配证券
        </div>
        <div
          v-for="(item, idx) in candidates"
          :key="item.ts_code"
          class="tb-drop-item"
          :class="{ active: idx === activeIdx }"
          @mousedown.prevent="choose(item)"
        >
          <div class="tb-drop-main">
            <span class="tb-drop-name">{{ item.name || item.ts_code }}</span>
            <span class="tb-drop-code mono">{{ item.ts_code }}</span>
          </div>
          <div class="tb-drop-tags">
            <span v-if="item.is_st" class="t-badge t-badge-warn">ST</span>
            <span
              class="t-badge"
              :class="item.is_bj ? 't-badge-warn' : 't-badge-accent'"
            >
              {{ item.is_bj ? "北交所" : "沪深" }}
            </span>
          </div>
        </div>
      </div>
    </div>

    <!-- 右侧紧凑状态与快捷动作 -->
    <div class="tb-right">
      <span
        id="date-status-badge"
        class="t-badge"
        :class="
          !terminalState.initialized
            ? 't-badge-warn'
            : terminalState.dayStatus === 'CORE_READY' ||
                terminalState.dayStatus === 'READY'
              ? 't-badge-ok'
              : 't-badge-warn'
        "
      >
        <span
          class="status-dot"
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
            ? "空湖待初始化"
            : `${terminalState.dayStatus} · seq ${terminalState.snapshotSeq}`
        }}
      </span>

      <button
        class="t-btn t-btn-xs"
        @click="navigateTo('operations', { opsTab: 'daily' })"
      >
        一键补日
        <span v-if="terminalState.missingSourceCount > 0" class="tb-miss-pill num">
          {{ terminalState.missingSourceCount }}
        </span>
      </button>

      <button
        class="t-btn t-btn-ghost t-btn-xs"
        :title="terminalState.theme === 'dark' ? '切换浅色终端' : '切换暗色终端'"
        @click="toggleTheme()"
      >
        {{ terminalState.theme === "dark" ? "☀ 浅色" : "☾ 暗色" }}
      </button>
    </div>
  </header>
</template>

<style scoped>
.tb-left,
.tb-right {
  display: flex;
  align-items: center;
  gap: 8px;
}
.tb-brand {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  cursor: pointer;
  user-select: none;
}
.tb-logo {
  width: 22px;
  height: 22px;
}
.tb-title {
  font-weight: 700;
  font-size: 14px;
  letter-spacing: 0.2px;
}
.tb-ver {
  font-size: 10px;
  font-weight: 600;
  padding: 1px 5px;
  border-radius: 3px;
  background: var(--accent-bg);
  color: #6ea8fe;
}
[data-theme="light"] .tb-ver {
  color: var(--accent);
}
.tb-divider {
  width: 1px;
  height: 18px;
  background: var(--border-subtle);
  margin: 0 2px;
}
.tb-date-group {
  display: inline-flex;
  align-items: center;
  gap: 4px;
}
.tb-date-select {
  height: 24px;
  font-size: 12px;
  min-width: 118px;
}
.tb-search-wrap {
  position: relative;
  display: flex;
  align-items: center;
  flex: 0 1 360px;
  min-width: 220px;
}
.tb-search-icon {
  position: absolute;
  left: 9px;
  width: 14px;
  height: 14px;
  color: var(--text-muted);
  pointer-events: none;
}
.tb-search-input {
  width: 100%;
  height: 28px;
  padding: 0 54px 0 28px;
  border-radius: 4px;
  border: 1px solid var(--border-strong);
  background: var(--bg-input);
  color: var(--text-primary);
  font-size: 12px;
  outline: none;
  transition: border-color 0.12s;
}
.tb-search-input:focus {
  border-color: var(--accent);
}
.tb-kbd {
  position: absolute;
  right: 6px;
  font-size: 10px;
  padding: 1px 5px;
  border-radius: 3px;
  border: 1px solid var(--border-strong);
  color: var(--text-muted);
  background: var(--bg-panel);
  pointer-events: none;
}
.tb-dropdown {
  position: absolute;
  top: calc(100% + 4px);
  left: 0;
  right: 0;
  background: var(--bg-panel);
  border: 1px solid var(--border-strong);
  border-radius: 5px;
  box-shadow: 0 12px 28px rgba(0, 0, 0, 0.45);
  max-height: 320px;
  overflow-y: auto;
  z-index: 60;
}
.tb-drop-msg {
  padding: 12px;
  text-align: center;
  color: var(--text-secondary);
  font-size: 12px;
}
.tb-drop-item {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 7px 10px;
  cursor: pointer;
  border-bottom: 1px solid var(--border-subtle);
}
.tb-drop-item:last-child {
  border-bottom: none;
}
.tb-drop-item:hover,
.tb-drop-item.active {
  background: var(--bg-active);
}
.tb-drop-main {
  display: flex;
  align-items: center;
  gap: 8px;
}
.tb-drop-name {
  font-weight: 600;
  color: var(--text-primary);
}
.tb-drop-code {
  font-size: 11.5px;
  color: var(--text-secondary);
}
.tb-drop-tags {
  display: flex;
  gap: 4px;
}
.tb-miss-pill {
  padding: 0 4px;
  border-radius: 8px;
  background: var(--warn);
  color: #111;
  font-size: 10px;
  font-weight: 700;
}
</style>
