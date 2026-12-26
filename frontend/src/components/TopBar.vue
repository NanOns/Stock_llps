<script setup>
import { onClickOutside, useDebounceFn } from "@vueuse/core";
import { NButton, NSwitch, NTag, NTooltip } from "naive-ui";
import { computed, onBeforeUnmount, onMounted, ref } from "vue";
import { useRouter } from "vue-router";
import { apiGet } from "../api/client.js";
import { useTerminalStore } from "../stores/terminal.js";

const store = useTerminalStore();
const router = useRouter();

const searchWrap = ref(null);
const searchInput = ref(null);
const query = ref("");
const dropdownOpen = ref(false);
const searching = ref(false);
const candidates = ref([]);
const activeIdx = ref(-1);
let searchCtrl = null;

const isPrevDisabled = computed(() => {
  const idx = store.availableDates.indexOf(store.tradeDate);
  return idx <= 0;
});

const isNextDisabled = computed(() => {
  const idx = store.availableDates.indexOf(store.tradeDate);
  return idx < 0 || idx >= store.availableDates.length - 1;
});

const isStatusGreen = computed(() => {
  if (!store.initialized) return false;
  if (store.runningJobStatus === "VERIFYING_GATE") return false;
  return ["ALL_READY", "SENTIMENT_READY", "CORE_READY", "READY"].includes(
    store.dayStatus,
  );
});

const isStatusError = computed(() =>
  ["ERROR", "FAILED", "CANCELLED"].includes(store.dayStatus) ||
  store.runningJobStatus === "FAILED",
);

const statusLabel = computed(() => {
  if (!store.initialized) return "待初始化";
  if (store.runningJobStatus === "VERIFYING_GATE") {
    return `门禁校验中 · v${store.snapshotSeq}`;
  }
  const ver = store.schemaContractVersion ? ` ${store.schemaContractVersion}` : "";
  return `v${store.snapshotSeq}${ver} · ${store.dayStatus}`;
});

const asOfOptions = computed(() =>
  [...store.availableDates].reverse().filter((d) => !store.tradeDate || d >= store.tradeDate),
);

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
  if (!store.initialized) {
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
      { query: text, trade_date: store.tradeDate, limit: 12 },
      { signal: ctrl.signal },
    );
    if (searchCtrl !== ctrl) return;
    candidates.value = Array.isArray(res?.candidates) ? res.candidates : [];
    activeIdx.value = candidates.value.length > 0 ? 0 : -1;
  } catch (err) {
    if (err?.name === "AbortError" || searchCtrl !== ctrl) return;
    candidates.value = [];
  } finally {
    if (searchCtrl === ctrl) searching.value = false;
  }
}

const debouncedSearch = useDebounceFn((v) => runSearch(v), 150);

function choose(item) {
  if (!item) return;
  query.value = "";
  closeSearch();
  searchInput.value?.blur();
  store.selectedSymbol = item.ts_code;
  router.push({ path: "/stocks", query: { symbol: item.ts_code } });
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

onClickOutside(searchWrap, () => closeSearch());

onMounted(() => window.addEventListener("keydown", onGlobalKey));
onBeforeUnmount(() => {
  window.removeEventListener("keydown", onGlobalKey);
  if (searchCtrl) searchCtrl.abort();
});
</script>

<template>
  <header class="floating-nav-wrap">
    <nav class="floating-nav">
      <!-- 快捷搜索胶囊 -->
      <div ref="searchWrap" class="nav-search">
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
          @input="debouncedSearch(query)"
          @keydown="onKeydown"
          @focus="query.trim() && runSearch(query)"
        />
        <kbd class="s-kbd mono">Ctrl K</kbd>

        <div v-if="dropdownOpen" class="s-dropdown">
          <div v-if="searching" class="s-empty">检索中…</div>
          <div v-else-if="!store.initialized" class="s-empty">数据湖尚未初始化</div>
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
              <NTag v-if="item.is_st === true" size="tiny" type="warning" round>ST</NTag>
              <NTag v-else-if="item.is_st === null" size="tiny" type="default" round>ST未知</NTag>
              <NTag size="tiny" :type="item.is_bj ? 'warning' : 'info'" round>
                {{ item.is_bj ? "北交所" : "沪深" }}
              </NTag>
            </div>
          </div>
        </div>
      </div>

      <!-- 全局研究上下文控制器（trade_date / as_of_date / 剔 ST / 快照 / 主题） -->
      <div class="nav-right">
        <NTooltip trigger="hover">
          <template #trigger>
            <div class="st-pill">
              <span class="ctx-lbl">剔 ST</span>
              <NSwitch
                size="small"
                :value="store.excludeSt"
                @update:value="store.setExcludeSt($event)"
              />
            </div>
          </template>
          <span>作用域提示：全局「剔 ST」开关仅作用于涨停复盘与选股台过滤（不影响研究池总体保留 ST）</span>
        </NTooltip>

        <div class="date-capsule">
          <button
            id="date-prev-btn"
            class="dc-btn"
            title="前一日"
            :disabled="isPrevDisabled"
            @click="store.stepTradeDate(-1)"
          >
            ‹
          </button>
          <select
            id="global-date-select"
            class="dc-select num"
            :value="store.tradeDate || ''"
            :disabled="!store.availableDates.length"
            @change="store.selectTradeDate($event.target.value)"
          >
            <option v-if="!store.availableDates.length" value="">空湖</option>
            <option
              v-for="d in [...store.availableDates].reverse()"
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
            :disabled="isNextDisabled"
            @click="store.stepTradeDate(1)"
          >
            ›
          </button>
          <button
            id="date-latest-btn"
            class="dc-latest"
            :disabled="isNextDisabled"
            @click="store.jumpLatestTradeDate()"
          >
            最新
          </button>
        </div>

        <NTooltip trigger="hover">
          <template #trigger>
            <div class="asof-capsule" :class="{ override: store.hasAsOfOverride }">
              <span class="ctx-lbl mono">as_of</span>
              <select
                class="dc-select num"
                :value="store.effectiveAsOfDate || ''"
                :disabled="!asOfOptions.length"
                @change="store.setAsOfDate($event.target.value)"
              >
                <option v-if="!asOfOptions.length" value="">—</option>
                <option v-for="d in asOfOptions" :key="d" :value="d">{{ d }}</option>
              </select>
            </div>
          </template>
          <span>
            信息截止视角日（默认对齐 trade_date 严格防未来泄露；可手动放宽观察涨停后继成熟度）
          </span>
        </NTooltip>

        <span
          id="date-status-badge"
          class="chip"
          :class="isStatusGreen ? 'chip-ok' : isStatusError ? 'chip-down' : 'chip-warn'"
          :title="`独立新库：${store.database} | 契约：${store.schemaContractVersion || '未知'} | 快照 seq=${store.snapshotSeq} | 日态=${store.dayStatus}${store.runningJobStatus ? ` | 任务=${store.runningJobStatus}` : ''}`"
        >
          <span
            class="pulse-dot"
            :class="isStatusGreen ? 'ok' : isStatusError ? 'err' : 'warn'"
          ></span>
          {{ statusLabel }}
        </span>

        <NButton
          size="small"
          quaternary
          circle
          :title="store.isDark ? '切换晨光浅色' : '切换极光暗夜'"
          @click="store.toggleTheme()"
        >
          {{ store.isDark ? "☀" : "☾" }}
        </NButton>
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
  gap: 12px;
  height: 50px;
  padding: 0 14px;
  border-radius: 14px;
  background: var(--bg-glass-strong);
  backdrop-filter: blur(22px);
  -webkit-backdrop-filter: blur(22px);
  border: 1px solid var(--border-glass);
  box-shadow: var(--shadow-bento);
}

.nav-search {
  position: relative;
  display: flex;
  align-items: center;
  flex: 1 1 260px;
  max-width: 360px;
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
  border-radius: 10px;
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
  border-radius: 12px;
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
  border-radius: 8px;
  cursor: pointer;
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
.st-pill,
.asof-capsule,
.date-capsule {
  display: inline-flex;
  align-items: center;
  height: 32px;
  padding: 2px 8px;
  border-radius: 10px;
  background: var(--bg-pill);
  border: 1px solid var(--border-glass);
  gap: 6px;
}
.asof-capsule.override {
  border-color: var(--warn);
}
.ctx-lbl {
  font-size: 11px;
  color: var(--text-secondary);
  white-space: nowrap;
}
.date-capsule {
  padding: 2px 4px;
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
  padding: 0 2px;
}
.dc-select option {
  background: #0f172a;
  color: #f1f5f9;
}
[data-theme="light"] .dc-select option {
  background: #ffffff;
  color: #0f172a;
}
</style>
