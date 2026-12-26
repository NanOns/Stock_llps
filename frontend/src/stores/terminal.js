import { useStorage } from "@vueuse/core";
import { defineStore } from "pinia";
import { computed, ref, watch } from "vue";
import { apiGet } from "../api/client.js";

export const useTerminalStore = defineStore("terminal", () => {
  // 持久化终端偏好（统一使用 stock_a_v2_* 前缀）
  const theme = useStorage("stock_a_v2_theme", "dark");
  const excludeSt = useStorage("stock_a_v2_exclude_st", false);
  const siderCollapsed = useStorage("stock_a_v2_sider_collapsed", false);

  // 运维页当前子标签（与路由联动）
  const opsTab = ref("daily");

  // 目录与研究上下文（trade_date / as_of_date / 快照版本）
  const catalogLoaded = ref(false);
  const initialized = ref(false);
  const database = ref("stock_a_v2");
  const snapshotSeq = ref(0);
  const snapshotVersion = ref(0);
  const snapshotDir = ref(null);
  const schemaContractVersion = ref(null);
  const availableDates = ref([]);
  const versions = ref([]);
  const tradeDate = ref(null);
  const asOfDate = ref(null);
  const latestTradeDate = ref(null);
  const dateGeneration = ref(0);

  // 当日逐源状态
  const dayStatus = ref("UNKNOWN");
  const missingWaves = ref([]);
  const waves = ref([]);
  const sources = ref([]);
  const missingSourceCount = ref(0);
  const runningAsync = ref(false);
  const runningJobStatus = ref(null);

  // 全局选中证券
  const selectedSymbol = ref(null);

  let statusController = null;

  const isDark = computed(() => theme.value !== "light");
  const effectiveAsOfDate = computed(() => asOfDate.value || tradeDate.value || null);
  const hasAsOfOverride = computed(
    () => Boolean(asOfDate.value && tradeDate.value && asOfDate.value !== tradeDate.value),
  );

  function applyTheme(mode) {
    const next = mode === "light" ? "light" : "dark";
    theme.value = next;
    document.documentElement.setAttribute("data-theme", next);
  }

  function toggleTheme() {
    applyTheme(theme.value === "dark" ? "light" : "dark");
  }

  function setExcludeSt(val) {
    excludeSt.value = Boolean(val);
  }

  function setAsOfDate(val) {
    asOfDate.value = val || tradeDate.value || null;
  }

  function resetAsOfDate() {
    asOfDate.value = tradeDate.value || null;
  }

  watch(
    theme,
    (val) => {
      document.documentElement.setAttribute("data-theme", val === "light" ? "light" : "dark");
    },
    { immediate: true },
  );

  async function loadCatalog() {
    const data = await apiGet("/api/v2/catalog");
    catalogLoaded.value = true;
    initialized.value = Boolean(data?.initialized);
    database.value = data?.database || "stock_a_v2";
    snapshotSeq.value = Number(data?.snapshot_seq || 0);
    snapshotDir.value = data?.snapshot_dir || null;
    schemaContractVersion.value = data?.schema_contract_version || null;
    versions.value = Array.isArray(data?.versions) ? data.versions : [];
    availableDates.value = Array.isArray(data?.dates) ? data.dates : [];
    latestTradeDate.value = data?.latest_trade_date || null;

    if (!initialized.value) {
      tradeDate.value = null;
      asOfDate.value = null;
      dayStatus.value = "LAKE_UNINITIALIZED";
      waves.value = [];
      sources.value = [];
      return null;
    }

    const target =
      tradeDate.value && availableDates.value.includes(tradeDate.value)
        ? tradeDate.value
        : latestTradeDate.value ||
          availableDates.value[availableDates.value.length - 1] ||
          null;

    if (target) {
      await selectTradeDate(target);
    }
    return target;
  }

  async function selectTradeDate(dateStr) {
    if (!dateStr) return;
    if (statusController) {
      statusController.abort();
      statusController = null;
    }
    dateGeneration.value += 1;
    const gen = dateGeneration.value;
    tradeDate.value = dateStr;
    // 切换研究日时自动对齐 as_of_date，确保默认严格防未来泄露
    asOfDate.value = dateStr;
    // R3-P1-28：切日先置加载态并清空旧日波段健康矩阵，防报错时跨日串台
    dayStatus.value = "LOADING";
    missingWaves.value = [];
    waves.value = [];
    sources.value = [];

    statusController = new AbortController();
    try {
      const [st, diag] = await Promise.all([
        apiGet("/api/v2/status", { trade_date: dateStr }, { signal: statusController.signal }),
        apiGet("/api/v2/diagnostics", null, { signal: statusController.signal }).catch(() => null),
      ]);
      if (gen !== dateGeneration.value) return;
      dayStatus.value = st?.day_status || "UNKNOWN";
      missingWaves.value = Array.isArray(st?.missing_waves) ? st.missing_waves : [];
      waves.value = Array.isArray(st?.waves) ? st.waves : [];
      sources.value = Array.isArray(st?.sources) ? st.sources : [];
      runningAsync.value = Boolean(st?.running_async);
      runningJobStatus.value = st?.running_job_status || null;
      if (st?.schema_contract_version) {
        schemaContractVersion.value = st.schema_contract_version;
      }
      if (st?.snapshot_seq) {
        reconcileSnapshotSeq(st.snapshot_seq);
      }
      if (diag) {
        missingSourceCount.value = Number(diag.missing_source_count || 0);
      }
    } catch (err) {
      if (err?.name === "AbortError") return;
      dayStatus.value = "ERROR";
      missingWaves.value = [];
      waves.value = [];
      sources.value = [];
    }
  }

  function reconcileSnapshotSeq(nextSeq) {
    const num = Number(nextSeq || 0);
    if (num > 0 && snapshotSeq.value > 0 && num !== snapshotSeq.value) {
      snapshotSeq.value = num;
      snapshotVersion.value += 1;
      return true;
    }
    if (num > 0 && snapshotSeq.value === 0) {
      snapshotSeq.value = num;
    }
    return false;
  }

  function stepTradeDate(delta) {
    const idx = availableDates.value.indexOf(tradeDate.value);
    if (idx < 0) return;
    const next = availableDates.value[idx + delta];
    if (next) selectTradeDate(next);
  }

  function jumpLatestTradeDate() {
    const list = availableDates.value;
    if (list.length === 0) return;
    const latest = list[list.length - 1];
    if (latest && latest !== tradeDate.value) {
      selectTradeDate(latest);
    }
  }

  return {
    theme,
    isDark,
    excludeSt,
    siderCollapsed,
    opsTab,
    catalogLoaded,
    initialized,
    database,
    snapshotSeq,
    snapshotVersion,
    snapshotDir,
    schemaContractVersion,
    availableDates,
    versions,
    tradeDate,
    asOfDate,
    effectiveAsOfDate,
    hasAsOfOverride,
    latestTradeDate,
    dateGeneration,
    dayStatus,
    missingWaves,
    waves,
    sources,
    missingSourceCount,
    runningAsync,
    runningJobStatus,
    selectedSymbol,
    applyTheme,
    toggleTheme,
    setExcludeSt,
    setAsOfDate,
    resetAsOfDate,
    loadCatalog,
    selectTradeDate,
    reconcileSnapshotSeq,
    stepTradeDate,
    jumpLatestTradeDate,
  };
});
