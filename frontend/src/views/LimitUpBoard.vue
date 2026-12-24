<script setup>
import {
  NAlert,
  NCard,
  NDataTable,
  NEmpty,
  NGi,
  NGrid,
  NRadioButton,
  NRadioGroup,
  NStatistic,
  NSwitch,
  NTag,
} from "naive-ui";
import { computed, h, onBeforeUnmount, ref, watch } from "vue";
import { useRouter } from "vue-router";
import { apiGet } from "../api/client.js";
import EChartPanel from "../components/EChartPanel.vue";
import { useTerminalStore } from "../stores/terminal.js";

const store = useTerminalStore();
const router = useRouter();

const horizon = ref(5);
const loading = ref(false);
const errorMsg = ref("");
const coverage = ref([]);
const events = ref([]);
const commonality = ref([]);

let ctrlRef = null;

function fmtPct(v) {
  if (v === null || v === undefined || !Number.isFinite(Number(v))) return "—";
  return `${(Number(v) * 100).toFixed(2)}%`;
}

function fmtNum(v, digits = 2) {
  if (v === null || v === undefined || !Number.isFinite(Number(v))) return "—";
  return Number(v).toFixed(digits);
}

const chartOption = computed(() => {
  const ex = store.excludeSt;
  const rows = [...commonality.value]
    .sort(
      (a, b) =>
        Number((ex ? b.excess_limit_up_ex_st : b.excess_limit_up) ?? 0) -
        Number((ex ? a.excess_limit_up_ex_st : a.excess_limit_up) ?? 0),
    )
    .slice(0, 12);
  return {
    backgroundColor: "transparent",
    tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
    legend: { top: 0, textStyle: { fontSize: 11 } },
    grid: { left: 42, right: 42, top: 30, bottom: 48 },
    xAxis: {
      type: "category",
      data: rows.map((r) => r.sector_name),
      axisLabel: { rotate: 24, fontSize: 11 },
    },
    yAxis: [
      { type: "value", name: "涨停/超额", splitLine: { lineStyle: { opacity: 0.14 } } },
      { type: "value", name: "倍数(x)", splitLine: { show: false } },
    ],
    series: [
      {
        name: ex ? "涨停(剔ST)" : "涨停",
        type: "bar",
        barMaxWidth: 18,
        itemStyle: { color: "#ff4d6d", borderRadius: [4, 4, 0, 0] },
        data: rows.map((r) => {
          const v = ex ? r.limit_up_count_ex_st : r.limit_up_count;
          return v != null ? Number(v) : null;
        }),
      },
      {
        name: ex ? "超额(剔ST)" : "超额",
        type: "bar",
        barMaxWidth: 18,
        itemStyle: { color: "#6366f1", borderRadius: [4, 4, 0, 0] },
        data: rows.map((r) => {
          const v = ex ? r.excess_limit_up_ex_st : r.excess_limit_up;
          return v != null ? Number(Number(v).toFixed(2)) : null;
        }),
      },
      {
        name: "共性倍",
        type: "line",
        yAxisIndex: 1,
        smooth: true,
        itemStyle: { color: "#fbbf24" },
        lineStyle: { color: "#fbbf24", width: 2 },
        data: rows.map((r) => {
          const v = ex ? r.commonality_lift_ex_st : r.commonality_lift;
          return v != null ? Number(Number(v).toFixed(2)) : null;
        }),
      },
    ],
  };
});

const eventColumns = computed(() => [
  {
    title: "股票",
    key: "ts_code",
    width: 120,
    fixed: "left",
    render: (row) =>
      h("div", [
        h("div", { style: { fontWeight: 600 } }, row.name),
        h("div", { class: "mono", style: { fontSize: "11px", opacity: 0.65 } }, row.ts_code),
      ]),
  },
  { title: "板别", key: "board_group", width: 92 },
  {
    title: "状态",
    key: "status",
    width: 92,
    render: (row) => {
      if (row.is_one_word_up) return h(NTag, { size: "tiny", type: "success", round: true }, () => "一字板");
      if (row.is_limit_up) return h(NTag, { size: "tiny", type: "success", round: true }, () => "涨停");
      if (row.is_broken_limit_up) return h(NTag, { size: "tiny", type: "warning", round: true }, () => "炸板");
      if (row.is_limit_down) return h(NTag, { size: "tiny", type: "info", round: true }, () => "跌停");
      return h(NTag, { size: "tiny", type: "warning", round: true }, () => row.limit_regime_status || "—");
    },
  },
  {
    title: "连板",
    key: "streak_days",
    width: 68,
    align: "right",
    render: (row) =>
      h(
        "span",
        { class: "num" },
        row.streak_days !== null && row.streak_days !== undefined
          ? row.streak_status === "LOWER_BOUND_ONLY"
            ? `≥${row.streak_days}`
            : String(row.streak_days)
          : "—",
      ),
  },
  { title: "前置形态(T0-1)", key: "prior_pattern", width: 120, render: (row) => row.prior_pattern || "—" },
  {
    title: "前5日/20位",
    key: "pre",
    width: 126,
    align: "right",
    render: (row) => h("span", { class: "num" }, `${fmtPct(row.pre_ret5)} / ${fmtPct(row.pre_pos20)}`),
  },
  {
    title: `${horizon.value}日收益`,
    key: "fwd_ret",
    width: 88,
    align: "right",
    render: (row) => h("span", { class: "num" }, fmtPct(row?.[`fwd_ret_${horizon.value}d`])),
  },
  { title: "成熟度", key: "fwd_maturity_status", width: 112 },
]);

const commonalityColumns = computed(() => {
  const ex = store.excludeSt;
  return [
    {
      title: "行业",
      key: "sector_code",
      width: 128,
      fixed: "left",
      render: (row) =>
        h("div", [
          h("div", { style: { fontWeight: 600 } }, row.sector_name),
          h("div", { class: "mono", style: { fontSize: "11px", opacity: 0.65 } }, row.sector_code),
        ]),
    },
    {
      title: "涨停",
      key: "lu",
      width: 60,
      align: "right",
      render: (row) => {
        const v = ex ? row.limit_up_count_ex_st : row.limit_up_count;
        return h("span", { class: "num" }, v != null ? String(v) : "—");
      },
    },
    {
      title: "期望",
      key: "exp",
      width: 66,
      align: "right",
      render: (row) => h("span", { class: "num" }, fmtNum(ex ? row.expected_limit_up_ex_st : row.expected_limit_up)),
    },
    {
      title: "超额",
      key: "exc",
      width: 66,
      align: "right",
      render: (row) => h("span", { class: "num" }, fmtNum(ex ? row.excess_limit_up_ex_st : row.excess_limit_up)),
    },
    {
      title: "倍数",
      key: "lift",
      width: 72,
      align: "right",
      render: (row) => h("span", { class: "num" }, `${fmtNum(ex ? row.commonality_lift_ex_st : row.commonality_lift)}x`),
    },
    {
      title: "续/增/离",
      key: "evo",
      width: 82,
      align: "right",
      render: (row) =>
        h(
          "span",
          { class: "num" },
          row.evolution_continued !== null && row.evolution_continued !== undefined
            ? `${row.evolution_continued}/${row.evolution_added}/${row.evolution_left}`
            : "—",
        ),
    },
    {
      title: "迁移(入/出)",
      key: "mig",
      width: 88,
      align: "right",
      render: (row) =>
        h(
          "span",
          { class: "num" },
          row.evolution_migrated_in !== null && row.evolution_migrated_in !== undefined
            ? `${row.evolution_migrated_in}/${row.evolution_migrated_out}`
            : "—",
        ),
    },
  ];
});

function eventRowProps(row) {
  return {
    style: { cursor: "pointer" },
    onClick: () => {
      store.selectedSymbol = row.ts_code;
      router.push({ path: "/stocks", query: { symbol: row.ts_code } });
    },
  };
}

async function fetchLimitBoard() {
  if (!store.initialized || !store.tradeDate) {
    coverage.value = [];
    events.value = [];
    commonality.value = [];
    return;
  }
  if (ctrlRef) ctrlRef.abort();
  const ctrl = new AbortController();
  ctrlRef = ctrl;
  loading.value = true;
  errorMsg.value = "";
  try {
    const res = await apiGet(
      "/api/v2/limit-up/board",
      {
        trade_date: store.tradeDate,
        as_of_date: store.effectiveAsOfDate,
        horizon: horizon.value,
        exclude_st: store.excludeSt ? "true" : "false",
      },
      { signal: ctrl.signal },
    );
    if (ctrlRef !== ctrl) return;
    store.reconcileSnapshotSeq(res?.snapshot_seq);
    coverage.value = Array.isArray(res?.coverage) ? res.coverage : [];
    events.value = Array.isArray(res?.events) ? res.events : [];
    commonality.value = Array.isArray(res?.commonality) ? res.commonality : [];
  } catch (err) {
    if (err?.name === "AbortError") return;
    errorMsg.value = err?.message || "加载涨停复盘数据失败";
  } finally {
    if (ctrlRef === ctrl) loading.value = false;
  }
}

watch(
  () => [
    store.initialized,
    store.tradeDate,
    store.effectiveAsOfDate,
    store.snapshotVersion,
    store.excludeSt,
    horizon.value,
  ],
  () => fetchLimitBoard(),
  { immediate: true },
);

onBeforeUnmount(() => {
  if (ctrlRef) ctrlRef.abort();
});
</script>

<template>
  <section class="page-wrap">
    <NCard size="small">
      <div class="header-bar">
        <div class="title-block">
          <h2>涨停出生事件、双 ST 覆盖与分制度共性演化</h2>
          <span class="sub">
            权威 stk_limit 四态 · 三历史制度（含 2026-07-06 主板 ST 10%）· as_of_date={{ store.effectiveAsOfDate || "—" }} 严格防未来泄露
          </span>
        </div>
        <div class="controls">
          <div class="st-inline">
            <span>剔除 ST 口径重算期望</span>
            <NSwitch
              size="small"
              :value="store.excludeSt"
              @update:value="store.setExcludeSt($event)"
            />
          </div>
          <NRadioGroup v-model:value="horizon" size="small">
            <NRadioButton v-for="h in [1, 3, 5, 10, 20, 30]" :key="h" :value="h">
              {{ h }}日
            </NRadioButton>
          </NRadioGroup>
        </div>
      </div>
    </NCard>

    <NAlert v-if="errorMsg" type="warning" :title="errorMsg" />
    <NCard v-else-if="!store.initialized" size="small">
      <NEmpty description="数据湖尚未初始化，请先前往左侧「初始化数据湖」完成采集与计算。" />
    </NCard>

    <template v-else>
      <NGrid :cols="3" :x-gap="10" :y-gap="10">
        <NGi v-for="c in coverage" :key="c.board_group">
          <NCard size="small">
            <NStatistic
              :label="c.board_group"
              :value="store.excludeSt ? c.k_limit_up_ex_st : c.k_limit_up"
            >
              <template #suffix>
                <span class="cov-denom num">
                  / {{ store.excludeSt ? c.n_total_ex_st : c.n_total }}
                </span>
              </template>
            </NStatistic>
            <div class="cov-sub">
              ST涨停 {{ c.st_limit_up_count }} · 炸板 {{ c.touched_not_closed }} · 缺限价 {{ c.limit_data_missing }} · 名录外 {{ c.unknown_outside_roster }}
            </div>
          </NCard>
        </NGi>
      </NGrid>

      <NCard v-if="commonality.length" size="small" title="申万 L2 涨停共性聚集（实际 / 超额 / 倍数）">
        <EChartPanel :option="chartOption" height="175px" />
      </NCard>

      <div class="split-grid">
        <NCard size="small" :title="`当日涨停/跌停/炸板事件（${events.length} 条）`">
          <NDataTable
            size="small"
            virtual-scroll
            :max-height="320"
            :loading="loading"
            :columns="eventColumns"
            :data="events"
            :row-key="(row) => row.ts_code"
            :row-props="eventRowProps"
            :scroll-x="800"
          />
        </NCard>

        <NCard size="small" :title="`申万 L2 分制度涨停共性与演化（${commonality.length} 行业）`">
          <NDataTable
            size="small"
            virtual-scroll
            :max-height="320"
            :loading="loading"
            :columns="commonalityColumns"
            :data="commonality"
            :row-key="(row) => row.sector_code"
            :scroll-x="570"
          />
        </NCard>
      </div>
    </template>
  </section>
</template>

<style scoped>
.page-wrap {
  display: flex;
  flex-direction: column;
  gap: 10px;
  flex: 1;
  min-height: 0;
  overflow: auto;
  padding-bottom: 10px;
}
.header-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
}
.title-block h2 {
  margin: 0;
  font-size: 16px;
}
.sub {
  font-size: 12px;
  color: var(--text-secondary);
}
.controls {
  display: flex;
  align-items: center;
  gap: 14px;
}
.st-inline {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  font-size: 12.5px;
}
.cov-denom {
  font-size: 15px;
  color: var(--text-muted);
}
.cov-sub {
  font-size: 11.5px;
  color: var(--text-muted);
  margin-top: 4px;
}
.split-grid {
  display: grid;
  grid-template-columns: 1.32fr 1fr;
  gap: 10px;
  flex: 1;
  min-height: 320px;
}
</style>
