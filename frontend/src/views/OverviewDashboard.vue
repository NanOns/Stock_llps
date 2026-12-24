<script setup>
import { NButton, NCard, NDataTable, NGi, NGrid, NStatistic, NTag } from "naive-ui";
import { computed, h, onBeforeUnmount, onMounted, ref, watch } from "vue";
import { useRouter } from "vue-router";
import { apiPost } from "../api/client.js";
import EChartPanel from "../components/EChartPanel.vue";
import { useTerminalStore } from "../stores/terminal.js";

const store = useTerminalStore();
const router = useRouter();

const topItems = ref([]);
const totalStocks = ref(0);
const loading = ref(false);
let topCtrl = null;

function fmtNum(v, d = 2) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
  return Number(v).toFixed(d);
}
function fmtPct(v) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
  const n = Number(v) * 100;
  return `${n > 0 ? "+" : ""}${n.toFixed(2)}%`;
}

const rpsChartOption = computed(() => {
  const rows = topItems.value.slice(0, 15);
  return {
    backgroundColor: "transparent",
    tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
    grid: { left: 40, right: 20, top: 20, bottom: 52 },
    xAxis: {
      type: "category",
      data: rows.map((it) => it.name || it.ts_code),
      axisLabel: { rotate: 28, fontSize: 11 },
    },
    yAxis: {
      type: "value",
      name: "RPS20",
      min: 0,
      max: 100,
      splitLine: { lineStyle: { opacity: 0.14 } },
    },
    series: [
      {
        name: "RPS20",
        type: "bar",
        barMaxWidth: 22,
        data: rows.map((it) => ({
          value: it.rps20 != null ? Number(Number(it.rps20).toFixed(1)) : 0,
          tsCode: it.ts_code,
          itemStyle: {
            borderRadius: [4, 4, 0, 0],
            color: it.pct_chg > 0 ? "#ff4d6d" : it.pct_chg < 0 ? "#00e5a0" : "#6366f1",
          },
        })),
      },
    ],
  };
});

function onBarClick(params) {
  const sym = params?.data?.tsCode;
  if (!sym) return;
  store.selectedSymbol = sym;
  router.push({ path: "/stocks", query: { symbol: sym } });
}

const topColumns = [
  {
    title: "标的",
    key: "ts_code",
    width: 150,
    render: (row) =>
      h("div", [
        h("b", null, row.name || row.ts_code),
        h("span", { class: "mono c-muted", style: { marginLeft: "6px", fontSize: "11px" } }, row.ts_code),
      ]),
  },
  {
    title: "收盘",
    key: "raw_close",
    width: 82,
    align: "right",
    render: (row) => h("span", { class: "num" }, fmtNum(row.raw_close)),
  },
  {
    title: "涨跌幅",
    key: "pct_chg",
    width: 90,
    align: "right",
    render: (row) =>
      h(
        "span",
        { class: ["num", row.pct_chg > 0 ? "c-up" : row.pct_chg < 0 ? "c-down" : "c-flat"] },
        fmtPct(row.pct_chg),
      ),
  },
  {
    title: "RPS20",
    key: "rps20",
    width: 74,
    align: "right",
    render: (row) => h("span", { class: "num" }, fmtNum(row.rps20, 1)),
  },
  {
    title: "多头",
    key: "ma_bull",
    width: 74,
    render: (row) =>
      h(
        NTag,
        { size: "tiny", round: true, type: row.ma_bull ? "error" : "default" },
        () => (row.ma_bull ? "多头" : "非多头"),
      ),
  },
  {
    title: "筛选/落选说明",
    key: "exclusion_reason",
    ellipsis: { tooltip: true },
    render: (row) => row.exclusion_reason || "—",
  },
];

const sourceColumns = [
  { title: "波段", key: "wave_code", width: 84 },
  { title: "数据源", key: "source_name", width: 132 },
  {
    title: "状态",
    key: "status",
    width: 112,
    render: (row) =>
      h(
        NTag,
        {
          size: "tiny",
          round: true,
          type: row.status === "READY" || row.status === "LEGALLY_EMPTY" ? "success" : "warning",
        },
        () => row.status,
      ),
  },
  {
    title: "覆盖",
    key: "coverage",
    width: 92,
    align: "right",
    render: (row) => h("span", { class: "num" }, `${row.actual_count} / ${row.expected_count}`),
  },
];

function stockRowProps(row) {
  return {
    style: { cursor: "pointer" },
    onClick: () => {
      store.selectedSymbol = row.ts_code;
      router.push({ path: "/stocks", query: { symbol: row.ts_code } });
    },
  };
}

async function loadTop() {
  if (!store.initialized || !store.tradeDate) {
    topItems.value = [];
    totalStocks.value = 0;
    return;
  }
  if (topCtrl) topCtrl.abort();
  const ctrl = new AbortController();
  topCtrl = ctrl;
  loading.value = true;
  try {
    const res = await apiPost(
      "/api/v2/stocks/screen",
      {
        trade_date: store.tradeDate,
        page: 1,
        page_size: 20,
        sort_by: "rps20",
        sort_dir: "desc",
      },
      { signal: ctrl.signal },
    );
    if (topCtrl !== ctrl) return;
    store.reconcileSnapshotSeq(res?.snapshot_seq);
    topItems.value = Array.isArray(res?.items) ? res.items : [];
    totalStocks.value = Number(res?.total ?? topItems.value.length);
  } catch (err) {
    if (err?.name === "AbortError" || topCtrl !== ctrl) return;
    topItems.value = [];
  } finally {
    if (topCtrl === ctrl) loading.value = false;
  }
}

watch(() => [store.initialized, store.tradeDate, store.snapshotVersion], loadTop);
onMounted(loadTop);
onBeforeUnmount(() => topCtrl?.abort());
</script>

<template>
  <div class="ov-bento">
    <NGrid :cols="4" :x-gap="10" :y-gap="10">
      <NGi>
        <NCard size="small">
          <NStatistic label="研究交易日" :value="store.tradeDate || '空湖'" />
          <NTag
            size="tiny"
            round
            :type="
              store.dayStatus === 'READY' || store.dayStatus === 'CORE_READY'
                ? 'success'
                : store.dayStatus === 'FAILED' || store.dayStatus === 'ERROR'
                  ? 'error'
                  : 'warning'
            "
          >
            {{ store.dayStatus }}
          </NTag>
        </NCard>
      </NGi>
      <NGi>
        <NCard size="small">
          <NStatistic label="独立新库与快照" :value="`seq ${store.snapshotSeq}`" />
          <span class="kpi-sub mono">{{ store.database }}</span>
        </NCard>
      </NGi>
      <NGi>
        <NCard size="small">
          <NStatistic label="当日全池覆盖" :value="totalStocks" />
          <span class="kpi-sub">含沪深正式池、落选股与北交所</span>
        </NCard>
      </NGi>
      <NGi>
        <NCard size="small">
          <NStatistic label="单源缺口告警" :value="store.missingSourceCount" />
          <span class="kpi-sub">
            {{ store.missingSourceCount > 0 ? "可一键定向补缺" : "核心 W0/W1 来源齐全" }}
          </span>
        </NCard>
      </NGi>
    </NGrid>

    <NCard v-if="topItems.length" size="small" title="当日 Top 15 截面 RPS20 动量分布（点击柱子直达 K 线）">
      <EChartPanel :option="rpsChartOption" height="175px" @chart-click="onBarClick" />
    </NCard>

    <div class="ov-cols">
      <NCard size="small" title="当日截面强弱榜（点击直达 K 线）">
        <template #header-extra>
          <NButton size="tiny" @click="router.push('/stocks')">进入行情工作台 →</NButton>
        </template>
        <NDataTable
          size="small"
          :max-height="320"
          :loading="loading"
          :columns="topColumns"
          :data="topItems"
          :row-key="(row) => row.ts_code"
          :row-props="stockRowProps"
          :scroll-x="680"
        />
      </NCard>

      <NCard size="small" title="逐源健康矩阵（wave_source_status）">
        <template #header-extra>
          <NButton size="tiny" type="primary" @click="router.push('/operations/daily')">
            一键补日
          </NButton>
        </template>
        <div v-if="store.waves.length" class="wave-pills">
          <NTag
            v-for="w in store.waves"
            :key="w.wave_code"
            size="tiny"
            round
            :type="w.status === 'READY' ? 'success' : 'warning'"
          >
            {{ w.wave_code }} · {{ w.status }}
          </NTag>
        </div>
        <NDataTable
          size="small"
          :max-height="280"
          :columns="sourceColumns"
          :data="store.sources"
          :row-key="(row) => `${row.wave_code}-${row.source_name}`"
          :scroll-x="420"
        />
      </NCard>
    </div>
  </div>
</template>

<style scoped>
.ov-bento {
  display: flex;
  flex-direction: column;
  gap: 10px;
  flex: 1;
  min-height: 0;
  overflow: auto;
  padding-bottom: 10px;
}
.kpi-sub {
  font-size: 11.5px;
  color: var(--text-muted);
}
.ov-cols {
  display: grid;
  grid-template-columns: 1.4fr 1fr;
  gap: 10px;
  flex: 1;
  min-height: 280px;
}
.wave-pills {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  margin-bottom: 10px;
}
</style>
