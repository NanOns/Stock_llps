<script setup>
import { NButton, NCard, NDataTable, NGi, NGrid, NStatistic, NTabPane, NTabs, NTag } from "naive-ui";
import { computed, h, onBeforeUnmount, onMounted, ref, watch } from "vue";
import { useRouter } from "vue-router";
import { apiGet, apiPost } from "../api/client.js";
import EChartPanel from "../components/EChartPanel.vue";
import { useTerminalStore } from "../stores/terminal.js";

const store = useTerminalStore();
const router = useRouter();

const topItems = ref([]);
const totalStocks = ref(0);
const loading = ref(false);
const radarStocks = ref([]);
const radarSectors = ref([]);
const nearMissTop = ref([]);
const thermometer = ref(null);
const instTop10 = ref([]);
const highGrowthList = ref([]);
const overviewLoading = ref(false);
let topCtrl = null;
let overviewCtrl = null;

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
          value: it.rps20 != null ? Number(Number(it.rps20).toFixed(1)) : null,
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

const radarStockColumns = [
  {
    title: "标的",
    key: "ts_code",
    width: 140,
    render: (row) =>
      h("div", [
        h("b", null, row.name || row.ts_code),
        h("span", { class: "mono c-muted", style: { marginLeft: "6px", fontSize: "11px" } }, row.ts_code),
      ]),
  },
  {
    title: "变化事件",
    key: "event_type",
    width: 120,
    render: (row) =>
      h(
        NTag,
        {
          size: "tiny",
          round: true,
          type:
            row.event_type === "INVALIDATED" || row.event_type === "EXPIRED" || row.event_type === "RISK_WORSENED"
              ? "error"
              : row.event_type === "UPGRADED" || row.event_type === "FIRST_ENROLLED"
                ? "success"
                : "info",
        },
        () => row.event_type || "—",
      ),
  },
  { title: "场景", key: "scenario", width: 126, render: (row) => row.scenario || "—" },
  {
    title: "Priority",
    key: "priority_rank",
    width: 72,
    align: "right",
    render: (row) => h("span", { class: "num" }, row.priority_rank != null ? `#${row.priority_rank}` : "—"),
  },
  { title: "风险", key: "risk_level", width: 84, render: (row) => row.risk_level || "—" },
  { title: "为何上榜", key: "why_now", ellipsis: { tooltip: true }, render: (row) => row.why_now || "—" },
];

const nearMissColumns = [
  {
    title: "标的",
    key: "ts_code",
    width: 140,
    render: (row) =>
      h("div", [
        h("b", null, row.name || row.ts_code),
        h("span", { class: "mono c-muted", style: { marginLeft: "6px", fontSize: "11px" } }, row.ts_code),
      ]),
  },
  { title: "场景", key: "scenario", width: 132, render: (row) => row.scenario || "—" },
  { title: "差一项谓词", key: "failed_predicate_id", width: 138, render: (row) => row.failed_predicate_id || "—" },
  {
    title: "实际 / 阈值",
    key: "val",
    width: 124,
    align: "right",
    render: (row) => h("span", { class: "num" }, `${fmtNum(row.actual_value, 2)} / ${fmtNum(row.threshold_value, 2)}`),
  },
  {
    title: "归一化距离",
    key: "normalized_distance",
    width: 92,
    align: "right",
    render: (row) => h("span", { class: "num" }, fmtNum(row.normalized_distance, 3)),
  },
];

const instTop10Columns = [
  {
    title: "证券",
    key: "ts_code",
    width: 150,
    render: (row) =>
      h("div", [
        h("b", null, row.name || row.ts_code),
        h("span", { class: "mono c-muted", style: { marginLeft: "6px", fontSize: "11px" } }, row.ts_code),
      ]),
  },
  {
    title: "1D 机构净买入",
    key: "inst_net_buy_1d",
    width: 130,
    align: "right",
    render: (row) =>
      row.inst_net_buy_1d == null
        ? h("span", { class: "num c-muted" }, "—")
        : h("span", { class: "num c-up" }, `${fmtNum(row.inst_net_buy_1d / 1e4, 2)} 万`),
  },
  {
    title: "买入 / 卖出(万)",
    key: "bs",
    width: 160,
    align: "right",
    render: (row) =>
      h(
        "span",
        { class: "num" },
        `${row.inst_buy_1d == null ? "—" : fmtNum(row.inst_buy_1d / 1e4, 1)} / ${row.inst_sell_1d == null ? "—" : fmtNum(row.inst_sell_1d / 1e4, 1)}`,
      ),
  },
  { title: "席位数", key: "dedup_seat_count", width: 76, align: "right" },
];

const highGrowthColumns = [
  {
    title: "证券",
    key: "ts_code",
    width: 150,
    render: (row) =>
      h("div", [
        h("b", null, row.name || row.ts_code),
        h("span", { class: "mono c-muted", style: { marginLeft: "6px", fontSize: "11px" } }, row.ts_code),
      ]),
  },
  {
    title: "来源",
    key: "source_kind",
    width: 90,
    render: (row) =>
      h(
        NTag,
        { size: "tiny", type: row.source_kind === "EXPRESS" ? "success" : "info" },
        () => (row.source_kind === "EXPRESS" ? "快报" : "预告"),
      ),
  },
  { title: "报告期", key: "end_date", width: 100 },
  {
    title: "重算增速 / 扭亏",
    key: "recomputed_yoy",
    width: 130,
    align: "right",
    render: (row) =>
      row.is_turnaround
        ? h(NTag, { size: "tiny", type: "warning" }, () => "扭亏")
        : h("span", { class: "num c-up" }, fmtPct(row.recomputed_yoy)),
  },
  { title: "类型", key: "forecast_type", width: 100 },
];

async function loadOverview() {
  if (!store.initialized || !store.tradeDate) {
    radarStocks.value = [];
    radarSectors.value = [];
    nearMissTop.value = [];
    thermometer.value = null;
    instTop10.value = [];
    highGrowthList.value = [];
    return;
  }
  if (overviewCtrl) overviewCtrl.abort();
  const ctrl = new AbortController();
  overviewCtrl = ctrl;
  overviewLoading.value = true;
  try {
    const res = await apiGet(
      "/api/v2/market/overview",
      { trade_date: store.tradeDate },
      { signal: ctrl.signal },
    );
    if (overviewCtrl !== ctrl) return;
    store.reconcileSnapshotSeq(res?.snapshot_seq);
    thermometer.value = res?.thermometer || null;
    instTop10.value = Array.isArray(res?.inst_net_buy_top10) ? res.inst_net_buy_top10 : [];
    highGrowthList.value = Array.isArray(res?.high_growth_turnaround)
      ? res.high_growth_turnaround
      : [];
    radarStocks.value = Array.isArray(res?.radar_stocks) ? res.radar_stocks : [];
    radarSectors.value = Array.isArray(res?.radar_sectors) ? res.radar_sectors : [];
    nearMissTop.value = Array.isArray(res?.near_miss_top) ? res.near_miss_top : [];
  } catch (err) {
    if (err?.name === "AbortError" || overviewCtrl !== ctrl) return;
    thermometer.value = null;
    instTop10.value = [];
    highGrowthList.value = [];
    radarStocks.value = [];
    radarSectors.value = [];
    nearMissTop.value = [];
  } finally {
    if (overviewCtrl === ctrl) overviewLoading.value = false;
  }
}

watch(
  () => [store.initialized, store.tradeDate, store.snapshotVersion],
  () => {
    loadTop();
    loadOverview();
  },
);
onMounted(() => {
  loadTop();
  loadOverview();
});
onBeforeUnmount(() => {
  topCtrl?.abort();
  overviewCtrl?.abort();
});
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

    <NCard v-if="thermometer" size="small" title="双轨市场温度计与四轴环境（沪深三板 · 6 维冻结禁重权）">
      <template #header-extra>
        <NTag size="tiny" round type="info">{{ thermometer.regime_period }}</NTag>
        <NTag
          size="tiny"
          round
          style="margin-left: 6px"
          :type="
            thermometer.market_env_label === 'DEFENSIVE'
              ? 'error'
              : thermometer.market_env_label === 'EXPANSIVE'
                ? 'success'
                : 'warning'
          "
        >
          环境 {{ thermometer.market_env_label || "UNKNOWN" }}
        </NTag>
      </template>
      <NGrid :cols="4" :x-gap="10" :y-gap="8">
        <NGi>
          <NStatistic
            label="盘后基础温度计 (EOD)"
            :value="thermometer.thermometer_eod != null ? fmtNum(thermometer.thermometer_eod, 1) : 'UNKNOWN'"
          />
          <span class="kpi-sub">覆盖 {{ thermometer.eod_dim_coverage }}</span>
        </NGi>
        <NGi>
          <NStatistic
            label="完全温度计 (FULL·含两融)"
            :value="thermometer.thermometer_full != null ? fmtNum(thermometer.thermometer_full, 1) : 'UNKNOWN'"
          />
          <span class="kpi-sub">覆盖 {{ thermometer.full_dim_coverage }}</span>
        </NGi>
        <NGi>
          <NStatistic
            label="MKT-02 宽度 3 日变化"
            :value="fmtPct(thermometer.mkt02_breadth_delta3)"
          />
          <span class="kpi-sub">
            趋势 {{ thermometer.axes?.trend || "UNKNOWN" }} · 参与 {{ thermometer.axes?.participation || "UNKNOWN" }} · 压力 {{ thermometer.axes?.pressure || "UNKNOWN" }}
          </span>
        </NGi>
        <NGi>
          <div style="font-size: 12px; color: var(--text-sub); margin-bottom: 4px">昨日变化解释</div>
          <div style="font-size: 12.5px; line-height: 1.45">{{ thermometer.change_summary || "—" }}</div>
        </NGi>
      </NGrid>
      <div class="wave-pills" style="margin-top: 8px">
        <NTag size="tiny" round>趋势&剪刀差 {{ fmtNum(thermometer.dimensions?.trend_scissor?.pct250, 1) }}</NTag>
        <NTag size="tiny" round>三板20日均额 {{ fmtNum(thermometer.dimensions?.amount_ma20?.pct250, 1) }}</NTag>
        <NTag size="tiny" round>涨跌家数比 {{ fmtNum(thermometer.dimensions?.advance_ratio?.pct250, 1) }}</NTag>
        <NTag size="tiny" round>封板与高度 {{ fmtNum(thermometer.dimensions?.limit_heat?.pct250, 1) }}</NTag>
        <NTag size="tiny" round>
          北向净流入 {{ thermometer.hsgt_status === "POLICY_DISCONTINUED" ? "已停披" : fmtNum(thermometer.dimensions?.hsgt_net?.pct250, 1) }}
        </NTag>
        <NTag size="tiny" round>两融Δrzye {{ fmtNum(thermometer.dimensions?.margin_delta?.pct250, 1) }}</NTag>
      </div>
    </NCard>

    <NCard v-if="topItems.length" size="small" title="当日 Top 15 截面 RPS20 动量分布（点击柱子直达 K 线）">
      <EChartPanel :option="rpsChartOption" height="175px" @chart-click="onBarClick" />
    </NCard>

    <NCard size="small" title="盘后研究雷达与近阈值候选（/api/v2/market/overview）">
      <NTabs type="line" size="small" animated>
        <NTabPane name="radar_stocks" :tab="`个股变化雷达 (${radarStocks.length}/30)`">
          <NDataTable
            size="small"
            :max-height="260"
            :loading="overviewLoading"
            :columns="radarStockColumns"
            :data="radarStocks"
            :row-key="(row) => `${row.ts_code}-${row.event_type}`"
            :row-props="stockRowProps"
            :scroll-x="720"
          />
        </NTabPane>
        <NTabPane name="near_miss" :tab="`Near-Miss 差一步 (${nearMissTop.length})`">
          <NDataTable
            size="small"
            :max-height="260"
            :loading="overviewLoading"
            :columns="nearMissColumns"
            :data="nearMissTop"
            :row-key="(row) => `${row.ts_code}-${row.scenario}-${row.failed_predicate_id}`"
            :row-props="stockRowProps"
            :scroll-x="640"
          />
        </NTabPane>
        <NTabPane name="inst_top10" :tab="`机构净买 Top 10 (${instTop10.length})`">
          <NDataTable
            size="small"
            :max-height="260"
            :loading="overviewLoading"
            :columns="instTop10Columns"
            :data="instTop10"
            :row-key="(row) => row.ts_code"
            :row-props="stockRowProps"
            :scroll-x="540"
          />
        </NTabPane>
        <NTabPane name="high_growth" :tab="`业绩高增长/扭亏 (${highGrowthList.length})`">
          <NDataTable
            size="small"
            :max-height="260"
            :loading="overviewLoading"
            :columns="highGrowthColumns"
            :data="highGrowthList"
            :row-key="(row) => `${row.ts_code}-${row.end_date}-${row.source_kind}`"
            :row-props="stockRowProps"
            :scroll-x="580"
          />
        </NTabPane>
        <NTabPane name="radar_sectors" :tab="`板块轮动雷达 (${radarSectors.length}/15)`">
          <div v-if="radarSectors.length" class="wave-pills">
            <NTag
              v-for="s in radarSectors"
              :key="s.sector_code"
              size="small"
              round
              type="info"
              style="cursor: pointer"
              @click="router.push('/sectors')"
            >
              {{ s.sector_name || s.sector_code }} · {{ s.rotation_state || s.qual_tier || "—" }}
            </NTag>
          </div>
          <div v-else class="kpi-sub">当日暂无活跃板块轮动雷达事件</div>
        </NTabPane>
      </NTabs>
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
