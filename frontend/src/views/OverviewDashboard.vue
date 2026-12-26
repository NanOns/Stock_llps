<script setup>
import { NButton, NCard, NDataTable, NGi, NGrid, NStatistic, NTabPane, NTabs, NTag } from "naive-ui";
import { computed, h, onBeforeUnmount, onMounted, ref, watch } from "vue";
import { useRouter } from "vue-router";
import { apiGet, apiPost } from "../api/client.js";
import EChartPanel from "../components/EChartPanel.vue";
import ThermometerCard from "../components/ThermometerCard.vue";
import { useTerminalStore } from "../stores/terminal.js";
import { fmtNum, fmtPct as _fmtPct } from "../utils/format.js";

const fmtPct = (v) => _fmtPct(v, 2, true);

const store = useTerminalStore();
const router = useRouter();

const topItems = ref([]);
const totalStocks = ref(0);
const loading = ref(false);
const stockSignals = ref([]);
const sectorSignals = ref([]);
const watchAlerts = ref([]);
const limitUpSummary = ref(null);
const overviewCounts = ref({});
const thermometer = ref(null);
const instTop10 = ref([]);
const highGrowthList = ref([]);
const overviewLoading = ref(false);
let topCtrl = null;
let overviewCtrl = null;

const isDayGreen = computed(() =>
  ["ALL_READY", "SENTIMENT_READY", "CORE_READY", "READY"].includes(store.dayStatus),
);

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
    width: 78,
    align: "right",
    render: (row) => h("span", { class: "num" }, fmtNum(row.raw_close)),
  },
  {
    title: "涨跌幅",
    key: "pct_chg",
    width: 86,
    align: "right",
    render: (row) =>
      h(
        "span",
        { class: ["num", row.pct_chg > 0 ? "c-up" : row.pct_chg < 0 ? "c-down" : "c-flat"] },
        fmtPct(row.pct_chg),
      ),
  },
  {
    title: "综合 / 基础分",
    key: "score",
    width: 112,
    align: "right",
    render: (row) =>
      h(
        "span",
        { class: "num" },
        `${fmtNum(row.composite_score, 1)} / ${fmtNum(row.score_price_base, 1)}`,
      ),
  },
  {
    title: "RPS20",
    key: "rps20",
    width: 70,
    align: "right",
    render: (row) => h("span", { class: "num" }, fmtNum(row.rps20, 1)),
  },
  {
    title: "分层",
    key: "score_tier",
    width: 96,
    render: (row) =>
      h(
        NTag,
        {
          size: "tiny",
          round: true,
          type:
            row.score_tier === "FULL_4D"
              ? "success"
              : row.score_tier === "BASE_ONLY"
                ? "info"
                : "default",
        },
        () => row.score_tier || "UNSCORED",
      ),
  },
];

const sourceColumns = [
  { title: "波段", key: "wave_code", width: 92 },
  { title: "数据源", key: "source_name", width: 130 },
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
        ranking_mode: "ALL",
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
    totalStocks.value = Number(res?.total_count ?? res?.total ?? topItems.value.length);
  } catch (err) {
    if (err?.name === "AbortError" || topCtrl !== ctrl) return;
    topItems.value = [];
  } finally {
    if (topCtrl === ctrl) loading.value = false;
  }
}

const stockSignalColumns = [
  {
    title: "标的",
    key: "ts_code",
    width: 145,
    render: (row) =>
      h("div", [
        h("b", null, row.name || row.ts_code),
        h("span", { class: "mono c-muted", style: { marginLeft: "6px", fontSize: "11px" } }, row.ts_code),
      ]),
  },
  {
    title: "命中理由 (hit_reasons)",
    key: "hit_reasons",
    width: 240,
    render: (row) => {
      const tags = (row.hit_reasons || []).map((rsn) =>
        h(
          NTag,
          {
            size: "tiny",
            round: true,
            type: rsn.startsWith("WATCH_")
              ? "error"
              : rsn === "COMPOSITE_TOP"
                ? "success"
                : "info",
          },
          () => rsn,
        ),
      );
      if (row.fundamental_risk_evaluated === false) {
        tags.push(
          h(
            NTag,
            {
              size: "tiny",
              round: true,
              type: "warning",
              title: "W4 基本面排雷尚未就绪或未评估，当前为降级放行标的",
            },
            () => "基本面排雷未评估",
          ),
        );
      }
      return h(
        "div",
        { style: { display: "flex", flexWrap: "wrap", gap: "4px" } },
        tags,
      );
    },
  },
  {
    title: "主榜 / 基础分",
    key: "score",
    width: 112,
    align: "right",
    render: (row) =>
      h(
        "span",
        { class: "num" },
        `${fmtNum(row.composite_score, 1)} / ${fmtNum(row.score_price_base, 1)}`,
      ),
  },
  {
    title: "未知灯",
    key: "unknown_risk_count",
    width: 68,
    align: "right",
    render: (row) => h("span", { class: "num" }, row.unknown_risk_count ?? "—"),
  },
  {
    title: "L2 RRG",
    key: "sw_l2_rrg_quadrant",
    width: 96,
    render: (row) => row.sw_l2_rrg_quadrant || "—",
  },
  {
    title: "RPS20",
    key: "rps20",
    width: 68,
    align: "right",
    render: (row) => h("span", { class: "num" }, fmtNum(row.rps20, 1)),
  },
];

const sectorSignalColumns = [
  {
    title: "申万 L2 行业",
    key: "sector_name",
    width: 145,
    render: (row) =>
      h("div", [
        h("b", null, row.sector_name || row.sector_code),
        h("span", { class: "mono c-muted", style: { marginLeft: "6px", fontSize: "11px" } }, row.sector_code),
      ]),
  },
  {
    title: "信号理由",
    key: "hit_reasons",
    width: 210,
    render: (row) =>
      h(
        "div",
        { style: { display: "flex", flexWrap: "wrap", gap: "4px" } },
        (row.hit_reasons || []).map((r) =>
          h(
            NTag,
            {
              size: "tiny",
              round: true,
              type: r.startsWith("RRG_TURN:") ? "success" : r === "COMMONALITY_SURGE" ? "warning" : "info",
            },
            () => r,
          ),
        ),
      ),
  },
  {
    title: "RRG 象限(前→今)",
    key: "rrg",
    width: 150,
    render: (row) => `${row.rrg_prev_quadrant || "—"} → ${row.rrg_quadrant || "—"}`,
  },
  {
    title: "主线分(全/价)",
    key: "str",
    width: 112,
    align: "right",
    render: (row) =>
      h("span", { class: "num" }, `${fmtNum(row.sector_strength_score, 1)} / ${fmtNum(row.sector_price_strength, 1)}`),
  },
  {
    title: "涨停/共性倍",
    key: "comm",
    width: 100,
    align: "right",
    render: (row) => h("span", { class: "num" }, `${row.limit_up_count ?? 0} / ${fmtNum(row.commonality_lift, 2)}x`),
  },
];

const watchAlertColumns = [
  {
    title: "标的",
    key: "ts_code",
    width: 145,
    render: (row) =>
      h("div", [
        h("b", null, row.name || row.ts_code),
        h("span", { class: "mono c-muted", style: { marginLeft: "6px", fontSize: "11px" } }, row.ts_code),
      ]),
  },
  {
    title: "信号状态",
    key: "track_signal_status",
    width: 130,
    render: (row) =>
      h(
        NTag,
        { size: "tiny", round: true, type: row.track_signal_status === "STOP_TRIGGERED" ? "error" : "warning" },
        () => row.track_signal_status,
      ),
  },
  { title: "轨道", key: "strategy_track", width: 110 },
  { title: "入池日", key: "entry_date", width: 96 },
  {
    title: "累计收益 / 当前回撤",
    key: "ret",
    width: 140,
    align: "right",
    render: (row) =>
      h("span", { class: "num" }, `${fmtPct(row.cum_return_hfq)} / ${fmtPct(row.current_drawdown_hfq)}`),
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
    stockSignals.value = [];
    sectorSignals.value = [];
    watchAlerts.value = [];
    limitUpSummary.value = null;
    overviewCounts.value = {};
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
    limitUpSummary.value = res?.limit_up_summary || null;
    overviewCounts.value = res?.counts || {};
    instTop10.value = Array.isArray(res?.inst_net_buy_top10) ? res.inst_net_buy_top10 : [];
    highGrowthList.value = Array.isArray(res?.high_growth_turnaround)
      ? res.high_growth_turnaround
      : [];
    stockSignals.value = Array.isArray(res?.stock_signals) ? res.stock_signals : [];
    sectorSignals.value = Array.isArray(res?.sector_signals) ? res.sector_signals : [];
    watchAlerts.value = Array.isArray(res?.watch_pool_alerts) ? res.watch_pool_alerts : [];
  } catch (err) {
    if (err?.name === "AbortError" || overviewCtrl !== ctrl) return;
    thermometer.value = null;
    limitUpSummary.value = null;
    overviewCounts.value = {};
    instTop10.value = [];
    highGrowthList.value = [];
    stockSignals.value = [];
    sectorSignals.value = [];
    watchAlerts.value = [];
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
    <NCard size="small" class="quick-nav-strip">
      <div class="quick-nav-row">
        <div class="quick-nav-title">
          <b>Stock A Pro V2 盘后研究驾驶舱</b>
          <NTag size="tiny" round type="info">
            {{ store.dayStatus === "ALL_READY" ? "W3 全维主榜就绪" : "纯 W1 / 分波就绪中" }}
          </NTag>
        </div>
        <div class="quick-nav-actions">
          <NButton size="tiny" secondary @click="router.push('/stocks')">行情与选股</NButton>
          <NButton size="tiny" secondary @click="router.push('/sectors')">RRG 行业轮动</NButton>
          <NButton size="tiny" secondary @click="router.push('/limit-up')">涨停共性复盘</NButton>
          <NButton size="tiny" secondary @click="router.push('/focus')">持续观察池</NButton>
          <NButton size="tiny" type="primary" secondary @click="router.push('/factors')">因子与回测</NButton>
          <NButton size="tiny" quaternary @click="router.push('/operations/diagnostics')">诊断与资产备份</NButton>
        </div>
      </div>
    </NCard>

    <NGrid :cols="4" :x-gap="10" :y-gap="10">
      <NGi>
        <NCard size="small">
          <NStatistic label="研究交易日" :value="store.tradeDate || '空湖'" />
          <NTag
            size="tiny"
            round
            :type="
              isDayGreen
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
          <NStatistic
            label="当日涨停速览"
            :value="limitUpSummary ? `${limitUpSummary.limit_up_total} 家` : '—'"
          />
          <span class="kpi-sub num">
            剔ST {{ limitUpSummary?.limit_up_ex_st ?? 0 }} · 炸板 {{ limitUpSummary?.broken_limit_up_total ?? 0 }} · 最高
            {{
              limitUpSummary?.max_streak_days != null
                ? `${limitUpSummary.max_streak_is_lower_bound ? "≥" : ""}${limitUpSummary.max_streak_days}板`
                : "—"
            }}
          </span>
        </NCard>
      </NGi>
      <NGi>
        <NCard size="small">
          <NStatistic label="当日全池覆盖" :value="totalStocks" />
          <span class="kpi-sub mono">
            seq {{ store.snapshotSeq }} · {{ store.schemaContractVersion || "—" }}
          </span>
        </NCard>
      </NGi>
      <NGi>
        <NCard size="small">
          <NStatistic label="单源缺口告警" :value="store.missingSourceCount" />
          <span class="kpi-sub">
            {{ store.missingSourceCount > 0 ? "可一键定向补缺" : "核心波段来源齐全" }}
          </span>
        </NCard>
      </NGi>
    </NGrid>

    <ThermometerCard :thermometer="thermometer" />

    <NCard v-if="topItems.length" size="small" title="当日 Top 15 截面 RPS20 动量分布（点击柱子直达 K 线）">
      <EChartPanel :option="rpsChartOption" height="175px" @chart-click="onBarClick" />
    </NCard>

    <NCard size="small" title="盘后 V3.2 研究驾驶舱（去重聚合 · 总数透明）">
      <NTabs type="line" size="small" animated>
        <NTabPane
          name="stock_signals"
          :tab="`综合强榜/突破/预警 (${stockSignals.length}/${overviewCounts.stock_signals_total_count ?? stockSignals.length})`"
        >
          <NDataTable
            size="small"
            :max-height="260"
            :loading="overviewLoading"
            :columns="stockSignalColumns"
            :data="stockSignals"
            :row-key="(row) => row.ts_code"
            :row-props="stockRowProps"
            :scroll-x="740"
          />
        </NTabPane>
        <NTabPane
          name="sector_signals"
          :tab="`L2 RRG 切换与主线 (${sectorSignals.length}/${overviewCounts.sector_signals_total_count ?? sectorSignals.length})`"
        >
          <NDataTable
            size="small"
            :max-height="260"
            :loading="overviewLoading"
            :columns="sectorSignalColumns"
            :data="sectorSignals"
            :row-key="(row) => `${row.sector_level}-${row.sector_code}`"
            :row-props="(row) => ({ style: { cursor: 'pointer' }, onClick: () => router.push({ path: '/sectors', query: { level: row.sector_level || 'L2', code: row.sector_code } }) })"
            :scroll-x="720"
          />
        </NTabPane>
        <NTabPane name="watch_alerts" :tab="`观察池预警 (${watchAlerts.length})`">
          <NDataTable
            size="small"
            :max-height="260"
            :loading="overviewLoading"
            :columns="watchAlertColumns"
            :data="watchAlerts"
            :row-key="(row) => row.watch_id"
            :row-props="stockRowProps"
            :scroll-x="620"
          />
        </NTabPane>
        <NTabPane
          name="inst_top10"
          :tab="`机构净买 Top 10 (${instTop10.length}/${overviewCounts.inst_net_buy_total_count ?? instTop10.length})`"
        >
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
        <NTabPane
          name="high_growth"
          :tab="`业绩高增长/扭亏 (${highGrowthList.length}/${overviewCounts.high_growth_total_count ?? highGrowthList.length})`"
        >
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
.quick-nav-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 8px;
}
.quick-nav-title {
  display: flex;
  align-items: center;
  gap: 8px;
  font-size: 13.5px;
}
.quick-nav-actions {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}
</style>
