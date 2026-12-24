<script setup>
import { NAlert, NCard, NDataTable, NEmpty, NRadioButton, NRadioGroup, NTag } from "naive-ui";
import { computed, h, onBeforeUnmount, ref, watch } from "vue";
import { useRouter } from "vue-router";
import { apiGet } from "../api/client.js";
import EChartPanel from "../components/EChartPanel.vue";
import { useTerminalStore } from "../stores/terminal.js";
import { fmtNum as _fmtNum, fmtPct as _fmtPct } from "../utils/format.js";

const fmtNum = (v, digits = 1) => _fmtNum(v, digits);
const fmtPct = (v) => _fmtPct(v, 1);

const store = useTerminalStore();
const router = useRouter();

const level = ref("L2");
const loading = ref(false);
const errorMsg = ref("");
const sectors = ref([]);
const selectedSector = ref(null);
const frozenBasket = ref([]);
const basketLoading = ref(false);

let boardCtrl = null;
let basketCtrl = null;

const chartOption = computed(() => {
  const top = [...sectors.value]
    .filter((s) => s.rs20_pct !== null && s.rs20_pct !== undefined)
    .sort((a, b) => Number(b.rs20_pct || 0) - Number(a.rs20_pct || 0))
    .slice(0, 15);
  return {
    backgroundColor: "transparent",
    tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
    legend: { top: 0, textStyle: { fontSize: 11 } },
    grid: { left: 40, right: 42, top: 32, bottom: 52 },
    xAxis: {
      type: "category",
      data: top.map((s) => s.sector_name),
      axisLabel: { rotate: 28, fontSize: 11 },
    },
    yAxis: [
      { type: "value", name: "RS20%", min: 0, max: 100, splitLine: { lineStyle: { opacity: 0.14 } } },
      { type: "value", name: "共性倍", splitLine: { show: false } },
    ],
    series: [
      {
        name: "RS20%",
        type: "bar",
        barMaxWidth: 20,
        data: top.map((s) => ({
          value: s.rs20_pct != null ? Number(Number(s.rs20_pct).toFixed(1)) : null,
          sectorCode: s.sector_code,
          itemStyle: {
            borderRadius: [4, 4, 0, 0],
            color:
              selectedSector.value?.sector_code === s.sector_code
                ? "#fbbf24"
                : "#6366f1",
          },
        })),
      },
      {
        name: "涨停共性倍",
        type: "line",
        yAxisIndex: 1,
        smooth: true,
        symbolSize: 6,
        lineStyle: { color: "#06b6d4", width: 2 },
        itemStyle: { color: "#06b6d4" },
        data: top.map((s) =>
          s.commonality_lift != null ? Number(Number(s.commonality_lift).toFixed(2)) : null,
        ),
      },
    ],
  };
});

function onChartClick(params) {
  const code = params?.data?.sectorCode;
  if (!code) return;
  const target = sectors.value.find((s) => s.sector_code === code);
  if (target) openSectorDetail(target);
}

const sectorColumns = [
  {
    title: "行业",
    key: "sector_name",
    width: 140,
    fixed: "left",
    render: (row) =>
      h("div", [
        h("div", { style: { fontWeight: 600 } }, row.sector_name),
        h("div", { class: "mono", style: { fontSize: "11px", opacity: 0.65 } }, row.sector_code),
      ]),
  },
  {
    title: "资格",
    key: "qual_tier",
    width: 96,
    render: (row) =>
      h(
        NTag,
        {
          size: "tiny",
          round: true,
          type:
            row.qual_tier === "CONFIRMED"
              ? "success"
              : row.qual_tier === "WARM"
                ? "info"
                : "warning",
        },
        { default: () => row.qual_tier || "UNKNOWN" },
      ),
  },
  { title: "轮动", key: "rotation_state", width: 96 },
  {
    title: "成员/有效",
    key: "member_count",
    width: 88,
    align: "right",
    render: (row) => h("span", { class: "num" }, `${row.member_count}/${row.active_count}`),
  },
  {
    title: "RS5%",
    key: "rs5_pct",
    width: 72,
    align: "right",
    sorter: (a, b) => Number(a.rs5_pct ?? -1) - Number(b.rs5_pct ?? -1),
    render: (row) => h("span", { class: "num" }, fmtNum(row.rs5_pct, 1)),
  },
  {
    title: "RS20%",
    key: "rs20_pct",
    width: 76,
    align: "right",
    sorter: (a, b) => Number(a.rs20_pct ?? -1) - Number(b.rs20_pct ?? -1),
    render: (row) => h("span", { class: "num" }, fmtNum(row.rs20_pct, 1)),
  },
  {
    title: "宽度",
    key: "breadth",
    width: 72,
    align: "right",
    render: (row) => h("span", { class: "num" }, fmtPct(row.breadth)),
  },
  {
    title: "Wilson",
    key: "wilson_lower",
    width: 74,
    align: "right",
    render: (row) => h("span", { class: "num" }, fmtPct(row.wilson_lower)),
  },
  {
    title: "涨停/倍",
    key: "commonality_lift",
    width: 96,
    align: "right",
    render: (row) =>
      h("span", { class: "num" }, `${row.limit_up_count ?? "—"} / ${fmtNum(row.commonality_lift, 2)}x`),
  },
  {
    title: "演化(续/增/离)",
    key: "evolution",
    width: 112,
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
];

const basketColumns = [
  {
    title: "代码/名称",
    key: "ts_code",
    width: 120,
    fixed: "left",
    render: (row) =>
      h("div", [
        h("div", { style: { fontWeight: 600 } }, row.name),
        h("div", { class: "mono", style: { fontSize: "11px", opacity: 0.65 } }, row.ts_code),
      ]),
  },
  { title: "出生日", key: "birth_date", width: 96 },
  {
    title: "来源",
    key: "birth_price_source",
    width: 98,
    render: (row) =>
      h(
        NTag,
        {
          size: "tiny",
          round: true,
          type: row.birth_price_source === "MARKED_ESTIMATE" ? "warning" : "success",
        },
        {
          default: () =>
            row.birth_price_source === "MARKED_ESTIMATE"
              ? `停牌估(${row.suspend_quote_age}d)`
              : "实价",
        },
      ),
  },
  {
    title: "权重",
    key: "weight",
    width: 68,
    align: "right",
    render: (row) => h("span", { class: "num" }, fmtPct(row.weight)),
  },
  {
    title: "b价/p价",
    key: "prices",
    width: 108,
    align: "right",
    render: (row) => h("span", { class: "num" }, `${fmtNum(row.b_price, 2)} / ${fmtNum(row.p_price, 2)}`),
  },
  {
    title: "S0/U0/H0",
    key: "flags",
    width: 82,
    render: (row) =>
      h(
        "span",
        { class: "mono" },
        `${row.in_s0_seed ? "S" : "·"}${row.in_u0_up ? "U" : "·"}${row.in_h0_strong ? "H" : "·"}`,
      ),
  },
  {
    title: "形成/后继",
    key: "ret",
    width: 112,
    align: "right",
    render: (row) =>
      h("span", { class: "num" }, `${fmtPct(row.formation_r)} / ${fmtPct(row.post_r)}`),
  },
];

function sectorRowProps(row) {
  return {
    style: {
      cursor: "pointer",
      background:
        selectedSector.value?.sector_code === row.sector_code
          ? "rgba(99, 102, 241, 0.16)"
          : undefined,
    },
    onClick: () => openSectorDetail(row),
  };
}

function basketRowProps(row) {
  return {
    style: { cursor: "pointer" },
    onClick: () => {
      store.selectedSymbol = row.ts_code;
      router.push({ path: "/stocks", query: { symbol: row.ts_code } });
    },
  };
}

async function fetchBoard() {
  if (!store.initialized || !store.tradeDate) {
    sectors.value = [];
    selectedSector.value = null;
    frozenBasket.value = [];
    return;
  }
  if (boardCtrl) boardCtrl.abort();
  const ctrl = new AbortController();
  boardCtrl = ctrl;
  loading.value = true;
  errorMsg.value = "";
  try {
    const res = await apiGet(
      "/api/v2/sectors/board",
      { trade_date: store.tradeDate, sector_level: level.value },
      { signal: ctrl.signal },
    );
    if (boardCtrl !== ctrl) return;
    store.reconcileSnapshotSeq(res?.snapshot_seq);
    sectors.value = Array.isArray(res?.sectors) ? res.sectors : [];
    if (selectedSector.value) {
      const matched = sectors.value.find(
        (s) => s.sector_code === selectedSector.value.sector_code,
      );
      if (matched) {
        // 切日/切层级后同步刷新右侧冻结篮子，杜绝跨日未来成员与收益残留
        await openSectorDetail(matched);
      } else {
        if (basketCtrl) {
          basketCtrl.abort();
          basketCtrl = null;
        }
        selectedSector.value = null;
        frozenBasket.value = [];
      }
    }
  } catch (err) {
    if (err?.name === "AbortError") return;
    errorMsg.value = err?.message || "加载行业板块数据失败";
  } finally {
    if (boardCtrl === ctrl) loading.value = false;
  }
}

async function openSectorDetail(row) {
  selectedSector.value = row;
  if (!row || !store.tradeDate) {
    frozenBasket.value = [];
    return;
  }
  if (basketCtrl) basketCtrl.abort();
  const ctrl = new AbortController();
  basketCtrl = ctrl;
  basketLoading.value = true;
  try {
    const res = await apiGet(
      "/api/v2/sectors/board",
      {
        trade_date: store.tradeDate,
        sector_level: level.value,
        sector_code: row.sector_code,
      },
      { signal: ctrl.signal },
    );
    if (basketCtrl !== ctrl) return;
    frozenBasket.value = Array.isArray(res?.frozen_basket) ? res.frozen_basket : [];
  } catch (err) {
    if (err?.name === "AbortError") return;
    frozenBasket.value = [];
  } finally {
    if (basketCtrl === ctrl) basketLoading.value = false;
  }
}

watch(
  () => [store.initialized, store.tradeDate, store.snapshotVersion, level.value],
  () => fetchBoard(),
  { immediate: true },
);

onBeforeUnmount(() => {
  if (boardCtrl) boardCtrl.abort();
  if (basketCtrl) basketCtrl.abort();
});
</script>

<template>
  <section class="page-wrap">
    <NCard size="small" class="header-card">
      <div class="header-bar">
        <div class="title-block">
          <h2>申万 PIT 行业板块与 R03 轮动</h2>
          <span class="sub">
            仅消费申万 PIT 区间（历史物理排除 TDX GN）· 有效门 ≥5 且 ≥80% · Wilson z=1.96
          </span>
        </div>
        <NRadioGroup v-model:value="level" size="small">
          <NRadioButton v-for="lv in ['L1', 'L2', 'L3']" :key="lv" :value="lv">
            申万 {{ lv }}
          </NRadioButton>
        </NRadioGroup>
      </div>
    </NCard>

    <NAlert v-if="errorMsg" type="warning" :title="errorMsg" />
    <NCard v-else-if="!store.initialized" size="small">
      <NEmpty description="数据湖尚未初始化，请先前往左侧「初始化数据湖」完成采集与计算。" />
    </NCard>

    <template v-else>
      <NCard v-if="sectors.length" size="small" title="Top 15 行业 RS20 强度与涨停共性倍数（点击柱子联动右侧篮子）">
        <EChartPanel :option="chartOption" height="190px" @chart-click="onChartClick" />
      </NCard>

      <div class="split-grid">
        <NCard size="small" class="table-pane" :title="`${level} 行业强度与涨停共性（共 ${sectors.length} 个）`">
          <NDataTable
            size="small"
            virtual-scroll
            :max-height="360"
            :loading="loading"
            :columns="sectorColumns"
            :data="sectors"
            :row-key="(row) => row.sector_code"
            :row-props="sectorRowProps"
            :scroll-x="920"
          />
        </NCard>

        <NCard
          size="small"
          class="detail-pane"
          :title="
            selectedSector
              ? `${selectedSector.sector_name} (${selectedSector.sector_code}) 冻结篮子与冲突审计`
              : '点击左侧行业或上方柱子查看冻结篮子成员'
          "
        >
          <div v-if="selectedSector" class="detail-meta">
            <span>重叠冲突股数：<b>{{ selectedSector.overlap_conflict_count }}</b></span>
            <span>停牌估值出生：<b>{{ selectedSector.has_suspended_birth_member ? "是" : "否" }}</b></span>
            <span>
              成员迁移(入/出)：<b>{{ selectedSector.evolution_migrated_in ?? "—" }}/{{ selectedSector.evolution_migrated_out ?? "—" }}</b>
            </span>
          </div>
          <NEmpty
            v-if="selectedSector && !basketLoading && !frozenBasket.length"
            :description="`当前该行业无活跃 R03 冻结篮子（轮动状态：${selectedSector.rotation_state}）`"
          />
          <NDataTable
            v-else-if="selectedSector || basketLoading"
            size="small"
            virtual-scroll
            :max-height="320"
            :loading="basketLoading"
            :columns="basketColumns"
            :data="frozenBasket"
            :row-key="(row) => row.ts_code"
            :row-props="basketRowProps"
            :scroll-x="690"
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
}
.title-block h2 {
  margin: 0;
  font-size: 16px;
}
.sub {
  font-size: 12px;
  color: var(--text-secondary);
}
.split-grid {
  display: grid;
  grid-template-columns: 1.35fr 1fr;
  gap: 10px;
  flex: 1;
  min-height: 360px;
}
.detail-meta {
  display: flex;
  flex-wrap: wrap;
  gap: 14px;
  font-size: 12px;
  color: var(--text-secondary);
  margin-bottom: 10px;
}
</style>
