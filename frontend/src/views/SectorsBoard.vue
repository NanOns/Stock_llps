<script setup>
import { NAlert, NCard, NDataTable, NEmpty, NRadioButton, NRadioGroup, NTag } from "naive-ui";
import { computed, h, onBeforeUnmount, ref, watch } from "vue";
import { useRouter } from "vue-router";
import { apiGet } from "../api/client.js";
import EChartPanel from "../components/EChartPanel.vue";
import { useTerminalStore } from "../stores/terminal.js";
import { colorClass, fmtNum as _fmtNum, fmtPct as _fmtPct } from "../utils/format.js";

const fmtNum = (v, digits = 1) => _fmtNum(v, digits);
const fmtPct = (v, signed = false) => _fmtPct(v, 1, signed);

const store = useTerminalStore();
const router = useRouter();

const level = ref("L2");
const loading = ref(false);
const errorMsg = ref("");
const sectors = ref([]);
const selectedSector = ref(null);
const members = ref([]);
const rrgTrail = ref([]);
const detailLoading = ref(false);

let boardCtrl = null;
let detailCtrl = null;

function quadTagType(q) {
  if (q === "LEADING") return "success";
  if (q === "IMPROVING") return "info";
  if (q === "WEAKENING") return "warning";
  if (q === "LAGGING") return "error";
  return "default";
}

const chartOption = computed(() => {
  const ex = store.excludeSt;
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
        name: ex ? "涨停共性倍(剔ST)" : "涨停共性倍",
        type: "line",
        yAxisIndex: 1,
        smooth: true,
        symbolSize: 6,
        lineStyle: { color: "#06b6d4", width: 2 },
        itemStyle: { color: "#06b6d4" },
        data: top.map((s) => {
          const val = ex ? s.commonality_lift_ex_st : s.commonality_lift;
          return val != null ? Number(Number(val).toFixed(2)) : null;
        }),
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

const sectorColumns = computed(() => {
  const ex = store.excludeSt;
  const isL3 = level.value === "L3";
  return [
    {
      title: "行业",
      key: "sector_name",
      width: 136,
      fixed: "left",
      render: (row) =>
        h("div", [
          h("div", { style: { fontWeight: 600 } }, row.sector_name),
          h("div", { class: "mono", style: { fontSize: "11px", opacity: 0.65 } }, row.sector_code),
        ]),
    },
    {
      title: "RRG 象限",
      key: "rrg_quadrant",
      width: 112,
      render: (row) =>
        isL3
          ? h("span", { class: "c-muted" }, "—")
          : h(
              NTag,
              { size: "tiny", round: true, type: quadTagType(row.rrg_quadrant) },
              {
                default: () =>
                  row.rrg_quadrant
                    ? `${row.rrg_quadrant}${row.rrg_quadrant_streak ? `(${row.rrg_quadrant_streak}d)` : ""}`
                    : "UNKNOWN",
              },
            ),
    },
    {
      title: "主线分(全/价)",
      key: "strength",
      width: 108,
      align: "right",
      render: (row) =>
        h(
          "span",
          { class: "num" },
          isL3
            ? "—"
            : `${fmtNum(row.sector_strength_score, 1)} / ${fmtNum(row.sector_price_strength, 1)}`,
        ),
    },
    {
      title: "五分母(总/活/停/缺/冲)",
      key: "denom",
      width: 140,
      align: "right",
      render: (row) =>
        h(
          "span",
          { class: "num" },
          `${row.member_count}/${row.active_count}/${row.suspended_count ?? "—"}/${row.missing_count ?? "—"}/${row.conflict_count ?? "—"}`,
        ),
    },
    {
      title: "RS20%",
      key: "rs20_pct",
      width: 72,
      align: "right",
      sorter: (a, b) => Number(a.rs20_pct ?? -1) - Number(b.rs20_pct ?? -1),
      render: (row) => h("span", { class: "num" }, fmtNum(row.rs20_pct, 1)),
    },
    {
      title: "宽度/MA20宽",
      key: "breadth",
      width: 104,
      align: "right",
      render: (row) => h("span", { class: "num" }, `${fmtPct(row.breadth)} / ${fmtPct(row.ma20_width)}`),
    },
    {
      title: "资金占比",
      key: "moneyflow_net_ratio",
      width: 82,
      align: "right",
      render: (row) =>
        h("span", { class: ["num", colorClass(row.moneyflow_net_ratio)] }, fmtPct(row.moneyflow_net_ratio, true)),
    },
    {
      title: ex ? "涨停/倍(剔ST)" : "涨停/倍",
      key: "commonality_lift",
      width: 104,
      align: "right",
      render: (row) => {
        const cnt = ex ? row.limit_up_count_ex_st : row.limit_up_count;
        const lift = ex ? row.commonality_lift_ex_st : row.commonality_lift;
        return h("span", { class: "num" }, `${cnt ?? "—"} / ${fmtNum(lift, 2)}x`);
      },
    },
    {
      title: "演化(续/增/离)",
      key: "evolution",
      width: 108,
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
});

const memberColumns = [
  {
    title: "成分股",
    key: "ts_code",
    width: 126,
    fixed: "left",
    render: (row) =>
      h("div", [
        h("div", { style: { fontWeight: 600 } }, row.name),
        h("div", { class: "mono", style: { fontSize: "11px", opacity: 0.65 } }, row.ts_code),
      ]),
  },
  {
    title: "状态",
    key: "bar_state",
    width: 90,
    render: (row) =>
      h("div", { style: { display: "flex", gap: "4px" } }, [
        h(
          NTag,
          { size: "tiny", round: true, type: row.bar_state === "ACTUAL" ? "success" : "warning" },
          () => row.bar_state,
        ),
        row.is_st === true
          ? h(NTag, { size: "tiny", round: true, type: "warning" }, () => "ST")
          : row.is_st === null
            ? h(NTag, { size: "tiny", round: true, type: "default" }, () => "ST?")
            : null,
      ]),
  },
  {
    title: "真价收盘",
    key: "raw_close",
    width: 78,
    align: "right",
    render: (row) => h("span", { class: "num" }, fmtNum(row.raw_close, 2)),
  },
  {
    title: "涨跌幅",
    key: "pct_chg",
    width: 80,
    align: "right",
    render: (row) => h("span", { class: ["num", colorClass(row.pct_chg)] }, fmtPct(row.pct_chg, true)),
  },
  {
    title: "RPS20",
    key: "rps20",
    width: 68,
    align: "right",
    render: (row) => h("span", { class: "num" }, fmtNum(row.rps20, 1)),
  },
  {
    title: "综合 / 基础分",
    key: "score",
    width: 102,
    align: "right",
    render: (row) =>
      h("span", { class: "num" }, `${fmtNum(row.composite_score, 1)} / ${fmtNum(row.score_price_base, 1)}`),
  },
  {
    title: "未知灯",
    key: "unknown_risk_count",
    width: 64,
    align: "right",
    render: (row) => h("span", { class: "num" }, row.unknown_risk_count ?? "—"),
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

function memberRowProps(row) {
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
    members.value = [];
    rrgTrail.value = [];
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
      {
        trade_date: store.tradeDate,
        sector_level: level.value,
        exclude_st: store.excludeSt ? "true" : "false",
      },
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
        await openSectorDetail(matched);
      } else {
        detailCtrl?.abort();
        detailCtrl = null;
        selectedSector.value = null;
        members.value = [];
        rrgTrail.value = [];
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
    members.value = [];
    rrgTrail.value = [];
    return;
  }
  if (detailCtrl) detailCtrl.abort();
  const ctrl = new AbortController();
  detailCtrl = ctrl;
  detailLoading.value = true;
  try {
    const res = await apiGet(
      "/api/v2/sectors/board",
      {
        trade_date: store.tradeDate,
        sector_level: level.value,
        sector_code: row.sector_code,
        trail_days: 10,
        exclude_st: store.excludeSt ? "true" : "false",
      },
      { signal: ctrl.signal },
    );
    if (detailCtrl !== ctrl) return;
    members.value = Array.isArray(res?.members) ? res.members : [];
    rrgTrail.value = Array.isArray(res?.rrg_trail) ? res.rrg_trail : [];
  } catch (err) {
    if (err?.name === "AbortError") return;
    members.value = [];
    rrgTrail.value = [];
  } finally {
    if (detailCtrl === ctrl) detailLoading.value = false;
  }
}

watch(
  () => [store.initialized, store.tradeDate, store.snapshotVersion, store.excludeSt, level.value],
  () => fetchBoard(),
  { immediate: true },
);

onBeforeUnmount(() => {
  boardCtrl?.abort();
  detailCtrl?.abort();
});
</script>

<template>
  <section class="page-wrap">
    <NCard size="small" class="header-card">
      <div class="header-bar">
        <div class="title-block">
          <h2>申万 PIT 行业板块与自定义 RRG 轮动（V3.2）</h2>
          <span class="sub">
            申万 PIT 左闭右开五分母互斥（历史物理排除 TDX GN）· L1/L2 计算项目自定义 RRG 与双轨主线分 · L3 仅保留基础指标/资金/涨停共性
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
      <NCard v-if="sectors.length" size="small" title="Top 15 行业 RS20 强度与涨停共性倍数（点击柱子联动右侧成分股）">
        <EChartPanel :option="chartOption" height="190px" @chart-click="onChartClick" />
      </NCard>

      <div class="split-grid">
        <NCard size="small" class="table-pane" :title="`${level} 行业强度、RRG 与涨停共性（共 ${sectors.length} 个）`">
          <NDataTable
            size="small"
            virtual-scroll
            :max-height="360"
            :loading="loading"
            :columns="sectorColumns"
            :data="sectors"
            :row-key="(row) => row.sector_code"
            :row-props="sectorRowProps"
            :scroll-x="1020"
          />
        </NCard>

        <NCard
          size="small"
          class="detail-pane"
          :title="
            selectedSector
              ? `${selectedSector.sector_name} (${selectedSector.sector_code}) PIT 成分股 (${members.length})`
              : '点击左侧行业或上方柱子查看当日 PIT 成分股与 RRG 尾迹'
          "
        >
          <div v-if="selectedSector" class="detail-meta num">
            <span>覆盖率：<b>{{ fmtPct(selectedSector.coverage_ratio) }}</b></span>
            <span>冲突股：<b>{{ selectedSector.conflict_count ?? "—" }}</b></span>
            <span>Top1集中度：<b>{{ fmtPct(selectedSector.top1_amount_concentration) }}</b></span>
            <span v-if="level !== 'L3'">
              RRG(Ratio/Mom)：<b>{{ fmtNum(selectedSector.rs_ratio, 1) }} / {{ fmtNum(selectedSector.rs_momentum, 1) }}</b>
            </span>
          </div>

          <div v-if="level !== 'L3' && rrgTrail.length" class="trail-strip num">
            <span class="c-muted">近 {{ rrgTrail.length }} 日 RRG 尾迹：</span>
            <NTag
              v-for="t in rrgTrail.slice(-5)"
              :key="t.trade_date"
              size="tiny"
              round
              :type="quadTagType(t.rrg_quadrant)"
            >
              {{ t.trade_date.slice(5) }} {{ t.rrg_quadrant || "UNK" }} ({{ fmtNum(t.rs_ratio, 1) }}/{{ fmtNum(t.rs_momentum, 1) }})
            </NTag>
          </div>

          <NEmpty
            v-if="selectedSector && !detailLoading && !members.length"
            description="当日该行业无非冲突 PIT 成分股记录"
          />
          <NDataTable
            v-else-if="selectedSector || detailLoading"
            size="small"
            virtual-scroll
            :max-height="300"
            :loading="detailLoading"
            :columns="memberColumns"
            :data="members"
            :row-key="(row) => row.ts_code"
            :row-props="memberRowProps"
            :scroll-x="620"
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
  gap: 12px;
  font-size: 12px;
  color: var(--text-secondary);
  margin-bottom: 8px;
}
.trail-strip {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
  font-size: 11px;
  margin-bottom: 8px;
}
</style>
