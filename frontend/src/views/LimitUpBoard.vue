<script setup>
import {
  NAlert,
  NCard,
  NDataTable,
  NEmpty,
  NGi,
  NGrid,
  NPagination,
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
import { colorClass, fmtNum, fmtPct } from "../utils/format.js";

const store = useTerminalStore();
const router = useRouter();

const horizon = ref(5);
const sectorLevel = ref("L2");
const page = ref(1);
const pageSize = ref(50);
const loading = ref(false);
const errorMsg = ref("");
const isPostEventReview = ref(false);
const coverage = ref([]);
const events = ref([]);
const eventsTotalCount = ref(0);
const commonality = ref([]);

let ctrlRef = null;

function formatRelimit(val) {
  if (val === true) return "是";
  if (val === false) return "否";
  return "未知";
}

function stateBadgeType(st) {
  if (st === "ACTUAL") return "success";
  if (st === "SUSPENDED_ESTIMATED") return "warning";
  if (st === "SUSPENDED_OVER_AGE" || st === "DATA_MISSING") return "error";
  return "default";
}

const chartOption = computed(() => {
  const ex = store.excludeSt;
  const rows = [...commonality.value]
    .filter((r) => !r.is_fully_receded)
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
  { title: "板别", key: "board_group", width: 88 },
  {
    title: "状态",
    key: "status",
    width: 88,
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
    width: 64,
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
  { title: "前置形态(T0-1)", key: "prior_pattern", width: 112, render: (row) => row.prior_pattern || "—" },
  {
    title: `${horizon.value}日收益`,
    key: "selected_horizon_ret",
    width: 136,
    align: "right",
    render: (row) =>
      h("div", { style: { display: "flex", justifyContent: "flex-end", alignItems: "center", gap: "4px" } }, [
        h(
          "span",
          { class: ["num", colorClass(row.selected_horizon_ret)] },
          fmtPct(row.selected_horizon_ret, 2, true),
        ),
        h(
          NTag,
          { size: "tiny", round: true, type: stateBadgeType(row.selected_horizon_state) },
          () =>
            row.selected_horizon_state === "SUSPENDED_ESTIMATED"
              ? `停估${row.selected_horizon_suspend_age ?? ""}d`
              : row.selected_horizon_state || "—",
        ),
      ]),
  },
  {
    title: "MFE / MAE / MDD",
    key: "path",
    width: 162,
    align: "right",
    render: (row) =>
      h(
        "span",
        { class: "num" },
        `${fmtPct(row.obs_mfe, 1, true)} / ${fmtPct(row.obs_mae, 1, true)} / ${fmtPct(row.obs_mdd, 1, true)}`,
      ),
  },
  {
    title: "再板",
    key: "fwd_ever_relimit",
    width: 66,
    align: "center",
    render: (row) =>
      h(
        NTag,
        {
          size: "tiny",
          round: true,
          type:
            row.fwd_ever_relimit === true
              ? "success"
              : row.fwd_ever_relimit === false
                ? "default"
                : "warning",
        },
        () => formatRelimit(row.fwd_ever_relimit),
      ),
  },
  { title: "成熟度", key: "fwd_maturity_status", width: 112 },
]);

const commonalityColumns = computed(() => {
  const ex = store.excludeSt;
  return [
    {
      title: `申万 ${sectorLevel.value} 行业`,
      key: "sector_code",
      width: 138,
      fixed: "left",
      render: (row) =>
        h("div", [
          h("div", { style: { fontWeight: 600, display: "flex", alignItems: "center", gap: "4px" } }, [
            row.sector_name,
            row.is_fully_receded
              ? h(NTag, { size: "tiny", type: "warning", round: true }, () => "全退潮")
              : null,
          ]),
          h("div", { class: "mono", style: { fontSize: "11px", opacity: 0.65 } }, row.sector_code),
        ]),
    },
    {
      title: "涨停",
      key: "lu",
      width: 58,
      align: "right",
      render: (row) => {
        const v = ex ? row.limit_up_count_ex_st : row.limit_up_count;
        return h("span", { class: "num" }, v != null ? String(v) : "—");
      },
    },
    {
      title: "期望",
      key: "exp",
      width: 64,
      align: "right",
      render: (row) => h("span", { class: "num" }, fmtNum(ex ? row.expected_limit_up_ex_st : row.expected_limit_up)),
    },
    {
      title: "超额",
      key: "exc",
      width: 64,
      align: "right",
      render: (row) => h("span", { class: "num" }, fmtNum(ex ? row.excess_limit_up_ex_st : row.excess_limit_up)),
    },
    {
      title: "倍数",
      key: "lift",
      width: 68,
      align: "right",
      render: (row) => {
        const val = ex ? row.commonality_lift_ex_st : row.commonality_lift;
        const txt = fmtNum(val);
        return h("span", { class: "num" }, txt === "—" ? "—" : `${txt}x`);
      },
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
    eventsTotalCount.value = 0;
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
        sector_level: sectorLevel.value,
        page: page.value,
        page_size: pageSize.value,
      },
      { signal: ctrl.signal },
    );
    if (ctrlRef !== ctrl) return;
    store.reconcileSnapshotSeq(res?.snapshot_seq);
    isPostEventReview.value = Boolean(res?.is_post_event_review);
    coverage.value = Array.isArray(res?.coverage) ? res.coverage : [];
    events.value = Array.isArray(res?.events) ? res.events : [];
    eventsTotalCount.value = Number(res?.events_total_count ?? res?.total_count ?? events.value.length);
    commonality.value = Array.isArray(res?.commonality) ? res.commonality : [];
  } catch (err) {
    if (err?.name === "AbortError") return;
    errorMsg.value = err?.message || "加载涨停复盘数据失败";
  } finally {
    if (ctrlRef === ctrl) loading.value = false;
  }
}

// R3-P2-17：合并监听并保证切换 pageSize 时重置 page=1，消除双发请求与越界空页
watch(
  () => [
    store.initialized,
    store.tradeDate,
    store.effectiveAsOfDate,
    store.snapshotVersion,
    store.excludeSt,
    sectorLevel.value,
    pageSize.value,
  ],
  () => {
    if (page.value !== 1) {
      page.value = 1;
      return;
    }
    fetchLimitBoard();
  },
  { immediate: true },
);
watch([horizon, page], () => fetchLimitBoard());

onBeforeUnmount(() => {
  ctrlRef?.abort();
});
</script>

<template>
  <section class="page-wrap">
    <NCard size="small">
      <div class="header-bar">
        <div class="title-block">
          <h2>涨停出生事件、双 ST 覆盖与分制度共性演化</h2>
          <span class="sub">
            默认 as_of=trade_date 零未来泄漏 · 当前视角 {{ store.effectiveAsOfDate || "—" }}
            <NTag v-if="isPostEventReview" size="tiny" type="warning" round style="margin-left: 6px">
              事后复盘视角
            </NTag>
          </span>
        </div>
        <div class="controls">
          <div class="st-inline">
            <span>剔除 ST</span>
            <NSwitch
              size="small"
              :value="store.excludeSt"
              @update:value="store.setExcludeSt($event)"
            />
          </div>
          <NRadioGroup v-model:value="sectorLevel" size="small">
            <NRadioButton v-for="lv in ['L1', 'L2', 'L3']" :key="lv" :value="lv">
              {{ lv }}
            </NRadioButton>
          </NRadioGroup>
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

      <NCard v-if="commonality.length" size="small" :title="`申万 ${sectorLevel} 涨停共性聚集（实际 / 超额 / 倍数）`">
        <EChartPanel :option="chartOption" height="175px" />
      </NCard>

      <div class="split-grid">
        <NCard size="small" :title="`当日涨停/跌停/炸板事件（共 ${eventsTotalCount} 条 · 第 ${page} 页）`">
          <NDataTable
            size="small"
            virtual-scroll
            :max-height="310"
            :loading="loading"
            :columns="eventColumns"
            :data="events"
            :row-key="(row) => row.ts_code"
            :row-props="eventRowProps"
            :scroll-x="960"
          />
          <div v-if="eventsTotalCount > pageSize" class="pager-bar">
            <NPagination
              v-model:page="page"
              v-model:page-size="pageSize"
              :item-count="eventsTotalCount"
              :page-sizes="[50, 100, 200]"
              size="small"
              show-size-picker
            />
          </div>
        </NCard>

        <NCard size="small" :title="`申万 ${sectorLevel} 分制度涨停共性与演化（${commonality.length} 行业，含全退潮）`">
          <NDataTable
            size="small"
            virtual-scroll
            :max-height="340"
            :loading="loading"
            :columns="commonalityColumns"
            :data="commonality"
            :row-key="(row) => row.sector_code"
            :scroll-x="580"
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
  gap: 12px;
  flex-wrap: wrap;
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
  grid-template-columns: 1.38fr 1fr;
  gap: 10px;
  flex: 1;
  min-height: 340px;
}
.pager-bar {
  margin-top: 8px;
  display: flex;
  justify-content: flex-end;
}
</style>
