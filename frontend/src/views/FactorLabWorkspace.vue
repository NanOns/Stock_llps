<script setup>
import {
  NAlert,
  NButton,
  NCard,
  NCheckbox,
  NDataTable,
  NEmpty,
  NForm,
  NFormItem,
  NGi,
  NGrid,
  NInput,
  NInputNumber,
  NSelect,
  NSpace,
  NStatistic,
  NTabPane,
  NTabs,
  NTag,
  useMessage,
} from "naive-ui";
import { computed, h, onBeforeUnmount, onMounted, ref, watch } from "vue";
import { useRouter } from "vue-router";
import { fetchFactors, runBacktest, runFactorAction } from "../api/client.js";
import EChartPanel from "../components/EChartPanel.vue";
import { useTerminalStore } from "../stores/terminal.js";
import { colorClass, fmtNum, fmtPct } from "../utils/format.js";

const store = useTerminalStore();
const router = useRouter();
const message = useMessage();

const activeTab = ref("catalog");

// 因子目录与账本状态
const catalogLoading = ref(false);
const catalogError = ref("");
const factors = ref([]);
const selectedFactorId = ref("core5_composite");
const catalogEnvelope = ref(null);
const holdoutPlans = ref([]);
const experiments = ref([]);

// 即时评估参数与结果
const evalDecisionAt = ref("EOD_1720");
const evalTopK = ref(30);
const evalNeutralize = ref(false);
const evalStrictPit = ref(false);
const evalBusy = ref(false);
const evalError = ref("");
const evalResult = ref(null);

// 回测工作台参数与结果
const btMode = ref("SIGNAL_STATS");
const btSourceKind = ref("TEMPLATE");
const btTemplateId = ref("RESONANCE_RRG_BREAKOUT_FLOW");
const btFactorId = ref("core5_composite");
const btDecisionAt = ref("EVENING_2110");
const btStartDate = ref("");
const btEndDate = ref("");
const btAsOfDate = ref("");
const btHorizon = ref(5);
const btTopK = ref(30);
const btInitialCash = ref(100000);
const btTimeoutSec = ref(8);
const btStrictPit = ref(false);
const btSectorLevel = ref("L2");
const btFilterMinRps20 = ref(80);
const btBusy = ref(false);
const btError = ref("");
const btResult = ref(null);

let catalogCtrl = null;
let evalCtrl = null;
let btCtrl = null;

const DECISION_AT_OPTIONS = [
  { label: "EOD_1720（纯 W1 盘后 17:20）", value: "EOD_1720" },
  { label: "EVENING_2110（晚间 W2+W4，禁读 W3）", value: "EVENING_2110" },
  { label: "NEXT_OPEN_0905（次晨 W3 全维闭合）", value: "NEXT_OPEN_0905" },
];

const TEMPLATE_OPTIONS = [
  {
    label: "模板①：RRG 领涨改善 + 放量突破 + 主力资金",
    value: "RESONANCE_RRG_BREAKOUT_FLOW",
    lockedWave: "EVENING_2110",
  },
  {
    label: "模板②：低估值 5 年分位 + F-Score / SUE 财报拐点",
    value: "RESONANCE_VALUE_EARNINGS",
    lockedWave: "EVENING_2110",
  },
  {
    label: "模板③：户数连降 + 有效回购 + 机构席位三正向",
    value: "RESONANCE_CHIPS_REPURCHASE_INST",
    lockedWave: "EVENING_2110",
  },
  {
    label: "模板④：五灯全核无雷 + 综合主榜 Top N",
    value: "RESONANCE_SAFETY_COMPOSITE_TOP_N",
    lockedWave: "NEXT_OPEN_0905",
  },
];

const SOURCE_OPTIONS = computed(() => [
  { label: "现代共振基准模板（TEMPLATE）", value: "TEMPLATE" },
  { label: "原生因子插件（FACTOR）", value: "FACTOR" },
  { label: "自定义量价筛选（FILTER）", value: "FILTER" },
  {
    label: "申万 RRG 象限切换（仅 SIGNAL_STATS）",
    value: "SECTOR_RRG",
    disabled: btMode.value === "PORTFOLIO_SIM",
  },
]);

const factorSelectOptions = computed(() =>
  factors.value.map((f) => ({
    label: `${f.factor_id} · ${f.name_cn || f.factor_id} (${f.current_stage || "DRAFT"})`,
    value: f.factor_id,
  })),
);

const selectedFactorSpec = computed(
  () => factors.value.find((f) => f.factor_id === selectedFactorId.value) || null,
);

function stageTagType(stage) {
  if (stage === "PRODUCTION") return "success";
  if (stage === "SHADOW" || stage === "VERIFIED") return "info";
  if (stage === "RETIRED") return "error";
  return "warning";
}

function signalStateTagType(st) {
  if (st === "READY") return "success";
  if (st === "WARMUP_NOT_READY" || st === "PARTIAL_WARMUP") return "warning";
  if (st === "LEGALLY_EMPTY") return "info";
  return "default";
}

function syncDefaultBacktestDates() {
  const dates = store.availableDates || [];
  if (!dates.length) return;
  if (!btStartDate.value || !dates.includes(btStartDate.value)) {
    btStartDate.value = dates[0];
  }
  const latest = store.tradeDate || dates[dates.length - 1];
  btEndDate.value = latest;
  btAsOfDate.value = latest;
}

async function loadFactorCatalog() {
  if (!store.initialized || !store.tradeDate) {
    factors.value = [];
    holdoutPlans.value = [];
    experiments.value = [];
    catalogEnvelope.value = null;
    return;
  }
  if (catalogCtrl) catalogCtrl.abort();
  const ctrl = new AbortController();
  catalogCtrl = ctrl;
  catalogLoading.value = true;
  catalogError.value = "";
  try {
    const res = await fetchFactors(
      {
        trade_date: store.tradeDate,
        decision_at: evalDecisionAt.value,
        page: 1,
        page_size: 50,
      },
      { signal: ctrl.signal },
    );
    if (catalogCtrl !== ctrl) return;
    store.reconcileSnapshotSeq(res?.snapshot_seq);
    catalogEnvelope.value = res;
    factors.value = Array.isArray(res?.factors) ? res.factors : [];
    holdoutPlans.value = Array.isArray(res?.holdout_plans) ? res.holdout_plans : [];
    experiments.value = Array.isArray(res?.experiments) ? res.experiments : [];
    if (
      factors.value.length &&
      !factors.value.some((f) => f.factor_id === selectedFactorId.value)
    ) {
      selectedFactorId.value = factors.value[0].factor_id;
    }
    if (
      factors.value.length &&
      !factors.value.some((f) => f.factor_id === btFactorId.value)
    ) {
      btFactorId.value = factors.value[0].factor_id;
    }
  } catch (err) {
    if (err?.name === "AbortError" || catalogCtrl !== ctrl) return;
    catalogError.value = err?.message || "加载原生因子目录失败";
  } finally {
    if (catalogCtrl === ctrl) catalogLoading.value = false;
  }
}

async function evaluateSelectedFactor() {
  if (!store.initialized || !store.tradeDate || !selectedFactorId.value) return;
  if (evalCtrl) evalCtrl.abort();
  const ctrl = new AbortController();
  evalCtrl = ctrl;
  evalBusy.value = true;
  evalError.value = "";
  try {
    const payload = {
      action: "evaluate",
      factor_id: selectedFactorId.value,
      trade_date: store.tradeDate,
      decision_at: evalDecisionAt.value,
      top_k: Number(evalTopK.value) > 0 ? Number(evalTopK.value) : 30,
      strict_pit: evalStrictPit.value,
      timeout_sec: 8,
    };
    if (evalNeutralize.value) {
      payload.neutralize = { industry: true, size: true };
    }
    const res = await runFactorAction(payload, { signal: ctrl.signal });
    if (evalCtrl !== ctrl) return;
    store.reconcileSnapshotSeq(res?.snapshot_seq);
    evalResult.value = res;
  } catch (err) {
    if (err?.name === "AbortError" || evalCtrl !== ctrl) return;
    evalResult.value = null;
    evalError.value = err?.message || "因子即时评估失败";
  } finally {
    if (evalCtrl === ctrl) evalBusy.value = false;
  }
}

function jumpToScreenWithFactor() {
  if (!selectedFactorId.value) return;
  router.push({
    path: "/stocks",
    query: {
      factor_id: selectedFactorId.value,
      decision_at: evalDecisionAt.value,
    },
  });
}

async function executeBacktest() {
  if (!store.initialized || !btStartDate.value) {
    message.warning("请先确保数据湖已初始化并填写起始日期");
    return;
  }
  if (btCtrl) btCtrl.abort();
  const ctrl = new AbortController();
  btCtrl = ctrl;
  btBusy.value = true;
  btError.value = "";
  try {
    const payload = {
      mode: btMode.value,
      source_kind: btSourceKind.value,
      start_date: btStartDate.value,
      end_date: btEndDate.value || store.tradeDate,
      as_of_date: btAsOfDate.value || btEndDate.value || store.tradeDate,
      decision_at: btDecisionAt.value,
      strict_pit: btStrictPit.value,
      timeout_sec: Math.min(10, Math.max(1, Number(btTimeoutSec.value) || 8)),
    };
    if (btSourceKind.value === "TEMPLATE") {
      payload.template_id = btTemplateId.value;
    } else if (btSourceKind.value === "FACTOR") {
      payload.factor_id = btFactorId.value;
      payload.top_k = Number(btTopK.value) > 0 ? Number(btTopK.value) : 30;
    } else if (btSourceKind.value === "SECTOR_RRG") {
      payload.sector_level = btSectorLevel.value;
      payload.from_quadrants = ["WEAKENING", "LAGGING"];
      payload.to_quadrants = ["LEADING", "IMPROVING"];
    } else if (btSourceKind.value === "FILTER") {
      payload.filter_spec = {
        op: "AND",
        children: [
          { field: "is_research_universe", op: "EQ", value: true },
          { field: "bar_state", op: "EQ", value: "ACTUAL" },
          { field: "rps20", op: "GTE", value: Number(btFilterMinRps20.value ?? 80) },
        ],
      };
    }

    if (btMode.value === "PORTFOLIO_SIM") {
      payload.portfolio = {
        initial_cash: Math.max(10000, Number(btInitialCash.value) || 100000),
        horizon: Math.max(1, Number(btHorizon.value) || 5),
        corporate_action_mode: "SIMPLIFIED_EX_DATE_APPROX",
      };
    } else {
      payload.horizons = [1, 3, 5, 10, 20];
    }

    const res = await runBacktest(payload, { signal: ctrl.signal });
    if (btCtrl !== ctrl) return;
    store.reconcileSnapshotSeq(res?.snapshot_seq);
    btResult.value = res;
  } catch (err) {
    if (err?.name === "AbortError" || btCtrl !== ctrl) return;
    btResult.value = null;
    btError.value = err?.message || "交互回测执行失败";
  } finally {
    if (btCtrl === ctrl) btBusy.value = false;
  }
}

watch(btMode, (mode) => {
  if (mode === "PORTFOLIO_SIM" && btSourceKind.value === "SECTOR_RRG") {
    btSourceKind.value = "TEMPLATE";
  }
});

watch(btTemplateId, (tid) => {
  if (btSourceKind.value === "TEMPLATE") {
    const spec = TEMPLATE_OPTIONS.find((t) => t.value === tid);
    if (spec?.lockedWave) btDecisionAt.value = spec.lockedWave;
  }
});

watch(btFactorId, (fid) => {
  if (btSourceKind.value === "FACTOR") {
    const spec = factors.value.find((f) => f.factor_id === fid);
    if (spec?.minimum_decision_at) btDecisionAt.value = spec.minimum_decision_at;
  }
});

watch(btSourceKind, (kind) => {
  if (kind === "TEMPLATE") {
    const spec = TEMPLATE_OPTIONS.find((t) => t.value === btTemplateId.value);
    if (spec?.lockedWave) btDecisionAt.value = spec.lockedWave;
  } else if (kind === "FACTOR") {
    const spec = factors.value.find((f) => f.factor_id === btFactorId.value);
    if (spec?.minimum_decision_at) btDecisionAt.value = spec.minimum_decision_at;
  } else if (kind === "SECTOR_RRG") {
    btDecisionAt.value = "EVENING_2110";
  } else if (kind === "FILTER") {
    btDecisionAt.value = "EOD_1720";
  }
});

const factorColumns = [
  {
    title: "原生因子",
    key: "factor_id",
    width: 190,
    render: (row) =>
      h("div", [
        h("b", null, row.name_cn || row.factor_id),
        h("div", { class: "mono c-muted", style: { fontSize: "11px" } }, row.factor_id),
      ]),
  },
  {
    title: "阶段",
    key: "current_stage",
    width: 100,
    render: (row) =>
      h(
        NTag,
        { size: "tiny", round: true, type: stageTagType(row.current_stage) },
        () => row.current_stage || "DRAFT",
      ),
  },
  { title: "来源类", key: "source_category", width: 118 },
  {
    title: "最低波段",
    key: "minimum_decision_at",
    width: 124,
    render: (row) => h("span", { class: "mono" }, row.minimum_decision_at || "—"),
  },
  {
    title: "预热窗",
    key: "warmup_sessions",
    width: 78,
    align: "right",
    render: (row) => h("span", { class: "num" }, `${row.warmup_sessions ?? 0} 日`),
  },
  {
    title: "依赖节点",
    key: "dependencies",
    ellipsis: { tooltip: true },
    render: (row) =>
      Array.isArray(row.dependencies) && row.dependencies.length
        ? row.dependencies.join(", ")
        : "原子因子",
  },
];

const evalEventColumns = [
  {
    title: "排名",
    key: "factor_rank",
    width: 64,
    align: "right",
    render: (row) => h("span", { class: "num" }, row.factor_rank ?? "—"),
  },
  {
    title: "证券代码",
    key: "ts_code",
    width: 110,
    render: (row) => h("span", { class: "mono" }, row.ts_code),
  },
  {
    title: "因子原值",
    key: "factor_value",
    width: 100,
    align: "right",
    render: (row) => h("span", { class: "num" }, fmtNum(row.factor_value, 4)),
  },
  {
    title: "中性化值",
    key: "neutralized_value",
    width: 100,
    align: "right",
    render: (row) => h("span", { class: "num" }, fmtNum(row.neutralized_value, 4)),
  },
  {
    title: "质量状态",
    key: "quality_flag",
    width: 120,
    render: (row) =>
      h(
        NTag,
        { size: "tiny", round: true, type: row.quality_flag === "OK" ? "success" : "warning" },
        () => row.quality_flag || "—",
      ),
  },
];

const experimentColumns = [
  { title: "ID", key: "experiment_id", width: 64 },
  { title: "因子", key: "factor_id", width: 150 },
  {
    title: "阶段",
    key: "stage",
    width: 96,
    render: (row) =>
      h(NTag, { size: "tiny", round: true, type: stageTagType(row.stage) }, () => row.stage || "—"),
  },
  { title: "来源", key: "sample_origin", width: 112 },
  {
    title: "可晋级",
    key: "promotion_eligible",
    width: 78,
    render: (row) =>
      h(
        NTag,
        { size: "tiny", round: true, type: row.promotion_eligible ? "success" : "default" },
        () => (row.promotion_eligible ? "YES" : "NO"),
      ),
  },
  { title: "契约版本", key: "schema_contract_version", width: 82 },
  { title: "创建时间", key: "created_at", width: 170 },
];

// SIGNAL_STATS 期限表数据与图表
const signalStatsHorizonRows = computed(() => {
  const byH = btResult.value?.tradable_subset?.by_horizon || btResult.value?.itt?.by_horizon;
  if (!byH || typeof byH !== "object") return [];
  return Object.entries(byH).map(([hKey, block]) => ({
    horizon: Number(hKey),
    valid_events: block?.counts?.valid_events ?? 0,
    event_mean_ret: block?.event_equal?.mean_ret ?? null,
    event_win_rate: block?.event_equal?.win_rate ?? null,
    event_excess_ret: block?.event_equal?.paired_mean_excess_ret ?? null,
    date_mean_ret: block?.date_equal?.mean_ret ?? null,
    date_excess_ret: block?.date_equal?.paired_mean_excess_ret ?? null,
    mean_mdd_close: block?.event_equal?.mean_mdd_close ?? null,
  }));
});

const signalStatsColumns = [
  { title: "持有期", key: "horizon", width: 74, render: (r) => `T+${r.horizon}` },
  { title: "有效事件", key: "valid_events", width: 82, align: "right" },
  {
    title: "事件均值收益",
    key: "event_mean_ret",
    width: 108,
    align: "right",
    render: (r) =>
      h("span", { class: ["num", colorClass(r.event_mean_ret)] }, fmtPct(r.event_mean_ret, 2, true)),
  },
  {
    title: "事件胜率",
    key: "event_win_rate",
    width: 88,
    align: "right",
    render: (r) => h("span", { class: "num" }, fmtPct(r.event_win_rate, 1)),
  },
  {
    title: "事件配对超额",
    key: "event_excess_ret",
    width: 112,
    align: "right",
    render: (r) =>
      h(
        "span",
        { class: ["num", colorClass(r.event_excess_ret)] },
        fmtPct(r.event_excess_ret, 2, true),
      ),
  },
  {
    title: "日期平权收益",
    key: "date_mean_ret",
    width: 108,
    align: "right",
    render: (r) =>
      h("span", { class: ["num", colorClass(r.date_mean_ret)] }, fmtPct(r.date_mean_ret, 2, true)),
  },
  {
    title: "日期配对超额",
    key: "date_excess_ret",
    width: 112,
    align: "right",
    render: (r) =>
      h(
        "span",
        { class: ["num", colorClass(r.date_excess_ret)] },
        fmtPct(r.date_excess_ret, 2, true),
      ),
  },
  {
    title: "均值收盘回撤",
    key: "mean_mdd_close",
    width: 108,
    align: "right",
    render: (r) => h("span", { class: "num" }, fmtPct(r.mean_mdd_close, 2)),
  },
];

const signalStatsChartOption = computed(() => {
  const rows = signalStatsHorizonRows.value;
  return {
    backgroundColor: "transparent",
    tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
    legend: { top: 0, textStyle: { fontSize: 11 } },
    grid: { left: 48, right: 20, top: 32, bottom: 28 },
    xAxis: { type: "category", data: rows.map((r) => `T+${r.horizon}`) },
    yAxis: {
      type: "value",
      name: "%",
      splitLine: { lineStyle: { opacity: 0.14 } },
    },
    series: [
      {
        name: "事件均值收益(%)",
        type: "bar",
        barMaxWidth: 22,
        itemStyle: { color: "#6366f1", borderRadius: [4, 4, 0, 0] },
        data: rows.map((r) =>
          r.event_mean_ret != null ? Number((r.event_mean_ret * 100).toFixed(2)) : null,
        ),
      },
      {
        name: "日期平权配对超额(%)",
        type: "bar",
        barMaxWidth: 22,
        itemStyle: { color: "#06b6d4", borderRadius: [4, 4, 0, 0] },
        data: rows.map((r) =>
          r.date_excess_ret != null ? Number((r.date_excess_ret * 100).toFixed(2)) : null,
        ),
      },
    ],
  };
});

// PORTFOLIO_SIM 权益曲线与成交表
const portfolioEquityOption = computed(() => {
  const days = Array.isArray(btResult.value?.days) ? btResult.value.days : [];
  return {
    backgroundColor: "transparent",
    tooltip: { trigger: "axis" },
    grid: { left: 66, right: 24, top: 24, bottom: 28 },
    xAxis: {
      type: "category",
      data: days.map((d) => d.trade_date),
    },
    yAxis: {
      type: "value",
      scale: true,
      name: "总权益(元)",
      splitLine: { lineStyle: { opacity: 0.14 } },
    },
    series: [
      {
        name: "组合总权益",
        type: "line",
        smooth: true,
        symbolSize: 4,
        lineStyle: { color: "#34d399", width: 2 },
        areaStyle: { opacity: 0.14, color: "#34d399" },
        data: days.map((d) => (d.equity != null ? Number(Number(d.equity).toFixed(2)) : null)),
      },
    ],
  };
});

const executionColumns = [
  { title: "日期", key: "trade_date", width: 98 },
  {
    title: "方向",
    key: "side",
    width: 66,
    render: (r) =>
      h(NTag, { size: "tiny", type: r.side === "BUY" ? "error" : "success" }, () => r.side),
  },
  { title: "代码", key: "ts_code", width: 100, render: (r) => h("span", { class: "mono" }, r.ts_code) },
  { title: "股数", key: "shares", width: 78, align: "right" },
  {
    title: "成交价",
    key: "raw_price",
    width: 80,
    align: "right",
    render: (r) => h("span", { class: "num" }, fmtNum(r.raw_price, 2)),
  },
  {
    title: "佣金 / 印花税",
    key: "fees",
    width: 120,
    align: "right",
    render: (r) =>
      h("span", { class: "num" }, `${fmtNum(r.commission, 2)} / ${fmtNum(r.stamp_duty, 2)}`),
  },
];

function goStock(tsCode) {
  if (!tsCode) return;
  store.selectedSymbol = tsCode;
  router.push({ path: "/stocks", query: { symbol: tsCode } });
}

watch(
  () => [store.initialized, store.tradeDate, store.snapshotVersion],
  () => {
    syncDefaultBacktestDates();
    loadFactorCatalog();
  },
);

onMounted(() => {
  syncDefaultBacktestDates();
  loadFactorCatalog();
});

onBeforeUnmount(() => {
  catalogCtrl?.abort();
  evalCtrl?.abort();
  btCtrl?.abort();
});
</script>

<template>
  <section class="page-wrap">
    <NCard size="small">
      <div class="header-bar">
        <div>
          <h2>因子实验室与交互回测工作台（Phase 4 / V3.2）</h2>
          <span class="sub">
            唯一原生通用插件体系（CORE_5_PRO_V2）· 10s 交互有界回测（5 年全历史终验由 <code>python -m stock_a.pro_v2.cli</code> 独立承载）· 严格波段白名单与四态诚实披露
          </span>
        </div>
        <NSpace size="small">
          <NTag size="small" round type="info">
            seq {{ store.snapshotSeq }} · {{ store.schemaContractVersion || "—" }}
          </NTag>
          <NButton size="small" :loading="catalogLoading" @click="loadFactorCatalog">
            刷新目录
          </NButton>
        </NSpace>
      </div>
    </NCard>

    <NCard v-if="!store.initialized" size="small">
      <NEmpty description="数据湖尚未初始化，请先前往左侧「初始化数据湖」完成采集与计算。" />
    </NCard>

    <template v-else>
      <NTabs v-model:value="activeTab" type="line" animated>
        <NTabPane name="catalog" tab="原生因子目录与即时评估">
          <NAlert v-if="catalogError" type="warning" :title="catalogError" style="margin-bottom: 10px" />

          <div class="lab-grid">
            <NCard size="small" :title="`已注册原生因子插件 (${factors.length})`">
              <template #header-extra>
                <NTag
                  v-if="catalogEnvelope?.signal_state"
                  size="tiny"
                  round
                  :type="signalStateTagType(catalogEnvelope.signal_state)"
                >
                  {{ catalogEnvelope.signal_state }}
                </NTag>
              </template>
              <NDataTable
                size="small"
                :max-height="310"
                :loading="catalogLoading"
                :columns="factorColumns"
                :data="factors"
                :row-key="(r) => r.factor_id"
                :row-props="
                  (r) => ({
                    style: {
                      cursor: 'pointer',
                      background:
                        selectedFactorId === r.factor_id
                          ? 'rgba(99, 102, 241, 0.16)'
                          : undefined,
                    },
                    onClick: () => {
                      selectedFactorId = r.factor_id;
                      if (r.minimum_decision_at) evalDecisionAt = r.minimum_decision_at;
                    },
                  })
                "
                :scroll-x="720"
              />
            </NCard>

            <NCard
              size="small"
              :title="`即时截面评估：${selectedFactorSpec?.name_cn || selectedFactorId}`"
            >
              <NForm label-placement="left" label-width="90" size="small">
                <NFormItem label="决策波段">
                  <NSelect v-model:value="evalDecisionAt" :options="DECISION_AT_OPTIONS" />
                </NFormItem>
                <NFormItem label="Top K 截断">
                  <NInputNumber v-model:value="evalTopK" :min="1" :max="500" style="width: 140px" />
                </NFormItem>
                <NFormItem label="高级选项">
                  <NSpace>
                    <NCheckbox v-model:checked="evalNeutralize">行业+规模 WLS 中性化</NCheckbox>
                    <NCheckbox v-model:checked="evalStrictPit">严格波段 PIT</NCheckbox>
                  </NSpace>
                </NFormItem>
                <NSpace>
                  <NButton
                    id="v2-eval-factor-btn"
                    type="primary"
                    :loading="evalBusy"
                    @click="evaluateSelectedFactor"
                  >
                    运行即时评估
                  </NButton>
                  <NButton secondary @click="jumpToScreenWithFactor">
                    在选股台按此因子筛选 →
                  </NButton>
                </NSpace>
              </NForm>

              <NAlert v-if="evalError" type="error" :show-icon="false" style="margin-top: 10px">
                {{ evalError }}
              </NAlert>

              <div v-if="evalResult" class="eval-summary">
                <NSpace size="small" style="margin-bottom: 8px">
                  <NTag
                    size="small"
                    round
                    :type="signalStateTagType(evalResult.signal_state)"
                  >
                    {{ evalResult.signal_state }}
                  </NTag>
                  <NTag size="small" round>{{ evalResult.pit_wave_tag || "—" }}</NTag>
                  <NTag v-if="evalResult.state_reason" size="small" type="warning" round>
                    {{ evalResult.state_reason }}
                  </NTag>
                </NSpace>

                <NAlert
                  v-if="evalResult.signal_state === 'WARMUP_NOT_READY'"
                  type="warning"
                  :show-icon="false"
                  style="margin-bottom: 8px"
                >
                  当前快照仅有 {{ evalResult.warmup_detail?.available_sessions ?? 0 }} 个交易日，低于该因子最低预热窗口
                  {{ evalResult.warmup_detail?.required_sessions ?? "—" }} 日（缺口：
                  {{ (evalResult.warmup_detail?.missing_reasons || []).join(", ") || "窗口不足" }}）。
                </NAlert>

                <NDataTable
                  v-if="evalResult.events?.length"
                  size="small"
                  :max-height="220"
                  :columns="evalEventColumns"
                  :data="evalResult.events"
                  :row-key="(r) => `${r.trade_date}-${r.ts_code}`"
                  :row-props="(r) => ({ style: { cursor: 'pointer' }, onClick: () => goStock(r.ts_code) })"
                  :scroll-x="520"
                />
                <NEmpty
                  v-else
                  size="small"
                  description="当日无有效因子输出事件（请核对上方预热窗口或输入覆盖提示）"
                />
              </div>
            </NCard>
          </div>

          <NCard
            size="small"
            style="margin-top: 10px"
            :title="`研究试验账本 (${experiments.length}) · 预登记留出计划 (${holdoutPlans.length})`"
          >
            <NDataTable
              size="small"
              :max-height="220"
              :columns="experimentColumns"
              :data="experiments"
              :row-key="(r) => r.experiment_id"
              :scroll-x="780"
            />
          </NCard>
        </NTabPane>

        <NTabPane name="backtest" tab="有界交互回测（SIGNAL_STATS / PORTFOLIO_SIM）">
          <NCard size="small" title="回测参数配置（交互超时硬顶 10s）">
            <NGrid :cols="4" :x-gap="12" :y-gap="8">
              <NGi>
                <div class="field-lbl">回测模式</div>
                <NSelect
                  v-model:value="btMode"
                  size="small"
                  :options="[
                    { label: 'SIGNAL_STATS（条件事件统计）', value: 'SIGNAL_STATS' },
                    { label: 'PORTFOLIO_SIM（15项裁判组合仿真）', value: 'PORTFOLIO_SIM' },
                  ]"
                />
              </NGi>
              <NGi>
                <div class="field-lbl">信号来源</div>
                <NSelect v-model:value="btSourceKind" size="small" :options="SOURCE_OPTIONS" />
              </NGi>
              <NGi>
                <div class="field-lbl">决策波段（decision_at）</div>
                <NSelect
                  v-model:value="btDecisionAt"
                  size="small"
                  :options="DECISION_AT_OPTIONS"
                />
              </NGi>
              <NGi>
                <div class="field-lbl">交互时限（秒，≤10）</div>
                <NInputNumber
                  v-model:value="btTimeoutSec"
                  size="small"
                  :min="1"
                  :max="10"
                  style="width: 100%"
                />
              </NGi>

              <NGi>
                <div class="field-lbl">起始日（start_date）</div>
                <NInput v-model:value="btStartDate" size="small" placeholder="YYYY-MM-DD" />
              </NGi>
              <NGi>
                <div class="field-lbl">信号截止日（end_date）</div>
                <NInput v-model:value="btEndDate" size="small" placeholder="YYYY-MM-DD" />
              </NGi>
              <NGi>
                <div class="field-lbl">结算截止日（as_of_date）</div>
                <NInput v-model:value="btAsOfDate" size="small" placeholder="YYYY-MM-DD" />
              </NGi>

              <NGi v-if="btSourceKind === 'TEMPLATE'">
                <div class="field-lbl">现代共振基准模板</div>
                <NSelect v-model:value="btTemplateId" size="small" :options="TEMPLATE_OPTIONS" />
              </NGi>
              <NGi v-else-if="btSourceKind === 'FACTOR'">
                <div class="field-lbl">原生因子 ID</div>
                <NSelect v-model:value="btFactorId" size="small" :options="factorSelectOptions" />
              </NGi>
              <NGi v-else-if="btSourceKind === 'SECTOR_RRG'">
                <div class="field-lbl">申万行业层级</div>
                <NSelect
                  v-model:value="btSectorLevel"
                  size="small"
                  :options="[
                    { label: '申万 L2（主战层）', value: 'L2' },
                    { label: '申万 L1', value: 'L1' },
                  ]"
                />
              </NGi>
              <NGi v-else>
                <div class="field-lbl">RPS20 最低阈值（FILTER）</div>
                <NInputNumber
                  v-model:value="btFilterMinRps20"
                  size="small"
                  :min="0"
                  :max="100"
                  style="width: 100%"
                />
              </NGi>

              <template v-if="btMode === 'PORTFOLIO_SIM'">
                <NGi>
                  <div class="field-lbl">初始资金（元）</div>
                  <NInputNumber
                    v-model:value="btInitialCash"
                    size="small"
                    :min="10000"
                    :step="10000"
                    style="width: 100%"
                  />
                </NGi>
                <NGi>
                  <div class="field-lbl">持有期限（交易日 H）</div>
                  <NInputNumber
                    v-model:value="btHorizon"
                    size="small"
                    :min="1"
                    :max="60"
                    style="width: 100%"
                  />
                </NGi>
              </template>
            </NGrid>

            <NSpace align="center" style="margin-top: 10px">
              <NButton
                id="v2-run-backtest-btn"
                type="primary"
                :loading="btBusy"
                @click="executeBacktest"
              >
                执行交互回测
              </NButton>
              <NCheckbox v-model:checked="btStrictPit">严格波段 PIT 拦截</NCheckbox>
              <span v-if="btMode === 'PORTFOLIO_SIM'" class="c-muted" style="font-size: 12px">
                交互模式固定采用 SIMPLIFIED_EX_DATE_APPROX；严格四日账晋级请走 CLI + v3.1 完整快照
              </span>
            </NSpace>
          </NCard>

          <NAlert v-if="btError" type="error" :show-icon="false" style="margin-top: 10px">
            {{ btError }}
          </NAlert>

          <NCard v-if="btResult" size="small" title="回测结果摘要与对账明细" style="margin-top: 10px">
            <template #header-extra>
              <NSpace size="small">
                <NTag
                  size="small"
                  round
                  :type="signalStateTagType(btResult.signal_state || btResult.state)"
                >
                  {{ btResult.signal_state || btResult.state }}
                </NTag>
                <NTag v-if="btResult.state_reason" size="small" type="warning" round>
                  {{ btResult.state_reason }}
                </NTag>
              </NSpace>
            </template>

            <template v-if="btResult.mode === 'SIGNAL_STATS'">
              <NGrid :cols="4" :x-gap="10" style="margin-bottom: 10px">
                <NGi>
                  <NStatistic
                    label="ITT 总事件"
                    :value="btResult.denominators?.itt_total_events ?? 0"
                  />
                </NGi>
                <NGi>
                  <NStatistic
                    label="可交易子集"
                    :value="btResult.denominators?.tradable_events ?? 0"
                  />
                </NGi>
                <NGi>
                  <NStatistic
                    label="开盘涨停拦截"
                    :value="btResult.denominators?.blocked_open_limit_up_events ?? 0"
                  />
                </NGi>
                <NGi>
                  <NStatistic
                    label="停牌/未到期"
                    :value="
                      (btResult.denominators?.blocked_suspended_events ?? 0) +
                      (btResult.denominators?.not_due_entry_events ?? 0)
                    "
                  />
                </NGi>
              </NGrid>

              <EChartPanel
                v-if="signalStatsHorizonRows.length"
                :option="signalStatsChartOption"
                height="210px"
              />
              <NDataTable
                style="margin-top: 8px"
                size="small"
                :columns="signalStatsColumns"
                :data="signalStatsHorizonRows"
                :row-key="(r) => r.horizon"
                :scroll-x="820"
              />
            </template>

            <template v-else>
              <NGrid :cols="4" :x-gap="10" style="margin-bottom: 10px">
                <NGi>
                  <NStatistic
                    label="交割模式"
                    :value="btResult.corporate_action_mode || '—'"
                  />
                </NGi>
                <NGi>
                  <NStatistic
                    label="日期平权净收益"
                    :value="fmtPct(btResult.statistics?.date_equal_return, 2, true)"
                  />
                </NGi>
                <NGi>
                  <NStatistic
                    label="总交易成本(元)"
                    :value="fmtNum(btResult.cost_summary?.total, 2)"
                  />
                </NGi>
                <NGi>
                  <NStatistic
                    label="统计检验态"
                    :value="btResult.statistics?.status || '—'"
                  />
                </NGi>
              </NGrid>

              <EChartPanel
                v-if="btResult.days?.length"
                :option="portfolioEquityOption"
                height="220px"
              />
              <NDataTable
                v-if="btResult.executions?.length"
                style="margin-top: 8px"
                size="small"
                :max-height="220"
                :columns="executionColumns"
                :data="btResult.executions"
                :row-key="(r, idx) => `${r.lot_id}-${r.trade_date}-${r.side}-${idx}`"
                :row-props="(r) => ({ style: { cursor: 'pointer' }, onClick: () => goStock(r.ts_code) })"
                :scroll-x="600"
              />
              <NEmpty
                v-else
                size="small"
                description="当前区间无实际撮合成交记录（可能为短窗预热不足或条件合法零触发）"
              />
            </template>
          </NCard>
        </NTabPane>
      </NTabs>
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
  padding-bottom: 12px;
}
.header-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
}
.header-bar h2 {
  margin: 0;
  font-size: 16px;
}
.sub {
  font-size: 12px;
  color: var(--text-secondary);
}
.lab-grid {
  display: grid;
  grid-template-columns: 1.15fr 1fr;
  gap: 10px;
}
.eval-summary {
  margin-top: 12px;
  padding-top: 10px;
  border-top: 1px solid var(--border-glass);
}
.field-lbl {
  font-size: 11.5px;
  color: var(--text-secondary);
  margin-bottom: 4px;
}
</style>
