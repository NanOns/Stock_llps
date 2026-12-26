<script setup>
import {
  NAlert,
  NButton,
  NCard,
  NCheckbox,
  NDataTable,
  NEmpty,
  NGi,
  NGrid,
  NInput,
  NInputNumber,
  NProgress,
  NSelect,
  NSpace,
  NStatistic,
  NTag,
  useMessage,
} from "naive-ui";
import { computed, h, onBeforeUnmount, onMounted, ref, watch } from "vue";
import {
  cancelResearchJob,
  fetchResearchJobDetail,
  submitResearchJob,
} from "../../api/client.js";
import { useTerminalStore } from "../../stores/terminal.js";
import { colorClass, fmtNum, fmtPct } from "../../utils/format.js";
import EChartPanel from "../EChartPanel.vue";

const props = defineProps({
  factors: { type: Array, default: () => [] },
  initialFactorId: { type: String, default: "" },
});

const emit = defineEmits(["job-finished"]);

const store = useTerminalStore();
const message = useMessage();

const factorId = ref("val_ep_ttm");
const decisionAt = ref("EOD_1720");
const startDate = ref("");
const endDate = ref("");
const asOfDate = ref("");
const primaryHorizon = ref(5);
const quantiles = ref(5);
const topK = ref(30);
const entryTiming = ref("T1_OPEN");
const compareNeutralized = ref(true);

const activeJob = ref(null);
const busy = ref(false);
const errorMsg = ref("");
const jobResult = ref(null);
let pollTimer = null;

const factorOptions = computed(() =>
  props.factors.map((f) => ({
    label: `${f.name_cn || f.factor_id} · ${f.factor_id} (${f.minimum_decision_at})`,
    value: f.factor_id,
  })),
);

const DECISION_AT_OPTIONS = [
  { label: "EOD_1720（纯 W1）", value: "EOD_1720" },
  { label: "EVENING_2110（晚间 W2+W4）", value: "EVENING_2110" },
  { label: "NEXT_OPEN_0905（次晨 W3）", value: "NEXT_OPEN_0905" },
];

function syncDates() {
  const dates = store.availableDates || [];
  if (!dates.length) return;
  if (!startDate.value) startDate.value = dates[0];
  const latest = store.tradeDate || dates[dates.length - 1];
  endDate.value = latest;
  asOfDate.value = latest;
}

watch(
  () => props.initialFactorId,
  (fid) => {
    if (fid) {
      factorId.value = fid;
      const spec = props.factors.find((f) => f.factor_id === fid);
      if (spec?.minimum_decision_at) decisionAt.value = spec.minimum_decision_at;
    }
  },
  { immediate: true },
);

watch(factorId, (fid) => {
  const spec = props.factors.find((f) => f.factor_id === fid);
  if (spec?.minimum_decision_at) decisionAt.value = spec.minimum_decision_at;
});

async function runAnalysis() {
  if (!store.initialized || !startDate.value || !factorId.value) {
    message.warning("请先选择因子与起止交易日");
    return;
  }
  if (pollTimer) clearInterval(pollTimer);
  busy.value = true;
  errorMsg.value = "";
  jobResult.value = null;
  try {
    const spec = props.factors.find((f) => f.factor_id === factorId.value);
    const sub = await submitResearchJob({
      job_type: "FACTOR_ANALYSIS",
      title: `单因子体检 · ${spec?.name_cn || factorId.value}`,
      factor_id: factorId.value,
      decision_at: decisionAt.value,
      request: {
        factor_id: factorId.value,
        start_date: startDate.value,
        end_date: endDate.value || store.tradeDate,
        as_of_date: asOfDate.value || endDate.value || store.tradeDate,
        decision_at: decisionAt.value,
        horizons: [1, 3, 5, 10, 20],
        primary_horizon: Number(primaryHorizon.value) || 5,
        quantiles: Number(quantiles.value) || 5,
        entry_timing: entryTiming.value,
        top_k: Number(topK.value) || 30,
        compare_neutralized: compareNeutralized.value,
      },
    });
    activeJob.value = sub?.job || null;
    const jid = activeJob.value?.job_id;
    pollTimer = setInterval(async () => {
      try {
        const res = await fetchResearchJobDetail(jid);
        const job = res?.job;
        if (!job) return;
        activeJob.value = job;
        if (job.status === "SUCCEEDED") {
          clearInterval(pollTimer);
          pollTimer = null;
          jobResult.value = job.result_json;
          busy.value = false;
          emit("job-finished", job);
        } else if (["FAILED", "CANCELLED", "INTERRUPTED"].includes(job.status)) {
          clearInterval(pollTimer);
          pollTimer = null;
          errorMsg.value = job.error_message || `任务结束：${job.status}`;
          busy.value = false;
        }
      } catch (e) {
        clearInterval(pollTimer);
        pollTimer = null;
        errorMsg.value = e?.message || "轮询进度失败";
        busy.value = false;
      }
    }, 700);
  } catch (err) {
    errorMsg.value = err?.message || "提交单因子体检失败";
    busy.value = false;
  }
}

async function cancelActive() {
  if (!activeJob.value?.job_id) return;
  try {
    await cancelResearchJob(activeJob.value.job_id);
    message.info("已发出取消请求");
  } catch (err) {
    message.error(err?.message || "取消失败");
  }
}

const report = computed(() => jobResult.value?.report || null);
const summary = computed(() => report.value?.summary || {});

const icSeriesOption = computed(() => {
  const rows = report.value?.primary_ic_series || [];
  return {
    backgroundColor: "transparent",
    tooltip: { trigger: "axis" },
    legend: { top: 0, textStyle: { fontSize: 11 } },
    grid: { left: 48, right: 54, top: 32, bottom: 26 },
    xAxis: { type: "category", data: rows.map((r) => r.trade_date) },
    yAxis: [
      { type: "value", name: "日RankIC", splitLine: { lineStyle: { opacity: 0.12 } } },
      { type: "value", name: "累积IC", splitLine: { show: false } },
    ],
    series: [
      {
        name: "每日 RankIC",
        type: "bar",
        barMaxWidth: 14,
        data: rows.map((r) => ({
          value: r.rank_ic != null ? Number(r.rank_ic.toFixed(4)) : null,
          itemStyle: { color: (r.rank_ic ?? 0) >= 0 ? "#ff4d6d" : "#00e5a0" },
        })),
      },
      {
        name: "20日滚动均值",
        type: "line",
        smooth: true,
        symbol: "none",
        lineStyle: { color: "#fbbf24", width: 2 },
        data: rows.map((r) =>
          r.rolling20_rank_ic != null ? Number(r.rolling20_rank_ic.toFixed(4)) : null,
        ),
      },
      {
        name: "累积 RankIC",
        type: "line",
        yAxisIndex: 1,
        smooth: true,
        symbol: "none",
        lineStyle: { color: "#6366f1", width: 2.2 },
        data: rows.map((r) =>
          r.cum_rank_ic != null ? Number(r.cum_rank_ic.toFixed(4)) : null,
        ),
      },
    ],
  };
});

const decayOption = computed(() => {
  const rows = report.value?.ic_decay || [];
  return {
    backgroundColor: "transparent",
    tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
    legend: { top: 0, textStyle: { fontSize: 11 } },
    grid: { left: 48, right: 20, top: 32, bottom: 26 },
    xAxis: { type: "category", data: rows.map((r) => `T+${r.horizon}`) },
    yAxis: { type: "value", splitLine: { lineStyle: { opacity: 0.12 } } },
    series: [
      {
        name: "RankIC 均值",
        type: "bar",
        barMaxWidth: 24,
        itemStyle: { color: "#6366f1", borderRadius: [4, 4, 0, 0] },
        data: rows.map((r) =>
          r.rank_ic_mean != null ? Number(r.rank_ic_mean.toFixed(4)) : null,
        ),
      },
      {
        name: "RankICIR",
        type: "line",
        smooth: true,
        lineStyle: { color: "#06b6d4", width: 2 },
        data: rows.map((r) =>
          r.rank_ic_ir != null ? Number(r.rank_ic_ir.toFixed(3)) : null,
        ),
      },
    ],
  };
});

const quantileCurveOption = computed(() => {
  const curves = report.value?.primary_quantile?.curves;
  if (!curves || !curves.dates?.length) return {};
  const palette = ["#00e5a0", "#38bdf8", "#94a3b8", "#fbbf24", "#ff4d6d", "#c084fc", "#fb7185", "#22d3ee", "#a3e635", "#f97316"];
  const series = Object.entries(curves.groups || {}).map(([name, vals], idx) => ({
    name,
    type: "line",
    smooth: true,
    symbol: "none",
    lineStyle: { width: idx === Object.keys(curves.groups).length - 1 ? 2.6 : 1.6, color: palette[idx % palette.length] },
    data: vals,
  }));
  series.push({
    name: "多空 (Top-Bottom)",
    type: "line",
    smooth: true,
    symbol: "none",
    lineStyle: { width: 2, type: "dashed", color: "#a5b4fc" },
    data: curves.long_short || [],
  });
  return {
    backgroundColor: "transparent",
    tooltip: { trigger: "axis" },
    legend: { top: 0, textStyle: { fontSize: 11 } },
    grid: { left: 52, right: 20, top: 34, bottom: 26 },
    xAxis: { type: "category", data: curves.dates },
    yAxis: { type: "value", scale: true, name: "净值", splitLine: { lineStyle: { opacity: 0.12 } } },
    series,
  };
});

const quantileCols = [
  { title: "分组", key: "label", width: 96 },
  {
    title: "均期收益",
    key: "mean_return",
    align: "right",
    render: (r) => h("span", { class: ["num", colorClass(r.mean_return)] }, fmtPct(r.mean_return, 2, true)),
  },
  {
    title: "相对等权超额",
    key: "mean_excess_return",
    align: "right",
    render: (r) => h("span", { class: ["num", colorClass(r.mean_excess_return)] }, fmtPct(r.mean_excess_return, 2, true)),
  },
  {
    title: "胜率",
    key: "win_rate",
    align: "right",
    render: (r) => h("span", { class: "num" }, fmtPct(r.win_rate, 1)),
  },
  {
    title: "交错末净值",
    key: "final_nav",
    align: "right",
    render: (r) => h("span", { class: "num" }, fmtNum(r.final_nav, 4)),
  },
];

onMounted(syncDates);
watch(() => [store.availableDates, store.tradeDate], syncDates);
onBeforeUnmount(() => {
  if (pollTimer) clearInterval(pollTimer);
});
</script>

<template>
  <NSpace vertical size="small">
    <NCard size="small" title="Alphalens 级单因子全周期体检（异步无 10s 限制）">
      <NGrid :cols="5" :x-gap="10" :y-gap="8">
        <NGi :span="2">
          <div class="field-lbl">待体检因子</div>
          <NSelect v-model:value="factorId" size="small" filterable :options="factorOptions" />
        </NGi>
        <NGi>
          <div class="field-lbl">决策波段</div>
          <NSelect v-model:value="decisionAt" size="small" :options="DECISION_AT_OPTIONS" />
        </NGi>
        <NGi>
          <div class="field-lbl">起始日</div>
          <NInput v-model:value="startDate" size="small" placeholder="YYYY-MM-DD" />
        </NGi>
        <NGi>
          <div class="field-lbl">截止 / 结算日</div>
          <NInput v-model:value="endDate" size="small" placeholder="YYYY-MM-DD" />
        </NGi>

        <NGi>
          <div class="field-lbl">主持有期（日）</div>
          <NSelect
            v-model:value="primaryHorizon"
            size="small"
            :options="[1, 3, 5, 10, 20].map((v) => ({ label: `T+${v}`, value: v }))"
          />
        </NGi>
        <NGi>
          <div class="field-lbl">分层组数</div>
          <NSelect
            v-model:value="quantiles"
            size="small"
            :options="[
              { label: '5 分组（推荐）', value: 5 },
              { label: '10 分组（精细）', value: 10 },
            ]"
          />
        </NGi>
        <NGi>
          <div class="field-lbl">入场价格点</div>
          <NSelect
            v-model:value="entryTiming"
            size="small"
            :options="[
              { label: 'T+1 开盘（默认）', value: 'T1_OPEN' },
              { label: 'T+1 收盘', value: 'T1_CLOSE' },
            ]"
          />
        </NGi>
        <NGi>
          <div class="field-lbl">Top-K 换手监控</div>
          <NInputNumber v-model:value="topK" size="small" :min="5" :max="200" style="width: 100%" />
        </NGi>
        <NGi style="display: flex; align-items: flex-end; gap: 8px">
          <NButton
            id="v2-run-factor-analysis-btn"
            size="small"
            type="primary"
            :loading="busy"
            @click="runAnalysis"
          >
            启动深度体检
          </NButton>
          <NButton v-if="busy" size="small" tertiary type="error" @click="cancelActive">
            取消
          </NButton>
        </NGi>
      </NGrid>

      <NSpace align="center" style="margin-top: 8px">
        <NCheckbox v-model:checked="compareNeutralized">
          同时并跑「行业 + 市值 WLS 中性化」前后对照（识别伪 Alpha 风格暴露）
        </NCheckbox>
        <NProgress
          v-if="busy && activeJob"
          type="line"
          :percentage="activeJob.progress_pct || 10"
          processing
          style="width: 240px"
        >
          {{ activeJob.stage_label }}
        </NProgress>
      </NSpace>
    </NCard>

    <NAlert v-if="errorMsg" type="error" :show-icon="false">{{ errorMsg }}</NAlert>

    <template v-if="report">
      <NCard size="small" :title="`体检总览 · ${jobResult.factor_name} (T+${report.primary_horizon})`">
        <template #header-extra>
          <NSpace size="small">
            <NTag size="small" round type="info">{{ jobResult.signal_state }}</NTag>
            <NTag size="small" round>{{ jobResult.pit_wave_tag || "—" }}</NTag>
            <NTag size="small" round>有效 {{ summary.valid_days ?? 0 }} 日 / 未到期 {{ summary.not_due_days ?? 0 }} 日</NTag>
          </NSpace>
        </template>

        <NGrid :cols="6" :x-gap="10" :y-gap="8">
          <NGi><NStatistic label="RankIC 均值" :value="fmtNum(summary.rank_ic_mean, 4)" /></NGi>
          <NGi><NStatistic label="RankICIR" :value="fmtNum(summary.rank_ic_ir, 3)" /></NGi>
          <NGi><NStatistic label="RankIC 胜率" :value="fmtPct(summary.rank_ic_win_rate, 1)" /></NGi>
          <NGi><NStatistic label="分层单调性" :value="fmtNum(summary.monotonicity_spearman, 3)" /></NGi>
          <NGi><NStatistic label="多空均收益" :value="fmtPct(summary.long_short_mean_return, 2, true)" /></NGi>
          <NGi><NStatistic label="Top-K 日换手" :value="fmtPct(summary.top_k_turnover_1d, 1)" /></NGi>
        </NGrid>
      </NCard>

      <div class="two-col">
        <NCard size="small" title="每日与累积 RankIC 时序">
          <EChartPanel
            v-if="report.primary_ic_series?.length"
            :option="icSeriesOption"
            height="240px"
          />
          <NEmpty v-else size="small" description="有效结清交易日不足（可能为短窗快照未到期）" />
        </NCard>
        <NCard size="small" title="多持有期 IC / RankICIR 衰减">
          <EChartPanel :option="decayOption" height="240px" />
        </NCard>
      </div>

      <div class="two-col">
        <NCard size="small" title="分组分层净值曲线（交错 H 资金池复利）">
          <EChartPanel
            v-if="report.primary_quantile?.curves?.dates?.length"
            :option="quantileCurveOption"
            height="260px"
          />
          <NEmpty v-else size="small" description="样本不足无法构建分组曲线" />
        </NCard>
        <NCard size="small" title="分组收益明细 & 中性化前后对照">
          <NDataTable
            size="small"
            :columns="quantileCols"
            :data="report.primary_quantile?.groups || []"
            :row-key="(r) => r.quantile"
          />
          <div v-if="jobResult.neutralized_comparison" class="neut-box">
            <div style="font-weight: 600; margin-bottom: 4px">原始 vs 行业+市值 WLS 中性化对照</div>
            <NSpace size="large">
              <span>原始 RankICIR：<b>{{ fmtNum(jobResult.neutralized_comparison.raw_summary?.rank_ic_ir, 3) }}</b></span>
              <span>中性化 RankICIR：<b>{{ fmtNum(jobResult.neutralized_comparison.neutralized_summary?.rank_ic_ir, 3) }}</b></span>
              <span>中性化单调性：<b>{{ fmtNum(jobResult.neutralized_comparison.neutralized_summary?.monotonicity_spearman, 3) }}</b></span>
            </NSpace>
          </div>
        </NCard>
      </div>
    </template>
  </NSpace>
</template>

<style scoped>
.field-lbl {
  font-size: 11px;
  color: var(--text-muted);
  margin-bottom: 3px;
}
.two-col {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 12px;
}
.neut-box {
  margin-top: 10px;
  padding: 8px 10px;
  border-radius: 8px;
  background: var(--bg-pill);
  border: 1px solid var(--border-glass);
  font-size: 12px;
}
</style>
