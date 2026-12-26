<script setup>
import { NButton, NCard, NEmpty, NSpace, NTabPane, NTabs, NTag } from "naive-ui";
import { onMounted, ref, watch } from "vue";
import { fetchFactors, fetchStrategies } from "../api/client.js";
import FactorAnalysisTab from "../components/quant/FactorAnalysisTab.vue";
import FactorCatalogTab from "../components/quant/FactorCatalogTab.vue";
import ResearchHistoryCompareTab from "../components/quant/ResearchHistoryCompareTab.vue";
import StrategyBacktestTab from "../components/quant/StrategyBacktestTab.vue";
import { useTerminalStore } from "../stores/terminal.js";

const store = useTerminalStore();

const activeTab = ref("strategy");
const catalogLoading = ref(false);
const catalogEnvelope = ref(null);
const factors = ref([]);
const holdoutPlans = ref([]);
const experiments = ref([]);
const strategies = ref([]);
const benchmarkIndices = ref([]);

const analyzeTargetFactor = ref("");
const loadedJobForStrategy = ref(null);
const historyTabRef = ref(null);

async function loadAllMeta() {
  if (!store.initialized || !store.tradeDate) {
    factors.value = [];
    holdoutPlans.value = [];
    experiments.value = [];
    strategies.value = [];
    return;
  }
  catalogLoading.value = true;
  try {
    const [fRes, sRes] = await Promise.all([
      fetchFactors({ trade_date: store.tradeDate, decision_at: "EOD_1720", page: 1, page_size: 50 }),
      fetchStrategies(),
    ]);
    store.reconcileSnapshotSeq(fRes?.snapshot_seq);
    catalogEnvelope.value = fRes;
    factors.value = Array.isArray(fRes?.factors) ? fRes.factors : [];
    holdoutPlans.value = Array.isArray(fRes?.holdout_plans) ? fRes.holdout_plans : [];
    experiments.value = Array.isArray(fRes?.experiments) ? fRes.experiments : [];
    strategies.value = Array.isArray(sRes?.items) ? sRes.items : [];
    benchmarkIndices.value = Array.isArray(sRes?.benchmark_indices)
      ? sRes.benchmark_indices
      : [];
  } finally {
    catalogLoading.value = false;
  }
}

async function reloadStrategiesOnly() {
  try {
    const sRes = await fetchStrategies();
    strategies.value = Array.isArray(sRes?.items) ? sRes.items : [];
    benchmarkIndices.value = Array.isArray(sRes?.benchmark_indices)
      ? sRes.benchmark_indices
      : [];
  } catch (_) {
    // ignore
  }
}

function handleGoAnalyze(factorId) {
  analyzeTargetFactor.value = factorId;
  activeTab.value = "analysis";
}

function handleOpenHistoryJob(job) {
  if (job?.job_type === "STRATEGY_BACKTEST" || job?.job_type === "PORTFOLIO_SIM") {
    loadedJobForStrategy.value = job;
    activeTab.value = "strategy";
  } else if (job?.job_type === "FACTOR_ANALYSIS") {
    analyzeTargetFactor.value = job.factor_id || "";
    activeTab.value = "analysis";
  }
}

function handleJobFinished() {
  historyTabRef.value?.loadJobs?.();
}

watch(
  () => [store.initialized, store.tradeDate, store.snapshotVersion],
  () => loadAllMeta(),
);

onMounted(loadAllMeta);
</script>

<template>
  <section class="page-wrap">
    <NCard size="small">
      <div class="header-bar">
        <div>
          <h2>量化因子实验室与实战策略回测终端</h2>
          <span class="sub">
            {{ factors.length }} 个原生与自定义因子 · Alphalens 全周期体检 · 五段式轮动风控策略引擎 · 单机异步存档与 K 线买卖点复盘
          </span>
        </div>
        <NSpace size="small" align="center">
          <NTag size="small" round type="info">
            seq {{ store.snapshotSeq }} · {{ store.schemaContractVersion || "—" }}
          </NTag>
          <NButton size="small" :loading="catalogLoading" @click="loadAllMeta">
            刷新工作台
          </NButton>
        </NSpace>
      </div>
    </NCard>

    <NCard v-if="!store.initialized" size="small">
      <NEmpty description="数据湖尚未初始化，请先前往左侧「运维中心」完成采集与计算。" />
    </NCard>

    <template v-else>
      <NTabs v-model:value="activeTab" type="line" animated>
        <NTabPane name="strategy" tab="实战策略回测器">
          <StrategyBacktestTab
            :factors="factors"
            :strategies="strategies"
            :benchmark-indices="benchmarkIndices"
            :external-job="loadedJobForStrategy"
            @refresh-strategies="reloadStrategiesOnly"
            @job-finished="handleJobFinished"
          />
        </NTabPane>

        <NTabPane name="catalog" tab="因子超市与自定义工坊">
          <FactorCatalogTab
            :factors="factors"
            :catalog-loading="catalogLoading"
            :catalog-envelope="catalogEnvelope"
            @refresh-catalog="loadAllMeta"
            @go-analyze="handleGoAnalyze"
          />
        </NTabPane>

        <NTabPane name="analysis" tab="单因子深度体检 (Alphalens)">
          <FactorAnalysisTab
            :factors="factors"
            :initial-factor-id="analyzeTargetFactor"
            @job-finished="handleJobFinished"
          />
        </NTabPane>

        <NTabPane name="history" tab="历史对比库与研究账本">
          <ResearchHistoryCompareTab
            ref="historyTabRef"
            :factors="factors"
            :holdout-plans="holdoutPlans"
            :experiments="experiments"
            @open-job="handleOpenHistoryJob"
            @refresh-ledger="loadAllMeta"
          />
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
}
.header-bar {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 12px;
}
.header-bar h2 {
  margin: 0;
  font-size: 16px;
}
.sub {
  font-size: 12px;
  color: var(--text-muted);
}
</style>
