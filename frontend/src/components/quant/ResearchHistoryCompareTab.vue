<script setup>
import {
  NAlert,
  NButton,
  NCard,
  NCheckbox,
  NDataTable,
  NEmpty,
  NInput,
  NModal,
  NPopconfirm,
  NSelect,
  NSpace,
  NTabPane,
  NTabs,
  NTag,
  useMessage,
} from "naive-ui";
import { computed, h, onMounted, reactive, ref } from "vue";
import {
  cancelResearchJob,
  compareResearchJobs,
  deleteResearchJob,
  fetchResearchJobDetail,
  fetchResearchJobs,
  patchResearchJob,
  runFactorAction,
} from "../../api/client.js";
import { colorClass, fmtNum, fmtPct } from "../../utils/format.js";
import EChartPanel from "../EChartPanel.vue";

const props = defineProps({
  factors: { type: Array, default: () => [] },
  holdoutPlans: { type: Array, default: () => [] },
  experiments: { type: Array, default: () => [] },
});

const emit = defineEmits(["open-job", "refresh-ledger"]);

const message = useMessage();

const subTab = ref("history");
const jobs = ref([]);
const jobsLoading = ref(false);
const typeFilter = ref(null);
const starredOnly = ref(false);
const checkedRowKeys = ref([]);
const compareBusy = ref(false);
const compareError = ref("");
const compareResult = ref(null);

// 备注编辑弹窗
const noteModalShow = ref(false);
const noteForm = reactive({ job_id: "", title: "", note: "" });

// 7 步研究流水线动作弹窗（注册留出计划 / 晋级）
const planModalShow = ref(false);
const planForm = reactive({
  factor_id: "core5_composite",
  decision_at: "EOD_1720",
  objective_key: "default_swing_alpha",
  train_end_date: "",
  validation_start_date: "",
  validation_end_date: "",
  oos_settlement_cutoff_date: "",
  planned_trial_budget: 5,
});

const JOB_TYPE_OPTIONS = [
  { label: "全部任务类型", value: null },
  { label: "实战策略回测 (STRATEGY_BACKTEST)", value: "STRATEGY_BACKTEST" },
  { label: "单因子深度体检 (FACTOR_ANALYSIS)", value: "FACTOR_ANALYSIS" },
  { label: "组合仿真 (PORTFOLIO_SIM)", value: "PORTFOLIO_SIM" },
  { label: "多因子相关性 (FACTOR_CORRELATION)", value: "FACTOR_CORRELATION" },
  { label: "事件统计 (SIGNAL_STATS)", value: "SIGNAL_STATS" },
];

function statusTagType(st) {
  if (st === "SUCCEEDED") return "success";
  if (st === "RUNNING" || st === "QUEUED") return "info";
  if (st === "CANCELLED" || st === "INTERRUPTED") return "warning";
  return "error";
}

async function loadJobs() {
  jobsLoading.value = true;
  try {
    const res = await fetchResearchJobs({
      job_type: typeFilter.value || undefined,
      starred_only: starredOnly.value ? "true" : undefined,
      page: 1,
      page_size: 50,
    });
    jobs.value = Array.isArray(res?.items) ? res.items : [];
  } catch (err) {
    message.error(err?.message || "加载历史任务库失败");
  } finally {
    jobsLoading.value = false;
  }
}

async function handleToggleStar(row) {
  try {
    await patchResearchJob(row.job_id, { is_starred: !row.is_starred });
    await loadJobs();
  } catch (err) {
    message.error(err?.message || "更新星标失败");
  }
}

function openNoteModal(row) {
  noteForm.job_id = row.job_id;
  noteForm.title = row.title || "";
  noteForm.note = row.note || "";
  noteModalShow.value = true;
}

async function saveNote() {
  try {
    await patchResearchJob(noteForm.job_id, {
      title: noteForm.title,
      note: noteForm.note,
    });
    noteModalShow.value = false;
    message.success("已更新复盘标题与笔记");
    await loadJobs();
  } catch (err) {
    message.error(err?.message || "更新失败");
  }
}

async function handleOpenJob(row) {
  try {
    const res = await fetchResearchJobDetail(row.job_id);
    if (res?.job) emit("open-job", res.job);
  } catch (err) {
    message.error(err?.message || "读取任务详情失败");
  }
}

async function handleDeleteJob(jobId) {
  try {
    await deleteResearchJob(jobId);
    message.success("已删除历史记录");
    await loadJobs();
  } catch (err) {
    message.error(err?.message || "删除失败");
  }
}

async function handleCancelJob(jobId) {
  try {
    await cancelResearchJob(jobId);
    message.info("已发送取消指令");
    await loadJobs();
  } catch (err) {
    message.error(err?.message || "取消失败");
  }
}

async function handleCompareSelected() {
  if (checkedRowKeys.value.length < 2 || checkedRowKeys.value.length > 5) {
    message.warning("请勾选 2 至 5 条已完成的策略/组合回测记录进行 A/B 对比");
    return;
  }
  compareBusy.value = true;
  compareError.value = "";
  compareResult.value = null;
  try {
    const res = await compareResearchJobs(checkedRowKeys.value);
    compareResult.value = res?.comparison || null;
  } catch (err) {
    compareError.value = err?.message || "多方案 A/B 对比失败";
  } finally {
    compareBusy.value = false;
  }
}

const compareChartOption = computed(() => {
  const c = compareResult.value;
  if (!c || !c.dates?.length) return {};
  const colors = ["#ff4d6d", "#06b6d4", "#fbbf24", "#c084fc", "#00e5a0"];
  const rawSeries = c.series || [];
  const titleCounts = new Map();
  for (const s of rawSeries) {
    titleCounts.set(s.title, (titleCounts.get(s.title) || 0) + 1);
  }
  return {
    backgroundColor: "transparent",
    tooltip: { trigger: "axis" },
    legend: { top: 0, textStyle: { fontSize: 11 } },
    grid: { left: 52, right: 20, top: 34, bottom: 26 },
    xAxis: { type: "category", data: c.dates },
    yAxis: { type: "value", scale: true, name: "共同区间归一化净值", splitLine: { lineStyle: { opacity: 0.12 } } },
    series: rawSeries.map((s, idx) => ({
      name:
        (titleCounts.get(s.title) || 0) > 1
          ? `${s.title} #${String(s.job_id || idx).slice(0, 6)}`
          : s.title,
      type: "line",
      smooth: true,
      symbol: "none",
      lineStyle: { width: 2.2, color: colors[idx % colors.length] },
      data: s.rebased_nav,
    })),
  };
});

async function handleRegisterPlan() {
  try {
    await runFactorAction({
      action: "register_plan",
      factor_id: planForm.factor_id,
      decision_at: planForm.decision_at,
      plan: {
        objective_key: planForm.objective_key,
        train_end_date: planForm.train_end_date,
        validation_start_date: planForm.validation_start_date,
        validation_end_date: planForm.validation_end_date,
        oos_settlement_cutoff_date: planForm.oos_settlement_cutoff_date,
        planned_trial_budget: Number(planForm.planned_trial_budget) || 5,
      },
    });
    planModalShow.value = false;
    message.success("预登记留出计划已落账");
    emit("refresh-ledger");
  } catch (err) {
    message.error(err?.message || "注册留出计划失败");
  }
}

const jobColumns = [
  { type: "selection" },
  {
    title: "星标",
    key: "is_starred",
    width: 52,
    align: "center",
    render: (r) =>
      h(
        NButton,
        { size: "tiny", text: true, onClick: () => handleToggleStar(r) },
        () => (r.is_starred ? "★" : "☆"),
      ),
  },
  {
    title: "标题 / 备注",
    key: "title",
    width: 240,
    render: (r) =>
      h("div", [
        h("div", { style: { fontWeight: 600 } }, r.title),
        r.note ? h("div", { class: "c-muted", style: { fontSize: "11px" } }, r.note) : null,
      ]),
  },
  { title: "类型", key: "job_type", width: 145 },
  {
    title: "状态",
    key: "status",
    width: 96,
    render: (r) =>
      h(NTag, { size: "tiny", round: true, type: statusTagType(r.status) }, () => r.status),
  },
  {
    title: "关键结果摘要",
    key: "summary",
    width: 220,
    render: (r) => {
      const s = r.summary_json || {};
      if (s.total_return != null) {
        return h(
          "span",
          { class: ["num", colorClass(s.total_return)] },
          `收益 ${fmtPct(s.total_return, 2, true)} · 夏普 ${fmtNum(s.sharpe, 2)} · 回撤 ${fmtPct(s.max_drawdown, 2)}`,
        );
      }
      if (s.rank_ic_mean != null) {
        return h(
          "span",
          { class: "num" },
          `RankIC ${fmtNum(s.rank_ic_mean, 4)} · IR ${fmtNum(s.rank_ic_ir, 3)}`,
        );
      }
      return h("span", { class: "c-muted" }, r.error_message || r.stage_label || "—");
    },
  },
  {
    title: "耗时",
    key: "elapsed_ms",
    width: 72,
    align: "right",
    render: (r) => (r.elapsed_ms != null ? `${(r.elapsed_ms / 1000).toFixed(1)}s` : "—"),
  },
  {
    title: "操作",
    key: "ops",
    width: 175,
    render: (r) =>
      h(NSpace, { size: 4 }, () => [
        r.status === "SUCCEEDED"
          ? h(
              NButton,
              { size: "tiny", type: "primary", secondary: true, onClick: () => handleOpenJob(r) },
              () => "查看",
            )
          : null,
        r.status === "RUNNING" || r.status === "QUEUED"
          ? h(
              NButton,
              { size: "tiny", type: "warning", tertiary: true, onClick: () => handleCancelJob(r.job_id) },
              () => "取消",
            )
          : null,
        h(NButton, { size: "tiny", quaternary: true, onClick: () => openNoteModal(r) }, () => "备注"),
        !["RUNNING", "QUEUED"].includes(r.status)
          ? h(
              NPopconfirm,
              { onPositiveClick: () => handleDeleteJob(r.job_id) },
              {
                trigger: () => h(NButton, { size: "tiny", tertiary: true, type: "error" }, () => "删"),
                default: () => "确认删除此条历史回测记录？",
              },
            )
          : null,
      ]),
  },
];

const compareMetricCols = [
  { title: "方案名称", key: "title", width: 200 },
  { title: "共同区间收益", key: "common_total_return", align: "right", render: (r) => h("span", { class: ["num", colorClass(r.common_total_return)] }, fmtPct(r.common_total_return, 2, true)) },
  { title: "共同区间年化", key: "common_cagr", align: "right", render: (r) => fmtPct(r.common_cagr, 2, true) },
  { title: "共同区间夏普", key: "common_sharpe", align: "right", render: (r) => fmtNum(r.common_sharpe, 2) },
  { title: "共同区间回撤", key: "common_max_drawdown", align: "right", render: (r) => fmtPct(r.common_max_drawdown, 2) },
  { title: "全期胜率", key: "full_win_rate", align: "right", render: (r) => fmtPct(r.full_win_rate, 1) },
  { title: "全期换手", key: "full_annualized_turnover", align: "right", render: (r) => fmtPct(r.full_annualized_turnover, 0) },
];

const planCols = [
  { title: "计划ID", key: "plan_id", width: 70 },
  { title: "因子ID", key: "factor_id", width: 150 },
  { title: "目标口径", key: "objective_key", width: 140 },
  { title: "训练截止", key: "train_end_date", width: 102 },
  { title: "留出窗口", key: "win", width: 180, render: (r) => `${r.validation_start_date} ~ ${r.validation_end_date}` },
  { title: "预算", key: "budget", width: 78, render: (r) => `${r.consumed_trials}/${r.planned_trial_budget}` },
  { title: "状态", key: "status", width: 130, render: (r) => h(NTag, { size: "tiny", round: true }, () => r.status) },
];

const expCols = [
  { title: "试验ID", key: "experiment_id", width: 72 },
  { title: "因子ID", key: "factor_id", width: 150 },
  { title: "阶段", key: "stage", width: 92 },
  { title: "来源", key: "sample_origin", width: 112 },
  { title: "可晋级", key: "promotion_eligible", width: 76, render: (r) => (r.promotion_eligible ? "YES" : "NO") },
  { title: "契约", key: "schema_contract_version", width: 70 },
  { title: "时间", key: "created_at", width: 170 },
];

defineExpose({ loadJobs });
onMounted(loadJobs);
</script>

<template>
  <NTabs v-model:value="subTab" type="segment" size="small">
    <NTabPane name="history" tab="历史回测库与多方案 A/B 对比">
      <NSpace vertical size="small">
        <NCard size="small">
          <div class="bar">
            <NSpace align="center" size="small">
              <NSelect
                v-model:value="typeFilter"
                size="small"
                :options="JOB_TYPE_OPTIONS"
                style="width: 240px"
                @update:value="loadJobs"
              />
              <NCheckbox v-model:checked="starredOnly" @update:checked="loadJobs">
                仅看星标收藏
              </NCheckbox>
              <NButton size="small" secondary :loading="jobsLoading" @click="loadJobs">
                刷新列表
              </NButton>
            </NSpace>
            <NSpace align="center" size="small">
              <span class="c-muted" style="font-size: 12px">
                已勾选 {{ checkedRowKeys.length }} 项（2–5 项可同图对比）
              </span>
              <NButton
                id="sa-compare-jobs-btn"
                size="small"
                type="primary"
                :disabled="checkedRowKeys.length < 2 || checkedRowKeys.length > 5"
                :loading="compareBusy"
                @click="handleCompareSelected"
              >
                同图 A/B 对比
              </NButton>
            </NSpace>
          </div>
        </NCard>

        <NAlert v-if="compareError" type="error" :show-icon="false">{{ compareError }}</NAlert>

        <NCard
          v-if="compareResult"
          size="small"
          :title="`多方案 A/B 对齐对比 (${compareResult.common_start_date} ~ ${compareResult.common_end_date} · ${compareResult.common_trading_days} 日)`"
        >
          <EChartPanel
            v-if="compareResult.dates?.length"
            :option="compareChartOption"
            height="260px"
          />
          <NDataTable
            style="margin-top: 10px"
            size="small"
            :columns="compareMetricCols"
            :data="compareResult.metrics_table || []"
            :row-key="(r) => r.job_id"
          />
        </NCard>

        <NCard size="small" :title="`历史研究存档 (${jobs.length})`">
          <NDataTable
            v-model:checked-row-keys="checkedRowKeys"
            size="small"
            :loading="jobsLoading"
            :max-height="420"
            :columns="jobColumns"
            :data="jobs"
            :row-key="(r) => r.job_id"
            :scroll-x="1050"
          />
        </NCard>
      </NSpace>
    </NTabPane>

    <NTabPane name="ledger" tab="7 步防泄漏留出计划与晋级账本">
      <NSpace vertical size="small">
        <NCard size="small" :title="`预登记留出计划 (${holdoutPlans.length})`">
          <template #header-extra>
            <NButton size="small" type="primary" @click="planModalShow = true">
              + 注册新留出计划
            </NButton>
          </template>
          <NDataTable
            v-if="holdoutPlans.length"
            size="small"
            :max-height="220"
            :columns="planCols"
            :data="holdoutPlans"
            :row-key="(r) => r.plan_id"
          />
          <NEmpty v-else size="small" description="尚未注册预登记留出计划（防多次偷看样本外）" />
        </NCard>

        <NCard size="small" :title="`不可变试验账本 (${experiments.length})`">
          <NDataTable
            v-if="experiments.length"
            size="small"
            :max-height="260"
            :columns="expCols"
            :data="experiments"
            :row-key="(r) => r.experiment_id"
          />
          <NEmpty v-else size="small" description="尚无正式研究流水线试验记录" />
        </NCard>
      </NSpace>
    </NTabPane>
  </NTabs>

  <NModal v-model:show="noteModalShow" preset="card" title="编辑历史记录标题与复盘笔记" style="width: 420px">
    <NSpace vertical size="small">
      <NInput v-model:value="noteForm.title" placeholder="任务标题" />
      <NInput v-model:value="noteForm.note" type="textarea" :rows="3" placeholder="记录策略表现、参数灵感或失效原因..." />
      <NSpace justify="end">
        <NButton size="small" type="primary" @click="saveNote">保存</NButton>
      </NSpace>
    </NSpace>
  </NModal>

  <NModal v-model:show="planModalShow" preset="card" title="注册防泄漏预登记留出计划" style="width: 460px">
    <NSpace vertical size="small">
      <NSelect
        v-model:value="planForm.factor_id"
        size="small"
        filterable
        :options="factors.map((f) => ({ label: `${f.name_cn} (${f.factor_id})`, value: f.factor_id }))"
      />
      <NInput v-model:value="planForm.objective_key" size="small" placeholder="研究目标标识 objective_key" />
      <NInput v-model:value="planForm.train_end_date" size="small" placeholder="训练截止日 YYYY-MM-DD" />
      <NInput v-model:value="planForm.validation_start_date" size="small" placeholder="留出起始日 YYYY-MM-DD" />
      <NInput v-model:value="planForm.validation_end_date" size="small" placeholder="留出截止日 YYYY-MM-DD" />
      <NInput v-model:value="planForm.oos_settlement_cutoff_date" size="small" placeholder="OOS 结算截止日 YYYY-MM-DD" />
      <NSpace justify="end">
        <NButton size="small" type="primary" @click="handleRegisterPlan">提交预登记</NButton>
      </NSpace>
    </NSpace>
  </NModal>
</template>

<style scoped>
.bar {
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
}
</style>
