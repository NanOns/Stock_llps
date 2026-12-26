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
  NInput,
  NInputNumber,
  NPopconfirm,
  NRadioButton,
  NRadioGroup,
  NSelect,
  NSpace,
  NTabPane,
  NTabs,
  NTag,
  useMessage,
} from "naive-ui";
import { computed, h, onBeforeUnmount, onMounted, reactive, ref } from "vue";
import { useRouter } from "vue-router";
import {
  createCustomFactor,
  deleteCustomFactor,
  fetchCustomFactors,
  fetchResearchJobDetail,
  runFactorAction,
  submitResearchJob,
  validateCustomFactor,
} from "../../api/client.js";
import { useTerminalStore } from "../../stores/terminal.js";
import { fmtNum } from "../../utils/format.js";
import EChartPanel from "../EChartPanel.vue";

const props = defineProps({
  factors: { type: Array, default: () => [] },
  catalogLoading: { type: Boolean, default: false },
  catalogEnvelope: { type: Object, default: null },
});

const emit = defineEmits(["refresh-catalog", "go-analyze"]);

const store = useTerminalStore();
const router = useRouter();
const message = useMessage();

const groupFilter = ref("ALL");
const keyword = ref("");
const selectedFactorId = ref("core5_composite");
const rightSubTab = ref("evaluate");

// 即时评估状态
const evalDecisionAt = ref("EOD_1720");
const evalTopK = ref(30);
const evalNeutralize = ref(false);
const evalStrictPit = ref(false);
const evalBusy = ref(false);
const evalError = ref("");
const evalResult = ref(null);

// 自定义因子状态
const availableFields = ref([]);
const supportedFunctions = ref({});
const customForm = reactive({
  factor_id: "custom_my_alpha",
  name_cn: "",
  group_cn: "自定义因子",
  description_cn: "",
  def_kind: "EXPRESSION",
  direction: 1,
  formula_expr: "0.5 * cs_rank(rps20) + 0.5 * cs_rank(factor('val_ep_ttm'))",
  standardize: "RANK_0_100",
  weighting: "EQUAL",
  missing_policy: "STRICT_INTERSECTION",
  min_coverage: 0.8,
  orthogonalize: false,
  icir_lookback_sessions: 20,
  icir_forward_horizon: 5,
  components: [
    { factor_id: "val_ep_ttm", direction: 1, weight: 1 },
    { factor_id: "mom_rps20_accel", direction: 1, weight: 1 },
  ],
});
const customCheckMsg = ref(null);
const customError = ref("");
const customBusy = ref(false);

// 多因子相关性热力图状态
const corrSelectedIds = ref(["core5_lt_amihud_20", "val_ep_ttm", "val_bp_inv_pb", "mom_rps20_accel"]);
const corrStartDate = ref("");
const corrEndDate = ref("");
const corrHorizon = ref(5);
const corrBusy = ref(false);
const corrError = ref("");
const corrResult = ref(null);
let corrTimer = null;

const DECISION_AT_OPTIONS = [
  { label: "EOD_1720（纯 W1 盘后 17:20）", value: "EOD_1720" },
  { label: "EVENING_2110（晚间 W2+W4）", value: "EVENING_2110" },
  { label: "NEXT_OPEN_0905（次晨 W3 全维）", value: "NEXT_OPEN_0905" },
];

const groups = computed(() => {
  const s = new Set();
  for (const f of props.factors) {
    s.add(f.group_cn || "基准核心");
  }
  return ["ALL", ...Array.from(s)];
});

const filteredFactors = computed(() => {
  const q = keyword.value.trim().toLowerCase();
  return props.factors.filter((f) => {
    const g = f.group_cn || "基准核心";
    if (groupFilter.value !== "ALL" && g !== groupFilter.value) return false;
    if (!q) return true;
    return (
      String(f.factor_id || "").toLowerCase().includes(q) ||
      String(f.name_cn || "").toLowerCase().includes(q) ||
      String(f.description_cn || "").toLowerCase().includes(q)
    );
  });
});

const selectedFactorSpec = computed(
  () => props.factors.find((f) => f.factor_id === selectedFactorId.value) || null,
);

const factorOptions = computed(() =>
  props.factors.map((f) => ({
    label: `${f.name_cn || f.factor_id} (${f.factor_id})`,
    value: f.factor_id,
  })),
);

function signalStateTagType(st) {
  if (st === "READY") return "success";
  if (st === "WARMUP_NOT_READY" || st === "PARTIAL_WARMUP") return "warning";
  if (st === "LEGALLY_EMPTY") return "info";
  return "default";
}

function isCustomFactor(fid) {
  return String(fid || "").startsWith("custom_");
}

function selectFactorRow(row) {
  selectedFactorId.value = row.factor_id;
  if (row.minimum_decision_at) evalDecisionAt.value = row.minimum_decision_at;
}

async function loadDslMetadata() {
  try {
    const res = await fetchCustomFactors();
    availableFields.value = Array.isArray(res?.available_fields) ? res.available_fields : [];
    supportedFunctions.value = res?.supported_functions || {};
  } catch (_) {
    // 非阻塞
  }
}

async function evaluateSelectedFactor() {
  if (!store.initialized || !store.tradeDate || !selectedFactorId.value) return;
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
    if (evalNeutralize.value) payload.neutralize = { industry: true, size: true };
    const res = await runFactorAction(payload);
    evalResult.value = res;
  } catch (err) {
    evalResult.value = null;
    evalError.value = err?.message || "即时评估失败";
  } finally {
    evalBusy.value = false;
  }
}

function jumpToScreen() {
  if (!selectedFactorId.value) return;
  router.push({
    path: "/stocks",
    query: { factor_id: selectedFactorId.value, decision_at: evalDecisionAt.value },
  });
}

function insertToken(token) {
  customForm.formula_expr = `${customForm.formula_expr ? `${customForm.formula_expr} ` : ""}${token}`;
}

function addCompositeRow() {
  if (customForm.components.length >= 15) return;
  const unused = props.factors.find(
    (f) => !customForm.components.some((c) => c.factor_id === f.factor_id),
  );
  customForm.components.push({
    factor_id: unused?.factor_id || props.factors[0]?.factor_id || "val_ep_ttm",
    direction: 1,
    weight: 1,
  });
}

function removeCompositeRow(idx) {
  if (customForm.components.length <= 2) return;
  customForm.components.splice(idx, 1);
}

function buildCustomPayload() {
  const base = {
    factor_id: customForm.factor_id.trim(),
    name_cn: customForm.name_cn.trim() || customForm.factor_id.trim(),
    group_cn: customForm.group_cn.trim() || "自定义因子",
    description_cn: customForm.description_cn.trim(),
    def_kind: customForm.def_kind,
    direction: Number(customForm.direction) === -1 ? -1 : 1,
  };
  if (customForm.def_kind === "EXPRESSION") {
    base.formula_expr = customForm.formula_expr.trim();
  } else {
    base.composite_spec = {
      components: customForm.components.map((c) => ({
        factor_id: c.factor_id,
        direction: Number(c.direction) === -1 ? -1 : 1,
        weight: Number(c.weight) > 0 ? Number(c.weight) : 1,
      })),
      standardize: customForm.standardize,
      weighting: customForm.weighting,
      missing_policy: customForm.missing_policy,
      min_coverage: Number(customForm.min_coverage) || 0.8,
      orthogonalize: customForm.orthogonalize,
      icir_lookback_sessions: Number(customForm.icir_lookback_sessions) || 20,
      icir_forward_horizon: Number(customForm.icir_forward_horizon) || 5,
    };
  }
  return base;
}

async function handleValidateCustom() {
  customBusy.value = true;
  customError.value = "";
  customCheckMsg.value = null;
  try {
    const res = await validateCustomFactor(buildCustomPayload());
    customCheckMsg.value = res;
    message.success(
      `校验通过 · 最低波段 ${res.minimum_decision_at} · 预热 ${res.warmup_sessions} 日`,
    );
  } catch (err) {
    customError.value = err?.message || "自定义因子校验失败";
  } finally {
    customBusy.value = false;
  }
}

async function handleCreateCustom() {
  customBusy.value = true;
  customError.value = "";
  try {
    const payload = buildCustomPayload();
    await createCustomFactor(payload);
    message.success(`自定义因子 ${payload.factor_id} 已保存并全域生效`);
    selectedFactorId.value = payload.factor_id;
    emit("refresh-catalog");
    rightSubTab.value = "evaluate";
  } catch (err) {
    customError.value = err?.message || "保存自定义因子失败";
  } finally {
    customBusy.value = false;
  }
}

async function handleDeleteCustom(fid) {
  try {
    await deleteCustomFactor(fid);
    message.success(`已删除自定义因子 ${fid}`);
    emit("refresh-catalog");
  } catch (err) {
    message.error(err?.message || "删除失败");
  }
}

async function runCorrelationJob() {
  if (corrSelectedIds.value.length < 2) {
    message.warning("请至少选择 2 个因子计算相关性矩阵");
    return;
  }
  const dates = store.availableDates || [];
  const start = corrStartDate.value || dates[0];
  const end = corrEndDate.value || store.tradeDate || dates[dates.length - 1];
  if (!start || !end) {
    message.warning("当前快照缺少有效交易日范围");
    return;
  }
  corrBusy.value = true;
  corrError.value = "";
  corrResult.value = null;
  if (corrTimer) clearInterval(corrTimer);
  try {
    const sub = await submitResearchJob({
      job_type: "FACTOR_CORRELATION",
      title: `多因子相关性 (${corrSelectedIds.value.length} 项)`,
      request: {
        factor_ids: corrSelectedIds.value,
        start_date: start,
        end_date: end,
        as_of_date: end,
        horizon: Number(corrHorizon.value) || 5,
        include_ic_corr: true,
      },
    });
    const jid = sub?.job?.job_id;
    corrTimer = setInterval(async () => {
      try {
        const d = await fetchResearchJobDetail(jid);
        const job = d?.job;
        if (!job) return;
        if (job.status === "SUCCEEDED") {
          clearInterval(corrTimer);
          corrTimer = null;
          corrResult.value = job.result_json?.correlation || null;
          corrBusy.value = false;
        } else if (["FAILED", "CANCELLED", "INTERRUPTED"].includes(job.status)) {
          clearInterval(corrTimer);
          corrTimer = null;
          corrError.value = job.error_message || `任务结束：${job.status}`;
          corrBusy.value = false;
        }
      } catch (e) {
        clearInterval(corrTimer);
        corrTimer = null;
        corrError.value = e?.message || "轮询任务状态失败";
        corrBusy.value = false;
      }
    }, 800);
  } catch (err) {
    corrError.value = err?.message || "提交相关性任务失败";
    corrBusy.value = false;
  }
}

const corrHeatmapOption = computed(() => {
  const c = corrResult.value;
  if (!c || !Array.isArray(c.factor_ids)) return {};
  const labels = c.factor_names || c.factor_ids;
  const mat = c.rank_corr_matrix || [];
  const data = [];
  for (let i = 0; i < labels.length; i++) {
    for (let j = 0; j < labels.length; j++) {
      const v = mat[i]?.[j];
      data.push([j, i, v != null ? Number(Number(v).toFixed(3)) : "-"]);
    }
  }
  return {
    backgroundColor: "transparent",
    tooltip: { position: "top" },
    grid: { left: 118, right: 36, top: 20, bottom: 98 },
    xAxis: { type: "category", data: labels, axisLabel: { rotate: 28, fontSize: 11 } },
    yAxis: { type: "category", data: labels, axisLabel: { fontSize: 11 } },
    visualMap: {
      min: -1,
      max: 1,
      calculable: true,
      orient: "horizontal",
      left: "center",
      bottom: 0,
      inRange: { color: ["#00e5a0", "#1e293b", "#ff4d6d"] },
    },
    series: [
      {
        name: "截面秩相关",
        type: "heatmap",
        data,
        label: { show: true, fontSize: 11 },
      },
    ],
  };
});

const catalogColumns = [
  {
    title: "因子名称 / ID",
    key: "factor_id",
    width: 210,
    render: (row) =>
      h("div", [
        h("div", { style: { fontWeight: 600 } }, row.name_cn || row.factor_id),
        h("div", { class: "mono c-muted", style: { fontSize: "11px" } }, row.factor_id),
      ]),
  },
  {
    title: "维度",
    key: "group_cn",
    width: 90,
    render: (row) =>
      h(
        NTag,
        { size: "tiny", round: true, type: isCustomFactor(row.factor_id) ? "success" : "info" },
        () => row.group_cn || "基准核心",
      ),
  },
  {
    title: "波段",
    key: "minimum_decision_at",
    width: 112,
    render: (row) => h("span", { class: "mono", style: { fontSize: "11px" } }, row.minimum_decision_at),
  },
  {
    title: "预热",
    key: "warmup_sessions",
    width: 58,
    align: "right",
    render: (row) => h("span", { class: "num" }, `${row.warmup_sessions ?? 0}日`),
  },
  {
    title: "操作",
    key: "actions",
    width: 116,
    render: (row) =>
      h(NSpace, { size: 4 }, () => [
        h(
          NButton,
          {
            size: "tiny",
            secondary: true,
            type: "primary",
            onClick: (e) => {
              e.stopPropagation();
              emit("go-analyze", row.factor_id);
            },
          },
          () => "体检",
        ),
        isCustomFactor(row.factor_id)
          ? h(
              NPopconfirm,
              { onPositiveClick: () => handleDeleteCustom(row.factor_id) },
              {
                trigger: () =>
                  h(
                    NButton,
                    {
                      size: "tiny",
                      tertiary: true,
                      type: "error",
                      onClick: (e) => e.stopPropagation(),
                    },
                    () => "删",
                  ),
                default: () => `确认删除自定义因子 ${row.factor_id}？`,
              },
            )
          : null,
      ]),
  },
];

const evalCols = [
  { title: "排名", key: "factor_rank", width: 58, align: "right" },
  {
    title: "代码",
    key: "ts_code",
    width: 105,
    render: (r) => h("span", { class: "mono" }, r.ts_code),
  },
  {
    title: "因子原值",
    key: "factor_value",
    width: 96,
    align: "right",
    render: (r) => h("span", { class: "num" }, fmtNum(r.factor_value, 4)),
  },
  {
    title: "中性化值",
    key: "neutralized_value",
    width: 96,
    align: "right",
    render: (r) => h("span", { class: "num" }, fmtNum(r.neutralized_value, 4)),
  },
];

onMounted(() => {
  loadDslMetadata();
  const dates = store.availableDates || [];
  if (dates.length) {
    corrStartDate.value = dates[0];
    corrEndDate.value = store.tradeDate || dates[dates.length - 1];
  }
});

onBeforeUnmount(() => {
  if (corrTimer) clearInterval(corrTimer);
});
</script>

<template>
  <div class="catalog-layout">
    <NCard size="small" :title="`因子超市 (${filteredFactors.length} / ${factors.length})`">
      <template #header-extra>
        <NInput
          v-model:value="keyword"
          size="tiny"
          clearable
          placeholder="搜名称 / ID / 说明..."
          style="width: 190px"
        />
      </template>

      <NSpace size="small" style="margin-bottom: 10px" wrap>
        <NTag
          v-for="g in groups"
          :key="g"
          size="small"
          round
          checkable
          :checked="groupFilter === g"
          @update:checked="() => (groupFilter = g)"
        >
          {{ g === "ALL" ? "全部维度" : g }}
        </NTag>
      </NSpace>

      <NDataTable
        size="small"
        :max-height="510"
        :loading="catalogLoading"
        :columns="catalogColumns"
        :data="filteredFactors"
        :row-key="(r) => r.factor_id"
        :row-props="
          (r) => ({
            style: {
              cursor: 'pointer',
              background:
                selectedFactorId === r.factor_id ? 'rgba(99, 102, 241, 0.16)' : undefined,
            },
            onClick: () => selectFactorRow(r),
          })
        "
        :scroll-x="600"
      />
    </NCard>

    <NCard size="small">
      <NTabs v-model:value="rightSubTab" type="segment" size="small">
        <NTabPane name="evaluate" tab="详情与即时评估">
          <div v-if="selectedFactorSpec" class="spec-box">
            <div style="font-weight: 700; font-size: 14px">
              {{ selectedFactorSpec.name_cn }}
              <span class="mono c-muted" style="font-size: 12px; margin-left: 6px">
                {{ selectedFactorSpec.factor_id }}
              </span>
            </div>
            <div v-if="selectedFactorSpec.description_cn" class="c-muted" style="margin-top: 4px">
              {{ selectedFactorSpec.description_cn }}
            </div>
            <div
              v-if="selectedFactorSpec.formula_display"
              class="mono"
              style="margin-top: 6px; font-size: 11px; color: var(--accent-text)"
            >
              公式：{{ selectedFactorSpec.formula_display }}
            </div>
          </div>

          <NForm label-placement="left" label-width="84" size="small" style="margin-top: 10px">
            <NFormItem label="决策波段">
              <NSelect v-model:value="evalDecisionAt" :options="DECISION_AT_OPTIONS" />
            </NFormItem>
            <NFormItem label="Top-K">
              <NSpace align="center">
                <NInputNumber v-model:value="evalTopK" :min="1" :max="300" style="width: 110px" />
                <NCheckbox v-model:checked="evalNeutralize">行业+规模 WLS 中性化</NCheckbox>
                <NCheckbox v-model:checked="evalStrictPit">严格 PIT</NCheckbox>
              </NSpace>
            </NFormItem>
            <NSpace>
              <NButton
                id="sa-eval-factor-btn"
                type="primary"
                size="small"
                :loading="evalBusy"
                @click="evaluateSelectedFactor"
              >
                运行当日截面评估
              </NButton>
              <NButton size="small" secondary @click="emit('go-analyze', selectedFactorId)">
                去 Alphalens 深度体检 →
              </NButton>
              <NButton size="small" tertiary @click="jumpToScreen">去选股台筛选 →</NButton>
            </NSpace>
          </NForm>

          <NAlert v-if="evalError" type="error" :show-icon="false" style="margin-top: 8px">
            {{ evalError }}
          </NAlert>

          <div v-if="evalResult" style="margin-top: 10px">
            <NSpace size="small" style="margin-bottom: 8px">
              <NTag size="small" round :type="signalStateTagType(evalResult.signal_state)">
                {{ evalResult.signal_state }}
              </NTag>
              <NTag size="small" round>{{ evalResult.pit_wave_tag || "—" }}</NTag>
              <NTag v-if="evalResult.state_reason" size="small" type="warning" round>
                {{ evalResult.state_reason }}
              </NTag>
            </NSpace>
            <NDataTable
              v-if="evalResult.events?.length"
              size="small"
              :max-height="270"
              :columns="evalCols"
              :data="evalResult.events"
              :row-key="(r) => `${r.trade_date}-${r.ts_code}`"
            />
            <NEmpty v-else size="small" description="当日无有效因子事件（可能预热不足或全空）" />
          </div>
        </NTabPane>

        <NTabPane name="builder" tab="自定义公式 / 多因子合成">
          <NForm label-placement="left" label-width="88" size="small">
            <NFormItem label="定义模式">
              <NRadioGroup v-model:value="customForm.def_kind" size="small">
                <NRadioButton value="EXPRESSION">安全公式 DSL</NRadioButton>
                <NRadioButton value="COMPOSITE">可视化多因子合成</NRadioButton>
              </NRadioGroup>
            </NFormItem>
            <NFormItem label="因子 ID">
              <NInput
                v-model:value="customForm.factor_id"
                placeholder="必须以 custom_ 开头，如 custom_trend_val"
              />
            </NFormItem>
            <NFormItem label="中文名称">
              <NInput v-model:value="customForm.name_cn" placeholder="如：趋势低估精选因子" />
            </NFormItem>

            <template v-if="customForm.def_kind === 'EXPRESSION'">
              <NFormItem label="DSL 表达式">
                <NInput
                  v-model:value="customForm.formula_expr"
                  type="textarea"
                  :rows="3"
                  placeholder="支持 cs_rank / cs_zscore / ts_mean / ts_delta / factor('id') 等，严禁负数未来窗"
                />
              </NFormItem>
              <div class="helper-chips">
                <span class="c-muted" style="font-size: 11px">
                  快捷插入（{{ availableFields.length }} 白名单字段 /
                  {{ Object.values(supportedFunctions).flat().length }} 函数）：
                </span>
                <NButton
                  v-for="tk in ['cs_rank(', 'cs_zscore(', 'ts_mean(', 'ts_delta(', 'factor(\'val_ep_ttm\')', 'rps20', 'pe_ttm', 'pb', 'flow_5d_ratio']"
                  :key="tk"
                  size="tiny"
                  quaternary
                  @click="insertToken(tk)"
                >
                  {{ tk }}
                </NButton>
              </div>
            </template>

            <template v-else>
              <NFormItem label="标准化/加权">
                <NSpace>
                  <NSelect
                    v-model:value="customForm.standardize"
                    style="width: 140px"
                    :options="[
                      { label: '0-100 中秩', value: 'RANK_0_100' },
                      { label: 'MAD Z-Score', value: 'ZSCORE_MAD' },
                    ]"
                  />
                  <NSelect
                    v-model:value="customForm.weighting"
                    style="width: 155px"
                    :options="[
                      { label: '等权 EQUAL', value: 'EQUAL' },
                      { label: '手动权重 MANUAL', value: 'MANUAL' },
                      { label: '滚动 ICIR 动态加权', value: 'ROLLING_ICIR' },
                    ]"
                  />
                  <NCheckbox v-model:checked="customForm.orthogonalize">施密特正交化</NCheckbox>
                </NSpace>
              </NFormItem>
              <NFormItem label="缺失策略">
                <NSpace>
                  <NSelect
                    v-model:value="customForm.missing_policy"
                    style="width: 185px"
                    :options="[
                      { label: '严格共同交集', value: 'STRICT_INTERSECTION' },
                      { label: '达最低覆盖重归一', value: 'MIN_COVERAGE_RENORM' },
                    ]"
                  />
                  <NInputNumber
                    v-if="customForm.missing_policy === 'MIN_COVERAGE_RENORM'"
                    v-model:value="customForm.min_coverage"
                    :min="0.2"
                    :max="1"
                    :step="0.1"
                    style="width: 96px"
                  />
                </NSpace>
              </NFormItem>
              <div class="comp-list">
                <div
                  v-for="(comp, idx) in customForm.components"
                  :key="idx"
                  class="comp-row"
                >
                  <NSelect
                    v-model:value="comp.factor_id"
                    size="small"
                    filterable
                    :options="factorOptions"
                    style="flex: 1"
                  />
                  <NSelect
                    v-model:value="comp.direction"
                    size="small"
                    style="width: 78px"
                    :options="[
                      { label: '+正向', value: 1 },
                      { label: '-负向', value: -1 },
                    ]"
                  />
                  <NInputNumber
                    v-if="customForm.weighting === 'MANUAL'"
                    v-model:value="comp.weight"
                    size="small"
                    :min="0.1"
                    :step="0.5"
                    style="width: 82px"
                  />
                  <NButton
                    size="tiny"
                    tertiary
                    type="error"
                    :disabled="customForm.components.length <= 2"
                    @click="removeCompositeRow(idx)"
                  >
                    移
                  </NButton>
                </div>
                <NButton size="tiny" dashed @click="addCompositeRow">+ 添加组件因子</NButton>
              </div>
            </template>

            <NSpace style="margin-top: 10px">
              <NButton size="small" secondary :loading="customBusy" @click="handleValidateCustom">
                静态校验与波段推导
              </NButton>
              <NButton
                id="sa-save-custom-factor-btn"
                size="small"
                type="primary"
                :loading="customBusy"
                @click="handleCreateCustom"
              >
                保存并注册至全域
              </NButton>
            </NSpace>
          </NForm>

          <NAlert v-if="customError" type="error" :show-icon="false" style="margin-top: 8px">
            {{ customError }}
          </NAlert>
          <NAlert
            v-if="customCheckMsg"
            type="success"
            :show-icon="false"
            style="margin-top: 8px"
          >
            校验通过 · 最低决策波段：<b>{{ customCheckMsg.minimum_decision_at }}</b> · 预热：
            <b>{{ customCheckMsg.warmup_sessions }}</b> 日 · 依赖列：
            {{ (customCheckMsg.required_fields || []).map((f) => f.column).join(", ") }}
          </NAlert>
        </NTabPane>

        <NTabPane name="correlation" tab="多因子相关性矩阵">
          <NSpace vertical size="small">
            <NSelect
              v-model:value="corrSelectedIds"
              multiple
              filterable
              size="small"
              placeholder="选择 2-12 个因子计算截面秩相关"
              :options="factorOptions"
            />
            <NSpace size="small" align="center">
              <NInput v-model:value="corrStartDate" size="small" placeholder="起始日" style="width: 120px" />
              <NInput v-model:value="corrEndDate" size="small" placeholder="截止日" style="width: 120px" />
              <NInputNumber v-model:value="corrHorizon" size="small" :min="1" :max="20" style="width: 90px" />
              <NButton size="small" type="primary" :loading="corrBusy" @click="runCorrelationJob">
                计算相关性热力图
              </NButton>
            </NSpace>
            <NAlert v-if="corrError" type="error" :show-icon="false">{{ corrError }}</NAlert>
            <EChartPanel
              v-if="corrResult"
              :option="corrHeatmapOption"
              height="360px"
            />
            <NAlert
              v-if="corrResult?.high_corr_pairs?.length"
              type="warning"
              :show-icon="false"
            >
              高共线性提醒（|RankCorr| ≥ 0.60）：
              {{
                corrResult.high_corr_pairs
                  .map((p) => `${p.factor_a} ↔ ${p.factor_b} (${Number(p.rank_corr).toFixed(2)})`)
                  .join("；")
              }}
            </NAlert>
          </NSpace>
        </NTabPane>
      </NTabs>
    </NCard>
  </div>
</template>

<style scoped>
.catalog-layout {
  display: grid;
  grid-template-columns: 1.05fr 1fr;
  gap: 12px;
}
.spec-box {
  padding: 10px 12px;
  border-radius: 8px;
  background: var(--bg-pill);
  border: 1px solid var(--border-glass);
}
.helper-chips {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 4px;
  margin-bottom: 8px;
}
.comp-list {
  display: flex;
  flex-direction: column;
  gap: 6px;
  margin-bottom: 8px;
}
.comp-row {
  display: flex;
  gap: 6px;
  align-items: center;
}
</style>
