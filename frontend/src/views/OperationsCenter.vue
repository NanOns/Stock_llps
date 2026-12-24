<script setup>
import {
  NAlert,
  NButton,
  NCard,
  NDataTable,
  NForm,
  NFormItem,
  NInput,
  NTabPane,
  NTabs,
  NTag,
  useMessage,
} from "naive-ui";
import { computed, h, onBeforeUnmount, onMounted, ref, watch } from "vue";
import { useRoute, useRouter } from "vue-router";
import { apiGet, apiPost } from "../api/client.js";
import { useTerminalStore } from "../stores/terminal.js";

const store = useTerminalStore();
const route = useRoute();
const router = useRouter();
const message = useMessage();

function isoOffset(days) {
  // 按北京时间（UTC+8，无夏令时）生成自然日 YYYY-MM-DD，避免 00:00–08:00 跨日偏差
  const bjMs = Date.now() + 8 * 3600 * 1000 - days * 86400 * 1000;
  return new Date(bjMs).toISOString().slice(0, 10);
}

const initStart = ref(isoOffset(45));
const initEnd = ref(isoOffset(0));
const initCodes = ref("");
const dailyEnd = ref(isoOffset(0));
const busy = ref(false);
const feedback = ref("");

const diagData = ref(null);
const runs = ref([]);
const missingSources = ref([]);
const runningAsync = ref(false);

const activeTab = computed({
  get() {
    const t = route.params.tab;
    return t === "initialize" || t === "diagnostics" ? t : "daily";
  },
  set(val) {
    store.opsTab = val;
    router.push(`/operations/${val}`);
  },
});

watch(
  () => route.params.tab,
  (t) => {
    if (t === "daily" || t === "initialize" || t === "diagnostics") {
      store.opsTab = t;
    }
  },
  { immediate: true },
);

let pollTimer = null;
let disposed = false;
function stopPolling() {
  if (pollTimer !== null) {
    clearTimeout(pollTimer);
    pollTimer = null;
  }
}
function startPolling(left = 20) {
  stopPolling();
  if (disposed) return;
  pollTimer = setTimeout(async () => {
    if (disposed) return;
    await store.loadCatalog();
    if (disposed) return;
    await refreshAll();
    if (!disposed && left > 1 && runningAsync.value) {
      startPolling(left - 1);
    }
  }, 2000);
}

const missingColumns = [
  { title: "交易日", key: "trade_date", width: 100 },
  { title: "波段", key: "wave_code", width: 80 },
  { title: "数据源", key: "source_name", width: 132 },
  {
    title: "状态",
    key: "status",
    width: 108,
    render: (row) => h(NTag, { size: "tiny", type: "warning", round: true }, () => row.status),
  },
  {
    title: "缺口原因",
    key: "missing_summary",
    ellipsis: { tooltip: true },
    render: (row) => row.missing_summary || "—",
  },
];

const runColumns = [
  { title: "ID", key: "job_run_id", width: 70, render: (row) => h("span", { class: "num" }, `#${row.job_run_id}`) },
  { title: "类型", key: "job_kind", width: 112 },
  {
    title: "状态",
    key: "status",
    width: 96,
    render: (row) =>
      h(NTag, { size: "tiny", type: row.status === "SUCCESS" ? "success" : "warning", round: true }, () => row.status),
  },
  { title: "目标日", key: "target_trade_date", width: 102, render: (row) => row.target_trade_date || "—" },
  {
    title: "快照",
    key: "snapshot_seq_after",
    width: 68,
    align: "right",
    render: (row) => h("span", { class: "num" }, row.snapshot_seq_after ?? "—"),
  },
  {
    title: "耗时",
    key: "elapsed_ms",
    width: 82,
    align: "right",
    render: (row) => h("span", { class: "num" }, row.elapsed_ms != null ? `${row.elapsed_ms}ms` : "—"),
  },
  {
    title: "摘要",
    key: "summary_text",
    ellipsis: { tooltip: true },
    render: (row) => row.summary_text || row.error_message || "—",
  },
];

let refreshCtrl = null;
async function refreshAll() {
  if (refreshCtrl) refreshCtrl.abort();
  const ctrl = new AbortController();
  refreshCtrl = ctrl;
  try {
    const [initSt, diag] = await Promise.all([
      apiGet("/api/v2/initialize/status", null, { signal: ctrl.signal }),
      apiGet("/api/v2/diagnostics", null, { signal: ctrl.signal }),
    ]);
    if (disposed || refreshCtrl !== ctrl) return;
    diagData.value = diag;
    runningAsync.value = Boolean(initSt?.running_async);
    runs.value = Array.isArray(initSt?.recent_runs) ? initSt.recent_runs : [];
    missingSources.value = Array.isArray(diag?.missing_sources)
      ? diag.missing_sources
      : [];
    if (initSt?.last_async_error) {
      feedback.value = `后台任务异常：${initSt.last_async_error}`;
    }
  } catch (err) {
    if (err?.name === "AbortError" || disposed || refreshCtrl !== ctrl) return;
    feedback.value = `状态刷新失败：${err?.message || err}`;
  }
}

async function runInit() {
  busy.value = true;
  feedback.value = "正在提交初始化任务…";
  try {
    const tsCodes = initCodes.value
      .split(/[,，\s]+/)
      .map((s) => s.trim())
      .filter(Boolean);
    const resp = await apiPost("/api/v2/initialize/run", {
      start_date: initStart.value,
      end_date: initEnd.value,
      ts_codes: tsCodes.length ? tsCodes : undefined,
      sync: false,
    });
    feedback.value = resp?.message || "初始化任务已启动";
    message.success(feedback.value);
    startPolling();
  } catch (err) {
    feedback.value = `初始化失败：${err?.message || err}`;
    message.error(feedback.value);
  } finally {
    busy.value = false;
  }
}

async function runDaily() {
  busy.value = true;
  feedback.value = "正在提交一键补日任务…";
  try {
    const resp = await apiPost("/api/v2/jobs/trigger", {
      target_end_date: dailyEnd.value,
      sync: false,
    });
    feedback.value = resp?.message || "一键补日任务已启动";
    message.success(feedback.value);
    startPolling();
  } catch (err) {
    feedback.value = `补日失败：${err?.message || err}`;
    message.error(feedback.value);
  } finally {
    busy.value = false;
  }
}

onMounted(refreshAll);
onBeforeUnmount(() => {
  disposed = true;
  stopPolling();
  refreshCtrl?.abort();
});
</script>

<template>
  <div class="ops-bento">
    <NCard size="small" title="V2 数据运维台" class="ops-ctrl">
      <NTabs v-model:value="activeTab" type="segment" size="small">
        <NTabPane name="daily" tab="补日">
          <NForm label-placement="top" size="small" class="ops-form">
            <p class="ops-hint">
              自动识别断档交易日（含跨年/长假）与 <code>wave_source_status</code> 历史缺失单源，仅定向补拉缺失来源并原子发布新快照。
            </p>
            <NFormItem label="补齐截止日期（YYYY-MM-DD）">
              <NInput v-model:value="dailyEnd" placeholder="YYYY-MM-DD" />
            </NFormItem>
            <div class="ops-btns">
              <NButton id="v2-run-daily-btn" type="primary" :loading="busy" @click="runDaily">
                一键补日（含断档与单源补缺）
              </NButton>
              <NButton @click="refreshAll">刷新</NButton>
            </div>
          </NForm>
        </NTabPane>

        <NTabPane name="initialize" tab="初始">
          <NForm label-placement="top" size="small" class="ops-form">
            <p class="ops-hint">
              在独立新库 <code>stock_a_v2</code> 与 Parquet 数据湖执行最小初始化，零触碰老库。
            </p>
            <NFormItem label="起始日期（YYYY-MM-DD）">
              <NInput v-model:value="initStart" placeholder="YYYY-MM-DD" />
            </NFormItem>
            <NFormItem label="结束日期（YYYY-MM-DD）">
              <NInput v-model:value="initEnd" placeholder="YYYY-MM-DD" />
            </NFormItem>
            <NFormItem label="股票代码池（可选）">
              <NInput
                v-model:value="initCodes"
                placeholder="输入逗号分隔的 ts_code 列表，留空表示全市场"
              />
            </NFormItem>
            <div class="ops-btns">
              <NButton id="v2-run-init-btn" type="primary" :loading="busy" @click="runInit">
                执行初始化
              </NButton>
              <NButton @click="refreshAll">刷新</NButton>
            </div>
          </NForm>
        </NTabPane>

        <NTabPane name="diagnostics" tab="诊断">
          <div class="diag-list">
            <div class="diag-tile">
              <span>目标数据库</span>
              <code class="mono">{{ diagData?.database || "stock_a_v2" }}</code>
            </div>
            <div class="diag-tile">
              <span>活跃快照</span>
              <code class="mono">{{ diagData?.active_snapshot_dir || "空湖" }}</code>
            </div>
            <div class="diag-tile">
              <span>最新交易日</span>
              <strong class="num">{{ diagData?.latest_trade_date || "—" }}</strong>
            </div>
            <div class="diag-tile">
              <span>数据湖路径</span>
              <code class="mono">{{ diagData?.lake_root || "—" }}</code>
            </div>
            <div class="diag-tile">
              <span>临时工作区</span>
              <code class="mono">{{ diagData?.work_root || "—" }}</code>
            </div>
          </div>
        </NTabPane>
      </NTabs>

      <NAlert v-if="feedback" type="info" :show-icon="false" class="ops-toast">
        {{ feedback }}
      </NAlert>
    </NCard>

    <section class="ops-right">
      <NCard size="small" title="未齐单源缺口监控（wave_source_status）">
        <template #header-extra>
          <NTag size="tiny" round :type="missingSources.length ? 'warning' : 'success'">
            {{ missingSources.length }} 项待补
          </NTag>
        </template>
        <NDataTable
          size="small"
          virtual-scroll
          :max-height="220"
          :columns="missingColumns"
          :data="missingSources"
          :row-key="(row) => `${row.trade_date}-${row.wave_code}-${row.source_name}`"
          :scroll-x="560"
        />
      </NCard>

      <NCard size="small" title="任务运行审计流水（stock.job_runs）">
        <template #header-extra>
          <NButton size="tiny" @click="refreshAll">刷新</NButton>
        </template>
        <NDataTable
          size="small"
          virtual-scroll
          :max-height="240"
          :columns="runColumns"
          :data="runs"
          :row-key="(row) => row.job_run_id"
          :scroll-x="680"
        />
      </NCard>
    </section>
  </div>
</template>

<style scoped>
.ops-bento {
  display: grid;
  grid-template-columns: 390px 1fr;
  gap: 10px;
  flex: 1;
  min-height: 0;
  overflow: auto;
  padding-bottom: 10px;
}
.ops-form {
  display: flex;
  flex-direction: column;
  gap: 6px;
  margin-top: 8px;
}
.ops-hint {
  margin: 0 0 8px 0;
  font-size: 12.5px;
  color: var(--text-secondary);
  line-height: 1.6;
}
.ops-btns {
  display: flex;
  gap: 8px;
  margin-top: 4px;
}
.diag-list {
  display: flex;
  flex-direction: column;
  gap: 8px;
  margin-top: 8px;
}
.diag-tile {
  padding: 10px 12px;
  border-radius: 10px;
  background: var(--bg-pill);
  display: flex;
  flex-direction: column;
  gap: 3px;
  font-size: 12px;
}
.diag-tile span {
  font-size: 11px;
  color: var(--text-muted);
}
.ops-toast {
  margin-top: 12px;
}
.ops-right {
  display: flex;
  flex-direction: column;
  gap: 10px;
  min-width: 0;
}
</style>
