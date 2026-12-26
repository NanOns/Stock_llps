<script setup>
import {
  NAlert,
  NButton,
  NCard,
  NCheckbox,
  NDataTable,
  NForm,
  NFormItem,
  NInput,
  NSelect,
  NSpace,
  NTabPane,
  NTabs,
  NTag,
  useMessage,
} from "naive-ui";
import { computed, h, onBeforeUnmount, onMounted, ref, watch } from "vue";
import { useRoute, useRouter } from "vue-router";
import {
  apiGet,
  apiPost,
  exportPersonalAssets,
  restorePersonalAssets,
} from "../api/client.js";
import { useTerminalStore } from "../stores/terminal.js";

const store = useTerminalStore();
const route = useRoute();
const router = useRouter();
const message = useMessage();

function isoOffset(days) {
  const bjMs = Date.now() + 8 * 3600 * 1000 - days * 86400 * 1000;
  return new Date(bjMs).toISOString().slice(0, 10);
}

function fmtBytes(b) {
  if (b === null || b === undefined || !Number.isFinite(Number(b))) return "—";
  const n = Number(b);
  if (n >= 1024 ** 3) return `${(n / 1024 ** 3).toFixed(2)} GB`;
  if (n >= 1024 ** 2) return `${(n / 1024 ** 2).toFixed(1)} MB`;
  if (n >= 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${n} B`;
}

const initStart = ref(isoOffset(45));
const initEnd = ref(isoOffset(0));
const initCodes = ref("");
// 闭合 P1-36：默认开启申万/扩展波段/按股财报筹码域，避免产残缺湖
const initFetchSw = ref(true);
const initExtendedWaves = ref(true);
const initStockDomains = ref(true);
const userConfirmedG3 = ref(false);

const initSpanDays = computed(() => {
  if (!initStart.value || !initEnd.value) return 0;
  const s = Date.parse(`${initStart.value}T00:00:00Z`);
  const e = Date.parse(`${initEnd.value}T00:00:00Z`);
  if (!Number.isFinite(s) || !Number.isFinite(e) || e < s) return 0;
  return Math.round((e - s) / 86400000);
});
const needsG3Confirm = computed(() => initSpanDays.value > 120);

const dailyEnd = ref(isoOffset(0));
const dailyExtendedWaves = ref(true);
const dailyStockDomains = ref(true);

const busy = ref(false);
const planBusy = ref(false);
const feedback = ref("");

const diagData = ref(null);
const lineageData = ref(null);
const lineageError = ref("");
const lineageLoading = ref(false);
const lineageSymbol = ref("");
const planData = ref(null);
const initStatusData = ref(null);
const runs = ref([]);
const missingSources = ref([]);
const runningAsync = ref(false);
const pollingActive = ref(false);

// 轻量个人研究资产备份与恢复状态（/api/v2/assets/backup|restore）
const backupBusy = ref(false);
const restoreBusy = ref(false);
const backupExportInfo = ref(null);
const restoreJsonText = ref("");
const restoreConflictMode = ref("SKIP");
const restoreResult = ref(null);
const restoreError = ref("");

const expectedContractVer = computed(
  () =>
    initStatusData.value?.expected_schema_contract_version ||
    diagData.value?.schema_contract_version ||
    "v3.1",
);

async function handleExportAssets() {
  backupBusy.value = true;
  restoreError.value = "";
  try {
    const res = await exportPersonalAssets();
    backupExportInfo.value = res;
    const text = JSON.stringify(res, null, 2);
    restoreJsonText.value = text;
    // 触发本地 JSON 备份文件下载
    const blob = new Blob([text], { type: "application/json;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `stock_a_v2_assets_backup_${isoOffset(0)}.json`;
    a.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
    const c = res?.counts || {};
    message.success(
      `个人资产已导出：自选 ${c.user_watchlist ?? 0} 条 / 观察池 ${c.watch_pool ?? 0} 条 / 笔记 ${c.watch_notes ?? 0} 条`,
    );
  } catch (err) {
    const msg = err?.message || "导出个人资产失败";
    restoreError.value = msg;
    message.error(msg);
  } finally {
    backupBusy.value = false;
  }
}

function handleBackupFileChange(ev) {
  const input = ev?.target;
  const file = input?.files?.[0];
  if (!file) return;
  const reader = new FileReader();
  reader.onload = () => {
    restoreJsonText.value = String(reader.result || "");
    restoreResult.value = null;
    restoreError.value = "";
    message.info(`已载入备份文件：${file.name}`);
  };
  reader.onerror = () => {
    restoreError.value = "读取本地备份文件失败";
  };
  reader.readAsText(file, "utf-8");
  if (input) input.value = "";
}

async function handleRestoreAssets(dryRun = true) {
  restoreError.value = "";
  restoreResult.value = null;
  const rawText = restoreJsonText.value.trim();
  if (!rawText) {
    restoreError.value = "请先导出、载入或粘贴个人资产备份 JSON";
    return;
  }
  let parsed;
  try {
    parsed = JSON.parse(rawText);
  } catch (err) {
    restoreError.value = `JSON 格式解析失败：${err?.message || err}`;
    return;
  }
  restoreBusy.value = true;
  try {
    const res = await restorePersonalAssets({
      backup: parsed,
      conflict_mode: restoreConflictMode.value,
      dry_run: dryRun,
      verify_checksum: true,
    });
    restoreResult.value = res;
    const s = res?.summary || {};
    const label = dryRun ? "干跑校验预览通过" : "个人资产事务恢复完成";
    message.success(
      `${label}：自选 +${s.user_watchlist?.inserted ?? 0} / 观察池 +${s.watch_pool?.inserted ?? 0} / 笔记 +${s.watch_notes?.inserted ?? 0}`,
    );
  } catch (err) {
    const msg = err?.message || "恢复个人资产失败";
    restoreError.value = msg;
    message.error(msg);
  } finally {
    restoreBusy.value = false;
  }
}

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
  pollingActive.value = false;
  if (pollTimer !== null) {
    clearTimeout(pollTimer);
    pollTimer = null;
  }
}

// 闭合 P1-12：废除 40s 固定硬停，由 runningAsync / active_job_status 驱动持续轮询，完成或卸载即停
function startPolling(delayMs = 2500) {
  stopPolling();
  if (disposed) return;
  pollingActive.value = true;
  pollTimer = setTimeout(async () => {
    if (disposed) return;
    await refreshAll();
    if (disposed) return;
    const activeJob =
      runningAsync.value ||
      ["RUNNING", "VERIFYING_GATE"].includes(initStatusData.value?.active_job_status);
    if (activeJob) {
      startPolling(3000);
    } else {
      pollingActive.value = false;
      await store.loadCatalog();
    }
  }, delayMs);
}

function runStatusTagType(st) {
  if (st === "SUCCESS") return "success";
  if (st === "VERIFYING_GATE" || st === "RUNNING") return "info";
  if (st === "FAILED") return "error";
  return "warning";
}

const missingColumns = [
  { title: "交易日", key: "trade_date", width: 100 },
  { title: "波段", key: "wave_code", width: 92 },
  { title: "数据源", key: "source_name", width: 132 },
  {
    title: "状态",
    key: "status",
    width: 112,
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
  { title: "ID", key: "job_run_id", width: 64, render: (row) => h("span", { class: "num" }, `#${row.job_run_id}`) },
  { title: "类型", key: "job_kind", width: 136 },
  {
    title: "状态",
    key: "status",
    width: 124,
    render: (row) =>
      h(NTag, { size: "tiny", type: runStatusTagType(row.status), round: true }, () => row.status),
  },
  {
    title: "契约/门禁",
    key: "gate",
    width: 96,
    render: (row) =>
      h(
        "span",
        { class: "mono" },
        `${row.schema_contract_version || "—"}${row.gate_verified ? " ✓" : ""}`,
      ),
  },
  { title: "目标日", key: "target_trade_date", width: 100, render: (row) => row.target_trade_date || "—" },
  {
    title: "快照",
    key: "snapshot_seq_after",
    width: 62,
    align: "right",
    render: (row) => h("span", { class: "num" }, row.snapshot_seq_after ?? "—"),
  },
  {
    title: "耗时",
    key: "elapsed_ms",
    width: 78,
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
let lineageCtrl = null;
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
    initStatusData.value = initSt;
    diagData.value = diag;
    runningAsync.value = Boolean(initSt?.running_async);
    runs.value = Array.isArray(initSt?.recent_runs) ? initSt.recent_runs : [];
    missingSources.value = Array.isArray(diag?.missing_sources)
      ? diag.missing_sources
      : [];
    if (initSt?.last_async_error) {
      feedback.value = `后台任务异常：${initSt.last_async_error}`;
    }
    if (diag?.initialized && store.tradeDate) {
      loadLineage();
    }
  } catch (err) {
    if (err?.name === "AbortError" || disposed || refreshCtrl !== ctrl) return;
    feedback.value = `状态刷新失败：${err?.message || err}`;
  }
}

async function loadLineage() {
  if (lineageCtrl) lineageCtrl.abort();
  const ctrl = new AbortController();
  lineageCtrl = ctrl;
  lineageLoading.value = true;
  lineageError.value = "";
  try {
    const sym = lineageSymbol.value.trim();
    const res = await apiGet(
      "/api/v2/diagnostics/lineage",
      {
        trade_date: store.tradeDate || undefined,
        ts_code: sym || undefined,
      },
      { signal: ctrl.signal },
    );
    if (disposed || lineageCtrl !== ctrl) return;
    lineageData.value = res;
  } catch (err) {
    if (err?.name === "AbortError" || disposed || lineageCtrl !== ctrl) return;
    lineageData.value = null;
    lineageError.value = `血缘与质量自检加载失败：${err?.message || err}`;
  } finally {
    if (lineageCtrl === ctrl) {
      lineageLoading.value = false;
    }
  }
}

async function previewDailyPlan() {
  planBusy.value = true;
  try {
    const res = await apiGet("/api/v2/jobs/plan", {
      target_end_date: dailyEnd.value,
      include_extended_waves: dailyExtendedWaves.value ? "true" : "false",
    });
    planData.value = res;
    feedback.value = res?.summary || "已生成日更干跑计划预览";
  } catch (err) {
    feedback.value = `计划预览失败：${err?.message || err}`;
    message.error(feedback.value);
  } finally {
    planBusy.value = false;
  }
}

async function cancelRunningJob() {
  try {
    const res = await apiPost("/api/v2/jobs/cancel", {});
    feedback.value = res?.message || "已发出协作取消请求";
    message.warning(feedback.value);
    await refreshAll();
  } catch (err) {
    message.error(err?.message || "取消任务失败");
  }
}

async function recoverInterruptedJobs() {
  try {
    const res = await apiPost("/api/v2/jobs/recover", {});
    feedback.value = res?.message || `已恢复 ${res?.recovered_count ?? 0} 条任务`;
    message.success(feedback.value);
    await refreshAll();
  } catch (err) {
    message.error(err?.message || "恢复残留任务失败");
  }
}

async function runInit() {
  // R3-P1-26：跨度 >120 自然日强校验 G3 二次确认，避免 Web UI 永远提交 400
  if (needsG3Confirm.value && !userConfirmedG3.value) {
    const warnMsg = `初始化跨度 ${initSpanDays.value} 天 (>120 天)，请先勾选 Stage 3 G3 显式风险确认后再提交`;
    feedback.value = warnMsg;
    message.warning(warnMsg);
    return;
  }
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
      fetch_sw_industry: initFetchSw.value,
      include_extended_waves: initExtendedWaves.value,
      include_stock_domains: initStockDomains.value,
      user_confirmed_g3: needsG3Confirm.value ? userConfirmedG3.value : false,
      stage2_verified: Boolean(initStatusData.value?.stage2_verified),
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
      include_extended_waves: dailyExtendedWaves.value,
      include_stock_domains: dailyStockDomains.value,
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

watch(
  () => [store.tradeDate, store.snapshotSeq, store.snapshotVersion],
  () => {
    refreshAll();
  },
);

onMounted(async () => {
  await refreshAll();
  if (
    runningAsync.value ||
    ["RUNNING", "VERIFYING_GATE"].includes(initStatusData.value?.active_job_status)
  ) {
    startPolling();
  }
});
onBeforeUnmount(() => {
  disposed = true;
  stopPolling();
  refreshCtrl?.abort();
  lineageCtrl?.abort();
});
</script>

<template>
  <div class="ops-bento">
    <NCard size="small" title="V3.2 数据运维台" class="ops-ctrl">
      <template #header-extra>
        <NTag v-if="pollingActive" size="tiny" type="info" round>
          自动轮询中
        </NTag>
      </template>

      <NTabs v-model:value="activeTab" type="segment" size="small">
        <NTabPane name="daily" tab="补日">
          <NForm label-placement="top" size="small" class="ops-form">
            <p class="ops-hint">
              支持干跑计划预览（<code>/jobs/plan</code>）、协作取消（<code>/jobs/cancel</code>）与跨重启恢复（<code>/jobs/recover</code>，覆盖 RUNNING 与 VERIFYING_GATE）。
            </p>
            <NFormItem label="补齐截止日期（YYYY-MM-DD）">
              <NInput v-model:value="dailyEnd" placeholder="YYYY-MM-DD" />
            </NFormItem>
            <NSpace vertical size="small" style="margin-bottom: 8px">
              <NCheckbox v-model:checked="dailyExtendedWaves">
                同步补齐 W1 指数与 W2/W3/W4 扩展波段
              </NCheckbox>
              <NCheckbox v-model:checked="dailyStockDomains">
                同步推进按股财报/筹码/披露日历与周六游标
              </NCheckbox>
            </NSpace>
            <div class="ops-btns">
              <NButton id="v2-run-daily-btn" type="primary" :loading="busy" @click="runDaily">
                一键补日
              </NButton>
              <NButton :loading="planBusy" @click="previewDailyPlan">计划预览</NButton>
              <NButton type="warning" secondary @click="cancelRunningJob">协作取消</NButton>
              <NButton secondary @click="recoverInterruptedJobs">恢复残留</NButton>
            </div>
          </NForm>

          <div v-if="planData" class="plan-box num">
            <div class="plan-head">
              <b>干跑计划预览</b>
              <NTag
                size="tiny"
                :type="
                  planData.reason === 'UNINITIALIZED' || planData.initialized === false
                    ? 'warning'
                    : planData.can_run
                      ? 'info'
                      : 'success'
                "
                round
              >
                {{
                  planData.reason === "UNINITIALIZED" || planData.initialized === false
                    ? "尚未初始化"
                    : planData.can_run
                      ? "有待补项"
                      : "已全部最新"
                }}
              </NTag>
            </div>
            <div>{{ planData.summary || planData.reason || "—" }}</div>
            <div
              v-if="planData.reason && planData.summary"
              class="c-muted"
              style="margin-top: 2px"
            >
              状态原因：{{ planData.reason }}
            </div>
            <div class="c-muted" style="margin-top: 4px">
              新断档日：{{ planData.new_date_count ?? 0 }} · 缺失单源：{{ planData.missing_source_count ?? 0 }} · 跳过已就绪：{{ planData.skipped_ready_sources_count ?? 0 }}
            </div>
          </div>
        </NTabPane>

        <NTabPane name="initialize" tab="初始">
          <NForm label-placement="top" size="small" class="ops-form">
            <p class="ops-hint">
              在独立新库 <code>stock_a_v2</code> 与 Parquet 湖执行初始化，零触碰老库。Stage 2 门禁状态：
              <NTag
                size="tiny"
                round
                :type="initStatusData?.stage2_verified ? 'success' : 'warning'"
              >
                {{
                  initStatusData?.stage2_verified
                    ? `${expectedContractVer} 已验 PASS`
                    : `未验 ${expectedContractVer} / 冻结 Stage 3`
                }}
              </NTag>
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
            <NSpace vertical size="small" style="margin-bottom: 8px">
              <NCheckbox v-model:checked="initFetchSw">拉取申万 PIT 行业分类与成员</NCheckbox>
              <NCheckbox v-model:checked="initExtendedWaves">拉取 W1 指数与 W2/W3/W4 扩展波段</NCheckbox>
              <NCheckbox v-model:checked="initStockDomains">拉取按股财报、质押与股东筹码域</NCheckbox>
              <NAlert
                v-if="needsG3Confirm"
                type="warning"
                :bordered="false"
                style="margin-top: 4px"
              >
                当前区间跨度 {{ initSpanDays }} 自然日（&gt;120 天），属于 Stage 3 全历史采集（G3 门禁），须确认 Stage 2 {{ expectedContractVer }} 门禁已通过并勾选下方确认框。
                <div style="margin-top: 6px">
                  <NCheckbox v-model:checked="userConfirmedG3">
                    我已确认执行 Stage 3 全历史真实采集（user_confirmed_g3=true）
                  </NCheckbox>
                </div>
              </NAlert>
            </NSpace>
            <div class="ops-btns">
              <NButton id="v2-run-init-btn" type="primary" :loading="busy" @click="runInit">
                执行初始化
              </NButton>
              <NButton type="warning" secondary @click="cancelRunningJob">协作取消</NButton>
              <NButton @click="refreshAll">刷新</NButton>
            </div>
          </NForm>
        </NTabPane>

        <NTabPane name="diagnostics" tab="诊断">
          <div class="diag-list num">
            <div class="diag-tile">
              <span>目标数据库 / Schema 契约版本</span>
              <code class="mono">
                {{ diagData?.database || "stock_a_v2" }} · {{ diagData?.schema_contract_version || "未初始化" }}
              </code>
            </div>
            <div class="diag-tile">
              <span>活跃快照 / 真实磁盘占用</span>
              <code class="mono">
                {{ diagData?.active_snapshot_dir || "空湖" }}
                ({{ fmtBytes(diagData?.active_snapshot_disk_bytes) }} / {{ diagData?.active_snapshot_file_count ?? 0 }} 文件)
              </code>
            </div>
            <div class="diag-tile">
              <span>所在卷可用磁盘空间</span>
              <strong class="mono">
                可用 {{ fmtBytes(diagData?.disk_usage?.free_bytes) }} / 总计 {{ fmtBytes(diagData?.disk_usage?.total_bytes) }}
              </strong>
            </div>
            <div class="diag-tile">
              <span>最新交易日 / 未成熟涨停路径数（&lt;30会话）</span>
              <strong>
                {{ diagData?.latest_trade_date || "—" }} ·
                {{ diagData?.immature_limit_events_count ?? 0 }} 条
              </strong>
            </div>
            <div class="diag-tile">
              <span>数据湖 / 临时工作区</span>
              <code class="mono">{{ diagData?.lake_root || "—" }}</code>
              <code class="mono">{{ diagData?.work_root || "—" }}</code>
            </div>
          </div>

          <div class="plan-box num" style="margin-top: 10px">
            <div class="plan-head">
              <b>当日血缘与质量自检 ({{ lineageData?.trade_date || store.tradeDate || "—" }})</b>
              <NButton size="tiny" quaternary :loading="lineageLoading" @click="loadLineage">重检</NButton>
            </div>
            <div style="display: flex; gap: 6px; margin: 6px 0">
              <NInput
                v-model:value="lineageSymbol"
                size="tiny"
                clearable
                placeholder="可选单股血缘代码（如 600519.SH）"
                @keyup.enter="loadLineage"
              />
              <NButton size="tiny" secondary :loading="lineageLoading" @click="loadLineage">
                查血缘
              </NButton>
            </div>
            <NAlert v-if="lineageError" type="error" :show-icon="false" style="margin: 6px 0">
              {{ lineageError }}
            </NAlert>
            <template v-if="lineageData">
              <div style="display: flex; flex-wrap: wrap; gap: 4px; margin: 4px 0">
                <NTag
                  v-for="chk in lineageData.unit_checks || []"
                  :key="chk.check_id"
                  size="tiny"
                  round
                  :type="chk.status === 'PASS' ? 'success' : 'error'"
                >
                  {{ chk.check_id }}: {{ chk.status }}
                </NTag>
              </div>
              <div class="c-muted" style="font-size: 11px">
                评分分层：
                <span v-for="(cnt, tier) in lineageData.score_tier_counts || {}" :key="tier" style="margin-right: 8px">
                  {{ tier }}={{ cnt }}
                </span>
                · 观察池待修：{{ lineageData.watch_repair_pending_ranges?.length ?? 0 }}
              </div>
              <div v-if="lineageData.symbol_lineage" class="c-muted mono" style="font-size: 11px; margin-top: 4px">
                单股 {{ lineageData.symbol_lineage.ts_code }}：
                <template v-if="lineageData.symbol_lineage.present_in_cross_section">
                  层={{ lineageData.symbol_lineage.score_tier || "—" }} ·
                  Bar={{ lineageData.symbol_lineage.bar_state || "—" }} ·
                  未知灯={{ lineageData.symbol_lineage.unknown_risk_count ?? "—" }} ·
                  风控={{ lineageData.symbol_lineage.safety_eval_status || "—" }}
                </template>
                <template v-else>当日截面无该标的记录</template>
              </div>
            </template>
          </div>

          <div id="v2-assets-backup-box" class="plan-box num" style="margin-top: 10px">
            <div class="plan-head">
              <b>轻量个人资产备份与事务恢复（空湖冷启动亦可用）</b>
              <NTag size="tiny" round type="info">仅 stock_a_v2</NTag>
            </div>
            <div class="c-muted" style="font-size: 11px; margin-bottom: 6px">
              仅含自选股、观察池主记录与日期化笔记；排除可重算日轨、幂等键与 Token；严禁从老库 stock_a 导入。
            </div>
            <NSpace size="small" align="center" style="margin-bottom: 6px">
              <NButton
                id="v2-export-assets-btn"
                size="tiny"
                type="primary"
                :loading="backupBusy"
                @click="handleExportAssets"
              >
                导出并下载 JSON 备份
              </NButton>
              <label class="file-pick-lbl">
                载入本地 JSON
                <input
                  type="file"
                  accept=".json,application/json"
                  style="display: none"
                  @change="handleBackupFileChange"
                />
              </label>
            </NSpace>
            <div v-if="backupExportInfo" class="c-muted mono" style="font-size: 11px; margin-bottom: 6px">
              最新导出：自选 {{ backupExportInfo.counts?.user_watchlist ?? 0 }} · 观察池
              {{ backupExportInfo.counts?.watch_pool ?? 0 }} · 笔记
              {{ backupExportInfo.counts?.watch_notes ?? 0 }} · SHA256
              {{ String(backupExportInfo.checksum_sha256 || "").slice(0, 12) }}…
            </div>
            <NInput
              v-model:value="restoreJsonText"
              type="textarea"
              :autosize="{ minRows: 3, maxRows: 6 }"
              size="tiny"
              placeholder="点击上方导出或载入 .json 备份包，也可直接粘贴备份 JSON"
            />
            <div style="display: flex; gap: 6px; align-items: center; margin-top: 6px; flex-wrap: wrap">
              <NSelect
                v-model:value="restoreConflictMode"
                size="tiny"
                style="width: 155px"
                :options="[
                  { label: 'SKIP 跳过冲突(幂等)', value: 'SKIP' },
                  { label: 'FAIL 遇冲突中止(409)', value: 'FAIL' },
                ]"
              />
              <NButton
                id="v2-restore-dryrun-btn"
                size="tiny"
                secondary
                :loading="restoreBusy"
                @click="handleRestoreAssets(true)"
              >
                干跑校验预览
              </NButton>
              <NButton
                id="v2-restore-commit-btn"
                size="tiny"
                type="warning"
                :loading="restoreBusy"
                @click="handleRestoreAssets(false)"
              >
                确认事务恢复
              </NButton>
            </div>
            <NAlert v-if="restoreError" type="error" :show-icon="false" style="margin-top: 6px">
              {{ restoreError }}
            </NAlert>
            <NAlert
              v-if="restoreResult"
              :type="restoreResult.dry_run ? 'info' : 'success'"
              :show-icon="false"
              style="margin-top: 6px"
            >
              <div>
                <b>{{ restoreResult.dry_run ? "干跑预览（零写入）" : "已事务提交" }}</b> ·
                自选 +{{ restoreResult.summary?.user_watchlist?.inserted ?? 0 }}（跳过 {{ restoreResult.summary?.user_watchlist?.skipped ?? 0 }}）·
                观察池 +{{ restoreResult.summary?.watch_pool?.inserted ?? 0 }}（跳过 {{ restoreResult.summary?.watch_pool?.skipped ?? 0 }}）·
                笔记 +{{ restoreResult.summary?.watch_notes?.inserted ?? 0 }}（跳过 {{ restoreResult.summary?.watch_notes?.skipped ?? 0 }}）·
                冲突 {{ restoreResult.conflicts_count ?? 0 }}
              </div>
              <div class="c-muted" style="font-size: 11px; margin-top: 2px">
                {{ restoreResult.track_sync_notice }}
              </div>
            </NAlert>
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
          :max-height="220"
          :columns="missingColumns"
          :data="missingSources"
          :row-key="(row) => `${row.trade_date}-${row.wave_code}-${row.source_name}`"
          :scroll-x="560"
        />
      </NCard>

      <NCard size="small" title="任务运行审计流水（stock.job_runs · 含 VERIFYING_GATE）">
        <template #header-extra>
          <NSpace size="small">
            <NButton size="tiny" @click="recoverInterruptedJobs">恢复残留</NButton>
            <NButton size="tiny" @click="refreshAll">刷新</NButton>
          </NSpace>
        </template>
        <NDataTable
          size="small"
          :max-height="260"
          :columns="runColumns"
          :data="runs"
          :row-key="(row) => row.job_run_id"
          :scroll-x="760"
        />
      </NCard>
    </section>
  </div>
</template>

<style scoped>
.ops-bento {
  display: grid;
  grid-template-columns: 420px 1fr;
  gap: 10px;
  flex: 1;
  min-height: 0;
  overflow-y: auto;
  scrollbar-gutter: stable;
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
  flex-wrap: wrap;
  gap: 8px;
  margin-top: 4px;
}
.plan-box {
  margin-top: 10px;
  padding: 10px 12px;
  border-radius: 10px;
  background: var(--bg-pill);
  border: 1px solid var(--border-glass);
  font-size: 12px;
  line-height: 1.5;
}
.plan-head {
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-bottom: 4px;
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
.file-pick-lbl {
  display: inline-flex;
  align-items: center;
  padding: 2px 8px;
  border-radius: 6px;
  font-size: 11.5px;
  cursor: pointer;
  border: 1px solid var(--border-glass);
  color: var(--text-primary);
  background: transparent;
}
.file-pick-lbl:hover {
  border-color: var(--accent-text);
}
</style>
