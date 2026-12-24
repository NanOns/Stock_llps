<script setup>
import { onBeforeUnmount, onMounted, ref } from "vue";
import { apiGet, apiPost } from "../api/client.js";
import { loadCatalog, navigateTo, terminalState } from "../stores/terminal.js";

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
    await loadCatalog();
    if (disposed) return;
    await refreshAll();
    if (!disposed && left > 1 && runningAsync.value) {
      startPolling(left - 1);
    }
  }, 2000);
}

async function refreshAll() {
  try {
    const [initSt, diag] = await Promise.all([
      apiGet("/api/v2/initialize/status"),
      apiGet("/api/v2/diagnostics"),
    ]);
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
    startPolling();
  } catch (err) {
    feedback.value = `初始化失败：${err?.message || err}`;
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
    startPolling();
  } catch (err) {
    feedback.value = `补日失败：${err?.message || err}`;
  } finally {
    busy.value = false;
  }
}

onMounted(refreshAll);
onBeforeUnmount(() => {
  disposed = true;
  stopPolling();
});
</script>

<template>
  <div class="ops-bento">
    <section class="bento ops-ctrl">
      <div class="bento-head">
        <span>V2 数据运维台</span>
        <div class="m-pill-group">
          <button
            :class="{ active: terminalState.opsTab === 'daily' }"
            @click="navigateTo('operations', { opsTab: 'daily' })"
          >
            补日
          </button>
          <button
            :class="{ active: terminalState.opsTab === 'initialize' }"
            @click="navigateTo('operations', { opsTab: 'initialize' })"
          >
            初始
          </button>
          <button
            :class="{ active: terminalState.opsTab === 'diagnostics' }"
            @click="navigateTo('operations', { opsTab: 'diagnostics' })"
          >
            诊断
          </button>
        </div>
      </div>

      <div class="ops-inner">
        <div v-if="terminalState.opsTab === 'daily'" class="ops-form">
          <p class="ops-hint">
            自动识别断档交易日（含跨年/长假）与 <code>wave_source_status</code> 历史缺失单源，仅定向补拉缺失来源并原子发布新快照。
          </p>
          <label class="ops-field">
            <span>补齐截止日期</span>
            <input v-model="dailyEnd" type="date" class="m-input num" />
          </label>
          <div class="ops-btns">
            <button
              id="v2-run-daily-btn"
              class="m-btn m-btn-primary"
              :disabled="busy"
              @click="runDaily"
            >
              一键补日（含断档与单源补缺）
            </button>
            <button class="m-btn" @click="refreshAll">刷新</button>
          </div>
        </div>

        <div v-else-if="terminalState.opsTab === 'initialize'" class="ops-form">
          <p class="ops-hint">
            在独立新库 <code>stock_a_v2</code> 与 Parquet 数据湖执行最小初始化，零触碰老库。
          </p>
          <label class="ops-field">
            <span>起始日期</span>
            <input v-model="initStart" type="date" class="m-input num" />
          </label>
          <label class="ops-field">
            <span>结束日期</span>
            <input v-model="initEnd" type="date" class="m-input num" />
          </label>
          <label class="ops-field">
            <span>股票代码池（可选）</span>
            <input
              v-model="initCodes"
              type="text"
              class="m-input mono"
              placeholder="输入逗号分隔的 ts_code 列表，留空表示全市场"
            />
          </label>
          <div class="ops-btns">
            <button
              id="v2-run-init-btn"
              class="m-btn m-btn-primary"
              :disabled="busy"
              @click="runInit"
            >
              执行初始化
            </button>
            <button class="m-btn" @click="refreshAll">刷新</button>
          </div>
        </div>

        <div v-else class="diag-list">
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

        <div v-if="feedback" class="ops-toast">{{ feedback }}</div>
      </div>
    </section>

    <section class="ops-right">
      <div class="bento ops-panel">
        <div class="bento-head">
          <span>未齐单源缺口监控（wave_source_status）</span>
          <span class="chip" :class="missingSources.length ? 'chip-warn' : 'chip-ok'">
            {{ missingSources.length }} 项待补
          </span>
        </div>
        <div class="ops-scroll">
          <table class="m-table">
            <thead>
              <tr>
                <th>交易日</th>
                <th>波段</th>
                <th>数据源</th>
                <th>状态</th>
                <th>缺口原因</th>
              </tr>
            </thead>
            <tbody>
              <tr v-if="!missingSources.length">
                <td colspan="5" class="c-muted" style="text-align: center; padding: 22px">
                  当前无未齐单源缺口
                </td>
              </tr>
              <tr
                v-for="m in missingSources"
                :key="`${m.trade_date}-${m.wave_code}-${m.source_name}`"
              >
                <td class="num">{{ m.trade_date }}</td>
                <td class="mono">{{ m.wave_code }}</td>
                <td class="mono">{{ m.source_name }}</td>
                <td><span class="chip chip-warn">{{ m.status }}</span></td>
                <td class="c-muted">{{ m.missing_summary || "—" }}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>

      <div class="bento ops-panel">
        <div class="bento-head">
          <span>任务运行审计流水（stock.job_runs）</span>
          <button class="m-btn m-btn-sm" @click="refreshAll">刷新</button>
        </div>
        <div class="ops-scroll">
          <table class="m-table">
            <thead>
              <tr>
                <th>ID</th>
                <th>类型</th>
                <th>状态</th>
                <th>目标日</th>
                <th class="r">快照</th>
                <th class="r">耗时</th>
                <th>摘要</th>
              </tr>
            </thead>
            <tbody>
              <tr v-if="!runs.length">
                <td colspan="7" class="c-muted" style="text-align: center; padding: 22px">
                  暂无任务运行记录
                </td>
              </tr>
              <tr v-for="r in runs" :key="r.job_run_id">
                <td class="num">#{{ r.job_run_id }}</td>
                <td class="mono">{{ r.job_kind }}</td>
                <td>
                  <span class="chip" :class="r.status === 'SUCCESS' ? 'chip-ok' : 'chip-warn'">
                    {{ r.status }}
                  </span>
                </td>
                <td class="num">{{ r.target_trade_date || "—" }}</td>
                <td class="r num">{{ r.snapshot_seq_after ?? "—" }}</td>
                <td class="r num">{{ r.elapsed_ms != null ? `${r.elapsed_ms}ms` : "—" }}</td>
                <td class="c-muted">{{ r.summary_text || r.error_message || "—" }}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>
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
}
.ops-inner {
  padding: 6px 16px 16px 16px;
  display: flex;
  flex-direction: column;
  gap: 14px;
}
.ops-hint {
  margin: 0;
  font-size: 12.5px;
  color: var(--text-secondary);
  line-height: 1.6;
}
.ops-form {
  display: flex;
  flex-direction: column;
  gap: 12px;
}
.ops-field {
  display: flex;
  flex-direction: column;
  gap: 6px;
  font-size: 12px;
  color: var(--text-secondary);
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
  padding: 10px 12px;
  border-radius: 10px;
  background: var(--accent-bg);
  color: var(--accent-text);
  font-size: 12.5px;
}
.ops-right {
  display: flex;
  flex-direction: column;
  gap: 10px;
  min-width: 0;
  min-height: 0;
}
.ops-panel {
  flex: 1;
  min-height: 0;
  overflow: hidden;
}
.ops-scroll {
  flex: 1;
  overflow: auto;
  padding-bottom: 8px;
}
</style>
