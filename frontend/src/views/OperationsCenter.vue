<script setup>
import { onMounted, ref } from "vue";
import { apiGet, apiPost } from "../api/client.js";
import { loadCatalog, navigateTo, terminalState } from "../stores/terminal.js";

function isoOffset(days) {
  const d = new Date(Date.now() - days * 86400 * 1000);
  return d.toISOString().slice(0, 10);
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

async function refreshAll() {
  try {
    const [initSt, diag] = await Promise.all([
      apiGet("/api/v2/initialize/status"),
      apiGet("/api/v2/diagnostics"),
    ]);
    diagData.value = diag;
    runs.value = Array.isArray(initSt?.recent_runs) ? initSt.recent_runs : [];
    missingSources.value = Array.isArray(diag?.missing_sources)
      ? diag.missing_sources
      : [];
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
    setTimeout(async () => {
      await loadCatalog();
      await refreshAll();
    }, 1500);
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
    setTimeout(async () => {
      await loadCatalog();
      await refreshAll();
    }, 1500);
  } catch (err) {
    feedback.value = `补日失败：${err?.message || err}`;
  } finally {
    busy.value = false;
  }
}

onMounted(refreshAll);
</script>

<template>
  <div class="ops-grid">
    <!-- 左侧控制面板 -->
    <section class="t-pane ops-left">
      <div class="t-pane-head">
        <span>V2 数据运维台</span>
        <div class="t-seg">
          <button
            :class="{ active: terminalState.opsTab === 'daily' }"
            @click="navigateTo('operations', { opsTab: 'daily' })"
          >
            一键补日
          </button>
          <button
            :class="{ active: terminalState.opsTab === 'initialize' }"
            @click="navigateTo('operations', { opsTab: 'initialize' })"
          >
            初始化
          </button>
          <button
            :class="{ active: terminalState.opsTab === 'diagnostics' }"
            @click="navigateTo('operations', { opsTab: 'diagnostics' })"
          >
            诊断
          </button>
        </div>
      </div>

      <div class="ops-body">
        <!-- 一键补日 -->
        <div v-if="terminalState.opsTab === 'daily'" class="ops-form">
          <div class="ops-desc">
            自动扫描最新快照之后的断档交易日（含跨年/长假）与 <code>wave_source_status</code> 历史缺失单源，仅补拉缺口来源并原子发布新快照。
          </div>
          <label class="ops-field">
            <span>补齐截止日期</span>
            <input v-model="dailyEnd" type="date" class="t-input num" />
          </label>
          <div class="ops-actions">
            <button
              id="v2-run-daily-btn"
              class="t-btn t-btn-primary"
              :disabled="busy"
              @click="runDaily"
            >
              一键补日（含断档与单源补缺）
            </button>
            <button class="t-btn" @click="refreshAll">刷新状态</button>
          </div>
        </div>

        <!-- 数据初始化 -->
        <div v-else-if="terminalState.opsTab === 'initialize'" class="ops-form">
          <div class="ops-desc">
            在独立新库 <code>stock_a_v2</code> 与 Parquet 湖执行最小初始化（支持小样本验证或全市场区间初始化，零接触老库）。
          </div>
          <label class="ops-field">
            <span>起始日期</span>
            <input v-model="initStart" type="date" class="t-input num" />
          </label>
          <label class="ops-field">
            <span>结束日期</span>
            <input v-model="initEnd" type="date" class="t-input num" />
          </label>
          <label class="ops-field">
            <span>股票代码池（可选，逗号分隔，留空全市场）</span>
            <input
              v-model="initCodes"
              type="text"
              class="t-input mono"
              placeholder="输入逗号分隔的 ts_code 列表，留空表示全市场"
            />
          </label>
          <div class="ops-actions">
            <button
              id="v2-run-init-btn"
              class="t-btn t-btn-primary"
              :disabled="busy"
              @click="runInit"
            >
              执行初始化
            </button>
            <button class="t-btn" @click="refreshAll">刷新状态</button>
          </div>
        </div>

        <!-- 系统诊断 -->
        <div v-else class="ops-diag">
          <div class="diag-row">
            <span class="c-muted">目标数据库</span>
            <code class="mono">{{ diagData?.database || "stock_a_v2" }}</code>
          </div>
          <div class="diag-row">
            <span class="c-muted">活跃快照</span>
            <code class="mono">{{ diagData?.active_snapshot_dir || "空湖" }}</code>
          </div>
          <div class="diag-row">
            <span class="c-muted">最新交易日</span>
            <strong class="num">{{ diagData?.latest_trade_date || "—" }}</strong>
          </div>
          <div class="diag-row">
            <span class="c-muted">数据湖目录</span>
            <code class="mono">{{ diagData?.lake_root || "—" }}</code>
          </div>
          <div class="diag-row">
            <span class="c-muted">临时工作区</span>
            <code class="mono">{{ diagData?.work_root || "—" }}</code>
          </div>
        </div>

        <div v-if="feedback" class="ops-feedback">{{ feedback }}</div>
      </div>
    </section>

    <!-- 右侧监控面板：缺口表 + 任务审计流水 -->
    <section class="ops-right">
      <div class="t-pane ops-subpane">
        <div class="t-pane-head">
          <span>未齐单源缺口监控（wave_source_status）</span>
          <span class="t-badge" :class="missingSources.length ? 't-badge-warn' : 't-badge-ok'">
            {{ missingSources.length }} 项待补
          </span>
        </div>
        <div class="ops-scroll">
          <table class="q-table">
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
                <td colspan="5" class="c-muted" style="text-align: center; padding: 18px">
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
                <td><span class="t-badge t-badge-warn">{{ m.status }}</span></td>
                <td class="c-muted">{{ m.missing_summary || "—" }}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>

      <div class="t-pane ops-subpane">
        <div class="t-pane-head">
          <span>任务运行审计流水（stock.job_runs）</span>
          <button class="t-btn t-btn-xs" @click="refreshAll">刷新</button>
        </div>
        <div class="ops-scroll">
          <table class="q-table">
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
                <td colspan="7" class="c-muted" style="text-align: center; padding: 18px">
                  暂无任务运行记录
                </td>
              </tr>
              <tr v-for="r in runs" :key="r.job_run_id">
                <td class="num">#{{ r.job_run_id }}</td>
                <td class="mono">{{ r.job_kind }}</td>
                <td>
                  <span
                    class="t-badge"
                    :class="r.status === 'SUCCESS' ? 't-badge-ok' : 't-badge-warn'"
                  >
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
.ops-grid {
  display: grid;
  grid-template-columns: 380px 1fr;
  gap: 4px;
  padding: 4px;
  flex: 1;
  min-height: 0;
}
.ops-body {
  padding: 14px;
  display: flex;
  flex-direction: column;
  gap: 14px;
}
.ops-desc {
  font-size: 12px;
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
  gap: 5px;
  font-size: 12px;
  color: var(--text-secondary);
}
.ops-actions {
  display: flex;
  gap: 8px;
  margin-top: 4px;
}
.ops-diag {
  display: flex;
  flex-direction: column;
  gap: 10px;
}
.diag-row {
  display: flex;
  flex-direction: column;
  gap: 2px;
  padding-bottom: 8px;
  border-bottom: 1px solid var(--border-subtle);
  font-size: 12px;
}
.ops-feedback {
  padding: 8px 10px;
  border-radius: 4px;
  background: var(--bg-elevated);
  border-left: 2px solid var(--accent);
  font-size: 12px;
}
.ops-right {
  display: flex;
  flex-direction: column;
  gap: 4px;
  min-width: 0;
  min-height: 0;
}
.ops-subpane {
  flex: 1;
  min-height: 0;
  overflow: hidden;
}
.ops-scroll {
  flex: 1;
  overflow: auto;
}
</style>
