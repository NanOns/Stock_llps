<script setup>
import { onMounted, ref, watch } from "vue";
import { apiPost } from "../api/client.js";
import { navigateTo, terminalState } from "../stores/terminal.js";

const topItems = ref([]);
const totalStocks = ref(0);
const loading = ref(false);

function fmtNum(v, d = 2) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
  return Number(v).toFixed(d);
}
function fmtPct(v) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
  const n = Number(v) * 100;
  return `${n > 0 ? "+" : ""}${n.toFixed(2)}%`;
}

async function loadTop() {
  if (!terminalState.initialized || !terminalState.tradeDate) {
    topItems.value = [];
    totalStocks.value = 0;
    return;
  }
  loading.value = true;
  try {
    const res = await apiPost("/api/v2/stocks/screen", {
      trade_date: terminalState.tradeDate,
      page: 1,
      page_size: 20,
      sort_by: "rps20",
      sort_dir: "desc",
    });
    topItems.value = Array.isArray(res?.items) ? res.items : [];
    totalStocks.value = Number(res?.total ?? topItems.value.length);
  } catch {
    topItems.value = [];
  } finally {
    loading.value = false;
  }
}

watch(() => [terminalState.initialized, terminalState.tradeDate], loadTop);
onMounted(loadTop);
</script>

<template>
  <div class="ov-wrap">
    <!-- 顶部 KPI 指标带 -->
    <div class="kpi-strip">
      <div class="t-pane kpi-item">
        <span class="kpi-label">当前研究日</span>
        <strong class="kpi-val num">{{ terminalState.tradeDate || "空湖" }}</strong>
        <span class="kpi-sub">{{ terminalState.dayStatus }}</span>
      </div>
      <div class="t-pane kpi-item">
        <span class="kpi-label">独立新库 / 快照</span>
        <strong class="kpi-val mono">seq {{ terminalState.snapshotSeq }}</strong>
        <span class="kpi-sub mono">{{ terminalState.database }}</span>
      </div>
      <div class="t-pane kpi-item">
        <span class="kpi-label">当日截面覆盖</span>
        <strong class="kpi-val num">{{ totalStocks }}</strong>
        <span class="kpi-sub">全池可读（含落选与北交所）</span>
      </div>
      <div class="t-pane kpi-item">
        <span class="kpi-label">单源缺口监控</span>
        <strong
          class="kpi-val num"
          :class="terminalState.missingSourceCount > 0 ? 'c-warn' : 'c-ok'"
        >
          {{ terminalState.missingSourceCount }}
        </strong>
        <span class="kpi-sub">
          {{ terminalState.missingSourceCount > 0 ? "存在未齐来源，可一键补日" : "核心 W0/W1 来源齐全" }}
        </span>
      </div>
    </div>

    <!-- 中央左右精密分栏 -->
    <div class="ov-body">
      <section class="t-pane">
        <div class="t-pane-head">
          <span>当日截面强弱榜（点击直达 K 线工作台）</span>
          <button class="t-btn t-btn-xs" @click="navigateTo('stocks')">
            打开全池工作台 →
          </button>
        </div>
        <div class="ov-scroll">
          <table class="q-table">
            <thead>
              <tr>
                <th>股票</th>
                <th class="r">收盘</th>
                <th class="r">涨跌幅</th>
                <th class="r">RPS20</th>
                <th>均线</th>
                <th>筛选/落选说明</th>
              </tr>
            </thead>
            <tbody>
              <tr v-if="!terminalState.initialized">
                <td colspan="6" class="c-muted" style="text-align: center; padding: 24px">
                  数据湖尚未初始化，请前往左侧「初始」完成冷启动
                </td>
              </tr>
              <tr v-else-if="loading && !topItems.length">
                <td colspan="6" class="c-muted" style="text-align: center; padding: 24px">
                  加载中…
                </td>
              </tr>
              <tr
                v-for="it in topItems"
                :key="it.ts_code"
                style="cursor: pointer"
                @click="navigateTo('stocks', { symbol: it.ts_code })"
              >
                <td>
                  <strong>{{ it.name || it.ts_code }}</strong>
                  <span class="mono c-muted" style="margin-left: 6px; font-size: 11px">
                    {{ it.ts_code }}
                  </span>
                </td>
                <td class="r num">{{ fmtNum(it.raw_close) }}</td>
                <td
                  class="r num"
                  :class="it.pct_chg > 0 ? 'c-up' : it.pct_chg < 0 ? 'c-down' : 'c-flat'"
                >
                  {{ fmtPct(it.pct_chg) }}
                </td>
                <td class="r num">{{ fmtNum(it.rps20, 1) }}</td>
                <td>
                  <span
                    class="t-badge"
                    :class="it.ma_bull ? 't-badge-up' : 't-badge-neutral'"
                  >
                    {{ it.ma_bull ? "多头" : "非多头" }}
                  </span>
                </td>
                <td class="c-muted" style="max-width: 260px; overflow: hidden; text-overflow: ellipsis">
                  {{ it.exclusion_reason || "—" }}
                </td>
              </tr>
            </tbody>
          </table>
        </div>
      </section>

      <section class="t-pane">
        <div class="t-pane-head">
          <span>当日逐源健康矩阵（wave_source_status）</span>
          <button
            class="t-btn t-btn-xs t-btn-primary"
            @click="navigateTo('operations', { opsTab: 'daily' })"
          >
            一键补日
          </button>
        </div>
        <div class="ov-scroll">
          <div v-if="terminalState.waves.length" class="wave-bar">
            <span
              v-for="w in terminalState.waves"
              :key="w.wave_code"
              class="t-badge"
              :class="w.status === 'READY' ? 't-badge-ok' : 't-badge-warn'"
            >
              <span class="status-dot" :class="w.status === 'READY' ? 'ok' : 'warn'"></span>
              {{ w.wave_code }}: {{ w.status }}
            </span>
          </div>
          <table class="q-table">
            <thead>
              <tr>
                <th>波段</th>
                <th>数据源</th>
                <th>状态</th>
                <th class="r">覆盖行数</th>
                <th>说明</th>
              </tr>
            </thead>
            <tbody>
              <tr v-if="!terminalState.sources.length">
                <td colspan="5" class="c-muted" style="text-align: center; padding: 24px">
                  当日暂无逐源登记明细
                </td>
              </tr>
              <tr v-for="s in terminalState.sources" :key="`${s.wave_code}-${s.source_name}`">
                <td class="mono">{{ s.wave_code }}</td>
                <td class="mono">{{ s.source_name }}</td>
                <td>
                  <span
                    class="t-badge"
                    :class="
                      s.status === 'READY' || s.status === 'LEGALLY_EMPTY'
                        ? 't-badge-ok'
                        : 't-badge-warn'
                    "
                  >
                    {{ s.status }}
                  </span>
                </td>
                <td class="r num">{{ s.actual_count }} / {{ s.expected_count }}</td>
                <td class="c-muted">{{ s.missing_summary || "正常" }}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </section>
    </div>
  </div>
</template>

<style scoped>
.ov-wrap {
  display: flex;
  flex-direction: column;
  gap: 4px;
  padding: 4px;
  flex: 1;
  min-height: 0;
}
.kpi-strip {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 4px;
}
.kpi-item {
  padding: 10px 14px;
  gap: 3px;
}
.kpi-label {
  font-size: 11px;
  color: var(--text-secondary);
}
.kpi-val {
  font-size: 20px;
  line-height: 1.2;
}
.kpi-sub {
  font-size: 11px;
  color: var(--text-muted);
}
.ov-body {
  display: grid;
  grid-template-columns: 1.35fr 1fr;
  gap: 4px;
  flex: 1;
  min-height: 0;
}
.ov-scroll {
  flex: 1;
  overflow: auto;
}
.wave-bar {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  padding: 8px 10px;
  border-bottom: 1px solid var(--border-subtle);
}
</style>
