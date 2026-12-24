<script setup>
import { onBeforeUnmount, onMounted, ref, watch } from "vue";
import { apiPost } from "../api/client.js";
import { navigateTo, reconcileSnapshotSeq, terminalState } from "../stores/terminal.js";

const topItems = ref([]);
const totalStocks = ref(0);
const loading = ref(false);
let topCtrl = null;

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
  if (topCtrl) topCtrl.abort();
  const ctrl = new AbortController();
  topCtrl = ctrl;
  loading.value = true;
  try {
    const res = await apiPost(
      "/api/v2/stocks/screen",
      {
        trade_date: terminalState.tradeDate,
        page: 1,
        page_size: 20,
        sort_by: "rps20",
        sort_dir: "desc",
      },
      { signal: ctrl.signal },
    );
    if (topCtrl !== ctrl) return;
    reconcileSnapshotSeq(res?.snapshot_seq);
    topItems.value = Array.isArray(res?.items) ? res.items : [];
    totalStocks.value = Number(res?.total ?? topItems.value.length);
  } catch (err) {
    if (err?.name === "AbortError" || topCtrl !== ctrl) return;
    topItems.value = [];
  } finally {
    if (topCtrl === ctrl) {
      loading.value = false;
    }
  }
}

watch(
  () => [
    terminalState.initialized,
    terminalState.tradeDate,
    terminalState.snapshotVersion,
  ],
  loadTop,
);
onMounted(loadTop);
onBeforeUnmount(() => {
  topCtrl?.abort();
});
</script>

<template>
  <div class="ov-bento">
    <div class="kpi-row">
      <div class="bento kpi-card">
        <span class="kpi-lbl">研究交易日</span>
        <strong class="kpi-big num">{{ terminalState.tradeDate || "空湖" }}</strong>
        <span
          class="chip"
          :class="
            terminalState.dayStatus === 'READY' ||
            terminalState.dayStatus === 'CORE_READY'
              ? 'chip-ok'
              : terminalState.dayStatus === 'PARTIAL' ||
                  terminalState.dayStatus === 'WAIT_SOURCE_READY'
                ? 'chip-warn'
                : terminalState.dayStatus === 'FAILED' ||
                    terminalState.dayStatus === 'ERROR'
                  ? 'chip-down'
                  : 'chip-neutral'
          "
          style="align-self: flex-start"
        >
          {{ terminalState.dayStatus }}
        </span>
      </div>
      <div class="bento kpi-card">
        <span class="kpi-lbl">独立新库与快照</span>
        <strong class="kpi-big grad-txt mono">seq {{ terminalState.snapshotSeq }}</strong>
        <span class="kpi-sub mono">{{ terminalState.database }}</span>
      </div>
      <div class="bento kpi-card">
        <span class="kpi-lbl">当日全池覆盖</span>
        <strong class="kpi-big num">{{ totalStocks }}</strong>
        <span class="kpi-sub">含沪深正式池、落选股与北交所</span>
      </div>
      <div class="bento kpi-card">
        <span class="kpi-lbl">单源缺口告警</span>
        <strong
          class="kpi-big num"
          :class="terminalState.missingSourceCount > 0 ? 'c-warn' : 'c-ok'"
        >
          {{ terminalState.missingSourceCount }}
        </strong>
        <span class="kpi-sub">
          {{ terminalState.missingSourceCount > 0 ? "可一键定向补缺" : "核心 W0/W1 来源齐全" }}
        </span>
      </div>
    </div>

    <div class="ov-cols">
      <section class="bento">
        <div class="bento-head">
          <span>当日截面强弱榜（点击直达 K 线）</span>
          <button class="m-btn m-btn-sm" @click="navigateTo('stocks')">
            进入行情工作台 →
          </button>
        </div>
        <div class="ov-scroll">
          <table class="m-table">
            <thead>
              <tr>
                <th>标的</th>
                <th class="r">收盘</th>
                <th class="r">涨跌幅</th>
                <th class="r">RPS20</th>
                <th>多头</th>
                <th>筛选/落选说明</th>
              </tr>
            </thead>
            <tbody>
              <tr v-if="!terminalState.initialized">
                <td colspan="6" class="c-muted" style="text-align: center; padding: 28px">
                  数据湖尚未初始化，请前往顶栏「初始化」完成冷启动
                </td>
              </tr>
              <tr v-else-if="loading && !topItems.length">
                <td colspan="6" class="c-muted" style="text-align: center; padding: 28px">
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
                  <b>{{ it.name || it.ts_code }}</b>
                  <span class="mono c-muted" style="margin-left: 6px; font-size: 11px">
                    {{ it.ts_code }}
                  </span>
                </td>
                <td class="r num">{{ fmtNum(it.raw_close) }}</td>
                <td class="r num" :class="it.pct_chg > 0 ? 'c-up' : it.pct_chg < 0 ? 'c-down' : 'c-flat'">
                  {{ fmtPct(it.pct_chg) }}
                </td>
                <td class="r num">{{ fmtNum(it.rps20, 1) }}</td>
                <td>
                  <span class="chip" :class="it.ma_bull ? 'chip-up' : 'chip-neutral'">
                    {{ it.ma_bull ? "多头" : "非多头" }}
                  </span>
                </td>
                <td class="c-muted" style="max-width: 240px; overflow: hidden; text-overflow: ellipsis">
                  {{ it.exclusion_reason || "—" }}
                </td>
              </tr>
            </tbody>
          </table>
        </div>
      </section>

      <section class="bento">
        <div class="bento-head">
          <span>逐源健康矩阵（wave_source_status）</span>
          <button
            class="m-btn m-btn-sm m-btn-primary"
            @click="navigateTo('operations', { opsTab: 'daily' })"
          >
            一键补日
          </button>
        </div>
        <div v-if="terminalState.waves.length" class="wave-pills">
          <span
            v-for="w in terminalState.waves"
            :key="w.wave_code"
            class="chip"
            :class="w.status === 'READY' ? 'chip-ok' : 'chip-warn'"
          >
            <span class="pulse-dot" :class="w.status === 'READY' ? 'ok' : 'warn'"></span>
            {{ w.wave_code }} · {{ w.status }}
          </span>
        </div>
        <div class="ov-scroll">
          <table class="m-table">
            <thead>
              <tr>
                <th>波段</th>
                <th>数据源</th>
                <th>状态</th>
                <th class="r">覆盖</th>
              </tr>
            </thead>
            <tbody>
              <tr v-if="!terminalState.sources.length">
                <td colspan="4" class="c-muted" style="text-align: center; padding: 28px">
                  当日暂无逐源登记明细
                </td>
              </tr>
              <tr v-for="s in terminalState.sources" :key="`${s.wave_code}-${s.source_name}`">
                <td class="mono">{{ s.wave_code }}</td>
                <td class="mono">{{ s.source_name }}</td>
                <td>
                  <span
                    class="chip"
                    :class="s.status === 'READY' || s.status === 'LEGALLY_EMPTY' ? 'chip-ok' : 'chip-warn'"
                  >
                    {{ s.status }}
                  </span>
                </td>
                <td class="r num">{{ s.actual_count }} / {{ s.expected_count }}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </section>
    </div>
  </div>
</template>

<style scoped>
.ov-bento {
  display: flex;
  flex-direction: column;
  gap: 10px;
  flex: 1;
  min-height: 0;
}
.kpi-row {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 10px;
}
.kpi-card {
  padding: 16px 18px;
  gap: 6px;
}
.kpi-lbl { font-size: 12px; color: var(--text-secondary); }
.kpi-big { font-size: 26px; font-weight: 800; letter-spacing: -0.4px; }
.grad-txt {
  background: var(--accent-grad);
  -webkit-background-clip: text;
  -webkit-text-fill-color: transparent;
}
.kpi-sub { font-size: 11.5px; color: var(--text-muted); }

.ov-cols {
  display: grid;
  grid-template-columns: 1.4fr 1fr;
  gap: 10px;
  flex: 1;
  min-height: 0;
}
.ov-scroll {
  flex: 1;
  overflow: auto;
  padding-bottom: 8px;
}
.wave-pills {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  padding: 0 16px 10px 16px;
}
</style>
