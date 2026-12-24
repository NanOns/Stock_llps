<script setup>
import { onBeforeUnmount, ref, watch } from "vue";
import { apiGet } from "../api/client.js";
import { navigateTo, reconcileSnapshotSeq, terminalState } from "../stores/terminal.js";

const excludeSt = ref(false);
const horizon = ref(5);
const loading = ref(false);
const errorMsg = ref("");
const coverage = ref([]);
const events = ref([]);
const commonality = ref([]);

let ctrlRef = null;

function fmtPct(v) {
  if (v === null || v === undefined || !Number.isFinite(Number(v))) return "—";
  return `${(Number(v) * 100).toFixed(2)}%`;
}

function fmtNum(v, digits = 2) {
  if (v === null || v === undefined || !Number.isFinite(Number(v))) return "—";
  return Number(v).toFixed(digits);
}

function horizonRet(ev) {
  const key = `fwd_ret_${horizon.value}d`;
  return ev?.[key];
}

async function fetchLimitBoard() {
  if (!terminalState.initialized || !terminalState.tradeDate) {
    coverage.value = [];
    events.value = [];
    commonality.value = [];
    return;
  }
  if (ctrlRef) ctrlRef.abort();
  const ctrl = new AbortController();
  ctrlRef = ctrl;
  loading.value = true;
  errorMsg.value = "";
  try {
    const res = await apiGet(
      "/api/v2/limit-up/board",
      {
        trade_date: terminalState.tradeDate,
        horizon: horizon.value,
        exclude_st: excludeSt.value ? "true" : "false",
      },
      { signal: ctrl.signal },
    );
    if (ctrlRef !== ctrl) return;
    reconcileSnapshotSeq(res?.snapshot_seq);
    coverage.value = Array.isArray(res?.coverage) ? res.coverage : [];
    events.value = Array.isArray(res?.events) ? res.events : [];
    commonality.value = Array.isArray(res?.commonality) ? res.commonality : [];
  } catch (err) {
    if (err?.name === "AbortError") return;
    errorMsg.value = err?.message || "加载涨停复盘数据失败";
  } finally {
    if (ctrlRef === ctrl) loading.value = false;
  }
}

watch(
  () => [
    terminalState.tradeDate,
    terminalState.snapshotVersion,
    excludeSt.value,
    horizon.value,
  ],
  () => fetchLimitBoard(),
  { immediate: true },
);

onBeforeUnmount(() => {
  if (ctrlRef) ctrlRef.abort();
});
</script>

<template>
  <section class="page-wrap">
    <div class="bento-card header-bar">
      <div class="title-block">
        <h2>涨停出生事件、双 ST 覆盖与分制度共性演化</h2>
        <span class="sub">
          权威 stk_limit 四态 · 三历史制度（含 2026-07-06 主板 ST 10%）· 历史切日严格防未来泄露
        </span>
      </div>
      <div class="controls">
        <label class="toggle-st">
          <input v-model="excludeSt" type="checkbox" />
          <span>剔除 ST 口径重算期望</span>
        </label>
        <div class="m-pill-group">
          <button
            v-for="h in [1, 3, 5, 10, 20, 30]"
            :key="h"
            :class="{ active: horizon === h }"
            @click="horizon = h"
          >
            {{ h }}日
          </button>
        </div>
      </div>
    </div>

    <div v-if="errorMsg" class="bento-card empty-box">{{ errorMsg }}</div>
    <div v-else-if="!terminalState.initialized" class="bento-card empty-box">
      数据湖尚未初始化，请先前往「初始化」完成采集与计算。
    </div>

    <template v-else>
      <div class="cov-grid">
        <div v-for="c in coverage" :key="c.board_group" class="bento-card cov-card">
          <div class="cov-title">{{ c.board_group }}</div>
          <div class="cov-kpi num">
            {{ excludeSt ? c.k_limit_up_ex_st : c.k_limit_up }}
            <span class="muted">/ {{ excludeSt ? c.n_total_ex_st : c.n_total }}</span>
          </div>
          <div class="cov-sub">
            ST涨停 {{ c.st_limit_up_count }} · 炸板 {{ c.touched_not_closed }} · 缺限价 {{ c.limit_data_missing }} · 名录外 {{ c.unknown_outside_roster }}
          </div>
        </div>
      </div>

      <div class="split-grid">
        <div class="bento-card table-pane">
          <div class="pane-head">
            <span>当日涨停/跌停/炸板事件（{{ events.length }} 条）</span>
            <span v-if="loading" class="muted">加载中…</span>
          </div>
          <div class="table-scroll">
            <table class="data-table">
              <thead>
                <tr>
                  <th>股票</th>
                  <th>板别</th>
                  <th>状态</th>
                  <th>连板</th>
                  <th>前置形态(T0-1)</th>
                  <th>前5日/20位</th>
                  <th>{{ horizon }}日收益</th>
                  <th>成熟度</th>
                </tr>
              </thead>
              <tbody>
                <tr
                  v-for="ev in events"
                  :key="ev.ts_code"
                  @click="navigateTo('stocks', { symbol: ev.ts_code })"
                >
                  <td>
                    <div class="sec-name">{{ ev.name }}</div>
                    <div class="mono muted-xs">{{ ev.ts_code }}</div>
                  </td>
                  <td class="mono">{{ ev.board_group }}</td>
                  <td>
                    <span v-if="ev.is_one_word_up" class="chip chip-ok">一字板</span>
                    <span v-else-if="ev.is_limit_up" class="chip chip-ok">涨停</span>
                    <span v-else-if="ev.is_broken_limit_up" class="chip chip-warn">炸板</span>
                    <span v-else-if="ev.is_limit_down" class="chip chip-accent">跌停</span>
                    <span v-else class="chip chip-warn">{{ ev.limit_regime_status }}</span>
                  </td>
                  <td class="num">
                    <span v-if="ev.streak_days !== null">
                      {{ ev.streak_status === "LOWER_BOUND_ONLY" ? `≥${ev.streak_days}` : ev.streak_days }}
                    </span>
                    <span v-else>—</span>
                  </td>
                  <td class="mono">{{ ev.prior_pattern || "—" }}</td>
                  <td class="num">{{ fmtPct(ev.pre_ret5) }} / {{ fmtPct(ev.pre_pos20) }}</td>
                  <td class="num">{{ fmtPct(horizonRet(ev)) }}</td>
                  <td class="mono">{{ ev.fwd_maturity_status }}</td>
                </tr>
                <tr v-if="!events.length && !loading">
                  <td colspan="8" class="empty-cell">当日无涨停/跌停/炸板事件</td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>

        <div class="bento-card table-pane">
          <div class="pane-head">
            <span>申万 L2 分制度涨停共性与演化（{{ commonality.length }} 行业）</span>
          </div>
          <div class="table-scroll">
            <table class="data-table">
              <thead>
                <tr>
                  <th>行业</th>
                  <th>涨停</th>
                  <th>期望</th>
                  <th>超额</th>
                  <th>倍数</th>
                  <th>续/增/离</th>
                  <th>迁移(入/出)</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="cm in commonality" :key="cm.sector_code">
                  <td>
                    <div class="sec-name">{{ cm.sector_name }}</div>
                    <div class="mono muted-xs">{{ cm.sector_code }}</div>
                  </td>
                  <td class="num">{{ excludeSt ? cm.limit_up_count_ex_st : cm.limit_up_count }}</td>
                  <td class="num">{{ fmtNum(excludeSt ? cm.expected_limit_up_ex_st : cm.expected_limit_up) }}</td>
                  <td class="num">{{ fmtNum(excludeSt ? cm.excess_limit_up_ex_st : cm.excess_limit_up) }}</td>
                  <td class="num">{{ fmtNum(excludeSt ? cm.commonality_lift_ex_st : cm.commonality_lift) }}x</td>
                  <td class="num">
                    <span v-if="cm.evolution_continued !== null">
                      {{ cm.evolution_continued }}/{{ cm.evolution_added }}/{{ cm.evolution_left }}
                    </span>
                    <span v-else>—</span>
                  </td>
                  <td class="num">
                    <span v-if="cm.evolution_migrated_in !== null">
                      {{ cm.evolution_migrated_in }}/{{ cm.evolution_migrated_out }}
                    </span>
                    <span v-else>—</span>
                  </td>
                </tr>
                <tr v-if="!commonality.length && !loading">
                  <td colspan="7" class="empty-cell">当日暂无行业涨停共性聚集</td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>
      </div>
    </template>
  </section>
</template>

<style scoped>
.page-wrap {
  display: flex;
  flex-direction: column;
  gap: 12px;
  padding: 0 14px 14px 14px;
  height: 100%;
  overflow: hidden;
}
.header-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 12px 16px;
}
.title-block h2 {
  margin: 0;
  font-size: 16px;
}
.sub {
  font-size: 12px;
  color: var(--text-secondary);
}
.controls {
  display: flex;
  align-items: center;
  gap: 14px;
}
.toggle-st {
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: 12.5px;
  cursor: pointer;
}
.cov-grid {
  display: grid;
  grid-template-columns: repeat(3, 1fr);
  gap: 12px;
}
.cov-card {
  padding: 12px 14px;
}
.cov-title {
  font-size: 12px;
  color: var(--text-secondary);
}
.cov-kpi {
  font-size: 22px;
  font-weight: 700;
  margin: 4px 0;
}
.cov-sub {
  font-size: 11.5px;
  color: var(--text-muted);
}
.split-grid {
  display: grid;
  grid-template-columns: 1.35fr 1fr;
  gap: 12px;
  flex: 1;
  min-height: 0;
}
.table-pane {
  display: flex;
  flex-direction: column;
  min-height: 0;
  padding: 12px;
}
.pane-head {
  display: flex;
  justify-content: space-between;
  font-weight: 600;
  margin-bottom: 10px;
}
.table-scroll {
  flex: 1;
  overflow: auto;
}
.data-table {
  width: 100%;
  border-collapse: collapse;
  font-size: 12.5px;
}
.data-table th,
.data-table td {
  padding: 7px 8px;
  border-bottom: 1px solid var(--border-glass);
  text-align: left;
  white-space: nowrap;
}
.data-table tbody tr {
  cursor: pointer;
}
.data-table tbody tr:hover {
  background: var(--bg-glass-active);
}
.sec-name {
  font-weight: 600;
}
.muted-xs {
  font-size: 11px;
  color: var(--text-muted);
}
.empty-box,
.empty-cell {
  padding: 20px;
  text-align: center;
  color: var(--text-secondary);
}
</style>
