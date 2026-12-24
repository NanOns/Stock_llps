<script setup>
import { onBeforeUnmount, ref, watch } from "vue";
import { apiGet } from "../api/client.js";
import { navigateTo, reconcileSnapshotSeq, terminalState } from "../stores/terminal.js";

const level = ref("L2");
const loading = ref(false);
const errorMsg = ref("");
const sectors = ref([]);
const selectedSector = ref(null);
const frozenBasket = ref([]);
const basketLoading = ref(false);

let boardCtrl = null;
let basketCtrl = null;

function fmtPct(v) {
  if (v === null || v === undefined || !Number.isFinite(Number(v))) return "—";
  return `${(Number(v) * 100).toFixed(1)}%`;
}

function fmtNum(v, digits = 1) {
  if (v === null || v === undefined || !Number.isFinite(Number(v))) return "—";
  return Number(v).toFixed(digits);
}

async function fetchBoard() {
  if (!terminalState.initialized || !terminalState.tradeDate) {
    sectors.value = [];
    selectedSector.value = null;
    frozenBasket.value = [];
    return;
  }
  if (boardCtrl) boardCtrl.abort();
  const ctrl = new AbortController();
  boardCtrl = ctrl;
  loading.value = true;
  errorMsg.value = "";
  try {
    const res = await apiGet(
      "/api/v2/sectors/board",
      { trade_date: terminalState.tradeDate, sector_level: level.value },
      { signal: ctrl.signal },
    );
    if (boardCtrl !== ctrl) return;
    reconcileSnapshotSeq(res?.snapshot_seq);
    sectors.value = Array.isArray(res?.sectors) ? res.sectors : [];
    if (
      selectedSector.value &&
      !sectors.value.some((s) => s.sector_code === selectedSector.value.sector_code)
    ) {
      selectedSector.value = null;
      frozenBasket.value = [];
    }
  } catch (err) {
    if (err?.name === "AbortError") return;
    errorMsg.value = err?.message || "加载行业板块数据失败";
  } finally {
    if (boardCtrl === ctrl) loading.value = false;
  }
}

async function openSectorDetail(row) {
  selectedSector.value = row;
  if (!row || !terminalState.tradeDate) {
    frozenBasket.value = [];
    return;
  }
  if (basketCtrl) basketCtrl.abort();
  const ctrl = new AbortController();
  basketCtrl = ctrl;
  basketLoading.value = true;
  try {
    const res = await apiGet(
      "/api/v2/sectors/board",
      {
        trade_date: terminalState.tradeDate,
        sector_level: level.value,
        sector_code: row.sector_code,
      },
      { signal: ctrl.signal },
    );
    if (basketCtrl !== ctrl) return;
    frozenBasket.value = Array.isArray(res?.frozen_basket) ? res.frozen_basket : [];
  } catch (err) {
    if (err?.name === "AbortError") return;
    frozenBasket.value = [];
  } finally {
    if (basketCtrl === ctrl) basketLoading.value = false;
  }
}

watch(
  () => [terminalState.tradeDate, terminalState.snapshotVersion, level.value],
  () => fetchBoard(),
  { immediate: true },
);

onBeforeUnmount(() => {
  if (boardCtrl) boardCtrl.abort();
  if (basketCtrl) basketCtrl.abort();
});
</script>

<template>
  <section class="page-wrap">
    <div class="bento-card header-bar">
      <div class="title-block">
        <h2>申万 PIT 行业板块与 R03 轮动</h2>
        <span class="sub">
          仅消费申万 PIT 区间（历史物理排除 TDX GN）· 有效门 ≥5 且 ≥80% · Wilson z=1.96
        </span>
      </div>
      <div class="m-pill-group">
        <button
          v-for="lv in ['L1', 'L2', 'L3']"
          :key="lv"
          :class="{ active: level === lv }"
          @click="level = lv"
        >
          申万 {{ lv }}
        </button>
      </div>
    </div>

    <div v-if="errorMsg" class="bento-card warn-box">{{ errorMsg }}</div>
    <div v-else-if="!terminalState.initialized" class="bento-card empty-box">
      数据湖尚未初始化，请先前往「初始化」完成采集与计算。
    </div>

    <div v-else class="split-grid">
      <div class="bento-card table-pane">
        <div class="pane-head">
          <span>{{ level }} 行业强度与涨停共性（共 {{ sectors.length }} 个）</span>
          <span v-if="loading" class="muted">加载中…</span>
        </div>
        <div class="table-scroll">
          <table class="data-table">
            <thead>
              <tr>
                <th>行业</th>
                <th>资格</th>
                <th>轮动</th>
                <th>成员/有效</th>
                <th>RS5%</th>
                <th>RS20%</th>
                <th>宽度</th>
                <th>Wilson</th>
                <th>涨停/倍</th>
                <th>演化(续/增/离)</th>
              </tr>
            </thead>
            <tbody>
              <tr
                v-for="s in sectors"
                :key="s.sector_code"
                :class="{ active: selectedSector?.sector_code === s.sector_code }"
                @click="openSectorDetail(s)"
              >
                <td>
                  <div class="sec-name">{{ s.sector_name }}</div>
                  <div class="mono muted-xs">{{ s.sector_code }}</div>
                </td>
                <td>
                  <span class="chip" :class="s.qual_tier === 'CONFIRMED' ? 'chip-ok' : s.qual_tier === 'WARM' ? 'chip-accent' : 'chip-warn'">
                    {{ s.qual_tier }}
                  </span>
                </td>
                <td class="mono">{{ s.rotation_state }}</td>
                <td class="num">{{ s.member_count }}/{{ s.active_count }}</td>
                <td class="num">{{ fmtNum(s.rs5_pct, 1) }}</td>
                <td class="num">{{ fmtNum(s.rs20_pct, 1) }}</td>
                <td class="num">{{ fmtPct(s.breadth) }}</td>
                <td class="num">{{ fmtPct(s.wilson_lower) }}</td>
                <td class="num">
                  {{ s.limit_up_count ?? 0 }} / {{ fmtNum(s.commonality_lift, 2) }}x
                </td>
                <td class="num">
                  <span v-if="s.evolution_continued !== null">
                    {{ s.evolution_continued }}/{{ s.evolution_added }}/{{ s.evolution_left }}
                  </span>
                  <span v-else class="muted">—</span>
                </td>
              </tr>
              <tr v-if="!sectors.length && !loading">
                <td colspan="10" class="empty-cell">当日暂无行业聚合数据</td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>

      <div class="bento-card detail-pane">
        <div class="pane-head">
          <span>
            {{
              selectedSector
                ? `${selectedSector.sector_name} (${selectedSector.sector_code}) 冻结篮子与冲突审计`
                : "点击左侧行业查看冻结篮子成员"
            }}
          </span>
        </div>
        <div v-if="selectedSector" class="detail-meta">
          <span>重叠冲突股数：<b>{{ selectedSector.overlap_conflict_count }}</b></span>
          <span>停牌估值出生：<b>{{ selectedSector.has_suspended_birth_member ? "是" : "否" }}</b></span>
          <span>成员迁移(入/出)：<b>{{ selectedSector.evolution_migrated_in ?? "—" }}/{{ selectedSector.evolution_migrated_out ?? "—" }}</b></span>
        </div>
        <div v-if="basketLoading" class="empty-cell">正在读取冻结篮子…</div>
        <div v-else-if="selectedSector && !frozenBasket.length" class="empty-cell">
          当前该行业无活跃 R03 冻结篮子（轮动状态：{{ selectedSector.rotation_state }}）
        </div>
        <div v-else-if="frozenBasket.length" class="table-scroll">
          <table class="data-table">
            <thead>
              <tr>
                <th>代码/名称</th>
                <th>出生日</th>
                <th>来源</th>
                <th>权重</th>
                <th>b价/p价</th>
                <th>S0/U0/H0</th>
                <th>形成/后继</th>
              </tr>
            </thead>
            <tbody>
              <tr
                v-for="m in frozenBasket"
                :key="m.ts_code"
                @click="navigateTo('stocks', { symbol: m.ts_code })"
              >
                <td>
                  <div class="sec-name">{{ m.name }}</div>
                  <div class="mono muted-xs">{{ m.ts_code }}</div>
                </td>
                <td class="num">{{ m.birth_date }}</td>
                <td>
                  <span class="chip" :class="m.birth_price_source === 'MARKED_ESTIMATE' ? 'chip-warn' : 'chip-ok'">
                    {{ m.birth_price_source === "MARKED_ESTIMATE" ? `停牌估(${m.suspend_quote_age}d)` : "实价" }}
                  </span>
                </td>
                <td class="num">{{ fmtPct(m.weight) }}</td>
                <td class="num">{{ fmtNum(m.b_price, 2) }} / {{ fmtNum(m.p_price, 2) }}</td>
                <td class="mono">
                  {{ m.in_s0_seed ? "S" : "·" }}{{ m.in_u0_up ? "U" : "·" }}{{ m.in_h0_strong ? "H" : "·" }}
                </td>
                <td class="num">
                  {{ fmtPct(m.formation_r) }} / {{ fmtPct(m.post_r) }}
                </td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>
    </div>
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
.split-grid {
  display: grid;
  grid-template-columns: 1.4fr 1fr;
  gap: 12px;
  flex: 1;
  min-height: 0;
}
.table-pane,
.detail-pane {
  display: flex;
  flex-direction: column;
  min-height: 0;
  padding: 12px;
}
.pane-head {
  display: flex;
  justify-content: space-between;
  align-items: center;
  font-weight: 600;
  margin-bottom: 10px;
}
.detail-meta {
  display: flex;
  gap: 16px;
  font-size: 12px;
  color: var(--text-secondary);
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
.data-table tbody tr:hover,
.data-table tbody tr.active {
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
.warn-box,
.empty-cell {
  padding: 20px;
  text-align: center;
  color: var(--text-secondary);
}
</style>
