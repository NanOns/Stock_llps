<script setup>
import { computed, onBeforeUnmount, onMounted, ref, watch } from "vue";
import { apiGet, apiPost } from "../api/client.js";
import TradingKlineChart from "../components/TradingKlineChart.vue";
import { navigateTo, terminalState } from "../stores/terminal.js";

const filterText = ref("");
const onlyUniverse = ref(false);
const sortBy = ref("rps20");
const listLoading = ref(false);
const items = ref([]);
const totalCount = ref(0);

const detailLoading = ref(false);
const klineLoading = ref(false);
const profileData = ref(null);
const klineBars = ref([]);
const coord = ref("QFQ");
const period = ref("daily");
const coordNotice = ref("");

let listCtrl = null;
let detailCtrl = null;

function fmtNum(v, d = 2) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
  return Number(v).toFixed(d);
}

function fmtPct(v, d = 2, signed = false) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
  const n = Number(v) * 100;
  const prefix = signed && n > 0 ? "+" : "";
  return `${prefix}${n.toFixed(d)}%`;
}

function fmtAmt(v) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
  const n = Number(v);
  if (n >= 1e8) return `${(n / 1e8).toFixed(2)}亿`;
  if (n >= 1e4) return `${(n / 1e4).toFixed(0)}万`;
  return n.toFixed(0);
}

function colorClass(v) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "c-flat";
  return Number(v) > 0 ? "c-up" : Number(v) < 0 ? "c-down" : "c-flat";
}

function pctBarWidth(v) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "0%";
  return `${Math.max(0, Math.min(100, Number(v) * 100)).toFixed(1)}%`;
}

const isQualified = computed(() => {
  const r = profileData.value?.profile?.exclusion_reason || "";
  return r.includes("通过基础多头");
});

async function loadList() {
  if (!terminalState.initialized || !terminalState.tradeDate) {
    items.value = [];
    totalCount.value = 0;
    return;
  }
  if (listCtrl) listCtrl.abort();
  listCtrl = new AbortController();
  listLoading.value = true;
  try {
    const res = await apiPost(
      "/api/v2/stocks/screen",
      {
        trade_date: terminalState.tradeDate,
        q: filterText.value.trim(),
        only_research_universe: onlyUniverse.value,
        page: 1,
        page_size: 100,
        sort_by: sortBy.value,
        sort_dir: "desc",
      },
      { signal: listCtrl.signal },
    );
    items.value = Array.isArray(res?.items) ? res.items : [];
    totalCount.value = Number(res?.total ?? items.value.length);
    if (!terminalState.selectedSymbol && items.value.length > 0) {
      terminalState.selectedSymbol = items.value[0].ts_code;
    }
  } catch (err) {
    if (err?.name === "AbortError") return;
    items.value = [];
  } finally {
    listLoading.value = false;
  }
}

async function loadDetail() {
  const sym = terminalState.selectedSymbol;
  if (!sym || !terminalState.initialized || !terminalState.tradeDate) {
    profileData.value = null;
    klineBars.value = [];
    return;
  }
  if (detailCtrl) detailCtrl.abort();
  detailCtrl = new AbortController();
  detailLoading.value = true;
  klineLoading.value = true;
  try {
    const [prof, kline] = await Promise.all([
      apiGet(
        "/api/v2/stock/profile",
        { ts_code: sym, trade_date: terminalState.tradeDate },
        { signal: detailCtrl.signal },
      ),
      apiGet(
        "/api/v2/stock/kline",
        {
          ts_code: sym,
          trade_date: terminalState.tradeDate,
          coord: coord.value,
          period: period.value,
          limit: 250,
        },
        { signal: detailCtrl.signal },
      ),
    ]);
    profileData.value = prof;
    klineBars.value = Array.isArray(kline?.bars) ? kline.bars : [];
    coordNotice.value = kline?.coord_notice || "";
  } catch (err) {
    if (err?.name === "AbortError") return;
  } finally {
    detailLoading.value = false;
    klineLoading.value = false;
  }
}

function selectStock(tsCode) {
  terminalState.selectedSymbol = tsCode;
  navigateTo("stocks", { symbol: tsCode });
}

watch(
  () => [terminalState.initialized, terminalState.tradeDate],
  async () => {
    await loadList();
    await loadDetail();
  },
);

watch(() => [terminalState.selectedSymbol, coord.value, period.value], loadDetail);
watch([onlyUniverse, sortBy], loadList);

onMounted(async () => {
  if (terminalState.initialized && terminalState.tradeDate) {
    await loadList();
    await loadDetail();
  }
});

onBeforeUnmount(() => {
  listCtrl?.abort();
  detailCtrl?.abort();
});
</script>

<template>
  <!-- 空湖冷启动终端引导 -->
  <div v-if="terminalState.catalogLoaded && !terminalState.initialized" class="empty-lake">
    <div class="empty-box">
      <div class="empty-tag mono">LAKE_UNINITIALIZED · stock_a_v2</div>
      <h2>数据湖尚未初始化</h2>
      <p>
        当前运行在独立新库 <code class="mono">{{ terminalState.database }}</code>（零访问老库）。
        请先完成小样本或区间冷启动，随后即可浏览双坐标 K 线、全池 RPS 排行与逐股落选诊断。
      </p>
      <div class="empty-actions">
        <button
          class="t-btn t-btn-primary"
          @click="navigateTo('operations', { opsTab: 'initialize' })"
        >
          前往数据初始化
        </button>
        <button
          class="t-btn"
          @click="navigateTo('operations', { opsTab: 'diagnostics' })"
        >
          查看系统诊断
        </button>
      </div>
    </div>
  </div>

  <!-- 专业三栏行情主工作台 -->
  <div v-else class="ws-grid">
    <!-- 左侧：高密度证券报价与筛选面板 -->
    <section class="t-pane ws-list-pane">
      <div class="t-pane-head">
        <span>全池报价 <span class="num c-muted">({{ totalCount }})</span></span>
        <select v-model="sortBy" class="t-select ws-sort">
          <option value="rps20">按 RPS20</option>
          <option value="pct_chg">按涨跌幅</option>
          <option value="raw_amount">按成交额</option>
          <option value="ts_code">按代码</option>
        </select>
      </div>
      <div class="ws-filter-bar">
        <input
          v-model="filterText"
          type="text"
          class="t-input ws-filter-input"
          placeholder="过滤代码/名称…"
          @keyup.enter="loadList"
        />
        <label class="ws-chk">
          <input v-model="onlyUniverse" type="checkbox" /> 仅沪深
        </label>
        <button class="t-btn t-btn-xs" @click="loadList">筛选</button>
      </div>
      <div class="ws-table-scroll">
        <table class="q-table">
          <thead>
            <tr>
              <th>代码 / 名称</th>
              <th class="r">现价</th>
              <th class="r">涨跌</th>
              <th class="r">RPS20</th>
            </tr>
          </thead>
          <tbody>
            <tr v-if="listLoading && !items.length">
              <td colspan="4" class="c-muted" style="text-align: center; padding: 20px">
                加载截面中…
              </td>
            </tr>
            <tr
              v-for="it in items"
              :key="it.ts_code"
              :class="{ selected: it.ts_code === terminalState.selectedSymbol }"
              style="cursor: pointer"
              @click="selectStock(it.ts_code)"
            >
              <td>
                <div class="sym-cell">
                  <span class="sym-name">{{ it.name || it.ts_code }}</span>
                  <span v-if="it.is_bj" class="mini-tag warn">BJ</span>
                  <span v-else-if="it.is_st" class="mini-tag warn">ST</span>
                </div>
                <div class="sym-code mono">{{ it.ts_code }}</div>
              </td>
              <td class="r num" :class="colorClass(it.pct_chg)">
                {{ fmtNum(it.raw_close) }}
              </td>
              <td class="r num" :class="colorClass(it.pct_chg)">
                {{ fmtPct(it.pct_chg, 2, true) }}
              </td>
              <td class="r">
                <div class="rps-cell">
                  <span class="num">{{ fmtNum(it.rps20, 1) }}</span>
                  <div class="rps-bar">
                    <div
                      class="rps-fill"
                      :style="{
                        width:
                          it.rps20 != null
                            ? `${Math.min(100, Math.max(0, it.rps20))}%`
                            : '0%',
                        background:
                          it.rps20 >= 80
                            ? 'var(--up)'
                            : it.rps20 >= 50
                              ? 'var(--accent)'
                              : 'var(--text-muted)',
                      }"
                    ></div>
                  </div>
                </div>
              </td>
            </tr>
          </tbody>
        </table>
      </div>
    </section>

    <!-- 右侧主区：行情头栏 + TradingView K 线 + 底部量化指标带 -->
    <section class="ws-right">
      <!-- 1. 精密行情头栏 -->
      <div class="t-pane quote-header">
        <template v-if="profileData?.basic">
          <div class="qh-main">
            <div class="qh-title">
              <span class="qh-name">{{ profileData.basic.name }}</span>
              <span class="qh-code mono">{{ profileData.basic.ts_code }}</span>
              <span v-if="profileData.basic.is_st" class="t-badge t-badge-warn">ST</span>
              <span
                class="t-badge"
                :class="profileData.basic.is_bj ? 't-badge-warn' : 't-badge-accent'"
              >
                {{ profileData.basic.is_bj ? "北交所·基础可读" : "沪深研究池" }}
              </span>
              <span class="t-badge t-badge-neutral mono">
                {{ profileData.profile?.bar_state || "UNKNOWN" }}
              </span>
            </div>

            <div class="qh-prices">
              <span
                class="qh-last num"
                :class="colorClass(profileData.profile?.pct_chg)"
              >
                {{ fmtNum(profileData.profile?.raw_close) }}
              </span>
              <span
                class="qh-chg num"
                :class="colorClass(profileData.profile?.pct_chg)"
              >
                {{ fmtPct(profileData.profile?.pct_chg, 2, true) }}
              </span>
              <span class="qh-kv">
                额 <strong class="num">{{ fmtAmt(profileData.profile?.raw_amount) }}</strong>
              </span>
              <span class="qh-kv">
                换手 <strong class="num">{{ fmtPct(profileData.profile?.turnover_rate) }}</strong>
              </span>
              <span class="qh-kv">
                总市值 <strong class="num">{{ fmtAmt(profileData.profile?.total_mv) }}</strong>
              </span>
            </div>
          </div>

          <!-- 精炼入围/落选诊断条 -->
          <div
            id="v2-exclusion-reason"
            class="qh-diag"
            :class="isQualified ? 'is-pass' : 'is-drop'"
          >
            <span class="status-dot" :class="isQualified ? 'ok' : 'warn'"></span>
            <span class="qh-diag-label">{{ isQualified ? "研究入围" : "落选诊断" }}</span>
            <span class="qh-diag-text">
              {{ profileData.profile?.exclusion_reason || "—" }}
            </span>
          </div>
        </template>
        <div v-else class="c-muted" style="padding: 14px">
          {{ detailLoading ? "正在加载个股档案…" : "请从左侧列表选择任意标的查看行情与量化诊断" }}
        </div>
      </div>

      <!-- 2. 中央大面积 TradingView K 线图 -->
      <div class="t-pane ws-chart-pane">
        <TradingKlineChart
          v-model:coord="coord"
          v-model:period="period"
          :bars="klineBars"
          :coord-notice="coordNotice"
          :loading="klineLoading"
        />
      </div>

      <!-- 3. 底部四栏专业量化指标带 -->
      <div class="metrics-strip">
        <!-- 栏 1：RPS 动量矩阵 -->
        <div class="t-pane m-card">
          <div class="m-title">RPS 动量横截面</div>
          <div class="m-rows num">
            <div class="m-row">
              <span class="c-muted">RPS5</span>
              <strong>{{ fmtNum(profileData?.profile?.rps5, 1) }}</strong>
              <span :class="colorClass(profileData?.profile?.rps5_chg1)">
                1D {{ fmtNum(profileData?.profile?.rps5_chg1, 1) }}
              </span>
              <span :class="colorClass(profileData?.profile?.rps5_chg3)">
                3D {{ fmtNum(profileData?.profile?.rps5_chg3, 1) }}
              </span>
            </div>
            <div class="m-row">
              <span class="c-muted">RPS20</span>
              <strong>{{ fmtNum(profileData?.profile?.rps20, 1) }}</strong>
              <span :class="colorClass(profileData?.profile?.rps20_chg1)">
                1D {{ fmtNum(profileData?.profile?.rps20_chg1, 1) }}
              </span>
              <span :class="colorClass(profileData?.profile?.rps20_chg3)">
                3D {{ fmtNum(profileData?.profile?.rps20_chg3, 1) }}
              </span>
            </div>
            <div class="m-row">
              <span class="c-muted">长窗</span>
              <span>RPS60 <strong>{{ fmtNum(profileData?.profile?.rps60, 1) }}</strong></span>
              <span>RPS120 <strong>{{ fmtNum(profileData?.profile?.rps120, 1) }}</strong></span>
            </div>
          </div>
        </div>

        <!-- 栏 2：5 年估值中秩分位 -->
        <div class="t-pane m-card">
          <div class="m-title">估值 5 年中秩分位</div>
          <div class="val-rows num">
            <div class="val-row">
              <span class="c-muted">PE_TTM</span>
              <strong>{{ fmtNum(profileData?.profile?.pe_ttm, 2) }}</strong>
              <div class="pct-track">
                <div
                  class="pct-fill"
                  :style="{ width: pctBarWidth(profileData?.profile?.pe_ttm_pct5y) }"
                ></div>
              </div>
              <span class="pct-txt">{{ fmtPct(profileData?.profile?.pe_ttm_pct5y, 0) }}</span>
            </div>
            <div class="val-row">
              <span class="c-muted">PB</span>
              <strong>{{ fmtNum(profileData?.profile?.pb, 2) }}</strong>
              <div class="pct-track">
                <div
                  class="pct-fill"
                  :style="{ width: pctBarWidth(profileData?.profile?.pb_pct5y) }"
                ></div>
              </div>
              <span class="pct-txt">{{ fmtPct(profileData?.profile?.pb_pct5y, 0) }}</span>
            </div>
            <div class="val-row">
              <span class="c-muted">股息TTM</span>
              <strong>{{ fmtPct(profileData?.profile?.dv_ttm, 2) }}</strong>
              <div class="pct-track">
                <div
                  class="pct-fill ok"
                  :style="{ width: pctBarWidth(profileData?.profile?.dv_ttm_pct5y) }"
                ></div>
              </div>
              <span class="pct-txt">{{ fmtPct(profileData?.profile?.dv_ttm_pct5y, 0) }}</span>
            </div>
          </div>
        </div>

        <!-- 栏 3：量价与波动结构 -->
        <div class="t-pane m-card">
          <div class="m-title">Core 量价与波动结构</div>
          <div class="kv-grid num">
            <div>
              <span class="c-muted">均线排列</span>
              <strong
                :class="
                  profileData?.profile?.ma_bull === true
                    ? 'c-up'
                    : profileData?.profile?.ma_bull === false
                      ? 'c-down'
                      : 'c-muted'
                "
              >
                {{
                  profileData?.profile?.ma_bull === true
                    ? "多头排列"
                    : profileData?.profile?.ma_bull === false
                      ? "非多头"
                      : "未就绪"
                }}
              </strong>
            </div>
            <div>
              <span class="c-muted">ATR20 (QFQ)</span>
              <strong>{{ fmtNum(profileData?.technical?.qfq_atr20, 3) }}</strong>
            </div>
            <div>
              <span class="c-muted">前20高 (QFQ)</span>
              <strong>{{ fmtNum(profileData?.technical?.qfq_prior_high20, 2) }}</strong>
            </div>
            <div>
              <span class="c-muted">换手 60D分位</span>
              <strong>{{ fmtNum(profileData?.profile?.turnover_pct60, 1) }}</strong>
            </div>
          </div>
        </div>

        <!-- 栏 4：连续区间收益 -->
        <div class="t-pane m-card">
          <div class="m-title">固定会话区间收益 (HFQ)</div>
          <div class="kv-grid num">
            <div>
              <span class="c-muted">1日收益</span>
              <strong :class="colorClass(profileData?.technical?.ret1)">
                {{ fmtPct(profileData?.technical?.ret1, 2, true) }}
              </strong>
            </div>
            <div>
              <span class="c-muted">3日收益</span>
              <strong :class="colorClass(profileData?.technical?.ret3)">
                {{ fmtPct(profileData?.technical?.ret3, 2, true) }}
              </strong>
            </div>
            <div>
              <span class="c-muted">5日收益</span>
              <strong :class="colorClass(profileData?.technical?.ret5)">
                {{ fmtPct(profileData?.technical?.ret5, 2, true) }}
              </strong>
            </div>
            <div>
              <span class="c-muted">20日收益</span>
              <strong :class="colorClass(profileData?.technical?.ret20)">
                {{ fmtPct(profileData?.technical?.ret20, 2, true) }}
              </strong>
            </div>
          </div>
        </div>
      </div>
    </section>
  </div>
</template>

<style scoped>
.empty-lake {
  flex: 1;
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 24px;
}
.empty-box {
  max-width: 520px;
  padding: 28px;
  background: var(--bg-panel);
  border: 1px solid var(--border-strong);
  border-radius: 6px;
}
.empty-tag {
  font-size: 11px;
  color: var(--warn);
  margin-bottom: 8px;
}
.empty-box h2 {
  margin: 0 0 8px 0;
  font-size: 18px;
}
.empty-box p {
  margin: 0 0 18px 0;
  color: var(--text-secondary);
  line-height: 1.6;
}
.empty-actions {
  display: flex;
  gap: 10px;
}

.ws-grid {
  display: grid;
  grid-template-columns: 300px 1fr;
  gap: 4px;
  padding: 4px;
  flex: 1;
  min-height: 0;
}
.ws-list-pane {
  overflow: hidden;
}
.ws-sort {
  height: 22px;
  font-size: 11px;
  padding: 0 6px;
}
.ws-filter-bar {
  display: flex;
  align-items: center;
  gap: 6px;
  padding: 6px 8px;
  border-bottom: 1px solid var(--border-subtle);
}
.ws-filter-input {
  flex: 1;
  min-width: 0;
  height: 24px;
  font-size: 11.5px;
}
.ws-chk {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  font-size: 11.5px;
  color: var(--text-secondary);
  white-space: nowrap;
  cursor: pointer;
}
.ws-table-scroll {
  flex: 1;
  overflow-y: auto;
}
.sym-cell {
  display: flex;
  align-items: center;
  gap: 4px;
}
.sym-name {
  font-weight: 600;
  color: var(--text-primary);
}
.sym-code {
  font-size: 10.5px;
  color: var(--text-muted);
}
.mini-tag {
  font-size: 9.5px;
  padding: 0 3px;
  border-radius: 2px;
  font-weight: 600;
}
.mini-tag.warn {
  background: var(--warn-bg);
  color: var(--warn);
}
.rps-cell {
  display: flex;
  flex-direction: column;
  align-items: flex-end;
  gap: 2px;
}
.rps-bar {
  width: 44px;
  height: 3px;
  background: var(--border-subtle);
  border-radius: 2px;
  overflow: hidden;
}
.rps-fill {
  height: 100%;
}

.ws-right {
  display: flex;
  flex-direction: column;
  gap: 4px;
  min-width: 0;
  min-height: 0;
}
.quote-header {
  padding: 8px 12px;
  gap: 6px;
  flex-shrink: 0;
}
.qh-main {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 10px;
}
.qh-title {
  display: flex;
  align-items: center;
  gap: 8px;
}
.qh-name {
  font-size: 16px;
  font-weight: 700;
}
.qh-code {
  font-size: 12.5px;
  color: var(--text-secondary);
}
.qh-prices {
  display: flex;
  align-items: baseline;
  gap: 14px;
}
.qh-last {
  font-size: 20px;
  font-weight: 700;
}
.qh-chg {
  font-size: 13px;
  font-weight: 600;
}
.qh-kv {
  font-size: 12px;
  color: var(--text-secondary);
}
.qh-kv strong {
  color: var(--text-primary);
  margin-left: 3px;
}
.qh-diag {
  display: flex;
  align-items: center;
  gap: 7px;
  padding: 4px 9px;
  border-radius: 3px;
  font-size: 12px;
}
.qh-diag.is-pass {
  background: var(--ok-bg);
  color: var(--ok);
}
.qh-diag.is-drop {
  background: var(--bg-elevated);
  border-left: 2px solid var(--warn);
  color: var(--text-primary);
}
.qh-diag-label {
  font-weight: 600;
  flex-shrink: 0;
}
.qh-diag-text {
  color: var(--text-secondary);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.qh-diag.is-pass .qh-diag-text {
  color: var(--ok);
}

.ws-chart-pane {
  flex: 1;
  min-height: 260px;
  overflow: hidden;
}

.metrics-strip {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 4px;
  flex-shrink: 0;
}
.m-card {
  padding: 8px 10px;
  gap: 6px;
}
.m-title {
  font-size: 11px;
  font-weight: 600;
  color: var(--text-secondary);
  letter-spacing: 0.2px;
}
.m-rows {
  display: flex;
  flex-direction: column;
  gap: 4px;
  font-size: 12px;
}
.m-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 6px;
}
.val-rows {
  display: flex;
  flex-direction: column;
  gap: 5px;
  font-size: 12px;
}
.val-row {
  display: grid;
  grid-template-columns: 52px 46px 1fr 34px;
  align-items: center;
  gap: 6px;
}
.pct-track {
  height: 5px;
  background: var(--bg-input);
  border-radius: 2px;
  overflow: hidden;
}
.pct-fill {
  height: 100%;
  background: var(--accent);
}
.pct-fill.ok {
  background: var(--ok);
}
.pct-txt {
  text-align: right;
  font-size: 11px;
  color: var(--text-secondary);
}
.kv-grid {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 6px 10px;
  font-size: 12px;
}
.kv-grid > div {
  display: flex;
  flex-direction: column;
  gap: 1px;
}
.kv-grid span {
  font-size: 10.5px;
}
</style>
