<script setup>
import { NButton, NCheckbox, NTabPane, NTabs, NTag } from "naive-ui";
import { computed, onBeforeUnmount, onMounted, ref, watch } from "vue";
import { useRoute, useRouter } from "vue-router";
import { apiGet, apiPost } from "../api/client.js";
import TradingKlineChart from "../components/TradingKlineChart.vue";
import { useTerminalStore } from "../stores/terminal.js";

const store = useTerminalStore();
const route = useRoute();
const router = useRouter();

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
const klineAnchors = ref([]);
const coord = ref("QFQ");
const period = ref("daily");
const coordNotice = ref("");
const calendarWarning = ref("");
const activeDetailTab = ref("");
const tabLoading = ref(false);
const tabError = ref("");
const tabData = ref({ fund: null, finance: null, chips: null });

let listCtrl = null;
let detailCtrl = null;
let tabCtrl = null;

function fmtNum(v, d = 2) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
  return Number(v).toFixed(d);
}
function fmtPct(v, d = 2, signed = false) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
  const n = Number(v) * 100;
  return `${signed && n > 0 ? "+" : ""}${n.toFixed(d)}%`;
}
function fmtAmt(v) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
  const n = Number(v);
  const abs = Math.abs(n);
  if (abs >= 1e8) return `${(n / 1e8).toFixed(2)}亿`;
  if (abs >= 1e4) return `${(n / 1e4).toFixed(0)}万`;
  return n.toFixed(0);
}
function colorClass(v) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "c-flat";
  return Number(v) > 0 ? "c-up" : Number(v) < 0 ? "c-down" : "c-flat";
}
function pctPos(v) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return 0;
  return Math.max(0, Math.min(100, Number(v) * 100));
}

const isQualified = computed(() =>
  (profileData.value?.profile?.exclusion_reason || "").includes("通过基础多头"),
);

async function loadList() {
  if (!store.initialized || !store.tradeDate) {
    items.value = [];
    totalCount.value = 0;
    return false;
  }
  if (listCtrl) listCtrl.abort();
  const ctrl = new AbortController();
  listCtrl = ctrl;
  listLoading.value = true;
  try {
    const res = await apiPost(
      "/api/v2/stocks/screen",
      {
        trade_date: store.tradeDate,
        q: filterText.value.trim(),
        only_research_universe: onlyUniverse.value,
        page: 1,
        page_size: 100,
        sort_by: sortBy.value,
        sort_dir: "desc",
      },
      { signal: ctrl.signal },
    );
    if (listCtrl !== ctrl) return false;
    store.reconcileSnapshotSeq(res?.snapshot_seq);
    items.value = Array.isArray(res?.items) ? res.items : [];
    totalCount.value = Number(res?.total ?? items.value.length);
    if (!store.selectedSymbol && items.value.length > 0) {
      store.selectedSymbol = items.value[0].ts_code;
      router.replace({ path: "/stocks", query: { symbol: store.selectedSymbol } });
    }
    return true;
  } catch (err) {
    if (err?.name === "AbortError" || listCtrl !== ctrl) return false;
    items.value = [];
    totalCount.value = 0;
    return false;
  } finally {
    if (listCtrl === ctrl) {
      listLoading.value = false;
    }
  }
}

async function loadDetail() {
  const sym = store.selectedSymbol;
  if (!sym || !store.initialized || !store.tradeDate) {
    profileData.value = null;
    klineBars.value = [];
    klineAnchors.value = [];
    calendarWarning.value = "";
    return;
  }
  if (detailCtrl) detailCtrl.abort();
  const ctrl = new AbortController();
  detailCtrl = ctrl;
  detailLoading.value = true;
  klineLoading.value = true;
  try {
    const [prof, kline] = await Promise.all([
      apiGet(
        "/api/v2/stock/profile",
        { ts_code: sym, trade_date: store.tradeDate },
        { signal: ctrl.signal },
      ),
      apiGet(
        "/api/v2/stock/kline",
        {
          ts_code: sym,
          trade_date: store.tradeDate,
          coord: coord.value,
          period: period.value,
          limit: period.value === "daily" ? 750 : period.value === "weekly" ? 360 : 120,
        },
        { signal: ctrl.signal },
      ),
    ]);
    if (detailCtrl !== ctrl) return;
    store.reconcileSnapshotSeq(prof?.snapshot_seq ?? kline?.snapshot_seq);
    profileData.value = prof;
    klineBars.value = Array.isArray(kline?.bars) ? kline.bars : [];
    klineAnchors.value = Array.isArray(kline?.d1_anchors) ? kline.d1_anchors : [];
    coordNotice.value = kline?.coord_notice || "";
    calendarWarning.value = kline?.calendar_coverage_warning || "";
  } catch (err) {
    if (err?.name === "AbortError" || detailCtrl !== ctrl) return;
    profileData.value = null;
    klineBars.value = [];
    klineAnchors.value = [];
    coordNotice.value = "";
    calendarWarning.value = "";
  } finally {
    if (detailCtrl === ctrl) {
      detailLoading.value = false;
      klineLoading.value = false;
    }
  }
}

function selectStock(tsCode) {
  store.selectedSymbol = tsCode;
  router.replace({ path: "/stocks", query: { symbol: tsCode } });
}

async function loadDetailTab(tabName) {
  const sym = store.selectedSymbol;
  if (!sym || !store.tradeDate || !tabName) return;
  if (tabCtrl) tabCtrl.abort();
  const ctrl = new AbortController();
  tabCtrl = ctrl;
  tabLoading.value = true;
  tabError.value = "";
  try {
    const res = await apiGet(
      "/api/v2/stock/tab",
      { ts_code: sym, name: tabName, trade_date: store.tradeDate },
      { signal: ctrl.signal },
    );
    if (tabCtrl !== ctrl) return;
    tabData.value = { ...tabData.value, [tabName]: res };
  } catch (err) {
    if (err?.name === "AbortError" || tabCtrl !== ctrl) return;
    tabData.value = { ...tabData.value, [tabName]: null };
    tabError.value = err?.message || "加载失败，请重试";
  } finally {
    if (tabCtrl === ctrl) tabLoading.value = false;
  }
}

function onDetailTabChange(name) {
  activeDetailTab.value = name;
  loadDetailTab(name);
}

function lightTagType(status, isPositive = false) {
  if (status === "HIT") return isPositive ? "success" : "error";
  if (status === "CLEAR") return "default";
  if (status === "NOT_APPLICABLE") return "info";
  return "warning";
}

watch(
  () => route.query.symbol,
  (sym) => {
    if (typeof sym === "string" && sym.trim() && sym !== store.selectedSymbol) {
      store.selectedSymbol = sym.trim();
    }
  },
  { immediate: true },
);

watch(
  () => [store.initialized, store.tradeDate, store.snapshotVersion],
  async () => {
    const ok = await loadList();
    if (ok) await loadDetail();
  },
);
watch(() => [store.selectedSymbol, coord.value, period.value], loadDetail);
watch(
  () => [store.selectedSymbol, store.tradeDate, store.snapshotVersion],
  () => {
    tabData.value = { fund: null, finance: null, chips: null };
    if (activeDetailTab.value) loadDetailTab(activeDetailTab.value);
  },
);
watch([onlyUniverse, sortBy], loadList);

onMounted(async () => {
  if (store.initialized && store.tradeDate) {
    await loadList();
    await loadDetail();
  }
});
onBeforeUnmount(() => {
  listCtrl?.abort();
  detailCtrl?.abort();
  tabCtrl?.abort();
});
</script>

<template>
  <!-- 空湖冷启动：现代产品 Hero 引导 -->
  <div v-if="store.catalogLoaded && !store.initialized" class="hero-empty">
    <div class="bento hero-card">
      <div class="chip chip-accent mono" style="align-self: flex-start">
        <span class="pulse-dot ok"></span>
        STOCK A · QUANT ENGINE V2
      </div>
      <h1 class="hero-title">开启你的下一代 A 股量化研究</h1>
      <p class="hero-desc">
        独立新库 <code class="mono">{{ store.database }}</code> + Parquet 不可变数据湖已就绪。
        完成首次初始化后，即可毫秒级切换任意历史研究日、探索 TradingView 级双坐标 K 线与全池量化诊断。
      </p>
      <div class="hero-actions">
        <NButton type="primary" @click="router.push('/operations/initialize')">
          立即初始化数据湖 →
        </NButton>
        <NButton @click="router.push('/operations/diagnostics')">
          查看环境诊断
        </NButton>
      </div>
    </div>
  </div>

  <!-- 主工作台 Bento Grid -->
  <div v-else class="bento-workspace">
    <!-- 左栏：现代报价卡片流 -->
    <aside class="bento side-feed">
      <div class="bento-head">
        <span>市场报价 <span class="num c-muted">{{ totalCount }}</span></span>
        <select v-model="sortBy" class="m-select sf-sort">
          <option value="rps20">RPS20 强度</option>
          <option value="pct_chg">当日涨跌幅</option>
          <option value="raw_amount">成交额</option>
          <option value="ts_code">代码</option>
        </select>
      </div>

      <div class="sf-tools">
        <input
          v-model="filterText"
          type="text"
          class="m-input sf-search"
          placeholder="筛选代码或名称…"
          @keyup.enter="loadList"
        />
        <NCheckbox v-model:checked="onlyUniverse" size="small">沪深</NCheckbox>
      </div>

      <div class="sf-list">
        <div v-if="listLoading && !items.length" class="sf-empty">加载全池截面…</div>
        <div
          v-for="it in items"
          :key="it.ts_code"
          class="stock-tile"
          :class="{ active: it.ts_code === store.selectedSymbol }"
          @click="selectStock(it.ts_code)"
        >
          <div class="st-top">
            <div class="st-id">
              <span class="st-name">{{ it.name || it.ts_code }}</span>
              <span v-if="it.is_bj" class="st-tag warn">BJ</span>
              <span v-else-if="it.is_st" class="st-tag warn">ST</span>
            </div>
            <span class="st-price num" :class="colorClass(it.pct_chg)">
              {{ fmtNum(it.raw_close) }}
            </span>
          </div>
          <div class="st-mid">
            <span class="st-code mono">{{ it.ts_code }}</span>
            <span
              class="st-chg num"
              :class="it.pct_chg > 0 ? 'up' : it.pct_chg < 0 ? 'down' : 'flat'"
            >
              {{ fmtPct(it.pct_chg, 2, true) }}
            </span>
          </div>
          <div class="st-bot">
            <span class="st-rps-lbl mono">RPS20 {{ fmtNum(it.rps20, 1) }}</span>
            <div class="st-rps-track">
              <div
                class="st-rps-bar"
                :style="{
                  width: it.rps20 != null ? `${Math.min(100, Math.max(0, it.rps20))}%` : '0%',
                  background:
                    it.rps20 >= 80
                      ? 'linear-gradient(90deg, #ff4d6d, #fbbf24)'
                      : 'linear-gradient(90deg, #6366f1, #06b6d4)',
                }"
              ></div>
            </div>
          </div>
        </div>
      </div>
    </aside>

    <!-- 右侧主区：行情头栏 + K线大卡 + 4 张 Bento 因子卡 -->
    <section class="main-col">
      <!-- 行情头栏 Bento -->
      <div class="bento hero-quote">
        <template v-if="profileData?.basic">
          <div class="hq-row">
            <div class="hq-left">
              <div class="hq-title-line">
                <h2 class="hq-name">{{ profileData.basic.name }}</h2>
                <span class="hq-code mono">{{ profileData.basic.ts_code }}</span>
                <NTag v-if="profileData.basic.is_st" size="tiny" type="warning" round>ST</NTag>
                <NTag
                  size="tiny"
                  round
                  :type="profileData.basic.is_bj ? 'warning' : 'info'"
                >
                  {{ profileData.basic.is_bj ? "北交所 · 基础可读" : "沪深正式池" }}
                </NTag>
                <span class="chip chip-neutral mono">
                  {{ profileData.profile?.bar_state || "UNKNOWN" }}
                </span>
              </div>

              <!-- 精炼流光诊断胶囊 -->
              <div
                id="v2-exclusion-reason"
                class="hq-diag"
                :class="isQualified ? 'pass' : 'drop'"
              >
                <span class="pulse-dot" :class="isQualified ? 'ok' : 'warn'"></span>
                <span class="hq-diag-tag">{{ isQualified ? "研究入围" : "落选诊断" }}</span>
                <span class="hq-diag-msg">{{ profileData.profile?.exclusion_reason || "—" }}</span>
              </div>
            </div>

            <div class="hq-right">
              <div class="hq-price-wrap">
                <span
                  class="hq-price num"
                  :class="colorClass(profileData.profile?.pct_chg)"
                >
                  {{ fmtNum(profileData.profile?.raw_close) }}
                </span>
                <span
                  class="chip num"
                  :class="
                    profileData.profile?.pct_chg > 0
                      ? 'chip-up'
                      : profileData.profile?.pct_chg < 0
                        ? 'chip-down'
                        : 'chip-neutral'
                  "
                >
                  {{ fmtPct(profileData.profile?.pct_chg, 2, true) }}
                </span>
              </div>
              <div class="hq-stats num">
                <div><span>成交额</span><b>{{ fmtAmt(profileData.profile?.raw_amount) }}</b></div>
                <div><span>换手率</span><b>{{ fmtPct(profileData.profile?.turnover_rate) }}</b></div>
                <div><span>总市值</span><b>{{ fmtAmt(profileData.profile?.total_mv) }}</b></div>
              </div>
            </div>
          </div>
        </template>
        <div v-else class="c-muted" style="padding: 18px">
          {{ detailLoading ? "加载标的档案…" : "从左侧选择任意标的开始研究" }}
        </div>
      </div>

      <!-- 主 K 线 Bento 大卡 -->
      <div class="bento chart-bento">
        <TradingKlineChart
          v-model:coord="coord"
          v-model:period="period"
          :bars="klineBars"
          :d1-anchors="klineAnchors"
          :coord-notice="coordNotice"
          :calendar-warning="calendarWarning"
          :loading="klineLoading"
        />
      </div>

      <!-- 底部 4 张 Bento 量化因子卡 -->
      <div class="factor-bento-row">
        <!-- 卡 1：RPS 动量 -->
        <div class="bento f-card">
          <div class="f-head">
            <span>RPS 横截面动量</span>
            <span class="chip chip-accent mono">
              {{ fmtNum(profileData?.profile?.rps20, 1) }}
            </span>
          </div>
          <div class="f-rps-grid num">
            <div class="f-rps-box">
              <span class="f-lbl">RPS5</span>
              <strong class="f-big">{{ fmtNum(profileData?.profile?.rps5, 1) }}</strong>
              <span class="f-sub" :class="colorClass(profileData?.profile?.rps5_chg1)">
                1D {{ fmtNum(profileData?.profile?.rps5_chg1, 1) }} · 3D {{ fmtNum(profileData?.profile?.rps5_chg3, 1) }}
              </span>
            </div>
            <div class="f-rps-box">
              <span class="f-lbl">RPS20</span>
              <strong class="f-big">{{ fmtNum(profileData?.profile?.rps20, 1) }}</strong>
              <span class="f-sub" :class="colorClass(profileData?.profile?.rps20_chg1)">
                1D {{ fmtNum(profileData?.profile?.rps20_chg1, 1) }} · 3D {{ fmtNum(profileData?.profile?.rps20_chg3, 1) }}
              </span>
            </div>
          </div>
        </div>

        <!-- 卡 2：5 年估值分位刻度 -->
        <div class="bento f-card">
          <div class="f-head">
            <span>5 年估值中秩分位</span>
            <span class="c-muted mono" style="font-size: 10.5px">1250D</span>
          </div>
          <div class="val-list num">
            <div
              v-for="row in [
                { k: 'PE_TTM', v: fmtNum(profileData?.profile?.pe_ttm, 2), p: profileData?.profile?.pe_ttm_pct5y },
                { k: 'PB', v: fmtNum(profileData?.profile?.pb, 2), p: profileData?.profile?.pb_pct5y },
                { k: '股息率', v: fmtPct(profileData?.profile?.dv_ttm, 2), p: profileData?.profile?.dv_ttm_pct5y },
              ]"
              :key="row.k"
              class="val-item"
            >
              <span class="c-muted">{{ row.k }}</span>
              <b>{{ row.v }}</b>
              <div class="gauge-bar">
                <div class="gauge-fill" :style="{ width: `${pctPos(row.p)}%` }"></div>
              </div>
              <span class="c-muted" style="text-align: right">{{ fmtPct(row.p, 0) }}</span>
            </div>
          </div>
        </div>

        <!-- 卡 3：Core 量价结构 -->
        <div class="bento f-card">
          <div class="f-head">
            <span>Core 量价结构</span>
            <span
              class="chip"
              :class="
                profileData?.profile?.ma_bull === true
                  ? 'chip-up'
                  : profileData?.profile?.ma_bull === false
                    ? 'chip-down'
                    : 'chip-neutral'
              "
            >
              {{
                profileData?.profile?.ma_bull === true
                  ? "多头排列"
                  : profileData?.profile?.ma_bull === false
                    ? "非多头"
                    : "未就绪"
              }}
            </span>
          </div>
          <div class="core-kv num">
            <div><span>ATR20 (QFQ)</span><b>{{ fmtNum(profileData?.technical?.qfq_atr20, 3) }}</b></div>
            <div><span>前20高 (QFQ)</span><b>{{ fmtNum(profileData?.technical?.qfq_prior_high20, 2) }}</b></div>
            <div><span>换手 60D 分位</span><b>{{ fmtNum(profileData?.profile?.turnover_pct60, 1) }}</b></div>
            <div><span>RPS60 / 120</span><b>{{ fmtNum(profileData?.profile?.rps60, 0) }} / {{ fmtNum(profileData?.profile?.rps120, 0) }}</b></div>
          </div>
        </div>

        <!-- 卡 4：4 格红绿微光区间收益 -->
        <div class="bento f-card">
          <div class="f-head">
            <span>固定会话区间收益</span>
            <span class="c-muted mono" style="font-size: 10.5px">HFQ</span>
          </div>
          <div class="ret-tiles num">
            <div
              v-for="r in [
                { lbl: '1D', val: profileData?.technical?.ret1 },
                { lbl: '3D', val: profileData?.technical?.ret3 },
                { lbl: '5D', val: profileData?.technical?.ret5 },
                { lbl: '20D', val: profileData?.technical?.ret20 },
              ]"
              :key="r.lbl"
              class="ret-tile"
              :class="r.val > 0 ? 'up' : r.val < 0 ? 'down' : 'flat'"
            >
              <span class="rt-lbl">{{ r.lbl }}</span>
              <strong class="rt-val">{{ fmtPct(r.val, 2, true) }}</strong>
            </div>
          </div>
        </div>
      </div>

      <!-- Phase 3 基本面五维排雷灯条 + 三项正向催化 + F-Score / SUE / Sloan -->
      <div v-if="profileData?.profile?.present" class="bento f-card" style="margin-top: 10px">
        <div class="f-head">
          <span>基本面排雷五灯 &amp; 正向三催化（与量价风险 R2 分离）</span>
          <span class="c-muted mono" style="font-size: 11px">
            F-Score: {{ profileData.profile.f_score ?? "—" }}/9 ·
            SUE: {{ fmtNum(profileData.profile.sue, 2) }} ·
            Sloan: {{ fmtNum(profileData.profile.sloan_accrual, 3) }}
          </span>
        </div>
        <div style="display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 6px">
          <NTag
            v-for="lg in profileData.profile.five_lights?.risk_lights || []"
            :key="lg.key"
            size="tiny"
            round
            :type="lightTagType(lg.status, false)"
          >
            {{ lg.label }}: {{ lg.status }}
          </NTag>
        </div>
        <div style="display: flex; flex-wrap: wrap; gap: 6px">
          <NTag
            v-for="tg in profileData.profile.five_lights?.positive_tags || []"
            :key="tg.key"
            size="tiny"
            round
            :type="lightTagType(tg.status, true)"
          >
            {{ tg.label }}: {{ tg.status }}
          </NTag>
        </div>
      </div>

      <!-- Phase 3 三个按需懒加载深度详情 Tab -->
      <div v-if="profileData?.profile?.present" class="bento f-card" style="margin-top: 10px">
        <div class="f-head">
          <span>深度研究详情（按需懒加载 · 严格防未来穿越）</span>
          <span v-if="tabLoading" class="c-muted" style="font-size: 11px">加载中…</span>
          <span v-else-if="tabError" class="c-down" style="font-size: 11px">{{ tabError }}</span>
        </div>
        <NTabs
          type="line"
          size="small"
          :value="activeDetailTab"
          @update:value="onDetailTabChange"
        >
          <NTabPane name="fund" tab="资金与杠杆">
            <div v-if="tabData.fund" class="core-kv num">
              <div>
                <span>5日主力净额 / 占比</span>
                <b>
                  {{ fmtAmt(tabData.fund.rolling_moneyflow?.w5?.net_yuan_sum) }} /
                  {{ fmtPct(tabData.fund.rolling_moneyflow?.w5?.net_ratio, 2, true) }}
                </b>
              </div>
              <div>
                <span>20日主力净额 / 占比</span>
                <b>
                  {{ fmtAmt(tabData.fund.rolling_moneyflow?.w20?.net_yuan_sum) }} /
                  {{ fmtPct(tabData.fund.rolling_moneyflow?.w20?.net_ratio, 2, true) }}
                </b>
              </div>
              <div>
                <span>近60日龙虎榜明细条数</span>
                <b>{{ tabData.fund.top_list_inst?.length || 0 }} 条</b>
              </div>
            </div>
            <div v-else class="c-muted" style="font-size: 12px">点击标签按需加载资金与两融明细</div>
          </NTabPane>
          <NTabPane name="finance" tab="财务与业绩">
            <div v-if="tabData.finance" class="core-kv num">
              <div>
                <span>PIT 财报期数 / 预告快报</span>
                <b>
                  {{ tabData.finance.fundamentals_pit?.length || 0 }} 期 /
                  {{ tabData.finance.forecast_express?.length || 0 }} 条
                </b>
              </div>
              <div>
                <span>FUND_CHANGE 最近完整期</span>
                <b>{{ tabData.finance.fund_change?.latest_complete_period || "—" }}</b>
              </div>
              <div>
                <span>分红送转可见记录</span>
                <b>{{ tabData.finance.dividends?.length || 0 }} 条</b>
              </div>
            </div>
            <div v-else class="c-muted" style="font-size: 12px">点击标签按需加载 PIT 财报与 FUND_CHANGE</div>
          </NTabPane>
          <NTabPane name="chips" tab="筹码与股东">
            <div v-if="tabData.chips" class="core-kv num">
              <div>
                <span>股东户数 / 十大流通股东</span>
                <b>
                  {{ tabData.chips.holdernumber?.length || 0 }} 期 /
                  {{ tabData.chips.top10_floatholders?.length || 0 }} 条
                </b>
              </div>
              <div>
                <span>增减持 / 回购 / 大宗</span>
                <b>
                  {{ tabData.chips.holdertrade?.length || 0 }} /
                  {{ tabData.chips.repurchase?.length || 0 }} /
                  {{ tabData.chips.block_trade?.length || 0 }}
                </b>
              </div>
              <div>
                <span>质押记录</span>
                <b>
                  {{ tabData.chips.pledge?.length || 0 }} 条
                  <span v-if="tabData.chips.pledge_pit_caveat">({{ tabData.chips.pledge_pit_caveat }})</span>
                </b>
              </div>
            </div>
            <div v-else class="c-muted" style="font-size: 12px">点击标签按需加载股东、质押、回购与大宗明细</div>
          </NTabPane>
        </NTabs>
      </div>

      <!-- Phase 2 研究上下文（D2 周期 / 雷达变化 / Near-Miss） -->
      <div
        v-if="
          (profileData?.research_context?.d2_episodes?.length || 0) > 0 ||
          (profileData?.research_context?.radar_events?.length || 0) > 0 ||
          (profileData?.research_context?.near_miss?.length || 0) > 0
        "
        class="bento f-card"
        style="margin-top: 10px"
      >
        <div class="f-head">
          <span>Phase 2 研究状态上下文（D2 / Radar / Near-Miss）</span>
          <span class="c-muted mono" style="font-size: 10.5px">
            D2: {{ profileData?.research_context?.d2_episodes?.length || 0 }} ·
            Radar: {{ profileData?.research_context?.radar_events?.length || 0 }} ·
            Near-Miss: {{ profileData?.research_context?.near_miss?.length || 0 }}
          </span>
        </div>
        <div class="core-kv num">
          <div
            v-for="ep in (profileData?.research_context?.d2_episodes || []).slice(0, 3)"
            :key="ep.episode_id"
          >
            <span>D2 {{ ep.scenario }} ({{ ep.episode_class }})</span>
            <b>{{ ep.state }} · {{ ep.validity }} / {{ ep.tracking }}</b>
          </div>
          <div
            v-for="rd in (profileData?.research_context?.radar_events || []).slice(0, 2)"
            :key="`${rd.event_type}-${rd.episode_id || ''}`"
          >
            <span>Radar {{ rd.event_type }}</span>
            <b>{{ rd.why_now || rd.risk_level || "—" }}</b>
          </div>
          <div
            v-for="nm in (profileData?.research_context?.near_miss || []).slice(0, 2)"
            :key="`${nm.scenario}-${nm.failed_predicate_id}`"
          >
            <span>Near-Miss {{ nm.scenario }}</span>
            <b>{{ nm.failed_predicate_id }} (距 {{ fmtNum(nm.distance, 2) }})</b>
          </div>
        </div>
      </div>
    </section>
  </div>
</template>

<style scoped>
.hero-empty {
  flex: 1;
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 24px;
}
.hero-card {
  max-width: 560px;
  padding: 36px;
  gap: 16px;
}
.hero-title {
  margin: 0;
  font-size: 28px;
  font-weight: 800;
  letter-spacing: -0.5px;
  background: linear-gradient(135deg, var(--text-primary) 20%, var(--accent-text) 100%);
  -webkit-background-clip: text;
  -webkit-text-fill-color: transparent;
}
.hero-desc {
  margin: 0;
  color: var(--text-secondary);
  font-size: 14px;
  line-height: 1.7;
}
.hero-actions {
  display: flex;
  gap: 12px;
  margin-top: 6px;
}

.bento-workspace {
  display: grid;
  grid-template-columns: 306px 1fr;
  gap: 10px;
  flex: 1;
  min-height: 0;
}

.side-feed {
  overflow: hidden;
}
.sf-sort {
  height: 26px;
  font-size: 11.5px;
  padding: 0 8px;
  border-radius: 8px;
}
.sf-tools {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 0 12px 10px 12px;
}
.sf-search {
  flex: 1;
  height: 30px;
  font-size: 12px;
}
.sf-toggle {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  font-size: 12px;
  color: var(--text-secondary);
  cursor: pointer;
  white-space: nowrap;
}
.sf-list {
  flex: 1;
  overflow-y: auto;
  padding: 0 10px 10px 10px;
  display: flex;
  flex-direction: column;
  gap: 6px;
}
.sf-empty {
  padding: 28px 12px;
  text-align: center;
  color: var(--text-muted);
}

.stock-tile {
  padding: 10px 12px;
  border-radius: 12px;
  background: rgba(255, 255, 255, 0.025);
  border: 1px solid transparent;
  cursor: pointer;
  display: flex;
  flex-direction: column;
  gap: 5px;
  transition: all 0.16s ease;
}
.stock-tile:hover {
  background: var(--bg-glass-hover);
  border-color: var(--border-glass-hover);
  transform: translateY(-1px);
}
.stock-tile.active {
  background: var(--bg-glass-active);
  border-color: var(--border-glow);
  box-shadow: 0 0 18px -6px rgba(99, 102, 241, 0.45);
}
.st-top,
.st-mid,
.st-bot {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
}
.st-id {
  display: flex;
  align-items: center;
  gap: 5px;
}
.st-name {
  font-weight: 600;
  font-size: 13px;
}
.st-tag.warn {
  font-size: 9.5px;
  font-weight: 700;
  padding: 1px 5px;
  border-radius: 99px;
  background: var(--warn-bg);
  color: var(--warn);
}
.st-price {
  font-weight: 700;
  font-size: 13.5px;
}
.st-code {
  font-size: 11px;
  color: var(--text-muted);
}
.st-chg {
  font-size: 11px;
  font-weight: 600;
  padding: 1px 7px;
  border-radius: 99px;
}
.st-chg.up { background: var(--up-bg); color: var(--up); }
.st-chg.down { background: var(--down-bg); color: var(--down); }
.st-chg.flat { background: var(--bg-pill); color: var(--flat); }

.st-rps-lbl {
  font-size: 10.5px;
  color: var(--text-secondary);
}
.st-rps-track {
  width: 92px;
  height: 4px;
  border-radius: 99px;
  background: var(--bg-pill);
  overflow: hidden;
}
.st-rps-bar {
  height: 100%;
  border-radius: 99px;
}

.main-col {
  display: flex;
  flex-direction: column;
  gap: 10px;
  min-width: 0;
  min-height: 0;
}

.hero-quote {
  padding: 12px 16px;
  flex-shrink: 0;
}
.hq-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 16px;
  flex-wrap: wrap;
}
.hq-left {
  display: flex;
  flex-direction: column;
  gap: 8px;
  min-width: 0;
}
.hq-title-line {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}
.hq-name {
  margin: 0;
  font-size: 20px;
  font-weight: 700;
  letter-spacing: -0.2px;
}
.hq-code {
  font-size: 13px;
  color: var(--text-secondary);
}
.hq-diag {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  padding: 4px 11px;
  border-radius: 99px;
  font-size: 12px;
  max-width: 100%;
}
.hq-diag.pass {
  background: var(--ok-bg);
  color: var(--ok);
}
.hq-diag.drop {
  background: var(--warn-bg);
  color: var(--warn);
}
.hq-diag-tag {
  font-weight: 700;
  flex-shrink: 0;
}
.hq-diag-msg {
  color: var(--text-primary);
  opacity: 0.9;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.hq-right {
  display: flex;
  align-items: center;
  gap: 20px;
}
.hq-price-wrap {
  display: flex;
  align-items: baseline;
  gap: 8px;
}
.hq-price {
  font-size: 28px;
  font-weight: 800;
  letter-spacing: -0.5px;
}
.hq-price.c-up {
  text-shadow: 0 0 22px var(--up-glow);
}
.hq-price.c-down {
  text-shadow: 0 0 22px var(--down-glow);
}
.hq-stats {
  display: flex;
  gap: 14px;
}
.hq-stats > div {
  display: flex;
  flex-direction: column;
  gap: 1px;
}
.hq-stats span {
  font-size: 10.5px;
  color: var(--text-muted);
}
.hq-stats b {
  font-size: 12.5px;
}

.chart-bento {
  flex: 1;
  min-height: 260px;
  overflow: hidden;
}

.factor-bento-row {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 10px;
  flex-shrink: 0;
}
.f-card {
  padding: 12px 14px;
  gap: 10px;
}
.f-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  font-size: 12px;
  font-weight: 600;
  color: var(--text-secondary);
}
.f-rps-grid {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 8px;
}
.f-rps-box {
  padding: 8px 10px;
  border-radius: 10px;
  background: var(--bg-pill);
  display: flex;
  flex-direction: column;
  gap: 2px;
}
.f-lbl { font-size: 10.5px; color: var(--text-muted); }
.f-big { font-size: 18px; font-weight: 700; }
.f-sub { font-size: 10.5px; }

.val-list {
  display: flex;
  flex-direction: column;
  gap: 7px;
  font-size: 12px;
}
.val-item {
  display: grid;
  grid-template-columns: 48px 46px 1fr 34px;
  align-items: center;
  gap: 6px;
}
.gauge-bar {
  height: 6px;
  border-radius: 99px;
  background: var(--bg-pill);
  overflow: hidden;
}
.gauge-fill {
  height: 100%;
  border-radius: 99px;
  background: var(--accent-grad);
}

.core-kv {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 8px 10px;
}
.core-kv > div {
  display: flex;
  flex-direction: column;
  gap: 2px;
}
.core-kv span { font-size: 10.5px; color: var(--text-muted); }
.core-kv b { font-size: 13px; }

.ret-tiles {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 7px;
}
.ret-tile {
  padding: 7px 10px;
  border-radius: 10px;
  display: flex;
  align-items: center;
  justify-content: space-between;
}
.ret-tile.up { background: var(--up-bg); color: var(--up); }
.ret-tile.down { background: var(--down-bg); color: var(--down); }
.ret-tile.flat { background: var(--bg-pill); color: var(--text-secondary); }
.rt-lbl { font-size: 11px; opacity: 0.85; }
.rt-val { font-size: 12.5px; font-weight: 700; }
</style>
