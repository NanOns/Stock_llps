<script setup>
import { NButton, NCheckbox, NTag, useMessage } from "naive-ui";
import { computed, onBeforeUnmount, onMounted, ref, watch } from "vue";
import { useRoute, useRouter } from "vue-router";
import { apiDelete, apiGet, apiPost } from "../api/client.js";
import StockFundamentalTabs from "../components/StockFundamentalTabs.vue";
import TradingKlineChart from "../components/TradingKlineChart.vue";
import { useTerminalStore } from "../stores/terminal.js";
import { colorClass, fmtAmt as _fmtAmt, fmtNum, fmtPct, pctPos } from "../utils/format.js";

const fmtAmt = (v) => _fmtAmt(v, 0);

const store = useTerminalStore();
const route = useRoute();
const router = useRouter();
const message = useMessage();

const DEFAULT_WATCHLIST_GROUP = "默认自选";

const filterText = ref("");
const appliedFilter = ref("");
const onlyUniverse = ref(false);
const excludeRiskHit = ref(false);
const preset = ref("BALANCED");
const rankingMode = ref("ALL");
const sortBy = ref("preset_score");
const page = ref(1);
const pageSize = ref(50);
const listLoading = ref(false);
const items = ref([]);
const totalCount = ref(0);
const rankingUniverse = ref("ALL");
const lowRiskGateNote = ref("");

const detailLoading = ref(false);
const klineLoading = ref(false);
const profileData = ref(null);
const klineBars = ref([]);
const klineAnnotations = ref(null);
const klineStatus = ref("READY");
const coord = ref("QFQ");
const period = ref("daily");
const coordNotice = ref("");
const calendarWarning = ref("");

// 自选状态联动（/api/v2/watchlist）
const watchlistCodes = ref(new Set());
const wlBusy = ref(false);

let listCtrl = null;
let detailCtrl = null;

const totalPages = computed(() =>
  Math.max(1, Math.ceil(totalCount.value / pageSize.value)),
);
const isInWatchlist = computed(() =>
  Boolean(store.selectedSymbol && watchlistCodes.value.has(store.selectedSymbol)),
);

const isQualified = computed(() => {
  const p = profileData.value?.profile;
  if (!p) return false;
  // R3-P1-25：严格对齐后端权威英文枚举，严禁用中文字串猜测
  return (
    p.is_research_universe === true ||
    p.exclusion_reason === "QUALIFIED_RESEARCH_UNIVERSE" ||
    p.score_tier === "FULL_4D"
  );
});

async function refreshWatchlistSet() {
  try {
    // 严格按 DEFAULT_WATCHLIST_GROUP 拉取，避免混入其他分组导致误判“已在默认自选”
    const res = await apiGet("/api/v2/watchlist", {
      group_name: DEFAULT_WATCHLIST_GROUP,
    });
    const arr = Array.isArray(res?.items) ? res.items : [];
    watchlistCodes.value = new Set(arr.map((x) => x.ts_code));
  } catch (_) {
    // 忽略未初始化场景
  }
}

async function toggleWatchlist() {
  const sym = store.selectedSymbol;
  if (!sym) return;
  wlBusy.value = true;
  try {
    if (isInWatchlist.value) {
      const res = await apiDelete("/api/v2/watchlist", {
        ts_code: sym,
        group_name: DEFAULT_WATCHLIST_GROUP,
      });
      if (Number(res?.deleted ?? 0) > 0) {
        message.success(`已从「${DEFAULT_WATCHLIST_GROUP}」移出 ${sym}`);
      } else {
        message.warning(`${sym} 当前不在「${DEFAULT_WATCHLIST_GROUP}」分组中，已同步状态`);
      }
    } else {
      await apiPost("/api/v2/watchlist", {
        ts_code: sym,
        group_name: DEFAULT_WATCHLIST_GROUP,
      });
      message.success(`已加入「${DEFAULT_WATCHLIST_GROUP}」 ${sym}`);
    }
    await refreshWatchlistSet();
  } catch (err) {
    message.error(err?.message || "更新自选股失败");
  } finally {
    wlBusy.value = false;
  }
}

function applySearch() {
  appliedFilter.value = filterText.value.trim();
  page.value = 1;
  loadList();
}

async function loadList() {
  if (!store.initialized || !store.tradeDate) {
    items.value = [];
    totalCount.value = 0;
    return { ok: false, symbolChanged: false };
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
        q: appliedFilter.value,
        preset: preset.value,
        ranking_mode: rankingMode.value,
        only_research_universe: onlyUniverse.value,
        exclude_st: store.excludeSt,
        exclude_any_risk_hit: excludeRiskHit.value,
        page: page.value,
        page_size: pageSize.value,
        sort_by: sortBy.value,
        sort_dir: "desc",
      },
      { signal: ctrl.signal },
    );
    if (listCtrl !== ctrl) return { ok: false, symbolChanged: false };
    store.reconcileSnapshotSeq(res?.snapshot_seq);
    items.value = Array.isArray(res?.items) ? res.items : [];
    totalCount.value = Number(res?.total_count ?? res?.total ?? items.value.length);
    rankingUniverse.value = res?.ranking_universe || "ALL";
    lowRiskGateNote.value = res?.low_risk_gate_note || "";
    let symbolChanged = false;
    if (!store.selectedSymbol && items.value.length > 0) {
      store.selectedSymbol = items.value[0].ts_code;
      symbolChanged = true;
      router.replace({ path: "/stocks", query: { symbol: store.selectedSymbol } });
    }
    return { ok: true, symbolChanged };
  } catch (err) {
    if (err?.name === "AbortError" || listCtrl !== ctrl) {
      return { ok: false, symbolChanged: false };
    }
    items.value = [];
    totalCount.value = 0;
    return { ok: false, symbolChanged: false };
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
    klineAnnotations.value = null;
    klineStatus.value = "READY";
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
    klineAnnotations.value = kline?.structure_annotations || null;
    klineStatus.value = kline?.status || "READY";
    coordNotice.value = kline?.coord_notice || "";
    calendarWarning.value = kline?.calendar_coverage_warning || "";
  } catch (err) {
    if (err?.name === "AbortError" || detailCtrl !== ctrl) return;
    profileData.value = null;
    klineBars.value = [];
    klineAnnotations.value = null;
    klineStatus.value = "READY";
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

function goPage(nextPage) {
  const clamped = Math.max(1, Math.min(totalPages.value, nextPage));
  if (clamped !== page.value) {
    page.value = clamped;
    loadList();
  }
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
    page.value = 1;
    const r = await loadList();
    if (r.ok && !r.symbolChanged) await loadDetail();
  },
);
watch(() => [store.selectedSymbol, coord.value, period.value], loadDetail);
watch([onlyUniverse, excludeRiskHit, preset, rankingMode, sortBy, () => store.excludeSt], () => {
  page.value = 1;
  loadList();
});

onMounted(async () => {
  refreshWatchlistSet();
  if (store.initialized && store.tradeDate) {
    const r = await loadList();
    if (r.ok && !r.symbolChanged) await loadDetail();
  }
});
onBeforeUnmount(() => {
  listCtrl?.abort();
  detailCtrl?.abort();
});
</script>

<template>
  <!-- 空湖冷启动：现代产品 Hero 引导 -->
  <div v-if="store.catalogLoaded && !store.initialized" class="hero-empty">
    <div class="bento hero-card">
      <div class="chip chip-accent mono" style="align-self: flex-start">
        <span class="pulse-dot ok"></span>
        STOCK A · QUANT ENGINE V3.2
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
    <!-- 左栏：现代报价卡片流 + 真实分页 + V3.2 预设筛选 -->
    <aside class="bento side-feed">
      <div class="bento-head">
        <span>市场报价 <span class="num c-muted">{{ totalCount }}</span></span>
        <select v-model="sortBy" class="m-select sf-sort">
          <option value="preset_score">综合预设分</option>
          <option value="score_price_base">W1 基础分</option>
          <option value="rps20">RPS20 强度</option>
          <option value="flow_5d_ratio">5日资金比</option>
          <option value="f_score">F-Score</option>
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
          placeholder="筛选代码或名称（回车生效）…"
          @keyup.enter="applySearch"
        />
      </div>

      <div class="sf-filters">
        <select v-model="preset" class="m-select sf-mini">
          <option value="BALANCED">均衡全维</option>
          <option value="MOMENTUM">强势动量</option>
          <option value="FLOW_TREND">资金趋势</option>
          <option value="VALUE_QUALITY">价值质量</option>
          <option value="LOW_RISK">排雷稳健</option>
        </select>
        <select v-model="rankingMode" class="m-select sf-mini">
          <option value="ALL">全池 ({{ rankingUniverse }})</option>
          <option value="AUTO">自动主榜</option>
          <option value="FULL_4D">仅四维满榜</option>
          <option value="PRICE_BASE">仅W1基础榜</option>
        </select>
      </div>

      <div class="sf-checks">
        <NCheckbox v-model:checked="onlyUniverse" size="small">沪深池</NCheckbox>
        <NCheckbox v-model:checked="excludeRiskHit" size="small">零红灯(全已核)</NCheckbox>
      </div>
      <div
        v-if="lowRiskGateNote"
        id="v2-low-risk-gate-note"
        class="c-muted"
        style="font-size: 11px; line-height: 1.35; padding: 2px 4px"
      >
        {{ lowRiskGateNote }}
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
              <span v-else-if="it.is_st === true" class="st-tag warn">ST</span>
              <span v-else-if="it.is_st === null" class="st-tag">ST?</span>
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
            <span class="st-rps-lbl mono">
              {{
                it.preset_composite_score != null
                  ? `综合 ${fmtNum(it.preset_composite_score, 1)}`
                  : it.score_price_base != null
                    ? `基础 ${fmtNum(it.score_price_base, 1)}`
                    : `RPS20 ${fmtNum(it.rps20, 1)}`
              }}
            </span>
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

      <!-- 真实分页栏（闭合 P1-12） -->
      <div class="sf-pager num">
        <button :disabled="page <= 1" @click="goPage(page - 1)">上一页</button>
        <span>{{ page }} / {{ totalPages }}</span>
        <button :disabled="page >= totalPages" @click="goPage(page + 1)">下一页</button>
      </div>
    </aside>

    <!-- 右侧主区：行情头栏 + K线大卡 + 4 张 Bento 因子卡 -->
    <section class="main-col">
      <div class="bento hero-quote">
        <template v-if="profileData?.basic">
          <div class="hq-row">
            <div class="hq-left">
              <div class="hq-title-line">
                <h2 class="hq-name">{{ profileData.basic.name }}</h2>
                <span class="hq-code mono">{{ profileData.basic.ts_code }}</span>
                <NTag v-if="profileData.basic.is_st === true" size="tiny" type="warning" round>ST</NTag>
                <NTag v-else-if="profileData.basic.is_st === null" size="tiny" type="default" round>ST未知</NTag>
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
                <NTag
                  v-if="profileData.basic.sw_l2_name"
                  size="tiny"
                  round
                  type="info"
                >
                  {{ profileData.basic.sw_l1_name }} / {{ profileData.basic.sw_l2_name }}
                  <template v-if="profileData.profile?.sw_l2_rrg_quadrant">
                    · {{ profileData.profile.sw_l2_rrg_quadrant }}
                  </template>
                </NTag>
                <NButton
                  size="tiny"
                  :type="isInWatchlist ? 'warning' : 'primary'"
                  secondary
                  :loading="wlBusy"
                  @click="toggleWatchlist"
                >
                  {{ isInWatchlist ? "★ 已加自选" : "☆ 加自选" }}
                </NButton>
              </div>

              <div
                id="v2-exclusion-reason"
                class="hq-diag"
                :class="isQualified ? 'pass' : 'drop'"
              >
                <span class="pulse-dot" :class="isQualified ? 'ok' : 'warn'"></span>
                <span class="hq-diag-tag">{{ profileData.profile?.score_tier || (isQualified ? "研究入围" : "落选诊断") }}</span>
                <span class="hq-diag-msg">{{ profileData.profile?.exclusion_reason || "—" }}</span>
              </div>

              <!-- 最新交易日 TDX 概念（历史日严格不展示） -->
              <div v-if="profileData.tdx_gn_tags?.length" class="gn-strip">
                <span class="c-muted" style="font-size: 11px">当日概念(仅最新日):</span>
                <NTag
                  v-for="gn in profileData.tdx_gn_tags.slice(0, 8)"
                  :key="gn.gn_code"
                  size="tiny"
                  round
                  :bordered="false"
                >
                  {{ gn.gn_name }}
                </NTag>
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
          :ts-code="store.selectedSymbol || ''"
          :bars="klineBars"
          :structure-annotations="klineAnnotations"
          :kline-status="klineStatus"
          :coord-notice="coordNotice"
          :calendar-warning="calendarWarning"
          :loading="klineLoading"
        />
      </div>

      <!-- 底部 4 张 Bento 量化因子卡（全面对接 V3.2 双榜评分与量价特征） -->
      <div class="factor-bento-row">
        <div class="bento f-card">
          <div class="f-head">
            <span>V3.2 双轨评分</span>
            <span class="chip chip-accent mono">
              {{ profileData?.profile?.score_tier || "UNSCORED" }}
            </span>
          </div>
          <div class="core-kv num">
            <div>
              <span>综合主榜分 / 排名</span>
              <b>
                {{ fmtNum(profileData?.profile?.composite_score, 1) }}
                <span v-if="profileData?.profile?.composite_rank" class="c-muted">(#{{ profileData.profile.composite_rank }})</span>
              </b>
            </div>
            <div>
              <span>W1 基础分 / 排名</span>
              <b>
                {{ fmtNum(profileData?.profile?.score_price_base, 1) }}
                <span v-if="profileData?.profile?.score_price_base_rank" class="c-muted">(#{{ profileData.profile.score_price_base_rank }})</span>
              </b>
            </div>
            <div>
              <span>动量 / 安全 / 资金 / 财务</span>
              <b>
                {{ fmtNum(profileData?.profile?.score_momentum, 0) }} /
                {{ fmtNum(profileData?.profile?.score_safety, 0) }} /
                {{ fmtNum(profileData?.profile?.score_flow, 0) }} /
                {{ fmtNum(profileData?.profile?.score_fundamental_group_pct, 0) }}
              </b>
            </div>
            <div>
              <span>未知灯 / 安全区间</span>
              <b>
                {{ profileData?.profile?.unknown_risk_count ?? "—" }} ·
                [{{ fmtNum(profileData?.profile?.score_safety_min, 0) }}..{{ fmtNum(profileData?.profile?.score_safety_max, 0) }}]
              </b>
            </div>
          </div>
        </div>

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

        <div class="bento f-card">
          <div class="f-head">
            <span>Core 量价与资金比</span>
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
            <div><span>量比20 / CLV</span><b>{{ fmtNum(profileData?.profile?.amount_ratio20, 2) }} / {{ fmtNum(profileData?.profile?.clv, 2) }}</b></div>
            <div><span>乖离 / 箱位60</span><b>{{ fmtNum(profileData?.profile?.bias20_atr, 2) }} / {{ fmtPct(profileData?.profile?.pos60, 0) }}</b></div>
            <div><span>5日/20日资金比</span><b>{{ fmtPct(profileData?.profile?.flow_5d_ratio, 2, true) }} / {{ fmtPct(profileData?.profile?.flow_20d_ratio, 2, true) }}</b></div>
            <div><span>RPS20 / 60 / 120</span><b>{{ fmtNum(profileData?.profile?.rps20, 0) }} / {{ fmtNum(profileData?.profile?.rps60, 0) }} / {{ fmtNum(profileData?.profile?.rps120, 0) }}</b></div>
          </div>
        </div>

        <div class="bento f-card">
          <div class="f-head">
            <span>固定会话区间收益</span>
            <span class="c-muted mono" style="font-size: 10.5px">HFQ</span>
          </div>
          <div class="ret-tiles num">
            <div
              v-for="r in [
                { lbl: '1D', val: profileData?.technical?.ret1 },
                { lbl: '5D', val: profileData?.technical?.ret5 },
                { lbl: '20D', val: profileData?.technical?.ret20 },
                { lbl: '60D', val: profileData?.technical?.ret60 },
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

      <StockFundamentalTabs
        :profile="profileData?.profile"
        :ts-code="store.selectedSymbol"
        :trade-date="store.tradeDate"
        :snapshot-version="store.snapshotVersion"
      />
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
  grid-template-columns: 286px minmax(0, 1fr);
  gap: 10px;
  flex: 1;
  height: calc(100vh - 76px);
  max-height: calc(100vh - 76px);
  min-height: 0;
  overflow: hidden;
}

.side-feed {
  display: flex;
  flex-direction: column;
  height: 100%;
  min-height: 0;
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
  gap: 6px;
  padding: 0 10px 6px 10px;
}
.sf-filters {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 6px;
  padding: 0 10px 6px 10px;
}
.sf-mini {
  height: 26px;
  font-size: 11px;
  padding: 0 6px;
  border-radius: 7px;
}
.sf-checks {
  display: flex;
  align-items: center;
  gap: 12px;
  padding: 0 12px 8px 12px;
}
.sf-search {
  flex: 1;
  height: 30px;
  font-size: 12px;
}
.sf-list {
  flex: 1;
  min-height: 0;
  overflow-y: auto;
  padding: 0 8px 6px 8px;
  display: flex;
  flex-direction: column;
  gap: 5px;
}
.sf-empty {
  padding: 28px 12px;
  text-align: center;
  color: var(--text-muted);
}
.sf-pager {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 6px 10px 8px 10px;
  border-top: 1px solid var(--border-glass);
  font-size: 11.5px;
  color: var(--text-secondary);
}
.sf-pager button {
  padding: 3px 10px;
  border-radius: 7px;
  border: 1px solid var(--border-glass);
  background: var(--bg-pill);
  color: var(--text-primary);
  cursor: pointer;
  font-size: 11.5px;
}
.sf-pager button:disabled {
  opacity: 0.35;
  cursor: not-allowed;
}

.stock-tile {
  padding: 7px 10px;
  border-radius: 10px;
  background: rgba(255, 255, 255, 0.025);
  border: 1px solid transparent;
  cursor: pointer;
  display: flex;
  flex-direction: column;
  gap: 3px;
  flex-shrink: 0;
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
.st-tag {
  font-size: 9.5px;
  font-weight: 700;
  padding: 1px 5px;
  border-radius: 99px;
  background: var(--bg-pill);
  color: var(--text-secondary);
}
.st-tag.warn {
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
  height: 100%;
  min-height: 0;
  overflow-y: auto;
  padding-right: 2px;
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
  gap: 7px;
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
.gn-strip {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 5px;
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
  flex: 0 0 auto;
  height: clamp(380px, 50vh, 520px);
  min-height: 360px;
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
.core-kv b { font-size: 12.5px; }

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
