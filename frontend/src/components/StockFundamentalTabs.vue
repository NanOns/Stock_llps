<script setup>
import { NTabPane, NTabs, NTag } from "naive-ui";
import { onBeforeUnmount, ref, watch } from "vue";
import { apiGet } from "../api/client.js";
import { fmtAmt as _fmtAmt, fmtNum, fmtPct } from "../utils/format.js";

const props = defineProps({
  profile: { type: Object, default: null },
  tsCode: { type: String, default: "" },
  tradeDate: { type: String, default: "" },
  snapshotVersion: { type: Number, default: 0 },
});

const fmtAmt = (v) => _fmtAmt(v, 0);

const activeDetailTab = ref("");
const tabLoading = ref(false);
const tabError = ref("");
const tabData = ref({ fund: null, finance: null, chips: null });
let tabCtrl = null;

function lightTagType(status, isPositive = false) {
  if (status === "HIT") return isPositive ? "success" : "error";
  if (status === "CLEAR") return "default";
  if (status === "NOT_APPLICABLE") return "info";
  return "warning";
}

async function loadDetailTab(tabName) {
  if (!props.tsCode || !props.tradeDate || !tabName) return;
  if (tabCtrl) tabCtrl.abort();
  const ctrl = new AbortController();
  tabCtrl = ctrl;
  tabLoading.value = true;
  tabError.value = "";
  try {
    const res = await apiGet(
      "/api/v2/stock/tab",
      { ts_code: props.tsCode, name: tabName, trade_date: props.tradeDate },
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

watch(
  () => [props.tsCode, props.tradeDate, props.snapshotVersion],
  () => {
    tabCtrl?.abort();
    tabCtrl = null;
    tabData.value = { fund: null, finance: null, chips: null };
    tabError.value = "";
    if (props.tsCode && props.tradeDate && activeDetailTab.value) {
      loadDetailTab(activeDetailTab.value);
    }
  },
);

onBeforeUnmount(() => {
  tabCtrl?.abort();
});
</script>

<template>
  <template v-if="profile?.present">
    <!-- 基本面五维排雷灯条 + 三项正向催化 + F-Score / SUE / Sloan -->
    <div class="bento f-card" style="margin-top: 10px">
      <div class="f-head">
        <span>基本面排雷五灯 &amp; 正向三催化（与量价风险 R2 分离）</span>
        <span class="c-muted mono" style="font-size: 11px">
          F-Score: {{ profile.f_score ?? "—" }}/9 ·
          SUE: {{ fmtNum(profile.sue, 2) }} ·
          Sloan: {{ fmtNum(profile.sloan_accrual, 3) }}
        </span>
      </div>
      <div style="display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 6px">
        <NTag
          v-for="lg in profile.five_lights?.risk_lights || []"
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
          v-for="tg in profile.five_lights?.positive_tags || []"
          :key="tg.key"
          size="tiny"
          round
          :type="lightTagType(tg.status, true)"
        >
          {{ tg.label }}: {{ tg.status }}
        </NTag>
      </div>
    </div>

    <!-- 三个按需懒加载深度详情 Tab -->
    <div class="bento f-card" style="margin-top: 10px">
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
  </template>
</template>
