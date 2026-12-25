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

const fmtAmt = (v) => _fmtAmt(v, 1);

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

function fmtMetricVal(val, metric) {
  if (val === null || val === undefined) return "—";
  if (metric?.is_ratio || metric?.unit === "ratio") {
    return fmtPct(val, 2, false);
  }
  if (metric?.unit === "number") {
    return fmtNum(val, 2);
  }
  return fmtAmt(val);
}

function fmtFundChangeDelta(m) {
  if (m?.is_ratio || m?.unit === "ratio") {
    if (m.percentage_points != null) {
      const pp = Number(m.percentage_points);
      return `${pp > 0 ? "+" : ""}${pp.toFixed(2)} pct`;
    }
    return "—";
  }
  if (m?.relative_change != null) {
    return fmtPct(m.relative_change, 1, true);
  }
  return m?.profit_transition || "—";
}

function fItemBadgeType(passed) {
  if (passed === true) return "success";
  if (passed === false) return "error";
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
    <!-- 双层 10 灯（基本面五灯 + 量价五维风控灯）与三项正向催化 -->
    <div class="bento f-card" style="margin-top: 10px">
      <div class="f-head">
        <span>双层 10 维风控灯（基本面 5 灯 + 量价 5 灯）与正向三催化</span>
        <span class="c-muted mono" style="font-size: 11px">
          未知灯: {{ profile.unknown_risk_count ?? "—" }} ({{ profile.safety_eval_status || "—" }}) ·
          F-Score: {{ profile.f_score ?? "—" }}/9 ·
          SUE: {{ fmtNum(profile.sue, 2) }} ·
          Sloan: {{ fmtNum(profile.sloan_accrual, 3) }}
        </span>
      </div>
      <div style="display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 6px">
        <span class="c-muted" style="font-size: 11px; align-self: center">基本面:</span>
        <NTag
          v-for="lg in profile.five_lights?.risk_lights || []"
          :key="`f-${lg.key}`"
          size="tiny"
          round
          :type="lightTagType(lg.status, false)"
        >
          {{ lg.label }}: {{ lg.status }}
        </NTag>
      </div>
      <div
        v-if="profile.tech_risk_lights?.length"
        style="display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 6px"
      >
        <span class="c-muted" style="font-size: 11px; align-self: center">量价:</span>
        <NTag
          v-for="tl in profile.tech_risk_lights"
          :key="`t-${tl.key}`"
          size="tiny"
          round
          :type="lightTagType(tl.status, false)"
        >
          {{ tl.label }}: {{ tl.status }}
        </NTag>
      </div>
      <div style="display: flex; flex-wrap: wrap; gap: 6px">
        <span class="c-muted" style="font-size: 11px; align-self: center">正向:</span>
        <NTag
          v-for="tg in profile.five_lights?.positive_tags || []"
          :key="`p-${tg.key}`"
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
          <div v-if="tabData.fund" class="num">
            <div class="core-kv">
              <div>
                <span>5日主力净额 / 占比（覆盖 {{ tabData.fund.rolling_moneyflow?.w5?.covered_days ?? 0 }}/5 日）</span>
                <b>
                  {{ fmtAmt(tabData.fund.rolling_moneyflow?.w5?.net_yuan_sum) }} /
                  {{ fmtPct(tabData.fund.rolling_moneyflow?.w5?.net_ratio, 2, true) }}
                </b>
              </div>
              <div>
                <span>20日主力净额 / 占比（覆盖 {{ tabData.fund.rolling_moneyflow?.w20?.covered_days ?? 0 }}/20 日）</span>
                <b>
                  {{ fmtAmt(tabData.fund.rolling_moneyflow?.w20?.net_yuan_sum) }} /
                  {{ fmtPct(tabData.fund.rolling_moneyflow?.w20?.net_ratio, 2, true) }}
                </b>
              </div>
              <div>
                <span>最近融资净买入 / 流通占比</span>
                <b>
                  {{ fmtAmt(tabData.fund.margin_summary?.margin_net_buy) }} /
                  {{ fmtPct(tabData.fund.margin_summary?.margin_net_buy_ratio, 3, true) }}
                </b>
              </div>
              <div>
                <span>近60交易日龙虎榜明细（1D机构汇总 {{ tabData.fund.top_list_inst_1d_daily?.length || 0 }} 日）</span>
                <b>{{ tabData.fund.top_list_inst_total_count ?? tabData.fund.top_list_inst?.length ?? 0 }} 条</b>
              </div>
            </div>

            <table v-if="tabData.fund.moneyflow_margin?.length" class="mini-detail-tbl" style="width: 100%; font-size: 11px; margin-top: 8px">
              <thead>
                <tr>
                  <th>日期</th>
                  <th>主力净额</th>
                  <th>净额占比</th>
                  <th>融资净买入</th>
                  <th>融资余额</th>
                  <th>余额日变</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="row in tabData.fund.moneyflow_margin.slice(0, 12)" :key="row.trade_date">
                  <td>{{ row.trade_date }}</td>
                  <td>{{ fmtAmt(row.moneyflow_net_yuan) }}</td>
                  <td>{{ fmtPct(row.moneyflow_net_ratio, 2, true) }}</td>
                  <td>{{ fmtAmt(row.margin_net_buy) }}</td>
                  <td>{{ fmtAmt(row.rzye) }}</td>
                  <td>{{ fmtAmt(row.rzye_diff) }}</td>
                </tr>
              </tbody>
            </table>

            <div v-if="tabData.fund.top_list_inst?.length" style="margin-top: 10px">
              <div class="c-muted" style="font-size: 11px; margin-bottom: 4px">
                近 60 交易日龙虎榜席位明细（展示前 {{ Math.min(tabData.fund.top_list_inst.length, 20) }} / {{ tabData.fund.top_list_inst_total_count ?? tabData.fund.top_list_inst.length }} 条）
              </div>
              <table class="mini-detail-tbl" style="width: 100%; font-size: 11px">
                <thead>
                  <tr>
                    <th>日期</th>
                    <th>榜单</th>
                    <th>营业部 / 席位</th>
                    <th>方向</th>
                    <th>买入</th>
                    <th>卖出</th>
                    <th>净额</th>
                  </tr>
                </thead>
                <tbody>
                  <tr
                    v-for="(ti, idx) in tabData.fund.top_list_inst.slice(0, 20)"
                    :key="`${ti.trade_date}-${ti.board_span}-${ti.seq_no}-${idx}`"
                  >
                    <td>{{ ti.trade_date }}</td>
                    <td>{{ ti.board_span || "—" }}</td>
                    <td>{{ ti.exalter || "—" }}</td>
                    <td>{{ ti.side || "—" }}</td>
                    <td>{{ fmtAmt(ti.buy) }}</td>
                    <td>{{ fmtAmt(ti.sell) }}</td>
                    <td>{{ fmtAmt(ti.net_buy) }}</td>
                  </tr>
                </tbody>
              </table>
            </div>
          </div>
          <div v-else class="c-muted" style="font-size: 12px">点击标签按需加载资金、融资净买与 60 日龙虎榜明细</div>
        </NTabPane>

        <NTabPane name="finance" tab="财务与业绩">
          <div v-if="tabData.finance" class="num">
            <div class="core-kv">
              <div>
                <span>F-Score / 状态</span>
                <b>
                  {{ tabData.finance.f_score_detail?.f_score ?? "—" }}/9
                  ({{ tabData.finance.f_score_detail?.status || "—" }})
                </b>
              </div>
              <div>
                <span>SUE / Sloan 应计</span>
                <b>
                  {{ fmtNum(tabData.finance.sue_detail?.sue, 2) }} /
                  {{ fmtNum(tabData.finance.sloan_detail?.sloan_accrual, 3) }}
                </b>
              </div>
              <div>
                <span>FUND_CHANGE 最近完整期</span>
                <b>
                  {{ tabData.finance.fund_change?.latest_complete_period || "—" }}
                  <span v-if="tabData.finance.fund_change?.comparable_prior_period" class="c-muted">
                    vs {{ tabData.finance.fund_change.comparable_prior_period }}
                  </span>
                </b>
              </div>
              <div>
                <span>PIT 财报 / 预告快报 / 分红</span>
                <b>
                  {{ tabData.finance.fundamentals_pit?.length || 0 }} /
                  {{ tabData.finance.forecast_express?.length || 0 }} /
                  {{ tabData.finance.dividends?.length || 0 }}
                </b>
              </div>
            </div>

            <!-- FUND_CHANGE 表格（比率与金额分单位，闭合 P1-27） -->
            <div v-if="tabData.finance.fund_change?.metrics?.length" style="margin-top: 8px">
              <div class="c-muted" style="font-size: 11px; margin-bottom: 4px">
                FUND_CHANGE 同比变化
                <span v-if="tabData.finance.fund_change?.anomaly_reasons?.length" class="c-warn">
                  · 异动：{{ tabData.finance.fund_change.anomaly_reasons.join("；") }}
                </span>
              </div>
              <table class="mini-detail-tbl" style="width: 100%; font-size: 11px">
                <thead>
                  <tr><th>指标</th><th>本期</th><th>上年同期</th><th>同比/百分点变动</th><th>方向</th></tr>
                </thead>
                <tbody>
                  <tr v-for="m in tabData.finance.fund_change.metrics" :key="m.key">
                    <td>{{ m.label }}</td>
                    <td>{{ fmtMetricVal(m.current, m) }}</td>
                    <td>{{ fmtMetricVal(m.previous, m) }}</td>
                    <td>{{ fmtFundChangeDelta(m) }}</td>
                    <td>{{ m.direction || "—" }}</td>
                  </tr>
                </tbody>
              </table>
            </div>

            <!-- F-Score 9 分项明细表 -->
            <div v-if="tabData.finance.f_score_detail" style="margin-top: 10px">
              <div class="c-muted" style="font-size: 11px; margin-bottom: 4px">
                改造 F-Score 9 分项明细（报告期 {{ tabData.finance.f_score_detail.report_end_date || "—" }} · {{ tabData.finance.f_score_detail.reason || "—" }}）
              </div>
              <table
                v-if="tabData.finance.f_score_detail.items?.length"
                class="mini-detail-tbl"
                style="width: 100%; font-size: 11px"
              >
                <thead>
                  <tr><th>分项</th><th>当期</th><th>对比期</th><th>结果</th><th>说明</th></tr>
                </thead>
                <tbody>
                  <tr v-for="fi in tabData.finance.f_score_detail.items" :key="fi.key">
                    <td>{{ fi.label }}</td>
                    <td>{{ fmtMetricVal(fi.value, fi) }}</td>
                    <td>{{ fmtMetricVal(fi.prev_value, fi) }}</td>
                    <td>
                      <NTag size="tiny" round :type="fItemBadgeType(fi.passed)">
                        {{ fi.passed === true ? "PASS" : fi.passed === false ? "FAIL" : "UNKNOWN" }}
                      </NTag>
                    </td>
                    <td>{{ fi.reason }}</td>
                  </tr>
                </tbody>
              </table>
            </div>

            <!-- 预告快报 -->
            <table v-if="tabData.finance.forecast_express?.length" class="mini-detail-tbl" style="width: 100%; font-size: 11px; margin-top: 8px">
              <thead>
                <tr><th>类型</th><th>报告期</th><th>公告日</th><th>重算增速</th><th>口径</th></tr>
              </thead>
              <tbody>
                <tr v-for="(fe, idx) in tabData.finance.forecast_express.slice(0, 8)" :key="idx">
                  <td>{{ fe.source_kind }} · {{ fe.forecast_type }}</td>
                  <td>{{ fe.end_date }}</td>
                  <td>{{ fe.pit_ann_date }}</td>
                  <td>{{ fe.recomputed_yoy != null ? fmtPct(fe.recomputed_yoy, 1, true) : "—" }}</td>
                  <td>{{ fe.basis_status || "—" }}</td>
                </tr>
              </tbody>
            </table>

            <!-- 分红送转 -->
            <table v-if="tabData.finance.dividends?.length" class="mini-detail-tbl" style="width: 100%; font-size: 11px; margin-top: 8px">
              <thead>
                <tr><th>分红报告期</th><th>进度</th><th>公告日</th><th>除权日</th><th>每股派息/送转</th></tr>
              </thead>
              <tbody>
                <tr v-for="(dv, idx) in tabData.finance.dividends.slice(0, 6)" :key="idx">
                  <td>{{ dv.end_date || "—" }}</td>
                  <td>{{ dv.div_proc || "—" }}</td>
                  <td>{{ dv.imp_ann_date || dv.ann_date || "—" }}</td>
                  <td>{{ dv.ex_date || "—" }}</td>
                  <td>{{ fmtNum(dv.cash_div_tax, 3) }} / {{ fmtNum(dv.stk_div, 3) }}</td>
                </tr>
              </tbody>
            </table>
          </div>
          <div v-else class="c-muted" style="font-size: 12px">点击标签按需加载 PIT 财报、F-Score 9 分项与 FUND_CHANGE</div>
        </NTabPane>

        <NTabPane name="chips" tab="筹码与股东">
          <div v-if="tabData.chips" class="num">
            <div class="core-kv">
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

            <table v-if="tabData.chips.holdertrade?.length" class="mini-detail-tbl" style="width: 100%; font-size: 11px; margin-top: 8px">
              <thead>
                <tr><th>公告日</th><th>股东</th><th>增/减</th><th>变动比例</th><th>区间起止</th></tr>
              </thead>
              <tbody>
                <tr v-for="(ht, idx) in tabData.chips.holdertrade.slice(0, 8)" :key="idx">
                  <td>{{ ht.ann_date || "—" }}</td>
                  <td>{{ ht.holder_name || "—" }}</td>
                  <td>{{ ht.in_de || "—" }}</td>
                  <td>{{ fmtPct(ht.change_ratio, 2, false) }}</td>
                  <td>{{ ht.begin_date || "—" }} ~ {{ ht.close_date || "—" }}</td>
                </tr>
              </tbody>
            </table>

            <table v-if="tabData.chips.block_trade?.length" class="mini-detail-tbl" style="width: 100%; font-size: 11px; margin-top: 8px">
              <thead>
                <tr><th>大宗日期</th><th>成交价</th><th>成交额</th><th>折价率</th></tr>
              </thead>
              <tbody>
                <tr v-for="(bt, idx) in tabData.chips.block_trade.slice(0, 8)" :key="idx">
                  <td>{{ bt.trade_date }}</td>
                  <td>{{ fmtNum(bt.price, 2) }}</td>
                  <td>{{ fmtAmt(bt.amount) }}</td>
                  <td>{{ fmtPct(bt.discount_ratio, 2, true) }}</td>
                </tr>
              </tbody>
            </table>
          </div>
          <div v-else class="c-muted" style="font-size: 12px">点击标签按需加载股东、质押、回购与大宗明细</div>
        </NTabPane>
      </NTabs>
    </div>
  </template>
</template>
