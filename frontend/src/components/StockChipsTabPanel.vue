<script setup>
import { NTag } from "naive-ui";
import { fmtAmt as _fmtAmt, fmtInt, fmtNum, fmtPct, fmtShares } from "../utils/format.js";

defineProps({
  chips: { type: Object, default: null },
});

const fmtAmt = (v) => _fmtAmt(v, 1);

function fmtPriceRange(low, high) {
  const hasLow = low !== null && low !== undefined;
  const hasHigh = high !== null && high !== undefined;
  if (!hasLow && !hasHigh) return "—";
  return `${hasLow ? fmtNum(low, 2) : "—"} ~ ${hasHigh ? fmtNum(high, 2) : "—"}`;
}
</script>

<template>
  <div v-if="chips" class="num">
    <div class="core-kv">
      <div>
        <span>股东户数 / 十大流通股东</span>
        <b>
          {{ chips.holdernumber?.length || 0 }} 期 /
          {{ chips.top10_floatholders?.length || 0 }} 条
        </b>
      </div>
      <div>
        <span>增减持 / 回购 / 大宗</span>
        <b>
          {{ chips.holdertrade?.length || 0 }} /
          {{ chips.repurchase?.length || 0 }} /
          {{ chips.block_trade?.length || 0 }}
        </b>
      </div>
      <div>
        <span>质押记录</span>
        <b>
          {{ chips.pledge?.length || 0 }} 条
          <NTag v-if="chips.pledge_pit_caveat" size="tiny" round type="warning" style="margin-left: 4px">
            {{ chips.pledge_pit_caveat }}
          </NTag>
        </b>
      </div>
    </div>

    <!-- 1. 股东户数明细（闭合 R2-P2-21） -->
    <div v-if="chips.holdernumber?.length" style="margin-top: 8px">
      <div class="c-muted" style="font-size: 11px; margin-bottom: 4px">股东户数（按最新公告去重）</div>
      <table class="mini-detail-tbl" style="width: 100%; font-size: 11px">
        <thead>
          <tr><th>统计截止日</th><th>公告日</th><th>股东户数</th></tr>
        </thead>
        <tbody>
          <tr v-for="(hn, idx) in chips.holdernumber.slice(0, 10)" :key="`${hn.end_date}-${idx}`">
            <td>{{ hn.end_date || "—" }}</td>
            <td>{{ hn.ann_date || "—" }}</td>
            <td>{{ hn.holder_num != null ? `${fmtInt(hn.holder_num)} 户` : "—" }}</td>
          </tr>
        </tbody>
      </table>
    </div>

    <!-- 2. 十大流通股东明细 + top10_note（闭合 R2-P2-21） -->
    <div v-if="chips.top10_floatholders?.length" style="margin-top: 8px">
      <div class="c-muted" style="font-size: 11px; margin-bottom: 4px">
        十大流通股东
        <span v-if="chips.top10_note" class="c-warn">· 提示：{{ chips.top10_note }}</span>
      </div>
      <table class="mini-detail-tbl" style="width: 100%; font-size: 11px">
        <thead>
          <tr><th>报告期</th><th>股东名称</th><th>持股数</th><th>占流通/总股本</th><th>较上期变动</th><th>类型</th></tr>
        </thead>
        <tbody>
          <tr v-for="(t10, idx) in chips.top10_floatholders.slice(0, 10)" :key="`${t10.end_date}-${t10.holder_name}-${idx}`">
            <td>{{ t10.end_date || "—" }}</td>
            <td>{{ t10.holder_name || "—" }}</td>
            <td>{{ fmtShares(t10.hold_amount) }}</td>
            <td>{{ fmtPct(t10.hold_float_ratio, 2, false) }} / {{ fmtPct(t10.hold_ratio, 2, false) }}</td>
            <td>{{ fmtShares(t10.hold_change, true) }}</td>
            <td>{{ t10.holder_type || "—" }}</td>
          </tr>
        </tbody>
      </table>
    </div>

    <!-- 3. 股权质押明细（闭合 R2-P2-21） -->
    <div v-if="chips.pledge?.length" style="margin-top: 8px">
      <div class="c-muted" style="font-size: 11px; margin-bottom: 4px">
        股权质押明细
        <span v-if="chips.pledge_pit_caveat" class="c-warn">· 历史口径注记：{{ chips.pledge_pit_caveat }}</span>
      </div>
      <table class="mini-detail-tbl" style="width: 100%; font-size: 11px">
        <thead>
          <tr><th>统计截止日</th><th>质押笔数</th><th>质押比例</th><th>无限售/限售质押</th><th>总股本</th></tr>
        </thead>
        <tbody>
          <tr v-for="(pl, idx) in chips.pledge.slice(0, 8)" :key="`${pl.end_date}-${idx}`">
            <td>{{ pl.end_date || "—" }}</td>
            <td>{{ pl.pledge_count != null ? fmtInt(pl.pledge_count) : "—" }}</td>
            <td>{{ fmtPct(pl.pledge_ratio, 2, false) }}</td>
            <td>{{ fmtShares(pl.unrest_pledge) }} / {{ fmtShares(pl.rest_pledge) }}</td>
            <td>{{ fmtShares(pl.total_share) }}</td>
          </tr>
        </tbody>
      </table>
    </div>

    <!-- 4. 股份回购明细（闭合 R2-P2-21） -->
    <div v-if="chips.repurchase?.length" style="margin-top: 8px">
      <div class="c-muted" style="font-size: 11px; margin-bottom: 4px">股份回购明细</div>
      <table class="mini-detail-tbl" style="width: 100%; font-size: 11px">
        <thead>
          <tr><th>公告日</th><th>截止日</th><th>进度</th><th>回购股数</th><th>回购金额</th><th>价格区间(元)</th></tr>
        </thead>
        <tbody>
          <tr v-for="(rp, idx) in chips.repurchase.slice(0, 8)" :key="`${rp.ann_date}-${rp.proc}-${idx}`">
            <td>{{ rp.ann_date || "—" }}</td>
            <td>{{ rp.end_date || "—" }}</td>
            <td>{{ rp.proc || "—" }}</td>
            <td>{{ fmtShares(rp.vol) }}</td>
            <td>{{ fmtAmt(rp.amount) }}</td>
            <td>{{ fmtPriceRange(rp.low_limit, rp.high_limit) }}</td>
          </tr>
        </tbody>
      </table>
    </div>

    <!-- 5. 股东增减持明细 -->
    <div v-if="chips.holdertrade?.length" style="margin-top: 8px">
      <div class="c-muted" style="font-size: 11px; margin-bottom: 4px">股东增减持明细</div>
      <table class="mini-detail-tbl" style="width: 100%; font-size: 11px">
        <thead>
          <tr><th>公告日</th><th>股东</th><th>增/减</th><th>变动比例</th><th>区间起止</th></tr>
        </thead>
        <tbody>
          <tr v-for="(ht, idx) in chips.holdertrade.slice(0, 8)" :key="idx">
            <td>{{ ht.ann_date || "—" }}</td>
            <td>{{ ht.holder_name || "—" }}</td>
            <td>{{ ht.in_de || "—" }}</td>
            <td>{{ fmtPct(ht.change_ratio, 2, false) }}</td>
            <td>{{ ht.begin_date || "—" }} ~ {{ ht.close_date || "—" }}</td>
          </tr>
        </tbody>
      </table>
    </div>

    <!-- 6. 大宗交易明细 -->
    <div v-if="chips.block_trade?.length" style="margin-top: 8px">
      <div class="c-muted" style="font-size: 11px; margin-bottom: 4px">大宗交易明细</div>
      <table class="mini-detail-tbl" style="width: 100%; font-size: 11px">
        <thead>
          <tr><th>大宗日期</th><th>成交价</th><th>成交额</th><th>折价率</th></tr>
        </thead>
        <tbody>
          <tr v-for="(bt, idx) in chips.block_trade.slice(0, 8)" :key="idx">
            <td>{{ bt.trade_date }}</td>
            <td>{{ fmtNum(bt.price, 2) }}</td>
            <td>{{ fmtAmt(bt.amount) }}</td>
            <td>{{ fmtPct(bt.discount_ratio, 2, true) }}</td>
          </tr>
        </tbody>
      </table>
    </div>
  </div>
  <div v-else class="c-muted" style="font-size: 12px">点击标签按需加载股东、质押、回购与大宗明细</div>
</template>
