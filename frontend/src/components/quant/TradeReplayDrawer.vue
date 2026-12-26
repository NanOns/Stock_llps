<script setup>
import {
  NAlert,
  NButton,
  NDataTable,
  NDrawer,
  NDrawerContent,
  NSpace,
  NSpin,
  NTag,
} from "naive-ui";
import { computed, h, ref, watch } from "vue";
import { useRouter } from "vue-router";
import { fetchStockKline } from "../../api/client.js";
import { useTerminalStore } from "../../stores/terminal.js";
import { fmtNum, fmtPct } from "../../utils/format.js";
import TradingKlineChart from "../TradingKlineChart.vue";

const props = defineProps({
  show: { type: Boolean, default: false },
  tsCode: { type: String, default: "" },
  executions: { type: Array, default: () => [] },
  positions: { type: Array, default: () => [] },
  position: { type: Object, default: null },
});

const emit = defineEmits(["update:show"]);

const router = useRouter();
const store = useTerminalStore();

const loading = ref(false);
const errorMsg = ref("");
const coord = ref("QFQ");
const period = ref("daily");
const bars = ref([]);
const klineAnnotations = ref(null);
const klineStatus = ref("READY");
const coordNotice = ref("");
const calendarWarning = ref("");

const EXIT_REASON_LABELS = {
  FIXED_HOLD_DUE: "到期卖出",
  REBALANCE_OUT: "轮动调出",
  STOP_LOSS: "止损离场",
  TAKE_PROFIT: "止盈离场",
  TRAILING_STOP: "移动止盈",
  MA_EXIT: "均线破位",
  MARKET_TIMING: "择时减仓",
  MAX_HOLD: "最长持仓",
  FORCED_DELIST: "退市强平",
};

const stockExecutions = computed(() =>
  (props.executions || []).filter((e) => e.ts_code === props.tsCode),
);

const exitReasonByLot = computed(() => {
  const m = new Map();
  for (const p of props.positions || []) {
    if (p?.lot_id != null && p?.exit_reason) m.set(p.lot_id, p.exit_reason);
  }
  if (props.position?.lot_id != null && props.position?.exit_reason) {
    m.set(props.position.lot_id, props.position.exit_reason);
  }
  return m;
});

const tradeMarkers = computed(() => {
  const fallbackReason = props.position?.exit_reason || "";
  return stockExecutions.value.map((ex) => {
    const isBuy = String(ex.side || "").toUpperCase() === "BUY";
    const px = ex.raw_price != null ? Number(ex.raw_price).toFixed(2) : "";
    const lotReason =
      ex.lot_id != null ? exitReasonByLot.value.get(ex.lot_id) || "" : fallbackReason;
    const reasonCn = lotReason ? EXIT_REASON_LABELS[lotReason] || lotReason : "";
    return {
      time: String(ex.trade_date || "").slice(0, 10),
      side: ex.side,
      price: ex.raw_price,
      text: isBuy ? `B买 ${px}` : `S卖${reasonCn ? `(${reasonCn})` : ""} ${px}`,
    };
  });
});

const execCols = [
  { title: "成交日期", key: "trade_date", width: 102 },
  {
    title: "方向",
    key: "side",
    width: 66,
    render: (r) =>
      h(
        NTag,
        { size: "tiny", type: r.side === "BUY" ? "error" : "success" },
        () => (r.side === "BUY" ? "买入" : "卖出"),
      ),
  },
  { title: "股数", key: "shares", width: 78, align: "right" },
  {
    title: "原始成交价",
    key: "raw_price",
    width: 90,
    align: "right",
    render: (r) => h("span", { class: "num" }, fmtNum(r.raw_price, 2)),
  },
  {
    title: "成交额(元)",
    key: "gross",
    width: 105,
    align: "right",
    render: (r) => h("span", { class: "num" }, fmtNum(r.gross, 2)),
  },
  {
    title: "佣金 / 印花税 / 滑点",
    key: "fees",
    width: 160,
    align: "right",
    render: (r) =>
      h(
        "span",
        { class: "num" },
        `${fmtNum(r.commission, 2)} / ${fmtNum(r.stamp_duty, 2)} / ${fmtNum(r.slippage, 2)}`,
      ),
  },
];

async function loadKline() {
  if (!props.show || !props.tsCode) return;
  loading.value = true;
  errorMsg.value = "";
  try {
    const res = await fetchStockKline(props.tsCode, {
      trade_date: store.tradeDate || undefined,
      coord: coord.value,
      period: period.value,
      limit: 500,
    });
    bars.value = Array.isArray(res?.bars) ? res.bars : [];
    klineAnnotations.value = res?.structure_annotations || null;
    klineStatus.value = res?.status || "READY";
    coordNotice.value = res?.coord_notice || "";
    calendarWarning.value = res?.calendar_coverage_warning || "";
  } catch (err) {
    bars.value = [];
    klineAnnotations.value = null;
    errorMsg.value = err?.message || "加载个股 K 线失败";
  } finally {
    loading.value = false;
  }
}

function openInStockWorkspace() {
  if (!props.tsCode) return;
  store.selectedSymbol = props.tsCode;
  emit("update:show", false);
  router.push({ path: "/stocks", query: { symbol: props.tsCode } });
}

watch(
  () => [props.show, props.tsCode, coord.value, period.value],
  () => {
    if (props.show && props.tsCode) loadKline();
  },
);
</script>

<template>
  <NDrawer
    :show="show"
    :width="920"
    placement="right"
    @update:show="(v) => emit('update:show', v)"
  >
    <NDrawerContent :title="`交易 K 线复盘 · ${tsCode}`" closable>
      <template #header>
        <div class="drawer-head">
          <NSpace align="center" size="small">
            <span class="mono" style="font-size: 16px; font-weight: 700">{{ tsCode }}</span>
            <NTag v-if="position?.exit_reason" size="small" type="info" round>
              {{ EXIT_REASON_LABELS[position.exit_reason] || position.exit_reason }}
            </NTag>
            <NTag
              v-if="position?.net_return != null"
              size="small"
              round
              :type="position.net_return >= 0 ? 'error' : 'success'"
            >
              净收益 {{ fmtPct(position.net_return, 2, true) }}
            </NTag>
            <span v-if="position" class="c-muted" style="font-size: 12px">
              买入 {{ position.buy_date }} → 结清 {{ position.label_mature_date || "持仓中" }}
            </span>
          </NSpace>
          <NButton size="tiny" secondary type="primary" @click="openInStockWorkspace">
            前往个股工作台 →
          </NButton>
        </div>
      </template>

      <NAlert v-if="errorMsg" type="error" :show-icon="false" style="margin-bottom: 10px">
        {{ errorMsg }}
      </NAlert>

      <NSpin :show="loading">
        <div class="kline-box">
          <TradingKlineChart
            :ts-code="tsCode"
            :bars="bars"
            :structure-annotations="klineAnnotations"
            :coord="coord"
            :period="period"
            :kline-status="klineStatus"
            :coord-notice="coordNotice"
            :calendar-warning="calendarWarning"
            :loading="loading"
            :trade-markers="tradeMarkers"
            @update:coord="(v) => (coord = v)"
            @update:period="(v) => (period = v)"
          />
        </div>
      </NSpin>

      <div style="margin-top: 12px">
        <div class="sec-title">该标的回测成交明细（共 {{ stockExecutions.length }} 笔）</div>
        <NDataTable
          size="small"
          :max-height="220"
          :columns="execCols"
          :data="stockExecutions"
          :row-key="(r, i) => `${r.lot_id}-${r.trade_date}-${r.side}-${i}`"
        />
      </div>
    </NDrawerContent>
  </NDrawer>
</template>

<style scoped>
.drawer-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  width: 100%;
  padding-right: 12px;
}
.kline-box {
  display: flex;
  flex-direction: column;
  height: 470px;
  border: 1px solid var(--border-glass);
  border-radius: 10px;
  overflow: hidden;
}
.sec-title {
  font-size: 12px;
  font-weight: 600;
  color: var(--text-secondary);
  margin-bottom: 6px;
}
</style>
