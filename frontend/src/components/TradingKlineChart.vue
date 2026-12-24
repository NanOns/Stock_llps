<script setup>
import { createChart, CrosshairMode } from "lightweight-charts";
import { onBeforeUnmount, onMounted, reactive, ref, watch } from "vue";
import { terminalState } from "../stores/terminal.js";

const props = defineProps({
  bars: { type: Array, default: () => [] },
  coord: { type: String, default: "QFQ" },
  period: { type: String, default: "daily" },
  coordNotice: { type: String, default: "" },
  loading: { type: Boolean, default: false },
});

const emit = defineEmits(["update:coord", "update:period"]);

const chartHost = ref(null);
const showMA = reactive({ ma5: true, ma10: true, ma20: true, ma60: true });
const hoverBar = ref(null);

let chart = null;
let candleSeries = null;
let volumeSeries = null;
const maSeries = {};
let resizeObserver = null;
let barByTime = new Map();

function themePalette() {
  const dark = terminalState.theme === "dark";
  return {
    bg: dark ? "#131722" : "#ffffff",
    text: dark ? "#8a94a6" : "#5b6577",
    grid: dark ? "#1b202e" : "#eef2f7",
    border: dark ? "#242b3d" : "#dce2ec",
    up: dark ? "#f23645" : "#d92638",
    down: dark ? "#089981" : "#058a6c",
    ma5: dark ? "#f5b700" : "#d97706",
    ma10: dark ? "#38bdf8" : "#0284c7",
    ma20: dark ? "#c084fc" : "#9333ea",
    ma60: dark ? "#fb7185" : "#e11d48",
  };
}

function initChart() {
  if (!chartHost.value) return;
  const p = themePalette();
  chart = createChart(chartHost.value, {
    layout: {
      background: { color: p.bg },
      textColor: p.text,
      fontFamily: "JetBrains Mono, Consolas, monospace",
      fontSize: 11,
    },
    grid: {
      vertLines: { color: p.grid },
      horzLines: { color: p.grid },
    },
    crosshair: {
      mode: CrosshairMode.Normal,
    },
    rightPriceScale: {
      borderColor: p.border,
      scaleMargins: { top: 0.08, bottom: 0.24 },
    },
    timeScale: {
      borderColor: p.border,
      timeVisible: false,
      rightOffset: 4,
      barSpacing: 9,
      minBarSpacing: 3,
    },
    handleScroll: { mouseWheel: true, pressedMouseMove: true },
    handleScale: { mouseWheel: true, pinch: true, axisPressedMouseMove: true },
  });

  candleSeries = chart.addCandlestickSeries({
    upColor: p.up,
    downColor: p.down,
    borderUpColor: p.up,
    borderDownColor: p.down,
    wickUpColor: p.up,
    wickDownColor: p.down,
  });

  volumeSeries = chart.addHistogramSeries({
    priceFormat: { type: "volume" },
    priceScaleId: "vol",
  });
  chart.priceScale("vol").applyOptions({
    scaleMargins: { top: 0.8, bottom: 0.0 },
  });

  for (const key of ["ma5", "ma10", "ma20", "ma60"]) {
    maSeries[key] = chart.addLineSeries({
      color: p[key],
      lineWidth: 1.25,
      priceLineVisible: false,
      lastValueVisible: false,
      crosshairMarkerVisible: false,
    });
  }

  chart.subscribeCrosshairMove((param) => {
    if (!param || !param.time) {
      hoverBar.value = props.bars.length ? props.bars[props.bars.length - 1] : null;
      return;
    }
    const found = barByTime.get(String(param.time));
    if (found) hoverBar.value = found;
  });

  resizeObserver = new ResizeObserver((entries) => {
    for (const entry of entries) {
      const { width, height } = entry.contentRect;
      if (chart && width > 20 && height > 20) {
        chart.applyOptions({ width: Math.floor(width), height: Math.floor(height) });
      }
    }
  });
  resizeObserver.observe(chartHost.value);
  applyData();
}

function applyThemeToChart() {
  if (!chart) return;
  const p = themePalette();
  chart.applyOptions({
    layout: { background: { color: p.bg }, textColor: p.text },
    grid: { vertLines: { color: p.grid }, horzLines: { color: p.grid } },
    rightPriceScale: { borderColor: p.border },
    timeScale: { borderColor: p.border },
  });
  candleSeries?.applyOptions({
    upColor: p.up,
    downColor: p.down,
    borderUpColor: p.up,
    borderDownColor: p.down,
    wickUpColor: p.up,
    wickDownColor: p.down,
  });
  for (const key of ["ma5", "ma10", "ma20", "ma60"]) {
    maSeries[key]?.applyOptions({ color: p[key] });
  }
  applyData();
}

function applyData() {
  if (!candleSeries || !volumeSeries) return;
  const p = themePalette();
  const isRaw = props.coord === "RAW";
  const candles = [];
  const vols = [];
  const maData = { ma5: [], ma10: [], ma20: [], ma60: [] };
  barByTime = new Map();

  for (const b of props.bars) {
    const t = String(b.trade_date || "");
    if (!t) continue;
    barByTime.set(t, b);
    const valid =
      b.open !== null &&
      b.high !== null &&
      b.low !== null &&
      b.close !== null &&
      b.open > 0 &&
      b.bar_state !== "DATA_MISSING" &&
      b.bar_state !== "SUSPENDED";
    if (!valid) continue;
    const isUp = b.close >= b.open;
    candles.push({
      time: t,
      open: Number(b.open),
      high: Number(b.high),
      low: Number(b.low),
      close: Number(b.close),
    });
    if (b.vol !== null && b.vol !== undefined) {
      vols.push({
        time: t,
        value: Number(b.vol),
        color: isUp ? "rgba(242, 54, 69, 0.45)" : "rgba(8, 153, 129, 0.45)",
      });
    }
    if (!isRaw) {
      for (const key of ["ma5", "ma10", "ma20", "ma60"]) {
        if (b[key] !== null && b[key] !== undefined && showMA[key]) {
          maData[key].push({ time: t, value: Number(b[key]) });
        }
      }
    }
  }

  candleSeries.setData(candles);
  volumeSeries.setData(vols);
  for (const key of ["ma5", "ma10", "ma20", "ma60"]) {
    maSeries[key]?.setData(isRaw ? [] : maData[key]);
  }
  hoverBar.value = props.bars.length ? props.bars[props.bars.length - 1] : null;
  if (candles.length > 0) {
    chart?.timeScale().fitContent();
  }
}

function fmt(v, d = 2) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
  return Number(v).toFixed(d);
}

function fmtAmt(v) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
  const n = Number(v);
  if (n >= 1e8) return `${(n / 1e8).toFixed(2)}亿`;
  if (n >= 1e4) return `${(n / 1e4).toFixed(1)}万`;
  return n.toFixed(0);
}

watch(() => [props.bars, props.coord], applyData, { deep: false });
watch(showMA, applyData);
watch(() => terminalState.theme, applyThemeToChart);

onMounted(initChart);
onBeforeUnmount(() => {
  resizeObserver?.disconnect();
  chart?.remove();
  chart = null;
});
</script>

<template>
  <div class="kline-wrap">
    <!-- 顶部图内精密工具条 -->
    <div class="kline-toolbar">
      <div class="kline-tb-left">
        <div class="t-seg" id="v2-period-tabs">
          <button
            data-period="daily"
            :class="{ active: period === 'daily' }"
            @click="emit('update:period', 'daily')"
          >
            日K
          </button>
          <button
            data-period="weekly"
            :class="{ active: period === 'weekly' }"
            @click="emit('update:period', 'weekly')"
          >
            周K
          </button>
          <button
            data-period="monthly"
            :class="{ active: period === 'monthly' }"
            @click="emit('update:period', 'monthly')"
          >
            月K
          </button>
        </div>

        <div class="t-seg" id="v2-coord-tabs">
          <button
            data-coord="QFQ"
            :class="{ active: coord === 'QFQ' }"
            @click="emit('update:coord', 'QFQ')"
          >
            前复权 QFQ
          </button>
          <button
            data-coord="RAW"
            :class="{ active: coord === 'RAW' }"
            @click="emit('update:coord', 'RAW')"
          >
            未复权 RAW
          </button>
          <button
            data-coord="HFQ"
            :class="{ active: coord === 'HFQ' }"
            @click="emit('update:coord', 'HFQ')"
          >
            后复权 HFQ
          </button>
        </div>

        <div v-if="coord !== 'RAW'" class="ma-toggles">
          <label class="ma-chip" style="--mc: var(--ma5)">
            <input v-model="showMA.ma5" type="checkbox" /> MA5
          </label>
          <label class="ma-chip" style="--mc: var(--ma10)">
            <input v-model="showMA.ma10" type="checkbox" /> MA10
          </label>
          <label class="ma-chip" style="--mc: var(--ma20)">
            <input v-model="showMA.ma20" type="checkbox" /> MA20
          </label>
          <label class="ma-chip" style="--mc: var(--ma60)">
            <input v-model="showMA.ma60" type="checkbox" /> MA60
          </label>
        </div>
      </div>

      <!-- 实时十字光标 OHLCV 数值条 -->
      <div v-if="hoverBar" class="kline-hud num">
        <span class="hud-date">{{ hoverBar.trade_date }}</span>
        <span>开 <strong>{{ fmt(hoverBar.open) }}</strong></span>
        <span>高 <strong class="c-up">{{ fmt(hoverBar.high) }}</strong></span>
        <span>低 <strong class="c-down">{{ fmt(hoverBar.low) }}</strong></span>
        <span>收 <strong>{{ fmt(hoverBar.close) }}</strong></span>
        <span>额 <strong>{{ fmtAmt(hoverBar.amount) }}</strong></span>
        <template v-if="coord !== 'RAW'">
          <span v-if="showMA.ma5 && hoverBar.ma5 != null" style="color: var(--ma5)">
            MA5 {{ fmt(hoverBar.ma5) }}
          </span>
          <span v-if="showMA.ma20 && hoverBar.ma20 != null" style="color: var(--ma20)">
            MA20 {{ fmt(hoverBar.ma20) }}
          </span>
        </template>
      </div>
    </div>

    <!-- 画布容器 -->
    <div class="kline-stage">
      <div
        v-if="coord === 'RAW' && coordNotice"
        id="v2-coord-notice"
        class="kline-raw-banner"
      >
        {{ coordNotice }}
      </div>
      <div v-if="loading" class="kline-loading">K 线加载中…</div>
      <div ref="chartHost" class="kline-canvas"></div>
    </div>
  </div>
</template>

<style scoped>
.kline-wrap {
  display: flex;
  flex-direction: column;
  flex: 1;
  min-height: 0;
  background: var(--bg-panel);
}
.kline-toolbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 5px 10px;
  border-bottom: 1px solid var(--border-subtle);
  gap: 10px;
  flex-wrap: wrap;
}
.kline-tb-left {
  display: flex;
  align-items: center;
  gap: 8px;
}
.ma-toggles {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  margin-left: 4px;
}
.ma-chip {
  display: inline-flex;
  align-items: center;
  gap: 3px;
  font-size: 11px;
  font-family: var(--font-mono);
  color: var(--mc);
  cursor: pointer;
  user-select: none;
}
.ma-chip input {
  margin: 0;
  accent-color: var(--mc);
}
.kline-hud {
  display: flex;
  align-items: center;
  gap: 10px;
  font-size: 11.5px;
  color: var(--text-secondary);
}
.hud-date {
  color: var(--text-primary);
  font-weight: 600;
}
.kline-stage {
  position: relative;
  flex: 1;
  min-height: 260px;
}
.kline-canvas {
  width: 100%;
  height: 100%;
}
.kline-raw-banner {
  position: absolute;
  top: 8px;
  left: 10px;
  z-index: 12;
  padding: 4px 10px;
  border-radius: 3px;
  background: var(--warn-bg);
  border: 1px solid rgba(245, 158, 11, 0.35);
  color: var(--warn);
  font-size: 11.5px;
  pointer-events: none;
}
.kline-loading {
  position: absolute;
  inset: 0;
  z-index: 10;
  display: flex;
  align-items: center;
  justify-content: center;
  background: rgba(11, 14, 20, 0.35);
  color: var(--text-secondary);
  font-size: 12px;
}
</style>
