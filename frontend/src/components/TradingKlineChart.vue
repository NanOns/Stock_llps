<script setup>
import { ColorType, createChart, CrosshairMode } from "lightweight-charts";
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
    text: dark ? "#94a3b8" : "#64748b",
    grid: dark ? "rgba(148, 163, 184, 0.06)" : "rgba(15, 23, 42, 0.05)",
    border: dark ? "rgba(255, 255, 255, 0.08)" : "rgba(15, 23, 42, 0.08)",
    up: dark ? "#ff4d6d" : "#e11d48",
    down: dark ? "#00e5a0" : "#059669",
    volUp: dark ? "rgba(255, 77, 109, 0.38)" : "rgba(225, 29, 72, 0.3)",
    volDown: dark ? "rgba(0, 229, 160, 0.36)" : "rgba(5, 150, 105, 0.28)",
    ma5: dark ? "#fbbf24" : "#d97706",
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
      background: { type: ColorType.Solid, color: "transparent" },
      textColor: p.text,
      fontFamily: "JetBrains Mono, Consolas, monospace",
      fontSize: 11,
    },
    grid: {
      vertLines: { color: p.grid },
      horzLines: { color: p.grid },
    },
    crosshair: { mode: CrosshairMode.Normal },
    rightPriceScale: {
      borderColor: p.border,
      scaleMargins: { top: 0.08, bottom: 0.24 },
    },
    timeScale: {
      borderColor: p.border,
      timeVisible: false,
      rightOffset: 5,
      barSpacing: 10,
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
      lineWidth: 1.5,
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
    layout: { background: { type: ColorType.Solid, color: "transparent" }, textColor: p.text },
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
        color: isUp ? p.volUp : p.volDown,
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
  if (candles.length > 0) chart?.timeScale().fitContent();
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
  <div class="kc-wrap">
    <div class="kc-bar">
      <div class="kc-left">
        <div class="m-pill-group" id="v2-period-tabs">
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

        <div class="m-pill-group" id="v2-coord-tabs">
          <button
            data-coord="QFQ"
            :class="{ active: coord === 'QFQ' }"
            @click="emit('update:coord', 'QFQ')"
          >
            前复权
          </button>
          <button
            data-coord="RAW"
            :class="{ active: coord === 'RAW' }"
            @click="emit('update:coord', 'RAW')"
          >
            未复权
          </button>
          <button
            data-coord="HFQ"
            :class="{ active: coord === 'HFQ' }"
            @click="emit('update:coord', 'HFQ')"
          >
            后复权
          </button>
        </div>

        <div v-if="coord !== 'RAW'" class="kc-mas">
          <button
            v-for="k in ['ma5', 'ma10', 'ma20', 'ma60']"
            :key="k"
            class="ma-pill mono"
            :class="{ off: !showMA[k] }"
            :style="{ '--mc': `var(--${k})` }"
            @click="showMA[k] = !showMA[k]"
          >
            <span class="ma-dot"></span>{{ k.toUpperCase() }}
          </button>
        </div>
      </div>

      <div v-if="hoverBar" class="kc-hud num">
        <span class="hud-d">{{ hoverBar.trade_date }}</span>
        <span>开 <b>{{ fmt(hoverBar.open) }}</b></span>
        <span>高 <b class="c-up">{{ fmt(hoverBar.high) }}</b></span>
        <span>低 <b class="c-down">{{ fmt(hoverBar.low) }}</b></span>
        <span>收 <b>{{ fmt(hoverBar.close) }}</b></span>
        <span>额 <b>{{ fmtAmt(hoverBar.amount) }}</b></span>
      </div>
    </div>

    <div class="kc-stage">
      <div v-if="coord === 'RAW' && coordNotice" id="v2-coord-notice" class="kc-raw-pill">
        {{ coordNotice }}
      </div>
      <div v-if="loading" class="kc-loading">加载行情中…</div>
      <div ref="chartHost" class="kc-canvas"></div>
    </div>
  </div>
</template>

<style scoped>
.kc-wrap {
  display: flex;
  flex-direction: column;
  flex: 1;
  min-height: 0;
}
.kc-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 10px 14px 8px 14px;
  gap: 10px;
  flex-wrap: wrap;
}
.kc-left {
  display: flex;
  align-items: center;
  gap: 8px;
}
.kc-mas {
  display: inline-flex;
  gap: 4px;
  margin-left: 4px;
}
.ma-pill {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  height: 24px;
  padding: 0 8px;
  border-radius: 99px;
  border: 1px solid var(--border-glass);
  background: var(--bg-pill);
  color: var(--mc);
  font-size: 10.5px;
  font-weight: 600;
  cursor: pointer;
  transition: opacity 0.14s;
}
.ma-pill.off {
  opacity: 0.35;
}
.ma-dot {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--mc);
}
.kc-hud {
  display: flex;
  align-items: center;
  gap: 10px;
  font-size: 11.5px;
  color: var(--text-secondary);
}
.hud-d {
  color: var(--text-primary);
  font-weight: 600;
}
.kc-stage {
  position: relative;
  flex: 1;
  min-height: 260px;
  padding: 0 6px 6px 6px;
}
.kc-canvas {
  width: 100%;
  height: 100%;
}
.kc-raw-pill {
  position: absolute;
  top: 10px;
  left: 16px;
  z-index: 12;
  padding: 5px 12px;
  border-radius: 99px;
  background: var(--warn-bg);
  backdrop-filter: blur(10px);
  border: 1px solid rgba(251, 191, 36, 0.35);
  color: var(--warn);
  font-size: 11.5px;
  font-weight: 500;
  pointer-events: none;
}
.kc-loading {
  position: absolute;
  inset: 0;
  z-index: 10;
  display: flex;
  align-items: center;
  justify-content: center;
  color: var(--text-secondary);
  font-size: 12.5px;
}
</style>
