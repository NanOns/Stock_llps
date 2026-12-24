<script setup>
import { ColorType, createChart, CrosshairMode } from "lightweight-charts";
import { onBeforeUnmount, onMounted, reactive, ref, watch } from "vue";
import { useTerminalStore } from "../stores/terminal.js";

const store = useTerminalStore();

const props = defineProps({
  bars: { type: Array, default: () => [] },
  d1Anchors: { type: Array, default: () => [] },
  coord: { type: String, default: "QFQ" },
  period: { type: String, default: "daily" },
  coordNotice: { type: String, default: "" },
  calendarWarning: { type: String, default: "" },
  loading: { type: Boolean, default: false },
});

const emit = defineEmits(["update:coord", "update:period"]);

const chartHost = ref(null);
const showMA = reactive({ ma5: true, ma10: true, ma20: true, ma60: true });
const hoverBar = ref(null);
const activeRange = ref(60);

const RANGE_PRESETS = {
  daily: [
    { label: "30日", bars: 30 },
    { label: "60日", bars: 60 },
    { label: "90日", bars: 90 },
    { label: "1年", bars: 250 },
    { label: "3年", bars: 750 },
  ],
  weekly: [
    { label: "30周", bars: 30 },
    { label: "60周", bars: 60 },
    { label: "全部", bars: 0 },
  ],
  monthly: [
    { label: "24月", bars: 24 },
    { label: "48月", bars: 48 },
    { label: "全部", bars: 0 },
  ],
};

let chart = null;
let candleSeries = null;
let volumeSeries = null;
const maSeries = {};
let anchorPriceLines = [];
let resizeObserver = null;
let barByTime = new Map();
let renderedCount = 0;

function themePalette() {
  const dark = store.theme === "dark";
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
  applyData(false);
}

function isFiniteNum(v) {
  if (v === null || v === undefined || v === "") return false;
  const n = Number(v);
  return Number.isFinite(n);
}

function barStatusBadge(b) {
  if (!b) return null;
  if (b.period_status === "CALENDAR_NOT_COVERED") {
    return { text: "日历未覆盖", cls: "warn" };
  }
  if (b.period_status === "UNFINISHED") {
    return { text: "未闭合(无正式MA)", cls: "warn" };
  }
  if (b.period_integrity === "INCOMPLETE") {
    const miss = b.missing_open_days ? `缺${b.missing_open_days}日` : "缺口";
    return { text: `不完整(${miss})`, cls: "warn" };
  }
  if (b.period_integrity === "SUSPENDED") {
    return { text: "全期停牌", cls: "neutral" };
  }
  if (b.volume_amount_integrity === "INCOMPLETE") {
    return { text: "量额不完整", cls: "warn" };
  }
  return null;
}

function applyData(resetRange = true) {
  if (!candleSeries || !volumeSeries) return;
  const p = themePalette();
  const isRaw = props.coord === "RAW";
  const candles = [];
  const vols = [];
  const maData = { ma5: [], ma10: [], ma20: [], ma60: [] };
  barByTime = new Map();

  for (const b of props.bars) {
    const t = String(b?.trade_date || "");
    if (!t) continue;
    barByTime.set(t, b);
    const hasOhlc =
      isFiniteNum(b.open) &&
      isFiniteNum(b.high) &&
      isFiniteNum(b.low) &&
      isFiniteNum(b.close);
    const o = Number(b.open);
    const h = Number(b.high);
    const l = Number(b.low);
    const c = Number(b.close);
    const valid =
      hasOhlc &&
      o > 0 &&
      h > 0 &&
      l > 0 &&
      c > 0 &&
      l <= h &&
      b.bar_state !== "DATA_MISSING" &&
      b.bar_state !== "SUSPENDED" &&
      b.period_integrity !== "SUSPENDED";
    if (!valid) continue;
    const isUp = c >= o;
    candles.push({ time: t, open: o, high: h, low: l, close: c });
    if (isFiniteNum(b.vol) && Number(b.vol) >= 0) {
      vols.push({
        time: t,
        value: Number(b.vol),
        color: isUp ? p.volUp : p.volDown,
      });
    }
    if (!isRaw) {
      for (const key of ["ma5", "ma10", "ma20", "ma60"]) {
        if (isFiniteNum(b[key]) && showMA[key]) {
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
  for (const plLine of anchorPriceLines) {
    try {
      candleSeries.removePriceLine(plLine);
    } catch (_) {
      // ignore
    }
  }
  anchorPriceLines = [];
  if (!isRaw && Array.isArray(props.d1Anchors) && props.d1Anchors.length > 0) {
    const activeAnchors = props.d1Anchors
      .filter((a) => !a.display_hidden && a.obs_state !== "BROKEN" && isFiniteNum(a.lower_bound))
      .slice(0, 8);
    for (const anc of activeAnchors) {
      const isRes = anc.relation === "RESISTANCE";
      const line = candleSeries.createPriceLine({
        price: Number(anc.lower_bound),
        color: isRes ? "#f59e0b" : anc.obs_state === "ACCEPTED" ? "#10b981" : "#38bdf8",
        lineWidth: 1,
        lineStyle: isRes ? 2 : 1,
        axisLabelVisible: true,
        title: `${anc.anchor_type}${anc.obs_state ? `(${anc.obs_state})` : ""}`,
      });
      anchorPriceLines.push(line);
    }
  }
  renderedCount = candles.length;
  hoverBar.value = props.bars.length ? props.bars[props.bars.length - 1] : null;
  if (resetRange && candles.length > 0) {
    applyVisibleRange(activeRange.value);
  }
}

function applyVisibleRange(barsCount) {
  activeRange.value = barsCount;
  if (!chart || renderedCount <= 0) return;
  if (!barsCount || barsCount >= renderedCount) {
    chart.timeScale().fitContent();
    return;
  }
  chart.timeScale().setVisibleLogicalRange({
    from: Math.max(0, renderedCount - barsCount),
    to: renderedCount + 4,
  });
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

let lastPeriod = props.period;
watch(
  () => props.bars,
  () => {
    const periodChanged = lastPeriod !== props.period;
    lastPeriod = props.period;
    applyData(periodChanged || renderedCount === 0);
  },
  { deep: false },
);
watch(
  () => props.period,
  (p) => {
    activeRange.value = p === "daily" ? 60 : p === "weekly" ? 60 : 24;
  },
);
watch(() => props.coord, () => applyData(false));
watch(() => props.d1Anchors, () => applyData(false));
watch(showMA, () => applyData(false));
watch(() => store.theme, applyThemeToChart);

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

        <div class="m-pill-group" id="v2-range-tabs">
          <button
            v-for="item in RANGE_PRESETS[period] || RANGE_PRESETS.daily"
            :key="item.label"
            :class="{ active: activeRange === item.bars }"
            @click="applyVisibleRange(item.bars)"
          >
            {{ item.label }}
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
        <span class="hud-d">
          {{ hoverBar.trade_date }}
          <span
            v-if="hoverBar.actual_end_date && hoverBar.actual_end_date !== hoverBar.trade_date"
            class="c-muted"
          >
            (实至 {{ hoverBar.actual_end_date }})
          </span>
        </span>
        <span
          v-if="barStatusBadge(hoverBar)"
          class="hud-badge"
          :class="barStatusBadge(hoverBar).cls"
        >
          {{ barStatusBadge(hoverBar).text }}
        </span>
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
      <div
        v-if="calendarWarning"
        id="v2-cal-warning"
        class="kc-raw-pill"
        :style="{ top: coord === 'RAW' && coordNotice ? '44px' : '10px' }"
      >
        {{ calendarWarning }}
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
.hud-badge {
  padding: 1px 7px;
  border-radius: 99px;
  font-size: 10.5px;
  font-weight: 600;
}
.hud-badge.warn {
  background: var(--warn-bg);
  color: var(--warn);
}
.hud-badge.neutral {
  background: var(--bg-pill);
  color: var(--text-secondary);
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
