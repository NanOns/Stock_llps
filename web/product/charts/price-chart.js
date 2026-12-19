/**
 * 原生 Canvas 2D 专业 A 股 K 线与量能图组件：
 * - 统一接口：mount / setSeries / setOverlays / setOptions / resetView / resize / destroy
 * - 支持日/周/月 K 线（未闭合周期虚线轮廓标注）、缺 Bar 留空、MA5/10/20/60 均线开关
 * - 支持副图成交量 / 成交额切换、D1 支撑压力区与锚点冻结线、事件三角标记
 * - 支持鼠标滚轮局部缩放、Shift+滚轮/横向滚动/左键拖拽平移日期、键盘微调、双击复位与同轴十字光标
 * - 严格按帧合并重绘，destroy() 彻底释放 ResizeObserver 与全部事件监听
 */

import {
  formatAmountCny,
  formatPercent,
  formatQfqPrice,
  formatRawPrice,
  formatVolumeShares,
} from "../core/format.js";
import { coordinateLabel } from "../core/labels.js";

function readCssVars(el) {
  const st = getComputedStyle(el || document.documentElement);
  const g = (name, fb) => st.getPropertyValue(name).trim() || fb;
  return {
    bg: g("--surface", "#ffffff"),
    grid: g("--chart-grid", "#e7edf4"),
    axis: g("--chart-axis", "#526377"),
    text: g("--text", "#172333"),
    muted: g("--muted", "#64748b"),
    up: g("--up", "#b83c3c"),
    down: g("--down", "#1d7750"),
    flat: g("--flat", "#64748b"),
    crosshair: g("--chart-crosshair", "#64748b"),
    ma5: g("--chart-ma5", "#d97706"),
    ma10: g("--chart-ma10", "#2563eb"),
    ma20: g("--chart-ma20", "#9333ea"),
    ma60: g("--chart-ma60", "#0891b2"),
    support: g("--chart-support", "rgba(29, 119, 80, 0.14)"),
    supportLine: g("--chart-support-line", "#1d7750"),
    resistance: g("--chart-resistance", "rgba(184, 60, 60, 0.14)"),
    resistanceLine: g("--chart-resistance-line", "#b83c3c"),
    freezeLine: g("--chart-freeze-line", "#7c3aed"),
    border: g("--border", "#dfe5ec"),
  };
}

export class StockPriceChart {
  constructor(container, options = {}) {
    this.container = container;
    this.options = {
      showMA: { ma5: true, ma10: true, ma20: true, ma60: true },
      showOverlays: true,
      volumeMode: "volume", // volume | amount
      onSelectDate: null,
      ...options,
    };

    this.series = { coordinate: "FORWARD_ADJUSTED", period: "DAILY", bars: [] };
    this.overlays = { zones: [], lines: [], events: [] };

    // 视图窗口 [viewStart, viewEnd)
    this.viewStart = 0;
    this.viewEnd = 0;
    this.hoverIndex = -1;
    this.hoverY = -1;
    this.isDragging = false;
    this.dragStartX = 0;
    this.dragStartViewStart = 0;
    this.rafId = 0;
    this.destroyed = false;

    this._buildDom();
    this._bindEvents();
  }

  _buildDom() {
    this.container.innerHTML = "";
    this.container.style.position = "relative";
    this.container.style.display = "flex";
    this.container.style.flexDirection = "column";

    this.stage = document.createElement("div");
    this.stage.className = "chart-stage";
    this.container.appendChild(this.stage);

    this.hud = document.createElement("div");
    this.hud.className = "chart-hud";
    this.stage.appendChild(this.hud);

    this.canvas = document.createElement("canvas");
    this.canvas.className = "price-chart-canvas";
    this.canvas.tabIndex = 0;
    this.canvas.setAttribute(
      "aria-label",
      "K线图：滚轮缩放，Shift加滚轮或左键拖拽左右移动日期，双击复位",
    );
    this.canvas.style.width = "100%";
    this.canvas.style.height = "100%";
    this.canvas.style.display = "block";
    this.canvas.style.outline = "none";
    this.stage.appendChild(this.canvas);
    this.ctx = this.canvas.getContext("2d");

    this.footer = document.createElement("div");
    this.footer.className = "chart-footer-bar";

    const infoWrap = document.createElement("div");
    infoWrap.className = "chart-footer-info";
    this.rangeLabel = document.createElement("span");
    this.rangeLabel.className = "chart-footer-range";
    this.hintLabel = document.createElement("span");
    this.hintLabel.className = "chart-footer-hint";
    this.hintLabel.textContent =
      "滚轮缩放 · Shift+滚轮/拖拽移日期 · 方向键微调 · 双击复位";
    this.hintLabel.title =
      "操作说明：直接滚轮=以光标为中心局部缩放；Shift+滚轮 或 触控板横向滑动 或 鼠标左键拖拽=左右移动日期；点击图表后可用 ←/→ 平移、+/- 缩放、0 复位；双击图表=恢复默认视野";
    infoWrap.append(this.rangeLabel, this.hintLabel);

    const actions = document.createElement("div");
    actions.className = "chart-footer-actions";
    const mkBtn = (text, title, onClick) => {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "chart-nav-btn";
      btn.textContent = text;
      btn.title = title;
      btn.addEventListener("click", (ev) => {
        ev.stopPropagation();
        onClick();
      });
      return btn;
    };
    this.btnPanLeft = mkBtn("◀", "向左看更早日期（Shift+滚轮上 / ←）", () =>
      this.panByRatio(-0.2),
    );
    this.btnPanRight = mkBtn("▶", "向右看更新日期（Shift+滚轮下 / →）", () =>
      this.panByRatio(0.2),
    );
    this.btnZoomIn = mkBtn("＋", "放大局部K线（滚轮上 / +）", () =>
      this.zoomAt(0.8, 0.5),
    );
    this.btnZoomOut = mkBtn("－", "缩小查看更多日期（滚轮下 / -）", () =>
      this.zoomAt(1.25, 0.5),
    );
    this.btnReset = mkBtn("复位", "恢复默认显示范围（双击 / 0）", () =>
      this.resetView(),
    );
    actions.append(
      this.btnPanLeft,
      this.btnPanRight,
      this.btnZoomIn,
      this.btnZoomOut,
      this.btnReset,
    );

    this.footer.append(infoWrap, actions);
    this.container.appendChild(this.footer);

    this.resizeObserver = new ResizeObserver(() => this.scheduleDraw());
    this.resizeObserver.observe(this.stage);
  }

  panByBars(deltaBars) {
    const total = this.series.bars.length;
    if (total <= 1) return false;
    const span = Math.max(1, this.viewEnd - this.viewStart);
    if (span >= total) return false;
    const step =
      deltaBars === 0
        ? 0
        : deltaBars > 0
          ? Math.ceil(deltaBars)
          : Math.floor(deltaBars);
    const nextStart = Math.max(
      0,
      Math.min(total - span, this.viewStart + step),
    );
    if (nextStart === this.viewStart) return false;
    this.viewStart = nextStart;
    this.viewEnd = nextStart + span;
    this.scheduleDraw();
    return true;
  }

  panByRatio(ratio) {
    const span = Math.max(1, this.viewEnd - this.viewStart);
    const delta =
      Math.max(1, Math.round(span * Math.abs(ratio))) * (ratio < 0 ? -1 : 1);
    return this.panByBars(delta);
  }

  zoomAt(factor, anchorRatio = 0.5) {
    const total = this.series.bars.length;
    if (total <= 5) return false;
    const span = Math.max(1, this.viewEnd - this.viewStart);
    const minSpan = Math.min(total, 12);
    let nextSpan = Math.max(
      minSpan,
      Math.min(total, Math.round(span * factor)),
    );
    if (nextSpan === span) {
      if (factor < 1 && span > minSpan) nextSpan = span - 1;
      else if (factor > 1 && span < total) nextSpan = span + 1;
      else return false;
    }
    const clampedRatio = Math.max(0, Math.min(1, anchorRatio));
    const anchor = this.viewStart + span * clampedRatio;
    let nextStart = Math.round(anchor - nextSpan * clampedRatio);
    nextStart = Math.max(0, Math.min(total - nextSpan, nextStart));
    this.viewStart = nextStart;
    this.viewEnd = nextStart + nextSpan;
    this.scheduleDraw();
    return true;
  }

  _bindEvents() {
    this._onWheel = (e) => {
      e.preventDefault();
      const total = this.series.bars.length;
      if (total <= 5) return;

      // Shift+滚轮 或 触控板横向滚动：左右滚动日期（平移可视窗口）
      // 兼容 Windows/Chrome 将 Shift+滚轮自动转成 deltaX 而 deltaY=0 的行为
      const isHorizontalIntent =
        e.shiftKey || Math.abs(e.deltaX) > Math.abs(e.deltaY);
      if (isHorizontalIntent) {
        const rawDelta =
          Math.abs(e.deltaX) >= Math.abs(e.deltaY) && e.deltaX !== 0
            ? e.deltaX
            : e.deltaY;
        if (rawDelta === 0) return;
        const span = Math.max(1, this.viewEnd - this.viewStart);
        const step = Math.max(1, Math.round(span * 0.12));
        this.panByBars(rawDelta > 0 ? step : -step);
        return;
      }

      // 直接滚轮 / Ctrl+滚轮：以鼠标 X 位置为锚点局部缩放
      if (e.deltaY === 0) return;
      const factor = e.ctrlKey
        ? e.deltaY > 0
          ? 1.1
          : 0.91
        : e.deltaY > 0
          ? 1.18
          : 0.84;
      const rect = this.canvas.getBoundingClientRect();
      const ratio = Math.max(
        0,
        Math.min(1, (e.clientX - rect.left - 8) / Math.max(1, rect.width - 80)),
      );
      this.zoomAt(factor, ratio);
    };

    this._onKeyDown = (e) => {
      if (this.series.bars.length <= 1) return;
      const fast = e.shiftKey ? 0.35 : 0.12;
      if (e.key === "ArrowLeft") {
        e.preventDefault();
        this.panByRatio(-fast);
      } else if (e.key === "ArrowRight") {
        e.preventDefault();
        this.panByRatio(fast);
      } else if (e.key === "+" || e.key === "=") {
        e.preventDefault();
        this.zoomAt(0.84, 0.5);
      } else if (e.key === "-" || e.key === "_") {
        e.preventDefault();
        this.zoomAt(1.18, 0.5);
      } else if (e.key === "0") {
        e.preventDefault();
        this.resetView();
      } else if (e.key === "Home") {
        e.preventDefault();
        const span = Math.max(1, this.viewEnd - this.viewStart);
        this.viewStart = 0;
        this.viewEnd = Math.min(this.series.bars.length, span);
        this.scheduleDraw();
      } else if (e.key === "End") {
        e.preventDefault();
        const total = this.series.bars.length;
        const span = Math.max(1, this.viewEnd - this.viewStart);
        this.viewEnd = total;
        this.viewStart = Math.max(0, total - span);
        this.scheduleDraw();
      }
    };

    this._onMouseDown = (e) => {
      if (e.button !== 0) return;
      this.canvas.focus({ preventScroll: true });
      this.isDragging = true;
      this.dragStartX = e.clientX;
      this.dragStartViewStart = this.viewStart;
      this.canvas.style.cursor = "grabbing";
    };

    this._onMouseMove = (e) => {
      const rect = this.canvas.getBoundingClientRect();
      const x = e.clientX - rect.left;
      const y = e.clientY - rect.top;
      const total = this.series.bars.length;
      if (total === 0) return;

      const plotLeft = 8;
      const plotWidth = Math.max(1, rect.width - 80);
      const span = Math.max(1, this.viewEnd - this.viewStart);

      if (this.isDragging) {
        const dx = e.clientX - this.dragStartX;
        const barW = plotWidth / span;
        const shift = Math.round(-dx / Math.max(1, barW));
        const nextStart = Math.max(
          0,
          Math.min(total - span, this.dragStartViewStart + shift),
        );
        if (nextStart !== this.viewStart) {
          this.viewStart = nextStart;
          this.viewEnd = nextStart + span;
          this.scheduleDraw();
        }
        return;
      }

      const relIdx = Math.floor(((x - plotLeft) / plotWidth) * span);
      const idx = this.viewStart + relIdx;
      if (
        idx >= this.viewStart &&
        idx < this.viewEnd &&
        x >= plotLeft &&
        x <= plotLeft + plotWidth
      ) {
        this.hoverIndex = idx;
        this.hoverY = y;
      } else {
        this.hoverIndex = -1;
        this.hoverY = -1;
      }
      this.scheduleDraw();
    };

    this._onMouseUp = () => {
      if (this.isDragging) {
        this.isDragging = false;
        this.canvas.style.cursor = "crosshair";
      }
    };

    this._onMouseLeave = () => {
      this.isDragging = false;
      this.hoverIndex = -1;
      this.hoverY = -1;
      this.canvas.style.cursor = "crosshair";
      this.scheduleDraw();
    };

    this._onDblClick = () => {
      this.resetView();
    };

    this.canvas.style.cursor = "crosshair";
    this.canvas.addEventListener("wheel", this._onWheel, { passive: false });
    this.canvas.addEventListener("keydown", this._onKeyDown);
    this.canvas.addEventListener("mousedown", this._onMouseDown);
    window.addEventListener("mousemove", this._onMouseMove);
    window.addEventListener("mouseup", this._onMouseUp);
    this.canvas.addEventListener("mouseleave", this._onMouseLeave);
    this.canvas.addEventListener("dblclick", this._onDblClick);
  }

  setSeries(series, { resetWindow = true } = {}) {
    this.series = series || {
      coordinate: "FORWARD_ADJUSTED",
      period: "DAILY",
      bars: [],
    };
    const total = this.series.bars.length;
    if (resetWindow || this.viewEnd > total || this.viewEnd <= this.viewStart) {
      this.viewEnd = total;
      this.viewStart = Math.max(0, total - Math.min(total, 80));
    }
    this.hoverIndex = -1;
    this.scheduleDraw();
  }

  setOverlays(overlays) {
    this.overlays = overlays || { zones: [], lines: [], events: [] };
    this.scheduleDraw();
  }

  setOptions(patch) {
    this.options = { ...this.options, ...patch };
    this.scheduleDraw();
  }

  setVisibleCount(count) {
    const total = this.series.bars.length;
    if (total === 0) return;
    const n =
      count === "ALL"
        ? total
        : Math.min(total, Math.max(12, Number(count) || 80));
    this.viewEnd = total;
    this.viewStart = Math.max(0, total - n);
    this.scheduleDraw();
  }

  resetView() {
    this.setVisibleCount(80);
  }

  scheduleDraw() {
    if (this.destroyed || this.rafId) return;
    this.rafId = requestAnimationFrame(() => {
      this.rafId = 0;
      if (!this.destroyed) this.draw();
    });
  }

  _updateHud(bar, colors) {
    const bars = this.series.bars;
    const active = bar || bars[bars.length - 1] || null;
    if (!active) {
      this.hud.textContent = this.series.loading
        ? this.series.loadingText || "正在加载行情数据…"
        : "暂无可绘制行情数据";
      return;
    }
    const fmtPrice =
      this.series.coordinate === "RAW_UNADJUSTED"
        ? formatRawPrice
        : formatQfqPrice;
    const coordTag = coordinateLabel(this.series.coordinate);
    const closedTag = active.periodClosed === false ? " · 未闭合周期" : "";

    if (!active.hasBar) {
      this.hud.textContent = `${active.time}｜${coordTag}｜该交易日无有效行情（${active.status}）`;
      return;
    }

    const parts = [
      `${active.time}${closedTag}`,
      `[${coordTag}]`,
      `开 ${fmtPrice(active.open)}`,
      `高 ${fmtPrice(active.high)}`,
      `低 ${fmtPrice(active.low)}`,
      `收 ${fmtPrice(active.close)}`,
    ];
    if (active.pctChange !== null && active.pctChange !== undefined) {
      parts.push(
        `涨跌 ${formatPercent(active.pctChange, { alreadyPercent: Math.abs(active.pctChange) > 0.5 })}`,
      );
    }
    if (this.options.volumeMode === "amount") {
      parts.push(`额 ${formatAmountCny(active.amount)}`);
    } else {
      parts.push(`量 ${formatVolumeShares(active.volume)}`);
    }
    if (this.series.coordinate === "FORWARD_ADJUSTED") {
      if (this.options.showMA.ma5 && active.ma5 !== null)
        parts.push(`MA5 ${fmtPrice(active.ma5)}`);
      if (this.options.showMA.ma10 && active.ma10 !== null)
        parts.push(`MA10 ${fmtPrice(active.ma10)}`);
      if (this.options.showMA.ma20 && active.ma20 !== null)
        parts.push(`MA20 ${fmtPrice(active.ma20)}`);
      if (this.options.showMA.ma60 && active.ma60 !== null)
        parts.push(`MA60 ${fmtPrice(active.ma60)}`);
    }
    this.hud.textContent = parts.join("  ");
    this.hud.style.color = colors.text;
  }

  _updateFooter() {
    if (!this.rangeLabel) return;
    const bars = this.series.bars;
    const total = bars.length;
    if (total === 0) {
      this.rangeLabel.textContent = "";
      this.btnPanLeft.disabled = true;
      this.btnPanRight.disabled = true;
      this.btnZoomIn.disabled = true;
      this.btnZoomOut.disabled = true;
      this.btnReset.disabled = true;
      return;
    }
    const span = Math.max(1, this.viewEnd - this.viewStart);
    const first = bars[this.viewStart]?.time || "";
    const last = bars[Math.max(this.viewStart, this.viewEnd - 1)]?.time || "";
    this.rangeLabel.textContent = `${first} ~ ${last} (${span}/${total})`;
    this.btnPanLeft.disabled = this.viewStart <= 0;
    this.btnPanRight.disabled = this.viewEnd >= total;
    this.btnZoomIn.disabled = span <= Math.min(total, 12);
    this.btnZoomOut.disabled = span >= total;
    this.btnReset.disabled = false;
  }

  draw() {
    const rect = this.stage.getBoundingClientRect();
    const width = Math.floor(rect.width);
    const height = Math.floor(rect.height);
    if (width < 40 || height < 40) return;

    const dpr = window.devicePixelRatio || 1;
    if (
      this.canvas.width !== Math.floor(width * dpr) ||
      this.canvas.height !== Math.floor(height * dpr)
    ) {
      this.canvas.width = Math.floor(width * dpr);
      this.canvas.height = Math.floor(height * dpr);
    }

    const ctx = this.ctx;
    const colors = readCssVars(this.container);
    ctx.save();
    ctx.scale(dpr, dpr);
    ctx.fillStyle = colors.bg;
    ctx.fillRect(0, 0, width, height);

    const bars = this.series.bars;
    const visible = bars.slice(this.viewStart, this.viewEnd);
    const activeBar =
      this.hoverIndex >= this.viewStart && this.hoverIndex < this.viewEnd
        ? bars[this.hoverIndex]
        : bars[bars.length - 1];
    this._updateHud(activeBar, colors);
    this._updateFooter();

    if (visible.length === 0) {
      ctx.fillStyle = colors.muted;
      ctx.font = "13px Segoe UI, Microsoft YaHei, sans-serif";
      ctx.textAlign = "center";
      ctx.fillText("当前日期范围无有效 K 线数据", width / 2, height / 2);
      ctx.restore();
      return;
    }

    const padTop = 26;
    const padLeft = 8;
    const padRight = 72;
    const padBottom = 22;
    const gapH = 12;
    const plotW = Math.max(10, width - padLeft - padRight);
    const totalPlotH = Math.max(60, height - padTop - padBottom - gapH);
    const priceH = Math.floor(totalPlotH * 0.74);
    const volTop = padTop + priceH + gapH;
    const volH = Math.max(24, totalPlotH - priceH);

    // 计算价格范围（仅取可见有效 bar 与可见均线）
    let minP = Infinity;
    let maxP = -Infinity;
    let maxVol = 0;

    for (const b of visible) {
      if (b.hasBar) {
        if (b.low < minP) minP = b.low;
        if (b.high > maxP) maxP = b.high;
      }
      if (this.series.coordinate === "FORWARD_ADJUSTED") {
        for (const k of ["ma5", "ma10", "ma20", "ma60"]) {
          if (this.options.showMA[k] && b[k] !== null) {
            if (b[k] < minP) minP = b[k];
            if (b[k] > maxP) maxP = b[k];
          }
        }
      }
      const vVal = this.options.volumeMode === "amount" ? b.amount : b.volume;
      if (vVal !== null && vVal > maxVol) maxVol = vVal;
    }

    if (!Number.isFinite(minP) || !Number.isFinite(maxP)) {
      ctx.fillStyle = colors.muted;
      ctx.font = "13px Segoe UI, Microsoft YaHei, sans-serif";
      ctx.textAlign = "center";
      ctx.fillText("所选区间全部为缺 Bar 交易日", width / 2, height / 2);
      ctx.restore();
      return;
    }

    const pPad = Math.max((maxP - minP) * 0.08, maxP * 0.005, 0.01);
    minP -= pPad;
    maxP += pPad;

    const priceToY = (p) =>
      padTop + ((maxP - p) / Math.max(1e-9, maxP - minP)) * priceH;
    const idxToX = (localIdx) =>
      padLeft + ((localIdx + 0.5) / visible.length) * plotW;

    // 绘制网格与右价格轴
    ctx.strokeStyle = colors.grid;
    ctx.lineWidth = 1;
    ctx.font = "11px Consolas, monospace";
    ctx.fillStyle = colors.axis;
    ctx.textAlign = "left";

    const priceTicks = 4;
    for (let i = 0; i <= priceTicks; i += 1) {
      const y = Math.round(padTop + (priceH * i) / priceTicks) + 0.5;
      const val = maxP - ((maxP - minP) * i) / priceTicks;
      ctx.beginPath();
      ctx.moveTo(padLeft, y);
      ctx.lineTo(padLeft + plotW, y);
      ctx.stroke();
      ctx.fillText(val.toFixed(2), padLeft + plotW + 6, y + 3);
    }

    // 分隔线（主图与副图）
    ctx.strokeStyle = colors.border;
    ctx.beginPath();
    ctx.moveTo(padLeft, Math.round(volTop - gapH / 2) + 0.5);
    ctx.lineTo(padLeft + plotW, Math.round(volTop - gapH / 2) + 0.5);
    ctx.stroke();

    // 1. 绘制 D1 结构支撑/压力区间与锚点线（仅 QFQ 且开启图层）
    if (
      this.options.showOverlays &&
      this.series.coordinate === "FORWARD_ADJUSTED"
    ) {
      for (const z of this.overlays.zones || []) {
        if (z.upper < minP || z.lower > maxP) continue;
        const y1 = Math.max(padTop, priceToY(z.upper));
        const y2 = Math.min(padTop + priceH, priceToY(z.lower));
        ctx.fillStyle =
          z.kind === "support" ? colors.support : colors.resistance;
        ctx.fillRect(padLeft, y1, plotW, Math.max(2, y2 - y1));
        ctx.strokeStyle =
          z.kind === "support" ? colors.supportLine : colors.resistanceLine;
        ctx.setLineDash([3, 3]);
        ctx.beginPath();
        ctx.moveTo(padLeft, y1);
        ctx.lineTo(padLeft + plotW, y1);
        ctx.moveTo(padLeft, y2);
        ctx.lineTo(padLeft + plotW, y2);
        ctx.stroke();
        ctx.setLineDash([]);
      }
      for (const l of this.overlays.lines || []) {
        if (l.price < minP || l.price > maxP) continue;
        const y = Math.round(priceToY(l.price)) + 0.5;
        ctx.strokeStyle =
          l.kind === "support"
            ? colors.supportLine
            : l.kind === "resistance"
              ? colors.resistanceLine
              : colors.freezeLine;
        ctx.setLineDash(l.dashed ? [4, 4] : [6, 2]);
        ctx.beginPath();
        ctx.moveTo(padLeft, y);
        ctx.lineTo(padLeft + plotW, y);
        ctx.stroke();
        ctx.setLineDash([]);
      }
    }

    // 2. 绘制 K 线与成交量柱
    const step = plotW / visible.length;
    const candleW = Math.max(2, Math.min(14, Math.floor(step * 0.68)));

    visible.forEach((b, i) => {
      const cx = Math.round(idxToX(i)) + 0.5;
      if (!b.hasBar) {
        // 缺 Bar 标记：浅灰垂直虚线提示，不画假蜡烛
        ctx.strokeStyle = colors.grid;
        ctx.setLineDash([2, 3]);
        ctx.beginPath();
        ctx.moveTo(cx, padTop);
        ctx.lineTo(cx, padTop + priceH);
        ctx.stroke();
        ctx.setLineDash([]);
        return;
      }

      const isUp = b.close >= b.open;
      const tone = isUp ? colors.up : colors.down;
      const yHigh = priceToY(b.high);
      const yLow = priceToY(b.low);
      const yOpen = priceToY(b.open);
      const yClose = priceToY(b.close);

      // 上下影线
      ctx.strokeStyle = tone;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(cx, yHigh);
      ctx.lineTo(cx, yLow);
      ctx.stroke();

      // 实体（未闭合周/月K使用虚线描边提示）
      const bodyTop = Math.min(yOpen, yClose);
      const bodyH = Math.max(1.5, Math.abs(yClose - yOpen));
      const bx = Math.round(cx - candleW / 2);

      if (b.periodClosed === false) {
        ctx.strokeStyle = tone;
        ctx.setLineDash([2, 2]);
        ctx.strokeRect(bx, bodyTop, candleW, bodyH);
        ctx.setLineDash([]);
      } else {
        ctx.fillStyle = tone;
        ctx.fillRect(bx, bodyTop, candleW, bodyH);
      }

      // 副图量/额柱
      const vVal = this.options.volumeMode === "amount" ? b.amount : b.volume;
      if (vVal !== null && maxVol > 0) {
        const vh = Math.max(1, (vVal / maxVol) * (volH - 4));
        ctx.fillStyle = tone;
        ctx.globalAlpha = 0.72;
        ctx.fillRect(bx, volTop + volH - vh, candleW, vh);
        ctx.globalAlpha = 1;
      }
    });

    // 3. 绘制已存均线（仅 QFQ 坐标）
    if (this.series.coordinate === "FORWARD_ADJUSTED") {
      const maDefs = [
        ["ma5", colors.ma5],
        ["ma10", colors.ma10],
        ["ma20", colors.ma20],
        ["ma60", colors.ma60],
      ];
      for (const [key, stroke] of maDefs) {
        if (!this.options.showMA[key]) continue;
        ctx.strokeStyle = stroke;
        ctx.lineWidth = 1.25;
        ctx.beginPath();
        let started = false;
        visible.forEach((b, i) => {
          if (b[key] === null || b[key] === undefined) {
            started = false;
            return;
          }
          const x = idxToX(i);
          const y = priceToY(b[key]);
          if (!started) {
            ctx.moveTo(x, y);
            started = true;
          } else {
            ctx.lineTo(x, y);
          }
        });
        ctx.stroke();
      }
    }

    // 4. 绘制底部日期刻度
    ctx.fillStyle = colors.axis;
    ctx.font = "11px Consolas, monospace";
    ctx.textAlign = "center";
    const dateStep = Math.max(1, Math.ceil(visible.length / 7));
    for (let i = 0; i < visible.length; i += dateStep) {
      const x = idxToX(i);
      const label = visible[i].time.slice(5); // MM-DD
      ctx.fillText(label, x, height - 6);
    }

    // 副图右轴最大值与零基线标签（消除成交量右侧空白并防长单位裁切）
    ctx.textAlign = "left";
    ctx.fillStyle = colors.muted;
    if (maxVol > 0) {
      const vText =
        this.options.volumeMode === "amount"
          ? formatAmountCny(maxVol)
          : formatVolumeShares(maxVol);
      ctx.fillText(vText, padLeft + plotW + 6, volTop + 10);
      ctx.fillText("0", padLeft + plotW + 6, volTop + volH - 1);
    }

    // 5. 同轴十字光标
    if (this.hoverIndex >= this.viewStart && this.hoverIndex < this.viewEnd) {
      const localIdx = this.hoverIndex - this.viewStart;
      const hx = Math.round(idxToX(localIdx)) + 0.5;
      ctx.strokeStyle = colors.crosshair;
      ctx.lineWidth = 1;
      ctx.setLineDash([3, 3]);
      ctx.beginPath();
      ctx.moveTo(hx, padTop);
      ctx.lineTo(hx, volTop + volH);
      if (this.hoverY >= padTop && this.hoverY <= padTop + priceH) {
        const hy = Math.round(this.hoverY) + 0.5;
        ctx.moveTo(padLeft, hy);
        ctx.lineTo(padLeft + plotW, hy);
      }
      ctx.stroke();
      ctx.setLineDash([]);
    }

    ctx.restore();
  }

  destroy() {
    this.destroyed = true;
    if (this.rafId) cancelAnimationFrame(this.rafId);
    if (this.resizeObserver) this.resizeObserver.disconnect();
    this.canvas.removeEventListener("wheel", this._onWheel);
    this.canvas.removeEventListener("keydown", this._onKeyDown);
    this.canvas.removeEventListener("mousedown", this._onMouseDown);
    window.removeEventListener("mousemove", this._onMouseMove);
    window.removeEventListener("mouseup", this._onMouseUp);
    this.canvas.removeEventListener("mouseleave", this._onMouseLeave);
    this.canvas.removeEventListener("dblclick", this._onDblClick);
    this.container.innerHTML = "";
  }
}
