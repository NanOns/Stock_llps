/**
 * 通用金融序列折线/柱状图组件：
 * - 用于市场指数走势、宽度/参与/压力分面、板块 RS5/RS20 曲线与 DQ5 柱图
 * - 缺口断线不连假趋势，支持悬停 tooltip 与点击日期跳转回调
 */

export class SeriesChart {
  constructor(container, options = {}) {
    this.container = container;
    this.options = {
      type: "line", // line | bar
      yMin: null,
      yMax: null,
      unit: "",
      onSelectDate: null,
      ...options,
    };
    this.labels = [];
    this.seriesList = []; // [{ name, color, values: (number|null)[], type? }]
    this.hoverIdx = -1;
    this.rafId = 0;
    this.destroyed = false;

    this.container.innerHTML = "";
    this.container.style.position = "relative";

    this.canvas = document.createElement("canvas");
    this.canvas.style.width = "100%";
    this.canvas.style.height = "100%";
    this.canvas.style.display = "block";
    this.container.appendChild(this.canvas);
    this.ctx = this.canvas.getContext("2d");

    this.tip = document.createElement("div");
    this.tip.className = "series-chart-tip";
    this.tip.style.display = "none";
    this.container.appendChild(this.tip);

    this.ro = new ResizeObserver(() => this.scheduleDraw());
    this.ro.observe(this.container);

    this._onMove = (e) => {
      if (this.labels.length === 0) return;
      const rect = this.canvas.getBoundingClientRect();
      const x = e.clientX - rect.left;
      const padL = 8;
      const plotW = Math.max(1, rect.width - 54);
      const idx = Math.round(
        ((x - padL) / plotW) * Math.max(0, this.labels.length - 1),
      );
      if (idx >= 0 && idx < this.labels.length) {
        this.hoverIdx = idx;
        this.scheduleDraw();
      }
    };

    this._onLeave = () => {
      this.hoverIdx = -1;
      this.tip.style.display = "none";
      this.scheduleDraw();
    };

    this._onClick = () => {
      if (
        this.hoverIdx >= 0 &&
        this.hoverIdx < this.labels.length &&
        typeof this.options.onSelectDate === "function"
      ) {
        this.options.onSelectDate(this.labels[this.hoverIdx]);
      }
    };

    this.canvas.addEventListener("mousemove", this._onMove);
    this.canvas.addEventListener("mouseleave", this._onLeave);
    this.canvas.addEventListener("click", this._onClick);
  }

  setData({ labels = [], series = [] } = {}) {
    this.labels = labels;
    this.seriesList = series;
    this.hoverIdx = -1;
    this.scheduleDraw();
  }

  scheduleDraw() {
    if (this.destroyed || this.rafId) return;
    this.rafId = requestAnimationFrame(() => {
      this.rafId = 0;
      if (!this.destroyed) this.draw();
    });
  }

  draw() {
    const rect = this.container.getBoundingClientRect();
    const width = Math.floor(rect.width);
    const height = Math.floor(rect.height);
    if (width < 40 || height < 30) return;

    const dpr = window.devicePixelRatio || 1;
    if (
      this.canvas.width !== Math.floor(width * dpr) ||
      this.canvas.height !== Math.floor(height * dpr)
    ) {
      this.canvas.width = Math.floor(width * dpr);
      this.canvas.height = Math.floor(height * dpr);
    }

    const st = getComputedStyle(this.container);
    const bg = st.getPropertyValue("--surface").trim() || "#ffffff";
    const grid = st.getPropertyValue("--chart-grid").trim() || "#e7edf4";
    const axis = st.getPropertyValue("--chart-axis").trim() || "#526377";
    const muted = st.getPropertyValue("--muted").trim() || "#64748b";
    const accent = st.getPropertyValue("--accent").trim() || "#275a91";

    const ctx = this.ctx;
    ctx.save();
    ctx.scale(dpr, dpr);
    ctx.fillStyle = bg;
    ctx.fillRect(0, 0, width, height);

    const n = this.labels.length;
    if (n === 0 || this.seriesList.length === 0) {
      ctx.fillStyle = muted;
      ctx.font = "12px Segoe UI, Microsoft YaHei, sans-serif";
      ctx.textAlign = "center";
      ctx.fillText("暂无可绘制序列", width / 2, height / 2);
      ctx.restore();
      return;
    }

    let minV = this.options.yMin !== null ? this.options.yMin : Infinity;
    let maxV = this.options.yMax !== null ? this.options.yMax : -Infinity;
    for (const s of this.seriesList) {
      for (const v of s.values || []) {
        if (typeof v === "number" && Number.isFinite(v)) {
          if (this.options.yMin === null && v < minV) minV = v;
          if (this.options.yMax === null && v > maxV) maxV = v;
        }
      }
    }
    if (!Number.isFinite(minV) || !Number.isFinite(maxV)) {
      ctx.fillStyle = muted;
      ctx.font = "12px Segoe UI, Microsoft YaHei, sans-serif";
      ctx.textAlign = "center";
      ctx.fillText("序列值全部为未知/空缺", width / 2, height / 2);
      ctx.restore();
      return;
    }
    if (minV === maxV) {
      minV -= 1;
      maxV += 1;
    }

    const padL = 24;
    const padR = 46;
    const padT = 10;
    const padB = 20;
    const plotW = Math.max(10, width - padL - padR);
    const plotH = Math.max(20, height - padT - padB);

    const xAt = (i) =>
      n === 1 ? padL + plotW / 2 : padL + (i / (n - 1)) * plotW;
    const yAt = (v) => padT + ((maxV - v) / (maxV - minV)) * plotH;

    // 水平网格
    ctx.strokeStyle = grid;
    ctx.fillStyle = axis;
    ctx.font = "10px Consolas, monospace";
    ctx.textAlign = "left";
    for (let i = 0; i <= 2; i += 1) {
      const y = Math.round(padT + (plotH * i) / 2) + 0.5;
      const val = maxV - ((maxV - minV) * i) / 2;
      ctx.beginPath();
      ctx.moveTo(padL, y);
      ctx.lineTo(padL + plotW, y);
      ctx.stroke();
      ctx.fillText(
        `${val.toFixed(1)}${this.options.unit}`,
        padL + plotW + 4,
        y + 3,
      );
    }

    // 绘制各序列
    for (const s of this.seriesList) {
      const color = s.color || accent;
      const kind = s.type || this.options.type;
      if (kind === "bar") {
        const barW = Math.max(4, Math.min(20, (plotW / Math.max(1, n)) * 0.5));
        const zeroY = yAt(Math.max(minV, Math.min(maxV, 0)));
        ctx.fillStyle = color;
        (s.values || []).forEach((v, i) => {
          if (typeof v !== "number" || !Number.isFinite(v)) return;
          const x = xAt(i) - barW / 2;
          const y = yAt(v);
          ctx.fillRect(
            x,
            Math.min(y, zeroY),
            barW,
            Math.max(1.5, Math.abs(zeroY - y)),
          );
        });
      } else {
        ctx.strokeStyle = color;
        ctx.lineWidth = 1.6;
        ctx.beginPath();
        let started = false;
        (s.values || []).forEach((v, i) => {
          if (typeof v !== "number" || !Number.isFinite(v)) {
            started = false;
            return;
          }
          const x = xAt(i);
          const y = yAt(v);
          if (!started) {
            ctx.moveTo(x, y);
            started = true;
          } else {
            ctx.lineTo(x, y);
          }
        });
        ctx.stroke();
        // 点标记
        ctx.fillStyle = color;
        (s.values || []).forEach((v, i) => {
          if (typeof v !== "number" || !Number.isFinite(v)) return;
          ctx.beginPath();
          ctx.arc(xAt(i), yAt(v), 2.3, 0, Math.PI * 2);
          ctx.fill();
        });
      }
    }

    // 底部日期标签
    ctx.fillStyle = axis;
    ctx.textAlign = "center";
    const step = Math.max(1, Math.ceil(n / 5));
    for (let i = 0; i < n; i += step) {
      ctx.fillText(String(this.labels[i]).slice(5), xAt(i), height - 5);
    }

    // 悬停线与提示
    if (this.hoverIdx >= 0 && this.hoverIdx < n) {
      const hx = Math.round(xAt(this.hoverIdx)) + 0.5;
      ctx.strokeStyle = muted;
      ctx.setLineDash([3, 3]);
      ctx.beginPath();
      ctx.moveTo(hx, padT);
      ctx.lineTo(hx, padT + plotH);
      ctx.stroke();
      ctx.setLineDash([]);

      const parts = [this.labels[this.hoverIdx]];
      for (const s of this.seriesList) {
        const v = s.values?.[this.hoverIdx];
        parts.push(
          `${s.name}: ${typeof v === "number" && Number.isFinite(v) ? v.toFixed(2) + this.options.unit : "—"}`,
        );
      }
      this.tip.textContent = parts.join(" · ");
      this.tip.style.display = "block";
    } else {
      this.tip.style.display = "none";
    }

    ctx.restore();
  }

  destroy() {
    this.destroyed = true;
    if (this.rafId) cancelAnimationFrame(this.rafId);
    if (this.ro) this.ro.disconnect();
    this.canvas.removeEventListener("mousemove", this._onMove);
    this.canvas.removeEventListener("mouseleave", this._onLeave);
    this.canvas.removeEventListener("click", this._onClick);
    this.container.innerHTML = "";
  }
}
