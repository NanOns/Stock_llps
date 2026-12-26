<script setup>
import {
  NAlert,
  NCard,
  NDataTable,
  NEmpty,
  NRadioButton,
  NRadioGroup,
  NSpace,
  NTag,
} from "naive-ui";
import { computed, h, onBeforeUnmount, ref, watch } from "vue";
import { useRoute, useRouter } from "vue-router";
import { apiGet } from "../api/client.js";
import EChartPanel from "../components/EChartPanel.vue";
import { useTerminalStore } from "../stores/terminal.js";
import { colorClass, fmtNum as _fmtNum, fmtPct as _fmtPct } from "../utils/format.js";

const fmtNum = (v, digits = 1) => _fmtNum(v, digits);
const fmtPct = (v, signed = false) => _fmtPct(v, 1, signed);

const store = useTerminalStore();
const route = useRoute();
const router = useRouter();

const level = ref("L2");
const chartMode = ref("RRG");
const quadrantFilter = ref("ALL");
const trailDays = ref(10);
const loading = ref(false);
const errorMsg = ref("");
const sectors = ref([]);
const selectedSector = ref(null);
const members = ref([]);
const rrgTrail = ref([]);
const detailLoading = ref(false);
const detailError = ref("");

let boardCtrl = null;
let detailCtrl = null;

const QUAD_COLORS = {
  LEADING: "#34d399",
  IMPROVING: "#38bdf8",
  WEAKENING: "#fbbf24",
  LAGGING: "#fb7185",
  UNKNOWN: "#94a3b8",
};

const QUAD_LABELS = {
  ALL: "全部",
  LEADING: "领涨 LEADING",
  IMPROVING: "改善 IMPROVING",
  WEAKENING: "转弱 WEAKENING",
  LAGGING: "滞后 LAGGING",
  UNKNOWN: "预热/未知",
};

function quadTagType(q) {
  if (q === "LEADING") return "success";
  if (q === "IMPROVING") return "info";
  if (q === "WEAKENING") return "warning";
  if (q === "LAGGING") return "error";
  return "default";
}

const quadCounts = computed(() => {
  const counts = {
    ALL: sectors.value.length,
    LEADING: 0,
    IMPROVING: 0,
    WEAKENING: 0,
    LAGGING: 0,
    UNKNOWN: 0,
  };
  for (const s of sectors.value) {
    const q = s.rrg_quadrant;
    if (q && q in counts) counts[q] += 1;
    else counts.UNKNOWN += 1;
  }
  return counts;
});

const filteredSectors = computed(() => {
  if (level.value === "L3" || quadrantFilter.value === "ALL") {
    return sectors.value;
  }
  if (quadrantFilter.value === "UNKNOWN") {
    return sectors.value.filter(
      (s) => !s.rrg_quadrant || s.rrg_quadrant === "UNKNOWN",
    );
  }
  return sectors.value.filter((s) => s.rrg_quadrant === quadrantFilter.value);
});

const rrgReadySectors = computed(() =>
  filteredSectors.value.filter(
    (s) =>
      s.rs_ratio !== null &&
      s.rs_ratio !== undefined &&
      Number.isFinite(Number(s.rs_ratio)) &&
      s.rs_momentum !== null &&
      s.rs_momentum !== undefined &&
      Number.isFinite(Number(s.rs_momentum)),
  ),
);

const hasTrueRrgCoords = computed(
  () => level.value !== "L3" && rrgReadySectors.value.length > 0,
);

const effectiveChartMode = computed(() =>
  level.value === "L3" ? "BAR" : chartMode.value,
);

// 全新交互式 RRG 四象限散点与历史尾迹轨迹图（未满 74 日预热窗时诚实降级为 RS20% × MA20宽度 相对强度四象限分布）
const rrgChartOption = computed(() => {
  const useTrueRrg = hasTrueRrgCoords.value;
  const selCode = selectedSector.value?.sector_code || null;

  if (useTrueRrg) {
    const pts = rrgReadySectors.value;
    let maxDevX = 6;
    let maxDevY = 6;
    for (const s of pts) {
      maxDevX = Math.max(maxDevX, Math.abs(Number(s.rs_ratio) - 100));
      maxDevY = Math.max(maxDevY, Math.abs(Number(s.rs_momentum) - 100));
    }
    const validTrail = rrgTrail.value.filter(
      (t) =>
        t.rs_ratio !== null &&
        t.rs_ratio !== undefined &&
        t.rs_momentum !== null &&
        t.rs_momentum !== undefined,
    );
    for (const t of validTrail) {
      maxDevX = Math.max(maxDevX, Math.abs(Number(t.rs_ratio) - 100));
      maxDevY = Math.max(maxDevY, Math.abs(Number(t.rs_momentum) - 100));
    }
    const padX = Math.ceil(maxDevX * 1.18);
    const padY = Math.ceil(maxDevY * 1.18);
    const minX = 100 - padX;
    const maxX = 100 + padX;
    const minY = 100 - padY;
    const maxY = 100 + padY;

    const scatterData = pts.map((s) => {
      const score = Number(s.sector_strength_score ?? s.sector_price_strength ?? 50);
      const isSel = selCode === s.sector_code;
      return {
        name: s.sector_name,
        sectorCode: s.sector_code,
        value: [
          Number(Number(s.rs_ratio).toFixed(2)),
          Number(Number(s.rs_momentum).toFixed(2)),
          Number(score.toFixed(1)),
        ],
        quadrant: s.rrg_quadrant || "UNKNOWN",
        streak: s.rrg_quadrant_streak,
        priceStrength: s.sector_price_strength,
        strengthScore: s.sector_strength_score,
        symbolSize: isSel ? 18 : Math.max(8, Math.min(16, 7 + score / 12)),
        itemStyle: {
          color: QUAD_COLORS[s.rrg_quadrant] || QUAD_COLORS.UNKNOWN,
          borderColor: isSel ? "#ffffff" : "rgba(15,23,42,0.45)",
          borderWidth: isSel ? 2.5 : 1,
          shadowBlur: isSel ? 12 : 0,
          shadowColor: isSel ? "rgba(251,191,36,0.75)" : "transparent",
        },
        label: {
          show: isSel || score >= 75,
          formatter: "{b}",
          position: "top",
          fontSize: 10.5,
        },
      };
    });

    const series = [
      {
        name: "申万行业 RRG",
        type: "scatter",
        z: 5,
        data: scatterData,
        markLine: {
          silent: true,
          symbol: "none",
          lineStyle: { type: "dashed", color: "rgba(148,163,184,0.45)", width: 1.2 },
          data: [{ xAxis: 100 }, { yAxis: 100 }],
        },
        markArea: {
          silent: true,
          label: { fontSize: 11, fontWeight: 600, opacity: 0.55 },
          data: [
            [
              { name: "领涨 LEADING", xAxis: 100, yAxis: 100, itemStyle: { color: "rgba(52,211,153,0.07)" } },
              { xAxis: maxX, yAxis: maxY },
            ],
            [
              { name: "改善 IMPROVING", xAxis: minX, yAxis: 100, itemStyle: { color: "rgba(56,189,248,0.07)" } },
              { xAxis: 100, yAxis: maxY },
            ],
            [
              { name: "转弱 WEAKENING", xAxis: 100, yAxis: minY, itemStyle: { color: "rgba(251,191,36,0.07)" } },
              { xAxis: maxX, yAxis: 100 },
            ],
            [
              { name: "滞后 LAGGING", xAxis: minX, yAxis: minY, itemStyle: { color: "rgba(251,113,133,0.07)" } },
              { xAxis: 100, yAxis: 100 },
            ],
          ],
        },
      },
    ];

    if (selectedSector.value && validTrail.length >= 2) {
      series.push({
        name: `${selectedSector.value.sector_name} 近${validTrail.length}日尾迹`,
        type: "line",
        z: 8,
        smooth: 0.2,
        symbol: "circle",
        symbolSize: (_v, params) => (params.dataIndex === validTrail.length - 1 ? 11 : 6),
        lineStyle: { color: "#fbbf24", width: 2.2 },
        itemStyle: { color: "#fbbf24" },
        data: validTrail.map((t) => ({
          value: [
            Number(Number(t.rs_ratio).toFixed(2)),
            Number(Number(t.rs_momentum).toFixed(2)),
          ],
          tradeDate: t.trade_date,
          quadrant: t.rrg_quadrant,
          sectorCode: selectedSector.value.sector_code,
        })),
      });
    }

    return {
      backgroundColor: "transparent",
      tooltip: {
        trigger: "item",
        formatter: (params) => {
          const d = params.data || {};
          if (d.tradeDate) {
            return `<b>${selectedSector.value?.sector_name}</b> (${d.tradeDate})<br/>RS-Ratio: ${d.value?.[0]}<br/>RS-Mom: ${d.value?.[1]}<br/>象限: ${d.quadrant || "UNKNOWN"}`;
          }
          return `<b>${d.name || ""}</b> (${d.sectorCode || ""})<br/>象限: ${d.quadrant}${d.streak ? ` (${d.streak}日)` : ""}<br/>RS-Ratio: ${d.value?.[0]} · RS-Mom: ${d.value?.[1]}<br/>主线分(全/价): ${fmtNum(d.strengthScore, 1)} / ${fmtNum(d.priceStrength, 1)}`;
        },
      },
      grid: { left: 48, right: 24, top: 24, bottom: 38 },
      xAxis: {
        type: "value",
        name: "RS-Ratio（相对强弱趋势）",
        nameLocation: "middle",
        nameGap: 22,
        min: minX,
        max: maxX,
        splitLine: { lineStyle: { opacity: 0.12 } },
      },
      yAxis: {
        type: "value",
        name: "RS-Momentum（相对动量）",
        min: minY,
        max: maxY,
        splitLine: { lineStyle: { opacity: 0.12 } },
      },
      series,
    };
  }

  // RRG 预热未满 74 观察时：诚实展示 RS20% × MA20宽度 相对强度四象限分布（不空画布、不伪造 RS-Ratio）
  const fallbackPts = filteredSectors.value
    .filter((s) => s.rs20_pct != null && s.ma20_width != null)
    .map((s) => {
      const x = Number(Number(s.rs20_pct).toFixed(1));
      const y = Number((Number(s.ma20_width) * 100).toFixed(1));
      const isSel = selCode === s.sector_code;
      const color =
        x >= 50 && y >= 50
          ? QUAD_COLORS.LEADING
          : x < 50 && y >= 50
            ? QUAD_COLORS.IMPROVING
            : x >= 50 && y < 50
              ? QUAD_COLORS.WEAKENING
              : QUAD_COLORS.LAGGING;
      return {
        name: s.sector_name,
        sectorCode: s.sector_code,
        value: [x, y, Number(s.member_count || 1)],
        priceStrength: s.sector_price_strength,
        strengthScore: s.sector_strength_score,
        symbolSize: isSel ? 17 : Math.max(8, Math.min(15, 7 + Math.sqrt(s.member_count || 4))),
        itemStyle: {
          color,
          borderColor: isSel ? "#ffffff" : "rgba(15,23,42,0.45)",
          borderWidth: isSel ? 2.5 : 1,
        },
        label: {
          show: isSel || x >= 82,
          formatter: "{b}",
          position: "top",
          fontSize: 10.5,
        },
      };
    });

  return {
    backgroundColor: "transparent",
    tooltip: {
      trigger: "item",
      formatter: (params) => {
        const d = params.data || {};
        return `<b>${d.name || ""}</b> (${d.sectorCode || ""})<br/>RS20%: ${d.value?.[0]} · MA20宽度: ${d.value?.[1]}%<br/>成分家数: ${d.value?.[2]}<br/>主线分(全/价): ${fmtNum(d.strengthScore, 1)} / ${fmtNum(d.priceStrength, 1)}`;
      },
    },
    grid: { left: 48, right: 24, top: 24, bottom: 38 },
    xAxis: {
      type: "value",
      name: "RS20%（预热期相对强弱分位）",
      nameLocation: "middle",
      nameGap: 22,
      min: 0,
      max: 100,
      splitLine: { lineStyle: { opacity: 0.12 } },
    },
    yAxis: {
      type: "value",
      name: "MA20 站上宽度(%)",
      min: 0,
      max: 100,
      splitLine: { lineStyle: { opacity: 0.12 } },
    },
    series: [
      {
        name: "相对强度分布（RRG 预热中）",
        type: "scatter",
        data: fallbackPts,
        markLine: {
          silent: true,
          symbol: "none",
          lineStyle: { type: "dashed", color: "rgba(148,163,184,0.45)", width: 1.2 },
          data: [{ xAxis: 50 }, { yAxis: 50 }],
        },
        markArea: {
          silent: true,
          label: { fontSize: 11, fontWeight: 600, opacity: 0.5 },
          data: [
            [
              { name: "强动量+高宽度", xAxis: 50, yAxis: 50, itemStyle: { color: "rgba(52,211,153,0.06)" } },
              { xAxis: 100, yAxis: 100 },
            ],
            [
              { name: "宽修复", xAxis: 0, yAxis: 50, itemStyle: { color: "rgba(56,189,248,0.06)" } },
              { xAxis: 50, yAxis: 100 },
            ],
            [
              { name: "局部领涨", xAxis: 50, yAxis: 0, itemStyle: { color: "rgba(251,191,36,0.06)" } },
              { xAxis: 100, yAxis: 50 },
            ],
            [
              { name: "弱势区间", xAxis: 0, yAxis: 0, itemStyle: { color: "rgba(251,113,133,0.06)" } },
              { xAxis: 50, yAxis: 50 },
            ],
          ],
        },
      },
    ],
  };
});

const barChartOption = computed(() => {
  const ex = store.excludeSt;
  const top = [...filteredSectors.value]
    .filter((s) => s.rs20_pct !== null && s.rs20_pct !== undefined)
    .sort((a, b) => Number(b.rs20_pct || 0) - Number(a.rs20_pct || 0))
    .slice(0, 15);
  return {
    backgroundColor: "transparent",
    tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
    legend: { top: 0, textStyle: { fontSize: 11 } },
    grid: { left: 40, right: 42, top: 32, bottom: 52 },
    xAxis: {
      type: "category",
      data: top.map((s) => s.sector_name),
      axisLabel: { rotate: 28, fontSize: 11 },
    },
    yAxis: [
      { type: "value", name: "RS20%", min: 0, max: 100, splitLine: { lineStyle: { opacity: 0.14 } } },
      { type: "value", name: "共性倍", splitLine: { show: false } },
    ],
    series: [
      {
        name: "RS20%",
        type: "bar",
        barMaxWidth: 20,
        data: top.map((s) => ({
          value: s.rs20_pct != null ? Number(Number(s.rs20_pct).toFixed(1)) : null,
          sectorCode: s.sector_code,
          itemStyle: {
            borderRadius: [4, 4, 0, 0],
            color:
              selectedSector.value?.sector_code === s.sector_code
                ? "#fbbf24"
                : "#6366f1",
          },
        })),
      },
      {
        name: ex ? "涨停共性倍(剔ST)" : "涨停共性倍",
        type: "line",
        yAxisIndex: 1,
        smooth: true,
        symbolSize: 6,
        lineStyle: { color: "#06b6d4", width: 2 },
        itemStyle: { color: "#06b6d4" },
        data: top.map((s) => {
          const val = ex ? s.commonality_lift_ex_st : s.commonality_lift;
          return val != null ? Number(Number(val).toFixed(2)) : null;
        }),
      },
    ],
  };
});

function onChartClick(params) {
  const code = params?.data?.sectorCode;
  if (!code) return;
  const target = sectors.value.find((s) => s.sector_code === code);
  if (target) openSectorDetail(target);
}

const sectorColumns = computed(() => {
  const ex = store.excludeSt;
  const isL3 = level.value === "L3";
  return [
    {
      title: "行业",
      key: "sector_name",
      width: 136,
      fixed: "left",
      render: (row) =>
        h("div", [
          h("div", { style: { fontWeight: 600 } }, row.sector_name),
          h("div", { class: "mono", style: { fontSize: "11px", opacity: 0.65 } }, row.sector_code),
        ]),
    },
    {
      title: "RRG 象限",
      key: "rrg_quadrant",
      width: 112,
      render: (row) =>
        isL3
          ? h("span", { class: "c-muted" }, "—")
          : h(
              NTag,
              { size: "tiny", round: true, type: quadTagType(row.rrg_quadrant) },
              {
                default: () =>
                  row.rrg_quadrant
                    ? `${row.rrg_quadrant}${row.rrg_quadrant_streak ? `(${row.rrg_quadrant_streak}d)` : ""}`
                    : "UNKNOWN",
              },
            ),
    },
    {
      title: "主线分(全/价)",
      key: "strength",
      width: 108,
      align: "right",
      render: (row) =>
        h(
          "span",
          { class: "num" },
          isL3
            ? "—"
            : `${fmtNum(row.sector_strength_score, 1)} / ${fmtNum(row.sector_price_strength, 1)}`,
        ),
    },
    {
      title: "五分母(总/活/停/缺/冲)",
      key: "denom",
      width: 140,
      align: "right",
      render: (row) =>
        h(
          "span",
          { class: "num" },
          `${row.member_count}/${row.active_count}/${row.suspended_count ?? "—"}/${row.missing_count ?? "—"}/${row.conflict_count ?? "—"}`,
        ),
    },
    {
      title: "RS20%",
      key: "rs20_pct",
      width: 72,
      align: "right",
      sorter: (a, b) => Number(a.rs20_pct ?? -1) - Number(b.rs20_pct ?? -1),
      render: (row) => h("span", { class: "num" }, fmtNum(row.rs20_pct, 1)),
    },
    {
      title: "宽度/MA20宽",
      key: "breadth",
      width: 104,
      align: "right",
      render: (row) => h("span", { class: "num" }, `${fmtPct(row.breadth)} / ${fmtPct(row.ma20_width)}`),
    },
    {
      title: "资金占比",
      key: "moneyflow_net_ratio",
      width: 82,
      align: "right",
      render: (row) =>
        h("span", { class: ["num", colorClass(row.moneyflow_net_ratio)] }, fmtPct(row.moneyflow_net_ratio, true)),
    },
    {
      title: ex ? "涨停/倍(剔ST)" : "涨停/倍",
      key: "commonality_lift",
      width: 104,
      align: "right",
      render: (row) => {
        const cnt = ex ? row.limit_up_count_ex_st : row.limit_up_count;
        const lift = ex ? row.commonality_lift_ex_st : row.commonality_lift;
        return h("span", { class: "num" }, `${cnt ?? "—"} / ${fmtNum(lift, 2)}x`);
      },
    },
    {
      title: "演化(续/增/离)",
      key: "evolution",
      width: 108,
      align: "right",
      render: (row) =>
        h(
          "span",
          { class: "num" },
          row.evolution_continued !== null && row.evolution_continued !== undefined
            ? `${row.evolution_continued}/${row.evolution_added}/${row.evolution_left}`
            : "—",
        ),
    },
  ];
});

const memberColumns = [
  {
    title: "成分股",
    key: "ts_code",
    width: 126,
    fixed: "left",
    render: (row) =>
      h("div", [
        h("div", { style: { fontWeight: 600 } }, row.name),
        h("div", { class: "mono", style: { fontSize: "11px", opacity: 0.65 } }, row.ts_code),
      ]),
  },
  {
    title: "状态",
    key: "bar_state",
    width: 90,
    render: (row) =>
      h("div", { style: { display: "flex", gap: "4px" } }, [
        h(
          NTag,
          { size: "tiny", round: true, type: row.bar_state === "ACTUAL" ? "success" : "warning" },
          () => row.bar_state,
        ),
        row.is_st === true
          ? h(NTag, { size: "tiny", round: true, type: "warning" }, () => "ST")
          : row.is_st === null
            ? h(NTag, { size: "tiny", round: true, type: "default" }, () => "ST?")
            : null,
      ]),
  },
  {
    title: "真价收盘",
    key: "raw_close",
    width: 78,
    align: "right",
    render: (row) => h("span", { class: "num" }, fmtNum(row.raw_close, 2)),
  },
  {
    title: "涨跌幅",
    key: "pct_chg",
    width: 80,
    align: "right",
    render: (row) => h("span", { class: ["num", colorClass(row.pct_chg)] }, fmtPct(row.pct_chg, true)),
  },
  {
    title: "RPS20",
    key: "rps20",
    width: 68,
    align: "right",
    render: (row) => h("span", { class: "num" }, fmtNum(row.rps20, 1)),
  },
  {
    title: "综合 / 基础分",
    key: "score",
    width: 102,
    align: "right",
    render: (row) =>
      h("span", { class: "num" }, `${fmtNum(row.composite_score, 1)} / ${fmtNum(row.score_price_base, 1)}`),
  },
  {
    title: "未知灯",
    key: "unknown_risk_count",
    width: 64,
    align: "right",
    render: (row) => h("span", { class: "num" }, row.unknown_risk_count ?? "—"),
  },
];

function sectorRowProps(row) {
  return {
    style: {
      cursor: "pointer",
      background:
        selectedSector.value?.sector_code === row.sector_code
          ? "rgba(99, 102, 241, 0.16)"
          : undefined,
    },
    onClick: () => openSectorDetail(row),
  };
}

function memberRowProps(row) {
  return {
    style: { cursor: "pointer" },
    onClick: () => {
      store.selectedSymbol = row.ts_code;
      router.push({ path: "/stocks", query: { symbol: row.ts_code } });
    },
  };
}

async function fetchBoard() {
  if (!store.initialized || !store.tradeDate) {
    sectors.value = [];
    selectedSector.value = null;
    members.value = [];
    rrgTrail.value = [];
    return;
  }
  if (boardCtrl) boardCtrl.abort();
  const ctrl = new AbortController();
  boardCtrl = ctrl;
  loading.value = true;
  errorMsg.value = "";
  try {
    const res = await apiGet(
      "/api/v2/sectors/board",
      {
        trade_date: store.tradeDate,
        sector_level: level.value,
        exclude_st: store.excludeSt ? "true" : "false",
      },
      { signal: ctrl.signal },
    );
    if (boardCtrl !== ctrl) return;
    store.reconcileSnapshotSeq(res?.snapshot_seq);
    sectors.value = Array.isArray(res?.sectors) ? res.sectors : [];
    const targetCode =
      (typeof route.query.code === "string" && route.query.code.trim()) ||
      selectedSector.value?.sector_code ||
      null;
    if (targetCode) {
      const matched = sectors.value.find((s) => s.sector_code === targetCode);
      if (matched) {
        await openSectorDetail(matched);
      } else {
        detailCtrl?.abort();
        detailCtrl = null;
        selectedSector.value = null;
        members.value = [];
        rrgTrail.value = [];
      }
    }
  } catch (err) {
    if (err?.name === "AbortError") return;
    errorMsg.value = err?.message || "加载行业板块数据失败";
  } finally {
    if (boardCtrl === ctrl) loading.value = false;
  }
}

async function openSectorDetail(row) {
  selectedSector.value = row;
  if (!row || !store.tradeDate) {
    members.value = [];
    rrgTrail.value = [];
    return;
  }
  if (detailCtrl) detailCtrl.abort();
  const ctrl = new AbortController();
  detailCtrl = ctrl;
  detailLoading.value = true;
  detailError.value = "";
  try {
    const res = await apiGet(
      "/api/v2/sectors/board",
      {
        trade_date: store.tradeDate,
        sector_level: level.value,
        sector_code: row.sector_code,
        trail_days: trailDays.value,
        exclude_st: store.excludeSt ? "true" : "false",
      },
      { signal: ctrl.signal },
    );
    if (detailCtrl !== ctrl) return;
    members.value = Array.isArray(res?.members) ? res.members : [];
    rrgTrail.value = Array.isArray(res?.rrg_trail) ? res.rrg_trail : [];
  } catch (err) {
    if (err?.name === "AbortError") return;
    detailError.value = err?.message || "加载行业成分股与 RRG 尾迹失败";
    members.value = [];
    rrgTrail.value = [];
  } finally {
    if (detailCtrl === ctrl) detailLoading.value = false;
  }
}

watch(
  () => route.query.level,
  (lv) => {
    if (lv === "L1" || lv === "L2" || lv === "L3") {
      level.value = lv;
    }
  },
  { immediate: true },
);

watch(trailDays, () => {
  if (selectedSector.value) openSectorDetail(selectedSector.value);
});

watch(
  () => [store.initialized, store.tradeDate, store.snapshotVersion, store.excludeSt, level.value],
  () => fetchBoard(),
  { immediate: true },
);

onBeforeUnmount(() => {
  boardCtrl?.abort();
  detailCtrl?.abort();
});
</script>

<template>
  <section class="page-wrap">
    <NCard size="small" class="header-card">
      <div class="header-bar">
        <div class="title-block">
          <h2>申万 PIT 行业板块与自定义 RRG 四象限轮动（V3.2）</h2>
          <span class="sub">
            申万 PIT 左闭右开五分母互斥（历史物理排除 TDX GN）· L1/L2 交互式 RRG 四象限与尾迹追踪 · L3 仅保留基础指标/资金/涨停共性
          </span>
        </div>
        <NSpace size="small" align="center">
          <NRadioGroup v-if="level !== 'L3'" v-model:value="chartMode" size="small">
            <NRadioButton value="RRG">RRG 四象限图</NRadioButton>
            <NRadioButton value="BAR">RS20 强度柱图</NRadioButton>
          </NRadioGroup>
          <NRadioGroup v-if="level !== 'L3'" v-model:value="trailDays" size="small">
            <NRadioButton :value="5">5日尾迹</NRadioButton>
            <NRadioButton :value="10">10日尾迹</NRadioButton>
            <NRadioButton :value="20">20日尾迹</NRadioButton>
          </NRadioGroup>
          <NRadioGroup v-model:value="level" size="small">
            <NRadioButton v-for="lv in ['L1', 'L2', 'L3']" :key="lv" :value="lv">
              申万 {{ lv }}
            </NRadioButton>
          </NRadioGroup>
        </NSpace>
      </div>
    </NCard>

    <NAlert v-if="errorMsg" type="warning" :title="errorMsg" />
    <NCard v-else-if="!store.initialized" size="small">
      <NEmpty description="数据湖尚未初始化，请先前往左侧「初始化数据湖」完成采集与计算。" />
    </NCard>

    <template v-else>
      <div v-if="level !== 'L3'" class="quad-filter-bar">
        <NTag
          v-for="qKey in ['ALL', 'LEADING', 'IMPROVING', 'WEAKENING', 'LAGGING', 'UNKNOWN']"
          :key="qKey"
          size="small"
          round
          :type="quadrantFilter === qKey ? (qKey === 'ALL' ? 'primary' : quadTagType(qKey)) : 'default'"
          :bordered="quadrantFilter === qKey"
          style="cursor: pointer"
          @click="quadrantFilter = qKey"
        >
          {{ QUAD_LABELS[qKey] }} ({{ quadCounts[qKey] ?? 0 }})
        </NTag>
      </div>

      <NCard
        v-if="sectors.length"
        size="small"
        :title="
          effectiveChartMode === 'RRG'
            ? hasTrueRrgCoords
              ? `${level} 申万行业 RRG 四象限散点与尾迹追踪（点击散点高亮轨迹并下钻 PIT 成分股）`
              : `${level} 相对强度四象限分布（RRG 74日预热未满 · 点击散点下钻 PIT 成分股）`
            : `Top 15 行业 RS20 强度与涨停共性倍数（点击柱子联动右侧成分股）`
        "
      >
        <NAlert
          v-if="effectiveChartMode === 'RRG' && !hasTrueRrgCoords"
          type="info"
          :show-icon="false"
          style="margin-bottom: 8px"
        >
          当前活跃快照历史交易日跨度尚未满 RRG 74 观察预热窗，RS-Ratio / RS-Momentum 按合同诚实置 UNKNOWN；此处自动切换展示 RS20% × MA20 宽度分布，待 5 年全量初始化后自动点亮真实 RRG 轨迹。
        </NAlert>
        <EChartPanel
          v-if="effectiveChartMode === 'RRG'"
          :option="rrgChartOption"
          height="260px"
          @chart-click="onChartClick"
        />
        <EChartPanel
          v-else
          :option="barChartOption"
          height="210px"
          @chart-click="onChartClick"
        />
      </NCard>

      <div class="split-grid">
        <NCard
          size="small"
          class="table-pane"
          :title="`${level} 行业强度、RRG 与涨停共性（筛选显示 ${filteredSectors.length} / 共 ${sectors.length} 个）`"
        >
          <NDataTable
            size="small"
            virtual-scroll
            :max-height="360"
            :loading="loading"
            :columns="sectorColumns"
            :data="filteredSectors"
            :row-key="(row) => row.sector_code"
            :row-props="sectorRowProps"
            :scroll-x="1020"
          />
        </NCard>

        <NCard
          size="small"
          class="detail-pane"
          :title="
            selectedSector
              ? `${selectedSector.sector_name} (${selectedSector.sector_code}) PIT 成分股 (${members.length})`
              : '点击左侧行业或上方图形查看当日 PIT 成分股与 RRG 尾迹'
          "
        >
          <div v-if="selectedSector" class="detail-meta num">
            <span>覆盖率：<b>{{ fmtPct(selectedSector.coverage_ratio) }}</b></span>
            <span>冲突股：<b>{{ selectedSector.conflict_count ?? "—" }}</b></span>
            <span>Top1集中度：<b>{{ fmtPct(selectedSector.top1_amount_concentration) }}</b></span>
            <span v-if="level !== 'L3'">
              RRG(Ratio/Mom)：<b>{{ fmtNum(selectedSector.rs_ratio, 1) }} / {{ fmtNum(selectedSector.rs_momentum, 1) }}</b>
            </span>
          </div>

          <div v-if="level !== 'L3' && rrgTrail.length" class="trail-strip num">
            <span class="c-muted">近 {{ rrgTrail.length }} 日 RRG 尾迹：</span>
            <NTag
              v-for="t in rrgTrail.slice(-6)"
              :key="t.trade_date"
              size="tiny"
              round
              :type="quadTagType(t.rrg_quadrant)"
            >
              {{ t.trade_date.slice(5) }} {{ t.rrg_quadrant || "UNK" }} ({{ fmtNum(t.rs_ratio, 1) }}/{{ fmtNum(t.rs_momentum, 1) }})
            </NTag>
          </div>

          <NAlert
            v-if="detailError"
            type="warning"
            :show-icon="false"
            style="margin-bottom: 8px"
          >
            {{ detailError }}
          </NAlert>
          <NEmpty
            v-if="selectedSector && !detailLoading && !detailError && !members.length"
            description="当日该行业无非冲突 PIT 成分股记录"
          />
          <NDataTable
            v-else-if="selectedSector || detailLoading"
            size="small"
            virtual-scroll
            :max-height="300"
            :loading="detailLoading"
            :columns="memberColumns"
            :data="members"
            :row-key="(row) => row.ts_code"
            :row-props="memberRowProps"
            :scroll-x="620"
          />
        </NCard>
      </div>
    </template>
  </section>
</template>

<style scoped>
.page-wrap {
  display: flex;
  flex-direction: column;
  gap: 10px;
  flex: 1;
  min-height: 0;
  overflow: auto;
  padding-bottom: 10px;
}
.header-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 10px;
}
.title-block h2 {
  margin: 0;
  font-size: 16px;
}
.sub {
  font-size: 12px;
  color: var(--text-secondary);
}
.quad-filter-bar {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}
.split-grid {
  display: grid;
  grid-template-columns: 1.35fr 1fr;
  gap: 10px;
  flex: 1;
  min-height: 360px;
}
.detail-meta {
  display: flex;
  flex-wrap: wrap;
  gap: 12px;
  font-size: 12px;
  color: var(--text-secondary);
  margin-bottom: 8px;
}
.trail-strip {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
  font-size: 11px;
  margin-bottom: 8px;
}
</style>
