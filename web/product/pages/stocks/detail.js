/**
 * 个股完整研究工作台：
 * - 取消狭窄弹窗，采用全宽工作台：报价条 + 左主K线图(约70%) + 右研究摘要(约30%) + 底部6标签深度详情
 * - 报价区固定未复权 RAW 真实报价；主图默认前复权 QFQ，可切换 RAW/QFQ、日/周/月K、均线与结构图层
 * - 底部标签懒加载：结构与趋势 | 量价 | 相对地位与LOO | 入选与未入选解释 | 历史跟踪 | 数据证据
 */

import { StockPriceChart } from "../../charts/price-chart.js";
import {
  adaptDailyTimeline,
  adaptPeriodBars,
  adaptStructureOverlays,
} from "../../charts/chart-adapters.js";
import { createEvidenceBlock } from "../../components/evidence.js";
import { createStatusView } from "../../components/status-view.js";
import { createTabBar } from "../../components/tabs.js";
import {
  changeToneClass,
  displayBoardName,
  displayStockCode,
  displayStockName,
  formatAmountCny,
  formatExactText,
  formatPercent,
  formatQfqPrice,
  formatRankScore,
  formatRatio,
  formatRawPrice,
  formatVolumeShares,
} from "../../core/format.js";
import {
  coordinateLabel,
  reasonLabel,
  riskLabel,
  scenarioLabel,
  statusLabel,
  statusTagClass,
  structureLabel,
} from "../../core/labels.js";
import { navigateTo, navigateToSector } from "../../core/router.js";
import {
  fetchStockIdentity,
  fetchStockLooSupport,
  fetchStockPeriods,
  fetchStockResearchDay,
  fetchStockTimeline,
} from "./data.js";

export function mountStockDetailView(
  container,
  { symbol, tradeDate, siblings = [], onBack, onSelectSibling },
) {
  let destroyed = false;
  let activeCtrl = new AbortController();
  let chart = null;

  const viewState = {
    period: "DAILY", // DAILY | WEEKLY | MONTHLY
    coordinate: "FORWARD_ADJUSTED", // FORWARD_ADJUSTED | RAW_UNADJUSTED
    visibleCount: 80,
    volumeMode: "volume",
    showMA: { ma5: true, ma10: true, ma20: true, ma60: true },
    showOverlays: true,
    detailTab: "structure",
    identity: null,
    research: null,
    rawTimeline: null,
    qfqTimeline: null,
    periodsByCoord: {},
    looIndustry: null,
    looConcept: null,
  };

  container.innerHTML = "";
  const root = document.createElement("div");
  root.className = "stock-detail-root";

  // 1. 顶栏：返回 + 证券身份 + 上一只/下一只
  const topBar = document.createElement("div");
  topBar.className = "stock-detail-topbar";

  const leftBox = document.createElement("div");
  leftBox.className = "stock-detail-title-box";

  const backBtn = document.createElement("button");
  backBtn.type = "button";
  backBtn.className = "btn btn-sm";
  backBtn.textContent = "← 返回列表";
  backBtn.addEventListener("click", () => onBack?.());

  const titleEl = document.createElement("h2");
  titleEl.className = "page-title";
  titleEl.textContent = symbol;

  const metaBadges = document.createElement("div");
  metaBadges.className = "panel-tools";

  leftBox.append(backBtn, titleEl, metaBadges);

  const navBox = document.createElement("div");
  navBox.className = "panel-tools";
  const curIdx = siblings.indexOf(symbol);
  if (siblings.length > 1 && curIdx >= 0) {
    const prevBtn = document.createElement("button");
    prevBtn.type = "button";
    prevBtn.className = "btn btn-sm";
    prevBtn.textContent = "上一只";
    prevBtn.disabled = curIdx <= 0;
    prevBtn.addEventListener("click", () =>
      onSelectSibling?.(siblings[curIdx - 1]),
    );

    const nextBtn = document.createElement("button");
    nextBtn.type = "button";
    nextBtn.className = "btn btn-sm";
    nextBtn.textContent = "下一只";
    nextBtn.disabled = curIdx >= siblings.length - 1;
    nextBtn.addEventListener("click", () =>
      onSelectSibling?.(siblings[curIdx + 1]),
    );
    navBox.append(prevBtn, nextBtn);
  }
  topBar.append(leftBox, navBox);

  // 2. RAW 真实报价条
  const quoteStrip = document.createElement("div");
  quoteStrip.className = "quote-strip panel";
  quoteStrip.appendChild(
    createStatusView({
      kind: "loading",
      inline: true,
      title: "正在加载未复权报价…",
    }),
  );

  // 3. 中部主研究区：左 K 线图 + 右研究摘要
  const split = document.createElement("div");
  split.className = "stock-main-split";

  const chartPanel = document.createElement("div");
  chartPanel.className = "panel stock-chart-panel";

  const chartHeader = document.createElement("div");
  chartHeader.className = "panel-header";

  const chartTitle = document.createElement("div");
  chartTitle.className = "panel-title";
  chartTitle.textContent = "价格图（前复权研究坐标）";

  const chartControls = document.createElement("div");
  chartControls.className = "panel-tools";

  // 周期切换
  const periodTabs = createTabBar({
    tabs: [
      { id: "DAILY", label: "日K" },
      { id: "WEEKLY", label: "周K" },
      { id: "MONTHLY", label: "月K" },
    ],
    activeId: "DAILY",
    onChange: (id) => {
      viewState.period = id;
      refreshChartSeries();
    },
  });

  // 坐标切换
  const coordSelect = document.createElement("select");
  coordSelect.className = "select-sm";
  coordSelect.setAttribute("aria-label", "图表价格坐标");
  coordSelect.innerHTML =
    '<option value="FORWARD_ADJUSTED">前复权（QFQ）</option><option value="RAW_UNADJUSTED">未复权（RAW）</option>';
  coordSelect.addEventListener("change", () => {
    viewState.coordinate = coordSelect.value;
    chartTitle.textContent =
      viewState.coordinate === "RAW_UNADJUSTED"
        ? "价格图（未复权真实价格）"
        : "价格图（前复权研究坐标）";
    refreshChartSeries();
  });

  // 窗口缩放快捷
  const rangeSelect = document.createElement("select");
  rangeSelect.className = "select-sm";
  rangeSelect.setAttribute("aria-label", "显示区间");
  rangeSelect.innerHTML =
    '<option value="80">近80日</option><option value="60">近60日</option><option value="20">近20日</option><option value="ALL">全部已存</option>';
  rangeSelect.addEventListener("change", () => {
    viewState.visibleCount =
      rangeSelect.value === "ALL" ? "ALL" : Number(rangeSelect.value);
    chart?.setVisibleCount(viewState.visibleCount);
  });

  // 量/额切换
  const volBtn = document.createElement("button");
  volBtn.type = "button";
  volBtn.className = "btn btn-sm";
  volBtn.textContent = "副图: 成交量";
  volBtn.addEventListener("click", () => {
    viewState.volumeMode =
      viewState.volumeMode === "volume" ? "amount" : "volume";
    volBtn.textContent =
      viewState.volumeMode === "amount" ? "副图: 成交额" : "副图: 成交量";
    chart?.setOptions({ volumeMode: viewState.volumeMode });
  });

  // 结构图层开关
  const ovBtn = document.createElement("button");
  ovBtn.type = "button";
  ovBtn.className = "btn btn-sm";
  ovBtn.textContent = "结构线: 开";
  ovBtn.addEventListener("click", () => {
    viewState.showOverlays = !viewState.showOverlays;
    ovBtn.textContent = viewState.showOverlays ? "结构线: 开" : "结构线: 关";
    chart?.setOptions({ showOverlays: viewState.showOverlays });
  });

  const resetBtn = document.createElement("button");
  resetBtn.type = "button";
  resetBtn.className = "btn btn-sm";
  resetBtn.textContent = "复位";
  resetBtn.addEventListener("click", () => chart?.resetView());

  chartControls.append(
    periodTabs.el,
    coordSelect,
    rangeSelect,
    volBtn,
    ovBtn,
    resetBtn,
  );
  chartHeader.append(chartTitle, chartControls);

  const chartHost = document.createElement("div");
  chartHost.className = "stock-chart-canvas-host";

  chartPanel.append(chartHeader, chartHost);

  // 右侧研究摘要
  const summaryPanel = document.createElement("div");
  summaryPanel.className = "panel stock-summary-panel";
  const summaryHeader = document.createElement("div");
  summaryHeader.className = "panel-header";
  summaryHeader.innerHTML = '<h3 class="panel-title">正式研究摘要</h3>';
  const summaryBody = document.createElement("div");
  summaryBody.className = "panel-body stock-summary-body";
  summaryBody.appendChild(
    createStatusView({ kind: "loading", title: "正在加载正式研究摘要…" }),
  );
  summaryPanel.append(summaryHeader, summaryBody);

  split.append(chartPanel, summaryPanel);

  // 4. 底部 6 标签深度分析区
  const detailPanel = document.createElement("div");
  detailPanel.className = "panel";
  const detailHeader = document.createElement("div");
  detailHeader.className = "panel-header";
  const detailTabs = createTabBar({
    tabs: [
      { id: "structure", label: "结构与趋势" },
      { id: "volume", label: "量价" },
      { id: "relative", label: "相对地位与LOO" },
      { id: "admission", label: "入选与未入选解释" },
      { id: "history", label: "历史跟踪" },
      { id: "evidence", label: "数据证据" },
    ],
    activeId: "structure",
    onChange: (id) => {
      viewState.detailTab = id;
      renderDetailTab();
    },
  });
  detailHeader.appendChild(detailTabs.el);
  const detailBody = document.createElement("div");
  detailBody.className = "panel-body";
  detailPanel.append(detailHeader, detailBody);

  root.append(topBar, quoteStrip, split, detailPanel);
  container.appendChild(root);

  chart = new StockPriceChart(chartHost, {
    showMA: viewState.showMA,
    showOverlays: viewState.showOverlays,
    volumeMode: viewState.volumeMode,
  });

  function extractStockRow() {
    const res = viewState.research;
    if (!res) return null;
    const spItems = res.r04_formal_summary?.stock_priority?.items || [];
    if (Array.isArray(spItems) && spItems.length > 0) return spItems[0];
    const list =
      res.results?.stock_priority_items ||
      res.results?.items ||
      res.results?.stocks ||
      [];
    if (Array.isArray(list) && list.length > 0) return list[0];
    return res.results || null;
  }

  function renderHeaderAndQuote() {
    const idn = viewState.identity;
    const rawPts = viewState.rawTimeline?.points || [];
    const latestRaw = rawPts[rawPts.length - 1] || null;
    const bar =
      latestRaw?.raw_ohlc ||
      latestRaw?.bar ||
      latestRaw?.ohlc ||
      latestRaw ||
      {};
    const act = latestRaw?.raw_activity || bar;

    const name = displayStockName(idn || extractStockRow());
    const code = displayStockCode(idn, symbol);
    titleEl.textContent = `${name}（${code}）`;

    metaBadges.innerHTML = "";
    const dateTag = document.createElement("span");
    dateTag.className = "tag";
    dateTag.textContent = `研究日 ${tradeDate}`;
    metaBadges.appendChild(dateTag);

    if (idn) {
      const scopeTag = document.createElement("span");
      scopeTag.className =
        idn.formal_research_eligible === false
          ? "tag tag-warn"
          : "tag tag-accent";
      scopeTag.textContent =
        idn.formal_research_eligible === false
          ? "范围外（基础可读）"
          : "正式研究范围";
      metaBadges.appendChild(scopeTag);

      if (idn.target_bar_present === false) {
        const noBarTag = document.createElement("span");
        noBarTag.className = "tag tag-warn";
        noBarTag.textContent = "当日无Bar（非停牌推定）";
        metaBadges.appendChild(noBarTag);
      }
    }

    quoteStrip.innerHTML = "";
    const row = document.createElement("div");
    row.className = "quote-grid";
    const closeVal = bar.close ?? bar.close_price ?? latestRaw?.raw_close;
    const prevPoint = rawPts.length >= 2 ? rawPts[rawPts.length - 2] : null;
    const prevBar = prevPoint?.raw_ohlc || prevPoint?.bar || prevPoint || {};
    const preCloseVal =
      bar.preclose ??
      bar.pre_close ??
      bar.prev_close ??
      prevBar.close ??
      prevPoint?.raw_close;
    const cNum = Number(closeVal?.decimal ?? closeVal?.value ?? closeVal);
    const pNum = Number(
      preCloseVal?.decimal ?? preCloseVal?.value ?? preCloseVal,
    );
    const pctVal =
      bar.pct_chg ??
      bar.pct_change ??
      latestRaw?.pct_chg ??
      (Number.isFinite(cNum) && Number.isFinite(pNum) && pNum > 0
        ? (cNum - pNum) / pNum
        : null);
    const items = [
      ["未复权收盘", formatRawPrice(closeVal), changeToneClass(pctVal)],
      [
        "涨跌幅",
        formatPercent(pctVal, {
          alreadyPercent: Math.abs(Number(pctVal || 0)) > 0.5,
        }),
        changeToneClass(pctVal),
      ],
      ["开盘", formatRawPrice(bar.open ?? bar.open_price), ""],
      ["最高", formatRawPrice(bar.high ?? bar.high_price), ""],
      ["最低", formatRawPrice(bar.low ?? bar.low_price), ""],
      ["昨收", formatRawPrice(preCloseVal), ""],
      [
        "成交额",
        formatAmountCny(act.amount ?? act.raw_amount ?? bar.amount),
        "",
      ],
      [
        "成交量",
        formatVolumeShares(act.volume ?? act.raw_volume ?? bar.volume),
        "",
      ],
      [
        "换手率",
        formatPercent(
          extractStockRow()?.turnover_rate ??
            act.turn ??
            act.turnover_rate ??
            bar.turnover_rate,
          {
            signed: false,
            alreadyPercent: false,
          },
        ),
        "",
      ],
    ];
    for (const [k, v, cls] of items) {
      const cell = document.createElement("div");
      cell.className = "quote-cell";
      const lbl = document.createElement("span");
      lbl.className = "text-xs text-muted";
      lbl.textContent = k;
      const val = document.createElement("span");
      val.className = `quote-val mono ${cls}`;
      val.textContent = v;
      cell.append(lbl, val);
      row.appendChild(cell);
    }
    quoteStrip.appendChild(row);
  }

  function renderSummary() {
    summaryBody.innerHTML = "";
    const row = extractStockRow();
    if (!row) {
      summaryBody.appendChild(
        createStatusView({
          kind: "not_computed",
          title: "该日期暂无正式研究事实",
          detail:
            "基础行情与价格图仍可正常查看；正式研究仅在已完成业务日生成。",
        }),
      );
      return;
    }

    const kv = [
      [
        "主研究场景",
        scenarioLabel(row.primary_scenario || row.scenario_type || "NONE"),
      ],
      ["排序状态", statusLabel(row.priority_status || row.status)],
      ["正式排名", row.priority_rank != null ? `#${row.priority_rank}` : "—"],
      ["风险等级", riskLabel(row.risk_level || row.stock_risk_level)],
      ["RPS20", formatRankScore(row.rps20 ?? row.rps_20)],
      [
        "D2 生命周期",
        statusLabel(row.d2_state || row.episode_state || "NO_ACTIVE_EPISODE"),
      ],
    ];

    const grid = document.createElement("div");
    grid.className = "summary-kv-list";
    for (const [k, v] of kv) {
      const r = document.createElement("div");
      r.className = "kv-row";
      const ke = document.createElement("span");
      ke.className = "kv-key";
      ke.textContent = k;
      const ve = document.createElement("span");
      ve.className = "kv-val";
      ve.textContent = v;
      r.append(ke, ve);
      grid.appendChild(r);
    }
    summaryBody.appendChild(grid);

    const blocks = [
      [
        "为何现在关注",
        row.why_now || row.material_change_reason || "尚无已保存启动说明",
      ],
      [
        "接下来观察什么",
        row.waiting_for || row.near_miss_reason || "尚无已保存等待条件",
      ],
      [
        "什么条件下失效",
        row.invalid_if || row.invalidation_condition || "尚无已保存失效条件",
      ],
    ];
    for (const [title, text] of blocks) {
      const box = document.createElement("div");
      box.className = "summary-note-box";
      const h = document.createElement("div");
      h.className = "text-xs text-muted";
      h.textContent = title;
      const p = document.createElement("div");
      p.className = "text-sm";
      p.textContent = String(text);
      box.append(h, p);
      summaryBody.appendChild(box);
    }
  }

  async function ensureLooLoaded() {
    if (viewState.looIndustry && viewState.looConcept) return;
    const { signal } = activeCtrl;
    const [ind, con] = await Promise.allSettled([
      fetchStockLooSupport({
        tradeDate,
        symbol,
        boardKind: "INDUSTRY",
        signal,
      }),
      fetchStockLooSupport({ tradeDate, symbol, boardKind: "CONCEPT", signal }),
    ]);
    if (destroyed) return;
    viewState.looIndustry =
      ind.status === "fulfilled"
        ? ind.value
        : { status: "UNKNOWN", reason: ind.reason?.message };
    viewState.looConcept =
      con.status === "fulfilled"
        ? con.value
        : { status: "UNKNOWN", reason: con.reason?.message };
  }

  async function renderDetailTab() {
    detailBody.innerHTML = "";
    const row = extractStockRow();
    const tab = viewState.detailTab;

    if (tab === "structure") {
      const qfqPts = viewState.qfqTimeline?.points || [];
      const latest = qfqPts[qfqPts.length - 1] || {};
      const prof =
        latest.price_profile || latest.profile || latest.core || latest;
      detailBody.appendChild(
        createEvidenceBlock({
          summary: "前复权均线与价格位置（同坐标已存事实）",
          open: true,
          rows: [
            ["MA5", formatQfqPrice(prof.core_ma5 ?? prof.ma5 ?? prof.ma_5)],
            ["MA10", formatQfqPrice(prof.core_ma10 ?? prof.ma10 ?? prof.ma_10)],
            ["MA20", formatQfqPrice(prof.core_ma20 ?? prof.ma20 ?? prof.ma_20)],
            ["MA60", formatQfqPrice(prof.core_ma60 ?? prof.ma60 ?? prof.ma_60)],
            [
              "ATR20",
              formatQfqPrice(prof.core_atr20 ?? prof.atr20 ?? prof.atr_20),
            ],
            [
              "排除当日20日前高",
              formatQfqPrice(prof.core_prior_high20 ?? prof.prior_high20),
            ],
            [
              "价格坐标",
              coordinateLabel(
                viewState.qfqTimeline?.price_coordinate || "FORWARD_ADJUSTED",
              ),
            ],
            ["D1 结构数量", row?.d1_structures?.length ?? 0],
          ],
        }),
      );
      return;
    }

    if (tab === "volume") {
      const rawPts = viewState.rawTimeline?.points || [];
      const latest = rawPts[rawPts.length - 1] || {};
      const act = latest.raw_activity || latest.bar || latest.ohlc || latest;
      detailBody.appendChild(
        createEvidenceBlock({
          summary: "未复权真实量能与参与口径（RAW）",
          open: true,
          rows: [
            [
              "成交量",
              formatVolumeShares(act.volume ?? act.raw_volume ?? act.vol),
            ],
            [
              "成交额",
              formatAmountCny(
                act.amount ?? act.raw_amount ?? act.turnover_amount,
              ),
            ],
            [
              "换手率",
              formatPercent(
                row?.turnover_rate ?? act.turn ?? act.turnover_rate,
                {
                  signed: false,
                  alreadyPercent: false,
                },
              ),
            ],
            [
              "20日额比",
              formatRatio(row?.amount_ratio20 ?? latest?.core_amount_ratio20),
            ],
            ["量能状态", statusLabel(row?.volume_status || "UNKNOWN")],
          ],
        }),
      );
      return;
    }

    if (tab === "relative") {
      detailBody.appendChild(
        createStatusView({
          kind: "loading",
          inline: true,
          title: "正在加载真实 LOO 行业与概念支持…",
        }),
      );
      await ensureLooLoaded();
      if (destroyed || viewState.detailTab !== "relative") return;
      detailBody.innerHTML = "";

      const renderLooCard = (title, loo, kind) => {
        const card = document.createElement("div");
        card.className = "loo-card";
        const h = document.createElement("div");
        h.className = "panel-title";
        h.textContent = title;
        const rows = [
          ["支持状态", statusLabel(loo?.support_status || loo?.status)],
          [
            "主行业/算法支持板块",
            loo?.algorithm_support_board_name ||
              loo?.algorithm_support_board_id ||
              "—",
          ],
          ["剔除后资格/原因", reasonLabel(loo?.reason)],
        ];
        card.append(
          h,
          createEvidenceBlock({
            summary: "LOO 支持事实详情",
            open: true,
            rows,
          }),
        );
        if (loo?.algorithm_support_board_id) {
          const jump = document.createElement("button");
          jump.type = "button";
          jump.className = "btn btn-sm";
          jump.style.marginTop = "6px";
          jump.textContent = `进入板块详情：${displayBoardName({ board_name: loo.algorithm_support_board_name || loo.algorithm_support_board_id })}`;
          jump.addEventListener("click", () =>
            navigateToSector(kind, loo.algorithm_support_board_id, {
              from: "stocks",
            }),
          );
          card.appendChild(jump);
        }
        return card;
      };

      const wrap = document.createElement("div");
      wrap.className = "loo-grid";
      wrap.append(
        renderLooCard("行业 LOO 真实支持", viewState.looIndustry, "INDUSTRY"),
        renderLooCard("概念 LOO 真实支持", viewState.looConcept, "CONCEPT"),
      );
      detailBody.appendChild(wrap);
      return;
    }

    if (tab === "admission") {
      if (!row) {
        detailBody.appendChild(
          createStatusView({
            kind: "not_computed",
            title: "该日期无正式入选评价",
            detail: "非正式输出日或范围外证券不伪造正式入选/未入选结论。",
          }),
        );
        return;
      }
      detailBody.appendChild(
        createEvidenceBlock({
          summary: "正式场景、准入、风险与近失解释",
          open: true,
          rows: [
            [
              "正式准入状态",
              statusLabel(row.admission_status || row.priority_status),
            ],
            [
              "主场景",
              scenarioLabel(row.primary_scenario || row.scenario_type),
            ],
            ["未入选/排除原因", row.exclusion_reason || "—"],
            ["Near-Miss 原因", row.near_miss_reason || "—"],
            ["风险等级", riskLabel(row.risk_level || row.stock_risk_level)],
            ["风险原因", row.risk_reason || "—"],
          ],
        }),
      );
      return;
    }

    if (tab === "history") {
      const box = document.createElement("div");
      box.className = "panel-tools";
      const note = document.createElement("span");
      note.className = "text-sm text-secondary";
      note.textContent =
        "在「跟踪与验证」中查看该证券的正式 Focus Episode、T0 冻结证据与后继结果。";
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "btn btn-sm btn-primary";
      btn.textContent = "前往跟踪与验证";
      btn.addEventListener("click", () =>
        navigateTo("focus", { tab: "tracking", symbol }),
      );
      box.append(note, btn);
      detailBody.appendChild(box);
      return;
    }

    // evidence
    detailBody.appendChild(
      createEvidenceBlock({
        summary: "来源捕获、坐标、时态与机器标识（只读溯源元数据）",
        open: true,
        rows: [
          ["规范来源代码", symbol],
          ["研究交易日", tradeDate],
          ["主图价格坐标", coordinateLabel(viewState.coordinate)],
          ["QFQ 轨迹状态", statusLabel(viewState.qfqTimeline?.status)],
          ["RAW 轨迹状态", statusLabel(viewState.rawTimeline?.status)],
          [
            "PIT 时态",
            statusLabel(viewState.qfqTimeline?.pit_status || "NON_PIT"),
          ],
          [
            "正式研究资格",
            formatExactText(viewState.identity?.formal_research_eligible),
          ],
        ],
      }),
    );
  }

  let chartSeq = 0;
  async function refreshChartSeries() {
    const seq = ++chartSeq;
    const coord = viewState.coordinate;
    const period = viewState.period;
    const { signal } = activeCtrl;

    if (period === "DAILY") {
      let payload =
        coord === "RAW_UNADJUSTED"
          ? viewState.rawTimeline
          : viewState.qfqTimeline;
      if (!payload) {
        try {
          payload = await fetchStockTimeline({
            tradeDate,
            symbol,
            coordinate: coord,
            sessionCount: 75,
            compact: true,
            signal,
          });
          if (destroyed || seq !== chartSeq) return;
          if (coord === "RAW_UNADJUSTED") viewState.rawTimeline = payload;
          else viewState.qfqTimeline = payload;
        } catch (err) {
          if (err?.name === "AbortError") return;
          return;
        }
      }
      if (seq !== chartSeq) return;
      const adapted = adaptDailyTimeline(payload, coord);
      chart.setSeries(adapted, { resetWindow: false });
      chart.setVisibleCount(viewState.visibleCount);
      const row = extractStockRow();
      chart.setOverlays(
        adaptStructureOverlays(row?.d1_structures || [], {
          coordinate: coord,
          targetDate: tradeDate,
        }),
      );
      return;
    }

    // 周K / 月K 按需加载一次，同坐标复用
    let pData = viewState.periodsByCoord[coord];
    if (!pData) {
      chart.setSeries(
        { coordinate: coord, period, bars: [] },
        { resetWindow: true },
      );
      try {
        pData = await fetchStockPeriods({
          tradeDate,
          symbol,
          coordinate: coord,
          signal,
        });
        if (destroyed || seq !== chartSeq) return;
        viewState.periodsByCoord[coord] = pData;
      } catch (err) {
        if (err?.name === "AbortError") return;
        return;
      }
    }
    if (seq !== chartSeq) return;
    const adapted = adaptPeriodBars(pData, period, coord);
    chart.setSeries(adapted, { resetWindow: true });
    chart.setOverlays({ zones: [], lines: [], events: [] });
  }

  // 首屏并行加载：身份 + QFQ日线 + RAW日线（报价）+ 正式研究摘要（最多4个并发，无无关请求）
  async function loadInitial() {
    const { signal } = activeCtrl;
    const [idnRes, qfqRes, rawRes, rdRes] = await Promise.allSettled([
      fetchStockIdentity({ tradeDate, symbol, signal }),
      fetchStockTimeline({
        tradeDate,
        symbol,
        coordinate: "FORWARD_ADJUSTED",
        sessionCount: 75,
        compact: true,
        signal,
      }),
      fetchStockTimeline({
        tradeDate,
        symbol,
        coordinate: "RAW_UNADJUSTED",
        sessionCount: 5,
        compact: true,
        signal,
      }),
      fetchStockResearchDay({ tradeDate, symbol, signal }),
    ]);

    if (destroyed) return;
    if (idnRes.status === "fulfilled") viewState.identity = idnRes.value;
    if (qfqRes.status === "fulfilled") viewState.qfqTimeline = qfqRes.value;
    if (rawRes.status === "fulfilled") viewState.rawTimeline = rawRes.value;
    if (rdRes.status === "fulfilled") viewState.research = rdRes.value;

    renderHeaderAndQuote();
    renderSummary();
    await refreshChartSeries();
    renderDetailTab();
  }

  loadInitial();

  return {
    destroy() {
      destroyed = true;
      activeCtrl.abort();
      chart?.destroy();
    },
  };
}
