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
  FINANCIAL_CHANGE_LABELS,
  FINANCIAL_FAMILY_LABELS,
  FINANCIAL_METRIC_LABELS,
  reasonLabel,
  riskLabel,
  scenarioDescription,
  scenarioLabel,
  statusLabel,
  statusTagClass,
  structureLabel,
} from "../../core/labels.js";
import {
  financialChangeEvidence,
  formatFinancialValue,
} from "../../core/financial-display.js";
import { navigateTo, navigateToSector } from "../../core/router.js";
import {
  fetchStockFocusHistory,
  fetchStockFundamental,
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
    requestedSessions: 200,
    volumeMode: "volume",
    showMA: { ma5: true, ma10: true, ma20: true, ma60: true },
    showOverlays: true,
    detailTab: "structure",
    identity: null,
    research: null,
    rawQuote: null,
    rawTimeline: null,
    qfqTimeline: null,
    periodsByCoord: {},
    looIndustry: null,
    looConcept: null,
    focusHistory: null,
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
  for (const [route, label] of [
    ["catalysts", "事件催化"],
    ["limit-up", "当日涨停样本"],
  ]) {
    const button = document.createElement("button");
    button.type = "button";
    button.className = "btn btn-sm";
    button.textContent = label;
    button.addEventListener("click", () =>
      navigateTo(route, {
        symbol,
        tradeDate,
        ...(route === "catalysts" ? { researchDate: tradeDate } : {}),
      }),
    );
    navBox.append(button);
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
    '<option value="80">近80日</option><option value="60">近60日</option><option value="20">近20日</option><option value="200">近200日</option><option value="250">近1年(250日)</option><option value="750">近3年(750日)</option><option value="ALL">全部5年(≤1250日)</option>';
  rangeSelect.addEventListener("change", () => {
    const val = rangeSelect.value;
    viewState.visibleCount = val === "ALL" ? "ALL" : Number(val);
    const needSessions = val === "ALL" ? 1250 : Math.max(80, Number(val));
    if (needSessions > viewState.requestedSessions) {
      viewState.requestedSessions = needSessions;
      viewState.qfqTimeline = null;
      viewState.rawTimeline = null;
      refreshChartSeries();
      return;
    }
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

  // 3.5 研究判定与外部因素拆解区（风险依据 / 场景结构大白话 / 主要变化与完整原因）
  const explainPanel = document.createElement("div");
  explainPanel.className = "panel";
  const explainHeader = document.createElement("div");
  explainHeader.className = "panel-header";
  explainHeader.innerHTML =
    '<h3 class="panel-title">研究判定与外部因素拆解</h3><span class="panel-meta">用通俗口径展示风险分项依据、场景规则含义及完整变化/未入选原因</span>';
  const explainBody = document.createElement("div");
  explainBody.className = "panel-body";
  explainBody.appendChild(
    createStatusView({
      kind: "loading",
      inline: true,
      title: "正在加载判定与因素拆解…",
    }),
  );
  explainPanel.append(explainHeader, explainBody);

  // 底部深度分析区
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
      { id: "fundamental", label: "基本面与估值" },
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

  root.append(topBar, quoteStrip, split, explainPanel, detailPanel);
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
    const spRow =
      Array.isArray(spItems) && spItems.length > 0 ? spItems[0] : null;
    const rawList = Array.isArray(res.results)
      ? res.results
      : res.results?.stock_priority_items ||
        res.results?.items ||
        res.results?.stocks ||
        [];
    const resRow =
      Array.isArray(rawList) && rawList.length > 0
        ? rawList[0]
        : res.results && !Array.isArray(res.results)
          ? res.results
          : null;
    if (spRow && resRow) {
      return { ...resRow, ...spRow };
    }
    return spRow || resRow || null;
  }

  function renderHeaderAndQuote() {
    const idn = viewState.identity;
    const rawPts =
      viewState.rawTimeline?.points || viewState.rawQuote?.points || [];
    // 严格按选定研究日精准匹配，绝不用 rawPts[-1] 冒充选定研究日
    const targetRaw =
      rawPts.find((p) => String(p?.session_date || "") === String(tradeDate)) ||
      null;
    const bar = targetRaw?.raw_ohlc || {};
    const act = targetRaw?.raw_activity || bar;
    const rawStatus = targetRaw?.raw_status || targetRaw?.bar_status || "";
    const isMissingBar =
      !targetRaw ||
      rawStatus === "MISSING" ||
      rawStatus === "TARGET_MISSING" ||
      (bar.close == null && targetRaw?.raw_close == null);
    const isSuspended =
      String(bar.tradestatus ?? targetRaw?.raw_tradestatus_value ?? "") === "0";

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

      if (isSuspended) {
        const suspTag = document.createElement("span");
        suspTag.className = "tag tag-warn";
        suspTag.textContent = "已证停牌";
        metaBadges.appendChild(suspTag);
      } else if (idn.target_bar_present === false || isMissingBar) {
        const noBarTag = document.createElement("span");
        noBarTag.className = "tag tag-warn";
        noBarTag.textContent = "当日无Bar（非停牌推定）";
        metaBadges.appendChild(noBarTag);
      }
    }

    quoteStrip.innerHTML = "";
    const row = document.createElement("div");
    row.className = "quote-grid";
    const closeVal = isMissingBar
      ? null
      : (bar.close ?? bar.close_price ?? targetRaw?.raw_close);
    // 严禁拿前一根 bar 冒充官方昨收；仅取同日官方 RAW preclose
    const preCloseVal = isMissingBar
      ? null
      : (bar.preclose ?? bar.pre_close ?? bar.prev_close ?? null);
    const cNum = Number(closeVal?.decimal ?? closeVal?.value ?? closeVal);
    const pNum = Number(
      preCloseVal?.decimal ?? preCloseVal?.value ?? preCloseVal,
    );
    // 严格按比例小数计算涨跌幅，彻底移除按数值大小猜测单位的错误逻辑
    const explicitPct =
      bar.pct_chg ?? bar.pct_change ?? targetRaw?.pct_chg ?? null;
    const pctVal = isMissingBar
      ? null
      : explicitPct !== null && explicitPct !== undefined
        ? Number(explicitPct?.decimal ?? explicitPct?.value ?? explicitPct)
        : Number.isFinite(cNum) && Number.isFinite(pNum) && pNum > 0
          ? (cNum - pNum) / pNum
          : null;
    const items = [
      ["未复权收盘", formatRawPrice(closeVal), changeToneClass(pctVal)],
      [
        "涨跌幅",
        formatPercent(pctVal, {
          signed: true,
          alreadyPercent: false,
        }),
        changeToneClass(pctVal),
      ],
      [
        "开盘",
        formatRawPrice(isMissingBar ? null : (bar.open ?? bar.open_price)),
        "",
      ],
      [
        "最高",
        formatRawPrice(isMissingBar ? null : (bar.high ?? bar.high_price)),
        "",
      ],
      [
        "最低",
        formatRawPrice(isMissingBar ? null : (bar.low ?? bar.low_price)),
        "",
      ],
      [
        "官方昨收",
        preCloseVal != null ? formatRawPrice(preCloseVal) : "不可证",
        "",
      ],
      [
        "成交额",
        formatAmountCny(
          isMissingBar ? null : (act.amount ?? act.raw_amount ?? bar.amount),
        ),
        "",
      ],
      [
        "成交量",
        formatVolumeShares(
          isMissingBar ? null : (act.volume ?? act.raw_volume ?? bar.volume),
        ),
        "",
      ],
      [
        "换手率",
        formatPercent(
          isMissingBar
            ? null
            : (extractStockRow()?.turnover_rate ??
                act.turn ??
                act.turnover_rate ??
                bar.turnover_rate),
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
      ["20日相对强度 (RPS20)", formatRankScore(row.rps20 ?? row.rps_20)],
      [
        "主周期状态 (D2)",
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

  function buildFactorItem(name, desc, badgeText, badgeClass = "tag") {
    const item = document.createElement("div");
    item.className = "factor-item";
    const left = document.createElement("div");
    left.className = "factor-left";
    const nm = document.createElement("div");
    nm.className = "factor-name";
    nm.textContent = name;
    const ds = document.createElement("div");
    ds.className = "factor-desc";
    ds.textContent = desc;
    left.append(nm, ds);
    const right = document.createElement("div");
    right.className = "factor-right";
    const tag = document.createElement("span");
    tag.className = badgeClass;
    tag.textContent = badgeText;
    right.appendChild(tag);
    item.append(left, right);
    return item;
  }

  function renderExplainPanel() {
    explainBody.innerHTML = "";
    const row = extractStockRow();
    if (!row) {
      explainBody.appendChild(
        createStatusView({
          kind: "not_computed",
          inline: true,
          title: "该日期暂无正式风险与场景判定拆解",
          detail:
            "仅已完成正式研究计算的业务日与正式研究范围内证券展示完整拆解。",
        }),
      );
      return;
    }

    const grid = document.createElement("div");
    grid.className = "explain-grid";

    // 卡片 1：风险等级判定依据（4 项真实检查因子）
    const riskCard = document.createElement("div");
    riskCard.className = "explain-card";
    const rk = row.risk_detail || {};
    const riskLv = String(
      rk.risk_level || row.risk_level || row.stock_risk_level || "UNKNOWN",
    ).toUpperCase();

    const riskHead = document.createElement("div");
    riskHead.className = "explain-card-head";
    const riskTitle = document.createElement("span");
    riskTitle.className = "explain-card-title";
    riskTitle.textContent = "一、风险等级判定依据";
    const riskBadge = document.createElement("span");
    riskBadge.className = statusTagClass(riskLv);
    riskBadge.textContent = riskLabel(riskLv);
    riskHead.append(riskTitle, riskBadge);

    const riskConcl = document.createElement("div");
    riskConcl.className = "explain-conclusion";
    if (riskLv === "UNKNOWN") {
      const boundText =
        rk.lower_bound && rk.upper_bound
          ? `（可能范围：${riskLabel(rk.lower_bound)} ～ ${riskLabel(rk.upper_bound)}）`
          : "";
      const unkReason = reasonLabel(
        rk.risk_reason || row.risk_reason || "RISK_COMPLETION_AMBIGUOUS",
      );
      riskConcl.textContent = `风险暂无法唯一确定${boundText}：${unkReason}。系统不猜低风险，缺项补齐后自动确定。`;
    } else {
      const mainReasonCode =
        rk.primary_reason ||
        (Array.isArray(rk.confirmed_reasons) && rk.confirmed_reasons[0]) ||
        rk.risk_reason ||
        row.risk_reason;
      const reasonText = mainReasonCode
        ? reasonLabel(mainReasonCode)
        : riskLv === "LOW"
          ? "已注册检查项均正常，未触发风险警示"
          : "已按价格损伤、短期偏离、结构失效、支撑破位与当日急性量价冲击综合定级";
      const contractTag =
        rk.risk_contract === "STOCK_A_STOCK_RISK_COMPOSITION_R2"
          ? "（规则 R2）"
          : rk.risk_contract === "STOCK_A_STOCK_RISK_COMPOSITION_R1"
            ? "（历史规则 R1）"
            : "";
      const highPrioNote =
        (riskLv === "HIGH" || riskLv === "EXTREME") &&
        String(row.priority_status || "").toUpperCase() === "RANKABLE"
          ? " 注：研究警示与可排序状态可并存，不代表买入建议。"
          : "";
      riskConcl.textContent = `当前判定为「${riskLabel(riskLv)}」${contractTag}：${reasonText}。${highPrioNote}`;
    }

    const riskFactors = document.createElement("div");
    riskFactors.className = "factor-list";

    // 1) 价格损伤
    const dmgQ = String(rk.damage_quality || "").toUpperCase();
    const dmgBadge =
      dmgQ === "OBSERVED"
        ? rk.damage_value
          ? ["已跌坏", "tag tag-err"]
          : ["正常未跌坏", "tag tag-down"]
        : dmgQ === "NOT_APPLICABLE"
          ? ["不适用", "tag"]
          : ["待补齐/未知", "tag tag-warn"];
    riskFactors.appendChild(
      buildFactorItem(
        "1. 价格走势是否跌坏",
        "检查是否出现大跌破位或明显破坏趋势的下跌（触发即至少高风险）",
        dmgBadge[0],
        dmgBadge[1],
      ),
    );

    // 2) 短期偏离程度
    const extQ = String(rk.extension_quality || "").toUpperCase();
    const extV = String(rk.extension_value || "").toUpperCase();
    const extMap = {
      LOW: ["低（未偏离）", "tag tag-down"],
      MEDIUM: ["中（轻度偏离）", "tag tag-warn"],
      HIGH: ["高（偏离过大）", "tag tag-err"],
      EXTREME: ["极高（严重过热）", "tag tag-err"],
    };
    const extBadge =
      extQ === "OBSERVED" && extMap[extV]
        ? extMap[extV]
        : extQ === "NOT_APPLICABLE"
          ? ["不适用", "tag"]
          : ["待补齐/未知", "tag tag-warn"];
    riskFactors.appendChild(
      buildFactorItem(
        "2. 短期是否涨太远（偏离度）",
        "衡量离均线是否过远：中度=轻提醒，高=高风险，极高=极高风险",
        extBadge[0],
        extBadge[1],
      ),
    );

    // 3) 原看涨结构是否失效
    const invQ = String(rk.invalidated_quality || "").toUpperCase();
    const invBadge =
      invQ === "OBSERVED"
        ? rk.invalidated_value
          ? ["已失效", "tag tag-err"]
          : ["仍有效", "tag tag-down"]
        : invQ === "NOT_APPLICABLE"
          ? ["无活跃结构（不适用）", "tag"]
          : invQ === "NOT_COMPUTED"
            ? ["尚未计算", "tag"]
            : ["无法判断（输入不足）", "tag tag-warn"];
    riskFactors.appendChild(
      buildFactorItem(
        "3. 原看涨结构是否失效",
        "检查收盘是否触及或跌破入选时冻结的失效位（C ≤ 冻结失效线，触发即失效/极高风险）",
        invBadge[0],
        invBadge[1],
      ),
    );

    // 4) 关键支撑是否轻破
    const sbQ = String(rk.shallow_breach_quality || "").toUpperCase();
    const sbBadge =
      sbQ === "OBSERVED"
        ? rk.shallow_breach_value
          ? ["已轻破支撑", "tag tag-warn"]
          : ["未触发轻破", "tag tag-down"]
        : sbQ === "NOT_APPLICABLE"
          ? ["无关联支撑锚（不适用）", "tag"]
          : sbQ === "NOT_COMPUTED"
            ? ["尚未计算", "tag"]
            : ["无法判断（输入不足）", "tag tag-warn"];
    riskFactors.appendChild(
      buildFactorItem(
        "4. 关键支撑是否轻破",
        "检查是否轻微跌破下方关联支撑位（单项=中风险，叠加偏离/跌坏升级；未触发不等于支撑已验证稳固）",
        sbBadge[0],
        sbBadge[1],
      ),
    );

    // 5) 当日急性量价冲击（P17 R2 第五维；严格区分旧 R1 未评估 / 停牌 NA / 已知 / 未知）
    const acQ = String(rk.acute_shock_quality || "").toUpperCase();
    const acV = String(rk.acute_shock_value || "").toUpperCase();
    const acConfirmed = Array.isArray(rk.acute_shock_confirmed_reasons)
      ? rk.acute_shock_confirmed_reasons
      : [];
    const acPossible = Array.isArray(rk.acute_shock_possible_reasons)
      ? rk.acute_shock_possible_reasons
      : [];
    const acLevels = Array.isArray(rk.acute_shock_possible)
      ? rk.acute_shock_possible
      : [];
    const acMap = {
      NONE: ["正常未触发", "tag tag-down"],
      MODERATE: ["中度急性冲击", "tag tag-warn"],
      SEVERE: ["重度急性冲击", "tag tag-err"],
    };
    const acBadge = !acQ
      ? ["旧 R1 行未评估", "tag"]
      : acQ === "OBSERVED" && acMap[acV]
        ? acMap[acV]
        : acQ === "NOT_APPLICABLE"
          ? ["停牌不适用", "tag"]
          : ["待补齐/未知", "tag tag-warn"];
    let acDesc =
      "基于当日未复权价量（跌停/单日重挫/连板一字开板/炸板回落）与前复权跨日均线（高位放量长阴/首破MA20）综合判定";
    if (!acQ) {
      acDesc = "该日期记录由历史 R1 规则生成，尚未执行 R2 当日急性量价冲击评估";
    } else if (acConfirmed.length > 0) {
      acDesc = `已证触发：${acConfirmed.map((c) => reasonLabel(c)).join("；")}`;
    } else if (acQ === "UNKNOWN") {
      const acLvCn = { NONE: "无冲击", MODERATE: "中度", SEVERE: "重度" };
      const lvText = acLevels.length
        ? `可行档位：${acLevels.map((lv) => acLvCn[lv] || lv).join(" / ")}；`
        : "";
      const posText = acPossible.length
        ? `可能子因：${acPossible.map((c) => reasonLabel(c)).join("；")}`
        : "部分行情或限价输入缺失";
      acDesc = `${lvText}${posText}`;
    }
    riskFactors.appendChild(
      buildFactorItem(
        "5. 当日急性量价冲击（RAW 价格 + QFQ 均线）",
        acDesc,
        acBadge[0],
        acBadge[1],
      ),
    );

    // 单列非加权暴露标签（严禁暗加权进主风险四档；严格区分已证无暴露 / 部分未知 / 旧 R1 未评估）
    const expQ = String(rk.exposure_quality || "").toUpperCase();
    const expConfirmed = Array.isArray(rk.exposure_confirmed_flags)
      ? rk.exposure_confirmed_flags
      : [];
    const expUnknown = Array.isArray(rk.exposure_unknown_flags)
      ? rk.exposure_unknown_flags
      : [];
    let expBadge = ["旧 R1 未评估", "tag"];
    let expDesc = "历史 R1 记录尚未核证单列暴露标签（不以空白冒充无暴露）";
    if (expQ === "OBSERVED") {
      if (expConfirmed.length === 0) {
        expBadge = ["已核证无暴露", "tag tag-down"];
        expDesc =
          "已核证 6 项单列暴露（ST、低价<1.50元、低流动性、复牌首日、新股无涨跌幅、未补缺大跳空）均未触发";
      } else {
        expBadge = [`${expConfirmed.length} 项暴露警示`, "tag tag-warn"];
        expDesc = `已证暴露：${expConfirmed.map((c) => reasonLabel(c)).join("；")}（单列提示，不暗加权四档主风险）`;
      }
    } else if (expQ === "PARTIAL_UNKNOWN" || expQ === "UNKNOWN") {
      expBadge = ["部分暴露未核证", "tag tag-warn"];
      const parts = [];
      if (expConfirmed.length > 0) {
        parts.push(
          `已证暴露：${expConfirmed.map((c) => reasonLabel(c)).join("；")}`,
        );
      }
      if (expUnknown.length > 0) {
        parts.push(
          `未核证项：${expUnknown.map((c) => reasonLabel(c)).join("；")}`,
        );
      }
      expDesc =
        parts.join(" ｜ ") ||
        "部分暴露输入缺失，暂无法核证（不以空白冒充无暴露）";
    }
    riskFactors.appendChild(
      buildFactorItem(
        "附：单列风险暴露标签（非加权）",
        expDesc,
        expBadge[0],
        expBadge[1],
      ),
    );

    if (rk.risk_rule_changed === true || row.risk_rule_changed === true) {
      const ruleNote =
        rk.risk_rule_change_note ||
        row.risk_rule_change_note ||
        reasonLabel("RULE_CHANGED");
      riskFactors.appendChild(
        buildFactorItem(
          "规则版本切换说明（RULE_CHANGED）",
          ruleNote,
          "规则切换",
          "tag tag-warn",
        ),
      );
    }

    riskCard.append(riskHead, riskConcl, riskFactors);

    // 卡片 2：当前场景规则与结构说明
    const scCard = document.createElement("div");
    scCard.className = "explain-card";
    const scCode = String(
      row.primary_scenario || row.scenario_type || "NONE",
    ).toUpperCase();
    const scInfo = scenarioDescription(scCode);

    const scHead = document.createElement("div");
    scHead.className = "explain-card-head";
    const scTitle = document.createElement("span");
    scTitle.className = "explain-card-title";
    scTitle.textContent = "二、场景规则与结构白话说明";
    const scBadge = document.createElement("span");
    scBadge.className = scCode && scCode !== "NONE" ? "tag tag-accent" : "tag";
    scBadge.textContent = scenarioLabel(scCode);
    scHead.append(scTitle, scBadge);

    const scConcl = document.createElement("div");
    scConcl.className = "explain-conclusion";
    scConcl.textContent = scInfo.summary;

    const scFactors = document.createElement("div");
    scFactors.className = "factor-list";
    scFactors.appendChild(
      buildFactorItem(
        "当前跟踪阶段（D2）",
        "系统对该股所处观察周期的定级（无活跃周期 / 预观察 / 升温 / 已确认等）",
        statusLabel(row.d2_state || row.episode_state || "NO_ACTIVE_EPISODE"),
        statusTagClass(row.d2_state || row.episode_state || ""),
      ),
    );
    scFactors.appendChild(
      buildFactorItem(
        "接下来重点看什么",
        scInfo.watch,
        scCode === "CORE_EARLY"
          ? "预备观察"
          : scCode === "NONE"
            ? "未命中"
            : "标准形态",
        scCode === "CORE_EARLY"
          ? "tag tag-warn"
          : scCode === "NONE"
            ? "tag"
            : "tag tag-accent",
      ),
    );
    const d1Cnt = Number(
      row.d1_structures?.length ?? row.d1_structure_count ?? 0,
    );
    scFactors.appendChild(
      buildFactorItem(
        "K线结构参考线（D1）",
        "系统自动识别的箱体、突破位、支撑/压力区，可在上方主图开关「结构线」直观查看",
        `${d1Cnt} 个结构`,
        d1Cnt > 0 ? "tag tag-accent" : "tag",
      ),
    );
    scCard.append(scHead, scConcl, scFactors);

    // 卡片 3：主要变化、原因与未入选完整明细
    const chCard = document.createElement("div");
    chCard.className = "explain-card";
    const prioSt = String(
      row.priority_status || row.status || "UNKNOWN",
    ).toUpperCase();

    const chHead = document.createElement("div");
    chHead.className = "explain-card-head";
    const chTitle = document.createElement("span");
    chTitle.className = "explain-card-title";
    chTitle.textContent = "三、主要变化与完整原因";
    const chBadge = document.createElement("span");
    chBadge.className = statusTagClass(prioSt);
    chBadge.textContent = statusLabel(prioSt);
    chHead.append(chTitle, chBadge);

    const r04Sum = viewState.research?.r04_formal_summary || {};
    const nearMissList =
      r04Sum.near_miss_items ||
      r04Sum.stock_near_miss ||
      row.near_miss_list ||
      [];
    const rawExclList =
      Array.isArray(row.exclusion_reasons) && row.exclusion_reasons.length > 0
        ? row.exclusion_reasons
        : row.exclusion_reason
          ? [row.exclusion_reason]
          : [];
    const exclReasons = Array.from(
      new Set(
        rawExclList
          .filter(
            (c) =>
              String(c || "").toUpperCase() !== "ALL_PRIORITY_KEYS_READY" &&
              String(c || "").trim() !== "",
          )
          .map((c) => reasonLabel(c)),
      ),
    );
    const ruleChangedList = Array.isArray(r04Sum.rule_change_explanations)
      ? r04Sum.rule_change_explanations
      : [];
    const symRuleChanged =
      rk.risk_rule_changed === true ||
      row.risk_rule_changed === true ||
      ruleChangedList.some((x) => String(x?.source_symbol || "") === symbol);
    const symRuleChangeNote =
      rk.risk_rule_change_note ||
      row.risk_rule_change_note ||
      ruleChangedList.find((x) => String(x?.source_symbol || "") === symbol)
        ?.explanation ||
      reasonLabel("RULE_CHANGED");

    const whyText = row.why_now
      ? reasonLabel(row.why_now)
      : row.material_change_reason
        ? reasonLabel(row.material_change_reason)
        : symRuleChanged
          ? `当日无新增市场异动事件；但风险规则版本已切换（不计为自然风险改善或恶化）。${symRuleChangeNote}`
          : prioSt === "RANKABLE" &&
              row.improvement_age != null &&
              Number(row.improvement_age) > 0
            ? `走势与指标持续改善第 ${Number(row.improvement_age)} 个交易日，各项排序指标齐全。`
            : prioSt === "RANKABLE"
              ? "各项排序指标齐全，当日无新增突发异动事件，保持常规跟踪。"
              : exclReasons.length > 0
                ? `当前未进入正式排序：${exclReasons.join("；")}。`
                : "当日无新增异动事件记录。";

    const chConcl = document.createElement("div");
    chConcl.className = "explain-conclusion";
    chConcl.textContent = whyText;

    const chFactors = document.createElement("div");
    chFactors.className = "factor-list";
    if (symRuleChanged) {
      chFactors.appendChild(
        buildFactorItem(
          "跨日风险规则切换注记",
          symRuleChangeNote,
          "规则切换",
          "tag tag-warn",
        ),
      );
    }
    chFactors.appendChild(
      buildFactorItem(
        "还在等什么确认条件",
        row.waiting_for
          ? reasonLabel(row.waiting_for)
          : "当前无额外等待信号，按所处阶段常规跟踪即可",
        row.waiting_for ? "有等待条件" : "无",
        row.waiting_for ? "tag tag-accent" : "tag",
      ),
    );
    chFactors.appendChild(
      buildFactorItem(
        "什么情况会失效退出",
        row.invalid_if
          ? reasonLabel(row.invalid_if)
          : "暂无已冻结的特定失效线（出现明显价格损伤或跌破关键位时风险会升级）",
        row.invalid_if ? "已设失效线" : "常规风控",
        row.invalid_if ? "tag tag-warn" : "tag",
      ),
    );
    const missDetail =
      exclReasons.length > 0
        ? exclReasons.join("；")
        : Array.isArray(nearMissList) && nearMissList.length > 0
          ? nearMissList
              .map(
                (n) =>
                  `${scenarioLabel(n.scenario)}差在：${reasonLabel(n.reason_code || n.near_miss_reason || n.failed_gate)}`,
              )
              .join("；")
          : "未触发排除项，全部正式门槛已通过";
    chFactors.appendChild(
      buildFactorItem(
        "未入选 / 差一步原因明细",
        missDetail,
        exclReasons.length > 0
          ? `${exclReasons.length} 项未达标`
          : nearMissList.length > 0
            ? "差一步"
            : "门槛正常",
        exclReasons.length > 0
          ? "tag tag-err"
          : nearMissList.length > 0
            ? "tag tag-warn"
            : "tag tag-down",
      ),
    );

    chCard.append(chHead, chConcl, chFactors);
    grid.append(riskCard, scCard, chCard);
    explainBody.appendChild(grid);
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

    if (tab === "fundamental") {
      renderFundamentalTab();
      return;
    }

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
            [
              "D1 结构数量",
              row?.d1_structures?.length ?? row?.d1_structure_count ?? 0,
            ],
          ],
        }),
      );
      return;
    }

    if (tab === "volume") {
      const rawPts =
        viewState.rawTimeline?.points || viewState.rawQuote?.points || [];
      const targetRaw =
        rawPts.find(
          (p) => String(p?.session_date || "") === String(tradeDate),
        ) || null;
      const bar = targetRaw?.raw_ohlc || {};
      const act = targetRaw?.raw_activity || bar;
      const rawVol = act.volume ?? act.raw_volume ?? act.vol ?? bar.volume;
      const rawAmt =
        act.amount ??
        act.raw_amount ??
        act.turnover_amount ??
        bar.amount ??
        row?.raw_amount;
      const prior20Mean = row?.prior20_amount_mean;
      const prior20Text = (() => {
        if (prior20Mean == null) return "—";
        if (typeof prior20Mean === "string" && prior20Mean.includes("/")) {
          const [n, d] = prior20Mean.split("/").map(Number);
          if (Number.isFinite(n) && Number.isFinite(d) && d > 0) {
            return formatAmountCny(n / d);
          }
        }
        return formatAmountCny(prior20Mean);
      })();
      detailBody.appendChild(
        createEvidenceBlock({
          summary: "未复权真实量能与参与口径（RAW）",
          open: true,
          rows: [
            ["成交量", formatVolumeShares(rawVol)],
            ["成交额", formatAmountCny(rawAmt)],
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
              formatRatio(
                row?.amount_ratio20 ?? targetRaw?.core_amount_ratio20,
              ),
            ],
            ["前20日均额", prior20Text],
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
        const supportBoard =
          loo?.algorithm_support_board_name ||
          loo?.algorithm_support_board_id ||
          "—";
        const rows = [
          ["支持状态", statusLabel(loo?.support_status || loo?.status)],
          ["算法支持板块", supportBoard],
        ];
        if (kind === "INDUSTRY") {
          rows.push([
            "归属主行业",
            loo?.primary_industry_name || loo?.primary_industry_id || "—",
          ]);
        }
        rows.push([
          "候选板块 / 合格数",
          loo?.candidate_count != null
            ? `${loo.candidate_count} / ${loo.qualified_candidate_count ?? 0}`
            : "—",
        ]);
        rows.push(["剔除后资格/原因", reasonLabel(loo?.reason || "—")]);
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
      const r04Sum = viewState.research?.r04_formal_summary || {};
      const d0AdmList =
        r04Sum.d0_formal_admissions || row.d0_formal_admissions || [];
      const radarEvts =
        r04Sum.radar_events ||
        r04Sum.stock_radar_events ||
        row.radar_events ||
        [];
      const nearMissList =
        r04Sum.near_miss_items ||
        r04Sum.stock_near_miss ||
        row.near_miss_list ||
        [];
      const d0ScenariosObj = row.d0_scenarios?.scenarios || {};
      const d0ScenarioEntries = Object.entries(d0ScenariosObj);
      const admStatus = (() => {
        if (row.admission_status) return statusLabel(row.admission_status);
        if (Array.isArray(d0AdmList) && d0AdmList.length > 0) {
          return d0AdmList
            .map(
              (a) =>
                `${scenarioLabel(a.scenario)}：${statusLabel(a.admission_status)}`,
            )
            .join("；");
        }
        if (d0ScenarioEntries.length > 0) {
          const matched = d0ScenarioEntries.filter(
            ([, v]) => String(v?.state || "").toUpperCase() === "TRUE",
          );
          if (matched.length > 0) {
            return matched.map(([k]) => `${scenarioLabel(k)}：符合`).join("；");
          }
          const baseState = row.d0?.after_state;
          if (baseState) {
            const detail = row.d0?.after_reason
              ? `（${reasonLabel(row.d0.after_reason)}）`
              : "";
            return `${statusLabel(baseState)}${detail}`;
          }
        }
        if (row.d0?.after_state) {
          const detail = row.d0?.after_reason
            ? `（${reasonLabel(row.d0.after_reason)}）`
            : "";
          return `${statusLabel(row.d0.after_state)}${detail}`;
        }
        return statusLabel("NOT_COMPUTED");
      })();
      const exclText = (() => {
        if (
          Array.isArray(row.exclusion_reasons) &&
          row.exclusion_reasons.length > 0
        ) {
          return row.exclusion_reasons.map((r) => reasonLabel(r)).join("；");
        }
        if (row.exclusion_reason) return reasonLabel(row.exclusion_reason);
        return "—";
      })();
      const nearText =
        row.near_miss_reason ||
        (Array.isArray(nearMissList) && nearMissList.length > 0
          ? nearMissList
              .map(
                (n) =>
                  `${scenarioLabel(n.scenario)}：${reasonLabel(n.reason_code || n.near_miss_reason || n.failed_gate)}`,
              )
              .join("；")
          : "—");
      const radarText =
        Array.isArray(radarEvts) && radarEvts.length > 0
          ? radarEvts
              .map((e) => {
                const evtName = statusLabel(
                  e.event_type || e.radar_type || "RADAR",
                );
                const desc = reasonLabel(
                  e.why_now || e.reason_code || e.reason || "",
                );
                return desc && desc !== "—" ? `${evtName}：${desc}` : evtName;
              })
              .join("；")
          : "—";
      detailBody.appendChild(
        createEvidenceBlock({
          summary:
            "正式 D0 准入、Radar、Near-Miss 与风险解释（不以排序状态冒充准入）",
          open: true,
          rows: [
            ["D0 正式准入状态", admStatus],
            ["正式排序状态", statusLabel(row.priority_status || "UNKNOWN")],
            [
              "主场景",
              scenarioLabel(row.primary_scenario || row.scenario_type),
            ],
            ["Radar 变化事件", radarText],
            ["未入选/排除原因", exclText],
            ["Near-Miss 原因", nearText],
            ["风险等级", riskLabel(row.risk_level || row.stock_risk_level)],
            ["风险原因", reasonLabel(row.risk_reason || "—")],
          ],
        }),
      );
      return;
    }

    if (tab === "history") {
      detailBody.appendChild(
        createStatusView({
          kind: "loading",
          inline: true,
          title: "正在加载该股正式 Focus 跟踪历史…",
        }),
      );
      if (!viewState.focusHistory) {
        try {
          viewState.focusHistory = await fetchStockFocusHistory({
            tradeDate,
            symbol,
            signal: activeCtrl.signal,
          });
        } catch (err) {
          if (err?.name === "AbortError" || destroyed) return;
          viewState.focusHistory = { status: "ERROR", error: err.message };
        }
      }
      if (destroyed || viewState.detailTab !== "history") return;
      detailBody.innerHTML = "";
      const fh = viewState.focusHistory;
      const items = Array.isArray(fh?.items) ? fh.items : [];
      if (fh?.status === "ERROR") {
        detailBody.appendChild(
          createStatusView({
            kind: "error",
            inline: true,
            title: "读取正式 Focus 历史失败",
            detail: fh.error,
          }),
        );
      } else if (items.length > 0) {
        for (const it of items.slice(0, 5)) {
          const curState =
            it.tracking_status ||
            it.display_maturity ||
            it.episode_state ||
            it.state;
          const riskVal = it.risk_tier || it.risk_level;
          const reasonParts = [];
          if (it.exit_reason) reasonParts.push(reasonLabel(it.exit_reason));
          if (it.exit_session) reasonParts.push(`退出日 ${it.exit_session}`);
          if (
            !it.exit_reason &&
            (it.status_reason || it.reason_code || it.last_verified_event_type)
          ) {
            reasonParts.push(
              reasonLabel(
                it.status_reason ||
                  it.reason_code ||
                  it.last_verified_event_type,
              ),
            );
          }
          const stateExplain =
            reasonParts.length > 0 ? reasonParts.join(" · ") : "—";
          const recentEvent = it.last_verified_event_date
            ? `${it.last_verified_event_date}（${statusLabel(it.last_verified_event_type)}）`
            : "—";
          detailBody.appendChild(
            createEvidenceBlock({
              summary: `正式跟踪 · ${scenarioLabel(it.primary_scenario || it.scenario)}（首次发现 ${it.birth_session || it.t0_session || "—"} · ${statusLabel(curState)}）`,
              open: true,
              rows: [
                ["首次发现 T0", it.birth_session || it.t0_session || "—"],
                ["当前状态", statusLabel(curState)],
                ["主场景", scenarioLabel(it.primary_scenario || it.scenario)],
                ["风险等级", riskLabel(riskVal)],
                ["最近已证事件", recentEvent],
                ["状态说明", stateExplain],
              ],
            }),
          );
        }
      } else {
        detailBody.appendChild(
          createStatusView({
            kind: fh?.status === "NOT_COMPUTED" ? "not_computed" : "empty",
            inline: true,
            title:
              fh?.status === "NOT_COMPUTED"
                ? "该日期尚未计算正式 Focus"
                : "该证券在当前研究日无正式 Focus 跟踪记录（合法零结果）",
            detail: "不伪造跟踪记录或后继收益。",
          }),
        );
      }
      const box = document.createElement("div");
      box.className = "panel-tools";
      box.style.marginTop = "8px";
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "btn btn-sm btn-primary";
      btn.textContent = "在「跟踪与验证」中筛选查看 →";
      btn.addEventListener("click", () =>
        navigateTo("focus", { tab: "tracking", symbol }),
      );
      box.appendChild(btn);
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

  function renderFundamentalTab() {
    const view = document.createElement("select");
    view.setAttribute("aria-label", "财务研究视角");
    view.add(new Option("当前复盘", "RETROSPECTIVE"));
    view.add(new Option("当时可得", "AS_KNOWN"));
    const host = document.createElement("div");
    detailBody.append(view, host);
    let requestId = 0;

    async function load() {
      const id = ++requestId;
      const { signal } = activeCtrl;
      host.replaceChildren(
        createStatusView({
          kind: "loading",
          inline: true,
          title: "读取财务与估值…",
        }),
      );
      try {
        const result = await fetchStockFundamental({
          tradeDate,
          symbol,
          view: view.value,
          signal,
        });
        if (destroyed || !host.isConnected || id !== requestId) return;
        host.replaceChildren(
          createEvidenceBlock({
            summary: "日频估值与历史分位",
            open: true,
            rows: [
              ["观察日", result.as_of],
              ["研究截止时钟", result.cutoff],
              ["数据状态", statusLabel(result.quality)],
              ["历史限制", result.historical_limitation],
              [
                "估值样本上市段",
                result.listing_start || "缺少可证上市段，历史分位暂不可算",
              ],
              ...[
                ["pe_ttm", "滚动市盈率"],
                ["pb_mrq", "市净率"],
                ["ps_ttm", "滚动市销率"],
                ["pcf_ncf_ttm", "滚动市现率（现金净增加额）"],
              ].flatMap(([key, label]) => {
                const rank = result.valuation.ranks[key];
                return [
                  [`${label}（倍）`, result.valuation.current?.[key]],
                  [
                    `${label}可用时钟`,
                    result.valuation.current?.[`${key}_observed_at`],
                  ],
                  [`${label}分位`, formatPercent(rank.percentile)],
                  [
                    `${label}样本`,
                    rank.count
                      ? `${rank.count} 个 · ${rank.first_session} 至 ${rank.last_session}`
                      : "无有效样本",
                  ],
                ];
              }),
            ],
          }),
        );
        for (const item of result.changes || []) {
          host.append(createEvidenceBlock(financialChangeEvidence(item)));
        }
        const metadata = {
          source_symbol: "来源代码",
          listing_start: "上市段起日",
          report_end: "报告截止日",
          published_date: "披露日",
          captured_at: "采集时钟",
          value_available_at: "可用时钟",
          quality: "数据质量",
          first_observed_at: "报告首次观察时钟",
        };
        for (const [family, reports] of Object.entries(result.reports)) {
          if (!reports.length) {
            host.append(
              createEvidenceBlock({
                summary: `${FINANCIAL_FAMILY_LABELS[family]} · 暂无该视角可得报告`,
                rows: [["状态", "NOT_COMPUTED"]],
              }),
            );
            continue;
          }
          for (const report of reports) {
            host.append(
              createEvidenceBlock({
                summary: `${FINANCIAL_FAMILY_LABELS[family]} · ${report.report_end}`,
                rows: [
                  ...Object.entries(report)
                    .filter(
                      ([key]) =>
                        key in metadata || key in FINANCIAL_METRIC_LABELS,
                    )
                    .flatMap(([key, value]) => {
                      if (key in metadata) return [[metadata[key], value]];
                      const label = FINANCIAL_METRIC_LABELS[key];
                      const contract = result.field_contracts?.[family]?.[key];
                      return [
                        [
                          `${label}（${contract?.source_field || key}）`,
                          formatFinancialValue(value, contract?.unit),
                        ],
                        [`${label}可得时钟`, report.field_availability?.[key]],
                        [`${label}口径限制`, contract?.reason],
                      ];
                    }),
                  ...Object.entries(report.field_issues || {}).map(
                    ([key, issue]) => [
                      key === "pubDate" ? "披露日" : key,
                      statusLabel(issue, FINANCIAL_CHANGE_LABELS),
                    ],
                  ),
                ],
              }),
            );
          }
        }
        if (result.valuation.series.length) {
          host.append(
            createEvidenceBlock({
              summary: "最近估值序列（倍）",
              rows: result.valuation.series.slice(-20).map((item) => [
                item.trade_date,
                [
                  ["市盈率", item.pe_ttm],
                  ["市净率", item.pb_mrq],
                  ["市销率", item.ps_ttm],
                  ["现金净增加额市现率", item.pcf_ncf_ttm],
                ]
                  .map(([label, value]) => `${label} ${value ?? "缺证"}`)
                  .join(" · "),
              ]),
            }),
          );
        }
        const events = document.createElement("button");
        events.type = "button";
        events.textContent = "查看该证券的事件时间轴";
        events.onclick = () =>
          navigateTo("catalysts", {
            symbol,
            tradeDate,
            researchDate: tradeDate,
          });
        host.append(events);
      } catch (error) {
        if (
          destroyed ||
          !host.isConnected ||
          id !== requestId ||
          signal.aborted
        )
          return;
        host.replaceChildren(
          createStatusView({
            kind: "error",
            inline: true,
            title: "基本面读取失败",
            detail: error.message,
            actionLabel: "重试",
            onAction: load,
          }),
        );
      }
    }

    view.addEventListener("change", load);
    load();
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
            sessionCount: viewState.requestedSessions,
            compact: true,
            signal,
          });
          if (destroyed || seq !== chartSeq) return;
          if (coord === "RAW_UNADJUSTED") {
            viewState.rawTimeline = payload;
            renderHeaderAndQuote();
          } else {
            viewState.qfqTimeline = payload;
          }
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
        {
          coordinate: coord,
          period,
          bars: [],
          loading: true,
          loadingText:
            period === "WEEKLY" ? "正在加载周K数据…" : "正在加载月K数据…",
        },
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

  // 首屏并行加载：身份 + QFQ日线(默认80日) + 轻量RAW报价(仅1日，不与完整RAW日K混用) + 正式研究摘要
  async function loadInitial() {
    const { signal } = activeCtrl;
    const [idnRes, qfqRes, rawRes, rdRes] = await Promise.allSettled([
      fetchStockIdentity({ tradeDate, symbol, signal }),
      fetchStockTimeline({
        tradeDate,
        symbol,
        coordinate: "FORWARD_ADJUSTED",
        sessionCount: viewState.requestedSessions,
        compact: true,
        signal,
      }),
      fetchStockTimeline({
        tradeDate,
        symbol,
        coordinate: "RAW_UNADJUSTED",
        sessionCount: 1,
        compact: true,
        signal,
      }),
      fetchStockResearchDay({ tradeDate, symbol, signal }),
    ]);

    if (destroyed) return;
    if (idnRes.status === "fulfilled") viewState.identity = idnRes.value;
    if (qfqRes.status === "fulfilled") viewState.qfqTimeline = qfqRes.value;
    if (rawRes.status === "fulfilled") viewState.rawQuote = rawRes.value;
    if (rdRes.status === "fulfilled") viewState.research = rdRes.value;

    renderHeaderAndQuote();
    renderSummary();
    renderExplainPanel();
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
