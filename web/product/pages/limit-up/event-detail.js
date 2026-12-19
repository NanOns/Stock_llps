/**
 * 涨停专题公共展示组件：
 * - 全量中文化辅助与金额格式化
 * - 通用宽屏弹窗（Modal）
 * - 平铺式 T0 样本详情（面向盘后复盘：直出 K 线、量价、强度趋势结构、催化、T+N 6行横表与每日轨迹，屏蔽底层算法中间字段）
 */

import { StockPriceChart } from "../../charts/price-chart.js";
import { adaptDailyTimeline } from "../../charts/chart-adapters.js";
import { requestRead } from "../../core/api.js";
import { formatInt, formatPercent, formatRatio } from "../../core/format.js";
import {
  BOARD_KIND_LABELS,
  FINANCIAL_CHANGE_LABELS,
  REASON_LABELS,
  RULE_LABELS,
  SCENARIO_LABELS,
  statusLabel,
} from "../../core/labels.js";
import { navigateToStock } from "../../core/router.js";
import { appState } from "../../core/state.js";
import { createStatusView } from "../../components/status-view.js";

export const BOARDS = {
  MAIN_BOARD: "主板",
  GEM: "创业板",
  STAR_BOARD: "科创板",
};

export const CHANGES = {
  BOARD_CHANGE: "关联板块变化",
  NEW_LIMIT: "当日新涨停",
  RE_LIMIT: "再次涨停",
  TOUCH_NOT_CLOSE: "触板未封",
  STRUCTURE_BREAK: "结构破坏",
  RECOVERY: "结构恢复",
  PULLBACK: "结构回踩",
  RESTART_CANDIDATE: "二次启动候选",
  PLATFORM_BREAKOUT: "平台突破",
  RPS_IMPROVE: "强度改善",
  RPS_WEAKEN: "强度转弱",
  RISK_WORSENED: "风险升高",
  RISK_IMPROVED: "风险缓和",
  PRIMARY_EPISODE_INVALIDATED: "主跟踪段失效",
  LIMIT_DOWN: "收盘跌停",
};

const EXTRA_LABELS = {
  LOW: "低风险",
  MEDIUM: "中风险",
  HIGH: "高风险",
  EXTREME: "极高风险",
  UP: "上升趋势",
  DOWN: "下降趋势",
  SIDEWAYS: "震荡整理",
  FLAT: "走平",
  STRONG_UP: "强势上升",
  WEAK_UP: "温和上升",
  PULLBACK: "回踩整理",
  NORMAL: "正常",
  MODERATE: "轻度偏离",
  EXTENDED: "偏离较高",
  OVEREXTENDED: "高度偏离",
  COMPRESSED: "紧缩蓄势",
  EXPANDING: "扩张加速",
  SUPPORTED: "有效支持",
  NOT_SUPPORTED: "无独立支持",
  NO_SUPPORT: "无独立支持",
  QUALIFIED: "合格",
  NOT_QUALIFIED: "未达标",
  BULLISH: "偏强",
  BEARISH: "偏弱",
  NEUTRAL: "中性",
  BREAKOUT: "平台突破",
  BREAKOUT_ACTIVE: "突破活跃",
  PULLBACK_ACTIVE: "回踩观察",
  RECOVERY_ACTIVE: "修复观察",
  IMPULSE_ACTIVE: "脉冲活跃",
  EVALUATED: "已到期",
  PARTIAL_PENDING_REFRESH: "部分待刷新",
  INVALIDATED_PENDING_REFRESH: "待刷新",
  NOT_DUE: "未到期",
  HISTORY_UNAVAILABLE: "历史不可还原",
  NOT_COMPUTED: "待计算",
  ACTIVE: "活跃",
  PASS: "通过",
  FAIL: "未通过",
  NONE: "无",
  RECONCILED: "已对账",
  NON_PIT: "后验回看",
};

export function localizeText(value, fallback = "—") {
  if (value === null || value === undefined || value === "") return fallback;
  const raw = String(value);
  if (BOARDS[raw]) return BOARDS[raw];
  if (BOARD_KIND_LABELS[raw]) return BOARD_KIND_LABELS[raw];
  if (CHANGES[raw]) return CHANGES[raw];
  if (EXTRA_LABELS[raw]) return EXTRA_LABELS[raw];
  if (SCENARIO_LABELS[raw]) return SCENARIO_LABELS[raw];
  if (RULE_LABELS[raw]) return RULE_LABELS[raw];
  if (REASON_LABELS[raw]) return REASON_LABELS[raw];
  if (FINANCIAL_CHANGE_LABELS[raw]) return FINANCIAL_CHANGE_LABELS[raw];
  const mapped = statusLabel(raw);
  return mapped || raw;
}

export function formatUnsignedPct(value, digits = 2) {
  return formatPercent(value, { digits, signed: false });
}

export function formatPrice(value) {
  if (value === null || value === undefined || value === "") return "—";
  const num = Number(value);
  return Number.isFinite(num) ? num.toFixed(2) : String(value);
}

export function formatTrendMetric(value) {
  if (value === null || value === undefined || value === "") return "—";
  const raw = String(value);
  if (
    [
      "EXPIRED",
      "EVALUATED",
      "NOT_COMPUTED",
      "UNKNOWN",
      "NONE",
      "NOT_APPLICABLE",
    ].includes(raw)
  ) {
    return "—";
  }
  const num = Number(value);
  if (Number.isFinite(num)) return num.toFixed(2);
  return localizeText(raw);
}

export function stockDisplayName(row) {
  if (!row) return "—";
  const name = row.display_name ? String(row.display_name).trim() : "";
  return name || row.source_symbol || row.birth_symbol || "—";
}

export function formatAmountYuan(value) {
  if (value === null || value === undefined || value === "") return "—";
  const num = Number(value);
  if (!Number.isFinite(num)) return "—";
  const abs = Math.abs(num);
  if (abs >= 1e8) return `${(num / 1e8).toFixed(2)}亿`;
  if (abs >= 1e4) return `${(num / 1e4).toFixed(0)}万`;
  return `${formatInt(num)}元`;
}

export function formatSignedPct(value) {
  if (value === null || value === undefined || value === "") return "—";
  const num = Number(value);
  if (!Number.isFinite(num)) return "—";
  const pct = formatPercent(num);
  return num > 0 && !pct.startsWith("+") ? `+${pct}` : pct;
}

export function pctToneClass(value) {
  if (value === null || value === undefined || value === "") return "";
  const num = Number(value);
  if (!Number.isFinite(num) || num === 0) return "";
  return num > 0 ? "lu-up" : "lu-down";
}

export function riskToneClass(level) {
  if (level === "EXTREME" || level === "HIGH") return "lu-badge-danger";
  if (level === "MEDIUM") return "lu-badge-warn";
  if (level === "LOW") return "lu-badge-ok";
  return "";
}

export function createBadge(text, extraClass = "") {
  const span = document.createElement("span");
  span.className = `lu-badge ${extraClass}`.trim();
  span.textContent = text;
  return span;
}

/**
 * 通用宽屏弹窗（ESC / 点遮罩关闭，自动释放清理回调）
 */
export function openLimitUpModal({ title, wide = false, renderContent }) {
  const backdrop = document.createElement("div");
  backdrop.className = "modal-backdrop";

  const card = document.createElement("div");
  card.className = `modal-card ${wide ? "lu-modal-wide" : "lu-modal-medium"}`;
  card.setAttribute("role", "dialog");
  card.setAttribute("aria-modal", "true");

  const header = document.createElement("div");
  header.className = "modal-header";
  const titleEl = document.createElement("span");
  titleEl.textContent = title || "详情";
  const closeBtn = document.createElement("button");
  closeBtn.type = "button";
  closeBtn.className = "btn btn-sm";
  closeBtn.textContent = "关闭";
  header.append(titleEl, closeBtn);

  const body = document.createElement("div");
  body.className = "modal-body lu-modal-body";
  card.append(header, body);
  backdrop.append(card);

  let cleanup = null;
  const close = () => {
    window.removeEventListener("keydown", onKeyDown);
    if (typeof cleanup === "function") {
      try {
        cleanup();
      } catch {
        // 忽略清理异常
      }
    }
    backdrop.remove();
  };
  const onKeyDown = (e) => {
    if (e.key === "Escape") close();
  };
  closeBtn.onclick = close;
  backdrop.onclick = (e) => {
    if (e.target === backdrop) close();
  };
  window.addEventListener("keydown", onKeyDown);

  document.body.append(backdrop);
  if (typeof renderContent === "function") {
    cleanup = renderContent(body, { close });
  }
  return { close };
}

function createMetricTile(label, value, extraClass = "") {
  const tile = document.createElement("div");
  tile.className = "lu-metric-tile";
  const k = document.createElement("div");
  k.className = "lu-metric-k";
  k.textContent = label;
  const v = document.createElement("div");
  v.className = `lu-metric-v ${extraClass}`.trim();
  v.textContent = value ?? "—";
  tile.append(k, v);
  return tile;
}

function createSectionCard(title, extraRight = null) {
  const card = document.createElement("section");
  card.className = "lu-card";
  const head = document.createElement("div");
  head.className = "lu-card-head";
  const h = document.createElement("h4");
  h.className = "lu-card-title";
  h.textContent = title;
  head.append(h);
  if (extraRight) head.append(extraRight);
  const body = document.createElement("div");
  body.className = "lu-card-body";
  card.append(head, body);
  return { card, body };
}

function renderStreakBadge(event) {
  if (event.t0_streak_exact != null) {
    return event.t0_streak_exact <= 1
      ? createBadge("首板", "lu-badge-accent")
      : createBadge(`${event.t0_streak_exact}连板`, "lu-badge-danger");
  }
  if (event.t0_streak_lower_bound != null) {
    return createBadge(
      `≥${event.t0_streak_lower_bound}连板`,
      "lu-badge-danger",
    );
  }
  return null;
}

/**
 * 渲染平铺式 T0 样本详情（可用于右侧常驻面板，也可用于弹窗）
 */
export function mountEventDetail(
  container,
  {
    eventId,
    historyParams = null,
    highlightChanges = null,
    inModal = false,
    onExpandModal = null,
    signal = null,
  },
) {
  let localController = new AbortController();
  let chart = null;

  const destroy = () => {
    localController.abort();
    chart?.destroy();
    chart = null;
  };

  if (signal) {
    signal.addEventListener("abort", destroy, { once: true });
  }

  async function load(viewOverride = null) {
    localController.abort();
    chart?.destroy();
    chart = null;
    localController = new AbortController();
    const activeSignal = localController.signal;

    container.replaceChildren(
      createStatusView({ kind: "loading", title: "读取个股涨停详情…" }),
    );

    const viewMode = viewOverride || historyParams?.view || "RETROSPECTIVE";
    try {
      const result = await requestRead("/api/product/limit-up/event", {
        params: {
          limit_event_id: eventId,
          as_of: historyParams?.as_of ?? appState.tradeDate,
          ...(historyParams && {
            view: viewMode,
            research_date: historyParams.research_date ?? historyParams.as_of,
          }),
        },
        cache: false,
        signal: activeSignal,
      });
      if (activeSignal.aborted || signal?.aborted) return;

      const event = result.event;
      if (!event) {
        container.replaceChildren(
          createStatusView({
            kind: "empty",
            title:
              result.status === "HISTORY_UNAVAILABLE"
                ? "该样本的当时版本已无法还原"
                : "暂无该涨停样本详情",
          }),
        );
        return;
      }

      if (result.status === "WITHDRAWN") {
        container.replaceChildren(
          createStatusView({
            kind: "empty",
            title: `${event.source_symbol} · T0 ${event.t0_session} 已证撤回`,
            detail: "该涨停记录已按最新核验撤回。",
          }),
        );
        return;
      }

      const root = document.createElement("div");
      root.className = "lu-detail-root";

      // 1. 顶部标题与状态徽章栏
      const headBar = document.createElement("div");
      headBar.className = "lu-detail-header";

      const titleGroup = document.createElement("div");
      titleGroup.className = "lu-detail-title-group";
      const h3 = document.createElement("h3");
      h3.className = "lu-detail-title";
      h3.textContent = event.display_name
        ? `${event.display_name}（${event.source_symbol}）`
        : event.source_symbol;

      const badges = document.createElement("div");
      badges.className = "lu-badge-row";
      badges.append(createBadge(`T0 ${event.t0_session}`));
      if (event.board_at_t0) {
        badges.append(createBadge(localizeText(event.board_at_t0)));
      }
      const streakBadge = renderStreakBadge(event);
      if (streakBadge) badges.append(streakBadge);
      if (event.t0_one_word === "TRUE" || event.t0_one_word === true) {
        badges.append(createBadge("一字板", "lu-badge-warn"));
      }
      if (event.birth_platform_breakout) {
        badges.append(createBadge("平台突破", "lu-badge-accent"));
      }
      if (event.birth_trend_acceleration) {
        badges.append(createBadge("趋势加速", "lu-badge-accent"));
      }
      if (event.birth_d2_scenario) {
        badges.append(
          createBadge(localizeText(event.birth_d2_scenario), "lu-badge-accent"),
        );
      }
      if (event.birth_board_resonance) {
        badges.append(createBadge("板块共振", "lu-badge-ok"));
      }
      titleGroup.append(h3, badges);

      const actionGroup = document.createElement("div");
      actionGroup.className = "panel-tools";
      const openStockBtn = document.createElement("button");
      openStockBtn.type = "button";
      openStockBtn.className = "btn btn-sm btn-primary";
      openStockBtn.textContent = "打开个股研究";
      openStockBtn.onclick = () =>
        navigateToStock(event.source_symbol, {
          from: "limit-up",
          t0Date: event.t0_session,
          tradeDate: result.as_of,
        });

      if (!inModal && typeof onExpandModal === "function") {
        const expandBtn = document.createElement("button");
        expandBtn.type = "button";
        expandBtn.className = "btn btn-sm";
        expandBtn.textContent = "弹窗放大";
        expandBtn.onclick = () => onExpandModal(eventId, historyParams);
        actionGroup.append(expandBtn);
      }
      actionGroup.append(openStockBtn);
      headBar.append(titleGroup, actionGroup);
      root.append(headBar);

      // 若从「变化发现」进入，顶部高亮今日触发变化
      if (highlightChanges && highlightChanges.length) {
        const banner = document.createElement("div");
        banner.className = "lu-highlight-banner";
        banner.textContent = `今日触发变化：${highlightChanges
          .map((c) => localizeText(c))
          .join(" · ")}`;
        root.append(banner);
      }

      // 2. K 线图（同时展示均线 MA5/10/20/60 + 真实成交量柱状副图）
      const chartWrap = document.createElement("div");
      chartWrap.className = "lu-chart-box";
      const chartHost = document.createElement("div");
      chartHost.className = "lu-chart-canvas";
      chartWrap.append(chartHost);
      root.append(chartWrap);

      // 先挂载到 DOM 后初始化图表，确保拿到真实宽度
      container.replaceChildren(root);

      const chartEvents = [
        { time: event.t0_session, label: "T0", kind: "event" },
      ];
      for (const row of result.observations || []) {
        const kinds = [
          ...(row.event_change_kinds || []),
          ...(row.shared_change_kinds || []),
        ];
        if (kinds.includes("RESTART_CANDIDATE")) {
          chartEvents.push({
            time: row.trade_date,
            label: "二次启动",
            kind: "event",
          });
        } else if (kinds.includes("RE_LIMIT")) {
          chartEvents.push({
            time: row.trade_date,
            label: "再涨停",
            kind: "event",
          });
        } else if (kinds.includes("PULLBACK")) {
          chartEvents.push({
            time: row.trade_date,
            label: "回踩",
            kind: "event",
          });
        } else if (kinds.includes("RECOVERY")) {
          chartEvents.push({
            time: row.trade_date,
            label: "恢复",
            kind: "event",
          });
        }
      }

      chart = new StockPriceChart(chartHost, {
        showMA: { ma5: true, ma10: true, ma20: true, ma60: true },
        volumeMode: "volume",
      });

      const applyFallbackCandles = () => {
        if (!result.candles?.length || activeSignal.aborted) return;
        const coordinate = result.price_coordinate || "FORWARD_ADJUSTED";
        chart?.setSeries(
          adaptDailyTimeline(
            {
              price_coordinate: coordinate,
              points: result.candles.map((row) => ({
                session_date: row.session_date,
                qfq_bar_status: row.status || "TARGET_PRESENT",
                qfq_ohlc: {
                  open: row.qfq_open,
                  high: row.qfq_high,
                  low: row.qfq_low,
                  close: row.qfq_close,
                },
              })),
            },
            coordinate,
          ),
        );
        chart?.setOverlays({ zones: [], lines: [], events: chartEvents });
      };

      // 并行拉取完整日线轨迹（自带已存 MA5/10/20/60 与 RAW 成交量）
      requestRead("/api/preview/stock-timeline", {
        method: "POST",
        body: {
          symbol: event.source_symbol,
          target_session: result.as_of || appState.tradeDate,
          session_count: 180,
          price_coordinate: "FORWARD_ADJUSTED",
          compact: true,
        },
        priority: "high",
        domain: "stock-chart",
        tradeDate: result.as_of || appState.tradeDate,
        signal: activeSignal,
      })
        .then((timeline) => {
          if (activeSignal.aborted || signal?.aborted || !chart) return;
          const adapted = adaptDailyTimeline(timeline, "FORWARD_ADJUSTED");
          if (adapted?.bars?.length) {
            chart.setSeries(adapted);
            chart.setOverlays({ zones: [], lines: [], events: chartEvents });
          } else {
            applyFallbackCandles();
          }
        })
        .catch(() => {
          if (!activeSignal.aborted && !signal?.aborted) {
            applyFallbackCandles();
          }
        });

      // 3. 交易量价 + 涨停前强度/趋势/结构（两块直出，无底层噪音字段）
      const pre = result.pre_t0_inputs || {};
      const preFacts = pre.facts || {};
      const industry = pre.industry_support || null;

      const coreCard = createSectionCard("涨停量价与涨停前强度 / 结构");
      const grid = document.createElement("div");
      grid.className = "lu-metric-grid";
      grid.append(
        createMetricTile(
          "收盘 / 涨停价",
          event.raw_t0_close != null
            ? `${formatPrice(event.raw_t0_close)} / ${formatPrice(event.raw_limit_price)}`
            : "—",
        ),
        createMetricTile("成交额", formatAmountYuan(event.raw_amount)),
        createMetricTile("换手率", formatUnsignedPct(event.raw_turn)),
        createMetricTile(
          "20日放量倍数",
          event.t0_amount_ratio20 != null
            ? `${Number(event.t0_amount_ratio20).toFixed(2)}x`
            : "—",
        ),
        createMetricTile(
          "前5 / 20日涨幅",
          `${formatSignedPct(event.pre_ret5)} / ${formatSignedPct(event.pre_ret20)}`,
          pctToneClass(event.pre_ret20),
        ),
        createMetricTile(
          "20日价格位置",
          formatUnsignedPct(event.pre_position20),
        ),
        createMetricTile(
          "涨停前趋势 / 延伸",
          `${formatTrendMetric(preFacts.trend)} · ${formatTrendMetric(preFacts.extension)}`,
        ),
        createMetricTile(
          "涨停前 RPS5 / RPS20",
          `${preFacts.rps5 ?? "—"} / ${preFacts.rps20 ?? "—"}`,
        ),
        createMetricTile(
          "涨停前风险",
          localizeText(preFacts.risk_level),
          riskToneClass(preFacts.risk_level),
        ),
        createMetricTile(
          "行业独立支持",
          (() => {
            if (!industry) return "暂无";
            const st = industry.support_status || industry.status;
            const stLabel = localizeText(st);
            const isUnknown =
              !st || ["UNKNOWN", "NOT_COMPUTED", "NOT_EVALUABLE"].includes(st);
            if (isUnknown) return "暂无独立支持数据";
            const name =
              industry.primary_industry_name ||
              (industry.primary_industry_id &&
              !/^\d+$/.test(String(industry.primary_industry_id))
                ? industry.primary_industry_id
                : "");
            return name ? `${name} · ${stLabel}` : stLabel;
          })(),
        ),
      );
      coreCard.body.append(grid);

      if (preFacts.confirmed_reasons?.length) {
        const riskNote = document.createElement("div");
        riskNote.className = "lu-inline-note lu-down";
        riskNote.textContent = `涨停前风险提示：${preFacts.confirmed_reasons
          .map((r) => localizeText(r))
          .join("；")}`;
        coreCard.body.append(riskNote);
      }

      if (event.early_discovery_session) {
        const earlyNote = document.createElement("div");
        earlyNote.className = "lu-inline-note";
        earlyNote.textContent = `系统提前发现：${event.early_discovery_session}（早于涨停 ${event.early_discovery_age ?? "—"} 个交易日）`;
        coreCard.body.append(earlyNote);
      }
      root.append(coreCard.card);

      // 4. 催化与基本面简报（有干货直出，无干货一行带过）
      const assessment = result.assessment;
      const evidenceList = result.evidence || [];
      const companyReview = result.company_review;
      const financial = result.t0_fundamental;

      const hasCatalystContent = Boolean(
        assessment?.summary ||
        evidenceList.length ||
        companyReview?.summary ||
        financial?.valuation?.current?.pe_ttm != null,
      );

      if (hasCatalystContent) {
        const catCard = createSectionCard("催化逻辑与基本面简报");
        if (assessment?.summary) {
          const p = document.createElement("p");
          p.className = "lu-prose";
          p.textContent = assessment.summary;
          catCard.body.append(p);
        }
        if (assessment?.counterpoints) {
          const cp = document.createElement("div");
          cp.className = "lu-inline-note";
          cp.textContent = `反证 / 风险：${assessment.counterpoints}`;
          catCard.body.append(cp);
        }
        if (companyReview?.summary) {
          const p2 = document.createElement("p");
          p2.className = "lu-prose";
          p2.textContent = `公司基本面：${companyReview.summary}`;
          catCard.body.append(p2);
        }
        if (financial?.valuation?.current) {
          const v = financial.valuation.current;
          const valParts = [
            v.pe_ttm != null ? `PE(TTM) ${Number(v.pe_ttm).toFixed(1)}` : null,
            v.pb_mrq != null ? `PB ${Number(v.pb_mrq).toFixed(2)}` : null,
            v.ps_ttm != null ? `PS ${Number(v.ps_ttm).toFixed(2)}` : null,
          ].filter(Boolean);
          if (valParts.length) {
            const vLine = document.createElement("div");
            vLine.className = "lu-inline-note";
            vLine.textContent = `T0 当日估值：${valParts.join(" · ")}`;
            catCard.body.append(vLine);
          }
        }
        if (evidenceList.length) {
          const evLinks = document.createElement("div");
          evLinks.className = "lu-evidence-links";
          for (const ev of evidenceList.slice(0, 5)) {
            const item = document.createElement("div");
            item.className = "lu-evidence-item";
            const text = document.createElement("span");
            text.textContent = ev.event_title || ev.title || ev.supports_fact;
            item.append(text);
            if (ev.url && /^https?:\/\//.test(ev.url)) {
              const a = document.createElement("a");
              a.className = "link-btn";
              a.href = ev.url;
              a.target = "_blank";
              a.rel = "noopener noreferrer";
              a.textContent = "查看原文";
              item.append(a);
            }
            evLinks.append(item);
          }
          catCard.body.append(evLinks);
        }
        root.append(catCard.card);
      } else {
        const quietLine = document.createElement("div");
        quietLine.className = "lu-quiet-strip";
        quietLine.textContent = `催化状态：${localizeText(assessment?.review_status || "NOT_SELECTED")}（暂无已保存催化原文）`;
        root.append(quietLine);
      }

      // 5. T+1 ~ T+30 路径结局紧凑横表（彻底干掉 6 个冗余折叠条）
      if (result.outcomes && result.outcomes.length) {
        const outCard = createSectionCard("涨停后路径表现（T+1 ~ T+30）");
        const table = document.createElement("table");
        table.className = "data-table lu-compact-table";
        table.innerHTML = `<thead><tr>
          <th>期限</th>
          <th>到期日</th>
          <th>状态</th>
          <th class="num">收盘收益</th>
          <th class="num">最大涨 / 跌</th>
          <th class="num">最大回撤</th>
          <th class="num">超额(市/行)</th>
          <th class="num">再涨停</th>
        </tr></thead>`;
        const tbody = document.createElement("tbody");
        for (const row of result.outcomes) {
          const tr = document.createElement("tr");
          const isPending =
            row.status === "NOT_DUE" || row.status === "NOT_COMPUTED";
          if (isPending) tr.className = "lu-row-muted";

          const statusText = localizeText(row.status);
          const endRet =
            row.end_return != null ? formatSignedPct(row.end_return) : "—";
          const mfeMae =
            row.mfe != null || row.mae != null
              ? `${formatSignedPct(row.mfe)} / ${formatSignedPct(row.mae)}`
              : "—";
          const mdd = row.mdd != null ? formatUnsignedPct(row.mdd) : "—";
          const excessText =
            row.market_excess != null || row.sector_excess != null
              ? `${formatSignedPct(row.market_excess)} / ${formatSignedPct(row.sector_excess)}`
              : "—";
          const relimitText =
            row.relimit_count != null
              ? `${row.relimit_count}次`
              : row.ever_relimit === true
                ? "有"
                : row.ever_relimit === false
                  ? "无"
                  : "—";

          tr.innerHTML = `
            <td>T+${row.horizon}</td>
            <td>${row.due_session || "待定"}</td>
            <td>${statusText}</td>
            <td class="num ${pctToneClass(row.end_return)}">${endRet}</td>
            <td class="num">${mfeMae}</td>
            <td class="num">${mdd}</td>
            <td class="num">${excessText}</td>
            <td class="num">${relimitText}</td>
          `;
          tbody.append(tr);
        }
        table.append(tbody);
        outCard.body.append(table);
        root.append(outCard.card);
      }

      // 6. 后续每日观察（仅当有观察记录时渲染精简表，不再生成多张折叠卡）
      const observations = result.observations || [];
      if (observations.length) {
        const obsCard = createSectionCard(
          `后续每日跟踪（共 ${observations.length} 个交易日）`,
        );
        const table = document.createElement("table");
        table.className = "data-table lu-compact-table";
        table.innerHTML = `<thead><tr>
          <th>日期 (日龄)</th>
          <th class="num">单日涨跌</th>
          <th class="num">自T0累计</th>
          <th>趋势 / RPS20 / 风险</th>
          <th>触发变化</th>
        </tr></thead>`;
        const tbody = document.createElement("tbody");
        for (const row of [...observations].reverse()) {
          const tr = document.createElement("tr");
          const dc = row.daily_context || {};
          const ctxText = [
            dc.trend && formatTrendMetric(dc.trend) !== "—"
              ? formatTrendMetric(dc.trend)
              : null,
            dc.rps20 != null ? `RPS20:${dc.rps20}` : null,
            dc.risk_level ? localizeText(dc.risk_level) : null,
          ]
            .filter(Boolean)
            .join(" · ");
          const changeTags = [
            ...(row.event_change_kinds || []),
            ...(row.shared_change_kinds || []),
          ].map((k) => localizeText(k));
          if (row.restart_anchor_id != null) {
            changeTags.push(`二次启动(回踩${row.restart_pullback_session})`);
          }
          tr.innerHTML = `
            <td>${row.trade_date} (T+${row.age})</td>
            <td class="num ${pctToneClass(row.day_return)}">${formatSignedPct(row.day_return)}</td>
            <td class="num ${pctToneClass(row.return_since_t0)}">${formatSignedPct(row.return_since_t0)}</td>
            <td>${ctxText || "—"}</td>
            <td>${changeTags.join("、") || "—"}</td>
          `;
          tbody.append(tr);
        }
        table.append(tbody);
        obsCard.body.append(table);
        root.append(obsCard.card);
      }
    } catch (error) {
      if (!activeSignal.aborted && !signal?.aborted) {
        container.replaceChildren(
          createStatusView({
            kind: "error",
            title: "个股涨停详情读取失败",
            detail: error.message,
            actionLabel: "重试",
            onAction: () => load(viewMode),
          }),
        );
      }
    }
  }

  load();
  return { destroy };
}
