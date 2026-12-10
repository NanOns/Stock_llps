/**
 * 市场总览页面：整合「今日变化」与「市场详情」双标签。
 * 首页严格遵守板块上限 15、独立个股上限 30、不混正式与来源分母。
 */

import { renderDataTable } from "../../components/data-table.js";
import { createEvidenceBlock } from "../../components/evidence.js";
import { createStatusView } from "../../components/status-view.js";
import { createTabBar } from "../../components/tabs.js";
import { requestRead } from "../../core/api.js";
import {
  changeToneClass,
  displayBoardName,
  displayStockCode,
  displayStockName,
  formatInt,
  formatPercent,
  formatPercentagePoint,
  formatRankScore,
  formatRatio,
  formatRawPrice,
  normalizeSourceSymbol,
} from "../../core/format.js";
import {
  boardKindLabel,
  localizeBusinessText,
  marketClassLabel,
  reasonLabel,
  riskLabel,
  scenarioLabel,
  statusLabel,
  statusTagClass,
} from "../../core/labels.js";
import {
  navigateTo,
  navigateToSector,
  navigateToStock,
} from "../../core/router.js";
import { appState } from "../../core/state.js";
import {
  fetchMarketSummary,
  fetchOverviewTopSectors,
  fetchOverviewTopStocks,
} from "./data.js";

export function mount(root, routeContext) {
  let destroyed = false;
  let activeCtrl = null;
  const state = {
    tab: routeContext.params.tab === "detail" ? "detail" : "changes",
    market: null,
    sectors: null,
    stocks: null,
    errors: {},
  };

  root.innerHTML = "";
  const header = document.createElement("div");
  header.className = "page-header";

  const left = document.createElement("div");
  left.className = "page-header-left";
  const title = document.createElement("h1");
  title.className = "page-title";
  title.textContent = "市场总览";

  const tabBar = createTabBar({
    tabs: [
      { id: "changes", label: "今日变化" },
      { id: "detail", label: "市场详情" },
    ],
    activeId: state.tab,
    onChange: (id) => {
      state.tab = id;
      renderBody();
    },
  });
  left.append(title, tabBar.el);

  const quickLinks = document.createElement("div");
  quickLinks.className = "panel-tools";
  const focusBtn = document.createElement("button");
  focusBtn.type = "button";
  focusBtn.className = "btn btn-sm";
  focusBtn.textContent = "前往持续跟踪 →";
  focusBtn.addEventListener("click", () =>
    navigateTo("focus", { tab: "tracking" }),
  );
  quickLinks.appendChild(focusBtn);
  const limitLink = document.createElement("button");
  limitLink.type = "button";
  limitLink.className = "btn btn-sm";
  limitLink.hidden = true;
  limitLink.onclick = () =>
    navigateTo("limit-up", { tradeDate: appState.tradeDate });
  quickLinks.append(limitLink);

  header.append(left, quickLinks);

  const bodyHost = document.createElement("div");
  bodyHost.className = "overview-body";
  root.append(header, bodyHost);

  function renderIndicesStrip(market) {
    const strip = document.createElement("div");
    strip.className = "index-strip";
    const obs =
      market?.index_observations?.indices ||
      market?.index_observations?.items ||
      market?.index_observations ||
      [];
    const list = Array.isArray(obs) ? obs : [];
    if (list.length === 0) {
      strip.appendChild(
        createStatusView({
          kind: "unknown",
          inline: true,
          title: "指数数据未返回或该日期无已存指数观察",
        }),
      );
      return strip;
    }
    for (const idx of list) {
      const card = document.createElement("div");
      card.className = "index-card";
      const pct =
        idx.ret1_fraction ?? idx.pct_chg ?? idx.return_1d ?? idx.change_pct;
      const tone = changeToneClass(pct);

      const top = document.createElement("div");
      top.className = "index-card-name";
      top.textContent =
        idx.display_name ||
        idx.index_name ||
        idx.name ||
        idx.official_code ||
        idx.source_symbol ||
        "指数";

      const mid = document.createElement("div");
      mid.className = `index-card-val mono ${tone}`;
      mid.textContent = formatRawPrice(
        idx.close_points ?? idx.close ?? idx.close_price,
      );

      const bot = document.createElement("div");
      bot.className = `index-card-pct mono ${tone}`;
      // ret1_fraction / raw_pct_chg 均为小数比例，显式按比例格式化，不按数值大小猜测单位
      bot.textContent = formatPercent(pct, {
        alreadyPercent: false,
      });

      card.append(top, mid, bot);
      strip.appendChild(card);
    }
    return strip;
  }

  function renderAxesStrip(market) {
    const strip = document.createElement("div");
    strip.className = "metric-strip";

    const axes = market?.market_axes || {};
    const fb = market?.formal_market_breadth || {};
    const risk = market?.market_risk || {};
    const env = market?.environment_display || {};

    const fbVal =
      fb.breadth_value !== undefined && fb.breadth_value !== null
        ? `${formatPercent(fb.breadth_value)}（${marketClassLabel(fb.classification)}）`
        : statusLabel(fb.status || "UNKNOWN");
    const fbDelta =
      fb.breadth_change?.delta !== undefined &&
      fb.breadth_change?.delta !== null
        ? ` · 较前日 ${formatPercent(fb.breadth_change.delta)}`
        : "";
    const fbSub = `可评 ${formatInt(fb.n_eligible)} / ${formatInt(fb.n_t)}（未知 ${formatInt(fb.unknown_count)}）${fbDelta}`;

    const srcRawVal =
      market?.metric?.exact?.display_decimal_12dp ??
      axes.breadth?.exact?.display_decimal_12dp ??
      market?.metric?.decimal;
    const srcVal =
      srcRawVal !== undefined && srcRawVal !== null
        ? `${formatPercent(srcRawVal)}（${marketClassLabel(axes.breadth?.classification)}）`
        : marketClassLabel(axes.breadth?.classification);
    const srcSub = `可评 ${formatInt(market?.denominator?.N_eligible ?? axes.breadth?.assessable_count)} / ${formatInt(market?.denominator?.N_source ?? axes.breadth?.source_pool_count)} · 来源固定池对照`;

    const partRatio =
      axes.participation?.metric?.exact?.display_decimal_12dp ??
      axes.participation?.median_amount_ratio20;
    const partCode =
      axes.participation?.status === "NOT_COMPUTED"
        ? "NOT_COMPUTED"
        : axes.participation?.classification || axes.participation?.status;
    const partClass = marketClassLabel(partCode);
    const partVal =
      partRatio !== undefined && partRatio !== null
        ? `${formatRatio(partRatio)}（${partClass}）`
        : partClass;
    const partSub = "20日额比中位数 · RAW 成交额口径";

    const dispLabel =
      env.displayed_label ||
      env.display_label ||
      axes.composite?.classification;
    const pendingTag =
      env.display_status === "HYSTERESIS_PENDING" && env.pending_label
        ? `（待切${marketClassLabel(env.pending_label)}）`
        : "";
    const envVal = `${marketClassLabel(dispLabel)}${pendingTag}`;
    const trendCls = env.axes?.trend || axes.trend?.classification;
    const envSub = `趋势 ${marketClassLabel(trendCls)}${env.raw_label ? ` · 原始判定 ${marketClassLabel(env.raw_label)}` : ""}`;

    const presRatio = axes.pressure?.exact?.display_decimal_12dp;
    const presClass = marketClassLabel(
      axes.pressure?.classification || axes.pressure?.status,
    );
    const presVal =
      presRatio !== undefined && presRatio !== null
        ? `${formatPercent(presRatio, { signed: false })}（${presClass}）`
        : presClass;
    const presFrac = axes.pressure?.exact?.fraction;
    const presSub = presFrac
      ? `跌停占比 ${presFrac} · 可评 ${formatInt(risk.axes?.pressure?.known_count ?? axes.pressure?.research_pool_count)}`
      : "合法限价制度口径";

    const rAxes = risk.axes || {};
    const pTxt = marketClassLabel(
      rAxes.pressure?.classification || axes.pressure?.classification,
    );
    const bTxt = marketClassLabel(
      rAxes.breadth?.classification || axes.breadth?.classification,
    );
    const paTxt = marketClassLabel(
      rAxes.participation?.classification || axes.participation?.classification,
    );
    const riskVal = `压力${pTxt} · 宽度${bTxt}`;
    const riskSub = `参与${paTxt} · 综合环境 ${marketClassLabel(dispLabel)}`;

    const cards = [
      ["正式研究池宽度", fbVal, fbSub],
      ["来源池宽度对照", srcVal, srcSub],
      ["成交参与", partVal, partSub],
      ["趋势与综合环境", envVal, envSub],
      ["市场压力", presVal, presSub],
      ["市场风险摘要", riskVal, riskSub],
    ];

    for (const [label, val, sub] of cards) {
      const card = document.createElement("div");
      card.className = "metric-card";
      const l = document.createElement("div");
      l.className = "metric-label";
      l.textContent = label;
      const v = document.createElement("div");
      v.className = "metric-value";
      v.textContent = val;
      const s = document.createElement("div");
      s.className = "metric-sub";
      s.title = sub;
      s.textContent = sub;
      card.append(l, v, s);
      strip.appendChild(card);
    }
    return strip;
  }

  let marketSlot = null;
  let sectorsSlot = null;
  let stocksSlot = null;

  function renderMarketSection() {
    if (!marketSlot) return;
    marketSlot.innerHTML = "";
    if (state.errors.market && !state.market) {
      marketSlot.appendChild(
        createStatusView({
          kind: "error",
          title: "市场摘要加载失败",
          detail: state.errors.market.message,
          actionLabel: "重试",
          onAction: loadAll,
        }),
      );
    } else if (state.market) {
      marketSlot.append(
        renderIndicesStrip(state.market),
        renderAxesStrip(state.market),
      );
    } else {
      marketSlot.appendChild(
        createStatusView({ kind: "loading", title: "正在加载市场概况…" }),
      );
    }
  }

  function renderSectorsSection() {
    if (!sectorsSlot) return;
    sectorsSlot.innerHTML = "";
    // 左：今日变化板块（仅真实变化，上限15，不以静态排名补满）
    const secPanel = document.createElement("div");
    secPanel.className = "panel";
    const secHeader = document.createElement("div");
    secHeader.className = "panel-header";
    const secStatus = state.sectors?.native?.status || "";
    const secTotal = Number(
      state.sectors?.native?.total_count ?? state.sectors?.native?.total ?? 0,
    );
    secHeader.innerHTML = `<h3 class="panel-title">今日真实变化板块（${secTotal > 0 ? `共${secTotal}个 · 上限15` : "上限15"}）</h3>`;
    const secMore = document.createElement("button");
    secMore.type = "button";
    secMore.className = "btn btn-sm";
    secMore.textContent = "全部板块 →";
    secMore.addEventListener("click", () => navigateTo("sectors"));
    secHeader.appendChild(secMore);
    const secBody = document.createElement("div");
    secPanel.append(secHeader, secBody);

    const secItems = (state.sectors?.native?.items || []).slice(0, 15);
    const secNotComputed = secStatus === "NOT_COMPUTED";
    renderDataTable(secBody, {
      loading: !state.sectors && !state.errors.sectors,
      rows: secItems,
      maxHeight: "360px",
      emptyState: {
        kind: state.errors.sectors
          ? "error"
          : secNotComputed
            ? "not_computed"
            : "empty",
        title: state.errors.sectors
          ? "板块变化读取失败"
          : secNotComputed
            ? "该日期尚未计算正式板块事实"
            : "已完成 · 当日无真实变化板块",
        detail:
          state.errors.sectors?.message ||
          state.sectors?.native?.reason ||
          (secNotComputed
            ? "请切换至已完成正式业务日。"
            : "仅展示真实状态跃迁、轮动/PULSE或资格变化板块，不拿静态高RS5排名补满；可点击「全部板块」查看全目录。"),
      },
      columns: [
        {
          key: "name",
          label: "板块名称",
          sticky: true,
          render: (b) => {
            const btn = document.createElement("button");
            btn.type = "button";
            btn.className = "link-btn";
            btn.textContent = displayBoardName(b);
            btn.addEventListener("click", () =>
              navigateToSector(b.board_kind, b.board_id, { from: "overview" }),
            );
            return btn;
          },
        },
        {
          key: "change",
          label: "变化依据",
          render: (b) => {
            const reasons = Array.isArray(b.change_reasons)
              ? b.change_reasons
              : [];
            return reasons.length > 0
              ? reasons
                  .slice(0, 2)
                  .map((r) => localizeBusinessText(r))
                  .join(" / ")
              : boardKindLabel(b.board_kind);
          },
        },
        {
          key: "rs5",
          label: "5日强度位次(RS5)",
          numeric: true,
          render: (b) =>
            formatRankScore(b.rs5_pct ?? b.rs5_rank_pct ?? b.rs5_percentile),
        },
        {
          key: "dq5",
          label: "动量变化(DQ5)",
          numeric: true,
          render: (b) => formatPercentagePoint(b.dq5 ?? b.dq5_delta),
        },
        {
          key: "breadth",
          label: "20日均线宽度(MA20)",
          numeric: true,
          render: (b) =>
            formatPercent(
              b.ma20_width ??
                b.breadth ??
                b.ma20_breadth_ratio ??
                b.breadth_ratio,
              {
                signed: false,
              },
            ),
        },
        {
          key: "risk",
          label: "风险",
          render: (b) => {
            const lv = b.exhaustion_level || b.risk_level || "UNKNOWN";
            const tag = document.createElement("span");
            tag.className = statusTagClass(lv);
            tag.textContent = riskLabel(lv);
            return tag;
          },
        },
      ],
      onRowClick: (b) =>
        navigateToSector(b.board_kind, b.board_id, { from: "overview" }),
    });
    sectorsSlot.appendChild(secPanel);
  }

  function renderStocksSection() {
    if (!stocksSlot) return;
    stocksSlot.innerHTML = "";
    // 右：今日真实变化个股（独立去重，上限30，不以静态Priority补满）
    const stkPanel = document.createElement("div");
    stkPanel.className = "panel";
    const stkHeader = document.createElement("div");
    stkHeader.className = "panel-header";
    const stkChangeBlock = state.stocks?.today_changes || null;
    const stkStatus = stkChangeBlock?.status || state.stocks?.status || "";
    const stkTotal = Number(stkChangeBlock?.total ?? 0);
    stkHeader.innerHTML = `<h3 class="panel-title">今日真实变化个股（${stkTotal > 0 ? `共${stkTotal}只 · ` : ""}独立去重上限30）</h3>`;
    const stkMore = document.createElement("button");
    stkMore.type = "button";
    stkMore.className = "btn btn-sm";
    stkMore.textContent = "全市场排序 →";
    stkMore.addEventListener("click", () =>
      navigateTo("stocks", { tab: "ranking" }),
    );
    stkHeader.appendChild(stkMore);
    const stkBody = document.createElement("div");
    stkPanel.append(stkHeader, stkBody);

    const rawStocks =
      stkChangeBlock?.items ||
      state.stocks?.r04_formal_summary?.stock_priority?.items ||
      [];
    // 严格按规范证券代码独立去重并限制上限 30
    const seen = new Set();
    const uniqueStocks = [];
    for (const s of rawStocks) {
      const sym = normalizeSourceSymbol(s);
      if (!sym || seen.has(sym)) continue;
      seen.add(sym);
      uniqueStocks.push(s);
      if (uniqueStocks.length >= 30) break;
    }
    const stkNotComputed = stkStatus === "NOT_COMPUTED";

    renderDataTable(stkBody, {
      loading: !state.stocks && !state.errors.stocks,
      rows: uniqueStocks,
      maxHeight: "360px",
      emptyState: {
        kind: state.errors.stocks
          ? "error"
          : stkNotComputed
            ? "not_computed"
            : "empty",
        title: state.errors.stocks
          ? "个股变化读取失败"
          : stkNotComputed
            ? "该日期尚未计算正式个股研究事实"
            : "已完成 · 当日无真实变化个股",
        detail:
          state.errors.stocks?.message ||
          (stkNotComputed
            ? "请切换至已完成正式业务日。"
            : "仅展示当日正式 Radar 变化、D2 状态迁移、正式准入或材料级结构变化的独立个股，不拿静态高 Priority 补满；可点击「全市场排序」查看完整榜单。"),
      },
      columns: [
        {
          key: "name",
          label: "证券名称 / 代码",
          sticky: true,
          render: (s) => {
            const sym = normalizeSourceSymbol(s);
            const wrap = document.createElement("div");
            const btn = document.createElement("button");
            btn.type = "button";
            btn.className = "link-btn";
            btn.textContent = displayStockName(s);
            btn.addEventListener("click", () =>
              navigateToStock(sym, { from: "overview" }),
            );
            const code = document.createElement("span");
            code.className = "text-muted mono text-sm";
            code.style.marginLeft = "6px";
            code.textContent = displayStockCode(s);
            wrap.append(btn, code);
            return wrap;
          },
        },
        {
          key: "close",
          label: "未复权收",
          numeric: true,
          render: (s) => formatRawPrice(s.raw_close ?? s.close),
        },
        {
          key: "pct",
          label: "涨跌",
          numeric: true,
          render: (s) => {
            const v = s.raw_pct_chg ?? s.pct_chg ?? s.return_1d;
            const sp = document.createElement("span");
            sp.className = changeToneClass(v);
            // 后端 raw_pct_chg=(close-preclose)/preclose 明确为小数比例
            sp.textContent = formatPercent(v, {
              alreadyPercent: false,
            });
            return sp;
          },
        },
        {
          key: "scenario",
          label: "正式场景",
          render: (s) =>
            scenarioLabel(s.primary_scenario || s.scenario_type || "NONE"),
        },
        {
          key: "risk",
          label: "风险",
          render: (s) => {
            const lv = s.risk_level || s.stock_risk_level || "UNKNOWN";
            const tag = document.createElement("span");
            tag.className = statusTagClass(lv);
            const acuteReasons = Array.isArray(s.acute_shock_confirmed_reasons)
              ? s.acute_shock_confirmed_reasons
              : [];
            tag.textContent =
              acuteReasons.length > 0
                ? `${riskLabel(lv)}·${reasonLabel(acuteReasons[0])}`
                : riskLabel(lv);
            if (acuteReasons.length > 0) {
              tag.title = `急性量价冲击：${acuteReasons.map((r) => reasonLabel(r)).join("；")}`;
            }
            return tag;
          },
        },
      ],
      onRowClick: (s) =>
        navigateToStock(normalizeSourceSymbol(s), { from: "overview" }),
    });
    stocksSlot.appendChild(stkPanel);
  }

  function renderChangesTab() {
    marketSlot = document.createElement("div");
    // 双栏榜单：左板块（≤15），右独立个股（≤30）
    const grid = document.createElement("div");
    grid.className = "overview-boards-grid";
    sectorsSlot = document.createElement("div");
    stocksSlot = document.createElement("div");
    grid.append(sectorsSlot, stocksSlot);
    bodyHost.append(marketSlot, grid);
    renderMarketSection();
    renderSectorsSection();
    renderStocksSection();
  }

  function renderDetailTab() {
    const m = state.market;
    if (!m) {
      bodyHost.appendChild(
        createStatusView({ kind: "loading", title: "正在加载市场详情…" }),
      );
      return;
    }
    bodyHost.append(renderIndicesStrip(m), renderAxesStrip(m));

    const ladder = m.limit_up_ladder || {};
    const ladderText = Array.isArray(ladder.exact_ladder)
      ? ladder.exact_ladder.map((x) => `${x.boards}板:${x.count}家`).join(" / ")
      : "—";
    const panel = document.createElement("div");
    panel.className = "panel";
    panel.innerHTML =
      '<div class="panel-header"><h3 class="panel-title">涨跌停梯队与市场口径明细</h3></div>';
    const pb = document.createElement("div");
    pb.className = "panel-body";
    pb.appendChild(
      createEvidenceBlock({
        summary: "市场四轴、涨跌停可判定性与分母口径（展开查看）",
        open: true,
        rows: [
          [
            "研究日期 / 截止",
            `${m.target_session || appState.tradeDate} / ${m.research_cutoff || "—"}`,
          ],
          ["市场总体状态", statusLabel(m.status)],
          [
            "正式宽度可评分母",
            `${formatInt(m.formal_market_breadth?.n_eligible)} / ${formatInt(m.formal_market_breadth?.n_t)}`,
          ],
          [
            "来源固定池分母",
            `${formatInt(m.denominator?.N_eligible)} / ${formatInt(m.denominator?.N_source)}`,
          ],
          [
            "封板涨停 / 首板 / 一字板",
            `${formatInt(ladder.close_limit_up_count)} / ${formatInt(ladder.first_board_count)} / ${formatInt(ladder.one_word_limit_up_count)}`,
          ],
          [
            "炸板（触及涨停未封）",
            formatInt(ladder.touched_limit_up_not_closed_count),
          ],
          ["最高精确连板高度", `${formatInt(ladder.max_exact_boards)} 板`],
          ["连板梯队分布", ladderText],
          ["PIT 时态", statusLabel(m.pit_status)],
          [
            "价格坐标",
            m.price_coordinate === "FORWARD_ADJUSTED"
              ? "前复权（QFQ）"
              : "未复权（RAW）",
          ],
        ],
      }),
    );
    panel.appendChild(pb);
    bodyHost.appendChild(panel);
  }

  function renderBody() {
    bodyHost.innerHTML = "";
    marketSlot = null;
    sectorsSlot = null;
    stocksSlot = null;
    if (state.tab === "detail") {
      renderDetailTab();
    } else {
      renderChangesTab();
    }
  }

  function loadAll() {
    if (!appState.tradeDate) return;
    if (activeCtrl) activeCtrl.abort();
    activeCtrl = new AbortController();
    const { signal } = activeCtrl;
    const gen = appState.dateGeneration;
    const tradeDate = appState.tradeDate;
    limitLink.hidden = true;

    state.market = null;
    state.sectors = null;
    state.stocks = null;
    state.errors = {};
    renderBody();

    requestRead("/api/product/limit-up/daily", {
      params: { target_session: tradeDate, limit: 1 },
      domain: "limit-up",
      tradeDate,
      cache: false,
      signal,
    })
      .then((result) => {
        const count = result.coverage?.confirmed_total;
        if (
          destroyed ||
          signal.aborted ||
          gen !== appState.dateGeneration ||
          !(count > 0)
        )
          return;
        limitLink.textContent = `已确认涨停 ${count} 只`;
        limitLink.hidden = false;
      })
      .catch(() => {
        // 专题未就绪时继续显示现役市场总览。
      });

    // 三块独立并发拉取，各自到达即局部渲染，不再互相等待阻塞首屏
    fetchMarketSummary({ tradeDate, signal })
      .then((val) => {
        if (destroyed || gen !== appState.dateGeneration) return;
        state.market = val;
        if (state.tab === "detail") renderBody();
        else renderMarketSection();
      })
      .catch((err) => {
        if (destroyed || gen !== appState.dateGeneration) return;
        if (err?.name === "AbortError") return;
        state.errors.market = err;
        if (state.tab === "detail") renderBody();
        else renderMarketSection();
      });

    fetchOverviewTopSectors({ tradeDate, signal })
      .then((val) => {
        if (destroyed || gen !== appState.dateGeneration) return;
        state.sectors = val;
        if (state.tab === "changes") renderSectorsSection();
      })
      .catch((err) => {
        if (destroyed || gen !== appState.dateGeneration) return;
        if (err?.name === "AbortError") return;
        state.errors.sectors = err;
        if (state.tab === "changes") renderSectorsSection();
      });

    fetchOverviewTopStocks({ tradeDate, signal })
      .then((val) => {
        if (destroyed || gen !== appState.dateGeneration) return;
        state.stocks = val;
        if (state.tab === "changes") renderStocksSection();
      })
      .catch((err) => {
        if (destroyed || gen !== appState.dateGeneration) return;
        if (err?.name === "AbortError") return;
        state.errors.stocks = err;
        if (state.tab === "changes") renderStocksSection();
      });
  }

  loadAll();

  return {
    updateContext(nextCtx) {
      const nextTab = nextCtx?.params?.tab === "detail" ? "detail" : "changes";
      if (nextTab !== state.tab) {
        state.tab = nextTab;
        tabBar.setActive(nextTab, { silent: true });
        renderBody();
      }
    },
    onDateChanged() {
      loadAll();
    },
    unmount() {
      destroyed = true;
      if (activeCtrl) activeCtrl.abort();
    },
  };
}
