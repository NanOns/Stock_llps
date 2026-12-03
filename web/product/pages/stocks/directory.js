/**
 * 个股研究：全市场排序与今日变化列表渲染器。
 */

import { renderDataTable } from "../../components/data-table.js";
import {
  changeToneClass,
  displayStockCode,
  displayStockName,
  formatAmountCny,
  formatInt,
  formatPercent,
  formatRankScore,
  formatRawPrice,
  normalizeSourceSymbol,
} from "../../core/format.js";
import {
  reasonLabel,
  riskLabel,
  scenarioLabel,
  statusLabel,
  statusTagClass,
} from "../../core/labels.js";

export function renderStockDirectory(
  container,
  {
    rows = [],
    total = 0,
    page = 1,
    pageSize = 50,
    loading = false,
    error = null,
    selectedSymbol = null,
    onOpenStock,
    onPageChange,
    onRetry,
  },
) {
  if (error) {
    renderDataTable(container, {
      loading: false,
      rows: [],
      emptyState: {
        kind: "error",
        title: "个股研究列表读取失败",
        detail: error.message || "请稍后重试",
        actionLabel: "重试",
        onAction: onRetry,
      },
    });
    return;
  }

  const columns = [
    {
      key: "rank",
      label: "排名",
      numeric: true,
      width: "66px",
      render: (r) => {
        if (r.priority_rank !== undefined && r.priority_rank !== null) {
          return `#${r.priority_rank}`;
        }
        return statusLabel(r.priority_status || r.status);
      },
    },
    {
      key: "name",
      label: "证券名称 / 代码",
      sticky: true,
      width: "180px",
      render: (r) => {
        const sym = normalizeSourceSymbol(r);
        const wrap = document.createElement("div");
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = "link-btn";
        btn.textContent = displayStockName(r);
        btn.addEventListener("click", () => onOpenStock(sym, r));
        const code = document.createElement("span");
        code.className = "text-muted mono text-sm";
        code.style.marginLeft = "6px";
        code.textContent = displayStockCode(r);
        wrap.append(btn, code);
        return wrap;
      },
    },
    {
      key: "close",
      label: "未复权收",
      numeric: true,
      render: (r) => formatRawPrice(r.raw_close ?? r.close),
    },
    {
      key: "pct",
      label: "涨跌幅",
      numeric: true,
      render: (r) => {
        const v = r.raw_pct_chg ?? r.pct_chg ?? r.return_1d;
        const span = document.createElement("span");
        span.className = changeToneClass(v);
        // 后端 raw_pct_chg=(close-preclose)/preclose 明确为小数比例
        span.textContent = formatPercent(v, {
          alreadyPercent: false,
        });
        return span;
      },
    },
    {
      key: "scenario",
      label: "正式场景",
      render: (r) => {
        const code = r.primary_scenario || r.scenario_type || r.scenario;
        const tag = document.createElement("span");
        tag.className = code && code !== "NONE" ? "tag tag-accent" : "tag";
        tag.textContent = scenarioLabel(code || "NONE");
        return tag;
      },
    },
    {
      key: "priority_status",
      label: "排序状态",
      render: (r) => {
        const st = r.priority_status || r.status || "UNKNOWN";
        const tag = document.createElement("span");
        tag.className = statusTagClass(st);
        tag.textContent = statusLabel(st);
        return tag;
      },
    },
    {
      key: "rps20",
      label: "RPS20",
      numeric: true,
      render: (r) => formatRankScore(r.rps20 ?? r.rps_20),
    },
    {
      key: "amount",
      label: "成交额",
      numeric: true,
      render: (r) => formatAmountCny(r.raw_amount ?? r.amount),
    },
    {
      key: "risk",
      label: "风险",
      render: (r) => {
        const lv = r.risk_level || r.stock_risk_level || "UNKNOWN";
        const tag = document.createElement("span");
        tag.className = statusTagClass(lv);
        tag.textContent = riskLabel(lv);
        return tag;
      },
    },
    {
      key: "reason",
      label: "主要变化 / 原因",
      render: (r) => {
        const rawText =
          r.why_now ||
          r.material_change_reason ||
          r.exclusion_reasons ||
          r.exclusion_reason ||
          r.near_miss_reason ||
          r.reason ||
          "";
        const text = rawText ? reasonLabel(rawText) : "—";
        const span = document.createElement("span");
        span.className = "text-sm text-secondary truncate";
        span.style.display = "inline-block";
        span.style.maxWidth = "260px";
        span.title = String(text);
        span.textContent = String(text);
        return span;
      },
    },
  ];

  renderDataTable(container, {
    columns,
    rows,
    total,
    offset: (page - 1) * pageSize,
    limit: pageSize,
    loading,
    selectedKey: selectedSymbol,
    getRowKey: (r) => normalizeSourceSymbol(r),
    maxHeight: "calc(100vh - 235px)",
    emptyState: {
      kind: "empty",
      title: "当前筛选条件下无记录",
      detail: `该研究日共检索 ${formatInt(total)} 条记录，请调整筛选条件或切换已完成正式业务日。`,
    },
    onRowClick: (r) => onOpenStock(normalizeSourceSymbol(r), r),
    onPageChange: (nextOffset, nextLimit) => {
      onPageChange(Math.floor(nextOffset / nextLimit) + 1, nextLimit);
    },
  });
}
