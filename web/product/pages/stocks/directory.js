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
    mode = "ranking",
    status = "",
    hasFilter = false,
    rows = [],
    total = 0,
    page = 1,
    pageSize = 50,
    sortBy = "rps20",
    sortDir = "desc",
    loading = false,
    error = null,
    selectedSymbol = null,
    onOpenStock,
    onSort,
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
        title:
          mode === "changes" ? "今日变化个股读取失败" : "个股研究列表读取失败",
        detail: error.message || "请稍后重试",
        actionLabel: "重试",
        onAction: onRetry,
      },
    });
    return;
  }

  const columns = [
    {
      key: "priority_rank",
      label: "综合排名",
      numeric: true,
      sortable: true,
      width: "78px",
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
      key: "pct_chg",
      label: "涨跌幅",
      numeric: true,
      sortable: true,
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
      label: "20日相对强度(RPS20)",
      numeric: true,
      sortable: true,
      render: (r) => formatRankScore(r.rps20 ?? r.rps_20),
    },
    {
      key: "amount",
      label: "成交额",
      numeric: true,
      sortable: true,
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
        let fullText = "";
        let shortText = "";
        if (r.why_now) {
          fullText = reasonLabel(r.why_now);
          shortText = fullText;
        } else if (r.material_change_reason) {
          fullText = reasonLabel(r.material_change_reason);
          shortText = fullText;
        } else if (
          r.priority_status === "RANKABLE" &&
          r.improvement_age != null &&
          Number(r.improvement_age) > 0
        ) {
          fullText = `持续改善第 ${Number(r.improvement_age)} 个交易日，指标齐全`;
          shortText = `持续改善第 ${Number(r.improvement_age)} 日`;
        } else if (
          Array.isArray(r.exclusion_reasons) &&
          r.exclusion_reasons.length > 0
        ) {
          const translated = Array.from(
            new Set(r.exclusion_reasons.map((code) => reasonLabel(code))),
          );
          fullText = translated.join("；");
          shortText =
            translated.length > 2
              ? `${translated.slice(0, 2).join("；")} 等${translated.length}项`
              : fullText;
        } else {
          const fallback =
            r.exclusion_reason || r.near_miss_reason || r.reason || "";
          fullText = fallback ? reasonLabel(fallback) : "—";
          shortText = fullText;
        }
        const span = document.createElement("span");
        span.className = "text-sm text-secondary truncate";
        span.style.display = "inline-block";
        span.style.maxWidth = "260px";
        span.title = String(fullText || "—");
        span.textContent = String(shortText || "—");
        return span;
      },
    },
  ];

  const isChanges = mode === "changes";
  const isNotComputed = status === "NOT_COMPUTED";
  const emptyState = isNotComputed
    ? {
        kind: "not_computed",
        title: "该日期尚未计算正式个股研究事实",
        detail: "请切换至已完成正式业务日。",
      }
    : isChanges && !hasFilter
      ? {
          kind: "empty",
          title: "已完成 · 当日无真实变化个股",
          detail:
            "仅展示当日正式 Radar 变化、D2 状态迁移、正式准入或材料级结构变化的独立个股，不拿静态高 Priority 补满。",
        }
      : {
          kind: "empty",
          title: isChanges
            ? "当前筛选条件下无变化个股"
            : "当前筛选条件下无记录",
          detail: `该研究日共检索 ${formatInt(total)} 条记录，请调整筛选条件或切换已完成正式业务日。`,
        };

  renderDataTable(container, {
    columns,
    rows,
    total,
    offset: (page - 1) * pageSize,
    limit: pageSize,
    sortBy,
    sortDir,
    loading,
    selectedKey: selectedSymbol,
    getRowKey: (r) => normalizeSourceSymbol(r),
    maxHeight: "calc(100vh - 275px)",
    emptyState,
    onSort,
    onRowClick: (r) => onOpenStock(normalizeSourceSymbol(r), r),
    onPageChange: (nextOffset, nextLimit) => {
      onPageChange(Math.floor(nextOffset / nextLimit) + 1, nextLimit);
    },
  });
}
