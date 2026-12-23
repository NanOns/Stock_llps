import { formatExactText, formatPercent, toFiniteNumber } from "./format.js";
import {
  FINANCIAL_CHANGE_LABELS,
  FINANCIAL_FAMILY_LABELS,
  FINANCIAL_METRIC_LABELS,
  statusLabel,
} from "./labels.js";

const financialNumber = new Intl.NumberFormat("zh-CN", {
  maximumFractionDigits: 8,
});

export function formatFinancialValue(value, unit, { delta = false } = {}) {
  if (unit === "RATIO" || (unit === "PERCENTAGE_POINTS" && !delta)) {
    return formatPercent(value, { signed: false });
  }
  if (!unit || unit === "SOURCE_NATIVE") return formatExactText(value);
  const number = toFiniteNumber(value);
  if (number === null) return "—";
  const sign = delta && number > 0 ? "+" : "";
  return `${sign}${financialNumber.format(number)} ${FINANCIAL_CHANGE_LABELS[unit]}`;
}

export function financialChangeEvidence(item) {
  const kind = statusLabel(item.change_kind, FINANCIAL_CHANGE_LABELS);
  const family = FINANCIAL_FAMILY_LABELS[item.family];
  const metric = FINANCIAL_METRIC_LABELS[item.metric_code] || "来源指标";
  const rows = [
    ["报告期", item.report_end],
    ["比较类型", statusLabel(item.comparison_kind, FINANCIAL_CHANGE_LABELS)],
  ];
  if (item.comparison_kind !== "REPORT") {
    rows.push([
      "当前值",
      formatFinancialValue(item.current_value, item.delta_unit),
    ]);
    if (item.comparison_kind !== "SOURCE_YOY") {
      rows.push(
        ["比较基期", item.prior_report_end],
        ["基期值", formatFinancialValue(item.prior_value, item.delta_unit)],
        [
          "差值",
          formatFinancialValue(item.delta_value, item.delta_unit, {
            delta: true,
          }),
        ],
      );
      if (item.comparison_kind === "YOY") {
        rows.push(["正基数同比", formatPercent(item.native_relative_change)]);
      }
      if (item.delta_unit === "SOURCE_NATIVE") {
        rows.push(["单位", FINANCIAL_CHANGE_LABELS.SOURCE_NATIVE]);
      }
    }
  }
  rows.push([
    item.comparison_kind === "REPORT"
      ? "披露或修订观察时钟"
      : "比较输入可得时钟",
    item.available_at,
  ]);
  rows.push(["数据状态", statusLabel(item.quality)]);
  if (item.reason) rows.push(["来源口径", item.reason]);
  rows.push(["历史限制", "按本机实际观察时钟回看，已替换的旧值不可还原"]);
  return { summary: `${family} · ${metric} · ${kind}`, rows };
}
