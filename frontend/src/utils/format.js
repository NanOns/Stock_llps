/**
 * 前端通用数值、比率、金额与涨跌色格式化工具（消除跨视图重复实现）。
 */

export function fmtNum(v, digits = 2) {
  if (v === null || v === undefined || !Number.isFinite(Number(v))) return "—";
  return Number(v).toFixed(digits);
}

export function fmtPct(v, digits = 2, signed = false) {
  if (v === null || v === undefined || !Number.isFinite(Number(v))) return "—";
  const n = Number(v) * 100;
  return `${signed && n > 0 ? "+" : ""}${n.toFixed(digits)}%`;
}

export function fmtAmt(v, wanDigits = 1) {
  if (v === null || v === undefined || !Number.isFinite(Number(v))) return "—";
  const n = Number(v);
  const abs = Math.abs(n);
  if (abs >= 1e8) return `${(n / 1e8).toFixed(2)}亿`;
  if (abs >= 1e4) return `${(n / 1e4).toFixed(wanDigits)}万`;
  return n.toFixed(0);
}

export function fmtShares(v, signed = false) {
  if (v === null || v === undefined || !Number.isFinite(Number(v))) return "—";
  const n = Number(v);
  const sign = signed && n > 0 ? "+" : "";
  const abs = Math.abs(n);
  if (abs >= 1e8) return `${sign}${(n / 1e8).toFixed(2)}亿股`;
  if (abs >= 1e4) return `${sign}${(n / 1e4).toFixed(2)}万股`;
  return `${sign}${n.toFixed(0)}股`;
}

export function fmtInt(v) {
  if (v === null || v === undefined || !Number.isFinite(Number(v))) return "—";
  return Math.round(Number(v)).toLocaleString("zh-CN");
}

export function colorClass(v) {
  if (v === null || v === undefined || !Number.isFinite(Number(v))) return "c-flat";
  return Number(v) > 0 ? "c-up" : Number(v) < 0 ? "c-down" : "c-flat";
}

export function pctPos(v) {
  if (v === null || v === undefined || !Number.isFinite(Number(v))) return 0;
  return Math.max(0, Math.min(100, Number(v) * 100));
}
