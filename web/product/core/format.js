/**
 * 金融数值与日期格式化唯一权威（仅负责展示投影，不参与任何金融计算或判断）。
 */

export function unwrapValue(value) {
  let cur = value;
  for (let depth = 0; depth < 4; depth += 1) {
    if (cur === undefined || cur === null) return null;
    if (typeof cur !== "object") return cur;
    if (cur.decimal !== undefined && cur.decimal !== null) {
      cur = cur.decimal;
      continue;
    }
    if (cur.value !== undefined && cur.value !== null) {
      cur = cur.value;
      continue;
    }
    if (cur.exact !== undefined && cur.exact !== null) {
      cur = cur.exact;
      continue;
    }
    if (cur.numerator !== undefined && cur.denominator !== undefined) {
      return `${cur.numerator}/${cur.denominator}`;
    }
    return null;
  }
  return typeof cur === "object" ? null : cur;
}

export function toFiniteNumber(value) {
  const raw = unwrapValue(value);
  if (raw === null || raw === "") return null;
  if (typeof raw === "string" && raw.includes("/")) {
    const [numStr, denStr] = raw.split("/");
    const num = Number(numStr);
    const den = Number(denStr);
    if (Number.isFinite(num) && Number.isFinite(den) && den !== 0) {
      return num / den;
    }
    return null;
  }
  const num = Number(raw);
  return Number.isFinite(num) ? num : null;
}

export function formatExactText(value) {
  if (value === undefined || value === null) return "—";
  if (typeof value === "object") {
    if (value.fraction) return String(value.fraction);
    if (value.exact !== undefined && value.exact !== null) {
      return String(value.exact);
    }
    if (value.decimal !== undefined && value.decimal !== null) {
      return String(value.decimal);
    }
    if (value.numerator !== undefined && value.denominator !== undefined) {
      return `${value.numerator}/${value.denominator}`;
    }
    return "—";
  }
  return String(value);
}

/**
 * RAW 真实交易价（元，默认 2 位小数）。
 */
export function formatRawPrice(value, digits = 2) {
  const num = toFiniteNumber(value);
  if (num === null) return "—";
  return num.toFixed(digits);
}

/**
 * QFQ 前复权研究价格（默认 2 位，细节可展开 4 位）。
 */
export function formatQfqPrice(value, digits = 2) {
  const num = toFiniteNumber(value);
  if (num === null) return "—";
  return num.toFixed(digits);
}

/**
 * 收益或涨跌幅比例（源字段为小数比例，例如 0.0364 -> +3.64%）。
 * 如源字段已为百分数（例如 3.64 表示 3.64%），传入 alreadyPercent=true。
 */
export function formatPercent(
  value,
  { digits = 2, signed = true, alreadyPercent = false } = {},
) {
  const num = toFiniteNumber(value);
  if (num === null) return "—";
  const pct = alreadyPercent ? num : num * 100;
  const sign = signed && pct > 0 ? "+" : "";
  return `${sign}${pct.toFixed(digits)}%`;
}

/**
 * 百分点变化（如 RPS delta、宽度变化，不再乘 100）。
 */
export function formatPercentagePoint(value, digits = 2) {
  const num = toFiniteNumber(value);
  if (num === null) return "—";
  const sign = num > 0 ? "+" : "";
  return `${sign}${num.toFixed(digits)}pp`;
}

/**
 * RPS / RS 位次（0-100 标度）。
 */
export function formatRankScore(value, digits = 1) {
  const num = toFiniteNumber(value);
  if (num === null) return "—";
  return num.toFixed(digits);
}

/**
 * 成交额（源单位 CNY 元，自动转换为 亿 / 万 / 元）。
 */
export function formatAmountCny(value) {
  const num = toFiniteNumber(value);
  if (num === null) return "—";
  const abs = Math.abs(num);
  if (abs >= 1e8) return `${(num / 1e8).toFixed(2)}亿`;
  if (abs >= 1e4) return `${(num / 1e4).toFixed(1)}万`;
  return `${num.toFixed(0)}元`;
}

/**
 * 成交量（源单位股，换算万股/亿股，不臆测手/股混用）。
 */
export function formatVolumeShares(value) {
  const num = toFiniteNumber(value);
  if (num === null) return "—";
  const abs = Math.abs(num);
  if (abs >= 1e8) return `${(num / 1e8).toFixed(2)}亿股`;
  if (abs >= 1e4) return `${(num / 1e4).toFixed(1)}万股`;
  return `${num.toFixed(0)}股`;
}

/**
 * 量比 / 额比倍数（非百分比）。
 */
export function formatRatio(value, digits = 2) {
  const num = toFiniteNumber(value);
  if (num === null) return "—";
  return `${num.toFixed(digits)}倍`;
}

/**
 * 整数计数（严格区分 0 与 null/undefined）。
 */
export function formatInt(value) {
  const num = toFiniteNumber(value);
  if (num === null) return "—";
  return Math.trunc(num).toLocaleString("zh-CN");
}

/**
 * 涨跌方向样式类（A股红涨绿跌）。
 */
export function changeToneClass(value) {
  const num = toFiniteNumber(value);
  if (num === null) return "val-flat";
  if (num > 0) return "val-up";
  if (num < 0) return "val-down";
  return "val-flat";
}

/**
 * 股票名称、代码标准化显示（不猜测缺失名称）。
 */
export function displayStockName(item) {
  const name = item?.display_name || item?.stock_name || item?.name;
  return typeof name === "string" && name.trim() ? name.trim() : "名称未知";
}

export function displayStockCode(item, fallback = "") {
  const code =
    item?.source_symbol || item?.symbol || item?.target_entity_id || fallback;
  return typeof code === "string" ? code.replace(/^(SH|SZ|BJ)\./i, "") : "";
}

export function normalizeSourceSymbol(item, fallback = "") {
  const code =
    item?.source_symbol || item?.symbol || item?.target_entity_id || fallback;
  return typeof code === "string" ? code.trim().toUpperCase() : "";
}

export function displayBoardName(item) {
  const name = item?.board_name || item?.name;
  return typeof name === "string" && name.trim() ? name.trim() : "板块名称未知";
}

/**
 * 时长格式化（毫秒/秒）。
 */
export function formatDurationMs(ms) {
  const num = toFiniteNumber(ms);
  if (num === null) return "—";
  if (num < 1000) return `${Math.round(num)}ms`;
  return `${(num / 1000).toFixed(2)}s`;
}
