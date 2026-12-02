/**
 * 金融图表数据适配层：
 * - 仅做客户端图形投影，绝不修改或重算金融算法
 * - 严格校验价格坐标（RAW_UNADJUSTED vs FORWARD_ADJUSTED），不混拼
 * - 缺 Bar 保留空缺占位，禁止用 0 或前收填充假蜡烛
 * - 成交量/成交额始终绑定同会话 RAW 真实值，不随复权坐标变化
 */

import { toFiniteNumber } from "../core/format.js";

function extractBarField(point, keys) {
  for (const k of keys) {
    const val = toFiniteNumber(point?.[k]);
    if (val !== null) return val;
  }
  return null;
}

/**
 * 适配 /api/preview/stock-timeline 返回的日线序列。
 */
export function adaptDailyTimeline(payload, requestedCoordinate) {
  const points = Array.isArray(payload?.points) ? payload.points : [];
  const actualCoordinate =
    payload?.price_coordinate || requestedCoordinate || "FORWARD_ADJUSTED";
  if (
    requestedCoordinate &&
    payload?.price_coordinate &&
    payload.price_coordinate !== requestedCoordinate
  ) {
    return {
      coordinate: actualCoordinate,
      period: "DAILY",
      bars: [],
      coordinateMismatch: true,
    };
  }
  const bars = [];

  for (const p of points) {
    const time = p?.session_date || p?.trade_date || p?.date;
    if (!time) continue;
    if (p?.price_coordinate && p.price_coordinate !== actualCoordinate) {
      continue;
    }

    const isQfq = actualCoordinate === "FORWARD_ADJUSTED";
    const barObj = isQfq
      ? p?.qfq_ohlc || p?.bar || p?.ohlc || {}
      : p?.raw_ohlc || p?.bar || p?.ohlc || {};
    const rawObj = p?.raw_activity || p?.raw_ohlc || p?.raw_bar || p?.raw || {};
    const profObj = p?.price_profile || p?.profile || p?.core || {};
    const status =
      (isQfq ? p?.qfq_bar_status : p?.raw_status) ||
      p?.bar_status ||
      barObj?.bar_status ||
      p?.status ||
      "UNKNOWN";

    const open = extractBarField(barObj, ["open", "open_price"]);
    const high = extractBarField(barObj, ["high", "high_price"]);
    const low = extractBarField(barObj, ["low", "low_price"]);
    const close = extractBarField(barObj, ["close", "close_price"]);
    const preClose = isQfq
      ? null
      : extractBarField(barObj, ["preclose", "pre_close", "prev_close"]);

    const hasValidOhlc =
      open !== null &&
      high !== null &&
      low !== null &&
      close !== null &&
      open > 0 &&
      high > 0 &&
      low > 0 &&
      close > 0 &&
      status !== "MISSING" &&
      status !== "TARGET_MISSING";

    const volume = extractBarField(rawObj, ["volume", "raw_volume", "vol"]);
    const amount = extractBarField(rawObj, [
      "amount",
      "raw_amount",
      "turnover_amount",
    ]);
    const turnoverRate = extractBarField(rawObj, [
      "turn",
      "turnover_rate",
      "raw_turn",
    ]);
    // 严格遵守双坐标隔离：真实涨跌幅仅从 RAW_UNADJUSTED 官方前收或显式 RAW pct_chg 推导，不拿 QFQ 推真实涨幅
    const pctChange = isQfq
      ? extractBarField(rawObj, ["pct_chg", "pct_change"])
      : (extractBarField(barObj, ["pct_chg", "pct_change"]) ??
        (hasValidOhlc && preClose !== null && preClose > 0
          ? (close - preClose) / preClose
          : null));

    // 仅在 QFQ 坐标下提取已存均线（严格同坐标）
    const ma5 = isQfq
      ? extractBarField(profObj, ["core_ma5", "ma5", "ma_5"])
      : null;
    const ma10 = isQfq
      ? extractBarField(profObj, ["core_ma10", "ma10", "ma_10"])
      : null;
    const ma20 = isQfq
      ? extractBarField(profObj, ["core_ma20", "ma20", "ma_20"])
      : null;
    const ma60 = isQfq
      ? extractBarField(profObj, ["core_ma60", "ma60", "ma_60"])
      : null;

    bars.push({
      time: String(time),
      open: hasValidOhlc ? open : null,
      high: hasValidOhlc ? high : null,
      low: hasValidOhlc ? low : null,
      close: hasValidOhlc ? close : null,
      preClose,
      volume,
      amount,
      turnoverRate,
      pctChange,
      ma5,
      ma10,
      ma20,
      ma60,
      hasBar: hasValidOhlc,
      status,
      periodClosed: true,
      coordinate: actualCoordinate,
    });
  }

  bars.sort((a, b) => a.time.localeCompare(b.time));
  return {
    coordinate: actualCoordinate,
    period: "DAILY",
    bars,
  };
}

/**
 * 适配 /api/source-symbol/raw-periods 返回的周K或月K序列。
 */
export function adaptPeriodBars(payload, periodKind, requestedCoordinate) {
  const actualCoordinate =
    payload?.price_coordinate || requestedCoordinate || "FORWARD_ADJUSTED";
  const periodsObj = payload?.periods || {};
  const list =
    periodKind === "WEEKLY"
      ? periodsObj.week || payload?.weekly_periods || payload?.weekly || []
      : periodsObj.month || payload?.monthly_periods || payload?.monthly || [];

  const bars = [];
  for (const item of Array.isArray(list) ? list : []) {
    const time =
      item?.calendar_end_session ||
      item?.period_end_session ||
      item?.end_session ||
      item?.period_key ||
      item?.label;
    if (!time) continue;

    const barSrc = item?.ohlc || item?.price || item;
    const actSrc = item?.activity || item;
    const open = extractBarField(barSrc, ["open", "open_price"]);
    const high = extractBarField(barSrc, ["high", "high_price"]);
    const low = extractBarField(barSrc, ["low", "low_price"]);
    const close = extractBarField(barSrc, ["close", "close_price"]);
    const volume = extractBarField(actSrc, ["volume", "total_volume"]);
    const amount = extractBarField(actSrc, ["amount", "total_amount"]);

    const hasValidOhlc =
      open !== null &&
      high !== null &&
      low !== null &&
      close !== null &&
      open > 0 &&
      high > 0 &&
      low > 0 &&
      close > 0;

    const closed =
      item?.period_closed !== undefined
        ? Boolean(item.period_closed)
        : item?.is_closed !== undefined
          ? Boolean(item.is_closed)
          : item?.closure_status !== undefined
            ? item.closure_status === "CLOSED"
            : item?.status !== "OPEN_UNCLOSED";

    bars.push({
      time: String(time),
      periodKey: item?.period_key || String(time),
      open: hasValidOhlc ? open : null,
      high: hasValidOhlc ? high : null,
      low: hasValidOhlc ? low : null,
      close: hasValidOhlc ? close : null,
      volume,
      amount,
      ma5: null,
      ma10: null,
      ma20: null,
      ma60: null,
      hasBar: hasValidOhlc,
      status: item?.status || (closed ? "CLOSED" : "UNCLOSED"),
      periodClosed: closed,
      coordinate: actualCoordinate,
    });
  }

  bars.sort((a, b) => a.time.localeCompare(b.time));
  return {
    coordinate: actualCoordinate,
    period: periodKind,
    bars,
  };
}

/**
 * 适配 D1 结构区间与冻结锚点叠加层（仅允许在 QFQ 坐标绘制，RAW 坐标自动返回空图层）。
 */
export function adaptStructureOverlays(
  structures,
  { coordinate, targetDate } = {},
) {
  if (coordinate !== "FORWARD_ADJUSTED" || !Array.isArray(structures)) {
    return { zones: [], lines: [], events: [] };
  }

  const zones = [];
  const lines = [];
  const events = [];

  for (const s of structures) {
    if (!s || typeof s !== "object") continue;
    const availDate = s.available_date || s.effective_date || s.formed_date;
    // 防前视：可用日期晚于当前研究日时不绘制
    if (targetDate && availDate && String(availDate) > String(targetDate)) {
      continue;
    }

    const upper = toFiniteNumber(s.upper_bound ?? s.zone_high ?? s.high_price);
    const lower = toFiniteNumber(s.lower_bound ?? s.zone_low ?? s.low_price);
    const anchorPrice = toFiniteNumber(
      s.anchor_price ?? s.trigger_price ?? s.level_price,
    );
    const stType = String(s.structure_type || s.type || "");
    const state = String(s.state || s.status || "");

    const isSupport =
      stType.includes("SUPPORT") ||
      stType.includes("LOW") ||
      stType.includes("PULLBACK");
    const isResistance =
      stType.includes("RESISTANCE") ||
      stType.includes("HIGH") ||
      stType.includes("BREAKOUT");

    if (upper !== null && lower !== null && upper >= lower) {
      zones.push({
        kind: isSupport ? "support" : isResistance ? "resistance" : "neutral",
        upper,
        lower,
        label: s.label || stType,
        startDate: s.formed_date || s.start_date || null,
        state,
      });
    } else if (anchorPrice !== null) {
      lines.push({
        price: anchorPrice,
        kind: isSupport ? "support" : isResistance ? "resistance" : "freeze",
        label: s.label || stType,
        startDate: s.formed_date || availDate || null,
        dashed: state === "BROKEN" || state === "INVALIDATED",
      });
    }

    if (availDate) {
      events.push({
        time: String(availDate),
        label: s.short_label || stType,
        kind: isSupport ? "support" : isResistance ? "resistance" : "event",
      });
    }
  }

  return {
    zones: zones.slice(0, 8),
    lines: lines.slice(0, 8),
    events: events.slice(0, 16),
  };
}
