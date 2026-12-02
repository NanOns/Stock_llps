/**
 * 统一中文业务词汇与枚举映射（保留机器值供条件判断，主界面仅展示清晰中文）。
 */

export const STATUS_LABELS = {
  AVAILABLE: "可用",
  OBSERVED: "已观测",
  PARTIAL_WITH_UNKNOWN: "部分可评（含未知项）",
  BLOCKED_NOT_AUTHORIZED: "只读保护（未开启写授权）",
  COMPLETE: "已完成",
  COMPLETED: "已完成",
  ALREADY_COMPLETE: "已完整",
  RANKABLE: "可排序",
  EXCLUDED: "已排除",
  UNKNOWN: "无法判断",
  NOT_COMPUTED: "尚未计算",
  NOT_DUE: "尚未到期",
  WAIT_FUTURE: "等待未来交易日",
  NO_CHANGE: "已完成、无变化",
  INCOMPLETE: "未完整",
  NOT_COMPARABLE: "不可比较",
  NOT_EVALUABLE: "暂不可评",
  NOT_READY_HISTORICAL_UNIVERSE: "历史范围未就绪",
  AVAILABLE_ZERO_CHANGES: "当日无变化",
  DAILY_LANDMARK: "持续观察",
  FIRST_OBSERVED_LEFT_CENSORED: "首次观测",
  UNKNOWN_PAUSED: "未知暂停",
  NATIVE_MEMBER_SNAPSHOT_UNPROVEN: "板块成员快照未证明",
  CONFLICT: "来源冲突",
  MISSING: "缺失",
  NON_PIT: "后验回看（NON_PIT）",
  NON_PIT_RETROSPECTIVE: "后验回看（NON_PIT）",
  TRUE: "符合",
  FALSE: "不符合",
  MATCH: "匹配",
  NO_MATCH: "未匹配",
  ACCEPTED: "已确认",
  REJECTED: "已拒绝",
  ACTIVE: "跟踪中",
  EXITED: "已退出",
  EXIT_PROVED: "已证退出",
  INVALIDATED: "已失效",
  REENTERED: "重入",
  ENTRY: "首次进入",
  REENTRY: "再次重入",
  NO_ACTIVE_EPISODE: "已计算、无活跃周期",
  PENDING: "等待中",
  RUNNING: "运行中",
  FAILED: "失败",
  CANCELLED: "已取消",
  FILL_MISSING: "仅补缺复用",
  RECOMPUTE: "有界重算",
  RESET_ALL_BUSINESS_FACTS: "受控重置全业务事实",
  TARGET_PRESENT: "当日行情完整",
  ACTUAL: "正常交易",
  SUSPENDED: "停牌",
  EMPTY: "无记录",
  SELECTED: "已入选",
  CONFIRMED: "已确认",
  PREWATCH: "预观察",
  WARM: "升温观察",
  NOT_APPLICABLE: "无正式场景",
};

export const ENTITY_TYPE_LABELS = {
  STOCK: "个股",
  INDUSTRY: "行业板块",
  CONCEPT: "概念板块",
  SECTOR: "板块",
  MARKET: "市场",
};

export const RULE_LABELS = {
  ROTATION_ACCEPTED: "板块轮动确认",
  ROTATION_EXPANDING: "板块轮动扩散",
  ROTATION_REACCELERATING: "板块轮动再加速",
  SECTOR_CONFIRMED_RAW: "板块强势确认（来源）",
  SECTOR_PREWATCH: "板块预观察",
  SECTOR_WARM: "板块升温观察",
  STOCK_CONFIRMED: "个股正式确认",
  STOCK_D0_LAUNCH_CONFIRM: "个股启动确认（D0）",
  STOCK_D0_RECOVERY_TURN: "个股修复转强（D0）",
  STOCK_D0_STRONG_PULLBACK: "个股强势回踩（D0）",
  STOCK_D0_TREND_CONTINUE: "个股趋势延续（D0）",
  STOCK_SEED: "个股来源种子",
  STOCK_WARM: "个股升温观察",
  D0_LAUNCH: "个股启动确认（D0）",
  D0_LAUNCH_CONFIRM: "个股启动确认（D0）",
  D0_REPAIR_STRENGTHEN: "个股修复转强（D0）",
  D0_STRONG_PULLBACK: "个股强势回踩（D0）",
  D0_TREND_CONTINUATION: "个股趋势延续（D0）",
  D1_BREAKOUT: "结构突破（D1）",
  D1_PULLBACK: "结构回踩（D1）",
  D2_EPISODE_ACTIVE: "主生命周期活跃（D2）",
  FOCUS_ENTRY: "正式关注新增",
  FOCUS_REENTRY: "正式关注重入",
  SEED_LAUNCH: "来源种子启动",
  RECOVERY_TURN: "修复转强",
  S1: "来源规则 S1",
  S2: "来源规则 S2",
  SEED: "来源种子",
};

export const REASON_LABELS = {
  ALL_PRIORITY_KEYS_READY: "排序前置指标齐全",
  NO_PROVEN_IMPROVEMENT: "尚无已证改善天数",
  LOO_MEMBERSHIP_OR_SLOT_UNKNOWN:
    "剔除目标后同类成员或席位不足，无法判定 LOO 支持",
  OUT_OF_FORMAL_RESEARCH_MARKET_OR_BOARD:
    "属北交所或非正式研究板别，仅保留基础行情与画像",
  NOT_IN_FORMAL_RESEARCH_UNIVERSE: "不在正式研究选股池内",
  IDENTITY_STABILITY_UNPROVEN: "证券身份历史连续性未证明，暂停正式收益评价",
  MISSING_T0_BASKET: "缺少 T0 历史成分篮子，暂停正式基准对比",
  BLOCKED_NOT_AUTHORIZED: "当前服务处于只读保护模式，未开启数据写入授权",
  NO_CHANGE: "数据已完整，无需重复采集或重算",
};

export const COORDINATE_LABELS = {
  RAW_UNADJUSTED: "未复权（RAW）",
  FORWARD_ADJUSTED: "前复权（QFQ）",
  BAOSTOCK_RAW_UNADJUSTED: "未复权（RAW）",
  BAOSTOCK_QFQ_ADJUSTED: "前复权（QFQ）",
};

export const BOARD_KIND_LABELS = {
  INDUSTRY: "行业",
  CONCEPT: "概念",
};

export const SCENARIO_LABELS = {
  LAUNCH_CONFIRM: "启动确认",
  REPAIR_STRENGTHEN: "修复转强",
  RECOVERY_TURN: "修复转强",
  STRONG_PULLBACK: "强势回踩",
  TREND_CONTINUATION: "趋势延续",
  CORE_EARLY: "早期结构",
  SELECTED: "已入选",
  NO_ACTIVE_EPISODE: "无活跃周期",
  NOT_APPLICABLE: "无正式场景",
  NONE: "无入选场景",
};

export const RISK_LEVEL_LABELS = {
  HIGH: "高风险",
  MEDIUM: "中风险",
  LOW: "低风险",
  NONE: "无已证风险",
  OUT_OF_SCOPE: "不适用（范围外）",
  UNKNOWN: "风险未知",
  NOT_COMPUTED: "未计算",
};

export const MARKET_CLASS_LABELS = {
  STRONG: "强势",
  NEUTRAL: "中性",
  WEAK: "偏弱",
  HIGH: "偏高",
  MEDIUM: "中等",
  LOW: "偏低",
  ACTIVE: "活跃",
  NORMAL: "常规",
  COLD: "低迷",
  EXPANDING: "扩张",
  CONTRACTING: "收缩",
  STRESSED: "承压",
  CALM: "平稳",
  ELEVATED: "升温",
  DEFENSIVE: "防御型",
  MIXED: "混合型",
  OFFENSIVE: "进攻型",
  HYSTERESIS_PENDING: "待确认切换",
  UNKNOWN: "无法判断",
  NOT_COMPUTED: "尚未计算",
};

export const D1_STRUCTURE_LABELS = {
  BOX_RANGE: "箱体区间",
  SUPPORT_ZONE: "支撑区间",
  RESISTANCE_ZONE: "压力区间",
  BREAKOUT: "突破结构",
  PULLBACK: "回踩结构",
  GAP: "缺口结构",
  PIVOT_HIGH: "阶段高点",
  PIVOT_LOW: "阶段低点",
  CONSOLIDATION: "整理平台",
  TREND_CHANNEL: "趋势通道",
};

export const JOB_MODE_LABELS = {
  INITIALIZE: "数据初始化",
  MANUAL_DAILY: "数据日更",
};

export function statusLabel(code, domainMap = null) {
  if (!code) return "—";
  const key = String(code).toUpperCase();
  if (domainMap && domainMap[key]) return domainMap[key];
  return STATUS_LABELS[key] || String(code);
}

export function coordinateLabel(coord) {
  if (!coord) return "—";
  return COORDINATE_LABELS[String(coord).toUpperCase()] || String(coord);
}

export function boardKindLabel(kind) {
  if (!kind) return "—";
  return BOARD_KIND_LABELS[String(kind).toUpperCase()] || String(kind);
}

export function scenarioLabel(code) {
  if (!code) return "—";
  return SCENARIO_LABELS[String(code).toUpperCase()] || String(code);
}

export function riskLabel(level) {
  if (!level) return "—";
  return RISK_LEVEL_LABELS[String(level).toUpperCase()] || String(level);
}

export function marketClassLabel(code) {
  if (!code) return "—";
  return MARKET_CLASS_LABELS[String(code).toUpperCase()] || String(code);
}

export function structureLabel(code) {
  if (!code) return "—";
  return D1_STRUCTURE_LABELS[String(code).toUpperCase()] || String(code);
}

export function entityTypeLabel(code) {
  if (!code) return "—";
  return ENTITY_TYPE_LABELS[String(code).toUpperCase()] || String(code);
}

export function ruleLabel(code) {
  if (!code) return "—";
  const key = String(code).toUpperCase();
  if (RULE_LABELS[key]) return RULE_LABELS[key];
  if (SCENARIO_LABELS[key]) return SCENARIO_LABELS[key];
  return `研究规则（${key}）`;
}

export function reasonLabel(code) {
  if (!code) return "—";
  if (Array.isArray(code)) {
    return code.map((c) => reasonLabel(c)).join("；");
  }
  const str = String(code).trim();
  const key = str.toUpperCase();
  return REASON_LABELS[key] || STATUS_LABELS[key] || str;
}

/**
 * 统一语义标签样式（不单靠颜色，与文字配合）。
 */
export function statusTagClass(code) {
  const key = String(code || "").toUpperCase();
  if (
    key === "FAILED" ||
    key === "CONFLICT" ||
    key === "HIGH" ||
    key === "INVALIDATED" ||
    key === "ERROR"
  ) {
    return "tag tag-err";
  }
  if (
    key === "UNKNOWN" ||
    key === "NOT_COMPUTED" ||
    key === "INCOMPLETE" ||
    key === "NOT_DUE" ||
    key === "MEDIUM" ||
    key === "NON_PIT" ||
    key === "NOT_COMPARABLE" ||
    key === "WARNING"
  ) {
    return "tag tag-warn";
  }
  if (
    key === "AVAILABLE" ||
    key === "COMPLETE" ||
    key === "COMPLETED" ||
    key === "ALREADY_COMPLETE" ||
    key === "RANKABLE" ||
    key === "ACCEPTED" ||
    key === "ACTIVE" ||
    key === "TRUE" ||
    key === "MATCH"
  ) {
    return "tag tag-down";
  }
  return "tag";
}
