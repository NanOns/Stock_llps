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
  COMPLETED_WITH_ROWS: "已完成",
  COMPLETED_EMPTY: "已完成（合法零结果）",
  ALREADY_COMPLETE: "已完整",
  STALE: "已失效（待重算）",
  UNCALIBRATED: "待校准",
  UNVERIFIED_AT_CUTOFF: "该截止日未核验",
  IN_PROGRESS: "进行中",
  CLEAN: "无除权断口",
  REBASE_REQUIRED: "需除权换基",
  CALIBRATION_EVIDENCE_RECORDED: "已记录校准证据",
  BLOCKED_INPUT_UNAVAILABLE: "必要依赖受阻",
  CONTINUOUS_DAILY: "连续日更",
  GAP_FILL: "连续断档补齐",
  INTERNAL_GAP_FILL: "历史缺口补齐",
  NOT_INITIALIZED: "尚未初始化",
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
  PAUSED_UNKNOWN: "未知暂停",
  PAUSED_NOT_QUALIFIED: "条件暂不满足（暂停）",
  SAVED: "已保存",
  IN: "观察中",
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
  EXPIRED: "已到期",
  WEAKENED: "转弱",
  UPGRADED: "升级",
  FIRST_ENROLLED: "首次入池",
  RISK_WORSENED: "风险升级",
  RISK_IMPROVED: "风险缓释",
  REENTERED: "重入",
  ENTRY: "首次进入",
  REENTRY: "再次重入",
  NO_ACTIVE_EPISODE: "已计算、无活跃周期",
  NO_OBSERVED_SAMPLE: "当前无已观测样本",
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
  HISTORY_UNAVAILABLE: "历史值不可还原",
  WITHDRAWN: "已证撤回",
  PRIOR_RESPONSE_RETAINED: "保留同披露日先前有效值",
  RECOVERED_REPORT: "恢复已存报告事实",
  SELECTED: "已入选",
  NOT_SELECTED: "未入选深研（量化完整）",
  SELECTED_PENDING: "已入选待深研",
  PARTIAL_OR_FAILED: "部分或失败待续",
  REVIEWED_OR_REUSED: "已研究或复用",
  NOT_STARTED: "当日尚未开始选定",
  ADMITTED_ZERO: "已运行（合法零入选）",
  ADMITTED: "已选定当日深研名单",
  CONFIRMED: "已确认",
  PREWATCH: "预观察",
  WARM: "升温观察",
  PULSE: "脉冲观察",
  EXPANDING: "轮动扩散",
  REACCELERATING: "轮动再加速",
  COOLING: "降温观察",
  EXHAUSTED: "衰竭警示",
  NONE: "无状态",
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
  ALL_PRIORITY_KEYS_READY: "指标齐全，保持观察",
  PRIORITY_KEY_INCOMPLETE: "部分排序指标尚未齐全",
  NO_PROVEN_IMPROVEMENT: "尚无已证改善天数",
  ELIGIBILITY_FALSE: "未满足入选条件",
  PRIMARY_SELECTION_UNKNOWN: "主场景数据不足",
  PRIMARY_EPISODE_UNKNOWN: "跟踪周期信息不足",
  STRUCTURE_SCOPE_INCOMPLETE: "形态结构历史不足",
  STRUCTURE_RANK_UNKNOWN: "形态结构暂无法评定",
  RISK_COMPLETION_AMBIGUOUS: "风险指标待补齐",
  RISK_LEVEL_UNKNOWN: "风险等级暂无法评定",
  RPS5_DELTA3_UNKNOWN: "短期动量变化不足",
  RPS20_UNKNOWN: "20日相对强度不足",
  PRIOR20_AMOUNT_MEAN_UNKNOWN: "20日均成交额不足",
  IMPROVEMENT_AGE_UNKNOWN: "改善天数暂无法评定",
  SINGLE_MODERATE_WARNING:
    "单项中度警示（轻度偏离、轻破支撑或中度急性量价冲击之一）",
  MULTI_MODERATE_WARNING:
    "多项中度警示叠加（偏离、轻破支撑与中度急性量价冲击至少两项）",
  MULTIPLE_MODERATE_WARNINGS:
    "多项中度警示叠加（偏离、轻破支撑与中度急性量价冲击至少两项）",
  NO_REGISTERED_WARNING: "已注册检查项均正常，未触发风险警示",
  HIGH_EXTENSION: "短期偏离过高（离均线过远，注意过热回调）",
  EXTREME_EXTENSION: "短期极度偏离（涨势过急过远，极易剧烈回调）",
  PRICE_DAMAGE: "价格走势已受损（出现20日结构破位下跌）",
  CORE_PRICE_DAMAGE: "价格走势已受损（出现20日结构破位下跌）",
  CURRENT_EPISODE_INVALIDATED:
    "当前看涨结构已失效（收盘触及或跌破冻结失效线，C ≤ 失效位）",
  EXTENSION_WITH_SOFT_BREACH: "短期高偏离叠加轻破支撑位",
  DAMAGE_WITH_SECOND_WARNING:
    "价格走势受损并叠加高偏离、轻破支撑或重度急性量价冲击",
  ACUTE_PRICE_SHOCK: "当日出现重度急性量价冲击（高研究警示）",
  ACUTE_SHOCK_WITH_SECOND_WARNING:
    "当日重度急性量价冲击叠加短期高偏离或轻破支撑（极高研究警示）",
  ACUTE_SHOCK_COMPLETION_AMBIGUOUS:
    "当日急性量价冲击因部分行情或限价输入缺失暂未唯一确定",
  ACUTE_SHOCK_TRADE_STATUS_UNKNOWN:
    "当日交易状态未知且缺少独立成交证据，无法排除停牌或急性冲击",
  CLOSE_LIMIT_DOWN: "收盘跌停",
  SEVERE_SINGLE_DAY_DROP: "单日重挫（主板 ≤ -7% 或创科/无涨跌幅 ≤ -10%）",
  ONE_WORD_OPEN_SEVERE_DROP: "连板后昨日一字涨停，今日开板大幅收阴",
  ONE_WORD_OPEN_DIVERGENCE: "连板后昨日一字涨停，今日开板大分歧",
  LIMIT_UP_FAIL_DUMP: "盘中触及涨停未封且大幅回落",
  HIGH_VOLUME_BEAR_BAR: "高位放量长阴（60日高位、5日额比 ≥ 2 倍且低位收阴）",
  BREAK_MA20_ON_VOLUME: "放量长阴首次跌破 20 日均线",
  ST_WARNING: "ST 风险警示身份",
  PENNY_STOCK_BELOW_150: "低价暴露（未复权收盘 < 1.50 元）",
  LOW_LIQUIDITY_20D: "低流动性（20日均额 < 2,000 万元）",
  RESUMED_FROM_SUSPENSION: "复牌首日（前一会话停牌）",
  IPO_NO_PRICE_LIMIT: "新股无涨跌幅限制",
  UNFILLED_GAP_DOWN: "大幅向下跳空未补缺（跳空 ≤ -4% 且全天未回补）",
  RULE_CHANGED: "风险或状态规则版本切换（不计为自然改善或恶化）",
  CONFIRMED_SUSPENSION: "确认停牌，当日急性冲击不适用",
  RS20_PCT_BELOW_80: "20日强度位次低于80（未达 RS20 ≥ 80 高位衰竭区）",
  RS20_PCT_UNKNOWN: "20日强度位次缺失，无法判定高位衰竭",
  DQ5_NON_NEGATIVE: "5日强度位次3日变化未转负（DQ5 ≥ 0），暂未出现高位转弱",
  DQ5_ABOVE_NEG5: "5日强度位次3日变化跌幅未达 -5 个百分点，未触发高衰竭",
  DQ5_UNKNOWN: "5日强度位次3日变化（DQ5）缺失",
  BREADTH_DELTA3_ABOVE_NEG0_05: "近3日上涨占比变化未下降 ≥ 5 个百分点",
  BREADTH_DELTA3_UNKNOWN: "近3日上涨占比变化（breadth_delta3）缺失",
  EXITED: "连续降级或触发退出条件，已退出跟踪",
  NO_APPLICABLE_BOARD: "该证券在当前快照下无适用同类板块",
  NO_QUALIFIED_LOO_BOARD: "剔除目标后无满足资格的支持板块",
  LOO_NO_QUALIFIED_BOARD: "剔除目标后无满足资格的支持板块",
  LOO_TIEBREAK_KEY_UNKNOWN:
    "存在多个合格候选板块且平局排序键缺失，无法唯一裁决",
  LOO_QUALIFICATION_UNKNOWN: "剔除目标后候选板块资格关键指标缺失，无法判定",
  LOO_MEMBERSHIP_OR_SLOT_UNKNOWN:
    "剔除目标后同类成员或席位不足，无法判定 LOO 支持",
  OUT_OF_FORMAL_RESEARCH_MARKET_OR_BOARD:
    "属北交所或非正式研究板别，仅保留基础行情与画像",
  NOT_IN_FORMAL_RESEARCH_UNIVERSE: "不在正式研究选股池内",
  IDENTITY_STABILITY_UNPROVEN: "证券身份历史连续性未证明，暂停正式收益评价",
  MISSING_T0_BASKET: "缺少 T0 历史成分篮子，暂停正式基准对比",
  BLOCKED_NOT_AUTHORIZED: "当前服务处于只读保护模式，未开启数据写入授权",
  NO_CHANGE: "数据已完整，无需重复采集或重算",
  "KNOWN_FALSE:AMR20_MEAN_PRIOR_AT_LEAST_120": "20日额比低于1.2倍量能门槛",
  "KNOWN_FALSE:CLOSE_ABOVE_PHC20": "收盘价未突破前20日收盘高点",
  "KNOWN_FALSE:CLOSE_ABOVE_MA20": "收盘价未站上20日均线",
  "KNOWN_FALSE:MA20_SLOPE_POSITIVE": "20日均线斜率未转正",
  VERIFIED_EVENT_BIRTH: "规则信号成立，新建立正式观察",
  CHILD_EVENT_BIRTH_LINKED_TO_PARENT_ENROLLMENT:
    "触发新子信号，已关联父观察记录",
  ADJACENT_FALSE_TO_TRUE: "前一日未命中，今日转为命中并入池",
  MATCH_AFTER_PROVED_EXIT: "前期已证退出，今日再次命中并重入",
  LANDMARK_FOR_ACTIVE_ENROLLMENT: "活跃观察周期的每日跟踪标记",
  TRUE_TO_FALSE_EVENT_EXIT: "原触发事件由符合转为不符合，已证退出",
  TRUE_TO_FALSE_EXIT: "规则由符合转为不符合，已证退出",
  UNKNOWN_PAUSE_KEEP_ENROLLMENT: "关键数据未知，暂缓判定并保留原登记",
  UNKNOWN_RECOVERY_DOES_NOT_CREATE_ENTRY: "从未知状态恢复，不重复计为首次新进",
  EVENT_IDENTITY_OR_STATE_UNKNOWN: "事件身份或状态未知，暂缓判定",
  EVENT_SPECIFIC_STATE_NOT_PROVEN: "子事件状态尚缺充分证据",
  PARENT_ENROLLMENT_ROOT_NOT_PROVEN: "父级观察起点尚缺充分证据",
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
  TREND_CONTINUE: "趋势延续",
  CORE_EARLY: "早期结构",
  SELECTED: "已入选",
  NO_ACTIVE_EPISODE: "无活跃周期",
  NOT_APPLICABLE: "无正式场景",
  UNKNOWN: "无法判断",
  NONE: "无入选场景",
};

export const RISK_LEVEL_LABELS = {
  EXTREME: "极高风险",
  HIGH: "高风险",
  MEDIUM: "中风险",
  LOW: "低风险",
  NONE: "无已证风险",
  OUT_OF_SCOPE: "不适用（范围外）",
  UNKNOWN: "风险未知",
  NOT_COMPUTED: "未计算",
};

export const PROFILE_REVISION_LABELS = {
  PROFILE_R01: "正式画像口径 R01",
  PROFILE_R02: "正式画像口径 R02",
};

export const FEP_SCOPE_LABELS = {
  T0: "T0 当日截面",
  PERIOD: "区间汇总",
  ALL: "全周期汇总",
};

export const FEP_GROUP_LABELS = {
  MATCH: "规则匹配组",
  NO_MATCH: "未匹配对照组",
  MATCH_VS_NO_MATCH: "匹配组对比对照组",
  UNKNOWN: "无法判断组",
  ALL: "全量样本",
};

export const FEP_METRIC_LABELS = {
  RAW_CLOSE_RETURN: "收盘收益率",
  RAW_MFE: "最大有利波动(MFE)",
  RAW_MAE: "最大不利波动(MAE)",
  RAW_MDD_CLOSE: "收盘最大回撤",
};

export const FEP_CONDITION_LABELS = {
  ALL: "全部环境",
  B_FIXED_UNKNOWN: "基准环境未知",
  STRONG: "强势环境",
  NEUTRAL: "中性环境",
  WEAK: "偏弱环境",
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
  THIN: "偏薄",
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
  BREAKOUT_PLATFORM: "突破平台",
  PULLBACK: "回踩结构",
  GAP: "缺口结构",
  GAP_ZONE: "缺口区间",
  RANGE_FLOOR: "箱体下沿",
  RANGE_CEILING: "箱体上沿",
  IMPULSE_BODY: "脉冲实体",
  IMPULSE_LOW: "脉冲低点",
  PIVOT_HIGH: "阶段高点",
  PIVOT_LOW: "阶段低点",
  CONSOLIDATION: "整理平台",
  TREND_CHANNEL: "趋势通道",
};

export const JOB_MODE_LABELS = {
  INITIALIZE: "数据初始化",
  MANUAL_DAILY: "数据日更",
};

export const FINANCIAL_FAMILY_LABELS = {
  PROFIT: "盈利",
  OPERATION: "营运",
  GROWTH: "成长",
  BALANCE: "偿债",
  CASHFLOW: "现金流",
  DUPONT: "杜邦",
};

export const FINANCIAL_METRIC_LABELS = {
  REPORT: "报告",
  roe_avg: "平均净资产收益率",
  np_margin: "销售净利率",
  gp_margin: "销售毛利率",
  net_profit: "报告净利润",
  eps_ttm: "滚动每股收益（TTM）",
  main_revenue: "报告主营业务收入",
  total_shares: "总股本",
  liquid_shares: "流通股本",
  receivable_turnover: "应收账款周转率",
  receivable_days: "应收账款周转天数",
  inventory_turnover: "存货周转率",
  inventory_days: "存货周转天数",
  current_asset_turnover: "流动资产周转率",
  asset_turnover: "总资产周转率",
  yoy_equity: "净资产同比",
  yoy_assets: "总资产同比",
  yoy_ni: "净利润同比（来源独立字段）",
  yoy_eps_basic: "基本每股收益同比",
  yoy_pni: "归母净利润同比",
  yoy_net_profit: "净利润同比",
  current_ratio: "流动比率",
  quick_ratio: "速动比率",
  cash_ratio: "现金比率",
  liability_to_asset: "资产负债率",
  asset_to_equity: "权益乘数",
  yoy_liabilities: "负债同比",
  current_asset_to_asset: "流动资产占总资产比率",
  noncurrent_asset_to_asset: "非流动资产占总资产比率",
  tangible_asset: "有形资产比率",
  ebit_to_interest: "息税前利润与利息之比",
  cfo_to_revenue: "经营现金流与营业收入之比",
  cfo_to_profit: "经营现金流与净利润之比",
  cfo_to_gross_revenue: "经营现金流与营业总收入之比",
  dupont_roe: "杜邦净资产收益率",
  parent_ni_to_ni: "归母净利润占净利润比率",
  ni_to_revenue: "净利润与收入之比",
  tax_burden: "税负因子",
  interest_burden: "利息负担因子",
  ebit_to_revenue: "息税前利润与收入之比",
};

export const FINANCIAL_CHANGE_LABELS = {
  REPORT: "报告",
  DISCLOSED: "新披露",
  REVISED: "报告修订",
  RECOVERED_REPORT: "恢复已存报告事实",
  YOY: "同报告期同比",
  SOURCE_YOY: "供应商同比",
  PRIOR_COMPARABLE: "相邻可比报告期",
  SOURCE_REPORTED_YOY: "供应商同比",
  COMPARABLE_DELTA: "可比变动",
  SAME_SOURCE_DELTA: "同源原生差值",
  TURN_PROFIT: "扭亏为盈",
  TURN_LOSS: "由盈转亏",
  FROM_BREAK_EVEN: "离开盈亏平衡",
  TO_BREAK_EVEN: "转为盈亏平衡",
  UNCHANGED_ZERO: "持续盈亏平衡",
  NO_SIGN_TRANSITION: "同期利润符号未变",
  CNY: "元",
  CNY_PER_SHARE: "元/股",
  SHARES: "股",
  SOURCE_NATIVE: "原生单位待核",
  PERCENTAGE_POINTS: "百分点",
  MULTIPLE: "倍",
  DAYS: "天",
  RATIO: "比例",
  NOT_RETURNED_BY_SOURCE: "来源未返回",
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
  return REASON_LABELS[key] || STATUS_LABELS[key] || localizeBusinessText(str);
}

export function profileRevisionLabel(code) {
  if (!code) return "—";
  const key = String(code).toUpperCase();
  return PROFILE_REVISION_LABELS[key] || `画像口径 ${code}`;
}

export function fepScopeLabel(code) {
  if (!code) return "—";
  const key = String(code).toUpperCase();
  return FEP_SCOPE_LABELS[key] || statusLabel(key);
}

export function fepGroupLabel(code) {
  if (!code) return "—";
  const key = String(code).toUpperCase();
  return FEP_GROUP_LABELS[key] || statusLabel(key);
}

export function fepMetricLabel(code) {
  if (!code) return "—";
  const key = String(code).toUpperCase();
  return FEP_METRIC_LABELS[key] || String(code);
}

export function fepConditionLabel(code) {
  if (!code) return "—";
  const key = String(code).toUpperCase();
  return FEP_CONDITION_LABELS[key] || marketClassLabel(key);
}

/**
 * 将后端复合业务短语（如 "轮动转移(NONE->REJECTED)"、"D0正式准入:LAUNCH_CONFIRM"、
 * "D2新出生:SELECTED"、"D1已证结构变化:BREAKOUT"）翻译为自然中文，避免界面裸露英文状态码。
 */
export function localizeBusinessText(text) {
  if (!text) return "—";
  let out = String(text).trim();
  // 0. 将后端 Radar / D2 内部术语句式转换为直观中文（支持内嵌子句，不限于整句锚定）
  out = out
    .replace(
      /当前episode\(([A-Z0-9_]+)\)成熟度升级至([A-Z0-9_]+)。?/g,
      (_m, sc, mat) => `${scenarioLabel(sc)}升级为${statusLabel(mat)}`,
    )
    .replace(
      /在已证退出后出现新合格信号\(([A-Z0-9_]+)\)，建立带父谱系的新episode。?/g,
      (_m, sc) => `前期退出后再次触发${scenarioLabel(sc)}信号`,
    )
    .replace(
      /首次由无匹配转为合格\(([A-Z0-9_]+)\)并建立episode。?/g,
      (_m, sc) => `首次触发${scenarioLabel(sc)}信号，进入跟踪`,
    )
    .replace(
      /当前episode\(([A-Z0-9_]+)\)成熟度确认下调。?/g,
      (_m, sc) => `${scenarioLabel(sc)}阶段转弱`,
    )
    .replace(
      /当前episode\(([A-Z0-9_]+)\)连续降级达到退出条件。?/g,
      (_m, sc) => `${scenarioLabel(sc)}连续转弱，已退出跟踪`,
    )
    .replace(
      /当前episode\(([A-Z0-9_]+)\)连续无已证改善达到到期上限。?/g,
      (_m, sc) => `${scenarioLabel(sc)}长期无改善，已到期退出`,
    )
    .replace(
      /当前episode\(([A-Z0-9_]+)\)触发冻结失效线或关联支撑硬破坏。?/g,
      (_m, sc) => `${scenarioLabel(sc)}跌破失效位，已失效退出`,
    )
    .replace(
      /同规则可比条件下风险由([A-Z]+)升至([A-Z]+)\(([^)]+)\)。?/g,
      (_m, prev, curr, rs) =>
        `风险由${riskLabel(prev)}升至${riskLabel(curr)}（${reasonLabel(rs)}）`,
    )
    .replace(
      /^同规则可比条件下风险由([A-Z]+)降至([A-Z]+)。?$/,
      (_m, prev, curr) => `风险由${riskLabel(prev)}降至${riskLabel(curr)}`,
    );
  // 1. 翻译 A->B / A→B 状态转移（如 NONE->REJECTED / NONE→REJECTED / PULSE→REJECTED / IN→ACCEPTED）
  out = out.replace(
    /([A-Z][A-Z0-9_]*)\s*(?:->|→)\s*([A-Z][A-Z0-9_]*)/g,
    (_m, from, to) => `${statusLabel(from)} → ${statusLabel(to)}`,
  );
  // 2. 翻译紧贴中文前缀的英文标识（如 轮动脉冲PULSE -> 轮动脉冲）
  out = out.replace(/轮动脉冲\s*PULSE/g, "轮动脉冲");
  // 3. 翻译冒号后的规则/场景/状态/结构标识（如 D0正式准入:LAUNCH_CONFIRM / D2新出生:SELECTED）
  out = out.replace(/[:：]\s*([A-Z][A-Z0-9_]*)/g, (_m, tok) => {
    const mapped =
      SCENARIO_LABELS[tok] ||
      D1_STRUCTURE_LABELS[tok] ||
      RULE_LABELS[tok] ||
      STATUS_LABELS[tok] ||
      REASON_LABELS[tok];
    return mapped ? `：${mapped}` : `：${tok}`;
  });
  // 4. 翻译句子中残留的大写英文枚举词（如 CORE_EARLY / WARM / SINGLE_MODERATE_WARNING）
  out = out.replace(/\b([A-Z][A-Z0-9_]{2,})\b/g, (tok) => {
    return (
      REASON_LABELS[tok] ||
      SCENARIO_LABELS[tok] ||
      RISK_LEVEL_LABELS[tok] ||
      STATUS_LABELS[tok] ||
      RULE_LABELS[tok] ||
      D1_STRUCTURE_LABELS[tok] ||
      tok
    );
  });
  // 5. 翻译整词英文枚举（如果整串是单个大写枚举）
  const upper = out.trim().toUpperCase();
  if (/^[A-Z][A-Z0-9_]+$/.test(upper)) {
    return (
      REASON_LABELS[upper] ||
      SCENARIO_LABELS[upper] ||
      RISK_LEVEL_LABELS[upper] ||
      RULE_LABELS[upper] ||
      STATUS_LABELS[upper] ||
      D1_STRUCTURE_LABELS[upper] ||
      out
    );
  }
  return out;
}

export const SCENARIO_DESCRIPTIONS = {
  CORE_EARLY: {
    summary: "刚冒头的预备役，走势开始转暖，但尚未走出标准确认形态。",
    watch: "重点看它后续能否放量突破平台、站稳均线或走出强势回踩。",
  },
  LAUNCH_CONFIRM: {
    summary:
      "放量突破平台：收盘创近20日新高、量能放大，且收在当日高位（未冲高回落）。",
    watch: "重点看突破后的平台支撑是否守住、不要迅速跌回突破位下方。",
  },
  RECOVERY_TURN: {
    summary:
      "跌完重新站回均线：前期在5日或20日均线下方，今日放量上涨重新站回均线且短期动能转强。",
    watch: "重点看站回均线后能否继续走强，不再次有效跌破触发均线。",
  },
  REPAIR_STRENGTHEN: {
    summary:
      "跌完重新站回均线：前期在5日或20日均线下方，今日放量上涨重新站回均线且短期动能转强。",
    watch: "重点看站回均线后能否继续走强，不再次有效跌破触发均线。",
  },
  STRONG_PULLBACK: {
    summary:
      "强势回踩企稳：前期已走出一波上涨，随后缩量小幅回调未破坏趋势，今日止跌企稳或重新站回短期均线。",
    watch: "重点看回踩确认后的支撑位是否稳固，能否顺势再创新高。",
  },
  TREND_CONTINUE: {
    summary:
      "多头趋势延续：均线呈上涨排列、个股自身强势且有强势板块呼应，今日继续稳步创20日新高。",
    watch: "重点防短期涨太急导致偏离过大，同时守住下方趋势支撑。",
  },
  TREND_CONTINUATION: {
    summary:
      "多头趋势延续：均线呈上涨排列、个股自身强势且有强势板块呼应，今日继续稳步创20日新高。",
    watch: "重点防短期涨太急导致偏离过大，同时守住下方趋势支撑。",
  },
  NONE: {
    summary: "当前未命中任何正式场景规则，也不在活跃跟踪周期内。",
    watch: "可结合下方「入选与未入选解释」查看具体未达标条件。",
  },
};

export const SECTOR_MATURITY_DESCRIPTIONS = {
  CONFIRMED:
    "正式确认：板块强度、动量与参与宽度均已达标，属于当前市场主线或强势方向。",
  WARM: "升温观察：板块动量明显改善、多只成分股开始走强，正在向正式确认演进。",
  PREWATCH: "预观察：板块刚出现初步异动或转暖迹象，仍在早期观察阶段。",
  NONE: "无活跃阶段：当前未进入预观察/升温/确认状态，暂不作为强势主线。",
  UNKNOWN: "阶段暂无法评定：部分历史或成分指标缺失，系统保持诚实未知。",
};

export function scenarioDescription(code) {
  const key = String(code || "NONE").toUpperCase();
  return (
    SCENARIO_DESCRIPTIONS[key] || {
      summary: "系统研究场景，详情可结合下方准入与结构事实查看。",
      watch: "结合趋势、量能与风险分项综合观察。",
    }
  );
}

export function sectorMaturityDescription(code) {
  const key = String(code || "NONE").toUpperCase();
  return (
    SECTOR_MATURITY_DESCRIPTIONS[key] ||
    "板块所处研究阶段，结合强度、宽度与衰竭风险共同观察。"
  );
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
    key === "EXTREME" ||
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
    key === "WARNING" ||
    key === "PAUSED_NOT_QUALIFIED" ||
    key === "PAUSED_UNKNOWN" ||
    key === "UNKNOWN_PAUSED"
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
    key === "MATCH" ||
    key === "LOW"
  ) {
    return "tag tag-down";
  }
  return "tag";
}
