<script setup>
import {
  NAlert,
  NButton,
  NCard,
  NCheckbox,
  NCheckboxGroup,
  NCollapse,
  NCollapseItem,
  NDataTable,
  NEmpty,
  NGi,
  NGrid,
  NInput,
  NInputNumber,
  NModal,
  NPopconfirm,
  NProgress,
  NSelect,
  NSpace,
  NStatistic,
  NTag,
  useMessage,
} from "naive-ui";
import { computed, h, onBeforeUnmount, onMounted, reactive, ref, watch } from "vue";
import {
  cancelResearchJob,
  createStrategy,
  deleteStrategy,
  fetchResearchJobDetail,
  pushStrategyWatchPool,
  submitResearchJob,
  updateStrategy,
} from "../../api/client.js";
import { useTerminalStore } from "../../stores/terminal.js";
import { colorClass, fmtNum, fmtPct } from "../../utils/format.js";
import EChartPanel from "../EChartPanel.vue";
import TradeReplayDrawer from "./TradeReplayDrawer.vue";

const props = defineProps({
  factors: { type: Array, default: () => [] },
  strategies: { type: Array, default: () => [] },
  benchmarkIndices: { type: Array, default: () => [] },
  externalJob: { type: Object, default: null },
});

const emit = defineEmits(["refresh-strategies", "job-finished"]);

const store = useTerminalStore();
const message = useMessage();

// 方案库与保存弹窗
const selectedStrategyId = ref(null);
const showSaveModal = ref(false);
const saveForm = reactive({ name: "", category_tag: "实战选股", description: "" });
const saveBusy = ref(false);

// 回测日期与运行控制
const startDate = ref("");
const endDate = ref("");
const asOfDate = ref("");
const runDoubleCost = ref(true);
const activeJob = ref(null);
const busy = ref(false);
const errorMsg = ref("");
const jobResult = ref(null);
let pollTimer = null;

// K 线交易复盘抽屉
const replayShow = ref(false);
const replayTsCode = ref("");
const replayPosition = ref(null);

// 五段式策略配置表单（零硬编码具体指数代码）
const cfg = reactive({
  decision_at: "EOD_1720",
  benchmark_index_code: null,
  boards: ["MAIN", "CHINEXT", "STAR"],
  exclude_st: true,
  exclude_delisting_period: true,
  min_circ_mv_yi: null,
  max_circ_mv_yi: null,
  min_amount_wan: null,
  exclude_any_tech_risk: false,
  exclude_any_fund_risk: false,
  template_id: null,
  filter_logic: "all",
  filter_rules: [
    { field: "rps20", op: ">=", value: 75 },
  ],
  factor_id: "preset_w1_trend_quality",
  fallback_sort_field: "score_price_base",
  entry_top_k: 10,
  max_per_industry: 3,
  neutralize: false,
  rebalance_mode: "PERIODIC_REBALANCE",
  frequency: "EVERY_N_DAYS",
  every_n_days: 5,
  weekday: 0,
  month_day_rule: "FIRST",
  hold_buffer_k: 20,
  fixed_hold_days: 5,
  initial_cash: 200000,
  max_positions: 10,
  weighting: "EQUAL_WEIGHT",
  max_single_weight_pct: 20,
  max_total_exposure_pct: 100,
  commission_bp: 3,
  slippage_bps: 5,
  board_lot_mode: "STANDARD_100",
  corporate_action_mode: "SIMPLIFIED_EX_DATE_APPROX",
  exit_timing: "CLOSE_CONFIRM_NEXT_OPEN",
  stop_loss_pct: 8,
  atr_stop_mult: null,
  take_profit_pct: null,
  trailing_stop_pct: 10,
  trailing_activate_pct: 5,
  ma_exit: null,
  max_hold_days: null,
  timing_mode: "NONE",
  timing_index_code: null,
  timing_ma_window: 20,
  timing_off_threshold: 35,
  timing_neu_threshold: 55,
  timing_off_exposure_pct: 0,
  timing_neu_exposure_pct: 50,
  timing_force_reduce: false,
});

const DECISION_AT_OPTIONS = [
  { label: "EOD_1720（纯 W1 盘后 17:20）", value: "EOD_1720" },
  { label: "EVENING_2110（晚间 W2+W4）", value: "EVENING_2110" },
  { label: "NEXT_OPEN_0905（次晨 W3 全维）", value: "NEXT_OPEN_0905" },
];

const TEMPLATE_OPTIONS = [
  { label: "不叠加共振模板", value: null },
  { label: "模板①：RRG 领涨改善 + 放量突破 + 主力资金 (EVENING)", value: "RESONANCE_RRG_BREAKOUT_FLOW" },
  { label: "模板②：低估值 5 年分位 + F-Score / SUE 拐点 (EVENING)", value: "RESONANCE_VALUE_EARNINGS" },
  { label: "模板③：户数连降 + 有效回购 + 机构净买 (EVENING)", value: "RESONANCE_CHIPS_REPURCHASE_INST" },
  { label: "模板④：五灯无雷 + 综合主榜 Top N (NEXT_OPEN)", value: "RESONANCE_SAFETY_COMPOSITE_TOP_N" },
];

const FILTER_FIELDS_BY_WAVE = {
  EOD_1720: [
    { label: "RPS20 (20日相对强度)", value: "rps20" },
    { label: "RPS60 (60日相对强度)", value: "rps60" },
    { label: "RPS20_3日变化", value: "rps20_chg3" },
    { label: "市盈率 PE_TTM", value: "pe_ttm" },
    { label: "市净率 PB", value: "pb" },
    { label: "股息率 DV_TTM", value: "dv_ttm" },
    { label: "PE五年分位", value: "pe_ttm_pct5y" },
    { label: "PB五年分位", value: "pb_pct5y" },
    { label: "20日量比 amount_ratio20", value: "amount_ratio20" },
    { label: "60日换手分位", value: "turnover_pct60" },
    { label: "20日新高距离 dist_to_high20", value: "dist_to_high20" },
    { label: "20日波动率 volatility20", value: "volatility20" },
    { label: "基础价量得分 score_price_base", value: "score_price_base" },
    { label: "所属申万L2 20日强度", value: "sw_l2_rs20_pct" },
  ],
  EVENING_2110: [
    { label: "5日主力资金占比 flow_5d_ratio", value: "flow_5d_ratio" },
    { label: "20日主力资金占比 flow_20d_ratio", value: "flow_20d_ratio" },
    { label: "PIT F-Score", value: "f_score" },
    { label: "盈余惊喜 SUE", value: "sue" },
    { label: "晚间三维综合分", value: "evening_3d_composite_score" },
    { label: "申万L2 RRG 相对强度", value: "sw_l2_rs_ratio" },
    { label: "申万L2 RRG 相对动量", value: "sw_l2_rs_momentum" },
  ],
  NEXT_OPEN_0905: [
    { label: "全维综合得分 composite_score", value: "composite_score" },
    { label: "融资净买入占比 margin_net_buy_ratio", value: "margin_net_buy_ratio" },
  ],
};

const availableFilterFields = computed(() => {
  const base = [...FILTER_FIELDS_BY_WAVE.EOD_1720];
  if (cfg.decision_at === "EVENING_2110" || cfg.decision_at === "NEXT_OPEN_0905") {
    base.push(...FILTER_FIELDS_BY_WAVE.EVENING_2110);
  }
  if (cfg.decision_at === "NEXT_OPEN_0905") {
    base.push(...FILTER_FIELDS_BY_WAVE.NEXT_OPEN_0905);
  }
  return base;
});

const factorOptions = computed(() => [
  { label: "不使用因子（按基础字段排序）", value: null },
  ...props.factors.map((f) => ({
    label: `[${f.group_cn || "核心"}] ${f.name_cn || f.factor_id} (${f.minimum_decision_at})`,
    value: f.factor_id,
  })),
]);

const strategyOptions = computed(() =>
  props.strategies.map((s) => ({
    label: `${s.is_starred ? "★ " : ""}${s.name} (${s.decision_at})`,
    value: s.strategy_id,
  })),
);

const benchmarkOptions = computed(() => [
  { label: "不叠加宽指基准", value: null },
  ...props.benchmarkIndices.map((b) => ({
    label: `${b.name} (${b.ts_code})`,
    value: b.ts_code,
  })),
]);

function syncDefaults() {
  const dates = store.availableDates || [];
  if (dates.length) {
    if (!startDate.value) startDate.value = dates[0];
    const latest = store.tradeDate || dates[dates.length - 1];
    endDate.value = latest;
    asOfDate.value = latest;
  }
  if (!cfg.benchmark_index_code && props.benchmarkIndices.length) {
    const primary = props.benchmarkIndices.find((b) => b.role === "PRIMARY_MARKET");
    cfg.benchmark_index_code = primary?.ts_code || props.benchmarkIndices[0].ts_code;
    cfg.timing_index_code = cfg.benchmark_index_code;
  }
}

function addFilterRule() {
  cfg.filter_rules.push({ field: "rps20", op: ">=", value: 70 });
}

function removeFilterRule(idx) {
  cfg.filter_rules.splice(idx, 1);
}

function buildStrategyConfigPayload() {
  const validRules = cfg.filter_rules
    .filter((r) => r.field && r.op && r.value !== "" && r.value !== null && r.value !== undefined)
    .map((r) => ({ field: r.field, op: r.op, value: Number(r.value) }));
  const filterSpec = validRules.length ? { [cfg.filter_logic]: validRules } : null;

  return {
    decision_at: cfg.decision_at,
    benchmark_index_code: cfg.benchmark_index_code || null,
    universe: {
      boards: cfg.boards.length ? cfg.boards : ["MAIN", "CHINEXT", "STAR"],
      exclude_st: cfg.exclude_st,
      exclude_delisting_period: cfg.exclude_delisting_period,
      min_circ_mv: cfg.min_circ_mv_yi != null ? Number(cfg.min_circ_mv_yi) * 1e8 : null,
      max_circ_mv: cfg.max_circ_mv_yi != null ? Number(cfg.max_circ_mv_yi) * 1e8 : null,
      min_amount: cfg.min_amount_wan != null ? Number(cfg.min_amount_wan) * 1e4 : null,
      exclude_any_tech_risk: cfg.exclude_any_tech_risk,
      exclude_any_fund_risk: cfg.exclude_any_fund_risk,
      template_id: cfg.template_id || null,
      filter_spec: filterSpec,
    },
    ranking: {
      factor_id: cfg.factor_id || null,
      neutralize: cfg.neutralize ? { industry: true, size: true } : null,
      fallback_sort_field: cfg.fallback_sort_field || "score_price_base",
      sort_descending: true,
      entry_top_k: Number(cfg.entry_top_k) || 10,
      max_per_industry: cfg.max_per_industry != null ? Number(cfg.max_per_industry) : null,
    },
    rebalance: {
      mode: cfg.rebalance_mode,
      frequency: cfg.frequency,
      every_n_days: Number(cfg.every_n_days) || 5,
      weekday: Number(cfg.weekday) || 0,
      month_day_rule: cfg.month_day_rule,
      hold_buffer_k:
        cfg.hold_buffer_k != null && Number(cfg.hold_buffer_k) >= Number(cfg.entry_top_k)
          ? Number(cfg.hold_buffer_k)
          : null,
      fixed_hold_days: Number(cfg.fixed_hold_days) || 5,
    },
    sizing: {
      initial_cash: Math.max(10000, Number(cfg.initial_cash) || 200000),
      max_positions: Math.max(1, Number(cfg.max_positions) || 10),
      weighting: cfg.weighting,
      max_single_weight: Math.min(1, Math.max(0.01, (Number(cfg.max_single_weight_pct) || 20) / 100)),
      max_total_exposure: Math.min(1, Math.max(0.05, (Number(cfg.max_total_exposure_pct) || 100) / 100)),
      commission_rate: Math.max(0, (Number(cfg.commission_bp) || 0) / 10000),
      slippage_bps: Math.max(0, Number(cfg.slippage_bps) || 0),
      board_lot_mode: cfg.board_lot_mode,
      corporate_action_mode: cfg.corporate_action_mode,
    },
    risk: {
      exit_timing: cfg.exit_timing,
      stop_loss_pct: cfg.stop_loss_pct != null ? Number(cfg.stop_loss_pct) / 100 : null,
      atr_stop_mult: cfg.atr_stop_mult != null ? Number(cfg.atr_stop_mult) : null,
      take_profit_pct: cfg.take_profit_pct != null ? Number(cfg.take_profit_pct) / 100 : null,
      trailing_stop_pct: cfg.trailing_stop_pct != null ? Number(cfg.trailing_stop_pct) / 100 : null,
      trailing_activate_pct: cfg.trailing_activate_pct != null ? Number(cfg.trailing_activate_pct) / 100 : 0,
      ma_exit: cfg.ma_exit || null,
      max_hold_days: cfg.max_hold_days != null ? Number(cfg.max_hold_days) : null,
      market_timing: {
        mode: cfg.timing_mode,
        index_code: cfg.timing_index_code || cfg.benchmark_index_code || "",
        ma_window: Number(cfg.timing_ma_window) || 20,
        risk_off_threshold: Number(cfg.timing_off_threshold) || 35,
        neutral_threshold: Number(cfg.timing_neu_threshold) || 55,
        risk_off_exposure: (Number(cfg.timing_off_exposure_pct) || 0) / 100,
        neutral_exposure: (Number(cfg.timing_neu_exposure_pct) || 50) / 100,
        force_reduce_on_risk_off: cfg.timing_force_reduce,
      },
    },
  };
}

function loadStrategyIntoForm(strategyId) {
  const item = props.strategies.find((s) => s.strategy_id === strategyId);
  if (!item?.config_json) return;
  const c = item.config_json;
  cfg.decision_at = c.decision_at || "EOD_1720";
  cfg.benchmark_index_code = c.benchmark_index_code || null;
  const u = c.universe || {};
  cfg.boards = u.boards || ["MAIN", "CHINEXT", "STAR"];
  cfg.exclude_st = u.exclude_st ?? true;
  cfg.exclude_delisting_period = u.exclude_delisting_period ?? true;
  cfg.min_circ_mv_yi = u.min_circ_mv != null ? u.min_circ_mv / 1e8 : null;
  cfg.max_circ_mv_yi = u.max_circ_mv != null ? u.max_circ_mv / 1e8 : null;
  cfg.min_amount_wan = u.min_amount != null ? u.min_amount / 1e4 : null;
  cfg.exclude_any_tech_risk = !!u.exclude_any_tech_risk;
  cfg.exclude_any_fund_risk = !!u.exclude_any_fund_risk;
  cfg.template_id = u.template_id || null;
  if (u.filter_spec?.all) {
    cfg.filter_logic = "all";
    cfg.filter_rules = u.filter_spec.all.map((r) => ({ ...r }));
  } else if (u.filter_spec?.any) {
    cfg.filter_logic = "any";
    cfg.filter_rules = u.filter_spec.any.map((r) => ({ ...r }));
  } else {
    cfg.filter_rules = [];
  }
  const rk = c.ranking || {};
  cfg.factor_id = rk.factor_id || null;
  cfg.fallback_sort_field = rk.fallback_sort_field || "score_price_base";
  cfg.entry_top_k = rk.entry_top_k || 10;
  cfg.max_per_industry = rk.max_per_industry ?? null;
  cfg.neutralize = !!rk.neutralize;
  const rb = c.rebalance || {};
  cfg.rebalance_mode = rb.mode || "PERIODIC_REBALANCE";
  cfg.frequency = rb.frequency || "EVERY_N_DAYS";
  cfg.every_n_days = rb.every_n_days || 5;
  cfg.weekday = rb.weekday ?? 0;
  cfg.month_day_rule = rb.month_day_rule || "FIRST";
  cfg.hold_buffer_k = rb.hold_buffer_k ?? null;
  cfg.fixed_hold_days = rb.fixed_hold_days || 5;
  const sz = c.sizing || {};
  cfg.initial_cash = sz.initial_cash || 200000;
  cfg.max_positions = sz.max_positions || 10;
  cfg.weighting = sz.weighting || "EQUAL_WEIGHT";
  cfg.max_single_weight_pct = Math.round((sz.max_single_weight || 0.2) * 100);
  cfg.max_total_exposure_pct = Math.round((sz.max_total_exposure || 1) * 100);
  cfg.commission_bp = Number(((sz.commission_rate || 0.0003) * 10000).toFixed(2));
  cfg.slippage_bps = sz.slippage_bps ?? 0;
  cfg.board_lot_mode = sz.board_lot_mode || "STANDARD_100";
  cfg.corporate_action_mode = sz.corporate_action_mode || "SIMPLIFIED_EX_DATE_APPROX";
  const rsk = c.risk || {};
  cfg.exit_timing = rsk.exit_timing || "CLOSE_CONFIRM_NEXT_OPEN";
  cfg.stop_loss_pct = rsk.stop_loss_pct != null ? Number((rsk.stop_loss_pct * 100).toFixed(2)) : null;
  cfg.atr_stop_mult = rsk.atr_stop_mult ?? null;
  cfg.take_profit_pct = rsk.take_profit_pct != null ? Number((rsk.take_profit_pct * 100).toFixed(2)) : null;
  cfg.trailing_stop_pct = rsk.trailing_stop_pct != null ? Number((rsk.trailing_stop_pct * 100).toFixed(2)) : null;
  cfg.trailing_activate_pct = rsk.trailing_activate_pct != null ? Number((rsk.trailing_activate_pct * 100).toFixed(2)) : 0;
  cfg.ma_exit = rsk.ma_exit || null;
  cfg.max_hold_days = rsk.max_hold_days ?? null;
  const mt = rsk.market_timing || {};
  cfg.timing_mode = mt.mode || "NONE";
  cfg.timing_index_code = mt.index_code || cfg.benchmark_index_code;
  cfg.timing_ma_window = mt.ma_window || 20;
  cfg.timing_off_threshold = mt.risk_off_threshold ?? 35;
  cfg.timing_neu_threshold = mt.neutral_threshold ?? 55;
  cfg.timing_off_exposure_pct = Math.round((mt.risk_off_exposure ?? 0) * 100);
  cfg.timing_neu_exposure_pct = Math.round((mt.neutral_exposure ?? 0.5) * 100);
  cfg.timing_force_reduce = !!mt.force_reduce_on_risk_off;
  message.success(`已载入策略：${item.name}`);
}

function openSaveDialog() {
  const cur = props.strategies.find((s) => s.strategy_id === selectedStrategyId.value);
  saveForm.name = cur ? cur.name : `实战轮动策略 ${new Date().toLocaleTimeString("zh-CN", { hour12: false })}`;
  saveForm.category_tag = cur?.category_tag || "实战选股";
  saveForm.description = cur?.description || "";
  showSaveModal.value = true;
}

async function handleSaveStrategy(asNew = true) {
  saveBusy.value = true;
  try {
    const configPayload = buildStrategyConfigPayload();
    if (!asNew && selectedStrategyId.value) {
      await updateStrategy(selectedStrategyId.value, {
        name: saveForm.name,
        category_tag: saveForm.category_tag,
        description: saveForm.description,
        config: configPayload,
      });
      message.success("已更新当前策略方案");
    } else {
      const res = await createStrategy({
        name: saveForm.name,
        category_tag: saveForm.category_tag,
        description: saveForm.description,
        config: configPayload,
      });
      selectedStrategyId.value = res?.strategy?.strategy_id || null;
      message.success("新策略方案已保存至策略库");
    }
    showSaveModal.value = false;
    emit("refresh-strategies");
  } catch (err) {
    message.error(err?.message || "保存策略失败");
  } finally {
    saveBusy.value = false;
  }
}

async function handleDeleteStrategy() {
  if (!selectedStrategyId.value) return;
  try {
    await deleteStrategy(selectedStrategyId.value);
    selectedStrategyId.value = null;
    message.success("已删除策略方案");
    emit("refresh-strategies");
  } catch (err) {
    message.error(err?.message || "删除策略失败");
  }
}

async function handlePushWatchPool() {
  if (!selectedStrategyId.value) {
    message.warning("请先将当前策略保存至策略库，再执行一键推送观察池");
    return;
  }
  try {
    const res = await pushStrategyWatchPool(selectedStrategyId.value, {
      trade_date: store.tradeDate,
      top_k: Number(cfg.entry_top_k) || 10,
    });
    message.success(`已向观察池推送 ${res?.pushed_count ?? 0} 只最新命中标的`);
  } catch (err) {
    message.error(err?.message || "推送观察池失败");
  }
}

async function runStrategyBacktest() {
  if (!store.initialized || !startDate.value) {
    message.warning("请先确认数据湖已初始化并设置起止日期");
    return;
  }
  if (pollTimer) clearInterval(pollTimer);
  busy.value = true;
  errorMsg.value = "";
  jobResult.value = null;
  try {
    const curStrat = props.strategies.find((s) => s.strategy_id === selectedStrategyId.value);
    const configPayload = buildStrategyConfigPayload();
    const title = curStrat
      ? `策略回测 · ${curStrat.name}`
      : `策略回测 · ${cfg.factor_id || cfg.fallback_sort_field} (${cfg.rebalance_mode === "PERIODIC_REBALANCE" ? "轮动" : "固定持仓"} Top${cfg.entry_top_k})`;
    const sub = await submitResearchJob({
      job_type: "STRATEGY_BACKTEST",
      title,
      strategy_id: selectedStrategyId.value || null,
      factor_id: cfg.factor_id || null,
      decision_at: cfg.decision_at,
      request: {
        strategy_config: configPayload,
        start_date: startDate.value,
        end_date: endDate.value || store.tradeDate,
        as_of_date: asOfDate.value || endDate.value || store.tradeDate,
        run_double_cost: runDoubleCost.value,
      },
    });
    activeJob.value = sub?.job || null;
    const jid = activeJob.value?.job_id;
    pollTimer = setInterval(async () => {
      try {
        const res = await fetchResearchJobDetail(jid);
        const job = res?.job;
        if (!job) return;
        activeJob.value = job;
        if (job.status === "SUCCEEDED") {
          clearInterval(pollTimer);
          pollTimer = null;
          jobResult.value = job.result_json;
          busy.value = false;
          emit("job-finished", job);
        } else if (["FAILED", "CANCELLED", "INTERRUPTED"].includes(job.status)) {
          clearInterval(pollTimer);
          pollTimer = null;
          errorMsg.value = job.error_message || `回测任务结束：${job.status}`;
          busy.value = false;
        }
      } catch (e) {
        clearInterval(pollTimer);
        pollTimer = null;
        errorMsg.value = e?.message || "轮询任务状态失败";
        busy.value = false;
      }
    }, 700);
  } catch (err) {
    errorMsg.value = err?.message || "提交策略回测失败";
    busy.value = false;
  }
}

async function cancelActive() {
  if (!activeJob.value?.job_id) return;
  try {
    await cancelResearchJob(activeJob.value.job_id);
    message.info("已发出取消请求");
  } catch (err) {
    message.error(err?.message || "取消失败");
  }
}

function openTradeReplay(posRow) {
  replayTsCode.value = posRow.ts_code;
  replayPosition.value = posRow;
  replayShow.value = true;
}

const perf = computed(() => jobResult.value?.performance || null);
const pSum = computed(() => perf.value?.summary || {});
const curve = computed(() => perf.value?.equity_curve || []);

const navChartOption = computed(() => {
  const rows = curve.value;
  if (!rows.length) return {};
  const hasBench = rows.some((r) => r.benchmark_nav != null);
  const series = [
    {
      name: "策略净值",
      type: "line",
      smooth: true,
      symbol: "none",
      lineStyle: { color: "#ff4d6d", width: 2.4 },
      areaStyle: { opacity: 0.12, color: "#ff4d6d" },
      data: rows.map((r) => (r.nav != null ? Number(r.nav.toFixed(4)) : null)),
    },
  ];
  if (hasBench) {
    series.push(
      {
        name: `基准 (${pSum.value.benchmark_code || "宽指"})`,
        type: "line",
        smooth: true,
        symbol: "none",
        lineStyle: { color: "#94a3b8", width: 1.6, type: "dashed" },
        data: rows.map((r) =>
          r.benchmark_nav != null ? Number(r.benchmark_nav.toFixed(4)) : null,
        ),
      },
      {
        name: "相对超额净值",
        type: "line",
        smooth: true,
        symbol: "none",
        lineStyle: { color: "#06b6d4", width: 1.8 },
        data: rows.map((r) =>
          r.relative_nav != null ? Number(r.relative_nav.toFixed(4)) : null,
        ),
      },
    );
  }
  return {
    backgroundColor: "transparent",
    tooltip: { trigger: "axis" },
    legend: { top: 0, textStyle: { fontSize: 11 } },
    grid: { left: 52, right: 20, top: 32, bottom: 26 },
    xAxis: { type: "category", data: rows.map((r) => r.trade_date) },
    yAxis: { type: "value", scale: true, name: "净值", splitLine: { lineStyle: { opacity: 0.12 } } },
    series,
  };
});

const ddExposureOption = computed(() => {
  const rows = curve.value;
  if (!rows.length) return {};
  return {
    backgroundColor: "transparent",
    tooltip: { trigger: "axis" },
    legend: { top: 0, textStyle: { fontSize: 11 } },
    grid: { left: 52, right: 52, top: 32, bottom: 26 },
    xAxis: { type: "category", data: rows.map((r) => r.trade_date) },
    yAxis: [
      { type: "value", name: "回撤%", max: 0, splitLine: { lineStyle: { opacity: 0.12 } } },
      { type: "value", name: "仓位%", min: 0, max: 100, splitLine: { show: false } },
    ],
    series: [
      {
        name: "水下回撤(%)",
        type: "line",
        symbol: "none",
        lineStyle: { color: "#00e5a0", width: 1.8 },
        areaStyle: { opacity: 0.18, color: "#00e5a0" },
        data: rows.map((r) =>
          r.drawdown != null ? Number((r.drawdown * 100).toFixed(2)) : null,
        ),
      },
      {
        name: "股票仓位(%)",
        type: "bar",
        yAxisIndex: 1,
        barMaxWidth: 10,
        itemStyle: { color: "rgba(99, 102, 241, 0.35)" },
        data: rows.map((r) =>
          r.exposure_ratio != null ? Number((r.exposure_ratio * 100).toFixed(1)) : null,
        ),
      },
    ],
  };
});

const funnelRows = computed(() => {
  const c = jobResult.value?.counts || {};
  return [
    { label: "候选信号总数", count: c.eligible_signals ?? 0 },
    { label: "成功撮合买入", count: c.filled_buys ?? 0 },
    { label: "开盘涨停拦截", count: c.rejected_open_limit_up ?? 0 },
    { label: "停牌拦截", count: c.rejected_suspended ?? 0 },
    { label: "单行业上限拦截", count: c.rejected_industry_cap ?? 0 },
    { label: "市场择时拦截", count: c.rejected_market_timing ?? 0 },
    { label: "满仓 / 已持有拦截", count: (c.rejected_max_positions ?? 0) + (c.rejected_already_held ?? 0) },
    { label: "资金或容量不足", count: (c.rejected_insufficient_cash ?? 0) + (c.rejected_lot_or_capacity_zero ?? 0) },
  ];
});

const positionCols = [
  { title: "代码", key: "ts_code", width: 102, render: (r) => h("span", { class: "mono" }, r.ts_code) },
  { title: "买入日", key: "buy_date", width: 96 },
  { title: "结清日", key: "label_mature_date", width: 96, render: (r) => r.label_mature_date || "持仓中" },
  { title: "退出原因", key: "exit_reason", width: 112, render: (r) => h(NTag, { size: "tiny", round: true }, () => r.exit_reason || "OPEN") },
  {
    title: "净收益率",
    key: "net_return",
    width: 96,
    align: "right",
    render: (r) => h("span", { class: ["num", colorClass(r.net_return)] }, fmtPct(r.net_return, 2, true)),
  },
  { title: "申万L1", key: "sw_l1_code", width: 96 },
  {
    title: "K线复盘",
    key: "replay",
    width: 86,
    render: (r) =>
      h(
        NButton,
        { size: "tiny", type: "primary", secondary: true, onClick: () => openTradeReplay(r) },
        () => "买卖点",
      ),
  },
];

const attrCols = (keyCol, title) => [
  { title, key: keyCol, width: 120 },
  { title: "笔数", key: "trades", width: 58, align: "right" },
  { title: "胜率", key: "win_rate", width: 68, align: "right", render: (r) => fmtPct(r.win_rate, 1) },
  {
    title: "均收益",
    key: "mean_return",
    width: 82,
    align: "right",
    render: (r) => h("span", { class: ["num", colorClass(r.mean_return)] }, fmtPct(r.mean_return, 2, true)),
  },
  {
    title: "净盈亏(元)",
    key: "total_pnl_yuan",
    width: 96,
    align: "right",
    render: (r) => h("span", { class: ["num", colorClass(r.total_pnl_yuan)] }, fmtNum(r.total_pnl_yuan, 1)),
  },
];

watch(
  () => props.externalJob,
  (job) => {
    if (job?.result_json?.performance) {
      activeJob.value = job;
      jobResult.value = job.result_json;
      errorMsg.value = "";
    }
  },
);

watch(() => [store.availableDates, store.tradeDate, props.benchmarkIndices], syncDefaults, {
  immediate: true,
});

onMounted(syncDefaults);
onBeforeUnmount(() => {
  if (pollTimer) clearInterval(pollTimer);
});
</script>

<template>
  <NSpace vertical size="small">
    <!-- 顶部策略方案栏与运行控制 -->
    <NCard size="small">
      <div class="toolbar">
        <NSpace align="center" size="small" wrap>
          <NSelect
            v-model:value="selectedStrategyId"
            size="small"
            clearable
            placeholder="从策略方案库载入..."
            :options="strategyOptions"
            style="width: 240px"
            @update:value="loadStrategyIntoForm"
          />
          <NButton size="small" secondary @click="openSaveDialog">保存方案</NButton>
          <NPopconfirm v-if="selectedStrategyId" @positive-click="handleDeleteStrategy">
            <template #trigger>
              <NButton size="small" tertiary type="error">删除方案</NButton>
            </template>
            确认删除当前已选策略方案？
          </NPopconfirm>
          <NButton size="small" tertiary type="info" @click="handlePushWatchPool">
            推送当日命中至观察池
          </NButton>
        </NSpace>

        <NSpace align="center" size="small" wrap>
          <NInput v-model:value="startDate" size="small" placeholder="起始日" style="width: 112px" />
          <NInput v-model:value="endDate" size="small" placeholder="信号截止" style="width: 112px" />
          <NInput v-model:value="asOfDate" size="small" placeholder="结算截止" style="width: 112px" />
          <NSelect
            v-model:value="cfg.benchmark_index_code"
            size="small"
            :options="benchmarkOptions"
            style="width: 175px"
          />
          <NCheckbox v-model:checked="runDoubleCost">附带 2× 摩擦压测</NCheckbox>
          <NButton
            id="sa-run-strategy-bt-btn"
            size="small"
            type="primary"
            :loading="busy"
            @click="runStrategyBacktest"
          >
            执行实战策略回测
          </NButton>
          <NButton v-if="busy" size="small" tertiary type="error" @click="cancelActive">
            取消
          </NButton>
        </NSpace>
      </div>
      <NProgress
        v-if="busy && activeJob"
        style="margin-top: 8px"
        type="line"
        :percentage="activeJob.progress_pct || 10"
        processing
      >
        {{ activeJob.stage_label }}
      </NProgress>
    </NCard>

    <!-- 五段式可视化策略配置 -->
    <NCard size="small">
      <NCollapse :default-expanded-names="['u', 'r', 's', 'k']">
        <NCollapseItem name="u" title="① 选股池、排雷与 Kleene 多条件过滤">
          <NGrid :cols="4" :x-gap="10" :y-gap="8">
            <NGi>
              <div class="field-lbl">决策波段（全链白名单）</div>
              <NSelect v-model:value="cfg.decision_at" size="small" :options="DECISION_AT_OPTIONS" />
            </NGi>
            <NGi>
              <div class="field-lbl">研究板块范围</div>
              <NCheckboxGroup v-model:value="cfg.boards">
                <NSpace size="small">
                  <NCheckbox value="MAIN" label="主板" />
                  <NCheckbox value="CHINEXT" label="创业板" />
                  <NCheckbox value="STAR" label="科创板" />
                </NSpace>
              </NCheckboxGroup>
            </NGi>
            <NGi>
              <div class="field-lbl">叠加共振基准模板（可选）</div>
              <NSelect v-model:value="cfg.template_id" size="small" :options="TEMPLATE_OPTIONS" />
            </NGi>
            <NGi>
              <div class="field-lbl">硬排雷开关</div>
              <NSpace size="small" wrap>
                <NCheckbox v-model:checked="cfg.exclude_st">排ST</NCheckbox>
                <NCheckbox v-model:checked="cfg.exclude_any_tech_risk">排量价灯</NCheckbox>
                <NCheckbox v-model:checked="cfg.exclude_any_fund_risk">排基本面灯</NCheckbox>
              </NSpace>
            </NGi>

            <NGi>
              <div class="field-lbl">流通市值下限 / 上限（亿元）</div>
              <NSpace size="small">
                <NInputNumber v-model:value="cfg.min_circ_mv_yi" size="small" placeholder="不限" :min="0" style="width: 96px" />
                <NInputNumber v-model:value="cfg.max_circ_mv_yi" size="small" placeholder="不限" :min="0" style="width: 96px" />
              </NSpace>
            </NGi>
            <NGi>
              <div class="field-lbl">当日成交额下限（万元）</div>
              <NInputNumber v-model:value="cfg.min_amount_wan" size="small" placeholder="不限" :min="0" style="width: 140px" />
            </NGi>
            <NGi :span="2">
              <div class="field-lbl">
                自定义多条件筛选树（
                <NSelect
                  v-model:value="cfg.filter_logic"
                  size="tiny"
                  style="width: 96px; display: inline-block"
                  :options="[
                    { label: '全部满足 AND', value: 'all' },
                    { label: '任一满足 OR', value: 'any' },
                  ]"
                />
                ）
              </div>
              <NSpace vertical size="small">
                <div v-for="(rule, idx) in cfg.filter_rules" :key="idx" class="rule-row">
                  <NSelect v-model:value="rule.field" size="tiny" filterable :options="availableFilterFields" style="width: 195px" />
                  <NSelect
                    v-model:value="rule.op"
                    size="tiny"
                    style="width: 72px"
                    :options="['>=', '>', '<=', '<', '==', '!='].map((o) => ({ label: o, value: o }))"
                  />
                  <NInputNumber v-model:value="rule.value" size="tiny" style="width: 100px" />
                  <NButton size="tiny" tertiary type="error" @click="removeFilterRule(idx)">删</NButton>
                </div>
                <NButton size="tiny" dashed @click="addFilterRule">+ 新增筛选条件</NButton>
              </NSpace>
            </NGi>
          </NGrid>
        </NCollapseItem>

        <NCollapseItem name="r" title="② 打分排序源、Top-K 与单行业集中度约束">
          <NGrid :cols="4" :x-gap="10" :y-gap="8">
            <NGi :span="2">
              <div class="field-lbl">排序打分因子（30+ 内置与自定义因子）</div>
              <NSelect v-model:value="cfg.factor_id" size="small" filterable :options="factorOptions" />
            </NGi>
            <NGi>
              <div class="field-lbl">买入候选 Top-K / 单申万L1行业上限</div>
              <NSpace size="small">
                <NInputNumber v-model:value="cfg.entry_top_k" size="small" :min="1" :max="100" style="width: 88px" />
                <NInputNumber v-model:value="cfg.max_per_industry" size="small" placeholder="不限" :min="1" :max="50" style="width: 88px" />
              </NSpace>
            </NGi>
            <NGi style="display: flex; align-items: flex-end">
              <NCheckbox v-model:checked="cfg.neutralize">排序前行业+市值 WLS 中性化</NCheckbox>
            </NGi>
          </NGrid>
        </NCollapseItem>

        <NCollapseItem name="s" title="③ 调仓轮动机制、排名缓冲带与仓位摩擦">
          <NGrid :cols="5" :x-gap="10" :y-gap="8">
            <NGi>
              <div class="field-lbl">调仓模式</div>
              <NSelect
                v-model:value="cfg.rebalance_mode"
                size="small"
                :options="[
                  { label: '定期轮动调仓（实战主力）', value: 'PERIODIC_REBALANCE' },
                  { label: '事件触发固定持有 H 天', value: 'FIXED_HOLD' },
                ]"
              />
            </NGi>
            <NGi v-if="cfg.rebalance_mode === 'PERIODIC_REBALANCE'">
              <div class="field-lbl">轮动频率 / 步长(日)</div>
              <NSpace size="small">
                <NSelect
                  v-model:value="cfg.frequency"
                  size="small"
                  style="width: 105px"
                  :options="[
                    { label: '每N交易日', value: 'EVERY_N_DAYS' },
                    { label: '每周固定', value: 'WEEKLY' },
                    { label: '每月调仓', value: 'MONTHLY' },
                  ]"
                />
                <NInputNumber
                  v-if="cfg.frequency === 'EVERY_N_DAYS'"
                  v-model:value="cfg.every_n_days"
                  size="small"
                  :min="1"
                  :max="60"
                  style="width: 72px"
                />
              </NSpace>
            </NGi>
            <NGi v-else>
              <div class="field-lbl">固定持有天数 H</div>
              <NInputNumber v-model:value="cfg.fixed_hold_days" size="small" :min="1" :max="120" style="width: 100%" />
            </NGi>
            <NGi>
              <div class="field-lbl">排名缓冲带 hold_buffer_k</div>
              <NInputNumber v-model:value="cfg.hold_buffer_k" size="small" placeholder="关闭缓冲" :min="1" :max="500" style="width: 100%" />
            </NGi>
            <NGi>
              <div class="field-lbl">仓位分配权重</div>
              <NSelect
                v-model:value="cfg.weighting"
                size="small"
                :options="[
                  { label: '等权分配', value: 'EQUAL_WEIGHT' },
                  { label: '20日波动率倒数', value: 'INV_VOL' },
                  { label: '因子排名加权', value: 'SCORE_WEIGHTED' },
                ]"
              />
            </NGi>
            <NGi>
              <div class="field-lbl">初始资金(元) / 最大持股</div>
              <NSpace size="small">
                <NInputNumber v-model:value="cfg.initial_cash" size="small" :min="10000" :step="50000" style="width: 112px" />
                <NInputNumber v-model:value="cfg.max_positions" size="small" :min="1" :max="100" style="width: 68px" />
              </NSpace>
            </NGi>

            <NGi>
              <div class="field-lbl">单股上限% / 总仓上限%</div>
              <NSpace size="small">
                <NInputNumber v-model:value="cfg.max_single_weight_pct" size="small" :min="5" :max="100" style="width: 82px" />
                <NInputNumber v-model:value="cfg.max_total_exposure_pct" size="small" :min="10" :max="100" style="width: 82px" />
              </NSpace>
            </NGi>
            <NGi>
              <div class="field-lbl">佣金(万分之) / 滑点(bps)</div>
              <NSpace size="small">
                <NInputNumber v-model:value="cfg.commission_bp" size="small" :min="0" :max="50" style="width: 82px" />
                <NInputNumber v-model:value="cfg.slippage_bps" size="small" :min="0" :max="100" style="width: 82px" />
              </NSpace>
            </NGi>
            <NGi>
              <div class="field-lbl">申报手数规则</div>
              <NSelect
                v-model:value="cfg.board_lot_mode"
                size="small"
                :options="[
                  { label: '标准 100 股整数倍', value: 'STANDARD_100' },
                  { label: '严控科创板 200+1', value: 'STRICT_EXCHANGE' },
                ]"
              />
            </NGi>
            <NGi :span="2">
              <div class="field-lbl">分红送转交割账本</div>
              <NSelect
                v-model:value="cfg.corporate_action_mode"
                size="small"
                :options="[
                  { label: 'SIMPLIFIED_EX_DATE_APPROX（短窗/近似兼容）', value: 'SIMPLIFIED_EX_DATE_APPROX' },
                  { label: 'STRICT_DIVIDEND_LEDGER（严格四日权责账）', value: 'STRICT_DIVIDEND_LEDGER' },
                ]"
              />
            </NGi>
          </NGrid>
        </NCollapseItem>

        <NCollapseItem name="k" title="④ 动态止损止盈、移动回撤、MA 离场与大盘择时">
          <NGrid :cols="5" :x-gap="10" :y-gap="8">
            <NGi>
              <div class="field-lbl">风控撮合时机（严守 T+1）</div>
              <NSelect
                v-model:value="cfg.exit_timing"
                size="small"
                :options="[
                  { label: '收盘确认 → 次日开盘卖(默认)', value: 'CLOSE_CONFIRM_NEXT_OPEN' },
                  { label: '收盘确认 → 当日收盘卖', value: 'CLOSE_CONFIRM_CLOSE_EXIT' },
                ]"
              />
            </NGi>
            <NGi>
              <div class="field-lbl">固定止损(%) / 固定止盈(%)</div>
              <NSpace size="small">
                <NInputNumber v-model:value="cfg.stop_loss_pct" size="small" placeholder="关" :min="1" :max="50" style="width: 82px" />
                <NInputNumber v-model:value="cfg.take_profit_pct" size="small" placeholder="关" :min="1" :max="300" style="width: 82px" />
              </NSpace>
            </NGi>
            <NGi>
              <div class="field-lbl">移动止盈回撤(%) / 激活(%)</div>
              <NSpace size="small">
                <NInputNumber v-model:value="cfg.trailing_stop_pct" size="small" placeholder="关" :min="1" :max="50" style="width: 82px" />
                <NInputNumber v-model:value="cfg.trailing_activate_pct" size="small" :min="0" :max="100" style="width: 82px" />
              </NSpace>
            </NGi>
            <NGi>
              <div class="field-lbl">ATR 止损倍数 / MA 离场</div>
              <NSpace size="small">
                <NInputNumber v-model:value="cfg.atr_stop_mult" size="small" placeholder="关" :min="0.5" :step="0.5" style="width: 78px" />
                <NSelect
                  v-model:value="cfg.ma_exit"
                  size="small"
                  style="width: 88px"
                  :options="[
                    { label: '不启用', value: null },
                    { label: '破MA10', value: 'MA10' },
                    { label: '破MA20', value: 'MA20' },
                    { label: '破MA60', value: 'MA60' },
                  ]"
                />
              </NSpace>
            </NGi>
            <NGi>
              <div class="field-lbl">大盘择时仓位控制</div>
              <NSelect
                v-model:value="cfg.timing_mode"
                size="small"
                :options="[
                  { label: '关闭择时', value: 'NONE' },
                  { label: '宽指均线择时 (纯W1合法)', value: 'INDEX_MA' },
                  { label: '大盘温度计择时 (EVENING+)', value: 'THERMOMETER' },
                ]"
              />
            </NGi>
          </NGrid>
        </NCollapseItem>
      </NCollapse>
    </NCard>

    <NAlert v-if="errorMsg" type="error" :show-icon="false">{{ errorMsg }}</NAlert>

    <!-- 机构级回测报告大屏 -->
    <template v-if="perf">
      <NAlert
        v-if="(jobResult?.counts?.eligible_signals ?? 0) === 0"
        type="info"
        :show-icon="false"
      >
        当前回测区间候选信号为 0（常见原因：所选交易日跨度短于打分因子预热期，或过滤条件过严）。可延长起始日，或切换 0 预热因子（如估值类 val_ep_ttm）后重试。
      </NAlert>
      <NCard size="small" title="机构级策略绩效总览">
        <template #header-extra>
          <NSpace size="small">
            <NTag size="small" round type="info">{{ jobResult.decision_at }}</NTag>
            <NTag size="small" round>{{ jobResult.corporate_action_mode }}</NTag>
            <NTag
              v-if="jobResult.double_cost_stress"
              size="small"
              round
              :type="(jobResult.double_cost_stress.performance_summary?.total_return ?? 0) > 0 ? 'success' : 'warning'"
            >
              2× 摩擦压测收益：{{ fmtPct(jobResult.double_cost_stress.performance_summary?.total_return, 2, true) }}
            </NTag>
          </NSpace>
        </template>

        <NGrid :cols="6" :x-gap="10" :y-gap="8">
          <NGi><NStatistic label="累计收益率" :value="fmtPct(pSum.total_return, 2, true)" /></NGi>
          <NGi><NStatistic label="年化 CAGR" :value="fmtPct(pSum.cagr, 2, true)" /></NGi>
          <NGi><NStatistic label="超额收益" :value="fmtPct(pSum.excess_total_return, 2, true)" /></NGi>
          <NGi><NStatistic label="最大回撤 MDD" :value="fmtPct(pSum.max_drawdown, 2)" /></NGi>
          <NGi><NStatistic label="夏普 / 卡玛" :value="`${fmtNum(pSum.sharpe, 2)} / ${fmtNum(pSum.calmar, 2)}`" /></NGi>
          <NGi><NStatistic label="胜率 / 盈亏比" :value="`${fmtPct(pSum.win_rate, 1)} / ${fmtNum(pSum.payoff_ratio, 2)}`" /></NGi>
          <NGi><NStatistic label="已结清交易" :value="pSum.closed_trades ?? 0" /></NGi>
          <NGi><NStatistic label="年化双边换手" :value="fmtPct(pSum.annualized_turnover, 0)" /></NGi>
          <NGi><NStatistic label="平均仓位利用" :value="fmtPct(pSum.avg_exposure_ratio, 1)" /></NGi>
          <NGi><NStatistic label="总摩擦成本(元)" :value="fmtNum(jobResult.cost_summary?.total, 2)" /></NGi>
          <NGi><NStatistic label="最长水下(日)" :value="pSum.max_underwater_days ?? 0" /></NGi>
          <NGi><NStatistic label="Alpha / Beta" :value="`${fmtPct(pSum.alpha, 1, true)} / ${fmtNum(pSum.beta, 2)}`" /></NGi>
        </NGrid>
      </NCard>

      <div class="two-col">
        <NCard size="small" title="策略净值 vs 基准与相对超额曲线">
          <EChartPanel :option="navChartOption" height="250px" />
        </NCard>
        <NCard size="small" title="动态水下回撤与每日股票仓位">
          <EChartPanel :option="ddExposureOption" height="250px" />
        </NCard>
      </div>

      <!-- 月度收益矩阵热力表 -->
      <NCard v-if="perf.monthly_returns?.length" size="small" title="月度与年度收益热力矩阵">
        <div class="month-table-wrap">
          <table class="month-table">
            <thead>
              <tr>
                <th>年份</th>
                <th v-for="m in 12" :key="m">{{ m }}月</th>
                <th>全年</th>
                <th>超额</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="row in perf.monthly_returns" :key="row.year">
                <td class="mono">{{ row.year }}</td>
                <td
                  v-for="m in 12"
                  :key="m"
                  class="num"
                  :style="{
                    background:
                      row.months[String(m)] == null
                        ? 'transparent'
                        : row.months[String(m)] >= 0
                          ? `rgba(255, 77, 109, ${Math.min(0.45, Math.abs(row.months[String(m)]) * 3)})`
                          : `rgba(0, 229, 160, ${Math.min(0.45, Math.abs(row.months[String(m)]) * 3)})`,
                  }"
                >
                  {{ row.months[String(m)] != null ? fmtPct(row.months[String(m)], 1, true) : "—" }}
                </td>
                <td class="num" style="font-weight: 700">
                  {{ fmtPct(row.year_return, 2, true) }}
                </td>
                <td class="num">{{ fmtPct(row.excess_year_return, 2, true) }}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </NCard>

      <!-- 三大归因卡片 -->
      <div class="three-col">
        <NCard size="small" title="申万 L1 行业收益归因">
          <NDataTable
            size="small"
            :max-height="200"
            :columns="attrCols('sw_l1_code', '申万L1')"
            :data="perf.industry_attribution || []"
            :row-key="(r) => r.sw_l1_code"
          />
        </NCard>
        <NCard size="small" title="退出原因盈亏归因">
          <NDataTable
            size="small"
            :max-height="200"
            :columns="attrCols('exit_reason', '退出原因')"
            :data="perf.exit_reason_attribution || []"
            :row-key="(r) => r.exit_reason"
          />
        </NCard>
        <NCard size="small" title="三层订单执行与拒绝漏斗">
          <NDataTable
            size="small"
            :max-height="200"
            :columns="[
              { title: '环节', key: 'label' },
              { title: '次数', key: 'count', align: 'right', width: 72 },
            ]"
            :data="funnelRows"
            :row-key="(r) => r.label"
          />
        </NCard>
      </div>

      <!-- 持仓批次明细（点击买卖点弹出 K 线复盘抽屉） -->
      <NCard size="small" :title="`持仓批次与交易 K 线复盘 (${(jobResult.positions || []).length} 笔)`">
        <NDataTable
          v-if="jobResult.positions?.length"
          size="small"
          :max-height="260"
          :columns="positionCols"
          :data="jobResult.positions"
          :row-key="(r) => r.lot_id"
          :scroll-x="720"
        />
        <NEmpty v-else size="small" description="当前区间无实际持仓成交记录" />
      </NCard>
    </template>

    <!-- 保存策略方案弹窗 -->
    <NModal v-model:show="showSaveModal" preset="card" title="保存实战策略方案" style="width: 440px">
      <NSpace vertical size="small">
        <div class="field-lbl">策略名称</div>
        <NInput v-model:value="saveForm.name" placeholder="例如：W1低估趋势5日轮动+移动止盈" />
        <div class="field-lbl">分类标签</div>
        <NInput v-model:value="saveForm.category_tag" placeholder="如：价值轮动 / 动量突破" />
        <div class="field-lbl">策略思路备注</div>
        <NInput v-model:value="saveForm.description" type="textarea" :rows="2" />
        <NSpace justify="end" style="margin-top: 8px">
          <NButton v-if="selectedStrategyId" size="small" secondary :loading="saveBusy" @click="handleSaveStrategy(false)">
            覆盖更新当前方案
          </NButton>
          <NButton size="small" type="primary" :loading="saveBusy" @click="handleSaveStrategy(true)">
            另存为新方案
          </NButton>
        </NSpace>
      </NSpace>
    </NModal>

    <!-- 交易 K 线买卖点复盘抽屉 -->
    <TradeReplayDrawer
      v-model:show="replayShow"
      :ts-code="replayTsCode"
      :executions="jobResult?.executions || []"
      :positions="jobResult?.positions || []"
      :position="replayPosition"
    />
  </NSpace>
</template>

<style scoped>
.toolbar {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}
.field-lbl {
  font-size: 11px;
  color: var(--text-muted);
  margin-bottom: 3px;
}
.rule-row {
  display: flex;
  gap: 6px;
  align-items: center;
}
.two-col {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 12px;
}
.three-col {
  display: grid;
  grid-template-columns: 1fr 1fr 0.85fr;
  gap: 12px;
}
.month-table-wrap {
  overflow-x: auto;
}
.month-table {
  width: 100%;
  border-collapse: collapse;
  font-size: 12px;
  text-align: right;
}
.month-table th,
.month-table td {
  padding: 5px 8px;
  border: 1px solid var(--border-glass);
}
.month-table th {
  text-align: center;
  color: var(--text-secondary);
  background: var(--bg-pill);
}
</style>
