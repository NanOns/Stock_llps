const STATUS_LABELS = {
  AVAILABLE: "可查看",
  BLOCKED_NOT_AUTHORIZED: "受限：数据服务未开放行情执行",
  BLOCKED_SOURCE_NOT_AVAILABLE: "受限：来源不可用",
  BLOCKED_BAOSTOCK_REQUEST_NOT_ENABLED: "BaoStock股票价格请求未启用",
  BLOCKED_HISTORY_INSUFFICIENT: "受限：历史会话不足",
  BLOCKED_HISTORY_WINDOW: "受限：超出历史窗口上限",
  BLOCKED_REQUEST_BUDGET: "受限：超出来源请求预算",
  BLOCKED_INPUT_UNAVAILABLE: "受限：输入配置不可用",
  BLOCKED_SOURCE_CACHE_UNAVAILABLE: "受限：本地来源缓存目录不可用",
  RESET_PREVIEW_INCOMPLETE: "受限：重置预览不完整",
  RESET_RESUME_READY: "可恢复重置任务",
  WAITING_FOR_SOURCE_READER: "受限：来源读取未就绪",
  HISTORY_INSUFFICIENT: "历史会话不足",
  NOT_INITIALIZED: "尚未初始化",
  READY: "可执行",
  READY_SOURCE_CHECK_REQUIRED: "等待开始后核验来源",
  READY_WITH_INCOMPLETE_UNITS: "部分输出受限",
  RUNNING: "运行中",
  COMPLETED: "已完成",
  ALREADY_COMPLETE: "同输入已完成",
  NO_CHANGE: "已完整无变化",
  CLEARED: "已清理",
  NOT_COMPUTED: "未计算",
  NOT_DUE: "未到期",
  INCOMPLETE: "部分完成",
  BLOCKED: "受限",
  FAILED: "失败",
  INTERRUPTED: "中断",
  NOT_STARTED: "待执行",
  SKIPPED_BY_USER: "用户跳过",
  SKIPPED_NOT_IMPLEMENTED: "未实现",
};

const DAILY_KIND_LABELS = {
  CONTINUOUS_DAILY: "连续日更",
  GAP_BACKFILL: "断档 / 内部缺口补齐",
  NO_CHANGE: "已完整无变化",
  NOT_INITIALIZED: "尚未初始化",
};

const PHASE_LABELS = {
  STARTING: "正在初始化任务",
  CACHE_READ: "核验本地原始缓存",
  FETCHING: "下载外部来源中",
  CACHE_WRITE: "写入本地原始缓存",
  PERSISTING: "导入并核验PG中",
  VERIFYING: "独立读回核验中",
  RUNNING: "执行中",
  FINISHED: "已结束",
};

const FALLBACK_STAGE_LABELS = {
  BUSINESS_RESET: "清理业务事实",
  SOURCE_BAOSTOCK_PRICES: "BaoStock股票日线价格",
  SOURCE_BAOSTOCK_UNIVERSE: "BaoStock证券主资料与逐日名录",
  SOURCE_BAOSTOCK_MARKET_INDICES: "BaoStock通用参考指数日线",
  SOURCE_SECTOR_MEMBERS: "TDX行业 / GN概念成员快照",
  CORE_PROFILE: "Core / Profile基础画像",
  CROSS_SECTION: "全市场横截面10因子",
  PRICE_LIMITS: "涨跌停限价",
  LIMIT_UP_LADDER: "连板梯队",
  MARKET_BREADTH: "市场宽度",
  MARKET_PARTICIPATION: "成交参与",
  MARKET_INDICES_ENV: "参考指数因子与市场复合环境",
  STATIC_RESEARCH: "D0场景与Seed池",
  D0_D1: "D0启动与D1结构材料",
  FOCUS_FORMAL: "Focus正式准入",
  FOCUS_RESEARCH_CONTEXT: "冻结规则与T0早期板内观察",
  SECTOR_PULSE: "行业 / 概念PULSE",
  SECTOR_TRANSITION: "行业 / 概念相邻变化",
  SECTOR_FOLLOWUP: "板块跨日跟踪",
  R03_SECTOR_NATIVE: "R03正式板块Native与资格",
  R03_SECTOR_ROTATION: "R03正式Rotation生命周期",
  R03_SECTOR_OVERLAP: "R03正式Overlap簇与代表",
  R03_SECTOR_LOO: "R03正式LOO与支持板块",
  D2_LIFECYCLE: "D2生命周期、风险排序与雷达",
  FORWARD_PATH: "Forward路径",
  COHORT_STATS: "Cohort分组统计",
  FORMAL_FOCUS: "R05正式Focus自动跟踪",
  FORMAL_COHORT: "R05正式13规则Cohort与T0登记",
  FORMAL_BENCHMARK_M5: "R05固定基准与M5对照",
  FORMAL_STRUCTURE_EVENTS: "R05原T0结构首事件",
  FEP_BASELINE: "FEP条件基线",
  OBSERVATION_SEGMENTS: "观察持续分段",
  RPS_PULSE_GROUPS: "RPS位次变化×板块PULSE分组",
};

function byId(id) {
  return document.getElementById(id);
}

function element(tag, text, className) {
  const item = document.createElement(tag);
  if (text !== undefined && text !== null) item.textContent = String(text);
  if (className) item.className = className;
  return item;
}

function statusLabel(status) {
  return STATUS_LABELS[status] || status || "未知";
}

function count(value) {
  return value === null || value === undefined
    ? "未知"
    : Number(value).toLocaleString("zh-CN");
}

function formatDateList(sessions) {
  if (!Array.isArray(sessions) || !sessions.length) return "无";
  if (sessions.length <= 4) return sessions.join("、");
  return `${sessions[0]} 至 ${sessions[sessions.length - 1]}（共 ${sessions.length} 日）`;
}

function formatDuration(startedAt, completedAt) {
  if (!startedAt) return "未开始";
  const startMs = Date.parse(startedAt);
  if (!Number.isFinite(startMs)) return "未知";
  const endMs = completedAt ? Date.parse(completedAt) : Date.now();
  const sec = Math.max(0, Math.floor((endMs - startMs) / 1000));
  if (sec < 60) return `${sec}秒`;
  const min = Math.floor(sec / 60);
  const rem = sec % 60;
  return `${min}分${rem}秒`;
}

function modeForPage(page) {
  return page === "initialize" ? "INITIALIZE" : "MANUAL_DAILY";
}

function resolveStageLabel(stageCode, stageLabelsMap) {
  if (!stageCode) return "未知阶段";
  const map = stageLabelsMap || FALLBACK_STAGE_LABELS;
  if (map[stageCode]) return map[stageCode];
  if (FALLBACK_STAGE_LABELS[stageCode]) return FALLBACK_STAGE_LABELS[stageCode];
  if (String(stageCode).includes(":")) {
    const [base, sub] = String(stageCode).split(":", 2);
    const baseLabel = map[base] || FALLBACK_STAGE_LABELS[base] || base;
    return `${baseLabel}（${sub}）`;
  }
  return String(stageCode);
}

function jobScopeSummaryText(job) {
  if (!job) return "—";
  if (job.mode === "INITIALIZE") {
    const opLabel =
      job.initialization_mode === "RESET_ALL_BUSINESS_FACTS"
        ? "清空重置并初始化"
        : job.operation === "RECOMPUTE"
          ? "重算业务"
          : job.operation === "CLEAR_DERIVED"
            ? "清除业务"
            : "初始化/补缺";
    const mods = Array.isArray(job.selected_modules)
      ? job.selected_modules
      : [];
    const counts = Array.isArray(job.module_output_session_counts)
      ? job.module_output_session_counts
      : [];
    const hasSource = mods.includes("BAOSTOCK_PRICES");
    const baseN = hasSource ? Number(job.history_session_count || 0) : 0;
    const bizIdx = mods.findIndex(
      (m) =>
        ![
          "BAOSTOCK_PRICES",
          "BAOSTOCK_UNIVERSE",
          "BAOSTOCK_MARKET_INDICES",
          "TDX_SECTOR_MEMBERS",
        ].includes(m),
    );
    const bizM = bizIdx >= 0 ? Number(counts[bizIdx] || 0) : 0;
    return `${opLabel} · 基础 ${baseN} 日 / 业务 ${bizM} 日`;
  }
  return `全链日更 · 目标 ${job.target_session || "未知"}`;
}

export function mountDataJobPages(api) {
  const state = {
    activePage: null,
    stageLabels: { ...FALLBACK_STAGE_LABELS },
    capabilities: null,
    pageState: {
      initialize: {
        plan: null,
        planBody: null,
        selectedJobId: null,
        loadSeq: 0,
        planSeq: 0,
        jobSeq: 0,
        pollFailCount: 0,
        initializedInputs: false,
      },
      daily: {
        plan: null,
        planBody: null,
        selectedJobId: null,
        loadSeq: 0,
        planSeq: 0,
        jobSeq: 0,
        pollFailCount: 0,
      },
    },
    pollTimer: null,
    startPending: false,
    loadedStageDetails: new Map(),
  };

  function clearPollTimer() {
    if (state.pollTimer) {
      window.clearTimeout(state.pollTimer);
      state.pollTimer = null;
    }
  }

  function leave() {
    state.activePage = null;
    clearPollTimer();
  }

  function invalidateStart(page) {
    const btn = byId(
      page === "initialize" ? "startDataInit" : "startDataDaily",
    );
    if (btn) btn.disabled = true;
    if (page === "initialize") {
      const confirmBox = byId("dataInitResetConfirm");
      if (confirmBox) confirmBox.checked = false;
    }
    state.pageState[page].planBody = null;
    state.pageState[page].plan = null;
  }

  function parseNonNegativeInt(rawValue, label, maxLimit) {
    const trimmed = String(rawValue ?? "").trim();
    if (trimmed === "") {
      return { ok: false, message: `${label}不能为空。` };
    }
    if (!/^\d+$/.test(trimmed)) {
      return { ok: false, message: `${label}必须是非负整数。` };
    }
    const num = Number(trimmed);
    if (!Number.isSafeInteger(num) || num < 0) {
      return { ok: false, message: `${label}必须是非负整数。` };
    }
    if (maxLimit && num > maxLimit) {
      return {
        ok: false,
        message: `${label}不能超过当前配置上限（${maxLimit} 个官方交易日）。`,
      };
    }
    return { ok: true, value: num };
  }

  function buildRequestBody(page) {
    if (page === "daily") {
      return { body: { mode: "MANUAL_DAILY" } };
    }
    const maxBase =
      state.capabilities?.history_session_count_limits?.maximum || 250;
    const baseParsed = parseNonNegativeInt(
      byId("dataInitBaseSessions").value,
      "基础数据交易日数",
      maxBase,
    );
    if (!baseParsed.ok) return { error: baseParsed.message };
    const bizParsed = parseNonNegativeInt(
      byId("dataInitBusinessSessions").value,
      "系统业务数据交易日数",
      32767,
    );
    if (!bizParsed.ok) return { error: bizParsed.message };
    const operation = byId("dataInitOperation").value || "FILL_MISSING";
    if (operation === "RESET_ALL_BUSINESS_FACTS") {
      if (baseParsed.value <= 0) {
        return {
          error: "清空全部业务事实并重新初始化时，基础数据交易日数必须大于 0。",
        };
      }
      const target = byId("dataInitTarget").value || undefined;
      return {
        body: {
          mode: "INITIALIZE",
          initialization_mode: "RESET_ALL_BUSINESS_FACTS",
          target_session: target,
          history_session_count: baseParsed.value,
          business_output_session_count: bizParsed.value,
          operation: "FILL_MISSING",
        },
      };
    }
    if (baseParsed.value === 0 && bizParsed.value === 0) {
      return { error: "基础数据与系统业务数据交易日数不能同时为 0。" };
    }
    if (operation === "RECOMPUTE" && bizParsed.value <= 0) {
      return {
        error: "重新计算系统业务数据时，系统业务数据交易日数必须大于 0。",
      };
    }
    const target = byId("dataInitTarget").value || undefined;
    return {
      body: {
        mode: "INITIALIZE",
        target_session: target,
        history_session_count: operation === "RECOMPUTE" ? 0 : baseParsed.value,
        business_output_session_count: bizParsed.value,
        operation,
      },
    };
  }

  function updateStartButtonState(page) {
    const startBtn = byId(
      page === "initialize" ? "startDataInit" : "startDataDaily",
    );
    if (!startBtn) return;
    const plan = state.pageState[page].plan;
    const hasRunning = state.capabilities?.running_job?.status === "RUNNING";
    if (!plan || !plan.executable || hasRunning || state.startPending) {
      startBtn.disabled = true;
      return;
    }
    if (
      page === "initialize" &&
      plan.initialization_mode === "RESET_ALL_BUSINESS_FACTS"
    ) {
      const confirmBox = byId("dataInitResetConfirm");
      const previewReady =
        plan.reset_preview?.complete === true &&
        typeof plan.reset_preview_fingerprint === "string" &&
        plan.reset_preview_fingerprint.length > 0;
      startBtn.disabled = !(previewReady && Boolean(confirmBox?.checked));
      return;
    }
    startBtn.disabled = false;
  }

  function renderRunningBanner(page, runningJob) {
    const banner = byId(
      page === "initialize"
        ? "dataInitRunningBanner"
        : "dataDailyRunningBanner",
    );
    if (!banner) return;
    if (!runningJob || runningJob.status !== "RUNNING") {
      banner.hidden = true;
      banner.replaceChildren();
      return;
    }
    const isSameType = runningJob.mode === modeForPage(page);
    const live = runningJob.live_progress;
    const stageText = live?.stage_label
      ? ` · 当前阶段：${live.stage_label}`
      : "";
    banner.hidden = false;
    banner.replaceChildren(
      element(
        "span",
        isSameType
          ? `当前后台正在执行本类型任务（${jobScopeSummaryText(runningJob)}${stageText}），刷新或切页不会中断。`
          : `当前后台正在执行另一类型任务（${runningJob.mode === "INITIALIZE" ? "数据初始化" : "数据日更"} · ${jobScopeSummaryText(runningJob)}${stageText}），本机同一时间仅允许一个写入任务。`,
      ),
    );
  }

  function populateTargets(capabilities) {
    const select = byId("dataInitTarget");
    if (!select) return;
    const cutoff = capabilities.research_cutoff || "9999-12-31";
    const sessions = (capabilities.available_target_sessions || []).filter(
      (session) => String(session) <= cutoff,
    );
    const previous = select.value;
    select.replaceChildren();
    if (!sessions.length) {
      select.append(element("option", "没有可用官方会话", ""));
      select.disabled = true;
      return;
    }
    select.disabled = false;
    for (const session of sessions) {
      const option = element("option", session);
      option.value = session;
      select.append(option);
    }
    select.value = sessions.includes(previous)
      ? previous
      : sessions[sessions.length - 1];
  }

  function renderCapabilities(capabilities) {
    state.capabilities = capabilities;
    if (
      capabilities.stage_labels &&
      typeof capabilities.stage_labels === "object"
    ) {
      state.stageLabels = {
        ...FALLBACK_STAGE_LABELS,
        ...capabilities.stage_labels,
      };
    }
    const summary = capabilities.coverage_summary || {};
    const baseCov = summary.base_coverage || {};
    const bizCov = summary.business_coverage || {};
    const baseText = baseCov.initialized
      ? `基础数据连续完成至 ${baseCov.contiguous_through || "存在前段缺口"}（已覆盖 ${count(baseCov.covered_count)}/${count(baseCov.expected_count)} 日${baseCov.missing_sessions?.length ? `，缺 ${baseCov.missing_sessions.length} 日` : ""}）`
      : "基础数据尚未初始化";
    const bizText = bizCov.initialized
      ? `系统业务连续完成至 ${bizCov.contiguous_through || "存在前段缺口"}（已覆盖 ${count(bizCov.covered_count)}/${count(bizCov.expected_count)} 日${bizCov.missing_sessions?.length ? `，缺 ${bizCov.missing_sessions.length} 日` : ""}）`
      : "系统业务尚未初始化";
    const targetText = `目标官方日 ${summary.target_session || "未知"} · 研究截止 ${capabilities.research_cutoff || "未知"}`;

    byId("dataInitCoverage").textContent =
      `${targetText} · ${baseText} · ${bizText}`;
    const dailyKindLabel =
      DAILY_KIND_LABELS[summary.daily_kind] || summary.daily_kind || "待检查";
    byId("dataDailyCoverage").textContent =
      `${targetText} · ${baseText} · ${bizText} · 本次判定：${dailyKindLabel}`;

    const gateText = capabilities.execution_authorized
      ? "本机运行许可已启用；实际启动前后端将再次核验日历、来源与PG覆盖。"
      : "当前服务未开放真实行情采集许可。预检仅只读核验PG与官方日历，不发起外部请求、不写库。";
    for (const id of ["dataInitGate", "dataDailyGate"]) {
      const el = byId(id);
      el.textContent = gateText;
      el.classList.toggle(
        "job-gate-blocked",
        !capabilities.execution_authorized,
      );
    }

    const maxLimit = capabilities.history_session_count_limits?.maximum;
    if (maxLimit) {
      byId("dataInitBaseSessions").max = String(maxLimit);
      byId("dataInitBaseHelp").textContent =
        `涵盖 BaoStock RAW/QFQ 行情、证券基本资料、逐日名录、参考指数与 TDX 行业/GN 成员快照（当前上限 ${maxLimit} 日）；填 0 表示仅复用已存基础数据。`;
    }
    if (
      !state.pageState.initialize.initializedInputs &&
      capabilities.default_initialize_counts
    ) {
      const defBase =
        capabilities.default_initialize_counts.base_sessions ?? 200;
      const defBiz =
        capabilities.default_initialize_counts.business_sessions ?? 5;
      byId("dataInitBaseSessions").value = String(
        maxLimit ? Math.min(defBase, maxLimit) : defBase,
      );
      byId("dataInitBusinessSessions").value = String(defBiz);
      state.pageState.initialize.initializedInputs = true;
    }

    populateTargets(capabilities);
    renderSourceCacheStatus(
      capabilities.source_cache,
      capabilities.baostock_quota,
      capabilities.running_job,
    );
    renderRunningBanner("initialize", capabilities.running_job);
    renderRunningBanner("daily", capabilities.running_job);
    renderRecent(
      byId("dataInitRecent"),
      capabilities.recent_initialize_jobs,
      "initialize",
    );
    renderRecent(
      byId("dataDailyRecent"),
      capabilities.recent_daily_jobs,
      "daily",
    );
  }

  function renderPlan(plan, page, requestBodyObj) {
    const ps = state.pageState[page];
    ps.plan = plan;
    ps.planBody = requestBodyObj ? JSON.stringify(requestBodyObj) : null;
    const root = byId(page === "initialize" ? "dataInitPlan" : "dataDailyPlan");
    root.replaceChildren();
    byId(
      page === "initialize" ? "dataInitStatus" : "dataDailyStatus",
    ).textContent = statusLabel(plan.status);

    const headline = element(
      "p",
      `预检状态：${statusLabel(plan.status)}${plan.target_session ? ` · 目标官方日 ${plan.target_session}` : ""}`,
      plan.executable ? "job-plan-ready" : "job-plan-blocked",
    );
    root.append(headline);

    if (page === "daily" && plan.daily_scope_summary) {
      const ds = plan.daily_scope_summary;
      const grid = element("div", null, "job-summary-grid");
      const kindText = DAILY_KIND_LABELS[ds.kind] || ds.kind || "未知";
      grid.append(
        element("div", `本次类型：${kindText}`),
        element(
          "div",
          `待补基础日：${formatDateList(ds.baostock_price_sessions)}`,
        ),
        element(
          "div",
          `待补业务日：${formatDateList(ds.missing_business_sessions)}`,
        ),
        element(
          "div",
          `内部缺口日：${formatDateList(ds.internal_gap_sessions)}`,
        ),
      );
      if (ds.mature_followup_sessions?.length) {
        grid.append(
          element(
            "div",
            `到期后继更新日：${formatDateList(ds.mature_followup_sessions)}`,
          ),
        );
      }
      if (ds.reason) {
        root.append(element("p", ds.reason, "job-error"));
      }
      root.append(grid);
    }

    if (plan.two_layer_summary) {
      const base = plan.two_layer_summary.base || {};
      const biz = plan.two_layer_summary.business || {};
      const grid = element("div", null, "job-summary-grid");
      grid.append(
        element(
          "div",
          `基础数据：请求 ${count(base.requested_session_count)} 日${base.start_session ? `（${base.start_session} 至 ${base.end_session}）` : ""} · 待补单元 ${count(base.pending_units)} · 已完整 ${count(base.no_change_units)}`,
        ),
        element(
          "div",
          `系统业务数据：目标 ${count(biz.planned_sessions_count)} 日${biz.start_session ? `（${biz.start_session} 至 ${biz.end_session}）` : ""} · 待补单元 ${count(biz.pending_units)} · 已完整 ${count(biz.no_change_units)} · 未到期 ${count(biz.not_due_units)}`,
        ),
      );
      if (base.warmup_earlier_sessions?.length) {
        grid.append(
          element(
            "div",
            `自动预热更早日期：${formatDateList(base.warmup_earlier_sessions)}（自动复用已存合法基础数据）`,
          ),
        );
      }
      if (base.missing_price_sessions?.length) {
        grid.append(
          element(
            "div",
            `缺失价格会话：${formatDateList(base.missing_price_sessions)}`,
          ),
        );
      }
      root.append(grid);
    }

    if (plan.reset_preview) {
      const rp = plan.reset_preview;
      const box = element("div", null, "job-cleanup-box");
      const fingerprintShort = rp.reset_preview_fingerprint
        ? `${String(rp.reset_preview_fingerprint).slice(0, 12)}…`
        : "缺失";
      box.append(
        element(
          "p",
          `全库业务事实重置预览：${rp.database_name || "stock_a"}.${rp.schema || "stock"} · 影响表 ${count(rp.affected_tables?.length)} 张 · 预计清理 ${count(rp.affected_rows)} 行 · 校验指纹 ${fingerprintShort}`,
        ),
      );
      if (rp.source_preflight_message) {
        box.append(element("p", rp.source_preflight_message, "muted"));
      }
      if (rp.irreversible_warning) {
        box.append(element("p", rp.irreversible_warning, "job-error"));
      }
      const tables = Array.isArray(rp.affected_tables)
        ? rp.affected_tables
        : [];
      const nonEmptyTables = tables.filter((t) => Number(t.row_count || 0) > 0);
      if (tables.length) {
        const tableDetails = document.createElement("details");
        tableDetails.className = "job-stage";
        tableDetails.append(
          element(
            "summary",
            `展开待清理表清单（共 ${count(tables.length)} 张表，其中 ${count(nonEmptyTables.length)} 张非空）`,
          ),
        );
        const list = element("ul", null, "job-reasons");
        for (const item of nonEmptyTables.length ? nonEmptyTables : tables) {
          list.append(
            element("li", `${item.table}：${count(item.row_count)} 行`),
          );
        }
        if (nonEmptyTables.length && nonEmptyTables.length < tables.length) {
          list.append(
            element(
              "li",
              `其余 ${count(tables.length - nonEmptyTables.length)} 张表当前为 0 行`,
            ),
          );
        }
        tableDetails.append(list);
        box.append(tableDetails);
      }
      if (Array.isArray(rp.retained_objects) && rp.retained_objects.length) {
        box.append(
          element("p", `保留不变：${rp.retained_objects.join("；")}`, "muted"),
        );
      }
      if (
        plan.executable &&
        rp.complete === true &&
        plan.reset_preview_fingerprint
      ) {
        const confirmLabel = element("label", null, "job-reset-confirm");
        const checkbox = document.createElement("input");
        checkbox.id = "dataInitResetConfirm";
        checkbox.type = "checkbox";
        checkbox.addEventListener("change", () =>
          updateStartButtonState("initialize"),
        );
        confirmLabel.append(
          checkbox,
          element(
            "span",
            rp.resume_existing_reset
              ? "我已确认恢复上次未完成的重置初始化任务（不会再次清空已清理的数据）"
              : "我已核对上方清理表与行数，确认清空本项目全部业务事实并按所选范围重新初始化",
          ),
        );
        box.append(confirmLabel);
      }
      root.append(box);
    }

    if (plan.cleanup_preview) {
      const cp = plan.cleanup_preview;
      const box = element("div", null, "job-cleanup-box");
      box.append(
        element(
          "p",
          `清理预览：${cp.module_label || cp.module_code} · 目标日 ${formatDateList(cp.target_sessions)} · 影响表 ${count(cp.affected_tables?.length)} 张 · 预计清理 ${count(cp.affected_rows)} 行 · 基础来源保留不变：${cp.raw_rows_untouched === true ? "是" : "未确认"}`,
        ),
      );
      root.append(box);
    }

    const reasons = plan.blocked_reasons || [];
    if (reasons.length) {
      const messages = {
        DATA_EXECUTION_NOT_AUTHORIZED: "当前服务未开放真实行情采集许可。",
        INITIALIZATION_REQUIRED:
          "尚未完成数据初始化；请先在“数据初始化”菜单完成初始化。",
        NO_AUTHORIZED_NEW_OFFICIAL_SESSION: "研究截止内没有待更新的官方会话。",
        HISTORY_INSUFFICIENT_FOR_SOME_OUTPUT_DATES:
          "部分输出日期缺少所需预热历史，将保留未计算。",
        HISTORY_SESSION_COUNT_EXCEEDS_BAOSTOCK_POLICY:
          "请求的基础数据日数超过当前配置上限。",
        BAOSTOCK_REQUEST_BUDGET_EXCEEDED: "预计来源请求超出当前预算上限。",
        SOURCE_CACHE_UNAVAILABLE:
          "本地原始来源缓存目录未配置或不可写，请先在“来源缓存设置”保存合法本机目录。",
        RESET_PREVIEW_OR_DATABASE_IDENTITY_INCOMPLETE:
          "数据库身份或全库重置预览未通过，禁止执行清理。",
      };
      root.append(
        element(
          "p",
          reasons.map((code) => messages[code] || code).join(" "),
          plan.executable ? "muted" : "job-error",
        ),
      );
    }

    // 可展开模块与阶段明细
    const stageUnits = Array.isArray(plan.stage_units) ? plan.stage_units : [];
    if (stageUnits.length) {
      const details = document.createElement("details");
      details.className = "job-stage";
      const byStage = new Map();
      for (const u of stageUnits) {
        const key = u.stage_code || "UNKNOWN";
        if (!byStage.has(key))
          byStage.set(key, {
            total: 0,
            pending: 0,
            noChange: 0,
            notDue: 0,
            notComp: 0,
          });
        const item = byStage.get(key);
        item.total += 1;
        if (u.status === "NOT_STARTED") item.pending += 1;
        else if (u.status === "NO_CHANGE") item.noChange += 1;
        else if (u.status === "NOT_DUE") item.notDue += 1;
        else if (u.status === "NOT_COMPUTED") item.notComp += 1;
      }
      details.append(
        element(
          "summary",
          `展开预计执行阶段（共 ${byStage.size} 个阶段 / ${count(stageUnits.length)} 个业务表单元）`,
        ),
      );
      const list = element("ul", null, "job-reasons");
      for (const [code, stat] of byStage) {
        list.append(
          element(
            "li",
            `${resolveStageLabel(code, state.stageLabels)}：待执行 ${stat.pending} · 已完整 ${stat.noChange} · 未到期 ${stat.notDue}${stat.notComp ? ` · 未计算 ${stat.notComp}` : ""}`,
          ),
        );
      }
      details.append(list);
      root.append(details);
    }

    const startBtn = byId(
      page === "initialize" ? "startDataInit" : "startDataDaily",
    );
    if (page === "initialize") {
      const op = byId("dataInitOperation").value;
      startBtn.textContent =
        op === "RESET_ALL_BUSINESS_FACTS"
          ? "确认清空并重新初始化"
          : op === "RECOMPUTE"
            ? "重新计算系统业务数据"
            : "开始初始化 / 补缺";
    } else {
      const lastDaily = state.capabilities?.latest_daily_job;
      const canRetry =
        lastDaily &&
        ["FAILED", "INTERRUPTED", "INCOMPLETE"].includes(lastDaily.status);
      startBtn.textContent = canRetry ? "继续补缺 / 重试" : "开始日更";
    }
    updateStartButtonState(page);
  }

  async function loadStageRows(
    jobId,
    stageCode,
    container,
    { forceRefresh = false } = {},
  ) {
    const cacheKey = `${jobId}:${stageCode}`;
    if (!forceRefresh && state.loadedStageDetails.has(cacheKey)) {
      renderStageRowsTable(container, state.loadedStageDetails.get(cacheKey));
      return;
    }
    const prevScroll = container.querySelector(".job-table-scroll")?.scrollTop;
    if (!forceRefresh || !container.querySelector(".job-progress-table")) {
      container.replaceChildren(
        element("p", "正在从 PostgreSQL 读取该阶段明细…", "muted"),
      );
    }
    try {
      const res = await api(
        `/api/product/data-jobs?id=${encodeURIComponent(jobId)}&include_progress=1&stage=${encodeURIComponent(stageCode)}`,
      );
      const rows = res.job?.progress || [];
      if (rows.length > 0) {
        state.loadedStageDetails.set(cacheKey, rows);
      } else {
        state.loadedStageDetails.delete(cacheKey);
      }
      renderStageRowsTable(container, rows);
      if (typeof prevScroll === "number") {
        const nextScroll = container.querySelector(".job-table-scroll");
        if (nextScroll) nextScroll.scrollTop = prevScroll;
      }
    } catch (error) {
      if (!forceRefresh) {
        container.replaceChildren(
          element("p", `读取阶段明细失败：${error.message}`, "job-error"),
        );
      }
    }
  }

  function renderStageRowsTable(container, rows) {
    container.replaceChildren();
    if (!rows.length) {
      container.append(element("p", "该阶段暂无明细行。", "muted"));
      return;
    }
    const tableWrap = element("div", null, "job-table-scroll");
    const table = document.createElement("table");
    table.className = "job-progress-table";
    const thead = document.createElement("thead");
    const header = document.createElement("tr");
    for (const title of [
      "业务表",
      "计划会话",
      "预期行",
      "PG读回行",
      "新增 / 变更 / 删除",
      "质量",
      "状态 / 原因",
    ]) {
      header.append(element("th", title));
    }
    thead.append(header);
    table.append(thead);
    const tbody = document.createElement("tbody");
    const rowCountCell = (value) =>
      value === null || value === undefined ? "—" : count(value);
    for (const row of rows) {
      const tr = document.createElement("tr");
      tr.append(
        element("td", String(row.business_table || "")),
        element("td", row.target_session || "—"),
        element("td", rowCountCell(row.expected_rows)),
        element("td", rowCountCell(row.verified_rows)),
        element(
          "td",
          row.inserted_rows === null &&
            row.updated_rows === null &&
            row.deleted_rows === null
            ? "—"
            : `${rowCountCell(row.inserted_rows)} / ${rowCountCell(row.updated_rows)} / ${rowCountCell(row.deleted_rows)}`,
        ),
        element("td", row.quality_status || "—"),
        element(
          "td",
          statusLabel(row.status) +
            (row.error_code ? ` · ${row.error_code}` : "") +
            (row.error_message ? `：${row.error_message}` : ""),
        ),
      );
      tbody.append(tr);
    }
    table.append(tbody);
    tableWrap.append(table);
    container.append(tableWrap);
  }

  function renderProgress(root, job, page) {
    if (!job) {
      delete root.dataset.renderedJobId;
      root.replaceChildren(
        element(
          "p",
          page === "initialize"
            ? "当前没有运行中的数据初始化任务。可在下方“最近任务记录”中点击历史条目查看详情。"
            : "当前没有运行中的数据日更任务。可在下方“最近任务记录”中点击历史条目查看详情。",
          "muted",
        ),
      );
      return;
    }
    const jobIdStr = String(job.job_id || "");
    const sameJob =
      Boolean(jobIdStr) && root.dataset.renderedJobId === jobIdStr;
    let headerSlot = sameJob
      ? root.querySelector(":scope > .job-progress-header-slot")
      : null;
    let stagesSlot = sameJob
      ? root.querySelector(":scope > .job-stages-slot")
      : null;
    if (!headerSlot || !stagesSlot) {
      root.replaceChildren();
      root.dataset.renderedJobId = jobIdStr;
      headerSlot = element("div", null, "job-progress-header-slot");
      stagesSlot = element("div", null, "job-stages-slot");
      root.append(headerSlot, stagesSlot);
    }
    headerSlot.replaceChildren();

    const counts = job.unit_counts || {
      total: job.planned_units || 0,
      succeeded: job.completed_units || 0,
      no_change: 0,
      not_due: 0,
      skipped_by_user: 0,
      skipped_not_implemented: 0,
      failed: 0,
      incomplete: 0,
      running: 0,
      not_started: 0,
    };
    const skippedByUser = Number(counts.skipped_by_user || 0);
    const skippedNotImpl = Number(counts.skipped_not_implemented || 0);
    // 严格对齐后端 finish_job：SKIPPED_NOT_IMPLEMENTED 绝不计入已完成/成功百分比
    const closedTotal = counts.succeeded + counts.not_due + skippedByUser;
    const pct =
      counts.total > 0
        ? Math.min(100, Math.floor((closedTotal / counts.total) * 100))
        : 0;
    const extraParts = [];
    if (skippedByUser > 0) extraParts.push(`用户跳过 ${count(skippedByUser)}`);
    if (skippedNotImpl > 0)
      extraParts.push(`必需未实现 ${count(skippedNotImpl)}`);

    const heading = element("div", null, "job-progress-heading");
    heading.append(
      element(
        "div",
        `${job.mode === "INITIALIZE" ? "数据初始化" : "数据日更"} · ${jobScopeSummaryText(job)} · ${statusLabel(job.status)}`,
        "job-progress-title",
      ),
      element(
        "p",
        `总进度 ${count(closedTotal)}/${count(counts.total)}（${pct}%） · 成功 ${count(counts.succeeded)}${counts.no_change ? `（含无变化 ${count(counts.no_change)}）` : ""} · 未到期 ${count(counts.not_due)} · 运行中 ${count(counts.running)} · 失败/未完成 ${count(counts.failed + counts.incomplete)}${extraParts.length ? ` · ${extraParts.join(" · ")}` : ""}`,
        "job-progress-summary",
      ),
      element(
        "p",
        `开始：${job.started_at || "未开始"} · 已耗时：${formatDuration(job.started_at, job.completed_at)} · 最后更新：${job.updated_at || "未知"}${job.completed_at ? ` · 结束：${job.completed_at}` : ""}`,
        "muted",
      ),
    );
    const barWrap = element("div", null, "job-progress-bar");
    const barFill = element("div", null, "job-progress-bar-fill");
    barFill.style.width = `${pct}%`;
    barWrap.append(barFill);
    heading.append(barWrap);
    headerSlot.append(heading);

    // 实时下载 / 来源缓存 / 当前阶段卡片
    if (job.live_progress) {
      const live = job.live_progress;
      const stats = live.source_cache_stats || null;
      const quota = live.baostock_quota || null;
      if (job.status === "RUNNING" || stats) {
        const liveBox = element("div", null, "job-live-box");
        if (job.status === "RUNNING") {
          const phaseText = PHASE_LABELS[live.phase] || live.phase || "执行中";
          const parts = [
            `当前阶段：${live.stage_label || resolveStageLabel(live.stage_code, state.stageLabels)}（${phaseText}）`,
          ];
          if (live.coordinate) {
            parts.push(
              `坐标：${live.coordinate === "RAW_UNADJUSTED" ? "未复权 RAW" : "前复权 QFQ"}`,
            );
          }
          if (live.total_symbols !== undefined && live.total_symbols !== null) {
            parts.push(
              `证券请求：${count(live.processed_symbols)}/${live.total_symbols > 0 ? count(live.total_symbols) : "总数待确定"}`,
            );
          }
          if (live.batch_index && live.total_batches) {
            parts.push(`批次：${live.batch_index}/${live.total_batches}`);
          }
          if (live.succeeded_symbols !== undefined) {
            parts.push(`成功 ${count(live.succeeded_symbols)}`);
          }
          if (live.failed_symbols) {
            parts.push(`失败 ${count(live.failed_symbols)}`);
          }
          if (live.retry_count) {
            parts.push(`重试 ${count(live.retry_count)}`);
          }
          if (live.session_range) {
            parts.push(`会话范围：${live.session_range}`);
          }
          liveBox.append(element("p", parts.join(" · ")));
        }
        if (stats) {
          const cacheParts = [
            `PG直接复用单元 ${count(stats.pg_reused_units)}`,
            `缓存命中 ${count(stats.cache_hits)}`,
            `缓存缺失 ${count(stats.cache_misses)}`,
          ];
          if (stats.cache_corrupt) {
            cacheParts.push(`损坏拒绝 ${count(stats.cache_corrupt)}`);
          }
          cacheParts.push(
            `新写缓存文件 ${count(stats.cache_writes)}`,
            `外部请求成功 ${count(stats.network_calls_succeeded)}`,
            `失败 ${count(stats.network_calls_failed)}`,
          );
          if (quota && quota.daily_limit !== undefined) {
            cacheParts.push(
              `可证剩余额度 ${count(quota.remaining_calls)}/${count(quota.daily_limit)}`,
            );
          }
          liveBox.append(
            element("p", `来源复用与网络：${cacheParts.join(" · ")}`),
          );
        }
        headerSlot.append(liveBox);
      }
    }

    if (job.last_error_code || job.last_error_message) {
      headerSlot.append(
        element(
          "p",
          `${job.last_error_code || "任务异常"}：${job.last_error_message || "原因未知"}`,
          "job-error",
        ),
      );
    }

    // 两类汇总进度（初始化页面尤为直观）
    const stages = Array.isArray(job.stage_summary) ? job.stage_summary : [];
    if (stages.length) {
      const baseStages = stages.filter((s) => s.layer === "BASE_SOURCE");
      const bizStages = stages.filter((s) => s.layer !== "BASE_SOURCE");
      const layerGrid = element("div", null, "job-summary-grid");
      if (baseStages.length) {
        const bTot = baseStages.reduce((a, s) => a + s.total, 0);
        const bDone = baseStages.reduce((a, s) => a + s.succeeded, 0);
        const bFail = baseStages.reduce(
          (a, s) => a + s.failed + s.incomplete,
          0,
        );
        layerGrid.append(
          element(
            "div",
            `基础数据进度：${count(bDone)}/${count(bTot)} 单元已完成${bFail ? ` · 异常 ${count(bFail)}` : ""}`,
          ),
        );
      }
      if (bizStages.length) {
        const zTot = bizStages.reduce((a, s) => a + s.total, 0);
        const zDone = bizStages.reduce(
          (a, s) => a + s.succeeded + s.not_due,
          0,
        );
        const zFail = bizStages.reduce(
          (a, s) => a + s.failed + s.incomplete,
          0,
        );
        layerGrid.append(
          element(
            "div",
            `系统业务数据进度：${count(zDone)}/${count(zTot)} 单元已闭合${zFail ? ` · 异常 ${count(zFail)}` : ""}`,
          ),
        );
      }
      if (layerGrid.childNodes.length) headerSlot.append(layerGrid);

      // 按阶段折叠明细：同一任务轮询时原地复用 <details>，不折叠用户已打开的阶段
      const inlineRowsByStage = new Map();
      for (const row of job.progress || []) {
        const key = row.stage_code || "UNKNOWN";
        if (!inlineRowsByStage.has(key)) inlineRowsByStage.set(key, []);
        inlineRowsByStage.get(key).push(row);
      }

      const existingByStage = new Map();
      for (const node of stagesSlot.querySelectorAll(
        ":scope > details.job-stage",
      )) {
        if (node.dataset.stageCode) {
          existingByStage.set(node.dataset.stageCode, node);
        }
      }
      const activeStageCodes = new Set();

      for (const stage of stages) {
        const stageCode = String(stage.stage_code || "");
        activeStageCodes.add(stageCode);
        const hasIssueOrRunning =
          stage.running > 0 || stage.failed > 0 || stage.incomplete > 0;
        const doneCount = stage.succeeded + stage.not_due;
        const rangeText =
          stage.first_session && stage.last_session
            ? stage.first_session === stage.last_session
              ? stage.first_session
              : `${stage.first_session} 至 ${stage.last_session}`
            : "";
        const summaryText =
          `${stage.stage_label || resolveStageLabel(stageCode, state.stageLabels)} · ${doneCount}/${stage.total}` +
          (rangeText ? ` · ${rangeText}` : "") +
          (stage.verified_rows
            ? ` · PG读回 ${count(stage.verified_rows)} 行`
            : "") +
          (stage.failed ? ` · 失败 ${stage.failed}` : "") +
          (stage.incomplete ? ` · 未完成 ${stage.incomplete}` : "");
        const stageSig = `${doneCount}/${stage.total}:${stage.running}:${stage.failed}:${stage.incomplete}:${stage.verified_rows || 0}`;
        const inlineRows = inlineRowsByStage.get(stageCode);

        const existing = existingByStage.get(stageCode);
        if (existing) {
          const summaryNode = existing.querySelector(":scope > summary");
          if (summaryNode && summaryNode.textContent !== summaryText) {
            summaryNode.textContent = summaryText;
          }
          const sigChanged = existing.dataset.stageSig !== stageSig;
          existing.dataset.stageSig = stageSig;
          const bodyWrap = existing.querySelector(":scope > .job-stage-body");
          if (bodyWrap) {
            if (inlineRows && inlineRows.length && !job.progress_omitted) {
              if (sigChanged) {
                const prevScroll =
                  bodyWrap.querySelector(".job-table-scroll")?.scrollTop;
                renderStageRowsTable(bodyWrap, inlineRows);
                if (typeof prevScroll === "number") {
                  const nextScroll =
                    bodyWrap.querySelector(".job-table-scroll");
                  if (nextScroll) nextScroll.scrollTop = prevScroll;
                }
              }
            } else if (existing.open && sigChanged) {
              void loadStageRows(job.job_id, stageCode, bodyWrap, {
                forceRefresh: true,
              });
            }
          }
          continue;
        }

        const details = document.createElement("details");
        details.className = "job-stage";
        details.dataset.stageCode = stageCode;
        details.dataset.stageSig = stageSig;
        const summaryNode = document.createElement("summary");
        summaryNode.textContent = summaryText;
        details.append(summaryNode);

        const bodyWrap = element("div", null, "job-stage-body");
        details.append(bodyWrap);

        if (inlineRows && inlineRows.length && !job.progress_omitted) {
          renderStageRowsTable(bodyWrap, inlineRows);
        } else {
          bodyWrap.append(element("p", "展开后按需读取该阶段明细。", "muted"));
        }
        details.addEventListener("toggle", () => {
          if (details.open) {
            const hasTable = Boolean(
              bodyWrap.querySelector(".job-progress-table"),
            );
            void loadStageRows(job.job_id, stageCode, bodyWrap, {
              forceRefresh: !hasTable,
            });
          }
        });
        if (hasIssueOrRunning && inlineRows && inlineRows.length) {
          details.open = true;
        }
        stagesSlot.append(details);
      }

      for (const [code, node] of existingByStage.entries()) {
        if (!activeStageCodes.has(code)) {
          node.remove();
        }
      }
    } else {
      stagesSlot.replaceChildren();
    }
  }

  function renderRecent(root, jobs, page) {
    root.replaceChildren();
    if (!Array.isArray(jobs) || !jobs.length) {
      root.append(element("p", "暂无本类型任务记录。", "muted"));
      return;
    }
    const table = document.createElement("table");
    table.className = "job-recent-table";
    const thead = document.createElement("thead");
    const head = document.createElement("tr");
    for (const title of [
      "范围摘要",
      "目标官方日",
      "状态",
      "更新时间",
      "错误",
    ]) {
      head.append(element("th", title));
    }
    thead.append(head);
    table.append(thead);
    const tbody = document.createElement("tbody");
    for (const job of jobs) {
      const tr = document.createElement("tr");
      tr.className = "job-recent-row-clickable";
      tr.tabIndex = 0;
      tr.dataset.jobId = String(job.job_id);
      if (
        String(job.job_id) === String(state.pageState[page].selectedJobId || "")
      ) {
        tr.classList.add("is-selected");
      }
      tr.append(
        element("td", jobScopeSummaryText(job)),
        element("td", job.target_session || "未知"),
        element("td", statusLabel(job.status)),
        element("td", job.updated_at || "未知"),
        element(
          "td",
          [job.last_error_code, job.last_error_message]
            .filter(Boolean)
            .join("：") || "无",
        ),
      );
      tr.addEventListener("click", () => {
        state.pageState[page].selectedJobId = String(job.job_id);
        void loadJob(String(job.job_id), page, { includeProgress: true });
      });
      tbody.append(tr);
    }
    table.append(tbody);
    root.append(table);
  }

  function schedulePoll(page, jobId, delayMs = 2000) {
    clearPollTimer();
    state.pollTimer = window.setTimeout(() => {
      if (state.activePage !== page) return;
      void loadJob(jobId, page, { includeProgress: false, isPoll: true });
    }, delayMs);
  }

  async function loadJob(
    jobId,
    page,
    { includeProgress = false, isPoll = false } = {},
  ) {
    if (!["initialize", "daily"].includes(page)) return;
    const ps = state.pageState[page];
    const reqSeq = ++ps.jobSeq;
    const mode = modeForPage(page);
    const path = jobId
      ? `/api/product/data-jobs?id=${encodeURIComponent(jobId)}&include_progress=${includeProgress ? "1" : "0"}`
      : `/api/product/data-jobs/latest?mode=${encodeURIComponent(mode)}&include_progress=${includeProgress ? "1" : "0"}`;
    try {
      const result = await api(path);
      if (state.activePage !== page || ps.jobSeq !== reqSeq) return;
      ps.pollFailCount = 0;
      const job = result.job || null;
      if (job?.job_id) {
        ps.selectedJobId = String(job.job_id);
      }
      if (state.capabilities) {
        state.capabilities.running_job = result.running_job || null;
      }
      renderRunningBanner(page, result.running_job);
      updateStartButtonState(page);
      renderProgress(
        byId(page === "initialize" ? "dataInitProgress" : "dataDailyProgress"),
        job,
        page,
      );
      if (job) {
        byId(
          page === "initialize" ? "dataInitStatus" : "dataDailyStatus",
        ).textContent = statusLabel(job.status);
      }
      if (job && job.status === "RUNNING") {
        schedulePoll(page, String(job.job_id), 2500);
      } else if (isPoll && job && job.status !== "RUNNING") {
        // 终态立即刷新覆盖、预检与历史列表
        state.loadedStageDetails.clear();
        await refreshAfterTerminal(page, String(job.job_id));
      }
    } catch (error) {
      if (state.activePage !== page || ps.jobSeq !== reqSeq) return;
      ps.pollFailCount += 1;
      const root = byId(
        page === "initialize" ? "dataInitProgress" : "dataDailyProgress",
      );
      const errBanner = element(
        "p",
        `任务状态读取失败（第 ${ps.pollFailCount} 次，将自动重试，任务状态未改为完成）：${error.message}`,
        "job-error",
      );
      if (root.firstChild) root.prepend(errBanner);
      else root.replaceChildren(errBanner);
      if (isPoll || ps.selectedJobId) {
        const backoff = Math.min(10000, 2000 * ps.pollFailCount);
        schedulePoll(page, ps.selectedJobId, backoff);
      }
    }
  }

  async function refreshAfterTerminal(page, completedJobId) {
    try {
      const capabilities = await api("/api/product/data-jobs/capabilities");
      if (state.activePage !== page) return;
      renderCapabilities(capabilities);
      await loadJob(completedJobId, page, {
        includeProgress: false,
        isPoll: false,
      });
      await preview(page);
    } catch {
      // 已展示终态，后续手动刷新仍可恢复
    }
  }

  async function preview(page) {
    const built = buildRequestBody(page);
    const planRoot = byId(
      page === "initialize" ? "dataInitPlan" : "dataDailyPlan",
    );
    const planBtn = byId(
      page === "initialize" ? "planDataInit" : "planDataDaily",
    );
    if (built.error) {
      invalidateStart(page);
      planRoot.replaceChildren(element("p", built.error, "job-error"));
      return;
    }
    const ps = state.pageState[page];
    const reqSeq = ++ps.planSeq;
    const prevBtnText = planBtn ? planBtn.textContent : "";
    if (planBtn) {
      planBtn.disabled = true;
      planBtn.textContent = "检查中…";
    }
    planRoot.replaceChildren(
      element("p", "正在检查执行范围与 PG 数据覆盖，请稍候…", "muted"),
    );
    try {
      const result = await api("/api/product/data-jobs/plan", built.body);
      if (state.activePage !== page || ps.planSeq !== reqSeq) return;
      renderPlan(result.plan, page, built.body);
    } catch (error) {
      if (state.activePage !== page || ps.planSeq !== reqSeq) return;
      invalidateStart(page);
      planRoot.replaceChildren(
        element("p", `预检失败：${error.message}`, "job-error"),
      );
    } finally {
      if (planBtn && ps.planSeq === reqSeq) {
        planBtn.disabled = false;
        planBtn.textContent = prevBtnText || "检查范围";
      }
    }
  }

  async function load(page) {
    if (!["initialize", "daily"].includes(page)) return;
    clearPollTimer();
    state.activePage = page;
    const ps = state.pageState[page];
    const reqSeq = ++ps.loadSeq;
    const planRoot = byId(
      page === "initialize" ? "dataInitPlan" : "dataDailyPlan",
    );
    const refreshBtn = byId(
      page === "initialize" ? "refreshDataInit" : "refreshDataDaily",
    );
    const statusBadge = byId(
      page === "initialize" ? "dataInitStatus" : "dataDailyStatus",
    );
    const prevRefreshText = refreshBtn ? refreshBtn.textContent : "";
    if (refreshBtn) {
      refreshBtn.disabled = true;
      refreshBtn.textContent = "刷新中…";
    }
    if (statusBadge) statusBadge.textContent = "读取中…";
    planRoot.replaceChildren(
      element("p", "正在读取 PG 覆盖、运行授权与执行范围，请稍候…", "muted"),
    );
    try {
      const capabilities = await api("/api/product/data-jobs/capabilities");
      if (state.activePage !== page || ps.loadSeq !== reqSeq) return;
      renderCapabilities(capabilities);
      const runningJob = capabilities.running_job;
      const activeRunningId =
        runningJob &&
        runningJob.status === "RUNNING" &&
        runningJob.mode === modeForPage(page) &&
        runningJob.job_id
          ? String(runningJob.job_id)
          : null;
      ps.selectedJobId = activeRunningId;
      if (activeRunningId) {
        await loadJob(activeRunningId, page, {
          includeProgress: false,
          isPoll: false,
        });
      } else {
        renderProgress(
          byId(
            page === "initialize" ? "dataInitProgress" : "dataDailyProgress",
          ),
          null,
          page,
        );
        if (statusBadge) statusBadge.textContent = statusLabel("NOT_STARTED");
      }
      if (state.activePage !== page || ps.loadSeq !== reqSeq) return;
      await preview(page);
    } catch (error) {
      if (state.activePage !== page || ps.loadSeq !== reqSeq) return;
      if (statusBadge) statusBadge.textContent = "读取失败";
      planRoot.replaceChildren(
        element("p", `加载失败：${error.message}`, "job-error"),
      );
      invalidateStart(page);
    } finally {
      if (refreshBtn && ps.loadSeq === reqSeq) {
        refreshBtn.disabled = false;
        refreshBtn.textContent = prevRefreshText || "刷新";
      }
    }
  }

  async function start(page) {
    if (state.startPending) return;
    state.startPending = true;
    const btn = byId(
      page === "initialize" ? "startDataInit" : "startDataDaily",
    );
    btn.disabled = true;
    try {
      const built = buildRequestBody(page);
      if (built.error) {
        throw new Error(built.error);
      }
      const ps = state.pageState[page];
      if (ps.planBody !== JSON.stringify(built.body)) {
        await preview(page);
      }
      if (!ps.plan?.executable) {
        throw new Error("当前预检未通过或无需执行，未启动任务。");
      }
      const startPayload = { ...built.body };
      if (
        page === "initialize" &&
        startPayload.initialization_mode === "RESET_ALL_BUSINESS_FACTS"
      ) {
        const confirmBox = byId("dataInitResetConfirm");
        if (!confirmBox?.checked) {
          throw new Error("请先勾选全库重置二次确认后再启动任务。");
        }
        if (!ps.plan.reset_preview_fingerprint) {
          throw new Error("缺少有效的重置预览指纹，请先重新点击“检查范围”。");
        }
        startPayload.reset_confirmed = true;
        startPayload.reset_preview_fingerprint =
          ps.plan.reset_preview_fingerprint;
      }
      byId(
        page === "initialize" ? "dataInitProgress" : "dataDailyProgress",
      ).replaceChildren(element("p", "正在启动任务并初始化实时进度…", "muted"));
      byId(
        page === "initialize" ? "dataInitStatus" : "dataDailyStatus",
      ).textContent = statusLabel("RUNNING");
      const result = await api("/api/product/data-jobs/start", startPayload);
      if (result.accepted === false) {
        renderProgress(
          byId(
            page === "initialize" ? "dataInitProgress" : "dataDailyProgress",
          ),
          null,
          page,
        );
        byId(
          page === "initialize" ? "dataInitStatus" : "dataDailyStatus",
        ).textContent = statusLabel("NOT_STARTED");
        if (result.plan) renderPlan(result.plan, page, built.body);
        return;
      }
      const jobId = result.job_id || result.job?.job_id;
      if (!jobId) {
        throw new Error("服务端未返回有效任务ID。");
      }
      state.loadedStageDetails.clear();
      ps.selectedJobId = String(jobId);
      await loadJob(String(jobId), page, {
        includeProgress: false,
        isPoll: true,
      });
      const caps = await api("/api/product/data-jobs/capabilities");
      if (state.activePage === page) renderCapabilities(caps);
    } catch (error) {
      renderProgress(
        byId(page === "initialize" ? "dataInitProgress" : "dataDailyProgress"),
        null,
        page,
      );
      byId(
        page === "initialize" ? "dataInitStatus" : "dataDailyStatus",
      ).textContent = statusLabel("NOT_STARTED");
      byId(
        page === "initialize" ? "dataInitPlan" : "dataDailyPlan",
      ).replaceChildren(
        element("p", `启动被拒绝：${error.message}`, "job-error"),
      );
    } finally {
      state.startPending = false;
      updateStartButtonState(page);
    }
  }

  function renderSourceCacheStatus(cacheInfo, quotaInfo, runningJob) {
    const val = cacheInfo?.validation || {};
    const valid = Boolean(val.valid);
    const rootText = cacheInfo?.cache_root || "未配置";
    const freeGb =
      typeof val.free_bytes === "number"
        ? ` · 剩余 ${(val.free_bytes / (1024 * 1024 * 1024)).toFixed(1)} GB`
        : "";
    const quotaText =
      quotaInfo && quotaInfo.daily_limit !== undefined
        ? ` · 今日可证剩余额度 ${count(quotaInfo.remaining_calls)}/${count(quotaInfo.daily_limit)}`
        : "";
    const running = runningJob?.status === "RUNNING";
    const summary = valid
      ? `共享原始来源缓存目录：${rootText}（可用${freeGb}${running ? " · 任务运行中禁止换根" : ""}）${quotaText}`
      : `共享原始来源缓存目录：${rootText}（${val.message || "未配置或不可用"}）${quotaText}`;

    const initInput = byId("dataInitSourceCacheRoot");
    const dailyInput = byId("dataDailySourceCacheRoot");
    if (
      initInput &&
      cacheInfo?.cache_root &&
      document.activeElement !== initInput
    ) {
      initInput.value = cacheInfo.cache_root;
    }
    if (
      dailyInput &&
      cacheInfo?.cache_root &&
      document.activeElement !== dailyInput
    ) {
      dailyInput.value = cacheInfo.cache_root;
    }
    const initBtn = byId("saveInitSourceCache");
    const dailyBtn = byId("saveDailySourceCache");
    if (initBtn) initBtn.disabled = running;
    if (dailyBtn) dailyBtn.disabled = running;

    for (const id of [
      "dataInitSourceCacheStatus",
      "dataDailySourceCacheStatus",
    ]) {
      const el = byId(id);
      if (!el) continue;
      el.textContent = summary;
      el.classList.toggle("job-error", !valid);
    }
  }

  async function saveSourceCache(page) {
    const inputId =
      page === "initialize"
        ? "dataInitSourceCacheRoot"
        : "dataDailySourceCacheRoot";
    const statusId =
      page === "initialize"
        ? "dataInitSourceCacheStatus"
        : "dataDailySourceCacheSaveStatus";
    const input = byId(inputId);
    const statusEl = byId(statusId);
    const rawPath = String(input?.value ?? "").trim();
    if (!rawPath) {
      if (statusEl) {
        statusEl.textContent = "请输入本机 Windows 绝对路径（独立专用目录）。";
        statusEl.classList.add("job-error");
      }
      return;
    }
    try {
      const res = await api("/api/product/data-jobs/source-cache", {
        cache_root: rawPath,
        enabled: true,
      });
      if (statusEl) {
        statusEl.textContent = `已保存并验证共享缓存目录：${res.source_cache?.cache_root || rawPath}`;
        statusEl.classList.remove("job-error");
      }
      const caps = await api("/api/product/data-jobs/capabilities");
      renderCapabilities(caps);
      await preview(page);
    } catch (error) {
      if (statusEl) {
        statusEl.textContent = `保存失败：${error.message}`;
        statusEl.classList.add("job-error");
      }
    }
  }

  byId("saveInitSourceCache")?.addEventListener(
    "click",
    () => void saveSourceCache("initialize"),
  );
  byId("saveDailySourceCache")?.addEventListener(
    "click",
    () => void saveSourceCache("daily"),
  );

  byId("planDataInit").addEventListener(
    "click",
    () => void preview("initialize"),
  );
  byId("startDataInit").addEventListener(
    "click",
    () => void start("initialize"),
  );
  byId("refreshDataInit").addEventListener(
    "click",
    () => void load("initialize"),
  );
  byId("planDataDaily").addEventListener("click", () => void preview("daily"));
  byId("startDataDaily").addEventListener("click", () => void start("daily"));
  byId("refreshDataDaily").addEventListener("click", () => void load("daily"));

  for (const id of [
    "dataInitBaseSessions",
    "dataInitBusinessSessions",
    "dataInitTarget",
    "dataInitOperation",
  ]) {
    const el = byId(id);
    if (!el) continue;
    el.addEventListener("input", () => invalidateStart("initialize"));
    el.addEventListener("change", () => invalidateStart("initialize"));
  }

  return { load, leave };
}
