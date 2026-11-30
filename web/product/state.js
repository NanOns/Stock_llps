export const d1MaterialState = {
  data: null,
  controller: null,
  request: 0,
  startedAt: 0,
  board: null,
  boardOffset: 0,
  stockOffset: 0,
  memberOffset: 0,
};

export const byId = (id) => document.getElementById(id);

export function element(tag, text, className) {
  const item = document.createElement(tag);
  if (text !== undefined && text !== null) item.textContent = String(text);
  if (className) item.className = className;
  return item;
}

export function display(value) {
  if (value === undefined || value === null) return "—";
  if (typeof value === "object")
    return (
      value.decimal ??
      value.exact ??
      (value.numerator !== undefined
        ? `${value.numerator}/${value.denominator}`
        : JSON.stringify(value))
    );
  return String(value);
}

export function displayStockName(item) {
  return item?.display_name?.trim() || "名称未知";
}

export function displayStockCode(item, fallback = "") {
  const code = item?.source_symbol || item?.symbol || fallback;
  return typeof code === "string" ? code.replace(/^(SH|SZ|BJ)\./, "") : "";
}

export function displayStockTitle(item, fallback = "") {
  const code = displayStockCode(item, fallback);
  return `${displayStockName(item)}${code ? `（${code}）` : ""}`;
}

export function displayBoardName(item) {
  return item?.board_name?.trim() || "板块名称未知";
}

export function selectProfileScopeFromRecentJobs(
  profiles,
  recentJobs,
  targetSession,
  sourceCaptureId,
) {
  if (!Array.isArray(profiles) || !Array.isArray(recentJobs)) return null;
  const targetProfiles = profiles.filter(
    (item) =>
      item?.complete === true &&
      item.target_session === targetSession &&
      Number(item.source_capture_id) === Number(sourceCaptureId) &&
      item.price_coordinate === "FORWARD_ADJUSTED",
  );
  const job = recentJobs.find((item) => {
    const modules = Array.isArray(item?.selected_modules)
      ? item.selected_modules.map((value) => String(value).toUpperCase())
      : [];
    return (
      item?.target_session === targetSession &&
      Number(item.source_capture_id) === Number(sourceCaptureId) &&
      ["COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"].includes(item.status) &&
      String(item.daily_mode || "").toUpperCase() !== "SOURCE_ONLY" &&
      (modules.includes("CORE_PROFILE") || modules.includes("D0")) &&
      Number.isInteger(item.profile_history_session_count) &&
      item.profile_history_session_count >= 1 &&
      item.profile_history_session_count <= 250
    );
  });
  if (!job) return null;
  const matches = targetProfiles.filter(
    (item) => item.history_session_count === job.profile_history_session_count,
  );
  return {
    history_session_count: job.profile_history_session_count,
    available: matches.length === 1,
  };
}

export function qfqCaptureStateForDate(date, versions) {
  if (!date || !Array.isArray(versions)) {
    return { ready: false, status: "MISSING", captureId: null, entry: null };
  }
  const entry = versions.find((v) => v?.session_date === date) || null;
  if (!entry) {
    return { ready: false, status: "MISSING", captureId: null, entry: null };
  }
  const coverage = entry.qfq_coverage_status || "MISSING";
  if (coverage === "CONFLICT") {
    return { ready: false, status: "CONFLICT", captureId: null, entry };
  }
  const rawId = entry.qfq_source_capture_id;
  const hasId =
    rawId !== null && rawId !== undefined && String(rawId).trim() !== "";
  if (coverage === "COMPLETE" && hasId) {
    return { ready: true, status: "COMPLETE", captureId: rawId, entry };
  }
  return { ready: false, status: coverage, captureId: null, entry };
}

export function resolveQfqContextState(context) {
  if (!context) {
    return { ready: false, status: "MISSING", captureId: null };
  }
  const coverage = context.qfq_coverage_status || "MISSING";
  if (coverage === "CONFLICT") {
    return { ready: false, status: "CONFLICT", captureId: null };
  }
  const rawId = context.qfq_source_capture_id;
  const hasId =
    rawId !== null && rawId !== undefined && String(rawId).trim() !== "";
  if (hasId && coverage !== "MISSING" && coverage !== "INCOMPLETE") {
    return { ready: true, status: coverage, captureId: rawId };
  }
  return {
    ready: false,
    status: hasId ? coverage : "MISSING",
    captureId: null,
  };
}

export function buildAdjacentQfqSourceLaunchWatchRequest(
  context,
  versions,
  options = {},
) {
  const targetQfq = resolveQfqContextState(context);
  if (targetQfq.status === "CONFLICT") {
    return {
      ok: false,
      status: "CONFLICT",
      reason_code: "TARGET_QFQ_CAPTURE_CONFLICT",
      message: `${context?.target_session || "目标日"} 的BaoStock前复权(QFQ)存在多捕获冲突（CONFLICT），拒绝猜测捕获。`,
    };
  }
  if (!targetQfq.ready) {
    return {
      ok: false,
      status: "NOT_COMPUTED",
      reason_code: "TARGET_QFQ_CAPTURE_UNAVAILABLE",
      message: `${context?.target_session || "目标日"} 缺少唯一闭合的BaoStock前复权(QFQ)捕获（${targetQfq.status}），相关QFQ观察为 NOT_COMPUTED。`,
    };
  }
  if (!context?.previous_session) {
    return {
      ok: false,
      status: "NOT_COMPUTED",
      reason_code: "PREVIOUS_SESSION_UNAVAILABLE",
      message: "缺少相邻前一官方会话，跨会话QFQ观察为 NOT_COMPUTED。",
    };
  }
  const beforeQfq = qfqCaptureStateForDate(context.previous_session, versions);
  if (beforeQfq.status === "CONFLICT") {
    return {
      ok: false,
      status: "CONFLICT",
      reason_code: "BEFORE_QFQ_CAPTURE_CONFLICT",
      message: `${context.previous_session} 的BaoStock前复权(QFQ)存在多捕获冲突（CONFLICT），拒绝猜测捕获。`,
    };
  }
  if (!beforeQfq.ready) {
    return {
      ok: false,
      status: "NOT_COMPUTED",
      reason_code: "BEFORE_QFQ_CAPTURE_UNAVAILABLE",
      message: `前一官方会话 ${context.previous_session} 缺少唯一闭合的BaoStock前复权(QFQ)捕获（${beforeQfq.status}），相邻QFQ观察为 NOT_COMPUTED。`,
    };
  }
  const request = {
    before_session: context.previous_session,
    target_session: context.target_session,
    research_cutoff: context.research_cutoff,
    before_source_capture_id: beforeQfq.captureId,
    source_capture_id: targetQfq.captureId,
    industry_snapshot_id: context.industry_snapshot_id,
    concept_snapshot_id: context.concept_snapshot_id,
    ...(Number.isInteger(context.d1_history_session_count) &&
    context.d1_history_session_count >= 2 &&
    context.d1_history_session_count <= 60
      ? { d1_history_session_count: context.d1_history_session_count }
      : {}),
    ...(Number.isInteger(context.stock_history_session_count) &&
    context.stock_history_session_count >= 1 &&
    context.stock_history_session_count <= 250
      ? { history_session_count: context.stock_history_session_count }
      : {}),
    ...(options.watch_group ? { watch_group: options.watch_group } : {}),
    ...(options.board
      ? {
          board_kind: options.board.board_kind,
          board_native_id: options.board.board_native_id,
        }
      : {}),
    offset: options.offset ?? 0,
    limit: options.limit ?? 15,
  };
  return {
    ok: true,
    before_qfq_capture_id: beforeQfq.captureId,
    target_qfq_capture_id: targetQfq.captureId,
    request,
  };
}

export function buildFocusObservationSegmentsQuery(context, options = {}) {
  if (!context?.contextReady) {
    return {
      ok: false,
      status: "UNKNOWN",
      reason_code: "CONTEXT_NOT_READY",
      message: "研究日期上下文尚未就绪；观察段状态 UNKNOWN。",
    };
  }
  const targetQfq = resolveQfqContextState(context);
  if (targetQfq.status === "CONFLICT") {
    return {
      ok: false,
      status: "CONFLICT",
      reason_code: "TARGET_QFQ_CAPTURE_CONFLICT",
      message: `${context.target_session} 的BaoStock前复权(QFQ)存在多捕获冲突（CONFLICT），拒绝猜测捕获。`,
    };
  }
  if (!targetQfq.ready) {
    return {
      ok: false,
      status: "NOT_COMPUTED",
      reason_code: "TARGET_QFQ_CAPTURE_UNAVAILABLE",
      message: `${context.target_session} 缺少唯一闭合的BaoStock前复权(QFQ)捕获（${targetQfq.status}）；观察段与结局 NOT_COMPUTED。`,
    };
  }
  return {
    ok: true,
    qfq_capture_id: targetQfq.captureId,
    query: {
      as_of: context.target_session,
      research_cutoff: context.research_cutoff,
      source_capture_id: targetQfq.captureId,
      rule: options.rule || "ALL",
      status: options.status ?? "ALL",
      event: options.event ?? "ALL",
      offset: options.offset ?? 0,
      limit: options.limit ?? 20,
      event_offset: options.event_offset ?? 0,
      event_limit: options.event_limit ?? 20,
      outcome_horizon: options.outcome_horizon ?? "5",
    },
  };
}

export function buildMarketDetailRows(data, context, helpers) {
  const safeData = data && typeof data === "object" ? data : {};
  const breadthAvailable =
    !["NOT_COMPUTED", "INCOMPLETE"].includes(safeData.status) &&
    Boolean(safeData.denominator);
  const sourceCohort =
    safeData.source_cohort && typeof safeData.source_cohort === "object"
      ? safeData.source_cohort
      : null;
  const axes =
    safeData.market_axes && typeof safeData.market_axes === "object"
      ? safeData.market_axes
      : {};
  const participation = axes.participation || null;
  const trend = axes.trend || null;
  const pressure = axes.pressure || null;
  const composite = axes.composite || null;
  return [
    [
      "来源宽度状态",
      breadthAvailable
        ? safeData.status
        : `${safeData.status || "NOT_COMPUTED"}：${safeData.reason || "该日期来源宽度尚不可用（其它已保存市场轴独立展示）。"}`,
    ],
    [
      "目标日 / 截止",
      `${safeData.target_session || context?.target_session || "UNKNOWN"} / ${safeData.research_cutoff || context?.research_cutoff || "—"}`,
    ],
    [
      "观察范围 / 时态",
      `${safeData.analysis_scope || "SOURCE_MARKET_AXES"} / ${safeData.pit_status || "NON_PIT_RETROSPECTIVE"}`,
    ],
    ["价格坐标", safeData.price_coordinate || "FORWARD_ADJUSTED"],
    ["公式", safeData.metric?.formula || "NOT_COMPUTED"],
    ["精确值", safeData.metric?.exact?.fraction || "NOT_COMPUTED"],
    [
      "宽度分类",
      `${helpers.marketClassText(axes.breadth?.classification)} · B_fixed_source`,
    ],
    ["来源分母", safeData.denominator?.N_source ?? "NOT_COMPUTED"],
    [
      "来源读取覆盖",
      sourceCohort
        ? `目标日有价 ${sourceCohort.target_present_count ?? "UNKNOWN"} · 缺价 ${sourceCohort.target_missing_count ?? "UNKNOWN"} · 读取失败 ${sourceCohort.read_failed_count ?? "UNKNOWN"} · 价格行 ${sourceCohort.price_row_count ?? "UNKNOWN"}`
        : "NOT_COMPUTED（来源宽度未计算）",
    ],
    ["可评价分母", safeData.denominator?.N_eligible ?? "NOT_COMPUTED"],
    ["UNKNOWN", safeData.denominator?.UNKNOWN ?? "NOT_COMPUTED"],
    ["覆盖", safeData.denominator?.coverage?.fraction || "NOT_COMPUTED"],
    [
      "宽度分类分母",
      safeData.denominator
        ? helpers.marketBreadthCountText(safeData.denominator.counts)
        : "NOT_COMPUTED",
    ],
    [
      "宽度未知原因",
      safeData.denominator
        ? helpers.marketBreadthReasonText(
            safeData.denominator.unknown_reason_counts,
          )
        : "NOT_COMPUTED",
    ],
    [
      "市场宽度跨日变化",
      helpers.marketBreadthChangeText(safeData.breadth_change),
    ],
    [
      "正式市场宽度（Research Universe）",
      safeData.formal_market_breadth
        ? `${safeData.formal_market_breadth.status || "UNKNOWN"} · 分母与来源池B_fixed_source独立`
        : "NOT_COMPUTED",
    ],
    [
      "成交参与中位数",
      participation?.metric?.exact
        ? `${participation.metric.exact.display_decimal_12dp} · ${helpers.marketClassText(participation.metric.classification)}`
        : `${helpers.marketStatusText(participation?.status)} · ${participation?.reason || "尚无同日保存事实。"}`,
    ],
    [
      "成交参与分母",
      participation?.denominator
        ? `${helpers.marketStatusText(participation.status)} · 画像 ${participation.denominator.profile_count ?? "UNKNOWN"}/${participation.denominator.source_pool_count ?? "UNKNOWN"} · 可评价 ${participation.denominator.assessable_count ?? "UNKNOWN"} · UNKNOWN ${participation.denominator.unknown_count ?? "UNKNOWN"}`
        : "NOT_COMPUTED（无已保存成交参与分母）",
    ],
    [
      "成交参与未知原因",
      participation?.denominator?.unknown_reason_counts
        ? Object.entries(participation.denominator.unknown_reason_counts)
            .map(
              ([reason, count]) =>
                `${helpers.marketUnknownReasonText(reason)} ${count}`,
            )
            .join("；")
        : "无",
    ],
    [
      "成交参与口径",
      participation?.metric?.exact
        ? `amount_ratio20中位数 · ${participation.price_coordinate} · ${participation.pit_status} · 原生金额单位 ${participation.profile?.amount_unit_status || "UNKNOWN"}（比值无量纲）`
        : "RAW_UNADJUSTED · NON_PIT_RETROSPECTIVE",
    ],
    [
      "趋势轴",
      `${trend?.status || "NOT_COMPUTED"} · ${trend?.reason || "无合法PRIMARY_MARKET参考序列。"}`,
    ],
    [
      "压力轴",
      pressure?.status === "OBSERVED"
        ? `${helpers.marketClassText(pressure.classification)} · 跌停 ${pressure.limit_down_count}/${pressure.assessable_count}（${pressure.exact?.fraction || "UNKNOWN"}）· 覆盖 ${pressure.coverage?.fraction || "UNKNOWN"} · 总体 ${pressure.research_pool_count} · 停牌 ${pressure.suspended_count} · UNKNOWN ${pressure.unknown_count}`
        : `${helpers.marketStatusText(pressure?.status)} · ${pressure?.reason || "缺少日期有效限价制度事实。"}`,
    ],
    [
      "综合研究环境",
      `${composite?.status || "UNKNOWN"}${composite?.label ? ` · ${composite.label}` : ""} · 可能标签 ${composite?.possible_labels?.join("、") || "UNKNOWN"}`,
    ],
    [
      "来源质量 / 可得时间",
      sourceCohort
        ? `${sourceCohort.source_time_quality || "UNKNOWN"} / ${sourceCohort.source_available_at || "UNKNOWN"}`
        : "NOT_COMPUTED（缺少来源宽度上下文）",
    ],
    [
      "窗口",
      helpers.marketLookbackSessionsText(
        safeData.official_calendar?.lookback_sessions,
      ),
    ],
  ];
}

export function planOpenStockCoordinateRequests(
  selected,
  resolvedInfo,
  detail = null,
) {
  const pickId = (...values) => {
    const found = values.find(
      (item) => item !== null && item !== undefined && String(item).trim(),
    );
    return found === undefined ? null : String(found);
  };
  const resolvedRawCaptureId = pickId(
    resolvedInfo?.source_capture_ids_by_coordinate?.RAW_UNADJUSTED,
    selected?.raw_source_capture_id,
  );
  const selectedQfq = resolveQfqContextState(selected);
  const infoQfqCoverage = resolvedInfo?.qfq_coverage_status || null;
  const infoQfqUnavailable =
    infoQfqCoverage === "MISSING" ||
    infoQfqCoverage === "INCOMPLETE" ||
    infoQfqCoverage === "CONFLICT";
  const selectedQfqExplicitlyUnavailable =
    selected &&
    typeof selected.qfq_coverage_status === "string" &&
    selected.qfq_coverage_status !== "" &&
    !selectedQfq.ready;
  const resolvedQfqCaptureId =
    infoQfqUnavailable || selectedQfqExplicitlyUnavailable
      ? null
      : pickId(
          resolvedInfo?.source_capture_ids_by_coordinate?.FORWARD_ADJUSTED,
          selectedQfq.ready ? selectedQfq.captureId : null,
          !selected?.qfq_coverage_status
            ? selected?.qfq_source_capture_id
            : null,
        );
  const detailCoords =
    detail?.source_capture_ids_by_coordinate ||
    detail?.source_version?.source_capture_ids_by_coordinate ||
    detail?.raw?.source_capture_ids_by_coordinate ||
    {};
  const detailRawCaptureId = pickId(
    detailCoords.RAW_UNADJUSTED,
    detail?.raw_source_capture_id,
    detail?.price_coordinate === "RAW_UNADJUSTED"
      ? detail?.source_capture_id
      : null,
    resolvedRawCaptureId,
  );
  const detailQfqCoverage =
    detail?.source_version?.qfq_coverage_status ||
    detail?.qfq_coverage_status ||
    null;
  const detailQfqStatusRaw = detail?.qfq_status || detail?.qfq?.status || null;
  const detailExplicitlyDegraded =
    detail !== null &&
    (detail.degraded_mode === "RAW_ONLY_QFQ_UNAVAILABLE" ||
      detailQfqStatusRaw === "NOT_COMPUTED" ||
      detailQfqStatusRaw === "CONFLICT" ||
      detailQfqCoverage === "MISSING" ||
      detailQfqCoverage === "INCOMPLETE" ||
      detailQfqCoverage === "CONFLICT");
  const detailQfqCaptureId = detailExplicitlyDegraded
    ? null
    : detail !== null
      ? pickId(
          detailCoords.FORWARD_ADJUSTED,
          detail?.qfq_source_capture_id,
          detail?.price_coordinate === "FORWARD_ADJUSTED"
            ? detail?.source_capture_id
            : null,
        )
      : resolvedQfqCaptureId;
  const qfqAvailable = Boolean(detailQfqCaptureId);
  const qfqStatus = qfqAvailable
    ? "AVAILABLE"
    : detailQfqStatusRaw === "CONFLICT" ||
        detailQfqCoverage === "CONFLICT" ||
        infoQfqCoverage === "CONFLICT" ||
        selectedQfq.status === "CONFLICT"
      ? "CONFLICT"
      : "NOT_COMPUTED";
  return {
    resolvedRawCaptureId,
    resolvedQfqCaptureId,
    detailRawCaptureId,
    detailQfqCaptureId,
    qfqAvailable,
    qfqStatus,
    qfqReason: detail?.qfq_reason || null,
    defaultHistoryCoordinate: qfqAvailable
      ? "FORWARD_ADJUSTED"
      : "RAW_UNADJUSTED",
    shouldFetchStoredProfile: qfqAvailable,
    shouldAllowD1Deepen: qfqAvailable,
  };
}

export function buildD1MaterialRequest(context, board, offsets, symbol = null) {
  const targetQfq = resolveQfqContextState(context);
  return {
    target_session: context.target_session,
    research_cutoff: context.research_cutoff,
    source_capture_id: targetQfq.captureId,
    d1_history_session_count: context.d1_history_session_count,
    industry_snapshot_id: context.industry_snapshot_id,
    concept_snapshot_id: context.concept_snapshot_id,
    structure_type: byId("d1StructureType").value,
    material_change_reason: byId("d1MaterialReason").value,
    board_kind: board?.board_kind || byId("boardKind").value,
    board_native_id: board?.board_native_id || null,
    board_offset: offsets.board,
    member_offset: offsets.member,
    stock_offset: offsets.stock,
    board_limit: 15,
    member_limit: 30,
    stock_limit: 30,
    board_search: byId("boardSearch").value.trim() || null,
    member_search: byId("memberSearch").value.trim() || null,
    member_group: byId("memberState").value,
    symbol,
  };
}
