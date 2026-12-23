/**
 * 数据初始化页面：
 * - 仅提供两个独立动态范围参数：基础数据最近 N 日、业务数据最近 M 日（不可同时为 0）
 * - 默认补缺（FILL），维护区提供有界重算与受控二次确认 RESET_ALL_BUSINESS_FACTS
 */

import { createEvidenceBlock } from "../../components/evidence.js";
import { openConfirmModal } from "../../components/modal.js";
import { createStatusView } from "../../components/status-view.js";
import { statusLabel } from "../../core/labels.js";
import {
  fetchDataJobCapabilities,
  previewDataJobPlan,
  startDataJob,
} from "./data.js";
import { mountJobProgressPanel } from "./progress.js";

export function mount(root) {
  let destroyed = false;
  let ctrl = new AbortController();
  let caps = null;
  let lastPlan = null;
  let lastRecomputePlan = null;
  let lastLocalRecomputePlan = null;
  let localPreviewSeq = 0;
  let localPreviewAbort = null;
  let lastResetPlan = null;
  let lastResetParams = null;
  const selectedLocalModules = new Set();
  const moduleChipMap = new Map();
  const moduleMetaMap = new Map();

  root.innerHTML = "";
  const header = document.createElement("div");
  header.className = "page-header";
  header.innerHTML =
    '<div class="page-header-left"><h1 class="page-title">数据初始化</h1><span class="page-subtitle">双独立范围参数（N/M，不可同时为0），默认复用已存合法事实补缺</span></div>';

  const formPanel = document.createElement("div");
  formPanel.className = "panel";
  formPanel.innerHTML =
    '<div class="panel-header"><h3 class="panel-title">初始化范围与只读计划预览</h3></div>';
  const formBody = document.createElement("div");
  formBody.className = "panel-body ops-form-body";

  const row = document.createElement("div");
  row.className = "ops-input-row";

  const nLabel = document.createElement("label");
  nLabel.className = "filter-field";
  nLabel.textContent = "基础数据（最近 N 个官方交易日）";
  const nInput = document.createElement("input");
  nInput.type = "number";
  nInput.min = "0";
  nInput.max = "500";
  nInput.value = "200";
  nInput.className = "input-sm";
  nLabel.appendChild(nInput);

  const mLabel = document.createElement("label");
  mLabel.className = "filter-field";
  mLabel.textContent = "业务数据（最近 M 个输出交易日）";
  const mInput = document.createElement("input");
  mInput.type = "number";
  mInput.min = "0";
  mInput.max = "250";
  mInput.value = "5";
  mInput.className = "input-sm";
  mLabel.appendChild(mInput);

  const previewBtn = document.createElement("button");
  previewBtn.type = "button";
  previewBtn.className = "btn btn-sm";
  previewBtn.textContent = "预览初始化计划";

  const startBtn = document.createElement("button");
  startBtn.type = "button";
  startBtn.className = "btn btn-sm btn-primary";
  startBtn.textContent = "启动初始化（仅补缺）";
  startBtn.disabled = true;

  row.append(nLabel, mLabel, previewBtn, startBtn);

  const planResultHost = document.createElement("div");
  planResultHost.appendChild(
    createStatusView({
      kind: "empty",
      inline: true,
      title: "设置 N 与 M 后点击「预览初始化计划」（只读预检，不写入 PG）。",
    }),
  );

  // 折叠高级维护区（保留基础数据重算业务数据 & 受控 RESET）
  const maintDetails = document.createElement("details");
  maintDetails.className = "evidence-block";
  const maintSum = document.createElement("summary");
  maintSum.className = "evidence-summary";
  maintSum.textContent =
    "高级维护区（指定模块局部重算 / 全业务重算 / 受控全业务重置）";
  const maintBody = document.createElement("div");
  maintBody.className = "evidence-content ops-maint-box";

  const maintNote = document.createElement("div");
  maintNote.className = "text-sm text-secondary";
  maintNote.textContent =
    "高风险操作仅允许在后端明确授权且完成实时预览核验与二次确认后执行；局部重算与全业务重算均保留第一层基础数据，不触发外部采集。";

  // 指定阶段 / 模块局部重算面板（复用现有 Coordinator 与真实依赖计划）
  const localBox = document.createElement("div");
  localBox.className = "ops-local-recompute-box";
  const localHeader = document.createElement("div");
  localHeader.className = "ops-local-header";
  const localTitle = document.createElement("div");
  localTitle.className = "ops-local-title";
  localTitle.textContent = "指定阶段 / 模块局部重算（保留基础数据）";
  const localClearBtn = document.createElement("button");
  localClearBtn.type = "button";
  localClearBtn.className = "btn btn-sm";
  localClearBtn.textContent = "清空勾选";
  localHeader.append(localTitle, localClearBtn);

  const localControls = document.createElement("div");
  localControls.className = "ops-input-row";
  const localMLabel = document.createElement("label");
  localMLabel.className = "filter-field";
  localMLabel.textContent = "局部重算最近 M 个输出交易日";
  const localMInput = document.createElement("input");
  localMInput.type = "number";
  localMInput.min = "1";
  localMInput.max = "250";
  localMInput.value = "5";
  localMInput.className = "input-sm";
  localMLabel.appendChild(localMInput);

  const localDownstreamLabel = document.createElement("label");
  localDownstreamLabel.className = "ops-module-chip";
  const localDownstreamCheck = document.createElement("input");
  localDownstreamCheck.type = "checkbox";
  localDownstreamCheck.checked = true;
  localDownstreamLabel.append(
    localDownstreamCheck,
    document.createTextNode("自动联动必要下游依赖"),
  );

  const localPreviewBtn = document.createElement("button");
  localPreviewBtn.type = "button";
  localPreviewBtn.className = "btn btn-sm";
  localPreviewBtn.textContent = "预览局部重算计划（只读）";

  const localStartBtn = document.createElement("button");
  localStartBtn.type = "button";
  localStartBtn.className = "btn btn-sm btn-primary";
  localStartBtn.textContent = "执行局部重算（保留基础数据）";
  localStartBtn.disabled = true;

  localControls.append(
    localMLabel,
    localDownstreamLabel,
    localPreviewBtn,
    localStartBtn,
  );

  const localModuleHost = document.createElement("div");
  const localDepSummary = document.createElement("div");
  localDepSummary.className = "ops-local-summary";
  localDepSummary.textContent =
    "勾选需要修复的基础派生或研究模块后，点击「预览局部重算计划（只读）」查看实际影响范围与必要下游。";
  const localPreviewHost = document.createElement("div");
  localBox.append(
    localHeader,
    localControls,
    localModuleHost,
    localDepSummary,
    localPreviewHost,
  );

  const recomputeActions = document.createElement("div");
  recomputeActions.className = "ops-input-row";
  const recomputePreviewBtn = document.createElement("button");
  recomputePreviewBtn.type = "button";
  recomputePreviewBtn.className = "btn btn-sm";
  recomputePreviewBtn.textContent = "预览重算全部业务数据（保留基础数据）";
  const recomputeStartBtn = document.createElement("button");
  recomputeStartBtn.type = "button";
  recomputeStartBtn.className = "btn btn-sm btn-primary";
  recomputeStartBtn.textContent = "执行重算全部业务数据（保留基础数据）";
  recomputeStartBtn.disabled = true;
  recomputeActions.append(recomputePreviewBtn, recomputeStartBtn);
  const recomputeHost = document.createElement("div");

  const resetActions = document.createElement("div");
  resetActions.className = "ops-input-row";
  const resetPreviewBtn = document.createElement("button");
  resetPreviewBtn.type = "button";
  resetPreviewBtn.className = "btn btn-sm";
  resetPreviewBtn.textContent = "预览全业务事实重置范围（只读）";
  const resetStartBtn = document.createElement("button");
  resetStartBtn.type = "button";
  resetStartBtn.className = "btn btn-sm btn-danger";
  resetStartBtn.textContent = "执行全业务事实重置并重建";
  resetStartBtn.disabled = true;
  resetActions.append(resetPreviewBtn, resetStartBtn);

  const resetHost = document.createElement("div");
  maintBody.append(
    maintNote,
    localBox,
    recomputeActions,
    recomputeHost,
    resetActions,
    resetHost,
  );
  maintDetails.append(maintSum, maintBody);

  formBody.append(row, planResultHost, maintDetails);
  formPanel.appendChild(formBody);

  const progressHost = document.createElement("div");
  root.append(header, formPanel, progressHost);
  const progressHandle = mountJobProgressPanel(progressHost, {
    mode: "INITIALIZE",
  });

  function getValidatedNM() {
    const nRaw = String(nInput.value ?? "").trim();
    const mRaw = String(mInput.value ?? "").trim();
    if (nRaw === "" || mRaw === "") {
      return {
        ok: false,
        error: "请明确填写基础数据 N 与业务数据 M（非负整数）。",
      };
    }
    const n = Number(nRaw);
    const m = Number(mRaw);
    if (!Number.isInteger(n) || !Number.isInteger(m) || n < 0 || m < 0) {
      return { ok: false, error: "N 与 M 必须为非负整数。" };
    }
    if (n === 0 && m === 0) {
      return { ok: false, error: "基础数据 N 与业务数据 M 不可同时为 0。" };
    }
    if (n > 0 && m > 0 && n <= m) {
      return {
        ok: false,
        error: "基础数据 N 与业务数据 M 同时大于 0 时，必须满足 N > M。",
      };
    }
    return { ok: true, n, m };
  }

  previewBtn.addEventListener("click", async () => {
    const check = getValidatedNM();
    planResultHost.innerHTML = "";
    startBtn.disabled = true;
    if (!check.ok) {
      planResultHost.appendChild(
        createStatusView({ kind: "error", inline: true, title: check.error }),
      );
      return;
    }
    planResultHost.appendChild(
      createStatusView({
        kind: "loading",
        inline: true,
        title: "正在生成初始化计划预览…",
      }),
    );
    try {
      const resp = await previewDataJobPlan(
        {
          mode: "INITIALIZE",
          operation: "FILL_MISSING",
          history_session_count: check.n,
          business_output_session_count: check.m,
        },
        { signal: ctrl.signal },
      );
      if (destroyed) return;
      const plan = resp?.plan || resp || {};
      lastPlan = plan;
      const canRun =
        Boolean(plan.executable) && Boolean(caps?.execution_authorized);
      startBtn.disabled = !canRun;
      planResultHost.innerHTML = "";
      planResultHost.appendChild(
        createEvidenceBlock({
          summary: `初始化计划：${statusLabel(plan.status || "AVAILABLE")}（N=${check.n}, M=${check.m}）`,
          open: true,
          rows: [
            ["模式", "数据初始化 / 仅补缺复用（保留已存合法事实）"],
            ["目标日期", plan.target_session || caps?.research_cutoff || "—"],
            [
              "服务写授权",
              caps?.execution_authorized
                ? "已授权"
                : statusLabel(
                    caps?.execution_reason || "BLOCKED_NOT_AUTHORIZED",
                  ),
            ],
            ["说明", plan.reason || plan.summary || plan.message || "—"],
          ],
        }),
      );
    } catch (err) {
      if (err?.name === "AbortError" || destroyed) return;
      planResultHost.innerHTML = "";
      planResultHost.appendChild(
        createStatusView({
          kind: "error",
          inline: true,
          title: "初始化计划预览失败",
          detail: err.message,
        }),
      );
    }
  });

  startBtn.addEventListener("click", () => {
    const check = getValidatedNM();
    if (!check.ok || !lastPlan || !caps?.execution_authorized) return;
    openConfirmModal({
      title: "确认启动数据初始化",
      bodyText: `将以默认补缺模式启动初始化（基础 ${check.n} 日 / 业务 ${check.m} 日）。`,
      confirmLabel: "确认启动",
      onConfirm: async () => {
        await startDataJob({
          mode: "INITIALIZE",
          operation: "FILL_MISSING",
          history_session_count: check.n,
          business_output_session_count: check.m,
        });
        progressHandle.refresh();
      },
    });
  });

  function getCurrentLocalRecomputeKey() {
    return JSON.stringify({
      m: String(localMInput.value).trim(),
      include_downstream: Boolean(localDownstreamCheck.checked),
      modules: Array.from(selectedLocalModules).sort(),
    });
  }

  function invalidateLocalPreview() {
    localPreviewSeq += 1;
    if (localPreviewAbort) {
      localPreviewAbort.abort();
      localPreviewAbort = null;
      localPreviewHost.innerHTML = "";
    }
    lastLocalRecomputePlan = null;
    localStartBtn.disabled = true;
  }

  function computeLocalDownstreamSet() {
    const downstream = new Set();
    if (!localDownstreamCheck.checked) return downstream;
    for (const code of selectedLocalModules) {
      const meta = moduleMetaMap.get(code);
      const list = Array.isArray(meta?.transitive_downstream_modules)
        ? meta.transitive_downstream_modules
        : [];
      for (const dep of list) {
        if (!selectedLocalModules.has(dep)) downstream.add(dep);
      }
    }
    return downstream;
  }

  function labelForModule(code) {
    return moduleMetaMap.get(code)?.label || code;
  }

  function refreshLocalSelectionUI() {
    const downstream = computeLocalDownstreamSet();
    for (const [code, entry] of moduleChipMap.entries()) {
      const isSelected = selectedLocalModules.has(code);
      const isDownstream = !isSelected && downstream.has(code);
      entry.input.checked = isSelected;
      entry.chip.classList.toggle("is-selected", isSelected);
      entry.chip.classList.toggle("is-downstream", isDownstream);
    }
    if (selectedLocalModules.size === 0) {
      localDepSummary.textContent =
        "勾选需要修复的基础派生或研究模块后，点击「预览局部重算计划（只读）」查看实际影响范围与必要下游。";
      return;
    }
    const selLabels = Array.from(selectedLocalModules).map(labelForModule);
    if (localDownstreamCheck.checked) {
      const depLabels = Array.from(downstream).map(labelForModule);
      localDepSummary.textContent =
        depLabels.length > 0
          ? `已选 ${selLabels.length} 项（${selLabels.join("、")}）；将自动联动 ${depLabels.length} 项必要下游（${depLabels.join("、")}）。`
          : `已选 ${selLabels.length} 项（${selLabels.join("、")}）；无额外必要下游模块。`;
    } else {
      localDepSummary.textContent = `已选 ${selLabels.length} 项（${selLabels.join("、")}）；未开启自动联动下游（仅重算已勾选模块）。`;
    }
  }

  function renderLocalModulePicker(modules) {
    localModuleHost.innerHTML = "";
    moduleChipMap.clear();
    moduleMetaMap.clear();
    const list = Array.isArray(modules) ? modules : [];
    const groups = [
      {
        layer: "BASE",
        title: "第二层：基础派生模块（复用已存第一层行情/名录）",
      },
      { layer: "RESEARCH", title: "第三层：正式研究与验证模块" },
    ];
    for (const group of groups) {
      const items = list.filter(
        (m) => m && m.layer === group.layer && m.implemented && m.available,
      );
      if (!items.length) continue;
      const gTitle = document.createElement("div");
      gTitle.className = "ops-module-group-title";
      gTitle.textContent = group.title;
      const grid = document.createElement("div");
      grid.className = "ops-module-grid";
      for (const item of items) {
        moduleMetaMap.set(item.code, item);
        const chip = document.createElement("label");
        chip.className = "ops-module-chip";
        chip.dataset.moduleCode = item.code;
        const input = document.createElement("input");
        input.type = "checkbox";
        input.value = item.code;
        input.addEventListener("change", () => {
          if (input.checked) {
            selectedLocalModules.add(item.code);
          } else {
            selectedLocalModules.delete(item.code);
          }
          invalidateLocalPreview();
          refreshLocalSelectionUI();
        });
        chip.append(input, document.createTextNode(item.label || item.code));
        grid.appendChild(chip);
        moduleChipMap.set(item.code, { chip, input });
      }
      localModuleHost.append(gTitle, grid);
    }
    refreshLocalSelectionUI();
  }

  localClearBtn.addEventListener("click", () => {
    selectedLocalModules.clear();
    invalidateLocalPreview();
    localPreviewHost.innerHTML = "";
    refreshLocalSelectionUI();
  });
  localMInput.addEventListener("input", invalidateLocalPreview);
  localDownstreamCheck.addEventListener("change", () => {
    invalidateLocalPreview();
    refreshLocalSelectionUI();
  });

  function buildLocalRecomputePayload(localM) {
    const baseModules = [];
    const researchModules = [];
    for (const code of selectedLocalModules) {
      const layer = moduleMetaMap.get(code)?.layer;
      if (layer === "BASE") baseModules.push(code);
      else if (layer === "RESEARCH") researchModules.push(code);
    }
    return {
      mode: "INITIALIZE",
      operation: "RECOMPUTE",
      initialization_mode: "REUSE_RAW",
      history_session_count: 0,
      base_modules: baseModules,
      research_modules: researchModules,
      output_session_count: localM,
      include_downstream: Boolean(localDownstreamCheck.checked),
    };
  }

  localPreviewBtn.addEventListener("click", async () => {
    const localM = Number(localMInput.value);
    localPreviewHost.innerHTML = "";
    invalidateLocalPreview();
    if (selectedLocalModules.size === 0) {
      localPreviewHost.appendChild(
        createStatusView({
          kind: "error",
          inline: true,
          title: "请至少勾选 1 个需要局部重算的基础派生或研究模块。",
        }),
      );
      return;
    }
    if (!Number.isInteger(localM) || localM <= 0 || localM > 250) {
      localPreviewHost.appendChild(
        createStatusView({
          kind: "error",
          inline: true,
          title: "局部重算输出交易日数 M 必须为 1～250 的整数。",
        }),
      );
      return;
    }
    localPreviewHost.appendChild(
      createStatusView({
        kind: "loading",
        inline: true,
        title: "正在生成局部重算计划预览…",
      }),
    );
    const payload = buildLocalRecomputePayload(localM);
    const reqSeq = localPreviewSeq;
    const reqKey = getCurrentLocalRecomputeKey();
    const reqCtrl = new AbortController();
    localPreviewAbort = reqCtrl;
    try {
      const resp = await previewDataJobPlan(payload, {
        signal: reqCtrl.signal,
      });
      if (
        destroyed ||
        reqSeq !== localPreviewSeq ||
        reqKey !== getCurrentLocalRecomputeKey()
      ) {
        return;
      }
      const plan = resp?.plan || resp || {};
      lastLocalRecomputePlan = { plan, payload, localM, key: reqKey };
      const canRun =
        Boolean(plan.executable) && Boolean(caps?.execution_authorized);
      localStartBtn.disabled = !canRun;
      const reqMods = Array.isArray(plan.requested_modules)
        ? plan.requested_modules.map(labelForModule)
        : Array.from(selectedLocalModules).map(labelForModule);
      const autoDeps = Array.isArray(plan.auto_included_downstream_modules)
        ? plan.auto_included_downstream_modules.map(labelForModule)
        : [];
      const stageList = Array.isArray(plan.planned_stage_summary)
        ? plan.planned_stage_summary.map(
            (st) =>
              `${st.stage_label || st.stage_code}（${st.unit_count}项，${st.session_start || "—"}~${st.session_end || "—"}）`,
          )
        : [];
      const invWarn = plan.unplanned_invalidation_warning;
      const hasInvWarn = Boolean(invWarn?.has_unplanned_invalidation);
      const invWarnText =
        hasInvWarn && Array.isArray(invWarn.affected_modules)
          ? invWarn.affected_modules
              .map(
                (item) =>
                  `${item.module_label || item.module_code}（${item.session_start || "—"}~${item.session_end || "—"}，共${item.session_count ?? 0}日${item.existing_row_count > 0 ? `，已存${item.existing_row_count}行` : "，当前无已存行"}）`,
              )
              .join("；")
          : "";
      localPreviewHost.innerHTML = "";
      if (hasInvWarn) {
        localPreviewHost.appendChild(
          createStatusView({
            kind: "unknown",
            inline: true,
            title: "注意：关闭自动下游联动后仍有上游级联失效",
            detail: invWarn.summary || invWarnText,
          }),
        );
      }
      const rows = [
        ["模式", "保留第一层基础数据（0采集） / 局部重算选定模块及必要下游"],
        ["目标日期", plan.target_session || caps?.research_cutoff || "—"],
        ["用户勾选模块", reqMods.join("、") || "—"],
        ["自动联动必要下游", autoDeps.length > 0 ? autoDeps.join("、") : "无"],
      ];
      if (hasInvWarn) {
        rows.push(["未联动仍将失效范围", invWarnText || invWarn.summary]);
      }
      rows.push(
        [
          "实际影响阶段与范围",
          stageList.length > 0 ? stageList.join("；") : "—",
        ],
        [
          "自动推导画像历史窗口",
          typeof plan.profile_history_session_count === "number"
            ? `${plan.profile_history_session_count} 个交易日`
            : "—",
        ],
        [
          "服务写授权",
          caps?.execution_authorized
            ? "已授权"
            : statusLabel(caps?.execution_reason || "BLOCKED_NOT_AUTHORIZED"),
        ],
        ["说明", plan.reason || plan.summary || plan.message || "—"],
      );
      localPreviewHost.appendChild(
        createEvidenceBlock({
          summary: `局部重算计划：${statusLabel(plan.status || "AVAILABLE")}（M=${localM}，共 ${plan.planned_unit_count ?? 0} 个执行单元）`,
          open: true,
          rows,
        }),
      );
    } catch (err) {
      if (
        err?.name === "AbortError" ||
        destroyed ||
        reqSeq !== localPreviewSeq
      ) {
        return;
      }
      localPreviewHost.innerHTML = "";
      localPreviewHost.appendChild(
        createStatusView({
          kind: "error",
          inline: true,
          title: "局部重算计划预览失败",
          detail: err.message,
        }),
      );
    } finally {
      if (localPreviewAbort === reqCtrl) {
        localPreviewAbort = null;
      }
    }
  });

  localStartBtn.addEventListener("click", () => {
    if (!lastLocalRecomputePlan || !caps?.execution_authorized) return;
    if (lastLocalRecomputePlan.key !== getCurrentLocalRecomputeKey()) {
      invalidateLocalPreview();
      return;
    }
    const { payload, plan, localM, key } = lastLocalRecomputePlan;
    const totalMods =
      (payload.base_modules?.length || 0) +
      (payload.research_modules?.length || 0);
    const autoCount = Array.isArray(plan.auto_included_downstream_modules)
      ? plan.auto_included_downstream_modules.length
      : 0;
    const invSummary = plan.unplanned_invalidation_warning
      ?.has_unplanned_invalidation
      ? `\n\n注意：${plan.unplanned_invalidation_warning.summary}`
      : "";
    openConfirmModal({
      title: "确认执行指定模块局部重算",
      bodyText: `将保留第一层基础数据（0 采集），对选定的 ${totalMods} 个模块${autoCount > 0 ? `及自动联动的 ${autoCount} 个必要下游模块` : ""}执行最近 ${localM} 个输出交易日的局部重算（共 ${plan.planned_unit_count ?? 0} 个执行单元）。${invSummary}\n\n确认继续？`,
      confirmLabel: "确认局部重算",
      onConfirm: async () => {
        if (
          !lastLocalRecomputePlan ||
          lastLocalRecomputePlan.key !== key ||
          key !== getCurrentLocalRecomputeKey()
        ) {
          invalidateLocalPreview();
          return;
        }
        await startDataJob(payload);
        invalidateLocalPreview();
        progressHandle.refresh();
      },
    });
  });

  function invalidatePreviews() {
    lastPlan = null;
    lastRecomputePlan = null;
    invalidateLocalPreview();
    lastResetPlan = null;
    lastResetParams = null;
    startBtn.disabled = true;
    recomputeStartBtn.disabled = true;
    resetStartBtn.disabled = true;
  }
  nInput.addEventListener("input", invalidatePreviews);
  mInput.addEventListener("input", invalidatePreviews);

  recomputePreviewBtn.addEventListener("click", async () => {
    const m = Number(mInput.value);
    recomputeHost.innerHTML = "";
    recomputeStartBtn.disabled = true;
    lastRecomputePlan = null;
    if (!Number.isInteger(m) || m <= 0) {
      recomputeHost.appendChild(
        createStatusView({
          kind: "error",
          inline: true,
          title: "重算系统业务数据时，业务数据 M 必须为大于 0 的整数。",
        }),
      );
      return;
    }
    recomputeHost.appendChild(
      createStatusView({
        kind: "loading",
        inline: true,
        title: "正在生成业务数据重算计划预览…",
      }),
    );
    try {
      const resp = await previewDataJobPlan(
        {
          mode: "INITIALIZE",
          operation: "RECOMPUTE",
          initialization_mode: "REUSE_RAW",
          history_session_count: 0,
          business_output_session_count: m,
        },
        { signal: ctrl.signal },
      );
      if (destroyed) return;
      const plan = resp?.plan || resp || {};
      lastRecomputePlan = { plan, m };
      const canRun =
        Boolean(plan.executable) && Boolean(caps?.execution_authorized);
      recomputeStartBtn.disabled = !canRun;
      recomputeHost.innerHTML = "";
      recomputeHost.appendChild(
        createEvidenceBlock({
          summary: `重算计划：${statusLabel(plan.status || "AVAILABLE")}（保留基础数据，重算最近 M=${m} 日业务数据）`,
          open: true,
          rows: [
            ["模式", "保留第一层基础数据 / 强制重算全部二三层业务数据"],
            ["目标日期", plan.target_session || caps?.research_cutoff || "—"],
            [
              "计划执行单元",
              typeof plan.planned_unit_count === "number"
                ? `${plan.planned_unit_count} 项`
                : "—",
            ],
            [
              "服务写授权",
              caps?.execution_authorized
                ? "已授权"
                : statusLabel(
                    caps?.execution_reason || "BLOCKED_NOT_AUTHORIZED",
                  ),
            ],
            ["说明", plan.reason || plan.summary || plan.message || "—"],
          ],
        }),
      );
    } catch (err) {
      if (err?.name === "AbortError" || destroyed) return;
      recomputeHost.innerHTML = "";
      recomputeHost.appendChild(
        createStatusView({
          kind: "error",
          inline: true,
          title: "业务数据重算计划预览失败",
          detail: err.message,
        }),
      );
    }
  });

  recomputeStartBtn.addEventListener("click", () => {
    if (!lastRecomputePlan || !caps?.execution_authorized) return;
    const { m } = lastRecomputePlan;
    openConfirmModal({
      title: "确认重新计算系统业务数据",
      bodyText: `将保留第一层基础数据（不重采来源），强制重算最近 ${m} 个输出交易日的全部二三层业务数据并替换旧结果。`,
      confirmLabel: "确认重算",
      onConfirm: async () => {
        await startDataJob({
          mode: "INITIALIZE",
          operation: "RECOMPUTE",
          initialization_mode: "REUSE_RAW",
          history_session_count: 0,
          business_output_session_count: m,
        });
        recomputeStartBtn.disabled = true;
        progressHandle.refresh();
      },
    });
  });

  resetPreviewBtn.addEventListener("click", async () => {
    const check = getValidatedNM();
    resetHost.innerHTML = "";
    resetStartBtn.disabled = true;
    lastResetPlan = null;
    lastResetParams = null;
    if (!check.ok) {
      resetHost.appendChild(
        createStatusView({
          kind: "error",
          inline: true,
          title: check.error,
        }),
      );
      return;
    }
    if (check.n <= 0) {
      resetHost.appendChild(
        createStatusView({
          kind: "error",
          inline: true,
          title:
            "全业务事实重置必须明确填写大于 0 的基础数据范围 N（且当 M > 0 时满足 N > M），不可为 0。",
        }),
      );
      return;
    }
    const resetN = check.n;
    const resetM = check.m;
    resetHost.appendChild(
      createStatusView({
        kind: "loading",
        inline: true,
        title: "正在只读盘点重置范围…",
      }),
    );
    try {
      const resp = await previewDataJobPlan(
        {
          mode: "INITIALIZE",
          initialization_mode: "RESET_ALL_BUSINESS_FACTS",
          operation: "FILL_MISSING",
          history_session_count: resetN,
          business_output_session_count: resetM,
        },
        { signal: ctrl.signal },
      );
      if (destroyed) return;
      const plan = resp?.plan || resp || {};
      const resetInfo = plan.reset_preview || plan.reset_scope || plan;
      const fingerprint =
        plan.reset_preview_fingerprint ||
        resetInfo.reset_preview_fingerprint ||
        "";
      lastResetPlan = plan;
      lastResetParams = { n: resetN, m: resetM, fingerprint };
      const canReset =
        Boolean(fingerprint) &&
        Boolean(plan.executable) &&
        Boolean(caps?.execution_authorized);
      resetStartBtn.disabled = !canReset;
      resetHost.innerHTML = "";
      resetHost.appendChild(
        createEvidenceBlock({
          summary: `受控重置只读预览（表数：${resetInfo.table_count ?? resetInfo.business_table_count ?? "实时统计"} · N=${resetN}, M=${resetM}）`,
          open: true,
          rows: [
            ["状态", statusLabel(plan.status || "AVAILABLE")],
            ["预览指纹", fingerprint || "—"],
            [
              "服务写授权",
              caps?.execution_authorized
                ? "已授权"
                : statusLabel(
                    caps?.execution_reason || "BLOCKED_NOT_AUTHORIZED",
                  ),
            ],
            ["保留项", "来源根只读保护、本地原始缓存、迁移账本与配置保留"],
            [
              "说明",
              plan.reason ||
                plan.summary ||
                plan.message ||
                "未获得独立授权时禁止执行重置。",
            ],
          ],
        }),
      );
    } catch (err) {
      if (err?.name === "AbortError" || destroyed) return;
      resetHost.innerHTML = "";
      resetHost.appendChild(
        createStatusView({
          kind: "error",
          inline: true,
          title: "重置预览被拒绝或失败",
          detail: err.message,
        }),
      );
    }
  });

  resetStartBtn.addEventListener("click", () => {
    if (
      !lastResetPlan ||
      !lastResetParams?.fingerprint ||
      !caps?.execution_authorized
    ) {
      return;
    }
    const { n, m, fingerprint } = lastResetParams;
    openConfirmModal({
      title: "二次确认：清空全部业务事实并重建",
      bodyText: `高风险操作：将清空 PG 全业务事实表（保留本地原始缓存与配置）并按基础 ${n} 日 / 业务 ${m} 日重新初始化。确认继续？`,
      confirmLabel: "确认清空并重建",
      onConfirm: async () => {
        await startDataJob({
          mode: "INITIALIZE",
          initialization_mode: "RESET_ALL_BUSINESS_FACTS",
          operation: "FILL_MISSING",
          history_session_count: n,
          business_output_session_count: m,
          reset_confirmed: true,
          reset_preview_fingerprint: fingerprint,
        });
        resetStartBtn.disabled = true;
        progressHandle.refresh();
      },
    });
  });

  function loadCapabilities() {
    localModuleHost.innerHTML = "";
    localModuleHost.appendChild(
      createStatusView({
        kind: "loading",
        inline: true,
        title: "正在加载可重算模块列表与服务写授权状态…",
      }),
    );
    return fetchDataJobCapabilities({ signal: ctrl.signal })
      .then((res) => {
        if (destroyed) return;
        caps = res;
        if (res?.default_initialize_counts) {
          const defN =
            res.default_initialize_counts.base_sessions ??
            res.default_initialize_counts.base_session_count;
          const defM =
            res.default_initialize_counts.business_sessions ??
            res.default_initialize_counts.research_session_count;
          if (Number.isInteger(defN) && !nInput.dataset.userEdited) {
            nInput.value = String(defN);
          }
          if (Number.isInteger(defM) && !mInput.dataset.userEdited) {
            mInput.value = String(defM);
          }
          if (Number.isInteger(defM) && !localMInput.dataset.userEdited) {
            localMInput.value = String(defM);
          }
        }
        renderLocalModulePicker(res?.modules);
      })
      .catch((err) => {
        if (err?.name === "AbortError" || destroyed) return;
        localModuleHost.innerHTML = "";
        const errWrap = document.createElement("div");
        errWrap.appendChild(
          createStatusView({
            kind: "error",
            inline: true,
            title: "可重算模块列表加载失败",
            detail: err?.message || "服务端返回异常或超时，请点击重试。",
          }),
        );
        const retryBtn = document.createElement("button");
        retryBtn.type = "button";
        retryBtn.className = "btn btn-sm";
        retryBtn.textContent = "重新加载模块列表";
        retryBtn.addEventListener("click", () => loadCapabilities());
        errWrap.appendChild(retryBtn);
        localModuleHost.appendChild(errWrap);
      });
  }

  nInput.addEventListener("input", () => {
    nInput.dataset.userEdited = "1";
  });
  mInput.addEventListener("input", () => {
    mInput.dataset.userEdited = "1";
  });
  localMInput.addEventListener("input", () => {
    localMInput.dataset.userEdited = "1";
  });

  loadCapabilities();

  return {
    unmount() {
      destroyed = true;
      if (localPreviewAbort) {
        localPreviewAbort.abort();
        localPreviewAbort = null;
      }
      ctrl.abort();
      progressHandle.destroy();
    },
  };
}
