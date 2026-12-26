<script setup>
import {
  NAlert,
  NButton,
  NCard,
  NCheckbox,
  NEmpty,
  NInput,
  NInputNumber,
  NModal,
  NSelect,
  NSpace,
  NSpin,
  NTabPane,
  NTabs,
  NTag,
  useMessage,
} from "naive-ui";
import { onBeforeUnmount, onMounted, reactive, ref, watch } from "vue";
import { useRoute, useRouter } from "vue-router";
import { apiDelete, apiGet, apiPost } from "../api/client.js";
import WatchlistPanel from "../components/WatchlistPanel.vue";
import { useTerminalStore } from "../stores/terminal.js";
import { colorClass, fmtAmt, fmtNum, fmtPct } from "../utils/format.js";

const store = useTerminalStore();
const route = useRoute();
const router = useRouter();
const message = useMessage();

const activeMainTab = ref("focus");
const loading = ref(false);
const errorText = ref("");
const statusFilter = ref("ACTIVE");
const groupedList = ref([]);
const totalCount = ref(0);
let abortCtrl = null;

// 入池弹窗（支持 V3.2 轨道、透明退出规则与幂等键）
const createOpen = ref(false);
const createForm = reactive({
  ts_code: "",
  entry_source: "MANUAL",
  strategy_track: "MANUAL_TRACK",
  strategy_id: "",
  entry_reason: "",
  note: "",
  stop_loss_pct: null,
  max_drawdown_exit_pct: null,
  exit_on_ma20_break: false,
  max_hold_sessions: null,
});
const submitting = ref(false);

// 退出归档弹窗
const exitOpen = ref(false);
const exitTarget = ref(null);
const exitReason = ref("");

// 笔记弹窗
const noteOpen = ref(false);
const noteTarget = ref(null);
const noteContent = ref("");

const statusOptions = [
  { label: "观察中 (ACTIVE)", value: "ACTIVE" },
  { label: "已退出 (EXITED)", value: "EXITED" },
  { label: "全部状态", value: "" },
];

const sourceOptions = [
  { label: "手工入池 (MANUAL)", value: "MANUAL" },
  { label: "系统选股 (SYSTEM_SCREEN)", value: "SYSTEM_SCREEN" },
  { label: "因子信号 (FACTOR_SIGNAL)", value: "FACTOR_SIGNAL" },
  { label: "AGY_V4", value: "AGY_V4" },
  { label: "ASTRA_V4", value: "ASTRA_V4" },
];

const trackOptions = [
  { label: "手工观察 (MANUAL_TRACK)", value: "MANUAL_TRACK" },
  { label: "波段交易 (SWING_TRACK)", value: "SWING_TRACK" },
  { label: "趋势跟踪 (TREND_TRACK)", value: "TREND_TRACK" },
  { label: "因子策略 (FACTOR_TRACK)", value: "FACTOR_TRACK" },
];

function signalTagType(st) {
  if (st === "STOP_TRIGGERED") return "error";
  if (st === "ALERT_TRIGGERED") return "warning";
  if (st === "HEALTHY") return "success";
  return "default";
}

watch(
  () => route.query.add_symbol,
  (sym) => {
    if (typeof sym === "string" && sym.trim()) {
      createForm.ts_code = sym.trim();
      activeMainTab.value = "focus";
      createOpen.value = true;
    }
  },
  { immediate: true },
);

function alertLightType(st) {
  if (st === "HIT") return "error";
  if (st === "CLEAR") return "default";
  return "warning";
}

async function loadWatchPool() {
  if (abortCtrl) abortCtrl.abort();
  const ctrl = new AbortController();
  abortCtrl = ctrl;
  loading.value = true;
  errorText.value = "";
  try {
    const res = await apiGet(
      "/api/v2/watch-pool",
      {
        trade_date: store.tradeDate || undefined,
        status: statusFilter.value || undefined,
      },
      { signal: ctrl.signal },
    );
    if (abortCtrl !== ctrl) return;
    groupedList.value = Array.isArray(res?.grouped_by_symbol)
      ? res.grouped_by_symbol
      : [];
    totalCount.value = Number(res?.total_count ?? res?.total ?? 0);
  } catch (err) {
    if (err?.name === "AbortError" || abortCtrl !== ctrl) return;
    errorText.value = err?.message || "加载观察池失败";
  } finally {
    if (abortCtrl === ctrl) loading.value = false;
  }
}

function makeIdemKey() {
  return `ui_${Date.now()}_${Math.random().toString(36).slice(2, 10)}`;
}

async function handleCreate() {
  if (!createForm.ts_code.trim()) {
    message.warning("请输入股票代码（如 000001.SZ）");
    return;
  }
  submitting.value = true;
  try {
    const body = {
      ts_code: createForm.ts_code.trim(),
      entry_source: createForm.entry_source,
      strategy_track: createForm.strategy_track,
      strategy_id: createForm.strategy_id.trim(),
      entry_date: store.tradeDate || undefined,
      entry_reason: createForm.entry_reason.trim(),
      note: createForm.note.trim() || undefined,
      request_idempotency_key: makeIdemKey(),
      exit_on_ma20_break: Boolean(createForm.exit_on_ma20_break),
    };
    // R3-P1-29：严格校验止损与回撤退出阈值（非法值直接阻断报错，严禁静默置 null 提交）
    if (createForm.stop_loss_pct != null && createForm.stop_loss_pct !== "") {
      const sl = Number(createForm.stop_loss_pct);
      if (!Number.isFinite(sl) || sl >= 0 || sl <= -1) {
        message.warning("止损阈值必须为负数小数且介于 (-1, 0)，例如 -0.08");
        submitting.value = false;
        return;
      }
      body.stop_loss_pct = sl;
    }
    if (
      createForm.max_drawdown_exit_pct != null &&
      createForm.max_drawdown_exit_pct !== ""
    ) {
      const mdd = Number(createForm.max_drawdown_exit_pct);
      if (!Number.isFinite(mdd) || mdd >= 0 || mdd <= -1) {
        message.warning("最大回撤退出阈值必须为负数小数且介于 (-1, 0)，例如 -0.10");
        submitting.value = false;
        return;
      }
      body.max_drawdown_exit_pct = mdd;
    }
    if (createForm.max_hold_sessions != null && createForm.max_hold_sessions > 0) {
      body.max_hold_sessions = Math.floor(Number(createForm.max_hold_sessions));
    }
    await apiPost("/api/v2/watch-pool", body);
    message.success("已冻结入池基准价与理由并加入观察池");
    createOpen.value = false;
    createForm.ts_code = "";
    createForm.strategy_id = "";
    createForm.entry_reason = "";
    createForm.note = "";
    createForm.stop_loss_pct = null;
    createForm.max_drawdown_exit_pct = null;
    createForm.exit_on_ma20_break = false;
    createForm.max_hold_sessions = null;
    await loadWatchPool();
  } catch (err) {
    message.error(err?.message || "入池失败");
  } finally {
    submitting.value = false;
  }
}

function openExitModal(entry) {
  exitTarget.value = entry;
  exitReason.value = "";
  exitOpen.value = true;
}

async function handleExit() {
  if (!exitTarget.value || !exitReason.value.trim()) {
    message.warning("请填写退出归档原因");
    return;
  }
  submitting.value = true;
  try {
    await apiPost(`/api/v2/watch-pool/${exitTarget.value.watch_id}/exit`, {
      exit_date: store.tradeDate || undefined,
      exit_reason: exitReason.value.trim(),
    });
    message.success("已完成策略退出归档（保留完整历史）");
    exitOpen.value = false;
    await loadWatchPool();
  } catch (err) {
    message.error(err?.message || "退出归档失败");
  } finally {
    submitting.value = false;
  }
}

async function handleUndo(entry) {
  try {
    await apiDelete(`/api/v2/watch-pool/${entry.watch_id}`, { mode: "undo" });
    message.success("已撤销当日入池记录");
    await loadWatchPool();
  } catch (err) {
    message.error(err?.message || "撤销失败（跨日记录仅允许退出归档）");
  }
}

function openNoteModal(entry) {
  noteTarget.value = entry;
  noteContent.value = "";
  noteOpen.value = true;
}

async function handleAddNote() {
  if (!noteTarget.value || !noteContent.value.trim()) {
    message.warning("请输入复盘笔记正文");
    return;
  }
  submitting.value = true;
  try {
    await apiPost(`/api/v2/watch-pool/${noteTarget.value.watch_id}/notes`, {
      note_date: store.tradeDate || undefined,
      content: noteContent.value.trim(),
    });
    message.success("已记录日期化复盘笔记（原入池理由保持冻结）");
    noteOpen.value = false;
    await loadWatchPool();
  } catch (err) {
    message.error(err?.message || "写入笔记失败");
  } finally {
    submitting.value = false;
  }
}

function openStockDetail(tsCode) {
  store.selectedSymbol = tsCode;
  router.push({ path: "/stocks", query: { symbol: tsCode } });
}

watch(
  () => [store.tradeDate, store.snapshotSeq, statusFilter.value],
  () => {
    loadWatchPool();
  },
);

onMounted(() => {
  loadWatchPool();
});

onBeforeUnmount(() => {
  abortCtrl?.abort();
});
</script>

<template>
  <div class="watch-page">
    <NTabs v-model:value="activeMainTab" type="line" size="medium">
      <NTabPane name="focus" :tab="`持续观察池 Focus (${totalCount})`">
        <div class="page-head">
          <div>
            <h2 class="page-title">持续观察池（Focus · V3.2 统一生命周期）</h2>
            <p class="page-sub">
              按查看日 <span class="mono">{{ store.tradeDate || "最新日" }}</span> 纯日轨历史截断 · 入池价与理由永久冻结 ·
              双层 10 灯预警与透明退出规则 · 共 {{ totalCount }} 笔观察记录
            </p>
          </div>
          <NSpace align="center">
            <NSelect
              v-model:value="statusFilter"
              :options="statusOptions"
              size="small"
              style="width: 170px"
            />
            <NButton size="small" @click="loadWatchPool">刷新</NButton>
            <NButton size="small" secondary @click="router.push('/operations/diagnostics')">
              资产备份/恢复
            </NButton>
            <NButton type="primary" size="small" @click="createOpen = true">
              + 加入观察池
            </NButton>
          </NSpace>
        </div>

        <NAlert v-if="errorText" type="error" :bordered="false" style="margin-bottom: 12px">
          {{ errorText }}
        </NAlert>

        <NSpin :show="loading">
          <NEmpty
            v-if="!loading && groupedList.length === 0"
            description="当前查看日下暂无观察池记录"
            style="padding: 48px 0"
          />

          <div v-else class="sym-grid">
            <NCard
              v-for="grp in groupedList"
              :key="grp.ts_code"
              size="small"
              class="sym-card"
            >
              <template #header>
                <div class="sym-header">
                  <div class="sym-title" @click="openStockDetail(grp.ts_code)">
                    <span class="mono sym-code">{{ grp.ts_code }}</span>
                    <span class="sym-name">{{ grp.name || "" }}</span>
                  </div>
                  <NSpace size="small">
                    <NTag size="small" type="info" :bordered="false">
                      在观 {{ grp.active_count }}
                    </NTag>
                    <NTag v-if="grp.exited_count > 0" size="small" :bordered="false">
                      已退 {{ grp.exited_count }}
                    </NTag>
                  </NSpace>
                </div>
              </template>

              <div class="entry-list">
                <div v-for="item in grp.entries" :key="item.watch_id" class="entry-row">
                  <div class="entry-top">
                    <NSpace size="small" align="center">
                      <NTag
                        size="small"
                        :type="item.watch_status === 'ACTIVE' ? 'success' : 'default'"
                      >
                        {{ item.watch_status }}
                      </NTag>
                      <NTag
                        size="small"
                        :type="signalTagType(item.track_signal_status)"
                      >
                        {{ item.track_signal_status || "UNEVALUATED" }}
                      </NTag>
                      <NTag size="small" :bordered="false">{{ item.strategy_track }}</NTag>
                      <NTag size="small" :bordered="false">{{ item.entry_source }}</NTag>
                      <NTag v-if="item.strategy_id" size="small" type="warning" :bordered="false">
                        {{ item.strategy_id }}
                      </NTag>
                      <span class="mono muted">入池 {{ item.entry_date }}</span>
                      <span v-if="item.exit_date" class="mono muted">
                        退出 {{ item.exit_date }}
                      </span>
                    </NSpace>
                    <NSpace size="small">
                      <NButton size="tiny" quaternary @click="openNoteModal(item)">
                        写笔记
                      </NButton>
                      <NButton
                        v-if="item.watch_status === 'ACTIVE'"
                        size="tiny"
                        quaternary
                        type="warning"
                        @click="openExitModal(item)"
                      >
                        退出归档
                      </NButton>
                      <NButton
                        v-if="item.watch_status === 'ACTIVE'"
                        size="tiny"
                        quaternary
                        type="error"
                        @click="handleUndo(item)"
                      >
                        当日撤销
                      </NButton>
                    </NSpace>
                  </div>

                  <!-- 停牌沿用/报价状态提示（Batch 4 交接） -->
                  <div
                    v-if="item.observation_metrics?.price_status_note"
                    class="status-banner"
                  >
                    {{ item.observation_metrics.price_status_note }}
                    <span v-if="item.observation_metrics?.price_basis_date" class="mono">
                      （价格基准日：{{ item.observation_metrics.price_basis_date }}）
                    </span>
                  </div>

                  <div class="metrics-strip">
                    <div class="m-cell">
                      <span class="m-lbl">入池真价</span>
                      <span class="m-val mono">
                        {{ item.observation_metrics.price_pending ? "待定(无报价)" : fmtNum(item.entry_raw_close, 2) }}
                      </span>
                    </div>
                    <div class="m-cell">
                      <span class="m-lbl">持有交易日</span>
                      <span class="m-val mono">{{ item.observation_metrics.holding_sessions }} 日</span>
                    </div>
                    <div class="m-cell">
                      <span class="m-lbl">观察累计收益(HFQ)</span>
                      <span
                        class="m-val mono"
                        :class="colorClass(item.observation_metrics.cum_return_hfq)"
                      >
                        {{ fmtPct(item.observation_metrics.cum_return_hfq, 2, true) }}
                      </span>
                    </div>
                    <div class="m-cell">
                      <span class="m-lbl">当前回撤 / 最大回撤</span>
                      <span class="m-val mono">
                        {{ fmtPct(item.observation_metrics.current_drawdown_hfq, 2, true) }} /
                        {{ fmtPct(item.observation_metrics.max_drawdown_hfq, 2, true) }}
                      </span>
                    </div>
                    <div class="m-cell">
                      <span class="m-lbl">最大浮盈 / 沪深300超额</span>
                      <span class="m-val mono">
                        {{ fmtPct(item.observation_metrics.max_gain_hfq, 2, true) }} /
                        {{ fmtPct(item.observation_metrics.excess_return_hs300, 2, true) }}
                      </span>
                    </div>
                    <div class="m-cell">
                      <span class="m-lbl">当日主力净额</span>
                      <span class="m-val mono" :class="colorClass(item.moneyflow_net_yuan)">
                        {{ fmtAmt(item.moneyflow_net_yuan) }}
                      </span>
                    </div>
                  </div>

                  <!-- 分列日期与快照序号溯源（V3.2 硬要求） -->
                  <div class="lineage-strip mono muted">
                    <span>日轨日: {{ item.observation_metrics?.track_data_date || "—" }}</span>
                    <span>最后成交日: {{ item.observation_metrics?.last_actual_trade_date || "—" }}</span>
                    <span>基准参考日: {{ item.observation_metrics?.bench_ref_date || "—" }}</span>
                    <span>同步快照: seq {{ item.observation_metrics?.synced_snapshot_seq ?? item.synced_snapshot_seq ?? "—" }}</span>
                    <span v-if="item.exit_rules">
                      退出规则:
                      止损 {{ item.exit_rules.stop_loss_pct != null ? fmtPct(item.exit_rules.stop_loss_pct, 1, true) : "无" }} ·
                      回撤 {{ item.exit_rules.max_drawdown_exit_pct != null ? fmtPct(item.exit_rules.max_drawdown_exit_pct, 1, true) : "无" }} ·
                      破MA20 {{ item.exit_rules.exit_on_ma20_break ? "是" : "否" }} ·
                      持仓上限 {{ item.exit_rules.max_hold_sessions ?? "无" }}
                    </span>
                  </div>

                  <!-- 双层 10 灯预警渲染（消费 alert_flags + alert_valid_mask） -->
                  <div class="alerts-strip">
                    <span class="muted">双层预警(mask={{ item.alert_valid_mask ?? 0 }}):</span>
                    <template v-if="Number(item.alert_valid_mask || 0) === 0">
                      <NTag size="tiny" round type="warning">UNEVALUATED（尚未评估）</NTag>
                    </template>
                    <template v-else>
                      <NTag
                        v-for="al in (item.alerts_decoded || []).filter((x) => x.status !== 'CLEAR')"
                        :key="`${al.layer}-${al.key}`"
                        size="tiny"
                        round
                        :type="alertLightType(al.status)"
                      >
                        {{ al.layer === "TECH" ? "[量价]" : "[基本面]" }}{{ al.label }}: {{ al.status }}
                      </NTag>
                      <NTag
                        v-if="item.alerts_decoded?.length > 0 && item.alerts_decoded.every((x) => x.status === 'CLEAR')"
                        size="tiny"
                        round
                        type="success"
                      >
                        10 灯全部已核正常 (CLEAR)
                      </NTag>
                      <NTag
                        v-else-if="!(item.alerts_decoded?.length > 0)"
                        size="tiny"
                        round
                        type="warning"
                      >
                        预警解码明细缺失
                      </NTag>
                    </template>
                  </div>

                  <div v-if="item.entry_reason" class="reason-line">
                    <strong>入池理由（冻结）：</strong>{{ item.entry_reason }}
                  </div>
                  <div v-if="item.exit_reason" class="reason-line muted">
                    <strong>退出理由：</strong>{{ item.exit_reason }}
                    <span v-if="item.exit_triggers_summary">（触发：{{ item.exit_triggers_summary }}）</span>
                  </div>

                  <div v-if="item.notes && item.notes.length > 0" class="notes-box">
                    <div v-for="n in item.notes" :key="n.note_id" class="note-item">
                      <span class="mono muted">{{ n.note_date }}</span>
                      <span>{{ n.content }}</span>
                    </div>
                  </div>
                </div>
              </div>
            </NCard>
          </div>
        </NSpin>
      </NTabPane>

      <NTabPane name="watchlist" tab="我的自选股分组 (Watchlist)">
        <WatchlistPanel />
      </NTabPane>
    </NTabs>

    <!-- 加入观察池弹窗 -->
    <NModal v-model:show="createOpen" preset="card" title="加入观察池（V3.2）" style="width: 480px">
      <NSpace vertical>
        <div class="muted">
          入池生效交易日：<b class="mono">{{ store.tradeDate || "最新日" }}</b>（冻结该日收盘基准价与理由）
        </div>
        <NInput v-model:value="createForm.ts_code" placeholder="股票代码，如 000001.SZ" />
        <NSelect v-model:value="createForm.entry_source" :options="sourceOptions" />
        <NSelect v-model:value="createForm.strategy_track" :options="trackOptions" />
        <NInput
          v-model:value="createForm.strategy_id"
          placeholder="策略标识 strategy_id（FACTOR_SIGNAL 必填）"
        />
        <NInput
          v-model:value="createForm.entry_reason"
          type="textarea"
          placeholder="入池理由（冻结留痕，非 MANUAL 必填）"
        />
        <div class="rule-grid">
          <NInputNumber
            v-model:value="createForm.stop_loss_pct"
            :max="-0.001"
            :min="-0.99"
            :step="0.01"
            clearable
            placeholder="止损阈值 如 -0.08"
          />
          <NInputNumber
            v-model:value="createForm.max_drawdown_exit_pct"
            :max="-0.001"
            :min="-0.99"
            :step="0.01"
            clearable
            placeholder="最大回撤退出 如 -0.10"
          />
          <NInputNumber
            v-model:value="createForm.max_hold_sessions"
            :min="1"
            :max="500"
            clearable
            placeholder="最大持有交易日数"
          />
          <NCheckbox v-model:checked="createForm.exit_on_ma20_break">
            跌破 MA20 触发退出（手工轨不自动退出）
          </NCheckbox>
        </div>
        <NInput v-model:value="createForm.note" placeholder="首日复盘笔记（可选）" />
        <NSpace justify="end">
          <NButton @click="createOpen = false">取消</NButton>
          <NButton type="primary" :loading="submitting" @click="handleCreate">
            确认入池
          </NButton>
        </NSpace>
      </NSpace>
    </NModal>

    <!-- 退出归档弹窗 -->
    <NModal v-model:show="exitOpen" preset="card" title="策略退出归档" style="width: 440px">
      <NSpace vertical>
        <div class="muted">
          退出生效交易日：<b class="mono">{{ store.tradeDate || "最新日" }}</b>（若为历史日期，后续日轨将被截断不再展示；保留完整退出前轨迹）。
        </div>
        <NInput
          v-model:value="exitReason"
          type="textarea"
          placeholder="请输入退出理由（必填）"
        />
        <NSpace justify="end">
          <NButton @click="exitOpen = false">取消</NButton>
          <NButton type="warning" :loading="submitting" @click="handleExit">
            确认退出
          </NButton>
        </NSpace>
      </NSpace>
    </NModal>

    <!-- 写日期化笔记弹窗 -->
    <NModal v-model:show="noteOpen" preset="card" title="新增日期化复盘笔记" style="width: 440px">
      <NSpace vertical>
        <div class="muted">归属日期：{{ store.tradeDate || "最新日" }}</div>
        <NInput
          v-model:value="noteContent"
          type="textarea"
          placeholder="输入当日复盘观察笔记"
        />
        <NSpace justify="end">
          <NButton @click="noteOpen = false">取消</NButton>
          <NButton type="primary" :loading="submitting" @click="handleAddNote">
            保存笔记
          </NButton>
        </NSpace>
      </NSpace>
    </NModal>
  </div>
</template>

<style scoped>
.watch-page {
  padding: 12px 18px;
  overflow-y: auto;
  height: 100%;
}
.page-head {
  display: flex;
  justify-content: space-between;
  align-items: flex-start;
  gap: 12px;
  margin-bottom: 14px;
}
.page-title {
  margin: 0;
  font-size: 18px;
  font-weight: 700;
}
.page-sub {
  margin: 4px 0 0;
  font-size: 12.5px;
  color: var(--text-muted);
}
.sym-grid {
  display: flex;
  flex-direction: column;
  gap: 12px;
}
.sym-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
}
.sym-title {
  display: flex;
  align-items: center;
  gap: 8px;
  cursor: pointer;
}
.sym-code {
  font-weight: 700;
  color: var(--accent-text);
}
.sym-name {
  font-weight: 600;
}
.entry-list {
  display: flex;
  flex-direction: column;
  gap: 12px;
}
.entry-row {
  padding: 10px 12px;
  border-radius: 8px;
  background: rgba(255, 255, 255, 0.03);
  border: 1px solid var(--border-glass);
}
.entry-top {
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 8px;
}
.status-banner {
  margin-bottom: 8px;
  padding: 4px 8px;
  border-radius: 6px;
  background: var(--warn-bg);
  color: var(--warn);
  font-size: 11.5px;
}
.metrics-strip {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(138px, 1fr));
  gap: 8px;
  margin-bottom: 8px;
}
.m-cell {
  display: flex;
  flex-direction: column;
  gap: 2px;
}
.m-lbl {
  font-size: 11px;
  color: var(--text-muted);
}
.m-val {
  font-size: 13px;
  font-weight: 600;
}
.lineage-strip {
  display: flex;
  flex-wrap: wrap;
  gap: 12px;
  font-size: 11px;
  margin-bottom: 6px;
}
.alerts-strip {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
  margin-bottom: 6px;
}
.reason-line {
  font-size: 12.5px;
  margin-top: 4px;
}
.notes-box {
  margin-top: 8px;
  padding-top: 6px;
  border-top: 1px dashed var(--border-glass);
  display: flex;
  flex-direction: column;
  gap: 4px;
}
.note-item {
  display: flex;
  gap: 10px;
  font-size: 12px;
}
.rule-grid {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 8px;
  align-items: center;
}
.muted {
  color: var(--text-muted);
  font-size: 12px;
}
</style>
