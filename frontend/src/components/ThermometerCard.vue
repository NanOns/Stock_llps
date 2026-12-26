<script setup>
import { NCard, NGi, NGrid, NStatistic, NTag } from "naive-ui";
import { fmtNum, fmtPct as _fmtPct } from "../utils/format.js";

defineProps({
  thermometer: { type: Object, default: null },
});

const fmtPct = (v) => _fmtPct(v, 2, true);
</script>

<template>
  <NCard v-if="thermometer" size="small" title="双轨市场温度计与四轴环境（沪深三板 · 6 维冻结禁重权）">
    <template #header-extra>
      <NTag size="tiny" round type="info">{{ thermometer.regime_period }}</NTag>
      <NTag
        v-if="thermometer.warmup_status"
        size="tiny"
        round
        style="margin-left: 6px"
        :type="thermometer.warmup_status === 'FULL_WINDOW' ? 'success' : 'warning'"
      >
        {{
          thermometer.warmup_status === "FULL_WINDOW"
            ? `250日分位就绪 (${thermometer.pct_sample_count ?? 250})`
            : `预热中 ${thermometer.warmup_status} (${thermometer.pct_sample_count ?? "—"}/250)`
        }}
      </NTag>
      <NTag
        size="tiny"
        round
        style="margin-left: 6px"
        :type="
          thermometer.market_env_label === 'DEFENSIVE'
            ? 'error'
            : thermometer.market_env_label === 'EXPANSIVE'
              ? 'success'
              : 'warning'
        "
      >
        环境 {{ thermometer.market_env_label || "UNKNOWN" }}
      </NTag>
    </template>
    <NGrid :cols="4" :x-gap="10" :y-gap="8">
      <NGi>
        <NStatistic
          label="盘后基础温度计 (EOD)"
          :value="thermometer.thermometer_eod != null ? fmtNum(thermometer.thermometer_eod, 1) : 'UNKNOWN'"
        />
        <span class="kpi-sub">覆盖 {{ thermometer.eod_dim_coverage }}</span>
      </NGi>
      <NGi>
        <NStatistic
          label="完全温度计 (FULL·含两融)"
          :value="thermometer.thermometer_full != null ? fmtNum(thermometer.thermometer_full, 1) : 'UNKNOWN'"
        />
        <span class="kpi-sub">覆盖 {{ thermometer.full_dim_coverage }}</span>
      </NGi>
      <NGi>
        <NStatistic
          label="MKT-02 宽度 3 日变化"
          :value="fmtPct(thermometer.mkt02_breadth_delta3)"
        />
        <span class="kpi-sub">
          趋势 {{ thermometer.axes?.trend || "UNKNOWN" }} · 参与 {{ thermometer.axes?.participation || "UNKNOWN" }} · 压力 {{ thermometer.axes?.pressure || "UNKNOWN" }}
        </span>
      </NGi>
      <NGi>
        <div style="font-size: 12px; color: var(--text-secondary); margin-bottom: 4px">昨日变化解释</div>
        <div style="font-size: 12.5px; line-height: 1.45">{{ thermometer.change_summary || "—" }}</div>
      </NGi>
    </NGrid>
    <div class="wave-pills" style="margin-top: 8px">
      <NTag size="tiny" round>趋势&amp;剪刀差 {{ fmtNum(thermometer.dimensions?.trend_scissor?.pct250, 1) }}</NTag>
      <NTag size="tiny" round>三板20日均额 {{ fmtNum(thermometer.dimensions?.amount_ma20?.pct250, 1) }}</NTag>
      <NTag size="tiny" round>涨跌家数比 {{ fmtNum(thermometer.dimensions?.advance_ratio?.pct250, 1) }}</NTag>
      <NTag size="tiny" round>封板与高度 {{ fmtNum(thermometer.dimensions?.limit_heat?.pct250, 1) }}</NTag>
      <NTag size="tiny" round>
        北向净流入 {{ thermometer.hsgt_status === "POLICY_DISCONTINUED" ? "已停披" : fmtNum(thermometer.dimensions?.hsgt_net?.pct250, 1) }}
      </NTag>
      <NTag size="tiny" round>两融Δrzye {{ fmtNum(thermometer.dimensions?.margin_delta?.pct250, 1) }}</NTag>
    </div>
  </NCard>
</template>
