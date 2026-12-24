<script setup>
import { networkMetrics } from "../api/client.js";
import { terminalState } from "../stores/terminal.js";
</script>

<template>
  <footer class="terminal-footer">
    <div class="ft-group">
      <span class="ft-item">
        <span class="status-dot ok"></span>
        独立新库 <code class="mono">{{ terminalState.database }}</code>
      </span>
      <span class="ft-sep">|</span>
      <span class="ft-item">
        研究日 <strong class="num">{{ terminalState.tradeDate || "—" }}</strong>
      </span>
      <span class="ft-sep">|</span>
      <span class="ft-item mono">
        快照 {{ terminalState.snapshotDir || "未初始化" }}
      </span>
    </div>
    <div class="ft-group">
      <span class="ft-item">A股配色：<span class="c-up">红涨</span> / <span class="c-down">绿跌</span></span>
      <span class="ft-sep">|</span>
      <span class="ft-item num">API {{ networkMetrics.lastLatencyMs }} ms</span>
    </div>
  </footer>
</template>

<style scoped>
.ft-group {
  display: flex;
  align-items: center;
  gap: 8px;
}
.ft-item {
  display: inline-flex;
  align-items: center;
  gap: 5px;
}
.ft-sep {
  color: var(--border-strong);
}
</style>
