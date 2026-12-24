<script setup>
import { onBeforeUnmount, onMounted } from "vue";
import TopBar from "./components/TopBar.vue";
import {
  applyTheme,
  loadCatalog,
  syncRouteFromHash,
  terminalState,
} from "./stores/terminal.js";
import LimitUpBoard from "./views/LimitUpBoard.vue";
import OperationsCenter from "./views/OperationsCenter.vue";
import OverviewDashboard from "./views/OverviewDashboard.vue";
import SectorsBoard from "./views/SectorsBoard.vue";
import StocksWorkspace from "./views/StocksWorkspace.vue";

function onHashChange() {
  syncRouteFromHash();
}

onMounted(async () => {
  applyTheme(terminalState.theme);
  syncRouteFromHash();
  window.addEventListener("hashchange", onHashChange);
  try {
    await loadCatalog();
  } catch (err) {
    console.error("[terminal] catalog init failed", err);
  }
});

onBeforeUnmount(() => {
  window.removeEventListener("hashchange", onHashChange);
});
</script>

<template>
  <div class="aurora-shell">
    <div class="aurora-bg" aria-hidden="true"></div>
    <TopBar />
    <main class="aurora-main">
      <StocksWorkspace v-if="terminalState.route === 'stocks'" />
      <SectorsBoard v-else-if="terminalState.route === 'sectors'" />
      <LimitUpBoard v-else-if="terminalState.route === 'limit-up'" />
      <OverviewDashboard v-else-if="terminalState.route === 'overview'" />
      <OperationsCenter v-else />
    </main>
  </div>
</template>
