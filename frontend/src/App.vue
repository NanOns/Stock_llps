<script setup>
import { onBeforeUnmount, onMounted } from "vue";
import SideRail from "./components/SideRail.vue";
import StatusFooter from "./components/StatusFooter.vue";
import TopBar from "./components/TopBar.vue";
import {
  applyTheme,
  loadCatalog,
  syncRouteFromHash,
  terminalState,
} from "./stores/terminal.js";
import OperationsCenter from "./views/OperationsCenter.vue";
import OverviewDashboard from "./views/OverviewDashboard.vue";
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
  <div class="terminal-shell">
    <TopBar />
    <SideRail />
    <main class="terminal-main">
      <StocksWorkspace v-if="terminalState.route === 'stocks'" />
      <OverviewDashboard v-else-if="terminalState.route === 'overview'" />
      <OperationsCenter v-else />
    </main>
    <StatusFooter />
  </div>
</template>
