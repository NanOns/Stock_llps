<script setup>
import {
  darkTheme,
  dateZhCN,
  NConfigProvider,
  NDialogProvider,
  NGlobalStyle,
  NLayout,
  NLayoutContent,
  NLayoutHeader,
  NLayoutSider,
  NMenu,
  NMessageProvider,
  NNotificationProvider,
  zhCN,
} from "naive-ui";
import { computed, h, onMounted } from "vue";
import { RouterView, useRoute, useRouter } from "vue-router";
import TopBar from "./components/TopBar.vue";
import { resolveLegacyHashRoute } from "./router/index.js";
import { useTerminalStore } from "./stores/terminal.js";

const store = useTerminalStore();
const route = useRoute();
const router = useRouter();

const naiveTheme = computed(() => (store.isDark ? darkTheme : null));

const themeOverrides = computed(() =>
  store.isDark
    ? {
        common: {
          primaryColor: "#6366f1",
          primaryColorHover: "#818cf8",
          primaryColorPressed: "#4f46e5",
          infoColor: "#38bdf8",
          successColor: "#34d399",
          warningColor: "#fbbf24",
          errorColor: "#ff4d6d",
          bodyColor: "#05070e",
          cardColor: "rgba(15, 20, 35, 0.82)",
          modalColor: "#0f1423",
          popoverColor: "#11182c",
          tableColor: "transparent",
          tableHeaderColor: "rgba(18, 24, 42, 0.92)",
          borderColor: "rgba(255, 255, 255, 0.08)",
          borderRadius: "10px",
          fontFamily: '"Segoe UI Variable", "PingFang SC", "Microsoft YaHei", sans-serif',
          fontFamilyMono: '"JetBrains Mono", "Cascadia Code", "Consolas", monospace',
        },
        Layout: {
          color: "#05070e",
          siderColor: "rgba(10, 14, 26, 0.92)",
          headerColor: "transparent",
          siderBorderColor: "rgba(255, 255, 255, 0.07)",
        },
        Card: {
          borderRadius: "14px",
          borderColor: "rgba(255, 255, 255, 0.08)",
        },
        DataTable: {
          thColor: "rgba(18, 24, 42, 0.92)",
          tdColor: "transparent",
          tdColorHover: "rgba(99, 102, 241, 0.14)",
          borderColor: "rgba(255, 255, 255, 0.06)",
          fontSizeSmall: "12.5px",
        },
      }
    : {
        common: {
          primaryColor: "#4f46e5",
          primaryColorHover: "#6366f1",
          primaryColorPressed: "#4338ca",
          infoColor: "#0284c7",
          successColor: "#059669",
          warningColor: "#d97706",
          errorColor: "#e11d48",
          bodyColor: "#f3f6fc",
          cardColor: "rgba(255, 255, 255, 0.9)",
          borderRadius: "10px",
          fontFamily: '"Segoe UI Variable", "PingFang SC", "Microsoft YaHei", sans-serif',
          fontFamilyMono: '"JetBrains Mono", "Cascadia Code", "Consolas", monospace',
        },
        Layout: {
          color: "#f3f6fc",
          siderColor: "rgba(255, 255, 255, 0.94)",
          headerColor: "transparent",
          siderBorderColor: "rgba(15, 23, 42, 0.08)",
        },
        Card: {
          borderRadius: "14px",
          borderColor: "rgba(15, 23, 42, 0.08)",
        },
      },
);

function renderIcon(symbol) {
  return () =>
    h(
      "span",
      { class: "nav-ico mono", style: { fontSize: "13px", fontWeight: 700 } },
      symbol,
    );
}

const menuOptions = computed(() => [
  { label: "行情与 K 线", key: "/stocks", icon: renderIcon("K") },
  { label: "申万行业板块", key: "/sectors", icon: renderIcon("S") },
  { label: "涨停复盘", key: "/limit-up", icon: renderIcon("L") },
  { label: "研究驾驶舱", key: "/overview", icon: renderIcon("O") },
  {
    type: "divider",
    key: "d-ops",
  },
  {
    label: () =>
      h("span", { class: "menu-label-wrap" }, [
        "一键补日",
        store.missingSourceCount > 0 ? h("span", { class: "tab-dot" }) : null,
      ]),
    key: "/operations/daily",
    icon: renderIcon("↻"),
  },
  { label: "初始化数据湖", key: "/operations/initialize", icon: renderIcon("I") },
  { label: "环境诊断", key: "/operations/diagnostics", icon: renderIcon("D") },
]);

const activeMenuKey = computed(() => {
  if (route.path.startsWith("/operations")) {
    const tab = route.params.tab || store.opsTab || "daily";
    return `/operations/${tab}`;
  }
  return route.path;
});

function handleMenuSelect(key) {
  if (typeof key !== "string" || !key.startsWith("/")) return;
  if (key === "/stocks" && store.selectedSymbol) {
    router.push({ path: "/stocks", query: { symbol: store.selectedSymbol } });
    return;
  }
  if (key.startsWith("/operations/")) {
    store.opsTab = key.split("/")[2] || "daily";
  }
  router.push(key);
}

onMounted(async () => {
  store.applyTheme(store.theme);
  const legacy = resolveLegacyHashRoute(window.location.hash);
  if (legacy) {
    await router.replace(legacy);
  }
  try {
    await store.loadCatalog();
  } catch (err) {
    console.error("[terminal] catalog init failed", err);
  }
});
</script>

<template>
  <NConfigProvider
    :theme="naiveTheme"
    :theme-overrides="themeOverrides"
    :locale="zhCN"
    :date-locale="dateZhCN"
  >
    <NGlobalStyle />
    <NMessageProvider placement="top-right">
      <NNotificationProvider placement="bottom-right">
        <NDialogProvider>
          <div class="aurora-shell">
            <div class="aurora-bg" aria-hidden="true"></div>
            <NLayout has-sider class="terminal-layout">
              <NLayoutSider
                bordered
                collapse-mode="width"
                :collapsed-width="60"
                :width="206"
                show-trigger="bar"
                :collapsed="store.siderCollapsed"
                @update:collapsed="store.siderCollapsed = $event"
              >
                <div class="sider-brand" @click="handleMenuSelect('/stocks')">
                  <div class="brand-orb">
                    <svg viewBox="0 0 24 24" fill="none">
                      <path
                        d="M4 16L9.5 10.5L13.2 14L20 7"
                        stroke="white"
                        stroke-width="2.2"
                        stroke-linecap="round"
                        stroke-linejoin="round"
                      />
                    </svg>
                  </div>
                  <div v-if="!store.siderCollapsed" class="brand-copy">
                    <span class="brand-name">Stock A</span>
                    <span class="brand-sub mono">PRO V2 · TERMINAL</span>
                  </div>
                </div>
                <NMenu
                  :value="activeMenuKey"
                  :collapsed="store.siderCollapsed"
                  :collapsed-width="60"
                  :collapsed-icon-size="18"
                  :options="menuOptions"
                  @update:value="handleMenuSelect"
                />
              </NLayoutSider>

              <NLayout class="terminal-main-layout">
                <NLayoutHeader class="terminal-header">
                  <TopBar />
                </NLayoutHeader>
                <NLayoutContent class="aurora-main" content-style="display:flex;flex-direction:column;height:100%;min-height:0;">
                  <RouterView />
                </NLayoutContent>
              </NLayout>
            </NLayout>
          </div>
        </NDialogProvider>
      </NNotificationProvider>
    </NMessageProvider>
  </NConfigProvider>
</template>

<style scoped>
.terminal-layout,
.terminal-main-layout {
  background: transparent;
  height: 100%;
  position: relative;
  z-index: 1;
}
.terminal-header {
  background: transparent;
  flex-shrink: 0;
}
.sider-brand {
  display: flex;
  align-items: center;
  gap: 10px;
  height: 60px;
  padding: 0 14px;
  cursor: pointer;
  user-select: none;
  border-bottom: 1px solid var(--border-glass);
  margin-bottom: 6px;
}
.brand-orb {
  width: 30px;
  height: 30px;
  border-radius: 10px;
  background: var(--accent-grad);
  display: flex;
  align-items: center;
  justify-content: center;
  box-shadow: var(--shadow-glow);
  flex-shrink: 0;
}
.brand-orb svg {
  width: 18px;
  height: 18px;
}
.brand-copy {
  display: flex;
  flex-direction: column;
  line-height: 1.15;
  overflow: hidden;
  white-space: nowrap;
}
.brand-name {
  font-size: 14.5px;
  font-weight: 700;
  color: var(--text-primary);
}
.brand-sub {
  font-size: 9.5px;
  font-weight: 600;
  color: var(--accent-text);
  letter-spacing: 0.7px;
}
.menu-label-wrap {
  display: inline-flex;
  align-items: center;
  gap: 6px;
}
.tab-dot {
  display: inline-block;
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--warn);
}
</style>
