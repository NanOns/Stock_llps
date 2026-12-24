<script setup>
import { navigateTo, terminalState } from "../stores/terminal.js";

const navItems = [
  { key: "stocks", label: "个股行情与K线", short: "行情" },
  { key: "overview", label: "量化总览驾驶舱", short: "总览" },
  { key: "daily", route: "operations", opsTab: "daily", label: "一键补日与缺口补齐", short: "补日" },
  { key: "initialize", route: "operations", opsTab: "initialize", label: "数据湖初始化", short: "初始" },
  { key: "diagnostics", route: "operations", opsTab: "diagnostics", label: "系统诊断与库态", short: "诊断" },
];

function isActive(item) {
  if (item.route === "operations") {
    return terminalState.route === "operations" && terminalState.opsTab === item.opsTab;
  }
  return terminalState.route === item.key;
}

function go(item) {
  if (item.route === "operations") {
    navigateTo("operations", { opsTab: item.opsTab });
  } else {
    navigateTo(item.key);
  }
}
</script>

<template>
  <aside class="terminal-rail">
    <button
      v-for="item in navItems"
      :key="item.key"
      class="rail-btn"
      :class="{ active: isActive(item) }"
      :title="item.label"
      @click="go(item)"
    >
      <!-- 简洁金融线性图标 -->
      <svg v-if="item.key === 'stocks'" viewBox="0 0 20 20" fill="none">
        <path d="M5 4v12M5 7h2v5H5zM10 3v14M10 6h2v6h-2zM15 5v11M15 8h2v4h-2z" stroke="currentColor" stroke-width="1.35" stroke-linejoin="round" />
      </svg>
      <svg v-else-if="item.key === 'overview'" viewBox="0 0 20 20" fill="none">
        <rect x="3" y="3" width="6" height="6" rx="1" stroke="currentColor" stroke-width="1.35" />
        <rect x="11" y="3" width="6" height="6" rx="1" stroke="currentColor" stroke-width="1.35" />
        <rect x="3" y="11" width="6" height="6" rx="1" stroke="currentColor" stroke-width="1.35" />
        <rect x="11" y="11" width="6" height="6" rx="1" stroke="currentColor" stroke-width="1.35" />
      </svg>
      <svg v-else-if="item.key === 'daily'" viewBox="0 0 20 20" fill="none">
        <path d="M16 10a6 6 0 1 1-1.7-4.2M16 4v3.5h-3.5" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round" />
      </svg>
      <svg v-else-if="item.key === 'initialize'" viewBox="0 0 20 20" fill="none">
        <ellipse cx="10" cy="5.5" rx="6" ry="2.2" stroke="currentColor" stroke-width="1.35" />
        <path d="M4 5.5v9c0 1.2 2.7 2.2 6 2.2s6-1 6-2.2v-9M4 10c0 1.2 2.7 2.2 6 2.2s6-1 6-2.2" stroke="currentColor" stroke-width="1.35" />
      </svg>
      <svg v-else viewBox="0 0 20 20" fill="none">
        <path d="M3 10h3l2-5 3.5 10 2-5H17" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round" />
      </svg>
      <span class="rail-label">{{ item.short }}</span>
      <span
        v-if="item.key === 'daily' && terminalState.missingSourceCount > 0"
        class="rail-dot"
      ></span>
    </button>
  </aside>
</template>

<style scoped>
.rail-btn {
  position: relative;
  width: 42px;
  height: 44px;
  border: none;
  border-radius: 5px;
  background: transparent;
  color: var(--text-secondary);
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  gap: 2px;
  cursor: pointer;
  transition: background 0.12s, color 0.12s;
}
.rail-btn svg {
  width: 18px;
  height: 18px;
}
.rail-label {
  font-size: 10px;
  line-height: 1;
}
.rail-btn:hover {
  background: var(--bg-hover);
  color: var(--text-primary);
}
.rail-btn.active {
  background: var(--accent-bg);
  color: #6ea8fe;
}
[data-theme="light"] .rail-btn.active {
  color: var(--accent);
}
.rail-btn.active::before {
  content: "";
  position: absolute;
  left: -5px;
  top: 8px;
  bottom: 8px;
  width: 2.5px;
  border-radius: 0 2px 2px 0;
  background: var(--accent);
}
.rail-dot {
  position: absolute;
  top: 6px;
  right: 6px;
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--warn);
}
</style>
