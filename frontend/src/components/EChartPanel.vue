<script setup>
import { useResizeObserver } from "@vueuse/core";
import * as echarts from "echarts";
import { onBeforeUnmount, onMounted, ref, watch } from "vue";
import { useTerminalStore } from "../stores/terminal.js";

const props = defineProps({
  option: { type: Object, required: true },
  height: { type: String, default: "220px" },
});

const emit = defineEmits(["chartClick"]);
const store = useTerminalStore();
const hostRef = ref(null);
let instance = null;

function renderOption() {
  if (!instance) return;
  instance.setOption(props.option, { notMerge: true, lazyUpdate: true });
}

function initChart() {
  if (!hostRef.value) return;
  if (instance) {
    instance.dispose();
    instance = null;
  }
  instance = echarts.init(hostRef.value, store.isDark ? "dark" : undefined, {
    renderer: "canvas",
  });
  instance.on("click", (params) => emit("chartClick", params));
  renderOption();
}

let resizeRaf = 0;
useResizeObserver(hostRef, () => {
  if (resizeRaf) cancelAnimationFrame(resizeRaf);
  resizeRaf = requestAnimationFrame(() => {
    resizeRaf = 0;
    instance?.resize();
  });
});

watch(() => props.option, renderOption);
watch(() => store.isDark, initChart);

onMounted(initChart);
onBeforeUnmount(() => {
  if (resizeRaf) cancelAnimationFrame(resizeRaf);
  if (instance) {
    instance.dispose();
    instance = null;
  }
});
</script>

<template>
  <div ref="hostRef" class="echart-host" :style="{ width: '100%', height }"></div>
</template>

<style scoped>
.echart-host {
  min-width: 0;
  min-height: 120px;
}
</style>
