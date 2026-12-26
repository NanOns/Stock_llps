<script setup>
import {
  NAlert,
  NButton,
  NCard,
  NDataTable,
  NEmpty,
  NInput,
  NModal,
  NSelect,
  NSpace,
  NTag,
  useMessage,
} from "naive-ui";
import { computed, h, onBeforeUnmount, onMounted, reactive, ref } from "vue";
import { useRouter } from "vue-router";
import { apiDelete, apiGet, apiPost } from "../api/client.js";
import { useTerminalStore } from "../stores/terminal.js";

const store = useTerminalStore();
const router = useRouter();
const message = useMessage();

const loading = ref(false);
const errorText = ref("");
const items = ref([]);
const groups = ref([]);
const selectedGroup = ref("");
const modalOpen = ref(false);
const submitting = ref(false);
const form = reactive({
  ts_code: "",
  group_name: "默认自选",
  sort_order: 0,
  user_note: "",
});
let abortCtrl = null;

const groupOptions = computed(() => [
  { label: "全部分组", value: "" },
  ...groups.value.map((g) => ({ label: g, value: g })),
]);

async function loadWatchlist() {
  if (abortCtrl) abortCtrl.abort();
  const ctrl = new AbortController();
  abortCtrl = ctrl;
  loading.value = true;
  errorText.value = "";
  try {
    const res = await apiGet(
      "/api/v2/watchlist",
      { group_name: selectedGroup.value || undefined },
      { signal: ctrl.signal },
    );
    if (abortCtrl !== ctrl) return;
    items.value = Array.isArray(res?.items) ? res.items : [];
    if (!selectedGroup.value) {
      groups.value = Array.isArray(res?.groups)
        ? res.groups
        : [...new Set(items.value.map((x) => x.group_name).filter(Boolean))];
    }
  } catch (err) {
    if (err?.name === "AbortError" || abortCtrl !== ctrl) return;
    errorText.value = err?.message || "加载自选股失败";
  } finally {
    if (abortCtrl === ctrl) loading.value = false;
  }
}

function resetModalForm() {
  form.ts_code = "";
  form.group_name = selectedGroup.value || "默认自选";
  form.sort_order = 0;
  form.user_note = "";
}

function openCreateModal() {
  resetModalForm();
  modalOpen.value = true;
}

function onGroupChange() {
  // R3-P2-16：切换分组时重置表单默认值并清空旧列表防止分组失步
  items.value = [];
  resetModalForm();
  loadWatchlist();
}

async function handleUpsert() {
  if (!form.ts_code.trim()) {
    message.warning("请输入股票代码，如 000001.SZ");
    return;
  }
  submitting.value = true;
  try {
    await apiPost("/api/v2/watchlist", {
      ts_code: form.ts_code.trim(),
      group_name: form.group_name.trim() || "默认自选",
      sort_order: Number(form.sort_order) || 0,
      user_note: form.user_note.trim() || null,
    });
    message.success("已保存至自选股分组（与观察池物理隔离）");
    modalOpen.value = false;
    resetModalForm();
    await loadWatchlist();
  } catch (err) {
    message.error(err?.message || "保存自选失败");
  } finally {
    submitting.value = false;
  }
}

async function handleDelete(row) {
  try {
    await apiDelete("/api/v2/watchlist", {
      ts_code: row.ts_code,
      group_name: row.group_name,
    });
    message.success(`已从「${row.group_name}」移出 ${row.ts_code}`);
    await loadWatchlist();
  } catch (err) {
    message.error(err?.message || "移出自选失败");
  }
}

const columns = [
  {
    title: "标的",
    key: "ts_code",
    width: 160,
    render: (row) =>
      h(
        "div",
        {
          style: { cursor: "pointer" },
          onClick: () => {
            store.selectedSymbol = row.ts_code;
            router.push({ path: "/stocks", query: { symbol: row.ts_code } });
          },
        },
        [
          h("b", null, row.name || row.ts_code),
          h(
            "span",
            { class: "mono c-muted", style: { marginLeft: "6px", fontSize: "11px" } },
            row.ts_code,
          ),
        ],
      ),
  },
  {
    title: "分组",
    key: "group_name",
    width: 120,
    render: (row) => h(NTag, { size: "tiny", round: true, type: "info" }, () => row.group_name),
  },
  { title: "备注", key: "user_note", ellipsis: { tooltip: true }, render: (row) => row.user_note || "—" },
  { title: "更新时间", key: "updated_at", width: 150, render: (row) => (row.updated_at || "").slice(0, 19).replace("T", " ") || "—" },
  {
    title: "操作",
    key: "actions",
    width: 130,
    render: (row) =>
      h(NSpace, { size: "small" }, () => [
        h(
          NButton,
          {
            size: "tiny",
            quaternary: true,
            onClick: () => {
              form.ts_code = row.ts_code;
              form.group_name = row.group_name;
              form.sort_order = row.sort_order || 0;
              form.user_note = row.user_note || "";
              modalOpen.value = true;
            },
          },
          () => "编辑",
        ),
        h(
          NButton,
          {
            size: "tiny",
            quaternary: true,
            type: "error",
            onClick: () => handleDelete(row),
          },
          () => "移出",
        ),
      ]),
  },
];

onMounted(loadWatchlist);
onBeforeUnmount(() => abortCtrl?.abort());
</script>

<template>
  <div class="wl-wrap">
    <div class="wl-bar">
      <div class="c-muted" style="font-size: 12px">
        自选股分组（<code>/api/v2/watchlist</code>）与持续观察池完全物理分离，可自由增删改组且绝不影响观察池留痕。
      </div>
      <NSpace align="center">
        <NSelect
          v-model:value="selectedGroup"
          :options="groupOptions"
          size="small"
          style="width: 150px"
          @update:value="onGroupChange"
        />
        <NButton size="small" @click="loadWatchlist">刷新</NButton>
        <NButton size="small" type="primary" @click="openCreateModal">+ 添加自选</NButton>
      </NSpace>
    </div>

    <NAlert v-if="errorText" type="error" :bordered="false" style="margin-bottom: 10px">
      {{ errorText }}
    </NAlert>

    <NCard size="small">
      <NEmpty v-if="!loading && !items.length" description="暂无自选股记录" style="padding: 36px 0" />
      <NDataTable
        v-else
        size="small"
        :loading="loading"
        :columns="columns"
        :data="items"
        :row-key="(row) => `${row.group_name}-${row.ts_code}`"
        :scroll-x="680"
      />
    </NCard>

    <NModal v-model:show="modalOpen" preset="card" title="添加 / 更新自选股" style="width: 430px">
      <NSpace vertical>
        <NInput v-model:value="form.ts_code" placeholder="股票代码，如 000001.SZ" />
        <NInput v-model:value="form.group_name" placeholder="自选分组名（默认：默认自选）" />
        <NInput v-model:value="form.user_note" type="textarea" placeholder="自定义备注（可选）" />
        <NSpace justify="end">
          <NButton @click="modalOpen = false">取消</NButton>
          <NButton type="primary" :loading="submitting" @click="handleUpsert">保存</NButton>
        </NSpace>
      </NSpace>
    </NModal>
  </div>
</template>

<style scoped>
.wl-wrap {
  display: flex;
  flex-direction: column;
  gap: 10px;
}
.wl-bar {
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-wrap: wrap;
  gap: 10px;
}
</style>
