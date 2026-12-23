/**
 * 统一状态展示组件：加载中、合法零结果、未计算、无法判断、未到期、错误重试。
 */

export function createStatusView({
  kind = "empty", // loading | empty | not_computed | unknown | not_due | error
  title = "",
  detail = "",
  inline = false,
  actionLabel = null,
  onAction = null,
} = {}) {
  const box = document.createElement("div");
  const tone =
    kind === "error"
      ? " is-error"
      : kind === "not_computed" || kind === "unknown" || kind === "not_due"
        ? " is-warn"
        : "";
  box.className = `status-box${inline ? " inline" : ""}${tone}`;

  const defaultTitles = {
    loading: "正在读取已存数据…",
    empty: "当前条件下暂无记录（合法零结果）",
    not_computed: "该日期尚未计算此研究结果",
    unknown: "当前事实无法判断（UNKNOWN）",
    not_due: "尚未到达后继交易日（NOT_DUE）",
    error: "数据读取失败",
  };

  const titleEl = document.createElement("div");
  titleEl.className = "status-title";
  titleEl.textContent = title || defaultTitles[kind] || "暂无数据";
  box.appendChild(titleEl);

  if (detail) {
    const detailEl = document.createElement("div");
    detailEl.className = "text-sm text-secondary";
    detailEl.textContent = detail;
    box.appendChild(detailEl);
  }

  if (actionLabel && typeof onAction === "function") {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "btn btn-sm";
    btn.textContent = actionLabel;
    btn.addEventListener("click", onAction);
    box.appendChild(btn);
  }
  return box;
}
