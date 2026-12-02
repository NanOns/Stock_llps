/**
 * 可展开证据与技术明细组件：默认折叠，按需查看口径、坐标、分母、原因码与精确值。
 */

export function createEvidenceBlock({
  summary = "数据口径与技术证据",
  rows = [],
  open = false,
} = {}) {
  const details = document.createElement("details");
  details.className = "evidence-block";
  if (open) details.open = true;

  const sum = document.createElement("summary");
  sum.className = "evidence-summary";
  sum.textContent = summary;
  details.appendChild(sum);

  const content = document.createElement("div");
  content.className = "evidence-content";

  const grid = document.createElement("div");
  grid.className = "kv-grid";

  for (const [k, v] of rows) {
    const rowEl = document.createElement("div");
    rowEl.className = "kv-row";

    const keyEl = document.createElement("span");
    keyEl.className = "kv-key";
    keyEl.textContent = String(k);

    const valEl = document.createElement("span");
    valEl.className = "kv-val mono";
    valEl.textContent =
      v === undefined || v === null || v === "" ? "—" : String(v);

    rowEl.append(keyEl, valEl);
    grid.appendChild(rowEl);
  }

  content.appendChild(grid);
  details.appendChild(content);
  return details;
}
