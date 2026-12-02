/**
 * 通用紧凑数据表组件：
 * - 固定表头、数字右对齐、首列可固定
 * - 支持服务端排序回调、分页栏、行选中高亮、单击/双击/Enter 操作
 * - 批量 DocumentFragment 渲染，避免逐行回流
 */

import { createStatusView } from "./status-view.js";

export function renderDataTable(
  container,
  {
    columns = [],
    rows = [],
    total = null,
    offset = 0,
    limit = 50,
    sortBy = null,
    sortDir = "desc",
    selectedKey = null,
    getRowKey = (row, idx) => String(idx),
    loading = false,
    emptyState = null,
    maxHeight = null,
    onSort = null,
    onRowClick = null,
    onRowDblClick = null,
    onPageChange = null,
  } = {},
) {
  container.innerHTML = "";

  if (loading) {
    container.appendChild(createStatusView({ kind: "loading" }));
    return;
  }

  if (!Array.isArray(rows) || rows.length === 0) {
    container.appendChild(
      createStatusView(
        emptyState || {
          kind: "empty",
          title: "暂无匹配记录",
        },
      ),
    );
    return;
  }

  const wrap = document.createElement("div");
  wrap.className = "table-wrap";
  if (maxHeight) {
    wrap.style.maxHeight = maxHeight;
  }

  const table = document.createElement("table");
  table.className = "data-table";

  const thead = document.createElement("thead");
  const headTr = document.createElement("tr");
  for (const col of columns) {
    const th = document.createElement("th");
    const cls = [];
    if (col.align === "right" || col.numeric) cls.push("num");
    if (col.sticky) cls.push("sticky-col");
    if (col.sortable && typeof onSort === "function") cls.push("sortable");
    if (cls.length) th.className = cls.join(" ");
    if (col.width) th.style.width = col.width;

    th.textContent = col.label || "";
    if (col.sortable && sortBy === col.key) {
      const ind = document.createElement("span");
      ind.className = "sort-indicator";
      ind.textContent = sortDir === "asc" ? "▲" : "▼";
      th.appendChild(ind);
    }
    if (col.sortable && typeof onSort === "function") {
      th.addEventListener("click", () => {
        const nextDir =
          sortBy === col.key && sortDir === "desc" ? "asc" : "desc";
        onSort(col.key, nextDir);
      });
    }
    headTr.appendChild(th);
  }
  thead.appendChild(headTr);
  table.appendChild(thead);

  const tbody = document.createElement("tbody");
  const frag = document.createDocumentFragment();

  rows.forEach((row, idx) => {
    const key = getRowKey(row, idx);
    const tr = document.createElement("tr");
    tr.dataset.rowKey = key;
    if (selectedKey !== null && selectedKey === key) {
      tr.classList.add("selected");
    }

    for (const col of columns) {
      const td = document.createElement("td");
      const cls = [];
      if (col.align === "right" || col.numeric) cls.push("num");
      if (col.sticky) cls.push("sticky-col");
      if (col.className) cls.push(col.className);
      if (cls.length) td.className = cls.join(" ");

      if (typeof col.render === "function") {
        const rendered = col.render(row, idx);
        if (rendered instanceof Node) {
          td.appendChild(rendered);
        } else if (rendered !== undefined && rendered !== null) {
          td.textContent = String(rendered);
        } else {
          td.textContent = "—";
        }
      } else {
        const val = row?.[col.key];
        td.textContent =
          val === undefined || val === null || val === "" ? "—" : String(val);
      }
      tr.appendChild(td);
    }

    if (typeof onRowClick === "function") {
      tr.addEventListener("click", (e) => {
        if (e.target.closest("button, a, input, select")) return;
        onRowClick(row, idx);
      });
    }
    if (typeof onRowDblClick === "function") {
      tr.addEventListener("dblclick", () => onRowDblClick(row, idx));
    }
    frag.appendChild(tr);
  });

  tbody.appendChild(frag);
  table.appendChild(tbody);
  wrap.appendChild(table);
  container.appendChild(wrap);

  // 分页栏（仅在提供 onPageChange 且有总数或翻页需要时渲染）
  if (typeof onPageChange === "function" && total !== null) {
    const pager = document.createElement("div");
    pager.className = "pager-bar";

    const start = rows.length > 0 ? offset + 1 : 0;
    const end = offset + rows.length;
    const info = document.createElement("span");
    info.className = "mono";
    info.textContent = `第 ${start}–${end} 条 / 共 ${total} 条`;

    const actions = document.createElement("div");
    actions.className = "pager-actions";

    const prevBtn = document.createElement("button");
    prevBtn.type = "button";
    prevBtn.className = "btn btn-sm";
    prevBtn.textContent = "上一页";
    prevBtn.disabled = offset <= 0;
    prevBtn.addEventListener("click", () =>
      onPageChange(Math.max(0, offset - limit), limit),
    );

    const nextBtn = document.createElement("button");
    nextBtn.type = "button";
    nextBtn.className = "btn btn-sm";
    nextBtn.textContent = "下一页";
    nextBtn.disabled = offset + rows.length >= total;
    nextBtn.addEventListener("click", () =>
      onPageChange(offset + limit, limit),
    );

    actions.append(prevBtn, nextBtn);
    pager.append(info, actions);
    container.appendChild(pager);
  }
}
