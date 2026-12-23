/**
 * 轻量标签栏组件：仅负责切换与回调，不持有业务数据。
 */

export function createTabBar({
  tabs = [],
  activeId = null,
  onChange = null,
} = {}) {
  const bar = document.createElement("div");
  bar.className = "tab-bar";
  bar.setAttribute("role", "tablist");

  const buttons = new Map();
  let current = activeId || tabs[0]?.id || null;

  function setActive(id, { silent = false } = {}) {
    current = id;
    for (const [tabId, btn] of buttons.entries()) {
      const isAct = tabId === id;
      btn.classList.toggle("active", isAct);
      btn.setAttribute("aria-selected", isAct ? "true" : "false");
    }
    if (!silent && typeof onChange === "function") {
      onChange(id);
    }
  }

  for (const tab of tabs) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = `tab-btn${tab.id === current ? " active" : ""}`;
    btn.setAttribute("role", "tab");
    btn.setAttribute("aria-selected", tab.id === current ? "true" : "false");
    btn.textContent = tab.label;
    btn.addEventListener("click", () => {
      if (tab.id !== current) setActive(tab.id);
    });
    buttons.set(tab.id, btn);
    bar.appendChild(btn);
  }

  return {
    el: bar,
    setActive,
    getActive: () => current,
  };
}
