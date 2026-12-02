/**
 * 安全确认弹窗组件：默认焦点落在取消按钮，Esc 关闭，关闭后焦点返回原触发元素。
 */

export function openConfirmModal({
  title = "请确认操作",
  bodyNode = null,
  bodyText = "",
  confirmLabel = "确认",
  cancelLabel = "取消",
  danger = false,
  onConfirm = null,
} = {}) {
  const modalRoot = document.getElementById("app-modal-root") || document.body;
  const previousActive = document.activeElement;

  const backdrop = document.createElement("div");
  backdrop.className = "modal-backdrop";

  const card = document.createElement("div");
  card.className = "modal-card";
  card.setAttribute("role", "dialog");
  card.setAttribute("aria-modal", "true");

  const header = document.createElement("div");
  header.className = "modal-header";
  header.textContent = title;

  const body = document.createElement("div");
  body.className = "modal-body";
  if (bodyNode instanceof Node) {
    body.appendChild(bodyNode);
  } else if (bodyText) {
    const p = document.createElement("div");
    p.textContent = bodyText;
    body.appendChild(p);
  }

  const footer = document.createElement("div");
  footer.className = "modal-footer";

  const cancelBtn = document.createElement("button");
  cancelBtn.type = "button";
  cancelBtn.className = "btn";
  cancelBtn.textContent = cancelLabel;

  const confirmBtn = document.createElement("button");
  confirmBtn.type = "button";
  confirmBtn.className = `btn ${danger ? "btn-danger" : "btn-primary"}`;
  confirmBtn.textContent = confirmLabel;

  function close() {
    document.removeEventListener("keydown", onKeyDown);
    backdrop.remove();
    if (previousActive && typeof previousActive.focus === "function") {
      previousActive.focus();
    }
  }

  function onKeyDown(e) {
    if (e.key === "Escape") {
      e.preventDefault();
      close();
    }
  }

  cancelBtn.addEventListener("click", close);
  backdrop.addEventListener("click", (e) => {
    if (e.target === backdrop) close();
  });
  confirmBtn.addEventListener("click", async () => {
    if (typeof onConfirm === "function") {
      confirmBtn.disabled = true;
      try {
        const res = await onConfirm();
        if (res !== false) close();
      } finally {
        confirmBtn.disabled = false;
      }
    } else {
      close();
    }
  });

  footer.append(cancelBtn, confirmBtn);
  card.append(header, body, footer);
  backdrop.appendChild(card);
  modalRoot.appendChild(backdrop);

  document.addEventListener("keydown", onKeyDown);
  // 安全默认焦点：始终落在取消按钮
  cancelBtn.focus();

  return { close, confirmBtn, cancelBtn };
}
