/**
 * Sovereign Council — Formatting, Markdown, Apple Toasts & Glass Confirm Dialogs
 */

// Apple-tuned accessible seat accent palette
const SEAT_COLORS = [
  "#0a84ff",
  "#30d158",
  "#bf5af2",
  "#ff9f0a",
  "#64d2ff",
  "#ff453a",
  "#ffd60a",
  "#ff375f",
];

export function getSeatColor(seatId) {
  if (!seatId) return "#8e8e93";
  let hash = 0;
  for (let i = 0; i < seatId.length; i++) {
    hash = seatId.charCodeAt(i) + ((hash << 5) - hash);
  }
  return SEAT_COLORS[Math.abs(hash) % SEAT_COLORS.length];
}

export function getAvatarEmoji(text) {
  const t = (text || "").toLowerCase();
  if (t.includes("architect") || t.includes("system")) return "📐";
  if (t.includes("mechanic") || t.includes("physics")) return "⚙️";
  if (t.includes("visual") || t.includes("fx") || t.includes("artist")) return "🎨";
  if (t.includes("tester") || t.includes("qa") || t.includes("bot")) return "🎯";
  if (t.includes("math") || t.includes("theorist")) return "∳";
  if (t.includes("counterexample") || t.includes("smt") || t.includes("z3")) return "⚡";
  if (t.includes("alpha") || t.includes("quant")) return "📈";
  if (t.includes("risk") || t.includes("officer") || t.includes("audit") || t.includes("security")) return "🛡️";
  if (t.includes("debate") || t.includes("affirmative")) return "⚖️";
  if (t.includes("negative") || t.includes("skeptic")) return "🔍";
  return "◈";
}

export function escapeHtml(str) {
  if (str === null || str === undefined) return "";
  return String(str)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#039;");
}

export function formatTime(isoStr) {
  if (!isoStr) return "";
  try {
    const d = new Date(isoStr);
    if (Number.isNaN(d.getTime())) return String(isoStr);
    return d.toLocaleTimeString([], {
      hour12: false,
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
    });
  } catch {
    return String(isoStr);
  }
}

export function formatCurrency(usd, decimals = 2) {
  return `$${Number(usd || 0).toFixed(decimals)}`;
}

/**
 * XSS-safe Markdown renderer tailored for Board posts and Coordinator responses.
 * Supports headings, bold, italic, inline code, fenced code blocks, bullet/ordered lists,
 * @mentions, and clickable /shared/... file links.
 */
export function renderMarkdown(text) {
  if (!text) return "";
  const raw = String(text).replace(/\r\n/g, "\n");

  // 1. Extract fenced code blocks first so inner formatting isn't mangled
  const codeBlocks = [];
  const placeholderText = raw.replace(/```([a-zA-Z0-9_-]*)\n?([\s\S]*?)```/g, (_, lang, code) => {
    const idx = codeBlocks.length;
    const langAttr = lang ? ` data-lang="${escapeHtml(lang)}"` : "";
    codeBlocks.push(`<pre><code${langAttr}>${escapeHtml(code.replace(/\n$/, ""))}</code></pre>`);
    return `\u0000CODEBLOCK_${idx}\u0000`;
  });

  const formatInline = (line) => {
    const inlineCodes = [];
    let safe = line.replace(/`([^`]+)`/g, (_, code) => {
      const idx = inlineCodes.length;
      inlineCodes.push(`<code>${escapeHtml(code)}</code>`);
      return `\u0000INLINECODE_${idx}\u0000`;
    });

    safe = escapeHtml(safe);

    // Bold & Italic
    safe = safe.replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>");
    safe = safe.replace(/(^|[\s(])\*([^*\n]+)\*(?=[\s).,!?:;]|$)/g, "$1<em>$2</em>");

    // Clickable /shared/... paths
    safe = safe.replace(
      /(^|[\s(>])(\/shared\/[A-Za-z0-9_.\-\/]+)/g,
      (_, prefix, fullPath) => {
        const rel = fullPath.replace(/^\/shared\//, "");
        return `${prefix}<a href="#" class="md-shared-link" data-shared-path="${rel}">${fullPath}</a>`;
      }
    );

    // @mentions
    safe = safe.replace(/(^|[\s(>])(@[a-zA-Z0-9_\-]+)/g, '$1<span class="mention-pill">$2</span>');

    // Restore inline code
    safe = safe.replace(/\u0000INLINECODE_(\d+)\u0000/g, (_, i) => inlineCodes[Number(i)] || "");
    return safe;
  };

  // 2. Parse block elements line by line
  const lines = placeholderText.split("\n");
  const out = [];
  let inUl = false;
  let inOl = false;

  const closeLists = () => {
    if (inUl) {
      out.push("</ul>");
      inUl = false;
    }
    if (inOl) {
      out.push("</ol>");
      inOl = false;
    }
  };

  for (const line of lines) {
    const codeMatch = line.match(/^\u0000CODEBLOCK_(\d+)\u0000$/);
    if (codeMatch) {
      closeLists();
      out.push(codeBlocks[Number(codeMatch[1])] || "");
      continue;
    }

    const trimmed = line.trim();
    if (!trimmed) {
      closeLists();
      continue;
    }

    const hMatch = trimmed.match(/^(#{1,3})\s+(.+)$/);
    if (hMatch) {
      closeLists();
      const lvl = hMatch[1].length;
      out.push(`<h${lvl}>${formatInline(hMatch[2])}</h${lvl}>`);
      continue;
    }

    const ulMatch = trimmed.match(/^[-*]\s+(.+)$/);
    if (ulMatch) {
      if (inOl) {
        out.push("</ol>");
        inOl = false;
      }
      if (!inUl) {
        out.push("<ul>");
        inUl = true;
      }
      out.push(`<li>${formatInline(ulMatch[1])}</li>`);
      continue;
    }

    const olMatch = trimmed.match(/^\d+\.\s+(.+)$/);
    if (olMatch) {
      if (inUl) {
        out.push("</ul>");
        inUl = false;
      }
      if (!inOl) {
        out.push("<ol>");
        inOl = true;
      }
      out.push(`<li>${formatInline(olMatch[1])}</li>`);
      continue;
    }

    closeLists();
    // Restore any inline codeblock tokens embedded within a line
    const resolved = formatInline(line).replace(
      /\u0000CODEBLOCK_(\d+)\u0000/g,
      (_, i) => codeBlocks[Number(i)] || ""
    );
    out.push(`<p>${resolved}</p>`);
  }

  closeLists();
  return `<div class="md-content">${out.join("")}</div>`;
}

/**
 * Display a non-blocking Apple-style floating toast notification.
 */
export function showToast(message, type = "info", durationMs = 3800) {
  const stack = document.getElementById("toast-stack");
  if (!stack || !message) return;

  const toast = document.createElement("div");
  toast.className = `toast-item toast-${type}`;

  const textSpan = document.createElement("span");
  textSpan.textContent = String(message);
  toast.appendChild(textSpan);

  stack.appendChild(toast);

  const dismiss = () => {
    if (!toast.isConnected) return;
    toast.classList.add("is-leaving");
    setTimeout(() => toast.remove(), 170);
  };

  toast.addEventListener("click", dismiss);
  if (durationMs > 0) {
    setTimeout(dismiss, durationMs);
  }
}

/**
 * Glass confirmation sheet replacing native window.confirm().
 * Resolves to `true` on confirm, `false` on cancel / backdrop / Escape.
 */
export function confirmDialog({
  title = "Confirm Action",
  message = "Are you sure you want to proceed?",
  confirmLabel = "Confirm",
  cancelLabel = "Cancel",
  tone = "primary",
} = {}) {
  const modal = document.getElementById("confirm-modal");
  const titleEl = document.getElementById("confirm-modal-title");
  const msgEl = document.getElementById("confirm-modal-message");
  const cancelBtn = document.getElementById("confirm-modal-cancel");
  const closeBtn = document.getElementById("confirm-modal-close");
  const acceptBtn = document.getElementById("confirm-modal-accept");

  if (!modal || !titleEl || !msgEl || !cancelBtn || !acceptBtn) {
    return Promise.resolve(false);
  }

  titleEl.textContent = title;
  msgEl.textContent = message;
  cancelBtn.textContent = cancelLabel;
  acceptBtn.textContent = confirmLabel;
  acceptBtn.className = `btn btn-${tone === "danger" ? "danger" : tone === "warning" ? "warning" : "primary"}`;

  modal.classList.add("open");

  return new Promise((resolve) => {
    let settled = false;

    const cleanup = (result) => {
      if (settled) return;
      settled = true;
      modal.classList.remove("open");
      acceptBtn.removeEventListener("click", onAccept);
      cancelBtn.removeEventListener("click", onCancel);
      closeBtn?.removeEventListener("click", onCancel);
      modal.removeEventListener("click", onBackdrop);
      document.removeEventListener("keydown", onKeyDown);
      resolve(result);
    };

    const onAccept = () => cleanup(true);
    const onCancel = () => cleanup(false);
    const onBackdrop = (e) => {
      if (e.target === modal) cleanup(false);
    };
    const onKeyDown = (e) => {
      if (e.key === "Escape") {
        e.preventDefault();
        cleanup(false);
      }
    };

    acceptBtn.addEventListener("click", onAccept);
    cancelBtn.addEventListener("click", onCancel);
    closeBtn?.addEventListener("click", onCancel);
    modal.addEventListener("click", onBackdrop);
    document.addEventListener("keydown", onKeyDown);
  });
}
