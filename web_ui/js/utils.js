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

export function stripAnsi(str) {
  if (str === null || str === undefined) return "";
  return String(str).replace(
    /\x1b(?:\[[0-9;?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\)|[@-Z\\-_])/g,
    ""
  );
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

// Optional seat display-name resolver registered by main.js (avoids circular imports)
let seatNameResolver = null;

export function setSeatNameResolver(fn) {
  seatNameResolver = typeof fn === "function" ? fn : null;
}

/**
 * XSS-safe Markdown renderer tailored for Board posts and Coordinator responses.
 * Supports headings, bold, italic, inline code, fenced code blocks, bullet/ordered lists,
 * @mentions, and clickable /shared/... file links.
 */
export function renderMarkdown(text) {
  if (!text) return "";
  const raw = stripAnsi(String(text)).replace(/\r\n/g, "\n");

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
    let working = line.replace(/`([^`]+)`/g, (_, code) => {
      const idx = inlineCodes.length;
      inlineCodes.push(`<code>${escapeHtml(code)}</code>`);
      return `\u0000INLINECODE_${idx}\u0000`;
    });

    const inlineLinks = [];
    working = working.replace(/\[([^\]]+)\]\(([^)\s]+)\)/g, (_, label, url) => {
      const idx = inlineLinks.length;
      const safeLabel = escapeHtml(label);
      const trimmedUrl = String(url || "").trim();
      const sharedMatch = trimmedUrl.match(/^(?:file:\/\/.*?\/shared\/|\/?shared\/)(.+)$/);
      if (sharedMatch && sharedMatch[1]) {
        const rel = sharedMatch[1].replace(/^\/+/, "");
        inlineLinks.push(
          `<a href="#" class="md-shared-link" data-shared-path="${escapeHtml(rel)}">${safeLabel}</a>`
        );
      } else if (/^https?:\/\//i.test(trimmedUrl) || (trimmedUrl.startsWith("/") && !trimmedUrl.startsWith("//"))) {
        inlineLinks.push(
          `<a href="${escapeHtml(trimmedUrl)}" class="md-link" target="_blank" rel="noopener noreferrer">${safeLabel}</a>`
        );
      } else {
        inlineLinks.push(safeLabel);
      }
      return `\u0000MDLINK_${idx}\u0000`;
    });

    let safe = escapeHtml(working);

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

    // @mentions (with special badges for @observer and @coordinator, and seat display names)
    safe = safe.replace(/(^|[\s(>])(@[a-zA-Z0-9_\-]+)/g, (_, prefix, mention) => {
      const low = mention.toLowerCase();
      const rawId = mention.slice(1);
      let cls = "mention-pill";
      let displayLabel = mention;
      let titleAttr = "";
      if (low === "@observer" || low === "@user" || low === "@human") {
        cls += " mention-observer";
      } else if (low === "@coordinator") {
        cls += " mention-coordinator";
      } else if (low !== "@all" && seatNameResolver) {
        const resolvedName = seatNameResolver(rawId);
        if (resolvedName && resolvedName !== rawId) {
          displayLabel = `@${escapeHtml(resolvedName)}`;
          titleAttr = ` title="${mention}"`;
        }
      }
      return `${prefix}<span class="${cls}"${titleAttr}>${displayLabel}</span>`;
    });

    // Restore inline links & inline code
    safe = safe.replace(/\u0000MDLINK_(\d+)\u0000/g, (_, i) => inlineLinks[Number(i)] || "");
    safe = safe.replace(/\u0000INLINECODE_(\d+)\u0000/g, (_, i) => inlineCodes[Number(i)] || "");
    return safe;
  };

  const splitTableRow = (rowLine) => {
    let trimmed = rowLine.trim();
    if (trimmed.startsWith("|")) trimmed = trimmed.slice(1);
    if (trimmed.endsWith("|")) trimmed = trimmed.slice(0, -1);
    return trimmed.split("|").map((cell) => cell.trim());
  };

  const isTableSeparator = (line) =>
    /^\|?\s*:?-{2,}:?\s*(\|\s*:?-{2,}:?\s*)+\|?$/.test(line.trim());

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

  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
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

    if (/^-{3,}$/.test(trimmed) || /^\*{3,}$/.test(trimmed)) {
      closeLists();
      out.push("<hr />");
      continue;
    }

    // GFM Table: header row with `|` followed by separator row
    if (trimmed.includes("|") && i + 1 < lines.length && isTableSeparator(lines[i + 1])) {
      closeLists();
      const headers = splitTableRow(trimmed);
      i += 1; // consume separator
      const bodyRows = [];
      while (i + 1 < lines.length) {
        const nextLine = lines[i + 1].trim();
        if (!nextLine || !nextLine.includes("|") || /^\u0000CODEBLOCK_\d+\u0000$/.test(nextLine)) {
          break;
        }
        bodyRows.push(splitTableRow(nextLine));
        i += 1;
      }
      const headHtml = `<thead><tr>${headers.map((h) => `<th>${formatInline(h)}</th>`).join("")}</tr></thead>`;
      const bodyHtml = bodyRows.length
        ? `<tbody>${bodyRows
            .map(
              (cells) =>
                `<tr>${headers
                  .map((_, idx) => `<td>${formatInline(cells[idx] ?? "")}</td>`)
                  .join("")}</tr>`
            )
            .join("")}</tbody>`
        : "";
      out.push(`<div class="md-table-wrap"><table>${headHtml}${bodyHtml}</table></div>`);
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
      (_, idx) => codeBlocks[Number(idx)] || ""
    );
    out.push(`<p>${resolved}</p>`);
  }

  closeLists();
  return `<div class="md-content">${out.join("")}</div>`;
}

/**
 * Display a non-blocking Apple-style floating toast notification.
 */
export function showToast(message, type = "info", durationMs = 3800, options = {}) {
  const stack = document.getElementById("toast-stack");
  if (!stack || !message) return;

  const toast = document.createElement("div");
  toast.className = `toast-item toast-${type}`;

  const textSpan = document.createElement("span");
  textSpan.className = "toast-text";
  textSpan.textContent = String(message);
  toast.appendChild(textSpan);

  const dismiss = () => {
    if (!toast.isConnected) return;
    toast.classList.add("is-leaving");
    setTimeout(() => toast.remove(), 170);
  };

  if (options?.actionLabel && typeof options?.onAction === "function") {
    const actionBtn = document.createElement("button");
    actionBtn.type = "button";
    actionBtn.className = "btn btn-xs btn-outline toast-action-btn";
    actionBtn.textContent = String(options.actionLabel);
    actionBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      options.onAction();
      dismiss();
    });
    toast.appendChild(actionBtn);
  }

  stack.appendChild(toast);

  toast.addEventListener("click", dismiss);
  if (durationMs > 0) {
    setTimeout(dismiss, durationMs);
  }
}

// ============================================================================
// Accessible Modal / Drawer Focus Trap & Restoration
// ============================================================================

const FOCUSABLE_SELECTOR = [
  'a[href]',
  'button:not([disabled])',
  'textarea:not([disabled])',
  'input:not([disabled]):not([type="hidden"])',
  'select:not([disabled])',
  '[tabindex]:not([tabindex="-1"])',
].join(",");

const focusStack = [];

function getFocusableElements(container) {
  if (!container) return [];
  return Array.from(container.querySelectorAll(FOCUSABLE_SELECTOR)).filter((el) => {
    if (el.hidden || el.getAttribute("aria-hidden") === "true") return false;
    return el.offsetParent !== null || el === document.activeElement;
  });
}

export function activateModalFocus(container, preferredFocusEl = null) {
  if (!container) return;
  const existingIdx = focusStack.findIndex((entry) => entry.container === container);
  if (existingIdx !== -1) {
    focusStack.splice(existingIdx, 1);
  }
  const prevFocused = document.activeElement instanceof HTMLElement ? document.activeElement : null;
  const onKeyDown = (e) => {
    if (e.key !== "Tab") return;
    if (!focusStack.length || focusStack[focusStack.length - 1].container !== container) return;
    const focusables = getFocusableElements(container);
    if (focusables.length === 0) {
      e.preventDefault();
      return;
    }
    const first = focusables[0];
    const last = focusables[focusables.length - 1];
    if (e.shiftKey) {
      if (!container.contains(document.activeElement) || document.activeElement === first) {
        e.preventDefault();
        last.focus();
      }
    } else if (!container.contains(document.activeElement) || document.activeElement === last) {
      e.preventDefault();
      first.focus();
    }
  };
  document.addEventListener("keydown", onKeyDown, true);
  focusStack.push({ container, prevFocused, onKeyDown });

  requestAnimationFrame(() => {
    if (preferredFocusEl && typeof preferredFocusEl.focus === "function" && !preferredFocusEl.disabled) {
      preferredFocusEl.focus();
      return;
    }
    if (!container.contains(document.activeElement)) {
      const focusables = getFocusableElements(container);
      if (focusables.length > 0) {
        focusables[0].focus();
      }
    }
  });
}

export function releaseModalFocus(container = null) {
  if (!focusStack.length) return;
  const idx = container
    ? focusStack.findIndex((entry) => entry.container === container)
    : focusStack.length - 1;
  if (idx === -1) return;
  const [entry] = focusStack.splice(idx, 1);
  document.removeEventListener("keydown", entry.onKeyDown, true);
  if (entry.prevFocused && entry.prevFocused.isConnected && typeof entry.prevFocused.focus === "function") {
    try {
      entry.prevFocused.focus({ preventScroll: true });
    } catch {
      entry.prevFocused.focus();
    }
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
  activateModalFocus(modal, tone === "danger" ? cancelBtn : acceptBtn);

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
      releaseModalFocus(modal);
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
