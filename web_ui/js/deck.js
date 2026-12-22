/**
 * Track: deck (Owner: Phase 2 deck builder)
 * Owns: #view-deck (#left-roster, #center-board, #right-stage)
 */

import { state, actions } from "./state.js";
import * as api from "./api.js";
import {
  escapeHtml,
  formatTime,
  formatCurrency,
  getSeatColor,
  renderMarkdown,
  stripAnsi,
  showToast,
} from "./utils.js";

const MAX_UPLOAD_FILE_BYTES = 25 * 1024 * 1024;
const MAX_UPLOAD_BATCH_BYTES = 50 * 1024 * 1024;

let deckInitialized = false;
let selectedSharedFilePath = null;
let currentPreviewContent = "";
let isSendingBroadcast = false;
let isUploadingSharedFiles = false;
let pendingUploads = [];
let pendingUploadsSessionId = null;
let currentStageSessionId = null;
let lastPreviewSessionId = null;
let hadSeatsInRoster = false;
let clearedSessionId = null;
let clearedBeforeSeq = null;
let clearedUnsequencedEvents = new WeakSet();
let lastMentionOptionsSignature = null;

// ============================================================================
// Formatting & Lookup Helpers
// ============================================================================

function getInitials(name, fallbackId = "?") {
  const src = String(name || fallbackId || "?").trim();
  if (!src) return "?";
  const parts = src
    .split(/[\s_-]+/)
    .map((w) => w.replace(/[^A-Za-z0-9]/g, ""))
    .filter(Boolean);
  if (parts.length >= 2) {
    return (parts[0][0] + parts[1][0]).toUpperCase();
  }
  if (parts.length === 1) {
    return parts[0].slice(0, 2).toUpperCase();
  }
  const fallbackClean = String(fallbackId || "?").replace(/[^A-Za-z0-9]/g, "");
  return (fallbackClean.slice(0, 2) || src.slice(0, 1) || "?").toUpperCase();
}

function normalizeSeatStatusMeta(seat) {
  if (String(seat?.status || "").toUpperCase() === "REMOVED") {
    return { label: "Removed", key: "removed", isRemoved: true, isActiveTurn: false };
  }
  const raw = String(seat?.state || "PARKED").toUpperCase();
  switch (raw) {
    case "THINKING":
      return { label: "Thinking", key: "thinking", isRemoved: false, isActiveTurn: true };
    case "EXECUTING":
      return { label: "Executing", key: "executing", isRemoved: false, isActiveTurn: true };
    case "QUEUED":
      return { label: "Queued", key: "queued", isRemoved: false, isActiveTurn: false };
    case "ERROR":
      return { label: "Error", key: "error", isRemoved: false, isActiveTurn: false };
    case "PARKED":
      return { label: "Parked", key: "parked", isRemoved: false, isActiveTurn: false };
    default:
      return {
        label: raw.charAt(0) + raw.slice(1).toLowerCase(),
        key: "parked",
        isRemoved: false,
        isActiveTurn: false,
      };
  }
}

function resolveSeatInfo(seatId) {
  if (!seatId || seatId === "Observer") {
    return {
      id: "Observer",
      name: "Observer",
      model: "",
      color: "#0a84ff",
      initials: "OB",
      isObserver: true,
    };
  }
  if (seatId === "ROOM" || seatId === "SYSTEM") {
    return {
      id: seatId,
      name: "Council Room",
      model: "",
      color: "#8e8e93",
      initials: "RM",
      isSystem: true,
    };
  }
  const match = (state.seats || []).find((s) => s.id === seatId);
  const name = match?.display_name || seatId;
  return {
    id: seatId,
    name,
    model: match?.model_id || "",
    color: getSeatColor(seatId),
    initials: getInitials(name, seatId),
    isObserver: false,
  };
}

function formatBytes(bytes) {
  const num = Number(bytes || 0);
  if (num < 1024) return `${num} B`;
  if (num < 1024 * 1024) return `${(num / 1024).toFixed(1)} KB`;
  return `${(num / (1024 * 1024)).toFixed(1)} MB`;
}

function scrollBoardToBottom() {
  if (!state.autoscroll) return;
  const feed = document.getElementById("board-feed");
  if (!feed) return;
  requestAnimationFrame(() => {
    feed.scrollTop = feed.scrollHeight;
  });
}

function switchStageTab(tabName) {
  const target = tabName === "files" ? "files" : "stage";
  state.activeStageTab = target;

  document.querySelectorAll("#right-stage .stage-tab").forEach((btn) => {
    btn.classList.toggle("active", btn.dataset.tab === target);
  });

  const stageView = document.getElementById("tab-stage-view");
  const filesView = document.getElementById("tab-files-view");
  stageView?.classList.toggle("active", target === "stage");
  filesView?.classList.toggle("active", target === "files");

  const reloadBtn = document.getElementById("btn-stage-reload");
  if (reloadBtn) {
    reloadBtn.title = target === "files" ? "Refresh Shared Files" : "Reload Live Stage";
  }
}

// ============================================================================
// Left Roster (#left-roster)
// ============================================================================

function buildSeatRowElement(seat) {
  const meta = normalizeSeatStatusMeta(seat);
  const color = getSeatColor(seat.id);
  const initials = getInitials(seat.display_name, seat.id);
  const displayName = seat.display_name || seat.id;
  const modelLabel = seat.model_id || "model";
  const providerPrefix = seat.provider ? `${seat.provider} · ` : "";
  const costLabel = formatCurrency(seat.total_cost_usd, 3);

  const row = document.createElement("div");
  row.className = `seat-row${meta.isActiveTurn ? " is-active-turn" : ""}${meta.isRemoved ? " is-removed" : ""}`;
  row.dataset.seatId = seat.id;
  row.tabIndex = 0;
  row.setAttribute("role", "button");
  row.setAttribute("aria-label", `Inspect ${displayName} mind and actions`);

  row.innerHTML = `
    <div class="seat-monogram" style="color:${color}; background:${color}1f; border-color:${color}44;">
      <span>${escapeHtml(initials)}</span>
      <span class="seat-live-dot is-${meta.key}" aria-hidden="true"></span>
    </div>
    <div class="seat-main">
      <div class="seat-top-line">
        <span class="seat-name" title="${escapeHtml(displayName)} (${escapeHtml(seat.id)})">${escapeHtml(displayName)}</span>
        <span class="seat-state-pill state-${meta.key}">${escapeHtml(meta.label)}</span>
      </div>
      <div class="seat-meta-line">
        <span class="seat-model-tag" title="${escapeHtml(providerPrefix + modelLabel)}">${escapeHtml(modelLabel)}</span>
        <span class="seat-cost mono-num">${escapeHtml(costLabel)}</span>
        <div class="seat-hover-actions" aria-label="Seat actions">
          <button class="seat-action-btn" type="button" data-seat-action="mind" title="Inspect Thoughts &amp; Files">Mind</button>
          <button class="seat-action-btn" type="button" data-seat-action="dm" title="Send Private 1-on-1 DM">DM</button>
          ${
            meta.isRemoved
              ? ""
              : `<button class="seat-action-btn is-danger" type="button" data-seat-action="retire" title="Retire Seat">Retire</button>`
          }
        </div>
      </div>
    </div>
  `;

  return row;
}

export function renderSeatsRoster() {
  const listEl = document.getElementById("seats-list");
  const countEl = document.getElementById("roster-seat-count");
  if (!listEl) return;

  const seats = Array.isArray(state.seats) ? state.seats : [];
  const activeCount = seats.filter(
    (s) => String(s?.status || "ACTIVE").toUpperCase() !== "REMOVED"
  ).length;

  if (countEl) {
    countEl.textContent = `${activeCount} ${activeCount === 1 ? "seat" : "seats"}`;
  }

  listEl.innerHTML = "";

  if (!state.currentSessionId) {
    hadSeatsInRoster = false;
    listEl.innerHTML = `<div class="empty-state">No active session selected.</div>`;
    return;
  }

  if (seats.length === 0) {
    hadSeatsInRoster = false;
    listEl.innerHTML = `<div class="empty-state">No seats in this council yet.</div>`;
    return;
  }

  const ordered = [...seats].sort((a, b) => {
    const aRem = String(a?.status || "").toUpperCase() === "REMOVED" ? 1 : 0;
    const bRem = String(b?.status || "").toUpperCase() === "REMOVED" ? 1 : 0;
    return aRem - bRem;
  });

  const frag = document.createDocumentFragment();
  for (const seat of ordered) {
    frag.appendChild(buildSeatRowElement(seat));
  }
  listEl.appendChild(frag);

  // If events hydrated before seats finished loading, refresh author names/colors once
  if (!hadSeatsInRoster && seats.length > 0 && (state.events || []).length > 0) {
    hadSeatsInRoster = true;
    renderBoardFeed();
  } else {
    hadSeatsInRoster = seats.length > 0;
  }
}

export function updateSeatState(seatId, newState, cost) {
  if (!seatId) return;

  const seat = (state.seats || []).find((s) => s.id === seatId);
  if (seat) {
    if (newState) seat.state = newState;
    if (cost !== undefined && cost !== null && !Number.isNaN(Number(cost))) {
      seat.total_cost_usd = Number(cost);
    }
  }

  const listEl = document.getElementById("seats-list");
  const row = listEl
    ? Array.from(listEl.querySelectorAll(".seat-row")).find((el) => el.dataset.seatId === seatId)
    : null;

  if (!row || !seat) {
    if (seat) renderSeatsRoster();
    return;
  }

  const meta = normalizeSeatStatusMeta(seat);
  row.classList.toggle("is-active-turn", meta.isActiveTurn);
  row.classList.toggle("is-removed", meta.isRemoved);

  const pill = row.querySelector(".seat-state-pill");
  if (pill) {
    pill.className = `seat-state-pill state-${meta.key}`;
    pill.textContent = meta.label;
  }

  const dot = row.querySelector(".seat-live-dot");
  if (dot) {
    dot.className = `seat-live-dot is-${meta.key}`;
  }

  if (cost !== undefined && cost !== null && !Number.isNaN(Number(cost))) {
    const costEl = row.querySelector(".seat-cost");
    if (costEl) costEl.textContent = formatCurrency(cost, 3);
  }
}

export function renderMentionTargetOptions() {
  const select = document.getElementById("broadcast-mention-target");
  if (!select) return;

  const activeSeats = (state.seats || []).filter(
    (s) => String(s?.status || "ACTIVE").toUpperCase() !== "REMOVED"
  );
  const options = [
    { value: "ALL", label: "@all (Whole Council)" },
    ...activeSeats.map((seat) => {
      const labelName = seat.display_name || seat.id;
      return {
        value: seat.id,
        label: labelName === seat.id ? `@${seat.id}` : `@${labelName} (${seat.id})`,
      };
    }),
  ];

  const signature = JSON.stringify(options);
  if (signature === lastMentionOptionsSignature && select.options.length === options.length) {
    return;
  }
  lastMentionOptionsSignature = signature;

  const prevValue = select.value || "ALL";
  select.innerHTML = "";

  for (const item of options) {
    const opt = document.createElement("option");
    opt.value = item.value;
    opt.textContent = item.label;
    select.appendChild(opt);
  }

  const hasPrev = options.some((o) => o.value === prevValue);
  select.value = hasPrev ? prevValue : "ALL";
}

// ============================================================================
// Center Shared Board (#center-board)
// ============================================================================

function isEventHiddenByClearCutoff(ev) {
  if (!ev || clearedBeforeSeq === null) return false;
  if (clearedSessionId !== state.currentSessionId) {
    clearedSessionId = null;
    clearedBeforeSeq = null;
    clearedUnsequencedEvents = new WeakSet();
    return false;
  }
  const seq = Number(ev.seq_id || 0);
  if (seq > 0) return seq <= clearedBeforeSeq;
  return clearedUnsequencedEvents.has(ev);
}

function matchesBoardFilter(ev) {
  if (!ev) return false;
  if (isEventHiddenByClearCutoff(ev)) return false;
  const type = String(ev.event_type || ev.type || "").toUpperCase();
  if (type === "THOUGHT") return false;
  if ((type === "WHISPER" || type === "USER_DM") && !state.whisperRadar) return false;

  const filter = state.filter || "all";
  if (filter === "all") return true;
  if (filter === "BOARD_POST") {
    return type === "BOARD_POST" || type === "OBSERVER_POST";
  }
  if (filter === "WHISPER") {
    return type === "WHISPER" || type === "USER_DM";
  }
  if (filter === "TOOL_CALL") {
    return type === "TOOL_CALL" || type === "TOOL_RESULT";
  }
  if (filter === "SYSTEM_NOTE") {
    return (
      type === "SYSTEM_NOTE" ||
      type === "SEAT_JOINED" ||
      type === "SEAT_REMOVED" ||
      type === "SIGNAL_COORDINATOR" ||
      type === "COORDINATOR_PETITION" ||
      type === "GIT_COMMIT" ||
      type === "HANDOFF" ||
      type === "PASS" ||
      type === "OBSERVER_FILE_DROP"
    );
  }
  return type === filter;
}

function extractToolTargetSummary(payload) {
  if (!payload || typeof payload !== "object") return "";
  const args = payload.arguments && typeof payload.arguments === "object" ? payload.arguments : null;
  const res = payload.result && typeof payload.result === "object" ? payload.result : null;

  for (const obj of [args, res, payload]) {
    if (!obj) continue;
    const rawPath = obj.path || obj.file_path || obj.filename;
    if (rawPath) {
      return obj.scope ? `/${obj.scope}/${String(rawPath).replace(/^\/+/, "")}` : String(rawPath);
    }
    if (obj.command || obj.cmd) return String(obj.command || obj.cmd);
    if (obj.query) return String(obj.query);
    if (obj.url) return String(obj.url);
    if (obj.signal_type) return String(obj.signal_type);
    if (obj.target_seat || obj.seat_id) return `@${obj.target_seat || obj.seat_id}`;
    if (Array.isArray(obj.to_seats) && obj.to_seats.length) {
      return obj.to_seats.map((s) => `@${s}`).join(", ");
    }
    if (obj.message && typeof obj.message === "string") {
      return obj.message.slice(0, 72);
    }
  }
  return "";
}

function buildToolDisclosureNode(ev) {
  const payload = ev.payload && typeof ev.payload === "object" ? ev.payload : {};
  const type = String(ev.event_type || "").toUpperCase();
  const isResult = type === "TOOL_RESULT";
  const toolName = payload.tool_name || payload.tool || ev.tool_name || "tool";
  const seatInfo = resolveSeatInfo(ev.seat_id);
  const summaryTarget = extractToolTargetSummary(payload);

  let statusClass = "is-call";
  let statusText = "Call";
  if (isResult) {
    const resObj = payload.result;
    const isErr =
      (resObj &&
        typeof resObj === "object" &&
        (String(resObj.status || "").toLowerCase() === "error" ||
          Boolean(resObj.error) ||
          (typeof resObj.returncode === "number" && resObj.returncode !== 0))) ||
      false;
    statusClass = isErr ? "is-error" : "is-ok";
    statusText = isErr ? "Error" : "Result";
  }

  const rawBodyData = isResult ? payload.result ?? payload : payload.arguments ?? payload;
  let formattedBody = "";
  if (typeof rawBodyData === "string") {
    formattedBody = rawBodyData;
  } else {
    try {
      formattedBody = JSON.stringify(rawBodyData, null, 2);
    } catch {
      formattedBody = String(rawBodyData);
    }
  }

  const timeLabel = formatTime(ev.created_at);
  const seqLabel = ev.seq_id ? `#${ev.seq_id}` : "";

  const details = document.createElement("details");
  details.className = "tool-disclosure";
  if (ev.seq_id) details.dataset.seq = String(ev.seq_id);

  details.innerHTML = `
    <summary class="tool-disclosure-summary">
      <span class="tool-chevron" aria-hidden="true">›</span>
      <span class="tool-glyph" aria-hidden="true">⌘</span>
      <span class="tool-seat-chip">
        <span class="tool-seat-dot" style="background:${seatInfo.color};"></span>
        <span>${escapeHtml(seatInfo.name)}</span>
      </span>
      <code class="tool-name-code">${escapeHtml(toolName)}</code>
      <span class="tool-target-summary">${escapeHtml(summaryTarget)}</span>
      <span class="tool-status-pill ${statusClass}">${escapeHtml(statusText)}</span>
      <span class="event-meta-right mono-num">${escapeHtml(timeLabel)}${seqLabel ? ` · ${seqLabel}` : ""}</span>
    </summary>
    <div class="tool-disclosure-body">
      <pre><code>${escapeHtml(stripAnsi(formattedBody || "{}"))}</code></pre>
    </div>
  `;

  return details;
}

function buildArtifactPillsHtml(paths) {
  if (!Array.isArray(paths) || paths.length === 0) return "";
  const items = paths
    .filter(Boolean)
    .map((p) => {
      const clean = String(p);
      const rel = clean.replace(/^\/?shared\//, "");
      return `<a href="#" class="md-shared-link" data-shared-path="${escapeHtml(rel)}">${escapeHtml(clean)}</a>`;
    })
    .join("");
  return items ? `<div class="event-artifacts-row">${items}</div>` : "";
}

function buildBoardEventNode(ev) {
  const type = String(ev.event_type || ev.type || "SYSTEM_NOTE").toUpperCase();
  if (type === "TOOL_CALL" || type === "TOOL_RESULT") {
    return buildToolDisclosureNode(ev);
  }

  const payload = ev.payload && typeof ev.payload === "object" ? ev.payload : {};
  const targets = Array.isArray(ev.target_seats) ? ev.target_seats.filter(Boolean) : [];
  const timeLabel = formatTime(ev.created_at);
  const seqLabel = ev.seq_id ? `#${ev.seq_id}` : "";
  const waveLabel = ev.wave_id ? `W${ev.wave_id}` : "";
  const metaRight = [waveLabel, timeLabel, seqLabel].filter(Boolean).join(" · ");

  const article = document.createElement("article");
  if (ev.seq_id) article.dataset.seq = String(ev.seq_id);

  // Compact system / room / git events
  if (
    type === "SYSTEM_NOTE" ||
    type === "SEAT_JOINED" ||
    type === "SEAT_REMOVED" ||
    type === "GIT_COMMIT" ||
    type === "OBSERVER_FILE_DROP" ||
    type === "PASS" ||
    type === "HANDOFF"
  ) {
    let badgeText = "System";
    let badgeClass = "badge-dim";
    let text = payload.message || payload.content || payload.summary || "";

    if (type === "SEAT_JOINED") {
      badgeText = "Joined";
      badgeClass = "badge-green";
      if (!text) {
        text = `Seat **${payload.display_name || payload.seat_id || ev.seat_id}** joined the council.`;
      }
      if (payload.role_brief) {
        text += `\n\n*Role:* ${payload.role_brief}`;
      }
    } else if (type === "SEAT_REMOVED") {
      badgeText = "Retired";
      badgeClass = "badge-red";
      if (!text) {
        text = `Seat **${payload.seat_id || ev.seat_id}** was retired.${payload.reason ? ` (${payload.reason})` : ""}`;
      }
    } else if (type === "GIT_COMMIT") {
      badgeText = ev.git_commit_sha ? `Commit ${String(ev.git_commit_sha).slice(0, 7)}` : "Commit";
      badgeClass = "badge-blue";
      if (!text) text = "Committed changes to `/shared/`.";
    } else if (type === "OBSERVER_FILE_DROP") {
      badgeText = "File Drop";
      badgeClass = "badge-blue";
      const relFile = String(payload.filename || "").replace(/^\/+/, "");
      const sizeStr =
        typeof payload.size_bytes === "number" ? ` · ${formatBytes(payload.size_bytes)}` : "";
      const gitNote =
        payload.git_committed === false ? " · stored on disk (>5 MB)" : "";
      if (relFile) {
        article.className = "board-event-row is-system";
        article.innerHTML = `
          <div class="event-system-inline">
            <div class="event-system-content">
              <span class="badge ${badgeClass}">${escapeHtml(badgeText)}</span>
              <div class="event-body">
                Uploaded <button type="button" class="file-drop-link" data-open-shared-file="${escapeHtml(relFile)}">/shared/${escapeHtml(relFile)}</button><span class="dim">${escapeHtml(sizeStr + gitNote)}</span>
              </div>
            </div>
            <span class="event-meta-right mono-num">${escapeHtml(metaRight)}</span>
          </div>
        `;
        return article;
      }
      if (!text) text = `Data file dropped: \`${relFile}\``;
    } else if (type === "PASS") {
      badgeText = "Pass";
      const sInfo = resolveSeatInfo(ev.seat_id);
      if (!text) text = `**${sInfo.name}** passed their turn.`;
    } else if (type === "HANDOFF") {
      badgeText = "Handoff";
      badgeClass = "badge-green";
      if (!text) text = "Executive handoff package generated.";
    }

    article.className = "board-event-row is-system";
    article.innerHTML = `
      <div class="event-system-inline">
        <div class="event-system-content">
          <span class="badge ${badgeClass}">${escapeHtml(badgeText)}</span>
          <div class="event-body">${renderMarkdown(text || type)}</div>
        </div>
        <span class="event-meta-right mono-num">${escapeHtml(metaRight)}</span>
      </div>
    `;
    return article;
  }

  // Signal Coordinator / Coordinator Petition
  if (type === "SIGNAL_COORDINATOR" || type === "COORDINATOR_PETITION") {
    const seatInfo = resolveSeatInfo(ev.seat_id);
    const isPetition = type === "COORDINATOR_PETITION";
    const signalType = payload.signal_type || (isPetition ? "PETITION" : "SIGNAL");
    const msg = payload.summary || payload.message || payload.content || "";
    const countBadge =
      payload.agreed_count !== undefined && payload.total_active !== undefined
        ? `<span class="badge badge-amber mono-num">${payload.agreed_count}/${payload.total_active} Agreed</span>`
        : "";

    article.className = `board-event-row ${isPetition ? "is-petition" : "is-signal"}`;
    article.innerHTML = `
      <div class="event-header">
        <div class="event-author-group">
          <span class="event-avatar" style="color:${seatInfo.color}; background:${seatInfo.color}20; border-color:${seatInfo.color}44;">${escapeHtml(seatInfo.initials)}</span>
          <span class="event-author-name">${escapeHtml(seatInfo.name)}</span>
          <span class="event-ribbon ${isPetition ? "ribbon-petition" : "ribbon-signal"}">
            ${isPetition ? "Petition to Coordinator" : `Signal · ${escapeHtml(signalType)}`}
          </span>
          ${countBadge}
        </div>
        <span class="event-meta-right mono-num">${escapeHtml(metaRight)}</span>
      </div>
      <div class="event-body">
        ${renderMarkdown(msg || signalType)}
        ${buildArtifactPillsHtml(payload.artifact_paths)}
      </div>
    `;
    return article;
  }

  // Conversational rows: BOARD_POST, OBSERVER_POST, WHISPER, USER_DM
  const isObserver = type === "OBSERVER_POST";
  const isWhisper = type === "WHISPER";
  const isDm = type === "USER_DM";

  const authorInfo =
    isObserver || isDm
      ? resolveSeatInfo("Observer")
      : resolveSeatInfo(ev.seat_id);

  let rowToneClass = "";
  let ribbonHtml = "";
  if (isObserver) {
    rowToneClass = " is-observer";
    ribbonHtml = `<span class="event-ribbon ribbon-observer">Observer</span>`;
  } else if (isWhisper) {
    rowToneClass = " is-whisper";
    ribbonHtml = `<span class="event-ribbon ribbon-whisper">🔒 Whisper</span>`;
  } else if (isDm) {
    rowToneClass = " is-dm";
    ribbonHtml = `<span class="event-ribbon ribbon-dm">🔒 Private DM</span>`;
  }

  const targetPills = targets
    .map((tid) => {
      const raw = String(tid || "").trim();
      const clean = raw.replace(/^@+/, "");
      const low = clean.toLowerCase();
      if (low === "observer" || low === "user" || low === "human") {
        return `<span class="mention-pill mention-observer">@Observer</span>`;
      }
      if (low === "coordinator") {
        return `<span class="mention-pill mention-coordinator">@Coordinator</span>`;
      }
      if (low === "all") {
        return `<span class="mention-pill">@all</span>`;
      }
      const tInfo = resolveSeatInfo(clean);
      return `<span class="mention-pill">@${escapeHtml(tInfo.name)}</span>`;
    })
    .join(" ");
  const targetsHtml = targetPills
    ? `<span class="event-targets"><span>→</span>${targetPills}</span>`
    : "";

  const messageText =
    payload.message || payload.content || payload.summary || ev.message || "";

  article.className = `board-event-row${rowToneClass}`;
  article.innerHTML = `
    <div class="event-header">
      <div class="event-author-group">
        <span class="event-avatar" style="color:${authorInfo.color}; background:${authorInfo.color}20; border-color:${authorInfo.color}44;">${escapeHtml(authorInfo.initials)}</span>
        <span class="event-author-name">${escapeHtml(authorInfo.name)}</span>
        ${ribbonHtml}
        ${targetsHtml}
      </div>
      <span class="event-meta-right mono-num">${escapeHtml(metaRight)}</span>
    </div>
    <div class="event-body">
      ${renderMarkdown(messageText)}
    </div>
  `;
  return article;
}

export function renderBoardFeed() {
  const feedEl = document.getElementById("board-feed");
  if (!feedEl) return;

  feedEl.innerHTML = "";

  if (!state.currentSessionId) {
    feedEl.innerHTML = `<div class="empty-state">Select a council to inspect shared board events.</div>`;
    return;
  }

  const visibleEvents = (state.events || []).filter(matchesBoardFilter);
  if (visibleEvents.length === 0) {
    const emptyMsg =
      state.filter === "WHISPER" && !state.whisperRadar
        ? "Whisper Radar is off. Enable Whisper Radar above to inspect private whispers."
        : "No matching board events yet.";
    feedEl.innerHTML = `<div class="empty-state">${escapeHtml(emptyMsg)}</div>`;
    return;
  }

  const threadCol = document.createElement("div");
  threadCol.className = "board-thread-column";

  const frag = document.createDocumentFragment();
  for (const ev of visibleEvents) {
    frag.appendChild(buildBoardEventNode(ev));
  }
  threadCol.appendChild(frag);
  feedEl.appendChild(threadCol);

  scrollBoardToBottom();
}

export function appendEvent(ev) {
  if (!ev || typeof ev !== "object") return;

  const seq = Number(ev.seq_id || 0);
  if (seq > 0 && (state.events || []).some((e) => Number(e.seq_id) === seq)) {
    return;
  }

  if (!Array.isArray(state.events)) state.events = [];
  state.events.push(ev);

  if (!matchesBoardFilter(ev)) return;

  const feedEl = document.getElementById("board-feed");
  if (!feedEl) return;

  let threadCol = feedEl.querySelector(".board-thread-column");
  if (!threadCol) {
    feedEl.innerHTML = "";
    threadCol = document.createElement("div");
    threadCol.className = "board-thread-column";
    feedEl.appendChild(threadCol);
  }

  threadCol.appendChild(buildBoardEventNode(ev));
  scrollBoardToBottom();
}

// ============================================================================
// Closing Ticket & Awaiting Review Banner (#closing-banner)
// ============================================================================

export function updateClosingBanner() {
  const banner = document.getElementById("closing-banner");
  if (!banner) return;

  const session = state.currentSession;
  if (!session) {
    banner.hidden = true;
    banner.classList.remove("is-closing", "is-review");
    return;
  }

  const status = String(session.status || "").toUpperCase();
  if (status !== "CLOSING_WINDOW" && status !== "AWAITING_REVIEW" && status !== "QUIET_PARKED") {
    banner.hidden = true;
    banner.classList.remove("is-closing", "is-review");
    return;
  }

  const iconEl = document.getElementById("closing-banner-icon");
  const titleEl = document.getElementById("closing-banner-title");
  const counterEl = document.getElementById("closing-banner-counter");
  const descEl = document.getElementById("closing-banner-desc");
  const btnView = document.getElementById("btn-banner-view-handoff");
  const btnAccept = document.getElementById("btn-banner-accept");
  const btnReopen = document.getElementById("btn-banner-reopen");

  const activeSeatCount = (state.seats || []).filter(
    (s) => String(s?.status || "ACTIVE").toUpperCase() !== "REMOVED"
  ).length;

  const totalActive =
    session.total_active !== undefined && session.total_active !== null
      ? Number(session.total_active)
      : activeSeatCount;

  const initiatorId = session.closing_initiator_seat_id;
  const initiatorName = initiatorId ? resolveSeatInfo(initiatorId).name : null;

  const isQuiet = status === "QUIET_PARKED";
  const isReview = status === "AWAITING_REVIEW";
  banner.hidden = false;
  banner.classList.toggle("is-review", isReview || isQuiet);
  banner.classList.toggle("is-closing", !isReview && !isQuiet);

  if (isQuiet) {
    const modeLabel = session.lifecycle_mode
      ? String(session.lifecycle_mode).toUpperCase()
      : "UNSPECIFIED MODE";
    if (iconEl) iconEl.textContent = "💤";
    if (titleEl) titleEl.textContent = "Idle & Synced · $0";
    if (counterEl) {
      counterEl.textContent = modeLabel;
      counterEl.hidden = false;
    }
    if (descEl) {
      descEl.textContent = session.lifecycle_mode
        ? `All ${totalActive} seat(s) finished cleanly and are resting at 0 tokens. Wake next cycle, synthesize a handoff card, or archive.`
        : "Legacy session with no lifecycle_mode set. Wake next cycle, generate a handoff card, or assign a mode via Coordinator.";
    }
    if (btnView) {
      btnView.textContent = "Synthesize Handoff";
      btnView.hidden = false;
    }
    if (btnAccept) {
      btnAccept.textContent = "Archive";
      btnAccept.hidden = false;
    }
    if (btnReopen) {
      btnReopen.textContent = "Wake Next Cycle…";
      btnReopen.hidden = false;
    }
  } else if (isReview) {
    const agreed =
      session.agreed_count !== undefined && session.agreed_count !== null
        ? Number(session.agreed_count)
        : totalActive;

    if (iconEl) iconEl.textContent = "✓";
    if (titleEl) titleEl.textContent = "Awaiting Observer Review";
    if (counterEl) {
      if (totalActive > 0) {
        counterEl.textContent = `${agreed}/${totalActive} Agreed`;
        counterEl.hidden = false;
      } else {
        counterEl.hidden = true;
      }
    }
    if (descEl) {
      descEl.textContent = initiatorName
        ? `Review ready (initiated by ${initiatorName}). Review handoff to accept or reopen.`
        : "Synthesis / handoff card is ready. Review to accept or reopen.";
    }
    if (btnView) {
      btnView.textContent = "Review Handoff";
      btnView.hidden = false;
    }
    if (btnAccept) {
      btnAccept.textContent = "Accept & Archive";
      btnAccept.hidden = false;
    }
    if (btnReopen) {
      btnReopen.textContent = "Reopen…";
      btnReopen.hidden = false;
    }
  } else {
    const agreed =
      session.agreed_count !== undefined && session.agreed_count !== null
        ? Number(session.agreed_count)
        : initiatorId
          ? 1
          : 0;

    if (iconEl) iconEl.textContent = "⏳";
    if (titleEl) titleEl.textContent = "Legacy Review Check";
    if (counterEl) {
      if (totalActive > 0) {
        counterEl.textContent = `${agreed}/${totalActive} Agreed`;
        counterEl.hidden = false;
      } else {
        counterEl.hidden = true;
      }
    }
    if (descEl) {
      descEl.textContent = initiatorName
        ? `${initiatorName} triggered a legacy review check. Review handoff status to proceed.`
        : "Legacy pre-v2.4 review check active. Open handoff to proceed.";
    }
    if (btnView) btnView.hidden = false;
    if (btnAccept) btnAccept.hidden = true;
    if (btnReopen) btnReopen.hidden = true;
  }
}

// ============================================================================
// Right Stage & Shared Files (#right-stage)
// ============================================================================

export function updateStageIframe() {
  const iframe = document.getElementById("stage-iframe");
  if (!iframe) return;

  const sid = state.currentSessionId;
  if (!sid) {
    currentStageSessionId = null;
    if (iframe.getAttribute("src") !== "about:blank") {
      iframe.src = "about:blank";
    }
    return;
  }

  const targetUrl = `/stage/${encodeURIComponent(sid)}/`;
  if (currentStageSessionId !== sid || iframe.getAttribute("src") === "about:blank") {
    currentStageSessionId = sid;
    iframe.src = targetUrl;
  }
}

export function reloadStageIframe() {
  const iframe = document.getElementById("stage-iframe");
  if (!iframe) return;

  const sid = state.currentSessionId;
  if (!sid) {
    currentStageSessionId = null;
    iframe.src = "about:blank";
    return;
  }

  const targetUrl = `/stage/${encodeURIComponent(sid)}/`;
  currentStageSessionId = sid;
  // Sandboxed iframe omits allow-same-origin, so reload via cache-busted src
  iframe.src = `${targetUrl}?_r=${Date.now()}`;
}

export function renderSharedTree(tree) {
  const listEl = document.getElementById("shared-tree-list");
  if (!listEl) return;

  if (lastPreviewSessionId !== state.currentSessionId) {
    lastPreviewSessionId = state.currentSessionId;
    selectedSharedFilePath = null;
    currentPreviewContent = "";
    renderPendingAttachments();
    const pathEl = document.getElementById("preview-filepath");
    const previewEl = document.getElementById("preview-content");
    if (pathEl) pathEl.textContent = "No file selected";
    if (previewEl) {
      previewEl.innerHTML = `<code>Select a file from /shared/ to inspect its contents.</code>`;
    }
  }

  listEl.innerHTML = "";

  if (!state.currentSessionId) {
    listEl.innerHTML = `<li class="file-item dim">Select a council to browse /shared/.</li>`;
    return;
  }

  const items = Array.isArray(tree) ? tree : [];
  if (items.length === 0) {
    listEl.innerHTML = `<li class="file-item dim">No files in /shared/ yet.</li>`;
    return;
  }

  // Group files by parent directory for clean Finder-style scanning
  const groups = new Map();
  for (const item of items) {
    const fullPath = String(item.path || "");
    if (!fullPath) continue;
    const slashIdx = fullPath.lastIndexOf("/");
    const dir = slashIdx === -1 ? "/" : `/${fullPath.slice(0, slashIdx)}/`;
    const fileName = slashIdx === -1 ? fullPath : fullPath.slice(slashIdx + 1);
    if (!groups.has(dir)) groups.set(dir, []);
    groups.get(dir).push({ ...item, fileName, fullPath });
  }

  const frag = document.createDocumentFragment();
  for (const [dir, files] of groups.entries()) {
    if (dir !== "/") {
      const dirLi = document.createElement("li");
      dirLi.className = "file-dir-label";
      dirLi.textContent = dir;
      frag.appendChild(dirLi);
    }

    for (const file of files) {
      const li = document.createElement("li");
      li.className = "file-item-row";
      const btn = document.createElement("button");
      const isActive = selectedSharedFilePath === file.fullPath;
      btn.type = "button";
      btn.className = `file-item${isActive ? " active" : ""}`;
      btn.dataset.sharedFile = file.fullPath;
      btn.title = `/shared/${file.fullPath}`;
      btn.innerHTML = `
        <span class="file-item-name">${escapeHtml(file.fileName)}</span>
        <span class="file-item-size mono-num">${escapeHtml(formatBytes(file.size_bytes))}</span>
      `;
      li.appendChild(btn);
      frag.appendChild(li);
    }
  }

  listEl.appendChild(frag);
}

export async function openSharedFileInDeck(filePath) {
  if (!filePath || !state.currentSessionId) return;
  const cleanPath = String(filePath).replace(/^\/?shared\//, "").replace(/^\/+/, "");

  switchStageTab("files");
  selectedSharedFilePath = cleanPath;

  const listEl = document.getElementById("shared-tree-list");
  if (listEl) {
    listEl.querySelectorAll(".file-item[data-shared-file]").forEach((el) => {
      el.classList.toggle("active", el.dataset.sharedFile === cleanPath);
    });
  }

  const pathEl = document.getElementById("preview-filepath");
  const previewEl = document.getElementById("preview-content");
  if (pathEl) pathEl.textContent = `/shared/${cleanPath}`;
  if (previewEl) {
    previewEl.innerHTML = `<code>Loading ${escapeHtml(cleanPath)}…</code>`;
  }

  const sid = state.currentSessionId;
  try {
    const preview = await api.getSharedFilePreview(sid, cleanPath);
    if (selectedSharedFilePath !== cleanPath || state.currentSessionId !== sid) return;

    if (preview.isBinary) {
      const notice =
        `[Binary file preview suppressed — ${preview.contentType}, ${Number(preview.sizeBytes || 0).toLocaleString()} bytes]\n\n` +
        (preview.hexPreview || "");
      currentPreviewContent = notice;
      if (previewEl) {
        const codeEl = document.createElement("code");
        codeEl.textContent = notice;
        previewEl.innerHTML = "";
        previewEl.appendChild(codeEl);
      }
    } else {
      const cleanText = stripAnsi(preview.text);
      currentPreviewContent = cleanText;
      if (previewEl) {
        const codeEl = document.createElement("code");
        codeEl.textContent = cleanText;
        previewEl.innerHTML = "";
        previewEl.appendChild(codeEl);
      }
    }
  } catch (err) {
    if (selectedSharedFilePath !== cleanPath || state.currentSessionId !== sid) return;
    currentPreviewContent = "";
    if (previewEl) {
      const codeEl = document.createElement("code");
      codeEl.textContent = `Unable to load /shared/${cleanPath}: ${err.message}`;
      previewEl.innerHTML = "";
      previewEl.appendChild(codeEl);
    }
    showToast(`Failed to open file: ${err.message}`, "error");
  }
}

// ============================================================================
// Composer & Clipboard Handlers
// ============================================================================

// ============================================================================
// Pending File Uploads (Board Composer & Quiet Shared Files Upload)
// ============================================================================

function syncPendingUploadsSession() {
  if (pendingUploadsSessionId !== state.currentSessionId) {
    pendingUploads = [];
    pendingUploadsSessionId = state.currentSessionId;
  }
}

function renderPendingAttachments() {
  syncPendingUploadsSession();
  const tray = document.getElementById("broadcast-attachments");
  if (!tray) return;
  if (pendingUploads.length === 0) {
    tray.innerHTML = "";
    tray.hidden = true;
    return;
  }
  tray.hidden = false;
  tray.innerHTML = pendingUploads
    .map(
      (file, idx) => `
      <span class="attachment-chip" title="${escapeHtml(file.name)} (${escapeHtml(formatBytes(file.size))})">
        <span class="attachment-chip-name">${escapeHtml(file.name)}</span>
        <span class="attachment-chip-size">${escapeHtml(formatBytes(file.size))}</span>
        <button type="button" class="attachment-chip-remove" data-remove-upload="${idx}" aria-label="Remove ${escapeHtml(file.name)}">×</button>
      </span>
    `
    )
    .join("");
}

function queueFilesForUpload(fileList) {
  syncPendingUploadsSession();
  const files = Array.from(fileList || []);
  if (!files.length) return;
  if (!state.currentSessionId) {
    showToast("Select a council before attaching files.", "warning");
    return;
  }

  let batchBytes = pendingUploads.reduce((sum, f) => sum + Number(f.size || 0), 0);
  let added = 0;
  for (const file of files) {
    if (file.size > MAX_UPLOAD_FILE_BYTES) {
      showToast(`${file.name} exceeds the 25 MB per-file limit.`, "error");
      continue;
    }
    if (batchBytes + file.size > MAX_UPLOAD_BATCH_BYTES) {
      showToast(`Batch limit (50 MB) reached; skipped ${file.name}.`, "warning");
      continue;
    }
    pendingUploads.push(file);
    batchBytes += file.size;
    added += 1;
  }
  if (added > 0) {
    renderPendingAttachments();
  }
}

async function handleQuietSharedUpload(fileList) {
  if (isUploadingSharedFiles) return;
  const files = Array.from(fileList || []);
  if (!files.length) return;
  const sid = state.currentSessionId;
  if (!sid) {
    showToast("Select a council before uploading files.", "warning");
    return;
  }

  const btn = document.getElementById("btn-upload-shared-file");
  isUploadingSharedFiles = true;
  if (btn) btn.disabled = true;
  let uploadedCount = 0;
  let totalBytes = 0;
  try {
    for (const file of files) {
      if (file.size > MAX_UPLOAD_FILE_BYTES) {
        showToast(`${file.name} exceeds the 25 MB per-file limit.`, "error");
        continue;
      }
      if (totalBytes + file.size > MAX_UPLOAD_BATCH_BYTES) {
        showToast(`Batch limit (50 MB) reached; skipped ${file.name}.`, "warning");
        continue;
      }
      await api.uploadSessionFile(sid, file);
      uploadedCount += 1;
      totalBytes += file.size;
    }
    if (uploadedCount > 0) {
      showToast(
        `Uploaded ${uploadedCount} file${uploadedCount === 1 ? "" : "s"} to /shared/uploads/.`,
        "success"
      );
      await actions.loadSharedTree?.();
    }
  } catch (err) {
    showToast(`Upload failed: ${err.message}`, "error");
  } finally {
    isUploadingSharedFiles = false;
    if (btn) btn.disabled = false;
  }
}

async function submitBroadcast() {
  if (isSendingBroadcast) return;
  syncPendingUploadsSession();
  const input = document.getElementById("broadcast-input");
  const targetSelect = document.getElementById("broadcast-mention-target");
  const sendBtn = document.getElementById("btn-send-broadcast");

  if (!state.currentSessionId) {
    showToast("Select a council before sending a message.", "warning");
    return;
  }

  const rawContent = (input?.value || "").trim();
  const filesToUpload = [...pendingUploads];
  if (!rawContent && filesToUpload.length === 0) {
    showToast("Enter a message or attach a file to send.", "warning");
    input?.focus();
    return;
  }

  const selectedTarget = targetSelect?.value || "ALL";
  const mentions = selectedTarget && selectedTarget !== "ALL" ? [selectedTarget] : [];

  isSendingBroadcast = true;
  const origSendLabel = sendBtn?.textContent || "Send";
  if (sendBtn) sendBtn.disabled = true;

  const sid = state.currentSessionId;
  const uploadedPaths = [];
  const failedFiles = [];

  try {
    for (let i = 0; i < filesToUpload.length; i++) {
      const file = filesToUpload[i];
      if (sendBtn) {
        sendBtn.textContent =
          filesToUpload.length > 1 ? `Uploading ${i + 1}/${filesToUpload.length}…` : "Uploading…";
      }
      try {
        const res = await api.uploadSessionFile(sid, file);
        const sPath = res?.sandbox_path || `/workspace/shared/${res?.filename || file.name}`;
        uploadedPaths.push(sPath);
      } catch (err) {
        failedFiles.push(file);
        showToast(`Failed to upload ${file.name}: ${err.message}`, "error");
      }
    }

    pendingUploads = failedFiles;
    renderPendingAttachments();

    if (uploadedPaths.length > 0) {
      await actions.loadSharedTree?.();
    }

    if (!rawContent && uploadedPaths.length === 0) {
      return;
    }

    if (sendBtn) sendBtn.textContent = origSendLabel;
    let finalContent = rawContent;
    if (uploadedPaths.length > 0) {
      const suffix = `[Attached files: ${uploadedPaths.join(", ")}]`;
      finalContent = finalContent
        ? `${finalContent}\n\n${suffix}`
        : `Uploaded ${uploadedPaths.length} file${uploadedPaths.length === 1 ? "" : "s"} for the council.\n\n${suffix}`;
    }

    await api.broadcastMessage(sid, { content: finalContent, mentions });
    if (input) {
      input.value = "";
      input.style.height = "";
      input.focus();
    }
    if (!state.ws || state.ws.readyState !== WebSocket.OPEN) {
      await actions.loadEvents?.();
    }
  } catch (err) {
    showToast(`Broadcast failed: ${err.message}`, "error");
  } finally {
    isSendingBroadcast = false;
    if (sendBtn) {
      sendBtn.disabled = false;
      sendBtn.textContent = origSendLabel;
    }
  }
}

async function copyPreviewFileToClipboard() {
  if (!selectedSharedFilePath) {
    showToast("Select a file from /shared/ first.", "warning");
    return;
  }

  try {
    if (navigator.clipboard && window.isSecureContext) {
      await navigator.clipboard.writeText(currentPreviewContent);
    } else {
      const ta = document.createElement("textarea");
      ta.value = currentPreviewContent;
      ta.style.position = "fixed";
      ta.style.opacity = "0";
      document.body.appendChild(ta);
      ta.select();
      document.execCommand("copy");
      ta.remove();
    }
    showToast("Copied to clipboard", "success");
  } catch (err) {
    showToast(`Copy failed: ${err.message}`, "error");
  }
}

// ============================================================================
// Initialization
// ============================================================================

export function initDeck() {
  if (deckInitialized) return;
  deckInitialized = true;

  // Roster actions
  document.getElementById("btn-hot-add-seat-trigger")?.addEventListener("click", () => {
    if (!state.currentSessionId) {
      showToast("Select a council before adding a seat.", "warning");
      return;
    }
    actions.openModal?.("hot-add-seat-modal");
  });

  document.getElementById("btn-refresh-roster")?.addEventListener("click", async (e) => {
    const btn = e.currentTarget;
    btn.classList.add("is-spinning");
    try {
      await actions.loadSeats?.();
    } finally {
      setTimeout(() => btn.classList.remove("is-spinning"), 450);
    }
  });

  const seatsList = document.getElementById("seats-list");
  seatsList?.addEventListener("click", (e) => {
    const actionBtn = e.target.closest("[data-seat-action]");
    const seatRow = e.target.closest(".seat-row[data-seat-id]");
    if (!seatRow) return;
    const seatId = seatRow.dataset.seatId;

    if (actionBtn) {
      e.stopPropagation();
      const action = actionBtn.dataset.seatAction;
      if (action === "mind") actions.openMindDrawer?.(seatId, "thoughts");
      else if (action === "dm") actions.openMindDrawer?.(seatId, "dm");
      else if (action === "retire") actions.hotRemoveSeat?.(seatId);
      return;
    }

    actions.openMindDrawer?.(seatId, "thoughts");
  });

  seatsList?.addEventListener("keydown", (e) => {
    if (e.key !== "Enter" && e.key !== " ") return;
    if (e.target.closest("button")) return;
    const seatRow = e.target.closest(".seat-row[data-seat-id]");
    if (seatRow) {
      e.preventDefault();
      actions.openMindDrawer?.(seatRow.dataset.seatId, "thoughts");
    }
  });

  // Board filter chips
  document.querySelectorAll("#center-board .filter-chip[data-filter]").forEach((chip) => {
    chip.classList.toggle("active", chip.dataset.filter === state.filter);
    chip.addEventListener("click", () => {
      const nextFilter = chip.dataset.filter || "all";
      state.filter = nextFilter;
      document.querySelectorAll("#center-board .filter-chip[data-filter]").forEach((c) => {
        c.classList.toggle("active", c.dataset.filter === nextFilter);
      });
      renderBoardFeed();
    });
  });

  // Whisper Radar toggle
  const whisperToggle = document.getElementById("toggle-whisper-radar");
  if (whisperToggle) {
    whisperToggle.checked = Boolean(state.whisperRadar);
    whisperToggle.addEventListener("change", () => {
      state.whisperRadar = whisperToggle.checked;
      renderBoardFeed();
    });
  }

  // Autoscroll toggle
  const autoscrollChk = document.getElementById("chk-autoscroll");
  if (autoscrollChk) {
    autoscrollChk.checked = Boolean(state.autoscroll);
    autoscrollChk.addEventListener("change", () => {
      state.autoscroll = autoscrollChk.checked;
      if (state.autoscroll) scrollBoardToBottom();
    });
  }

  // Clear visible feed using a local display cutoff (preserves state.events for Graph/Replay/WS)
  document.getElementById("btn-clear-feed")?.addEventListener("click", () => {
    const events = Array.isArray(state.events) ? state.events : [];
    let maxSeq = 0;
    const unsequenced = new WeakSet();
    for (const ev of events) {
      const seq = Number(ev?.seq_id || 0);
      if (seq > maxSeq) maxSeq = seq;
      if (ev && seq <= 0) unsequenced.add(ev);
    }
    clearedSessionId = state.currentSessionId;
    clearedBeforeSeq = maxSeq;
    clearedUnsequencedEvents = unsequenced;
    renderBoardFeed();
  });

  // Closing, Quiet-Parked & Review banner actions
  document.getElementById("btn-banner-view-handoff")?.addEventListener("click", async (e) => {
    const btn = e.currentTarget;
    const sid = state.currentSessionId;
    const status = String(state.currentSession?.status || "").toUpperCase();
    actions.openCoordinatorDrawer?.();
    if (sid && status === "QUIET_PARKED") {
      const prevLabel = btn.textContent;
      btn.disabled = true;
      btn.textContent = "Synthesizing…";
      try {
        const res = await api.generateHandoff(sid, false);
        if (res?.handoff) {
          actions.renderHandoffCard?.(res.handoff, { scroll: true });
        }
      } catch (err) {
        showToast(`Could not generate handoff: ${err.message}`, "error");
      } finally {
        btn.disabled = false;
        btn.textContent = prevLabel || "Synthesize Handoff";
      }
    }
  });
  document.getElementById("btn-banner-accept")?.addEventListener("click", () => {
    actions.resolveHandoff?.("accept");
  });
  document.getElementById("btn-banner-reopen")?.addEventListener("click", () => {
    actions.openModal?.("reopen-council-modal");
  });

  // Observer broadcast composer
  const broadcastInput = document.getElementById("broadcast-input");
  broadcastInput?.addEventListener("keydown", (e) => {
    if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) {
      e.preventDefault();
      submitBroadcast();
    }
  });
  broadcastInput?.addEventListener("input", () => {
    broadcastInput.style.height = "auto";
    broadcastInput.style.height = `${Math.min(broadcastInput.scrollHeight, 140)}px`;
  });
  document.getElementById("btn-send-broadcast")?.addEventListener("click", submitBroadcast);

  // Composer file attachments (paperclip + drag & drop)
  const attachBtn = document.getElementById("btn-attach-file");
  const broadcastFileInput = document.getElementById("broadcast-file-input");
  attachBtn?.addEventListener("click", () => {
    if (!state.currentSessionId) {
      showToast("Select a council before attaching files.", "warning");
      return;
    }
    broadcastFileInput?.click();
  });
  broadcastFileInput?.addEventListener("change", () => {
    queueFilesForUpload(broadcastFileInput.files);
    broadcastFileInput.value = "";
  });
  document.getElementById("broadcast-attachments")?.addEventListener("click", (e) => {
    const rmBtn = e.target.closest("[data-remove-upload]");
    if (!rmBtn) return;
    const idx = Number(rmBtn.dataset.removeUpload);
    if (Number.isInteger(idx) && idx >= 0 && idx < pendingUploads.length) {
      pendingUploads.splice(idx, 1);
      renderPendingAttachments();
    }
  });

  // Clickable OBSERVER_FILE_DROP links on board feed
  document.getElementById("board-feed")?.addEventListener("click", (e) => {
    const linkBtn = e.target.closest("[data-open-shared-file]");
    if (!linkBtn) return;
    const rel = linkBtn.dataset.openSharedFile;
    if (rel) openSharedFileInDeck(rel);
  });

  // Drag & drop onto center board or broadcast composer
  const centerBoard = document.getElementById("center-board");
  const broadcastBar = document.getElementById("observer-broadcast-bar");
  let dragDepth = 0;
  const hasFilesTransfer = (ev) =>
    Array.from(ev.dataTransfer?.types || []).includes("Files");
  const setDragState = (active) => {
    centerBoard?.classList.toggle("is-dragover", active);
    broadcastBar?.classList.toggle("is-dragover", active);
  };
  centerBoard?.addEventListener("dragenter", (e) => {
    if (!hasFilesTransfer(e)) return;
    e.preventDefault();
    dragDepth += 1;
    setDragState(true);
  });
  centerBoard?.addEventListener("dragover", (e) => {
    if (!hasFilesTransfer(e)) return;
    e.preventDefault();
    if (e.dataTransfer) e.dataTransfer.dropEffect = "copy";
  });
  centerBoard?.addEventListener("dragleave", (e) => {
    if (!hasFilesTransfer(e)) return;
    dragDepth = Math.max(0, dragDepth - 1);
    if (dragDepth === 0) setDragState(false);
  });
  centerBoard?.addEventListener("drop", (e) => {
    if (!hasFilesTransfer(e)) return;
    e.preventDefault();
    dragDepth = 0;
    setDragState(false);
    queueFilesForUpload(e.dataTransfer?.files);
  });

  // Quiet upload inside Shared Files explorer (does not post or wake seats)
  const sharedUploadBtn = document.getElementById("btn-upload-shared-file");
  const sharedFileInput = document.getElementById("shared-file-input");
  sharedUploadBtn?.addEventListener("click", () => {
    if (!state.currentSessionId) {
      showToast("Select a council before uploading files.", "warning");
      return;
    }
    sharedFileInput?.click();
  });
  sharedFileInput?.addEventListener("change", async () => {
    await handleQuietSharedUpload(sharedFileInput.files);
    sharedFileInput.value = "";
  });

  // Right stage tabs & actions
  document.querySelectorAll("#right-stage .stage-tab[data-tab]").forEach((tabBtn) => {
    tabBtn.addEventListener("click", () => {
      switchStageTab(tabBtn.dataset.tab);
    });
  });

  document.getElementById("btn-stage-reload")?.addEventListener("click", () => {
    if (state.activeStageTab === "files") {
      actions.loadSharedTree?.();
      if (selectedSharedFilePath) {
        openSharedFileInDeck(selectedSharedFilePath);
      }
    } else {
      reloadStageIframe();
    }
  });

  document.getElementById("btn-stage-popout")?.addEventListener("click", () => {
    if (!state.currentSessionId) {
      showToast("Select a council first.", "warning");
      return;
    }
    window.open(`/stage/${encodeURIComponent(state.currentSessionId)}/`, "_blank", "noopener");
  });

  // Shared Files Explorer
  document.getElementById("btn-refresh-tree")?.addEventListener("click", () => {
    actions.loadSharedTree?.();
  });

  document.getElementById("shared-tree-list")?.addEventListener("click", (e) => {
    const item = e.target.closest(".file-item[data-shared-file]");
    if (!item) return;
    openSharedFileInDeck(item.dataset.sharedFile);
  });

  document.getElementById("btn-copy-file")?.addEventListener("click", copyPreviewFileToClipboard);

  renderSeatsRoster();
  renderMentionTargetOptions();
  renderBoardFeed();
  updateClosingBanner();
}
