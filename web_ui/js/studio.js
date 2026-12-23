/**
 * Track: studio (Owner: Phase 2 studio builder)
 * Owns: #view-studio — Starting Coordinator Studio, Live Casting Stage & Councils Directory
 */

import { state, actions } from "./state.js";
import * as api from "./api.js";
import {
  escapeHtml,
  formatCurrency,
  getAvatarEmoji,
  getSeatColor,
  renderMarkdown,
  showToast,
} from "./utils.js";

let initialized = false;
let isArchitecting = false;
let autoEnterCountdownInterval = null;

// ============================================================================
// Coordinator Dormancy Status Sync
// ============================================================================

function syncStudioCoordStatus(isWorkingOverride = null, activeLabel = "Architecting council...") {
  const pill = document.getElementById("studio-coord-status-pill");
  const statusText = document.getElementById("studio-coord-status-text");
  const modelText = document.getElementById("studio-coord-model-text");

  const busy = isWorkingOverride !== null ? Boolean(isWorkingOverride) : Boolean(state.coordinatorBusy);
  const modelId = state.coordinatorInfo?.model_id || "glm-5.3";
  const provider = state.coordinatorInfo?.provider || "ollama";

  if (pill) {
    pill.classList.toggle("is-working", busy);
    pill.classList.toggle("is-dormant", !busy);
  }
  if (statusText) {
    statusText.textContent = busy ? activeLabel || "Architecting council..." : "Idle · Dormant · 0 tokens";
  }
  if (modelText) {
    modelText.textContent = `${modelId} · ${provider}`;
  }
}

// ============================================================================
// Auto-Enter Timer Management
// ============================================================================

export function clearStudioAutoEnterTimer() {
  if (state.studioAutoEnterTimer) {
    clearTimeout(state.studioAutoEnterTimer);
    state.studioAutoEnterTimer = null;
  }
  if (autoEnterCountdownInterval) {
    clearInterval(autoEnterCountdownInterval);
    autoEnterCountdownInterval = null;
  }
  const hint = document.getElementById("studio-autoenter-hint");
  if (hint) {
    hint.textContent = "";
    hint.hidden = true;
  }
  const cancelBtn = document.getElementById("btn-studio-cancel-autoenter");
  if (cancelBtn) {
    cancelBtn.hidden = true;
  }
}

function scheduleAutoEnter(sessionId, delayMs = 4000) {
  clearStudioAutoEnterTimer();
  if (!sessionId) return;

  let remainingSec = Math.max(1, Math.ceil(delayMs / 1000));
  const hint = document.getElementById("studio-autoenter-hint");
  const cancelBtn = document.getElementById("btn-studio-cancel-autoenter");

  if (hint) {
    hint.hidden = false;
    hint.textContent = `Entering in ${remainingSec}s…`;
  }
  if (cancelBtn) {
    cancelBtn.hidden = false;
  }

  autoEnterCountdownInterval = setInterval(() => {
    remainingSec -= 1;
    if (hint && remainingSec > 0) {
      hint.textContent = `Entering in ${remainingSec}s…`;
    }
    if (remainingSec <= 0 && autoEnterCountdownInterval) {
      clearInterval(autoEnterCountdownInterval);
      autoEnterCountdownInterval = null;
    }
  }, 1000);

  state.studioAutoEnterTimer = setTimeout(() => {
    clearStudioAutoEnterTimer();
    if (state.activeView === "studio") {
      actions.selectSession?.(sessionId);
    }
  }, delayMs);
}

// ============================================================================
// Live Architect Casting Stage Rendering
// ============================================================================

function renderCastingShimmer() {
  const stage = document.getElementById("studio-cast-stage");
  if (!stage) return;

  stage.hidden = false;
  stage.classList.add("is-casting");
  stage.classList.remove("is-error");
  stage.innerHTML = `
    <div class="studio-casting-progress">
      <div class="studio-casting-header">
        <span class="studio-casting-spinner" aria-hidden="true"></span>
        <div>
          <div class="studio-casting-title">Designing objective, casting diverse models &amp; epistemic lenses...</div>
          <div class="studio-casting-sub">Starting Coordinator is active for this setup turn and will return to zero-token dormancy once seated.</div>
        </div>
      </div>
      <div class="studio-shimmer-track" aria-hidden="true">
        <div class="studio-shimmer-bar"></div>
      </div>
      <div class="studio-shimmer-skeleton-grid" aria-hidden="true">
        <div class="studio-shimmer-card"></div>
        <div class="studio-shimmer-card"></div>
        <div class="studio-shimmer-card"></div>
      </div>
    </div>
  `;
  stage.scrollIntoView({ behavior: "smooth", block: "nearest" });
}

function formatLifecycleBadge(record) {
  const mode = String(record?.lifecycle_mode || "").toLowerCase();
  if (!mode) return "";
  const parts = [mode];
  if (mode === "bounded") {
    if (record.max_waves) parts.push(`${Number(record.max_waves)}w`);
    if (record.cycle_budget_usd) parts.push(`${formatCurrency(record.cycle_budget_usd, 2)}/c`);
  } else if (mode === "continuous") {
    if (record.max_waves_per_cycle) parts.push(`${Number(record.max_waves_per_cycle)}w/c`);
    if (record.cycle_budget_usd) parts.push(`${formatCurrency(record.cycle_budget_usd, 2)}/c`);
  }
  const badgeClass =
    mode === "bounded" ? "badge-amber" : mode === "continuous" ? "badge-blue" : "badge-purple";
  return `<span class="badge ${badgeClass} mono-num">${escapeHtml(parts.join(" · "))}</span>`;
}

function getStatusPresentation(rawStatus) {
  const status = String(rawStatus || "PAUSED").toUpperCase();
  switch (status) {
    case "RUNNING":
      return { label: "Running", badgeClass: "badge-active", dotClass: "running" };
    case "QUIET_PARKED":
      return { label: "Idle & Synced · $0", badgeClass: "badge-quiet", dotClass: "quiet" };
    case "AWAITING_REVIEW":
      return { label: "Review", badgeClass: "badge-review", dotClass: "review" };
    case "CLOSING_WINDOW":
      return { label: "Review (Legacy)", badgeClass: "badge-review", dotClass: "review" };
    case "COMPLETED":
      return { label: "Completed", badgeClass: "badge-completed", dotClass: "completed" };
    case "TERMINATED":
      return { label: "Terminated", badgeClass: "badge-dim", dotClass: "paused" };
    case "ARCHIVED":
      return { label: "Archived", badgeClass: "badge-dim", dotClass: "completed" };
    case "BUDGET_PAUSED":
      return { label: "Budget Paused", badgeClass: "badge-paused", dotClass: "paused" };
    case "PAUSED":
      return { label: "Paused", badgeClass: "badge-paused", dotClass: "paused" };
    default:
      return {
        label: status.charAt(0) + status.slice(1).toLowerCase().replace(/_/g, " "),
        badgeClass: "badge-dim",
        dotClass: "paused",
      };
  }
}

function renderBlueprintCard(cardData) {
  const stage = document.getElementById("studio-cast-stage");
  if (!stage) return;

  const sessionId = cardData.session_id || cardData.id || "";
  const title = cardData.name || cardData.title || sessionId || "Assembled Council";
  const objective = cardData.objective || "Objective configured by Starting Coordinator.";
  const budget = Number(cardData.budget_usd ?? cardData.budget_limit_usd ?? 10);
  const seats = Array.isArray(cardData.seats) ? cardData.seats : [];
  const statusMeta = getStatusPresentation(cardData.status || cardData.council_status || "RUNNING");

  const seatsHtml = seats
    .map((seat, idx) => {
      const seatId = seat.id || `seat_${idx + 1}`;
      const displayName = seat.display_name || seatId;
      const provider = seat.provider || "ollama";
      const modelId = seat.model_id || "default";
      const brief = seat.role_brief || "Autonomous council member.";
      const color = getSeatColor(seatId);
      const emoji = getAvatarEmoji(`${displayName} ${brief}`);

      return `
        <div class="studio-cast-seat-card" style="--seat-accent: ${escapeHtml(color)};">
          <div class="studio-cast-seat-head">
            <div class="studio-cast-seat-identity">
              <span class="studio-cast-seat-emoji" aria-hidden="true">${escapeHtml(emoji)}</span>
              <span class="studio-cast-seat-name">${escapeHtml(displayName)}</span>
            </div>
          </div>
          <span class="studio-cast-model-chip">${escapeHtml(provider)} · ${escapeHtml(modelId)}</span>
          <p class="studio-cast-seat-brief">${escapeHtml(brief)}</p>
        </div>
      `;
    })
    .join("");

  stage.hidden = false;
  stage.classList.remove("is-casting", "is-error");
  stage.innerHTML = `
    <div class="studio-blueprint-card">
      <div class="studio-blueprint-header">
        <div class="studio-blueprint-title-wrap">
          <div class="studio-blueprint-kicker">Council Blueprint Ready</div>
          <h3 class="studio-blueprint-title">${escapeHtml(title)}</h3>
        </div>
        <div class="studio-blueprint-meta">
          <span class="badge ${statusMeta.badgeClass}">
            <span class="status-dot ${statusMeta.dotClass}"></span>
            <span>${escapeHtml(statusMeta.label)}</span>
          </span>
          ${formatLifecycleBadge(cardData)}
          <span class="badge badge-dim mono-num">${escapeHtml(formatCurrency(budget, 2))} cap</span>
          ${sessionId ? `<span class="badge badge-dim mono-num">${escapeHtml(sessionId)}</span>` : ""}
        </div>
      </div>

      <div class="studio-blueprint-objective">${escapeHtml(objective)}</div>

      <div class="studio-cast-seats-label">
        <span>Assembled Council Seats</span>
        <span class="mono-num dim">${seats.length} ${seats.length === 1 ? "seat" : "seats"}</span>
      </div>
      <div class="studio-cast-seats-grid">
        ${seatsHtml || `<div class="empty-state">No seat details returned.</div>`}
      </div>

      <div class="studio-blueprint-footer">
        <div class="studio-dormancy-confirm">
          <span class="studio-dormancy-confirm-dot" aria-hidden="true"></span>
          <span>Coordinator returned to zero-token idle dormancy</span>
        </div>
        <div class="studio-blueprint-actions">
          <span id="studio-autoenter-hint" class="studio-autoenter-hint mono-num" hidden></span>
          <button id="btn-studio-cancel-autoenter" class="btn btn-xs btn-ghost" type="button" hidden>Stay Here</button>
          <button id="btn-studio-enter-council" class="btn btn-primary" type="button">Enter Council Room</button>
        </div>
      </div>
    </div>
  `;

  const enterBtn = document.getElementById("btn-studio-enter-council");
  const stayBtn = document.getElementById("btn-studio-cancel-autoenter");

  enterBtn?.addEventListener("click", () => {
    clearStudioAutoEnterTimer();
    if (sessionId) {
      actions.selectSession?.(sessionId);
    }
  });

  stayBtn?.addEventListener("click", () => {
    clearStudioAutoEnterTimer();
  });

  scheduleAutoEnter(sessionId, 4000);
}

function renderCoordinatorReplyCard(responseText) {
  const stage = document.getElementById("studio-cast-stage");
  if (!stage) return;

  stage.hidden = false;
  stage.classList.remove("is-casting", "is-error");
  stage.innerHTML = `
    <div class="studio-blueprint-card">
      <div class="studio-blueprint-header">
        <div class="studio-blueprint-title-wrap">
          <div class="studio-blueprint-kicker">Starting Coordinator</div>
          <h3 class="studio-blueprint-title">Clarification Required Before Casting</h3>
        </div>
      </div>
      <div class="studio-coord-reply-body">
        ${renderMarkdown(responseText || "The Coordinator did not create a council yet.")}
      </div>
      <div class="studio-blueprint-footer">
        <div class="studio-dormancy-confirm">
          <span class="studio-dormancy-confirm-dot" aria-hidden="true"></span>
          <span>Coordinator returned to zero-token idle dormancy</span>
        </div>
        <div class="studio-blueprint-actions">
          <button id="btn-studio-dismiss-stage" class="btn btn-sm btn-ghost" type="button">Dismiss</button>
          <button id="btn-studio-open-coord-chat" class="btn btn-sm btn-outline" type="button">Continue in Coordinator Chat</button>
        </div>
      </div>
    </div>
  `;

  document.getElementById("btn-studio-dismiss-stage")?.addEventListener("click", () => {
    stage.hidden = true;
    stage.innerHTML = "";
  });
  document.getElementById("btn-studio-open-coord-chat")?.addEventListener("click", () => {
    actions.openCoordinatorDrawer?.();
  });
}

function renderCastErrorCard(errorMessage) {
  const stage = document.getElementById("studio-cast-stage");
  if (!stage) return;

  stage.hidden = false;
  stage.classList.remove("is-casting");
  stage.classList.add("is-error");
  stage.innerHTML = `
    <div class="studio-cast-error-box">
      <div>
        <div class="studio-cast-error-title">Council Architecting Failed</div>
        <div class="studio-cast-error-msg">${escapeHtml(errorMessage || "Unable to reach Starting Coordinator.")}</div>
      </div>
      <button id="btn-studio-dismiss-error" class="btn btn-xs btn-ghost" type="button">Dismiss</button>
    </div>
  `;

  document.getElementById("btn-studio-dismiss-error")?.addEventListener("click", () => {
    stage.hidden = true;
    stage.classList.remove("is-error");
    stage.innerHTML = "";
  });
}

// ============================================================================
// Coordinator Architect Submission Flow
// ============================================================================

async function ensureCouncilRunning(sessionId, reportedStatus) {
  const normalized = String(reportedStatus || "").toUpperCase();
  if (
    normalized === "RUNNING" ||
    normalized === "AWAITING_REVIEW" ||
    normalized === "COMPLETED" ||
    normalized === "TERMINATED" ||
    normalized === "ARCHIVED"
  ) {
    return normalized;
  }

  try {
    const resumeFn = actions.resumeSession || api.resumeSession;
    const resumeRes = await resumeFn(sessionId);
    const nextStatus = String(resumeRes?.session_status || resumeRes?.status || "RUNNING").toUpperCase();
    if (nextStatus !== "RUNNING") {
      showToast(`Council created in ${nextStatus} state.`, "warning");
    }
    return nextStatus;
  } catch (err) {
    showToast(`Council created, but auto-start check failed: ${err.message}`, "warning");
    return normalized || "PAUSED";
  }
}

async function launchCouncilFromStudio() {
  if (isArchitecting || state.coordinatorBusy) return;

  const promptInput = document.getElementById("studio-prompt-input");
  const budgetInput = document.getElementById("studio-budget-input");
  const launchBtn = document.getElementById("btn-studio-architect");

  const rawPrompt = (promptInput?.value || "").trim();
  if (!rawPrompt) {
    showToast("Describe what your council should build, investigate, or verify.", "warning");
    focusStudioPrompt();
    return;
  }

  const parsedBudget = Number.parseFloat(budgetInput?.value || "10");
  const budgetVal = Number.isFinite(parsedBudget) && parsedBudget > 0 ? parsedBudget : 10.0;
  const thinkingVal = document.getElementById("studio-thinking-select")?.value || "auto";
  const lifecycleVal = document.getElementById("studio-lifecycle-select")?.value || "";
  const maxWavesInput = document.getElementById("studio-max-waves-input");
  const cycleBudgetInput = document.getElementById("studio-cycle-budget-input");
  const rawMaxWaves = Number.parseInt(maxWavesInput?.value || "", 10);
  const rawCycleBudget = Number.parseFloat(cycleBudgetInput?.value || "");
  const hasExplicitBudget = /\$\s*\d|\bbudget\s*(?:cap|limit)?\s*[:=]/i.test(rawPrompt);
  const hasExplicitThinking = /\b(?:thinking|reasoning)\s*(?:level|depth)?\s*[:=]/i.test(rawPrompt);
  const hasExplicitLifecycle = /\blifecycle\s*(?:mode)?\s*[:=]/i.test(rawPrompt);
  const hasExplicitWaves = /\bmax[_\s]*waves\b/i.test(rawPrompt);
  const hasExplicitCycleBudget = /\bcycle[_\s]*budget\b/i.test(rawPrompt);
  const metaTags = [];
  if (!hasExplicitBudget) metaTags.push(`[Budget Cap: $${budgetVal.toFixed(2)} USD]`);
  if (!hasExplicitThinking && thinkingVal && thinkingVal !== "auto") {
    metaTags.push(`[Thinking Level: ${thinkingVal}]`);
  }
  if (!hasExplicitLifecycle && lifecycleVal) {
    metaTags.push(`[Lifecycle Mode: ${lifecycleVal}]`);
  }
  if ((lifecycleVal === "bounded" || lifecycleVal === "continuous") && Number.isFinite(rawMaxWaves) && rawMaxWaves >= 1 && !hasExplicitWaves) {
    metaTags.push(
      lifecycleVal === "continuous"
        ? `[Max Waves Per Cycle: ${rawMaxWaves}]`
        : `[Max Waves: ${rawMaxWaves}]`
    );
  }
  if ((lifecycleVal === "bounded" || lifecycleVal === "continuous") && Number.isFinite(rawCycleBudget) && rawCycleBudget > 0 && !hasExplicitCycleBudget) {
    metaTags.push(`[Cycle Budget: $${rawCycleBudget.toFixed(2)} USD]`);
  }
  const outboundMessage = metaTags.length
    ? `${rawPrompt}\n\n${metaTags.join(" ")}`
    : rawPrompt;

  clearStudioAutoEnterTimer();
  isArchitecting = true;
  if (launchBtn) {
    launchBtn.disabled = true;
    const span = launchBtn.querySelector("span");
    if (span) span.textContent = "Architecting Council…";
  }

  actions.setCoordinatorActivity?.(true, "Architecting council...");
  syncStudioCoordStatus(true, "Architecting council...");
  renderCastingShimmer();

  actions.renderCoordMessage?.("user", outboundMessage);

  try {
    const res = await api.sendCoordinatorMessage({
      message: outboundMessage,
      active_session_id: state.currentSessionId || null,
    });

    if (res?.response) {
      actions.renderCoordMessage?.(
        "coordinator",
        res.response,
        res.tool_calls || [],
        new Date().toISOString()
      );
    }

    const toolCreateResult =
      (res?.tool_calls || []).find((tc) => tc?.name === "create_council" && tc?.result?.session_id)?.result || null;
    let launchCard = res?.launch_cards?.[0] || toolCreateResult || null;
    const createdSid = res?.created_session_id || launchCard?.session_id || null;

    if (createdSid) {
      if (!launchCard || !Array.isArray(launchCard.seats) || launchCard.seats.length === 0) {
        try {
          const sessionDetail = await api.getSession(createdSid);
          launchCard = { ...(launchCard || {}), ...sessionDetail, session_id: createdSid };
        } catch (fetchErr) {
          showToast(`Council created (${createdSid}), but details failed to load: ${fetchErr.message}`, "warning");
          launchCard = launchCard || { session_id: createdSid, name: createdSid, seats: [] };
        }
      }

      const verifiedStatus = await ensureCouncilRunning(
        createdSid,
        launchCard.status || launchCard.council_status
      );
      launchCard.status = verifiedStatus;

      actions.renderLaunchCard?.(launchCard, createdSid);

      await actions.loadSessions?.();

      renderBlueprintCard(launchCard);

      if (promptInput) {
        promptInput.value = "";
        autoResizeStudioPrompt(promptInput);
      }
      if (maxWavesInput) maxWavesInput.value = "";
      if (cycleBudgetInput) cycleBudgetInput.value = "";
      document.querySelectorAll(".studio-example-chip.is-selected").forEach((chip) => {
        chip.classList.remove("is-selected");
      });

      showToast(`Council "${launchCard.name || launchCard.title || createdSid}" seated and running.`, "success");
    } else {
      renderCoordinatorReplyCard(res?.response);
    }
  } catch (err) {
    renderCastErrorCard(err.message);
    showToast(`Coordinator failed: ${err.message}`, "error");
  } finally {
    isArchitecting = false;
    if (launchBtn) {
      launchBtn.disabled = false;
      const span = launchBtn.querySelector("span");
      if (span) span.textContent = "Ask Coordinator to Spin Up Council";
    }
    actions.setCoordinatorActivity?.(false);
    syncStudioCoordStatus(false);
  }
}

// ============================================================================
// Public Track B Exports
// ============================================================================

function autoResizeStudioPrompt(input) {
  if (!input) return;
  input.style.height = "auto";
  const nextHeight = Math.min(Math.max(input.scrollHeight, 104), 240);
  input.style.height = `${nextHeight}px`;
}

export function focusStudioPrompt() {
  const scrollContainer = document.querySelector("#view-studio .studio-scroll-container");
  if (scrollContainer) {
    scrollContainer.scrollTop = 0;
  }
  const input = document.getElementById("studio-prompt-input");
  if (!input) return;
  autoResizeStudioPrompt(input);
  try {
    input.focus({ preventScroll: true });
  } catch {
    input.focus();
  }
}

export function renderStudioSessions() {
  syncStudioCoordStatus();

  const countBadge = document.getElementById("studio-sessions-count");
  const grid = document.getElementById("studio-sessions-grid");
  const sessions = Array.isArray(state.sessions) ? state.sessions : [];

  if (countBadge) {
    countBadge.textContent = `${sessions.length} ${sessions.length === 1 ? "council" : "councils"}`;
  }
  if (!grid) return;

  if (sessions.length === 0) {
    grid.innerHTML = `
      <div class="empty-state">
        No councils spun up yet. Describe a brief above or browse Starter Arenas.
      </div>
    `;
    return;
  }

  grid.innerHTML = sessions
    .map((s) => {
      const statusMeta = getStatusPresentation(s.status);
      const seatCount = Number(s.seat_count ?? s.seats?.length ?? 0);
      const spend = formatCurrency(s.total_cost_usd || 0, 2);
      const eventCount = Number(s.event_count || 0);
      const waveOrEvents =
        s.current_wave || s.wave_id
          ? `Wave #${Number(s.current_wave || s.wave_id)}`
          : `${eventCount} ${eventCount === 1 ? "event" : "events"}`;
      const lifecycleBadge = formatLifecycleBadge(s);
      const isCurrent = state.currentSessionId === s.id;

      return `
        <article
          class="studio-session-card${isCurrent ? " is-current" : ""}"
          role="button"
          tabindex="0"
          data-session-id="${escapeHtml(s.id)}"
          aria-label="Open council ${escapeHtml(s.title || s.id)}"
        >
          <div class="studio-session-card-head">
            <h3 class="studio-session-title">${escapeHtml(s.title || s.id)}</h3>
            <span class="badge ${statusMeta.badgeClass}">
              <span class="status-dot ${statusMeta.dotClass}"></span>
              <span>${escapeHtml(statusMeta.label)}</span>
            </span>
          </div>
          ${lifecycleBadge ? `<div class="studio-session-meta-row">${lifecycleBadge}</div>` : ""}
          <p class="studio-session-objective">${escapeHtml(s.objective || "No objective specified.")}</p>
          <div class="studio-session-footer">
            <span class="studio-session-stats mono-num">
              <span>${seatCount} ${seatCount === 1 ? "seat" : "seats"}</span>
              <span class="dim">·</span>
              <span>${escapeHtml(waveOrEvents)}</span>
            </span>
            <span class="studio-session-footer-right">
              <span class="studio-session-spend mono-num">${escapeHtml(spend)}</span>
              <button
                type="button"
                class="studio-session-delete"
                data-delete-session-id="${escapeHtml(s.id)}"
                data-delete-session-title="${escapeHtml(s.title || s.id)}"
                data-delete-session-status="${escapeHtml(s.status || "")}"
                aria-label="Delete council ${escapeHtml(s.title || s.id)}"
                title="Delete council permanently"
              >
                <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><polyline points="3 6 5 6 21 6"/><path d="M19 6l-1 14a2 2 0 0 1-2 2H8a2 2 0 0 1-2-2L5 6"/><path d="M10 11v6"/><path d="M14 11v6"/><path d="M9 6V4a1 1 0 0 1 1-1h4a1 1 0 0 1 1 1v2"/></svg>
              </button>
            </span>
          </div>
        </article>
      `;
    })
    .join("");
}

export function initStudio() {
  if (initialized) return;
  initialized = true;

  syncStudioCoordStatus();

  const scrollContainer = document.querySelector("#view-studio .studio-scroll-container");
  if (scrollContainer) {
    scrollContainer.scrollTop = 0;
  }

  const promptInput = document.getElementById("studio-prompt-input");
  const architectBtn = document.getElementById("btn-studio-architect");
  const arenasBtn = document.getElementById("btn-studio-arenas");
  const manualBtn = document.getElementById("btn-studio-manual");
  const drawerBtn = document.getElementById("btn-studio-drawer");
  const refreshBtn = document.getElementById("btn-studio-refresh-sessions");
  const sessionsGrid = document.getElementById("studio-sessions-grid");

  // Blueprint example chips
  document.querySelectorAll(".studio-example-chip").forEach((chip) => {
    chip.addEventListener("click", () => {
      const prompt = chip.dataset.prompt || "";
      if (!promptInput) return;

      document.querySelectorAll(".studio-example-chip").forEach((c) => c.classList.remove("is-selected"));
      chip.classList.add("is-selected");

      promptInput.value = prompt;
      autoResizeStudioPrompt(promptInput);
      focusStudioPrompt();
      const endPos = promptInput.value.length;
      promptInput.setSelectionRange?.(endPos, endPos);
    });
  });

  if (promptInput) {
    autoResizeStudioPrompt(promptInput);

    promptInput.addEventListener("input", () => {
      autoResizeStudioPrompt(promptInput);
      const val = promptInput.value;
      document.querySelectorAll(".studio-example-chip.is-selected").forEach((chip) => {
        if ((chip.dataset.prompt || "") !== val) {
          chip.classList.remove("is-selected");
        }
      });
    });

    promptInput.addEventListener("keydown", (e) => {
      if ((e.metaKey || e.ctrlKey) && e.key === "Enter") {
        e.preventDefault();
        launchCouncilFromStudio();
      }
    });
  }

  architectBtn?.addEventListener("click", launchCouncilFromStudio);

  document.getElementById("studio-lifecycle-select")?.addEventListener("change", (e) => {
    const mode = e.target.value;
    const capsRow = document.getElementById("studio-caps-row");
    const label = document.getElementById("studio-max-waves-label");
    if (capsRow) {
      capsRow.hidden = !(mode === "bounded" || mode === "continuous");
    }
    if (label) {
      label.textContent =
        mode === "continuous" ? "Waves / Cycle (optional)" : "Max Waves (optional)";
    }
  });

  arenasBtn?.addEventListener("click", () => {
    clearStudioAutoEnterTimer();
    actions.openModal?.("arenas-modal");
  });

  manualBtn?.addEventListener("click", () => {
    clearStudioAutoEnterTimer();
    actions.openModal?.("new-session-modal");
  });

  drawerBtn?.addEventListener("click", () => {
    clearStudioAutoEnterTimer();
    actions.openCoordinatorDrawer?.();
  });

  refreshBtn?.addEventListener("click", async () => {
    refreshBtn.disabled = true;
    const prevText = refreshBtn.textContent;
    refreshBtn.textContent = "Refreshing…";
    try {
      await actions.loadSessions?.();
    } catch (err) {
      showToast(`Failed to refresh councils: ${err.message}`, "error");
    } finally {
      refreshBtn.disabled = false;
      refreshBtn.textContent = prevText || "Refresh";
    }
  });

  if (sessionsGrid) {
    const openCard = (card) => {
      const sid = card?.dataset?.sessionId;
      if (!sid) return;
      clearStudioAutoEnterTimer();
      actions.selectSession?.(sid);
    };

    sessionsGrid.addEventListener("click", (e) => {
      const delBtn = e.target.closest("[data-delete-session-id]");
      if (delBtn) {
        e.stopPropagation();
        clearStudioAutoEnterTimer();
        actions.deleteSession?.(delBtn.dataset.deleteSessionId, {
          title: delBtn.dataset.deleteSessionTitle,
          status: delBtn.dataset.deleteSessionStatus,
        });
        return;
      }
      const card = e.target.closest(".studio-session-card");
      if (card) openCard(card);
    });

    sessionsGrid.addEventListener("keydown", (e) => {
      if (e.key !== "Enter" && e.key !== " ") return;
      const card = e.target.closest(".studio-session-card");
      if (card) {
        e.preventDefault();
        openCard(card);
      }
    });
  }
}
