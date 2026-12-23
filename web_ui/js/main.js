/**
 * Sovereign Council — Application Bootstrap, Orchestration & WebSocket Routing
 */

import { state, actions, registerActions, resetSessionScopedState } from "./state.js";
import * as api from "./api.js";
import { showToast, confirmDialog, setSeatNameResolver } from "./utils.js";
import * as chrome from "./chrome.js";
import * as studio from "./studio.js";
import * as deck from "./deck.js";
import * as views from "./views.js";

// ============================================================================
// Core Session & View Orchestration
// ============================================================================

export function switchView(viewName) {
  if (!viewName) return;
  state.activeView = viewName;

  document.querySelectorAll(".nav-tab").forEach((tab) => {
    tab.classList.toggle("active", tab.dataset.view === viewName);
  });
  document.querySelectorAll(".view-panel").forEach((panel) => {
    panel.classList.toggle("active", panel.id === `view-${viewName}`);
  });

  chrome.updateToolbarForView(viewName);

  if (viewName === "graph") {
    setTimeout(() => views.renderInteractionGraph(), 50);
  } else if (viewName === "git") {
    loadGitLog();
  } else if (viewName === "firewall") {
    loadPendingFirewall();
  }
}

export function openStudioView(clearUrlSession = false) {
  studio.clearStudioAutoEnterTimer();
  if (clearUrlSession) {
    const url = new URL(window.location);
    url.searchParams.delete("session");
    window.history.replaceState({}, "", url);

    api.disconnectSessionWs();
    state.currentSessionId = null;
    resetSessionScopedState();

    const coordFocus = document.getElementById("coord-session-focus");
    if (coordFocus) coordFocus.textContent = "Global Control Plane";
    const waveEl = document.getElementById("current-wave-number");
    if (waveEl) waveEl.textContent = "#1";

    chrome.renderCouncilSwitcher();
    chrome.updateHeaderTelemetry();
    deck.renderSeatsRoster();
    deck.renderMentionTargetOptions();
    deck.renderBoardFeed();
    deck.updateClosingBanner();
    deck.updateStageIframe();
    deck.renderSharedTree([]);
    views.updateTimelineSlider();
    views.renderInteractionGraph();
    views.renderGitCommitsList();
    views.renderPendingFirewall();
    views.renderFirewallAuditTable([]);
  }
  switchView("studio");
  studio.renderStudioSessions();
  studio.focusStudioPrompt();
}

export async function loadSessions() {
  try {
    state.sessions = await api.getSessions();
    chrome.renderCouncilSwitcher();
    studio.renderStudioSessions();
  } catch (err) {
    console.error("Failed to load sessions:", err);
  }
}

export async function loadModelsCatalog() {
  try {
    const catalog = await api.getModelsCatalog();
    state.modelsCatalog = catalog.models || [];
    state.configuredProviders = catalog.configured_providers || {};
    if (catalog.coordinator) {
      state.coordinatorInfo = catalog.coordinator;
      chrome.updateCoordinatorIdentityUI();
    }
    chrome.updateProviderReadinessBanner();

    const activeNames = Object.entries(state.configuredProviders)
      .filter(([, ok]) => ok)
      .map(([name]) => name);
    const preferredProvider = state.configuredProviders.ollama
      ? "ollama"
      : activeNames[0] || "ollama";
    chrome.syncHotAddModelOptions(preferredProvider, true);
  } catch (err) {
    console.warn("Could not load /api/models catalog:", err);
  }
}

export async function loadArenas() {
  try {
    state.arenas = await api.getArenas();
    chrome.renderArenasModal();
  } catch (err) {
    console.error("Failed to load arenas:", err);
  }
}

export async function selectSession(sessionId) {
  if (!sessionId) return;
  studio.clearStudioAutoEnterTimer();
  resetSessionScopedState();
  state.currentSessionId = sessionId;

  const url = new URL(window.location);
  url.searchParams.set("session", sessionId);
  window.history.replaceState({}, "", url);

  if (state.activeView === "studio") {
    switchView("deck");
  } else {
    chrome.updateToolbarForView(state.activeView);
  }

  chrome.renderCouncilSwitcher();

  try {
    const session = await api.getSession(sessionId);
    if (state.currentSessionId !== sessionId) return;
    state.currentSession = session;
    chrome.updateHeaderTelemetry();
    deck.updateClosingBanner();

    const coordFocus = document.getElementById("coord-session-focus");
    if (coordFocus) {
      coordFocus.textContent = `Focus: ${sessionId} (${session.title || ""})`;
    }

    await Promise.all([
      loadSeats(),
      loadEvents(),
      loadPendingFirewall(),
      loadSharedTree(),
      loadGitLog(),
      loadSessionStats(),
    ]);
    if (state.currentSessionId !== sessionId) return;

    deck.updateStageIframe();
    api.connectSessionWs(sessionId, handleSessionWsMessage, (isReconnect) => {
      syncMissedEventsAfterWsOpen(sessionId, isReconnect);
    });
    views.renderInteractionGraph();
  } catch (err) {
    if (state.currentSessionId !== sessionId) return;
    console.error(`Error selecting session ${sessionId}:`, err);
    showToast(`Failed to load council: ${err.message}`, "error");
  }
}

export async function loadSeats() {
  const sid = state.currentSessionId;
  if (!sid) return;
  try {
    const seats = await api.getSeats(sid, { includeRemoved: true });
    if (state.currentSessionId !== sid) return;
    state.seats = seats;
    deck.renderSeatsRoster();
    deck.renderMentionTargetOptions();
    chrome.updateHeaderTelemetry();
  } catch (err) {
    console.error("Failed to load seats:", err);
  }
}

export async function loadEvents() {
  const sid = state.currentSessionId;
  if (!sid) return;
  try {
    let events = await api.getEvents(sid, { limit: 1000, tail: true });
    if (state.currentSessionId !== sid) return;

    // Fallback pagination if backend ignores tail=true on very long sessions
    if (Array.isArray(events) && events.length === 1000) {
      const seen = new Set(events.map((e) => Number(e.seq_id || 0)).filter(Boolean));
      let lastSeq = Number(events[events.length - 1]?.seq_id || 0);
      for (let page = 0; page < 5 && lastSeq > 0; page++) {
        const more = await api.getEvents(sid, { sinceSeq: lastSeq, limit: 1000 });
        if (state.currentSessionId !== sid) return;
        if (!Array.isArray(more) || more.length === 0) break;
        for (const ev of more) {
          const seq = Number(ev.seq_id || 0);
          if (!seq || !seen.has(seq)) {
            if (seq) seen.add(seq);
            events.push(ev);
          }
        }
        if (more.length < 1000) break;
        lastSeq = Number(more[more.length - 1]?.seq_id || 0);
      }
    }

    state.events = Array.isArray(events) ? events : [];
    deck.renderBoardFeed();
    views.updateTimelineSlider();
    const lastWave = [...state.events].reverse().find((e) => e.wave_id)?.wave_id;
    const waveEl = document.getElementById("current-wave-number");
    if (waveEl) waveEl.textContent = `#${lastWave || 1}`;
  } catch (err) {
    console.error("Failed to load events:", err);
  }
}

async function syncMissedEventsAfterWsOpen(sessionId, isReconnect) {
  if (!sessionId || state.currentSessionId !== sessionId) return;
  try {
    const existing = state.events || [];
    let lastSeq = existing.length ? Number(existing[existing.length - 1]?.seq_id || 0) : 0;
    const missed = [];
    for (let page = 0; page < 5; page++) {
      const batch = await api.getEvents(sessionId, { sinceSeq: lastSeq, limit: 1000 });
      if (state.currentSessionId !== sessionId) return;
      if (!Array.isArray(batch) || batch.length === 0) break;
      missed.push(...batch);
      if (batch.length < 1000) break;
      lastSeq = Number(batch[batch.length - 1]?.seq_id || 0);
    }

    let touchedWorkspace = false;
    let touchedGit = false;
    for (const ev of missed) {
      deck.appendEvent(ev);
      updateTelemetryFromEvent(ev);
      if (ev.event_type === "TOOL_RESULT" || ev.event_type === "OBSERVER_FILE_DROP") {
        touchedWorkspace = true;
      }
      if (ev.event_type === "GIT_COMMIT" || ev.git_commit_sha) {
        touchedWorkspace = true;
        touchedGit = true;
      }
    }

    if (missed.length > 0) {
      views.updateTimelineSlider();
      views.renderInteractionGraph();
    }

    if (isReconnect) {
      const freshSession = await api.getSession(sessionId).catch(() => null);
      if (state.currentSessionId !== sessionId) return;
      if (freshSession) {
        state.currentSession = freshSession;
        chrome.updateHeaderTelemetry();
        deck.updateClosingBanner();
        chrome.syncHandoffCardsStatus?.(sessionId, freshSession.status);
      }
      await Promise.all([loadSeats(), loadPendingFirewall(), loadSessionStats()]);
    }

    if (touchedWorkspace) loadSharedTree();
    if (touchedGit) loadGitLog();
  } catch (err) {
    console.warn("WS reconnect backfill failed:", err);
  }
}

export async function loadSessionStats() {
  const sid = state.currentSessionId;
  if (!sid) return;
  try {
    const stats = await api.getSessionStats(sid);
    if (state.currentSessionId !== sid) return;
    state.sessionStats = stats;
    chrome.updateHeaderTelemetry();
  } catch (err) {
    console.warn("Failed to load session stats:", err);
  }
}

export async function loadSharedTree() {
  const sid = state.currentSessionId;
  if (!sid) return;
  try {
    const [tree, tools] = await Promise.all([
      api.getSharedTree(sid),
      api.getSharedTools(sid).catch(() => null),
    ]);
    if (state.currentSessionId !== sid) return;
    state.sharedTools = tools;
    deck.renderSharedTree(tree);
  } catch (err) {
    console.error("Failed to load shared tree:", err);
  }
}

export async function loadGitLog() {
  const sid = state.currentSessionId;
  if (!sid) return;
  try {
    const commits = await api.getGitLog(sid);
    if (state.currentSessionId !== sid) return;
    state.gitCommits = commits;
    views.renderGitCommitsList();
    if (commits.length > 0 && !state.selectedCommitSha) {
      views.selectGitCommit(commits[0].sha, commits[0]);
    }
  } catch (err) {
    console.error("Failed to load git log:", err);
  }
}

export async function loadPendingFirewall() {
  const sid = state.currentSessionId;
  if (!sid) return;
  try {
    const [pending, audit] = await Promise.all([
      api.getPendingFirewall(sid),
      api.getFirewallAudit(sid),
    ]);
    if (state.currentSessionId !== sid) return;
    state.pendingFirewall = pending;
    state.firewallAudit = audit;
    views.renderPendingFirewall();
    views.renderFirewallAuditTable(audit);
    chrome.updateHeaderTelemetry();
  } catch (err) {
    console.error("Failed to load firewall data:", err);
  }
}

export async function resolveHandoff(action, note = "") {
  const sid = state.currentSessionId;
  if (!sid) return false;
  try {
    await api.resolveHandoff(sid, { action, note });
    chrome.closeAllModals();
    chrome.syncHandoffCardsStatus?.(sid, action === "accept" ? "COMPLETED" : "RUNNING");
    await loadSessions();
    await selectSession(sid);
    if (!state.coordinatorWs || state.coordinatorWs.readyState !== WebSocket.OPEN) {
      chrome.renderMutationBadge({
        type: action === "accept" ? "control" : "add",
        session_id: sid,
        text: `Handoff resolved: ${action.toUpperCase()}${note ? ` ("${note}")` : ""}`,
      });
    }
    showToast(
      action === "accept" ? "Council accepted and archived." : "Council reopened with note.",
      "success"
    );
    return true;
  } catch (err) {
    showToast(`Failed to resolve handoff: ${err.message}`, "error");
    return false;
  }
}

export async function hotRemoveSeat(seatId) {
  const sid = state.currentSessionId;
  if (!sid || !seatId) return;
  const ok = await confirmDialog({
    title: "Retire Seat",
    message: `Retire seat '${seatId}' from this council? Its private workspace will be preserved, and remaining seats will be notified.`,
    confirmLabel: "Retire Seat",
    tone: "danger",
  });
  if (!ok) return;

  try {
    await api.hotRemoveSeat(sid, seatId, "Observer manual retirement");
    await loadSeats();
    if (!state.coordinatorWs || state.coordinatorWs.readyState !== WebSocket.OPEN) {
      chrome.renderMutationBadge({
        type: "remove",
        session_id: sid,
        seat_id: seatId,
        text: `Retired seat: ${seatId}`,
      });
    }
    showToast(`Retired seat ${seatId}`, "info");
  } catch (err) {
    showToast(`Failed to retire seat: ${err.message}`, "error");
  }
}

// ============================================================================
// WebSocket Message Handlers
// ============================================================================

function updateTelemetryFromEvent(ev) {
  if (ev.cost_usd && state.currentSession) {
    state.currentSession.total_cost_usd =
      Number(state.currentSession.total_cost_usd || 0) + Number(ev.cost_usd || 0);
    chrome.updateHeaderTelemetry();
  }
  if (ev.wave_id) {
    const waveEl = document.getElementById("current-wave-number");
    if (waveEl) waveEl.textContent = `#${ev.wave_id}`;
    const popWaveEl = document.getElementById("telemetry-wave-text");
    if (popWaveEl) popWaveEl.textContent = `#${ev.wave_id}`;
  }
  if (state.sessionStats) {
    state.sessionStats.total_input_tokens =
      (state.sessionStats.total_input_tokens || 0) + (ev.input_tokens || 0);
    state.sessionStats.total_cached_tokens =
      (state.sessionStats.total_cached_tokens || 0) + (ev.cached_tokens || 0);
    state.sessionStats.total_output_tokens =
      (state.sessionStats.total_output_tokens || 0) + (ev.output_tokens || 0);
    chrome.updateHeaderTelemetry();
  }
}

function applySessionStatusUpdate(msg) {
  const targetSid = msg.session_id || state.currentSessionId;
  const sMatch = state.sessions.find((s) => s.id === targetSid);
  const nextStatus = msg.status || msg.type;
  if (sMatch && nextStatus) sMatch.status = nextStatus;
  if (targetSid && nextStatus) {
    chrome.syncHandoffCardsStatus?.(targetSid, nextStatus);
  }

  if (state.currentSession && (!msg.session_id || state.currentSession.id === msg.session_id)) {
    if (nextStatus) state.currentSession.status = nextStatus;
    if (msg.closing_initiator_seat_id || msg.initiator_seat_id) {
      state.currentSession.closing_initiator_seat_id =
        msg.closing_initiator_seat_id || msg.initiator_seat_id;
    }
    if (msg.agreed_count !== undefined) state.currentSession.agreed_count = msg.agreed_count;
    if (msg.total_active !== undefined) state.currentSession.total_active = msg.total_active;
    chrome.updateHeaderTelemetry();
    deck.updateClosingBanner();
  }
  chrome.renderCouncilSwitcher();
  studio.renderStudioSessions();
}

export function handleSessionWsMessage(msg) {
  if (!msg || typeof msg !== "object") return;
  switch (msg.type) {
    case "EVENT":
      if (msg.event) {
        deck.appendEvent(msg.event);
        updateTelemetryFromEvent(msg.event);
        views.updateTimelineSlider();
        views.renderInteractionGraph();
        if (msg.event.event_type === "SEAT_JOINED" || msg.event.event_type === "SEAT_REMOVED") {
          loadSeats();
        }
        if (msg.event.event_type === "TOOL_RESULT") {
          loadSharedTree();
          if (msg.event.git_commit_sha) {
            loadGitLog();
          }
        } else if (msg.event.event_type === "GIT_COMMIT") {
          loadSharedTree();
          loadGitLog();
        } else if (msg.event.event_type === "OBSERVER_FILE_DROP") {
          loadSharedTree();
        }
      }
      break;

    case "STAGE_RELOAD":
      deck.reloadStageIframe();
      loadSharedTree();
      loadGitLog();
      break;

    case "SESSION_STATE":
    case "CLOSING_WINDOW":
    case "AWAITING_REVIEW":
      applySessionStatusUpdate(msg);
      break;

    case "SESSION_STEP":
      loadSessionStats();
      break;

    case "ROOM_EVENT":
      if (msg.agreed_count !== undefined && state.currentSession) {
        state.currentSession.agreed_count = msg.agreed_count;
        state.currentSession.total_active = msg.total_active;
        deck.updateClosingBanner();
      }
      break;

    case "FIREWALL_PENDING": {
      loadPendingFirewall();
      const seatLabel = msg.seat_id || "Seat";
      const actionLabel = msg.action || msg.bridge_module || "bridge call";
      showToast(
        `Firewall approval required: ${seatLabel} (${actionLabel})`,
        "warning",
        6500,
        {
          actionLabel: "Review",
          onAction: () => switchView("firewall"),
        }
      );
      break;
    }

    case "FIREWALL_RESOLVED":
      loadPendingFirewall();
      break;

    case "SEAT_STATE":
      deck.updateSeatState(msg.seat_id, msg.state, msg.total_cost_usd);
      break;

    case "SESSION_CONFIG_UPDATED":
      if (state.currentSession && (!msg.session_id || state.currentSession.id === msg.session_id)) {
        const titleChanged = Boolean(msg.title && msg.title !== state.currentSession.title);
        state.currentSession.config = msg.config || {
          ...(state.currentSession.config || {}),
          thinking_level: msg.thinking_level || "auto",
        };
        if (msg.title !== undefined) state.currentSession.title = msg.title;
        if (msg.objective !== undefined) state.currentSession.objective = msg.objective;
        if (msg.auto_close_on_handoff !== undefined) {
          state.currentSession.auto_close_on_handoff = msg.auto_close_on_handoff;
        }
        if ("lifecycle_mode" in msg) state.currentSession.lifecycle_mode = msg.lifecycle_mode;
        if ("max_waves" in msg) state.currentSession.max_waves = msg.max_waves;
        if ("max_waves_per_cycle" in msg) {
          state.currentSession.max_waves_per_cycle = msg.max_waves_per_cycle;
        }
        if ("cycle_budget_usd" in msg) {
          state.currentSession.cycle_budget_usd = msg.cycle_budget_usd;
        }
        const sMatch = (state.sessions || []).find((s) => s.id === state.currentSession.id);
        if (sMatch) {
          if (msg.title !== undefined) sMatch.title = msg.title;
          if ("lifecycle_mode" in msg) sMatch.lifecycle_mode = msg.lifecycle_mode;
          if ("max_waves" in msg) sMatch.max_waves = msg.max_waves;
          if ("max_waves_per_cycle" in msg) sMatch.max_waves_per_cycle = msg.max_waves_per_cycle;
          if ("cycle_budget_usd" in msg) sMatch.cycle_budget_usd = msg.cycle_budget_usd;
        }
        chrome.updateHeaderTelemetry();
        deck.updateClosingBanner();
        chrome.renderCouncilSwitcher();
        studio.renderStudioSessions();
        if (titleChanged) {
          loadSessions();
        }
      }
      break;

    case "SEAT_UPDATED":
      loadSeats();
      break;

    case "COORDINATOR_CONFIG_UPDATED":
      state.coordinatorInfo = {
        ...(state.coordinatorInfo || {}),
        provider: msg.provider || state.coordinatorInfo?.provider || "ollama",
        model_id: msg.model_id || state.coordinatorInfo?.model_id || "glm-5.3",
        thinking_level: msg.thinking_level || "high",
      };
      chrome.updateCoordinatorIdentityUI();
      break;

    case "MILESTONE_CARD":
      if (chrome.renderMilestoneCard(msg)) {
        showToast(
          `${msg.signal_type === "READY_FOR_REVIEW" ? "Review ready" : "Milestone"}: ${msg.label || msg.git_tag || "checkpoint"}`,
          "info",
          3500
        );
      }
      break;

    case "ERROR":
      showToast(msg.message || "WebSocket error", "error");
      break;

    default:
      break;
  }
}

export function handleCoordinatorWsMessage(msg) {
  if (!msg || typeof msg !== "object") return;
  switch (msg.type) {
    case "COORDINATOR_MESSAGE": {
      const key = (msg.content || "").trim();
      if (key && key === state.lastCoordResponseKey && Date.now() - state.lastCoordResponseAt < 4000) {
        break;
      }
      chrome.renderCoordMessage("coordinator", msg.content, msg.tool_calls || [], msg.timestamp);
      break;
    }
    case "LAUNCH_CARD": {
      const card = msg.card || msg;
      const cKey = JSON.stringify(card || {});
      if (cKey && cKey === state.lastLaunchCardKey && Date.now() - state.lastLaunchCardAt < 4000) {
        break;
      }
      chrome.renderLaunchCard(card, card.session_id || null);
      break;
    }
    case "MUTATION_BADGE":
      chrome.renderMutationBadge(msg);
      loadSessions();
      break;

    case "ASSISTANCE_PETITION":
      chrome.renderAssistancePetition(msg);
      showToast(`Petition from ${msg.seat_id || "seat"}`, "warning");
      break;

    case "HANDOFF_CARD":
      chrome.renderHandoffCard(msg.handoff || msg);
      loadSessions();
      break;

    case "CLOSING_WINDOW":
    case "AWAITING_REVIEW":
      applySessionStatusUpdate(msg);
      break;

    case "SEAT_JOINED":
    case "SEAT_REMOVED":
      if (state.currentSessionId && msg.session_id === state.currentSessionId) {
        loadSeats();
      }
      chrome.renderMutationBadge({
        type: msg.type === "SEAT_JOINED" ? "add" : "remove",
        session_id: msg.session_id,
        seat_id: msg.seat_id,
        text:
          msg.type === "SEAT_JOINED"
            ? `Seat '${msg.display_name || msg.seat_id}' joined`
            : `Seat '${msg.seat_id}' retired`,
      });
      break;

    case "COORDINATOR_CONFIG_UPDATED":
      state.coordinatorInfo = {
        ...(state.coordinatorInfo || {}),
        provider: msg.provider || state.coordinatorInfo?.provider || "ollama",
        model_id: msg.model_id || state.coordinatorInfo?.model_id || "glm-5.3",
        thinking_level: msg.thinking_level || "high",
      };
      chrome.updateCoordinatorIdentityUI();
      break;

    case "MILESTONE_CARD":
      chrome.renderMilestoneCard(msg);
      break;

    case "BROWSER_HANDOFF_REQUESTED":
      chrome.renderBrowserHandoffRequest(msg);
      showToast(`${msg.seat_id || "Seat"} needs browser sign-in / verification`, "warning");
      break;

    case "COUNCIL_DELETED": {
      const deletedId = msg.session_id;
      if (!deletedId) break;
      state.sessions = (state.sessions || []).filter((s) => s.id !== deletedId);
      if (state.currentSessionId === deletedId) {
        api.disconnectSessionWs();
        resetSessionScopedState();
        state.currentSessionId = null;
        state.currentSession = null;
        chrome.closeMindDrawer();
        openStudioView(false);
      }
      chrome.renderCouncilSwitcher();
      studio.renderStudioSessions();
      break;
    }

    case "ERROR":
      showToast(msg.message || "Coordinator WebSocket error", "error");
      break;

    default:
      break;
  }
}

// ============================================================================
// Register Shared Actions & Boot Application
// ============================================================================

async function deleteSessionWithConfirm(sessionId, meta = {}) {
  const sid = sessionId || state.currentSessionId;
  if (!sid) return false;
  const existing = (state.sessions || []).find((s) => s.id === sid);
  const title = meta.title || existing?.title || sid;
  const status = String(meta.status || existing?.status || "").toUpperCase();
  const isTerminal = ["COMPLETED", "TERMINATED", "ARCHIVED", "FAILED"].includes(status);

  const ok = await confirmDialog({
    title: "Delete Council?",
    message: isTerminal
      ? `Permanently delete "${title}" (${sid}) and all its history, files, and Git commits from disk? This cannot be undone.`
      : `Immediately stop "${title}" (${sid}) and permanently delete all its history, files, and Git commits from disk? This cannot be undone.`,
    confirmLabel: "Delete Permanently",
    tone: "danger",
  });
  if (!ok) return false;

  try {
    await api.deleteSession(sid);
    state.sessions = (state.sessions || []).filter((s) => s.id !== sid);
    if (state.currentSessionId === sid) {
      api.disconnectSessionWs();
      resetSessionScopedState();
      state.currentSessionId = null;
      state.currentSession = null;
      chrome.closeMindDrawer();
      openStudioView(false);
    }
    chrome.renderCouncilSwitcher();
    studio.renderStudioSessions();
    showToast(`Deleted "${title}".`, "success");
    return true;
  } catch (err) {
    showToast(`Failed to delete council: ${err.message}`, "error");
    return false;
  }
}

registerActions({
  switchView,
  openStudioView,
  loadSessions,
  loadModelsCatalog,
  loadArenas,
  selectSession,
  deleteSession: deleteSessionWithConfirm,
  loadSeats,
  loadEvents,
  loadSessionStats,
  loadSharedTree,
  loadGitLog,
  loadPendingFirewall,
  resolveHandoff,
  hotRemoveSeat,
  // Track modules
  updateToolbarForView: chrome.updateToolbarForView,
  renderCouncilSwitcher: chrome.renderCouncilSwitcher,
  updateHeaderTelemetry: chrome.updateHeaderTelemetry,
  setCoordinatorActivity: chrome.setCoordinatorActivity,
  updateCoordinatorIdentityUI: chrome.updateCoordinatorIdentityUI,
  openCoordinatorDrawer: chrome.openCoordinatorDrawer,
  closeCoordinatorDrawer: chrome.closeCoordinatorDrawer,
  loadCoordinatorHistory: chrome.loadCoordinatorHistory,
  renderCoordMessage: chrome.renderCoordMessage,
  renderLaunchCard: chrome.renderLaunchCard,
  renderMutationBadge: chrome.renderMutationBadge,
  renderAssistancePetition: chrome.renderAssistancePetition,
  renderHandoffCard: chrome.renderHandoffCard,
  renderMilestoneCard: chrome.renderMilestoneCard,
  renderBrowserHandoffRequest: chrome.renderBrowserHandoffRequest,
  syncHandoffCardsStatus: chrome.syncHandoffCardsStatus,
  openMindDrawer: chrome.openMindDrawer,
  closeMindDrawer: chrome.closeMindDrawer,
  refreshMindDrawerContent: chrome.refreshMindDrawerContent,
  openModal: chrome.openModal,
  closeAllModals: chrome.closeAllModals,
  renderStudioSessions: studio.renderStudioSessions,
  clearStudioAutoEnterTimer: studio.clearStudioAutoEnterTimer,
  renderSeatsRoster: deck.renderSeatsRoster,
  renderBoardFeed: deck.renderBoardFeed,
  updateClosingBanner: deck.updateClosingBanner,
  openSharedFileInDeck: deck.openSharedFileInDeck,
  reloadStageIframe: deck.reloadStageIframe,
  renderInteractionGraph: views.renderInteractionGraph,
  updateTimelineSlider: views.updateTimelineSlider,
  renderGitCommitsList: views.renderGitCommitsList,
  selectGitCommit: views.selectGitCommit,
  renderPendingFirewall: views.renderPendingFirewall,
});

function setupGlobalDelegation() {
  // Clickable /shared/... file links inside Markdown posts
  document.addEventListener("click", (e) => {
    const link = e.target.closest(".md-shared-link");
    if (!link) return;
    e.preventDefault();
    const relPath = link.dataset.sharedPath;
    if (relPath) {
      chrome.closeCoordinatorDrawer();
      chrome.closeMindDrawer();
      switchView("deck");
      deck.openSharedFileInDeck(relPath);
    }
  });
}

async function init() {
  setSeatNameResolver((seatId) => {
    const low = String(seatId || "").toLowerCase();
    const match = (state.seats || []).find((s) => String(s.id || "").toLowerCase() === low);
    return match?.display_name || null;
  });
  chrome.initChrome();
  studio.initStudio();
  deck.initDeck();
  views.initViews();
  setupGlobalDelegation();

  chrome.setCoordinatorActivity(false);

  await Promise.all([loadModelsCatalog(), loadArenas(), loadSessions()]);

  api.connectCoordinatorWs(handleCoordinatorWsMessage);
  chrome.loadCoordinatorHistory();

  const urlParams = new URLSearchParams(window.location.search);
  const sid = urlParams.get("session");
  if (sid && state.sessions.some((s) => s.id === sid)) {
    await selectSession(sid);
  } else {
    openStudioView(false);
  }
}

window.addEventListener("DOMContentLoaded", init);
