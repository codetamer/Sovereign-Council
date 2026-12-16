/**
 * Sovereign Council — Application Bootstrap, Orchestration & WebSocket Routing
 */

import { state, actions, registerActions, resetSessionScopedState } from "./state.js";
import * as api from "./api.js";
import { showToast, confirmDialog } from "./utils.js";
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

    deck.updateStageIframe();
    api.connectSessionWs(sessionId, handleSessionWsMessage);
    views.renderInteractionGraph();
  } catch (err) {
    console.error(`Error selecting session ${sessionId}:`, err);
    showToast(`Failed to load council: ${err.message}`, "error");
  }
}

export async function loadSeats() {
  if (!state.currentSessionId) return;
  try {
    state.seats = await api.getSeats(state.currentSessionId);
    deck.renderSeatsRoster();
    deck.renderMentionTargetOptions();
    chrome.updateHeaderTelemetry();
  } catch (err) {
    console.error("Failed to load seats:", err);
  }
}

export async function loadEvents() {
  if (!state.currentSessionId) return;
  try {
    state.events = await api.getEvents(state.currentSessionId, { limit: 300 });
    deck.renderBoardFeed();
    views.updateTimelineSlider();
    const lastWave = [...state.events].reverse().find((e) => e.wave_id)?.wave_id;
    if (lastWave) {
      const waveEl = document.getElementById("current-wave-number");
      if (waveEl) waveEl.textContent = `#${lastWave}`;
    }
  } catch (err) {
    console.error("Failed to load events:", err);
  }
}

export async function loadSessionStats() {
  if (!state.currentSessionId) return;
  try {
    state.sessionStats = await api.getSessionStats(state.currentSessionId);
    chrome.updateHeaderTelemetry();
  } catch (err) {
    console.warn("Failed to load session stats:", err);
  }
}

export async function loadSharedTree() {
  if (!state.currentSessionId) return;
  try {
    const [tree, tools] = await Promise.all([
      api.getSharedTree(state.currentSessionId),
      api.getSharedTools(state.currentSessionId).catch(() => null),
    ]);
    state.sharedTools = tools;
    deck.renderSharedTree(tree);
  } catch (err) {
    console.error("Failed to load shared tree:", err);
  }
}

export async function loadGitLog() {
  if (!state.currentSessionId) return;
  try {
    const commits = await api.getGitLog(state.currentSessionId);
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
  if (!state.currentSessionId) return;
  try {
    const [pending, audit] = await Promise.all([
      api.getPendingFirewall(state.currentSessionId),
      api.getFirewallAudit(state.currentSessionId),
    ]);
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
  if (!state.currentSessionId) return;
  try {
    await api.resolveHandoff(state.currentSessionId, { action, note });
    chrome.closeAllModals();
    await loadSessions();
    await selectSession(state.currentSessionId);
    chrome.renderMutationBadge({
      type: action === "accept" ? "control" : "add",
      text: `Handoff resolved: ${action.toUpperCase()}${note ? ` ("${note}")` : ""}`,
    });
    showToast(
      action === "accept" ? "Council accepted and archived." : "Council reopened with note.",
      "success"
    );
  } catch (err) {
    showToast(`Failed to resolve handoff: ${err.message}`, "error");
  }
}

export async function hotRemoveSeat(seatId) {
  if (!state.currentSessionId || !seatId) return;
  const ok = await confirmDialog({
    title: "Retire Seat",
    message: `Retire seat '${seatId}' from this council? Its private workspace will be preserved, and remaining seats will be notified.`,
    confirmLabel: "Retire Seat",
    tone: "danger",
  });
  if (!ok) return;

  try {
    await api.hotRemoveSeat(state.currentSessionId, seatId, "Observer manual retirement");
    await loadSeats();
    chrome.renderMutationBadge({
      type: "remove",
      text: `Retired seat: ${seatId}`,
    });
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
  deck.renderMentionTargetOptions();
}

function applySessionStatusUpdate(msg) {
  const targetSid = msg.session_id || state.currentSessionId;
  const sMatch = state.sessions.find((s) => s.id === targetSid);
  const nextStatus = msg.status || msg.type;
  if (sMatch && nextStatus) sMatch.status = nextStatus;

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
        if (msg.event.event_type === "TOOL_RESULT" || msg.event.event_type === "GIT_COMMIT") {
          loadSharedTree();
        }
      }
      break;

    case "STAGE_RELOAD":
      deck.reloadStageIframe();
      loadSharedTree();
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

    case "FIREWALL_RESOLVED":
      loadPendingFirewall();
      break;

    case "SEAT_STATE":
      deck.updateSeatState(msg.seat_id, msg.state, msg.total_cost_usd);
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
        text:
          msg.type === "SEAT_JOINED"
            ? `Seat '${msg.display_name || msg.seat_id}' joined`
            : `Seat '${msg.seat_id}' retired`,
      });
      break;

    default:
      break;
  }
}

// ============================================================================
// Register Shared Actions & Boot Application
// ============================================================================

registerActions({
  switchView,
  openStudioView,
  loadSessions,
  loadModelsCatalog,
  loadArenas,
  selectSession,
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
  openMindDrawer: chrome.openMindDrawer,
  closeMindDrawer: chrome.closeMindDrawer,
  refreshMindDrawerContent: chrome.refreshMindDrawerContent,
  openModal: chrome.openModal,
  closeAllModals: chrome.closeAllModals,
  renderStudioSessions: studio.renderStudioSessions,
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
      switchView("deck");
      deck.openSharedFileInDeck(relPath);
    }
  });
}

async function init() {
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
