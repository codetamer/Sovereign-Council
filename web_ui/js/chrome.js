/**
 * Track: chrome (Owner: Phase 2 chrome builder)
 * Owns: #god-bar toolbar, popovers, #coordinator-drawer, #mind-drawer, modals
 */

import { state, actions } from "./state.js";
import * as api from "./api.js";
import {
  escapeHtml,
  formatTime,
  formatCurrency,
  getSeatColor,
  getAvatarEmoji,
  renderMarkdown,
  stripAnsi,
  showToast,
  activateModalFocus,
  releaseModalFocus,
} from "./utils.js";

const MANAGED_MODALS = [
  "arenas-modal",
  "new-session-modal",
  "fork-modal",
  "hot-add-seat-modal",
  "reopen-council-modal",
  "openai-oauth-modal",
];

const FALLBACK_MODELS_BY_PROVIDER = {
  ollama: [
    "glm-5.3",
    "deepseek-v4.1-flash",
    "kimi-k3.1-pro",
    "gemma4:31b",
    "mistral-large-4",
    "muse-spark-open",
  ],
  openai_oauth: [
    "gpt-6.3-astra",
    "gpt-6.2-sol",
    "gpt-6.1-sol",
    "gpt-6-luna",
    "gpt-5.3-codex",
  ],
  anthropic: ["claude-3-7-sonnet-latest", "claude-3-5-haiku-latest"],
  openai: ["gpt-4o", "gpt-4o-mini", "o3-mini"],
  deepseek: ["deepseek-reasoner", "deepseek-chat"],
  gemini: ["gemini-2.5-pro", "gemini-2.5-flash"],
  openrouter: ["anthropic/claude-3.7-sonnet", "openai/gpt-4o"],
};

let initialized = false;
let isLoadingHistory = false;
let selectedPrivateFilePath = null;

// ============================================================================
// Internal Helpers
// ============================================================================

function statusDotClass(status) {
  const s = String(status || "").toUpperCase();
  if (s === "RUNNING") return "running";
  if (s === "QUIET_PARKED") return "quiet";
  if (s === "AWAITING_REVIEW" || s === "CLOSING_WINDOW") return "review";
  if (s === "COMPLETED" || s === "ARCHIVED") return "completed";
  return "paused";
}

function formatBudgetShort(usd) {
  const num = Number(usd || 0);
  return Number.isInteger(num) ? `$${num}` : `$${num.toFixed(2)}`;
}

function closeAllPopovers() {
  const pairs = [
    ["council-switcher-menu", "btn-council-switcher"],
    ["council-more-menu", "btn-more-menu"],
    ["telemetry-popover", "btn-telemetry-popover"],
  ];
  for (const [menuId, btnId] of pairs) {
    const menu = document.getElementById(menuId);
    const btn = document.getElementById(btnId);
    if (menu) menu.hidden = true;
    if (btn) btn.setAttribute("aria-expanded", "false");
  }
}

function togglePopover(menuId, btnId) {
  const menu = document.getElementById(menuId);
  const btn = document.getElementById(btnId);
  if (!menu) return;
  const willOpen = Boolean(menu.hidden);
  closeAllPopovers();
  menu.hidden = !willOpen;
  if (btn) btn.setAttribute("aria-expanded", String(willOpen));
}

function isAnyManagedModalOpen() {
  return MANAGED_MODALS.some((id) =>
    document.getElementById(id)?.classList.contains("open")
  );
}

function updateUnreadCoordBadge(increment = false) {
  const drawer = document.getElementById("coordinator-drawer");
  const badge = document.getElementById("coord-badge");
  if (!badge) return;

  if (drawer?.classList.contains("open")) {
    state.unreadCoordinatorCount = 0;
    badge.hidden = true;
    badge.textContent = "0";
    return;
  }

  if (increment && !isLoadingHistory) {
    state.unreadCoordinatorCount = (state.unreadCoordinatorCount || 0) + 1;
  }

  const count = state.unreadCoordinatorCount || 0;
  badge.hidden = count <= 0;
  badge.textContent = count > 99 ? "99+" : String(count);
}

const TERMINAL_SESSION_STATUSES = ["COMPLETED", "ARCHIVED", "TERMINATED", "FAILED"];
const recentMutationBadgeKeys = new Map();
const recentMilestoneCardKeys = new Map();

function closeModal(modalId) {
  if (!modalId) return;
  if (modalId === "openai-oauth-modal") {
    stopOAuthPolling();
  }
  const modal = document.getElementById(modalId);
  if (modal?.classList.contains("open")) {
    modal.classList.remove("open");
    releaseModalFocus(modal);
  }
}

function syncTelemetryCapsRowVisibility(mode) {
  const capsRow = document.getElementById("telemetry-caps-row");
  const mwLabel = document.getElementById("telemetry-max-waves-label");
  const mwInput = document.getElementById("telemetry-max-waves-input");
  if (capsRow) {
    capsRow.hidden = !(mode === "bounded" || mode === "continuous");
  }
  if (mwLabel) {
    mwLabel.textContent = mode === "continuous" ? "Waves / cycle" : "Max waves";
  }
  if (mwInput) {
    mwInput.placeholder = mode === "continuous" ? "e.g. 5" : "e.g. 6";
  }
}

function applyLifecycleConfigResult(sid, res) {
  if (!res) return;
  const applyFields = (target) => {
    if (!target) return;
    if ("lifecycle_mode" in res) target.lifecycle_mode = res.lifecycle_mode;
    if ("max_waves" in res) target.max_waves = res.max_waves;
    if ("max_waves_per_cycle" in res) target.max_waves_per_cycle = res.max_waves_per_cycle;
    if ("cycle_budget_usd" in res) target.cycle_budget_usd = res.cycle_budget_usd;
    if (res.config) target.config = res.config;
  };
  if (state.currentSession && state.currentSession.id === sid) {
    applyFields(state.currentSession);
  }
  applyFields((state.sessions || []).find((s) => s.id === sid));
  updateHeaderTelemetry();
  actions.updateClosingBanner?.();
  renderCouncilSwitcher();
  actions.renderStudioSessions?.();
}

function scrollCoordStreamToBottom() {
  const stream = document.getElementById("coordinator-chat-stream");
  if (stream) {
    stream.scrollTop = stream.scrollHeight;
  }
}

function getLatestEventSeq() {
  if (!Array.isArray(state.events) || state.events.length === 0) return 1;
  const last = state.events[state.events.length - 1];
  return Number(last?.seq_id || state.events.length || 1);
}

function getLatestWaveId() {
  if (!Array.isArray(state.events) || state.events.length === 0) return 1;
  for (let i = state.events.length - 1; i >= 0; i--) {
    if (state.events[i]?.wave_id) return Number(state.events[i].wave_id);
  }
  return 1;
}

// ============================================================================
// Initialization & Event Wiring
// ============================================================================

export function initChrome() {
  if (initialized) return;
  initialized = true;

  // Brand home -> Architect Studio
  document.getElementById("btn-brand-studio")?.addEventListener("click", () => {
    closeAllPopovers();
    actions.openStudioView?.(true);
  });

  // Segmented navigation tabs
  document.querySelectorAll(".nav-tab[data-view]").forEach((tab) => {
    tab.addEventListener("click", () => {
      closeAllPopovers();
      const targetView = tab.dataset.view;
      if (targetView) actions.switchView?.(targetView);
    });
  });

  // Popover toggles
  document.getElementById("btn-council-switcher")?.addEventListener("click", (e) => {
    e.stopPropagation();
    togglePopover("council-switcher-menu", "btn-council-switcher");
  });

  document.getElementById("btn-more-menu")?.addEventListener("click", (e) => {
    e.stopPropagation();
    togglePopover("council-more-menu", "btn-more-menu");
  });

  document.getElementById("btn-telemetry-popover")?.addEventListener("click", (e) => {
    e.stopPropagation();
    togglePopover("telemetry-popover", "btn-telemetry-popover");
  });

  // Keep clicks inside popovers from closing prematurely unless explicitly handled
  ["council-switcher-menu", "council-more-menu", "telemetry-popover"].forEach((id) => {
    document.getElementById(id)?.addEventListener("click", (e) => {
      e.stopPropagation();
    });
  });

  // Click outside closes all popovers
  document.addEventListener("click", () => {
    closeAllPopovers();
  });

  // Switcher footer actions
  document.getElementById("btn-new-session")?.addEventListener("click", () => {
    closeAllPopovers();
    openModal("new-session-modal");
  });

  document.getElementById("btn-arenas-modal")?.addEventListener("click", () => {
    closeAllPopovers();
    openModal("arenas-modal");
  });

  // More menu actions
  document.getElementById("btn-fork-modal")?.addEventListener("click", () => {
    closeAllPopovers();
    if (!state.currentSessionId) {
      showToast("Select a council before forking its timeline.", "warning");
      return;
    }
    openModal("fork-modal");
  });

  document.getElementById("btn-more-hot-add")?.addEventListener("click", () => {
    closeAllPopovers();
    if (!state.currentSessionId) {
      showToast("Select a council before adding a seat.", "warning");
      return;
    }
    openModal("hot-add-seat-modal");
  });

  document.getElementById("btn-more-stage-popout")?.addEventListener("click", () => {
    closeAllPopovers();
    if (!state.currentSessionId) {
      showToast("Select a council to open its Live Stage.", "warning");
      return;
    }
    window.open(`/stage/${encodeURIComponent(state.currentSessionId)}/`, "_blank", "noopener");
  });

  document.getElementById("btn-more-vault")?.addEventListener("click", () => {
    closeAllPopovers();
    if (!state.currentSessionId) {
      showToast("Select a council first.", "warning");
      return;
    }
    openSecretsVaultModal();
  });

  document.getElementById("vault-secret-injection")?.addEventListener("change", (e) => {
    const val = e.target.value;
    const hWrap = document.getElementById("vault-custom-header-wrap");
    const pWrap = document.getElementById("vault-param-name-wrap");
    if (hWrap) hWrap.hidden = val !== "header_custom";
    if (pWrap) pWrap.hidden = val !== "query_param";
  });

  document.getElementById("btn-vault-save-secret")?.addEventListener("click", async (e) => {
    const btn = e.currentTarget;
    const sid = state.currentSessionId;
    if (!sid) return;
    const name = (document.getElementById("vault-secret-name")?.value || "").trim();
    const value = document.getElementById("vault-secret-value")?.value || "";
    const domainsRaw = document.getElementById("vault-secret-domains")?.value || "";
    const methodsRaw = document.getElementById("vault-secret-methods")?.value || "GET";
    const injection = document.getElementById("vault-secret-injection")?.value || "header_bearer";
    const writePolicy = document.getElementById("vault-secret-write-policy")?.value || "approve";
    const headerName = (document.getElementById("vault-secret-header-name")?.value || "").trim() || null;
    const paramName = (document.getElementById("vault-secret-param-name")?.value || "").trim() || null;
    const seatsRaw = document.getElementById("vault-secret-seats")?.value || "";

    const allowedDomains = domainsRaw.split(",").map((s) => s.trim()).filter(Boolean);
    const allowedMethods = methodsRaw.split(",").map((s) => s.trim().toUpperCase()).filter(Boolean);
    const allowedSeats = seatsRaw.split(",").map((s) => s.trim()).filter(Boolean);

    btn.disabled = true;
    try {
      await api.saveSessionSecret(sid, {
        name,
        value,
        allowed_domains: allowedDomains,
        allowed_methods: allowedMethods,
        injection,
        header_name: headerName,
        param_name: paramName,
        write_policy: writePolicy,
        allowed_seats: allowedSeats,
      });
      const valEl = document.getElementById("vault-secret-value");
      if (valEl) valEl.value = "";
      const nameEl = document.getElementById("vault-secret-name");
      if (nameEl) nameEl.value = "";
      await refreshSecretsVaultList(sid);
      showToast(`Saved secret '${name}' (write-only, 0600).`, "success");
    } catch (err) {
      showToast(`Failed to save secret: ${err.message}`, "error");
    } finally {
      btn.disabled = false;
    }
  });

  document.getElementById("vault-secrets-list")?.addEventListener("click", async (e) => {
    const delBtn = e.target.closest("[data-delete-secret]");
    if (!delBtn) return;
    const sid = state.currentSessionId;
    const name = delBtn.dataset.deleteSecret;
    if (!sid || !name) return;
    try {
      await api.deleteSessionSecret(sid, name);
      await refreshSecretsVaultList(sid);
      showToast(`Deleted secret '${name}'.`, "success");
    } catch (err) {
      showToast(`Delete failed: ${err.message}`, "error");
    }
  });

  document.getElementById("btn-more-browser")?.addEventListener("click", () => {
    closeAllPopovers();
    if (!state.currentSessionId) {
      showToast("Select a council first.", "warning");
      return;
    }
    openBrowserProfileModal();
  });

  document.getElementById("btn-browser-open-handoff")?.addEventListener("click", async (e) => {
    const btn = e.currentTarget;
    const sid = state.currentSessionId;
    if (!sid) return;
    const urlInput = document.getElementById("browser-handoff-url");
    const url = (urlInput?.value || "").trim() || null;
    btn.disabled = true;
    try {
      const status = await api.openBrowserHandoff(sid, { url });
      renderBrowserProfileStatus(status);
      showToast("Visible browser opened — sign in, then click Save & Close.", "info");
    } catch (err) {
      showToast(`Could not open browser: ${err.message}`, "error");
    } finally {
      btn.disabled = false;
    }
  });

  document.getElementById("btn-browser-save-handoff")?.addEventListener("click", async (e) => {
    const btn = e.currentTarget;
    const sid = state.currentSessionId;
    if (!sid) return;
    btn.disabled = true;
    try {
      const status = await api.saveBrowserHandoff(sid);
      renderBrowserProfileStatus(status);
      showToast("Browser auth profile saved & loaded for headless seats.", "success");
    } catch (err) {
      showToast(`Save failed: ${err.message}`, "error");
    } finally {
      btn.disabled = false;
    }
  });

  document.getElementById("btn-browser-cancel-handoff")?.addEventListener("click", async (e) => {
    const btn = e.currentTarget;
    const sid = state.currentSessionId;
    if (!sid) return;
    btn.disabled = true;
    try {
      const status = await api.cancelBrowserHandoff(sid);
      renderBrowserProfileStatus(status);
      showToast("Visible browser closed without saving.", "info");
    } catch (err) {
      showToast(`Cancel failed: ${err.message}`, "error");
    } finally {
      btn.disabled = false;
    }
  });

  document.getElementById("btn-browser-clear-profile")?.addEventListener("click", async () => {
    const sid = state.currentSessionId;
    if (!sid) return;
    try {
      const status = await api.clearBrowserProfile(sid);
      renderBrowserProfileStatus(status);
      showToast("Saved browser auth profile cleared.", "success");
    } catch (err) {
      showToast(`Clear failed: ${err.message}`, "error");
    }
  });

  document.getElementById("btn-more-delete")?.addEventListener("click", () => {
    closeAllPopovers();
    if (!state.currentSessionId) {
      showToast("Select a council to delete.", "warning");
      return;
    }
    actions.deleteSession?.(state.currentSessionId, {
      title: state.currentSession?.title,
      status: state.currentSession?.status,
    });
  });

  // Firewall deep link inside telemetry popover
  document.getElementById("firewall-pill")?.addEventListener("click", () => {
    closeAllPopovers();
    actions.switchView?.("firewall");
  });

  // Transport controls: Play / Pause & Step
  document.getElementById("btn-play-pause")?.addEventListener("click", handlePlayPauseClick);
  document.getElementById("btn-step")?.addEventListener("click", handleStepClick);

  // Coordinator Drawer wiring
  document.getElementById("btn-coordinator-toggle")?.addEventListener("click", () => {
    closeAllPopovers();
    const drawer = document.getElementById("coordinator-drawer");
    if (drawer?.classList.contains("open")) {
      closeCoordinatorDrawer();
    } else {
      openCoordinatorDrawer();
    }
  });

  document.getElementById("btn-close-coordinator")?.addEventListener("click", closeCoordinatorDrawer);
  document.getElementById("coordinator-drawer-overlay")?.addEventListener("click", closeCoordinatorDrawer);
  document.getElementById("btn-coord-history-refresh")?.addEventListener("click", () => {
    loadCoordinatorHistory();
  });
  document.getElementById("new-session-lifecycle")?.addEventListener("change", (e) => {
    const capsRow = document.getElementById("new-session-caps-row");
    if (!capsRow) return;
    const mode = e.target.value;
    capsRow.hidden = !(mode === "bounded" || mode === "continuous");
  });
  initOpenAIOAuthUI();

  document.getElementById("coord-thinking-select")?.addEventListener("change", async (e) => {
    const level = e.target.value || "high";
    try {
      const res = await api.updateCoordinatorConfig({ thinking_level: level });
      state.coordinatorInfo = {
        ...(state.coordinatorInfo || {}),
        provider: res.provider || state.coordinatorInfo?.provider || "ollama",
        model_id: res.model_id || state.coordinatorInfo?.model_id || "glm-5.3",
        thinking_level: res.thinking_level || level,
      };
      updateCoordinatorIdentityUI();
      showToast(`Coordinator thinking set to ${state.coordinatorInfo.thinking_level}`, "success", 2000);
    } catch (err) {
      showToast(`Failed updating Coordinator thinking level: ${err.message}`, "error");
      updateCoordinatorIdentityUI();
    }
  });

  document.getElementById("btn-send-coordinator")?.addEventListener("click", submitCoordinatorInput);
  document.getElementById("coordinator-input")?.addEventListener("keydown", (e) => {
    if ((e.metaKey || e.ctrlKey) && e.key === "Enter") {
      e.preventDefault();
      submitCoordinatorInput();
    }
  });

  document.querySelectorAll(".quick-prompt-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      const prompt = btn.dataset.prompt || btn.textContent?.trim() || "";
      const input = document.getElementById("coordinator-input");
      if (input && prompt) {
        input.value = prompt;
        input.focus();
      }
    });
  });

  // Mind Drawer wiring
  document.getElementById("btn-close-drawer")?.addEventListener("click", closeMindDrawer);
  document.getElementById("mind-drawer-overlay")?.addEventListener("click", closeMindDrawer);

  document.querySelectorAll(".drawer-tab[data-dtab]").forEach((tab) => {
    tab.addEventListener("click", () => {
      const nextTab = tab.dataset.dtab;
      if (!nextTab) return;
      state.activeDrawerTab = nextTab;
      syncMindDrawerTabs(nextTab);
    });
  });

  document.getElementById("btn-refresh-private-files")?.addEventListener("click", () => {
    refreshMindDrawerContent();
  });

  document.getElementById("btn-send-dm")?.addEventListener("click", submitSeatDm);
  document.getElementById("dm-input-text")?.addEventListener("keydown", (e) => {
    if ((e.metaKey || e.ctrlKey) && e.key === "Enter") {
      e.preventDefault();
      submitSeatDm();
    }
  });

  // Modal close buttons & backdrop clicks (excluding #confirm-modal managed by utils.js)
  document.querySelectorAll(".modal-close-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      const targetId = btn.dataset.modal;
      if (targetId) {
        closeModal(targetId);
      } else {
        closeAllModals();
      }
    });
  });

  MANAGED_MODALS.forEach((modalId) => {
    const backdrop = document.getElementById(modalId);
    backdrop?.addEventListener("click", (e) => {
      if (e.target === backdrop) {
        closeModal(modalId);
      }
    });
  });

  // Modal confirm buttons
  document.getElementById("btn-confirm-create-session")?.addEventListener("click", handleCreateSession);
  document.getElementById("btn-confirm-fork")?.addEventListener("click", handleForkSession);
  document.getElementById("btn-confirm-hot-add-seat")?.addEventListener("click", handleHotAddSeat);
  document.getElementById("btn-confirm-reopen")?.addEventListener("click", handleReopenCouncil);

  // Hot-add provider sync
  document.getElementById("hot-add-provider")?.addEventListener("change", (e) => {
    syncHotAddModelOptions(e.target.value, true);
  });

  // Live council thinking-level control
  document.getElementById("council-thinking-select")?.addEventListener("change", async (e) => {
    const sid = state.currentSessionId;
    const level = e.target.value || "auto";
    if (!sid) return;
    e.target.disabled = true;
    try {
      await api.setThinkingLevel(sid, { thinking_level: level });
      if (state.currentSession) {
        state.currentSession.config = { ...(state.currentSession.config || {}), thinking_level: level };
      }
      showToast(`Thinking level set to ${level.toUpperCase()}`, "success");
    } catch (err) {
      showToast(`Failed to update thinking level: ${err.message}`, "error");
      updateHeaderTelemetry();
    } finally {
      e.target.disabled = false;
    }
  });

  // Live council max_tool_steps_per_turn control inside telemetry popover
  document.getElementById("telemetry-tool-steps-input")?.addEventListener("change", async (e) => {
    const sid = state.currentSessionId;
    if (!sid) return;
    const raw = Number(e.target.value || 32);
    const steps = Math.max(4, Math.min(64, Math.round(raw)));
    e.target.value = String(steps);
    e.target.disabled = true;
    try {
      const res = await api.updateSessionConfig(sid, { max_tool_steps_per_turn: steps });
      if (state.currentSession) {
        state.currentSession.config = res?.config || {
          ...(state.currentSession.config || {}),
          max_tool_steps_per_turn: steps,
        };
      }
      showToast(`Max tool steps/turn set to ${steps}`, "success");
    } catch (err) {
      showToast(`Failed to update max tool steps: ${err.message}`, "error");
      updateHeaderTelemetry();
    } finally {
      e.target.disabled = false;
    }
  });

  // Live council lifecycle_mode & cycle caps controls inside telemetry popover
  document.getElementById("telemetry-lifecycle-select")?.addEventListener("change", (e) => {
    syncTelemetryCapsRowVisibility(e.target.value);
  });

  document.getElementById("btn-telemetry-apply-lifecycle")?.addEventListener("click", async (e) => {
    const sid = state.currentSessionId;
    if (!sid) return;
    const modeSel = document.getElementById("telemetry-lifecycle-select");
    const mwEl = document.getElementById("telemetry-max-waves-input");
    const cbEl = document.getElementById("telemetry-cycle-budget-input");
    const btn = e.currentTarget;
    const mode = modeSel?.value || "";
    if (!mode) {
      showToast("Choose a lifecycle mode (Mission, Continuous, or Bounded).", "warning");
      modeSel?.focus();
      return;
    }

    const rawMw = Number.parseInt(mwEl?.value || "", 10);
    const rawCb = Number.parseFloat(cbEl?.value || "");
    const prevMode = String(state.currentSession?.lifecycle_mode || "");
    const payload = { lifecycle_mode: mode };

    if (mode === "mission") {
      payload.clear_cycle_caps = true;
    } else if (mode === "bounded") {
      if (prevMode && prevMode !== "bounded") {
        payload.clear_cycle_caps = true;
      }
      if (Number.isFinite(rawMw) && rawMw >= 1) payload.max_waves = rawMw;
      if (Number.isFinite(rawCb) && rawCb > 0) payload.cycle_budget_usd = rawCb;
      if (!payload.max_waves && !payload.cycle_budget_usd) {
        showToast("Bounded mode requires at least Max Waves or Cycle Budget ($).", "warning");
        mwEl?.focus();
        return;
      }
    } else if (mode === "continuous") {
      if (prevMode && prevMode !== "continuous") {
        payload.clear_cycle_caps = true;
      } else if (!Number.isFinite(rawMw) && !Number.isFinite(rawCb)) {
        payload.clear_cycle_caps = true;
      }
      if (Number.isFinite(rawMw) && rawMw >= 1) payload.max_waves_per_cycle = rawMw;
      if (Number.isFinite(rawCb) && rawCb > 0) payload.cycle_budget_usd = rawCb;
    }

    btn.disabled = true;
    try {
      const res = await api.updateSessionConfig(sid, payload);
      applyLifecycleConfigResult(sid, res);
      showToast(`Lifecycle updated to ${mode}`, "success");
    } catch (err) {
      showToast(`Failed to update lifecycle mode: ${err.message}`, "error");
    } finally {
      btn.disabled = false;
    }
  });

  document.getElementById("btn-telemetry-clear-caps")?.addEventListener("click", async (e) => {
    const sid = state.currentSessionId;
    if (!sid) return;
    const btn = e.currentTarget;
    btn.disabled = true;
    try {
      const res = await api.updateSessionConfig(sid, { clear_cycle_caps: true });
      applyLifecycleConfigResult(sid, res);
      showToast("Cycle caps cleared", "success");
    } catch (err) {
      showToast(`Failed to clear caps: ${err.message}`, "error");
    } finally {
      btn.disabled = false;
    }
  });

  // Global keyboard shortcuts: Cmd/Ctrl + K & Escape
  document.addEventListener("keydown", (e) => {
    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
      e.preventDefault();
      closeAllPopovers();
      const coordDrawer = document.getElementById("coordinator-drawer");
      if (coordDrawer?.classList.contains("open")) {
        closeCoordinatorDrawer();
      } else {
        openCoordinatorDrawer();
      }
      return;
    }

    if (e.key === "Escape") {
      if (document.getElementById("confirm-modal")?.classList.contains("open")) {
        return;
      }
      if (isAnyManagedModalOpen()) {
        e.preventDefault();
        closeAllModals();
        return;
      }
      const anyPopoverOpen = [
        "council-switcher-menu",
        "council-more-menu",
        "telemetry-popover",
      ].some((id) => !document.getElementById(id)?.hidden);
      if (anyPopoverOpen) {
        e.preventDefault();
        closeAllPopovers();
        return;
      }
      if (document.getElementById("mind-drawer")?.classList.contains("open")) {
        e.preventDefault();
        closeMindDrawer();
        return;
      }
      if (document.getElementById("coordinator-drawer")?.classList.contains("open")) {
        e.preventDefault();
        closeCoordinatorDrawer();
      }
    }
  });

  updateToolbarForView(state.activeView || "studio");
  updateCoordinatorIdentityUI();
}

// ============================================================================
// Toolbar, Switcher & Telemetry
// ============================================================================

export function updateToolbarForView(viewName) {
  closeAllPopovers();
  const isCouncilView = Boolean(viewName && viewName !== "studio");
  const councilGroup = document.getElementById("toolbar-council-group");
  if (councilGroup) {
    councilGroup.hidden = !isCouncilView;
  }

  const session = state.currentSession;
  const status = String(session?.status || "PAUSED").toUpperCase();
  const isRunning = status === "RUNNING";
  const isCompleted = TERMINAL_SESSION_STATUSES.includes(status);
  const isAwaitingReview = status === "AWAITING_REVIEW";
  const transportDisabled = !state.currentSessionId || isCompleted || isAwaitingReview;

  const playPauseBtn = document.getElementById("btn-play-pause");
  if (playPauseBtn) {
    playPauseBtn.dataset.running = String(isRunning);
    playPauseBtn.classList.toggle("is-running", isRunning);
    playPauseBtn.disabled = transportDisabled;
    playPauseBtn.title = isAwaitingReview
      ? "Council awaiting review — Accept or Reopen to continue"
      : isCompleted
        ? "Council has ended"
        : isRunning
          ? "Pause Autonomous Loop"
          : "Resume Autonomous Loop";

    const iconEl = playPauseBtn.querySelector(".play-pause-icon");
    const labelEl = playPauseBtn.querySelector(".play-pause-label");
    if (iconEl) iconEl.textContent = isRunning ? "⏸" : "▶";
    if (labelEl) labelEl.textContent = isRunning ? "Pause" : "Play";
  }

  const stepBtn = document.getElementById("btn-step");
  if (stepBtn) {
    stepBtn.disabled = !state.currentSessionId || isRunning || isCompleted || isAwaitingReview;
    stepBtn.title = isAwaitingReview
      ? "Council awaiting review — Accept or Reopen to continue"
      : isCompleted
        ? "Council has ended"
        : "Step 1 Wave";
  }

  const forkItem = document.getElementById("btn-fork-modal");
  const hotAddItem = document.getElementById("btn-more-hot-add");
  const stageItem = document.getElementById("btn-more-stage-popout");
  const browserItem = document.getElementById("btn-more-browser");
  const vaultItem = document.getElementById("btn-more-vault");
  const deleteItem = document.getElementById("btn-more-delete");
  if (forkItem) forkItem.disabled = !state.currentSessionId;
  if (hotAddItem) hotAddItem.disabled = !state.currentSessionId || isCompleted || isAwaitingReview;
  if (stageItem) stageItem.disabled = !state.currentSessionId;
  if (browserItem) browserItem.disabled = !state.currentSessionId;
  if (vaultItem) vaultItem.disabled = !state.currentSessionId;
  if (deleteItem) deleteItem.disabled = !state.currentSessionId;

  const rosterHotAddBtn = document.getElementById("btn-hot-add-seat-trigger");
  if (rosterHotAddBtn) {
    rosterHotAddBtn.disabled = !state.currentSessionId || isCompleted || isAwaitingReview;
    rosterHotAddBtn.title = isAwaitingReview
      ? "Council awaiting review — Reopen to add seats"
      : isCompleted
        ? "Council has ended"
        : "Hot-add seat";
  }

  const coordDot = document.getElementById("coord-status-dot");
  const dormancyPill = document.getElementById("god-coord-dormancy");
  if (coordDot) {
    coordDot.className = `status-dot ${state.coordinatorBusy ? "review" : "completed"}`;
  }
  if (dormancyPill) {
    dormancyPill.textContent = state.coordinatorBusy ? "Working" : "Idle";
    dormancyPill.classList.toggle("is-working", Boolean(state.coordinatorBusy));
  }
}

export function renderCouncilSwitcher() {
  const labelEl = document.getElementById("current-council-label");
  const switcherDot = document.querySelector("#btn-council-switcher .switcher-dot");

  if (state.currentSession) {
    if (labelEl) labelEl.textContent = state.currentSession.title || state.currentSession.id;
    if (switcherDot) {
      switcherDot.className = `switcher-dot status-dot ${statusDotClass(state.currentSession.status)}`;
    }
  } else {
    const matched = (state.sessions || []).find((s) => s.id === state.currentSessionId);
    if (labelEl) labelEl.textContent = matched ? matched.title || matched.id : "Select Council";
    if (switcherDot) {
      switcherDot.className = `switcher-dot status-dot ${statusDotClass(matched?.status || "PAUSED")}`;
    }
  }

  const buckets = {
    active: [],
    review: [],
    quiet: [],
    paused: [],
    archived: [],
  };

  for (const s of state.sessions || []) {
    const st = String(s.status || "PAUSED").toUpperCase();
    if (st === "RUNNING") {
      buckets.active.push(s);
    } else if (st === "QUIET_PARKED") {
      buckets.quiet.push(s);
    } else if (st === "AWAITING_REVIEW" || st === "CLOSING_WINDOW") {
      buckets.review.push(s);
    } else if (st === "COMPLETED" || st === "ARCHIVED" || st === "FAILED" || st === "TERMINATED") {
      buckets.archived.push(s);
    } else {
      buckets.paused.push(s);
    }
  }

  const renderBucket = (containerId, items, emptyLabel) => {
    const el = document.getElementById(containerId);
    if (!el) return;
    el.innerHTML = "";
    if (!items.length) {
      const empty = document.createElement("div");
      empty.className = "switcher-empty";
      empty.textContent = emptyLabel;
      el.appendChild(empty);
      return;
    }

    for (const s of items) {
      const isSelected = s.id === state.currentSessionId;
      const isArchivedBucket = containerId === "switcher-archived-list";
      const row = document.createElement("div");
      row.className = `switcher-item-row`;
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = `switcher-item${isSelected ? " active" : ""}`;
      const seatCount = s.seat_count ?? (Array.isArray(s.seats) ? s.seats.length : 0);
      const costStr = formatCurrency(s.total_cost_usd || 0, 2);
      const modeTag = s.lifecycle_mode ? ` · ${s.lifecycle_mode}` : "";

      btn.innerHTML = `
        <span class="status-dot ${statusDotClass(s.status)}"></span>
        <span class="switcher-item-body">
          <span class="switcher-item-title">${escapeHtml(s.title || s.id)}</span>
          <span class="switcher-item-meta mono-num">${escapeHtml(s.id)}${escapeHtml(modeTag)} · ${seatCount} ${seatCount === 1 ? "seat" : "seats"} · ${costStr}</span>
        </span>
        ${isSelected ? '<span class="switcher-item-check" aria-hidden="true">✓</span>' : ""}
      `;
      btn.addEventListener("click", () => {
        closeAllPopovers();
        actions.selectSession?.(s.id);
      });
      row.appendChild(btn);

      if (isArchivedBucket) {
        const delBtn = document.createElement("button");
        delBtn.type = "button";
        delBtn.className = "switcher-item-delete";
        delBtn.title = `Delete ${s.title || s.id}`;
        delBtn.setAttribute("aria-label", `Delete council ${s.title || s.id}`);
        delBtn.innerHTML = `<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><polyline points="3 6 5 6 21 6"/><path d="M19 6l-1 14a2 2 0 0 1-2 2H8a2 2 0 0 1-2-2L5 6"/><path d="M10 11v6"/><path d="M14 11v6"/><path d="M9 6V4a1 1 0 0 1 1-1h4a1 1 0 0 1 1 1v2"/></svg>`;
        delBtn.addEventListener("click", (e) => {
          e.stopPropagation();
          closeAllPopovers();
          actions.deleteSession?.(s.id, { title: s.title, status: s.status });
        });
        row.appendChild(delBtn);
      }

      el.appendChild(row);
    }
  };

  renderBucket("switcher-active-list", buckets.active, "No active councils");
  renderBucket("switcher-review-list", buckets.review, "None awaiting review");
  renderBucket("switcher-quiet-list", buckets.quiet, "None idle & synced");
  renderBucket("switcher-paused-list", buckets.paused, "No paused councils");
  renderBucket("switcher-archived-list", buckets.archived, "No archived councils");
}

export function updateHeaderTelemetry() {
  const session = state.currentSession;
  const stats = state.sessionStats;

  const totalCost = Number(stats?.total_cost_usd ?? session?.total_cost_usd ?? 0);
  const budgetLimit = Number(stats?.budget_limit_usd ?? session?.budget_limit_usd ?? 10);
  const status = String(stats?.status ?? session?.status ?? "ARCHITECT").toUpperCase();

  const liveSpendEl = document.getElementById("live-spend-val");
  const budgetLimitEl = document.getElementById("budget-limit-val");
  const spendDetailEl = document.getElementById("telemetry-spend-detail");
  const spendBarFill = document.getElementById("spend-bar-fill");

  if (liveSpendEl) liveSpendEl.textContent = formatCurrency(totalCost, 2);
  if (budgetLimitEl) budgetLimitEl.textContent = formatBudgetShort(budgetLimit);
  if (spendDetailEl) {
    spendDetailEl.textContent = `${formatCurrency(totalCost, 3)} / ${formatCurrency(budgetLimit, 2)}`;
  }

  if (spendBarFill) {
    const pct = Math.min(100, Math.max(0, (totalCost / Math.max(0.01, budgetLimit)) * 100));
    spendBarFill.style.width = `${pct.toFixed(1)}%`;
    spendBarFill.classList.toggle("is-warn", pct >= 75 && pct < 92);
    spendBarFill.classList.toggle("is-danger", pct >= 92);
  }

  const statusTextEl = document.getElementById("session-status-text");
  const statusPillDot = document.querySelector("#session-status-pill .status-dot");
  if (statusTextEl) {
    statusTextEl.textContent = status === "QUIET_PARKED" ? "Idle & Synced · $0" : status;
    statusTextEl.title = status;
  }
  if (statusPillDot) statusPillDot.className = `status-dot ${statusDotClass(status)}`;

  // Sandbox & execution indicator
  const activeExecuting =
    Number(stats?.active_executing_seats || 0) ||
    (state.seats || []).filter((s) => s.state === "EXECUTING" || s.state === "THINKING").length;
  const isRunning = status === "RUNNING";
  const bwrapDot = document.getElementById("bwrap-indicator");
  const sandboxText = document.getElementById("telemetry-sandbox-text");

  if (bwrapDot) {
    bwrapDot.classList.toggle("active", isRunning || activeExecuting > 0);
  }
  if (sandboxText) {
    if (activeExecuting > 0) {
      sandboxText.textContent = `Active (${activeExecuting} seat${activeExecuting > 1 ? "s" : ""})`;
    } else if (isRunning) {
      sandboxText.textContent = "Sandboxed (Live)";
    } else {
      sandboxText.textContent = "Idle";
    }
  }

  // Tokens & Wave
  const inTok = Number(stats?.total_input_tokens || 0);
  const cachedTok = Number(stats?.total_cached_tokens || 0);
  const outTok = Number(stats?.total_output_tokens || 0);
  const tokensTextEl = document.getElementById("telemetry-tokens-text");
  if (tokensTextEl) {
    tokensTextEl.textContent = `${inTok.toLocaleString()} / ${cachedTok.toLocaleString()} / ${outTok.toLocaleString()}`;
  }

  const waveTextEl = document.getElementById("telemetry-wave-text");
  if (waveTextEl) {
    waveTextEl.textContent = `#${getLatestWaveId()}`;
  }

  const thinkingSelect = document.getElementById("council-thinking-select");
  if (thinkingSelect) {
    const lvl = String(session?.config?.thinking_level || "auto").toLowerCase();
    const valid = ["auto", "off", "low", "medium", "high", "xhigh"].includes(lvl) ? lvl : "auto";
    thinkingSelect.value = valid;
    thinkingSelect.disabled = !session || TERMINAL_SESSION_STATUSES.includes(status);
  }

  const stepsInput = document.getElementById("telemetry-tool-steps-input");
  if (stepsInput) {
    const rawSteps = Number(session?.config?.max_tool_steps_per_turn || 32);
    const clampedSteps = Number.isFinite(rawSteps) ? Math.max(4, Math.min(64, Math.round(rawSteps))) : 32;
    stepsInput.value = String(clampedSteps);
    stepsInput.disabled = !session || TERMINAL_SESSION_STATUSES.includes(status);
  }

  const isDisabledSession = !session || TERMINAL_SESSION_STATUSES.includes(status);
  const lcSelect = document.getElementById("telemetry-lifecycle-select");
  const mwInput = document.getElementById("telemetry-max-waves-input");
  const cbInput = document.getElementById("telemetry-cycle-budget-input");
  const applyLcBtn = document.getElementById("btn-telemetry-apply-lifecycle");
  const clearCapsBtn = document.getElementById("btn-telemetry-clear-caps");
  const activeMode = String(session?.lifecycle_mode || "").toLowerCase();
  if (lcSelect) {
    if (document.activeElement !== lcSelect) {
      lcSelect.value = ["mission", "continuous", "bounded"].includes(activeMode) ? activeMode : "";
    }
    lcSelect.disabled = isDisabledSession;
    syncTelemetryCapsRowVisibility(lcSelect.value);
  }
  if (mwInput) {
    if (document.activeElement !== mwInput) {
      const mwVal = activeMode === "continuous" ? session?.max_waves_per_cycle : session?.max_waves;
      mwInput.value = mwVal ? String(mwVal) : "";
    }
    mwInput.disabled = isDisabledSession;
  }
  if (cbInput) {
    if (document.activeElement !== cbInput) {
      cbInput.value = session?.cycle_budget_usd ? String(session.cycle_budget_usd) : "";
    }
    cbInput.disabled = isDisabledSession;
  }
  if (applyLcBtn) applyLcBtn.disabled = isDisabledSession;
  if (clearCapsBtn) {
    const hasCaps = Boolean(session?.max_waves || session?.max_waves_per_cycle || session?.cycle_budget_usd);
    clearCapsBtn.disabled = isDisabledSession || !hasCaps;
  }

  // Firewall pending badge counters
  const pendingCount = Array.isArray(state.pendingFirewall)
    ? state.pendingFirewall.length
    : Number(session?.pending_firewall_count || 0);

  const fwNavBadge = document.getElementById("fw-nav-badge");
  const fwPopBadge = document.getElementById("fw-pending-count");
  if (fwNavBadge) {
    fwNavBadge.hidden = pendingCount <= 0;
    fwNavBadge.textContent = pendingCount > 99 ? "99+" : String(pendingCount);
  }
  if (fwPopBadge) {
    fwPopBadge.textContent = String(pendingCount);
    fwPopBadge.className = `badge ${pendingCount > 0 ? "badge-red" : "badge-dim"}`;
  }

  updateToolbarForView(state.activeView || "studio");
}

async function handlePlayPauseClick() {
  const sid = state.currentSessionId;
  if (!sid) return;
  const btn = document.getElementById("btn-play-pause");
  const currentStatus = String(state.currentSession?.status || "").toUpperCase();
  if (currentStatus === "AWAITING_REVIEW" || TERMINAL_SESSION_STATUSES.includes(currentStatus)) {
    showToast(
      currentStatus === "AWAITING_REVIEW"
        ? "Council is awaiting review. Accept or Reopen from the review banner."
        : `Council is ${currentStatus} and cannot be resumed.`,
      "warning",
      2800
    );
    return;
  }
  const isRunning = currentStatus === "RUNNING";

  if (btn) btn.disabled = true;
  try {
    const res = isRunning ? await api.pauseSession(sid) : await api.resumeSession(sid);
    const nextStatus = String(res?.session_status || (isRunning ? "PAUSED" : "RUNNING")).toUpperCase();
    if (state.currentSession) {
      state.currentSession.status = nextStatus;
    }
    updateHeaderTelemetry();
    renderCouncilSwitcher();
    actions.renderStudioSessions?.();
    if (nextStatus === "AWAITING_REVIEW") {
      showToast("Council is awaiting review — Accept or Reopen to continue.", "warning", 2800);
    } else {
      showToast(nextStatus === "RUNNING" ? "Council resumed" : "Council paused", "info", 2200);
    }
  } catch (err) {
    showToast(`Transport error: ${err.message}`, "error");
  } finally {
    updateHeaderTelemetry();
  }
}

async function handleStepClick() {
  const sid = state.currentSessionId;
  if (!sid) return;
  const btn = document.getElementById("btn-step");
  if (btn) btn.disabled = true;

  try {
    const res = await api.stepSession(sid);
    if (state.currentSession && res?.session_status) {
      state.currentSession.status = res.session_status;
    }
    await Promise.all([
      actions.loadEvents?.(),
      actions.loadSessionStats?.(),
      actions.loadSeats?.(),
    ]);
    showToast("Stepped 1 wave", "success", 2000);
  } catch (err) {
    showToast(`Step failed: ${err.message}`, "error");
  } finally {
    updateHeaderTelemetry();
  }
}

// ============================================================================
// Coordinator Control Plane Drawer
// ============================================================================

export function setCoordinatorActivity(isWorking, activeLabel = "Architecting Council...") {
  state.coordinatorBusy = Boolean(isWorking);

  const toggleBtn = document.getElementById("btn-coordinator-toggle");
  const dot = document.getElementById("coord-status-dot");
  const dormancy = document.getElementById("god-coord-dormancy");
  const drawerDot = document.getElementById("coord-drawer-dot");
  const drawerSub = document.getElementById("coord-drawer-sub");
  const drawerBadge = document.getElementById("coord-drawer-dormancy-badge");

  toggleBtn?.classList.toggle("is-working", state.coordinatorBusy);
  if (dot) dot.className = `status-dot ${state.coordinatorBusy ? "review" : "completed"}`;
  if (dormancy) {
    dormancy.textContent = state.coordinatorBusy ? "Working" : "Idle";
    dormancy.classList.toggle("is-working", state.coordinatorBusy);
  }
  if (drawerDot) {
    drawerDot.className = `status-dot ${state.coordinatorBusy ? "review" : "completed"}`;
  }
  if (drawerSub) {
    if (state.coordinatorBusy) {
      drawerSub.textContent = activeLabel;
    } else {
      updateCoordinatorIdentityUI();
    }
  }
  if (drawerBadge) {
    drawerBadge.textContent = state.coordinatorBusy ? activeLabel : "Idle · 0 tokens";
    drawerBadge.className = `badge ${state.coordinatorBusy ? "badge-amber" : "badge-purple"}`;
  }
}

export function updateCoordinatorIdentityUI() {
  const titleEl = document.getElementById("coord-drawer-title");
  const subEl = document.getElementById("coord-drawer-sub");
  const thinkEl = document.getElementById("coord-thinking-select");
  const info = state.coordinatorInfo || { provider: "ollama", model_id: "glm-5.3", thinking_level: "high" };
  const rawThink = String(info.thinking_level || "high").toLowerCase();
  const validLevels = ["auto", "off", "low", "medium", "high", "xhigh"];
  const thinkLevel = validLevels.includes(rawThink) ? rawThink : "high";
  if (titleEl) {
    titleEl.textContent = "Coordinator";
  }
  if (thinkEl && thinkEl.value !== thinkLevel) {
    thinkEl.value = thinkLevel;
  }
  if (subEl && !state.coordinatorBusy) {
    subEl.textContent = `Idle · Dormant · 0 tokens · ${info.model_id || "glm-5.3"} (${info.provider || "ollama"}) · ${thinkLevel}`;
  }
}

export function openCoordinatorDrawer() {
  actions.clearStudioAutoEnterTimer?.();
  closeAllPopovers();
  closeMindDrawer();
  const overlay = document.getElementById("coordinator-drawer-overlay");
  const drawer = document.getElementById("coordinator-drawer");
  overlay?.classList.add("open");
  drawer?.classList.add("open");
  updateUnreadCoordBadge(false);
  activateModalFocus(drawer, document.getElementById("coordinator-input"));
}

export function closeCoordinatorDrawer() {
  const drawer = document.getElementById("coordinator-drawer");
  document.getElementById("coordinator-drawer-overlay")?.classList.remove("open");
  if (drawer?.classList.contains("open")) {
    drawer.classList.remove("open");
    releaseModalFocus(drawer);
  }
}

function parseHandoffFromHistoryItem(item) {
  if (!item) return null;
  if (item.handoff && typeof item.handoff === "object") {
    return item.handoff;
  }

  const rawContent = String(item.content || "").trim();
  if (!rawContent) return null;

  // Support pure JSON payload if Wave-2 coordinator persists structured handoff JSON
  const strippedPrefix = rawContent.replace(/^\[EXECUTIVE_HANDOFF_CARD\]\s*\n?/, "").trim();
  if (strippedPrefix.startsWith("{")) {
    try {
      const parsed = JSON.parse(strippedPrefix);
      if (parsed && typeof parsed === "object" && (parsed.session_id || parsed.deliverables || parsed.telemetry)) {
        return {
          ...parsed,
          session_id: parsed.session_id || item.active_session_id || "",
        };
      }
    } catch {
      /* Fall through to markdown parser */
    }
  }

  // Parse structured [EXECUTIVE_HANDOFF_CARD] markdown generated by ExecutiveHandoffGenerator
  const isHandoffMd =
    item.role === "system_handoff" ||
    rawContent.startsWith("[EXECUTIVE_HANDOFF_CARD]") ||
    /Executive Handoff Card/i.test(rawContent);
  if (!isHandoffMd) return null;

  const sidMatch = strippedPrefix.match(/Council\s+`([^`]+)`/i);
  const sessionId = sidMatch?.[1] || item.active_session_id || "";
  const statusMatch = strippedPrefix.match(/\*\*Status:\*\*\s*`([^`]+)`/i);
  const objMatch = strippedPrefix.match(/\*\*Objective:\*\*\s*(.+)/i);

  const deliverables = [];
  const rowRegex = /^\|\s*`([^`]+)`\s*\|\s*([\d,]+)\s*B\s*\|\s*\[([^\]]+)\]\(([^)]+)\)\s*\|/gim;
  let m;
  while ((m = rowRegex.exec(strippedPrefix)) !== null) {
    deliverables.push({
      path: m[1],
      size_bytes: Number(String(m[2]).replace(/,/g, "")) || 0,
      basename: m[3],
      clickable_link: m[4],
    });
  }

  const verMatch = strippedPrefix.match(/###\s*🛡️?\s*Verification Status\s*\n+([^\n#]+)/i);
  const verificationStatus = verMatch ? verMatch[1].trim() : "Pending review";

  const minorityNotes = [];
  const notesSecMatch = strippedPrefix.match(
    /###\s*⚖️?\s*Minority & Dissenting Notes\s*\n+([\s\S]*?)(?=\n###\s|\n---|$)/i
  );
  if (notesSecMatch) {
    for (const line of notesSecMatch[1].split("\n")) {
      const bullet = line.trim().match(/^[-*]\s+(.+)$/);
      if (bullet) minorityNotes.push(bullet[1].trim());
    }
  }

  const wavesMatch = strippedPrefix.match(/-\s*\*\*Waves:\*\*\s*(\d+)/i);
  const durMatch = strippedPrefix.match(/-\s*\*\*Duration:\*\*\s*([^\n]+)/i);
  const spendMatch = strippedPrefix.match(/-\s*\*\*Total Spend:\*\*\s*\$([\d.]+)/i);

  return {
    session_id: sessionId,
    status: statusMatch?.[1] || "AWAITING_REVIEW",
    objective: objMatch ? objMatch[1].trim() : "",
    deliverables,
    verification_status: verificationStatus,
    minority_notes: minorityNotes,
    telemetry: {
      waves: wavesMatch ? Number(wavesMatch[1]) : "—",
      duration_formatted: durMatch ? durMatch[1].trim() : "—",
      total_cost_usd: spendMatch ? Number(spendMatch[1]) : 0,
    },
  };
}

export async function loadCoordinatorHistory() {
  const stream = document.getElementById("coordinator-chat-stream");
  if (!stream) return;

  isLoadingHistory = true;
  try {
    const history = await api.getCoordinatorHistory();
    // Preserve welcome card while clearing prior dynamic entries
    const welcomeCard = stream.querySelector(".coord-welcome-card");
    stream.innerHTML = "";
    if (welcomeCard) {
      stream.appendChild(welcomeCard);
    }

    for (const item of history || []) {
      const content = item?.content || "";
      const isHandoffItem =
        item.role === "system_handoff" ||
        Boolean(item.handoff) ||
        (typeof content === "string" && content.trim().startsWith("[EXECUTIVE_HANDOFF_CARD]"));

      if (isHandoffItem) {
        const parsedHandoff = parseHandoffFromHistoryItem(item);
        if (parsedHandoff) {
          renderHandoffCard(parsedHandoff, {
            skipDedup: true,
            skipScroll: true,
          });
        } else {
          const cleanMd = String(content).replace(/^\[EXECUTIVE_HANDOFF_CARD\]\s*\n?/, "");
          renderCoordMessage("coordinator", cleanMd, [], item.created_at, {
            skipDedup: true,
            skipScroll: true,
          });
        }
      } else {
        renderCoordMessage(item.role, content, item.tool_calls || [], item.created_at, {
          skipDedup: true,
          skipScroll: true,
        });
      }

      if (Array.isArray(item.tool_calls)) {
        for (const tc of item.tool_calls) {
          if (tc?.name === "create_council" && tc?.result?.session_id) {
            renderLaunchCard(tc.result, tc.result.session_id, {
              skipDedup: true,
              skipScroll: true,
            });
          }
        }
      }
    }

    scrollCoordStreamToBottom();
  } catch (err) {
    console.warn("Could not load coordinator history:", err);
  } finally {
    isLoadingHistory = false;
  }
}

async function submitCoordinatorInput() {
  if (state.coordinatorBusy) return;
  const input = document.getElementById("coordinator-input");
  const sendBtn = document.getElementById("btn-send-coordinator");
  if (!input) return;

  const text = input.value.trim();
  if (!text) return;

  input.value = "";
  if (sendBtn) sendBtn.disabled = true;
  setCoordinatorActivity(true, "Architecting Council...");

  renderCoordMessage("user", text, [], new Date().toISOString());

  try {
    const res = await api.sendCoordinatorMessage({
      message: text,
      active_session_id: state.currentSessionId || null,
    });

    if (res?.response) {
      renderCoordMessage("coordinator", res.response, res.tool_calls || [], new Date().toISOString());
    }

    if (Array.isArray(res?.launch_cards)) {
      for (const card of res.launch_cards) {
        renderLaunchCard(card, card?.session_id || res.created_session_id || null);
      }
    }

    await actions.loadSessions?.();
  } catch (err) {
    renderCoordMessage(
      "coordinator",
      `**Error:** ${err.message || "Coordinator request failed."}`,
      [],
      new Date().toISOString(),
      { skipDedup: true }
    );
    showToast(`Coordinator error: ${err.message}`, "error");
  } finally {
    setCoordinatorActivity(false);
    if (sendBtn) sendBtn.disabled = false;
    input.focus();
  }
}

export function renderCoordMessage(role, content, toolCalls = [], timestamp = null, options = {}) {
  const stream = document.getElementById("coordinator-chat-stream");
  if (!stream) return;

  const normalizedRole = role === "user" ? "user" : "coordinator";
  const key = String(content || "").trim();

  if (
    !options.skipDedup &&
    normalizedRole === "coordinator" &&
    key &&
    key === state.lastCoordResponseKey &&
    Date.now() - Number(state.lastCoordResponseAt || 0) < 4000
  ) {
    return;
  }

  if (normalizedRole === "coordinator" && key && !options.skipDedup) {
    state.lastCoordResponseKey = key;
    state.lastCoordResponseAt = Date.now();
  }

  const card = document.createElement("div");
  card.className = `coord-msg coord-msg-${normalizedRole}`;

  const timeStr = timestamp ? formatTime(timestamp) : formatTime(new Date().toISOString());
  const roleLabel = normalizedRole === "user" ? "Observer" : "Coordinator";

  let toolsHtml = "";
  if (Array.isArray(toolCalls) && toolCalls.length > 0) {
    const itemsHtml = toolCalls
      .map((tc) => {
        const name = tc?.name || "tool";
        const resObj = tc?.result;
        const isErr =
          (resObj &&
            typeof resObj === "object" &&
            (String(resObj.status || "").toLowerCase() === "error" ||
              Boolean(resObj.error) ||
              (typeof resObj.returncode === "number" && resObj.returncode !== 0))) ||
          false;
        const ok = !isErr;
        return `<div class="coord-tool-pill">
          <span>${escapeHtml(name)}</span>
          <span class="badge ${ok ? "badge-green" : "badge-red"}">${ok ? "ok" : "err"}</span>
        </div>`;
      })
      .join("");
    toolsHtml = `
      <details class="coord-tools-disclosure">
        <summary>▸ ${toolCalls.length} control-plane tool call${toolCalls.length > 1 ? "s" : ""}</summary>
        <div class="coord-tools-list">${itemsHtml}</div>
      </details>
    `;
  }

  card.innerHTML = `
    <div class="coord-msg-header">
      <span class="coord-msg-role">${roleLabel}</span>
      <span class="mono-num">${escapeHtml(timeStr)}</span>
    </div>
    ${renderMarkdown(content || "")}
    ${toolsHtml}
  `;

  stream.appendChild(card);

  if (normalizedRole === "coordinator" && !options.skipDedup) {
    updateUnreadCoordBadge(true);
  }
  if (!options.skipScroll) {
    scrollCoordStreamToBottom();
  }
}

export function renderLaunchCard(cardData, createdSessionId = null, options = {}) {
  const stream = document.getElementById("coordinator-chat-stream");
  if (!stream || !cardData) return;

  const sid = createdSessionId || cardData.session_id || cardData.id || "";
  const cKey = JSON.stringify(cardData);

  if (
    !options.skipDedup &&
    cKey &&
    cKey === state.lastLaunchCardKey &&
    Date.now() - Number(state.lastLaunchCardAt || 0) < 4000
  ) {
    return;
  }
  if (sid && stream.querySelector(`.coord-launch-card[data-session-id="${CSS.escape(sid)}"]`)) {
    return;
  }

  if (!options.skipDedup) {
    state.lastLaunchCardKey = cKey;
    state.lastLaunchCardAt = Date.now();
  }

  const title = cardData.name || cardData.title || sid || "New Council";
  const objective = cardData.objective || "";
  const budget = cardData.budget_usd ?? cardData.budget_limit_usd ?? 10;
  const seats = Array.isArray(cardData.seats) ? cardData.seats : [];

  const card = document.createElement("div");
  card.className = "coord-launch-card";
  if (sid) card.dataset.sessionId = sid;

  const seatsHtml = seats
    .map((s) => {
      const sId = s.id || s.seat_id || s.display_name || "seat";
      const color = getSeatColor(sId);
      const name = s.display_name || sId;
      const model = s.model_id || "";
      const prov = s.provider || "";
      const brief = s.role_brief || "";
      return `
        <div class="launch-seat-row">
          <div class="launch-seat-head">
            <span class="launch-seat-name">
              <span class="status-dot" style="background:${color};"></span>
              <span>${escapeHtml(name)}</span>
            </span>
            <span class="badge badge-dim mono-num">${escapeHtml(prov ? `${prov}/${model}` : model)}</span>
          </div>
          ${brief ? `<div class="launch-seat-brief">${escapeHtml(brief)}</div>` : ""}
        </div>
      `;
    })
    .join("");

  card.innerHTML = `
    <div class="launch-card-top">
      <span class="badge badge-blue">⬡ Council Launched</span>
      <span class="badge badge-dim mono-num">${escapeHtml(sid || "pending")} · ${formatCurrency(budget, 2)} cap</span>
    </div>
    <div class="launch-card-title">${escapeHtml(title)}</div>
    ${objective ? `<div class="launch-card-objective">${escapeHtml(objective)}</div>` : ""}
    ${seatsHtml ? `<div class="launch-seats-list">${seatsHtml}</div>` : ""}
    <div class="launch-card-footer">
      <span class="dim" style="font-size:11px;">Coordinator entered 0-token dormancy</span>
      <button type="button" class="btn btn-primary btn-sm launch-enter-btn" ${sid ? "" : "disabled"}>Enter Council →</button>
    </div>
  `;

  card.querySelector(".launch-enter-btn")?.addEventListener("click", () => {
    if (!sid) return;
    closeCoordinatorDrawer();
    actions.selectSession?.(sid);
  });

  stream.appendChild(card);
  if (!options.skipDedup) {
    updateUnreadCoordBadge(true);
  }
  if (!options.skipScroll) {
    scrollCoordStreamToBottom();
  }
}

export function renderMutationBadge(badgeData) {
  const stream = document.getElementById("coordinator-chat-stream");
  if (!stream || !badgeData) return;

  const rawType = String(badgeData.type_name || badgeData.type || "control").toLowerCase();
  let toneClass = "is-control";
  let icon = "◈";
  if (rawType === "add") {
    toneClass = "is-add";
    icon = "+";
  } else if (rawType === "remove") {
    toneClass = "is-remove";
    icon = "−";
  } else if (rawType === "mention") {
    toneClass = "is-mention";
    icon = "@";
  } else if (rawType === "dm") {
    toneClass = "is-dm";
    icon = "✉";
  }
  const sid = badgeData.session_id || state.currentSessionId || "";
  const text = String(badgeData.text || "Council updated");

  const canonicalAction = badgeData.dedupKey
    ? String(badgeData.dedupKey)
    : `${sid}:${rawType}:${badgeData.seq_id || text.trim()}`;

  const now = Date.now();
  for (const [key, ts] of recentMutationBadgeKeys.entries()) {
    if (now - ts >= 4000) recentMutationBadgeKeys.delete(key);
  }
  if (recentMutationBadgeKeys.has(canonicalAction)) {
    return;
  }
  recentMutationBadgeKeys.set(canonicalAction, now);
  state.lastMutationBadgeKey = canonicalAction;
  state.lastMutationBadgeAt = now;

  const timeStr = badgeData.timestamp ? formatTime(badgeData.timestamp) : formatTime(new Date().toISOString());

  const el = document.createElement("div");
  el.className = `coord-mutation-badge ${toneClass}`;
  el.innerHTML = `
    <span><strong>${icon}</strong> ${escapeHtml(text)}</span>
    <span class="mono-num" style="opacity:0.75;font-size:10.5px;">${escapeHtml(timeStr)}</span>
  `;

  stream.appendChild(el);
  if (rawType === "mention") {
    updateUnreadCoordBadge(true);
  }
  scrollCoordStreamToBottom();
}

async function refreshSecretsVaultList(sid) {
  const listEl = document.getElementById("vault-secrets-list");
  if (!listEl || !sid) return;
  try {
    const res = await api.listSessionSecrets(sid);
    const items = Array.isArray(res?.secrets) ? res.secrets : [];
    if (!items.length) {
      listEl.innerHTML = `<div class="dim" style="font-size:12px;">No secrets stored yet.</div>`;
      return;
    }
    listEl.innerHTML = items
      .map((s) => {
        const domains = (s.allowed_domains || []).join(", ");
        const methods = (s.allowed_methods || []).join("/");
        const seatNote = s.allowed_seats?.length ? ` · seats: ${s.allowed_seats.join(", ")}` : "";
        const wpBadge = s.write_policy === "allow" ? "Auto writes" : "Approve writes";
        return `
          <div class="vault-secret-row">
            <div class="vault-secret-meta">
              <span class="vault-secret-name mono-num">${escapeHtml(s.name)} <span class="badge badge-dim">${escapeHtml(wpBadge)}</span></span>
              <span class="vault-secret-scope mono-num">${escapeHtml(domains)} · ${escapeHtml(methods)}${escapeHtml(seatNote)}</span>
            </div>
            <button type="button" class="btn btn-xs btn-ghost" data-delete-secret="${escapeHtml(s.name)}" aria-label="Delete secret ${escapeHtml(s.name)}">Delete</button>
          </div>
        `;
      })
      .join("");
  } catch (err) {
    listEl.innerHTML = `<div class="dim" style="font-size:12px;">Error loading secrets: ${escapeHtml(err.message)}</div>`;
  }
}

export async function openSecretsVaultModal() {
  const nameEl = document.getElementById("vault-secret-name");
  const valEl = document.getElementById("vault-secret-value");
  const listEl = document.getElementById("vault-secrets-list");
  if (nameEl) nameEl.value = "";
  if (valEl) valEl.value = "";
  if (listEl) listEl.innerHTML = `<div class="dim" style="font-size:12px;">Loading secrets…</div>`;
  openModal("secrets-vault-modal");
  if (state.currentSessionId) {
    await refreshSecretsVaultList(state.currentSessionId);
  }
}

function renderBrowserProfileStatus(status) {
  const box = document.getElementById("browser-profile-status-box");
  const openBtn = document.getElementById("btn-browser-open-handoff");
  const saveBtn = document.getElementById("btn-browser-save-handoff");
  const cancelBtn = document.getElementById("btn-browser-cancel-handoff");
  const clearBtn = document.getElementById("btn-browser-clear-profile");
  if (!box) return;

  const hasProf = Boolean(status?.has_profile);
  const open = Boolean(status?.handoff_open);
  const disp = Boolean(status?.display_available);
  const tabs = Number(status?.total_tabs || 0);
  const ctxs = Number(status?.seat_contexts || 0);

  let html = "";
  if (open) {
    html = `<div><strong>Visible browser is open</strong>${status?.handoff_url ? ` · <code>${escapeHtml(status.handoff_url)}</code>` : ""}</div>`;
  } else if (hasProf) {
    html = `<div><strong>Signed-in profile saved</strong> (${Number(status?.size_bytes || 0).toLocaleString()} B${status?.updated_at ? ` · ${escapeHtml(String(status.updated_at).slice(0, 19).replace("T", " "))} UTC` : ""})</div>`;
  } else {
    html = `<div><strong>Clean / anonymous profile</strong> (no saved cookies or logins)</div>`;
  }
  html += `<div class="dim" style="font-size:11px; margin-top:4px;">${ctxs} seat context(s) · ${tabs} open tab(s) · Display: ${disp ? "Available" : "Headless host (no DISPLAY)"}</div>`;
  box.innerHTML = html;

  if (saveBtn) saveBtn.hidden = !open;
  if (cancelBtn) cancelBtn.hidden = !open;
  if (openBtn) {
    openBtn.textContent = open ? "Focus / Navigate" : "Open Visible Browser";
    openBtn.disabled = !disp && !open;
  }
  if (clearBtn) clearBtn.disabled = !hasProf;
}

export async function openBrowserProfileModal(prefillUrl = null) {
  const urlInput = document.getElementById("browser-handoff-url");
  if (urlInput) urlInput.value = prefillUrl || "";
  openModal("browser-profile-modal");
  const sid = state.currentSessionId;
  if (!sid) return;
  try {
    const status = await api.getBrowserStatus(sid);
    renderBrowserProfileStatus(status);
  } catch (err) {
    const box = document.getElementById("browser-profile-status-box");
    if (box) box.textContent = `Could not load status: ${err.message}`;
  }
}

export function renderBrowserHandoffRequest(payload) {
  const container = document.getElementById("coordinator-petitions-container");
  if (!container || !payload) return;
  const sid = payload.session_id || state.currentSessionId || "";
  const seatId = payload.seat_id || "seat";
  const reason = payload.reason || "Seat requested manual browser sign-in or verification.";
  const targetUrl = payload.url || "";

  const card = document.createElement("div");
  card.className = "petition-card";
  card.innerHTML = `
    <div class="petition-head">
      <span class="badge badge-blue">Browser Handoff · ${escapeHtml(seatId)}</span>
      <span class="mono-num dim">${escapeHtml(sid)}</span>
    </div>
    <div class="petition-summary">${escapeHtml(reason)}</div>
    ${targetUrl ? `<div class="mono-num dim" style="font-size:11px; margin-top:4px; word-break:break-all;">${escapeHtml(targetUrl)}</div>` : ""}
    <div class="petition-actions" style="margin-top:8px;">
      <button type="button" class="btn btn-xs btn-primary btn-open-browser-handoff">Open Browser to Sign In…</button>
    </div>
  `;
  card.querySelector(".btn-open-browser-handoff")?.addEventListener("click", async () => {
    if (sid && sid !== state.currentSessionId) {
      await actions.selectSession?.(sid);
    }
    openBrowserProfileModal(targetUrl || null);
  });
  container.prepend(card);
  updateUnreadCoordBadge(true);
}

export function renderAssistancePetition(petition) {
  const container = document.getElementById("coordinator-petitions-container");
  if (!container || !petition) return;

  const sid = petition.session_id || state.currentSessionId || "";
  const seatId = petition.seat_id || "seat";
  const summary = petition.summary || "Seat requested Observer or Coordinator assistance.";
  const artifacts = Array.isArray(petition.artifact_paths) ? petition.artifact_paths : [];

  const card = document.createElement("div");
  card.className = "petition-card";

  const artifactsHtml = artifacts.length
    ? `<div class="handoff-deliverables">${artifacts
        .map((p) => {
          const clean = String(p).replace(/^\/?shared\//, "");
          return `<button type="button" class="handoff-file-btn" data-path="${escapeHtml(clean)}">/shared/${escapeHtml(clean)}</button>`;
        })
        .join("")}</div>`
    : "";

  card.innerHTML = `
    <div class="petition-head">
      <span class="badge badge-amber">Petition · ${escapeHtml(seatId)}</span>
      <span class="mono-num dim">${escapeHtml(sid)}</span>
    </div>
    <div class="petition-summary">${escapeHtml(summary)}</div>
    ${artifactsHtml}
    <div class="petition-actions">
      ${sid && sid !== state.currentSessionId ? '<button type="button" class="btn btn-xs btn-outline petition-open-btn">Inspect Council</button>' : ""}
      <button type="button" class="btn btn-xs btn-ghost petition-dismiss-btn">Dismiss</button>
    </div>
  `;

  card.querySelectorAll(".handoff-file-btn").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const path = btn.dataset.path;
      if (!path) return;
      closeCoordinatorDrawer();
      if (sid && sid !== state.currentSessionId) {
        await actions.selectSession?.(sid);
      } else {
        actions.switchView?.("deck");
      }
      actions.openSharedFileInDeck?.(path);
    });
  });

  card.querySelector(".petition-open-btn")?.addEventListener("click", () => {
    if (sid) {
      closeCoordinatorDrawer();
      actions.selectSession?.(sid);
    }
  });

  card.querySelector(".petition-dismiss-btn")?.addEventListener("click", () => {
    card.remove();
  });

  container.appendChild(card);
  updateUnreadCoordBadge(true);
}

function applyHandoffCardResolvedState(card, sessionStatus) {
  if (!card) return;
  const normalized = String(sessionStatus || "AWAITING_REVIEW").toUpperCase();
  const isQuiet = normalized === "QUIET_PARKED";
  const isActionable =
    normalized === "AWAITING_REVIEW" || normalized === "CLOSING_WINDOW" || isQuiet;
  const isResolved = !isActionable;

  const statusBadge = card.querySelector(".handoff-status-badge");
  const sid = card.dataset.sessionId || "";
  if (statusBadge) {
    statusBadge.textContent = isQuiet
      ? `${sid} · Idle & Synced · $0`
      : `${sid} · ${normalized}`;
  }

  const acceptBtn = card.querySelector(".handoff-accept-btn");
  const reopenBtn = card.querySelector(".handoff-reopen-btn");
  if (acceptBtn) {
    acceptBtn.disabled = isResolved;
    acceptBtn.textContent = isQuiet
      ? "Archive"
      : normalized === "COMPLETED" || normalized === "ARCHIVED"
        ? "Accepted ✓"
        : "Accept & Archive";
  }
  if (reopenBtn) {
    reopenBtn.disabled = isResolved;
    reopenBtn.textContent = isQuiet
      ? "Wake Next Cycle…"
      : normalized === "RUNNING" || normalized === "PAUSED"
        ? "Reopened"
        : "Reopen…";
  }
  card.classList.toggle("is-resolved", isResolved);
}

export function syncHandoffCardsStatus(sessionId, sessionStatus) {
  const stream = document.getElementById("coordinator-chat-stream");
  if (!stream || !sessionId) return;
  stream
    .querySelectorAll(`.coord-handoff-card:not(.coord-milestone-card)[data-session-id="${CSS.escape(sessionId)}"]`)
    .forEach((card) => {
      applyHandoffCardResolvedState(card, sessionStatus);
    });
}

export function renderMilestoneCard(card) {
  const stream = document.getElementById("coordinator-chat-stream");
  if (!stream || !card) return false;

  const sid = card.session_id || state.currentSessionId || "";
  const isReview = String(card.signal_type || "").toUpperCase() === "READY_FOR_REVIEW";
  const label = card.label || card.git_tag || (isReview ? "Ready for Review" : "Milestone");
  const dedupKey = `${sid}:${card.seq_id || card.git_tag || label}`;

  const now = Date.now();
  for (const [key, ts] of recentMilestoneCardKeys.entries()) {
    if (now - ts >= 60000) recentMilestoneCardKeys.delete(key);
  }
  if (
    recentMilestoneCardKeys.has(dedupKey) ||
    Array.from(stream.querySelectorAll(".coord-milestone-card")).some(
      (existing) => existing.dataset.milestoneKey === dedupKey
    )
  ) {
    return false;
  }
  recentMilestoneCardKeys.set(dedupKey, now);

  const artifacts = Array.isArray(card.artifact_paths) ? card.artifact_paths : [];
  const artifactsHtml = artifacts.length
    ? `<div class="handoff-deliverables">${artifacts
        .map((p) => {
          const clean = String(p).replace(/^\/?(workspace\/)?shared\/?/, "");
          return `<button type="button" class="handoff-file-btn" data-path="${escapeHtml(clean)}">/shared/${escapeHtml(clean)}</button>`;
        })
        .join("")}</div>`
    : "";

  const el = document.createElement("div");
  el.className = "coord-handoff-card coord-milestone-card";
  el.dataset.sessionId = sid;
  el.dataset.milestoneKey = dedupKey;
  el.innerHTML = `
    <div class="launch-card-header">
      <div class="launch-card-title">${isReview ? "📋 Ready for Review" : "🏁 Milestone"} · ${escapeHtml(label)}</div>
      <span class="badge ${isReview ? "badge-amber" : "badge-purple"} mono-num">${escapeHtml(card.git_tag || `w${card.wave_id ?? 0}`)}</span>
    </div>
    ${card.summary ? `<div class="launch-card-objective">${escapeHtml(card.summary)}</div>` : ""}
    ${artifactsHtml}
    <div class="handoff-actions-row">
      ${card.seq_id ? `<button type="button" class="btn btn-xs btn-outline milestone-fork-btn">Fork from here</button>` : ""}
      <span class="dim" style="font-size:11px;">Non-blocking · by ${escapeHtml(card.seat_id || "seat")}</span>
    </div>
  `;
  el.querySelectorAll(".handoff-file-btn").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const p = btn.dataset.path;
      if (!p) return;
      closeCoordinatorDrawer();
      if (sid && sid !== state.currentSessionId) {
        await actions.selectSession?.(sid);
      } else {
        actions.switchView?.("deck");
      }
      actions.openSharedFileInDeck?.(p);
    });
  });
  el.querySelector(".milestone-fork-btn")?.addEventListener("click", async () => {
    closeCoordinatorDrawer();
    if (sid && sid !== state.currentSessionId) {
      await actions.selectSession?.(sid);
    }
    openModal("fork-modal");
    const seqInput = document.getElementById("fork-target-seq");
    const titleInput = document.getElementById("fork-session-title");
    if (seqInput) seqInput.value = String(card.seq_id);
    if (titleInput) titleInput.value = `Fork @ ${label}`;
  });
  stream.appendChild(el);
  updateUnreadCoordBadge(true);
  scrollCoordStreamToBottom();
  return true;
}

export function renderHandoffCard(handoff, options = {}) {
  const stream = document.getElementById("coordinator-chat-stream");
  if (!stream || !handoff) return;

  const sid = handoff.session_id || state.currentSessionId || "";
  const liveSession =
    (state.currentSession && state.currentSession.id === sid ? state.currentSession : null) ||
    (state.sessions || []).find((s) => s.id === sid);
  const status = String(liveSession?.status || handoff.status || "AWAITING_REVIEW").toUpperCase();
  const verification = handoff.verification_status || "Pending review";
  const deliverables = Array.isArray(handoff.deliverables) ? handoff.deliverables : [];
  const minorityNotes = Array.isArray(handoff.minority_notes)
    ? handoff.minority_notes
    : handoff.minority_notes
      ? [String(handoff.minority_notes)]
      : [];
  const telemetry = handoff.telemetry || {};

  const hKey = JSON.stringify({
    sid,
    waves: telemetry.waves ?? "",
    cost: Number(telemetry.total_cost_usd ?? 0).toFixed(4),
    deliv: deliverables.length,
    obj: (handoff.objective || "").slice(0, 80),
  });

  if (
    !options.skipDedup &&
    hKey === state.lastHandoffCardKey &&
    Date.now() - Number(state.lastHandoffCardAt || 0) < 4000
  ) {
    return;
  }
  if (
    !options.skipDedup &&
    Array.from(stream.querySelectorAll(".coord-handoff-card")).some((el) => el.dataset.handoffKey === hKey)
  ) {
    return;
  }

  state.activeHandoff = handoff;
  if (!options.skipDedup) {
    state.lastHandoffCardKey = hKey;
    state.lastHandoffCardAt = Date.now();
  }

  const deliverablesHtml = deliverables.length
    ? deliverables
        .map((d) => {
          const path = d.path || d.basename || String(d);
          const clean = String(path).replace(/^\/?shared\//, "");
          const size = d.size_bytes !== undefined ? `${Number(d.size_bytes).toLocaleString()} B` : "";
          return `
            <button type="button" class="handoff-file-btn" data-path="${escapeHtml(clean)}">
              <span>/shared/${escapeHtml(clean)}</span>
              <span class="dim">${escapeHtml(size)}</span>
            </button>
          `;
        })
        .join("")
    : '<div class="dim" style="font-size:11.5px;">No files produced in /shared/.</div>';

  const notesHtml = minorityNotes.length
    ? `<div>
        <div class="handoff-section-label">Minority &amp; Verification Notes</div>
        <ul class="handoff-notes-list">${minorityNotes
          .map((n) => `<li>${escapeHtml(n)}</li>`)
          .join("")}</ul>
      </div>`
    : "";

  const card = document.createElement("div");
  card.className = "coord-handoff-card";
  if (sid) card.dataset.sessionId = sid;
  card.dataset.handoffKey = hKey;
  card.innerHTML = `
    <div class="launch-card-top">
      <span class="badge badge-amber">🏛 Executive Handoff</span>
      <span class="badge badge-dim mono-num handoff-status-badge">${escapeHtml(sid)} · ${escapeHtml(status)}</span>
    </div>
    ${handoff.objective ? `<div class="launch-card-objective">${escapeHtml(handoff.objective)}</div>` : ""}
    <div>
      <div class="handoff-section-label">Verification</div>
      <span class="badge badge-green" style="white-space:normal;height:auto;padding:4px 8px;">${escapeHtml(verification)}</span>
    </div>
    <div>
      <div class="handoff-section-label">Deliverables (${deliverables.length})</div>
      <div class="handoff-deliverables">${deliverablesHtml}</div>
    </div>
    ${notesHtml}
    <div class="handoff-telemetry-grid">
      <div class="handoff-stat-box">
        <span class="handoff-stat-label">Waves</span>
        <span class="handoff-stat-val mono-num">${escapeHtml(String(telemetry.waves ?? "—"))}</span>
      </div>
      <div class="handoff-stat-box">
        <span class="handoff-stat-label">Duration</span>
        <span class="handoff-stat-val mono-num">${escapeHtml(telemetry.duration_formatted || "—")}</span>
      </div>
      <div class="handoff-stat-box">
        <span class="handoff-stat-label">Spend</span>
        <span class="handoff-stat-val mono-num">${formatCurrency(telemetry.total_cost_usd ?? 0, 3)}</span>
      </div>
    </div>
    <div class="handoff-actions">
      <button type="button" class="btn btn-success btn-sm handoff-accept-btn">Accept &amp; Archive</button>
      <button type="button" class="btn btn-warning btn-sm handoff-reopen-btn">Reopen…</button>
      ${sid ? '<button type="button" class="btn btn-outline btn-sm handoff-inspect-btn">Inspect Workspace</button>' : ""}
    </div>
  `;

  applyHandoffCardResolvedState(card, status);

  card.querySelectorAll(".handoff-file-btn").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const path = btn.dataset.path;
      if (!path) return;
      closeCoordinatorDrawer();
      if (sid && sid !== state.currentSessionId) {
        await actions.selectSession?.(sid);
      } else {
        actions.switchView?.("deck");
      }
      actions.openSharedFileInDeck?.(path);
    });
  });

  card.querySelector(".handoff-accept-btn")?.addEventListener("click", async () => {
    const acceptBtn = card.querySelector(".handoff-accept-btn");
    const reopenBtn = card.querySelector(".handoff-reopen-btn");
    if (acceptBtn) acceptBtn.disabled = true;
    if (reopenBtn) reopenBtn.disabled = true;
    try {
      if (sid && sid !== state.currentSessionId) {
        await actions.selectSession?.(sid);
      }
      const ok = await actions.resolveHandoff?.("accept", "");
      if (ok !== false) {
        applyHandoffCardResolvedState(card, "COMPLETED");
      } else {
        applyHandoffCardResolvedState(card, status);
      }
    } catch {
      applyHandoffCardResolvedState(card, status);
    }
  });

  card.querySelector(".handoff-reopen-btn")?.addEventListener("click", async () => {
    if (sid && sid !== state.currentSessionId) {
      await actions.selectSession?.(sid);
    }
    openModal("reopen-council-modal");
  });

  card.querySelector(".handoff-inspect-btn")?.addEventListener("click", () => {
    if (sid) {
      closeCoordinatorDrawer();
      actions.selectSession?.(sid);
    }
  });

  stream.appendChild(card);
  if (!options.skipDedup) {
    updateUnreadCoordBadge(true);
  }
  if (!options.skipScroll) {
    scrollCoordStreamToBottom();
  }
}

// ============================================================================
// Mind Slide-Over Drawer (#mind-drawer)
// ============================================================================

function syncMindDrawerTabs(tabName) {
  document.querySelectorAll(".drawer-tab[data-dtab]").forEach((btn) => {
    btn.classList.toggle("active", btn.dataset.dtab === tabName);
  });
  ["thoughts", "files", "dm"].forEach((t) => {
    document.getElementById(`dtab-${t}`)?.classList.toggle("active", t === tabName);
  });
}

function syncMindDrawerDmComposer(statusValue) {
  const isRemoved = String(statusValue || "ACTIVE").toUpperCase() === "REMOVED";
  const input = document.getElementById("dm-input-text");
  const sendBtn = document.getElementById("btn-send-dm");
  if (input) {
    input.disabled = isRemoved;
    input.placeholder = isRemoved
      ? "This seat has been retired — Direct DMs are disabled."
      : "Message this seat privately (⌘/Ctrl + Enter)…";
  }
  if (sendBtn) {
    sendBtn.disabled = isRemoved;
    sendBtn.title = isRemoved ? "Cannot DM a retired seat" : "Send Private DM";
  }
}

export async function openMindDrawer(seatId, initialTab = "thoughts") {
  if (!seatId) return;
  closeAllPopovers();
  closeCoordinatorDrawer();

  state.selectedSeatId = seatId;
  state.activeDrawerTab = initialTab || "thoughts";
  selectedPrivateFilePath = null;

  const previewPathEl = document.getElementById("private-preview-path");
  const previewContentEl = document.getElementById("private-preview-content");
  if (previewPathEl) previewPathEl.textContent = "Select a file";
  if (previewContentEl) {
    previewContentEl.innerHTML = "<code>Select a private scratchpad or log file to inspect.</code>";
  }

  const seat = (state.seats || []).find((s) => s.id === seatId);
  const displayName = seat?.display_name || seatId;
  const modelText = seat ? `${seat.id} · ${seat.provider || ""}/${seat.model_id || ""}` : seatId;

  const avatarEl = document.getElementById("drawer-seat-avatar");
  const nameEl = document.getElementById("drawer-seat-name");
  const detailsEl = document.getElementById("drawer-seat-details");
  if (avatarEl) {
    avatarEl.textContent = getAvatarEmoji(`${displayName} ${seat?.role_brief || ""}`);
    avatarEl.style.borderColor = getSeatColor(seatId);
  }
  if (nameEl) nameEl.textContent = displayName;
  if (detailsEl) detailsEl.textContent = modelText;

  syncMindDrawerDmComposer(seat?.status);
  syncMindDrawerTabs(state.activeDrawerTab);

  document.getElementById("mind-drawer-overlay")?.classList.add("open");
  const drawer = document.getElementById("mind-drawer");
  drawer?.classList.add("open");
  activateModalFocus(drawer, document.getElementById("btn-close-drawer"));

  await refreshMindDrawerContent();
}

export function closeMindDrawer() {
  const drawer = document.getElementById("mind-drawer");
  document.getElementById("mind-drawer-overlay")?.classList.remove("open");
  if (drawer?.classList.contains("open")) {
    drawer.classList.remove("open");
    releaseModalFocus(drawer);
  }
}

export async function refreshMindDrawerContent() {
  const sid = state.currentSessionId;
  const seatId = state.selectedSeatId;
  if (!sid || !seatId) return;

  const thoughtsEl = document.getElementById("drawer-thoughts-list");
  const dmEl = document.getElementById("drawer-dm-history");
  const filesListEl = document.getElementById("private-files-list");

  try {
    const [mind, filesData] = await Promise.all([
      api.getSeatMind(sid, seatId),
      api.getSeatFiles(sid, seatId),
    ]);
    if (state.currentSessionId !== sid || state.selectedSeatId !== seatId) return;

    // Update header metadata from live endpoint
    const seat = (state.seats || []).find((s) => s.id === seatId);
    const provider = mind?.provider || seat?.provider || "";
    const nameEl = document.getElementById("drawer-seat-name");
    const detailsEl = document.getElementById("drawer-seat-details");
    if (nameEl && mind?.display_name) nameEl.textContent = mind.display_name;
    if (detailsEl && mind?.model_id) {
      detailsEl.textContent = `${seatId} · ${provider ? `${provider}/` : ""}${mind.model_id} · ${mind.state || "PARKED"}`;
    }
    syncMindDrawerDmComposer(mind?.status || seat?.status);

    // 1. Thoughts
    if (thoughtsEl) {
      const thoughts = mind?.thoughts || [];
      if (!thoughts.length) {
        thoughtsEl.innerHTML = '<div class="empty-state">No thoughts logged for this seat yet.</div>';
      } else {
        thoughtsEl.innerHTML = thoughts
          .map(
            (t) => `
            <div class="thought-card">
              <div class="thought-meta">
                <span class="mono-num">Wave #${escapeHtml(String(t.wave_id ?? 1))} · Seq #${escapeHtml(String(t.seq_id ?? 0))}</span>
                <span class="mono-num">${escapeHtml(formatTime(t.created_at))}</span>
              </div>
              ${renderMarkdown(t.content || "")}
            </div>
          `
          )
          .join("");
      }
    }

    // 2. Direct DMs
    if (dmEl) {
      const dms = mind?.dms || [];
      if (!dms.length) {
        dmEl.innerHTML = '<div class="empty-state">No private DMs sent to this seat yet.</div>';
      } else {
        dmEl.innerHTML = dms
          .map(
            (d) => `
            <div class="dm-msg-card">
              <div class="thought-meta">
                <span class="coord-msg-role">Observer DM</span>
                <span class="mono-num">${escapeHtml(formatTime(d.created_at))}</span>
              </div>
              ${renderMarkdown(d.content || "")}
            </div>
          `
          )
          .join("");
      }
    }

    // 3. Private Files
    if (filesListEl) {
      const files = filesData?.files || [];
      filesListEl.innerHTML = "";
      if (!files.length) {
        filesListEl.innerHTML = '<li class="file-item dim" style="padding:8px;">No private files yet.</li>';
      } else {
        for (const f of files) {
          const li = document.createElement("li");
          const btn = document.createElement("button");
          btn.type = "button";
          btn.className = `private-file-item${selectedPrivateFilePath === f.path ? " active" : ""}`;
          btn.title = f.path;
          btn.innerHTML = `
            <span class="private-file-name">${escapeHtml(f.path)}</span>
            <span class="private-file-size dim">${Number(f.size_bytes || 0).toLocaleString()} B</span>
          `;
          btn.addEventListener("click", () => loadPrivateFilePreview(sid, seatId, f.path, btn));
          li.appendChild(btn);
          filesListEl.appendChild(li);
        }
      }
    }
  } catch (err) {
    showToast(`Failed to load seat mind: ${err.message}`, "error");
  }
}

async function loadPrivateFilePreview(sid, seatId, filePath, clickedBtn) {
  selectedPrivateFilePath = filePath;
  document.querySelectorAll("#private-files-list .private-file-item").forEach((el) => {
    el.classList.toggle("active", el === clickedBtn);
  });

  const pathEl = document.getElementById("private-preview-path");
  const contentEl = document.getElementById("private-preview-content");
  if (pathEl) pathEl.textContent = `/private/${seatId}/${filePath}`;
  if (contentEl) contentEl.innerHTML = "<code>Loading…</code>";

  try {
    const preview = await api.getSeatFilePreview(sid, seatId, filePath);
    if (selectedPrivateFilePath !== filePath || state.selectedSeatId !== seatId || state.currentSessionId !== sid) {
      return;
    }
    if (contentEl) {
      const codeEl = document.createElement("code");
      if (preview.isBinary) {
        codeEl.textContent =
          `[Binary file preview suppressed — ${preview.contentType}, ${Number(preview.sizeBytes || 0).toLocaleString()} bytes]\n\n` +
          (preview.hexPreview || "");
      } else {
        codeEl.textContent = stripAnsi(preview.text);
      }
      contentEl.innerHTML = "";
      contentEl.appendChild(codeEl);
    }
  } catch (err) {
    if (contentEl) {
      contentEl.innerHTML = `<code>Error loading file: ${escapeHtml(err.message)}</code>`;
    }
  }
}

async function submitSeatDm() {
  const sid = state.currentSessionId;
  const seatId = state.selectedSeatId;
  const input = document.getElementById("dm-input-text");
  const sendBtn = document.getElementById("btn-send-dm");
  if (!sid || !seatId || !input) return;

  const seat = (state.seats || []).find((s) => s.id === seatId);
  if (String(seat?.status || "").toUpperCase() === "REMOVED") {
    syncMindDrawerDmComposer("REMOVED");
    showToast("Cannot send a Direct DM to a retired seat.", "warning");
    return;
  }

  const content = input.value.trim();
  if (!content) {
    showToast("Enter a private message first.", "warning");
    return;
  }

  if (sendBtn) sendBtn.disabled = true;
  try {
    await api.sendSeatDm(sid, { seat_id: seatId, content });
    input.value = "";
    await refreshMindDrawerContent();
    showToast(`Private DM sent to ${seatId}`, "success", 2400);
  } catch (err) {
    showToast(`Failed to send DM: ${err.message}`, "error");
  } finally {
    const liveSeat = (state.seats || []).find((s) => s.id === seatId);
    syncMindDrawerDmComposer(liveSeat?.status);
  }
}

// ============================================================================
// Modals, Arenas & Provider Readiness
// ============================================================================

export function updateProviderReadinessBanner() {
  const banner = document.getElementById("provider-readiness-banner");
  if (!banner) return;

  const providers = state.configuredProviders || {};
  const entries = Object.entries(providers);
  const active = entries.filter(([, ok]) => Boolean(ok)).map(([name]) => name);

  if (!entries.length) {
    banner.innerHTML = '<span class="dim">Checking provider readiness…</span>';
    return;
  }

  if (!active.length) {
    banner.innerHTML = `
      <span class="badge badge-amber">No live API keys detected</span>
      <span class="dim">Configure OLLAMA_API_KEY or provider keys in .env to run live models.</span>
    `;
    return;
  }

  const pills = active
    .map((name) => {
      const label = name === "ollama" ? "Ollama Cloud Ready" : `${name.toUpperCase()} Ready`;
      return `<span class="badge badge-green">● ${escapeHtml(label)}</span>`;
    })
    .join("");

  const adaptNote = providers.ollama
    ? '<span class="dim" style="margin-left:auto;">Unconfigured arena seats auto-adapt to diverse Ollama Cloud models.</span>'
    : "";

  banner.innerHTML = `${pills}${adaptNote}`;
}

export function renderArenasModal() {
  const grid = document.getElementById("arenas-cards-grid");
  if (!grid) return;

  const arenas = state.arenas || [];
  if (!arenas.length) {
    grid.innerHTML = '<div class="empty-state">No starter arenas available.</div>';
    return;
  }

  grid.innerHTML = "";
  for (const arena of arenas) {
    const seats = Array.isArray(arena.seats) ? arena.seats : [];

    const card = document.createElement("div");
    card.className = "arena-card";

    const seatRowsHtml = seats
      .map((s) => {
        const sId = s.id || s.display_name || "seat";
        const color = getSeatColor(sId);
        const name = s.display_name || sId;
        const model = s.model_id || s.provider || "";
        return `
          <div class="arena-seat-row">
            <span class="arena-seat-name">
              <span class="status-dot" style="background:${color};"></span>
              <span>${escapeHtml(name)}</span>
            </span>
            ${model ? `<span class="badge badge-dim mono-num">${escapeHtml(model)}</span>` : ""}
          </div>
        `;
      })
      .join("");

    card.innerHTML = `
      <div>
        <div class="arena-card-head">
          <div class="arena-card-title">${escapeHtml(arena.title || arena.name || arena.id)}</div>
          <span class="badge badge-purple">${seats.length || arena.seat_count || 0} seats</span>
        </div>
        <div class="arena-card-desc">${escapeHtml(arena.description || arena.objective || "")}</div>
      </div>
      ${seatRowsHtml ? `<div class="arena-seats-list">${seatRowsHtml}</div>` : ""}
      <div class="arena-card-mode-row">
        <select class="form-input arena-mode-select" aria-label="Lifecycle Mode">
          <option value="" selected disabled>Choose mode…</option>
          <option value="mission">Mission</option>
          <option value="continuous">Continuous</option>
          <option value="bounded">Bounded</option>
        </select>
        <div class="arena-caps-row" hidden>
          <input type="number" class="form-input arena-cap-input arena-max-waves mono-num" min="1" step="1" placeholder="Max waves" aria-label="Max waves" />
          <input type="number" class="form-input arena-cap-input arena-cycle-budget mono-num" min="0.1" step="0.5" placeholder="Cycle $" aria-label="Cycle budget USD" />
        </div>
      </div>
      <div class="arena-card-footer">
        <span class="mono-num dim">${formatCurrency(arena.budget_limit_usd ?? 10, 2)} cap</span>
        <button type="button" class="btn btn-primary btn-sm arena-launch-btn">Launch Arena</button>
      </div>
    `;

    const modeSel = card.querySelector(".arena-mode-select");
    const capsRow = card.querySelector(".arena-caps-row");
    const mwInput = card.querySelector(".arena-max-waves");
    const cbInput = card.querySelector(".arena-cycle-budget");
    const launchBtn = card.querySelector(".arena-launch-btn");

    modeSel?.addEventListener("change", () => {
      const m = modeSel.value;
      if (capsRow) {
        capsRow.hidden = !(m === "bounded" || m === "continuous");
      }
      if (mwInput) {
        mwInput.placeholder = m === "continuous" ? "Waves / cycle" : "Max waves (e.g. 6)";
        if (m === "bounded" && !mwInput.value) {
          mwInput.value = "6";
        } else if (m === "continuous") {
          mwInput.value = "";
        }
      }
    });

    launchBtn?.addEventListener("click", async () => {
      const chosenMode = modeSel?.value || "";
      if (!chosenMode) {
        showToast("Choose a lifecycle mode (Mission, Continuous, or Bounded) before launching.", "warning");
        modeSel?.focus();
        return;
      }
      const payload = { lifecycle_mode: chosenMode };
      const rawMw = Number.parseInt(mwInput?.value || "", 10);
      const rawCb = Number.parseFloat(cbInput?.value || "");
      if (chosenMode === "bounded") {
        if (Number.isFinite(rawMw) && rawMw >= 1) payload.max_waves = rawMw;
        if (Number.isFinite(rawCb) && rawCb > 0) payload.cycle_budget_usd = rawCb;
        if (!payload.max_waves && !payload.cycle_budget_usd) {
          showToast("Bounded mode requires at least Max Waves or Cycle Budget ($).", "warning");
          mwInput?.focus();
          return;
        }
      } else if (chosenMode === "continuous") {
        if (Number.isFinite(rawMw) && rawMw >= 1) payload.max_waves_per_cycle = rawMw;
        if (Number.isFinite(rawCb) && rawCb > 0) payload.cycle_budget_usd = rawCb;
      }
      launchBtn.disabled = true;
      launchBtn.textContent = "Launching…";
      try {
        const res = await api.launchArena(arena.id, payload);
        closeAllModals();
        await actions.loadSessions?.();
        if (res?.session_id) {
          await actions.selectSession?.(res.session_id);
        }
        showToast(`Launched ${arena.title || arena.name} (${chosenMode})`, "success");
      } catch (err) {
        showToast(`Failed to launch arena: ${err.message}`, "error");
        launchBtn.disabled = false;
        launchBtn.textContent = "Launch Arena";
      }
    });

    grid.appendChild(card);
  }
}

export function syncHotAddModelOptions(provider, resetInput = false) {
  const providerSelect = document.getElementById("hot-add-provider");
  const modelInput = document.getElementById("hot-add-model");
  const dataList = document.getElementById("hot-add-models-list");

  const activeProviders = Object.entries(state.configuredProviders || {})
    .filter(([, ok]) => Boolean(ok))
    .map(([name]) => name);

  const chosenProvider =
    provider ||
    (state.configuredProviders?.ollama ? "ollama" : activeProviders[0] || providerSelect?.value || "ollama");

  if (providerSelect && resetInput) {
    providerSelect.value = chosenProvider;
  }

  const catalogMatches = (state.modelsCatalog || [])
    .filter((m) => String(m.provider || "").toLowerCase() === chosenProvider.toLowerCase())
    .map((m) => m.model_id)
    .filter(Boolean);

  const models = catalogMatches.length
    ? [...new Set(catalogMatches)]
    : FALLBACK_MODELS_BY_PROVIDER[chosenProvider] || FALLBACK_MODELS_BY_PROVIDER.ollama;

  if (dataList) {
    dataList.innerHTML = models
      .map((mid) => `<option value="${escapeHtml(mid)}"></option>`)
      .join("");
  }

  if (modelInput && (resetInput || !modelInput.value.trim() || !models.includes(modelInput.value.trim()))) {
    modelInput.value = models[0] || "";
  }
}

export function openModal(modalId) {
  closeAllPopovers();
  const modal = document.getElementById(modalId);
  if (!modal) return;

  let preferredFocus = null;
  if (modalId === "arenas-modal") {
    updateProviderReadinessBanner();
    renderArenasModal();
  } else if (modalId === "new-session-modal") {
    const modeEl = document.getElementById("new-session-lifecycle");
    const maxWavesEl = document.getElementById("new-session-max-waves");
    const cycleBudgetEl = document.getElementById("new-session-cycle-budget");
    const capsRow = document.getElementById("new-session-caps-row");
    if (modeEl) modeEl.value = "";
    if (maxWavesEl) maxWavesEl.value = "";
    if (cycleBudgetEl) cycleBudgetEl.value = "";
    if (capsRow) capsRow.hidden = true;
    preferredFocus = document.getElementById("new-session-title");
  } else if (modalId === "fork-modal") {
    const seqInput = document.getElementById("fork-target-seq");
    const titleInput = document.getElementById("fork-session-title");
    if (seqInput) seqInput.value = String(getLatestEventSeq());
    if (titleInput) {
      const baseTitle = state.currentSession?.title || "Council";
      titleInput.value = `${baseTitle} (Fork)`;
    }
    preferredFocus = seqInput;
  } else if (modalId === "hot-add-seat-modal") {
    const preferredProvider = state.configuredProviders?.ollama
      ? "ollama"
      : document.getElementById("hot-add-provider")?.value || "ollama";
    syncHotAddModelOptions(preferredProvider, true);
    preferredFocus = document.getElementById("hot-add-name");
  } else if (modalId === "reopen-council-modal") {
    const isQuiet = String(state.currentSession?.status || "").toUpperCase() === "QUIET_PARKED";
    const titleEl = document.getElementById("reopen-modal-title");
    const labelEl = document.getElementById("reopen-note-label");
    const noteInput = document.getElementById("reopen-note-input");
    const submitBtn = document.getElementById("btn-confirm-reopen");
    if (titleEl) titleEl.textContent = isQuiet ? "Wake Next Cycle" : "Reopen Council";
    if (labelEl) {
      labelEl.textContent = isQuiet ? "Direction / Next Cycle Note" : "Feedback / Reopening Note";
    }
    if (submitBtn) submitBtn.textContent = isQuiet ? "Wake Next Cycle" : "Reopen Council";
    if (noteInput) {
      noteInput.value = "";
      noteInput.placeholder = isQuiet
        ? "Describe what the council should tackle next…"
        : "Describe what the council should revisit…";
      preferredFocus = noteInput;
    }
  }

  modal.classList.add("open");
  activateModalFocus(modal, preferredFocus);
}

export function closeAllModals() {
  stopOAuthPolling();
  for (const id of MANAGED_MODALS) {
    const el = document.getElementById(id);
    if (el?.classList.contains("open")) {
      el.classList.remove("open");
      releaseModalFocus(el);
    }
  }
}

async function handleCreateSession() {
  const titleEl = document.getElementById("new-session-title");
  const objEl = document.getElementById("new-session-objective");
  const budgetEl = document.getElementById("new-session-budget");
  const modeEl = document.getElementById("new-session-lifecycle");
  const maxWavesEl = document.getElementById("new-session-max-waves");
  const cycleBudgetEl = document.getElementById("new-session-cycle-budget");
  const btn = document.getElementById("btn-confirm-create-session");

  const title = titleEl?.value.trim() || "Autonomous Synthesis Council";
  const objective = objEl?.value.trim() || "Collaborate autonomously to produce verified solutions.";
  const budget_limit_usd = Math.max(1, Number(budgetEl?.value || 10));
  const lifecycle_mode = modeEl?.value || "";
  if (!lifecycle_mode) {
    showToast("Pick a lifecycle mode (Mission, Continuous, or Bounded) — no static default.", "warning");
    modeEl?.focus();
    return;
  }

  const payload = { title, objective, budget_limit_usd, lifecycle_mode };
  const rawMaxW = Number.parseInt(maxWavesEl?.value || "", 10);
  const rawCycleB = Number.parseFloat(cycleBudgetEl?.value || "");
  if (lifecycle_mode === "bounded") {
    if (Number.isFinite(rawMaxW) && rawMaxW >= 1) payload.max_waves = rawMaxW;
    if (Number.isFinite(rawCycleB) && rawCycleB > 0) payload.cycle_budget_usd = rawCycleB;
    if (!payload.max_waves && !payload.cycle_budget_usd) {
      showToast("Bounded mode requires at least Max Waves or Cycle Budget ($).", "warning");
      maxWavesEl?.focus();
      return;
    }
  } else if (lifecycle_mode === "continuous") {
    if (Number.isFinite(rawMaxW) && rawMaxW >= 1) payload.max_waves_per_cycle = rawMaxW;
    if (Number.isFinite(rawCycleB) && rawCycleB > 0) payload.cycle_budget_usd = rawCycleB;
  }

  if (btn) btn.disabled = true;
  try {
    const res = await api.createSession(payload);
    closeAllModals();
    await actions.loadSessions?.();
    if (res?.session_id) {
      await actions.selectSession?.(res.session_id);
    }
    showToast(`Created ${lifecycle_mode} council "${title}"`, "success");
  } catch (err) {
    showToast(`Failed to create council: ${err.message}`, "error");
  } finally {
    if (btn) btn.disabled = false;
  }
}

async function handleForkSession() {
  const sid = state.currentSessionId;
  if (!sid) return;
  const seqEl = document.getElementById("fork-target-seq");
  const titleEl = document.getElementById("fork-session-title");
  const btn = document.getElementById("btn-confirm-fork");

  const target_seq_id = Math.max(1, parseInt(seqEl?.value || "1", 10) || 1);
  const title = titleEl?.value.trim() || `${state.currentSession?.title || "Council"} (Fork)`;

  if (btn) btn.disabled = true;
  try {
    const res = await api.forkSession(sid, { target_seq_id, title });
    closeAllModals();
    await actions.loadSessions?.();
    if (res?.forked_session_id) {
      await actions.selectSession?.(res.forked_session_id);
    }
    showToast(`Forked timeline at seq #${target_seq_id}`, "success");
  } catch (err) {
    showToast(`Fork failed: ${err.message}`, "error");
  } finally {
    if (btn) btn.disabled = false;
  }
}

async function handleHotAddSeat() {
  const sid = state.currentSessionId;
  if (!sid) return;

  const display_name = document.getElementById("hot-add-name")?.value.trim() || "Specialist";
  const provider = document.getElementById("hot-add-provider")?.value || "ollama";
  const model_id = document.getElementById("hot-add-model")?.value.trim() || "glm-5.3";
  const role_brief = document.getElementById("hot-add-brief")?.value.trim() || "";
  const thinking_level = document.getElementById("hot-add-thinking")?.value || "auto";
  const btn = document.getElementById("btn-confirm-hot-add-seat");

  if (!role_brief) {
    showToast("Please provide a role brief for the new seat.", "warning");
    return;
  }

  if (btn) btn.disabled = true;
  try {
    const res = await api.hotAddSeat(sid, {
      display_name,
      provider,
      model_id,
      role_brief,
      thinking_level,
    });
    closeAllModals();
    await actions.loadSeats?.();
    if (!state.coordinatorWs || state.coordinatorWs.readyState !== WebSocket.OPEN) {
      renderMutationBadge({
        type: "add",
        session_id: sid,
        seat_id: res?.seat?.seat_id || "",
        text: `Hot-added seat '${display_name}' (${res?.seat?.seat_id || model_id})`,
      });
    }
    showToast(`Added seat ${display_name}`, "success");
  } catch (err) {
    showToast(`Failed to add seat: ${err.message}`, "error");
  } finally {
    if (btn) btn.disabled = false;
  }
}

async function handleReopenCouncil() {
  const btn = document.getElementById("btn-confirm-reopen");
  const note = document.getElementById("reopen-note-input")?.value.trim() || "";
  if (btn) btn.disabled = true;
  try {
    await actions.resolveHandoff?.("reopen", note);
  } finally {
    if (btn) btn.disabled = false;
  }
}

// ============================================================================
// OpenAI ChatGPT Subscription OAuth (PKCE) Modal & Status Pill
// ============================================================================

let oauthPollTimer = null;
let oauthPendingState = null;

function stopOAuthPolling() {
  if (oauthPollTimer) {
    clearInterval(oauthPollTimer);
    oauthPollTimer = null;
  }
}

function setOAuthError(message = "") {
  const box = document.getElementById("oauth-error-box");
  if (!box) return;
  if (message) {
    box.textContent = message;
    box.hidden = false;
  } else {
    box.textContent = "";
    box.hidden = true;
  }
}

function renderOAuthStatus(status) {
  const connected = Boolean(status?.connected);
  const pillDot = document.getElementById("coord-oauth-dot");
  const pillLabel = document.getElementById("coord-oauth-label");
  if (pillDot) {
    pillDot.className = `status-dot ${connected ? "running" : "paused"}`;
  }
  if (pillLabel) {
    pillLabel.textContent = connected
      ? status.plan_type
        ? `OpenAI · ${String(status.plan_type).toUpperCase()}`
        : "OpenAI ✓"
      : "OpenAI";
  }

  const dot = document.getElementById("oauth-modal-dot");
  const headline = document.getElementById("oauth-status-headline");
  const planBadge = document.getElementById("oauth-plan-badge");
  const meta = document.getElementById("oauth-status-meta");
  const btnStart = document.getElementById("btn-oauth-start");
  const btnImport = document.getElementById("btn-oauth-import-codex");
  const btnRefresh = document.getElementById("btn-oauth-refresh");
  const btnDisconnect = document.getElementById("btn-oauth-disconnect");
  const pendingBox = document.getElementById("oauth-pending-box");

  if (dot) dot.className = `status-dot ${connected ? "running" : "paused"}`;
  if (headline) headline.textContent = connected ? "Connected to ChatGPT" : "Not connected";
  if (planBadge) {
    if (connected && status?.plan_type) {
      planBadge.textContent = String(status.plan_type).toUpperCase();
      planBadge.hidden = false;
    } else {
      planBadge.hidden = true;
    }
  }
  if (meta) {
    if (connected) {
      const parts = [];
      if (status.email) parts.push(status.email);
      if (status.account_id) parts.push(`acct ${String(status.account_id).slice(0, 8)}…`);
      if (typeof status.expires_in_sec === "number") {
        const mins = Math.round(status.expires_in_sec / 60);
        parts.push(status.is_expired ? "token expired (auto-refreshes)" : `refreshes in ~${mins}m`);
      }
      if (status.source === "codex_import") parts.push("imported from ~/.codex");
      meta.textContent = parts.length
        ? parts.join(" · ")
        : "Subscription OAuth active. Live Codex models are available in Add Seat.";
    } else {
      meta.textContent =
        "Sign in with your ChatGPT Plus, Pro, Team, or Enterprise subscription via PKCE OAuth. Tokens stay strictly local (0600).";
    }
  }

  if (btnStart) btnStart.textContent = connected ? "Re-authenticate" : "Sign in with ChatGPT";
  if (btnImport) btnImport.hidden = !status?.codex_auth_detected;
  if (btnRefresh) btnRefresh.hidden = !(connected && status?.has_refresh_token);
  if (btnDisconnect) btnDisconnect.hidden = !connected;
  if (pendingBox && connected) {
    pendingBox.hidden = true;
    stopOAuthPolling();
    oauthPendingState = null;
  }
  if (status?.last_error) {
    setOAuthError(status.last_error);
  }
}

async function reloadModelsCatalogInPlace() {
  try {
    const catalog = await api.getModelsCatalog();
    state.modelsCatalog = catalog.models || [];
    state.configuredProviders = catalog.configured_providers || {};
    if (catalog.coordinator) {
      state.coordinatorInfo = catalog.coordinator;
      updateCoordinatorIdentityUI();
    }
    updateProviderReadinessBanner();
    const provSel = document.getElementById("hot-add-provider");
    if (provSel) {
      syncHotAddModelOptions(provSel.value || "ollama", false);
    }
  } catch (err) {
    console.warn("Could not refresh models catalog after OAuth change:", err);
  }
}

export async function refreshOpenAIOAuthStatus() {
  try {
    const status = await api.getOpenAIOAuthStatus();
    renderOAuthStatus(status);
    return status;
  } catch (err) {
    console.warn("Failed to read OpenAI OAuth status:", err);
    return null;
  }
}

function initOpenAIOAuthUI() {
  const openBtn = document.getElementById("btn-openai-oauth");
  openBtn?.addEventListener("click", async () => {
    setOAuthError("");
    openModal("openai-oauth-modal");
    await refreshOpenAIOAuthStatus();
  });

  document.getElementById("openai-oauth-modal")?.querySelectorAll(".modal-close-btn").forEach((b) => {
    b.addEventListener("click", stopOAuthPolling);
  });

  document.getElementById("btn-oauth-start")?.addEventListener("click", async () => {
    const btn = document.getElementById("btn-oauth-start");
    setOAuthError("");
    if (btn) btn.disabled = true;
    try {
      const res = await api.startOpenAIOAuth();
      oauthPendingState = res.state || null;
      const pendingBox = document.getElementById("oauth-pending-box");
      const linkEl = document.getElementById("oauth-auth-link");
      if (linkEl && res.auth_url) linkEl.href = res.auth_url;
      if (pendingBox) pendingBox.hidden = false;
      if (res.auth_url) {
        window.open(res.auth_url, "_blank", "noopener,noreferrer");
      }
      if (!res.callback_server_active) {
        showToast("Port 1455 busy — paste the callback URL below to finish sign-in.", "warning", 5000);
      }
      stopOAuthPolling();
      oauthPollTimer = setInterval(async () => {
        const st = await refreshOpenAIOAuthStatus();
        if (st?.connected) {
          stopOAuthPolling();
          await reloadModelsCatalogInPlace();
          showToast("Connected to OpenAI ChatGPT subscription", "success");
        } else if (st?.last_error) {
          stopOAuthPolling();
          setOAuthError(st.last_error);
        }
      }, 2000);
    } catch (err) {
      setOAuthError(err.message || "Failed to start OpenAI OAuth.");
    } finally {
      if (btn) btn.disabled = false;
    }
  });

  document.getElementById("btn-oauth-complete")?.addEventListener("click", async () => {
    const input = document.getElementById("oauth-callback-input");
    const btn = document.getElementById("btn-oauth-complete");
    const raw = input?.value.trim() || "";
    if (!raw) {
      setOAuthError("Paste the callback URL or authorization code first.");
      return;
    }
    setOAuthError("");
    if (btn) btn.disabled = true;
    try {
      const st = await api.completeOpenAIOAuth(raw, oauthPendingState);
      if (input) input.value = "";
      renderOAuthStatus(st);
      await reloadModelsCatalogInPlace();
      showToast("Connected to OpenAI ChatGPT subscription", "success");
    } catch (err) {
      setOAuthError(err.message || "Failed to complete OAuth sign-in.");
    } finally {
      if (btn) btn.disabled = false;
    }
  });

  document.getElementById("btn-oauth-import-codex")?.addEventListener("click", async () => {
    const btn = document.getElementById("btn-oauth-import-codex");
    setOAuthError("");
    if (btn) btn.disabled = true;
    try {
      const st = await api.importCodexOAuth();
      renderOAuthStatus(st);
      await reloadModelsCatalogInPlace();
      showToast("Imported Codex CLI OAuth credentials", "success");
    } catch (err) {
      setOAuthError(err.message || "Failed to import ~/.codex/auth.json.");
    } finally {
      if (btn) btn.disabled = false;
    }
  });

  document.getElementById("btn-oauth-refresh")?.addEventListener("click", async () => {
    const btn = document.getElementById("btn-oauth-refresh");
    setOAuthError("");
    if (btn) btn.disabled = true;
    try {
      const st = await api.refreshOpenAIOAuth();
      renderOAuthStatus(st);
      showToast("OpenAI OAuth token refreshed", "success", 2500);
    } catch (err) {
      setOAuthError(err.message || "Token refresh failed.");
    } finally {
      if (btn) btn.disabled = false;
    }
  });

  document.getElementById("btn-oauth-disconnect")?.addEventListener("click", async () => {
    const btn = document.getElementById("btn-oauth-disconnect");
    setOAuthError("");
    if (btn) btn.disabled = true;
    try {
      const st = await api.disconnectOpenAIOAuth();
      renderOAuthStatus(st);
      await reloadModelsCatalogInPlace();
      showToast("Disconnected OpenAI OAuth", "info");
    } catch (err) {
      setOAuthError(err.message || "Failed to disconnect OpenAI OAuth.");
    } finally {
      if (btn) btn.disabled = false;
    }
  });

  // Initial lightweight status check for the pill
  refreshOpenAIOAuthStatus();
}
