/**
 * Sovereign Multi-Seat AI Council — Observer God-View Single-Page Application
 * Zero external dependencies. Ultra-lightweight (~30-45 MB RAM).
 */

(function () {
  "use strict";

  // Application State
  const state = {
    sessions: [],
    currentSessionId: null,
    currentSession: null,
    seats: [],
    events: [],
    arenas: [],
    modelsCatalog: [],
    configuredProviders: {},
    coordinatorInfo: { provider: "ollama", model_id: "glm-5.3" },
    coordinatorBusy: false,
    filter: "all",
    whisperRadar: true,
    autoscroll: true,
    activeView: "studio",
    activeDrawerTab: "thoughts",
    activeStageTab: "stage",
    selectedSeatId: null,
    pendingFirewall: [],
    gitCommits: [],
    selectedCommitSha: null,
    ws: null,
    wsReconnectTimer: null,
    replaySeq: 0,
    replayInterval: null,
    coordinatorWs: null,
    coordinatorWsReconnectTimer: null,
    unreadCoordinatorCount: 0,
    activeHandoff: null,
    studioAutoEnterTimer: null,
    lastCoordResponseKey: null,
    lastCoordResponseAt: 0,
    lastLaunchCardKey: null,
    lastLaunchCardAt: 0,
  };

  // DOM Elements Cache
  const el = {
    btnBrandStudio: document.getElementById("btn-brand-studio"),
    sessionSelect: document.getElementById("session-select"),
    btnCouncilSwitcher: document.getElementById("btn-council-switcher"),
    currentCouncilLabel: document.getElementById("current-council-label"),
    councilSwitcherMenu: document.getElementById("council-switcher-menu"),
    switcherActiveList: document.getElementById("switcher-active-list"),
    switcherReviewList: document.getElementById("switcher-review-list"),
    switcherPausedList: document.getElementById("switcher-paused-list"),
    switcherArchivedList: document.getElementById("switcher-archived-list"),
    btnNewSession: document.getElementById("btn-new-session"),
    btnArenasModal: document.getElementById("btn-arenas-modal"),
    btnResume: document.getElementById("btn-resume"),
    btnPause: document.getElementById("btn-pause"),
    btnStep: document.getElementById("btn-step"),
    btnForkModal: document.getElementById("btn-fork-modal"),
    sessionStatusPill: document.getElementById("session-status-pill"),
    sessionStatusText: document.getElementById("session-status-text"),
    bwrapIndicator: document.getElementById("bwrap-indicator"),
    liveSpendVal: document.getElementById("live-spend-val"),
    budgetLimitVal: document.getElementById("budget-limit-val"),
    spendBarFill: document.getElementById("spend-bar-fill"),
    firewallPill: document.getElementById("firewall-pill"),
    fwPendingCount: document.getElementById("fw-pending-count"),
    btnCoordinatorToggle: document.getElementById("btn-coordinator-toggle"),
    godCoordDormancy: document.getElementById("god-coord-dormancy"),
    coordBadge: document.getElementById("coord-badge"),
    coordinatorDrawer: document.getElementById("coordinator-drawer"),
    coordinatorDrawerOverlay: document.getElementById("coordinator-drawer-overlay"),
    btnCloseCoordinator: document.getElementById("btn-close-coordinator"),
    btnCoordHistoryRefresh: document.getElementById("btn-coord-history-refresh"),
    coordSessionFocus: document.getElementById("coord-session-focus"),
    coordDrawerSub: document.getElementById("coord-drawer-sub"),
    coordDrawerDormancyBadge: document.getElementById("coord-drawer-dormancy-badge"),
    coordDrawerDot: document.getElementById("coord-drawer-dot"),
    coordinatorChatStream: document.getElementById("coordinator-chat-stream"),
    coordinatorPetitionsContainer: document.getElementById("coordinator-petitions-container"),
    coordinatorInput: document.getElementById("coordinator-input"),
    btnSendCoordinator: document.getElementById("btn-send-coordinator"),
    // Studio Elements
    studioCoordStatusPill: document.getElementById("studio-coord-status-pill"),
    studioCoordStatusText: document.getElementById("studio-coord-status-text"),
    studioCoordModelText: document.getElementById("studio-coord-model-text"),
    studioPromptInput: document.getElementById("studio-prompt-input"),
    studioBudgetInput: document.getElementById("studio-budget-input"),
    btnStudioArchitect: document.getElementById("btn-studio-architect"),
    btnStudioArenas: document.getElementById("btn-studio-arenas"),
    btnStudioManual: document.getElementById("btn-studio-manual"),
    btnStudioDrawer: document.getElementById("btn-studio-drawer"),
    studioCastStage: document.getElementById("studio-cast-stage"),
    studioSessionsCount: document.getElementById("studio-sessions-count"),
    studioSessionsGrid: document.getElementById("studio-sessions-grid"),
    btnStudioRefreshSessions: document.getElementById("btn-studio-refresh-sessions"),
    // Closing Banner & Modals
    closingBanner: document.getElementById("closing-banner"),
    closingBannerIcon: document.getElementById("closing-banner-icon"),
    closingBannerTitle: document.getElementById("closing-banner-title"),
    closingBannerCounter: document.getElementById("closing-banner-counter"),
    closingBannerDesc: document.getElementById("closing-banner-desc"),
    btnBannerViewHandoff: document.getElementById("btn-banner-view-handoff"),
    btnBannerAccept: document.getElementById("btn-banner-accept"),
    btnBannerReopen: document.getElementById("btn-banner-reopen"),
    btnHotAddSeatTrigger: document.getElementById("btn-hot-add-seat-trigger"),
    hotAddSeatModal: document.getElementById("hot-add-seat-modal"),
    hotAddName: document.getElementById("hot-add-name"),
    hotAddProvider: document.getElementById("hot-add-provider"),
    hotAddModel: document.getElementById("hot-add-model"),
    hotAddModelsList: document.getElementById("hot-add-models-list"),
    providerReadinessBanner: document.getElementById("provider-readiness-banner"),
    hotAddBrief: document.getElementById("hot-add-brief"),
    btnConfirmHotAddSeat: document.getElementById("btn-confirm-hot-add-seat"),
    reopenCouncilModal: document.getElementById("reopen-council-modal"),
    reopenNoteInput: document.getElementById("reopen-note-input"),
    btnConfirmReopen: document.getElementById("btn-confirm-reopen"),
    seatsList: document.getElementById("seats-list"),
    rosterSeatCount: document.getElementById("roster-seat-count"),
    currentWaveNumber: document.getElementById("current-wave-number"),
    btnRefreshRoster: document.getElementById("btn-refresh-roster"),
    boardFeed: document.getElementById("board-feed"),
    toggleWhisperRadar: document.getElementById("toggle-whisper-radar"),
    chkAutoscroll: document.getElementById("chk-autoscroll"),
    btnClearFeed: document.getElementById("btn-clear-feed"),
    broadcastInput: document.getElementById("broadcast-input"),
    broadcastMentionTarget: document.getElementById("broadcast-mention-target"),
    btnSendBroadcast: document.getElementById("btn-send-broadcast"),
    stageIframe: document.getElementById("stage-iframe"),
    btnStageReload: document.getElementById("btn-stage-reload"),
    btnStagePopout: document.getElementById("btn-stage-popout"),
    sharedTreeList: document.getElementById("shared-tree-list"),
    previewFilepath: document.getElementById("preview-filepath"),
    previewContent: document.getElementById("preview-content"),
    btnRefreshTree: document.getElementById("btn-refresh-tree"),
    btnCopyFile: document.getElementById("btn-copy-file"),
    mindDrawer: document.getElementById("mind-drawer"),
    mindDrawerOverlay: document.getElementById("mind-drawer-overlay"),
    btnCloseDrawer: document.getElementById("btn-close-drawer"),
    drawerSeatAvatar: document.getElementById("drawer-seat-avatar"),
    drawerSeatName: document.getElementById("drawer-seat-name"),
    drawerSeatDetails: document.getElementById("drawer-seat-details"),
    drawerThoughtsList: document.getElementById("drawer-thoughts-list"),
    privateFilesList: document.getElementById("private-files-list"),
    privatePreviewPath: document.getElementById("private-preview-path"),
    privatePreviewContent: document.getElementById("private-preview-content"),
    btnRefreshPrivateFiles: document.getElementById("btn-refresh-private-files"),
    drawerDmHistory: document.getElementById("drawer-dm-history"),
    dmInputText: document.getElementById("dm-input-text"),
    btnSendDm: document.getElementById("btn-send-dm"),
    interactionCanvas: document.getElementById("interaction-canvas"),
    replaySlider: document.getElementById("replay-slider"),
    replayCurrSeq: document.getElementById("replay-curr-seq"),
    replayMaxSeq: document.getElementById("replay-max-seq"),
    btnReplayPlay: document.getElementById("btn-replay-play"),
    btnResetGraph: document.getElementById("btn-reset-graph"),
    gitCommitsList: document.getElementById("git-commits-list"),
    gitDiffContent: document.getElementById("git-diff-content"),
    diffCommitInfo: document.getElementById("diff-commit-info"),
    btnRefreshGit: document.getElementById("btn-refresh-git"),
    fwPendingCardsGrid: document.getElementById("fw-pending-cards-grid"),
    fwPendingBadge: document.getElementById("fw-pending-badge"),
    fwAuditTbody: document.getElementById("fw-audit-tbody"),
    btnRefreshFw: document.getElementById("btn-refresh-fw"),
    arenasCardsGrid: document.getElementById("arenas-cards-grid"),
    btnConfirmCreateSession: document.getElementById("btn-confirm-create-session"),
    btnConfirmFork: document.getElementById("btn-confirm-fork"),
  };

  // Color Palette for Council Seats
  const SEAT_COLORS = [
    "#38bdf8", "#10b981", "#c084fc", "#f59e0b",
    "#f43f5e", "#06b6d4", "#a855f7", "#ec4899",
  ];

  function getSeatColor(seatId) {
    if (!seatId) return "#94a3b8";
    let hash = 0;
    for (let i = 0; i < seatId.length; i++) {
      hash = seatId.charCodeAt(i) + ((hash << 5) - hash);
    }
    return SEAT_COLORS[Math.abs(hash) % SEAT_COLORS.length];
  }

  function escapeHtml(str) {
    if (str === null || str === undefined) return "";
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#039;");
  }

  function formatTime(isoStr) {
    if (!isoStr) return "";
    try {
      const d = new Date(isoStr);
      return d.toLocaleTimeString([], { hour12: false, hour: "2-digit", minute: "2-digit", second: "2-digit" });
    } catch {
      return isoStr;
    }
  }

  // =========================================================================
  // API Calls
  // =========================================================================

  async function api(path, options = {}) {
    try {
      const res = await fetch(path, {
        headers: { "Content-Type": "application/json" },
        ...options,
      });
      if (!res.ok) {
        const err = await res.json().catch(() => ({ detail: res.statusText }));
        throw new Error(err.detail || "API request failed");
      }
      return await res.json();
    } catch (e) {
      console.error(`API Error on ${path}:`, e);
      throw e;
    }
  }

  // =========================================================================
  // Coordinator Dormancy Indicator Sync
  // =========================================================================

  function setCoordinatorActivity(isWorking, activeLabel = "Architecting Council...") {
    state.coordinatorBusy = isWorking;

    if (el.studioCoordStatusPill) {
      el.studioCoordStatusPill.classList.toggle("is-working", isWorking);
      el.studioCoordStatusPill.classList.toggle("is-dormant", !isWorking);
    }
    if (el.studioCoordStatusText) {
      el.studioCoordStatusText.textContent = isWorking
        ? `Coordinator: ${activeLabel}`
        : "Coordinator: Idle (Dormant · 0 tokens)";
    }
    if (el.btnCoordinatorToggle) {
      el.btnCoordinatorToggle.classList.toggle("is-active", isWorking);
      el.btnCoordinatorToggle.title = isWorking
        ? `Coordinator: ${activeLabel}`
        : "Coordinator: Idle (Dormant · 0 tokens) — Open Control-Plane (Ctrl+K)";
    }
    if (el.godCoordDormancy) {
      el.godCoordDormancy.textContent = isWorking ? "Active..." : "Idle · 0t";
    }
    if (el.coordDrawerSub) {
      el.coordDrawerSub.textContent = isWorking
        ? `Control-Plane // ${activeLabel}`
        : "Coordinator: Idle (Dormant · 0 tokens)";
    }
    if (el.coordDrawerDormancyBadge) {
      el.coordDrawerDormancyBadge.textContent = isWorking
        ? activeLabel
        : "Idle · Dormant · 0 tokens";
    }
    if (el.coordDrawerDot) {
      el.coordDrawerDot.className = "status-dot " + (isWorking ? "running" : "completed");
    }
  }

  function updateCoordinatorIdentityUI() {
    const prov = state.coordinatorInfo?.provider || "ollama";
    const mod = state.coordinatorInfo?.model_id || "glm-5.3";
    if (el.studioCoordModelText) {
      el.studioCoordModelText.textContent = `Model: ${mod} · ${prov}`;
    }
  }

  // =========================================================================
  // Initialization & Session Management
  // =========================================================================

  async function init() {
    setupEventListeners();
    setCoordinatorActivity(false);
    await loadModelsCatalog();
    await loadArenas();
    await loadSessions();
    initCoordinatorWebSocket();
    loadCoordinatorHistory();

    // Enter specific council ONLY when ?session=<id> matches a valid session;
    // otherwise present the Starting Coordinator Studio.
    const urlParams = new URLSearchParams(window.location.search);
    const sid = urlParams.get("session");
    if (sid && state.sessions.some((s) => s.id === sid)) {
      await selectSession(sid);
    } else {
      openStudioView(false);
    }
  }

  function openStudioView(clearUrlSession = false) {
    if (state.studioAutoEnterTimer) {
      clearTimeout(state.studioAutoEnterTimer);
      state.studioAutoEnterTimer = null;
    }
    if (clearUrlSession) {
      const url = new URL(window.location);
      url.searchParams.delete("session");
      window.history.replaceState({}, "", url);
    }
    switchView("studio");
    renderStudioSessions();
    if (!state.currentSession && el.sessionStatusText) {
      el.sessionStatusText.textContent = "ARCHITECT";
    }
    if (el.studioPromptInput) {
      setTimeout(() => el.studioPromptInput.focus(), 60);
    }
  }

  async function loadSessions() {
    try {
      const sessions = await api("/api/sessions");
      state.sessions = sessions;
      renderSessionPicker();
      renderCouncilSwitcher();
      renderStudioSessions();
    } catch (e) {
      console.error("Failed to load sessions:", e);
    }
  }

  async function loadModelsCatalog() {
    try {
      const catalog = await api("/api/models");
      state.modelsCatalog = catalog.models || [];
      state.configuredProviders = catalog.configured_providers || {};
      if (catalog.coordinator) {
        state.coordinatorInfo = catalog.coordinator;
        updateCoordinatorIdentityUI();
      }
      const activeNames = Object.entries(state.configuredProviders)
        .filter(([, ok]) => ok)
        .map(([name]) => name);

      if (el.providerReadinessBanner) {
        if (activeNames.length > 0) {
          el.providerReadinessBanner.textContent =
            `Configured Providers: ${activeNames.join(", ")} (Coordinator: ${catalog.coordinator?.provider || "mock"} / ${catalog.coordinator?.model_id || ""})`;
        } else {
          el.providerReadinessBanner.textContent = "No external provider keys detected; mock fallback active.";
        }
      }

      if (el.hotAddProvider) {
        const preferredProvider = state.configuredProviders.ollama
          ? "ollama"
          : (activeNames[0] || "ollama");
        el.hotAddProvider.value = preferredProvider;
        syncHotAddModelOptions(preferredProvider, true);
      }
    } catch (e) {
      console.warn("Could not load /api/models catalog:", e);
    }
  }

  function syncHotAddModelOptions(provider, resetInput = false) {
    const defaults = {
      ollama: "glm-5.3",
      anthropic: "claude-3-7-sonnet-latest",
      openai: "gpt-4o",
      deepseek: "deepseek-reasoner",
      gemini: "gemini-2.0-flash",
      openrouter: "openai/gpt-4o",
    };
    const matching = (state.modelsCatalog || []).filter((m) => m.provider === provider);
    if (el.hotAddModelsList) {
      el.hotAddModelsList.innerHTML = "";
      matching.forEach((m) => {
        const opt = document.createElement("option");
        opt.value = m.model_id;
        el.hotAddModelsList.appendChild(opt);
      });
    }
    if (resetInput && el.hotAddModel) {
      el.hotAddModel.value = (matching[0] && matching[0].model_id) || defaults[provider] || "";
    }
  }

  async function loadArenas() {
    try {
      const arenas = await api("/api/arenas");
      state.arenas = arenas;
      renderArenasModal();
    } catch (e) {
      console.error("Failed to load arenas:", e);
    }
  }

  function renderStudioSessions() {
    if (!el.studioSessionsGrid) return;
    const sessions = state.sessions || [];
    if (el.studioSessionsCount) {
      el.studioSessionsCount.textContent = `${sessions.length} ${sessions.length === 1 ? "council" : "councils"}`;
    }

    if (sessions.length === 0) {
      el.studioSessionsGrid.innerHTML =
        '<div class="empty-state">No councils created yet. Describe your first council above or launch a Starter Arena.</div>';
      return;
    }

    el.studioSessionsGrid.innerHTML = "";
    sessions.forEach((s) => {
      const card = document.createElement("div");
      card.className = "studio-session-card";
      const status = s.status || "PAUSED";
      let badgeCls = "badge-paused";
      if (status === "RUNNING") badgeCls = "badge-active";
      else if (status === "AWAITING_REVIEW" || status === "CLOSING_WINDOW") badgeCls = "badge-review";
      else if (status === "COMPLETED" || status === "TERMINATED") badgeCls = "badge-completed";

      card.innerHTML = `
        <div class="studio-session-top">
          <span class="studio-session-title" title="${escapeHtml(s.title || s.id)}">${escapeHtml(s.title || s.id)}</span>
          <span class="switcher-item-badge ${badgeCls}">${escapeHtml(status)}</span>
        </div>
        <div class="studio-session-obj">${escapeHtml(s.objective || "Autonomous multi-seat council session.")}</div>
        <div class="studio-session-meta">
          <span>${s.seat_count || 0} seats &bull; ${s.event_count || 0} events</span>
          <span>$${Number(s.total_cost_usd || 0).toFixed(2)} / $${Number(s.budget_limit_usd || 10).toFixed(0)}</span>
        </div>
      `;
      card.addEventListener("click", () => selectSession(s.id));
      el.studioSessionsGrid.appendChild(card);
    });
  }

  // =========================================================================
  // Starting Coordinator Studio Architecting Flow
  // =========================================================================

  async function architectCouncilFromStudio() {
    if (!el.studioPromptInput || !el.studioCastStage) return;
    const prompt = el.studioPromptInput.value.trim();
    if (!prompt) {
      el.studioPromptInput.focus();
      return;
    }
    const budget = parseFloat(el.studioBudgetInput?.value || "10") || 10.0;

    if (state.studioAutoEnterTimer) {
      clearTimeout(state.studioAutoEnterTimer);
      state.studioAutoEnterTimer = null;
    }

    const prevSessionIds = new Set(state.sessions.map((s) => s.id));
    const prov = state.coordinatorInfo?.provider || "ollama";
    const mod = state.coordinatorInfo?.model_id || "glm-5.3";

    setCoordinatorActivity(true, "Architecting Council...");
    if (el.btnStudioArchitect) el.btnStudioArchitect.disabled = true;

    el.studioCastStage.style.display = "flex";
    el.studioCastStage.innerHTML = `
      <div class="studio-working-state">
        <div class="studio-spinner"></div>
        <div>
          <div style="font-weight:700; font-size:13px; color:#f8fafc;">
            Starting Coordinator (${escapeHtml(mod)} · ${escapeHtml(prov)}) is casting your council...
          </div>
          <div style="font-size:11.5px; color:var(--text-secondary); margin-top:2px;">
            Selecting complementary epistemic roles, diverse model families, and validating objective sovereignty.
          </div>
        </div>
      </div>
    `;

    try {
      const fullMessage = `${prompt}\n\n[Observer Budget Cap: $${budget.toFixed(2)} USD]`;
      const res = await api("/api/coordinator/message", {
        method: "POST",
        body: JSON.stringify({
          message: fullMessage,
          active_session_id: null,
        }),
      });

      // Dedup any WS echo for this exact turn
      state.lastCoordResponseKey = (res.response || "").trim();
      state.lastCoordResponseAt = Date.now();

      const toolCalls = Array.isArray(res.tool_calls) ? res.tool_calls : [];
      const createCall = toolCalls.find((tc) => tc.name === "create_council");
      const richLaunchCard = (Array.isArray(res.launch_cards) && res.launch_cards[0]) || res.launch_card || null;
      if (createCall || richLaunchCard) {
        state.lastLaunchCardKey = JSON.stringify((createCall && createCall.arguments) || richLaunchCard || {});
        state.lastLaunchCardAt = Date.now();
      }

      // Sync drawer chat history cleanly
      renderCoordMessage("user", fullMessage, [], new Date().toISOString());
      renderCoordMessage("coordinator", res.response || res.content || "", toolCalls, new Date().toISOString());

      await loadSessions();
      setCoordinatorActivity(false);

      const cardArgs = (richLaunchCard && richLaunchCard.seats ? richLaunchCard : null) || (createCall && createCall.arguments) || null;
      const directSessionId = res.created_session_id || (richLaunchCard && richLaunchCard.session_id) || null;

      if (cardArgs || directSessionId) {
        const args = cardArgs || {};
        const createdSession = directSessionId
          ? (state.sessions.find((s) => s.id === directSessionId) || { id: directSessionId })
          : findNewlyCreatedSession(prevSessionIds, args.name || args.title);
        const createdId = directSessionId || (createdSession ? createdSession.id : null);
        renderStudioCastResult({
          title: args.name || args.title || "Autonomous Sovereign Council",
          objective: args.objective || prompt,
          budgetUsd: Number(args.budget_usd || args.budget_limit_usd || budget),
          seats: args.seats || [],
          coordinatorReply: res.response || "Council provisioned and active.",
          createdSessionId: createdId,
          costUsd: res.cost_usd || 0,
        });
      } else {
        // Coordinator answered conversationally without calling create_council yet
        renderStudioConversationalReply(res.response || "Coordinator replied.", prompt, budget);
      }
    } catch (e) {
      setCoordinatorActivity(false);
      el.studioCastStage.innerHTML = `
        <div class="studio-cast-header">
          <div class="studio-cast-title-wrap">
            <span class="studio-cast-kicker" style="color:var(--accent-rose);">ARCHITECTING ERROR</span>
            <div class="studio-cast-title">Coordinator could not spin up council</div>
          </div>
        </div>
        <div class="studio-coord-reply-note" style="color:#fda4af;">${escapeHtml(e.message)}</div>
      `;
    } finally {
      if (el.btnStudioArchitect) el.btnStudioArchitect.disabled = false;
    }
  }

  function findNewlyCreatedSession(prevIds, expectedTitle) {
    const fresh = state.sessions.find((s) => !prevIds.has(s.id));
    if (fresh) return fresh;
    if (expectedTitle) {
      const byTitle = state.sessions.find((s) => s.title === expectedTitle);
      if (byTitle) return byTitle;
    }
    return state.sessions[0] || null;
  }

  function renderStudioCastResult({ title, objective, budgetUsd, seats, coordinatorReply, createdSessionId, costUsd }) {
    if (!el.studioCastStage) return;

    const seatsHtml = (seats || []).map((s, idx) => {
      const sid = s.id || `seat_${idx + 1}`;
      const avatar = getAvatarEmoji(s.role_brief || s.display_name || "");
      return `
        <div class="studio-member-card">
          <div class="studio-member-top">
            <div class="studio-member-identity">
              <span>${avatar}</span>
              <span class="studio-member-name" title="${escapeHtml(s.display_name || sid)}">${escapeHtml(s.display_name || sid)}</span>
            </div>
            <span class="studio-member-model">${escapeHtml(s.provider || "api")} / ${escapeHtml(s.model_id || "")}</span>
          </div>
          <div style="font-family:var(--font-mono); font-size:10px; color:var(--accent-blue);">${escapeHtml(sid)}</div>
          <div class="studio-member-brief">${escapeHtml(s.role_brief || "Autonomous Epistemic Specialist")}</div>
        </div>
      `;
    }).join("");

    const statusBadge = createdSessionId
      ? '<span class="switcher-item-badge badge-active">RUNNING</span>'
      : '<span class="switcher-item-badge badge-paused">BLUEPRINT READY</span>';

    const autoEnterNotice = createdSessionId
      ? `<span class="studio-enter-countdown" style="font-family:var(--font-mono); font-size:11px; color:var(--accent-emerald);">● Coordinator: Idle (Dormant · 0 tokens) — Entering live Council Room...</span>`
      : `<span style="font-family:var(--font-mono); font-size:11px; color:var(--accent-emerald);">● Coordinator: Idle (Dormant · 0 tokens)</span>`;

    const actionButtons = createdSessionId
      ? `
        <div style="display:flex; gap:8px; align-items:center;">
          <button class="btn btn-sm btn-ghost btn-studio-stay" type="button">Stay in Studio</button>
          <button class="btn btn-sm btn-primary btn-studio-enter-live" type="button">Enter Live Council Room →</button>
        </div>
      `
      : `
        <button class="btn btn-sm btn-primary btn-studio-provision-card" type="button">Spin Up &amp; Enter Council ⚡</button>
      `;

    el.studioCastStage.style.display = "flex";
    el.studioCastStage.innerHTML = `
      <div class="studio-cast-header">
        <div class="studio-cast-title-wrap">
          <span class="studio-cast-kicker">${createdSessionId ? "COUNCIL SPUN UP BY STARTING COORDINATOR" : "PROPOSED COUNCIL CAST"}</span>
          <div class="studio-cast-title">${escapeHtml(title)}</div>
        </div>
        <div style="display:flex; align-items:center; gap:8px;">
          ${createdSessionId ? `<span class="badge badge-dim">${escapeHtml(createdSessionId)}</span>` : ""}
          <span class="badge badge-blue">$${Number(budgetUsd || 10).toFixed(2)} cap</span>
          ${statusBadge}
        </div>
      </div>

      <div class="studio-cast-objective">
        <div style="font-family:var(--font-mono); font-size:10px; color:var(--text-muted); margin-bottom:4px;">OBJECTIVE</div>
        <div>${escapeHtml(objective)}</div>
      </div>

      ${seats && seats.length > 0 ? `<div class="studio-cast-grid">${seatsHtml}</div>` : ""}

      ${coordinatorReply ? `<div class="studio-coord-reply-note">${escapeHtml(coordinatorReply)}</div>` : ""}

      <div class="studio-cast-footer">
        ${autoEnterNotice}
        ${actionButtons}
      </div>
    `;

    if (createdSessionId) {
      const enterBtn = el.studioCastStage.querySelector(".btn-studio-enter-live");
      const stayBtn = el.studioCastStage.querySelector(".btn-studio-stay");
      const countdownEl = el.studioCastStage.querySelector(".studio-enter-countdown");

      enterBtn?.addEventListener("click", () => {
        if (state.studioAutoEnterTimer) {
          clearTimeout(state.studioAutoEnterTimer);
          state.studioAutoEnterTimer = null;
        }
        selectSession(createdSessionId);
      });

      stayBtn?.addEventListener("click", () => {
        if (state.studioAutoEnterTimer) {
          clearTimeout(state.studioAutoEnterTimer);
          state.studioAutoEnterTimer = null;
        }
        if (countdownEl) {
          countdownEl.textContent = "● Coordinator: Idle (Dormant · 0 tokens) — Council running in background.";
        }
        stayBtn.style.display = "none";
      });

      state.studioAutoEnterTimer = setTimeout(() => {
        state.studioAutoEnterTimer = null;
        if (state.activeView === "studio") {
          selectSession(createdSessionId);
        }
      }, 1400);
    } else {
      const provBtn = el.studioCastStage.querySelector(".btn-studio-provision-card");
      provBtn?.addEventListener("click", async () => {
        provBtn.disabled = true;
        try {
          const payload = {
            title,
            objective,
            budget_limit_usd: Number(budgetUsd || 10),
            seats: (seats || []).map((s, idx) => ({
              id: s.id || `seat_${idx + 1}`,
              display_name: s.display_name || `Seat ${idx + 1}`,
              provider: s.provider || "ollama",
              model_id: s.model_id || "glm-5.3",
              role_brief: s.role_brief || "Autonomous Specialist",
            })),
          };
          const created = await api("/api/sessions", {
            method: "POST",
            body: JSON.stringify(payload),
          });
          if (created.session_id) {
            await api(`/api/sessions/${created.session_id}/resume`, { method: "POST" }).catch(() => {});
            await loadSessions();
            await selectSession(created.session_id);
          }
        } catch (err) {
          alert(`Failed to launch council: ${err.message}`);
          provBtn.disabled = false;
        }
      });
    }
  }

  function renderStudioConversationalReply(replyText, originalPrompt, budget) {
    if (!el.studioCastStage) return;
    el.studioCastStage.style.display = "flex";
    el.studioCastStage.innerHTML = `
      <div class="studio-cast-header">
        <div class="studio-cast-title-wrap">
          <span class="studio-cast-kicker">COORDINATOR RESPONSE</span>
          <div class="studio-cast-title">Review or spin up immediately</div>
        </div>
        <span class="badge badge-emerald">Idle · Dormant · 0 tokens</span>
      </div>
      <div class="studio-coord-reply-note">${escapeHtml(replyText)}</div>
      <div class="studio-cast-footer">
        <span style="font-size:11px; color:var(--text-muted);">Refine your prompt above or quick-spin a council directly from this brief.</span>
        <div style="display:flex; gap:8px;">
          <button class="btn btn-sm btn-outline btn-studio-open-chat" type="button">Continue in Chat</button>
          <button class="btn btn-sm btn-primary btn-studio-quick-spin" type="button">Spin Up Default Council ⚡</button>
        </div>
      </div>
    `;
    el.studioCastStage.querySelector(".btn-studio-open-chat")?.addEventListener("click", openCoordinatorDrawer);
    el.studioCastStage.querySelector(".btn-studio-quick-spin")?.addEventListener("click", async () => {
      try {
        const shortTitle = originalPrompt.split(/[.!?\n]/)[0].trim().slice(0, 48) || "Sovereign Council";
        const created = await api("/api/sessions", {
          method: "POST",
          body: JSON.stringify({
            title: shortTitle,
            objective: originalPrompt,
            budget_limit_usd: budget,
          }),
        });
        if (created.session_id) {
          await api(`/api/sessions/${created.session_id}/resume`, { method: "POST" }).catch(() => {});
          await loadSessions();
          await selectSession(created.session_id);
        }
      } catch (err) {
        alert(`Failed to spin up council: ${err.message}`);
      }
    });
  }

  function renderCouncilSwitcher() {
    if (!el.btnCouncilSwitcher) return;
    const current = state.sessions.find((s) => s.id === state.currentSessionId);
    if (current) {
      el.currentCouncilLabel.textContent = current.title || current.id;
      const dot = el.btnCouncilSwitcher.querySelector(".switcher-dot");
      if (dot) {
        const isRev = current.status === "AWAITING_REVIEW" || current.status === "CLOSING_WINDOW";
        dot.className = "switcher-dot status-dot " + (current.status === "RUNNING" ? "running" : (isRev ? "review" : "paused"));
      }
    } else {
      el.currentCouncilLabel.textContent = "Select Council";
    }

    const active = state.sessions.filter((s) => s.status === "RUNNING");
    const review = state.sessions.filter((s) => s.status === "AWAITING_REVIEW" || s.status === "CLOSING_WINDOW");
    const paused = state.sessions.filter((s) => s.status === "PAUSED" || s.status === "QUIET_PARKED" || s.status === "BUDGET_PAUSED");
    const archived = state.sessions.filter((s) => s.status === "COMPLETED" || s.status === "TERMINATED");

    function renderGroup(container, list, badgeClass, defaultBadge) {
      if (!container) return;
      container.innerHTML = "";
      if (list.length === 0) {
        container.innerHTML = '<div class="switcher-item dim" style="cursor: default;">(None)</div>';
        return;
      }
      list.forEach((s) => {
        const item = document.createElement("div");
        item.className = "switcher-item" + (s.id === state.currentSessionId ? " selected" : "");
        item.innerHTML = `
          <div class="switcher-item-main">
            <span class="switcher-item-title">${escapeHtml(s.title || s.id)}</span>
            <span class="switcher-item-meta">${escapeHtml(s.id.slice(0, 16))} &bull; ${s.seat_count || 0} seats &bull; $${Number(s.total_cost_usd || 0).toFixed(2)}</span>
          </div>
          <span class="switcher-item-badge ${badgeClass}">${escapeHtml(s.status || defaultBadge)}</span>
        `;
        item.addEventListener("click", () => {
          if (el.councilSwitcherMenu) el.councilSwitcherMenu.style.display = "none";
          selectSession(s.id);
        });
        container.appendChild(item);
      });
    }

    renderGroup(el.switcherActiveList, active, "badge-active", "RUNNING");
    renderGroup(el.switcherReviewList, review, "badge-review", "REVIEW");
    renderGroup(el.switcherPausedList, paused, "badge-paused", "PAUSED");
    renderGroup(el.switcherArchivedList, archived, "badge-completed", "ARCHIVED");
  }

  function updateClosingBanner() {
    if (!el.closingBanner) return;
    const s = state.currentSession;
    if (!s) {
      el.closingBanner.style.display = "none";
      return;
    }

    const totalSeats = s.total_active || (state.seats && state.seats.length ? state.seats.length : 3);
    const agreed = s.agreed_count !== undefined && s.agreed_count !== null ? s.agreed_count : 1;

    if (s.status === "CLOSING_WINDOW") {
      el.closingBanner.style.display = "flex";
      el.closingBanner.className = "closing-window-banner";
      if (el.closingBannerIcon) el.closingBannerIcon.textContent = "🗳️";
      if (el.closingBannerTitle) el.closingBannerTitle.textContent = "Closing Ticket Active — All Members Must Agree";
      if (el.closingBannerCounter) {
        el.closingBannerCounter.style.display = "inline-flex";
        el.closingBannerCounter.textContent = `${agreed}/${totalSeats} Agreed`;
        el.closingBannerCounter.className = "agreement-counter-badge " + (agreed >= totalSeats ? "all-agreed" : "pending");
      }
      const initiator = s.closing_initiator_seat_id ? `Seat '${s.closing_initiator_seat_id}'` : "A council seat";
      if (el.closingBannerDesc) {
        el.closingBannerDesc.textContent = `${initiator} issued a Closing Ticket (${agreed}/${totalSeats} members agreed). All active council members must agree before asking the Coordinator to handle from there.`;
      }
    } else if (s.status === "AWAITING_REVIEW") {
      el.closingBanner.style.display = "flex";
      el.closingBanner.className = "closing-window-banner awaiting-review";
      if (el.closingBannerIcon) el.closingBannerIcon.textContent = "🏁";
      if (el.closingBannerTitle) el.closingBannerTitle.textContent = "Unanimous Consensus Reached — Handoff to Coordinator";
      if (el.closingBannerCounter) {
        el.closingBannerCounter.style.display = "inline-flex";
        el.closingBannerCounter.textContent = `${totalSeats}/${totalSeats} Unanimous`;
        el.closingBannerCounter.className = "agreement-counter-badge all-agreed";
      }
      if (el.closingBannerDesc) {
        el.closingBannerDesc.textContent = `All council members (${totalSeats}/${totalSeats}) agreed to close. Coordinator is handling executive debrief and handoff.`;
      }
    } else {
      el.closingBanner.style.display = "none";
      if (el.closingBannerCounter) el.closingBannerCounter.style.display = "none";
    }
  }

  function renderSessionPicker() {
    el.sessionSelect.innerHTML = "";
    if (state.sessions.length === 0) {
      const opt = document.createElement("option");
      opt.value = "";
      opt.textContent = "No sessions found";
      el.sessionSelect.appendChild(opt);
      return;
    }

    state.sessions.forEach((s) => {
      const opt = document.createElement("option");
      opt.value = s.id;
      opt.textContent = `${s.title} (${s.id.slice(0, 14)})`;
      if (s.id === state.currentSessionId) opt.selected = true;
      el.sessionSelect.appendChild(opt);
    });
  }

  async function selectSession(sessionId) {
    if (!sessionId) return;
    if (state.studioAutoEnterTimer) {
      clearTimeout(state.studioAutoEnterTimer);
      state.studioAutoEnterTimer = null;
    }
    state.currentSessionId = sessionId;
    const url = new URL(window.location);
    url.searchParams.set("session", sessionId);
    window.history.replaceState({}, "", url);

    if (state.activeView === "studio") {
      switchView("deck");
    }

    renderSessionPicker();
    renderCouncilSwitcher();

    // Fetch full session details
    try {
      const session = await api(`/api/sessions/${sessionId}`);
      state.currentSession = session;
      updateHeaderTelemetry();
      updateClosingBanner();
      if (el.coordSessionFocus) {
        el.coordSessionFocus.textContent = `Focus: ${sessionId} (${session.title || ""})`;
      }
      await loadSeats();
      await loadEvents();
      await loadPendingFirewall();
      await loadSharedTree();
      await loadGitLog();

      // Update Stage Iframe
      updateStageIframe();

      // Connect WebSocket
      connectWebSocket(sessionId);

      // Redraw Interaction Graph
      renderInteractionGraph();
    } catch (e) {
      console.error(`Error selecting session ${sessionId}:`, e);
    }
  }

  // =========================================================================
  // WebSocket Hub Connection
  // =========================================================================

  let wsReconnectDelay = 1500;

  function connectWebSocket(sessionId) {
    if (state.ws) {
      state.ws.onopen = null;
      state.ws.onclose = null;
      state.ws.onerror = null;
      state.ws.onmessage = null;
      try { state.ws.close(); } catch (_) {}
      state.ws = null;
    }
    if (state.wsReconnectTimer) {
      clearTimeout(state.wsReconnectTimer);
      state.wsReconnectTimer = null;
    }

    const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
    const wsUrl = `${proto}//${window.location.host}/ws/${sessionId}`;

    try {
      state.ws = new WebSocket(wsUrl);

      state.ws.onopen = () => {
        console.log(`[WS] Connected to session ${sessionId}`);
        wsReconnectDelay = 1500;
        try {
          state.ws.send(JSON.stringify({ action: "ping" }));
        } catch (_) {}
      };

      state.ws.onmessage = (event) => {
        try {
          const data = JSON.parse(event.data);
          handleWebSocketMessage(data);
        } catch (err) {
          console.warn("[WS] Non-JSON message received:", event.data);
        }
      };

      state.ws.onclose = () => {
        console.log(`[WS] Disconnected, scheduling reconnect in ${wsReconnectDelay}ms...`);
        state.wsReconnectTimer = setTimeout(() => {
          if (state.currentSessionId === sessionId) {
            connectWebSocket(sessionId);
          }
        }, wsReconnectDelay);
        wsReconnectDelay = Math.min(wsReconnectDelay * 1.5, 10000);
      };

      state.ws.onerror = (err) => {
        console.warn("[WS] Error:", err);
        try { state.ws.close(); } catch (_) {}
      };
    } catch (e) {
      console.error("[WS] Connection failed:", e);
    }
  }

  function handleWebSocketMessage(msg) {
    switch (msg.type) {
      case "EVENT":
        if (msg.event) {
          appendEvent(msg.event);
          updateTelemetryFromEvent(msg.event);
        }
        break;

      case "STAGE_RELOAD":
        reloadStageIframe();
        break;

      case "SESSION_STATE": {
        const sMatch = state.sessions.find((s) => s.id === (msg.session_id || state.currentSessionId));
        if (sMatch) sMatch.status = msg.status;
        if (state.currentSession && (!msg.session_id || state.currentSession.id === msg.session_id)) {
          state.currentSession.status = msg.status;
          updateHeaderTelemetry();
          updateClosingBanner();
        }
        renderCouncilSwitcher();
        renderStudioSessions();
        break;
      }

      case "CLOSING_WINDOW":
      case "AWAITING_REVIEW": {
        const sRev = state.sessions.find((s) => s.id === (msg.session_id || state.currentSessionId));
        if (sRev) sRev.status = msg.status || msg.type;
        if (state.currentSession && (!msg.session_id || state.currentSession.id === msg.session_id)) {
          state.currentSession.status = msg.status || msg.type;
          state.currentSession.closing_initiator_seat_id = msg.closing_initiator_seat_id || msg.initiator_seat_id;
          if (msg.agreed_count !== undefined) {
            state.currentSession.agreed_count = msg.agreed_count;
          }
          if (msg.total_active !== undefined) {
            state.currentSession.total_active = msg.total_active;
          }
          updateHeaderTelemetry();
          updateClosingBanner();
        }
        renderCouncilSwitcher();
        renderStudioSessions();
        break;
      }

      case "ROOM_EVENT":
        if (msg.agreed_count !== undefined && state.currentSession) {
          state.currentSession.agreed_count = msg.agreed_count;
          state.currentSession.total_active = msg.total_active;
          updateClosingBanner();
        }
        break;

      case "FIREWALL_RESOLVED":
        loadPendingFirewall();
        break;

      case "SEAT_STATE":
        updateSeatState(msg.seat_id, msg.state, msg.total_cost_usd);
        break;

      default:
        break;
    }
  }

  // =========================================================================
  // Stage Live Playground
  // =========================================================================

  function updateStageIframe() {
    if (!state.currentSessionId) return;
    const stageUrl = `/stage/${state.currentSessionId}/index.html`;
    el.stageIframe.src = stageUrl;
  }

  function reloadStageIframe() {
    if (!state.currentSessionId) return;
    const stageUrl = `/stage/${state.currentSessionId}/index.html?t=${Date.now()}`;
    el.stageIframe.src = stageUrl;
  }

  // =========================================================================
  // Telemetry & Header Controls
  // =========================================================================

  function updateHeaderTelemetry() {
    if (!state.currentSession) return;
    const s = state.currentSession;

    // Status Pill
    el.sessionStatusText.textContent = s.status;
    const isReview = s.status === "AWAITING_REVIEW" || s.status === "CLOSING_WINDOW";
    el.sessionStatusPill.querySelector(".status-dot").className =
      "status-dot " + (s.status === "RUNNING" ? "running" : (isReview ? "review" : "paused"));

    updateClosingBanner();
    renderCouncilSwitcher();

    // Spend Meter
    const spend = Number(s.total_cost_usd || 0);
    const limit = Number(s.budget_limit_usd || 10.0);
    el.liveSpendVal.textContent = `$${spend.toFixed(3)}`;
    el.budgetLimitVal.textContent = `$${limit.toFixed(2)}`;
    const pct = Math.min(100, Math.max(0, (spend / limit) * 100));
    el.spendBarFill.style.width = `${pct}%`;

    if (pct > 85) {
      el.spendBarFill.style.background = "var(--accent-rose)";
    } else {
      el.spendBarFill.style.background = "linear-gradient(90deg, var(--accent-blue), var(--accent-emerald))";
    }

    // Active Sandbox Execution indicator
    const hasExecuting = state.seats.some((seat) => seat.state === "THINKING" || seat.state === "EXECUTING");
    if (hasExecuting) {
      el.bwrapIndicator.style.background = "var(--accent-emerald)";
      el.bwrapIndicator.classList.add("pulse-ring");
    } else {
      el.bwrapIndicator.style.background = "#64748b";
      el.bwrapIndicator.classList.remove("pulse-ring");
    }
  }

  function updateTelemetryFromEvent(ev) {
    if (ev.cost_usd && state.currentSession) {
      state.currentSession.total_cost_usd = (state.currentSession.total_cost_usd || 0) + ev.cost_usd;
      updateHeaderTelemetry();
    }
    if (ev.wave_id) {
      el.currentWaveNumber.textContent = `#${ev.wave_id}`;
    }
    renderMentionTargetOptions();
  }

  // =========================================================================
  // Members Roster & Seat Cards
  // =========================================================================

  async function loadSeats() {
    if (!state.currentSessionId) return;
    try {
      const seats = await api(`/api/sessions/${state.currentSessionId}/seats`);
      state.seats = seats;
      renderSeatsRoster();
      renderMentionTargetOptions();
      updateHeaderTelemetry();
    } catch (e) {
      console.error("Failed to load seats:", e);
    }
  }

  function renderSeatsRoster() {
    el.seatsList.innerHTML = "";
    el.rosterSeatCount.textContent = `${state.seats.length} seats`;

    if (state.seats.length === 0) {
      el.seatsList.innerHTML = '<div class="empty-state">No seats configured for this session.</div>';
      return;
    }

    state.seats.forEach((seat) => {
      const card = document.createElement("div");
      card.className = "seat-card";
      card.dataset.seatId = seat.id;

      const seatColor = getSeatColor(seat.id);
      const rawState = (seat.state || "PARKED").toUpperCase();
      const stateClass = `state-${rawState.toLowerCase()}`;

      card.innerHTML = `
        <div class="seat-card-top">
          <span class="seat-id-badge" style="color: ${seatColor}" title="${escapeHtml(seat.id)}">● ${escapeHtml(seat.id)}</span>
          <span class="seat-state-tag ${stateClass}">${escapeHtml(rawState)}</span>
        </div>
        <div class="seat-card-main">
          <div class="seat-avatar" style="border-color: ${seatColor}">
            <span>${getAvatarEmoji(seat.role_brief || seat.display_name)}</span>
          </div>
          <div class="seat-meta">
            <span class="seat-name" title="${escapeHtml(seat.display_name)}">${escapeHtml(seat.display_name)}</span>
            <span class="seat-model" title="${escapeHtml(seat.model_id)}">${escapeHtml(seat.model_id)}</span>
          </div>
        </div>
        ${seat.role_brief ? `<div class="seat-role-snippet" title="${escapeHtml(seat.role_brief)}">${escapeHtml(seat.role_brief)}</div>` : ""}
        <div class="seat-card-metrics">
          <span>Spend: $${Number(seat.total_cost_usd || 0).toFixed(3)}</span>
          <span>${escapeHtml(seat.provider || "api")}</span>
        </div>
        <div class="seat-card-actions">
          <button class="btn btn-xs btn-outline btn-open-mind" type="button" data-seat-id="${escapeHtml(seat.id)}">Mind</button>
          <button class="btn btn-xs btn-primary btn-open-dm" type="button" data-seat-id="${escapeHtml(seat.id)}">Direct DM</button>
          <button class="btn btn-xs btn-ghost btn-retire-seat" type="button" data-seat-id="${escapeHtml(seat.id)}" title="Hot-remove seat" style="color:var(--accent-rose);">✕</button>
        </div>
      `;

      card.querySelector(".btn-open-mind").addEventListener("click", () => openMindDrawer(seat.id, "thoughts"));
      card.querySelector(".btn-open-dm").addEventListener("click", () => openMindDrawer(seat.id, "dm"));
      card.querySelector(".btn-retire-seat")?.addEventListener("click", () => hotRemoveSeat(seat.id));

      el.seatsList.appendChild(card);
    });
  }

  function updateSeatState(seatId, newState, cost) {
    const seat = state.seats.find((s) => s.id === seatId);
    if (seat) {
      seat.state = newState;
      if (cost !== undefined) seat.total_cost_usd = cost;
      renderSeatsRoster();
      updateHeaderTelemetry();
    }
  }

  function getAvatarEmoji(text) {
    const t = (text || "").toLowerCase();
    if (t.includes("architect") || t.includes("system")) return "📐";
    if (t.includes("mechanic") || t.includes("physics")) return "⚙️";
    if (t.includes("visual") || t.includes("fx") || t.includes("artist")) return "🎨";
    if (t.includes("tester") || t.includes("qa") || t.includes("bot")) return "🎯";
    if (t.includes("math") || t.includes("theorist")) return "∳";
    if (t.includes("counterexample") || t.includes("smt") || t.includes("z3")) return "⚡";
    if (t.includes("alpha") || t.includes("quant")) return "📈";
    if (t.includes("risk") || t.includes("officer")) return "🛡️";
    if (t.includes("debate") || t.includes("affirmative")) return "⚖️";
    if (t.includes("negative") || t.includes("skeptic")) return "🔍";
    if (t.includes("audit") || t.includes("security")) return "🛡️";
    return "🤖";
  }

  function renderMentionTargetOptions() {
    el.broadcastMentionTarget.innerHTML = '<option value="ALL">@all (Wake Whole Council)</option>';
    state.seats.forEach((s) => {
      const opt = document.createElement("option");
      opt.value = s.id;
      opt.textContent = `@${s.id} (${s.display_name})`;
      el.broadcastMentionTarget.appendChild(opt);
    });
  }

  // =========================================================================
  // Shared Board & Whisper Radar
  // =========================================================================

  async function loadEvents() {
    if (!state.currentSessionId) return;
    try {
      const events = await api(`/api/sessions/${state.currentSessionId}/events?limit=300`);
      state.events = events;
      renderBoardFeed();
      updateTimelineSlider();
    } catch (e) {
      console.error("Failed to load events:", e);
    }
  }

  function appendEvent(ev) {
    if (state.events.some((e) => e.seq_id === ev.seq_id)) return;
    state.events.push(ev);

    if (ev.event_type === "TOOL_RESULT" || ev.event_type === "GIT_COMMIT") {
      const p = JSON.stringify(ev.payload || {});
      if (p.includes("/shared/web/") || p.includes("index.html")) {
        reloadStageIframe();
      }
    }

    renderBoardEvent(ev);
    updateTimelineSlider();
    renderInteractionGraph();

    if (state.autoscroll) {
      el.boardFeed.scrollTop = el.boardFeed.scrollHeight;
    }
  }

  function renderBoardFeed() {
    el.boardFeed.innerHTML = "";
    if (state.events.length === 0) {
      el.boardFeed.innerHTML = `
        <div class="feed-welcome">
          <h3>Sovereign Council Shared Board Ready</h3>
          <p>Events, thoughts, tool executions, and whispers will stream here in real-time.</p>
        </div>
      `;
      return;
    }

    let lastWave = null;
    state.events.forEach((ev) => {
      if (!isEventVisible(ev)) return;

      if (ev.wave_id && ev.wave_id !== lastWave) {
        lastWave = ev.wave_id;
        const divider = document.createElement("div");
        divider.className = "wave-divider";
        divider.textContent = `WAVE #${ev.wave_id}`;
        el.boardFeed.appendChild(divider);
      }

      renderBoardEvent(ev);
    });

    if (state.autoscroll) {
      el.boardFeed.scrollTop = el.boardFeed.scrollHeight;
    }
  }

  function isEventVisible(ev) {
    if (ev.event_type === "WHISPER" && !state.whisperRadar) {
      return false;
    }
    if (state.filter !== "all") {
      if (state.filter === "TOOL_CALL") {
        if (ev.event_type !== "TOOL_CALL" && ev.event_type !== "TOOL_RESULT") {
          return false;
        }
      } else if (state.filter === "BOARD_POST") {
        if (ev.event_type !== "BOARD_POST" && ev.event_type !== "OBSERVER_POST") {
          return false;
        }
      } else if (state.filter === "SYSTEM_NOTE") {
        if (
          ev.event_type !== "SYSTEM_NOTE" &&
          ev.event_type !== "SEAT_JOINED" &&
          ev.event_type !== "SEAT_REMOVED" &&
          ev.event_type !== "HANDOFF"
        ) {
          return false;
        }
      } else if (ev.event_type !== state.filter) {
        return false;
      }
    }
    return true;
  }

  function renderBoardEvent(ev) {
    if (!isEventVisible(ev)) return;

    const card = document.createElement("div");
    card.className = "event-card";
    card.id = `event-${ev.seq_id}`;

    let authorName = ev.seat_id || "System";
    const color = getSeatColor(ev.seat_id);
    let avatarEmoji = "⚡";

    const seat = state.seats.find((s) => s.id === ev.seat_id);
    if (seat) {
      authorName = `${seat.display_name} (${seat.id})`;
      avatarEmoji = getAvatarEmoji(seat.role_brief);
    }

    if (ev.event_type === "WHISPER") {
      card.classList.add("is-whisper");
      const targetSeats = Array.isArray(ev.target_seats) ? ev.target_seats.join(", ") : "";
      card.innerHTML = `
        <div class="event-header">
          <div class="event-author-wrap">
            <span class="whisper-badge-header">🔒 WHISPER RADAR: ${escapeHtml(ev.seat_id)} ➔ ${escapeHtml(targetSeats)}</span>
          </div>
          <span class="event-meta-tag">#${ev.seq_id} &bull; ${formatTime(ev.created_at)}</span>
        </div>
        <div class="event-body">${formatMarkdown(ev.payload?.message || ev.payload?.content || "")}</div>
      `;
    } else if (ev.event_type === "OBSERVER_POST") {
      card.classList.add("is-observer");
      card.innerHTML = `
        <div class="event-header">
          <div class="event-author-wrap">
            <span class="event-avatar" style="border: 2px solid var(--accent-blue);">👁️</span>
            <span class="event-author-name" style="color: var(--accent-blue);">OBSERVER BROADCAST</span>
          </div>
          <span class="event-meta-tag">#${ev.seq_id} &bull; ${formatTime(ev.created_at)}</span>
        </div>
        <div class="event-body">${formatMarkdown(ev.payload?.content || ev.payload?.message || "")}</div>
      `;
    } else if (ev.event_type === "COORDINATOR_PETITION" || ev.event_type === "SIGNAL_COORDINATOR") {
      card.classList.add("is-petition");
      card.innerHTML = `
        <div class="event-header">
          <div class="event-author-wrap">
            <span class="badge badge-rose">⚡ PETITION</span>
            <span class="event-author-name" style="color: ${color};">${escapeHtml(authorName)}</span>
          </div>
          <span class="event-meta-tag">#${ev.seq_id} &bull; ${formatTime(ev.created_at)}</span>
        </div>
        <div class="event-body">${formatMarkdown(ev.payload?.summary || ev.payload?.message || ev.payload?.content || JSON.stringify(ev.payload))}</div>
      `;
    } else if (ev.event_type === "SEAT_JOINED" || ev.event_type === "SEAT_REMOVED") {
      card.classList.add("is-system");
      const isJoin = ev.event_type === "SEAT_JOINED";
      card.innerHTML = `
        <div class="event-header">
          <div class="event-author-wrap">
            <span class="badge ${isJoin ? "badge-emerald" : "badge-rose"}">${isJoin ? "➕ SEAT JOINED" : "➖ SEAT RETIRED"}</span>
            <span class="event-author-name">${escapeHtml(ev.payload?.display_name || ev.payload?.seat_id || authorName)}</span>
          </div>
          <span class="event-meta-tag">#${ev.seq_id} &bull; ${formatTime(ev.created_at)}</span>
        </div>
        <div class="event-body">${formatMarkdown(ev.payload?.message || ev.payload?.role_brief || ev.payload?.reason || "")}</div>
      `;
    } else if (ev.event_type === "TOOL_CALL" || ev.event_type === "TOOL_RESULT") {
      card.classList.add("is-tool");
      const toolName = ev.payload?.tool_name || ev.payload?.tool || "tool";
      card.innerHTML = `
        <div class="event-header">
          <div class="tool-header-row">
            <span class="badge badge-dim">${ev.event_type}</span>
            <span class="tool-fn-name">${escapeHtml(toolName)}</span>
            <span class="event-meta-tag">${escapeHtml(ev.seat_id || "")}</span>
          </div>
          <span class="event-meta-tag">#${ev.seq_id} &bull; ${formatTime(ev.created_at)}</span>
        </div>
        <div class="event-body">
          <pre><code>${escapeHtml(JSON.stringify(ev.payload, null, 2))}</code></pre>
        </div>
      `;
    } else if (ev.event_type === "GIT_COMMIT") {
      card.innerHTML = `
        <div class="event-header">
          <div class="event-author-wrap">
            <span class="badge badge-dim">GIT</span>
            <span class="event-author-name">${escapeHtml(authorName)}</span>
          </div>
          <span class="event-meta-tag">SHA: ${escapeHtml(ev.git_commit_sha?.slice(0, 7) || "")}</span>
        </div>
        <div class="event-body">
          <code>${escapeHtml(ev.payload?.message || "Workspace commit")}</code>
        </div>
      `;
    } else {
      const content = ev.payload?.content || ev.payload?.message || JSON.stringify(ev.payload);
      card.innerHTML = `
        <div class="event-header">
          <div class="event-author-wrap">
            <span class="event-avatar" style="border: 2px solid ${color};">${avatarEmoji}</span>
            <span class="event-author-name" style="color: ${color};">${escapeHtml(authorName)}</span>
          </div>
          <span class="event-meta-tag">#${ev.seq_id} &bull; ${formatTime(ev.created_at)}</span>
        </div>
        <div class="event-body">${formatMarkdown(content)}</div>
      `;
    }

    el.boardFeed.appendChild(card);
  }

  function formatMarkdown(text) {
    if (!text) return "";
    let formatted = escapeHtml(text);
    formatted = formatted.replace(/```([\s\S]*?)```/g, "<pre><code>$1</code></pre>");
    formatted = formatted.replace(/`([^`]+)`/g, "<code>$1</code>");
    formatted = formatted.replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>");
    formatted = formatted.replace(/\n/g, "<br/>");
    formatted = formatted.replace(/(@[a-zA-Z0-9_\-]+)/g, '<span class="badge badge-blue">$1</span>');
    return formatted;
  }

  // =========================================================================
  // Mind Drawer & Off-Board DM
  // =========================================================================

  async function openMindDrawer(seatId, initialTab = "thoughts") {
    state.selectedSeatId = seatId;
    const seat = state.seats.find((s) => s.id === seatId);
    if (!seat) return;

    el.drawerSeatName.textContent = seat.display_name;
    el.drawerSeatDetails.textContent = `${seat.id} • ${seat.model_id} • ${seat.provider}`;
    el.drawerSeatAvatar.textContent = getAvatarEmoji(seat.role_brief);

    switchDrawerTab(initialTab);
    el.mindDrawer.classList.add("open");
    el.mindDrawerOverlay.classList.add("open");

    await refreshMindDrawerContent();
  }

  function closeMindDrawer() {
    el.mindDrawer.classList.remove("open");
    el.mindDrawerOverlay.classList.remove("open");
  }

  function switchDrawerTab(tabName) {
    state.activeDrawerTab = tabName;
    document.querySelectorAll(".drawer-tab").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.dtab === tabName);
    });
    document.querySelectorAll(".drawer-tab-body").forEach((panel) => {
      panel.classList.toggle("active", panel.id === `dtab-${tabName}`);
    });
  }

  async function refreshMindDrawerContent() {
    if (!state.selectedSeatId || !state.currentSessionId) return;

    try {
      const mindData = await api(`/api/sessions/${state.currentSessionId}/seats/${state.selectedSeatId}/mind`);

      el.drawerThoughtsList.innerHTML = "";
      if (mindData.thoughts.length === 0) {
        el.drawerThoughtsList.innerHTML = '<div class="empty-state">No thoughts logged for this seat yet.</div>';
      } else {
        mindData.thoughts.forEach((th) => {
          const card = document.createElement("div");
          card.className = "thought-card";
          card.innerHTML = `
            <div class="thought-meta">Wave #${th.wave_id} • Seq #${th.seq_id} • ${formatTime(th.created_at)}</div>
            <div>${formatMarkdown(th.content)}</div>
          `;
          el.drawerThoughtsList.appendChild(card);
        });
      }

      el.drawerDmHistory.innerHTML = "";
      if (mindData.dms.length === 0) {
        el.drawerDmHistory.innerHTML = '<div class="empty-state">No direct messages sent to this seat yet.</div>';
      } else {
        mindData.dms.forEach((dm) => {
          const bubble = document.createElement("div");
          bubble.className = "dm-bubble observer";
          bubble.innerHTML = `
            <div style="font-size: 10px; color: var(--accent-blue); margin-bottom: 2px;">Observer • ${formatTime(dm.created_at)}</div>
            <div>${escapeHtml(dm.content)}</div>
          `;
          el.drawerDmHistory.appendChild(bubble);
        });
      }

      const filesData = await api(`/api/sessions/${state.currentSessionId}/seats/${state.selectedSeatId}/files`);
      el.privateFilesList.innerHTML = "";
      if (filesData.files.length === 0) {
        el.privateFilesList.innerHTML = '<li class="file-item dim">No private files created yet.</li>';
      } else {
        filesData.files.forEach((f) => {
          const li = document.createElement("li");
          li.className = "file-item";
          li.textContent = `📄 ${f.path}`;
          li.addEventListener("click", () => loadPrivateFileContent(state.selectedSeatId, f.path));
          el.privateFilesList.appendChild(li);
        });
      }
    } catch (e) {
      console.error("Failed to load mind drawer content:", e);
    }
  }

  async function loadPrivateFileContent(seatId, filePath) {
    try {
      const res = await fetch(`/api/sessions/${state.currentSessionId}/seats/${seatId}/files/${filePath}`);
      const text = await res.text();
      el.privatePreviewPath.textContent = `/private/${seatId}/${filePath}`;
      el.privatePreviewContent.textContent = text;
    } catch (e) {
      el.privatePreviewContent.textContent = `Error reading file: ${e.message}`;
    }
  }

  async function sendDirectDM() {
    const text = el.dmInputText.value.trim();
    if (!text || !state.selectedSeatId || !state.currentSessionId) return;

    try {
      await api(`/api/sessions/${state.currentSessionId}/dm`, {
        method: "POST",
        body: JSON.stringify({ seat_id: state.selectedSeatId, content: text }),
      });
      el.dmInputText.value = "";
      await refreshMindDrawerContent();
    } catch (e) {
      alert(`Failed to send DM: ${e.message}`);
    }
  }

  // =========================================================================
  // Shared Workspace Explorer
  // =========================================================================

  async function loadSharedTree() {
    if (!state.currentSessionId) return;
    try {
      const tree = await api(`/api/sessions/${state.currentSessionId}/shared/tree`);
      el.sharedTreeList.innerHTML = "";
      if (tree.length === 0) {
        el.sharedTreeList.innerHTML = '<li class="file-item dim">No files in /shared/</li>';
        return;
      }
      tree.forEach((f) => {
        const li = document.createElement("li");
        li.className = "file-item";
        li.textContent = `📄 ${f.path}`;
        li.addEventListener("click", () => {
          el.sharedTreeList.querySelectorAll(".file-item").forEach((item) => item.classList.remove("active"));
          li.classList.add("active");
          loadSharedFileContent(f.path);
        });
        el.sharedTreeList.appendChild(li);
      });
    } catch (e) {
      console.error("Failed to load shared tree:", e);
    }
  }

  async function loadSharedFileContent(filePath) {
    try {
      if (el.sharedTreeList) {
        el.sharedTreeList.querySelectorAll(".file-item").forEach((item) => {
          item.classList.toggle("active", item.textContent.includes(filePath));
        });
      }
      const res = await fetch(`/api/sessions/${state.currentSessionId}/shared/file?path=${encodeURIComponent(filePath)}`);
      const text = await res.text();
      el.previewFilepath.textContent = `/shared/${filePath}`;
      el.previewContent.textContent = text;
    } catch (e) {
      el.previewContent.textContent = `Error reading file: ${e.message}`;
    }
  }

  // =========================================================================
  // Interaction Graph & Convergence Replay
  // =========================================================================

  function renderInteractionGraph() {
    const canvas = el.interactionCanvas;
    if (!canvas) return;
    const ctx = canvas.getContext("2d");
    if (!ctx) return;

    const rect = canvas.parentElement.getBoundingClientRect();
    if (rect.width === 0 || rect.height === 0) return;

    canvas.width = rect.width * window.devicePixelRatio;
    canvas.height = rect.height * window.devicePixelRatio;
    ctx.scale(window.devicePixelRatio, window.devicePixelRatio);

    const w = rect.width;
    const h = rect.height;
    ctx.clearRect(0, 0, w, h);

    if (state.seats.length === 0) {
      ctx.fillStyle = "#64748b";
      ctx.font = "12px sans-serif";
      ctx.textAlign = "center";
      ctx.fillText("Select a session to view council interaction graph", w / 2, h / 2);
      return;
    }

    const centerX = w / 2;
    const centerY = h / 2;
    const radius = Math.min(w, h) * 0.35;
    const totalNodes = state.seats.length;
    const nodePositions = {};

    state.seats.forEach((seat, idx) => {
      const angle = (idx / totalNodes) * 2 * Math.PI - Math.PI / 2;
      const x = centerX + radius * Math.cos(angle);
      const y = centerY + radius * Math.sin(angle);
      nodePositions[seat.id] = { x, y, seat };
    });

    nodePositions["Observer"] = { x: centerX, y: centerY, seat: { id: "Observer", display_name: "Observer" } };

    const maxSeq = state.replaySeq > 0 ? state.replaySeq : Infinity;
    const activeEvents = state.events.filter((e) => e.seq_id <= maxSeq);

    const interactions = {};
    activeEvents.forEach((ev) => {
      const src = ev.seat_id || "Observer";
      const targets = Array.isArray(ev.target_seats) ? ev.target_seats : [];
      targets.forEach((tgt) => {
        if (!tgt || tgt === "ALL") return;
        const key = `${src}->${tgt}`;
        if (!interactions[key]) {
          interactions[key] = { src, tgt, count: 0, isWhisper: ev.event_type === "WHISPER" };
        }
        interactions[key].count++;
        if (ev.event_type === "WHISPER") interactions[key].isWhisper = true;
      });
    });

    Object.values(interactions).forEach((link) => {
      const p1 = nodePositions[link.src];
      const p2 = nodePositions[link.tgt];
      if (!p1 || !p2) return;

      ctx.beginPath();
      ctx.moveTo(p1.x, p1.y);
      ctx.lineTo(p2.x, p2.y);
      ctx.lineWidth = Math.min(6, 1 + link.count);
      ctx.strokeStyle = link.isWhisper ? "rgba(192, 132, 252, 0.7)" : "rgba(56, 189, 248, 0.5)";
      ctx.stroke();
    });

    Object.entries(nodePositions).forEach(([id, node]) => {
      const isObserver = id === "Observer";
      const color = isObserver ? "#38bdf8" : getSeatColor(id);

      ctx.beginPath();
      ctx.arc(node.x, node.y, 20, 0, 2 * Math.PI);
      ctx.fillStyle = "#111827";
      ctx.fill();
      ctx.lineWidth = 3;
      ctx.strokeStyle = color;
      ctx.stroke();

      ctx.fillStyle = "#f8fafc";
      ctx.font = "bold 11px sans-serif";
      ctx.textAlign = "center";
      ctx.fillText(node.seat.display_name.slice(0, 12), node.x, node.y + 32);
      ctx.font = "9px monospace";
      ctx.fillStyle = "#94a3b8";
      ctx.fillText(id, node.x, node.y + 44);

      ctx.font = "14px sans-serif";
      ctx.fillStyle = "#fff";
      ctx.fillText(isObserver ? "👁️" : "🤖", node.x, node.y + 5);
    });
  }

  function updateTimelineSlider() {
    const total = state.events.length;
    el.replaySlider.max = total;
    el.replayMaxSeq.textContent = total;
    if (state.replaySeq === 0 || state.replaySeq > total) {
      state.replaySeq = total;
      el.replaySlider.value = total;
      el.replayCurrSeq.textContent = total;
    }
  }

  // =========================================================================
  // Git Diff Ledger
  // =========================================================================

  async function loadGitLog() {
    if (!state.currentSessionId) return;
    try {
      const commits = await api(`/api/sessions/${state.currentSessionId}/git/log`);
      state.gitCommits = commits;
      renderGitCommitsList();
      if (commits.length > 0 && !state.selectedCommitSha) {
        selectGitCommit(commits[0].sha, commits[0]);
      }
    } catch (e) {
      console.error("Failed to load git log:", e);
    }
  }

  function renderGitCommitsList() {
    el.gitCommitsList.innerHTML = "";
    if (state.gitCommits.length === 0) {
      el.gitCommitsList.innerHTML = '<div class="empty-state">No git commits recorded yet.</div>';
      return;
    }
    state.gitCommits.forEach((c) => {
      const card = document.createElement("div");
      card.className = "git-commit-card";
      if (c.sha === state.selectedCommitSha) card.classList.add("active");
      card.innerHTML = `
        <div style="display: flex; justify-content: space-between; font-size: 10px; font-family: monospace;">
          <span style="color: var(--accent-blue);">${c.sha.slice(0, 8)}</span>
          <span class="dim">${formatTime(c.timestamp)}</span>
        </div>
        <div style="font-weight: 600; font-size: 11px; margin-top: 2px;">${escapeHtml(c.message)}</div>
        <div style="font-size: 10px; color: var(--text-muted); margin-top: 2px;">Author: ${escapeHtml(c.author)}</div>
      `;
      card.addEventListener("click", () => selectGitCommit(c.sha, c));
      el.gitCommitsList.appendChild(card);
    });
  }

  async function selectGitCommit(sha, commitObj) {
    state.selectedCommitSha = sha;
    renderGitCommitsList();
    el.diffCommitInfo.textContent = `${commitObj.sha.slice(0, 8)}: ${commitObj.message} (${commitObj.author})`;

    try {
      const res = await api(`/api/sessions/${state.currentSessionId}/git/diff?commit_sha=${sha}`);
      renderDiffCode(res.diff);
    } catch (e) {
      el.gitDiffContent.textContent = `Error fetching diff: ${e.message}`;
    }
  }

  function renderDiffCode(diffText) {
    if (!diffText) {
      el.gitDiffContent.innerHTML = "<code>No diff changes found.</code>";
      return;
    }
    const lines = diffText.split("\n");
    let html = "";
    lines.forEach((line) => {
      const escaped = escapeHtml(line);
      if (line.startsWith("+") && !line.startsWith("+++")) {
        html += `<div class="diff-line-add">${escaped}</div>`;
      } else if (line.startsWith("-") && !line.startsWith("---")) {
        html += `<div class="diff-line-del">${escaped}</div>`;
      } else {
        html += `<div>${escaped}</div>`;
      }
    });
    el.gitDiffContent.innerHTML = html;
  }

  // =========================================================================
  // IPC Risk Firewall Approvals & Audit Log
  // =========================================================================

  async function loadPendingFirewall() {
    if (!state.currentSessionId) return;
    try {
      const pending = await api(`/api/sessions/${state.currentSessionId}/firewall/pending`);
      state.pendingFirewall = pending;
      renderPendingFirewall();

      const audit = await api(`/api/sessions/${state.currentSessionId}/firewall/audit`);
      renderFirewallAuditTable(audit);
    } catch (e) {
      console.error("Failed to load firewall data:", e);
    }
  }

  function renderPendingFirewall() {
    const count = state.pendingFirewall.length;
    el.fwPendingCount.textContent = count;
    el.fwPendingBadge.textContent = `${count} pending`;

    if (count > 0) {
      el.firewallPill.classList.add("active");
    } else {
      el.firewallPill.classList.remove("active");
    }

    el.fwPendingCardsGrid.innerHTML = "";
    if (count === 0) {
      el.fwPendingCardsGrid.innerHTML = '<div class="empty-state">No actions currently waiting for approval.</div>';
      return;
    }

    state.pendingFirewall.forEach((item) => {
      const card = document.createElement("div");
      card.className = "fw-card";
      card.innerHTML = `
        <div style="display: flex; justify-content: space-between; align-items: center;">
          <span class="badge badge-rose">PENDING APPROVAL</span>
          <span style="font-family: monospace; font-size: 10px;">ID #${item.id}</span>
        </div>
        <div style="font-weight: 700; font-size: 13px;">${escapeHtml(item.bridge_module)} &bull; ${escapeHtml(item.action)}</div>
        <div style="font-size: 11px; color: var(--text-secondary);">Seat: <strong>${escapeHtml(item.seat_id)}</strong></div>
        <div style="background: #090d16; padding: 8px; border-radius: 4px; font-family: monospace; font-size: 11px; overflow-x: auto;">
          ${escapeHtml(JSON.stringify(item.request_summary, null, 2))}
        </div>
        <div style="display: flex; gap: 8px; margin-top: 4px;">
          <button class="btn btn-sm btn-success btn-fw-approve" type="button" data-call-id="${item.id}" style="flex: 1;">✓ 1-Click Approve</button>
          <button class="btn btn-sm btn-danger btn-fw-reject" type="button" data-call-id="${item.id}" style="flex: 1;">✕ Reject</button>
        </div>
      `;

      card.querySelector(".btn-fw-approve").addEventListener("click", () => resolveFirewall(item.id, "APPROVED"));
      card.querySelector(".btn-fw-reject").addEventListener("click", () => resolveFirewall(item.id, "REJECTED"));

      el.fwPendingCardsGrid.appendChild(card);
    });
  }

  function renderFirewallAuditTable(logs) {
    el.fwAuditTbody.innerHTML = "";
    if (logs.length === 0) {
      el.fwAuditTbody.innerHTML = '<tr><td colspan="8" class="text-center dim">No audit records yet.</td></tr>';
      return;
    }
    logs.forEach((log) => {
      const tr = document.createElement("tr");
      let decColor = "var(--text-muted)";
      if (log.firewall_decision === "APPROVED" || log.firewall_decision === "ALLOWED") decColor = "var(--accent-emerald)";
      if (log.firewall_decision === "REJECTED" || log.firewall_decision === "BLOCKED") decColor = "var(--accent-rose)";
      if (log.firewall_decision === "PENDING_OBSERVER") decColor = "var(--accent-amber)";

      tr.innerHTML = `
        <td>${log.id}</td>
        <td><strong>${escapeHtml(log.seat_id)}</strong></td>
        <td>${escapeHtml(log.bridge_module)}</td>
        <td><code>${escapeHtml(log.action)}</code></td>
        <td style="max-width: 250px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap;">${escapeHtml(JSON.stringify(log.request_summary))}</td>
        <td style="color: ${decColor}; font-weight: 700;">${log.firewall_decision}</td>
        <td>${log.latency_ms} ms</td>
        <td class="dim">${formatTime(log.created_at)}</td>
      `;
      el.fwAuditTbody.appendChild(tr);
    });
  }

  async function resolveFirewall(callId, decision) {
    try {
      await api(`/api/sessions/${state.currentSessionId}/firewall/${callId}/decision`, {
        method: "POST",
        body: JSON.stringify({ decision }),
      });
      await loadPendingFirewall();
    } catch (e) {
      alert(`Firewall action failed: ${e.message}`);
    }
  }

  // =========================================================================
  // Modals: Arenas & Sessions
  // =========================================================================

  function renderArenasModal() {
    el.arenasCardsGrid.innerHTML = "";
    state.arenas.forEach((arena) => {
      const card = document.createElement("div");
      card.className = "arena-card";
      card.innerHTML = `
        <div class="arena-title">${escapeHtml(arena.title || arena.name)}</div>
        <div class="arena-desc">${escapeHtml(arena.description || arena.objective)}</div>
        <div style="font-size: 10px; font-family: monospace; color: var(--accent-blue); margin-top: auto;">
          ${arena.seat_count} Autonomous Seats &bull; Budget $${arena.budget_limit_usd}
        </div>
        <button class="btn btn-sm btn-primary" type="button" style="margin-top: 6px;">Launch Arena</button>
      `;
      card.querySelector("button").addEventListener("click", () => launchArena(arena.id));
      el.arenasCardsGrid.appendChild(card);
    });
  }

  async function launchArena(arenaId) {
    closeAllModals();
    try {
      const res = await api(`/api/arenas/${arenaId}/launch`, { method: "POST" });
      await loadSessions();
      await selectSession(res.session_id);
    } catch (e) {
      alert(`Failed to launch arena: ${e.message}`);
    }
  }

  async function createCustomSession() {
    const title = document.getElementById("new-session-title").value.trim();
    const objective = document.getElementById("new-session-objective").value.trim();
    const budget = parseFloat(document.getElementById("new-session-budget").value) || 10.0;

    closeAllModals();
    try {
      const res = await api("/api/sessions", {
        method: "POST",
        body: JSON.stringify({ title, objective, budget_limit_usd: budget }),
      });
      await loadSessions();
      await selectSession(res.session_id);
    } catch (e) {
      alert(`Failed to create session: ${e.message}`);
    }
  }

  async function executeTimeTravelFork() {
    const targetSeq = parseInt(document.getElementById("fork-target-seq").value) || 1;
    const title = document.getElementById("fork-session-title").value.trim() || undefined;

    closeAllModals();
    try {
      const res = await api(`/api/sessions/${state.currentSessionId}/fork`, {
        method: "POST",
        body: JSON.stringify({ target_seq_id: targetSeq, title }),
      });
      await loadSessions();
      await selectSession(res.forked_session_id);
    } catch (e) {
      alert(`Fork failed: ${e.message}`);
    }
  }

  function openModal(modalId) {
    const m = document.getElementById(modalId);
    if (m) m.classList.add("open");
  }

  function closeAllModals() {
    document.querySelectorAll(".modal-backdrop").forEach((m) => m.classList.remove("open"));
  }

  // =========================================================================
  // Coordinator Command Drawer & WebSocket Lifecycle
  // =========================================================================

  function openCoordinatorDrawer() {
    if (!el.coordinatorDrawer) return;
    el.coordinatorDrawer.classList.add("open");
    if (el.coordinatorDrawerOverlay) el.coordinatorDrawerOverlay.classList.add("open");
    state.unreadCoordinatorCount = 0;
    if (el.coordBadge) {
      el.coordBadge.style.display = "none";
      el.coordBadge.textContent = "0";
    }
    if (el.coordSessionFocus) {
      el.coordSessionFocus.textContent = state.currentSessionId
        ? `Focus: ${state.currentSessionId} (${state.currentSession?.title || ""})`
        : "Global Control Plane";
    }
    if (el.coordinatorInput) el.coordinatorInput.focus();
  }

  function closeCoordinatorDrawer() {
    if (!el.coordinatorDrawer) return;
    el.coordinatorDrawer.classList.remove("open");
    if (el.coordinatorDrawerOverlay) el.coordinatorDrawerOverlay.classList.remove("open");
  }

  async function loadCoordinatorHistory() {
    try {
      const history = await api("/api/coordinator/history");
      if (Array.isArray(history) && el.coordinatorChatStream) {
        const welcome = el.coordinatorChatStream.querySelector(".coord-welcome-card");
        el.coordinatorChatStream.innerHTML = "";
        if (welcome) el.coordinatorChatStream.appendChild(welcome);

        history.forEach((msg) => {
          renderCoordMessage(msg.role, msg.content, msg.tool_calls || [], msg.created_at);
        });
        el.coordinatorChatStream.scrollTop = el.coordinatorChatStream.scrollHeight;
      }
    } catch (e) {
      console.warn("Coordinator history error:", e);
    }
  }

  function renderCoordMessage(role, content, toolCalls = [], timestamp) {
    if (!el.coordinatorChatStream) return;
    const msgDiv = document.createElement("div");
    msgDiv.className = `coord-msg ${role === "user" ? "user" : "coordinator"}`;

    const timeStr = timestamp ? formatTime(timestamp) : new Date().toLocaleTimeString();
    let toolsHtml = "";
    if (Array.isArray(toolCalls) && toolCalls.length > 0) {
      toolsHtml = toolCalls.map((t) => `
        <div class="coord-tool-call">
          <strong>⚡ Tool:</strong> ${escapeHtml(t.name || t.tool || "")}
          <pre style="margin-top:2px; font-size:9px; overflow-x:auto;">${escapeHtml(JSON.stringify(t.arguments || t.args || {}, null, 2))}</pre>
        </div>
      `).join("");
    }

    msgDiv.innerHTML = `
      <div class="coord-msg-bubble">
        ${escapeHtml(content)}
        ${toolsHtml}
      </div>
      <span class="coord-msg-time">${timeStr}</span>
    `;

    el.coordinatorChatStream.appendChild(msgDiv);
    el.coordinatorChatStream.scrollTop = el.coordinatorChatStream.scrollHeight;
  }

  async function sendCoordinatorMessage() {
    if (!el.coordinatorInput) return;
    const text = el.coordinatorInput.value.trim();
    if (!text) return;

    const prevSessionIds = new Set(state.sessions.map((s) => s.id));
    el.coordinatorInput.value = "";
    renderCoordMessage("user", text, [], new Date().toISOString());
    setCoordinatorActivity(true, "Processing Directive...");

    try {
      const payload = {
        message: text,
        active_session_id: state.currentSessionId || null,
      };
      const res = await api("/api/coordinator/message", {
        method: "POST",
        body: JSON.stringify(payload),
      });

      const respText = res.response || res.content || "";
      state.lastCoordResponseKey = respText.trim();
      state.lastCoordResponseAt = Date.now();

      const toolCalls = Array.isArray(res.tool_calls) ? res.tool_calls : [];
      const createCall = toolCalls.find((tc) => tc.name === "create_council");
      const richLaunchCard = (Array.isArray(res.launch_cards) && res.launch_cards[0]) || res.launch_card || null;
      if (createCall || richLaunchCard) {
        state.lastLaunchCardKey = JSON.stringify((createCall && createCall.arguments) || richLaunchCard || {});
        state.lastLaunchCardAt = Date.now();
      }

      renderCoordMessage("coordinator", respText, toolCalls, new Date().toISOString());

      await loadSessions();
      setCoordinatorActivity(false);

      const cardArgs = (richLaunchCard && richLaunchCard.seats ? richLaunchCard : null) || (createCall && createCall.arguments) || null;
      const directSessionId = res.created_session_id || (richLaunchCard && richLaunchCard.session_id) || null;
      if (cardArgs) {
        const createdSession = directSessionId
          ? { id: directSessionId }
          : findNewlyCreatedSession(prevSessionIds, cardArgs.name || cardArgs.title);
        renderLaunchCard(cardArgs, createdSession ? createdSession.id : null);
      }
      if (res.handoff_card) {
        renderHandoffCard(res.handoff_card);
      }

      if (state.currentSessionId) {
        await selectSession(state.currentSessionId);
      }
    } catch (e) {
      setCoordinatorActivity(false);
      renderCoordMessage("coordinator", `[Error] ${e.message}`, [], new Date().toISOString());
    }
  }

  function renderLaunchCard(cardData, createdSessionId = null) {
    if (!el.coordinatorChatStream) return;
    const card = document.createElement("div");
    card.className = "launch-card";

    const seats = cardData.seats || [];
    const seatsHtml = seats.map((s) => `
      <div class="launch-seat-row">
        <span><strong>${escapeHtml(s.display_name || s.id)}</strong> (${escapeHtml(s.provider || "api")})</span>
        <span class="launch-seat-badge">${escapeHtml(s.model_id || "")}</span>
      </div>
    `).join("");

    const actionLabel = createdSessionId ? "Enter Live Council Room →" : "Launch Council Now";

    card.innerHTML = `
      <div class="launch-card-header">
        <span class="launch-card-title">🚀 ${createdSessionId ? "SPUN UP COUNCIL" : "PROPOSED COUNCIL"}: ${escapeHtml(cardData.title || cardData.name || "New Council")}</span>
        <span class="badge badge-blue">$${Number(cardData.budget_limit_usd || cardData.budget_usd || 10).toFixed(2)}</span>
      </div>
      <p style="font-size:11px; color:#cbd5e1;">${escapeHtml(cardData.objective || "")}</p>
      <div class="launch-seats-grid">
        <div style="font-size:10px; font-weight:700; color:#94a3b8;">CAST ROSTER (${seats.length}):</div>
        ${seatsHtml}
      </div>
      <button class="launch-action-btn" type="button">
        <span>${actionLabel}</span>
        <span>⚡</span>
      </button>
    `;

    card.querySelector(".launch-action-btn").addEventListener("click", async () => {
      try {
        if (createdSessionId) {
          closeCoordinatorDrawer();
          await selectSession(createdSessionId);
          return;
        }
        const payload = {
          title: cardData.title || cardData.name,
          objective: cardData.objective,
          budget_limit_usd: cardData.budget_limit_usd || cardData.budget_usd || 10.0,
          seats: seats.map((s, idx) => ({
            id: s.id || `seat_${idx + 1}`,
            display_name: s.display_name || `Seat ${idx + 1}`,
            provider: s.provider || "ollama",
            model_id: s.model_id || "glm-5.3",
            role_brief: s.role_brief || "Autonomous Specialist",
          })),
        };
        const res = await api("/api/sessions", {
          method: "POST",
          body: JSON.stringify(payload),
        });
        if (res.session_id) {
          await api(`/api/sessions/${res.session_id}/resume`, { method: "POST" }).catch(() => {});
          await loadSessions();
          await selectSession(res.session_id);
          renderMutationBadge({
            type: "add",
            text: `Launched Council '${payload.title}' (${res.session_id})`,
          });
        }
      } catch (e) {
        alert(`Failed to launch council: ${e.message}`);
      }
    });

    el.coordinatorChatStream.appendChild(card);
    el.coordinatorChatStream.scrollTop = el.coordinatorChatStream.scrollHeight;
  }

  function renderMutationBadge(badgeData) {
    if (!el.coordinatorChatStream) return;
    const badge = document.createElement("div");
    const bType = badgeData.type || "control";
    badge.className = `mutation-badge-item ${bType}`;
    const icon = bType === "add" ? "➕" : (bType === "remove" ? "➖" : "⚙️");
    badge.innerHTML = `<span>${icon}</span> <span>${escapeHtml(badgeData.text || badgeData.message || JSON.stringify(badgeData))}</span>`;
    el.coordinatorChatStream.appendChild(badge);
    el.coordinatorChatStream.scrollTop = el.coordinatorChatStream.scrollHeight;
  }

  function renderAssistancePetition(petition) {
    if (!el.coordinatorPetitionsContainer) return;
    const pCard = document.createElement("div");
    pCard.className = "petition-banner-card";
    pCard.innerHTML = `
      <div class="petition-title">
        <span>⚠️</span>
        <span>ASSISTANCE PETITION: Seat '${escapeHtml(petition.seat_id || "")}'</span>
      </div>
      <div class="petition-summary">${escapeHtml(petition.summary || petition.text || "")}</div>
      <div class="petition-actions">
        <button class="btn btn-xs btn-outline btn-petition-dm" type="button">Direct DM</button>
        <button class="btn btn-xs btn-ghost btn-petition-dismiss" type="button">Dismiss</button>
      </div>
    `;

    pCard.querySelector(".btn-petition-dm").addEventListener("click", () => {
      openMindDrawer(petition.seat_id, "dm");
    });
    pCard.querySelector(".btn-petition-dismiss").addEventListener("click", () => {
      pCard.remove();
    });

    el.coordinatorPetitionsContainer.appendChild(pCard);
    state.unreadCoordinatorCount++;
    if (el.coordBadge) {
      el.coordBadge.textContent = state.unreadCoordinatorCount;
      el.coordBadge.style.display = "inline-block";
    }
  }

  function renderHandoffCard(handoff) {
    if (!el.coordinatorChatStream) return;
    state.activeHandoff = handoff;
    const card = document.createElement("div");
    card.className = "handoff-card";

    const deliverables = handoff.deliverables || [];
    const delHtml = deliverables.length > 0
      ? deliverables.map((d) => `<div class="deliverable-link" data-path="${escapeHtml(d)}">📄 ${escapeHtml(d)}</div>`).join("")
      : '<span class="dim" style="font-size:10px;">No specific deliverables cataloged.</span>';

    const dissHtml = handoff.minority_notes || handoff.dissenting_notes
      ? `<div style="font-size:11px; color:#fca5a5; background:rgba(239,68,68,0.1); padding:6px; border-radius:4px;"><strong>Minority / Dissent:</strong> ${escapeHtml(handoff.minority_notes || handoff.dissenting_notes)}</div>`
      : "";

    card.innerHTML = `
      <div class="handoff-card-header">
        <span class="handoff-title">🏁 EXECUTIVE HANDOFF CARD</span>
        <span class="badge badge-active">${escapeHtml(handoff.verification_status || "VERIFIED")}</span>
      </div>
      <div>
        <div style="font-size:10px; font-weight:700; color:#94a3b8; margin-bottom:4px;">PRODUCED DELIVERABLES:</div>
        <div class="deliverables-list">${delHtml}</div>
      </div>
      ${dissHtml}
      <div class="handoff-telemetry-row">
        <span>Waves: ${handoff.telemetry?.waves || handoff.wave_count || 1}</span>
        <span>Cost: $${Number(handoff.telemetry?.cost_usd || handoff.total_cost_usd || 0).toFixed(3)}</span>
        <span>Status: ${escapeHtml(handoff.status || "AWAITING_REVIEW")}</span>
      </div>
      <div class="handoff-actions-row">
        <button class="btn-accept-archive" type="button">✓ Accept &amp; Archive</button>
        <button class="btn-reopen-council" type="button">↩ Reopen with Note</button>
      </div>
    `;

    card.querySelectorAll(".deliverable-link").forEach((link) => {
      link.addEventListener("click", () => {
        const path = link.dataset.path;
        switchView("deck");
        document.querySelectorAll(".stage-tab").forEach((t) => t.classList.remove("active"));
        document.querySelector('.stage-tab[data-tab="files"]')?.classList.add("active");
        document.getElementById("tab-stage-view").classList.remove("active");
        document.getElementById("tab-files-view").classList.add("active");
        loadSharedFileContent(path);
      });
    });

    card.querySelector(".btn-accept-archive").addEventListener("click", () => {
      resolveHandoff("accept");
    });
    card.querySelector(".btn-reopen-council").addEventListener("click", () => {
      if (el.reopenCouncilModal) el.reopenCouncilModal.classList.add("open");
    });

    el.coordinatorChatStream.appendChild(card);
    el.coordinatorChatStream.scrollTop = el.coordinatorChatStream.scrollHeight;
  }

  async function resolveHandoff(action, note = "") {
    if (!state.currentSessionId) return;
    try {
      await api(`/api/sessions/${state.currentSessionId}/handoff/resolve`, {
        method: "POST",
        body: JSON.stringify({ action, note }),
      });
      closeAllModals();
      await loadSessions();
      await selectSession(state.currentSessionId);
      renderMutationBadge({
        type: action === "accept" ? "control" : "add",
        text: `Handoff resolved: ${action.toUpperCase()} ${note ? `("${note}")` : ""}`,
      });
    } catch (e) {
      alert(`Failed to resolve handoff: ${e.message}`);
    }
  }

  let coordinatorWsReconnectDelay = 2000;

  function initCoordinatorWebSocket() {
    if (state.coordinatorWs) {
      state.coordinatorWs.onopen = null;
      state.coordinatorWs.onclose = null;
      state.coordinatorWs.onerror = null;
      state.coordinatorWs.onmessage = null;
      try { state.coordinatorWs.close(); } catch (_) {}
      state.coordinatorWs = null;
    }
    if (state.coordinatorWsReconnectTimer) {
      clearTimeout(state.coordinatorWsReconnectTimer);
      state.coordinatorWsReconnectTimer = null;
    }
    const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
    const wsUrl = `${proto}//${window.location.host}/ws/coordinator`;

    try {
      const ws = new WebSocket(wsUrl);
      state.coordinatorWs = ws;

      ws.onopen = () => {
        coordinatorWsReconnectDelay = 2000;
      };

      ws.onmessage = (event) => {
        try {
          const data = JSON.parse(event.data);
          handleCoordinatorWsMessage(data);
        } catch (e) {
          console.error("Error parsing coordinator WS msg:", e);
        }
      };

      ws.onclose = () => {
        state.coordinatorWsReconnectTimer = setTimeout(initCoordinatorWebSocket, coordinatorWsReconnectDelay);
        coordinatorWsReconnectDelay = Math.min(coordinatorWsReconnectDelay * 1.5, 10000);
      };
      ws.onerror = () => {
        try { ws.close(); } catch (_) {}
      };
    } catch (e) {
      console.warn("Coordinator WS connection deferred:", e);
    }
  }

  function handleCoordinatorWsMessage(msg) {
    switch (msg.type) {
      case "COORDINATOR_MESSAGE": {
        const key = (msg.content || "").trim();
        if (key && key === state.lastCoordResponseKey && Date.now() - state.lastCoordResponseAt < 4000) {
          break;
        }
        renderCoordMessage("coordinator", msg.content, msg.tool_calls || [], msg.timestamp);
        break;
      }
      case "LAUNCH_CARD": {
        const card = msg.card || msg;
        const cKey = JSON.stringify(card || {});
        if (cKey && cKey === state.lastLaunchCardKey && Date.now() - state.lastLaunchCardAt < 4000) {
          break;
        }
        renderLaunchCard(card);
        break;
      }
      case "MUTATION_BADGE":
        renderMutationBadge(msg);
        loadSessions();
        break;
      case "ASSISTANCE_PETITION":
        renderAssistancePetition(msg);
        break;
      case "HANDOFF_CARD":
        renderHandoffCard(msg.handoff || msg);
        loadSessions();
        break;
      case "CLOSING_WINDOW":
      case "AWAITING_REVIEW": {
        const sMatch = state.sessions.find((s) => s.id === msg.session_id);
        if (sMatch) sMatch.status = msg.status || msg.type;
        if (state.currentSession && state.currentSession.id === msg.session_id) {
          state.currentSession.status = msg.status || msg.type;
          state.currentSession.closing_initiator_seat_id = msg.closing_initiator_seat_id || msg.initiator_seat_id;
          if (msg.agreed_count !== undefined) {
            state.currentSession.agreed_count = msg.agreed_count;
          }
          if (msg.total_active !== undefined) {
            state.currentSession.total_active = msg.total_active;
          }
          updateHeaderTelemetry();
          updateClosingBanner();
        }
        renderCouncilSwitcher();
        renderStudioSessions();
        break;
      }
      default:
        break;
    }
  }

  async function executeHotAddSeat() {
    if (!state.currentSessionId) return;
    const name = el.hotAddName ? el.hotAddName.value.trim() : "Specialist";
    const provider = el.hotAddProvider ? el.hotAddProvider.value : "ollama";
    const model = el.hotAddModel ? el.hotAddModel.value.trim() : "glm-5.3";
    const brief = el.hotAddBrief ? el.hotAddBrief.value.trim() : "Autonomous Specialist";

    try {
      await api(`/api/sessions/${state.currentSessionId}/seats/hot-add`, {
        method: "POST",
        body: JSON.stringify({
          display_name: name,
          provider: provider,
          model_id: model,
          role_brief: brief,
        }),
      });
      closeAllModals();
      await loadSeats();
      renderMutationBadge({
        type: "add",
        text: `Hot-added seat: ${name} (${model})`,
      });
    } catch (e) {
      alert(`Failed to hot-add seat: ${e.message}`);
    }
  }

  async function hotRemoveSeat(seatId) {
    if (!state.currentSessionId) return;
    if (!confirm(`Are you sure you want to retire seat '${seatId}' from this council?`)) {
      return;
    }

    try {
      await api(`/api/sessions/${state.currentSessionId}/seats/${seatId}/hot-remove`, {
        method: "POST",
        body: JSON.stringify({ reason: "Observer manual retirement" }),
      });
      await loadSeats();
      renderMutationBadge({
        type: "remove",
        text: `Retired seat: ${seatId}`,
      });
    } catch (e) {
      alert(`Failed to retire seat: ${e.message}`);
    }
  }

  // =========================================================================
  // Event Listeners Binding
  // =========================================================================

  function setupEventListeners() {
    // Brand & +New/Architect -> Starting Coordinator Studio
    el.btnBrandStudio?.addEventListener("click", () => openStudioView(true));
    el.btnNewSession.addEventListener("click", () => openStudioView(false));

    // Studio Controls
    el.btnStudioArchitect?.addEventListener("click", architectCouncilFromStudio);
    el.studioPromptInput?.addEventListener("keydown", (e) => {
      if ((e.ctrlKey || e.metaKey) && e.key === "Enter") {
        e.preventDefault();
        architectCouncilFromStudio();
      }
    });
    el.btnStudioArenas?.addEventListener("click", () => openModal("arenas-modal"));
    el.btnStudioManual?.addEventListener("click", () => openModal("new-session-modal"));
    el.btnStudioDrawer?.addEventListener("click", openCoordinatorDrawer);
    el.btnStudioRefreshSessions?.addEventListener("click", loadSessions);

    document.querySelectorAll(".studio-example-chip").forEach((chip) => {
      chip.addEventListener("click", () => {
        if (el.studioPromptInput) {
          el.studioPromptInput.value = chip.dataset.prompt || "";
          el.studioPromptInput.focus();
        }
      });
    });

    // Session Picker
    el.sessionSelect.addEventListener("change", (e) => selectSession(e.target.value));

    // Transport controls
    el.btnResume.addEventListener("click", async () => {
      if (!state.currentSessionId) return;
      await api(`/api/sessions/${state.currentSessionId}/resume`, { method: "POST" });
    });

    el.btnPause.addEventListener("click", async () => {
      if (!state.currentSessionId) return;
      await api(`/api/sessions/${state.currentSessionId}/pause`, { method: "POST" });
    });

    el.btnStep.addEventListener("click", async () => {
      if (!state.currentSessionId) return;
      await api(`/api/sessions/${state.currentSessionId}/step`, { method: "POST" });
    });

    el.btnForkModal.addEventListener("click", () => {
      document.getElementById("fork-target-seq").value = state.events.length || 1;
      openModal("fork-modal");
    });

    el.btnArenasModal.addEventListener("click", () => openModal("arenas-modal"));

    // Firewall Pill
    el.firewallPill.addEventListener("click", () => {
      switchView("firewall");
    });

    // View Tabs Navigation
    document.querySelectorAll(".nav-tab").forEach((tab) => {
      tab.addEventListener("click", () => switchView(tab.dataset.view));
    });

    // Board Filters
    document.querySelectorAll(".filter-chip").forEach((chip) => {
      chip.addEventListener("click", () => {
        document.querySelectorAll(".filter-chip").forEach((c) => c.classList.remove("active"));
        chip.classList.add("active");
        state.filter = chip.dataset.filter;
        renderBoardFeed();
      });
    });

    // Whisper Radar Toggle
    el.toggleWhisperRadar.addEventListener("change", (e) => {
      state.whisperRadar = e.target.checked;
      renderBoardFeed();
    });

    // Autoscroll
    el.chkAutoscroll.addEventListener("change", (e) => {
      state.autoscroll = e.target.checked;
    });

    el.btnClearFeed.addEventListener("click", () => {
      el.boardFeed.innerHTML = "";
    });

    // Observer Broadcast Input
    el.btnSendBroadcast.addEventListener("click", sendObserverBroadcast);
    el.broadcastInput.addEventListener("keydown", (e) => {
      if ((e.ctrlKey || e.metaKey) && e.key === "Enter") {
        sendObserverBroadcast();
      }
    });

    // Stage Tab Switch
    document.querySelectorAll(".stage-tab").forEach((tab) => {
      tab.addEventListener("click", () => {
        document.querySelectorAll(".stage-tab").forEach((t) => t.classList.remove("active"));
        tab.classList.add("active");
        const tabName = tab.dataset.tab;
        document.getElementById("tab-stage-view").classList.toggle("active", tabName === "stage");
        document.getElementById("tab-files-view").classList.toggle("active", tabName === "files");
      });
    });

    el.btnStageReload.addEventListener("click", reloadStageIframe);
    el.btnStagePopout.addEventListener("click", () => {
      if (!state.currentSessionId) return;
      window.open(`/stage/${state.currentSessionId}/index.html`, "_blank");
    });

    el.btnRefreshTree.addEventListener("click", loadSharedTree);
    el.btnCopyFile.addEventListener("click", () => {
      navigator.clipboard.writeText(el.previewContent.textContent || "");
    });

    // Drawer Controls
    el.btnCloseDrawer.addEventListener("click", closeMindDrawer);
    el.mindDrawerOverlay.addEventListener("click", closeMindDrawer);
    document.querySelectorAll(".drawer-tab").forEach((tab) => {
      tab.addEventListener("click", () => switchDrawerTab(tab.dataset.dtab));
    });

    el.btnSendDm.addEventListener("click", sendDirectDM);
    el.dmInputText.addEventListener("keydown", (e) => {
      if ((e.ctrlKey || e.metaKey) && e.key === "Enter") {
        sendDirectDM();
      }
    });
    el.btnRefreshPrivateFiles.addEventListener("click", refreshMindDrawerContent);

    // Refresh buttons
    el.btnRefreshRoster.addEventListener("click", loadSeats);
    el.btnRefreshGit.addEventListener("click", loadGitLog);
    el.btnRefreshFw.addEventListener("click", loadPendingFirewall);

    // Replay Slider
    el.replaySlider.addEventListener("input", (e) => {
      state.replaySeq = parseInt(e.target.value);
      el.replayCurrSeq.textContent = state.replaySeq;
      renderInteractionGraph();
    });

    el.btnReplayPlay.addEventListener("click", () => {
      if (state.replayInterval) {
        clearInterval(state.replayInterval);
        state.replayInterval = null;
        el.btnReplayPlay.textContent = "▶ Play Replay";
      } else {
        el.btnReplayPlay.textContent = "⏸ Pause Replay";
        state.replayInterval = setInterval(() => {
          if (state.replaySeq < state.events.length) {
            state.replaySeq++;
            el.replaySlider.value = state.replaySeq;
            el.replayCurrSeq.textContent = state.replaySeq;
            renderInteractionGraph();
          } else {
            clearInterval(state.replayInterval);
            state.replayInterval = null;
            el.btnReplayPlay.textContent = "▶ Play Replay";
          }
        }, 300);
      }
    });

    el.btnResetGraph.addEventListener("click", renderInteractionGraph);

    // Modal close buttons
    document.querySelectorAll(".modal-close-btn").forEach((btn) => {
      btn.addEventListener("click", closeAllModals);
    });

    // Confirm Create Session & Fork
    el.btnConfirmCreateSession.addEventListener("click", createCustomSession);
    el.btnConfirmFork.addEventListener("click", executeTimeTravelFork);
    if (el.hotAddProvider) {
      el.hotAddProvider.addEventListener("change", (e) => {
        syncHotAddModelOptions(e.target.value, true);
      });
    }

    // Council Switcher Dropdown
    if (el.btnCouncilSwitcher) {
      el.btnCouncilSwitcher.addEventListener("click", (e) => {
        e.stopPropagation();
        if (el.councilSwitcherMenu) {
          const isShown = el.councilSwitcherMenu.style.display === "block";
          el.councilSwitcherMenu.style.display = isShown ? "none" : "block";
        }
      });
    }
    document.addEventListener("click", (e) => {
      if (el.councilSwitcherMenu && !el.btnCouncilSwitcher?.contains(e.target)) {
        el.councilSwitcherMenu.style.display = "none";
      }
    });

    // Coordinator Command Drawer
    el.btnCoordinatorToggle?.addEventListener("click", openCoordinatorDrawer);
    el.btnCloseCoordinator?.addEventListener("click", closeCoordinatorDrawer);
    el.coordinatorDrawerOverlay?.addEventListener("click", closeCoordinatorDrawer);
    el.btnCoordHistoryRefresh?.addEventListener("click", loadCoordinatorHistory);
    el.btnSendCoordinator?.addEventListener("click", sendCoordinatorMessage);

    el.coordinatorInput?.addEventListener("keydown", (e) => {
      if ((e.ctrlKey || e.metaKey) && e.key === "Enter") {
        e.preventDefault();
        sendCoordinatorMessage();
      }
    });

    // Global shortcut Ctrl+K / Cmd+K to toggle coordinator drawer
    document.addEventListener("keydown", (e) => {
      if ((e.ctrlKey || e.metaKey) && (e.key === "k" || e.key === "K")) {
        e.preventDefault();
        if (el.coordinatorDrawer?.classList.contains("open")) {
          closeCoordinatorDrawer();
        } else {
          openCoordinatorDrawer();
        }
      }
    });

    // Quick prompt buttons
    document.querySelectorAll(".quick-prompt-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        if (el.coordinatorInput) {
          el.coordinatorInput.value = btn.dataset.prompt || btn.textContent.replace(/^"|"$/g, "");
          sendCoordinatorMessage();
        }
      });
    });

    // Closing Banner Actions
    el.btnBannerViewHandoff?.addEventListener("click", () => {
      openCoordinatorDrawer();
    });
    el.btnBannerAccept?.addEventListener("click", () => {
      resolveHandoff("accept");
    });
    el.btnBannerReopen?.addEventListener("click", () => {
      openModal("reopen-council-modal");
    });
    el.btnConfirmReopen?.addEventListener("click", () => {
      const note = el.reopenNoteInput ? el.reopenNoteInput.value.trim() : "";
      resolveHandoff("reopen", note);
    });

    // Hot-Add Seat
    el.btnHotAddSeatTrigger?.addEventListener("click", () => {
      openModal("hot-add-seat-modal");
    });
    el.btnConfirmHotAddSeat?.addEventListener("click", executeHotAddSeat);
  }

  function switchView(viewName) {
    state.activeView = viewName;
    document.querySelectorAll(".nav-tab").forEach((tab) => {
      tab.classList.toggle("active", tab.dataset.view === viewName);
    });
    document.querySelectorAll(".view-panel").forEach((panel) => {
      panel.classList.toggle("active", panel.id === `view-${viewName}`);
    });

    if (viewName === "graph") {
      setTimeout(renderInteractionGraph, 50);
    } else if (viewName === "git") {
      loadGitLog();
    } else if (viewName === "firewall") {
      loadPendingFirewall();
    }
  }

  async function sendObserverBroadcast() {
    const text = el.broadcastInput.value.trim();
    if (!text || !state.currentSessionId) return;

    const target = el.broadcastMentionTarget.value;
    const mentions = target === "ALL" ? [] : [target];

    try {
      await api(`/api/sessions/${state.currentSessionId}/broadcast`, {
        method: "POST",
        body: JSON.stringify({ content: text, mentions }),
      });
      el.broadcastInput.value = "";
    } catch (e) {
      alert(`Failed to broadcast: ${e.message}`);
    }
  }

  // Boot Application
  window.addEventListener("DOMContentLoaded", init);
})();
