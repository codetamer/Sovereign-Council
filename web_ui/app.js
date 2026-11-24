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
    filter: "all",
    whisperRadar: true,
    autoscroll: true,
    activeView: "deck",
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
  };

  // DOM Elements Cache
  const el = {
    sessionSelect: document.getElementById("session-select"),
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
    if (!str) return "";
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
  // Initialization & Session Management
  // =========================================================================

  async function init() {
    setupEventListeners();
    await loadArenas();
    await loadSessions();

    // Check if URL has ?session=...
    const urlParams = new URLSearchParams(window.location.search);
    const sid = urlParams.get("session");
    if (sid && state.sessions.some((s) => s.id === sid)) {
      await selectSession(sid);
    } else if (state.sessions.length > 0) {
      await selectSession(state.sessions[0].id);
    } else {
      // Auto-launch Game Forge starter arena if no sessions exist
      if (state.arenas.length > 0) {
        const gameForge = state.arenas.find((a) => a.id === "game_forge") || state.arenas[0];
        try {
          const res = await api(`/api/arenas/${gameForge.id}/launch`, { method: "POST" });
          await loadSessions();
          await selectSession(res.session_id);
        } catch (e) {
          console.warn("Could not auto-launch arena:", e);
        }
      }
    }
  }

  async function loadSessions() {
    try {
      const sessions = await api("/api/sessions");
      state.sessions = sessions;
      renderSessionPicker();
    } catch (e) {
      console.error("Failed to load sessions:", e);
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
    state.currentSessionId = sessionId;
    const url = new URL(window.location);
    url.searchParams.set("session", sessionId);
    window.history.replaceState({}, "", url);

    renderSessionPicker();

    // Fetch full session details
    try {
      const session = await api(`/api/sessions/${sessionId}`);
      state.currentSession = session;
      updateHeaderTelemetry();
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

  function connectWebSocket(sessionId) {
    if (state.ws) {
      state.ws.close();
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
        // Send initial ping heartbeat
        state.ws.send(JSON.stringify({ action: "ping" }));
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
        console.log("[WS] Disconnected, scheduling reconnect...");
        state.wsReconnectTimer = setTimeout(() => {
          if (state.currentSessionId === sessionId) {
            connectWebSocket(sessionId);
          }
        }, 2000);
      };

      state.ws.onerror = (err) => {
        console.warn("[WS] Error:", err);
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

      case "SESSION_STATE":
        if (state.currentSession) {
          state.currentSession.status = msg.status;
          updateHeaderTelemetry();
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
    el.sessionStatusPill.querySelector(".status-dot").className =
      "status-dot " + (s.status === "RUNNING" ? "running" : "paused");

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
    // Update mention targets if new seats identified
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
      const stateClass = `state-${(seat.state || "parked").toLowerCase()}`;

      card.innerHTML = `
        <div class="seat-card-top">
          <span class="seat-id-badge" style="color: ${seatColor}">● ${escapeHtml(seat.id)}</span>
          <span class="seat-state-tag ${stateClass}">${escapeHtml(seat.state || "PARKED")}</span>
        </div>
        <div class="seat-card-main">
          <div class="seat-avatar" style="border-color: ${seatColor}">
            <span>${getAvatarEmoji(seat.role_brief || seat.display_name)}</span>
          </div>
          <div class="seat-meta">
            <span class="seat-name">${escapeHtml(seat.display_name)}</span>
            <span class="seat-model">${escapeHtml(seat.model_id)}</span>
          </div>
        </div>
        <div class="seat-card-metrics">
          <span>Spend: $${Number(seat.total_cost_usd || 0).toFixed(3)}</span>
          <span>${seat.provider || "api"}</span>
        </div>
        <div class="seat-card-actions">
          <button class="btn btn-xs btn-outline btn-open-mind" data-seat-id="${seat.id}">Mind Drawer</button>
          <button class="btn btn-xs btn-primary btn-open-dm" data-seat-id="${seat.id}">Direct DM</button>
        </div>
      `;

      card.querySelector(".btn-open-mind").addEventListener("click", () => openMindDrawer(seat.id, "thoughts"));
      card.querySelector(".btn-open-dm").addEventListener("click", () => openMindDrawer(seat.id, "dm"));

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
    // Check if already in list
    if (state.events.some((e) => e.seq_id === ev.seq_id)) return;
    state.events.push(ev);

    // If auto-reload trigger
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
      // Filter check
      if (!isEventVisible(ev)) return;

      // Wave header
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
    // If whisper and radar is off, hide
    if (ev.event_type === "WHISPER" && !state.whisperRadar) {
      return false;
    }
    // Filter chip check
    if (state.filter !== "all") {
      if (ev.event_type !== state.filter) {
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
    let color = getSeatColor(ev.seat_id);
    let avatarEmoji = "⚡";

    const seat = state.seats.find((s) => s.id === ev.seat_id);
    if (seat) {
      authorName = `${seat.display_name} (${seat.id})`;
      avatarEmoji = getAvatarEmoji(seat.role_brief);
    }

    // Specialize by event_type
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
        <div class="event-body">${formatMarkdown(ev.payload?.content || "")}</div>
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
      // Standard BOARD_POST or SYSTEM_NOTE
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

    // Code blocks
    formatted = formatted.replace(/```([\s\S]*?)```/g, "<pre><code>$1</code></pre>");
    // Inline code
    formatted = formatted.replace(/`([^`]+)`/g, "<code>$1</code>");
    // Bold
    formatted = formatted.replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>");
    // Line breaks
    formatted = formatted.replace(/\n/g, "<br/>");
    // @mentions highlight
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
      // 1. Fetch mind (thoughts & DMs)
      const mindData = await api(`/api/sessions/${state.currentSessionId}/seats/${state.selectedSeatId}/mind`);

      // Render Thoughts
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

      // Render DMs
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

      // 2. Fetch private files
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
        li.addEventListener("click", () => loadSharedFileContent(f.path));
        el.sharedTreeList.appendChild(li);
      });
    } catch (e) {
      console.error("Failed to load shared tree:", e);
    }
  }

  async function loadSharedFileContent(filePath) {
    try {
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

    // Handle high DPI
    const rect = canvas.parentElement.getBoundingClientRect();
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

    // Nodes in circle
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

    // Add Observer Node at center
    nodePositions["Observer"] = { x: centerX, y: centerY, seat: { id: "Observer", display_name: "Observer" } };

    // Draw Edges from events up to current replaySeq
    const maxSeq = state.replaySeq > 0 ? state.replaySeq : Infinity;
    const activeEvents = state.events.filter((e) => e.seq_id <= maxSeq);

    // Aggregate interactions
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

    // Draw links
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

    // Draw Nodes
    Object.entries(nodePositions).forEach(([id, node]) => {
      const isObserver = id === "Observer";
      const color = isObserver ? "#38bdf8" : getSeatColor(id);

      // Outer glow
      ctx.beginPath();
      ctx.arc(node.x, node.y, 20, 0, 2 * Math.PI);
      ctx.fillStyle = "#111827";
      ctx.fill();
      ctx.lineWidth = 3;
      ctx.strokeStyle = color;
      ctx.stroke();

      // Label
      ctx.fillStyle = "#f8fafc";
      ctx.font = "bold 11px sans-serif";
      ctx.textAlign = "center";
      ctx.fillText(node.seat.display_name.slice(0, 12), node.x, node.y + 32);
      ctx.font = "9px monospace";
      ctx.fillStyle = "#94a3b8";
      ctx.fillText(id, node.x, node.y + 44);

      // Glyph inside node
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
          <button class="btn btn-sm btn-success btn-fw-approve" data-call-id="${item.id}" style="flex: 1;">✓ 1-Click Approve</button>
          <button class="btn btn-sm btn-danger btn-fw-reject" data-call-id="${item.id}" style="flex: 1;">✕ Reject</button>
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
        <button class="btn btn-sm btn-primary" style="margin-top: 6px;">Launch Arena</button>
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
  // Event Listeners Binding
  // =========================================================================

  function setupEventListeners() {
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

    el.btnNewSession.addEventListener("click", () => openModal("new-session-modal"));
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
