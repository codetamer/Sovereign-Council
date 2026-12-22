/**
 * Sovereign Council — Track D: Inspector Views
 * Owns: #view-graph (Interaction Graph & Replay), #view-git (Git Diff Ledger), #view-firewall (Risk Firewall)
 */

import { state, actions } from "./state.js";
import * as api from "./api.js";
import { escapeHtml, formatTime, getSeatColor, stripAnsi, showToast } from "./utils.js";

// ============================================================================
// Graph State (View-Local Viewport, Layout & Interaction)
// ============================================================================

const graphRuntime = {
  initialized: false,
  resizeObserver: null,
  panX: 0,
  panY: 0,
  zoom: 1,
  nodeOffsets: new Map(), // seatId -> { dx, dy }
  computedNodes: [], // [{ id, label, model, state, removed, color, x, y, radius, inCount, outCount, sharedCount }]
  dragging: null, // { type: "pan" | "node", seatId?, startX, startY, origPanX, origPanY, origDx, origDy }
  hoveredSeatId: null,
  lastSessionId: null,
  lastKnownMax: 0,
  hudLegendEl: null,
  hudEventEl: null,
  tooltipEl: null,
};

// ============================================================================
// Initialization
// ============================================================================

export function initViews() {
  if (!graphRuntime.initialized) {
    setupGraphHud();
    setupGraphInteractions();
    setupTimelineControls();
    setupGitControls();
    setupFirewallControls();
    graphRuntime.initialized = true;
  }

  updateTimelineSlider();
  renderInteractionGraph();
  renderGitCommitsList();
  renderPendingFirewall();
  renderFirewallAuditTable(state.firewallAudit || []);
}

function setupGraphHud() {
  const wrap = document.querySelector("#view-graph .graph-canvas-wrap");
  if (!wrap) return;

  if (!wrap.querySelector(".graph-hud-legend")) {
    const legend = document.createElement("div");
    legend.className = "graph-hud-legend";
    legend.innerHTML = `
      <span class="graph-legend-item"><span class="graph-legend-line is-public"></span>Public</span>
      <span class="graph-legend-item"><span class="graph-legend-line is-whisper"></span>Whisper</span>
      <span class="graph-legend-item"><span class="graph-legend-line is-shared"></span>Shared File</span>
    `;
    wrap.appendChild(legend);
    graphRuntime.hudLegendEl = legend;
  }

  if (!wrap.querySelector(".graph-hud-event")) {
    const evHud = document.createElement("div");
    evHud.className = "graph-hud-event";
    evHud.hidden = true;
    wrap.appendChild(evHud);
    graphRuntime.hudEventEl = evHud;
  }

  if (!wrap.querySelector(".graph-node-tooltip")) {
    const tip = document.createElement("div");
    tip.className = "graph-node-tooltip";
    tip.hidden = true;
    wrap.appendChild(tip);
    graphRuntime.tooltipEl = tip;
  }
}

function setupGraphInteractions() {
  const wrap = document.querySelector("#view-graph .graph-canvas-wrap");
  const canvas = document.getElementById("interaction-canvas");
  const resetBtn = document.getElementById("btn-reset-graph");

  if (wrap && typeof ResizeObserver !== "undefined") {
    graphRuntime.resizeObserver = new ResizeObserver(() => {
      if (state.activeView === "graph") {
        renderInteractionGraph();
      }
    });
    graphRuntime.resizeObserver.observe(wrap);
  }

  if (resetBtn) {
    resetBtn.addEventListener("click", () => {
      graphRuntime.panX = 0;
      graphRuntime.panY = 0;
      graphRuntime.zoom = 1;
      graphRuntime.nodeOffsets.clear();
      renderInteractionGraph();
    });
  }

  if (!canvas) return;

  const toCanvasCoords = (e) => {
    const rect = canvas.getBoundingClientRect();
    return {
      sx: e.clientX - rect.left,
      sy: e.clientY - rect.top,
      width: rect.width,
      height: rect.height,
    };
  };

  const toWorldCoords = (sx, sy, width, height) => {
    const cx = width / 2 + graphRuntime.panX;
    const cy = height / 2 + graphRuntime.panY;
    return {
      wx: (sx - cx) / graphRuntime.zoom,
      wy: (sy - cy) / graphRuntime.zoom,
    };
  };

  const hitTestNode = (wx, wy) => {
    for (let i = graphRuntime.computedNodes.length - 1; i >= 0; i--) {
      const n = graphRuntime.computedNodes[i];
      const dx = wx - n.x;
      const dy = wy - n.y;
      if (dx * dx + dy * dy <= (n.radius + 6) * (n.radius + 6)) {
        return n;
      }
    }
    return null;
  };

  canvas.addEventListener("pointerdown", (e) => {
    const { sx, sy, width, height } = toCanvasCoords(e);
    const { wx, wy } = toWorldCoords(sx, sy, width, height);
    const hit = hitTestNode(wx, wy);

    canvas.setPointerCapture(e.pointerId);
    canvas.classList.add("is-dragging");

    if (hit) {
      const off = graphRuntime.nodeOffsets.get(hit.id) || { dx: 0, dy: 0 };
      graphRuntime.dragging = {
        type: "node",
        seatId: hit.id,
        startX: sx,
        startY: sy,
        origDx: off.dx,
        origDy: off.dy,
      };
    } else {
      graphRuntime.dragging = {
        type: "pan",
        startX: sx,
        startY: sy,
        origPanX: graphRuntime.panX,
        origPanY: graphRuntime.panY,
      };
    }
  });

  canvas.addEventListener("pointermove", (e) => {
    const { sx, sy, width, height } = toCanvasCoords(e);

    if (graphRuntime.dragging) {
      const d = graphRuntime.dragging;
      if (d.type === "node") {
        const dx = d.origDx + (sx - d.startX) / graphRuntime.zoom;
        const dy = d.origDy + (sy - d.startY) / graphRuntime.zoom;
        graphRuntime.nodeOffsets.set(d.seatId, { dx, dy });
      } else {
        graphRuntime.panX = d.origPanX + (sx - d.startX);
        graphRuntime.panY = d.origPanY + (sy - d.startY);
      }
      hideNodeTooltip();
      renderInteractionGraph();
      return;
    }

    const { wx, wy } = toWorldCoords(sx, sy, width, height);
    const hit = hitTestNode(wx, wy);
    const nextHover = hit ? hit.id : null;

    canvas.classList.toggle("is-hovering-node", Boolean(hit));
    if (hit) {
      showNodeTooltip(hit, sx, sy, width, height);
    } else {
      hideNodeTooltip();
    }

    if (nextHover !== graphRuntime.hoveredSeatId) {
      graphRuntime.hoveredSeatId = nextHover;
      renderInteractionGraph();
    }
  });

  const endDrag = (e) => {
    if (graphRuntime.dragging) {
      graphRuntime.dragging = null;
      canvas.classList.remove("is-dragging");
      try {
        if (canvas.hasPointerCapture(e.pointerId)) {
          canvas.releasePointerCapture(e.pointerId);
        }
      } catch (_) {
        /* noop */
      }
    }
  };

  canvas.addEventListener("pointerup", endDrag);
  canvas.addEventListener("pointercancel", endDrag);
  canvas.addEventListener("pointerleave", () => {
    hideNodeTooltip();
    if (graphRuntime.hoveredSeatId !== null) {
      graphRuntime.hoveredSeatId = null;
      renderInteractionGraph();
    }
  });

  canvas.addEventListener(
    "wheel",
    (e) => {
      e.preventDefault();
      const factor = e.deltaY < 0 ? 1.08 : 0.92;
      graphRuntime.zoom = Math.max(0.55, Math.min(2.2, graphRuntime.zoom * factor));
      hideNodeTooltip();
      renderInteractionGraph();
    },
    { passive: false }
  );
}

function showNodeTooltip(node, sx, sy, width, height) {
  const tip = graphRuntime.tooltipEl;
  if (!tip) return;

  tip.innerHTML = `
    <div class="graph-tooltip-head">
      <span class="graph-tooltip-dot" style="background: ${escapeHtml(node.color)}"></span>
      <span class="graph-tooltip-name">${escapeHtml(node.label)}</span>
    </div>
    <div class="graph-tooltip-meta mono-num">${escapeHtml(node.id)}${node.model ? ` · ${escapeHtml(node.model)}` : ""}${node.removed ? " · Retired" : ""}</div>
    <div class="graph-tooltip-stats">
      <div class="graph-tooltip-stat"><span>Out</span><strong class="mono-num">${node.outCount}</strong></div>
      <div class="graph-tooltip-stat"><span>In</span><strong class="mono-num">${node.inCount}</strong></div>
      <div class="graph-tooltip-stat"><span>Files</span><strong class="mono-num">${node.sharedCount}</strong></div>
    </div>
  `;

  tip.hidden = false;
  const tipW = tip.offsetWidth || 220;
  const tipH = tip.offsetHeight || 110;
  const preferRight = sx + 14 + tipW <= width - 8;
  const rawLeft = preferRight ? sx + 14 : sx - tipW - 14;
  const left = Math.max(8, Math.min(rawLeft, Math.max(8, width - tipW - 8)));
  const top = Math.max(8, Math.min(sy - 12, Math.max(8, height - tipH - 8)));
  tip.style.left = `${left}px`;
  tip.style.top = `${top}px`;
}

function hideNodeTooltip() {
  if (graphRuntime.tooltipEl) {
    graphRuntime.tooltipEl.hidden = true;
  }
}

// ============================================================================
// Timeline Replay Controls
// ============================================================================

function getReplayBounds() {
  const events = state.events || [];
  const seqSet = new Set();
  for (const ev of events) {
    const s = Number(ev?.seq_id || 0);
    if (s > 0) seqSet.add(s);
  }
  if (seqSet.size > 0) {
    const seqList = Array.from(seqSet).sort((a, b) => a - b);
    return { events, maxSeq: seqList[seqList.length - 1], seqList, usesSeqIds: true };
  }
  const len = events.length;
  const seqList = Array.from({ length: len }, (_, i) => i + 1);
  return { events, maxSeq: len, seqList, usesSeqIds: false };
}

function getReplaySlice() {
  const { events, usesSeqIds } = getReplayBounds();
  const limit = Math.max(0, Number(state.replaySeq) || 0);
  if (limit === 0) return [];
  if (usesSeqIds) {
    return events.filter((ev) => Number(ev?.seq_id || 0) <= limit);
  }
  return events.slice(0, Math.min(events.length, limit));
}

function setupTimelineControls() {
  const playBtn = document.getElementById("btn-replay-play");
  const slider = document.getElementById("replay-slider");

  if (playBtn) {
    playBtn.addEventListener("click", () => {
      if (state.replayInterval) {
        stopReplayPlayback();
      } else {
        startReplayPlayback();
      }
    });
  }

  if (slider) {
    slider.addEventListener("input", () => {
      stopReplayPlayback();
      const { maxSeq } = getReplayBounds();
      state.replaySeq = Math.max(0, Math.min(maxSeq, Number(slider.value) || 0));
      syncReplayDisplay();
      renderInteractionGraph();
    });
  }
}

function startReplayPlayback() {
  const { events, maxSeq, seqList } = getReplayBounds();
  if (events.length === 0 || maxSeq === 0) {
    showToast("No events recorded in this session yet.", "info");
    return;
  }

  stopReplayPlayback();
  if (state.replaySeq >= maxSeq) {
    state.replaySeq = 0;
  }

  const stepMs = Math.max(120, Math.min(480, Math.floor(14000 / Math.max(1, seqList.length))));
  syncReplayDisplay();
  renderInteractionGraph();

  state.replayInterval = setInterval(() => {
    const bounds = getReplayBounds();
    const nextSeq = bounds.seqList.find((s) => s > state.replaySeq);
    if (nextSeq === undefined) {
      stopReplayPlayback();
      return;
    }
    state.replaySeq = nextSeq;
    syncReplayDisplay();
    renderInteractionGraph();

    if (state.replaySeq >= bounds.maxSeq) {
      stopReplayPlayback();
    }
  }, stepMs);

  syncPlayButtonUI();
}

function stopReplayPlayback() {
  if (state.replayInterval) {
    clearInterval(state.replayInterval);
    state.replayInterval = null;
  }
  syncPlayButtonUI();
}

function syncPlayButtonUI() {
  const playBtn = document.getElementById("btn-replay-play");
  if (!playBtn) return;
  const isPlaying = Boolean(state.replayInterval);
  playBtn.classList.toggle("is-playing", isPlaying);
  playBtn.textContent = isPlaying ? "❚❚ Pause" : "▶ Play Replay";
}

function syncReplayDisplay() {
  const { maxSeq } = getReplayBounds();
  const curr = Math.max(0, Math.min(maxSeq, Number(state.replaySeq) || 0));
  state.replaySeq = curr;

  const currEl = document.getElementById("replay-curr-seq");
  const maxEl = document.getElementById("replay-max-seq");
  const slider = document.getElementById("replay-slider");

  if (currEl) currEl.textContent = String(curr);
  if (maxEl) maxEl.textContent = String(maxSeq);
  if (slider) {
    slider.min = "0";
    slider.max = String(maxSeq);
    slider.value = String(curr);
    slider.disabled = maxSeq === 0;
  }
}

export function updateTimelineSlider() {
  const { maxSeq } = getReplayBounds();

  if (graphRuntime.lastSessionId !== state.currentSessionId) {
    graphRuntime.lastSessionId = state.currentSessionId;
    graphRuntime.lastKnownMax = 0;
    graphRuntime.panX = 0;
    graphRuntime.panY = 0;
    graphRuntime.zoom = 1;
    graphRuntime.nodeOffsets.clear();
    graphRuntime.hoveredSeatId = null;
  }

  if (!state.replayInterval) {
    const wasAtTail = state.replaySeq === graphRuntime.lastKnownMax;
    if ((graphRuntime.lastKnownMax === 0 && maxSeq > 0) || wasAtTail) {
      state.replaySeq = maxSeq;
    } else {
      state.replaySeq = Math.max(0, Math.min(maxSeq, state.replaySeq));
    }
  } else {
    state.replaySeq = Math.max(0, Math.min(maxSeq, state.replaySeq));
  }

  graphRuntime.lastKnownMax = maxSeq;
  syncReplayDisplay();
  syncPlayButtonUI();
}

// ============================================================================
// Interaction Graph Renderer (#interaction-canvas)
// ============================================================================

function getSeatInitials(name, id) {
  const src = (name || id || "?").trim();
  const words = src.split(/[\s_\-]+/).filter(Boolean);
  if (words.length >= 2) {
    return (words[0][0] + words[1][0]).toUpperCase();
  }
  return src.slice(0, 2).toUpperCase();
}

function extractSharedPath(ev) {
  const payload = ev?.payload || {};
  const args = payload.arguments || {};
  const res = payload.result || {};

  const candidates = [
    args.path,
    args.file_path,
    args.filename,
    res.path,
    res.file_path,
    res.filename,
    payload.path,
    payload.file_path,
    payload.filename,
    ...(Array.isArray(payload.files_changed) ? payload.files_changed : []),
  ];

  for (const raw of candidates) {
    if (!raw || typeof raw !== "string") continue;
    const clean = raw.trim();
    if (args.scope === "shared" || res.scope === "shared" || clean.includes("/shared/") || clean.startsWith("shared/")) {
      return clean.replace(/^\/?shared\//, "");
    }
    if (ev.event_type === "GIT_COMMIT") {
      return clean;
    }
  }
  return null;
}

function buildGraphModel(replayEvents) {
  const seatMap = new Map();
  const activeSeatIds = [];

  for (const s of state.seats || []) {
    if (!s || !s.id) continue;
    const removed = s.status === "REMOVED";
    seatMap.set(s.id, {
      id: s.id,
      label: s.display_name || s.id,
      model: s.model_id || "",
      state: s.state || "IDLE",
      removed,
      color: getSeatColor(s.id),
      inCount: 0,
      outCount: 0,
      sharedCount: 0,
    });
    if (!removed) activeSeatIds.push(s.id);
  }

  const GRAPH_EXCLUDED_ACTORS = new Set([
    "ROOM",
    "ALL",
    "OBSERVER",
    "USER",
    "HUMAN",
    "COORDINATOR",
    "OBSERVER_DATA",
    "SYSTEM",
  ]);
  const seatLookupLower = new Map();
  for (const id of seatMap.keys()) {
    seatLookupLower.set(String(id).toLowerCase(), id);
  }

  const normalizeGraphSeatId = (seatId) => {
    const cleaned = String(seatId || "").trim().replace(/^@+/, "");
    if (!cleaned) return null;
    if (GRAPH_EXCLUDED_ACTORS.has(cleaned.toUpperCase())) return null;
    return seatLookupLower.get(cleaned.toLowerCase()) || cleaned;
  };

  // Ensure seats seen only in historical events (e.g. retired seats) are represented cleanly
  const ensureHistoricalSeat = (seatId, fallbackLabel = null) => {
    const normId = normalizeGraphSeatId(seatId);
    if (!normId) return null;
    if (!seatMap.has(normId)) {
      seatMap.set(normId, {
        id: normId,
        label: fallbackLabel || normId,
        model: "",
        state: "REMOVED",
        removed: true,
        color: getSeatColor(normId),
        inCount: 0,
        outCount: 0,
        sharedCount: 0,
      });
      seatLookupLower.set(normId.toLowerCase(), normId);
    } else if (fallbackLabel && seatMap.get(normId).label === normId) {
      seatMap.get(normId).label = fallbackLabel;
    }
    return seatMap.get(normId);
  };

  for (const ev of replayEvents) {
    if (ev.event_type === "SEAT_JOINED" && ev.payload?.seat_id) {
      ensureHistoricalSeat(ev.payload.seat_id, ev.payload.display_name);
    } else if (ev.event_type === "SEAT_REMOVED" && ev.payload?.seat_id) {
      const node = ensureHistoricalSeat(ev.payload.seat_id);
      if (node) node.removed = true;
    } else if (ev.seat_id) {
      ensureHistoricalSeat(ev.seat_id);
    }
    for (const tid of ev.target_seats || []) {
      ensureHistoricalSeat(tid);
    }
  }

  const edgeMap = new Map();
  const lastFileAuthor = new Map();
  let activeEventSummary = null;

  const addEdge = (from, to, channel, seqIdx, isBroadcast = false) => {
    if (!from || !to || from === to) return;
    if (!seatMap.has(from) || !seatMap.has(to)) return;
    const key = `${from}=>${to}::${channel}`;
    const existing = edgeMap.get(key);
    if (existing) {
      existing.count += 1;
      existing.lastIdx = seqIdx;
      existing.isBroadcast = existing.isBroadcast && isBroadcast;
    } else {
      edgeMap.set(key, {
        from,
        to,
        channel,
        count: 1,
        lastIdx: seqIdx,
        isBroadcast,
      });
    }
    seatMap.get(from).outCount += 1;
    seatMap.get(to).inCount += 1;
  };

  const latestIdx = replayEvents.length - 1;

  replayEvents.forEach((ev, idx) => {
    const etype = ev.event_type;
    const sender = normalizeGraphSeatId(ev.seat_id);

    if (etype === "BOARD_POST") {
      const rawTargets = (ev.target_seats && ev.target_seats.length ? ev.target_seats : ev.payload?.mentions) || [];
      const explicitTargets = rawTargets
        .map((t) => normalizeGraphSeatId(t))
        .filter((t) => t && seatMap.has(t));
      if (explicitTargets.length > 0) {
        explicitTargets.forEach((t) => addEdge(sender, t, "PUBLIC", idx, false));
        if (idx === latestIdx) {
          activeEventSummary = { seq: ev.seq_id || idx + 1, from: sender || ev.seat_id, to: explicitTargets.join(", "), kind: "PUBLIC" };
        }
      } else if (sender && seatMap.has(sender)) {
        const peers = activeSeatIds.filter((id) => id !== sender);
        peers.forEach((t) => addEdge(sender, t, "PUBLIC", idx, true));
        if (idx === latestIdx) {
          activeEventSummary = { seq: ev.seq_id || idx + 1, from: sender, to: "@all", kind: "PUBLIC" };
        }
      }
    } else if (etype === "WHISPER") {
      const targets = (ev.target_seats && ev.target_seats.length ? ev.target_seats : ev.payload?.to_seats) || [];
      const validTargets = targets
        .map((t) => normalizeGraphSeatId(t))
        .filter((t) => t && seatMap.has(t));
      validTargets.forEach((t) => addEdge(sender, t, "WHISPER", idx, false));
      if (idx === latestIdx) {
        activeEventSummary = { seq: ev.seq_id || idx + 1, from: sender || ev.seat_id, to: validTargets.join(", ") || "peer", kind: "WHISPER" };
      }
    } else if (etype === "SHARED_FILE") {
      const targets = (ev.target_seats || [])
        .map((t) => normalizeGraphSeatId(t))
        .filter((t) => t && seatMap.has(t));
      targets.forEach((t) => addEdge(sender, t, "SHARED_FILE", idx, false));
      if (sender && seatMap.has(sender)) seatMap.get(sender).sharedCount += 1;
      if (idx === latestIdx) {
        activeEventSummary = { seq: ev.seq_id || idx + 1, from: sender || ev.seat_id, to: targets.join(", ") || "/shared/", kind: "SHARED_FILE" };
      }
    } else if (etype === "TOOL_CALL" || etype === "TOOL_RESULT" || etype === "GIT_COMMIT") {
      const sharedPath = extractSharedPath(ev);
      if (sharedPath && sender && seatMap.has(sender)) {
        const toolName = (ev.payload?.tool_name || "").toLowerCase();
        const isRead = toolName === "read_file";
        const prevAuthor = lastFileAuthor.get(sharedPath);
        seatMap.get(sender).sharedCount += 1;

        if (prevAuthor && prevAuthor !== sender) {
          addEdge(prevAuthor, sender, "SHARED_FILE", idx, false);
          if (idx === latestIdx) {
            activeEventSummary = { seq: ev.seq_id || idx + 1, from: prevAuthor, to: sender, kind: "SHARED_FILE" };
          }
        } else if (idx === latestIdx) {
          activeEventSummary = { seq: ev.seq_id || idx + 1, from: sender, to: `/shared/${sharedPath}`, kind: "SHARED_FILE" };
        }

        if (!isRead) {
          lastFileAuthor.set(sharedPath, sender);
        }
      }
    } else if (idx === latestIdx && sender) {
      activeEventSummary = { seq: ev.seq_id || idx + 1, from: sender, to: "", kind: etype || "EVENT" };
    }
  });

  // Sort nodes: active seats first, then retired seats
  const nodes = Array.from(seatMap.values()).sort((a, b) => {
    if (a.removed !== b.removed) return a.removed ? 1 : -1;
    return a.id.localeCompare(b.id);
  });

  return {
    nodes,
    edges: Array.from(edgeMap.values()),
    latestIdx,
    activeEventSummary,
  };
}

function updateGraphEventHud(summary) {
  const hud = graphRuntime.hudEventEl;
  if (!hud) return;
  if (!summary) {
    hud.hidden = true;
    return;
  }
  const arrow = summary.to ? ` → <strong>${escapeHtml(summary.to)}</strong>` : "";
  hud.innerHTML = `<span class="mono-num">#${escapeHtml(summary.seq)}</span> · <strong>${escapeHtml(summary.from || "Council")}</strong>${arrow} <span class="badge badge-dim">${escapeHtml(summary.kind)}</span>`;
  hud.hidden = false;
}

export function renderInteractionGraph() {
  const canvas = document.getElementById("interaction-canvas");
  const wrap = document.querySelector("#view-graph .graph-canvas-wrap");
  if (!canvas || !wrap) return;

  const width = wrap.clientWidth;
  const height = wrap.clientHeight;
  if (width <= 0 || height <= 0) return;

  const dpr = Math.min(window.devicePixelRatio || 1, 3);
  const targetW = Math.floor(width * dpr);
  const targetH = Math.floor(height * dpr);
  if (canvas.width !== targetW || canvas.height !== targetH) {
    canvas.width = targetW;
    canvas.height = targetH;
  }

  const ctx = canvas.getContext("2d");
  if (!ctx) return;

  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, width, height);

  const replayEvents = getReplaySlice();
  const { nodes, edges, latestIdx, activeEventSummary } = buildGraphModel(replayEvents);

  updateGraphEventHud(activeEventSummary);

  if (nodes.length === 0) {
    graphRuntime.computedNodes = [];
    ctx.save();
    ctx.fillStyle = "rgba(235, 235, 245, 0.42)";
    ctx.font = '500 13px -apple-system, BlinkMacSystemFont, "SF Pro Text", sans-serif';
    ctx.textAlign = "center";
    ctx.textBaseline = "middle";
    const msg = state.currentSessionId
      ? "No seats in this council yet — add a seat or launch an arena to inspect vectors."
      : "Select a council to inspect interaction vectors and replay history.";
    ctx.fillText(msg, width / 2, height / 2);
    ctx.restore();
    return;
  }

  // Compute balanced orbital layout in world space centered at (0, 0)
  const ringRadius = nodes.length === 1 ? 0 : Math.min(width, height) * 0.30;
  const nodeRadius = nodes.length > 6 ? 21 : 25;
  const nodeById = new Map();

  nodes.forEach((node, idx) => {
    const angle = -Math.PI / 2 + (idx / Math.max(1, nodes.length)) * Math.PI * 2;
    const baseX = Math.cos(angle) * ringRadius;
    const baseY = Math.sin(angle) * ringRadius;
    const custom = graphRuntime.nodeOffsets.get(node.id);
    node.x = baseX + (custom ? custom.dx : 0);
    node.y = baseY + (custom ? custom.dy : 0);
    node.radius = nodeRadius;
    nodeById.set(node.id, node);
  });

  graphRuntime.computedNodes = nodes;

  ctx.save();
  ctx.translate(width / 2 + graphRuntime.panX, height / 2 + graphRuntime.panY);
  ctx.scale(graphRuntime.zoom, graphRuntime.zoom);

  // Subtle orbital guide ring
  if (nodes.length > 1) {
    ctx.beginPath();
    ctx.arc(0, 0, ringRadius, 0, Math.PI * 2);
    ctx.strokeStyle = "rgba(255, 255, 255, 0.045)";
    ctx.lineWidth = 1;
    ctx.setLineDash([3, 6]);
    ctx.stroke();
    ctx.setLineDash([]);
  }

  // Draw curved bezier edges
  const hoveredId = graphRuntime.hoveredSeatId;

  edges.forEach((edge) => {
    const src = nodeById.get(edge.from);
    const dst = nodeById.get(edge.to);
    if (!src || !dst) return;

    const dx = dst.x - src.x;
    const dy = dst.y - src.y;
    const dist = Math.hypot(dx, dy);
    if (dist < 1) return;

    const ux = dx / dist;
    const uy = dy / dist;
    const nx = -uy;
    const ny = ux;

    const curveBase =
      edge.channel === "WHISPER"
        ? 44
        : edge.channel === "SHARED_FILE"
        ? -34
        : edge.isBroadcast
        ? 16
        : 26;
    const curveOffset = Math.min(68, curveBase * Math.min(1.3, dist / 200));

    const cpx = (src.x + dst.x) / 2 + nx * curveOffset;
    const cpy = (src.y + dst.y) / 2 + ny * curveOffset;

    // Trim start and end outside node halo
    const startPad = src.radius + 5;
    const endPad = dst.radius + 8;

    const startVecX = cpx - src.x;
    const startVecY = cpy - src.y;
    const startLen = Math.hypot(startVecX, startVecY) || 1;
    const sx = src.x + (startVecX / startLen) * startPad;
    const sy = src.y + (startVecY / startLen) * startPad;

    const endVecX = dst.x - cpx;
    const endVecY = dst.y - cpy;
    const endLen = Math.hypot(endVecX, endVecY) || 1;
    const ex = dst.x - (endVecX / endLen) * endPad;
    const ey = dst.y - (endVecY / endLen) * endPad;

    const isLatest = edge.lastIdx === latestIdx && latestIdx >= 0;
    const isConnectedHover = hoveredId && (edge.from === hoveredId || edge.to === hoveredId);
    const isDimmedByHover = hoveredId && !isConnectedHover;

    let strokeColor = "#38bdf8"; // PUBLIC cyan/blue
    if (edge.channel === "WHISPER") strokeColor = "#bf5af2";
    else if (edge.channel === "SHARED_FILE") strokeColor = "#30d158";

    let alpha = edge.isBroadcast ? 0.34 : 0.62;
    if (isLatest) alpha = 0.96;
    if (isConnectedHover) alpha = 0.98;
    if (isDimmedByHover) alpha = 0.14;

    const lineWidth = isLatest
      ? 2.6
      : Math.min(3.0, (edge.isBroadcast ? 1.15 : 1.55) + Math.log2(edge.count) * 0.45);

    ctx.save();
    ctx.globalAlpha = alpha;
    ctx.strokeStyle = strokeColor;
    ctx.fillStyle = strokeColor;
    ctx.lineWidth = lineWidth;

    if (edge.channel === "WHISPER") {
      ctx.setLineDash([5, 4]);
    }

    if (isLatest) {
      ctx.shadowColor = strokeColor;
      ctx.shadowBlur = 10;
    }

    ctx.beginPath();
    ctx.moveTo(sx, sy);
    ctx.quadraticCurveTo(cpx, cpy, ex, ey);
    ctx.stroke();

    // Arrowhead aligned with tangent at t = 1
    ctx.setLineDash([]);
    const arrowAngle = Math.atan2(endVecY, endVecX);
    const arrowSize = isLatest ? 8.5 : 7;
    ctx.beginPath();
    ctx.moveTo(ex, ey);
    ctx.lineTo(
      ex - arrowSize * Math.cos(arrowAngle - Math.PI / 6),
      ey - arrowSize * Math.sin(arrowAngle - Math.PI / 6)
    );
    ctx.lineTo(
      ex - arrowSize * Math.cos(arrowAngle + Math.PI / 6),
      ey - arrowSize * Math.sin(arrowAngle + Math.PI / 6)
    );
    ctx.closePath();
    ctx.fill();

    // Multi-edge count pill at quadratic midpoint t = 0.5
    if (edge.count > 1 && !edge.isBroadcast && !isDimmedByHover) {
      const mx = 0.25 * sx + 0.5 * cpx + 0.25 * ex;
      const my = 0.25 * sy + 0.5 * cpy + 0.25 * ey;
      const label = String(edge.count);
      ctx.shadowBlur = 0;
      ctx.font = '600 9.5px "SF Mono", ui-monospace, monospace';
      const tw = ctx.measureText(label).width;
      const pw = Math.max(16, tw + 8);
      const ph = 14;
      ctx.fillStyle = "#16181e";
      ctx.strokeStyle = strokeColor;
      ctx.lineWidth = 1;
      drawRoundedRect(ctx, mx - pw / 2, my - ph / 2, pw, ph, 7);
      ctx.fill();
      ctx.stroke();
      ctx.fillStyle = "#f5f5f7";
      ctx.textAlign = "center";
      ctx.textBaseline = "middle";
      ctx.fillText(label, mx, my + 0.5);
    }

    ctx.restore();
  });

  // Draw seat nodes
  const latestEvent = latestIdx >= 0 ? replayEvents[latestIdx] : null;
  const latestSenderId = latestEvent?.seat_id || null;

  nodes.forEach((node) => {
    const isHovered = hoveredId === node.id;
    const isLatestSender = latestSenderId === node.id;
    const nodeState = String(node.state || "").toUpperCase();
    const isActiveState = nodeState === "THINKING" || nodeState === "EXECUTING";
    const isQueuedState = nodeState === "QUEUED";
    const isErrorState = nodeState === "ERROR";

    ctx.save();
    ctx.globalAlpha = node.removed ? 0.38 : 1;

    // Outer halo
    if (isHovered || isLatestSender || isActiveState) {
      ctx.beginPath();
      ctx.arc(node.x, node.y, node.radius + (isHovered || isLatestSender ? 8 : 5), 0, Math.PI * 2);
      ctx.fillStyle = hexToRgba(node.color, isHovered || isLatestSender ? 0.18 : 0.10);
      ctx.fill();
    }

    // Main node body
    ctx.beginPath();
    ctx.arc(node.x, node.y, node.radius, 0, Math.PI * 2);
    ctx.fillStyle = "#16181e";
    ctx.fill();

    // Seat accent border
    ctx.lineWidth = isHovered || isLatestSender ? 2.5 : 1.75;
    ctx.strokeStyle = node.color;
    if (node.removed) {
      ctx.setLineDash([4, 3]);
    }
    ctx.stroke();
    ctx.setLineDash([]);

    // Inner subtle tint
    ctx.beginPath();
    ctx.arc(node.x, node.y, node.radius - 2, 0, Math.PI * 2);
    ctx.fillStyle = hexToRgba(node.color, 0.08);
    ctx.fill();

    // Initials
    ctx.fillStyle = "#f5f5f7";
    ctx.font = '600 12px -apple-system, BlinkMacSystemFont, "SF Pro Display", sans-serif';
    ctx.textAlign = "center";
    ctx.textBaseline = "middle";
    ctx.fillText(getSeatInitials(node.label, node.id), node.x, node.y + 0.5);

    // Bottom-right status dot on node
    const dotX = node.x + node.radius * 0.72;
    const dotY = node.y + node.radius * 0.72;
    ctx.beginPath();
    ctx.arc(dotX, dotY, 4.5, 0, Math.PI * 2);
    ctx.fillStyle = "#0b0c0f";
    ctx.fill();
    ctx.beginPath();
    ctx.arc(dotX, dotY, 3, 0, Math.PI * 2);
    ctx.fillStyle = node.removed
      ? "#6e6e73"
      : isErrorState
      ? "#ff453a"
      : isActiveState
      ? "#30d158"
      : isQueuedState
      ? "#ff9f0a"
      : "#8e8e93";
    ctx.fill();

    // Label pill below node
    const displayLabel = node.removed ? `${node.label} (Retired)` : node.label;
    ctx.font = '500 11px -apple-system, BlinkMacSystemFont, "SF Pro Text", sans-serif';
    const textW = ctx.measureText(displayLabel).width;
    const pillW = Math.min(148, textW + 16);
    const pillH = 20;
    const pillY = node.y + node.radius + 9;

    ctx.fillStyle = "rgba(15, 17, 22, 0.88)";
    ctx.strokeStyle = isHovered ? hexToRgba(node.color, 0.6) : "rgba(255, 255, 255, 0.10)";
    ctx.lineWidth = 1;
    drawRoundedRect(ctx, node.x - pillW / 2, pillY, pillW, pillH, 10);
    ctx.fill();
    ctx.stroke();

    ctx.fillStyle = "#f5f5f7";
    ctx.textAlign = "center";
    ctx.textBaseline = "middle";
    ctx.fillText(truncateText(ctx, displayLabel, pillW - 12), node.x, pillY + pillH / 2 + 0.5);

    ctx.restore();
  });

  ctx.restore();
}

function drawRoundedRect(ctx, x, y, w, h, r) {
  const radius = Math.min(r, w / 2, h / 2);
  ctx.beginPath();
  ctx.moveTo(x + radius, y);
  ctx.arcTo(x + w, y, x + w, y + h, radius);
  ctx.arcTo(x + w, y + h, x, y + h, radius);
  ctx.arcTo(x, y + h, x, y, radius);
  ctx.arcTo(x, y, x + w, y, radius);
  ctx.closePath();
}

function truncateText(ctx, text, maxWidth) {
  if (ctx.measureText(text).width <= maxWidth) return text;
  let out = text;
  while (out.length > 1 && ctx.measureText(`${out}…`).width > maxWidth) {
    out = out.slice(0, -1);
  }
  return `${out}…`;
}

function hexToRgba(hex, alpha) {
  const clean = (hex || "#8e8e93").replace("#", "");
  if (clean.length !== 6) return `rgba(142, 142, 147, ${alpha})`;
  const r = parseInt(clean.slice(0, 2), 16);
  const g = parseInt(clean.slice(2, 4), 16);
  const b = parseInt(clean.slice(4, 6), 16);
  return `rgba(${r}, ${g}, ${b}, ${alpha})`;
}

// ============================================================================
// Git Diff Ledger (#view-git)
// ============================================================================

function setupGitControls() {
  const refreshBtn = document.getElementById("btn-refresh-git");
  const commitsList = document.getElementById("git-commits-list");

  if (refreshBtn) {
    refreshBtn.addEventListener("click", async () => {
      if (!state.currentSessionId) return;
      refreshBtn.disabled = true;
      try {
        await actions.loadGitLog?.();
      } finally {
        refreshBtn.disabled = false;
      }
    });
  }

  if (commitsList) {
    commitsList.addEventListener("click", (e) => {
      const btn = e.target.closest(".git-commit-item[data-sha]");
      if (!btn) return;
      const sha = btn.dataset.sha;
      const commitObj = (state.gitCommits || []).find((c) => c.sha === sha) || null;
      selectGitCommit(sha, commitObj);
    });
  }
}

function findSeatLabel(seatId) {
  if (!seatId) return "Unknown";
  const match = (state.seats || []).find((s) => s.id === seatId);
  return match?.display_name || seatId;
}

export function renderGitCommitsList() {
  const listEl = document.getElementById("git-commits-list");
  if (!listEl) return;

  if (!state.currentSessionId) {
    listEl.innerHTML = `<div class="empty-state">Select a council to inspect /shared/ commits.</div>`;
    resetGitDiffPane("Select a commit to inspect changes", "No commit selected.");
    return;
  }

  const commits = state.gitCommits || [];
  if (commits.length === 0) {
    listEl.innerHTML = `<div class="empty-state">No commits recorded in /shared/ yet.</div>`;
    resetGitDiffPane("No commits available", "No commits recorded in /shared/ yet.");
    return;
  }

  listEl.innerHTML = commits
    .map((c) => {
      const sha = c.sha || "";
      const shortSha = sha.slice(0, 7) || "—";
      const authorId = c.author || "unknown";
      const authorLabel = findSeatLabel(authorId);
      const color = getSeatColor(authorId);
      const activeClass = sha === state.selectedCommitSha ? " active" : "";

      return `
        <button type="button" class="git-commit-item${activeClass}" data-sha="${escapeHtml(sha)}">
          <div class="git-commit-meta">
            <div class="git-commit-meta-left">
              <span class="git-sha-pill mono-num">${escapeHtml(shortSha)}</span>
              <span class="git-author-badge" title="${escapeHtml(authorId)}">
                <span class="git-author-dot" style="background: ${escapeHtml(color)}"></span>
                <span>${escapeHtml(authorLabel)}</span>
              </span>
            </div>
            <span class="git-commit-time mono-num">${escapeHtml(formatTime(c.timestamp))}</span>
          </div>
          <div class="git-commit-subject">${escapeHtml(c.message || "(no commit message)")}</div>
        </button>
      `;
    })
    .join("");

  if (!state.selectedCommitSha) {
    resetGitDiffPane("Select a commit to inspect changes", "No commit selected.");
  }
}

function resetGitDiffPane(headerText, bodyText) {
  const infoEl = document.getElementById("diff-commit-info");
  const diffEl = document.getElementById("git-diff-content");
  if (infoEl) infoEl.textContent = headerText;
  if (diffEl) diffEl.innerHTML = `<code>${escapeHtml(bodyText)}</code>`;
}

function parseUnifiedDiff(diffText) {
  if (!diffText || !diffText.trim()) return [];

  const lines = diffText.replace(/\r\n/g, "\n").split("\n");
  const files = [];
  let currentFile = null;
  let oldLine = 0;
  let newLine = 0;

  for (const line of lines) {
    if (line.startsWith("diff --git ")) {
      const m = line.match(/^diff --git a\/(.+?) b\/(.+)$/);
      const filePath = m ? m[2] : line.replace("diff --git ", "");
      currentFile = { path: filePath, adds: 0, dels: 0, rows: [] };
      files.push(currentFile);
      continue;
    }

    // Ignore git show preamble lines before first `diff --git`
    if (!currentFile) {
      continue;
    }

    if (
      line.startsWith("index ") ||
      line.startsWith("new file mode ") ||
      line.startsWith("deleted file mode ") ||
      line.startsWith("similarity index ") ||
      line.startsWith("rename from ") ||
      line.startsWith("rename to ") ||
      line.startsWith("--- ") ||
      line.startsWith("+++ ") ||
      line.startsWith("Binary files ")
    ) {
      currentFile.rows.push({ kind: "meta", oldLn: "", newLn: "", sigil: "·", text: line });
      continue;
    }

    const hunkMatch = line.match(/^@@ -(\d+)(?:,\d+)? \+(\d+)(?:,\d+)? @@(.*)$/);
    if (hunkMatch) {
      oldLine = Number(hunkMatch[1]);
      newLine = Number(hunkMatch[2]);
      currentFile.rows.push({ kind: "hunk", oldLn: "…", newLn: "…", sigil: "·", text: line });
      continue;
    }

    if (line.startsWith("+")) {
      currentFile.adds += 1;
      currentFile.rows.push({
        kind: "add",
        oldLn: "",
        newLn: String(newLine++),
        sigil: "+",
        text: line.slice(1),
      });
      continue;
    }

    if (line.startsWith("-")) {
      currentFile.dels += 1;
      currentFile.rows.push({
        kind: "del",
        oldLn: String(oldLine++),
        newLn: "",
        sigil: "-",
        text: line.slice(1),
      });
      continue;
    }

    if (line.startsWith("\\")) {
      currentFile.rows.push({ kind: "meta", oldLn: "", newLn: "", sigil: "·", text: line });
      continue;
    }

    // Context line (starts with space or empty trailing line)
    if (line === "" && currentFile.rows.length > 0 && line === lines[lines.length - 1]) {
      continue;
    }
    const text = line.startsWith(" ") ? line.slice(1) : line;
    currentFile.rows.push({
      kind: "ctx",
      oldLn: oldLine ? String(oldLine++) : "",
      newLn: newLine ? String(newLine++) : "",
      sigil: " ",
      text,
    });
  }

  return files;
}

function renderStructuredDiff(diffText) {
  const cleanDiff = stripAnsi(diffText || "");
  const files = parseUnifiedDiff(cleanDiff);
  if (files.length === 0) {
    return `<code>${escapeHtml(cleanDiff.trim() ? cleanDiff : "No file changes in this commit.")}</code>`;
  }

  return files
    .map((file) => {
      const rowsHtml = file.rows
        .map(
          (r) => `
          <div class="diff-line diff-${r.kind}">
            <span class="diff-ln">${escapeHtml(r.oldLn)}</span>
            <span class="diff-ln">${escapeHtml(r.newLn)}</span>
            <span class="diff-sigil">${escapeHtml(r.sigil)}</span>
            <span class="diff-line-text">${escapeHtml(r.text || " ")}</span>
          </div>`
        )
        .join("");

      return `
        <div class="diff-file-card">
          <div class="diff-file-banner">
            <span class="diff-file-path">${escapeHtml(file.path)}</span>
            <span class="diff-file-stats mono-num">
              <span class="diff-stat-add">+${file.adds}</span>
              <span class="diff-stat-del">-${file.dels}</span>
            </span>
          </div>
          <div class="diff-lines-scroll">
            <div class="diff-lines-table">${rowsHtml}</div>
          </div>
        </div>
      `;
    })
    .join("");
}

export async function selectGitCommit(sha, commitObj = null) {
  if (!sha || !state.currentSessionId) return;

  state.selectedCommitSha = sha;

  // Update active state in commit list without resetting sidebar scroll
  const listEl = document.getElementById("git-commits-list");
  if (listEl) {
    listEl.querySelectorAll(".git-commit-item").forEach((el) => {
      el.classList.toggle("active", el.dataset.sha === sha);
    });
  }

  const commit = commitObj || (state.gitCommits || []).find((c) => c.sha === sha);
  const infoEl = document.getElementById("diff-commit-info");
  const diffEl = document.getElementById("git-diff-content");

  if (infoEl) {
    const shortSha = sha.slice(0, 7);
    const authorId = commit?.author || "unknown";
    const authorLabel = findSeatLabel(authorId);
    const color = getSeatColor(authorId);
    const ts = commit?.timestamp ? formatTime(commit.timestamp) : "";
    const msg = commit?.message || "";

    infoEl.innerHTML = `
      <span class="git-sha-pill mono-num">${escapeHtml(shortSha)}</span>
      <span class="git-author-badge">
        <span class="git-author-dot" style="background: ${escapeHtml(color)}"></span>
        <span>${escapeHtml(authorLabel)}</span>
      </span>
      ${ts ? `<span class="dim mono-num">${escapeHtml(ts)}</span>` : ""}
      <span class="diff-commit-subject">${escapeHtml(msg)}</span>
    `;
  }

  if (diffEl) {
    diffEl.innerHTML = `<code>Loading diff for ${escapeHtml(sha.slice(0, 7))}…</code>`;
  }

  try {
    const res = await api.getGitDiff(state.currentSessionId, sha);
    if (state.selectedCommitSha !== sha) return;

    if (infoEl && Array.isArray(res.files_changed) && res.files_changed.length > 0) {
      const filesBadge = document.createElement("span");
      filesBadge.className = "badge badge-dim mono-num";
      filesBadge.textContent = `${res.files_changed.length} file${res.files_changed.length === 1 ? "" : "s"}`;
      infoEl.appendChild(filesBadge);
    }

    if (diffEl) {
      diffEl.innerHTML = renderStructuredDiff(res.diff || "");
    }
  } catch (err) {
    if (state.selectedCommitSha !== sha) return;
    if (diffEl) {
      diffEl.innerHTML = `<code>Failed to load diff: ${escapeHtml(err.message)}</code>`;
    }
    showToast(`Failed to load commit diff: ${err.message}`, "error");
  }
}

// ============================================================================
// Execution Risk Firewall (#view-firewall)
// ============================================================================

function setupFirewallControls() {
  const refreshBtn = document.getElementById("btn-refresh-fw");
  const grid = document.getElementById("fw-pending-cards-grid");

  if (refreshBtn) {
    refreshBtn.addEventListener("click", async () => {
      if (!state.currentSessionId) return;
      refreshBtn.disabled = true;
      try {
        await actions.loadPendingFirewall?.();
      } finally {
        refreshBtn.disabled = false;
      }
    });
  }

  if (grid) {
    grid.addEventListener("click", async (e) => {
      const btn = e.target.closest("button[data-fw-action][data-call-id]");
      if (!btn || btn.disabled) return;

      const callId = Number(btn.dataset.callId);
      const decision = btn.dataset.fwAction;
      if (!state.currentSessionId || !callId || !decision) return;

      const card = btn.closest(".fw-pending-card");
      const cardBtns = card ? Array.from(card.querySelectorAll("button[data-fw-action]")) : [btn];
      const origText = btn.textContent;

      cardBtns.forEach((b) => {
        b.disabled = true;
      });
      btn.textContent = decision === "APPROVED" ? "Approving…" : "Rejecting…";

      try {
        const noteInput = card?.querySelector(".fw-note-input");
        const observerNote = (noteInput?.value || "").trim();
        const reason =
          observerNote || (decision === "APPROVED" ? "Approved by Observer" : "Rejected by Observer");
        await api.decideFirewall(state.currentSessionId, callId, decision, reason);
        showToast(
          `Firewall call #${callId} ${decision === "APPROVED" ? "approved" : "rejected"}.`,
          decision === "APPROVED" ? "success" : "warning"
        );
        if (noteInput) noteInput.value = "";
        await actions.loadPendingFirewall?.();
        actions.updateHeaderTelemetry?.();
      } catch (err) {
        showToast(`Firewall decision failed: ${err.message}`, "error");
        cardBtns.forEach((b) => {
          b.disabled = false;
        });
        btn.textContent = origText;
      }
    });
  }
}

function formatRiskPayloadHtml(summary) {
  if (!summary || (typeof summary === "object" && Object.keys(summary).length === 0)) {
    return `<div class="fw-payload-box"><span class="dim">No payload parameters recorded.</span></div>`;
  }

  if (typeof summary === "string") {
    return `<div class="fw-payload-box"><pre class="fw-payload-pre">${escapeHtml(summary)}</pre></div>`;
  }

  const entries = Object.entries(summary);
  const allScalar = entries.every(([, v]) => v === null || typeof v !== "object");

  if (allScalar && entries.length <= 8) {
    const rows = entries
      .map(
        ([k, v]) => `
        <div class="fw-payload-kv">
          <span class="fw-payload-key" title="${escapeHtml(k)}">${escapeHtml(k)}</span>
          <span class="fw-payload-val">${escapeHtml(v === null || v === undefined ? "null" : String(v))}</span>
        </div>`
      )
      .join("");
    return `<div class="fw-payload-box">${rows}</div>`;
  }

  return `<div class="fw-payload-box"><pre class="fw-payload-pre">${escapeHtml(JSON.stringify(summary, null, 2))}</pre></div>`;
}

function summarizeInlinePayload(summary) {
  if (!summary) return "—";
  if (typeof summary === "string") return summary;
  try {
    const entries = Object.entries(summary);
    if (entries.length === 0) return "{}";
    return entries
      .map(([k, v]) => `${k}: ${typeof v === "object" ? JSON.stringify(v) : String(v)}`)
      .join(" · ");
  } catch {
    return String(summary);
  }
}

function getDecisionBadgeClass(decision) {
  const d = (decision || "").toUpperCase();
  if (d === "APPROVED" || d === "ALLOWED") return "badge-green";
  if (d === "PENDING_OBSERVER") return "badge-amber";
  if (d === "REJECTED" || d === "BLOCKED") return "badge-red";
  return "badge-dim";
}

export function renderPendingFirewall() {
  const badge = document.getElementById("fw-pending-badge");
  const grid = document.getElementById("fw-pending-cards-grid");
  const pending = state.pendingFirewall || [];

  if (badge) {
    badge.textContent = `${pending.length} pending`;
    badge.className = `badge ${pending.length > 0 ? "badge-red" : "badge-dim"}`;
  }

  if (!grid) return;

  if (!state.currentSessionId) {
    grid.innerHTML = `<div class="empty-state">Select a council to inspect pending firewall approvals.</div>`;
    return;
  }

  if (pending.length === 0) {
    grid.innerHTML = `<div class="empty-state">No actions currently waiting for approval.</div>`;
    return;
  }

  const draftNotes = new Map();
  grid.querySelectorAll("input.fw-note-input[data-fw-note]").forEach((input) => {
    const key = String(input.dataset.fwNote || "");
    if (key && input.value) draftNotes.set(key, input.value);
  });

  grid.innerHTML = pending
    .map((item) => {
      const seatId = item.seat_id || "unknown";
      const seatLabel = findSeatLabel(seatId);
      const color = getSeatColor(seatId);
      const moduleAction = `${item.bridge_module || "bridge"}.${item.action || "call"}`;
      const flagReason = String(item.reason || "").trim();

      return `
        <article class="fw-pending-card" data-call-id="${escapeHtml(item.id)}">
          <div class="fw-card-head">
            <div class="fw-card-identity">
              <span class="fw-seat-chip" title="${escapeHtml(seatId)}">
                <span class="fw-seat-dot" style="background: ${escapeHtml(color)}"></span>
                <span>${escapeHtml(seatLabel)}</span>
              </span>
              <span class="fw-module-tag mono-num">${escapeHtml(moduleAction)}</span>
            </div>
            <div class="fw-card-meta mono-num">
              <span>#${escapeHtml(item.id)}</span>
              <span>${escapeHtml(formatTime(item.created_at))}</span>
            </div>
          </div>

          ${
            flagReason
              ? `<div class="fw-flag-reason" title="Firewall flag reason"><span class="fw-flag-label">Flag</span><span>${escapeHtml(flagReason)}</span></div>`
              : ""
          }

          ${formatRiskPayloadHtml(item.request_summary)}

          <input
            type="text"
            class="form-input fw-note-input"
            data-fw-note="${escapeHtml(item.id)}"
            placeholder="Optional Observer note (Approve / Reject reason)…"
            aria-label="Optional Observer note for firewall call ${escapeHtml(item.id)}"
          />

          <div class="fw-card-actions">
            <button type="button" class="btn btn-sm btn-danger" data-fw-action="REJECTED" data-call-id="${escapeHtml(item.id)}">Reject</button>
            <button type="button" class="btn btn-sm btn-success" data-fw-action="APPROVED" data-call-id="${escapeHtml(item.id)}">Approve</button>
          </div>
        </article>
      `;
    })
    .join("");

  if (draftNotes.size > 0) {
    grid.querySelectorAll("input.fw-note-input[data-fw-note]").forEach((input) => {
      const saved = draftNotes.get(String(input.dataset.fwNote || ""));
      if (saved) input.value = saved;
    });
  }
}

export function renderFirewallAuditTable(logs) {
  const tbody = document.getElementById("fw-audit-tbody");
  if (!tbody) return;

  if (!state.currentSessionId) {
    tbody.innerHTML = `<tr><td colspan="8" class="empty-state">Select a council to inspect the IPC audit log.</td></tr>`;
    return;
  }

  const rows = Array.isArray(logs) ? logs : state.firewallAudit || [];
  if (rows.length === 0) {
    tbody.innerHTML = `<tr><td colspan="8" class="empty-state">No IPC bridge audit entries recorded yet.</td></tr>`;
    return;
  }

  tbody.innerHTML = rows
    .map((r) => {
      const seatId = r.seat_id || "unknown";
      const seatLabel = findSeatLabel(seatId);
      const color = getSeatColor(seatId);
      const decision = r.firewall_decision || "UNKNOWN";
      const badgeClass = getDecisionBadgeClass(decision);
      const inlineSummary = summarizeInlinePayload(r.request_summary);
      const fullSummary =
        typeof r.request_summary === "object"
          ? JSON.stringify(r.request_summary || {})
          : String(r.request_summary || "");
      const latency =
        r.latency_ms !== null && r.latency_ms !== undefined && !Number.isNaN(Number(r.latency_ms))
          ? `${Math.round(Number(r.latency_ms))} ms`
          : "—";

      return `
        <tr>
          <td class="fw-table-id mono-num">#${escapeHtml(r.id)}</td>
          <td>
            <span class="fw-table-seat" title="${escapeHtml(seatId)}">
              <span class="fw-seat-dot" style="background: ${escapeHtml(color)}"></span>
              <span>${escapeHtml(seatLabel)}</span>
            </span>
          </td>
          <td><span class="fw-table-module">${escapeHtml(r.bridge_module || "—")}</span></td>
          <td class="mono-num">${escapeHtml(r.action || "—")}</td>
          <td class="fw-table-summary" title="${escapeHtml(fullSummary)}">${escapeHtml(inlineSummary)}</td>
          <td><span class="badge ${badgeClass}">${escapeHtml(decision)}</span></td>
          <td class="fw-table-latency mono-num">${escapeHtml(latency)}</td>
          <td class="fw-table-time mono-num">${escapeHtml(formatTime(r.created_at))}</td>
        </tr>
      `;
    })
    .join("");
}
