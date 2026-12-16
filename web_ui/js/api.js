/**
 * Sovereign Council — REST API & WebSocket Client
 */

import { state } from "./state.js";

/**
 * Execute a JSON API request and throw a descriptive Error on non-2xx responses.
 */
export async function api(path, options = {}) {
  const headers = {
    "Content-Type": "application/json",
    ...(options.headers || {}),
  };
  const res = await fetch(path, { ...options, headers });
  if (!res.ok) {
    const err = await res.json().catch(() => ({ detail: res.statusText }));
    throw new Error(err.detail || `Request failed (${res.status})`);
  }
  return await res.json();
}

export async function fetchText(path) {
  const res = await fetch(path);
  if (!res.ok) {
    throw new Error(`Failed to fetch file (${res.status})`);
  }
  return await res.text();
}

// Sessions & Transport
export const getSessions = () => api("/api/sessions");
export const getSession = (sid) => api(`/api/sessions/${sid}`);
export const createSession = (payload) =>
  api("/api/sessions", { method: "POST", body: JSON.stringify(payload) });
export const pauseSession = (sid) => api(`/api/sessions/${sid}/pause`, { method: "POST" });
export const resumeSession = (sid) => api(`/api/sessions/${sid}/resume`, { method: "POST" });
export const stepSession = (sid) => api(`/api/sessions/${sid}/step`, { method: "POST" });
export const forkSession = (sid, payload) =>
  api(`/api/sessions/${sid}/fork`, { method: "POST", body: JSON.stringify(payload) });
export const resolveHandoff = (sid, payload) =>
  api(`/api/sessions/${sid}/handoff/resolve`, { method: "POST", body: JSON.stringify(payload) });
export const getSessionStats = (sid) => api(`/api/sessions/${sid}/stats`);

// Seats, Mind & Private Files
export const getSeats = (sid) => api(`/api/sessions/${sid}/seats`);
export const hotAddSeat = (sid, payload) =>
  api(`/api/sessions/${sid}/seats/hot-add`, { method: "POST", body: JSON.stringify(payload) });
export const hotRemoveSeat = (sid, seatId, reason = "Observer manual retirement") =>
  api(`/api/sessions/${sid}/seats/${seatId}/hot-remove`, {
    method: "POST",
    body: JSON.stringify({ reason }),
  });
export const getSeatMind = (sid, seatId) => api(`/api/sessions/${sid}/seats/${seatId}/mind`);
export const getSeatFiles = (sid, seatId) => api(`/api/sessions/${sid}/seats/${seatId}/files`);
export const getSeatFileContent = (sid, seatId, filePath) =>
  fetchText(`/api/sessions/${sid}/seats/${seatId}/files/${encodeURI(filePath)}`);
export const sendSeatDm = (sid, payload) =>
  api(`/api/sessions/${sid}/dm`, { method: "POST", body: JSON.stringify(payload) });

// Board Events & Observer Broadcast
export const getEvents = (sid, { sinceSeq = 0, limit = 300, includeThoughts = true } = {}) =>
  api(
    `/api/sessions/${sid}/events?since_seq=${sinceSeq}&limit=${limit}&include_thoughts=${includeThoughts}`
  );
export const broadcastMessage = (sid, payload) =>
  api(`/api/sessions/${sid}/broadcast`, { method: "POST", body: JSON.stringify(payload) });

// Shared Workspace & Tools
export const getSharedTree = (sid) => api(`/api/sessions/${sid}/shared/tree`);
export const getSharedFile = (sid, filePath) =>
  fetchText(`/api/sessions/${sid}/shared/file?path=${encodeURIComponent(filePath)}`);
export const getSharedTools = (sid) => api(`/api/sessions/${sid}/tools`);

// Git Ledger
export const getGitLog = (sid, limit = 30) => api(`/api/sessions/${sid}/git/log?limit=${limit}`);
export const getGitDiff = (sid, commitSha) =>
  api(`/api/sessions/${sid}/git/diff${commitSha ? `?commit_sha=${encodeURIComponent(commitSha)}` : ""}`);

// IPC Risk Firewall
export const getPendingFirewall = (sid) => api(`/api/sessions/${sid}/firewall/pending`);
export const getFirewallAudit = (sid, limit = 100) =>
  api(`/api/sessions/${sid}/firewall/audit?limit=${limit}`);
export const decideFirewall = (sid, callId, decision, reason = "") =>
  api(`/api/sessions/${sid}/firewall/${callId}/decision`, {
    method: "POST",
    body: JSON.stringify({ decision, reason }),
  });

// Arenas, Models & Coordinator
export const getArenas = () => api("/api/arenas");
export const launchArena = (arenaId) => api(`/api/arenas/${arenaId}/launch`, { method: "POST" });
export const getModelsCatalog = () => api("/api/models");
export const getCoordinatorHistory = () => api("/api/coordinator/history");
export const sendCoordinatorMessage = (payload) =>
  api("/api/coordinator/message", { method: "POST", body: JSON.stringify(payload) });

// ============================================================================
// WebSocket Lifecycle Managers
// ============================================================================

let sessionWsDelay = 1500;
let coordinatorWsDelay = 2000;

export function disconnectSessionWs() {
  if (state.ws) {
    state.ws.onopen = null;
    state.ws.onclose = null;
    state.ws.onerror = null;
    state.ws.onmessage = null;
    try {
      state.ws.close();
    } catch (_) {
      /* noop */
    }
    state.ws = null;
  }
  if (state.wsReconnectTimer) {
    clearTimeout(state.wsReconnectTimer);
    state.wsReconnectTimer = null;
  }
}

export function connectSessionWs(sessionId, onMessage) {
  disconnectSessionWs();
  if (!sessionId) return;

  const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
  const wsUrl = `${proto}//${window.location.host}/ws/sessions/${sessionId}`;

  try {
    const ws = new WebSocket(wsUrl);
    state.ws = ws;

    ws.onopen = () => {
      sessionWsDelay = 1500;
      try {
        ws.send(JSON.stringify({ action: "ping" }));
      } catch (_) {
        /* noop */
      }
    };

    ws.onmessage = (event) => {
      try {
        const data = JSON.parse(event.data);
        if (data?.type !== "pong" && typeof onMessage === "function") {
          onMessage(data);
        }
      } catch (err) {
        console.warn("[WS] Invalid session JSON payload:", err);
      }
    };

    ws.onclose = () => {
      state.wsReconnectTimer = setTimeout(() => {
        if (state.currentSessionId === sessionId) {
          connectSessionWs(sessionId, onMessage);
        }
      }, sessionWsDelay);
      sessionWsDelay = Math.min(sessionWsDelay * 1.5, 10000);
    };

    ws.onerror = () => {
      try {
        ws.close();
      } catch (_) {
        /* noop */
      }
    };
  } catch (err) {
    console.warn("[WS] Failed to connect session socket:", err);
  }
}

export function connectCoordinatorWs(onMessage) {
  if (state.coordinatorWs) {
    state.coordinatorWs.onopen = null;
    state.coordinatorWs.onclose = null;
    state.coordinatorWs.onerror = null;
    state.coordinatorWs.onmessage = null;
    try {
      state.coordinatorWs.close();
    } catch (_) {
      /* noop */
    }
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
      coordinatorWsDelay = 2000;
      try {
        ws.send(JSON.stringify({ action: "ping" }));
      } catch (_) {
        /* noop */
      }
    };

    ws.onmessage = (event) => {
      try {
        const data = JSON.parse(event.data);
        if (data?.type !== "pong" && typeof onMessage === "function") {
          onMessage(data);
        }
      } catch (err) {
        console.warn("[WS] Invalid coordinator JSON payload:", err);
      }
    };

    ws.onclose = () => {
      state.coordinatorWsReconnectTimer = setTimeout(() => {
        connectCoordinatorWs(onMessage);
      }, coordinatorWsDelay);
      coordinatorWsDelay = Math.min(coordinatorWsDelay * 1.5, 10000);
    };

    ws.onerror = () => {
      try {
        ws.close();
      } catch (_) {
        /* noop */
      }
    };
  } catch (err) {
    console.warn("[WS] Coordinator socket deferred:", err);
  }
}
