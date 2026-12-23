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

function isBinaryBuffer(buf, contentType = "") {
  const ct = String(contentType || "").toLowerCase();
  if (
    ct.startsWith("image/") ||
    ct.startsWith("audio/") ||
    ct.startsWith("video/") ||
    ct.includes("application/octet-stream") ||
    ct.includes("application/pdf") ||
    ct.includes("application/zip") ||
    ct.includes("application/gzip") ||
    ct.includes("application/wasm") ||
    ct.startsWith("font/")
  ) {
    return true;
  }
  const bytes = new Uint8Array(buf);
  const sampleLen = Math.min(bytes.length, 8192);
  if (sampleLen === 0) return false;
  let suspicious = 0;
  for (let i = 0; i < sampleLen; i++) {
    const b = bytes[i];
    if (b === 0) return true;
    if ((b < 7 || (b > 13 && b < 32)) && b !== 27) {
      suspicious += 1;
    }
  }
  return suspicious / sampleLen > 0.1;
}

function formatHexPreview(buf, maxBytes = 512) {
  const bytes = new Uint8Array(buf);
  const sliceLen = Math.min(bytes.length, maxBytes);
  const lines = [];
  for (let offset = 0; offset < sliceLen; offset += 16) {
    const chunk = bytes.subarray(offset, Math.min(offset + 16, sliceLen));
    const addr = offset.toString(16).padStart(4, "0");
    const hexParts = [];
    let ascii = "";
    for (let i = 0; i < 16; i++) {
      if (i < chunk.length) {
        const b = chunk[i];
        hexParts.push(b.toString(16).padStart(2, "0"));
        ascii += b >= 32 && b <= 126 ? String.fromCharCode(b) : ".";
      } else {
        hexParts.push("  ");
      }
    }
    lines.push(`${addr}  ${hexParts.slice(0, 8).join(" ")}  ${hexParts.slice(8).join(" ")}  |${ascii}|`);
  }
  if (bytes.length > maxBytes) {
    lines.push(`... (${(bytes.length - maxBytes).toLocaleString()} more bytes)`);
  }
  return lines.join("\n");
}

export async function fetchFilePreview(path) {
  const res = await fetch(path);
  if (!res.ok) {
    throw new Error(`Failed to fetch file (${res.status})`);
  }
  const contentType = res.headers.get("content-type") || "application/octet-stream";
  const buf = await res.arrayBuffer();
  const binary = isBinaryBuffer(buf, contentType);
  if (binary) {
    return {
      isBinary: true,
      contentType,
      sizeBytes: buf.byteLength,
      text: "",
      hexPreview: formatHexPreview(buf),
    };
  }
  const text = new TextDecoder("utf-8", { fatal: false }).decode(buf);
  return {
    isBinary: false,
    contentType,
    sizeBytes: buf.byteLength,
    text,
    hexPreview: "",
  };
}

function encodePathSegments(filePath) {
  return String(filePath || "")
    .split("/")
    .map((seg) => encodeURIComponent(seg))
    .join("/");
}

// Sessions & Transport
export const getSessions = () => api("/api/sessions");
export const getSession = (sid) => api(`/api/sessions/${encodeURIComponent(sid)}`);
export const createSession = (payload) =>
  api("/api/sessions", { method: "POST", body: JSON.stringify(payload) });
export const pauseSession = (sid) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/pause`, { method: "POST" });
export const resumeSession = (sid) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/resume`, { method: "POST" });
export const stepSession = (sid) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/step`, { method: "POST" });
export const forkSession = (sid, payload) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/fork`, {
    method: "POST",
    body: JSON.stringify(payload),
  });
export const deleteSession = (sid) =>
  api(`/api/sessions/${encodeURIComponent(sid)}`, {
    method: "DELETE",
  });
export const resolveHandoff = (sid, payload) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/handoff/resolve`, {
    method: "POST",
    body: JSON.stringify(payload),
  });
export const generateHandoff = (sid, markAwaitingReview = false) =>
  api(
    `/api/sessions/${encodeURIComponent(sid)}/handoff/generate?mark_awaiting_review=${markAwaitingReview ? "true" : "false"}`,
    { method: "POST" }
  );
export const getSessionStats = (sid) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/stats`);

// Seats, Mind & Private Files
export const getSeats = (sid, { includeRemoved = true } = {}) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/seats?include_removed=${Boolean(includeRemoved)}`);
export const hotAddSeat = (sid, payload) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/seats/hot-add`, {
    method: "POST",
    body: JSON.stringify(payload),
  });
export const hotRemoveSeat = (sid, seatId, reason = "Observer manual retirement") =>
  api(
    `/api/sessions/${encodeURIComponent(sid)}/seats/${encodeURIComponent(seatId)}/hot-remove`,
    {
      method: "POST",
      body: JSON.stringify({ reason }),
    }
  );
export const setThinkingLevel = (sid, payload) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/thinking`, {
    method: "POST",
    body: JSON.stringify(payload),
  });
export const updateSessionConfig = (sid, payload) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/config`, {
    method: "POST",
    body: JSON.stringify(payload),
  });
export const getSeatMind = (sid, seatId) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/seats/${encodeURIComponent(seatId)}/mind`);
export const getSeatFiles = (sid, seatId) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/seats/${encodeURIComponent(seatId)}/files`);
export const getSeatFileContent = (sid, seatId, filePath) =>
  fetchText(
    `/api/sessions/${encodeURIComponent(sid)}/seats/${encodeURIComponent(seatId)}/files/${encodePathSegments(filePath)}`
  );
export const getSeatFilePreview = (sid, seatId, filePath) =>
  fetchFilePreview(
    `/api/sessions/${encodeURIComponent(sid)}/seats/${encodeURIComponent(seatId)}/files/${encodePathSegments(filePath)}`
  );
export const sendSeatDm = (sid, payload) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/dm`, {
    method: "POST",
    body: JSON.stringify(payload),
  });

// Board Events & Observer Broadcast
export const getEvents = (
  sid,
  { sinceSeq = 0, limit = 1000, includeThoughts = true, tail = false } = {}
) => {
  const params = new URLSearchParams({
    since_seq: String(sinceSeq),
    limit: String(limit),
    include_thoughts: String(Boolean(includeThoughts)),
  });
  if (tail) params.set("tail", "true");
  return api(`/api/sessions/${encodeURIComponent(sid)}/events?${params.toString()}`);
};
export const broadcastMessage = (sid, payload) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/broadcast`, {
    method: "POST",
    body: JSON.stringify(payload),
  });

// Shared Workspace & Tools
export const getSharedTree = (sid) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/shared/tree`);
export const getSharedFile = (sid, filePath) =>
  fetchText(`/api/sessions/${encodeURIComponent(sid)}/shared/file?path=${encodeURIComponent(filePath)}`);
export const getSharedFilePreview = (sid, filePath) =>
  fetchFilePreview(
    `/api/sessions/${encodeURIComponent(sid)}/shared/file?path=${encodeURIComponent(filePath)}`
  );
export async function uploadSessionFile(sid, file, { overwrite = false } = {}) {
  const params = new URLSearchParams({
    filename: String(file?.name || "upload.bin"),
    overwrite: overwrite ? "true" : "false",
  });
  const res = await fetch(`/api/sessions/${encodeURIComponent(sid)}/uploads?${params.toString()}`, {
    method: "POST",
    headers: {
      "Content-Type": file?.type || "application/octet-stream",
    },
    body: file,
  });
  if (!res.ok) {
    const err = await res.json().catch(() => ({ detail: res.statusText }));
    throw new Error(err.detail || `Upload failed (${res.status})`);
  }
  return await res.json();
}
export const getSharedTools = (sid) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/tools`);

// Browser Auth Profile & Human Handoff
export const getBrowserStatus = (sid) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/browser/status`);
export const openBrowserHandoff = (sid, payload = {}) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/browser/handoff/open`, {
    method: "POST",
    body: JSON.stringify(payload || {}),
  });
export const saveBrowserHandoff = (sid) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/browser/handoff/save`, {
    method: "POST",
  });
export const cancelBrowserHandoff = (sid) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/browser/handoff/cancel`, {
    method: "POST",
  });
export const clearBrowserProfile = (sid) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/browser/profile`, {
    method: "DELETE",
  });

// Host-Side Secrets Vault (values are write-only, never returned)
export const listSessionSecrets = (sid) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/secrets`);
export const saveSessionSecret = (sid, payload) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/secrets`, {
    method: "POST",
    body: JSON.stringify(payload),
  });
export const deleteSessionSecret = (sid, name) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/secrets/${encodeURIComponent(name)}`, {
    method: "DELETE",
  });

// Git Ledger
export const getGitLog = (sid, limit = 30) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/git/log?limit=${encodeURIComponent(limit)}`);
export const getGitDiff = (sid, commitSha) =>
  api(
    `/api/sessions/${encodeURIComponent(sid)}/git/diff${commitSha ? `?commit_sha=${encodeURIComponent(commitSha)}` : ""}`
  );

// IPC Risk Firewall
export const getPendingFirewall = (sid) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/firewall/pending`);
export const getFirewallAudit = (sid, limit = 100) =>
  api(`/api/sessions/${encodeURIComponent(sid)}/firewall/audit?limit=${encodeURIComponent(limit)}`);
export const decideFirewall = (sid, callId, decision, reason = "") =>
  api(
    `/api/sessions/${encodeURIComponent(sid)}/firewall/${encodeURIComponent(callId)}/decision`,
    {
      method: "POST",
      body: JSON.stringify({ decision, reason }),
    }
  );

// Arenas, Models & Coordinator
export const getArenas = () => api("/api/arenas");
export const launchArena = (arenaId, payload = {}) =>
  api(`/api/arenas/${encodeURIComponent(arenaId)}/launch`, {
    method: "POST",
    body: JSON.stringify(payload || {}),
  });
export const getModelsCatalog = () => api("/api/models");
export const getOpenAIOAuthStatus = () => api("/api/auth/openai/status");
export const startOpenAIOAuth = () => api("/api/auth/openai/start", { method: "POST" });
export const completeOpenAIOAuth = (callbackUrlOrCode, stateToken = null) =>
  api("/api/auth/openai/complete", {
    method: "POST",
    body: JSON.stringify({
      callback_url_or_code: callbackUrlOrCode,
      ...(stateToken ? { state: stateToken } : {}),
    }),
  });
export const importCodexOAuth = () => api("/api/auth/openai/import-codex", { method: "POST" });
export const refreshOpenAIOAuth = () => api("/api/auth/openai/refresh", { method: "POST" });
export const disconnectOpenAIOAuth = () => api("/api/auth/openai/disconnect", { method: "POST" });
export const getCoordinatorHistory = () => api("/api/coordinator/history");
export const sendCoordinatorMessage = (payload) =>
  api("/api/coordinator/message", { method: "POST", body: JSON.stringify(payload) });
export const updateCoordinatorConfig = (payload) =>
  api("/api/coordinator/config", { method: "POST", body: JSON.stringify(payload) });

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

export function connectSessionWs(sessionId, onMessage, onOpen = null, isReconnect = false) {
  disconnectSessionWs();
  if (!sessionId) return;

  const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
  const wsUrl = `${proto}//${window.location.host}/ws/sessions/${encodeURIComponent(sessionId)}`;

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
      if (typeof onOpen === "function") {
        onOpen(isReconnect);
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
          connectSessionWs(sessionId, onMessage, onOpen, true);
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
