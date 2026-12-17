/**
 * Sovereign Council — Centralized Application State & Action Registry
 */

export const state = {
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
  firewallAudit: [],
  gitCommits: [],
  selectedCommitSha: null,
  sessionStats: null,
  sharedTools: null,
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
  lastHandoffCardKey: null,
  lastHandoffCardAt: 0,
  lastMutationBadgeKey: null,
  lastMutationBadgeAt: 0,
};

/**
 * Shared cross-module action registry populated by main.js & track modules.
 * Prevents circular ES module dependencies.
 */
export const actions = {};

export function registerActions(map) {
  Object.assign(actions, map);
}

export function resetSessionScopedState() {
  state.currentSession = null;
  state.seats = [];
  state.events = [];
  state.pendingFirewall = [];
  state.firewallAudit = [];
  state.gitCommits = [];
  state.selectedCommitSha = null;
  state.selectedSeatId = null;
  state.sessionStats = null;
  state.sharedTools = null;
  state.activeHandoff = null;
  state.replaySeq = 0;
  if (state.replayInterval) {
    clearInterval(state.replayInterval);
    state.replayInterval = null;
  }
}
