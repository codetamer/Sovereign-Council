# Sovereign Council — Web UI Contract (Phase 2)

Apple-grade Neutral Obsidian & Vibrancy UI Architecture.  
No external build step, no `alert()` / `confirm()` dialogs, zero circular module imports.

---

## 1. File Ownership Matrix

| Track | CSS File | JS File | Owned DOM Scope |
|---|---|---|---|
| **Foundation** *(locked)* | `css/tokens.css`, `style.css` | `js/state.js`, `js/api.js`, `js/utils.js`, `js/main.js` | `index.html`, `#confirm-modal`, `#toast-stack` |
| **`chrome`** | `css/chrome.css` | `js/chrome.js` | `#god-bar`, popovers, `#coordinator-drawer`, `#mind-drawer`, `#arenas-modal`, `#new-session-modal`, `#fork-modal`, `#hot-add-seat-modal`, `#reopen-council-modal` |
| **`studio`** | `css/studio.css` | `js/studio.js` | `#view-studio` |
| **`deck`** | `css/deck.css` | `js/deck.js` | `#view-deck` (`#left-roster`, `#center-board`, `#right-stage`) |
| **`views`** | `css/views.css` | `js/views.js` | `#view-graph`, `#view-git`, `#view-firewall` |

**Strict Rule:** Each Phase 2 worker edits **only** its own `{track}.css` and `{track}.js` files. Do not modify `index.html`, `tokens.css`, `style.css`, `state.js`, `api.js`, `utils.js`, or `main.js`.

---

## 2. Design Tokens (`web_ui/css/tokens.css`) & Shared Primitives (`web_ui/style.css`)

### Surfaces & Glass
- `--bg-canvas`: `#0b0c0f`
- `--bg-sidebar`: `rgba(22, 23, 28, 0.85)`
- `--bg-surface`: `#16181e`
- `--bg-surface-elevated`: `#1b1d24`
- `--bg-surface-hover`: `#1d2028`
- `--bg-surface-active`: `#242833`
- `--bg-glass`: `rgba(30, 32, 38, 0.86)`
- `--bg-glass-heavy`: `rgba(20, 21, 26, 0.92)`
- `--bg-toolbar`: `rgba(16, 17, 21, 0.82)`
- `--bg-code`: `#0f1116`
- `--bg-input`: `rgba(255, 255, 255, 0.045)`
- `--bg-input-focus`: `rgba(255, 255, 255, 0.07)`
- `--blur-glass`: `blur(28px) saturate(180%)`
- `--blur-toolbar`: `blur(24px) saturate(170%)`

### Borders & Shadows
- `--border-subtle`: `rgba(255, 255, 255, 0.08)`
- `--border-medium`: `rgba(255, 255, 255, 0.15)`
- `--border-strong`: `rgba(255, 255, 255, 0.22)`
- `--border-focus`: `rgba(10, 132, 255, 0.55)`
- `--shadow-sm`, `--shadow-md`, `--shadow-popover`, `--shadow-sheet`

### Typography & Accents
- `--font-sans`: Apple system stack (`-apple-system, BlinkMacSystemFont, "SF Pro Display", "SF Pro Text", "Inter", system-ui, sans-serif`)
- `--font-mono`: `"SF Mono", "JetBrains Mono", ui-monospace, ...` (use `.mono-num` for tabular numbers)
- `--tracking-display`: `-0.024em`, `--tracking-tight`: `-0.012em`
- `--text-primary`: `#f5f5f7`, `--text-secondary`: `rgba(235, 235, 245, 0.68)`, `--text-tertiary`: `rgba(235, 235, 245, 0.44)`, `--text-muted`: `rgba(235, 235, 245, 0.30)`
- `--accent-blue`: `#0a84ff` (`--accent-blue-hover`: `#2997ff`, `--accent-blue-tint`)
- `--accent-green`: `#30d158` (`--accent-green-tint`)
- `--accent-amber`: `#ff9f0a` (`--accent-amber-tint`)
- `--accent-red`: `#ff453a` (`--accent-red-tint`)
- `--accent-purple`: `#bf5af2` (`--accent-purple-tint`)
- Radii: `--radius-xs` (`6px`), `--radius-sm` (`8px`), `--radius-md` (`12px`), `--radius-lg` (`16px`), `--radius-xl` (`20px`), `--radius-pill` (`9999px`)
- Motion: `--ease-apple`: `cubic-bezier(0.22, 1, 0.36, 1)`, `--duration-fast`: `140ms`, `--duration-normal`: `220ms`

### Pre-Built Classes in `style.css`
- Surfaces: `.surface-card`, `.glass-sheet`, `.glass-popover`, `.empty-state`, `.dim`, `.mono-num`, `.kbd-hint`
- Buttons: `.btn`, `.btn-sm`, `.btn-xs`, `.btn-icon`, `.btn-primary`, `.btn-secondary`, `.btn-outline`, `.btn-ghost`, `.btn-success`, `.btn-warning`, `.btn-danger`
- Badges & Dots: `.badge`, `.badge-dim`, `.badge-blue`, `.badge-green`, `.badge-active`, `.badge-amber`, `.badge-review`, `.badge-red`, `.badge-rose`, `.badge-purple`, `.badge-quiet`, `.badge-paused`, `.badge-completed`, `.status-dot` (`.running`, `.review`, `.quiet`, `.paused`, `.completed`)
- Forms & Modals: `.form-group`, `.form-input`, `.modal-backdrop` (`.open`), `.modal-box` (`.modal-lg`, `.modal-sm`)
- Markdown: wrap `renderMarkdown(text)` output directly (already wrapped in `<div class="md-content">...</div>`)

---

## 3. Shared JS Helpers (`state.js`, `api.js`, `utils.js`)

- **`state.js`**:
  - `import { state, actions } from "./state.js"`
  - Call cross-module actions via `actions.<fn>(...)`:
    - `actions.selectSession(sessionId)`
    - `actions.openStudioView(clearUrlSession)`
    - `actions.switchView(viewName)`
    - `actions.loadSessions()`, `actions.loadSeats()`, `actions.loadEvents()`, `actions.loadPendingFirewall()`, `actions.loadSharedTree()`, `actions.loadGitLog()`, `actions.loadSessionStats()`
    - `actions.resolveHandoff(action, note)`, `actions.hotRemoveSeat(seatId)`
    - `actions.openCoordinatorDrawer()`, `actions.closeCoordinatorDrawer()`, `actions.setCoordinatorActivity(isWorking, label)`
    - `actions.renderCoordMessage(...)`, `actions.renderLaunchCard(...)`, `actions.renderMutationBadge(...)`, `actions.renderHandoffCard(...)`, `actions.syncHandoffCardsStatus(sessionId, status)`
    - `actions.clearStudioAutoEnterTimer()`
    - `actions.openMindDrawer(seatId, tab)`, `actions.openModal(modalId)`, `actions.closeAllModals()`
    - `actions.updateHeaderTelemetry()`, `actions.renderCouncilSwitcher()`, `actions.renderStudioSessions()`
    - `actions.openSharedFileInDeck(path)`, `actions.reloadStageIframe()`
    - `actions.renderInteractionGraph()`, `actions.updateTimelineSlider()`, `actions.selectGitCommit(sha, obj)`
- **`api.js`**:
  - `import * as api from "./api.js"` (all REST calls are named exports: `getSessions`, `getSession`, `createSession`, `pauseSession`, `resumeSession`, `stepSession`, `forkSession`, `deleteSession`, `resolveHandoff`, `generateHandoff`, `getSessionStats`, `getSeats`, `hotAddSeat`, `hotRemoveSeat`, `setThinkingLevel`, `updateSessionConfig`, `updateCoordinatorConfig`, `getSeatMind`, `getSeatFiles`, `getSeatFileContent`, `getSeatFilePreview`, `sendSeatDm`, `getEvents`, `broadcastMessage`, `getSharedTree`, `getSharedFile`, `getSharedFilePreview`, `uploadSessionFile`, `getSharedTools`, `getBrowserStatus`, `openBrowserHandoff`, `saveBrowserHandoff`, `cancelBrowserHandoff`, `clearBrowserProfile`, `listSessionSecrets`, `saveSessionSecret`, `deleteSessionSecret`, `getGitLog`, `getGitDiff`, `getPendingFirewall`, `getFirewallAudit`, `decideFirewall`, `getArenas`, `launchArena`, `getModelsCatalog`, `getOpenAIOAuthStatus`, `startOpenAIOAuth`, `completeOpenAIOAuth`, `importCodexOAuth`, `refreshOpenAIOAuth`, `disconnectOpenAIOAuth`, `getCoordinatorHistory`, `sendCoordinatorMessage`, `fetchFilePreview`).
- **`utils.js`**:
  - `escapeHtml(str)`, `stripAnsi(str)`, `formatTime(isoStr)`, `formatCurrency(usd, decimals)`
  - `getSeatColor(seatId)`, `getAvatarEmoji(text)`
  - `renderMarkdown(text)` — safe markdown (headings, lists, GFM tables, `[label](url)` & `/shared/...` links, `@mentions` with display-name resolution via `setSeatNameResolver(fn)`, ANSI-stripped)
  - `activateModalFocus(container, preferredFocusEl)`, `releaseModalFocus(container)` — accessible focus trap & restoration for dialogs/drawers
  - `showToast(message, type = "info", durationMs = 3800, options = {})` — types: `"info" | "success" | "warning" | "error"`
  - `confirmDialog({ title, message, confirmLabel, cancelLabel, tone })` — returns `Promise<boolean>`

---

## 4. Exact Track DOM IDs & Required Exported Signatures

### Track A: `chrome` (`css/chrome.css`, `js/chrome.js`)
**Owned DOM IDs:**
- Toolbar: `#god-bar`, `#btn-brand-studio`, `#btn-council-switcher`, `#current-council-label`, `#council-switcher-menu`, `#switcher-active-list`, `#switcher-review-list`, `#switcher-quiet-list`, `#switcher-paused-list`, `#switcher-archived-list`, `#btn-new-session`, `#btn-arenas-modal`, `#toolbar-council-group`, `#btn-play-pause`, `#btn-step`, `#btn-more-menu`, `#council-more-menu`, `#btn-fork-modal`, `#btn-more-hot-add`, `#btn-more-stage-popout`, `#btn-more-browser`, `#btn-more-vault`, `#btn-more-delete`, `#btn-telemetry-popover`, `#bwrap-indicator`, `#live-spend-val`, `#budget-limit-val`, `#telemetry-popover`, `#session-status-pill`, `#session-status-text`, `#telemetry-sandbox-text`, `#telemetry-spend-detail`, `#spend-bar-fill`, `#telemetry-tokens-text`, `#telemetry-wave-text`, `#telemetry-tool-steps-input`, `#telemetry-lifecycle-select`, `#telemetry-caps-row`, `#telemetry-max-waves-input`, `#telemetry-cycle-budget-input`, `#btn-telemetry-clear-caps`, `#btn-telemetry-apply-lifecycle`, `#firewall-pill`, `#fw-pending-count`, `#fw-nav-badge`, `#btn-coordinator-toggle`, `#coord-status-dot`, `#god-coord-dormancy`, `#coord-badge`
- Mind Drawer: `#mind-drawer-overlay`, `#mind-drawer`, `#drawer-seat-avatar`, `#drawer-seat-name`, `#drawer-seat-details`, `#btn-close-drawer`, `.drawer-tab[data-dtab]`, `#dtab-thoughts`, `#drawer-thoughts-list`, `#dtab-files`, `#btn-refresh-private-files`, `#private-files-list`, `#private-preview-path`, `#private-preview-content`, `#dtab-dm`, `#drawer-dm-history`, `#dm-input-text`, `#btn-send-dm`
- Coordinator Drawer: `#coordinator-drawer-overlay`, `#coordinator-drawer`, `#coord-drawer-title`, `#coord-drawer-sub`, `#btn-coord-history-refresh`, `#btn-close-coordinator`, `#coord-drawer-dot`, `#coord-session-focus`, `#coord-thinking-select`, `#coord-drawer-dormancy-badge`, `#coordinator-chat-stream`, `#coordinator-petitions-container`, `#coordinator-input`, `#btn-send-coordinator`, `.quick-prompt-btn`
- Modals: `#arenas-modal`, `#provider-readiness-banner`, `#arenas-cards-grid`, `#new-session-modal`, `#new-session-title`, `#new-session-objective`, `#new-session-budget`, `#btn-confirm-create-session`, `#fork-modal`, `#fork-target-seq`, `#fork-session-title`, `#btn-confirm-fork`, `#hot-add-seat-modal`, `#hot-add-name`, `#hot-add-provider`, `#hot-add-model`, `#hot-add-models-list`, `#hot-add-thinking`, `#hot-add-brief`, `#btn-confirm-hot-add-seat`, `#reopen-council-modal`, `#reopen-note-input`, `#btn-confirm-reopen`, `.modal-close-btn`

**Required Exports (`js/chrome.js`):**
```js
export function initChrome()
export function updateToolbarForView(viewName)
export function renderCouncilSwitcher()
export function updateHeaderTelemetry()
export function setCoordinatorActivity(isWorking, activeLabel = "Architecting Council...")
export function updateCoordinatorIdentityUI()
export function openCoordinatorDrawer()
export function closeCoordinatorDrawer()
export async function loadCoordinatorHistory()
export function renderCoordMessage(role, content, toolCalls = [], timestamp = null)
export function renderLaunchCard(cardData, createdSessionId = null)
export function renderMutationBadge(badgeData)
export function renderAssistancePetition(petition)
export function renderHandoffCard(handoff, options = {})
export function renderMilestoneCard(card) // returns true if rendered, false if deduplicated
export function syncHandoffCardsStatus(sessionId, sessionStatus)
export async function openMindDrawer(seatId, initialTab = "thoughts")
export function closeMindDrawer()
export async function refreshMindDrawerContent()
export function renderArenasModal()
export function syncHotAddModelOptions(provider, resetInput = false)
export function updateProviderReadinessBanner()
export function openModal(modalId)
export function closeAllModals()
```

### Track B: `studio` (`css/studio.css`, `js/studio.js`)
**Owned DOM IDs:**
- `#view-studio`, `#studio-coord-status-pill`, `#studio-coord-status-text`, `#studio-coord-model-text`, `#studio-lifecycle-select`, `#studio-caps-row`, `#studio-max-waves-input`, `#studio-cycle-budget-input`, `#studio-thinking-select`, `#studio-budget-input`, `#studio-prompt-input`, `.studio-example-chip`, `#btn-studio-arenas`, `#btn-studio-manual`, `#btn-studio-drawer`, `#btn-studio-architect`, `#studio-cast-stage`, `#studio-sessions-section`, `#studio-sessions-count`, `#btn-studio-refresh-sessions`, `#studio-sessions-grid`

**Required Exports (`js/studio.js`):**
```js
export function initStudio()
export function renderStudioSessions()
export function focusStudioPrompt()
export function clearStudioAutoEnterTimer()
```

### Track C: `deck` (`css/deck.css`, `js/deck.js`)
**Owned DOM IDs:**
- `#view-deck`, `#left-roster`, `#roster-seat-count`, `#btn-hot-add-seat-trigger`, `#btn-refresh-roster`, `#seats-list`, `#council-thinking-select`, `#current-wave-number`
- `#center-board`, `.filter-chip[data-filter]`, `#toggle-whisper-radar`, `#chk-autoscroll`, `#btn-clear-feed`, `#closing-banner`, `#closing-banner-icon`, `#closing-banner-title`, `#closing-banner-counter`, `#closing-banner-desc`, `#closing-banner-actions`, `#btn-banner-view-handoff`, `#btn-banner-accept`, `#btn-banner-reopen`, `#board-feed`, `#observer-broadcast-bar`, `#broadcast-attachments`, `#broadcast-file-input`, `#btn-attach-file`, `#broadcast-mention-target`, `#broadcast-input`, `#btn-send-broadcast`
- `#right-stage`, `.stage-tab[data-tab]`, `#stage-actions-bar`, `#btn-stage-reload`, `#btn-stage-popout`, `#tab-stage-view`, `#stage-iframe`, `#tab-files-view`, `#btn-refresh-tree`, `#shared-tree-list`, `#preview-filepath`, `#btn-copy-file`, `#preview-content`

**Required Exports (`js/deck.js`):**
```js
export function initDeck()
export function renderSeatsRoster()
export function updateSeatState(seatId, newState, cost)
export function renderMentionTargetOptions()
export function renderBoardFeed()
export function appendEvent(ev)
export function updateClosingBanner()
export function updateStageIframe()
export function reloadStageIframe()
export function renderSharedTree(tree)
export async function openSharedFileInDeck(filePath)
```

### Track D: `views` (`css/views.css`, `js/views.js`)
**Owned DOM IDs:**
- `#view-graph`, `#btn-reset-graph`, `#interaction-canvas`, `#btn-replay-play`, `#replay-curr-seq`, `#replay-max-seq`, `#replay-slider`
- `#view-git`, `#btn-refresh-git`, `#git-commits-list`, `#diff-commit-info`, `#git-diff-content`
- `#view-firewall`, `#btn-refresh-fw`, `#fw-pending-badge`, `#fw-pending-cards-grid`, `#fw-audit-tbody`

**Required Exports (`js/views.js`):**
```js
export function initViews()
export function renderInteractionGraph()
export function updateTimelineSlider()
export function renderGitCommitsList()
export async function selectGitCommit(sha, commitObj)
export function renderPendingFirewall()
export function renderFirewallAuditTable(logs)
```
