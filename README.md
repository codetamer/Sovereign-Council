# Sovereign Multi-Seat AI Council

**Version 2.1 (Control-Plane Coordinator, Multi-Council Manager & Upward Handoff Protocol)**

Target Runtime: Standard Consumer Laptop (Linux-native primary via `bwrap` + `systemd-run`; cross-platform fallback)  
Memory & Compute: ~70–110 MB idle RAM, 0 MB idle agent RAM, 100% ephemeral execution.

---

## What's New in Version 2.1

1. **Control-Plane Coordinator (`orchestrator/coordinator.py`):**
   - Sits strictly off-board (never in the council room, never posts on the board).
   - Zero micromanagement: restricted to casting rooms, defining objectives, and 3–5 sentence epistemic lenses.
   - Deterministic Sovereignty Linter: rejects or strips procedural scripts ("Step 1... Step 2...", "report to Seat 1", "must agree").
   - Zero-Token Dormancy: sleeps while councils are running; wakes only on user messages or uncontested handoffs.
   - 10 Control-Plane Tools: `list_models_and_arenas`, `create_council`, `list_councils`, `inspect_council`, `add_seat`, `remove_seat`, `end_council`, `control_council`, `drop_data_file`, `relay_user_dm`.

2. **Multi-Council Manager (`orchestrator/manager.py`):**
   - Manages multiple concurrent councils in one FastAPI process with separate SQLite WAL files, separate Git ledgers, and independent Unix IPC sockets.
   - Clean startup recovery and graceful shutdown.

3. **Race-Free Live Seat Hot-Swapping:**
   - `add_seat`: Protected by `roster_lock`, creates `/private/<seat_id>/`, registers live Unix socket dynamically, onboards with full public history, and wakes immediately.
   - `remove_seat`: Soft-retires to preserve Git history and forks, cancels in-flight tasks, unlinks Unix socket, and installs a zero-cost bounce guard.

4. **Upward Handoff Protocol (`signal_coordinator`):**
   - 12th Tier 1 Core Primitive: `signal_coordinator(signal_type, summary, artifact_paths)`.
   - 1-Tick `CLOSING_WINDOW` State Machine: any seat can object (`OBJECT_TO_CLOSE`) to revert to `RUNNING`.
   - Uncontested closing transitions to `AWAITING_REVIEW` and triggers the Coordinator's read-only Executive Handoff Card.
   - Non-blocking petitions (`REQUEST_ASSISTANCE`).

5. **Observer UI Upgrades (`web_ui/`):**
   - Top-Bar Multi-Council Switcher.
   - Collapsible Coordinator Command Drawer with interactive Launch Cards, mutation badges, petition banners, and 1-click Accept & Archive / Reopen actions.

---

## Directory Structure

```text
sovereign_council/
├── orchestrator/
│   ├── main.py              # FastAPI server, WebSocket hub, static UI & /stage/ proxy
│   ├── coordinator.py       # v2.1: Control-Plane Coordinator, Sovereignty Linter, Handoff Archivist
│   ├── manager.py           # v2.1: Multi-Council Manager & Runtime Registry
│   ├── engine.py            # Async event loop, Tick-0 Blind Opening, wake/mention router, CLOSING_WINDOW
│   ├── context_builder.py   # Strict visibility projection, prefix-cache alignment, manifests
│   ├── providers.py         # Multi-provider async adapters (Anthropic, OpenAI, Gemini, DeepSeek, OpenRouter, Ollama)
│   ├── tools.py             # 12 Tier 1 core kernel primitives (including signal_coordinator)
│   ├── sandbox.py           # Ephemeral bwrap + systemd-run runner & execution semaphore
│   ├── ipc_broker.py        # Host Unix-socket IPC server, dynamic socket lifecycle, risk firewall
│   ├── mcp_gateway.py       # Lazy MCP client (stdio / HTTP) & dynamic stub compiler
│   ├── git_ledger.py        # Silent per-seat auto-commits, diff API, optional worktrees
│   ├── storage.py           # SQLite WAL event store, coordinator messages, v2.1 migrations
│   └── watchdog.py          # Zero-LLM deterministic quiet-room & budget monitor
├── bridge_sdk/
│   └── council_bridge.py    # Read-only Python SDK mounted inside bwrap for Code-Mode IPC calls
├── web_ui/                  # Lightweight Observer God-View SPA (Board, Stage, Members, Graph, Git, Coordinator)
├── arenas/                  # Starter templates (empty, game forge, math research, quant, debate)
└── tests/                   # 85-test verification suite covering Phase 1-4 and v2.1 invariants
```

---

## Quickstart

### 1. Installation

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Run Complete Verification Suite (85 Tests)

```bash
pytest tests/ -v
```

### 3. Launch Observer God-View UI

```bash
uvicorn orchestrator.main:app --host 127.0.0.1 --port 8000 --reload
```

Open `http://127.0.0.1:8000` to interact with the council and Coordinator.
