# Sovereign Multi-Seat AI Council

**Version 2.0 (Unified Core + 3-Tier Universal Tool Architecture)**

Target Runtime: Standard Consumer Laptop (Linux-native primary via `bwrap` + `systemd-run`; cross-platform fallback)  
Memory & Compute: ~70–110 MB idle RAM, 0 MB idle agent RAM, 100% ephemeral execution.

---

## Architecture Overview

1. **Absolute Council Sovereignty:** The council is governed by environment physics, never behavioural scripts. No hardcoded Seat 0 referee.
2. **Zero Functional Compromise:** Full shared board history and private scratchpads (`/private/<seat_id>/`).
3. **Airtight Privacy:** Strict visibility projection ($PUBLIC$, $PRIVATE$, $WHISPER$, $USER\_DM$) at both context and filesystem boundaries.
4. **Live Shared Playground:** `/shared/` is shared live among all seats with automatic per-seat Git tracking and live WebSocket stage reloading.
5. **Code-Mode Anti-Bloat Scaling:** 11-tool core kernel (<2,500 prompt tokens) + pre-baked sandbox runtimes + Host-Brokered dynamic MCP stub compiler.
6. **Execution Risk Firewall:** Host-enforced risk firewall with default simulation/paper mode and 1-Click Observer confirmation for real-world mutations.
7. **Omniscient God-View:** Browser-based Observer control room with Whisper Radar, Live Stage, Mind Inspector, Off-Board DM, Interaction Graph, and Time-Travel Forking.

---

## Directory Structure

```text
sovereign_council/
├── orchestrator/
│   ├── main.py              # FastAPI server, WebSocket hub, static UI & /stage/ proxy
│   ├── engine.py            # Async event loop, Tick-0 Blind Opening, wake/mention router
│   ├── context_builder.py   # Strict visibility projection, prefix-cache alignment, manifests
│   ├── providers.py         # Multi-provider async adapters (Anthropic, OpenAI, Gemini, DeepSeek, OpenRouter, Ollama)
│   ├── tools.py             # Tier 1 core kernel registry (11 primitives with examples)
│   ├── sandbox.py           # Ephemeral bwrap + systemd-run runner & execution semaphore
│   ├── ipc_broker.py        # Host Unix-socket IPC server, key vault, & risk firewall
│   ├── mcp_gateway.py       # Lazy MCP client (stdio / HTTP) & dynamic stub compiler
│   ├── git_ledger.py        # Silent per-seat auto-commits, diff API, optional worktrees
│   ├── storage.py           # SQLite WAL event store, IPC audit log, cost accounting, forking
│   └── watchdog.py          # Zero-LLM deterministic quiet-room & budget monitor
├── bridge_sdk/
│   └── council_bridge.py    # Read-only Python SDK mounted inside bwrap for Code-Mode IPC calls
├── web_ui/                  # Lightweight Observer God-View SPA (Board, Stage, Members, Graph, Git)
├── arenas/                  # Starter templates (empty, game forge, math research, quant, debate)
└── tests/                   # Complete 48-case verification suite across all 4 phases
```

---

## Quickstart

### 1. Installation

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Run Verification Suite

```bash
pytest tests/ -v
```

### 3. Launch Observer God-View UI

```bash
uvicorn orchestrator.main:app --host 127.0.0.1 --port 8000 --reload
```

Then open `http://127.0.0.1:8000` in your browser.
