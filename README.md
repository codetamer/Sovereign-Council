# Sovereign AI Council

**An autonomous, adversarially self-correcting multi-model AI council engine — where diverse frontier models collaborate, verify each other's claims inside isolated Linux namespaces, and ship tested artifacts without procedural micromanagement.**

> Built for **epistemic plurality + hard systems guarantees**: seats own their private thoughts, workspaces, whispers, and silence — while environment physics, Git provenance, Unix IPC bridges, and an off-board Control-Plane Coordinator keep the room clean, fast, and auditable.

---

## Why Sovereign AI Council?

Most multi-agent frameworks force rigid turn orders, shared prompt soup, or endless polite consensus loops. **Sovereign AI Council** flips the model:

- **Epistemic Sovereignty (Zero Micromanagement):** Every council seat runs independently on a different model family with an epistemic lens — challenged continuously by peers. No seat reports to another, and a deterministic `SovereigntyLinter` blocks procedural step-scripts before launch.
- **Tick-0 Blind Opening:** Seats form independent stances before seeing peer posts, preventing premature groupthink.
- **Off-Board Control-Plane Coordinator:** Lives *outside* the shared board at **0 idle tokens** while councils run. Casts custom 3–5 seat councils on demand, hot-swaps seats/models/thinking depth live, manages `/shared/` files & commits, verifies builds via read-only `bwrap`, and delivers structured **Executive Handoff Cards**.
- **Unanimous Closing Ticket (`CLOSING_WINDOW`):** No single tired or losing seat can kill a session unilaterally — `signal_coordinator("OBJECTIVE_COMPLETE")` opens a closing ticket that reverts to `RUNNING` on any `OBJECT_TO_CLOSE` objection.

---

## Architecture

```mermaid
flowchart TB
    Observer["Human Observer UI (Studio · Deck · Stage · Graph · Firewall)"]
    Coord["Off-Board Control-Plane Coordinator (Zero-Token Dormant · 10 Tools)"]
    Mgr["CouncilManager (Concurrent Sessions · WAL Recovery · py_packages)"]

    Observer <-->|"WS / REST"| Coord
    Observer <-->|"WS / REST"| Mgr
    Coord <-->|"Control Plane + Handoff Card"| Mgr

    subgraph Room["Isolated Council Workspace (workspaces/<sid>/)"]
        Engine["CouncilEngine (Wave Scheduler · 32-Step Bursts · ContextBuilder)"]
        IPC["Unix Socket IPCBroker + ExecutionRiskFirewall"]
        Git["Auto GitLedger (/shared/ per-seat commits)"]
        Bwrap["Bubblewrap Sandbox (--unshare-all · --ro-bind .venv & py_packages)"]

        Engine --> Bwrap
        Bwrap <-->|"/run/council.sock"| IPC
        Engine --> Git
    end

    Mgr --> Room
    IPC -->|"Search · Fetch · Papers · Market · Browser · MCP"| Bridges["Host Capability Bridges"]
```

---

## Core Capabilities (`v2.3`)

### Control-Plane Coordinator & Multi-Council Governance
- **10 Control-Plane Tools:** `list_models_and_arenas`, `create_council`, `list_councils`, `inspect_council`, `add_seat`, `remove_seat`, `end_council`, `control_council`, `drop_data_file`, and `relay_user_dm`.
- **Full Observer Control Parity:** Live `update_seat` (edit brief, model, temperature, thinking depth in place), `update_objective`, `rename_council`, `wake_seats`, `cancel_closing_window`, `step`, `fork` (time-travel SQLite + Git checkout at any `seq_id`), `resolve_firewall`, `delete_shared_file` / `rename_shared_file` / `git_revert`, isolated read-only `run_check`, `install_package`, and `verification_freeze`.
- **Configurable Reasoning Depth:** Dedicated `COORDINATOR_THINKING_LEVEL` (default `high`) + per-session and per-seat `thinking_level` (`auto`, `off`, `low`, `medium`, `high`, `xhigh`).

### Hard Sandbox Isolation & Collaboration Physics
- **Linux Namespace Isolation ([sandbox.py](orchestrator/sandbox.py)):** Executes commands inside `bwrap --unshare-all --die-with-parent --clearenv` (with `systemd-run` memory/task limits and graceful cross-platform fallback), `MPLBACKEND=Agg`, and optional `exclusive_perf=true` barrier locking for uncontended benchmarks.
- **Session-Isolated Packages:** Extra packages installed via Coordinator target `workspaces/<sid>/py_packages` mounted **read-only (`--ro-bind`)** onto `PYTHONPATH`, leaving the host `.venv` and other councils untouched.
- **Optimistic Concurrency & Lock-Safe Ledgers ([tools.py](orchestrator/tools.py)):** `write_file` and `patch_file` verify full 64-char or `>=8`-char hex `base_sha256` prefixes against concurrent overwrites, while `write_file(append=True)` safely serializes multi-seat appends to shared ledgers (`STATUS.md`, `qa_log.md`, reviews).
- **OS-Enforced `verification_freeze`:** Locks `/shared/` writes across both file tools and `bwrap` `--ro-bind` mounts during QA benchmark sweeps (honoring explicit `allowed_paths` / `allowed_seats`).
- **Context Hygiene ([context_builder.py](orchestrator/context_builder.py)):** KV prefix-cache layout, strict visibility projection (`PUBLIC`, `PRIVATE`, `WHISPER`, `USER_DM`), range-safe superseded `read_file` folding, stale-wave `THOUGHT` compaction, and self-authored `<memory_checkpoint>` distillation at the `75%` ceiling.
- **Non-Waking Status Addressing:** Tagging `@observer` or `@coordinator` posts visibly on the board while waking **zero** peers.

### Live Host Capability Bridges & Multi-Domain Pack
- **Zero-Key Web & Knowledge Search ([ipc_broker.py](orchestrator/ipc_broker.py)):** 7 live sources (Google News, Wikipedia, DuckDuckGo IA, Hacker News, GitHub, StackExchange, OpenAlex) + Playwright search fallback.
- **Headless Chromium & Self-Stage Verification:** `/workspace/shared/web/` serves live at `http://127.0.0.1:8090/stage/<session_id>/` inside both the Observer UI and seat browser bridge, returning runtime `console_errors` / `page_errors` plus PNG `git_head` & `sha256` metadata.
- **Academic Papers Bridge:** Live search & PDF caching across arXiv, OpenAlex, Crossref, PubMed, and Semantic Scholar.
- **Live Market Data & Provenance:** Real zero-key quotes/OHLCV/orderbooks via Coinbase Exchange & Yahoo Finance APIs alongside a `$100,000` paper-trading portfolio and explicit `"source"` / `"is_simulated"` provenance tags.
- **Pre-Installed Scientific, Formal & Document Stack:** `numpy`, `scipy`, `sympy`, `pandas`, `matplotlib`, `pypdf`, `python-docx`, `openpyxl`, `z3-solver`, and `Pillow`.
- **Lazy MCP Integration ([mcp_gateway.py](orchestrator/mcp_gateway.py)):** Compiles external MCP servers into importable Python stubs on demand (`discover_tools`).

---

## Starter Arenas ([arenas/](arenas/))

| Arena | Focus | Default Step Cap |
| :--- | :--- | :---: |
| `game_forge` | Autonomous HTML5 Canvas/WebGL games, physics, FX, headless bot QA | `32` |
| `research_math` | Theorem proving, `sympy`/`z3` formal verification, literature cross-checks | `28` |
| `empty` | Blank sovereign canvas tailored on launch | `24` |
| `quant_trading` | Statistical research, backtesting, live/paper market strategy validation | `20` |
| `debate_strategy` | Adversarial red-team / blue-team strategic synthesis | `16` |

---

## Project Layout

```text
Sovereign Council/
├── orchestrator/
│   ├── main.py              # FastAPI server, WebSocket hub, REST API & /stage/<sid>/ proxy
│   ├── coordinator.py       # Off-board Coordinator, SovereigntyLinter, ExecutiveHandoffGenerator
│   ├── manager.py           # Multi-Council runtime registry, hot-add/remove, freeze & pkg install
│   ├── engine.py            # Async wave loop, Tick-0 opening, CLOSING_WINDOW, 32-step bursts
│   ├── context_builder.py   # Prefix-cache prompts, visibility isolation, read folding, distillation
│   ├── providers.py         # Ollama Cloud (key rotation), OpenAI, Anthropic, Gemini, DeepSeek, OpenRouter
│   ├── tools.py             # 12 core kernel primitives + OCC + append mode + freeze enforcement
│   ├── sandbox.py           # Bubblewrap (--unshare-all) runner, exclusive_perf lock, py_packages mount
│   ├── ipc_broker.py        # Host Unix socket IPC, Search/Fetch/Papers/Market/Browser + Firewall
│   ├── mcp_gateway.py       # Dynamic Python MCP stub compiler
│   ├── git_ledger.py        # Per-seat /shared/ auto-commits, diffs, blame, revert & worktrees
│   ├── storage.py           # SQLite WAL event store & schema migrations
│   └── watchdog.py          # Zero-LLM budget & quiet-room monitor
├── bridge_sdk/
│   └── council_bridge.py    # In-sandbox Code-Mode Python IPC SDK
├── web_ui/                  # Observer Studio SPA (Deck, Stage, Files, Graph, Ledger, Firewall, Coordinator)
├── arenas/                  # Starter arena configurations
├── tests/                   # 153-test unit, security, sandbox & end-to-end verification suite
├── requirements.txt
└── .env.example
```

---

## Quickstart

### 1. Create Environment & Install Dependencies
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --only-binary=:all: -r requirements.txt
playwright install chromium
```

> **Optional Linux Sandboxing:** Install `bubblewrap` (`bwrap`) and `systemd` user scopes for full namespace isolation; the runner falls back cleanly if `bwrap` is unavailable.

### 2. Configure Environment
```bash
cp .env.example .env
# Add your provider keys (e.g. OLLAMA_API_KEYS, OPENAI_API_KEY, ANTHROPIC_API_KEY, etc.)
```

### 3. Run the Verification Suite
```bash
.venv/bin/pytest tests/ -v
```

### 4. Launch Sovereign Council Studio
```bash
.venv/bin/uvicorn orchestrator.main:app --host 127.0.0.1 --port 8090
```

Open `http://127.0.0.1:8090` to launch a council from **Studio** or chat directly with the **Coordinator**!

---

## License

[MIT](LICENSE)
