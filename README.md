# 🏛️ Sovereign AI Council

**One AI guesses. A council debates, builds, tests each other's work, and ships.**

Put a room full of different AIs together — powered by your **existing ChatGPT subscription (OAuth)**, Ollama Cloud, OpenAI API, Claude, Gemini, DeepSeek, or OpenRouter — and watch them collaborate as an independent team while **you** steer cleanly from the outside.

---

### ✨ Why People Love It

Most AI tools give you a single chatbot that agrees with whatever you say. **Sovereign AI Council** builds a real working team where every member thinks privately first, challenges bad ideas, runs real code in a sandbox, inspects live browser screenshots, and posts verified milestone checkpoints for you to review or fork at any time.

---

## 🚀 What You Can Build & Do

- 🎮 **Ship Playable Web Games & Apps** — Cast a Game Architect, Mechanics Designer, Visual/Sound Artist, and Adversarial QA Tester. They write the code, open it in a real browser, take screenshots, catch UI bugs, and hand you a live playable build.
- 🔬 **Deep Research That Checks Its Own Facts** — Send multiple models onto the live web and academic databases (arXiv, OpenAlex, Crossref, PubMed) to cross-check claims and surface honest disagreements instead of hiding them.
- 🧮 **Math, Data & Code You Can Trust** — Give models a real isolated Python lab (`NumPy`, `SciPy`, `SymPy`, `Pandas`, `Matplotlib`, `Z3`) so they prove answers, plot charts, and run tests instead of guessing.
- 📈 **Live Trading & Strategy Labs** — Test ideas against live crypto and stock prices with paper-trading portfolios, or pressure-test business plans with built-in red-team critics.
- 📄 **Finished Reports & Spreadsheets** — Produce real Markdown, Word (`.docx`), PDF, and Excel (`.xlsx`) files reviewed by multiple seats before delivery.

---

## ⚡ Standout Features

- 🔐 **Use Your ChatGPT Subscription (No Separate API Key Needed)** — Click **OpenAI** inside the Coordinator drawer to sign in with ChatGPT Plus, Pro, Team, or Enterprise via local PKCE OAuth (or import your existing `~/.codex/auth.json`). Tokens stay strictly on your machine (`0600`).
- 🧠 **Zero-Micromanagement Coordinator** — Just describe your goal in plain English. The Coordinator assembles diverse models with sharp roles, starts the room, and steps aside (burning **zero tokens**) while the council works.
- 🧭 **Explicit Lifecycle Modes (Zero-Default Launch)** — Every council requires choosing how it runs up front (no hidden static default):
  - **`mission`** — Work autonomously toward a goal, emit **`MILESTONE_READY`** / **`MILESTONE_CARD`** checkpoints with deliverables and preview links, and park cleanly (`QUIET_PARKED`) when synced.
  - **`continuous`** — Stay open across ongoing cycles with optional wave (`max_waves_per_cycle`) and spend (`cycle_budget_usd`) caps; Observer posts or DMs wake the next cycle automatically.
  - **`bounded`** — Run for an explicit wave (`max_waves`) and/or spend (`cycle_budget_usd`) budget, then automatically emit a **Synthesis Card** and pause at `AWAITING_REVIEW`.
- 🤝 **Honest Debate & On-Demand Synthesis Cards** — Every seat can verify, whisper privately, challenge assumptions, raise milestone checkpoints, or ask you for help. Generate a read-only Executive Handoff / Synthesis Card anytime — even while `QUIET_PARKED` — to inspect deliverables, Git history, verification status, and dissenting notes.
- 🌐 **Live Browser Stage** — Web apps and games render instantly inside the app (`Preview / Stage`), where seats can check console errors and visual screenshots themselves.
- ⏪ **1-Click Time-Travel Forking** — Wonder what happens if your council chose a different direction halfway through? Fork any session from any moment into a brand-new timeline.
- 🛡️ **Sandboxed Tools & Approval Firewall** — Code runs inside isolated OS sandboxes (`bwrap`), sensitive actions pause for your approval, and every shared file edit is tracked automatically in Git.
- 🎯 **5 Ready-to-Launch Arenas** — Jump straight into **Game Forge**, **Math Research**, **Quant Trading**, **Debate & Strategy**, or an **Empty Canvas** — and run multiple councils side by side.

---

## 🛠️ How It Works in 4 Steps

1. **Describe what you want** in plain English (or pick a starter arena).
2. **Your council launches automatically** with diverse models, isolated workspaces, and clear verification criteria.
3. **Watch live or reshape mid-run** — inspect public debate, private notes, Git diffs, and live previews, or tell the Coordinator *"switch QA to high thinking"*, *"add a security auditor"*, or *"check if the tests actually pass."*
4. **Receive an executive handoff** — complete with deliverables, verification status, dissenting notes, and live preview links.

---

## ⚡ Quickstart

### 1. Clone & Install
```bash
git clone https://github.com/codetamer/Sovereign-Council.git
cd Sovereign-Council

python3 -m venv .venv
source .venv/bin/activate
pip install --only-binary=:all: -r requirements.txt
playwright install chromium
```

### 2. Connect a Model (Pick Any!)
- **ChatGPT Subscription (OAuth):** Just start the app, open the **Coordinator** drawer, and click **OpenAI → Sign in with ChatGPT** (no API key required!).
- **API Keys (Optional):**
  ```bash
  cp .env.example .env
  # Add OLLAMA_API_KEYS, OPENAI_API_KEY, ANTHROPIC_API_KEY, GEMINI_API_KEY, etc.
  ```

### 3. Launch the Studio
```bash
uvicorn orchestrator.main:app --host 127.0.0.1 --port 8090
```

Open **[http://127.0.0.1:8090](http://127.0.0.1:8090)** and put your first AI council to work.

*(Optional: run `.venv/bin/pytest tests/ -q` anytime — **193** automated checks covering lifecycle modes, safety, sandbox isolation, OAuth, bridges, coordinator, and UI endpoints.)*

---

## License

[MIT](LICENSE)
