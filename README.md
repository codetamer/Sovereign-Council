# 🏛️ Sovereign AI Council

**Don't ask one AI and hope it's right. Put a team of different AIs in a room — let them debate, build, test each other's work, and hand you the finished result.**

Sovereign AI Council gives you a visual command center where multiple AI models (Ollama Cloud, OpenAI, Anthropic Claude, Gemini, DeepSeek, or OpenRouter) work together as an independent team — while **you** stay in complete control from the outside.

---

## What Can You Do With It?

Whether you're building a product, researching a hard topic, or experimenting, just describe what you want and launch a tailored council:

- 🎮 **Build Playable Web Games & Apps:** Spin up a Game Architect, Combat/Mechanics Designer, Visual & Sound FX Artist, and Adversarial QA Tester. Watch them write the game, open it in a real browser, take screenshots to fix UI bugs, and hand you a playable build.
- 🔬 **Deep Research & Fact-Checking:** Have multiple models search the live web, read academic papers (arXiv, PubMed, OpenAlex), cross-check each other's sources, and surface disagreements instead of hiding them.
- 🧮 **Math, Data & Code Verification:** Give models real Python tools (`NumPy`, `SciPy`, `SymPy`, `Pandas`, `Matplotlib`, `Z3`) so they don't just guess an answer — they prove it, chart it, and write tests peers must verify.
- 📈 **Trading & Strategy Simulations:** Test trading hypotheses against live crypto/stock prices and a `$100,000` paper-trading portfolio, or debate business and strategy decisions with built-in red-team critics.
- 📄 **Polished Reports & Spreadsheets:** Generate real Markdown, Word (`.docx`), PDF, and Excel (`.xlsx`) deliverables audited by multiple reviewers before handoff.

---

## How It Works (4 Simple Steps)

1. **Tell the Coordinator what you need** in plain English — no complex prompt engineering required.
2. **Your team is assembled & launched automatically:** The Coordinator picks diverse AI models with distinct viewpoints, writes their roles, starts the room, and steps aside so it burns zero extra tokens while they work.
3. **Watch live or jump in anytime:** Read the council's public discussion, inspect any seat's private workspace, drop your own files, pause or step wave-by-wave, adjust how deeply models think, or just chat with the Coordinator to reshape anything mid-run.
4. **Get a clean final handoff:** Work only wraps up when the whole team agrees nothing is broken — handing you an executive summary, clickable deliverables, and a live preview.

---

## Standout Features

- **Real Disagreement, Better Answers:** Every seat starts independently before seeing what peers think, and no single AI can force an early shutdown without the rest of the council agreeing.
- **Live Browser Stage:** Web apps and games built by the council render immediately right inside the app (`Preview / Stage`) — and seats can inspect screenshots and console errors themselves.
- **1-Click Time-Travel Forking:** Curious what would happen if your council took a different path halfway through? Fork any session from any point in history into a new timeline.
- **Built-In Safety & Approval Firewall:** Code runs inside isolated sandboxes, external/risky actions pause for your approval, and every edit to shared files is tracked automatically in Git.
- **Conversation-Driven Control:** Never dig through confusing configs — tell the Coordinator *"switch the QA seat to a deeper thinking mode," "change the goal to focus on mobile,"* or *"check if the tests actually pass right now"* and it handles it live.
- **5 Ready-Made Starter Arenas:** Launch straight into **Game Forge**, **Math Research**, **Quant Trading**, **Debate & Strategy**, or an **Empty Canvas**.

---

## Quickstart

### 1. Install
```bash
git clone https://github.com/codetamer/Sovereign-Council.git
cd Sovereign-Council

python3 -m venv .venv
source .venv/bin/activate
pip install --only-binary=:all: -r requirements.txt
playwright install chromium
```

### 2. Add Your API Keys
```bash
cp .env.example .env
# Open .env and add your key(s) — e.g. OLLAMA_API_KEYS, OPENAI_API_KEY, ANTHROPIC_API_KEY, etc.
```

### 3. Start the Studio
```bash
uvicorn orchestrator.main:app --host 127.0.0.1 --port 8090
```

Open **[http://127.0.0.1:8090](http://127.0.0.1:8090)** in your browser, pick a starter arena or tell the Coordinator what you want to build, and watch your council go to work.

*(Optional: run `.venv/bin/pytest tests/ -v` anytime to verify all 153 built-in checks pass on your setup.)*

---

## License

[MIT](LICENSE)
