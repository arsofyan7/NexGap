# NexGap — AI Virtual Office & Opportunity Radar

**NexGap** is a lightweight, single-container **Market Opportunity, Supply Gap, and Growth Research Engine** designed to run 24/7 on low-power ARM boards (e.g., ROCKPro64, Raspberry Pi, Armbian) with **256 MB RAM** and microSD-friendly SQLite storage.

It operates as a 9-agent **Virtual Office** that continuously scans real user complaints, B2B procurement tenders, and applied research papers, deduplicates and scores promising gaps (`0–100`), sends curated digests to Telegram / Web Dashboard, and drafts semi-manual growth content for CEO approval.

> No headless browsers. No local LLMs. 100% free-tier cloud LLM routing + official/public APIs.

---

## Architecture & Pipeline

```mermaid
flowchart LR
    subgraph Ingest["1 · Data Ingest (Rate-Limited)"]
        S["Social Scout (Raka)\nReddit · HN · GitHub · YouTube · PH · SO · Dev.to"]
        T["Tender Hunter (Bima)\nEU TED · LKPP/INAPROC* · SAM.gov*"]
        P["Research Analyst (Nadia)\nOpenAlex · arXiv · Crossref · S2"]
    end

    subgraph Analyze["2–4 · Intelligence Pipeline"]
        C["Product Strategist (Dito)\nCluster + 2-Layer Dedup"]
        G["Supply Checker (Tari)\nGitHub OSS · e-Katalog LKPP"]
        F["Feasibility Lead (Farhan)\n0–100 Score & Brief"]
    end

    subgraph Review["5 · CEO Desk"]
        E["Exec Assistant (Sinta)\nTelegram Bot & Digest"]
        W["Web Dashboard\nSSE · Table/Grid · CSV · Tech-Push Radar"]
    end

    subgraph Growth["6 · Growth Wing (Semi-Manual)"]
        A["Content Director (Alya)\nTrojan Horse & 1→5 Repurpose"]
        B["Distribution Specialist (Bagas)\nSniper Drafts & Threads API*"]
    end

    S --> C
    T --> C
    P --> C
    C --> G --> F --> E
    F --> W
    E --> A --> B
    W --> A
```

*\*Optional sources/integrations activate automatically when their API keys are configured in `.env`; otherwise they fail softly without crashing the pipeline.*

---

## The 9 AI Employees (Virtual Office)

| # | Name | Role | Division | Responsibility |
|---|------|------|----------|----------------|
| 1 | **Raka** | Social Scout | Ingest (PULL) | Collects complaints, wishes, and alternative requests from HN, Reddit, GitHub Issues, YouTube comments, Product Hunt, StackOverflow, and Dev.to |
| 2 | **Bima** | Tender Hunter | Ingest (PULL) | Monitors recurring B2B/government procurement signals (EU TED, plus optional LKPP/INAPROC & SAM.gov) |
| 3 | **Nadia** | Research Analyst | Ingest (PUSH) | Scans OpenAlex, arXiv, Crossref, and Semantic Scholar; computes 90-day **Topic Velocity** |
| 4 | **Dito** | Product Strategist | Analyzer | Clusters raw signals into Problem Cards, detects **CONVERGENCE**, and merges duplicate opportunities (2-layer deduplication) |
| 5 | **Tari** | Supply Chain Checker | Analyzer | Checks GitHub OSS repositories & e-Katalog LKPP to classify `BLUE_OCEAN`, `ARBITRAGE_READY`, `WEAK_SUPPLY`, or `SATURATED` |
| 6 | **Farhan** | Feasibility Lead | Analyzer | Scores clusters (`0–100`: Demand 30%, Supply Gap 30%, Feasibility 25%, Research 15%), writes Opportunity Briefs & Deep-Dive MVP breakdowns |
| 7 | **Sinta** | Executive Assistant | Review | Sends Top 3 daily digest to Telegram and handles CEO inline decisions |
| 8 | **Alya** | Content Director | Growth Wing | Generates weekly **Trojan Horse** data posts and repurposes 1 Opportunity into 5 content formats (Threads, LinkedIn, TikTok, Carousel, Teaser) |
| 9 | **Bagas** | Distribution Specialist | Growth Wing | Drafts **Pain-Point Sniper** replies (cap 3/day, manual copy-paste) and publishes `APPROVED` Threads posts (cap 2/day) |

---

## Key Features

- **2.5D Virtual Office Dashboard (`http://<host>:8088`):**
  - Live **Kantor AI** isometric floor with SSE status streaming (no polling spam).
  - **Pipeline Workflow** tab with animated flow connectors + `Preview Alur` simulator.
  - **Growth Studio** tab for reviewing/editing/approving drafts, copying Sniper replies, tracking daily caps, and monitoring Meta Threads 60-day token expiry.
  - **Audit Log** tab for inspecting every `INGEST`, `LLM_CALL`, `CLUSTER`, `SUPPLIER_CHECK`, `SCORE`, `GROWTH`, `DECISION`, and `EXPORT` event.
- **2-Layer Opportunity Deduplication (Storage-Saving):**
  - Layer 1: Sends up to 40 existing clusters to the LLM so it can reuse `existing_cluster_id`.
  - Layer 2: Deterministic Python check (normalized exact match, `SequenceMatcher` ≥ `0.84`, title token Jaccard ≥ `0.60`, or matching `product_type` + title/keyword overlap) merges new evidence into the existing cluster without creating duplicate rows.
  - Matches against `ARCHIVED` clusters are skipped automatically to respect prior CEO rejections.
  - `save_opportunity()` skips redundant SQLite writes when score, action, and brief are unchanged.
- **Multi-Provider Free-Tier LLM Router:**
  - Automatic fallback chain: `gemini-free` (`gemini-2.5-flash`) → `gemini-gemma-free` (`gemma-4-31b-it`) → `groq-free` (`openai/gpt-oss-120b`) → `openrouter-free` (`nvidia/nemotron-3.5-lightning:free`).
  - Automatic cooldown & fallback on HTTP **`429` (rate limit)** and **`503` (high demand)**.
  - Filters out Gemma 4 / Gemini `"thought": true` reasoning parts before strict JSON parsing.
  - Uses `x-goog-api-key` header (never query string) so secrets never leak in logs.
- **Focus Topics (On-Demand + Routine CEO Radar):**
  - Add custom niches (e.g., `aplikasi pendidikan anak SD`, `alat ukur kualitas air tambak`) from the Web UI or `/riset <topic>` in Telegram.
  - Expands into bilingual (ID + EN) queries and runs immediately in the background plus on every scheduled cycle.
- **CEO Desk — Top Opportunities:**
  - Switchable **`Tabel`** (compact master list) and **`Kartu`** (2-column grid) views.
  - Live debounced search, sort (`score`, `newest`, `evidence`, `gap`, `demand`), minimum score filter (`ALL`, `≥70`, `≥80`), decision filters, and pagination (`10 / 20 / 50` per page).
  - **Slide-over Right Drawer** with 4 sub-score progress bars, rendered Markdown Opportunity Brief, clickable evidence links, supplier matches, and action buttons (`Simpan`, `Bedah MVP`, `Smoke Test`, `Launch`, `Buang`).
  - **CSV Export** with manual row/card checkboxes, page select-all, global `Pilih Semua` (all filtered results), UTF-8 BOM (Excel-friendly), and formula-injection sanitization.
- **Tech-Push Radar (Topic Velocity):**
  - Main dashboard cleanly displays **Top 5** topics by 90-day publication growth ratio.
  - Global **`Read more →`** opens a wide right slide-over dashboard showing ALL topics, global KPIs, paper source distribution, dominant applied-tech readiness tags, search & momentum filters, cross-referenced `PULL` complaints & related Opportunities, and one-click **`+ Jadikan Focus Topic`**.
- **Proactive Rate Limiting & Graceful Shutdown:**
  - Per-platform spacing & cooldowns on HTTP `403`/`429` so your IP stays safe.
  - Clean `SIGINT`/`SIGTERM` shutdown for SSE streams (`Ctrl+C` exits immediately without waiting for browser refresh).

---

## Project Structure

```text
NexGap/
├── .dockerignore
├── .env.example
├── .gitignore
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── README.md
├── scripts/
│   └── backup-nexgap.sh          # Safe SQLite .backup + gzip + rclone upload
├── guidelines/                   # Architecture specs & API key setup guide
│   ├── API_KEYS_SETUP.md
│   ├── BACKUP_AND_OPS.md
│   ├── BLUEPRINT.md
│   ├── DATABASE_SCHEMA.md
│   ├── DATA_SOURCES.md
│   ├── GROWTH_WING_SPEC.md
│   ├── LLM_ROUTER_SPEC.md
│   └── VIRTUAL_OFFICE_SPEC.md
└── src/
    ├── main.py                   # Entry point (APScheduler + FastAPI/Uvicorn + Telegram)
    ├── config.py                 # Env & default keywords/topics loader
    ├── db.py                     # SQLite WAL schema, dedup, queries, audit logs, retention
    ├── llm_router.py             # Gemini -> Gemma 4 -> Groq -> OpenRouter router
    ├── state.py                  # In-memory live worker status for SSE
    ├── ingest/
    │   ├── rate_limiter.py       # Per-platform rate limit & cooldown wrapper
    │   ├── social.py             # Social Scout (Raka)
    │   ├── tenders.py            # Tender Hunter (Bima)
    │   ├── papers.py             # Research Analyst (Nadia) + Topic Velocity
    │   └── topics.py             # Custom Focus Topics search & expansion
    ├── analyzer/
    │   ├── cluster.py            # Product Strategist (Dito) + 2-layer dedup
    │   ├── supplier_check.py     # Supply Chain Checker (Tari)
    │   └── scorer.py             # Feasibility Lead (Farhan)
    ├── growth/
    │   ├── content_director.py   # Content Director (Alya)
    │   └── distribution.py       # Distribution Specialist (Bagas)
    ├── notifier/
    │   └── telegram_bot.py       # Executive Assistant (Sinta)
    └── web/
        ├── app.py                # FastAPI routes, SSE stream, CSV export
        └── static/
            └── index.html        # Single-file dark dashboard UI
```

---

## Configuration (`.env`)

Copy `.env.example` to `.env` and fill in your API keys. See [guidelines/API_KEYS_SETUP.md](guidelines/API_KEYS_SETUP.md) for detailed instructions on obtaining each key.

| Variable | Default | Description |
|----------|---------|-------------|
| `DB_PATH` | `data/nexgap.db` | SQLite database path |
| `WEB_PORT` | `8088` | Web dashboard HTTP port |
| `TZ` | `Asia/Jakarta` | Container/log timezone (set in Dockerfile & Compose) |
| `GEMINI_API_KEY` | *(empty)* | Primary free-tier LLM key (Google AI Studio) |
| `GEMINI_MODEL` | `gemini-2.5-flash` | Primary Gemini model |
| `GEMINI_FALLBACK_MODEL` | `gemma-4-31b-it` | Secondary Gemini API model when primary hits quota/503 |
| `GROQ_API_KEY` | *(empty)* | Fallback LLM #2 |
| `GROQ_MODEL` | `openai/gpt-oss-120b` | Groq model ID |
| `OPENROUTER_API_KEY` | *(empty)* | Fallback LLM #3 |
| `OPENROUTER_MODEL` | `nvidia/nemotron-3.5-lightning:free` | OpenRouter free model ID |
| `GITHUB_TOKEN` | *(empty)* | Raises GitHub Search rate limits (Issues & Supply Checker) |
| `TAVILY_API_KEY` | *(empty)* | Enables web competitor/supplier search via Tavily API (1,000 credits/month free) |
| `YOUTUBE_API_KEY` | *(empty)* | Enables YouTube video/comment pain-point scraping |
| `OPENALEX_EMAIL` | *(empty)* | Enables OpenAlex polite pool (`mailto`) |
| `TELEGRAM_BOT_TOKEN` | *(empty)* | Enables Telegram bot & daily digests |
| `TELEGRAM_CHAT_ID` | *(empty)* | Target chat ID for CEO digests & inline buttons |
| `THREADS_ACCESS_TOKEN` | *(empty)* | Optional Meta Threads API publishing & metrics sync |
| `THREADS_USER_ID` | *(empty)* | Meta Threads numeric user ID |
| `THREADS_TOKEN_ISSUED_AT` | *(empty)* | `YYYY-MM-DD` for H-7 expiry warning (60-day token) |
| `SAM_GOV_API_KEY` | *(empty)* | Optional US federal tenders source |
| `SEMANTIC_SCHOLAR_API_KEY` | *(empty)* | Optional Semantic Scholar higher rate limit |
| `INGEST_SOCIAL_HOURS` | `12` | Social Scout + Focus Topics interval |
| `INGEST_TENDERS_HOURS` | `72` | Tender Hunter interval |
| `INGEST_ARXIV_HOURS` | `72` | arXiv ingest interval |
| `INGEST_OPENALEX_HOURS` | `168` | OpenAlex + S2 + Crossref ingest interval |
| `ANALYZE_HOURS` | `6` | Cluster → Supply Check → Scoring interval |
| `THREADS_PUBLISH_HOURS` | `4` | Publish approved Threads post check interval |
| `DIGEST_HOUR_WIB` | `8` | Daily Telegram Top 3 digest hour (WIB) |
| `RETENTION_DAYS` | `120` | Cleanup age for `IGNORED`/`ARCHIVED` raw signals |

> At least one LLM key (`GEMINI_API_KEY`, `GROQ_API_KEY`, or `OPENROUTER_API_KEY`) is required for clustering, scoring, and content generation.

---

## Deploying to an ARM Board via GitHub + Docker

This is the recommended migration flow (keeps `.env` and `data/` out of Git).

### 1. Push from Your PC to GitHub

Verify that `.env` and `data/` are ignored by `.gitignore`, then commit and push:

```powershell
cd D:\Coding\NexGap
git status
# Make sure .env and data/ do NOT appear in git status!
git add .
git commit -m "Prepare NexGap for Docker ARM deployment"
git push origin main
```

### 2. Clone on Your ARM Board

SSH into your ARM board (Ubuntu/Debian/Armbian with Docker & Docker Compose v2 installed):

```bash
git clone <YOUR_GITHUB_REPO_URL> ~/nexgap
cd ~/nexgap
mkdir -p data
```

### 3. Provide `.env` (and Optional Existing Database)

Copy `.env` securely from your PC (or create it directly with `nano .env` on the board):

```powershell
# Run from your PC PowerShell
scp D:\Coding\NexGap\.env <user>@<ip-board>:~/nexgap/.env

# Optional: migrate your existing SQLite history
scp D:\Coding\NexGap\data\nexgap.db <user>@<ip-board>:~/nexgap/data/nexgap.db
```

Secure permissions on the board:

```bash
chmod 600 ~/nexgap/.env
```

### 4. Configure Dashboard Network Access (Optional)

By default, `docker-compose.yml` binds port `8088` only to `127.0.0.1` (localhost on the board).
If you want to open the dashboard from your phone/laptop via **Tailscale**, edit `ports` in `docker-compose.yml`:

```yaml
ports:
  - "<YOUR_TAILSCALE_IP>:8088:8088"
```

*(Never bind `0.0.0.0:8088:8088` directly to a public IP without authentication or a reverse proxy/tunnel.)*

### 5. Build & Start the Container

```bash
cd ~/nexgap
docker compose up -d --build
```

The Dockerfile automatically installs `tzdata` and configures `TZ=Asia/Jakarta`, sets `mem_limit: 256m`, enables Docker log rotation (`5m × 2`), and restarts automatically on boot (`restart: unless-stopped`).

### 6. Run the First Cycle Immediately (Optional)

Scheduled `interval` jobs wait for their first interval before firing (e.g., 6h for analysis, 12h for social). To pull and analyze real data right away inside the running container:

```bash
docker compose exec nexgap python -m src.main --run-once
```

### 7. Verify Everything Is Healthy

```bash
docker ps
docker stats nexgap --no-stream
docker logs -f --tail 50 nexgap
curl -s http://127.0.0.1:8088/api/office-status
```

### Updating Later

```bash
cd ~/nexgap
git pull
docker compose up -d --build
```

Your SQLite database (`./data/nexgap.db`) and logs (`./data/nexgap.log`) remain untouched across rebuilds.

---

## Running Locally Without Docker (Dev / Testing)

**Windows (PowerShell):**

```powershell
cd D:\Coding\NexGap
python -m venv .venv
.\.venv\Scripts\pip.exe install -r requirements.txt
Copy-Item .env.example .env   # then fill in API keys

# Start full service (Web Dashboard + Scheduler + Telegram Bot)
.\.venv\Scripts\python.exe -m src.main

# Or run one full ingest + analyze + digest cycle and exit
.\.venv\Scripts\python.exe -m src.main --run-once
```

Open `http://127.0.0.1:8088`. Press `Ctrl+C` to stop cleanly.

**Linux / macOS:**

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
python -m src.main
```

---

## Automated Schedule (`Asia/Jakarta` / WIB)

| Job ID | Schedule | Action |
|--------|----------|--------|
| `ingest_social` | Every `12h` | Social Scout + active Focus Topics |
| `ingest_tenders` | Every `72h` | Tender Hunter |
| `ingest_arxiv` | Every `72h` | arXiv preprints |
| `ingest_openalex_s2` | Every `168h` | OpenAlex (+ Topic Velocity), Semantic Scholar, Crossref |
| `analyze_cycle` | Every `6h` | Cluster → Supply Check → Scoring |
| `daily_digest` | Daily `08:00` | Send Top 3 unnotified opportunities to Telegram |
| `weekly_trojan_horse` | Mon `09:00` | Draft 1 Trojan Horse post (`ID`) from real SQLite data |
| `publish_approved_threads` | Every `4h` | Publish 1 `APPROVED` Threads post (max `2/day`) |
| `sync_threads_metrics` | Daily `22:00` | Fetch views/likes/replies/reposts for published Threads |
| `weekly_retention` | Sun `03:00` | Clean old `IGNORED`/`ARCHIVED` signals & `audit_logs` (> 90d) |

---

## API Endpoints & Telegram Commands

### Key HTTP Endpoints

| Method | Endpoint | Purpose |
|--------|----------|---------|
| `GET` | `/` | Single-page Virtual Office Dashboard |
| `GET` | `/api/office-status` | Current snapshot of all 9 AI employees |
| `GET` | `/api/stream` | Live SSE stream of worker states |
| `GET` | `/api/opportunities` | Filtered, searched, sorted, paginated opportunities (`q`, `sort`, `min_score`, `scope`, `type`, `status`, `limit`, `offset`) |
| `GET` | `/api/opportunities/export.csv` | UTF-8 BOM CSV export (`ids` or active filters, formula-safe) |
| `GET` | `/api/opportunities/{id}` | Full opportunity detail with evidence & suppliers |
| `POST` | `/api/opportunities/{id}/decision` | `SHORTLIST`, `DEEP_DIVE`, `SMOKE_TEST`, `LAUNCH`, `ARCHIVE` |
| `GET` | `/api/trends` | Top `N` Topic Velocity rows (default `limit=5`) |
| `GET` | `/api/trends/overview` | Global Tech-Push Radar summary & all topics |
| `GET` | `/api/trends/detail?keyword=...` | Per-topic CEO breakdown, papers, `PULL` overlap, related opps |
| `GET/POST/PATCH/DELETE` | `/api/topics` | Manage custom Focus Topics |
| `GET/POST/PATCH` | `/api/content-assets` | Growth Studio drafts, Trojan Horse, Sniper replies |
| `GET` | `/api/audit-logs` | Filterable audit trail (`worker`, `action`, `status`, `limit`) |

### Telegram Bot Commands

| Command | Description |
|---------|-------------|
| `/start` | Show available commands |
| `/status` | Live status of all 9 AI employees & active LLM provider |
| `/top` | Send Top 3 pending opportunities with inline decision buttons |
| `/riset <topic>` | Add a custom Focus Topic and trigger immediate research |
| `/topik` | List configured Focus Topics |
| `/konten` | View Growth Wing drafts |
| `/trojan` | Generate 1 Trojan Horse draft from real database findings |
| `/publish` | Publish 1 `APPROVED` Threads post (respects daily cap) |
| `/token` | Check Meta Threads 60-day token expiry status |

---

## Logging, Auditability & Backup

- **Application log file:** `data/nexgap.log` (rotating: **2 MB × 2 backups**).
- **Docker container log:** JSON file driver capped at **5 MB × 2 backups**.
- **Database audit trail:** `audit_logs` table (1 concise row per event, auto-pruned after **90 days**).
- **Safe SQLite backup (WAL mode):** never use plain `cp` while running. Use [scripts/backup-nexgap.sh](scripts/backup-nexgap.sh) (uses `sqlite3 .backup`, `gzip`, and `rclone` to Google Drive with 14-day retention).

```bash
# Example weekly cron (Sundays at 04:00 WIB)
0 4 * * 0 DB_PATH=$HOME/nexgap/data/nexgap.db $HOME/nexgap/scripts/backup-nexgap.sh
```

---

## Security Hygiene

- `.env` and `data/` are excluded in both `.gitignore` and `.dockerignore`.
- `httpx` and `httpcore` loggers are locked to `WARNING` so API keys never appear in logs.
- Gemini requests send credentials via `x-goog-api-key` header instead of URL query parameters.
- CSV export escapes spreadsheet formula prefixes (`=`, `+`, `-`, `@`, `\t`, `\r`).
- Web Dashboard has no built-in login screen — keep it bound to `127.0.0.1` or your private **Tailscale** interface.

---

## Resource Footprint

- **Memory limit:** `256 MiB` (`docker-compose.yml`).
- **Storage:** SQLite WAL mode with batched writes, 2-layer opportunity deduplication, weekly signal pruning, and capped log rotation to protect microSD cards.
- **No external DB server required** (single file `data/nexgap.db`).
