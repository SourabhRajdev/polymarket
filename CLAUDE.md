# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

**CRITICAL: Before making any code edits, read `CLAUDE_MEMORY.md` in full.** Every threshold, gate, formula, and schema column in that file was verified from live source. Do not guess, deviate, or relax any value without explicit user instruction.

---

## Running the System

```bash
# Step 1 — Ingest market data (one-shot, run first or on refresh):
python3 fetcher.py

# Step 2 — Start intelligence pipeline (continuous, keep running):
python3 pipeline.py

# Step 3 — Start dashboard (continuous, serves UI at http://localhost:8000):
python3 dashboard.py

# Alternative to pipeline.py for one-shot batch:
python3 fresh_scan.py

# Inspect DB signals:
python3 query_signals.py
python3 query_unique_signals.py
```

All secrets are loaded from `.env` at repo root (`GEMINI_API_KEY`, `GROQ_API_KEY`, `SERPER_API_KEY`, `NEWSAPI_KEY`, `NEWSDATA_KEY`).

---

## Architecture Summary

**Single SQLite database** (`polymarket_research.db`, WAL mode) shared by all processes. Both `fetcher.py` and `pipeline.py` apply schema migrations on every connection — any new column must be added to both migration lists.

### Data Flow

```
fetcher.py → markets table (10K+ active Polymarket contracts, UPSERT every run)
pipeline.py → 4-engine async pipeline → ai_signals → top_signals → WebSocket → UI
dashboard.py → FastAPI + WS server → index.html (React 18 + Babel CDN, pure SVG charts)
```

### The 4 Engines (all in `pipeline.py`)

**Engine 1 — Ingestion** (`asyncio` tasks running concurrently):
- `serper_poller`: PRIMARY source, 20 rotating queries, 1 query/18min, 80 req/day quota
- `rss_poller`: 9 feeds (BBC, NPR, Guardian, CoinTelegraph, CoinDesk, WSJ, CNBC, NYT, NWS), 10s cycle
- `newsapi_poller` / `newsdata_poller`: paid API rotations with strict daily quota management
- `price_shock_detector`: DB poll every 30s, fires event if market moves >5¢ in <5min
- `kalshi_watcher`: 60s cycle, Jaccard fuzzy-match vs Polymarket, fires arb if spread ≥ 8¢
- `weather_poller`: Open-Meteo for 36 cities, 900s cycle

**Engine 1.5 — Impact Enrichment** (`news_impact.py`): publication lag tier, source authority (Wire > Major > Niche > Social), Google Trends + GDELT surge → `master_impact_score` 0-100. Adjusts rank_score via 0.5–1.5× multiplier.

**Engine 2 — Relevance Filter** (no LLM): entity extraction + direction detection + match scoring. Gate: `relevance_score >= 60`. Routes high-authority signals to Groq, high-hybrid/volume to Gemini Pro, rest to Gemini Flash.

**Engine 3 — Deep Research + LLM Scoring** (`run_gemini_scorer`): builds live research dossier (CoinGecko, ESPN, Yahoo Finance, GDELT, Serper) then calls Gemini. Validates response against 10-check gate. Writes to `ai_signals`.

**Engine 4 — Aggregator + SAE** (every 30s): queries last-2h signals, runs `validate_signal()` (13-check gate), ranks top-20, fetches CLOB order books, runs `calculate_slippage_adjusted_edge()`, sorts by SAE (not pre-SAE rank_score), broadcasts top-5 to `top_signals`.

### LLM Stack

```python
GEMINI_FLASH = "gemini-2.5-flash"   # primary, RPM=10
GEMINI_PRO   = "gemini-2.5-pro"     # high-quality override
GROQ_MODELS  = ["llama-3.3-70b-versatile", "llama-3.1-8b-instant"]  # order matters: 70B first
```

Groq rotation triggers: HTTP 429 with retry-after > 90s, 404, 400/json_validate_failed, JSONDecodeError. Never sleep > 90s on a Groq retry — rotate immediately.

### Key Thresholds (never change without explicit instruction)

| Constant | Value | Purpose |
|---|---|---|
| `MIN_RELEVANCE` | 60 | Engine 2 routing gate |
| `SIGNAL_TTL_H` | 2h | Aggregator lookback window |
| `ABSOLUTE_MAX_AGE_HOURS` | 24h | Hard wall on news entering Gemini |
| `PRICE_SHOCK_THRESHOLD` | 0.05 (5¢) | Shock event trigger |
| `KALSHI_ARB_MIN_SPREAD` | 0.08 (8¢) | Kalshi arb emit threshold |
| `CAPITAL_ROT_THRESHOLD` | 60 days | Markets >60d need ≥10¢ edge |
| `GROQ_RETRY_MAX_S` | 90s | Max wait before model rotation |

### 13-Check `validate_signal()` Gate (in order)

`FULLY_PRICED` (≥0.97 or ≤0.03) → `EXPIRED` (hours_to_close ≤ 0) → `GHOST_TRADE` (derived close ≤ now) → `CLOSED` (active=False) → `LOW_CONF` (<52) → `EDGE_TOO_SMALL` (<3¢) → `CAPITAL_ROT` (>60d AND edge <10¢) → `BAD_DIR` → `ILLIQUID` (<$50) → `WIDE_SPREAD` (>5¢) → `NO_RESEARCH` (research_block_fetched=0) → `NO_LIVE_CTX` → `NEWS_TOO_OLD`

### Temporal System

`get_now_utc()` — **only** way to get current time (pytz.utc). `parse_to_utc()` — **only** canonical timestamp parser (handles Unix epoch, RFC 2822, ISO 8601). Never use `datetime.fromisoformat()` directly.

### Frontend

`index.html` — React 18 UMD + Babel standalone. **No Recharts** (removed, CDN fragile). **No Tailwind CDN** (removed, unused). Pure SVG charts with mouse-tracking tooltip. 4-panel grid: Alpha Tape | Microstructure | Calibration | Dossier.

---

## Critical Invariants (summary — full list in `CLAUDE_MEMORY.md §7`)

1. `hours_to_close_updated_at` **must** be refreshed on every fetch — never gate it with `CASE WHEN`.
2. Aggregator SQL **must** SELECT `m.hours_to_close_updated_at` — without it, Ghost Trade check is silently skipped.
3. NULL `hours_to_close_updated_at` = GHOST_TRADE = hard failure, not a pass.
4. Every engine writing to `ai_signals` **must** call `validate_signal()` first — no exceptions.
5. SAE sort keys **must** cast to float: `float(x["price"])` — CLOB returns strings.
6. Final ranking **must** sort by `slippage_adjusted_edge_cents` (post-SAE), not `rank_score`.
7. `_groq_model_idx` mutations **must** be guarded by `async with _groq_idx_lock`.
8. Schema migrations must be mirrored in both `fetcher.py` and `pipeline.py`.
9. SQLite WAL mode (`PRAGMA journal_mode=WAL`) must remain on all connections.
