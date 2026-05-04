# CLAUDE_MEMORY.md — Polymarket Intelligence System
## Permanent Context Anchor for All Future Sessions

> **CLAUDE: Upon starting any new conversation in this repository, you must silently read this entire file before suggesting any code edits. Every mathematical constant, gate threshold, schema column, and bug fix recorded here was verified directly from the live source files — do not guess, do not hallucinate, do not deviate.**

---

## [0] PROJECT DIRECTIVE

**What this system does:** Institutional-grade Mid-Frequency Statistical Arbitrage on Polymarket prediction markets.

The pipeline continuously ingests real-world news events, scores their relevance against open Polymarket markets, deep-researches the signal using live external APIs + LLMs, then surfaces the top-5 slippage-adjusted executable signals to a React dashboard with WebSocket delivery.

**Not a toy. Not a demo.** Every gate, threshold, and schema column exists because we lost money or risked it without them. Treat every hard rule as load-bearing.

**Owner:** Sourabh Raj Dev | Email: rajdevaru7@gmail.com  
**Sprint started:** 2026-04-20 | **Memory written:** 2026-04-28  
**Working directory:** `/Users/sourabhrajdev/Desktop/polymarket/`  
**Database:** `polymarket_research.db` (SQLite WAL mode, ~30MB live, 10,515 active markets)

---

## [1] CORE ARCHITECTURE

### Python Files & Responsibilities

```
pipeline.py     ~248KB  The brain. 4-engine async pipeline. Run continuously.
                        python3 pipeline.py
fetcher.py      ~27KB   One-shot Gamma API market ingester.
                        python3 fetcher.py
                        Fetches all active Polymarket markets via Gamma API,
                        UPSERTs to markets table, writes market_snapshots,
                        prunes snapshots older than 7 days.
dashboard.py    ~54KB   FastAPI server + WebSocket broadcaster + market poller.
                        python3 dashboard.py  →  http://localhost:8000
                        PORT 8000. Polls Gamma API every 30s. Broadcasts market
                        updates + top signals over WS. Serves index.html.
index.html      ~48KB   The React 18 command center UI (CDN + Babel standalone).
                        4-panel grid: Alpha Tape | Microstructure | Calibration | Dossier.
                        Pure SVG charts. NO Recharts. NO Tailwind CDN.
news_impact.py  ~20KB   Engine 1.5: ImpactBundle enrichment module.
                        Publication lag, source authority, Google Trends,
                        GDELT surge, social velocity → master_impact_score 0-100.
weather_arbitrage.py ~8KB  Weather-specific arb detection. Called by pipeline as
                            optional task if importable.
fresh_scan.py   ~20KB   One-shot batch scan runner (not the continuous pipeline).
analyze_dominance.py ~3KB  Analytics helper for market dominance patterns.
```

### Engine Architecture (pipeline.py asyncio tasks)

```
Engine 0 — TEMPORAL SYSTEM (foundation, not a task)
  get_now_utc()       → single UTC source of truth (pytz.utc)
  parse_to_utc()      → canonical parser: Unix epoch → RFC 2822 → ISO 8601
  ABSOLUTE_MAX_AGE_HOURS = 24  → hard wall on news age entering Gemini

Engine 1 — MULTIMODAL INGESTION (concurrent asyncio tasks)
  serper_poller       → PRIMARY (task position 0). 20 rotating queries across Sports →
                         Geopolitics → Crypto → Macro. 1 query/1080s (18min), qdr:h6
                         (last 6h only). source_credibility=82. Two-stage dedup:
                         url_hash (24h) + content_hash (2h). Requires SERPER_API_KEY.
                         event_type='serper'. 80 req/day quota.
  rss_poller          → 9 RSS feeds (BBC, NPR, Guardian, CoinTelegraph, CoinDesk,
                         WSJ, CNBC, NYT, NWS), cycle=10s
  newsapi_poller      → NewsAPI top-headlines rotation, cycle≈15min, 100 req/day
  newsdata_poller     → NewsData.io latest rotation, cycle≈8min, 200 credits/day
  social_feed_poller  → TruthSocial (15s) + Nitter handles (30s)
  weather_poller      → Open-Meteo for 36 global cities, cycle=900s
  price_shock_detector→ Polls DB every 30s; if market moves >5¢ in <5min → shock event
  kalshi_watcher      → Fetches Kalshi markets every 60s, fuzzy-match (Jaccard≥0.25)
                         vs Polymarket; fires arb event if spread ≥ 8¢

Engine 1.5 — IMPACT ENRICHMENT (news_impact.py, called in dispatcher)
  ImpactBundle: pub lag tier (BREAKING<5m, FAST<30m, SLOW<2h, STALE>2h)
  Source tiers: WIRE (Reuters/AP/Bloomberg 95+) > MAJOR > NICHE > SOCIAL
  Trending: Google Trends score + GDELT surge score + social velocity score
  master_impact_score: 0-100 composite (impacts rank_score via 0.5-1.5× multiplier)
  impact_tier: HIGH | MEDIUM | LOW (stored on ai_signals)

Engine 2 — RELEVANCE FILTER (signal_dispatcher, pure logic, no LLM)
  Computes relevance_score 0-100 per (event × market) pair
  Routing gate:
    score < MIN_RELEVANCE(60) → DROP
    authority >= 85           → run_narrative_scorer (Groq fast-path)
    hybrid >= 85 OR vol>$50K  → run_gemini_scorer(model=GEMINI_PRO)
    else                      → run_gemini_scorer(model=GEMINI_FLASH)
  Writes to news_signals table, then dispatches to Engine 3

Engine 3 — DEEP RESEARCH + LLM SCORER (run_gemini_scorer)
  build_research_block(): fetches live context BEFORE prompting LLM
    crypto markets  → CoinGecko price + Fear & Greed index
    weather markets → Open-Meteo NWS forecast + accuracy ceiling by lead time
    sports markets  → ESPN public API scoreboard, match status FINISHED/LIVE/UPCOMING
    all markets     → Serper web search (market-derived queries), GDELT, Yahoo Finance
  temporal_confidence_ceiling: hard cap on AI confidence based on forecast lead time
    <6h → 97%, <12h → 93%, <24h → 87%, else → 78%
  Gemini prompt includes: impact intelligence, source age, recency weight (half-life),
    price drift from open, bid/ask/spread, entity knowledge graph expansion
  LLM output required fields (REQUIRED_GEMINI_FIELDS):
    trade, confidence, edge_estimate_cents, reasoning, counterargument,
    time_sensitivity, signal_quality, position_size_pct

Engine 4 — AGGREGATOR + SAE (aggregator, every 30s)
  1. Query ai_signals WHERE created_at > (now - 2h) AND trade IN (YES,NO)
     AND hours_to_close > 0.25 AND active = 1 (LIMIT 200)
  2. For each row: run validate_signal() — 13-check gate (see [3])
  3. Rank all passing signals by rank_score (composite formula, see [3])
  4. Take pre_ranked = top-20 candidates
  5. Fetch live CLOB order book for each via Polymarket CLOB API
     (GET https://clob.polymarket.com/order-book?token_id=<YES_token>)
  6. Run calculate_slippage_adjusted_edge() on each
  7. Drop any signal where max_safe_size_dollars == 0
  8. Re-sort viable by slippage_adjusted_edge_cents DESC → take top-5
     (CRITICAL: sort AFTER SAE, not before — pre-SAE rank_score order is stale)
  9. Write payload JSON to top_signals table (one row, always replaced)
  10. Dashboard WS picks up top_signals on next broadcast cycle

Support tasks:
  run_accuracy_tracker → hourly Brier scoring on resolved markets
                         Updates dynamic_calibration + dynamic_credibility
  cleanup_task         → purges old social_seen entries, old fallback cache
  embedding_refresh    → updates sentence-transformer vectors (if installed)
```

### LLM Stack & Rotation Logic

```python
# Primary models (pipeline.py)
GEMINI_FLASH = "gemini-2.5-flash"  # primary scorer, RPM=10
GEMINI_PRO   = "gemini-2.5-pro"    # high-quality override

# Groq fallback rotation (call_groq_api)
GROQ_MODELS = [
    "llama-3.1-8b-instant",      # fast, separate daily quota (8B → stripped prompt)
    "llama-3.3-70b-versatile",   # high quality, 14,400 RPD free
]
_groq_model_idx = 0   # module-level, cycles forward on rotation triggers

# Rotation triggers (rotate = _groq_model_idx += 1, models_tried += 1):
#   HTTP 429 with retry-after > 90s  (< 90s → sleep and retry)
#   HTTP 404 (model not found)
#   HTTP 400 with code = "json_validate_failed"
#   json.JSONDecodeError on response

# 8B model detection (triggers stripped prompt):
is_small = any(tag in model.lower() for tag in ("8b", "instant", "scout"))

# Gemini retry: 5 attempts, 429/503 → parse retryDelay from error body
# Gemini response parsing: takes LAST non-thought part (handles 2.5 thinking parts)
```

---

## [2] DATABASE SCHEMA

**Single database file:** `polymarket_research.db` (SQLite WAL mode, concurrent-safe)

Both `pipeline.py` and `fetcher.py` apply migration blocks on every connection via `PRAGMA table_info(markets)` → `ALTER TABLE ADD COLUMN` pattern.

### Core Tables

```sql
-- ── MARKET DATA (written by fetcher.py + dashboard.py) ───────────────────────
markets (
  id                        TEXT PRIMARY KEY,   -- Polymarket market ID (string)
  question                  TEXT NOT NULL,
  slug                      TEXT,
  condition_id              TEXT,
  question_id               TEXT,
  yes_token_id              TEXT,               -- CLOB token for SAE order book fetch
  no_token_id               TEXT,

  yes_price                 REAL,               -- Current market price (0.0-1.0)
  no_price                  REAL,
  last_trade_price          REAL,
  best_bid                  REAL,
  best_ask                  REAL,
  spread                    REAL,               -- ask - bid (decimal, not cents)
  midpoint                  REAL,

  opening_yes_price         REAL,               -- Price at first observation
  opening_no_price          REAL,
  opening_scenario          TEXT,               -- "near_certain"|"90/10"|"70/30"|"50/50"|"other"

  volume                    REAL,
  volume_24hr               REAL,
  liquidity                 REAL,               -- Total liquidity in USDC
  open_interest             REAL,

  start_date                TEXT,
  end_date                  TEXT,
  created_at                TEXT,
  updated_at                TEXT,
  hours_to_close            REAL,               -- Computed: (end_date - now) / 3600
  hours_to_close_updated_at TEXT,               -- CRITICAL: timestamp when hours_to_close was set
                                                -- Ghost Trade Lock: actual_close = updated_at + hours_to_close
  active                    INTEGER,
  closed                    INTEGER,
  enable_order_book         INTEGER,

  category                  TEXT,               -- Politics|Crypto|Sports|Geopolitics|AI & Tech|...
  tags_json                 TEXT,
  event_id                  TEXT,
  event_title               TEXT,
  event_description         TEXT,

  resolution                TEXT,
  resolution_source         TEXT,

  popularity_score          REAL,               -- 0-100 composite
  popularity_reason         TEXT,
  is_new_listing            INTEGER DEFAULT 0,
  fetch_timestamp           TEXT,

  volatile_score            REAL DEFAULT 0,     -- 0-100: how tradeable right now
  needs_live_context        INTEGER DEFAULT 0,  -- 1 = sports/weather must have live score
  final_price               REAL,              -- 0.0 or 1.0 after resolution (for Brier)
  resolved_at               TEXT
);

-- Indexes: category, active, volume DESC, start_date DESC, is_new_listing,
--          hours_to_close, (market_snapshots) market_id

-- ── MARKET SNAPSHOTS (written by fetcher.py, pruned >7 days) ─────────────────
market_snapshots (
  id              INTEGER PRIMARY KEY AUTOINCREMENT,
  market_id       TEXT,                          -- FK → markets.id
  fetch_timestamp TEXT,
  yes_price       REAL,
  no_price        REAL,
  volume          REAL,
  volume_24hr     REAL,
  liquidity       REAL,
  spread          REAL
);

-- ── INGESTION PIPELINE (written by pipeline.py Engine 1) ─────────────────────
raw_events (
  id                 INTEGER PRIMARY KEY AUTOINCREMENT,
  source             TEXT NOT NULL,              -- "BBC"|"Reuters"|"Kalshi"|"price_shock"...
  headline           TEXT NOT NULL,
  body               TEXT,
  url                TEXT,
  url_hash           TEXT UNIQUE,               -- sha256 dedup key
  published_at       TEXT,
  source_credibility INTEGER DEFAULT 70,        -- 0-100, see STATIC_CREDIBILITY dict
  event_type         TEXT NOT NULL,             -- "rss"|"newsapi"|"kalshi_arb"|"price_shock"...
  metadata           TEXT,                      -- JSON: impact bundle, entities, etc.
  ingested_at        TEXT NOT NULL
);

news_signals (
  id               INTEGER PRIMARY KEY AUTOINCREMENT,
  raw_event_id     INTEGER REFERENCES raw_events(id),
  market_id        TEXT REFERENCES markets(id),
  relevance_score  REAL NOT NULL,               -- Engine 2 output, 0-100
  direction        TEXT NOT NULL,               -- "SUPPORTS_YES"|"SUPPORTS_NO"|"NEUTRAL"
  category_match   TEXT,
  entity_matches   TEXT,                        -- JSON array of matched entities
  virality_score   REAL,
  created_at       TEXT NOT NULL
);

-- ── LLM SIGNALS (written by Engine 3 scorer) ─────────────────────────────────
ai_signals (
  id                        INTEGER PRIMARY KEY AUTOINCREMENT,
  news_signal_id            INTEGER REFERENCES news_signals(id),
  market_id                 TEXT NOT NULL,
  news_url                  TEXT,
  trade                     TEXT NOT NULL,      -- "YES"|"NO"|"SKIP"
  confidence                INTEGER NOT NULL,   -- 0-100
  edge_estimate_cents       REAL,               -- Raw LLM edge estimate (¢)
  reasoning                 TEXT,
  counterargument           TEXT,
  time_sensitivity          TEXT,               -- "ACT_NOW"|"WAIT_1H"|"MONITOR"|"SKIP"
  signal_quality            TEXT,               -- "STRONG"|"MODERATE"|"WEAK"
  position_size_pct         REAL,
  model_used                TEXT,               -- e.g. "groq:gemini-2.5-flash"
  research_block_fetched    INTEGER DEFAULT 0, -- 1 = live context was fetched before scoring
  now_utc_at_scoring        TEXT,               -- UTC when Gemini was called (temporal anchor)
  oldest_source_age_hours   REAL,
  newest_source_age_minutes REAL,
  sources_reviewed          INTEGER DEFAULT 0,
  stale_sources_excluded    INTEGER DEFAULT 0,
  temporal_ceiling_applied  REAL,               -- The % cap applied by temporal system
  research_gaps             TEXT,
  temporal_warning          TEXT,
  primary_source_used       TEXT,
  key_data_point            TEXT,
  created_at                TEXT NOT NULL,
  UNIQUE (news_signal_id, market_id)            -- One signal per (event × market) pair
);

-- ── ACCURACY TRACKING (written by run_accuracy_tracker hourly) ───────────────
signal_accuracy (
  id                   INTEGER PRIMARY KEY AUTOINCREMENT,
  signal_id            INTEGER UNIQUE REFERENCES ai_signals(id),
  market_id            TEXT NOT NULL,
  category             TEXT,
  was_correct          INTEGER NOT NULL,         -- 1 or 0
  brier_score          REAL NOT NULL,            -- (p_yes - final_yes)^2, lower=better
  model_used           TEXT,
  source_name          TEXT,
  lag_tier             TEXT,
  impact_tier          TEXT,
  confidence_at_signal INTEGER,
  actual_resolution    REAL,                     -- 0.0 (NO resolved) or 1.0 (YES resolved)
  recorded_at          TEXT NOT NULL
);

dynamic_calibration (                           -- Rolling Brier per model × category
  model_used    TEXT NOT NULL,
  category      TEXT NOT NULL,
  avg_brier     REAL NOT NULL,                  -- 0.0=perfect 0.25=coin flip 0.50=terrible
  sample_size   INTEGER NOT NULL,
  half_life_adj REAL,                           -- Calibration multiplier for confidence scaling
  updated_at    TEXT NOT NULL,
  PRIMARY KEY (model_used, category)
);

dynamic_credibility (                           -- Rolling source credibility per source × category
  source_name TEXT NOT NULL,
  category    TEXT NOT NULL,
  score       REAL NOT NULL,                    -- 30-99, exponential moving average
  updated_at  TEXT NOT NULL,
  PRIMARY KEY (source_name, category)
);

-- ── BROADCAST TABLE (top-5, written by aggregator every 30s) ─────────────────
top_signals (
  fetched_at TEXT NOT NULL,
  payload    TEXT NOT NULL                      -- JSON: {signals: [...], health: {...}}
);                                              -- Always exactly 1 row (DELETE + INSERT)

-- ── SUPPORT TABLES ────────────────────────────────────────────────────────────
health_alerts (id, alert_type, api_name, detail, created_at)
  -- Fires if: 5+ failures in 10min, OR 3 consecutive empty aggregator cycles

fallback_cache (cache_key PK, payload, fetched_at, ttl_seconds)
  -- Per-API TTLs: espn=120s, coingecko=1800s, openmeteo=5400s,
  --              gdelt=14400s, yahoo=7200s, newsapi=3600s, newsdata=3600s

fetch_log (id, fetch_timestamp, endpoint, markets_fetched, new_markets, errors)
```

---

## [3] HARD RULES & GATES

**These are mathematical constraints. Never relax them without explicit user instruction.**

### Signal Validation Gate — 13 Checks (`validate_signal()` in pipeline.py)

```python
# Checked in this exact order. First failure returns immediately.

Check 0  FULLY_PRICED:    yes_price >= 0.97 OR yes_price <= 0.03
          → No exploitable edge exists on near-certain outcomes.

Check 1  EXPIRED:         hours_to_close <= 0
          → Market already closed, trade impossible.

Check 1b GHOST_TRADE:     actual_close_utc = parse_to_utc(hours_to_close_updated_at)
                                           + timedelta(hours=hours_to_close)
          if actual_close_utc <= get_now_utc(): → GHOST_TRADE
          → DB value of hours_to_close may be stale. Re-derive closure time from
            the timestamp when it was recorded. If that derived time has passed,
            the market is closed even if hours_to_close > 0 in the row.
          CRITICAL: hours_to_close_updated_at MUST be refreshed on EVERY fetch.
                    It is a time-derived field — always stale if not updated.

Check 2  CLOSED:           market.active == False

Check 3  LOW_CONF:         signal.confidence < 52
          → Random noise below 52% confidence. At 50% you're flipping a coin.

Check 4  EDGE_TOO_SMALL:   edge_estimate_cents < 3.0
          → Polymarket charges 2% fee. At 50¢ market, fee ≈ 1¢. Net EV negative
            below 3¢ raw edge.

Check 4b CAPITAL_ROT:      hours_to_close > (60 * 24) AND edge_estimate_cents < 10.0
          → A 4¢ edge on a 60-day market = 24% annualised. Unacceptable given
            short-duration alternatives. Minimum 10¢ for markets closing >60 days.

Check 5  BAD_DIR:          trade not in ("YES", "NO")

Check 6  ILLIQUID:         liquidity < 50  (USD)
          → Cannot execute at any reasonable size.

Check 7  WIDE_SPREAD:      spread > 0.05  (decimal = 5¢)
          → Crossing a 5¢ spread costs 2.5¢ in slippage. Destroys sub-5¢ edges.

Check 8  NO_RESEARCH:      research_block_fetched == 0
          → Gemini must have had live context before scoring. Raw LLM opinion
            without current data is hallucination risk.

Check 9  NO_LIVE_CTX:      needs_live_context == 1 AND live_context_fetched == 0
          → Sports/weather markets require live ESPN scores or NWS forecast.

Check 10 NEWS_TOO_OLD:     newest_source_age_minutes > MAX_NEWS_AGE_MINUTES[category]
          Category max ages: Politics=1440m, Sports=720m, Geopolitics=480m,
                             Finance=240m, Crypto=120m, AI & Tech=360m, Other=180m
```

### Rank Score Formula (`rank_score()` in pipeline.py)

```python
def rank_score(confidence, edge, volatile_score, h_close, master_impact_score=50):
    if h_close <= 0:  return 0.0   # expired — never surface

    # CAPITAL ROT GUARD also in ranking:
    if h_close > 60 * 24 and edge < 10.0:  return 0.0

    # Urgency step function:
    urgency = {h<1: 3.0, h<6: 2.0, h<24: 1.2, h<72: 0.8, else: 0.5}

    # Capital velocity: continuous penalty for long lock-up. 24h=1.0 baseline.
    velocity = min(2.5, max(0.05, (24.0 / h_close) ** 0.5))

    activation_w = max(0.1, volatile_score / 100)     # market activation state
    impact_mult  = 0.5 + (master_impact_score / 100)  # 0.5-1.5× range

    return confidence * max(edge, 0) * activation_w * urgency * velocity * 10 * impact_mult
```

### Slippage-Adjusted Edge (`calculate_slippage_adjusted_edge()`)

```python
# Target: $500 position, fee=2%, min_viable_edge=2¢
# Sweeps CLOB order book levels (YES buy → asks ascending, NO buy → bids descending)
# Conservative fallback (no order book): 0.3¢ slippage per $100 traded + fee

adj_edge = base_edge - slippage_cents - fee_cents
max_safe_size = max dollars where running_adj_edge >= min_viable_edge_cents (2¢)

# Signals where max_safe_size_dollars == 0 are dropped before broadcast.
# Only top-20 pre-ranked candidates get CLOB order book calls (≤20 CLOB API calls/30s).
```

### Temporal Confidence Ceiling (forecasting uncertainty cap)

```python
# Applied by Engine 3 before sending to Gemini prompt
# Gemini MUST NOT exceed this confidence regardless of its analysis
if h_close < 6:    ceiling = 97.0
elif h_close < 12: ceiling = 93.0
elif h_close < 24: ceiling = 87.0
else:              ceiling = 78.0
```

### Other Hard Limits

```python
MIN_RELEVANCE          = 60      # Engine 2 minimum to route to Engine 3
SIGNAL_TTL_H           = 2       # Aggregator looks back 2 hours only
ABSOLUTE_MAX_AGE_HOURS = 24      # No news older than 24h enters Gemini prompt
GROQ_RETRY_MAX_S       = 90      # If retry-after > 90s → rotate model, don't wait
KALSHI_ARB_MIN_SPREAD  = 0.08    # Minimum 8¢ Kalshi-Polymarket spread to emit signal
PRICE_SHOCK_THRESHOLD  = 0.05    # 5¢ move in 5 minutes triggers shock event
GHOST_TRADE_LOCK               # Use hours_to_close_updated_at to verify closure time
CAPITAL_ROT_THRESHOLD  = 60*24  # 60 days in hours — above this, need 10¢+ edge
```

---

## [4] RECENT VICTORIES — BUGS FIXED IN THIS SPRINT

**Do not reintroduce these bugs. Each one cost real debugging time.**

### Bug 1 — GHOST TRADE (Critical, 2026-04-27)
**Problem:** The aggregator SQL query did not include `m.hours_to_close_updated_at` in its SELECT. The `mkt_check` dict passed to `validate_signal()` had `hours_to_close_updated_at = None`. The Ghost Trade Lock silently skipped (couldn't compute `actual_close_utc`), passing expired markets to broadcast.

**Fix:** Added `m.hours_to_close_updated_at` to aggregator SQL SELECT. Added `"hours_to_close_updated_at": d.get("hours_to_close_updated_at")` to `mkt_check` dict.

**Invariant:** `actual_close_utc = parse_to_utc(hours_to_close_updated_at) + timedelta(hours=hours_to_close)` must approximate the original `end_date`. This only holds if `hours_to_close_updated_at` is refreshed on EVERY fetch — not CASE-gated.

### Bug 2 — Fetcher Never Wrote hours_to_close_updated_at (Critical, 2026-04-27)
**Problem:** `fetcher.py` computed `hours_until(end_date)` but never wrote `hours_to_close_updated_at` to the DB. The Ghost Trade Lock had no timestamp to anchor against.

**Fix:** Added `"hours_to_close_updated_at": ts` (where `ts = datetime.now(timezone.utc).isoformat()`) to `parse_market()` return dict. Added `hours_to_close_updated_at` to UPSERT INSERT columns, VALUES, and `ON CONFLICT SET`.

### Bug 3 — Groq Retry-After 8612 Seconds Hung the Scanner
**Problem:** Groq returned `retry-after: 8612` (2.4 hours) on quota exhaustion. The code parsed it and slept for 8612 seconds, freezing the entire scan indefinitely.

**Fix:** `if retry_s > 90: rotate model and break` — never sleep more than 90 seconds on a single retry. Quota-exhausted models get rotated out of the pool immediately.

### Bug 4 — llama-4-scout 404 on Every Call
**Problem:** `GROQ_MODELS` included `"meta-llama/llama-4-scout-17b-16e-instruct"` which returned HTTP 404 (not available on the free tier endpoint).

**Fix:** Removed from GROQ_MODELS entirely. Now exactly 2 models:
```python
GROQ_MODELS = ["llama-3.1-8b-instant", "llama-3.3-70b-versatile"]
```

### Bug 5 — _build_lite_prompt_for_8b Returned Empty Schema
**Problem:** If the parser failed to find the `OUTPUT — STRICT JSON` block in the full prompt, `output_block` was empty. The function returned a prompt with no JSON schema, causing guaranteed JSON parse failures from 8B models.

**Fix:** Added early return: `if not output_block: return full_prompt` — send full prompt rather than a schema-less stripped prompt.

### Bug 6 — Schema Divergence: fetcher.py vs pipeline.py
**Problem:** `pipeline.py`'s `open_pipeline_db()` applied `_mkt_cols` migration (adding `hours_to_close_updated_at`, `volatile_score`, `needs_live_context`, `final_price`, `resolved_at`). `fetcher.py`'s `get_db()` did NOT apply these migrations. If fetcher.py ran before pipeline.py had touched the DB, the new columns didn't exist.

**Fix:** Mirrored the identical `_mkt_migrate` list and migration loop in `fetcher.py`'s `get_db()`. Both scripts now enforce the same schema state on every connection.

### Bug 7 — Recharts CDN Black Screen (Dashboard)
**Problem:** Recharts UMD build requires `prop-types` as a global (`window.PropTypes`). Babel standalone script ran before/after the CDN load order resolved. `Animate.js:330: Cannot read properties of undefined (reading 'oneOfType')` → `window.Recharts` never set → `ReferenceError: Recharts is not defined` → black screen.

**Fix:** Removed Recharts entirely. Replaced with:
- `PriceChart`: pure SVG `<polyline>` + `<polygon>` with gradient fill, mouse-tracking tooltip
- `BrierBarChart`: HTML flexbox bars, height proportional to Brier/0.5

### Bug 8 — Tailwind CDN Injected Warning + Bloat
**Problem:** Tailwind CDN in `<head>` injected a production-use warning and loaded a 300KB+ stylesheet for zero utility classes (all layout used inline `style={{}}` props).

**Fix:** Removed Tailwind CDN entirely. All styling uses the `<style>` block (custom CSS classes) + inline JSX props. React 18 UMD + Babel standalone are the only CDN dependencies.

### Bug 9 — Reuters RSS Feed Broken
**Problem:** The Reuters RSS URL (`http://feeds.reuters.com/reuters/topNews`) was returning HTTP errors reliably.

**Fix:** Removed from `RSS_FEEDS` list. Remaining 9 feeds are all verified working.

### Bug 10 — GHOST SIGNALS via Weather Arb (INCIDENT #425, Critical, 2026-04-28)
**Problem:** `weather_arbitrage.py` generated 5 signals for April 25 weather markets while the date was April 28. Markets were dead for 67–72 hours. Three independent failures compounded:

1. **`weather_arbitrage.py` never fetched `hours_to_close_updated_at`** — the column wasn't in its SELECT, so no UTC anchor existed in the market dict.
2. **`weather_arb_poller()` wrote directly to `ai_signals` bypassing `validate_signal()` entirely** — no GHOST_TRADE check, no gate, straight INSERT.
3. **`validate_signal()` GHOST_TRADE gate was gated on `if updated_at_str:`** — NULL silently evaluated to False, skipping the entire check. A NULL timestamp was treated as "trust the float."

**The math:** `hours_to_close = 2.37` in the DB. `hours_to_close_updated_at = NULL`. The ghost market's actual close was `2026-04-25T~10:00 UTC`. Signal was generated at `2026-04-28T07:08 UTC`. Dead for 69 hours. The system computed `assumed_close = now + 2.37h = 2026-04-28T09:30 UTC` — a 69-hour hallucination.

**Three-layer fix applied:**

Fix A — `weather_arbitrage.py:60`: Added `hours_to_close_updated_at` to SELECT. Before any insert, compute `actual_close_utc = fromisoformat(updated_at) + timedelta(hours=h_close)`. If `updated_at` is NULL or `actual_close_utc <= now_utc` → `continue` with `GHOST_TRADE_BLOCK` log.

Fix B — `pipeline.py:validate_signal()` line ~1899: Changed `if updated_at_str:` → `if not updated_at_str: return False, "GHOST_TRADE_NO_TIMESTAMP"`. NULL timestamp is now a hard failure, not a pass.

Fix C — `pipeline.py` aggregator broadcast SQL: Added SQL-level UTC deadline gate:
```sql
AND m.hours_to_close_updated_at IS NOT NULL
AND datetime(m.hours_to_close_updated_at,
      '+' || CAST(ROUND(m.hours_to_close * 3600) AS INTEGER) || ' seconds'
    ) > datetime('now')
```

**Also fixed in this session:**
- `run_narrative_scorer()` was using Gemini only → added Groq primary, Gemini fallback (same pattern as `run_gemini_scorer`).
- `GROQ_MODELS` reordered: `llama-3.3-70b-versatile` first, `llama-3.1-8b-instant` as fallback. The 8B model produced LOW_CONF on every signal; 70B scores correctly within 2 seconds.

### Bug 11 — SAE Sort Key TypeError (Session 2, 2026-04-28)
**Problem:** `calculate_slippage_adjusted_edge()` sorted CLOB order book levels without `float()` cast. Polymarket CLOB returns prices as strings. `sorted(..., key=lambda x: -x["price"])` → `TypeError: bad operand type for unary -: 'str'` on NO signals. Every NO signal crashed silently.

**Fix:** Both sort lambdas now use `float()`: asks ascending `float(x["price"])`, bids descending `-float(x["price"])`.

### Bug 12 — SAE Re-ranking (Session 2, 2026-04-28)
**Problem:** After SAE scoring, `viable[:5]` sliced on pre-SAE `rank_score()` order. SAE layer computed slippage-adjusted edge but never changed which signals were promoted. The whole SAE layer was decorative.

**Fix:** `viable.sort(key=lambda x: -x.get("slippage_adjusted_edge_cents", 0))` added immediately before `top5 = viable[:5]`.

### Bug 13 — _groq_model_idx Race Condition (Session 2, 2026-04-28)
**Problem:** `_groq_model_idx` incremented from two concurrent async tasks with no lock. Simultaneous 429s caused index to jump by 2, skipping a working model.

**Fix:** `_groq_idx_lock = asyncio.Lock()` added in `main()`. All 4 `_groq_model_idx += 1` sites guarded with `async with _groq_idx_lock`.

### Bug 14 — Corroboration Matched Stopwords (Session 2, 2026-04-28)
**Problem:** `re.findall(r'\b\w{4,}\b', ...)` matched common 4-char English words ("says", "week", "last", "more", "also") as signal keywords. False-positive corroboration between unrelated articles.

**Fix:** `_sig_words()` inner helper with 35-word stopword frozenset subtracts common words before intersection. Also: `event_type IN ('rss','newsapi','newsdata','serper')` — Serper now counts toward corroboration.

---

## [5] CURRENT SPRINT / NEXT STEPS

### What is currently running and working (as of 2026-04-28)
- `dashboard.py` running at http://localhost:8000 (PORT 8000)
- 10,515 active markets in DB (fetcher + dashboard poller)
- 363 ai_signals stored (live run 2026-04-27)
- 5 live top_signals in broadcast table
- White-theme React dashboard fully functional (4-panel grid, pure SVG charts)
- All 8 sprint bugs fixed and verified

### Immediate Next: Web3 Execution Layer
The dashboard shows signals but cannot execute trades. The next engineering milestone is:

**On-Chain Execution Module** (`executor.py` — not yet built):
- Polymarket CLOB API authenticated endpoints (POST /order)
- Wallet integration: private key management, MATIC gas estimation
- Position sizing from `max_safe_size_dollars` (already computed by SAE)
- Order status polling + fill confirmation
- Risk limits: max per-market exposure, max total portfolio exposure

**Calibration feedback loop** (partial — accuracy tracker built, data pending):
- `signal_accuracy` table populates when markets resolve (`final_price` set)
- `dynamic_calibration` Brier scores will tune model confidence multipliers
- Currently 0 graded signals (no markets have resolved yet in this DB)

### Dashboard Enhancement Ideas (lower priority)
- Auto-refresh token ID cache (currently process-lifetime only)
- Add P5 panel: Kalshi Arb Monitor (cross-exchange spread tracking)
- Historical signal replay for backtesting

### Environment & Keys
```
.env (repo root, auto-loaded by pipeline.py on startup):
GEMINI_API_KEY    = [set, 2.5 flash + pro]
GROQ_API_KEY      = [set, llama-3.1-8b + llama-3.3-70b]
SERPER_API_KEY    = [set, web search for research block]
NEWSAPI_KEY       = [set, 100 req/day]
NEWSDATA_KEY      = [set, 200 credits/day]
CURRENTS_API_KEY  = [set, but not currently used in active pipeline]
```

### How to Run the Full Stack
```bash
# Terminal 1 — Ingest fresh market data:
python3 fetcher.py

# Terminal 2 — Run the intelligence pipeline (continuous):
python3 pipeline.py

# Terminal 3 — Run the dashboard:
python3 dashboard.py
# → http://localhost:8000

# One-shot batch scan (alternative to continuous pipeline):
python3 fresh_scan.py
```

---

## [6] CATEGORY TAXONOMY

```python
# The exact 10 categories used by pipeline.py and dashboard.py:
["Politics", "Crypto", "Sports", "Geopolitics", "AI & Tech",
 "Entertainment", "Finance", "Weather", "Science", "Macro"]

# Per-category LLM slot budget (scan_mode, how many markets get scored):
PER_CATEGORY_BUDGET = {
    "Crypto":      8,   # highest liquidity, fastest resolution
    "Finance":     7,   # Fed/earnings: time-sensitive and liquid
    "Sports":      6,   # binary outcomes, fast resolution
    "Geopolitics": 4,
    "Politics":    4,   # long-dated — was 12, contradicted capital velocity math
    "AI & Tech":   2,
    "Weather":     1,
}
# NOTE: Politics was 12 before Session 2 rebalance (2026-04-28). Over-allocated to slowest category.
TOTAL_LLM_BUDGET = 32

# Source credibility baseline (STATIC_CREDIBILITY):
# Reuters=95, AP=94, Bloomberg=92, AFP=90, BBC=88, NYT=87, WSJ=88
# CNBC=78, CNN=76, NPR=82, Guardian=85, CoinDesk=72, CoinTelegraph=70
# NWS=98, NWS/OpenMeteo=98, CLOB=85, Kalshi=88
```

---

## [7] CRITICAL INVARIANTS — NEVER BREAK THESE

1. **`hours_to_close_updated_at` must be refreshed on every single fetch.** It is a time-derived field. `actual_close_utc = updated_at + hours_to_close`. If you gate this update with `CASE WHEN`, the Ghost Trade Lock fails silently.

2. **The aggregator query MUST include `m.hours_to_close_updated_at` in its SELECT.** Without it, `mkt_check` sends `None` to `validate_signal()` and Ghost Trade check is skipped.

3. **Never let a Groq retry-after > 90s block.** Rotate the model. The scan hangs otherwise.

4. **Research block is mandatory before LLM scoring.** `research_block_fetched = 0` → signal is blocked by Check 8. Do not skip the research block for speed.

5. **SAE max_safe_size_dollars = 0 means the signal is not executable.** Drop it. A positive adj_edge with zero max_size means the order book has no depth at that edge level.

6. **SQLite WAL mode.** Both `fetcher.py` and `pipeline.py` run `PRAGMA journal_mode=WAL` on every connection. Do not remove this — concurrent writes from fetcher + pipeline + dashboard would corrupt the DB without it.

7. **Schema migrations must run on BOTH `fetcher.py` AND `pipeline.py`.** They share one DB file. Whichever runs first creates the schema; whichever runs second must apply the same migrations or column reads fail silently.

8. **`parse_to_utc()` is the ONLY canonical timestamp parser.** Do not use `datetime.fromisoformat()` directly anywhere — it doesn't handle Unix epochs or RFC 2822. Every timestamp in the system flows through `parse_to_utc()`.

9. **`get_now_utc()` is the ONLY canonical "now".** Always `pytz.utc`. Never `timezone.utc` in pipeline logic (use `pytz.utc` for consistency). Never `datetime.now()` without timezone.

10. **Recharts is gone. Do not add it back.** Pure SVG + HTML charts only. The prop-types CDN dependency chain is inherently fragile in Babel-standalone context.

11. **NULL `hours_to_close_updated_at` is a GHOST_TRADE, not a pass.** Any code path that reads `hours_to_close` from the DB and uses it to make a trade decision MUST first verify `hours_to_close_updated_at` is non-null and that `parse_to_utc(updated_at) + timedelta(hours=hours_to_close) > now_utc`. This applies to: `validate_signal()`, `weather_arbitrage.py`, aggregator SQL, and any future engine. Floating-point `hours_to_close` has no meaning without its timestamp anchor. Incident #425 proved this with 5 signals for April 25 markets generated on April 28.

12. **Every engine that writes to `ai_signals` MUST call `validate_signal()` before INSERT.** The `alg-wx-arb` engine bypassed this and injected 5 ghost trades. There are no exceptions: LLM scorers, algorithmic scorers, weather arb, price shock — all must pass through `validate_signal()`. Writing directly to the table is a capital-risk event.

13. **SAE sort keys MUST use `float(x["price"])`** — Polymarket CLOB API returns prices as strings ("0.45"). Sorting without `float()` cast → `TypeError` on NO signals (negative string), silent wrong order on YES signals. Both asks and bids sort lambdas must cast: `key=lambda x: float(x["price"])` and `key=lambda x: -float(x["price"])`.

14. **Final signal ranking MUST sort by `slippage_adjusted_edge_cents` (post-SAE), not `rank_score` (pre-SAE base edge).** `viable.sort(key=lambda x: -x.get("slippage_adjusted_edge_cents", 0))` must run immediately before `top5 = viable[:5]`. A signal with 8¢ base / 2¢ adj edge must not beat 5¢ base / 4.8¢ adj edge. SAE is the only executable edge — rank by it.

15. **`_groq_model_idx` mutations MUST be guarded by `_groq_idx_lock`.** Two concurrent async tasks (`run_gemini_scorer` + `run_narrative_scorer`) both increment on 429. Without the lock, simultaneous 429s cause index to jump by 2, skipping a working model. All 4 `_groq_model_idx += 1` sites must use `async with _groq_idx_lock`. Read sites (logging) can stay unguarded — reads are atomic in asyncio single-thread.
