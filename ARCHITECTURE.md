# Polymarket Live: System Architecture & Data Flow

Polymarket Live is a high-frequency, real-time intelligence platform designed to identify, research, and score trading opportunities on prediction markets. It combines multi-source data ingestion, heuristic relevance filtering, deep quantitative research, and LLM-driven trading signals.

Below is the comprehensive architectural overview and data flow map of the system.

---

## 1. High-Level System Architecture

The architecture consists of three primary layers operating around a central SQLite database running in Write-Ahead Logging (WAL) mode for high concurrency.

```mermaid
graph TD;
    subgraph Data Sources
        Polymarket[Polymarket Gamma/CLOB APIs]
        News[NewsAPI, NewsData, 10+ RSS Feeds]
        ExternalData[CoinGecko, ESPN, GDELT, Yahoo Finance, Open-Meteo]
    end

    subgraph Synchronization Layer
        Fetcher[fetcher.py / dashboard.py]
    end

    subgraph Intelligence Pipeline (pipeline.py)
        Engine1[Engine 1: Multimodal Ingestion]
        Engine1_5[Engine 1.5: Impact & Enrichment]
        Engine2[Engine 2: Relevance Filter]
        Engine3[Engine 3: Deep Research & Gemini Scoring]
        Engine4[Engine 4: Aggregation & Ranking]
    end

    subgraph Storage
        DB[(polymarket_research.db)]
    end

    subgraph Delivery & UI (dashboard.py)
        FastAPI[FastAPI Backend]
        WS[WebSocket Broadcaster]
        Frontend[index.html: Alpine.js + Tailwind + Charts]
    end

    Polymarket --> Fetcher
    Fetcher <--> DB
    
    News --> Engine1
    Polymarket --> Engine1
    ExternalData --> Engine3
    
    Engine1 --> Engine1_5
    Engine1_5 --> Engine2
    Engine2 --> Engine3
    Engine3 --> Engine4
    Engine4 --> DB
    
    DB <--> FastAPI
    DB --> WS
    WS --> Frontend
    FastAPI --> Frontend
```

---

## 2. In-Depth Flow Map: The Intelligence Pipeline

The "brain" of the platform is the asynchronous signal pipeline (`pipeline.py`), which processes real-world events into structured trade recommendations in a 4-engine sequence.

### **Engine 1: Multimodal Ingestion**
Operates continuously via isolated `asyncio` tasks to pull raw data into a processing queue.
*   **RSS Poller:** Scrapes BBC, Reuters, NYT, CoinTelegraph, etc., every 10 seconds.
*   **NewsAPI & NewsData Pollers:** Hits paid APIs on strict rotations (e.g., 8 endpoints every 15 min) to stay within free-tier limits.
*   **Weather Poller:** Tracks Open-Meteo forecasts for 36 global cities, targeting weather markets closing within 12 hours.
*   **Price Shock Detector:** Polls the database every 30s. Compares current prices to a rolling 5-min history. If a market moves >5¢ in <5 minutes, it triggers an internal "shock" event.
*   **Kalshi Watcher:** Fetches Kalshi markets every 60s, fuzzy-matches against Polymarket, and emits an "Arb Signal" if the spread exceeds 8¢.

### **Engine 1.5: News Impact Enrichment (`news_impact.py`)**
Before an event is matched to a market, it is enriched with an `ImpactBundle`.
*   **Publication Lag:** Calculates time between the event occurrence and publication (Breaking < 5m, Fast < 30m).
*   **Source Impact:** Scores the source based on platform tier (Wire vs. Blog) and social authority/reach.
*   **Trending Score:** Asynchronously queries Google Trends, GDELT surge data, and Social Velocity to determine if the topic is "VIRAL" or "NORMAL".
*   *Output:* A `master_impact_score` that adjusts the final virality and Gemini confidence ceilings.

### **Engine 2: Relevance Engine (Zero LLM Cost)**
Matches the thousands of daily ingested events to active Polymarket markets using pure logic.
*   **Entity Extraction:** Pulls crypto tickers, cities, countries, and companies from the text.
*   **Direction Detection:** Counts bullish/bearish keywords (handling negations) to assign a preliminary `SUPPORTS_YES` or `SUPPORTS_NO`.
*   **Matching Algorithm:** Scores matches (0-100) based on category alignment, entity overlap, and keyword density.
*   *Gate:* Only event-market pairs with a `relevance_score >= 60` are allowed to pass to Engine 3.

### **Engine 3: Deep Research & Gemini Scoring**
For high-relevance matches, the pipeline builds a timestamped "Research Dossier" and queries the LLM.
1.  **Temporal Integrity:** Rejects sources older than the category's maximum allowed age (e.g., Crypto = 30 min, Politics = 360 min).
2.  **Live Context Fetching:** Pulls real-time, highly specific data based on the market category:
    *   *Crypto:* CoinGecko (Price, 24h Vol, Fear & Greed).
    *   *Sports:* ESPN API (Live scores, period, match status).
    *   *Finance:* Yahoo Finance (Ticker price, pre-market).
    *   *Geopolitics:* GDELT (Breaking news article surges in the last 15 min).
3.  **Prompting:** Feeds the dossier, temporal constraints, and market data (prices, liquidity, spread, drift) into **Gemini 2.5 (Flash or Pro)**.
4.  **Scoring & Validation:** Gemini returns a strict JSON payload containing `trade`, `confidence`, `edge_estimate_cents`, and `reasoning`. The pipeline validates this against a 10-check gate (e.g., market not expired, edge > 0, spread < 15¢).

### **Engine 4: Aggregation & Ranking**
*   Evaluates all valid `ai_signals` using a composite function: `confidence * edge * urgency * volatile_score`.
*   Writes the Top 5 signals to a dedicated `top_signals` table in the database for immediate UI broadcasting.

---

## 3. Storage & Schema (`polymarket_research.db`)

The SQLite database acts as the state manager for both the dashboard and the pipeline. Key tables include:

*   **`markets`**: The central state of all active Polymarket contracts. Contains live CLOB prices, volume, spread, drift (`price_24h_ago`), opening prices, and inferred categories.
*   **`raw_events`**: The firehose table. Stores every scraped news article, tweet, and price shock with a unique `url_hash` to prevent duplicates.
*   **`news_signals`**: Bridges `raw_events` and `markets` storing the outputs of Engine 2 (Relevance Score, Virality).
*   **`ai_signals`**: Stores the final, verified JSON trade recommendations produced by Engine 3 (Gemini).
*   **`fallback_cache`**: A KV store with TTLs to cache expensive API calls (e.g., Google Trends, CoinGecko) and prevent rate limits.
*   **`health_alerts`**: Tracks consecutive API failures (e.g., ESPN going down) for system monitoring.

---

## 4. Delivery & UI Layer (`dashboard.py` & `index.html`)

The presentation layer is built for extreme low-latency monitoring.

*   **FastAPI & Background Tasks**:
    *   Runs concurrent tasks to backfill `opening_yes_price` and `price_24h_ago` from the CLOB API without blocking the main event loop.
    *   Exposes endpoints like `/api/history/{token_id}` which dynamically downsamples price history based on market age to render fast charts.
*   **WebSocket Manager**:
    *   Pushes real-time `update` packets to the frontend.
    *   Broadcasters monitor the `top_signals` table and push new trading recommendations instantly.
*   **Alpine.js + Tailwind UI**:
    *   Provides a professional "Terminal" aesthetic.
    *   Features a **Bidding Activation Analysis** modal, calculating volume concentrations to show traders *when* different market categories typically heat up.
    *   Integrates **TradingView Lightweight Charts** for rendering price history, peaks, troughs, and opening prices natively in the browser.

---

## 5. Security & Rate Limiting

*   **API Key Protection**: Uses standard `os.getenv()` for all secrets (`GEMINI_API_KEY`, `NEWSAPI_KEY`, `NEWSDATA_KEY`).
*   **Gemini Token Bucket**: Implements a strict `GEMINI_RPM` (Requests Per Minute) lock in `pipeline.py` to ensure the API never exceeds Google's rate limits, automatically sleeping the required seconds upon encountering a 429 HTTP error.
*   **Resilience**: The `_safe` wrapper ensures that if any poller crashes (due to a bad JSON parse or network timeout), it logs the error and safely restarts the coroutine 15 seconds later without taking down the pipeline.