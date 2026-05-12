#!/usr/bin/env python3
"""
Signal Intelligence Pipeline — 4 Engines
Engine 1: RSS + Weather + PriceShock + Kalshi ingestion
Engine 2: Relevance scoring (pure logic, no LLM)
Engine 3: Gemini 2.5 deep research scorer
Engine 4: Signal aggregator → top-5 broadcast table

Run alongside dashboard.py:
  export GEMINI_API_KEY=your_key
  python3 pipeline.py
"""

import asyncio, hashlib, json, math, os, re, sqlite3, sys, time as _time
from datetime import datetime, timezone, timedelta
from email import utils as email_utils
from pathlib import Path
from typing import Optional

# Load .env from repo root so keys survive across terminal sessions
_env_path = Path(__file__).parent / ".env"
if _env_path.exists():
    for _line in _env_path.read_text().splitlines():
        _line = _line.strip()
        if _line and not _line.startswith("#") and "=" in _line:
            _k, _v = _line.split("=", 1)
            os.environ.setdefault(_k.strip(), _v.strip())

import feedparser
import httpx
import pytz
from dateutil import parser as dateutil_parser

try:
    from weather_arbitrage import weather_arb_poller
except ImportError:
    weather_arb_poller = None

import vibe_engine

# ── Optional dependencies — feature flags, never crash on missing ─────────────
try:
    from sentence_transformers import SentenceTransformer
    import numpy as np
    EMBEDDINGS_AVAILABLE = True
except ImportError:
    EMBEDDINGS_AVAILABLE = False
    np = None  # type: ignore

try:
    from rank_bm25 import BM25Okapi
    BM25_AVAILABLE = True
except ImportError:
    BM25_AVAILABLE = False
    BM25Okapi = None  # type: ignore

try:
    import unified_impact_scorer as _unified_impact
    UNIFIED_IMPACT_AVAILABLE = True
except ImportError:
    UNIFIED_IMPACT_AVAILABLE = False
    _unified_impact = None  # type: ignore

try:
    import groq_rate_limiter as _groq_limiter
    GROQ_RATE_LIMITER_AVAILABLE = True
except ImportError:
    GROQ_RATE_LIMITER_AVAILABLE = False
    _groq_limiter = None  # type: ignore

# Old news_impact module replaced by unified_impact_scorer
IMPACT_AVAILABLE = False
_news_impact = None

# ── Config ────────────────────────────────────────────────────────────────────
DB_PATH          = Path("polymarket_research.db")
GEMINI_API_KEY   = os.getenv("GEMINI_API_KEY", "")
GROQ_API_KEY     = os.getenv("GROQ_API_KEY", "")
SERPER_API_KEY   = os.getenv("SERPER_API_KEY", "")
NEWSAPI_KEY      = os.getenv("NEWSAPI_KEY", "")
NEWSDATA_KEY     = os.getenv("NEWSDATA_KEY") or os.getenv("NEWSDATA_API_KEY", "")
GEMINI_BASE      = "https://generativelanguage.googleapis.com/v1beta/models"
GEMINI_FLASH     = "gemini-2.5-flash"
GEMINI_PRO       = "gemini-2.5-pro"
GEMINI_RPM       = 12
_llm_gate        = None  # global semaphore, set in main()
GROQ_BASE        = "https://api.groq.com/openai/v1/chat/completions"
GROQ_MODEL       = "llama-3.1-8b-instant"      # 14,400 RPD free, 30 RPM
GROQ_MODELS      = [                            # rotated when one quota exhausts
    "llama-3.1-8b-instant",                     # primary for high-volume ingestion
    "llama-3.3-70b-versatile",                  # reserved for high-quality vibe/research
]
_groq_model_idx      = 0                        # current index into GROQ_MODELS
_market_token_cache: dict[str, str] = {}        # market_id → YES clob token_id (persistent cache)
RSS_INTERVAL     = 10
WEATHER_INTERVAL = 900
PRICE_INTERVAL   = 30
KALSHI_INTERVAL  = 60
MIN_RELEVANCE    = 50  # Increased from 10 to filter out false positives (weather→political matches)
SIGNAL_TTL_H     = 2
ABSOLUTE_MAX_AGE_HOURS = 48   # hard wall — no news older than 48h ever enters Gemini

# ── Per-category LLM slot budget (scan_mode top-K selection) ─────────────────
PER_CATEGORY_BUDGET: dict[str, int] = {
    "Crypto":        8,   # highest liquidity, fastest resolution, best capital velocity
    "Finance":       7,   # Fed/earnings events are time-sensitive and liquid
    "Sports":        6,   # binary outcomes, fast resolution
    "Geopolitics":   4,   # breaking events but slow-moving resolution
    "Politics":      4,   # long-dated, slow-moving — was over-allocated at 12
    "AI & Tech":     2,
    "Weather":       1,
}
TOTAL_LLM_BUDGET = 32

MAX_NEWS_AGE_MINUTES: dict[str, int] = {
    "Politics":     2880,
    "Sports":       1440,
    "Geopolitics":  1440,
    "Finance":      1440,
    "Crypto":       480,
    "AI & Tech":    1440,
    "Other":        1440,
}
HALF_LIFE_MINUTES: dict[str, float] = {
    "Politics":     480.0,
    "Sports":       240.0,
    "Geopolitics":  180.0,
    "Finance":      120.0,
    "Crypto":        60.0,
    "AI & Tech":    120.0,
    "Other":         90.0,
}

# ── Pipeline-level DB schema ──────────────────────────────────────────────────
PIPELINE_DDL = """
CREATE TABLE IF NOT EXISTS raw_events (
  id                 INTEGER PRIMARY KEY AUTOINCREMENT,
  source             TEXT    NOT NULL,
  headline           TEXT    NOT NULL,
  body               TEXT,
  url                TEXT,
  url_hash           TEXT    UNIQUE,
  published_at       TEXT,
  source_credibility INTEGER DEFAULT 70,
  event_type         TEXT    NOT NULL,
  metadata           TEXT,
  ingested_at        TEXT    NOT NULL
);
CREATE TABLE IF NOT EXISTS news_signals (
  id               INTEGER PRIMARY KEY AUTOINCREMENT,
  raw_event_id     INTEGER REFERENCES raw_events(id),
  market_id        TEXT    REFERENCES markets(id),
  relevance_score  REAL    NOT NULL,
  direction        TEXT    NOT NULL,
  category_match   TEXT,
  entity_matches   TEXT,
  virality_score   REAL,
  created_at       TEXT    NOT NULL
);
CREATE TABLE IF NOT EXISTS ai_signals (
  id                        INTEGER PRIMARY KEY AUTOINCREMENT,
  news_signal_id            INTEGER REFERENCES news_signals(id),
  market_id                 TEXT    NOT NULL,
  news_url                  TEXT,
  trade                     TEXT    NOT NULL,
  confidence                INTEGER NOT NULL,
  edge_estimate_cents       REAL,
  reasoning                 TEXT,
  counterargument           TEXT,
  time_sensitivity          TEXT,
  signal_quality            TEXT,
  position_size_pct         REAL,
  model_used                TEXT,
  research_block_fetched    INTEGER DEFAULT 0,
  now_utc_at_scoring        TEXT,
  oldest_source_age_hours   REAL,
  newest_source_age_minutes REAL,
  sources_reviewed          INTEGER DEFAULT 0,
  stale_sources_excluded    INTEGER DEFAULT 0,
  temporal_ceiling_applied  REAL,
  research_gaps             TEXT,
  temporal_warning          TEXT,
  primary_source_used       TEXT,
  key_data_point            TEXT,
  human_state               TEXT,
  created_at                TEXT    NOT NULL,
  UNIQUE (news_signal_id, market_id)
);
CREATE TABLE IF NOT EXISTS health_alerts (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  alert_type TEXT    NOT NULL,
  api_name   TEXT,
  detail     TEXT,
  created_at TEXT    NOT NULL
);
CREATE TABLE IF NOT EXISTS fallback_cache (
  cache_key   TEXT PRIMARY KEY,
  payload     TEXT NOT NULL,
  fetched_at  TEXT NOT NULL,
  ttl_seconds REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS signal_accuracy (
  id                   INTEGER PRIMARY KEY AUTOINCREMENT,
  signal_id            INTEGER UNIQUE REFERENCES ai_signals(id),
  market_id            TEXT    NOT NULL,
  category             TEXT,
  was_correct          INTEGER NOT NULL,
  brier_score          REAL    NOT NULL,
  model_used           TEXT,
  source_name          TEXT,
  lag_tier             TEXT,
  impact_tier          TEXT,
  confidence_at_signal INTEGER,
  actual_resolution    REAL,
  recorded_at          TEXT    NOT NULL
);
CREATE TABLE IF NOT EXISTS dynamic_credibility (
  source_name TEXT NOT NULL,
  category    TEXT NOT NULL,
  score       REAL NOT NULL,
  updated_at  TEXT NOT NULL,
  PRIMARY KEY (source_name, category)
);
CREATE TABLE IF NOT EXISTS dynamic_calibration (
  model_used    TEXT    NOT NULL,
  category      TEXT    NOT NULL,
  avg_brier     REAL    NOT NULL,
  sample_size   INTEGER NOT NULL,
  half_life_adj REAL,
  updated_at    TEXT    NOT NULL,
  PRIMARY KEY (model_used, category)
);
CREATE TABLE IF NOT EXISTS top_signals (
  fetched_at TEXT NOT NULL,
  payload    TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_re_hash      ON raw_events(url_hash);
CREATE INDEX IF NOT EXISTS ix_ns_market    ON news_signals(market_id);
CREATE INDEX IF NOT EXISTS ix_ai_market    ON ai_signals(market_id);
CREATE INDEX IF NOT EXISTS ix_ai_created   ON ai_signals(created_at DESC);
CREATE INDEX IF NOT EXISTS ix_sa_market    ON signal_accuracy(market_id);
CREATE INDEX IF NOT EXISTS ix_sa_recorded  ON signal_accuracy(recorded_at DESC);
"""

# ── RSS Feeds (TEST MODE: Political/Geopolitical only) ─────────────────────────
RSS_FEEDS = [
    {"url": "http://feeds.bbci.co.uk/news/world/rss.xml",                    "source": "BBC World",     "credibility": 92},
    {"url": "https://feeds.npr.org/1001/rss.xml",                            "source": "NPR",           "credibility": 82},
    {"url": "https://www.theguardian.com/world/rss",                         "source": "Guardian",      "credibility": 85},
    {"url": "https://feeds.a.dj.com/rss/RSSWorldNews.xml",                   "source": "WSJ",           "credibility": 88},
    {"url": "https://rss.nytimes.com/services/xml/rss/nyt/HomePage.xml",     "source": "NYT",           "credibility": 87},
]

# ── Category patterns (mirror dashboard.py CATS) ──────────────────────────────
CATS = [
    ("Politics",      r"election|president|senate|congress|vote|democrat|republican|trump|biden|harris|parliament|governor|prime minister|referendum|ballot|caucus|impeach|polling|legislation|midterm"),
    ("Crypto",        r"\bbtc\b|bitcoin|\beth\b|ethereum|\bcrypto\b|blockchain|defi|solana|\bnft\b|altcoin|coinbase|binance|doge|dogecoin|\bxrp\b|ripple|cardano|polygon|chainlink|stablecoin|memecoin|\bweb3\b|\bbnb\b|pepe|shib"),
    ("Sports",        r"\bnba\b|\bnfl\b|\bnhl\b|\bmlb\b|\bwnba\b|soccer|football|tennis|golf|olympic|world cup|championship|league|tournament|super bowl|ncaa|ufc|boxing|formula 1|\bf1\b|wimbledon|masters|playoff|draft|\bmvp\b|stanley cup|premier league|fifa|euros|mma|cricket|rugby"),
    ("Geopolitics",   r"war|ukraine|russia|\bchina\b|taiwan|nato|military|ceasefire|invasion|sanction|middle east|israel|iran|nuclear|missile|troops|conflict|diplomacy|embargo|coup|north korea|hamas|hezbollah"),
    ("AI & Tech",     r"\bai\b|openai|\bgpt\b|\bllm\b|artificial intelligence|chatgpt|claude|anthropic|\bnvidia\b|microsoft|apple|google|meta|tech|deepmind|gemini|grok|autonomous|robot|semiconductor|chip|quantum|spacex|tesla|\bagi\b"),
    ("Entertainment", r"oscar|grammy|emmy|movie|film|album|celebrity|taylor swift|rihanna|kanye|gta|netflix|award|box office|spotify|billboard|superhero|marvel|disney|streaming|tour|concert"),
    ("Finance",       r"\bfed\b|interest rate|inflation|\bgdp\b|stock market|s&p|nasdaq|recession|economy|earnings|ipo|dow jones|\bcpi\b|unemployment|treasury|yield|bond|oil price|gold price|commodity"),
    ("Weather",       r"hurricane|typhoon|cyclone|tornado|earthquake|flood|wildfire|weather|climate|temperature|snowstorm|blizzard|monsoon|tsunami|eruption|volcano|drought|heat wave|tropical storm|atmospheric river"),
    ("Science",       r"\bnasa\b|space|rocket|launch|satellite|moon|mars|asteroid|\bfda\b|vaccine|drug approval|clinical trial|pandemic|covid|genome|crispr|gene|cancer|physics|telescope|nuclear fusion"),
    ("Macro",         r"gdp growth|rate cut|rate hike|federal reserve|ecb|bank of england|quantitative|fiscal|debt ceiling|sovereign|imf|world bank|forex|\busd\b|\beur\b|\bgbp\b|\bjpy\b|exchange rate|trade war|supply chain"),
]

# ── City → lat/lon (open-meteo, free global weather) ─────────────────────────
CITY_COORDS: dict[str, tuple[float, float]] = {
    "london": (51.5074, -0.1278),   "new york": (40.7128, -74.0060),
    "los angeles": (34.0522, -118.2437), "chicago": (41.8781, -87.6298),
    "miami": (25.7617, -80.1918),   "houston": (29.7604, -95.3698),
    "phoenix": (33.4484, -112.0740),"dallas": (32.7767, -96.7970),
    "seattle": (47.6062, -122.3321),"boston": (42.3601, -71.0589),
    "denver": (39.7392, -104.9903), "atlanta": (33.7490, -84.3880),
    "san francisco": (37.7749, -122.4194), "austin": (30.2672, -97.7431),
    "las vegas": (36.1699, -115.1398), "minneapolis": (44.9778, -93.2650),
    "paris": (48.8566, 2.3522),     "berlin": (52.5200, 13.4050),
    "madrid": (40.4168, -3.7038),   "rome": (41.9028, 12.4964),
    "amsterdam": (52.3676, 4.9041), "brussels": (50.8503, 4.3517),
    "warsaw": (52.2297, 21.0122),   "moscow": (55.7558, 37.6176),
    "tokyo": (35.6762, 139.6503),   "beijing": (39.9042, 116.4074),
    "shanghai": (31.2304, 121.4737),"hong kong": (22.3193, 114.1694),
    "singapore": (1.3521, 103.8198),"sydney": (-33.8688, 151.2093),
    "toronto": (43.6532, -79.3832), "montreal": (45.5017, -73.5673),
    "vancouver": (49.2827, -123.1207), "dubai": (25.2048, 55.2708),
    "mumbai": (19.0760, 72.8777),   "delhi": (28.7041, 77.1025),
}

# ── Polarity dictionaries ─────────────────────────────────────────────────────
YES_WORDS = {
    "wins","win","won","approved","approves","rises","rose","surges","surged",
    "confirmed","confirms","beats","beat","launches","launched","achieves","achieved",
    "elected","elects","passes","passed","hits","reaches","reached","gains","gained",
    "higher","record","bullish","breakthrough","positive","success","succeeds",
    "survives","accelerates","jumps","jumped","rallies","rallied","soars","soared",
    "advances","advance","expands","expand","grows","grew","increases","increased",
}
NO_WORDS = {
    "loses","lost","lose","rejected","rejects","falls","fell","collapses","collapsed",
    "denied","denies","misses","missed","fails","failed","drops","dropped","lower",
    "bearish","crash","crashed","halted","suspended","blocked","defeated","defeat",
    "withdraws","withdrew","banned","tumbles","tumbled","slides","slipped","cancels",
    "canceled","postponed","abandoned","reversed","retreats","retreated","declines",
    "declined","contracts","contracted","shrinks","shrank","reduces","reduced",
}
NEGATION = {
    "not","no","never","doesn't","don't","won't","isn't","aren't","wasn't","weren't",
    "cannot","can't","without","nor","hardly","barely","scarcely","fails","failed",
}

# ── Crypto tickers for NER ────────────────────────────────────────────────────
CRYPTO_TICKERS = {
    "BTC","ETH","SOL","XRP","BNB","ADA","DOGE","AVAX","DOT","MATIC",
    "LINK","UNI","SHIB","PEPE","LTC","BCH","ATOM","NEAR","APT","ARB",
}

# ── Company/stock names that appear in Polymarket questions ────────────────────
COMPANY_NAMES = {
    "nvidia","apple","microsoft","google","alphabet","amazon","meta","tesla",
    "openai","anthropic","deepmind","spacex","netflix","disney","twitter","x",
    "trump","biden","harris","musk","powell","fed","sec","fda","nato","un",
    "bitcoin","ethereum","solana","ripple","binance","coinbase","tether",
    "ukraine","russia","israel","iran","china","taiwan","north korea",
    "s&p","nasdaq","dow","oil","gold","silver","yen","dollar","euro",
}

# ── Country tokens ────────────────────────────────────────────────────────────
COUNTRIES = {
    "united states","us","usa","america","china","russia","ukraine","france",
    "germany","uk","britain","england","india","japan","brazil","australia",
    "canada","israel","iran","north korea","south korea","taiwan","pakistan",
    "turkey","saudi arabia","mexico","italy","spain","poland","iran","iraq",
}

# ── Fallback cache TTLs (seconds) ─────────────────────────────────────────────
FALLBACK_TTL: dict[str, float] = {
    "espn":       120.0,    # 2 min hard limit — live game scores stale instantly
    "coingecko":  1800.0,   # 30 min
    "openmeteo":  5400.0,   # 90 min
    "gdelt":      14400.0,  # 4 h
    "yahoo":      7200.0,   # 2 h
    "newsapi":    3600.0,   # 1 h
    "newsdata":   3600.0,   # 1 h
}

# ── Required Gemini response fields ───────────────────────────────────────────
REQUIRED_GEMINI_FIELDS = frozenset({
    "trade", "confidence", "edge_estimate_cents",
    "reasoning", "counterargument", "time_sensitivity",
    "signal_quality", "position_size_pct",
})

# ── Entity knowledge graph for semantic expansion ─────────────────────────────
ENTITY_GRAPH: dict = {
    "trump":       ["tariff","dollar","immigration","election","republican","nato","fed"],
    "powell":      ["interest rate","fed","inflation","rate cut","treasury","bond","gdp"],
    "fed":         ["interest rate","inflation","rate hike","rate cut","dollar","treasury"],
    "harris":      ["democrat","election","president","vice president"],
    "bitcoin":     ["btc","crypto","blockchain","coinbase","etf","halving","lightning"],
    "ethereum":    ["eth","defi","gas","smart contract","layer2","staking"],
    "binance":     ["crypto","exchange","bnb","cz","regulation"],
    "inflation":   ["cpi","fed","interest rate","bond","dollar","gold","real estate"],
    "recession":   ["gdp","unemployment","fed","rate cut","stock market","bond"],
    "nasdaq":      ["tech","stock market","earnings","s&p","apple","nvidia","google"],
    "ukraine":     ["russia","nato","war","ceasefire","sanctions","europe","energy"],
    "china":       ["taiwan","trade war","tariff","xi","semiconductor","supply chain"],
    "iran":        ["nuclear","oil","middle east","israel","sanctions","missile"],
    "openai":      ["chatgpt","gpt","ai","anthropic","google","microsoft","agi"],
    "nvidia":      ["chip","gpu","semiconductor","ai","data center","jensen"],
    "apple":       ["iphone","mac","tim cook","earnings","app store","china"],
    "nba":         ["basketball","playoff","finals","mvp","trade","draft"],
    "nfl":         ["football","super bowl","quarterback","playoff","draft","trade"],
    "ecb":         ["euro","rate","europe","inflation","lagarde","bond","recession"],
    "imf":         ["global economy","gdp","debt","currency","emerging markets"],
}

# ── Social feed crowd-velocity tracking ───────────────────────────────────────
_social_seen: dict = {}   # url/post_id → [timestamps in last 5min]

# ── Static source credibility baseline for accuracy tracker ───────────────────
STATIC_CREDIBILITY: dict = {
    "Reuters": 95, "AP": 94, "Bloomberg": 92, "AFP": 90,
    "BBC": 88, "NYT": 87, "WSJ": 88, "CNBC": 78, "CNN": 76,
    "NPR": 82, "Guardian": 85, "CoinDesk": 72, "CoinTelegraph": 70,
    "NWS": 98, "NWS/OpenMeteo": 98, "CLOB": 85, "Kalshi": 88,
}

# ── Global state ──────────────────────────────────────────────────────────────
_raw_queue_obj: Optional[asyncio.Queue] = None

def get_raw_queue() -> asyncio.Queue:
    global _raw_queue_obj
    if _raw_queue_obj is None:
        _raw_queue_obj = asyncio.Queue(maxsize=2000)
    return _raw_queue_obj
_price_memory: dict[str, list] = {}   # market_id → [(price, ts), ...]
_gemini_calls: list[float]     = []   # timestamps of recent Gemini calls
_gemini_lock                   = None  # set in main()
_groq_calls: list[float]       = []   # timestamps of recent Groq calls
_groq_rate_lock                = None  # set in main()
_groq_idx_lock                 = None  # guards _groq_model_idx across concurrent tasks
_health_monitor                = None  # PipelineHealthMonitor, set in main()
_fallback_store                = None  # FallbackDataStore, set in main()
# Embedding / BM25 state — initialized in main() if libraries present
_embed_model                   = None  # SentenceTransformer instance
_market_vectors: dict          = {}    # market_id → np.ndarray (384-dim, L2-normalized)
_market_vectors_matrix         = None  # np.ndarray (N, 384) — rows aligned with _bm25_market_ids
_market_vectors_lock           = None  # asyncio.Lock, set in main()
_bm25_index                    = None  # BM25Okapi instance
_bm25_market_ids: list         = []    # parallel market-id list for _bm25_index
_bm25_market_id_to_idx: dict   = {}    # O(1) id→index lookup (avoids O(n) .index())


# ═══════════════════════════════════════════════════════════════════════════════
#  HEALTH & FALLBACK LAYER
# ═══════════════════════════════════════════════════════════════════════════════

class PipelineHealthMonitor:
    """Tracks per-API health. Fires alerts on sustained failure or zero output."""

    ALERT_AFTER_FAILURES     = 5
    ALERT_AFTER_DOWN_SECONDS = 600   # 10 min
    ZERO_OUTPUT_ALERT_CYCLES = 3

    def __init__(self, conn: sqlite3.Connection):
        self._conn    = conn
        self._failures: dict[str, list] = {}   # api → [timestamps of recent failures]
        self._last_ok: dict[str, float] = {}   # api → timestamp of last success
        self._empty_cycles = 0                 # consecutive aggregator cycles with 0 signals

    def record_ok(self, api_name: str):
        self._failures[api_name] = []
        self._last_ok[api_name]  = _time.time()

    def record_failure(self, api_name: str, detail: str = ""):
        fails = self._failures.setdefault(api_name, [])
        fails.append(_time.time())
        cutoff = _time.time() - self.ALERT_AFTER_DOWN_SECONDS
        fails[:] = [t for t in fails if t > cutoff]
        down_since   = self._last_ok.get(api_name, fails[0] if fails else _time.time())
        down_seconds = _time.time() - down_since
        if len(fails) >= self.ALERT_AFTER_FAILURES and down_seconds >= self.ALERT_AFTER_DOWN_SECONDS:
            self._fire_alert("SYSTEM_ALERT", api_name,
                             f"{len(fails)} failures, down {down_seconds/60:.0f}min: {detail}")

    def record_aggregator_cycle(self, signal_count: int):
        if signal_count == 0:
            self._empty_cycles += 1
            if self._empty_cycles >= self.ZERO_OUTPUT_ALERT_CYCLES:
                self._fire_alert("ZERO_OUTPUT_ALERT", None,
                                 f"{self._empty_cycles} consecutive empty aggregator cycles")
        else:
            self._empty_cycles = 0

    def _fire_alert(self, alert_type: str, api_name, detail: str):
        try:
            print(f"[HEALTH] {alert_type} api={api_name} {detail}")
            self._conn.execute(
                "INSERT INTO health_alerts (alert_type, api_name, detail, created_at) VALUES (?,?,?,?)",
                (alert_type, api_name, detail[:500], datetime.now(pytz.utc).isoformat())
            )
            self._conn.commit()
        except Exception as exc:
            print(f"[HEALTH] alert write failed: {exc}")

    def snapshot(self) -> dict:
        now = _time.time()
        status = {}
        for api in set(list(self._failures) + list(self._last_ok)):
            fails   = self._failures.get(api, [])
            last_ok = self._last_ok.get(api)
            status[api] = {
                "consecutive_failures": len(fails),
                "last_ok_ago_s":        round(now - last_ok, 0) if last_ok else None,
                "healthy":              len(fails) == 0,
            }
        return {"apis": status, "empty_cycles": self._empty_cycles}


class FallbackDataStore:
    """SQLite-backed cache with per-source hard TTLs."""

    def __init__(self, conn: sqlite3.Connection):
        self._conn = conn

    def get(self, cache_key: str, api_name: str) -> Optional[dict]:
        hard_ttl = FALLBACK_TTL.get(api_name.lower(), 3600.0)
        row = self._conn.execute(
            "SELECT payload, fetched_at, ttl_seconds FROM fallback_cache WHERE cache_key = ?",
            (cache_key,)
        ).fetchone()
        if not row:
            return None
        fetched_ts = parse_to_utc(row["fetched_at"])
        if fetched_ts is None:
            return None
        age_s = (datetime.now(pytz.utc) - fetched_ts).total_seconds()
        effective_ttl = min(hard_ttl, row["ttl_seconds"])
        if age_s > effective_ttl:
            return None
        payload = json.loads(row["payload"])
        payload["_is_fallback"] = True
        payload["_fallback_age_s"] = round(age_s, 0)
        return payload

    def put(self, cache_key: str, api_name: str, data: dict):
        ttl = FALLBACK_TTL.get(api_name.lower(), 3600.0)
        try:
            self._conn.execute(
                """INSERT INTO fallback_cache (cache_key, payload, fetched_at, ttl_seconds)
                   VALUES (?,?,?,?)
                   ON CONFLICT(cache_key) DO UPDATE SET
                     payload=excluded.payload,
                     fetched_at=excluded.fetched_at,
                     ttl_seconds=excluded.ttl_seconds""",
                (cache_key, json.dumps(data, default=str),
                 datetime.now(pytz.utc).isoformat(), ttl)
            )
            self._conn.commit()
        except Exception as exc:
            print(f"[FALLBACK] put failed: {exc}")


# _parse_iso removed — parse_to_utc() is the canonical parser everywhere.
# fetch_with_retry removed — callers use inline httpx.AsyncClient patterns; dead code.


# ═══════════════════════════════════════════════════════════════════════════════
#  HELPERS
# ═══════════════════════════════════════════════════════════════════════════════

# ═══════════════════════════════════════════════════════════════════════════════
#  ENGINE 0 — TEMPORAL SYSTEM  (single source of truth for all time operations)
# ═══════════════════════════════════════════════════════════════════════════════

def get_now_utc() -> datetime:
    """Single source of truth. Always UTC, always timezone-aware."""
    return datetime.now(pytz.utc)

def parse_to_utc(ts) -> Optional[datetime]:
    """Parse any timestamp representation to a UTC-aware datetime. Returns None on failure."""
    if ts is None:
        return None
    if isinstance(ts, datetime):
        return ts.astimezone(pytz.utc) if ts.tzinfo else ts.replace(tzinfo=pytz.utc)
    s = str(ts).strip()
    if not s:
        return None
    # Try numeric Unix epoch
    try:
        return datetime.fromtimestamp(float(s), tz=pytz.utc)
    except (ValueError, OSError, OverflowError):
        pass
    # Try RFC 2822 (RSS pubDate format)
    try:
        dt = email_utils.parsedate_to_datetime(s)
        return dt.astimezone(pytz.utc)
    except Exception:
        pass
    # Try ISO 8601 + dateutil (handles timezone abbreviations)
    try:
        tzinfos = {"EST": -18000, "EDT": -14400, "CST": -21600, "CDT": -18000,
                   "MST": -25200, "MDT": -21600, "PST": -28800, "PDT": -25200,
                   "GMT": 0, "UTC": 0, "IST": 19800, "JST": 32400}
        dt = dateutil_parser.parse(s, tzinfos=tzinfos)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=pytz.utc)
        return dt.astimezone(pytz.utc)
    except Exception:
        pass
    log(f"[TEMPORAL] WARNING: unparseable timestamp: {s[:60]}")
    return None

def age_seconds(ts_utc: Optional[datetime]) -> float:
    if ts_utc is None:
        return float("inf")
    return max(0.0, (get_now_utc() - ts_utc).total_seconds())

def age_minutes(ts_utc: Optional[datetime]) -> float:
    return age_seconds(ts_utc) / 60

def age_hours(ts_utc: Optional[datetime]) -> float:
    return age_seconds(ts_utc) / 3600

def is_future(ts_utc: Optional[datetime]) -> bool:
    if ts_utc is None:
        return False
    return ts_utc > get_now_utc() + timedelta(minutes=5)

def recency_weight(ts_utc: Optional[datetime], half_life_min: float) -> float:
    """Exponential decay weight: 1.0 at age=0, 0.5 at age=half_life_min."""
    if ts_utc is None or half_life_min <= 0:
        return 0.0
    age_m = age_minutes(ts_utc)
    return max(0.0, min(1.0, 0.5 ** (age_m / half_life_min)))

def validate_news_timestamp(item: dict, category: str, now_utc: datetime) -> tuple[bool, str, float]:
    """
    Returns (is_valid, rejection_reason, age_minutes).
    Rejects missing, unparseable, future, too-old, or >24h timestamps.
    """
    raw = item.get("published_at") or item.get("pubDate") or item.get("publishedAt")
    if not raw:
        return False, "MISSING_TIMESTAMP", float("inf")
    ts = parse_to_utc(raw)
    if ts is None:
        return False, f"UNPARSEABLE_TIMESTAMP:{str(raw)[:30]}", float("inf")
    if is_future(ts):
        return False, f"FUTURE_TIMESTAMP:{ts.isoformat()}", -1.0
    age_m = (now_utc - ts).total_seconds() / 60
    if age_m < 0:
        return False, "NEGATIVE_AGE", age_m
    if age_m > ABSOLUTE_MAX_AGE_HOURS * 60:
        return False, f"EXCEEDS_48H:{age_m:.0f}min", age_m
    max_age = MAX_NEWS_AGE_MINUTES.get(category, 180)
    if age_m > max_age:
        return False, f"TOO_OLD:{age_m:.0f}min>max{max_age}min", age_m
    return True, "OK", age_m

def compute_temporal_ceiling(rb: dict, category: str, any_fallback: bool = False) -> float:
    """
    Compute confidence ceiling from research block source age profile.
    Base: 95. Apply penalties. Floor at 30 if any sources exist, else 0.
    any_fallback=True: -30 if primary source is cached fallback, -15 if secondary.
    """
    if rb.get("source_count", 0) == 0:
        return 0.0
    half_life = HALF_LIFE_MINUTES.get(category, 90)
    newest_m  = rb.get("newest_source_age_minutes", float("inf"))
    oldest_h  = rb.get("oldest_source_age_hours", float("inf"))
    stale_exc = rb.get("sources_rejected_as_stale", 0)
    live_age  = (rb.get("live_context") or {}).get("age_seconds", 0)

    penalty = 0
    if newest_m > half_life * 2:
        penalty += 20
    elif newest_m > half_life:
        penalty += 10
    if oldest_h > 12:
        penalty += 15
    elif oldest_h > 6:
        penalty += 8
    penalty += min(stale_exc * 5, 15)
    if category in ("Sports", "Crypto") and live_age > 900:
        penalty += 20
    elif category in ("Sports", "Crypto") and live_age > 300:
        penalty += 10
    if rb.get("source_count", 0) < 2:
        penalty += 5 if newest_m < half_life else 10
    if any_fallback:
        penalty += 20 if rb.get("live_context", {}).get("is_fallback") else 10

    return max(55.0, 95.0 - penalty)


def log(msg: str):
    print(f"[{get_now_utc().strftime('%H:%M:%S')}] {msg}")

def utcnow() -> str:
    return get_now_utc().isoformat()

def open_pipeline_db() -> sqlite3.Connection:
    c = sqlite3.connect(DB_PATH, check_same_thread=False)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA journal_mode=WAL")
    c.executescript(PIPELINE_DDL)
    # Migrate existing ai_signals table — add new columns if absent
    _ai_cols = [
        ("research_block_fetched",    "INTEGER DEFAULT 0"),
        ("now_utc_at_scoring",        "TEXT"),
        ("oldest_source_age_hours",   "REAL"),
        ("newest_source_age_minutes", "REAL"),
        ("sources_reviewed",          "INTEGER DEFAULT 0"),
        ("stale_sources_excluded",    "INTEGER DEFAULT 0"),
        ("temporal_ceiling_applied",  "REAL"),
        ("research_gaps",             "TEXT"),
        ("temporal_warning",          "TEXT"),
        ("primary_source_used",       "TEXT"),
        ("key_data_point",            "TEXT"),
        ("signed_delta_cents",        "REAL"),
        ("shock_detected_at",         "TEXT"),
        ("live_context_fetched",      "INTEGER DEFAULT 0"),
        ("skip_reason",               "TEXT"),
        ("gemini_failure_reason",     "TEXT"),
        ("any_source_is_fallback",    "INTEGER DEFAULT 0"),
    ]
    ai_existing = {row[1] for row in c.execute("PRAGMA table_info(ai_signals)").fetchall()}
    for col, typedef in _ai_cols:
        if col not in ai_existing:
            c.execute(f"ALTER TABLE ai_signals ADD COLUMN {col} {typedef}")

    _mkt_cols = [
        ("hours_to_close_updated_at", "TEXT"),
        ("needs_live_context",        "INTEGER DEFAULT 0"),
        ("final_price",               "REAL"),
        ("resolved_at",               "TEXT"),
    ]
    mkt_existing = {row[1] for row in c.execute("PRAGMA table_info(markets)").fetchall()}
    for col, typedef in _mkt_cols:
        if col not in mkt_existing:
            c.execute(f"ALTER TABLE markets ADD COLUMN {col} {typedef}")

    _re_cols = [
        ("content_hash", "TEXT"),
    ]
    re_existing = {row[1] for row in c.execute("PRAGMA table_info(raw_events)").fetchall()}
    for col, typedef in _re_cols:
        if col not in re_existing:
            c.execute(f"ALTER TABLE raw_events ADD COLUMN {col} {typedef}")
    # Create index after column exists
    c.execute("CREATE INDEX IF NOT EXISTS ix_re_chash ON raw_events(content_hash)")

    _ai_extra_cols = [
        ("master_impact_score", "REAL"),
        ("impact_tier",         "TEXT"),
        ("narrative_signal",    "INTEGER DEFAULT 0"),
        ("human_state",         "TEXT"),
    ]
    ai_existing_now = {row[1] for row in c.execute("PRAGMA table_info(ai_signals)").fetchall()}
    for col, typedef in _ai_extra_cols:
        if col not in ai_existing_now:
            c.execute(f"ALTER TABLE ai_signals ADD COLUMN {col} {typedef}")

    c.commit()
    return c

def url_hash(url: str) -> str:
    return hashlib.md5(url.encode()).hexdigest()

def _content_hash(headline: str) -> str:
    return hashlib.md5(headline[:80].lower().strip().encode()).hexdigest()

def levenshtein(a: str, b: str) -> int:
    if len(a) < len(b): a, b = b, a
    if not b: return len(a)
    prev = list(range(len(b) + 1))
    for ca in a:
        curr = [prev[0] + 1]
        for j, cb in enumerate(b):
            curr.append(min(prev[j+1]+1, curr[-1]+1, prev[j]+(ca != cb)))
        prev = curr
    return prev[-1]

# recency_decay() DELETED — used datetime.now() directly, bypassing get_now_utc().
# All call sites now use recency_weight() with get_now_utc() as single clock.


# ═══════════════════════════════════════════════════════════════════════════════
#  ENGINE 2 — RELEVANCE ENGINE  (pure logic, zero LLM cost)
# ═══════════════════════════════════════════════════════════════════════════════

def infer_event_category(headline: str, body: str = "") -> str:
    text = f"{headline} {body}".lower()
    best_cat, best_score = "Other", 0
    for cat, pat in CATS:
        matches = re.findall(pat, text)
        if len(matches) > best_score:
            best_score = len(matches)
            best_cat = cat
    return best_cat

def extract_entities(headline: str, body: str = "") -> dict:
    text = f"{headline} {body}"
    text_lower = text.lower()
    return {
        "crypto":    [t for t in CRYPTO_TICKERS if re.search(rf"\b{t}\b", text)],
        "cities":    [c for c in CITY_COORDS    if c in text_lower],
        "countries": [c for c in COUNTRIES      if c in text_lower],
        "companies": [c for c in COMPANY_NAMES  if re.search(rf"\b{re.escape(c)}\b", text_lower)],
    }

def detect_direction(text: str) -> tuple[str, int]:
    """Returns (direction, strength 0-3)."""
    tokens = re.sub(r"[''`]", "", text.lower()).split()
    yes_count = no_count = 0
    for i, token in enumerate(tokens):
        clean = re.sub(r"[^a-z]", "", token)
        negated = any(re.sub(r"[^a-z']", "", w) in NEGATION for w in tokens[max(0, i-3):i])
        if clean in YES_WORDS:
            if negated: no_count += 1
            else:       yes_count += 1
        elif clean in NO_WORDS:
            if negated: yes_count += 1
            else:       no_count += 1
    if yes_count > no_count:
        return "SUPPORTS_YES", min(yes_count - no_count, 3)
    if no_count > yes_count:
        return "SUPPORTS_NO", min(no_count - yes_count, 3)
    return "NEUTRAL", 0

def score_market_match(event: dict, market: dict, entities: dict) -> float:
    """
    0-100 relevance score for one news event vs one market.
    Combines category match, entity overlap, and keyword density.
    """
    score = 0.0
    headline = event.get("headline", "").lower()
    body     = event.get("body", "").lower()
    ev_cat   = event.get("metadata", {}).get("inferred_category", "Other")
    mkt_cat  = market.get("category", "Other")
    question = (market.get("question") or "").lower()

    # 1. Category match (0-30 pts)
    if ev_cat == mkt_cat and ev_cat != "Other":
        score += 30
    elif ev_cat != "Other" and mkt_cat != "Other":
        score += 8   # partial credit for both being non-Other

    # 2. Entity overlap (0-35 pts)
    q_words = set(re.findall(r'\b\w{3,}\b', question))
    for ticker in entities.get("crypto", []):
        if ticker.lower() in question: score += 20
    for city in entities.get("cities", []):
        if city in question: score += 25
    for country in entities.get("countries", []):
        if country in question: score += 15
    for company in entities.get("companies", []):
        if re.search(rf"\b{re.escape(company)}\b", question): score += 20

    # 3. Keyword density — headline tokens appearing in market question (0-25 pts)
    hl_tokens = set(re.findall(r'\b\w{4,}\b', headline)) - {"that","this","with","from","have","will","been","were"}
    overlap = hl_tokens & q_words
    score += min(len(overlap) * 5, 25)

    # 4. Fuzzy match for short tokens (<=8 chars) not caught by exact match (0-10 pts)
    for tok in hl_tokens - overlap:
        if 4 <= len(tok) <= 8:
            for qtok in q_words:
                if len(qtok) >= 4 and levenshtein(tok, qtok) <= 1:
                    score += 3
                    break

    return min(score, 100.0)

def compute_virality(credibility: int, direction_strength: int, recency: float) -> float:
    return round(credibility * recency * (1 + direction_strength * 0.3), 2)


# ═══════════════════════════════════════════════════════════════════════════════
#  LAYER 3A-C — EMBEDDING + BM25 + ENTITY GRAPH INFRASTRUCTURE
# ═══════════════════════════════════════════════════════════════════════════════

async def rebuild_market_vectors(conn: sqlite3.Connection):
    """Encode all live market questions into L2-normalized 384-dim vectors."""
    global _market_vectors
    if not EMBEDDINGS_AVAILABLE or _embed_model is None:
        return
    try:
        rows = conn.execute(
            "SELECT id, question, category FROM markets WHERE active=1 AND is_dominating=1"
        ).fetchall()
        if not rows:
            return
        texts   = [f"{r['question']} {r['category']}" for r in rows]
        vectors = _embed_model.encode(texts, batch_size=64, normalize_embeddings=True)
        async with _market_vectors_lock:
            _market_vectors.clear()
            for row, vec in zip(rows, vectors):
                _market_vectors[row["id"]] = vec
        log(f"[EMBED] rebuilt {len(rows)} market vectors")
    except Exception as exc:
        log(f"[EMBED] rebuild_market_vectors error: {exc}")


def rebuild_bm25_index(markets: list):
    """
    Build BM25Okapi index + aligned market vector matrix atomically.
    Atomic 4-way swap prevents race conditions during async rebuild.
    The matrix (_market_vectors_matrix) enables a single BLAS matmul
    for all cosine similarities instead of 8503 individual np.dot calls.
    """
    global _bm25_index, _bm25_market_ids, _bm25_market_id_to_idx, _market_vectors_matrix
    if not BM25_AVAILABLE or not markets:
        return
    try:
        corpus       = [re.findall(r'\b\w{3,}\b', (m.get("question") or "").lower())
                        for m in markets]
        new_index    = BM25Okapi(corpus)
        new_ids      = [m["id"] for m in markets]
        new_id_map   = {mid: i for i, mid in enumerate(new_ids)}
        # Build matrix aligned to BM25 order — enables vectorized cosine
        new_matrix   = None
        if EMBEDDINGS_AVAILABLE and np is not None and _market_vectors:
            vecs = [_market_vectors.get(mid) for mid in new_ids]
            if any(v is not None for v in vecs):
                placeholder = np.zeros(next(v for v in vecs if v is not None).shape, dtype=np.float32)
                new_matrix = np.array([v if v is not None else placeholder for v in vecs],
                                      dtype=np.float32)
        # Atomic 4-way swap — readers see consistent set
        _bm25_index, _bm25_market_ids, _bm25_market_id_to_idx, _market_vectors_matrix = (
            new_index, new_ids, new_id_map, new_matrix)
        log(f"[BM25] rebuilt index for {len(markets)} markets")
    except Exception as exc:
        log(f"[BM25] rebuild error: {exc}")


async def embedding_refresh_task(conn: sqlite3.Connection):
    """Every 5 min: rebuild market embedding vectors and BM25 index."""
    log("[EMBED] embedding refresh task started")
    while True:
        try:
            rows    = conn.execute(
                "SELECT id, question, category FROM markets WHERE active=1 AND is_dominating=1 AND hours_to_close > 0.25"
            ).fetchall()
            markets = [dict(r) for r in rows]
            await rebuild_market_vectors(conn)
            rebuild_bm25_index(markets)
        except Exception as exc:
            log(f"[EMBED] refresh error: {exc}")
        await asyncio.sleep(300)


# score_market_match_v2 removed — superseded by vectorised run_relevance_engine
# (BLAS matmul + single BM25 get_scores() call per article; per-market lookups are dead code)


def run_relevance_engine(event: dict, markets: list[dict],
                         article_vector=None) -> list[dict]:
    """
    Returns list of dicts {market, relevance_score, direction, entities, virality}
    for all markets with score >= MIN_RELEVANCE.
    article_vector: pre-computed L2-normalised np.ndarray from the caller (e.g. scan_mode
    batch-encodes all articles via run_in_executor to avoid blocking the event loop here).
    """
    headline = event.get("headline", "")
    body     = event.get("body", "") or ""
    entities = extract_entities(headline, body)
    direction, strength = detect_direction(f"{headline} {body}")
    credibility  = event.get("source_credibility", 70)
    pub_at       = event.get("published_at", utcnow())
    pub_ts       = parse_to_utc(pub_at)
    now_utc_local = get_now_utc()
    ev_cat_tmp   = infer_event_category(headline, body)
    half_life    = HALF_LIFE_MINUTES.get(ev_cat_tmp, 90.0)
    decay_weight = recency_weight(pub_ts, half_life)
    virality     = compute_virality(credibility, strength, decay_weight)

    # Infer category — write to a local copy, never mutate the shared event dict
    # (concurrent dispatcher tasks share the same event object; mutation is a race)
    ev_cat = infer_event_category(headline, body)

    # ── Vectorized scoring — O(n) not O(n²) ─────────────────────────────────
    # Take local snapshots of globals so a concurrent BM25 rebuild mid-scan
    # doesn't cause index/matrix misalignment (async-safe read).
    bm25_idx    = _bm25_index
    bm25_ids    = _bm25_market_ids
    bm25_id_map = _bm25_market_id_to_idx
    mkt_matrix  = _market_vectors_matrix

    # BM25: one call → scores for ALL markets (shape: N_markets,)
    bm25_norm = None
    if BM25_AVAILABLE and bm25_idx is not None:
        try:
            tokens    = re.findall(r'\b\w{3,}\b', f"{headline} {body}".lower())
            raw       = bm25_idx.get_scores(tokens)
            raw_max   = float(raw.max()) if hasattr(raw, "max") else max(raw, default=0.001)
            bm25_norm = (raw / max(raw_max, 0.001)) * 100.0
        except Exception:
            bm25_norm = None

    # Embedding: use pre-computed vector when available (avoids blocking encode here)
    event_vector = None
    if article_vector is not None:
        event_vector = article_vector
    elif EMBEDDINGS_AVAILABLE and _embed_model is not None:
        try:
            ev = np.array(_embed_model.encode(
                [f"{headline} {body}"], normalize_embeddings=True)[0], dtype=np.float32)
            event_vector = ev
        except Exception:
            event_vector = None

    # Cosine: single BLAS matmul → cosines for ALL markets at once (shape: N_markets,)
    cosine_all = None
    if event_vector is not None and mkt_matrix is not None:
        try:
            cosine_all = np.clip(mkt_matrix @ event_vector, 0.0, 1.0) * 100.0
        except Exception:
            cosine_all = None

    # Hybrid score vector — fully vectorized
    if bm25_norm is not None and cosine_all is not None:
        hybrid_all = bm25_norm * 0.25 + cosine_all * 0.45
    elif bm25_norm is not None:
        hybrid_all = bm25_norm * 0.35
    elif cosine_all is not None:
        hybrid_all = cosine_all * 0.70
    else:
        hybrid_all = None

    markets_by_id = {m["id"]: m for m in markets}

    # Top-K gate: vectorized pre-filter at 35 (BM25+cosine only, max=70),
    # then add entity + legacy boost on small candidate set, final cut at MIN_RELEVANCE.
    PRE_FILTER = 35.0
    results = []
    if hybrid_all is not None and len(bm25_ids) == len(hybrid_all):
        hot_idx = np.where(hybrid_all >= PRE_FILTER)[0]
        hot_idx = hot_idx[np.argsort(hybrid_all[hot_idx])[::-1]][:50]  # top-50 candidates
        for idx in hot_idx:
            mid  = bm25_ids[idx]
            mkt  = markets_by_id.get(mid)
            if mkt is None:
                continue
            # Entity boost + legacy (cheap on small set)
            q_lower      = (mkt.get("question") or "").lower()
            entity_score = 0.0
            for entity in (entities.get("companies", []) +
                           entities.get("crypto", []) +
                           entities.get("countries", [])):
                related = ENTITY_GRAPH.get(entity.lower(), [])
                entity_score = min(100.0, entity_score + sum(1 for r in related if r in q_lower) * 25)
            legacy_score = score_market_match(event, mkt, entities)
            final_score  = min(100.0,
                float(hybrid_all[idx]) + entity_score * 0.20 + legacy_score * 0.10)
            if final_score >= MIN_RELEVANCE:
                results.append({
                    "market":          mkt,
                    "relevance_score": round(final_score, 1),
                    "direction":       direction,
                    "entities":        entities,
                    "virality":        virality,
                })
    else:
        # Fallback: legacy per-market loop (no embeddings/BM25)
        for mkt in markets:
            score = score_market_match(event, mkt, entities)
            if score >= MIN_RELEVANCE:
                results.append({
                    "market":          mkt,
                    "relevance_score": round(score, 1),
                    "direction":       direction,
                    "entities":        entities,
                    "virality":        virality,
                })

    results.sort(key=lambda x: -x["relevance_score"])
    return results[:10]   # cap at 10 market matches per news item


# ═══════════════════════════════════════════════════════════════════════════════
#  ENGINE 2A — UNIFIED IMPACT SCORER (replaces old news_impact module)
# ═══════════════════════════════════════════════════════════════════════════════

async def apply_unified_impact_assessment(
    event: dict,
    market: dict,
    recent_events: list[dict],
    conn: sqlite3.Connection
) -> dict:
    """
    Apply unified AI-based impact assessment across 4 dimensions:
      1. Source Impact - credibility, reach, authority
      2. Quantity - how many sources covered same event in past 5 min
      3. Freshness - how old is the news
      4. Market Impact - will this news move THIS market

    Returns signal dict with unified_impact field added.
    Called BEFORE Gemini deep scoring to filter low-impact signals.
    """
    if not UNIFIED_IMPACT_AVAILABLE or _unified_impact is None:
        # Fallback if module not available
        return {
            "impact_score": 50,
            "source_impact": 50,
            "quantity_impact": 50,
            "freshness_impact": 50,
            "market_impact": 50,
            "reasoning": "Unified impact module unavailable",
        }

    try:
        impact = await _unified_impact.assess_news_impact(
            event=event,
            market=market,
            recent_events=recent_events,
            call_llm_fn=_call_groq_or_gemini_fn,
            llm_model="gemini"  # Use Gemini for impact (Groq keys rate-limited)
        )
        return impact
    except Exception as e:
        log(f"[IMPACT] Assessment failed: {str(e)[:100]}")
        return {
            "impact_score": 30,
            "source_impact": 30,
            "quantity_impact": 30,
            "freshness_impact": 30,
            "market_impact": 30,
            "reasoning": f"Assessment error: {str(e)[:80]}",
        }


async def _call_groq_or_gemini_fn(prompt: str, model: str = "groq") -> str:
    """Helper to call Groq or Gemini for impact assessment."""
    if model == "groq":
        if GROQ_RATE_LIMITER_AVAILABLE:
            rotator = _groq_limiter.get_rotator()
            text, success = await rotator.call_groq(prompt, task="impact", temperature=0.1, max_tokens=1500)
            return text if success else ""
        else:
            return await call_groq_api(prompt, task="impact")
    else:
        result, _ = await call_gemini(prompt, GEMINI_FLASH, "impact_assessment", None)
        return result or ""


# ═══════════════════════════════════════════════════════════════════════════════
#  ENGINE 1A — RSS POLLER
# ═══════════════════════════════════════════════════════════════════════════════

async def rss_poller(conn: sqlite3.Connection):
    log("[RSS] poller started")
    while True:
        for feed_cfg in RSS_FEEDS:
            try:
                async with httpx.AsyncClient(timeout=12, follow_redirects=True) as client:
                    r = await client.get(feed_cfg["url"],
                                         headers={"User-Agent": "PolySignal/1.0"})
                    r.raise_for_status()
                    feed = feedparser.parse(r.content)
                new_count = 0
                for entry in feed.entries[:20]:
                    url  = entry.get("link") or ""
                    uh   = url_hash(url) if url else url_hash(
                               entry.get("title", "") + utcnow()[:16])
                    # Deduplicate DISABLED FOR TESTING
                    """
                    exists = conn.execute(
                        "SELECT 1 FROM raw_events WHERE url_hash=? AND ingested_at > ? LIMIT 1",
                        (uh, (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat())
                    ).fetchone()
                    if exists:
                        # log(f"[RSS] DEDUP {feed_cfg['source']} {uh}")
                        continue
                    """
                    pub_parsed = entry.get("published_parsed")
                    if pub_parsed:
                        pub_iso = datetime(*pub_parsed[:6], tzinfo=timezone.utc).isoformat()
                    else:
                        pub_iso = utcnow()

                    headline = entry.get("title", "").strip()
                    body     = re.sub(r"<[^>]+>", " ",
                                      entry.get("summary", "") or "").strip()[:500]

                    # Stage 2: content-hash dedup DISABLED
                    """
                    chash       = _content_hash(headline)
                    cutoff_2h   = (get_now_utc() - timedelta(hours=2)).isoformat()
                    if conn.execute(
                        "SELECT 1 FROM raw_events WHERE content_hash=? AND ingested_at>? LIMIT 1",
                        (chash, cutoff_2h)
                    ).fetchone():
                        continue
                    """
                    chash = _content_hash(headline)

                    event = {
                        "source":             feed_cfg["source"],
                        "headline":           headline,
                        "body":               body,
                        "url":                url,
                        "url_hash":           uh,
                        "content_hash":       chash,
                        "published_at":       pub_iso,
                        "source_credibility": feed_cfg["credibility"],
                        "event_type":         "rss",
                        "metadata":           {},
                        "ingested_at":        utcnow(),
                    }

                    # Enrich with impact metadata before storing
                    if IMPACT_AVAILABLE and _news_impact is not None:
                        try:
                            event = await _news_impact.enrich_event(event, conn)
                        except Exception:
                            pass

                    conn.execute(
                        """INSERT OR IGNORE INTO raw_events
                           (source,headline,body,url,url_hash,content_hash,published_at,
                            source_credibility,event_type,metadata,ingested_at)
                           VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                        (event["source"], event["headline"], event["body"],
                         event["url"], event["url_hash"], event.get("content_hash"),
                         event["published_at"], event["source_credibility"],
                         event["event_type"],
                         json.dumps(event["metadata"]), event["ingested_at"])
                    )
                    conn.commit()
                    await get_raw_queue().put(event)
                    new_count += 1

                if new_count:
                    log(f"[RSS] {feed_cfg['source']:14} → {new_count} new items")

            except Exception as e:
                log(f"[RSS] {feed_cfg['source']} error: {e}")

        await asyncio.sleep(RSS_INTERVAL)


# ═══════════════════════════════════════════════════════════════════════════════
#  ENGINE 1A-2 — NEWSAPI POLLER  (newsapi.org, 100 req/day free)
# ═══════════════════════════════════════════════════════════════════════════════

async def newsapi_poller(conn: sqlite3.Connection):
    """Rotate 8 Polymarket-category endpoints, one call per ~112s → ~96 req/day."""
    if not NEWSAPI_KEY:
        log("[NEWSAPI] no key — skipping")
        await asyncio.sleep(86400)
        return
    log("[NEWSAPI] poller started — 8 category endpoints")

    # TEST MODE: Only politics + geopolitics (match top_target_markets)
    # Removed: crypto, ai_tech, finance, sports, science, general
    endpoints = [
        # ── US Politics ───────────────────────────────────────────────────────────
        {"label": "politics",
         "url": "https://newsapi.org/v2/everything",
         "params": {"q": "(trump OR harris OR biden OR election OR congress OR senate OR president OR democrat OR republican) AND NOT (crypto OR bitcoin OR blockchain OR entertainment OR weather OR sports OR stock cryptocurrency)",
                    "language": "en", "sortBy": "publishedAt", "pageSize": 100}},
        # ── Geopolitics ───────────────────────────────────────────────────────────
        {"label": "geopolitics",
         "url": "https://newsapi.org/v2/everything",
         "params": {"q": "(ukraine OR russia OR china OR taiwan OR iran OR nato OR war OR ceasefire OR sanctions OR eu) AND NOT (crypto OR bitcoin OR blockchain OR entertainment OR weather OR sports)",
                    "language": "en", "sortBy": "publishedAt", "pageSize": 100}},
    ]
    ep_idx = 0
    # Stagger start — each task wakes at a different offset so all 8 don't hit at once
    await asyncio.sleep(ep_idx * 14)

    while True:
        ep = endpoints[ep_idx % len(endpoints)]
        ep_idx += 1
        try:
            async with httpx.AsyncClient(timeout=15) as client:
                r = await client.get(
                    ep["url"],
                    params={**ep["params"], "apiKey": NEWSAPI_KEY},
                )
                r.raise_for_status()
                data = r.json()

            articles = data.get("articles") or []
            new_count = 0
            for art in articles:
                url = art.get("url") or ""
                title = (art.get("title") or "").strip()
                if not title or title == "[Removed]":
                    continue
                uh = url_hash(url) if url else url_hash(title + utcnow()[:16])
                if conn.execute(
                    "SELECT 1 FROM raw_events WHERE url_hash=? AND ingested_at > ? LIMIT 1",
                        (uh, (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat())
                ).fetchone():
                    continue

                body = (art.get("description") or art.get("content") or "")[:500]
                body = re.sub(r"<[^>]+>", " ", body).strip()
                src  = (art.get("source") or {}).get("name") or "NewsAPI"
                pub  = art.get("publishedAt") or utcnow()

                # Stage 2: content-hash dedup
                chash     = _content_hash(title)
                cutoff_2h = (get_now_utc() - timedelta(hours=2)).isoformat()
                if conn.execute(
                    "SELECT 1 FROM raw_events WHERE content_hash=? AND ingested_at>? LIMIT 1",
                    (chash, cutoff_2h)
                ).fetchone():
                    continue

                event = {
                    "source":             src,
                    "headline":           title,
                    "body":               body,
                    "url":                url,
                    "url_hash":           uh,
                    "content_hash":       chash,
                    "published_at":       pub,
                    "source_credibility": 75,
                    "event_type":         "newsapi",
                    "metadata":           {"category": ep["label"]},
                    "ingested_at":        utcnow(),
                }

                if IMPACT_AVAILABLE and _news_impact is not None:
                    try:
                        event = await _news_impact.enrich_event(event, conn)
                    except Exception:
                        pass

                conn.execute(
                    """INSERT OR IGNORE INTO raw_events
                       (source,headline,body,url,url_hash,content_hash,published_at,
                        source_credibility,event_type,metadata,ingested_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                    (event["source"], event["headline"], event["body"],
                     event["url"], event["url_hash"], event.get("content_hash"),
                     event["published_at"], event["source_credibility"],
                     event["event_type"],
                     json.dumps(event["metadata"]), event["ingested_at"])
                )
                conn.commit()
                await get_raw_queue().put(event)
                new_count += 1

            if new_count:
                log(f"[NEWSAPI] {ep['label']:12} → {new_count} new articles")

        except Exception as e:
            log(f"[NEWSAPI] error ({ep['label']}): {e}")

        # TEST MODE: 60s interval (instead of 112s) for 1-hour test
        await asyncio.sleep(60)


# ═══════════════════════════════════════════════════════════════════════════════
#  ENGINE 1A-3 — NEWSDATA POLLER  (newsdata.io, 200 credits/day free)
# ═══════════════════════════════════════════════════════════════════════════════

async def newsdata_poller(conn: sqlite3.Connection):
    """Poll newsdata.io latest news every 8 min. ~180 req/day — within free limit."""
    if not NEWSDATA_KEY:
        log("[NEWSDATA] no key — skipping")
        await asyncio.sleep(86400)
        return
    log("[NEWSDATA] poller started")

    # TEST MODE: Political/Geopolitical only
    queries = [
        {"language": "en", "category": "politics"},
        {"language": "en", "category": "world"},
        {"language": "en", "q": "election trump harris biden"},
        {"language": "en", "q": "ukraine russia china iran nato"},
    ]
    q_idx = 0

    while True:
        q = queries[q_idx % len(queries)]
        q_idx += 1
        try:
            async with httpx.AsyncClient(timeout=15) as client:
                r = await client.get(
                    "https://newsdata.io/api/1/latest",
                    params={"apikey": NEWSDATA_KEY, **q},
                )
                r.raise_for_status()
                data = r.json()

            results = data.get("results") or []
            new_count = 0
            for art in results:
                url = art.get("link") or art.get("url") or ""
                title = (art.get("title") or "").strip()
                if not title:
                    continue
                uh = url_hash(url) if url else url_hash(title + utcnow()[:16])
                if conn.execute(
                    "SELECT 1 FROM raw_events WHERE url_hash=? AND ingested_at > ? LIMIT 1",
                        (uh, (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat())
                ).fetchone():
                    continue

                body = (art.get("description") or art.get("content") or "")
                body = re.sub(r"<[^>]+>", " ", body or "").strip()[:500]
                src  = art.get("source_name") or art.get("source_id") or "NewsData"
                pub  = art.get("pubDate") or utcnow()
                # newsdata pubDate format: "2024-04-25 10:00:00" → convert to ISO
                if pub and " " in pub and "T" not in pub:
                    pub = pub.replace(" ", "T") + "+00:00"

                # Stage 2: content-hash dedup
                chash     = _content_hash(title)
                cutoff_2h = (get_now_utc() - timedelta(hours=2)).isoformat()
                if conn.execute(
                    "SELECT 1 FROM raw_events WHERE content_hash=? AND ingested_at>? LIMIT 1",
                    (chash, cutoff_2h)
                ).fetchone():
                    continue

                event = {
                    "source":             src,
                    "headline":           title,
                    "body":               body,
                    "url":                url,
                    "url_hash":           uh,
                    "content_hash":       chash,
                    "published_at":       pub,
                    "source_credibility": 72,
                    "event_type":         "newsdata",
                    "metadata":           {"categories": art.get("category") or []},
                    "ingested_at":        utcnow(),
                }

                if IMPACT_AVAILABLE and _news_impact is not None:
                    try:
                        event = await _news_impact.enrich_event(event, conn)
                    except Exception:
                        pass

                conn.execute(
                    """INSERT OR IGNORE INTO raw_events
                       (source,headline,body,url,url_hash,content_hash,published_at,
                        source_credibility,event_type,metadata,ingested_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                    (event["source"], event["headline"], event["body"],
                     event["url"], event["url_hash"], event.get("content_hash"),
                     event["published_at"], event["source_credibility"],
                     event["event_type"],
                     json.dumps(event["metadata"]), event["ingested_at"])
                )
                conn.commit()
                await get_raw_queue().put(event)
                new_count += 1

            if new_count:
                log(f"[NEWSDATA] {str(q.get('category','top'))[:12]:12} → {new_count} new articles")

        except Exception as e:
            log(f"[NEWSDATA] error: {e}")

        # TEST MODE: 60s interval (instead of 480s) for 1-hour test
        await asyncio.sleep(60)


# ═══════════════════════════════════════════════════════════════════════════════
#  ENGINE 1A-2.5 — GNEWS POLLER  (GNews, high quota)
# ═══════════════════════════════════════════════════════════════════════════════

async def gnews_poller(conn: sqlite3.Connection):
    """Category-based news from GNews (business, general categories)"""
    GNEWS_KEY = os.getenv("GNEWS_API_KEY", "")
    if not GNEWS_KEY:
        log("[GNEWS] no key — skipping")
        await asyncio.sleep(86400)
        return
    log("[GNEWS] poller started")

    categories = ["business", "general"]
    cat_idx = 0

    while True:
        category = categories[cat_idx % len(categories)]
        cat_idx += 1
        try:
            async with httpx.AsyncClient(timeout=15) as client:
                r = await client.get(
                    "https://gnewsapi.com/api/search",
                    params={
                        "q": "*",  # All news
                        "category": category,
                        "lang": "en",
                        "max": 10,
                        "apikey": GNEWS_KEY,
                    }
                )
                r.raise_for_status()
                articles = r.json().get("articles") or []

            new_count = 0
            for art in articles:
                title = (art.get("title") or "").strip()
                if not title:
                    continue
                url = art.get("url") or ""
                uh = url_hash(url) if url else url_hash(title + utcnow()[:16])

                # Dedup
                if conn.execute(
                    "SELECT 1 FROM raw_events WHERE url_hash=? AND ingested_at > ? LIMIT 1",
                    (uh, (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat())
                ).fetchone():
                    continue

                body = (art.get("description") or "")[:500]
                src = art.get("source") or "GNews"
                pub = art.get("published_at") or utcnow()

                # Content dedup
                chash = _content_hash(title)
                cutoff_2h = (get_now_utc() - timedelta(hours=2)).isoformat()
                if conn.execute(
                    "SELECT 1 FROM raw_events WHERE content_hash=? AND ingested_at>? LIMIT 1",
                    (chash, cutoff_2h)
                ).fetchone():
                    continue

                event = {
                    "source": src,
                    "headline": title,
                    "body": body,
                    "url": url,
                    "url_hash": uh,
                    "content_hash": chash,
                    "published_at": pub,
                    "source_credibility": 72,
                    "event_type": "gnews",
                    "metadata": {"category": category},
                    "ingested_at": utcnow(),
                }

                if IMPACT_AVAILABLE and _news_impact is not None:
                    try:
                        event = await _news_impact.enrich_event(event, conn)
                    except Exception:
                        pass

                conn.execute(
                    """INSERT OR IGNORE INTO raw_events
                       (source,headline,body,url,url_hash,content_hash,published_at,
                        source_credibility,event_type,metadata,ingested_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                    (event["source"], event["headline"], event["body"],
                     event["url"], event["url_hash"], event.get("content_hash"),
                     event["published_at"], event["source_credibility"],
                     event["event_type"],
                     json.dumps(event["metadata"]), event["ingested_at"])
                )
                conn.commit()
                await get_raw_queue().put(event)
                new_count += 1

            if new_count:
                log(f"[GNEWS] {category:12} → {new_count} new articles")

        except Exception as e:
            log(f"[GNEWS] error: {e}")

        await asyncio.sleep(60)


# ═══════════════════════════════════════════════════════════════════════════════
#  ENGINE 1 (PRIMARY) — SERPER POLLER  (Google News via Serper, 80 req/day)
# ═══════════════════════════════════════════════════════════════════════════════

_SERPER_QUERIES = [
    # ── TEST MODE: Political/Geopolitical Only ────────────────────────────────
    "Trump Harris Biden 2028 election news",
    "US election politics Congress Senate",
    "Russia Ukraine ceasefire peace negotiations",
    "China Taiwan military conflict tensions",
    "Iran Israel Middle East diplomacy",
    "NATO EU geopolitical tensions sanctions",
    "Trump tariffs trade policy economy",
    "International relations world news",
]


async def serper_poller(conn: sqlite3.Connection):
    """Primary ingestion engine — 1 Serper query every 18 min (80/day quota).
    Rotates through 20 priority queries across Sports, Geopolitics, Crypto, Macro.
    Always fetches last-6-hours news to guarantee freshness."""
    if not SERPER_API_KEY:
        log("[SERPER] no key — skipping")
        await asyncio.sleep(86400)
        return
    log(f"[SERPER] ENGINE 1 started — {len(_SERPER_QUERIES)} queries, 1 per 18min")

    q_idx = 0
    # Stagger 90s so first Serper call doesn't collide with pipeline startup burst
    await asyncio.sleep(90)

    while True:
        query = _SERPER_QUERIES[q_idx % len(_SERPER_QUERIES)]
        q_idx += 1
        category = _infer_serper_query_category(query)
        try:
            async with httpx.AsyncClient(timeout=15) as client:
                r = await client.post(
                    "https://google.serper.dev/news",
                    headers={"X-API-KEY": SERPER_API_KEY, "Content-Type": "application/json"},
                    json={"q": query, "num": 10, "tbs": "qdr:h6"},
                )
                r.raise_for_status()
                results = r.json().get("news", [])

            new_count = 0
            for art in results:
                title = (art.get("title") or "").strip()
                if not title:
                    continue
                url  = art.get("link") or ""
                uh   = url_hash(url) if url else url_hash(title + utcnow()[:16])

                # Stage 1: url dedup
                if conn.execute(
                    "SELECT 1 FROM raw_events WHERE url_hash=? AND ingested_at > ? LIMIT 1",
                    (uh, (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat())
                ).fetchone():
                    continue

                body  = (art.get("snippet") or "")[:500]
                src   = art.get("source") or "Serper"
                pub   = _parse_serper_date(art.get("date", ""))

                # Stage 2: content-hash dedup
                chash    = _content_hash(title)
                cutoff_2h = (get_now_utc() - timedelta(hours=2)).isoformat()
                if conn.execute(
                    "SELECT 1 FROM raw_events WHERE content_hash=? AND ingested_at>? LIMIT 1",
                    (chash, cutoff_2h)
                ).fetchone():
                    continue

                event = {
                    "source":             src,
                    "headline":           title,
                    "body":               body,
                    "url":                url,
                    "url_hash":           uh,
                    "content_hash":       chash,
                    "published_at":       pub,
                    "source_credibility": 82,
                    "event_type":         "serper",
                    "metadata":           {"category": category, "query": query[:80]},
                    "ingested_at":        utcnow(),
                }

                if IMPACT_AVAILABLE and _news_impact is not None:
                    try:
                        event = await _news_impact.enrich_event(event, conn)
                    except Exception:
                        pass

                conn.execute(
                    """INSERT OR IGNORE INTO raw_events
                       (source,headline,body,url,url_hash,content_hash,published_at,
                        source_credibility,event_type,metadata,ingested_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                    (event["source"], event["headline"], event["body"],
                     event["url"], event["url_hash"], event.get("content_hash"),
                     event["published_at"], event["source_credibility"],
                     event["event_type"],
                     json.dumps(event["metadata"]), event["ingested_at"])
                )
                conn.commit()
                await get_raw_queue().put(event)
                new_count += 1

            if new_count:
                log(f"[SERPER] {(category or 'general'):12} → {new_count} new  q='{query[:50]}'")

        except Exception as e:
            log(f"[SERPER] error: {e}")

        # 1080s = 18 min → 80 req/day (quota ceiling)
        await asyncio.sleep(1080)


# ═══════════════════════════════════════════════════════════════════════════════
#  ENGINE 1A-3.5 — MARKET-SPECIFIC NEWS SEARCHER (1 market per second)
# ═══════════════════════════════════════════════════════════════════════════════

async def market_specific_news_poller(conn: sqlite3.Connection):
    """
    HIGH-FREQUENCY MARKET-SPECIFIC NEWS.
    Cycles through top 178 markets one per second.
    Each market searched 60 times/hour = never miss breaking news.
    """
    if not NEWSAPI_KEY:
        log("[MARKET] no NewsAPI key — skipping")
        await asyncio.sleep(86400)
        return

    log("[MARKET] market-specific news poller started")

    # Fetch market keywords (extracted from question titles)
    def get_market_keywords(conn):
        """Load market queries from top_target_markets"""
        try:
            rows = conn.execute(
                "SELECT id, question FROM top_target_markets ORDER BY volume DESC"
            ).fetchall()
        except Exception as e:
            log(f"[MARKET] error fetching markets: {e}")
            return []

        keywords = []
        for row in rows:
            q = row[1].lower()
            # Extract primary keyword from market question
            if "trump" in q:
                keywords.append(("Trump", row[0]))
            elif "harris" in q or "kamala" in q:
                keywords.append(("Harris", row[0]))
            elif "biden" in q or "joe" in q:
                keywords.append(("Biden", row[0]))
            elif "russia" in q or "ukraine" in q:
                keywords.append(("Russia Ukraine", row[0]))
            elif "israel" in q or "iran" in q or "hamas" in q or "gaza" in q:
                keywords.append(("Israel Iran", row[0]))
            elif "china" in q or "taiwan" in q:
                keywords.append(("China Taiwan", row[0]))
            elif "nato" in q or "eu" in q or "europe" in q:
                keywords.append(("NATO EU", row[0]))
            elif "ceasefire" in q or "peace" in q:
                keywords.append(("Ceasefire", row[0]))
            elif "election" in q or "2028" in q or "2024" in q:
                keywords.append(("Election", row[0]))

        return keywords[:178]  # Cap at 178

    market_keywords = get_market_keywords(conn)
    log(f"[MARKET] loaded {len(market_keywords)} market keywords")

    if not market_keywords:
        log("[MARKET] no keywords found — skipping")
        await asyncio.sleep(86400)
        return

    m_idx = 0
    await asyncio.sleep(5)  # Quick startup for testing

    while True:
        keyword, market_id = market_keywords[m_idx % len(market_keywords)]
        m_idx += 1

        try:
            # Search NewsAPI for THIS market's latest news
            async with httpx.AsyncClient(timeout=15) as client:
                r = await client.get(
                    "https://newsapi.org/v2/everything",
                    params={
                        "q": keyword,
                        "language": "en",
                        "sortBy": "publishedAt",  # NEWEST FIRST
                        "pageSize": 5,
                        "apiKey": NEWSAPI_KEY,
                    }
                )
                r.raise_for_status()
                articles = r.json().get("articles") or []

            # Process each article found for this market
            for art in articles:
                title = (art.get("title") or "").strip()
                if not title or title == "[Removed]":
                    continue

                url = art.get("url") or ""
                uh = url_hash(url) if url else url_hash(title + utcnow()[:16])

                # Dedup check
                if conn.execute(
                    "SELECT 1 FROM raw_events WHERE url_hash=? AND ingested_at > ? LIMIT 1",
                    (uh, (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat())
                ).fetchone():
                    continue

                body = (art.get("description") or "")[:500]
                src = (art.get("source") or {}).get("name") or "NewsAPI"
                pub = art.get("publishedAt") or utcnow()

                # Content dedup
                chash = _content_hash(title)
                cutoff_2h = (get_now_utc() - timedelta(hours=2)).isoformat()
                if conn.execute(
                    "SELECT 1 FROM raw_events WHERE content_hash=? AND ingested_at>? LIMIT 1",
                    (chash, cutoff_2h)
                ).fetchone():
                    continue

                event = {
                    "source": src,
                    "headline": title,
                    "body": body,
                    "url": url,
                    "url_hash": uh,
                    "content_hash": chash,
                    "published_at": pub,
                    "source_credibility": 75,
                    "event_type": "market_search",
                    "metadata": {"market_id": market_id, "keyword": keyword},
                    "ingested_at": utcnow(),
                }

                # Enrich with impact if available
                if IMPACT_AVAILABLE and _news_impact is not None:
                    try:
                        event = await _news_impact.enrich_event(event, conn)
                    except Exception:
                        pass

                conn.execute(
                    """INSERT OR IGNORE INTO raw_events
                       (source,headline,body,url,url_hash,content_hash,published_at,
                        source_credibility,event_type,metadata,ingested_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                    (event["source"], event["headline"], event["body"],
                     event["url"], event["url_hash"], event.get("content_hash"),
                     event["published_at"], event["source_credibility"],
                     event["event_type"],
                     json.dumps(event["metadata"]), event["ingested_at"])
                )
                conn.commit()
                await get_raw_queue().put(event)
                log(f"[MARKET] {keyword:20} → {title[:60]}")

        except Exception as e:
            log(f"[MARKET] {keyword} error: {e}")

        # Next market in 1 second
        await asyncio.sleep(1)


# ═══════════════════════════════════════════════════════════════════════════════
#  ENGINE 1A-4 — SOCIAL FEED POLLER  (Truth Social + Nitter RSS)
# ═══════════════════════════════════════════════════════════════════════════════

_NITTER_HANDLES = [
    {"handle": "elonmusk",       "credibility": 82},
    {"handle": "federalreserve", "credibility": 92},
    {"handle": "sec_gov",        "credibility": 90},
    {"handle": "potus",          "credibility": 88},
]
_TRUTH_SOCIAL_RSS = "https://truthsocial.com/@realDonaldTrump/feed"
_NITTER_BASE      = "https://nitter.privacydev.net/{handle}/rss"


async def social_feed_poller(conn: sqlite3.Connection):
    """
    Truth Social RSS every 15s.
    Nitter RSS for @elonmusk/@federalreserve/@sec_gov/@potus every 30s.
    Tracks crowd_velocity (posts/5min) per handle in _social_seen.
    """
    log("[SOCIAL] social feed poller started")
    nitter_tick = 0

    while True:
        now_ts = _time.time()

        # ── Truth Social (every 15s) ──────────────────────────────────────────
        try:
            async with httpx.AsyncClient(timeout=10, follow_redirects=True) as client:
                r = await client.get(_TRUTH_SOCIAL_RSS,
                                     headers={"User-Agent": "PolySignal/1.0"})
                r.raise_for_status()
            feed = feedparser.parse(r.text)
            for entry in feed.entries[:10]:
                post_id  = entry.get("id") or entry.get("link") or ""
                headline = (entry.get("title") or entry.get("summary") or "").strip()[:300]
                if not headline or not post_id:
                    continue
                uh    = url_hash(post_id)
                chash = _content_hash(headline)
                if conn.execute(
                    "SELECT 1 FROM raw_events WHERE url_hash=? AND ingested_at > ? LIMIT 1",
                        (uh, (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat())
                ).fetchone():
                    continue
                cutoff_2h = (get_now_utc() - timedelta(hours=2)).isoformat()
                if conn.execute(
                    "SELECT 1 FROM raw_events WHERE content_hash=? AND ingested_at>? LIMIT 1",
                    (chash, cutoff_2h)
                ).fetchone():
                    continue

                # Crowd velocity: posts in last 5min from this handle
                key = "trump_truth"
                seen = _social_seen.setdefault(key, [])
                seen.append(now_ts)
                seen[:] = [t for t in seen if now_ts - t < 300]
                crowd_vel = len(seen)

                pub_raw = entry.get("published") or entry.get("updated") or utcnow()
                event = {
                    "source":             "TruthSocial/@realDonaldTrump",
                    "headline":           headline,
                    "body":               "",
                    "url":                entry.get("link") or "",
                    "url_hash":           uh,
                    "content_hash":       chash,
                    "published_at":       pub_raw,
                    "source_credibility": 88,
                    "event_type":         "social",
                    "metadata":           {
                        "handle":         "realDonaldTrump",
                        "platform":       "truth_social",
                        "crowd_velocity": crowd_vel,
                    },
                    "ingested_at":        utcnow(),
                }

                if IMPACT_AVAILABLE and _news_impact is not None:
                    try:
                        event = await _news_impact.enrich_event(event, conn)
                    except Exception:
                        pass

                conn.execute(
                    """INSERT OR IGNORE INTO raw_events
                       (source,headline,body,url,url_hash,content_hash,published_at,
                        source_credibility,event_type,metadata,ingested_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                    (event["source"], event["headline"], event["body"],
                     event["url"], event["url_hash"], event.get("content_hash"),
                     event["published_at"], event["source_credibility"],
                     event["event_type"],
                     json.dumps(event["metadata"]), event["ingested_at"])
                )
                conn.commit()
                await get_raw_queue().put(event)
                log(f"[SOCIAL] TruthSocial → vel={crowd_vel}/5min: {headline[:60]}")

        except Exception as e:
            log(f"[SOCIAL] TruthSocial error: {e}")

        # ── Nitter RSS (every 30s — alternate ticks) ──────────────────────────
        if nitter_tick % 2 == 0:
            for cfg in _NITTER_HANDLES:
                handle = cfg["handle"]
                try:
                    url_feed = _NITTER_BASE.format(handle=handle)
                    async with httpx.AsyncClient(timeout=10, follow_redirects=True) as client:
                        r = await client.get(url_feed,
                                             headers={"User-Agent": "PolySignal/1.0"})
                        r.raise_for_status()
                    feed = feedparser.parse(r.text)
                    for entry in feed.entries[:5]:
                        post_id  = entry.get("id") or entry.get("link") or ""
                        headline = (entry.get("title") or entry.get("summary") or "").strip()[:300]
                        if not headline or not post_id:
                            continue
                        uh    = url_hash(post_id)
                        chash = _content_hash(headline)
                        if conn.execute(
                            "SELECT 1 FROM raw_events WHERE url_hash=? AND ingested_at > ? LIMIT 1",
                        (uh, (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat())
                        ).fetchone():
                            continue
                        cutoff_2h = (get_now_utc() - timedelta(hours=2)).isoformat()
                        if conn.execute(
                            "SELECT 1 FROM raw_events WHERE content_hash=? AND ingested_at>? LIMIT 1",
                            (chash, cutoff_2h)
                        ).fetchone():
                            continue

                        key  = handle
                        seen = _social_seen.setdefault(key, [])
                        seen.append(now_ts)
                        seen[:] = [t for t in seen if now_ts - t < 300]
                        crowd_vel = len(seen)

                        pub_raw = entry.get("published") or entry.get("updated") or utcnow()
                        event = {
                            "source":             f"Twitter/@{handle}",
                            "headline":           headline,
                            "body":               "",
                            "url":                entry.get("link") or "",
                            "url_hash":           uh,
                            "content_hash":       chash,
                            "published_at":       pub_raw,
                            "source_credibility": cfg["credibility"],
                            "event_type":         "social",
                            "metadata":           {
                                "handle":         handle,
                                "platform":       "twitter",
                                "crowd_velocity": crowd_vel,
                            },
                            "ingested_at":        utcnow(),
                        }

                        if IMPACT_AVAILABLE and _news_impact is not None:
                            try:
                                event = await _news_impact.enrich_event(event, conn)
                            except Exception:
                                pass

                        conn.execute(
                            """INSERT OR IGNORE INTO raw_events
                               (source,headline,body,url,url_hash,content_hash,published_at,
                                source_credibility,event_type,metadata,ingested_at)
                               VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                            (event["source"], event["headline"], event["body"],
                             event["url"], event["url_hash"], event.get("content_hash"),
                             event["published_at"], event["source_credibility"],
                             event["event_type"],
                             json.dumps(event["metadata"]), event["ingested_at"])
                        )
                        conn.commit()
                        await get_raw_queue().put(event)
                        log(f"[SOCIAL] @{handle} vel={crowd_vel}/5min: {headline[:60]}")

                except Exception as e:
                    log(f"[SOCIAL] Nitter @{handle} error: {e}")

        nitter_tick += 1
        await asyncio.sleep(15)


# ═══════════════════════════════════════════════════════════════════════════════
#  ENGINE 1B — WEATHER POLLER  (open-meteo, free, global)
# ═══════════════════════════════════════════════════════════════════════════════

async def weather_poller(conn: sqlite3.Connection):
    """
    Every 15 min: for each city found in weather market questions,
    fetch hourly forecast. If forecast is highly confident (narrow range,
    close to resolution), emit a weather signal into the queue.
    """
    log("[WX] weather poller started")
    await asyncio.sleep(30)   # give DB time to load markets

    while True:
        try:
            rows = conn.execute(
                "SELECT id, question, yes_price, no_price, hours_to_close, slug "
                "FROM markets WHERE active=1 AND is_dominating=1 AND category='Weather' AND hours_to_close > 0"
            ).fetchall()

            city_to_markets: dict[str, list] = {}
            for row in rows:
                q = (row["question"] or "").lower()
                for city, coords in CITY_COORDS.items():
                    if city in q:
                        city_to_markets.setdefault(city, []).append(dict(row))

            fetched = 0
            async with httpx.AsyncClient(timeout=15) as client:
                for city, mkts in city_to_markets.items():
                    lat, lon = CITY_COORDS[city]
                    try:
                        r = await client.get(
                            "https://api.open-meteo.com/v1/forecast",
                            params={
                                "latitude":  lat, "longitude": lon,
                                "hourly":    "temperature_2m,precipitation_probability,wind_speed_10m",
                                "forecast_days": 2, "timezone": "auto",
                            }
                        )
                        r.raise_for_status()
                        wx = r.json()
                        hours   = wx["hourly"]["time"]
                        temps   = wx["hourly"]["temperature_2m"]
                        precips = wx["hourly"]["precipitation_probability"]
                        winds   = wx["hourly"]["wind_speed_10m"]

                        # Take the next 6-hour window avg
                        next6_temps   = temps[:6]
                        next6_precip  = precips[:6]
                        avg_temp      = sum(next6_temps) / len(next6_temps)
                        max_precip    = max(next6_precip)
                        temp_variance = max(next6_temps) - min(next6_temps)

                        # Confidence window: tight temp range + close to resolution
                        for mkt in mkts:
                            h_close = mkt["hours_to_close"] or 99
                            # Only actionable in the 12h window before resolution
                            if h_close > 12: continue

                            # Parse target temp from question (e.g. "above 25°C", "exceed 80°F")
                            temp_match = re.search(r'(\d{1,3})\s*°([CF])', mkt["question"])
                            if not temp_match: continue
                            target_val  = float(temp_match.group(1))
                            temp_unit   = temp_match.group(2)
                            if temp_unit == "F":
                                target_c = (target_val - 32) * 5 / 9
                            else:
                                target_c = target_val

                            margin = avg_temp - target_c
                            conf_score = max(0, 100 - abs(margin) * 8 - temp_variance * 5)

                            if conf_score < 60: continue   # not confident enough

                            direction = "SUPPORTS_YES" if margin > 0 else "SUPPORTS_NO"
                            headline  = (
                                f"[WEATHER] {city.title()}: forecast {avg_temp:.1f}°C "
                                f"(target {target_c:.1f}°C), {h_close:.1f}h until resolution. "
                                f"Precipitation prob: {max_precip}%"
                            )
                            uh = url_hash(f"wx_{city}_{mkt['id']}_{utcnow()[:13]}")
                            exists = conn.execute(
                                "SELECT 1 FROM raw_events WHERE url_hash=? AND ingested_at > ? LIMIT 1",
                        (uh, (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat())
                            ).fetchone()
                            if exists: continue

                            meta = {
                                "city": city, "lat": lat, "lon": lon,
                                "forecast_temp_c": round(avg_temp, 1),
                                "target_temp_c":   round(target_c, 1),
                                "precip_pct":      max_precip,
                                "temp_variance":   round(temp_variance, 1),
                                "confidence":      round(conf_score, 1),
                                "market_id":       mkt["id"],
                                "h_close":         h_close,
                                "inferred_category": "Weather",
                            }
                            conn.execute(
                                """INSERT OR IGNORE INTO raw_events
                                   (source,headline,body,url,url_hash,published_at,
                                    source_credibility,event_type,metadata,ingested_at)
                                   VALUES (?,?,?,?,?,?,?,?,?,?)""",
                                ("NWS/OpenMeteo", headline, "", "", uh, utcnow(),
                                 98, "weather", json.dumps(meta), utcnow())
                            )
                            conn.commit()

                            event = {
                                "source": "NWS/OpenMeteo", "headline": headline,
                                "body": "", "url": "", "url_hash": uh,
                                "published_at": utcnow(),
                                "source_credibility": 98, "event_type": "weather",
                                "metadata": meta, "ingested_at": utcnow(),
                            }
                            await get_raw_queue().put(event)
                            fetched += 1

                        await asyncio.sleep(0.2)   # rate-limit open-meteo

                    except Exception as e:
                        log(f"[WX] {city}: {e}")

            if fetched:
                log(f"[WX] {fetched} weather signals queued across {len(city_to_markets)} cities")

        except Exception as e:
            log(f"[WX] outer error: {e}")

        await asyncio.sleep(WEATHER_INTERVAL)


# ═══════════════════════════════════════════════════════════════════════════════
#  ENGINE 1C — PRICE SHOCK DETECTOR
# ═══════════════════════════════════════════════════════════════════════════════

async def price_shock_detector(conn: sqlite3.Connection):
    """
    Every 30s: query all active market prices from DB.
    Compare to rolling 5-min history. Emit if >5¢ move in <5 min.
    """
    log("[SHOCK] price shock detector started")

    while True:
        try:
            rows = conn.execute(
                "SELECT id, question, yes_price, category, slug, hours_to_close "
                "FROM markets WHERE active=1 AND is_dominating=1 AND yes_price IS NOT NULL"
            ).fetchall()

            now_ts = _time.time()
            shocks = []
            for row in rows:
                mid   = row["id"]
                price = row["yes_price"]
                hist  = _price_memory.get(mid, [])

                # Prune history > 5 min old
                hist = [(p, t) for p, t in hist if now_ts - t < 300]

                if hist:
                    oldest_price = hist[0][0]
                    signed_delta = price - oldest_price  # signed: positive=rose, negative=fell
                    if abs(signed_delta) >= 0.05:    # 5¢ threshold
                        shocks.append({
                            "market":      dict(row),
                            "prev":        oldest_price,
                            "curr":        price,
                            "signed_delta": round(signed_delta, 4),
                            "window_min":  round((now_ts - hist[0][1]) / 60, 1),
                        })

                hist.append((price, now_ts))
                _price_memory[mid] = hist[-10:]   # keep last 10 readings

            for shock in shocks:
                mkt          = shock["market"]
                signed_delta = shock["signed_delta"]  # signed float
                direction    = "SUPPORTS_YES" if signed_delta > 0 else "SUPPORTS_NO"
                shock_now    = get_now_utc().isoformat()
                headline     = (
                    f"[PRICE SHOCK] {mkt['question'][:80]} — "
                    f"{'ROSE' if signed_delta > 0 else 'FELL'} {abs(signed_delta)*100:.1f}¢ "
                    f"in {shock['window_min']:.0f}min "
                    f"({shock['prev']*100:.0f}¢ → {shock['curr']*100:.0f}¢)"
                )
                uh = url_hash(f"shock_{mkt['id']}_{utcnow()[:16]}")
                exists = conn.execute(
                    "SELECT 1 FROM raw_events WHERE url_hash=? AND ingested_at > ? LIMIT 1",
                        (uh, (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat())
                ).fetchone()
                if exists: continue

                meta = {
                    "market_id":         mkt["id"],
                    "prev_price":        shock["prev"],
                    "curr_price":        shock["curr"],
                    "signed_delta_cents": round(signed_delta * 100, 4),  # signed
                    "window_min":        shock["window_min"],
                    "shock_detected_at": shock_now,
                    "inferred_category": mkt.get("category", "Other"),
                }
                conn.execute(
                    """INSERT OR IGNORE INTO raw_events
                       (source,headline,body,url,url_hash,published_at,
                        source_credibility,event_type,metadata,ingested_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?)""",
                    ("CLOB", headline, "", "", uh, utcnow(),
                     85, "price_shock", json.dumps(meta), utcnow())
                )
                conn.commit()

                event = {
                    "source": "CLOB", "headline": headline, "body": "",
                    "url": "", "url_hash": uh, "published_at": utcnow(),
                    "source_credibility": 85, "event_type": "price_shock",
                    "metadata": meta, "ingested_at": utcnow(),
                }
                await get_raw_queue().put(event)
                log(f"[SHOCK] {signed_delta*100:+.1f}¢ ({'ROSE' if signed_delta>0 else 'FELL'}) on '{mkt['question'][:50]}'")

        except Exception as e:
            log(f"[SHOCK] error: {e}")

        await asyncio.sleep(PRICE_INTERVAL)


# ═══════════════════════════════════════════════════════════════════════════════
#  ENGINE 1D — KALSHI CROSS-MARKET WATCHER
# ═══════════════════════════════════════════════════════════════════════════════

async def kalshi_watcher(conn: sqlite3.Connection):
    """
    Every 60s: fetch open Kalshi markets, fuzzy-match titles against
    Polymarket questions. Emit arb signal if price diverges > 8¢.
    """
    log("[KALSHI] watcher started")
    await asyncio.sleep(15)

    while True:
        try:
            async with httpx.AsyncClient(timeout=15, follow_redirects=True) as client:
                r = await client.get(
                    "https://trading-api.kalshi.com/trade-api/v2/markets",
                    params={"limit": 200, "status": "open"},
                    headers={"Accept": "application/json"},
                )
                r.raise_for_status()
                kalshi_markets = r.json().get("markets", [])

            pm_rows = conn.execute(
                "SELECT id, question, yes_price, slug FROM markets "
                "WHERE active=1 AND is_dominating=1 AND yes_price IS NOT NULL"
            ).fetchall()
            pm_markets = [dict(r) for r in pm_rows]

            arb_count = 0
            for km in kalshi_markets:
                k_title = (km.get("title") or km.get("subtitle") or "").lower()
                k_yes   = (km.get("yes_bid") or km.get("last_price") or 0) / 100
                if not k_title or k_yes <= 0: continue

                # Fuzzy-match against Polymarket questions
                best_pm, best_score = None, 0
                k_tokens = set(re.findall(r'\b\w{4,}\b', k_title))
                for pm in pm_markets:
                    q_tokens = set(re.findall(r'\b\w{4,}\b',
                                              (pm["question"] or "").lower()))
                    overlap = len(k_tokens & q_tokens)
                    union   = len(k_tokens | q_tokens)
                    jaccard = overlap / union if union else 0
                    if jaccard > best_score:
                        best_score, best_pm = jaccard, pm

                if best_score < 0.25 or best_pm is None: continue   # no match
                pm_yes = best_pm["yes_price"]
                spread = abs(k_yes - pm_yes)
                if spread < 0.08: continue   # < 8¢ → not worth it

                direction = "SUPPORTS_YES" if k_yes > pm_yes else "SUPPORTS_NO"
                headline  = (
                    f"[ARB] Kalshi {k_yes*100:.0f}¢ vs Polymarket {pm_yes*100:.0f}¢ "
                    f"({spread*100:+.1f}¢ gap) — {best_pm['question'][:70]}"
                )
                uh = url_hash(f"kalshi_{km.get('ticker','x')}_{best_pm['id']}_{utcnow()[:16]}")
                exists = conn.execute(
                    "SELECT 1 FROM raw_events WHERE url_hash=? AND ingested_at > ? LIMIT 1",
                        (uh, (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat())
                ).fetchone()
                if exists: continue

                meta = {
                    "kalshi_ticker":   km.get("ticker"),
                    "kalshi_price":    k_yes,
                    "pm_price":        pm_yes,
                    "spread_cents":    round(spread * 100, 1),
                    "jaccard":         round(best_score, 3),
                    "pm_market_id":    best_pm["id"],
                    "inferred_category": "Other",
                }
                conn.execute(
                    """INSERT OR IGNORE INTO raw_events
                       (source,headline,body,url,url_hash,published_at,
                        source_credibility,event_type,metadata,ingested_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?)""",
                    ("Kalshi", headline, "", "", uh, utcnow(),
                     88, "kalshi_arb", json.dumps(meta), utcnow())
                )
                conn.commit()

                event = {
                    "source": "Kalshi", "headline": headline, "body": "",
                    "url": "", "url_hash": uh, "published_at": utcnow(),
                    "source_credibility": 88, "event_type": "kalshi_arb",
                    "metadata": meta, "ingested_at": utcnow(),
                }
                await get_raw_queue().put(event)
                arb_count += 1

            if arb_count:
                log(f"[KALSHI] {arb_count} arb signals queued")

        except Exception as e:
            log(f"[KALSHI] error: {e}")

        await asyncio.sleep(KALSHI_INTERVAL)


# ═══════════════════════════════════════════════════════════════════════════════
#  SIGNAL VALIDATION GATE
# ═══════════════════════════════════════════════════════════════════════════════

def validate_signal(sig: dict, market: dict) -> tuple[bool, str]:
    """13-check gate. Every signal must pass before being written to DB."""
    h_close  = float(market.get("hours_to_close") or 0)
    edge_c   = float(sig.get("edge_estimate_cents") or 0)

    # Check 0 — fully-priced markets: no edge possible
    yes_p = market.get("yes_price") or 0.5
    if yes_p >= 0.97 or yes_p <= 0.03:
        return False, "FULLY_PRICED"

    # Check 1 — market expired
    if h_close <= 0:
        return False, "EXPIRED"

    # Check 1b — GHOST TRADE LOCK: verify market isn't closed based on when
    # hours_to_close was last recorded. Catches stale DB values on resolved markets.
    # NULL updated_at: block ONLY if hours_to_close < 24 (ghost risk window).
    # Markets 24h+ out cannot be ghost trades even with a stale timestamp.
    updated_at_str = market.get("hours_to_close_updated_at")
    if not updated_at_str:
        if h_close < 24:
            return False, "GHOST_TRADE_NO_TIMESTAMP"
        # else: long-dated market, NULL timestamp is safe — trust hours_to_close
    else:
        upd = parse_to_utc(updated_at_str)
        if upd:
            actual_close_utc = upd + timedelta(hours=h_close)
            if actual_close_utc <= get_now_utc():
                return False, "GHOST_TRADE"

    # Check 2 — market closed/inactive
    if not market.get("active", True):
        return False, "CLOSED"

    # Check 3 — confidence floor
    if sig.get("confidence", 0) < 52:
        return False, "LOW_CONF"

    # Check 4 — EDGE BAR: minimum 3¢ to clear fees + spread cost.
    # At Polymarket's 2% fee, a 1.8¢ edge on a 50¢ market is net-negative EV.
    if edge_c < 3.0:
        return False, "EDGE_TOO_SMALL"

    # Check 4b — CAPITAL ROT: long-duration markets require 10¢+ edge to justify
    # capital lock-up. A 4¢ edge over 60 days = 24% annualised — unacceptable
    # given short-duration alternatives in the same pipeline.
    if h_close > 60 * 24 and edge_c < 10.0:
        return False, "CAPITAL_ROT"

    # Check 5 — valid direction
    if sig.get("trade") not in ("YES", "NO"):
        return False, "BAD_DIR"

    # Check 6 — minimum liquidity
    if (market.get("liquidity") or 0) < 50:
        return False, "ILLIQUID"

    # Check 7 — SPREAD GATE: >5¢ spread means you pay 2.5¢+ in slippage before
    # the market moves at all, destroying any sub-5¢ edge immediately.
    if (market.get("spread") or 0) > 0.05:
        return False, "WIDE_SPREAD"

    # Check 8 — research block required
    if not sig.get("research_block_fetched"):
        return False, "NO_RESEARCH"

    # Check 9 — live context required for sports/weather
    if market.get("needs_live_context") and not sig.get("live_context_fetched"):
        return False, "NO_LIVE_CTX"

    # Check 10 — newest source within category max age
    max_age = MAX_NEWS_AGE_MINUTES.get(market.get("category", "Other"), 180)
    if (sig.get("newest_source_age_minutes") or 999) > max_age:
        return False, "NEWS_TOO_OLD"

    return True, "OK"


def calculate_slippage_adjusted_edge(
    market_depth: Optional[dict],
    base_edge_cents: float,
    trade_direction: str,
    current_price: float,
    target_size_dollars: float = 500.0,
    fee_pct: float = 0.02,
    min_viable_edge_cents: float = 2.0,
) -> tuple[float, float]:
    """
    Simulate sweeping the order book and return (slippage_adjusted_edge_cents, max_safe_size_dollars).

    slippage_adjusted_edge_cents: base_edge minus market-impact slippage minus fees.
    max_safe_size_dollars: max position we can take before net edge < min_viable_edge_cents.

    market_depth format (from Polymarket CLOB API):
      {"asks": [{"price": 0.62, "size": 150}, ...],   # for YES buys
       "bids": [{"price": 0.61, "size": 200}, ...]}   # for NO buys (inverted)
    Levels are sorted asks ascending, bids descending.

    If market_depth is None or empty, applies a conservative penalty:
      1¢ slippage per $100 of trade size + 2% fee.
    """
    FEE_CENTS_PER_DOLLAR = fee_pct * 100  # fee as cents per dollar of notional

    # Conservative fallback: no order book data available.
    # Polymarket CLOB is a real limit-order book: for liquid markets ($5K+ liquidity),
    # a $500 order typically moves price 0.1-0.5¢. We use 0.3¢/$100 as a cautious
    # estimate (vs 1¢/$100 for a thin traditional exchange).
    if not market_depth:
        slippage_cents = (target_size_dollars / 100) * 0.3    # 0.3¢ per $100 traded
        fee_cents      = current_price * FEE_CENTS_PER_DOLLAR  # fee on entry price
        adj_edge = base_edge_cents - slippage_cents - fee_cents

        # Max size before slippage + fee destroys edge down to min_viable_edge_cents
        slippage_rate  = 0.3 / 100.0                           # ¢ per dollar
        edge_budget    = base_edge_cents - fee_cents - min_viable_edge_cents
        max_size       = max(0.0, edge_budget / slippage_rate) if slippage_rate > 0 else 0.0
        return round(adj_edge, 3), round(min(max_size, target_size_dollars), 2)

    # Select the correct side: YES buy → sweep asks; NO buy → sweep bids (inverted)
    # float() cast is mandatory — Polymarket CLOB returns prices as strings ("0.45").
    if trade_direction == "YES":
        levels = sorted(market_depth.get("asks", []), key=lambda x: float(x["price"]))
    else:
        levels = sorted(market_depth.get("bids", []), key=lambda x: -float(x["price"]))

    if not levels:
        # No levels available — apply conservative fallback
        return calculate_slippage_adjusted_edge(
            None, base_edge_cents, trade_direction,
            current_price, target_size_dollars, fee_pct, min_viable_edge_cents
        )

    # Sweep levels, tracking weighted average fill price
    dollars_filled   = 0.0
    notional_sum     = 0.0   # sum of (price × dollars_at_level)
    max_safe_dollars = 0.0

    for level in levels:
        level_price   = float(level["price"])
        level_dollars = float(level["size"])   # CLOB size is in USDC on Polymarket

        # How much we fill at this level
        fill_at_level = min(level_dollars, target_size_dollars - dollars_filled)
        dollars_filled += fill_at_level
        notional_sum   += level_price * fill_at_level

        # Running slippage cost at this fill level
        avg_fill_price     = notional_sum / dollars_filled
        slippage_cents     = abs(avg_fill_price - current_price) * 100
        fee_cents          = avg_fill_price * FEE_CENTS_PER_DOLLAR
        running_adj_edge   = base_edge_cents - slippage_cents - fee_cents

        if running_adj_edge >= min_viable_edge_cents:
            max_safe_dollars = dollars_filled

        if dollars_filled >= target_size_dollars:
            break

    # Final adjusted edge at target_size (or what was available)
    if dollars_filled == 0:
        return 0.0, 0.0

    avg_fill_price = notional_sum / dollars_filled
    slippage_cents = abs(avg_fill_price - current_price) * 100
    fee_cents      = avg_fill_price * FEE_CENTS_PER_DOLLAR
    adj_edge       = base_edge_cents - slippage_cents - fee_cents

    return round(adj_edge, 3), round(max_safe_dollars, 2)


# ─── Polymarket CLOB order-book helpers (used by aggregator SAE check) ────────

_GAMMA_API   = "https://gamma-api.polymarket.com/markets"
_CLOB_API    = "https://clob.polymarket.com/order-book"

async def _fetch_yes_token_id(market_id: str, client: httpx.AsyncClient) -> Optional[str]:
    """
    Resolve market_id → YES clob token_id via Gamma API.
    Result is cached in _market_token_cache for the lifetime of the process.
    Returns None on failure (caller falls back to conservative SAE estimate).
    """
    global _market_token_cache
    if market_id in _market_token_cache:
        return _market_token_cache[market_id]
    try:
        r = await client.get(_GAMMA_API, params={"id": market_id}, timeout=5)
        r.raise_for_status()
        data = r.json()
        markets_list = data if isinstance(data, list) else [data]
        if not markets_list:
            return None
        token_ids = markets_list[0].get("clobTokenIds") or []
        if not token_ids:
            return None
        yes_token = str(token_ids[0])
        _market_token_cache[market_id] = yes_token
        return yes_token
    except Exception:
        return None


async def _fetch_market_depth(market_id: str, client: httpx.AsyncClient) -> Optional[dict]:
    """
    Fetch live order book from Polymarket CLOB for a given market.
    Returns {"bids": [...], "asks": [...]} or None on failure.
    Each level: {"price": "0.62", "size": "150.0"} (strings — SAE converts to float).
    """
    token_id = await _fetch_yes_token_id(market_id, client)
    if not token_id:
        return None
    try:
        r = await client.get(_CLOB_API, params={"token_id": token_id}, timeout=5)
        r.raise_for_status()
        data = r.json()
        if "asks" in data or "bids" in data:
            return data
        return None
    except Exception:
        return None


# ═══════════════════════════════════════════════════════════════════════════════
#  DEEP RESEARCH LAYER — build_research_block()
# ═══════════════════════════════════════════════════════════════════════════════

_COIN_IDS = {
    "BTC": "bitcoin", "ETH": "ethereum", "SOL": "solana", "XRP": "ripple",
    "BNB": "binancecoin", "ADA": "cardano", "DOGE": "dogecoin", "AVAX": "avalanche-2",
    "MATIC": "matic-network", "LINK": "chainlink",
}

async def _fetch_crypto_context(market: dict, entities: dict,
                                 now_utc: datetime) -> dict:
    """CoinGecko price + 24h change + Fear & Greed index."""
    live: dict = {"fetched_at_utc": now_utc.isoformat(), "age_seconds": 0}
    data_points: dict = {}
    # Detect which coin is relevant
    tickers = entities.get("crypto", [])
    q_lower = (market.get("question") or "").lower()
    coin_id = None
    for ticker in tickers:
        if ticker in _COIN_IDS and _COIN_IDS[ticker].split("-")[0] in q_lower:
            coin_id = _COIN_IDS[ticker]
            break
    if not coin_id:
        for ticker, cid in _COIN_IDS.items():
            if cid.split("-")[0] in q_lower:
                coin_id = cid
                break
    if not coin_id:
        coin_id = "bitcoin"  # fallback

    fetch_ts = now_utc  # fallback if fetch fails entirely
    try:
        async with httpx.AsyncClient(timeout=8) as client:
            cg_resp, fg_resp = await asyncio.gather(
                client.get("https://api.coingecko.com/api/v3/simple/price", params={
                    "ids": coin_id, "vs_currencies": "usd",
                    "include_24hr_change": "true", "include_24hr_vol": "true",
                }),
                client.get("https://api.alternative.me/fng/?limit=1"),
                return_exceptions=True,
            )
        fetch_ts = get_now_utc()  # captured AFTER gather completes
        if not isinstance(cg_resp, Exception):
            cg_resp.raise_for_status()
            cg = cg_resp.json().get(coin_id, {})
            price = cg.get("usd")
            change_24h = cg.get("usd_24h_change")
            vol_24h = cg.get("usd_24h_vol")
            data_points.update({
                "price_usd": price,
                "price_fetched_at_utc": fetch_ts.isoformat(),
                "price_age_seconds": age_seconds(fetch_ts),
                "change_24h_pct": round(change_24h, 3) if change_24h else None,
                "volume_24h_usd": vol_24h,
                "coin_id": coin_id,
            })
            live["price_usd"] = price
            live["change_24h_pct"] = change_24h
        if not isinstance(fg_resp, Exception):
            fg_resp.raise_for_status()
            fg_data = fg_resp.json().get("data", [{}])[0]
            fg_ts = parse_to_utc(fg_data.get("timestamp"))
            data_points["fear_greed_index"] = int(fg_data.get("value", 50))
            data_points["fear_greed_updated_at_utc"] = fg_ts.isoformat() if fg_ts else None
            data_points["fear_greed_age_hours"] = round(age_hours(fg_ts), 1) if fg_ts else None
            live["fear_greed_index"] = data_points["fear_greed_index"]
    except Exception as e:
        live["error"] = str(e)[:80]

    live["age_seconds"] = age_seconds(fetch_ts)  # age since fetch completed, not since now_utc was captured
    live["status"] = "ok" if data_points.get("price_usd") else "partial"
    return {"live_context": live, "data_points": data_points}


async def _fetch_weather_context(market: dict, now_utc: datetime) -> dict:
    """NWS + open-meteo with model-age tracking."""
    live: dict = {"fetched_at_utc": now_utc.isoformat()}
    data_points: dict = {}
    q = (market.get("question") or "").lower()
    city = next((c for c in CITY_COORDS if c in q), None)
    if not city:
        live["status"] = "no_city_found"
        return {"live_context": live, "data_points": data_points}

    lat, lon = CITY_COORDS[city]
    # Parse target temp from question
    temp_match = re.search(r'(\d{1,3})\s*°([CF])', market.get("question", ""))
    if temp_match:
        t_val = float(temp_match.group(1))
        t_unit = temp_match.group(2)
        target_c = (t_val - 32) * 5 / 9 if t_unit == "F" else t_val
        data_points["market_threshold_f"] = t_val if t_unit == "F" else round(t_val * 9/5 + 32, 1)
        data_points["market_threshold_c"] = target_c
    else:
        target_c = None

    fetch_ts = now_utc  # fallback if fetch fails entirely
    try:
        async with httpx.AsyncClient(timeout=8) as client:
            om_resp = await client.get(
                "https://api.open-meteo.com/v1/forecast",
                params={"latitude": lat, "longitude": lon,
                        "hourly": "temperature_2m,precipitation_probability",
                        "forecast_days": 2, "timezone": "auto"}
            )
            om_resp.raise_for_status()
            om = om_resp.json()
        fetch_ts = get_now_utc()  # captured AFTER await completes
        model_age_s = (fetch_ts - now_utc).total_seconds()
        temps = om["hourly"]["temperature_2m"][:6]
        precips = om["hourly"]["precipitation_probability"][:6]
        avg_temp_c = sum(temps) / len(temps)
        avg_temp_f = avg_temp_c * 9/5 + 32
        h_close = market.get("hours_to_close") or 0
        # Forecast accuracy ceiling based on lead time
        if h_close < 6:
            acc_ceiling = 97.0
        elif h_close < 12:
            acc_ceiling = 93.0
        elif h_close < 24:
            acc_ceiling = 87.0
        else:
            acc_ceiling = 78.0
        data_points.update({
            "openmeteo_temp_f": round(avg_temp_f, 1),
            "openmeteo_temp_c": round(avg_temp_c, 1),
            "openmeteo_fetched_at_utc": fetch_ts.isoformat(),
            "openmeteo_age_seconds": round(model_age_s, 1),
            "precip_probability_pct": max(precips),
            "forecast_window_h": h_close,
            "accuracy_ceiling_pct": acc_ceiling,
            "target_hour_is_future": h_close > 0,
        })
        if target_c is not None:
            data_points["forecast_exceeds_threshold"] = avg_temp_c > target_c
            data_points["margin_c"] = round(avg_temp_c - target_c, 2)
        live.update({
            "city": city, "forecast_temp_c": round(avg_temp_c, 1),
            "forecast_temp_f": round(avg_temp_f, 1),
            "accuracy_ceiling_pct": acc_ceiling,
            "status": "ok",
        })
    except Exception as e:
        live["error"] = str(e)[:80]
        live["status"] = "fetch_failed"

    live["age_seconds"] = age_seconds(fetch_ts)  # age since fetch completed, not since now_utc was captured
    return {"live_context": live, "data_points": data_points}


async def _fetch_sports_context(market: dict, now_utc: datetime) -> dict:
    """ESPN public API for live scores. Returns match_status in data_points."""
    live: dict = {"fetched_at_utc": now_utc.isoformat()}
    data_points: dict = {
        "match_status": "UNKNOWN",
        "score_fetched_at_utc": now_utc.isoformat(),
        "score_age_seconds": 0,
        "arb_flag": False,
    }
    q_lower = (market.get("question") or "").lower()

    # Detect sport from question
    sport_map = [
        ("basketball", "nba"),
        ("football", "nfl"),
        ("baseball", "mlb"),
        ("soccer", "soccer.usa"),
        ("hockey", "nhl"),
    ]
    sport_slug = None
    for keyword, slug in sport_map:
        if keyword in q_lower:
            sport_slug = slug
            break

    # CS:GO / esports: use DuckDuckGo instant answer
    is_esports = any(t in q_lower for t in ["cs:", "counter-strike", "dota", "valorant",
                                              "league of legends", "esport"])

    if sport_slug:
        try:
            url = f"https://site.api.espn.com/apis/site/v2/sports/{sport_slug}/scoreboard"
            async with httpx.AsyncClient(timeout=8) as client:
                r = await client.get(url)
                r.raise_for_status()
                events = r.json().get("events", [])
            fetch_ts = get_now_utc()
            for ev in events:
                ev_name = (ev.get("name") or ev.get("shortName") or "").lower()
                if any(tok in q_lower for tok in ev_name.split() if len(tok) > 3):
                    status = ev.get("status", {}).get("type", {})
                    state = status.get("state", "").upper()
                    detail = status.get("detail", "")
                    start_str = ev.get("date", "")
                    start_utc = parse_to_utc(start_str)
                    data_points.update({
                        "match_status": "FINISHED" if state == "POST" else
                                        "LIVE" if state == "IN" else "UPCOMING",
                        "event_start_utc": start_utc.isoformat() if start_utc else None,
                        "event_start_age_hours": round(age_hours(start_utc), 2) if start_utc else None,
                        "score_fetched_at_utc": fetch_ts.isoformat(),
                        "score_age_seconds": round(age_seconds(fetch_ts), 1),
                        "period_detail": detail,
                    })
                    comps = ev.get("competitions", [{}])[0]
                    competitors = comps.get("competitors", [])
                    if len(competitors) >= 2:
                        data_points["score_team1"] = competitors[0].get("score")
                        data_points["score_team2"] = competitors[1].get("score")
                    live["match_status"] = data_points["match_status"]
                    live["score"] = f"{data_points.get('score_team1','-')} - {data_points.get('score_team2','-')}"
                    break
            live["status"] = "ok"
            live["age_seconds"] = round(age_seconds(fetch_ts), 1)
        except Exception as e:
            live["status"] = "espn_failed"
            live["error"] = str(e)[:80]
    elif is_esports:
        # Mark as needs-live-context but can't fetch automatically
        data_points["match_status"] = "UNKNOWN"
        live["status"] = "esports_no_live_api"
        live["age_seconds"] = 0
    else:
        live["status"] = "sport_not_detected"
        live["age_seconds"] = 0

    # If start time is >6h ago and no live feed confirmed LIVE, assume LIKELY_FINISHED
    start_age = data_points.get("event_start_age_hours") or 0
    if start_age > 6 and data_points["match_status"] not in ("LIVE", "FINISHED"):
        data_points["match_status"] = "LIKELY_FINISHED"

    live["fetched_at_utc"] = now_utc.isoformat()
    return {"live_context": live, "data_points": data_points}


async def _fetch_geopolitics_context(market: dict, now_utc: datetime) -> dict:
    """GDELT real-time article API for geopolitics signals."""
    live: dict = {"fetched_at_utc": now_utc.isoformat()}
    data_points: dict = {}
    q_words = re.findall(r'\b[A-Za-z]{4,}\b', market.get("question", ""))
    query = " OR ".join(q_words[:4]) if q_words else "geopolitics"
    try:
        async with httpx.AsyncClient(timeout=8) as client:
            r = await client.get(
                "https://api.gdeltproject.org/api/v2/doc/doc",
                params={"query": query, "mode": "artlist",
                        "maxrecords": "10", "format": "json"}
            )
            r.raise_for_status()
            articles = r.json().get("articles", [])
        fetch_ts = get_now_utc()
        fresh_15min = 0
        total = len(articles)
        for art in articles:
            seen = parse_to_utc(art.get("seendate"))
            if seen and age_minutes(seen) < 15:
                fresh_15min += 1
        data_points.update({
            "gdelt_article_count_total": total,
            "gdelt_articles_last_15min": fresh_15min,
            "gdelt_breaking": fresh_15min > 5,
            "fetch_age_seconds": round(age_seconds(fetch_ts), 1),
        })
        live.update({"status": "ok", "article_count": total,
                     "breaking": fresh_15min > 5,
                     "age_seconds": round(age_seconds(fetch_ts), 1)})
    except Exception as e:
        live["status"] = "gdelt_failed"
        live["error"] = str(e)[:80]
        live["age_seconds"] = 0
    return {"live_context": live, "data_points": data_points}


async def _fetch_finance_context(market: dict, now_utc: datetime) -> dict:
    """Yahoo Finance quote for relevant ticker."""
    live: dict = {"fetched_at_utc": now_utc.isoformat()}
    data_points: dict = {}
    q_lower = (market.get("question") or "").lower()
    ticker = None
    ticker_map = {"s&p": "^GSPC", "nasdaq": "^IXIC", "dow": "^DJI",
                  "gold": "GC=F", "oil": "CL=F", "bitcoin": "BTC-USD",
                  "ethereum": "ETH-USD"}
    for kw, sym in ticker_map.items():
        if kw in q_lower:
            ticker = sym
            break
    if not ticker:
        data_points["note"] = "no ticker detected"
        live["status"] = "no_ticker"
        live["age_seconds"] = 0
        return {"live_context": live, "data_points": data_points}
    try:
        async with httpx.AsyncClient(timeout=8) as client:
            r = await client.get(
                f"https://query1.finance.yahoo.com/v8/finance/chart/{ticker}",
                params={"interval": "1m", "range": "1h"},
                headers={"User-Agent": "Mozilla/5.0"}
            )
            r.raise_for_status()
            meta = r.json()["chart"]["result"][0]["meta"]
        fetch_ts = get_now_utc()
        mkt_time = parse_to_utc(str(meta.get("regularMarketTime", "")))
        data_points.update({
            "ticker": ticker,
            "price": meta.get("regularMarketPrice"),
            "prev_close": meta.get("previousClose"),
            "market_time_utc": mkt_time.isoformat() if mkt_time else None,
            "last_trade_age_hours": round(age_hours(mkt_time), 2) if mkt_time else None,
            "market_closed": age_hours(mkt_time) > 8 if mkt_time else True,
        })
        live.update({"price": meta.get("regularMarketPrice"), "ticker": ticker,
                     "age_seconds": round(age_seconds(fetch_ts), 1), "status": "ok"})
    except Exception as e:
        live["status"] = "yahoo_failed"
        live["error"] = str(e)[:80]
        live["age_seconds"] = 0
    return {"live_context": live, "data_points": data_points}


async def build_research_block(market: dict, event: dict,
                                entities: dict, now_utc: datetime,
                                conn: sqlite3.Connection) -> dict:
    """
    Build a timestamped research dossier for one market+event pair.
    All sources validated against MAX_NEWS_AGE_MINUTES before inclusion.
    Captures now_utc ONCE at entry — all age calculations use this value.
    """
    category = market.get("category") or "Other"
    max_age  = MAX_NEWS_AGE_MINUTES.get(category, 180)
    half_life = HALF_LIFE_MINUTES.get(category, 90)

    rb: dict = {
        "now_utc":                    now_utc.isoformat(),
        "block_built_at":             now_utc.isoformat(),
        "category":                   category,
        "max_news_age_minutes":       max_age,
        "half_life_minutes":          half_life,
        "primary_sources":            [],
        "contradicting_sources":      [],
        "rejected_sources_summary":   [],
        "data_points":                {},
        "live_context":               {},
        "consensus":                  "NEUTRAL",
        "source_count":               0,
        "sources_passing_age_filter": 0,
        "sources_rejected_as_stale":  0,
        "oldest_source_age_hours":    0.0,
        "newest_source_age_minutes":  float("inf"),
        "research_quality":           "LOW",
        "temporal_confidence_ceiling": 30.0,
    }

    # Always include the triggering event as a source candidate
    source_candidates = [event]

    # Pull recent raw_events within this category's max age window for corroboration
    cutoff_str = (now_utc - timedelta(minutes=max_age)).isoformat()
    _CORR_STOPWORDS = frozenset({
        "that", "this", "with", "from", "have", "will", "been", "were",
        "they", "them", "their", "what", "when", "where", "which", "than",
        "then", "some", "more", "also", "just", "into", "over", "about",
        "said", "says", "week", "last", "next", "year", "make", "made",
        "most", "much", "many", "each", "such", "very", "only", "even",
        "like", "time", "after", "before", "could", "would", "should",
        "being", "among", "while", "since", "those", "these", "there",
    })
    def _sig_words(text: str) -> set[str]:
        return set(re.findall(r'\b\w{4,}\b', text.lower())) - _CORR_STOPWORDS

    q_words = _sig_words(market.get("question") or "")
    try:
        recent_rows = conn.execute(
            """SELECT source, headline, body, url, url_hash,
                      published_at, source_credibility
               FROM raw_events
               WHERE ingested_at > ?
                 AND event_type IN ('rss','newsapi','newsdata','serper')
                 AND url_hash != ?
               ORDER BY ingested_at DESC
               LIMIT 15""",
            (cutoff_str, event.get("url_hash", ""))
        ).fetchall()
        for row in recent_rows:
            candidate = dict(row)
            hl_words = _sig_words(candidate.get("headline") or "")
            if len(q_words & hl_words) >= 2:
                source_candidates.append(candidate)
    except Exception as e:
        log(f"[RESEARCH] corroboration query error: {e}")

    # Validate each source candidate
    accepted_sources = []
    for src in source_candidates:
        ok, reason, age_m = validate_news_timestamp(src, category, now_utc)
        if ok:
            pub_ts = parse_to_utc(src.get("published_at"))
            weight = recency_weight(pub_ts, half_life)
            cred   = src.get("source_credibility", 70)
            direction_hint, _ = detect_direction(
                f"{src.get('headline','')} {src.get('body','')}"
            )
            accepted_sources.append({
                "url":                 src.get("url", ""),
                "headline":            src.get("headline", ""),
                "body_excerpt":        (src.get("body") or "")[:200],
                "source_name":         src.get("source", "Unknown"),
                "credibility_score":   cred,
                "published_at_utc":    pub_ts.isoformat() if pub_ts else "",
                "age_minutes":         round(age_m, 1),
                "recency_weight":      round(weight, 3),
                "weighted_credibility":round(cred * weight, 1),
                "leans":               direction_hint,
            })
        else:
            rb["sources_rejected_as_stale"] += 1
            rb["rejected_sources_summary"].append({
                "source_name": src.get("source", "?"),
                "headline":    (src.get("headline") or "")[:60],
                "age_minutes": None if age_m == float("inf") else round(age_m, 0),
                "reason":      reason,
            })
            log(f"[TEMPORAL] SKIP source=\"{(src.get('headline') or '')[:40]}\" "
                f"reason={reason} category={category}")

    rb["primary_sources"]            = accepted_sources
    rb["sources_passing_age_filter"] = len(accepted_sources)
    rb["source_count"]               = len(accepted_sources)

    if accepted_sources:
        ages_m = [s["age_minutes"] for s in accepted_sources]
        rb["newest_source_age_minutes"] = min(ages_m)
        rb["oldest_source_age_hours"]   = round(max(ages_m) / 60, 2)

    # Determine consensus
    yes_w = sum(s["weighted_credibility"] for s in accepted_sources if s["leans"] == "SUPPORTS_YES")
    no_w  = sum(s["weighted_credibility"] for s in accepted_sources if s["leans"] == "SUPPORTS_NO")
    rb["consensus"] = "SUPPORTS_YES" if yes_w > no_w * 1.2 else \
                      "SUPPORTS_NO"  if no_w > yes_w * 1.2 else "NEUTRAL"

    # Fetch live context by category (concurrent, isolated)
    live_result = {"live_context": {"status": "not_fetched", "age_seconds": float("inf")},
                   "data_points": {}}
    try:
        if category == "Crypto":
            live_result = await _fetch_crypto_context(market, entities, now_utc)
        elif category == "Weather":
            live_result = await _fetch_weather_context(market, now_utc)
        elif category == "Sports":
            live_result = await _fetch_sports_context(market, now_utc)
        elif category == "Geopolitics":
            live_result = await _fetch_geopolitics_context(market, now_utc)
        elif category in ("Finance", "Macro"):
            live_result = await _fetch_finance_context(market, now_utc)
        # Politics, AI & Tech, Entertainment, Science: RSS sources only (no extra fetch)
    except Exception as e:
        live_result["live_context"]["error"] = str(e)[:80]

    rb["live_context"] = live_result["live_context"]
    rb["data_points"]  = live_result["data_points"]

    # Research quality assessment
    n = rb["source_count"]
    has_live = rb["live_context"].get("status") in ("ok", "partial")
    rb["research_quality"] = (
        "HIGH"     if n >= 2 and has_live and rb["newest_source_age_minutes"] < half_life else
        "MODERATE" if n >= 1 and rb["newest_source_age_minutes"] < half_life * 2 else
        "LOW"
    )

    rb["temporal_confidence_ceiling"] = compute_temporal_ceiling(rb, category)
    return rb


# ═══════════════════════════════════════════════════════════════════════════════
#  ENGINE 3 — GEMINI DEEP RESEARCH SCORER
# ═══════════════════════════════════════════════════════════════════════════════

async def groq_rate_limit():
    """Token-bucket rate limiter: max 8 Groq calls per minute (under 10 RPM free tier)."""
    global _groq_calls
    async with _groq_rate_lock:
        now = _time.time()
        _groq_calls = [t for t in _groq_calls if now - t < 60]
        if len(_groq_calls) >= 8:
            wait = 61 - (now - _groq_calls[0])
            log(f"[GROQ] rate limit — sleeping {wait:.1f}s")
            await asyncio.sleep(wait + 0.1)
            _groq_calls = [t for t in _groq_calls if _time.time() - t < 60]
        _groq_calls.append(_time.time())

async def gemini_rate_limit():
    """Token-bucket rate limiter: max GEMINI_RPM calls per minute."""
    global _gemini_calls
    async with _gemini_lock:
        now = _time.time()
        _gemini_calls = [t for t in _gemini_calls if now - t < 60]
        if len(_gemini_calls) >= GEMINI_RPM:
            wait = 61 - (now - _gemini_calls[0])
            log(f"[GEMINI] rate limit — sleeping {wait:.1f}s")
            await asyncio.sleep(wait + 0.1)
            _gemini_calls = [t for t in _gemini_calls if _time.time() - t < 60]
        _gemini_calls.append(_time.time())

async def call_gemini_api(model: str, prompt: str) -> Optional[dict]:
    """Call Gemini REST API directly via httpx. Returns parsed JSON dict or None."""
    if not GEMINI_API_KEY:
        return None
    async with _llm_gate:
        url = f"{GEMINI_BASE}/{model}:generateContent"
    # 1.5-series models don't support thinkingConfig — omit it entirely
    gen_cfg: dict = {
        "temperature":      0.1,
        "topP":             0.95,
        "maxOutputTokens":  8192,
        "responseMimeType": "application/json",
    }
    payload = {
        "contents": [{"role": "user", "parts": [{"text": prompt}]}],
        "generationConfig": gen_cfg,
    }
    for attempt in range(5):
        try:
            async with httpx.AsyncClient(timeout=90) as client:
                r = await client.post(url, params={"key": GEMINI_API_KEY}, json=payload)
                r.raise_for_status()
                resp      = r.json()
                candidate = resp.get("candidates", [{}])[0]
                content   = candidate.get("content") or {}
                parts     = content.get("parts") or []
                if not parts:
                    log(f"[GEMINI] empty parts — finish: {candidate.get('finishReason')}")
                    return None
                # Take the last non-thinking part (2.5 models prepend thought parts)
                raw_text = next(
                    (p["text"] for p in reversed(parts)
                     if not p.get("thought") and "text" in p),
                    parts[-1].get("text", "")
                )
                if not raw_text:
                    return None
                return json.loads(raw_text)
        except httpx.HTTPStatusError as e:
            body = ""
            try: body = e.response.text[:400]
            except Exception: pass
            if e.response.status_code in (429, 503):
                # Parse retryDelay from Google's quota error if present
                retry_s = 15 * (attempt + 1)
                try:
                    err_details = e.response.json().get("error", {}).get("details", [])
                    for d in err_details:
                        rd = d.get("retryDelay", "")
                        if rd:
                            retry_s = max(int(float(rd.rstrip("s"))) + 2, 10)
                            break
                except Exception:
                    pass
                log(f"[GEMINI] {e.response.status_code} — sleeping {retry_s}s")
                await asyncio.sleep(retry_s)
            else:
                log(f"[GEMINI] HTTP {e.response.status_code}: {body}")
                return None
        except Exception as e:
            log(f"[GEMINI] attempt {attempt+1} error: {type(e).__name__}: {e}")
            await asyncio.sleep(5)
    return None

_GROQ_SYSTEM_MSG = (
    "You are a quantitative trading signal bot. "
    "You MUST output ONLY a single valid JSON object. "
    "No markdown, no code blocks, no explanation, no preamble. "
    "Your entire response must start with { and end with }."
)

def _build_lite_prompt_for_8b(full_prompt: str) -> str:
    """
    Strip the full research dossier to ~1200 tokens for 8B models.
    Keeps: market question + prices, triggering headline, and the JSON schema.
    Drops: verbose research sources, impact intelligence, rejected-source lists.
    """
    import re
    lines = full_prompt.split("\n")
    market_block, signal_block, output_block = [], [], []
    mode = None
    for line in lines:
        if "MARKET UNDER ANALYSIS" in line:
            mode = "market"
        elif "TRIGGERING SIGNAL" in line:
            mode = "signal"
        elif "DEEP RESEARCH DOSSIER" in line or "IMPACT INTELLIGENCE" in line:
            mode = "skip"
        elif "OUTPUT — STRICT JSON" in line or '"trade"' in line:
            mode = "output"

        if mode == "market":
            market_block.append(line)
        elif mode == "signal":
            signal_block.append(line)
        elif mode == "output":
            output_block.append(line)

    ceiling_m = re.search(r"MUST NOT EXCEED (\d+)%", full_prompt)
    ceiling   = ceiling_m.group(1) if ceiling_m else "70"

    if not output_block:
        return full_prompt  # parsing failed — send full prompt rather than schema-less prompt

    return (
        f"Analyze the following prediction market and output ONLY valid JSON.\n"
        f"Confidence MUST NOT exceed {ceiling}%.\n\n"
        + "\n".join(market_block[:20])
        + "\n\n"
        + "\n".join(signal_block[:15])
        + "\n\n"
        + "\n".join(output_block)
    )

async def call_groq_api(prompt: str, task: str = "any") -> Optional[dict]:
    """
    Call Groq API with model rotation. Uses rate limiter if available.
    Cycles GROQ_MODELS on quota exhaustion, 404 (model not found), or 400 json_validate_failed.
    8B models get a stripped prompt + explicit system message to guarantee JSON compliance.
    """
    global _groq_model_idx

    # If rate limiter is available, use it
    if GROQ_RATE_LIMITER_AVAILABLE:
        try:
            rotator = _groq_limiter.get_rotator()
            text, success = await rotator.call_groq(prompt, task=task, temperature=0.1, max_tokens=1500)
            if not success or not text:
                return None
            try:
                return json.loads(text)
            except json.JSONDecodeError:
                log(f"[GROQ] Failed to parse JSON response: {text[:100]}")
                return None
        except RuntimeError:
            # Rotator not initialized, fall through to old method
            pass

    if not GROQ_API_KEY:
        return None
    models_tried = 0
    while models_tried < len(GROQ_MODELS):
        current_model = GROQ_MODELS[_groq_model_idx % len(GROQ_MODELS)]
        is_small = any(tag in current_model.lower() for tag in ("8b", "instant", "scout"))
        active_prompt = _build_lite_prompt_for_8b(prompt) if is_small else prompt

        async with _llm_gate:
            for attempt in range(4):
                try:
                    async with httpx.AsyncClient(timeout=60) as client:
                        r = await client.post(
                            GROQ_BASE,
                            headers={"Authorization": f"Bearer {GROQ_API_KEY}",
                                     "Content-Type": "application/json"},
                            json={
                                "model": current_model,
                                "messages": [
                                    {"role": "system", "content": _GROQ_SYSTEM_MSG},
                                    {"role": "user",   "content": active_prompt},
                                ],
                                "temperature": 0.1,
                                "max_tokens": 1500,
                                "response_format": {"type": "json_object"},
                            }
                        )
                        r.raise_for_status()
                        content = r.json()["choices"][0]["message"]["content"]
                        return json.loads(content)
                except httpx.HTTPStatusError as e:
                    body = ""
                    try: body = e.response.text[:300]
                    except Exception: pass

                    if e.response.status_code == 400:
                        # json_validate_failed = model couldn't produce valid JSON → rotate
                        err_code = ""
                        try: err_code = e.response.json().get("error", {}).get("code", "")
                        except Exception: pass
                        if err_code == "json_validate_failed":
                            log(f"[GROQ] {current_model} JSON validation failed → rotating model")
                            async with _groq_idx_lock:
                                _groq_model_idx += 1
                            models_tried += 1
                            break
                        log(f"[GROQ] HTTP 400 ({err_code}): {body}")
                        return None

                    elif e.response.status_code == 404:
                        log(f"[GROQ] {current_model} not found → rotating model")
                        async with _groq_idx_lock:
                            _groq_model_idx += 1
                        models_tried += 1
                        break

                    elif e.response.status_code == 429:
                        retry_s = 30 * (attempt + 1)
                        try:
                            retry_after = e.response.headers.get("retry-after", "")
                            if retry_after:
                                retry_s = max(int(float(retry_after)) + 2, 10)
                        except Exception: pass
                        if retry_s > 90:
                            log(f"[GROQ] {current_model} quota exhausted (retry-after={retry_s}s) → rotating model")
                            async with _groq_idx_lock:
                                _groq_model_idx += 1
                            models_tried += 1
                            break
                        log(f"[GROQ] 429 — sleeping {retry_s}s")
                        await asyncio.sleep(retry_s)

                    else:
                        log(f"[GROQ] HTTP {e.response.status_code}: {body}")
                        return None

                except json.JSONDecodeError as e:
                    log(f"[GROQ] {current_model} JSON decode error: {e} → rotating model")
                    async with _groq_idx_lock:
                        _groq_model_idx += 1
                    models_tried += 1
                    break
                except Exception as e:
                    log(f"[GROQ] attempt {attempt+1} error: {type(e).__name__}: {e}")
                    await asyncio.sleep(5)
            else:
                models_tried += 1  # exhausted retries on current model without a rotation trigger

    log("[GROQ] all models exhausted → falling back to Gemini")
    return None

async def groq_relevance_classification(event: dict, markets: list[dict]) -> list[dict]:
    """
    ENGINE 2: AI Market Capsule Placement.
    Uses pure-logic relevance engine (Groq API keys exhausted).
    """
    if not markets:
        return []

    # ── GROQ API QUOTA EXHAUSTED — USE PURE-LOGIC ENGINE ONLY ──
    # All 3 Groq keys are hitting 429 rate limits. Fall back to pure-logic.
    return run_relevance_engine(event, markets)

    batch_size = 60
    all_matches = []
    market_map = {str(m['id']): m for m in markets}
    groq_failed = False

    for i in range(0, len(markets), batch_size):
        batch = markets[i : i + batch_size]
        market_list_str = "\n".join([f"- ID: {m['id']} | Q: {m['question']}" for m in batch])

        prompt = f"""
        You are a high-frequency trading classifier.
        NEWS HEADLINE: {event['headline']}
        NEWS BODY: {event.get('body', '')[:500]}

        AVAILABLE MARKETS (BATCH {i//batch_size + 1}):
        {market_list_str}

        TASK:
        Identify which markets in THIS BATCH (if any) this news is directly relevant to.
        For each relevant market, provide:
        1. Market ID
        2. Relevance Score (0-100)
        3. Trade Direction (YES if news supports market resolving to YES, NO if it supports NO)

        Return ONLY a JSON object:
        {{
          "matches": [
            {{"id": "market_id", "relevance": 85, "direction": "YES"}},
            ...
          ]
        }}
        If no markets in this batch are relevant, return {{"matches": []}}.
        """

        try:
            # Use Groq to classify
            resp = await call_groq_api(prompt, task="relevance")
            if not resp or not isinstance(resp, dict):
                groq_failed = True
                break

            json_matches = resp.get("matches", [])
            for match in json_matches:
                m_id = str(match.get("id"))
                try:
                    rel = int(match.get("relevance", 0))
                except (ValueError, TypeError):
                    rel = 0

                if m_id in market_map and rel >= MIN_RELEVANCE:
                    all_matches.append({
                        "market": market_map[m_id],
                        "relevance_score": rel,
                        "direction": match.get("direction", "UNKNOWN"),
                        "entities": {},
                        "virality": 50
                    })

            # Brief sleep between batches to stay under RPM/TPM if many batches
            if len(markets) > batch_size:
                await asyncio.sleep(0.5)

        except Exception as e:
            log(f"[GROQ_REL] batch {i//batch_size + 1} error: {e}")
            groq_failed = True
            break

    # Fallback to pure-logic engine if Groq failed
    if groq_failed:
        log("[GROQ_REL] Groq failed, falling back to pure-logic relevance engine")
        return run_relevance_engine(event, markets)

    return all_matches

async def call_gemini_safe(
    prompt: str,
    model: str,
    market_id: str,
    monitor: Optional[PipelineHealthMonitor],
) -> tuple[Optional[dict], Optional[str]]:
    """
    Wraps call_gemini_api(). Validates REQUIRED_GEMINI_FIELDS.
    Returns (parsed_dict, None) on success or (None, failure_reason) on error.
    """
    try:
        result = await call_gemini_api(model, prompt)
    except Exception as exc:
        reason = f"EXCEPTION:{str(exc)[:80]}"
        if monitor:
            monitor.record_failure("gemini", reason)
        return None, reason

    if result is None:
        if monitor:
            monitor.record_failure("gemini", "null_response")
        return None, "NULL_RESPONSE"

    missing = REQUIRED_GEMINI_FIELDS - set(result.keys())
    if missing:
        reason = f"MISSING_FIELDS:{','.join(sorted(missing))}"
        if monitor:
            monitor.record_failure("gemini", reason)
        return None, reason

    if monitor:
        monitor.record_ok("gemini")
    return result, None


def build_gemini_prompt(event: dict, market: dict, relevance: float,
                        direction: str, rb: dict, now_utc: datetime, vibe_data: dict = None) -> str:
    yes_p    = (market.get("yes_price") or 0.5) * 100
    no_p     = (market.get("no_price")  or 0.5) * 100
    open_p   = ((market.get("opening_yes_price") or market.get("yes_price") or 0.5)) * 100
    drift    = yes_p - open_p
    h_close  = market.get("hours_to_close") or 0
    conc24   = ((market.get("volume_24hr") or 0) / max(market.get("volume") or 1, 1))
    bid_c    = (market.get("best_bid") or yes_p / 100) * 100
    ask_c    = (market.get("best_ask") or yes_p / 100) * 100
    category = market.get("category") or "Other"
    ceiling  = rb.get("temporal_confidence_ceiling", 50)
    half_life = HALF_LIFE_MINUTES.get(category, 90)

    pub_ts   = parse_to_utc(event.get("published_at"))
    sig_age  = round(age_minutes(pub_ts), 1) if pub_ts else 0
    sig_wt   = round(recency_weight(pub_ts, half_life), 3) if pub_ts else 0

    # Impact intelligence section (from news_impact enrichment)
    impact_data   = (event.get("metadata") or {}).get("impact") or {}
    master_impact = impact_data.get("master_impact_score") or 50
    impact_tier_s = impact_data.get("impact_tier") or "MEDIUM"
    lag_tier      = impact_data.get("lag_tier") or "UNKNOWN"
    lag_alpha     = impact_data.get("lag_alpha_score") or 50
    src_impact    = impact_data.get("source_impact_score") or 50
    platform_tier = impact_data.get("platform_tier") or "UNKNOWN"
    authority_sc  = impact_data.get("authority_score") or 0
    trending_sc   = impact_data.get("trending_score") or 0
    t_google      = impact_data.get("trending_score_google") or 0
    t_gdelt       = impact_data.get("trending_score_gdelt") or 0
    t_social      = impact_data.get("trending_score_social") or 0

    # Ceiling already includes impact boost (computed once in run_gemini_scorer)
    impact_ceiling_boost = 5 if master_impact >= 80 else 0   # kept for prompt label only

    impact_section = f"""
═══ IMPACT INTELLIGENCE ══════════════════════════════════════════════════════════
Publication lag tier   : {lag_tier}  (lag_alpha_score: {lag_alpha:.0f}/100)
Source impact score    : {src_impact:.0f}/100  ({platform_tier} platform, authority={authority_sc:.0f})
Trending score         : {trending_sc:.0f}/100  (Google: {t_google:.0f}  GDELT: {t_gdelt:.0f}  Social: {t_social:.0f})
Master impact score    : {master_impact:.0f}/100  [{impact_tier_s}]
{"CEILING BOOST +5: CRITICAL impact signal — ceiling raised to " + str(int(ceiling)) + "%" if impact_ceiling_boost else ""}
"""

    # Price shock section
    shock_section = ""
    meta = event.get("metadata") or {}
    if event.get("event_type") == "price_shock":
        sd   = meta.get("signed_delta_cents", 0)
        s_at = meta.get("shock_detected_at", now_utc.isoformat())
        s_ts = parse_to_utc(s_at)
        s_age = round(age_minutes(s_ts), 1) if s_ts else 0
        stale_thresh = 30 if category == "Crypto" else 20
        interp = (f"PRICE ROSE +{abs(sd):.1f}c in {meta.get('window_min',0):.0f}min — YES buying pressure"
                  if sd > 0 else
                  f"PRICE FELL -{abs(sd):.1f}c in {meta.get('window_min',0):.0f}min — NO selling pressure")
        stale_warn = (f"STALE — shock is {s_age:.0f}min old (>{stale_thresh}min), discount confidence by 20%"
                      if s_age > stale_thresh else "FRESH")
        shock_section = f"""
PRICE SHOCK DETAIL:
  signed_delta_cents  : {sd:+.4f}
  shock_detected_at   : {s_at} UTC
  shock_age           : {s_age:.1f} minutes ago
  interpretation      : {interp}
  staleness           : {stale_warn}

  RULE: negative signed_delta = bearish for YES. A price drop is NEVER a YES signal.
  A stale shock (>{stale_thresh}min for {category}) must reduce confidence by 20%.
"""

    # Sources block
    sources_lines = []
    for i, src in enumerate(rb.get("primary_sources", []), 1):
        past_hl = " [PAST HALF-LIFE — reduced weight]" if src["age_minutes"] > half_life else ""
        sources_lines.append(
            f"  [{i}] {src['source_name']} | cred={src['credibility_score']}/100 | "
            f"weight={src['recency_weight']:.3f}\n"
            f"      Published: {src['published_at_utc']} UTC ({src['age_minutes']:.1f}min ago){past_hl}\n"
            f"      Headline: {src['headline']}\n"
            f"      Facts: {src['body_excerpt'][:160]}\n"
            f"      Leans: {src['leans']}"
        )
    sources_text = "\n".join(sources_lines) if sources_lines else "  [NONE — all sources failed age filter]"

    rejected_text = ""
    if rb.get("rejected_sources_summary"):
        rej_lines = [f"  - {r['source_name']}: age={r.get('age_minutes','?')}min reason={r['reason']} | {r['headline']}"
                     for r in rb["rejected_sources_summary"]]
        rejected_text = (
            f"\nDISCARDED SOURCES (too old — shown for transparency, DO NOT USE IN REASONING):\n"
            + "\n".join(rej_lines) +
            "\nDO NOT reference these headlines. They are stale and will cause hallucinated signals.\n"
        )

    # Data points
    dp_lines = "\n".join(f"  {k}: {v}" for k, v in (rb.get("data_points") or {}).items())
    lc = rb.get("live_context") or {}
    lc_age = lc.get("age_seconds", float("inf"))
    lc_warn = (f"\n  WARNING: Live context is {lc_age:.0f}s old. For {category}, "
               f"data older than 300s may not reflect current state."
               if lc_age > 300 and category in ("Sports", "Crypto") else "")
    lc_lines = "\n".join(f"  {k}: {v}" for k, v in lc.items() if k not in ("fetched_at_utc",))

    return f"""You are a senior quantitative analyst at a prediction market hedge fund.
You have been handed a research dossier built at a specific point in time.
Produce a precise, evidence-grounded trade recommendation.

CRITICAL TEMPORAL RULES — READ FIRST:
1. Current UTC time is {now_utc.isoformat()}. This is your ground truth. No other time is valid.
2. Every piece of information has an explicit age. Older = less reliable.
3. You are NOT allowed to reference news, prices, scores, or events from your training data.
   Only use information explicitly provided in this dossier.
4. If you find yourself reasoning about something "recent" without a dossier source to cite,
   STOP and set confidence to 0 for that claim.
5. Your final confidence MUST NOT exceed {ceiling:.0f}% (temporal ceiling from source ages).

═══ TEMPORAL CONTEXT ════════════════════════════════════════════════════════════
Current time (UTC)                : {now_utc.isoformat()}
Research block built at           : {rb.get('block_built_at')}
Category                          : {category}
Max allowed source age            : {MAX_NEWS_AGE_MINUTES.get(category, 180)} minutes
Source half-life                  : {half_life} minutes
Sources passing age filter        : {rb.get('sources_passing_age_filter', 0)}
Sources rejected as stale         : {rb.get('sources_rejected_as_stale', 0)}
Newest source age                 : {rb.get('newest_source_age_minutes') if rb.get('newest_source_age_minutes') is not None else 'N/A'} minutes ago
Oldest source age                 : {rb.get('oldest_source_age_hours') if rb.get('oldest_source_age_hours') is not None else 'N/A'} hours ago
Live context age                  : {lc_age:.0f} seconds ago
Temporal confidence ceiling       : {ceiling:.0f}%

YOUR FINAL CONFIDENCE MUST NOT EXCEED {ceiling:.0f}%.

═══ MARKET UNDER ANALYSIS ═══════════════════════════════════════════════════════
Question    : {market.get('question', '')}
Category    : {category}
Market ID   : {market.get('id', '')}
Closes in   : {h_close:.2f} hours from {now_utc.isoformat()}

Current Prices:
  YES = {yes_p:.1f}¢  |  NO = {no_p:.1f}¢  |  Bid = {bid_c:.1f}¢  |  Ask = {ask_c:.1f}¢
  Spread = {market.get('spread') or 0:.4f}  |  Liquidity = ${market.get('liquidity') or 0:,.0f}
  24h Volume = ${market.get('volume_24hr') or 0:,.0f}

Price History:
  Opening YES price : {open_p:.1f}¢
  Drift since launch: {drift:+.1f}¢
  Volatile score    : {market.get('volatile_score') or 0:.0f}/100
  24h vol conc      : {conc24:.1%} of total volume

═══ HUMAN VIBE & MARKET SENTIMENT ════════════════════════════════════════════════
Forensic Vibe    : {vibe_data.get('vibe_description', 'Neutral') if vibe_data else 'Neutral'}
Sentiment Score  : {vibe_data.get('sentiment_score', 0.0) if vibe_data else 0.0}
Investor Persona : {vibe_data.get('investor_persona', 'Average Trader') if vibe_data else 'Average Trader'}
Tactical Action  : {vibe_data.get('what_to_do_now', 'None') if vibe_data else 'None'}
Causal Link      : {vibe_data.get('causal_link', 'None') if vibe_data else 'None'}
Price Correlation: {json.dumps(vibe_data.get('correlation', {})) if vibe_data else '[]'}

═══ TRIGGERING SIGNAL ═══════════════════════════════════════════════════════════
Signal type     : {event.get('event_type', 'rss')}
Source          : {event.get('source', '?')} (credibility: {event.get('source_credibility', 70)}/100)
Headline        : {event.get('headline', '')}
Published       : {event.get('published_at', 'unknown')} UTC
Age when scored : {sig_age:.1f} minutes ago
Recency weight  : {sig_wt:.3f}
Relevance score : {relevance:.0f}/100
Preliminary lean: {direction}
{shock_section}{impact_section}
═══ DEEP RESEARCH DOSSIER ══════════════════════════════════════════════════════
Built at: {rb.get('block_built_at')} UTC | {rb.get('source_count', 0)} sources passed age filter
{rb.get('sources_rejected_as_stale', 0)} sources DISCARDED as too old
Research quality: {rb.get('research_quality', 'LOW')} | Confidence ceiling: {ceiling:.0f}%

PRIMARY SOURCES (sorted newest first):
{sources_text}
{rejected_text}
QUANTITATIVE DATA POINTS:
{dp_lines if dp_lines else "  [no data points fetched]"}

LIVE CONTEXT (fetched at {lc.get('fetched_at_utc', 'unknown')}):
  Status: {lc.get('status', 'not_fetched')}{lc_warn}
{lc_lines if lc_lines else "  [no live context]"}

Source consensus   : {rb.get('consensus', 'NEUTRAL')}
YES-leaning sources: {sum(1 for s in rb.get('primary_sources',[]) if s['leans']=='SUPPORTS_YES')}
NO-leaning sources : {sum(1 for s in rb.get('primary_sources',[]) if s['leans']=='SUPPORTS_NO')}

═══ YOUR ANALYSIS — ADDRESS EVERY POINT ══════════════════════════════════════
1. TEMPORAL AUDIT: State the age of your two most important sources explicitly.
   Is live context fresh? If not, by how much is it stale?
2. SOURCE CREDIBILITY x RECENCY: Which source has highest (credibility × recency_weight)?
3. DATA ALIGNMENT: Do quantitative data points confirm source consensus?
4. MARKET PRICING: Is YES at {yes_p:.1f}¢ already reflecting this information?
5. EDGE CALCULATION:
   EV_YES = p_yes × (100 - {ask_c:.1f}) - (1 - p_yes) × {ask_c:.1f}
   Show your arithmetic. State your p_yes explicitly.
6. TIME WINDOW: {h_close:.2f}h remains. Enough to profit before price adjusts?
7. COUNTERARGUMENT: Strongest reason this trade is wrong. Cite a source if available.
8. HUMAN MIND STATE ANALYSIS: 
   - Analyze the "Forensic Vibe": Use the provided Forensic Vibe description to explain the psychological state of investors (e.g., front-running, panic-selling, or indifferent accumulation).
   - Identify the "Causal Link": Connect specific news types (Direct Quote, Official Report, Rumor) to the minute-by-minute price highs/lows. Did the market drop BEFORE the news (insider trading) or AFTER (retail reaction)?
   - Analyze Liquidity, Momentum, and Narrative as a unified "Situation Factor".
   - Define a high-precision "What to do now?" tactical action plan.
9. CONFIDENCE CALCULATION (show steps):
   Step A — Raw from source consensus: ___
   Step B — Adjustments (apply all that match):
     × 0.70 if research_quality == "LOW"
     × 0.80 if live_context missing for sports/weather
     × 0.80 if shock_age > stale_threshold
     - 10 if hours_to_close < 0.5
     - 5 per stale source rejected (max -20)
   Step C — Apply ceiling: min(result, {ceiling:.0f}%)
   Step D — Final: ___

OUTPUT — STRICT JSON ONLY. NO PREAMBLE. NO MARKDOWN.
{{
  "trade": "YES" | "NO" | "SKIP",
  "confidence": <integer, after ALL step-8 adjustments, max {ceiling:.0f}>,
  "edge_estimate_cents": <float, from EV calculation>,
  "position_size_pct": <float 0.0-0.25, Kelly-adjusted>,
  "time_sensitivity": "ACT_NOW" | "WAIT_1H" | "WAIT_4H" | "LOW_PRIORITY",
  "signal_quality": "STRONG" | "MODERATE" | "WEAK",
  "primary_source_used": "<source name and age_minutes of most credible source>",
  "key_data_point": "<most decisive quantitative fact with its fetch age>",
  "freshest_source_age_minutes": <float>,
  "oldest_source_used_age_minutes": <float>,
  "temporal_ceiling_applied": {ceiling:.1f},
  "reasoning": "<5-7 sentences. EVERY claim cites a named source and its age. No uncited claims.>",
  "counterargument": "<2-3 sentences. Cite contradicting source if present, else state none found.>",
  "human_state": {{
     "vibe_analysis": "<3-5 sentence forensic psychological profile combining Forensic Vibe and market action>",
     "causal_link_reconstruction": "<detailed minute-by-minute explanation of how the news impacted the specific highs/lows of this market using the Causal Link provided>",
     "what_to_do_now": "<specific, high-confidence tactical action plan>"
  }},
  "sources_reviewed": {rb.get('source_count', 0)},
  "stale_sources_excluded": {rb.get('sources_rejected_as_stale', 0)},
  "research_gaps": "<what fresh information would most change your analysis>",
  "temporal_warning": "<any freshness concern for the trader — or NONE>",
  "scored_at_utc": "{now_utc.isoformat()}"
}}"""

def already_scored(conn: sqlite3.Connection, news_url: str,
                   url_hash_val: str, market_id: str) -> bool:
    """Dedup using url OR url_hash — handles shock/weather/kalshi where url=''."""
    cutoff = (get_now_utc() - timedelta(hours=4)).isoformat()
    r = conn.execute(
        """SELECT 1 FROM ai_signals a
           JOIN news_signals ns ON a.news_signal_id = ns.id
           JOIN raw_events re   ON ns.raw_event_id  = re.id
           WHERE (re.url = ? OR re.url_hash = ?)
             AND a.market_id = ?
             AND a.created_at > ?
           LIMIT 1""",
        (news_url or "", url_hash_val or "", market_id, cutoff)
    ).fetchone()
    return r is not None

async def run_gemini_scorer(event: dict, match: dict,
                            news_signal_id: int, conn: sqlite3.Connection,
                            model_override: str = None):
    """
    13-step execution order. Skipping any step is a bug.
    Step 0: capture now_utc once — used everywhere inside this function.
    """
    # ── Step 0: single time capture ──────────────────────────────────────────
    now_utc = get_now_utc()

    market    = match["market"]
    mid       = market["id"]
    relevance = match["relevance_score"]
    direction = match["direction"]
    url       = event.get("url", "")
    category  = market.get("category") or "Other"

    # ── Step 1: validate market is live ──────────────────────────────────────
    if (market.get("hours_to_close") or 0) <= 0.25:
        log(f"[VALIDATE] SKIP market={mid} reason=EXPIRED hours={market.get('hours_to_close')}")
        return
    if not market.get("active", True):
        log(f"[VALIDATE] SKIP market={mid} reason=CLOSED")
        return

    # ── Step 2: validate signed delta for price shocks ───────────────────────
    if event.get("event_type") == "price_shock":
        meta = event.get("metadata") or {}
        if "signed_delta_cents" not in meta:
            log(f"[VALIDATE] SKIP market={mid} reason=UNSIGNED_DELTA (legacy shock)")
            return

    # ── Step 3: validate triggering event timestamp ───────────────────────────
    ok, reason, _ = validate_news_timestamp(event, category, now_utc)
    if not ok:
        log(f"[TEMPORAL] SKIP market={mid} reason={reason} "
            f"headline=\"{(event.get('headline') or '')[:40]}\"")
        return

    # ── Step 4: dedup check (url OR url_hash for shock/weather events) ──────────
    if already_scored(conn, url, event.get("url_hash", ""), mid):
        return

    # ── Step 5: build research block (all fetches concurrent, 8s each) ───────
    entities = match.get("entities", {})
    rb = await build_research_block(market, event, entities, now_utc, conn)

    # ── Step 6: early SKIP from live data ────────────────────────────────────
    match_status = (rb.get("data_points") or {}).get("match_status", "UNKNOWN")
    if match_status in ("FINISHED", "LIKELY_FINISHED"):
        log(f"[VALIDATE] SKIP market={mid} reason=MATCH_FINISHED status={match_status}")
        return
    if rb.get("source_count", 0) == 0:
        log(f"[VALIDATE] SKIP market={mid} reason=NO_SOURCES_AFTER_TEMPORAL_FILTER")
        return
    # Weather: skip if target hour already past
    if category == "Weather":
        target_future = (rb.get("data_points") or {}).get("target_hour_is_future", True)
        if not target_future and (market.get("hours_to_close") or 0) < 0:
            log(f"[VALIDATE] SKIP market={mid} reason=WEATHER_TARGET_PAST")
            return

    # ── Step 7: compute ceiling ONCE, store in rb, then build prompt ─────────
    # Ceiling must be computed before build_gemini_prompt so the prompt and the
    # post-response enforcement both use the same value (fixes divergence bug).
    any_fallback = bool((rb.get("live_context") or {}).get("_is_fallback"))
    base_ceiling  = compute_temporal_ceiling(rb, category, any_fallback=any_fallback)
    impact_data   = (event.get("metadata") or {}).get("impact") or {}
    master_impact = impact_data.get("master_impact_score", 50)
    ceiling = min(95.0, base_ceiling + (5 if master_impact >= 80 else 0))
    rb["temporal_confidence_ceiling"] = ceiling   # single source of truth

    model = model_override if model_override else (
        GEMINI_PRO if (relevance >= 85 or (market.get("volume") or 0) > 50_000)
        else GEMINI_FLASH
    )

    # ── Step 7.5: Calculate Human Vibe (Social/Comment Analysis) ─────────────
    # Use article snippets as proxy for comments/social sentiment
    proxy_comments = [s.get("body_excerpt", "") for s in rb.get("primary_sources", [])]
    vibe_data = await vibe_engine.calculate_human_vibe(market, event, proxy_comments, call_groq_api, call_gemini_safe)
    
    # Calculate millisecond-precision correlation (simulated with drift)
    vibe_data["correlation"] = vibe_engine.correlate_news_impact(event.get("published_at"), [])
    
    prompt = build_gemini_prompt(event, market, relevance, direction, rb, now_utc, vibe_data=vibe_data)

    # ── Step 8: call LLM (Groq primary, Gemini fallback) ─────────────────────
    llm_used = "groq"
    response = None
    if GROQ_API_KEY:
        await groq_rate_limit()
        log(f"[GROQ] model={GROQ_MODELS[_groq_model_idx % len(GROQ_MODELS)]} market={mid} rel={relevance:.0f} "
            f"sources={rb.get('source_count',0)} stale_excluded={rb.get('sources_rejected_as_stale',0)} "
            f"quality={rb.get('research_quality','?')} ceiling={ceiling:.0f}% "
            f"newest_src={rb.get('newest_source_age_minutes','?'):.0f}min")
        response = await call_groq_api(prompt, task="any")

    if response is None:
        llm_used = "gemini"
        await gemini_rate_limit()
        log(f"[GEMINI] model={model} market={mid} rel={relevance:.0f} "
            f"sources={rb.get('source_count',0)} stale_excluded={rb.get('sources_rejected_as_stale',0)} "
            f"quality={rb.get('research_quality','?')} ceiling={ceiling:.0f}% "
            f"fallback={any_fallback} "
            f"newest_src={rb.get('newest_source_age_minutes','?'):.0f}min "
            f"oldest_src={rb.get('oldest_source_age_hours','?'):.1f}h")
        response, gemini_fail_reason = await call_gemini_safe(
            prompt, model, mid, _health_monitor
        )

    # ── Step 9: parse + validate JSON fields ─────────────────────────────────
    if not response:
        log(f"[{llm_used.upper()}] no response for market {mid}")
        return

    trade = response.get("trade", "SKIP")
    if trade not in ("YES", "NO", "SKIP"):
        trade = "SKIP"
    if trade == "SKIP":
        log(f"[SIGNAL] SKIP ({llm_used}) market={mid}")
        return

    # ── Step 10: apply temporal ceiling post-Gemini ───────────────────────────
    raw_conf   = max(0, min(100, int(response.get("confidence", 0))))
    confidence = min(raw_conf, int(ceiling))
    edge       = float(response.get("edge_estimate_cents", 0))
    pos_size   = max(0.0, min(0.25, float(response.get("position_size_pct", 0.0))))

    # ── Step 11: validate_signal gate ────────────────────────────────────────
    sig_candidate = {
        "trade":                    trade,
        "confidence":               confidence,
        "edge_estimate_cents":      edge,
        "research_block_fetched":   True,
        "now_utc_at_scoring":       now_utc.isoformat(),
        "oldest_source_age_hours":  rb.get("oldest_source_age_hours", 999),
        "newest_source_age_minutes":rb.get("newest_source_age_minutes", 999),
    }
    valid, val_reason = validate_signal(sig_candidate, market)
    if not valid:
        log(f"[VALIDATE] SKIP market={mid} reason={val_reason} conf={confidence}% edge={edge:+.1f}¢")
        return

    # ── Step 12: store to ai_signals with all new fields ─────────────────────
    live_ctx_ok   = (rb.get("live_context") or {}).get("status") in ("ok", "partial")
    shock_meta    = (event.get("metadata") or {}) if event.get("event_type") == "price_shock" else {}
    impact_data   = (event.get("metadata") or {}).get("impact") or {}
    master_impact = impact_data.get("master_impact_score", 50)
    impact_tier_v = impact_data.get("impact_tier", "MEDIUM")
    conn.execute(
        """INSERT OR IGNORE INTO ai_signals
           (news_signal_id, market_id, news_url, trade, confidence,
            edge_estimate_cents, reasoning, counterargument,
            time_sensitivity, signal_quality, position_size_pct, model_used,
            research_block_fetched, now_utc_at_scoring,
            oldest_source_age_hours, newest_source_age_minutes,
            sources_reviewed, stale_sources_excluded,
            temporal_ceiling_applied, research_gaps, temporal_warning,
            primary_source_used, key_data_point,
            human_state,
            live_context_fetched, any_source_is_fallback,
            signed_delta_cents, shock_detected_at,
            master_impact_score, impact_tier,
            created_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (news_signal_id, mid, url, trade, confidence,
         edge,
         response.get("reasoning", ""),
         response.get("counterargument", ""),
         response.get("time_sensitivity", "LOW_PRIORITY"),
         response.get("signal_quality", "WEAK"),
         pos_size, f"{llm_used}:{model}",
         1, now_utc.isoformat(),
         rb.get("oldest_source_age_hours"),
         rb.get("newest_source_age_minutes"),
         rb.get("source_count", 0),
         rb.get("sources_rejected_as_stale", 0),
         ceiling,
         response.get("research_gaps", ""),
         response.get("temporal_warning", "NONE"),
         response.get("primary_source_used", ""),
         response.get("key_data_point", ""),
         json.dumps({**vibe_data, "llm_analysis": response.get("human_state", {})}),
         1 if live_ctx_ok else 0,
         1 if any_fallback else 0,
         shock_meta.get("signed_delta_cents"),
         shock_meta.get("shock_detected_at"),
         master_impact, impact_tier_v,
         now_utc.isoformat())
    )
    conn.commit()

    # ── Step 13: log in canonical format ─────────────────────────────────────
    log(f"[{llm_used.upper()}] {GROQ_MODELS[_groq_model_idx % len(GROQ_MODELS)] if llm_used=='groq' else model} → '{market.get('question','')[:50]}' rel={relevance:.0f} "
        f"sources={rb.get('source_count',0)} stale_excluded={rb.get('sources_rejected_as_stale',0)} "
        f"quality={rb.get('research_quality','?')} ceiling={ceiling:.0f}% "
        f"newest_src={rb.get('newest_source_age_minutes','?'):.0f}min "
        f"oldest_src={rb.get('oldest_source_age_hours','?'):.1f}h "
        f"→ trade={trade} conf={confidence}% edge={edge:+.1f}¢ scored_at={now_utc.isoformat()}")
    log(f"[SIGNAL] {trade} conf={confidence}% edge={edge:+.1f}¢ "
        f"qual={response.get('signal_quality','?')} "
        f"ts={response.get('time_sensitivity','?')} "
        f"— '{market.get('question','')[:50]}'")


# ═══════════════════════════════════════════════════════════════════════════════
#  NARRATIVE INTELLIGENCE LAYER — high-authority social/political signals
# ═══════════════════════════════════════════════════════════════════════════════

_NARRATIVE_PROMPT_TEMPLATE = """You are a market intelligence analyst specializing in political and social signal interpretation.
Analyze this high-authority post for market-relevant subtext and psychological signals.

HANDLE: {handle}
PLATFORM: {platform}
POST: {headline}
PUBLISHED: {published_at}

PRIOR POSTS FROM SAME HANDLE (last 24h, market-relevant):
{prior_posts}

MARKET UNDER ANALYSIS:
Question  : {question}
YES price : {yes_price:.1f}¢
Category  : {category}
Closes in : {h_close:.2f} hours

ANALYSIS REQUIREMENTS:
1. INTENT DETECTION: What is the poster signaling (policy intent, negotiating position, distraction)?
2. PRECEDENT MATCH: Do prior posts establish a pattern? Does this continue or break it?
3. MARKET IMPACT: Direct or indirect effect on this market? Confidence in direction?
4. PSYCHOLOGICAL SUBTEXT: Is this a trial balloon, commitment, or noise?
5. TIME HORIZON: How long until market prices this in?

OUTPUT — STRICT JSON ONLY. NO PREAMBLE. NO MARKDOWN.
{{
  "trade": "YES" | "NO" | "SKIP",
  "confidence": <integer 0-100>,
  "edge_estimate_cents": <float>,
  "position_size_pct": <float 0.0-0.25>,
  "time_sensitivity": "ACT_NOW" | "WAIT_1H" | "WAIT_4H" | "LOW_PRIORITY",
  "signal_quality": "STRONG" | "MODERATE" | "WEAK",
  "primary_source_used": "{handle} post, age {age_min:.0f}min",
  "key_data_point": "<decisive phrase or pattern>",
  "freshest_source_age_minutes": {age_min:.1f},
  "oldest_source_used_age_minutes": {age_min:.1f},
  "temporal_ceiling_applied": 85,
  "reasoning": "<narrative/psychological analysis, 4-6 sentences>",
  "counterargument": "<why this read could be wrong>",
  "sources_reviewed": 1,
  "stale_sources_excluded": 0,
  "research_gaps": "<what additional context would sharpen the call>",
  "temporal_warning": "NONE",
  "scored_at_utc": "{scored_at}"
}}"""


async def run_narrative_scorer(event: dict, match: dict,
                                news_signal_id: int, conn: sqlite3.Connection):
    """High-authority social signal scorer — psychological subtext analysis."""
    now_utc  = get_now_utc()
    market   = match["market"]
    mid      = market["id"]
    url      = event.get("url", "")
    meta     = event.get("metadata") or {}
    handle   = meta.get("handle", event.get("source", "unknown"))
    platform = meta.get("platform", "social")

    # Dedup
    if already_scored(conn, url, event.get("url_hash", ""), mid):
        return

    pub_ts  = parse_to_utc(event.get("published_at"))
    age_min = age_minutes(pub_ts) if pub_ts else 0

    # Fetch prior posts from same handle in last 24h
    cutoff_24h = (now_utc - timedelta(hours=24)).isoformat()
    prior_rows = conn.execute(
        """SELECT headline, published_at FROM raw_events
           WHERE source LIKE ? AND event_type='social' AND ingested_at > ?
             AND url_hash != ?
           ORDER BY ingested_at DESC LIMIT 5""",
        (f"%{handle}%", cutoff_24h, event.get("url_hash", ""))
    ).fetchall()
    prior_text = "\n".join(
        f"  [{i+1}] {r['headline'][:120]} ({r['published_at']})"
        for i, r in enumerate(prior_rows)
    ) or "  [no prior posts found]"

    # ENGINE 3.5: Narrative Vibe Calculation
    vibe_data = await vibe_engine.calculate_human_vibe(
        market, event, [r['headline'] for r in prior_rows], call_groq_api, call_gemini_safe
    )
    vibe_data["correlation"] = vibe_engine.correlate_news_impact(event.get("published_at"), [])

    prompt = _NARRATIVE_PROMPT_TEMPLATE.format(
        handle      = handle,
        platform    = platform,
        headline    = event.get("headline", ""),
        published_at= event.get("published_at", ""),
        prior_posts = prior_text,
        question    = market.get("question", ""),
        yes_price   = (market.get("yes_price") or 0.5) * 100,
        category    = market.get("category") or "Other",
        h_close     = market.get("hours_to_close") or 0,
        age_min     = age_min,
        scored_at   = now_utc.isoformat(),
    )

    log(f"[NARRATIVE] handle={handle} market={mid} age={age_min:.0f}min")
    response = None
    fail_reason = None
    if GROQ_API_KEY:
        await groq_rate_limit()
        log(f"[GROQ] narrative model={GROQ_MODELS[_groq_model_idx % len(GROQ_MODELS)]} market={mid}")
        response = await call_groq_api(prompt, task="any")
    if response is None:
        await gemini_rate_limit()
        response, fail_reason = await call_gemini_safe(prompt, GEMINI_PRO, mid, _health_monitor)
    if not response:
        log(f"[NARRATIVE] no response market={mid} reason={fail_reason}")
        return

    trade = response.get("trade", "SKIP")
    if trade not in ("YES", "NO"):
        return

    confidence = max(0, min(85, int(response.get("confidence", 0))))
    edge       = float(response.get("edge_estimate_cents", 0))
    pos_size   = max(0.0, min(0.25, float(response.get("position_size_pct", 0.0))))

    sig_candidate = {
        "trade": trade, "confidence": confidence, "edge_estimate_cents": edge,
        "research_block_fetched": True, "now_utc_at_scoring": now_utc.isoformat(),
        "oldest_source_age_hours": age_min / 60, "newest_source_age_minutes": age_min,
    }
    valid, val_reason = validate_signal(sig_candidate, market)
    if not valid:
        log(f"[NARRATIVE] SKIP market={mid} reason={val_reason}")
        return

    impact_data   = (event.get("metadata") or {}).get("impact") or {}
    master_impact = impact_data.get("master_impact_score", 50)
    impact_tier   = impact_data.get("impact_tier", "MEDIUM")

    conn.execute(
        """INSERT OR IGNORE INTO ai_signals
           (news_signal_id, market_id, news_url, trade, confidence,
            edge_estimate_cents, reasoning, counterargument,
            time_sensitivity, signal_quality, position_size_pct, model_used,
            research_block_fetched, now_utc_at_scoring,
            oldest_source_age_hours, newest_source_age_minutes,
            sources_reviewed, stale_sources_excluded,
            temporal_ceiling_applied, research_gaps, temporal_warning,
            primary_source_used, key_data_point,
            human_state,
            live_context_fetched, any_source_is_fallback,
            master_impact_score, impact_tier, narrative_signal,
            created_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (news_signal_id, mid, url, trade, confidence,
         edge,
         response.get("reasoning", ""),
         response.get("counterargument", ""),
         response.get("time_sensitivity", "LOW_PRIORITY"),
         response.get("signal_quality", "WEAK"),
         pos_size, GEMINI_PRO,
         1, now_utc.isoformat(),
         age_min / 60, age_min,
         1, 0,
         85.0,
         response.get("research_gaps", ""),
         "NONE",
         response.get("primary_source_used", ""),
         response.get("key_data_point", ""),
         json.dumps({**vibe_data, "llm_narrative_analysis": response.get("human_state", {})}),
         0, 0,
         master_impact, impact_tier, 1,
         now_utc.isoformat())
    )
    conn.commit()
    log(f"[NARRATIVE] {GEMINI_PRO} → '{market.get('question','')[:50]}' "
        f"handle={handle} trade={trade} conf={confidence}% edge={edge:+.1f}¢")


# ═══════════════════════════════════════════════════════════════════════════════
#  SIGNAL DISPATCHER — glue between Engine 1 → 2 → 3
# ═══════════════════════════════════════════════════════════════════════════════

async def _guarded_scorer(coro, label: str = "scorer"):
    """Wrap a scorer coroutine so crashes are logged and health-monitored."""
    try:
        await coro
    except Exception as exc:
        log(f"[{label.upper()}] unhandled: {type(exc).__name__}: {exc}")
        if _health_monitor:
            _health_monitor.record_failure(label, str(exc)[:120])


async def signal_dispatcher(conn: sqlite3.Connection):
    """
    Reads get_raw_queue(), runs Engine 2 relevance check, saves news_signals,
    spawns Engine 3 Gemini tasks for high-relevance matches.
    """
    log("[DISPATCH] dispatcher started")
    dispatch_sem = asyncio.Semaphore(5)

    # Pre-fetch the top 178 political/geopolitical markets from curated table
    def get_tracked_markets(conn):
        rows = conn.execute(
            "SELECT t.id, t.question, t.category, "
            "m.yes_price, m.no_price, m.opening_yes_price, m.spread, "
            "m.liquidity, m.hours_to_close, m.volatile_score, m.volume, "
            "m.volume_24hr, m.slug, m.event_title "
            "FROM top_target_markets t "
            "LEFT JOIN markets m ON t.id = m.id"
        ).fetchall()
        markets = [dict(r) for r in rows]
        for m in markets:
            if not m.get("category") or m["category"] in ("Unknown", ""):
                m["category"] = infer_event_category(m.get("question", ""))
        return markets

    # In main(), fetch tracked_markets once
    tracked_markets = get_tracked_markets(conn)
    log(f"✓  Tracking {len(tracked_markets)} political/geopolitical markets")
    markets_by_id = {m["id"]: m for m in tracked_markets}

    async def handle(event: dict):
        async with dispatch_sem:
            try:
                # Use the pre-fetched tracked_markets
                matches = await groq_relevance_classification(event, tracked_markets)

                # ... (rest of the logic)

                # For price_shock events the source market is known — inject it
                # with high relevance so it always reaches Gemini even if the
                # token-based scorer misses it (sports team names, etc.)
                if event.get("event_type") == "price_shock":
                    src_id = (event.get("metadata") or {}).get("market_id")
                    if src_id and src_id in markets_by_id:
                        already = any(m["market"]["id"] == src_id for m in matches)
                        if not already:
                            src_mkt = markets_by_id[src_id]
                            direction, strength = detect_direction(event.get("headline",""))
                            matches.insert(0, {
                                "market":          src_mkt,
                                "relevance_score": 88.0,
                                "direction":       direction,
                                "entities":        {},
                                "virality":        90.0,
                            })

                if not matches:
                    log(f"[SIGNAL] No relevance matches for '{event.get('headline','')[:60]}' "
                        f"from {event.get('source','?')} — relevance classifier returned empty")
                    return

                # Insert raw_event row if not already in DB (weather/shock added it already)
                re_row = conn.execute(
                    "SELECT id FROM raw_events WHERE url_hash=?",
                    (event.get("url_hash", ""),)
                ).fetchone()
                if re_row:
                    re_id = re_row["id"]
                else:
                    cur = conn.execute(
                        """INSERT OR IGNORE INTO raw_events
                           (source,headline,body,url,url_hash,published_at,
                            source_credibility,event_type,metadata,ingested_at)
                           VALUES (?,?,?,?,?,?,?,?,?,?)""",
                        (event["source"], event["headline"], event.get("body",""),
                         event.get("url",""), event.get("url_hash",""),
                         event.get("published_at", utcnow()),
                         event.get("source_credibility", 70),
                         event.get("event_type","rss"),
                         json.dumps(event.get("metadata",{})),
                         event.get("ingested_at", utcnow()))
                    )
                    conn.commit()
                    re_id = cur.lastrowid

                for match in matches:
                    mkt = match["market"]

                    # ── UNIFIED IMPACT ASSESSMENT (NEW) ──
                    # Assess news impact across 4 dimensions before storing signal
                    recent_events = conn.execute(
                        """SELECT headline, source, published_at FROM raw_events
                           WHERE ingested_at > ?
                           ORDER BY ingested_at DESC LIMIT 20""",
                        ((datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat(),)
                    ).fetchall()
                    recent_list = [{"headline": r[0], "source": r[1], "published_at": r[2]} for r in recent_events]

                    # ── FRESHNESS PRE-FILTER ──
                    # Skip news older than 2 hours (only process breaking/fresh news)
                    pub_timestamp = event.get("published_at")
                    if pub_timestamp:
                        try:
                            if isinstance(pub_timestamp, str):
                                pub_dt = dateutil_parser.parse(pub_timestamp)
                            else:
                                pub_dt = pub_timestamp

                            # Ensure UTC-aware
                            if pub_dt.tzinfo is None:
                                pub_dt = pub_dt.replace(tzinfo=timezone.utc)

                            age_minutes = (datetime.now(timezone.utc) - pub_dt).total_seconds() / 60
                            AGE_LIMIT_MIN = 360  # 6 hours (realistic for RSS/API delays)

                            if age_minutes > AGE_LIMIT_MIN:
                                log(f"[FRESHNESS] {age_minutes:.0f}min old - SKIP "
                                    f"'{event.get('headline','')[:50]}' from {event.get('source','?')}")
                                continue
                        except Exception as e:
                            log(f"[FRESHNESS] parse error: {str(e)[:50]}")

                    impact = await apply_unified_impact_assessment(
                        event, mkt, recent_list, conn
                    )

                    # FILTER: Skip if impact score < 40 (very low tier)
                    # Relevance filter already ensures quality (MIN_RELEVANCE >= 50)
                    if impact["impact_score"] < 40:
                        log(f"[IMPACT] {impact['impact_score']:.0f}/100 - SKIP "
                            f"{match['direction']:13} '{mkt.get('question','')[:50]}' "
                            f"({impact.get('reasoning','low_impact')[:40]})")
                        continue

                    # Save news_signal
                    cur2 = conn.execute(
                        """INSERT INTO news_signals
                           (raw_event_id,market_id,relevance_score,direction,
                            category_match,entity_matches,virality_score,created_at)
                           VALUES (?,?,?,?,?,?,?,?)""",
                        (re_id, mkt["id"], match["relevance_score"],
                         match["direction"], mkt.get("category","Other"),
                         json.dumps(match["entities"]),
                         match["virality"], utcnow())
                    )
                    conn.commit()
                    ns_id = cur2.lastrowid

                    log(f"[SIGNAL] Impact={impact['impact_score']:.0f} "
                        f"Rel={match['relevance_score']:.0f}/100 "
                        f"{match['direction']:13} '{mkt.get('question','')[:50]}'")

                    # ── ENGINE 3: GEMINI DEEP RESEARCH ──
                    # Spawn Gemini scorer task (non-blocking)
                    if GEMINI_API_KEY:
                        asyncio.create_task(
                            _guarded_scorer(
                                run_gemini_scorer(event, match, ns_id, conn, model_override=GEMINI_FLASH),
                                "gemini"
                            )
                        )

            except Exception as e:
                log(f"[DISPATCH] error: {e}")

    while True:
        event = await get_raw_queue().get()
        asyncio.create_task(handle(event))
        get_raw_queue().task_done()


# ═══════════════════════════════════════════════════════════════════════════════
#  ENGINE 4 — SIGNAL AGGREGATOR
# ═══════════════════════════════════════════════════════════════════════════════

def rank_score(confidence: int, edge: float, volatile_score: float,
               h_close: float, master_impact_score: float = 50) -> float:
    """
    Composite ranking: urgency × capital_velocity × impact.
    Capital velocity penalises long-duration markets relative to short ones —
    a 4¢ edge over 60 days competes with a 4¢ edge in 12 hours for the same
    capital, so the 12-hour market must score far higher.
    """
    if (h_close or 0) <= 0:
        return 0.0  # expired — never surface
    h = float(h_close)

    # Hard capital rot guard: long-duration + small edge = 0, never surface
    if h > 60 * 24 and edge < 10.0:
        return 0.0

    # Urgency curve: step function rewarding near-close markets
    if h < 1:
        urgency = 3.0
    elif h < 6:
        urgency = 2.0
    elif h < 24:
        urgency = 1.2
    elif h < 72:
        urgency = 0.8
    else:
        urgency = 0.5

    # Capital velocity: continuous penalty for capital lock-up duration.
    # Normalised so 24h = 1.0. Uses sqrt to avoid over-penalising 48–72h markets.
    # Floor at 0.05 so genuinely high-edge long-term signals can still surface.
    velocity = min(2.5, max(0.05, (24.0 / h) ** 0.5))

    activation_w = max(0.1, (volatile_score or 0) / 100)
    impact_mult  = 0.5 + (min(100.0, max(0.0, master_impact_score)) / 100)  # 0.5–1.5×

    return confidence * max(edge, 0) * activation_w * urgency * velocity * 10 * impact_mult

async def aggregator(conn: sqlite3.Connection):
    """
    Every 30s: query ai_signals, compute top-5, validate before broadcast.
    Expired markets never surface. Signals without research block are excluded.
    """
    # top_signals table is created in PIPELINE_DDL; no inline DDL needed here
    log("[AGG] aggregator started")

    while True:
        await asyncio.sleep(30)
        try:
            cutoff = (get_now_utc() - timedelta(hours=SIGNAL_TTL_H)).isoformat()
            rows = conn.execute(
                """SELECT a.id, a.market_id, a.trade, a.confidence,
                          a.edge_estimate_cents, a.reasoning, a.counterargument,
                          a.time_sensitivity, a.signal_quality, a.position_size_pct,
                          a.model_used, a.created_at, a.news_url,
                          a.research_block_fetched, a.now_utc_at_scoring,
                          a.oldest_source_age_hours, a.newest_source_age_minutes,
                          a.sources_reviewed, a.stale_sources_excluded,
                          a.temporal_ceiling_applied, a.temporal_warning,
                          a.master_impact_score, a.impact_tier, a.narrative_signal,
                          m.question, m.yes_price, m.no_price, m.category,
                          m.slug, m.hours_to_close, m.hours_to_close_updated_at,
                          m.volatile_score,
                          m.liquidity, m.volume_24hr, m.active, m.spread,
                          COALESCE(re.headline, a.news_url, '') AS headline,
                          COALESCE(re.source, 'price_shock') AS source,
                          COALESCE(re.source_credibility, 70) AS source_credibility,
                          COALESCE(re.event_type, 'shock') AS event_type
                   FROM ai_signals a
                   JOIN markets m            ON a.market_id      = m.id
                   LEFT JOIN news_signals ns ON a.news_signal_id = ns.id
                   LEFT JOIN raw_events re   ON ns.raw_event_id  = re.id
                   WHERE a.created_at > ?
                     AND a.trade IN ('YES','NO')
                     AND m.hours_to_close > 0.25
                     AND m.active = 1
                     AND m.hours_to_close_updated_at IS NOT NULL
                     AND datetime(m.hours_to_close_updated_at,
                           '+' || CAST(ROUND(m.hours_to_close * 3600) AS INTEGER) || ' seconds'
                         ) > datetime('now')
                   ORDER BY a.created_at DESC
                   LIMIT 200""",
                (cutoff,)
            ).fetchall()

            scored = []
            for r in rows:
                d = dict(r)
                h_close = d.get("hours_to_close") or 0

                # Pre-broadcast assertion: hours_to_close must be positive
                if h_close <= 0:
                    log(f"[AGG] SKIP broadcast market={d['market_id']} reason=EXPIRED")
                    continue

                # Validate signal before including
                sig_check = {
                    "trade":                    d["trade"],
                    "confidence":               d["confidence"],
                    "edge_estimate_cents":      d["edge_estimate_cents"],
                    "research_block_fetched":   d.get("research_block_fetched", 0),
                    "now_utc_at_scoring":       d.get("now_utc_at_scoring"),
                    "oldest_source_age_hours":  d.get("oldest_source_age_hours", 999),
                    "newest_source_age_minutes":d.get("newest_source_age_minutes", 999),
                }
                mkt_check = {
                    "hours_to_close":            h_close,
                    "hours_to_close_updated_at": d.get("hours_to_close_updated_at"),
                    "active":                    d.get("active", 1),
                    "liquidity":                 d.get("liquidity", 0),
                    "spread":                    d.get("spread", 0),
                }
                valid, val_reason = validate_signal(sig_check, mkt_check)
                if not valid:
                    log(f"[AGG] SKIP broadcast market={d['market_id']} reason={val_reason}")
                    continue

                d["rank_score"] = rank_score(
                    d["confidence"], d["edge_estimate_cents"] or 0,
                    d["volatile_score"] or 0, h_close,
                    d.get("master_impact_score") or 50
                )
                pm_url = f"https://polymarket.com/event/{d['slug']}" if d.get("slug") else ""
                d["polymarket_url"] = pm_url
                d["summary"] = (
                    f"BET {d['trade']} on {(d['question'] or '')[:50]} — "
                    f"{d['source']} signal, conf={d['confidence']}%, "
                    f"edge≈{d['edge_estimate_cents'] or 0:+.1f}¢, {h_close:.1f}h to close"
                )
                scored.append(d)

            # ── SAE gate: fetch live order book for top-20 candidates ──────────
            # Rank first, then check only the candidates that could make top-5.
            # This caps CLOB API calls to ≤20 per 30s cycle.
            pre_ranked = sorted(scored, key=lambda x: -x["rank_score"])[:20]

            try:
                async with httpx.AsyncClient(timeout=8) as depth_client:
                    depth_tasks = [
                        _fetch_market_depth(str(d["market_id"]), depth_client)
                        for d in pre_ranked
                    ]
                    depth_results = await asyncio.gather(*depth_tasks,
                                                         return_exceptions=True)

                for d, depth_result in zip(pre_ranked, depth_results):
                    depth = None if isinstance(depth_result, Exception) else depth_result
                    yes_p = float(d.get("yes_price") or 0.5)
                    trade = d.get("trade", "YES")
                    base_edge = float(d.get("edge_estimate_cents") or 0)

                    adj_edge, max_size = calculate_slippage_adjusted_edge(
                        depth,
                        base_edge,
                        trade,
                        yes_p,
                        target_size_dollars=500.0,
                    )
                    d["slippage_adjusted_edge_cents"] = round(adj_edge, 2)
                    d["max_safe_size_dollars"]        = round(max_size, 2)
                    d["order_book_fetched"]           = depth is not None

                    log(f"[SAE] market={d['market_id']} "
                        f"base={base_edge:+.1f}¢ adj={adj_edge:+.1f}¢ "
                        f"max_size=${max_size:.0f} "
                        f"ob={'live' if depth else 'conservative'} "
                        f"{'→ DROPPED' if max_size == 0 else '→ OK'}")

            except Exception as sae_err:
                log(f"[SAE] depth fetch error: {sae_err} — using conservative fallback for all")
                for d in pre_ranked:
                    yes_p = float(d.get("yes_price") or 0.5)
                    base_edge = float(d.get("edge_estimate_cents") or 0)
                    adj_edge, max_size = calculate_slippage_adjusted_edge(
                        None, base_edge, d.get("trade", "YES"), yes_p)
                    d["slippage_adjusted_edge_cents"] = round(adj_edge, 2)
                    d["max_safe_size_dollars"]        = round(max_size, 2)
                    d["order_book_fetched"]           = False

            # Drop signals the order book says are not executable
            viable = [d for d in pre_ranked if d["max_safe_size_dollars"] > 0]
            dropped = len(pre_ranked) - len(viable)
            if dropped:
                log(f"[SAE] dropped {dropped} signal(s) with max_safe_size=0 "
                    f"({len(viable)} viable)")

            # Re-rank by slippage_adjusted_edge_cents — base rank_score used
            # pre-SAE ordering; final cut must reflect actual net edge after slippage.
            viable.sort(key=lambda x: -x.get("slippage_adjusted_edge_cents", 0))
            top5 = viable[:5]

            # Record cycle health (zero-output alert fires after 3 empty cycles)
            if _health_monitor:
                _health_monitor.record_aggregator_cycle(len(top5))

            if top5:
                health_snap = _health_monitor.snapshot() if _health_monitor else {}
                payload = {"signals": top5, "health": health_snap}
                conn.execute("DELETE FROM top_signals")
                conn.execute(
                    "INSERT INTO top_signals (fetched_at, payload) VALUES (?,?)",
                    (utcnow(), json.dumps(payload, default=str))
                )
                conn.commit()
                best = top5[0]
                log(f"[AGG] top-5 updated — best: conf={best['confidence']}% "
                    f"adj_edge={best.get('slippage_adjusted_edge_cents','?'):+}¢ "
                    f"max_size=${best.get('max_safe_size_dollars',0):.0f} "
                    f"ceiling={best.get('temporal_ceiling_applied','?')} "
                    f"'{(best['question'] or '')[:50]}'")

        except Exception as e:
            log(f"[AGG] error: {e}")


# ═══════════════════════════════════════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════════════════════════════════════

async def run_accuracy_tracker(conn: sqlite3.Connection):
    """
    Hourly: score resolved signals with Brier scoring.
    Updates dynamic_credibility and dynamic_calibration tables.
    Brier score = (confidence/100 - final_yes)^2, lower is better.
    """
    log("[ACCURACY] accuracy tracker started")
    await asyncio.sleep(300)   # give pipeline time to produce signals first

    while True:
        try:
            # Find ai_signals for markets that have resolved (final_price IS NOT NULL)
            # and haven't been scored yet
            rows = conn.execute(
                """SELECT a.id, a.market_id, a.confidence, a.trade,
                          a.model_used, a.created_at,
                          m.category, m.final_price,
                          COALESCE(re.source, 'unknown') AS source_name,
                          COALESCE(a.impact_tier, 'MEDIUM') AS impact_tier,
                          'UNKNOWN' AS lag_tier
                   FROM ai_signals a
                   JOIN markets m ON a.market_id = m.id
                   LEFT JOIN news_signals ns ON a.news_signal_id = ns.id
                   LEFT JOIN raw_events re   ON ns.raw_event_id  = re.id
                   WHERE m.final_price IS NOT NULL
                     AND a.id NOT IN (SELECT signal_id FROM signal_accuracy)
                   LIMIT 100"""
            ).fetchall()

            scored_count = 0
            for row in rows:
                conf       = row["confidence"] or 50
                trade      = row["trade"]
                final_yes  = row["final_price"]   # 0.0 or 1.0 (resolved)
                if final_yes is None:
                    continue

                # Brier score — lower is better (0=perfect, 1=worst)
                p_yes     = conf / 100.0 if trade == "YES" else 1.0 - conf / 100.0
                brier     = (p_yes - final_yes) ** 2
                was_right = int((trade == "YES" and final_yes >= 0.5) or
                                (trade == "NO"  and final_yes < 0.5))

                conn.execute(
                    """INSERT OR IGNORE INTO signal_accuracy
                       (signal_id, market_id, category, was_correct, brier_score,
                        model_used, source_name, lag_tier, impact_tier,
                        confidence_at_signal, actual_resolution, recorded_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (row["id"], row["market_id"], row["category"],
                     was_right, round(brier, 4),
                     row["model_used"], row["source_name"],
                     row.get("lag_tier", "UNKNOWN"), row["impact_tier"],
                     conf, final_yes, utcnow())
                )

                # Update dynamic_credibility for this source × category
                src   = row["source_name"]
                cat   = row["category"] or "Other"
                base  = STATIC_CREDIBILITY.get(src, 70)
                # accuracy of this single signal: 1 if correct, 0 if wrong
                accuracy  = 1.0 - brier   # proxy: brier near 0 = accurate
                new_score = max(30.0, min(99.0, base + (accuracy - 0.5) * 40))
                conn.execute(
                    """INSERT INTO dynamic_credibility (source_name, category, score, updated_at)
                       VALUES (?,?,?,?)
                       ON CONFLICT(source_name, category) DO UPDATE SET
                         score = (score * 0.9 + excluded.score * 0.1),
                         updated_at = excluded.updated_at""",
                    (src, cat, new_score, utcnow())
                )

                # Update dynamic_calibration for this model × category
                model_used = row["model_used"] or "unknown"
                cal_row    = conn.execute(
                    "SELECT avg_brier, sample_size FROM dynamic_calibration "
                    "WHERE model_used=? AND category=?", (model_used, cat)
                ).fetchone()
                if cal_row:
                    n        = cal_row["sample_size"] + 1
                    avg_b    = (cal_row["avg_brier"] * cal_row["sample_size"] + brier) / n
                    half_adj = 1.0 + (0.25 - avg_b) * 2   # >1 if well-calibrated
                    conn.execute(
                        """UPDATE dynamic_calibration
                           SET avg_brier=?, sample_size=?, half_life_adj=?, updated_at=?
                           WHERE model_used=? AND category=?""",
                        (round(avg_b, 4), n, round(half_adj, 3), utcnow(), model_used, cat)
                    )
                else:
                    conn.execute(
                        """INSERT INTO dynamic_calibration
                           (model_used, category, avg_brier, sample_size, half_life_adj, updated_at)
                           VALUES (?,?,?,?,?,?)""",
                        (model_used, cat, round(brier, 4), 1, 1.0, utcnow())
                    )

                scored_count += 1

            conn.commit()
            if scored_count:
                log(f"[ACCURACY] scored {scored_count} resolved signals")

        except Exception as e:
            log(f"[ACCURACY] error: {e}")

        await asyncio.sleep(3600)   # hourly


async def cleanup_task(conn: sqlite3.Connection):
    """Every 5 min: expire closed markets, purge stale signals and raw events."""
    log("[CLEANUP] task started")
    while True:
        await asyncio.sleep(300)
        try:
            now_iso = get_now_utc().isoformat()
            # Mark markets as inactive if hours_to_close went negative
            conn.execute(
                "UPDATE markets SET active=0 WHERE hours_to_close < 0 AND active=1"
            )
            # Remove ai_signals for now-inactive markets
            conn.execute(
                "DELETE FROM ai_signals WHERE market_id IN "
                "(SELECT id FROM markets WHERE active=0)"
            )
            # Purge news_signals older than 4h
            cutoff_4h = (get_now_utc() - timedelta(hours=4)).isoformat()
            conn.execute("DELETE FROM news_signals WHERE created_at < ?", (cutoff_4h,))
            # Purge raw_events older than 24h
            cutoff_24h = (get_now_utc() - timedelta(hours=24)).isoformat()
            conn.execute("DELETE FROM raw_events WHERE ingested_at < ?", (cutoff_24h,))
            conn.commit()
            # Prune _social_seen keys whose timestamp lists are empty (prevents unbounded growth)
            stale_keys = [k for k, v in _social_seen.items() if not v]
            for k in stale_keys:
                del _social_seen[k]
            log(f"[CLEANUP] completed at {now_iso}")
        except Exception as e:
            log(f"[CLEANUP] error: {e}")


async def main():
    global _gemini_lock, _groq_rate_lock, _groq_idx_lock, _health_monitor, _fallback_store
    global _embed_model, _market_vectors_lock, _llm_gate
    _gemini_lock         = asyncio.Lock()
    _groq_rate_lock      = asyncio.Lock()
    _groq_idx_lock       = asyncio.Lock()
    _market_vectors_lock = asyncio.Lock()
    _llm_gate            = asyncio.Semaphore(1)  # Strict serialization to prevent 429s
    global _groq_model_idx
    _groq_model_idx     = 0  # always start on 70b

    # Initialize Groq rate limiter with 3 API keys
    if GROQ_RATE_LIMITER_AVAILABLE:
        groq_keys = [
            os.getenv("GROQ_API_KEY_1", ""),
            os.getenv("GROQ_API_KEY_2", ""),
            os.getenv("GROQ_API_KEY_3", ""),
        ]
        if all(groq_keys):
            _groq_limiter.init_rotator(groq_keys)
            log(f"✓  Groq rate limiter initialized with 3 keys (14.4K RPD each, 20 RPM limit)")
        else:
            log("⚠  Incomplete Groq keys in .env — rate limiter disabled")
    else:
        log("⚠  groq_rate_limiter module not available")

    if not GEMINI_API_KEY:
        log("⚠  GEMINI_API_KEY not set — Engine 3 (Gemini) disabled. "
            "Engines 1 & 2 will still run.")
    else:
        log(f"✓  Gemini key present. Flash={GEMINI_FLASH} Pro={GEMINI_PRO}")

    conn = open_pipeline_db()
    _health_monitor = PipelineHealthMonitor(conn)
    _fallback_store = FallbackDataStore(conn)
    log(f"✓  DB connected: {DB_PATH}")
    log(f"✓  Health monitor and fallback store initialized")

    if NEWSAPI_KEY:
        log(f"✓  NewsAPI key present — 100 req/day, 15min cycle")
    else:
        log("⚠  NEWSAPI_KEY not set — NewsAPI disabled")
    if NEWSDATA_KEY:
        log(f"✓  NewsData key present — 200 credits/day, 8min cycle")
    else:
        log("⚠  NEWSDATA_KEY not set — NewsData disabled")

    # Load embedding model (blocking, once, before event loop tasks start)
    if EMBEDDINGS_AVAILABLE:
        try:
            loop = asyncio.get_event_loop()
            _embed_model = await loop.run_in_executor(
                None, lambda: SentenceTransformer("all-MiniLM-L6-v2")
            )
            log("✓  SentenceTransformer 'all-MiniLM-L6-v2' loaded")
        except Exception as exc:
            log(f"⚠  Embedding model load failed: {exc}")
    else:
        log("⚠  sentence-transformers not installed — semantic matching disabled")

    if BM25_AVAILABLE:
        log("✓  rank_bm25 available — BM25 matching enabled")
    else:
        log("⚠  rank_bm25 not installed — BM25 matching disabled")

    if IMPACT_AVAILABLE:
        log("✓  news_impact module loaded — impact enrichment enabled")
    else:
        log("⚠  news_impact not available — impact enrichment disabled")

    # Run all engines concurrently, isolated from each other
    tasks = [
        asyncio.create_task(_safe("SERPER",   serper_poller,              conn)),
        asyncio.create_task(_safe("RSS",      rss_poller,                 conn)),
        asyncio.create_task(_safe("NEWSAPI",  newsapi_poller,             conn)),
        asyncio.create_task(_safe("NEWSDATA", newsdata_poller,            conn)),
        asyncio.create_task(_safe("GNEWS",    gnews_poller,               conn)),
        # social_feed_poller removed — TruthSocial 403, Nitter dead
        # DISABLED: weather_poller — not needed for political/geopolitical-only pipeline
        # asyncio.create_task(_safe("WX",       weather_poller,             conn)),
        asyncio.create_task(_safe("SHOCK",    price_shock_detector,       conn)),
        asyncio.create_task(_safe("KALSHI",   kalshi_watcher,             conn)),
        asyncio.create_task(_safe("DISP",     signal_dispatcher,          conn)),
        asyncio.create_task(_safe("AGG",      aggregator,                 conn)),
        asyncio.create_task(_safe("ACCURACY", run_accuracy_tracker, conn)),
        asyncio.create_task(_safe("CLEANUP",  cleanup_task,         conn)),
    ]
    if weather_arb_poller:
        tasks.append(asyncio.create_task(_safe("WX-ARB", weather_arb_poller, conn)))
    if EMBEDDINGS_AVAILABLE and _embed_model is not None:
        tasks.append(asyncio.create_task(_safe("EMBED", embedding_refresh_task, conn)))

    log(f"✓  {len(tasks)} pipeline tasks started")
    log(f"   Serper:   ENGINE 1 — {len(_SERPER_QUERIES)} queries, 1 per 18min (80/day)")
    log(f"   RSS:      {len(RSS_FEEDS)} feeds, {RSS_INTERVAL}s cycle")
    log(f"   Social:   disabled (TruthSocial 403 / Nitter dead)")
    log(f"   NewsAPI:  top-headlines rotation, 15min cycle")
    log(f"   NewsData: latest rotation, 8min cycle")
    log(f"   Weather:  {len(CITY_COORDS)} cities, {WEATHER_INTERVAL//60}min cycle")
    log(f"   Price:    {PRICE_INTERVAL}s shock detector")
    log(f"   Kalshi:   {KALSHI_INTERVAL}s arb watcher")
    log(f"   Gemini:   min_relevance={MIN_RELEVANCE}, TTL={SIGNAL_TTL_H}h")
    log(f"   Accuracy: hourly Brier scoring on resolved markets")
    await asyncio.gather(*tasks)

async def _safe(name: str, coro_fn, *args):
    """Restart loop. Receives a factory function, not a coroutine instance.
    Each restart calls coro_fn(*args) to create a fresh coroutine."""
    while True:
        try:
            await coro_fn(*args)
        except Exception as e:
            log(f"[{name}] CRASHED: {e} — restarting in 15s")
            await asyncio.sleep(15)


# ═══════════════════════════════════════════════════════════════════════════════
#  MARKET-DERIVED QUERY ARCHITECTURE  (Changes 1-2 + helpers for 3-5)
# ═══════════════════════════════════════════════════════════════════════════════

_SERPER_REL_RE = re.compile(r'^(\d+)\s+(minute|hour|day|week)s?\s+ago$', re.IGNORECASE)

def _parse_serper_date(date_str: str) -> str:
    """Convert Serper relative timestamps to absolute ISO UTC.
    Checks for relative patterns first to avoid TEMPORAL WARNING log spam.
    Serper returns '1 hour ago', '15 minutes ago', etc.
    """
    if not date_str:
        return utcnow()
    # Check relative format first — avoids parse_to_utc warning spam
    m = _SERPER_REL_RE.match(date_str.strip())
    if m:
        n, unit = int(m.group(1)), m.group(2).lower()
        delta = {
            "minute": timedelta(minutes=n),
            "hour":   timedelta(hours=n),
            "day":    timedelta(days=n),
            "week":   timedelta(weeks=n),
        }.get(unit, timedelta(0))
        return (get_now_utc() - delta).isoformat()
    # Try standard ISO/RFC parse
    ts = parse_to_utc(date_str)
    if ts is not None:
        return ts.isoformat()
    return utcnow()


def _infer_serper_query_category(query: str) -> Optional[str]:
    """Map a fixed Serper query string to its Polymarket category tag."""
    q = query.lower()
    if any(w in q for w in ["nfl", "nba", "nhl", "mlb", "wnba", "ufc", "boxing",
                              "champions league", "premier league", "soccer", "football",
                              "golf", "tennis", "formula 1", "f1", "playoff",
                              "super bowl", "world series", "stanley cup", "grand slam",
                              "pga", "masters", "wimbledon", "scores", "results today"]):
        return "Sports"
    if any(w in q for w in ["bitcoin", "ethereum", "crypto", "solana", "nft",
                              "defi", "blockchain", "binance", "coinbase"]):
        return "Crypto"
    if any(w in q for w in ["hurricane", "tornado", "earthquake", "flood",
                              "wildfire", "weather forecast", "climate"]):
        return "Weather"
    if any(w in q for w in ["federal reserve", "inflation", "cpi", "gdp",
                              "s&p 500", "stock market", "oil price", "opec",
                              "unemployment", "interest rate decision"]):
        return "Finance"
    if any(w in q for w in ["openai", "gpt", "claude", "ai announcement",
                              "nvidia", "artificial intelligence", "earnings announcement"]):
        return "AI & Tech"
    if any(w in q for w in ["iran", "israel", "ukraine", "russia", "ceasefire",
                              "nuclear", "nato", "china", "taiwan", "war", "peace"]):
        return "Geopolitics"
    if any(w in q for w in ["trump", "election", "senate", "congress", "president",
                              "tariff", "trade deal"]):
        return "Politics"
    return None


def extract_market_entities(markets: list[dict]) -> dict[str, list[str]]:
    """
    Groups open markets by category and extracts searchable entity queries
    from their question text. Returns {category: [query_string, ...]}.
    All queries are ≥3 words and safe for public search APIs.
    """
    try:
        result: dict[str, list[str]] = {
            "Sports": [], "Crypto": [], "Weather": [],
            "Politics": [], "Geopolitics": [], "Finance": [],
            "AI & Tech": [],
        }

        by_cat: dict[str, list[dict]] = {}
        for m in markets:
            cat = m.get("category", "Other")
            by_cat.setdefault(cat, []).append(m)

        year_re = re.compile(r'\b(20\d\d)\b')

        # ── Sports ──────────────────────────────────────────────────────────
        _SPORTS_TEAMS = [
            "Atlanta Hawks", "Boston Celtics", "Brooklyn Nets", "Charlotte Hornets",
            "Chicago Bulls", "Cleveland Cavaliers", "Dallas Mavericks", "Denver Nuggets",
            "Detroit Pistons", "Golden State Warriors", "Houston Rockets", "Indiana Pacers",
            "Los Angeles Clippers", "Los Angeles Lakers", "Memphis Grizzlies", "Miami Heat",
            "Milwaukee Bucks", "Minnesota Timberwolves", "New Orleans Pelicans", "New York Knicks",
            "Oklahoma City Thunder", "Orlando Magic", "Philadelphia 76ers", "Phoenix Suns",
            "Portland Trail Blazers", "Sacramento Kings", "San Antonio Spurs", "Toronto Raptors",
            "Utah Jazz", "Washington Wizards",
            "Arizona Cardinals", "Atlanta Falcons", "Baltimore Ravens", "Buffalo Bills",
            "Carolina Panthers", "Chicago Bears", "Cincinnati Bengals", "Cleveland Browns",
            "Dallas Cowboys", "Denver Broncos", "Detroit Lions", "Green Bay Packers",
            "Houston Texans", "Indianapolis Colts", "Jacksonville Jaguars", "Kansas City Chiefs",
            "Las Vegas Raiders", "Los Angeles Chargers", "Los Angeles Rams", "Miami Dolphins",
            "Minnesota Vikings", "New England Patriots", "New Orleans Saints", "New York Giants",
            "New York Jets", "Philadelphia Eagles", "Pittsburgh Steelers", "San Francisco 49ers",
            "Seattle Seahawks", "Tampa Bay Buccaneers", "Tennessee Titans", "Washington Commanders",
            "Arizona Diamondbacks", "Atlanta Braves", "Baltimore Orioles", "Boston Red Sox",
            "Chicago Cubs", "Chicago White Sox", "Cleveland Guardians", "Colorado Rockies",
            "Houston Astros", "Kansas City Royals", "Los Angeles Dodgers", "Milwaukee Brewers",
            "Minnesota Twins", "New York Mets", "New York Yankees", "Philadelphia Phillies",
            "San Diego Padres", "San Francisco Giants", "Seattle Mariners", "Texas Rangers",
            "Toronto Blue Jays", "Washington Nationals",
            "Boston Bruins", "Carolina Hurricanes", "Colorado Avalanche", "Dallas Stars",
            "Edmonton Oilers", "Florida Panthers", "New York Rangers", "Pittsburgh Penguins",
            "Tampa Bay Lightning", "Toronto Maple Leafs", "Vegas Golden Knights",
            "Manchester City", "Manchester United", "Arsenal", "Liverpool", "Chelsea",
            "Real Madrid", "Barcelona", "Bayern Munich", "PSG", "Juventus",
            "Caitlin Clark", "LeBron James", "Stephen Curry", "Patrick Mahomes",
            "Shohei Ohtani", "Connor McDavid",
        ]
        _SPORTS_EVENTS = [
            "NBA Championship", "NBA Finals", "NBA playoff",
            "Super Bowl", "World Series", "Stanley Cup",
            "Masters", "US Open", "British Open", "PGA Championship",
            "Champions League", "World Cup", "UEFA",
            "Grand Prix", "Formula 1", "UFC", "boxing championship",
            "Wimbledon", "French Open", "Australian Open",
            "WNBA Championship", "NCAA Tournament",
        ]
        for m in by_cat.get("Sports", []):
            q = m.get("question") or ""
            if not q:
                continue
            q_lower = q.lower()
            year_m = year_re.search(q)
            year = year_m.group(1) if year_m else ""

            found_team = next((t for t in _SPORTS_TEAMS if t.lower() in q_lower), None)
            found_ev   = next((e for e in _SPORTS_EVENTS if e.lower() in q_lower), None)

            if found_team and found_ev:
                query = f"{found_team} {found_ev}" + (f" {year}" if year else "")
            elif found_team and year:
                query = f"{found_team} {year}"
            elif found_ev and year:
                query = f"{found_ev} {year}"
            elif found_team:
                query = f"{found_team} game result"
            else:
                continue
            result["Sports"].append(query)

        # ── Crypto ──────────────────────────────────────────────────────────
        _CRYPTO_MAP = {
            "bitcoin": "Bitcoin", "btc": "Bitcoin",
            "ethereum": "Ethereum", "eth": "Ethereum",
            "solana": "Solana", "sol": "Solana",
            "xrp": "XRP", "ripple": "XRP",
            "dogecoin": "Dogecoin", "doge": "Dogecoin",
            "cardano": "Cardano", "ada": "Cardano",
            "binance": "Binance BNB", "bnb": "Binance BNB",
            "avalanche": "Avalanche", "avax": "Avalanche",
            "polygon": "Polygon", "matic": "Polygon",
            "chainlink": "Chainlink", "link": "Chainlink",
            "shiba": "Shiba Inu", "shib": "Shiba Inu",
            "litecoin": "Litecoin", "ltc": "Litecoin",
            "polkadot": "Polkadot", "dot": "Polkadot",
            "near": "NEAR", "aptos": "Aptos", "apt": "Aptos",
            "arbitrum": "Arbitrum", "arb": "Arbitrum",
        }
        _price_re = re.compile(
            r'\$[\d,]+(?:\.?\d+)?(?:k|K|m|M|bn|B)?|[\d,]+(?:\.?\d+)?\s*(?:k|K|m|M)?\s*(?:million|billion|dollars?|usd)',
            re.IGNORECASE,
        )
        _CRYPTO_EVENTS = ["ETF", "halving", "SEC", "staking", "mainnet",
                          "approval", "fork", "listing", "launch"]
        for m in by_cat.get("Crypto", []):
            q = m.get("question") or ""
            if not q:
                continue
            q_lower = q.lower()

            found_coin = next(
                (_CRYPTO_MAP[k] for k in _CRYPTO_MAP if re.search(rf'\b{re.escape(k)}\b', q_lower)),
                None,
            )
            if not found_coin:
                continue

            price_m = _price_re.search(q)
            event_kw = next((e for e in _CRYPTO_EVENTS if e.lower() in q_lower), "")
            year_m   = year_re.search(q)
            year     = year_m.group(1) if year_m else "2025"

            if price_m:
                result["Crypto"].append(f"{found_coin} price {price_m.group(0)}")
            elif event_kw:
                result["Crypto"].append(f"{found_coin} {event_kw} {year}")
            else:
                result["Crypto"].append(f"{found_coin} price prediction {year}")

        # ── Weather ─────────────────────────────────────────────────────────
        _storm_re  = re.compile(
            r'(?:Hurricane|Typhoon|Tropical Storm|Storm)\s+([A-Z][a-z]+)', re.IGNORECASE)
        _temp_re   = re.compile(r'\d+\s*°[FC]|\d+\s*degrees', re.IGNORECASE)
        for m in by_cat.get("Weather", []):
            q = m.get("question") or ""
            if not q:
                continue
            q_lower = q.lower()
            year_m  = year_re.search(q)
            year    = year_m.group(1) if year_m else "2025"

            storm_m = _storm_re.search(q)
            if storm_m:
                result["Weather"].append(f"hurricane {storm_m.group(1)} {year}")
                continue

            found_city = next((c for c in CITY_COORDS if c in q_lower), None)
            if found_city:
                temp_m = _temp_re.search(q)
                if temp_m:
                    result["Weather"].append(
                        f"{found_city.title()} temperature {temp_m.group(0)}")
                elif any(w in q_lower for w in ["flood", "rain", "rainfall"]):
                    result["Weather"].append(f"{found_city.title()} flood rainfall forecast")
                elif any(w in q_lower for w in ["snow", "blizzard"]):
                    result["Weather"].append(f"{found_city.title()} snowstorm blizzard forecast")
                else:
                    result["Weather"].append(f"{found_city.title()} weather forecast extreme")
            elif "atlantic" in q_lower or "hurricane season" in q_lower:
                result["Weather"].append(f"Atlantic hurricane season {year} forecast named storm")
            elif "tornado" in q_lower:
                result["Weather"].append("tornado warning today severe weather")
            elif "wildfire" in q_lower or "fire" in q_lower:
                result["Weather"].append("wildfire today containment update")

        # ── Politics ────────────────────────────────────────────────────────
        _POL_FIGURES = [
            "Trump", "Biden", "Harris", "Obama", "Pelosi", "McConnell",
            "DeSantis", "Newsom", "Abbott", "Schumer", "Jeffries",
        ]
        _POL_ACTIONS = [
            "impeach", "election", "primary", "approval rating",
            "indictment", "conviction", "pardon", "executive order",
            "senate vote", "congress vote", "legislation", "poll",
        ]
        for m in by_cat.get("Politics", []):
            q = m.get("question") or ""
            if not q:
                continue
            q_lower = q.lower()
            year_m  = year_re.search(q)
            year    = year_m.group(1) if year_m else ""

            found_person = next((p for p in _POL_FIGURES if p.lower() in q_lower), None)
            found_action = next((a for a in _POL_ACTIONS if a in q_lower), None)

            if found_person and found_action:
                result["Politics"].append(
                    f"{found_person} {found_action}" + (f" {year}" if year else ""))
            elif found_person and year:
                result["Politics"].append(f"{found_person} news {year}")

        # ── Geopolitics ─────────────────────────────────────────────────────
        _GEO_TERMS = [
            "ceasefire", "sanctions", "invasion", "treaty", "deal",
            "negotiations", "war", "nuclear", "missile", "diplomacy", "embargo",
        ]
        for m in by_cat.get("Geopolitics", []):
            q = m.get("question") or ""
            if not q:
                continue
            q_lower = q.lower()
            year_m  = year_re.search(q)
            year    = year_m.group(1) if year_m else ""

            found_countries = [c for c in COUNTRIES if len(c) > 3 and c in q_lower]
            found_terms     = [t for t in _GEO_TERMS if t in q_lower]

            if len(found_countries) >= 2:
                term = found_terms[0] if found_terms else "news"
                result["Geopolitics"].append(
                    f"{found_countries[0]} {found_countries[1]} {term}"
                    + (f" {year}" if year else ""))
            elif found_countries and found_terms:
                result["Geopolitics"].append(
                    f"{found_countries[0]} {found_terms[0]}"
                    + (f" {year}" if year else ""))

        # ── Finance (also covers Macro category) ────────────────────────────
        _FIN_INDICATORS = [
            "Federal Reserve", "FOMC", "interest rate", "rate cut", "rate hike",
            "CPI", "GDP", "NFP", "PCE", "inflation", "unemployment", "recession",
            "earnings", "tariff", "trade deficit", "IPO", "S&P", "Nasdaq",
            "oil price", "gold price", "dollar", "treasury", "yield",
        ]
        for m in list(by_cat.get("Finance", [])) + list(by_cat.get("Macro", [])):
            q = m.get("question") or ""
            if not q:
                continue
            q_lower = q.lower()
            year_m  = year_re.search(q)
            year    = year_m.group(1) if year_m else "2025"

            found_ind = next((i for i in _FIN_INDICATORS if i.lower() in q_lower), None)
            if found_ind:
                result["Finance"].append(f"{found_ind} {year}")

        # ── AI & Tech ───────────────────────────────────────────────────────
        _TECH_COS = [
            "OpenAI", "Anthropic", "Google", "Microsoft", "Apple", "Nvidia",
            "Meta", "Tesla", "Amazon", "DeepMind", "xAI", "Mistral",
            "SpaceX", "Samsung", "Intel", "AMD", "Qualcomm",
        ]
        _TECH_EVENTS = [
            "launch", "release", "announce", "model", "earnings",
            "acquisition", "regulation", "partnership",
        ]
        for m in by_cat.get("AI & Tech", []):
            q = m.get("question") or ""
            if not q:
                continue
            q_lower = q.lower()
            year_m  = year_re.search(q)
            year    = year_m.group(1) if year_m else "2025"

            found_co = next((c for c in _TECH_COS if c.lower() in q_lower), None)
            found_ev = next((e for e in _TECH_EVENTS if e in q_lower), None)

            if found_co and found_ev:
                result["AI & Tech"].append(f"{found_co} {found_ev} {year}")
            elif found_co:
                result["AI & Tech"].append(f"{found_co} news {year}")

        # ── Final dedup: drop queries < 3 words or exact duplicates ─────────
        seen_queries: set[str] = set()
        deduped: dict[str, list[str]] = {}
        for cat, queries in result.items():
            clean = []
            for qr in queries:
                norm = qr.lower().strip()
                if norm in seen_queries:
                    continue
                if len(norm.split()) < 3:
                    continue
                seen_queries.add(norm)
                clean.append(qr)
            deduped[cat] = clean

        return deduped

    except Exception as exc:
        log(f"[QUERY_GEN] extract_market_entities error: {exc}")
        return {}


MARKET_QUERY_TOTAL_CAP = 30   # hard cap: 21 fixed + 30 market-derived = 51 total Serper calls/scan
                               # Serper free = 2,500/month → 4-5 scans/day safely

def build_market_queries(
    markets: list[dict],
    max_per_category: Optional[dict] = None,
) -> dict[str, list[str]]:
    """
    Orchestrates query generation. Returns {category: [query, ...]} capped
    per category AND by MARKET_QUERY_TOTAL_CAP across all categories.
    Priority order: Sports > Crypto > Geopolitics > Weather > Politics > AI & Tech > Finance.
    """
    try:
        caps = max_per_category or {
            "Crypto": 10, "AI & Tech": 8, "Politics": 6,
            "Sports": 6, "Entertainment": 4, "Finance": 4,
            "Geopolitics": 4, "Other": 4,
        }
        # Priority order for total-cap enforcement
        priority = ["Crypto", "AI & Tech", "Politics", "Sports", "Entertainment", "Finance", "Geopolitics", "Other"]

        raw = extract_market_entities(markets)
        capped: dict[str, list[str]] = {}
        total_used = 0

        for cat in priority:
            queries = raw.get(cat, [])
            per_cat_cap = caps.get(cat, 0)
            remaining = max(0, MARKET_QUERY_TOTAL_CAP - total_used)
            limit = min(per_cat_cap, remaining)
            capped[cat] = queries[:limit]
            total_used += len(capped[cat])
            n_markets = sum(1 for m in markets if m.get("category", "Other") == cat)
            log(f"[QUERY_GEN] {cat}: {len(capped[cat])} queries from {n_markets} markets")

        total = sum(len(v) for v in capped.values())
        n_cats = sum(1 for v in capped.values() if v)
        log(f"[QUERY_GEN] total: {total} queries across {n_cats} categories "
            f"(cap={MARKET_QUERY_TOTAL_CAP}, ~{21 + total} Serper calls this scan)")
        return capped
    except Exception as exc:
        log(f"[QUERY_GEN] build_market_queries error: {exc}")
        return {}


def _select_top_k_by_category(
    fresh: list[tuple],
    stale: list[tuple],
) -> list[tuple]:
    """
    Per-category budget applied to fresh first, then stale fills remaining slots
    also per-category so Sports/Crypto/Weather stale aren't crowded out by
    high-scoring Geopolitics stale candidates.
    Returns at most TOTAL_LLM_BUDGET pairs.
    """
    try:
        def _pick_by_budget(pairs: list[tuple], budget_fraction: float = 1.0) -> list[tuple]:
            by_cat: dict[str, list[tuple]] = {}
            for pair in pairs:
                cat = pair[1]["market"].get("category", "Other")
                by_cat.setdefault(cat, []).append(pair)
            picked: list[tuple] = []
            for cat, cat_pairs in by_cat.items():
                budget = max(1, int(PER_CATEGORY_BUDGET.get(cat, 2) * budget_fraction))
                cat_pairs.sort(key=lambda x: -x[1]["relevance_score"])
                picked.extend(cat_pairs[:budget])
            picked.sort(key=lambda x: -x[1]["relevance_score"])
            return picked

        # Tier 1: per-category budget on fresh
        selected = _pick_by_budget(fresh, budget_fraction=1.0)

        # Tier 2: fill remaining slots from stale, also category-budgeted
        remaining = TOTAL_LLM_BUDGET - len(selected)
        if remaining > 0 and stale:
            stale_picked = _pick_by_budget(stale, budget_fraction=0.5)
            selected = selected + stale_picked

        top = selected[:TOTAL_LLM_BUDGET]

        breakdown: dict[str, int] = {}
        for _, match in top:
            cat = match["market"].get("category", "Other")
            breakdown[cat] = breakdown.get(cat, 0) + 1
        log(f"[SCORING] category breakdown: {breakdown}")
        log(f"[SCORING] total candidates: {len(top)} (budget={TOTAL_LLM_BUDGET})")
        return top

    except Exception as exc:
        log(f"[SCORING] FALLBACK to global scoring: {exc}")
        combined = sorted(fresh + stale, key=lambda x: -x[1]["relevance_score"])
        return combined[:TOTAL_LLM_BUDGET]


async def scan_mode():
    """
    One-shot scan: fetch ALL live news now (bypass dedup), run full pipeline
    scoring (BM25 + embeddings + validate_signal + Gemini), output top signals.
    Usage: python3 pipeline.py --scan
    """
    global _gemini_lock, _groq_rate_lock, _health_monitor, _fallback_store, _embed_model, _market_vectors_lock
    _gemini_lock         = asyncio.Lock()
    _groq_rate_lock      = asyncio.Lock()
    _market_vectors_lock = asyncio.Lock()

    log("=" * 70)
    log("PIPELINE SCAN MODE — full BM25 + embeddings + Gemini (no dedup)")
    log("=" * 70)

    if not GEMINI_API_KEY:
        log("ERROR: GEMINI_API_KEY not set — cannot score signals"); return

    conn = open_pipeline_db()
    _health_monitor = PipelineHealthMonitor(conn)
    _fallback_store = FallbackDataStore(conn)
    log(f"✓  DB: {DB_PATH}")

    # 1. Load embedding model
    if EMBEDDINGS_AVAILABLE:
        loop = asyncio.get_event_loop()
        _embed_model = await loop.run_in_executor(
            None, lambda: SentenceTransformer("all-MiniLM-L6-v2"))
        log("✓  Embeddings loaded")

    # 2. Build embeddings first, then BM25 + aligned matrix
    await rebuild_market_vectors(conn)
    mkt_rows = conn.execute(
        "SELECT id, question FROM markets WHERE active=1 AND is_dominating=1 AND hours_to_close > 0.25"
    ).fetchall()
    rebuild_bm25_index([dict(r) for r in mkt_rows])   # also builds _market_vectors_matrix
    log(f"✓  Vectorized matrix: {_market_vectors_matrix.shape if _market_vectors_matrix is not None else 'none'}")

    # 3. Fetch ALL articles fresh — no dedup
    log("\n── Fetching live news (all sources, no dedup) ──")
    articles = []

    # RSS feeds
    async with httpx.AsyncClient(timeout=12, follow_redirects=True) as client:
        for feed_cfg in RSS_FEEDS:
            try:
                r = await client.get(feed_cfg["url"],
                                     headers={"User-Agent": "PolySignal/3.0"})
                r.raise_for_status()
                parsed = feedparser.parse(r.text)
                count = 0
                for entry in parsed.entries[:20]:
                    url      = entry.get("link") or ""
                    headline = entry.get("title", "").strip()
                    body     = re.sub(r"<[^>]+>", " ",
                                      entry.get("summary", "") or "").strip()[:500]
                    if not headline:
                        continue
                    pub_parsed = entry.get("published_parsed")
                    pub_iso    = (datetime(*pub_parsed[:6], tzinfo=timezone.utc).isoformat()
                                  if pub_parsed else utcnow())
                    articles.append({
                        "source": feed_cfg["source"],
                        "headline": headline, "body": body,
                        "url": url, "url_hash": url_hash(url),
                        "content_hash": _content_hash(headline),
                        "published_at": pub_iso,
                        "source_credibility": feed_cfg["credibility"],
                        "event_type": "rss", "metadata": {},
                        "ingested_at": utcnow(),
                    })
                    count += 1
                log(f"  RSS {feed_cfg['source']:14} → {count} articles")
            except Exception as ex:
                log(f"  RSS {feed_cfg['source']} error: {ex}")

    # Extra RSS feeds (in addition to the main RSS_FEEDS set)
    extra_feeds = [
        {"url": "https://www.aljazeera.com/xml/rss/all.xml",          "source": "Al Jazeera",  "credibility": 80},
        {"url": "https://rss.politico.com/politics-news.xml",          "source": "Politico",    "credibility": 82},
        {"url": "https://thehill.com/feed/",                           "source": "The Hill",    "credibility": 76},
        {"url": "https://abcnews.go.com/abcnews/topstories",           "source": "ABC News",    "credibility": 84},
        {"url": "https://feeds.skynews.com/feeds/rss/world.xml",       "source": "Sky News",    "credibility": 78},
        {"url": "https://feeds.skynews.com/feeds/rss/us.xml",          "source": "Sky News US", "credibility": 78},
        {"url": "https://www.ft.com/rss/home",                         "source": "FT",          "credibility": 90},
        {"url": "https://feeds.a.dj.com/rss/WSJcomUSBusiness.xml",    "source": "WSJ Biz",     "credibility": 88},
    ]
    async with httpx.AsyncClient(timeout=12, follow_redirects=True) as client:
        for feed_cfg in extra_feeds:
            try:
                r = await client.get(feed_cfg["url"],
                                     headers={"User-Agent": "PolySignal/3.0"})
                r.raise_for_status()
                parsed = feedparser.parse(r.text)
                count = 0
                for entry in parsed.entries[:20]:
                    url      = entry.get("link") or ""
                    headline = entry.get("title", "").strip()
                    body     = re.sub(r"<[^>]+>", " ",
                                      entry.get("summary", "") or "").strip()[:500]
                    if not headline:
                        continue
                    pub_parsed = entry.get("published_parsed")
                    pub_iso    = (datetime(*pub_parsed[:6], tzinfo=timezone.utc).isoformat()
                                  if pub_parsed else utcnow())
                    articles.append({
                        "source": feed_cfg["source"],
                        "headline": headline, "body": body,
                        "url": url, "url_hash": url_hash(url),
                        "content_hash": _content_hash(headline),
                        "published_at": pub_iso,
                        "source_credibility": feed_cfg["credibility"],
                        "event_type": "rss", "metadata": {},
                        "ingested_at": utcnow(),
                    })
                    count += 1
                log(f"  RSS {feed_cfg['source']:14} → {count} articles")
            except Exception as ex:
                log(f"  RSS {feed_cfg['source']} error: {ex}")

    # NewsAPI — breaking news across 5 categories
    if NEWSAPI_KEY:
        na_endpoints = [
            {"label": "US Breaking",  "url": "https://newsapi.org/v2/top-headlines",
             "params": {"country": "us", "pageSize": 50}},
            {"label": "Geopolitics",  "url": "https://newsapi.org/v2/everything",
             "params": {"q": "ukraine OR russia OR iran OR china OR taiwan OR israel OR nato OR war OR ceasefire",
                        "language": "en", "sortBy": "publishedAt", "pageSize": 50}},
            {"label": "Politics",     "url": "https://newsapi.org/v2/everything",
             "params": {"q": "trump OR election OR congress OR senate OR president OR tariff OR fed OR inflation",
                        "language": "en", "sortBy": "publishedAt", "pageSize": 50}},
            {"label": "Crypto",       "url": "https://newsapi.org/v2/everything",
             "params": {"q": "bitcoin OR ethereum OR crypto OR solana OR defi OR binance",
                        "language": "en", "sortBy": "publishedAt", "pageSize": 50}},
            {"label": "AI & Tech",    "url": "https://newsapi.org/v2/everything",
             "params": {"q": "openai OR nvidia OR anthropic OR \"artificial intelligence\" OR chatgpt",
                        "language": "en", "sortBy": "publishedAt", "pageSize": 50}},
        ]
        async with httpx.AsyncClient(timeout=15) as client:
            for ep in na_endpoints:
                try:
                    r = await client.get(ep["url"],
                                         params={**ep["params"], "apiKey": NEWSAPI_KEY})
                    r.raise_for_status()
                    count = 0
                    for art in r.json().get("articles", []):
                        hl  = (art.get("title") or "").strip()
                        if not hl or hl == "[Removed]":
                            continue
                        body = re.sub(r"<[^>]+>", " ",
                                      art.get("description") or art.get("content") or "")[:500]
                        url  = art.get("url") or ""
                        src  = (art.get("source") or {}).get("name") or "NewsAPI"
                        pub  = art.get("publishedAt") or utcnow()
                        articles.append({
                            "source": src, "headline": hl, "body": body,
                            "url": url, "url_hash": url_hash(url),
                            "content_hash": _content_hash(hl),
                            "published_at": pub,
                            "source_credibility": 80,
                            "event_type": "newsapi", "metadata": {},
                            "ingested_at": utcnow(),
                        })
                        count += 1
                    log(f"  NewsAPI {ep['label']:14} → {count} articles")
                except Exception as ex:
                    log(f"  NewsAPI {ep['label']} error: {ex}")
    else:
        log("  NewsAPI: no key")

    # NewsData — latest news with topic queries
    if NEWSDATA_KEY:
        nd_queries = [
            {"language": "en", "category": "politics,world,business"},
            {"language": "en", "category": "science,technology,sports"},
            {"language": "en", "q": "bitcoin crypto ethereum solana"},
            {"language": "en", "q": "trump iran nuclear deal diplomatic"},
            {"language": "en", "q": "ukraine russia ceasefire war"},
            {"language": "en", "q": "federal reserve interest rate inflation tariff"},
            {"language": "en", "q": "china taiwan military election"},
        ]
        async with httpx.AsyncClient(timeout=15) as client:
            for q in nd_queries:
                try:
                    r = await client.get("https://newsdata.io/api/1/latest",
                                         params={"apikey": NEWSDATA_KEY, **q})
                    r.raise_for_status()
                    results = r.json().get("results", [])[:15]
                    count = 0
                    for art in results:
                        hl   = (art.get("title") or "").strip()
                        body = re.sub(r"<[^>]+>", " ",
                                      art.get("description") or art.get("content") or "")[:500]
                        if not hl: continue
                        u = art.get("link") or ""
                        articles.append({
                            "source": art.get("source_name") or "NewsData",
                            "headline": hl, "body": body,
                            "url": u, "url_hash": url_hash(u),
                            "content_hash": _content_hash(hl),
                            "published_at": art.get("pubDate") or utcnow(),
                            "source_credibility": 72,
                            "event_type": "newsdata", "metadata": {},
                            "ingested_at": utcnow(),
                        })
                        count += 1
                    log(f"  NewsData {str(q.get('category', q.get('q','?')))[:28]:28} → {count} articles")
                except Exception as ex:
                    log(f"  NewsData error: {ex}")
    else:
        log("  NewsData: no key")

    # Currents API — real-time global news, filtered to last 4 hours
    CURRENTS_KEY = os.getenv("CURRENTS_API_KEY", "")
    if CURRENTS_KEY:
        from datetime import timezone as _tz
        _4h_ago = (datetime.now(_tz.utc) - timedelta(hours=4)).strftime("%Y-%m-%dT%H:%M:%S+00:00")
        currents_keyword_queries = [
            "iran israel nuclear war ceasefire",
            "trump tariff fed powell economy inflation",
            "ukraine russia ceasefire peace war",
            "bitcoin crypto ethereum solana price",
            "china taiwan military diplomacy",
            "election president senate congress vote",
            "supreme court ruling law decision",
        ]
        currents_category_queries = ["world", "politics", "finance", "technology"]
        async with httpx.AsyncClient(timeout=15) as client:
            # Latest news by category (always fresh)
            for cat in currents_category_queries:
                try:
                    r = await client.get(
                        "https://api.currentsapi.services/v1/latest-news",
                        params={"apiKey": CURRENTS_KEY, "language": "en", "category": cat}
                    )
                    r.raise_for_status()
                    results = r.json().get("news", [])[:20]
                    count = 0
                    for art in results:
                        hl = (art.get("title") or "").strip()
                        body = (art.get("description") or "")[:500]
                        if not hl: continue
                        u = art.get("url") or ""
                        articles.append({
                            "source": f"Currents/{cat}",
                            "headline": hl, "body": body,
                            "url": u, "url_hash": url_hash(u),
                            "content_hash": _content_hash(hl),
                            "published_at": art.get("published") or utcnow(),
                            "source_credibility": 72,
                            "event_type": "currents", "metadata": {},
                            "ingested_at": utcnow(),
                        })
                        count += 1
                    log(f"  Currents/latest {cat:12} → {count} articles")
                except Exception as ex:
                    log(f"  Currents/latest {cat} error: {ex}")
            # Keyword search limited to last 4h
            for kw in currents_keyword_queries:
                try:
                    r = await client.get(
                        "https://api.currentsapi.services/v1/search",
                        params={"apiKey": CURRENTS_KEY, "language": "en",
                                "keywords": kw, "start_date": _4h_ago}
                    )
                    r.raise_for_status()
                    results = r.json().get("news", [])[:15]
                    count = 0
                    for art in results:
                        hl = (art.get("title") or "").strip()
                        body = (art.get("description") or "")[:500]
                        if not hl: continue
                        u = art.get("url") or ""
                        articles.append({
                            "source": "Currents",
                            "headline": hl, "body": body,
                            "url": u, "url_hash": url_hash(u),
                            "content_hash": _content_hash(hl),
                            "published_at": art.get("published") or utcnow(),
                            "source_credibility": 72,
                            "event_type": "currents", "metadata": {},
                            "ingested_at": utcnow(),
                        })
                        count += 1
                    log(f"  Currents/4h {kw[:32]:32} → {count} articles")
                except Exception as ex:
                    log(f"  Currents/4h error: {ex}")
    else:
        log("  Currents: no key")

    # Serper — real-time Google News search (breaking news, not indexed yet in RSS)
    if SERPER_API_KEY:
        serper_queries = [
            # Geopolitics
            "Iran Israel ceasefire nuclear deal diplomacy",
            "Ukraine Russia ceasefire peace Trump",
            "Trump tariffs trade deal economy",
            # Crypto & Finance
            "Bitcoin price prediction 2025",
            "Ethereum Solana crypto price today",
            "Federal Reserve interest rate decision",
            "stock market S&P 500 today",
            # Sports
            "NFL NBA MLB scores results today",
            "Champions League Premier League soccer results",
            "UFC fight results winner",
            "NBA playoffs results winner",
            "Grand Slam tennis tournament winner",
            "golf PGA Masters winner",
            # Weather & Natural Events
            "hurricane tornado weather forecast record",
            "earthquake flood wildfire natural disaster",
            # Tech & AI
            "OpenAI GPT Claude AI announcement",
            "Apple Google Microsoft earnings announcement",
            # Entertainment & Awards
            "Oscar Grammy Emmy award winner",
            "box office movie record",
            # Economics
            "inflation CPI unemployment GDP report",
            "oil price OPEC energy",
        ]
        async with httpx.AsyncClient(timeout=15) as client:
            for q in serper_queries:
                try:
                    r = await client.post(
                        "https://google.serper.dev/news",
                        headers={"X-API-KEY": SERPER_API_KEY, "Content-Type": "application/json"},
                        json={"q": q, "num": 10, "tbs": "qdr:h6"}  # last 6 hours
                    )
                    r.raise_for_status()
                    results = r.json().get("news", [])
                    count = 0
                    for art in results:
                        hl   = (art.get("title") or "").strip()
                        body = (art.get("snippet") or "")[:500]
                        if not hl: continue
                        u = art.get("link") or ""
                        pub = _parse_serper_date(art.get("date", ""))
                        articles.append({
                            "source": art.get("source") or "Serper",
                            "headline": hl, "body": body,
                            "url": u, "url_hash": url_hash(u),
                            "content_hash": _content_hash(hl),
                            "published_at": pub,
                            "source_credibility": 78,
                            "event_type": "serper", "metadata": {},
                            "ingested_at": utcnow(),
                            "_source_category": _infer_serper_query_category(q),
                        })
                        count += 1
                    log(f"  Serper {q[:38]:38} → {count} articles")
                except Exception as ex:
                    log(f"  Serper error ({q[:30]}): {ex}")
    else:
        log("  Serper: no key")

    # ── Market-derived Serper queries (Change 3) ─────────────────────────────
    if SERPER_API_KEY:
        try:
            # Primary: top-300 by total volume (long-term dominance)
            _mq_rows = conn.execute(
                "SELECT id, question, category FROM markets "
                "WHERE active=1 AND is_dominating=1 AND hours_to_close > 0.25 "
                "ORDER BY volume DESC NULLS LAST LIMIT 300"
            ).fetchall()
            # Secondary: closing <6h regardless of volume (highest urgency)
            _closing_rows = conn.execute(
                "SELECT id, question, category FROM markets "
                "WHERE active=1 AND is_dominating=1 AND hours_to_close > 0.25 AND hours_to_close < 6 "
                "ORDER BY hours_to_close ASC LIMIT 100"
            ).fetchall()
            # Merge, deduplicate by id
            _seen_ids: set = {r["id"] for r in _mq_rows}
            _all_rows = list(_mq_rows) + [r for r in _closing_rows if r["id"] not in _seen_ids]
            _open_mkts = [dict(r) for r in _all_rows]
            for m in _open_mkts:
                if not m.get("category") or m["category"] in ("Unknown", "Other", ""):
                    m["category"] = infer_event_category(m.get("question", ""))
            log(f"[QUERY_GEN] market pool: {len(_open_mkts)} markets "
                f"({len(_mq_rows)} by volume + {len(_all_rows)-len(_mq_rows)} closing <6h)")
            _mq_dict   = build_market_queries(_open_mkts)

            _serper_sem = asyncio.Semaphore(2)

            async def _fetch_one_mq(q_text: str, cat_tag: str) -> list[dict]:
                async with _serper_sem:
                    await asyncio.sleep(0.5)
                    try:
                        async with httpx.AsyncClient(timeout=8) as _c:
                            _r = await _c.post(
                                "https://google.serper.dev/news",
                                headers={"X-API-KEY": SERPER_API_KEY,
                                         "Content-Type": "application/json"},
                                json={"q": q_text, "num": 5, "tbs": "qdr:h6"},
                            )
                            _r.raise_for_status()
                            _out = []
                            for _a in _r.json().get("news", []):
                                _hl = (_a.get("title") or "").strip()
                                if not _hl:
                                    continue
                                _u = _a.get("link") or ""
                                _out.append({
                                    "source": _a.get("source") or "Serper",
                                    "headline": _hl,
                                    "body": (_a.get("snippet") or "")[:500],
                                    "url": _u, "url_hash": url_hash(_u),
                                    "content_hash": _content_hash(_hl),
                                    "published_at": _parse_serper_date(_a.get("date", "")),
                                    "source_credibility": 78,
                                    "event_type": "serper", "metadata": {},
                                    "ingested_at": utcnow(),
                                    "_source_category": cat_tag,
                                    "_query": q_text,
                                })
                            return _out
                    except Exception as _ex:
                        log(f"[SERPER] market-query error '{q_text[:40]}': {_ex}")
                        return []

            _mq_tasks = [
                _fetch_one_mq(_q, _cat)
                for _cat, _qs in _mq_dict.items()
                for _q in _qs
            ]
            if _mq_tasks:
                _mq_results = await asyncio.gather(*_mq_tasks, return_exceptions=True)
                _mq_articles: list[dict] = []
                for _br in _mq_results:
                    if isinstance(_br, list):
                        _mq_articles.extend(_br)
                log(f"[SERPER] market-derived: {len(_mq_articles)} articles "
                    f"from {len(_mq_tasks)} queries")
                articles.extend(_mq_articles)
        except Exception as _mq_exc:
            log(f"[SERPER] market-derived fetch failed: {_mq_exc}")

    # Deduplicate within this batch only — preserve _source_category tag
    _seen_idx: dict[str, int] = {}   # key → index in unique
    unique: list[dict] = []
    for a in articles:
        k = a["headline"][:70].lower()
        if k not in _seen_idx:
            _seen_idx[k] = len(unique)
            unique.append(a)
        else:
            # Prefer article with a specific category tag over untagged duplicate
            _ei = _seen_idx[k]
            if a.get("_source_category") and not unique[_ei].get("_source_category"):
                unique[_ei] = a

    log(f"\nTotal articles: {len(articles)}  |  Unique: {len(unique)}")

    # 4. Load active markets
    markets = [dict(r) for r in conn.execute(
        "SELECT id, question, category, yes_price, no_price, opening_yes_price, "
        "spread, liquidity, hours_to_close, volatile_score, volume, volume_24hr, "
        "slug, event_title FROM markets WHERE active=1 AND is_dominating=1 AND hours_to_close > 0.25 AND is_dominating=1"
    ).fetchall()]
    for m in markets:
        if not m.get("category") or m["category"] in ("Unknown", "Other", ""):
            m["category"] = infer_event_category(m.get("question", ""))
    log(f"Markets loaded: {len(markets)}")

    # Group markets by category for category-scoped scoring (Change 5)
    markets_by_cat: dict[str, list[dict]] = {}
    for _mkt in markets:
        _mcat = _mkt.get("category", "Other")
        markets_by_cat.setdefault(_mcat, []).append(_mkt)

    # 5. ENGINE 2: AI Market Capsule Placement via Groq
    log("\n── Running Groq AI Capsule Mapping ──")
    
    candidates = []
    groq_sem = asyncio.Semaphore(5) # limit concurrency for Groq

    async def _classify_task(art, target_mkts):
        async with groq_sem:
            matches = await groq_relevance_classification(art, target_mkts)
            for m in matches[:3]:
                candidates.append((art, m))

    tasks = []
    for art in unique:
        _tag = art.get("_source_category")
        _target_mkts = markets_by_cat.get(_tag) if _tag else None
        if not _target_mkts:
            _target_mkts = markets
        tasks.append(_classify_task(art, _target_mkts))

    if tasks:
        await asyncio.gather(*tasks)

    log(f"Groq classification complete. Found {len(candidates)} candidates.")

    # Pre-filter: drop candidates whose article will definitely fail temporal validation
    # (age > ABSOLUTE_MAX_AGE_HOURS or > category max) so stale articles don't crowd
    # out fresh signals in the top-K gate
    now_utc_pre = get_now_utc()
    def _article_age_ok(art: dict, mkt: dict) -> bool:
        raw = art.get("published_at") or art.get("pubDate") or art.get("publishedAt")
        if not raw:
            return True  # let it through; temporal check will handle it
        ts = parse_to_utc(raw)
        if ts is None:
            return True
        age_m = (now_utc_pre - ts).total_seconds() / 60
        if age_m > ABSOLUTE_MAX_AGE_HOURS * 60:
            return False
        cat = mkt.get("category", "Other")
        max_age = MAX_NEWS_AGE_MINUTES.get(cat, 180)
        return age_m <= max_age

    fresh = [(a, m) for a, m in candidates if _article_age_ok(a, m)]
    stale = [(a, m) for a, m in candidates if not _article_age_ok(a, m)]

    # Sort fresh by relevance; pad with best stale if we have fewer than 40 fresh
    fresh.sort(key=lambda x: -x[1]["relevance_score"])
    stale.sort(key=lambda x: -x[1]["relevance_score"])
    top = _select_top_k_by_category(fresh, stale)
    log(f"High-relevance matches: {len(candidates)}  (fresh={len(fresh)} stale={len(stale)})  →  top-K gate → {len(top)} to LLM")

    # 6. Insert articles + news_signals into DB, then run full Gemini scorer
    log("\n── Gemini scoring (full pipeline: research block + validate_signal) ──")
    gemini_count = 0

    for art, match in top:
        if gemini_count >= TOTAL_LLM_BUDGET:
            break

        # Insert raw_event if not exists
        re_row = conn.execute(
            "SELECT id FROM raw_events WHERE url_hash=? LIMIT 1",
            (art["url_hash"],)
        ).fetchone()
        if re_row:
            re_id = re_row[0]
        else:
            conn.execute(
                """INSERT OR IGNORE INTO raw_events
                   (source,headline,body,url,url_hash,content_hash,published_at,
                    source_credibility,event_type,metadata,ingested_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                (art["source"], art["headline"], art["body"], art["url"],
                 art["url_hash"], art.get("content_hash"), art["published_at"],
                 art["source_credibility"], art["event_type"],
                 json.dumps(art["metadata"]), art["ingested_at"])
            )
            conn.commit()
            re_id = conn.execute(
                "SELECT id FROM raw_events WHERE url_hash=? LIMIT 1",
                (art["url_hash"],)
            ).fetchone()[0]

        # Insert news_signal
        mkt    = match["market"]
        conn.execute(
            """INSERT INTO news_signals
               (raw_event_id, market_id, relevance_score, direction,
                category_match, entity_matches, virality_score, created_at)
               VALUES (?,?,?,?,?,?,?,?)""",
            (re_id, mkt["id"], match["relevance_score"], match["direction"],
             1, json.dumps(match.get("entities", {})),
             match.get("virality", 0), utcnow())
        )
        conn.commit()
        ns_id = conn.execute("SELECT last_insert_rowid()").fetchone()[0]

        log(f"  [{gemini_count+1}/{len(top)}] rel={match['relevance_score']:.0f} | "
            f"{art['source']:14} | {art['headline'][:55]}")

        t0 = _time.time()
        await _guarded_scorer(
            run_gemini_scorer(art, match, ns_id, conn, model_override=GEMINI_FLASH),
            "gemini")
        gemini_count += 1
        # Enforce minimum 7s between scorers (≤8 calls/min → well under 10 RPM for Flash)
        elapsed = _time.time() - t0
        if elapsed < 7:
            await asyncio.sleep(7 - elapsed)

    # 7. Read results and display
    cutoff = (datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat()
    rows = conn.execute(
        """SELECT a.trade, a.confidence, a.edge_estimate_cents, a.signal_quality,
                  a.time_sensitivity, a.model_used, a.reasoning, a.counterargument,
                  a.master_impact_score, a.impact_tier, a.skip_reason,
                  m.question, m.yes_price, m.no_price, m.hours_to_close,
                  m.liquidity, m.category, m.slug,
                  e.source, e.headline
           FROM ai_signals a
           JOIN markets m ON m.id = a.market_id
           JOIN raw_events e ON e.id = (
               SELECT ns.raw_event_id FROM news_signals ns WHERE ns.id = a.news_signal_id LIMIT 1)
           WHERE a.created_at > ? AND a.trade IN ('YES','NO') AND a.skip_reason IS NULL
           ORDER BY a.confidence DESC, a.edge_estimate_cents DESC
           LIMIT 10""",
        (cutoff,)
    ).fetchall()

    print()
    print("=" * 100)
    print(f"  LIVE SIGNALS — {utcnow()[:19]} UTC")
    print(f"  Articles: {len(unique)}  |  Candidates: {len(candidates)}  |  Gemini calls: {gemini_count}  |  Signals: {len(rows)}")
    print("=" * 100)

    if not rows:
        print("  No signals cleared confidence + edge bars in this scan cycle.")
        return

    for i, r in enumerate(rows, 1):
        yes_p = (r[12] or 0.5) * 100
        no_p  = (r[13] or 0.5) * 100
        print(f"""
#{i}  BET {r[0]} — {r[11]}
    Source    : {r[18]} → "{r[19][:85]}"
    Price     : YES={yes_p:.0f}c  NO={no_p:.0f}c  |  Closes {r[14]:.1f}h  |  Liq=${r[15]:,.0f}  |  {r[16]}
    Signal    : conf={r[1]}%  edge={r[2]:+.1f}c  quality={r[3]}  urgency={r[4]}
    Impact    : score={r[8]}  tier={r[9]}  model={r[5]}
    Why       : {(r[6] or '')[:350]}
    Bear case : {(r[7] or '')[:180]}""")
        if r[17]:
            print(f"    Link      : https://polymarket.com/event/{r[17]}")

    print()
    print("=" * 100)


if __name__ == "__main__":
    import sys
    if "--scan" in sys.argv:
        print(f"\n  Polymarket Signal Pipeline  →  SCAN MODE\n"
              f"  BM25 + Embeddings + Gemini  |  No dedup  |  One-shot\n"
              f"  DB: {DB_PATH}\n")
        asyncio.run(scan_mode())
    else:
        print(f"\n  Polymarket Signal Pipeline  →  running\n"
              f"  Engines: RSS | Weather | PriceShock | Kalshi | Relevance | Gemini\n"
              f"  DB: {DB_PATH}\n")
        asyncio.run(main())
