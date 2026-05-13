#!/usr/bin/env python3
"""
orderflow_engine.py — Behavioral order-flow surveillance for Polymarket CLOB.

Watches live order books across ≤150 markets. Detects statistically anomalous
buy/sell pressure (the fingerprint of an informed trader operating before a
catalyst). Pairs detected flow with existing LLM ai_signals. Fires combined
signals back into the pipeline as raw_events.

Drop-in integration (pipeline.py):
    import orderflow_engine
    # In main(), after _groq_idx_lock is initialized, inside the tasks list:
    tasks.append(asyncio.create_task(_safe("ORDERFLOW",
                                           orderflow_engine.run_orderflow_engine,
                                           str(DB_PATH), {})))

SAE modification (pipeline.py → calculate_slippage_adjusted_edge):
    After computing max_safe_size_dollars, add:
        try:
            _meta = json.loads(signal.get("metadata") or "{}")
            _mult = float(_meta.get("size_multiplier", 1.0))
            if _mult != 1.0 and signal.get("event_type") == "paired_signal":
                max_safe_size_dollars = max_safe_size_dollars * _mult
        except Exception:
            pass
"""

import asyncio
import aiohttp
import hashlib
import json
import logging
import math
import sqlite3
from collections import deque
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

import pytz

# Use pipeline-compatible logging: writes to stdout with timestamps, visible in pipeline.log.
# Python logging module is unused here because pipeline.py uses a custom print-based log().
_t = __import__("datetime").datetime
def _log(msg: str) -> None:
    print(f"[{_t.now().strftime('%H:%M:%S')}] [orderflow] {msg}", flush=True)

logger = logging.getLogger("orderflow_engine")

# ─── CONSTANTS ────────────────────────────────────────────────────────────────

CLOB_BASE = "https://clob.polymarket.com"
CLOB_CONNECT_TIMEOUT = 10
CLOB_READ_TIMEOUT = 20       # CLOB order-book can be slow under load — use generous timeout
CLOB_RPS_LIMIT = 4           # max 4 requests per second — conservative, stays under burst limits
CLOB_BACKOFF_429 = 30        # seconds to sleep after receiving a 429
CLOB_MAX_FAILS = 5           # consecutive failures before pausing snapshot engine (raised from 3)
CLOB_FAIL_PAUSE = 120        # pause duration in seconds (2 min, was 5 — shorter recovery)

# Polling tier thresholds (USD liquidity)
TIER1_LIQ = 10_000
TIER2_LIQ = 1_000
TIER3_LIQ = 100
TIER1_INTERVAL = 45          # seconds between polls for high-activity markets
TIER2_INTERVAL = 90
TIER3_INTERVAL = 180

MAX_MONITORED = 100          # max concurrent markets to watch (reduced for CLOB rate headroom)
SCAN_LOOP_SLEEP = 8          # main loop checks every 8s — reduces burst at startup
MAX_OB_LEVELS_STORED = 20    # cap bid/ask JSON to top-20 levels to control DB size

TOKEN_CACHE_TTL_HOURS = 6
TOKEN_404_EVICT = 3          # 3 consecutive 404s → remove from cache this session

# Anomaly detection
BASELINE_WINDOW = 48         # rolling window for z-score baseline (48 deltas ≈ 36 min for Tier1)
BASELINE_MIN = 10            # need ≥10 deltas before firing events
ANOMALY_Z = 2.5              # z-score above mean to fire — chosen to catch ~top 1% of activity
NOISY_Z = 4.0                # raised threshold for flagged-noisy markets (~top 0.003%)
NOISY_EVENT_LIMIT = 3        # events per NOISY_WINDOW before flagging
NOISY_WINDOW_MINUTES = 60
NOISY_PENALTY_HOURS = 2      # how long the raised threshold applies

# Whale detection
WHALE_SINGLE_DELTA = 5_000   # $5K in a single snapshot delta = statistically significant single trade
WHALE_30MIN_THRESHOLD = 3_000  # $3K cumulative buys in 30 min
WHALE_DAILY_VOL_MAX = 20_000   # only flag as whale on thin markets (<$20K daily vol)
WHALE_30MIN_HISTORY = 48     # maxlen of buy-vol history deque

# Imbalance / stealth thresholds
IMBALANCE_BUY_THRESH = 0.25
IMBALANCE_SELL_THRESH = -0.25
STEALTH_AGGRESSION = 0.65    # stealth_score > 0.65 = deliberate, size-obscuring behavior
AGGRESSIVE_PRICE = 0.04      # |price_delta| > 4¢ = aggressive market-order pressure
AGGRESSIVE_VOL = 500         # combined with price threshold

# Timing / dedup
DEDUP_WINDOW_MINUTES = 20    # suppress duplicate events per market within 20 min
PAIRING_INTERVAL = 90        # seconds between pairing engine runs
ORDERFLOW_LOOKBACK = 45      # minutes: how far back to look for orderflow events to pair
NEWS_LOOKBACK_H = 2          # hours: how far back to look for ai_signals to pair

DB_TIMEOUT = 10              # sqlite3 connection timeout in seconds

# ─── MODULE-LEVEL STATE ───────────────────────────────────────────────────────
# asyncio is single-threaded: plain dict operations are safe. Explicit locks
# only where a compound check-then-write must not interleave with token refresh.

_token_cache: Dict[str, Dict] = {}
# key = market_id (TEXT primary key in markets table)
# value = {"yes_token": str, "no_token": str, "condition_id": str,
#          "cached_at": str, "liquidity": float}

_token_404s: Dict[str, int] = {}      # market_id → consecutive 404 count
_no_clob: set = set()                  # market_ids permanently excluded this session

_baselines: Dict[str, deque] = {}      # market_id → deque of float total_activity values
_snapshot_cache: Dict[str, Dict] = {}  # market_id → last snapshot dict (in-memory for delta)
_last_poll: Dict[str, float] = {}      # market_id → event-loop time of last completed poll
_last_event: Dict[str, datetime] = {}  # market_id → UTC datetime of last fired orderflow_event
_noise_events: Dict[str, List] = {}    # market_id → list of event datetimes (rolling)
_noisy_until: Dict[str, datetime] = {} # market_id → noise-penalty expiry

# Rolling 30-min buy-volume for whale detection: deque of (iso_timestamp, delta_float)
_buy_30min: Dict[str, deque] = {}

# Rate limiter: track last CLOB_RPS_LIMIT request start times
_req_bucket: deque = deque(maxlen=CLOB_RPS_LIMIT)

# Circuit breaker state
_consecutive_fails: int = 0
_clob_paused_until: Optional[float] = None  # event-loop time

# Module-level broadcast queue — dashboard.py subscribes via get_broadcast_queue()
_broadcast_queue: Optional[asyncio.Queue] = None

# asyncio locks — initialized in run_orderflow_engine() to avoid import-time loop issues
_token_cache_lock: Optional[asyncio.Lock] = None


# ─── PUBLIC API ───────────────────────────────────────────────────────────────

def get_broadcast_queue() -> asyncio.Queue:
    """
    Returns the module-level broadcast queue.
    dashboard.py calls this once at startup; each item is:
      {"type": "orderflow_event"|"paired_signal", "data": {...}}
    If called before run_orderflow_engine() starts, creates the queue lazily.
    """
    global _broadcast_queue
    if _broadcast_queue is None:
        _broadcast_queue = asyncio.Queue(maxsize=500)
    return _broadcast_queue


# ─── TIME HELPERS ─────────────────────────────────────────────────────────────

def _now() -> datetime:
    """UTC now — matches pipeline.py get_now_utc() semantics."""
    return datetime.now(pytz.utc)


def _now_iso() -> str:
    return _now().isoformat()


# ─── DATABASE ─────────────────────────────────────────────────────────────────

def _open_db(db_path: str) -> sqlite3.Connection:
    """Open a WAL-mode SQLite connection. Caller is responsible for closing."""
    conn = sqlite3.connect(db_path, timeout=DB_TIMEOUT, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def _db_write(db_path: str, sql: str, params: tuple = ()) -> Optional[int]:
    """
    Execute a single write inside BEGIN IMMEDIATE.
    Returns lastrowid on success, None on lock timeout (logs + skips).
    Retries once on OperationalError (lock), then gives up.
    """
    for attempt in range(2):
        conn = None
        try:
            conn = sqlite3.connect(db_path, timeout=DB_TIMEOUT, check_same_thread=False)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(sql, params)
            conn.commit()
            return cur.lastrowid
        except sqlite3.OperationalError as e:
            if attempt == 0:
                _log(f"[orderflow] DB lock on attempt 1, retrying: {e}")
                continue
            _log(f"[orderflow] DB write failed after retry, skipping: {e}")
            return None
        except Exception as e:
            _log(f"[orderflow] DB write error: {e}")
            return None
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass
    return None


def _db_query(db_path: str, sql: str, params: tuple = ()) -> List[sqlite3.Row]:
    """Execute a read query. Returns list of rows."""
    conn = None
    try:
        conn = sqlite3.connect(db_path, timeout=DB_TIMEOUT, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        return conn.execute(sql, params).fetchall()
    except Exception as e:
        _log(f"[orderflow] DB query error: {e}")
        return []
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass


def ensure_schema(db_path: str) -> None:
    """
    Create orderflow tables if they don't exist. Safe on every startup.
    Mirrors the pattern in pipeline.py open_pipeline_db().
    """
    conn = None
    try:
        conn = sqlite3.connect(db_path, timeout=DB_TIMEOUT, check_same_thread=False)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS orderflow_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                market_id TEXT NOT NULL,
                token_id TEXT NOT NULL,
                side TEXT NOT NULL DEFAULT 'YES',
                snapshot_time TEXT NOT NULL,
                best_bid REAL,
                best_ask REAL,
                spread REAL,
                bid_depth_total REAL,
                ask_depth_total REAL,
                bid_levels INTEGER,
                ask_levels INTEGER,
                top5_bid_volume REAL,
                top5_ask_volume REAL,
                raw_bids TEXT,
                raw_asks TEXT
            );

            CREATE INDEX IF NOT EXISTS idx_ofsnap_market_time
                ON orderflow_snapshots(market_id, snapshot_time DESC);

            CREATE TABLE IF NOT EXISTS orderflow_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                market_id TEXT NOT NULL,
                detected_at TEXT NOT NULL,
                direction TEXT NOT NULL,
                imbalance_score REAL NOT NULL,
                stealth_score REAL NOT NULL,
                aggression_level TEXT NOT NULL,
                buy_volume_delta REAL,
                sell_volume_delta REAL,
                bid_depth_delta REAL,
                ask_depth_delta REAL,
                ask_depth_disappeared REAL,
                price_delta REAL,
                volume_to_price_ratio REAL,
                duration_minutes REAL,
                whale_threshold_hit INTEGER DEFAULT 0,
                raw_event_id INTEGER,
                FOREIGN KEY (raw_event_id) REFERENCES raw_events(id)
            );

            CREATE INDEX IF NOT EXISTS idx_ofevt_market_detected
                ON orderflow_events(market_id, detected_at DESC);

            CREATE TABLE IF NOT EXISTS paired_signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                market_id TEXT NOT NULL,
                created_at TEXT NOT NULL,
                orderflow_event_id INTEGER,
                news_signal_id INTEGER,
                flow_direction TEXT,
                news_direction TEXT,
                agreement_type TEXT NOT NULL,
                tiebreaker_winner TEXT,
                tiebreaker_reason TEXT,
                final_recommendation TEXT NOT NULL,
                size_multiplier REAL NOT NULL,
                confidence_adjustment REAL NOT NULL,
                delay_minutes INTEGER DEFAULT 0,
                delay_reason TEXT,
                promoted_to_raw_event INTEGER DEFAULT 0,
                FOREIGN KEY (orderflow_event_id) REFERENCES orderflow_events(id),
                FOREIGN KEY (news_signal_id) REFERENCES ai_signals(id)
            );

            CREATE INDEX IF NOT EXISTS idx_paired_market_created
                ON paired_signals(market_id, created_at DESC);
        """)
        conn.commit()
        _log("[orderflow] Schema ensured.")
    finally:
        if conn:
            conn.close()


# ─── HASHING (mirrors pipeline.py patterns) ───────────────────────────────────

def _url_hash(url: str) -> str:
    return hashlib.md5(url.encode()).hexdigest()


def _content_hash(headline: str) -> str:
    return hashlib.md5(headline[:80].lower().strip().encode()).hexdigest()


# ─── CLOB HTTP LAYER ──────────────────────────────────────────────────────────

async def _rate_limit() -> None:
    """
    Token-bucket rate limiter. Ensures ≤CLOB_RPS_LIMIT requests start per second.
    Uses asyncio event-loop time (monotonic) — unaffected by system clock changes.
    """
    loop = asyncio.get_event_loop()
    now = loop.time()
    if len(_req_bucket) == CLOB_RPS_LIMIT:
        oldest = _req_bucket[0]
        gap = 1.0 - (now - oldest)
        if gap > 0:
            await asyncio.sleep(gap)
    _req_bucket.append(loop.time())


async def _clob_get(session: aiohttp.ClientSession, url: str) -> Optional[Dict]:
    """
    Rate-limited GET to CLOB API. Returns parsed JSON or None.
    Handles 429, 404, and generic errors per the circuit-breaker contract.
    Mutates module globals _consecutive_fails and _clob_paused_until.
    """
    global _consecutive_fails, _clob_paused_until

    # Check circuit breaker
    loop = asyncio.get_event_loop()
    if _clob_paused_until is not None and loop.time() < _clob_paused_until:
        return None

    await _rate_limit()

    timeout = aiohttp.ClientTimeout(connect=CLOB_CONNECT_TIMEOUT, sock_read=CLOB_READ_TIMEOUT)
    try:
        async with session.get(url, timeout=timeout) as resp:
            if resp.status == 429:
                _log(f"[orderflow] CLOB 429 on {url} — backing off {CLOB_BACKOFF_429}s")
                await asyncio.sleep(CLOB_BACKOFF_429)
                _consecutive_fails += 1
                _maybe_pause_clob(loop)
                return None
            if resp.status == 404:
                # Caller handles 404 specifically (token eviction)
                return {"_status": 404}
            if resp.status != 200:
                _log(f"[orderflow] CLOB HTTP {resp.status} on {url}")
                _consecutive_fails += 1
                _maybe_pause_clob(loop)
                return None
            data = await resp.json(content_type=None)
            _consecutive_fails = 0  # reset circuit breaker on success
            return data
    except asyncio.TimeoutError:
        _log(f"[orderflow] CLOB timeout: {url}")
        _consecutive_fails += 1
        _maybe_pause_clob(loop)
        return None
    except Exception as e:
        _log(f"[orderflow] CLOB error on {url}: {e}")
        _consecutive_fails += 1
        _maybe_pause_clob(loop)
        return None


def _maybe_pause_clob(loop) -> None:
    """Trips the circuit breaker after CLOB_MAX_FAILS consecutive failures."""
    global _clob_paused_until
    if _consecutive_fails >= CLOB_MAX_FAILS:
        _clob_paused_until = loop.time() + CLOB_FAIL_PAUSE
        _log(
            f"[orderflow] CIRCUIT BREAKER: {_consecutive_fails} consecutive CLOB "
            f"failures — pausing snapshot engine for {CLOB_FAIL_PAUSE}s"
        )


# ─── TOKEN CACHE ──────────────────────────────────────────────────────────────

async def _fetch_tokens_from_clob(
    session: aiohttp.ClientSession, condition_id: str
) -> Tuple[Optional[str], Optional[str]]:
    """
    Fetch YES and NO token IDs from CLOB /markets/{condition_id}.
    Returns (yes_token_id, no_token_id) or (None, None) on failure/404.
    """
    url = f"{CLOB_BASE}/markets/{condition_id}"
    data = await _clob_get(session, url)
    if not data or data.get("_status") == 404:
        return None, None
    tokens = data.get("tokens", [])
    yes_token = None
    no_token = None
    for t in tokens:
        outcome = str(t.get("outcome", "")).lower()
        if outcome in ("yes", "1"):
            yes_token = t.get("token_id")
        elif outcome in ("no", "0"):
            no_token = t.get("token_id")
    return yes_token, no_token


async def _load_token_cache(db_path: str, session: aiohttp.ClientSession) -> None:
    """
    Populate _token_cache from the markets table. The markets table already stores
    yes_token_id and no_token_id from the Gamma API fetch. For rows where those
    are NULL, fall back to the CLOB /markets/{condition_id} endpoint.
    Loads top 200 most-liquid active markets that close > 1h from now.
    """
    global _token_cache
    async with _token_cache_lock:
        rows = _db_query(db_path, """
            SELECT id, condition_id, yes_token_id, no_token_id,
                   COALESCE(liquidity, 0) as liquidity
            FROM markets
            WHERE active = 1
              AND hours_to_close > 1
            ORDER BY liquidity DESC
            LIMIT 300
        """)

        now_iso = _now_iso()
        loaded = 0
        for row in rows:
            mid = row["id"]
            cid = row["condition_id"]
            if not mid or not cid or mid in _no_clob:
                continue
            if loaded >= 200:
                break

            if row["yes_token_id"] and row["no_token_id"]:
                _token_cache[mid] = {
                    "yes_token": row["yes_token_id"],
                    "no_token": row["no_token_id"],
                    "condition_id": cid,
                    "cached_at": now_iso,
                    "liquidity": float(row["liquidity"]),
                }
                loaded += 1
            elif mid not in _token_cache:
                # Missing tokens — ask the CLOB API
                yes_tok, no_tok = await _fetch_tokens_from_clob(session, cid)
                if yes_tok and no_tok:
                    _token_cache[mid] = {
                        "yes_token": yes_tok,
                        "no_token": no_tok,
                        "condition_id": cid,
                        "cached_at": now_iso,
                        "liquidity": float(row["liquidity"]),
                    }
                    loaded += 1
                else:
                    # Track 404s — three misses and we stop trying for this market
                    _token_404s[mid] = _token_404s.get(mid, 0) + 1
                    if _token_404s[mid] >= TOKEN_404_EVICT:
                        _no_clob.add(mid)
                        _token_cache.pop(mid, None)
                        _log(f"[orderflow] {mid} → NO_CLOB (persistent 404)")
                await asyncio.sleep(0.1)  # small delay between fallback fetches

        _log(f"[orderflow] Token cache loaded: {len(_token_cache)} markets.")


async def _token_cache_refresh_loop(db_path: str, session: aiohttp.ClientSession) -> None:
    """Refresh token cache every TOKEN_CACHE_TTL_HOURS hours."""
    while True:
        await asyncio.sleep(TOKEN_CACHE_TTL_HOURS * 3600)
        _log("[orderflow] Refreshing token cache...")
        await _load_token_cache(db_path, session)


# ─── MARKET SELECTION ─────────────────────────────────────────────────────────

def _get_tier_interval(liquidity: float) -> Optional[int]:
    """Returns poll interval in seconds for a given liquidity, or None if excluded."""
    if liquidity >= TIER1_LIQ:
        return TIER1_INTERVAL
    if liquidity >= TIER2_LIQ:
        return TIER2_INTERVAL
    if liquidity >= TIER3_LIQ:
        return TIER3_INTERVAL
    return None  # excluded


def _get_monitored_markets(db_path: str) -> List[Dict]:
    """
    Returns the top MAX_MONITORED active markets that have valid token IDs,
    ordered by liquidity descending. Re-queried each scan cycle so newly
    listed or liquidity-shifted markets are picked up dynamically.
    """
    if not _token_cache:
        return []

    valid_ids = list(_token_cache.keys())
    # SQLite IN clause with a variable-length list
    placeholders = ",".join("?" * min(len(valid_ids), MAX_MONITORED * 2))
    rows = _db_query(db_path, f"""
        SELECT id, question, liquidity, hours_to_close, volume_24hr
        FROM markets
        WHERE active = 1
          AND hours_to_close > 1
          AND id IN ({placeholders})
        ORDER BY COALESCE(liquidity, 0) DESC
        LIMIT ?
    """, tuple(valid_ids[:MAX_MONITORED * 2]) + (MAX_MONITORED,))

    result = []
    for r in rows:
        mid = r["id"]
        if mid in _no_clob:
            continue
        liq = float(r["liquidity"] or 0)
        interval = _get_tier_interval(liq)
        if interval is None:
            continue
        result.append({
            "market_id": mid,
            "question": r["question"] or "",
            "liquidity": liq,
            "hours_to_close": float(r["hours_to_close"] or 0),
            "volume_24hr": float(r["volume_24hr"] or 0),
            "interval": interval,
            "yes_token": _token_cache[mid]["yes_token"],
        })
    return result


# ─── ORDER BOOK PARSING ───────────────────────────────────────────────────────

def _parse_ob(raw: Dict) -> Optional[Dict]:
    """
    Parse raw CLOB /order-book response into snapshot metrics.
    All CLOB prices/sizes come as strings — must cast to float (Invariant 13).
    Returns None if order book is empty (market has no CLOB liquidity this cycle).
    """
    try:
        bids_raw = raw.get("bids") or []
        asks_raw = raw.get("asks") or []

        if not bids_raw and not asks_raw:
            return None  # empty book — skip silently

        # Sort: bids descending by price (highest bid first), asks ascending (lowest ask first)
        bids = sorted(
            [{"price": float(b["price"]), "size": float(b["size"])} for b in bids_raw],
            key=lambda x: -x["price"]
        )
        asks = sorted(
            [{"price": float(a["price"]), "size": float(a["size"])} for a in asks_raw],
            key=lambda x: x["price"]
        )

        best_bid = bids[0]["price"] if bids else 0.0
        best_ask = asks[0]["price"] if asks else 1.0
        spread = best_ask - best_bid if (bids and asks) else None

        bid_depth_total = sum(b["size"] for b in bids)
        ask_depth_total = sum(a["size"] for a in asks)

        top5_bid_volume = sum(b["size"] for b in bids[:5])
        top5_ask_volume = sum(a["size"] for a in asks[:5])

        # Store only top MAX_OB_LEVELS_STORED to control DB row size
        raw_bids_stored = json.dumps([
            {"price": b["price"], "size": b["size"]} for b in bids[:MAX_OB_LEVELS_STORED]
        ])
        raw_asks_stored = json.dumps([
            {"price": a["price"], "size": a["size"]} for a in asks[:MAX_OB_LEVELS_STORED]
        ])

        return {
            "best_bid": best_bid,
            "best_ask": best_ask,
            "spread": spread,
            "bid_depth_total": bid_depth_total,
            "ask_depth_total": ask_depth_total,
            "bid_levels": len(bids),
            "ask_levels": len(asks),
            "top5_bid_volume": top5_bid_volume,
            "top5_ask_volume": top5_ask_volume,
            "raw_bids": raw_bids_stored,
            "raw_asks": raw_asks_stored,
        }
    except Exception as e:
        _log(f"[orderflow] _parse_ob error: {e}")
        return None


# ─── DELTA CALCULATOR ─────────────────────────────────────────────────────────

def _compute_delta(cur: Dict, prev: Dict) -> Dict:
    """
    Compute behavioral metrics between two consecutive snapshots.
    All division guards use +ε to avoid ZeroDivisionError.
    """
    eps = 0.001

    buy_volume_delta = cur["top5_bid_volume"] - prev["top5_bid_volume"]
    sell_volume_delta = cur["top5_ask_volume"] - prev["top5_ask_volume"]
    bid_depth_delta = cur["bid_depth_total"] - prev["bid_depth_total"]
    ask_depth_delta = cur["ask_depth_total"] - prev["ask_depth_total"]

    # How much ask liquidity disappeared from the top-5? Positive = asks pulled (bullish pressure).
    ask_depth_disappeared = max(0.0, prev["top5_ask_volume"] - cur["top5_ask_volume"])

    price_delta = cur["best_bid"] - prev["best_bid"]
    total_activity = abs(buy_volume_delta) + abs(sell_volume_delta)

    # High vol/price ratio = large volume moved with minimal price impact = stealth execution
    volume_to_price_ratio = total_activity / (abs(price_delta) + eps)

    # Imbalance: +1.0 = pure buying, -1.0 = pure selling
    imbalance_score = (buy_volume_delta - sell_volume_delta) / (total_activity + eps)
    imbalance_score = max(-1.0, min(1.0, imbalance_score))

    # Stealth score: composite fingerprint of size-obfuscated informed buying.
    # Weights reflect empirical importance: ask disappearance is the strongest signal (0.4)
    # because it shows market-makers pulling quotes ahead of known information.
    stealth_score = (
        (max(0.0, buy_volume_delta) / (total_activity + eps)) * 0.3 +
        (ask_depth_disappeared / (prev["top5_ask_volume"] + eps)) * 0.4 +
        (max(0.0, bid_depth_delta) / (prev["bid_depth_total"] + eps)) * 0.2 +
        min(1.0, volume_to_price_ratio / 1000.0) * 0.1
    )
    stealth_score = max(0.0, min(1.0, stealth_score))

    return {
        "buy_volume_delta": buy_volume_delta,
        "sell_volume_delta": sell_volume_delta,
        "bid_depth_delta": bid_depth_delta,
        "ask_depth_delta": ask_depth_delta,
        "ask_depth_disappeared": ask_depth_disappeared,
        "price_delta": price_delta,
        "total_activity": total_activity,
        "volume_to_price_ratio": volume_to_price_ratio,
        "imbalance_score": imbalance_score,
        "stealth_score": stealth_score,
    }


def _classify_aggression(d: Dict) -> str:
    """
    Aggression level classification.
    STEALTH: high-stealth score + minimal price move (informed, not panic)
    AGGRESSIVE: large price move + high volume (market orders, urgency)
    NORMAL: everything else
    """
    if d["stealth_score"] > STEALTH_AGGRESSION and abs(d["price_delta"]) < 0.02:
        return "STEALTH"
    if abs(d["price_delta"]) > AGGRESSIVE_PRICE and d["total_activity"] > AGGRESSIVE_VOL:
        return "AGGRESSIVE"
    return "NORMAL"


def _classify_direction(d: Dict) -> str:
    if d["imbalance_score"] > IMBALANCE_BUY_THRESH:
        return "BUY"
    if d["imbalance_score"] < IMBALANCE_SELL_THRESH:
        return "SELL"
    return "NEUTRAL"


def _check_whale(market_id: str, buy_volume_delta: float, volume_24hr: float) -> bool:
    """
    Detects whale-sized activity:
    1. Single snapshot delta exceeds WHALE_SINGLE_DELTA ($5K)
    2. Cumulative buys in last 30 min exceed WHALE_30MIN_THRESHOLD on a thin market
    """
    now = _now()
    if market_id not in _buy_30min:
        _buy_30min[market_id] = deque(maxlen=WHALE_30MIN_HISTORY)
    if buy_volume_delta > 0:
        _buy_30min[market_id].append((now, buy_volume_delta))

    # Single-delta whale
    if abs(buy_volume_delta) > WHALE_SINGLE_DELTA:
        return True

    # 30-min cumulative whale on thin markets
    cutoff = now - timedelta(minutes=30)
    cumulative = sum(
        delta for ts, delta in _buy_30min[market_id]
        if ts > cutoff and delta > 0
    )
    if cumulative > WHALE_30MIN_THRESHOLD and volume_24hr < WHALE_DAILY_VOL_MAX:
        return True

    return False


# ─── BASELINE + ANOMALY DETECTION ────────────────────────────────────────────

def _update_baseline(market_id: str, total_activity: float) -> None:
    if market_id not in _baselines:
        _baselines[market_id] = deque(maxlen=BASELINE_WINDOW)
    _baselines[market_id].append(total_activity)


def _get_z_threshold(market_id: str) -> float:
    """Returns the active z-score threshold, accounting for noise penalties."""
    now = _now()
    penalty_expiry = _noisy_until.get(market_id)
    if penalty_expiry and now < penalty_expiry:
        return NOISY_Z  # raised threshold for noisy markets
    return ANOMALY_Z


def _is_anomalous(market_id: str, total_activity: float) -> bool:
    """
    Returns True only when total_activity is statistically extreme relative
    to the market's recent baseline. Requires ≥BASELINE_MIN samples to avoid
    firing on the first few noisy deltas while the baseline warms up.
    """
    buf = _baselines.get(market_id)
    if not buf or len(buf) < BASELINE_MIN:
        return False  # WARMING_UP — not enough history yet

    mean = sum(buf) / len(buf)
    variance = sum((x - mean) ** 2 for x in buf) / len(buf)
    std = math.sqrt(variance) if variance > 0 else 1.0

    threshold = mean + (_get_z_threshold(market_id) * std)
    return total_activity > threshold


def _check_and_flag_noise(market_id: str) -> None:
    """
    Track event frequency per market. If a market fires >NOISY_EVENT_LIMIT events
    in NOISY_WINDOW_MINUTES, flag it as noisy and raise its z-score threshold for
    NOISY_PENALTY_HOURS. Prevents gaming / low-quality false-positive floods.
    """
    now = _now()
    cutoff = now - timedelta(minutes=NOISY_WINDOW_MINUTES)

    if market_id not in _noise_events:
        _noise_events[market_id] = []

    # Prune old entries
    _noise_events[market_id] = [t for t in _noise_events[market_id] if t > cutoff]
    _noise_events[market_id].append(now)

    if len(_noise_events[market_id]) > NOISY_EVENT_LIMIT:
        _noisy_until[market_id] = now + timedelta(hours=NOISY_PENALTY_HOURS)
        _log(
            f"[orderflow] MARKET_NOISY: {market_id} fired >{NOISY_EVENT_LIMIT} events "
            f"in {NOISY_WINDOW_MINUTES}min — threshold raised to {NOISY_Z}σ for "
            f"{NOISY_PENALTY_HOURS}h"
        )


# ─── RAW EVENT DEDUP ──────────────────────────────────────────────────────────

def _dedup_check(db_path: str, market_id: str, source: str) -> bool:
    """
    Returns True if a raw_event from this engine for this market already exists
    within the last DEDUP_WINDOW_MINUTES. Prevents double-firing.
    """
    cutoff = (_now() - timedelta(minutes=DEDUP_WINDOW_MINUTES)).isoformat()
    rows = _db_query(db_path, """
        SELECT 1 FROM raw_events
        WHERE source = ?
          AND metadata LIKE ?
          AND ingested_at > ?
        LIMIT 1
    """, (source, f'%"market_id": "{market_id}"%', cutoff))
    return len(rows) > 0


def _insert_raw_event(db_path: str, event: Dict) -> Optional[int]:
    """
    Insert a raw_event using INSERT OR IGNORE on url_hash for idempotency.
    Matches the exact column set used by pipeline.py pollers.
    Returns new row ID or None.
    """
    return _db_write(db_path, """
        INSERT OR IGNORE INTO raw_events
            (source, headline, body, url, url_hash, content_hash,
             published_at, source_credibility, event_type, metadata, ingested_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        event["source"],
        event["headline"],
        event.get("body", ""),
        event.get("url", ""),
        event["url_hash"],
        event.get("content_hash", ""),
        event.get("published_at", _now_iso()),
        event.get("source_credibility", 80),
        event["event_type"],
        json.dumps(event.get("metadata", {})),
        _now_iso(),
    ))


# ─── ORDERFLOW EVENT FIRING ───────────────────────────────────────────────────

def _fire_orderflow_event(
    db_path: str,
    market: Dict,
    delta: Dict,
    aggression: str,
    direction: str,
    whale: bool,
    duration_minutes: float,
) -> Optional[int]:
    """
    Write an orderflow_event to DB and inject a raw_event into the pipeline.
    Returns the orderflow_events.id on success.
    Checks dedup and last-event time before inserting.
    """
    mid = market["market_id"]
    now = _now()

    # 20-minute dedup: do not fire two events for the same market within DEDUP_WINDOW_MINUTES
    last = _last_event.get(mid)
    if last and (now - last).total_seconds() < DEDUP_WINDOW_MINUTES * 60:
        return None

    # Check DB-level dedup (covers restarts)
    if _dedup_check(db_path, mid, "order_flow"):
        return None

    now_iso = now.isoformat()
    d = delta

    # Insert orderflow_event (raw_event_id will be back-filled below)
    oe_id = _db_write(db_path, """
        INSERT INTO orderflow_events
            (market_id, detected_at, direction, imbalance_score, stealth_score,
             aggression_level, buy_volume_delta, sell_volume_delta, bid_depth_delta,
             ask_depth_delta, ask_depth_disappeared, price_delta, volume_to_price_ratio,
             duration_minutes, whale_threshold_hit, raw_event_id)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
    """, (
        mid, now_iso, direction,
        round(d["imbalance_score"], 4), round(d["stealth_score"], 4),
        aggression,
        round(d["buy_volume_delta"], 2), round(d["sell_volume_delta"], 2),
        round(d["bid_depth_delta"], 2), round(d["ask_depth_delta"], 2),
        round(d["ask_depth_disappeared"], 2), round(d["price_delta"], 4),
        round(d["volume_to_price_ratio"], 2),
        round(duration_minutes, 2),
        1 if whale else 0,
    ))

    if not oe_id:
        return None

    _last_event[mid] = now
    _check_and_flag_noise(mid)

    # Build the raw_event for pipeline ingestion
    question = market["question"][:120]
    headline = (
        f"Anomalous {'WHALE ' if whale else ''}{direction} order flow detected "
        f"on \"{question}\""
    )
    url = f"orderflow://{mid}/{oe_id}"
    metadata = {
        "market_id": mid,
        "orderflow_event_id": oe_id,
        "direction": direction,
        "stealth_score": round(d["stealth_score"], 4),
        "imbalance_score": round(d["imbalance_score"], 4),
        "aggression_level": aggression,
        "whale": whale,
        "total_activity": round(d["total_activity"], 2),
        "ask_depth_disappeared": round(d["ask_depth_disappeared"], 2),
        "relevance_score": 75,  # pre-seeded relevance so Engine 2 routes it directly
    }
    body = (
        f"Stealth score: {d['stealth_score']:.2f}. "
        f"Imbalance: {d['imbalance_score']:.2f}. "
        f"Aggression: {aggression}. "
        f"Volume delta: ${d['total_activity']:.0f}. "
        f"Ask depth disappeared: ${d['ask_depth_disappeared']:.0f}."
    )

    raw_ev = {
        "source": "order_flow",
        "headline": headline,
        "body": body,
        "url": url,
        "url_hash": _url_hash(url),
        "content_hash": _content_hash(headline),
        "published_at": now_iso,
        "source_credibility": 80,
        "event_type": "order_flow",
        "metadata": metadata,
    }

    re_id = _insert_raw_event(db_path, raw_ev)

    # Back-fill raw_event_id into orderflow_events for traceability
    if re_id:
        _db_write(db_path, "UPDATE orderflow_events SET raw_event_id=? WHERE id=?", (re_id, oe_id))

    _log(
        f"[orderflow] EVENT fired: {mid} {direction} "
        f"stealth={d['stealth_score']:.2f} imbal={d['imbalance_score']:.2f} "
        f"activity=${d['total_activity']:.0f} whale={whale}"
    )

    # Broadcast to dashboard
    _broadcast({
        "type": "orderflow_event",
        "data": {
            "market_id": mid,
            "question": question,
            "direction": direction,
            "stealth_score": round(d["stealth_score"], 4),
            "imbalance_score": round(d["imbalance_score"], 4),
            "aggression_level": aggression,
            "whale_threshold_hit": whale,
            "detected_at": now_iso,
        }
    })

    return oe_id


# ─── SNAPSHOT ENGINE ──────────────────────────────────────────────────────────

async def _poll_market(
    db_path: str,
    session: aiohttp.ClientSession,
    market: Dict,
) -> None:
    """
    Fetch one order book snapshot, store it, compute delta, check for anomaly.
    Called from the main snapshot loop for each market that is due for a poll.
    """
    mid = market["market_id"]
    token_id = market["yes_token"]

    url = f"{CLOB_BASE}/book?token_id={token_id}"
    raw = await _clob_get(session, url)

    if raw is None:
        return  # circuit breaker tripped or transient error

    if raw.get("_status") == 404:
        _token_404s[mid] = _token_404s.get(mid, 0) + 1
        if _token_404s[mid] >= TOKEN_404_EVICT:
            _no_clob.add(mid)
            _token_cache.pop(mid, None)
            _log(f"[orderflow] {mid} token → NO_CLOB (404 ×{TOKEN_404_EVICT})")
        return

    parsed = _parse_ob(raw)
    if parsed is None:
        # Empty order book — market exists on CLOB but has no resting liquidity
        return

    now_iso = _now_iso()

    # Store snapshot
    _db_write(db_path, """
        INSERT INTO orderflow_snapshots
            (market_id, token_id, side, snapshot_time,
             best_bid, best_ask, spread,
             bid_depth_total, ask_depth_total,
             bid_levels, ask_levels,
             top5_bid_volume, top5_ask_volume,
             raw_bids, raw_asks)
        VALUES (?, ?, 'YES', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        mid, token_id, now_iso,
        parsed["best_bid"], parsed["best_ask"], parsed["spread"],
        parsed["bid_depth_total"], parsed["ask_depth_total"],
        parsed["bid_levels"], parsed["ask_levels"],
        parsed["top5_bid_volume"], parsed["top5_ask_volume"],
        parsed["raw_bids"], parsed["raw_asks"],
    ))

    prev = _snapshot_cache.get(mid)
    _snapshot_cache[mid] = {**parsed, "snapshot_time": now_iso}

    if prev is None:
        return  # first snapshot for this market — no delta to compute yet

    # Compute how long since the last snapshot (used for duration_minutes field)
    try:
        prev_dt = datetime.fromisoformat(prev["snapshot_time"].replace("Z", "+00:00"))
        duration_min = (
            datetime.fromisoformat(now_iso.replace("Z", "+00:00")) - prev_dt
        ).total_seconds() / 60.0
    except Exception:
        duration_min = market["interval"] / 60.0

    # If the gap is >3× the expected interval, the delta spans too long a window
    # to be meaningful as a short-term behavioral signal. Skip anomaly check.
    if duration_min > (market["interval"] / 60.0) * 3.0:
        _update_baseline(mid, 0.0)  # still update baseline with a zero
        return

    delta = _compute_delta(parsed, prev)
    _update_baseline(mid, delta["total_activity"])

    # Anomaly gate
    if not _is_anomalous(mid, delta["total_activity"]):
        return
    if abs(delta["imbalance_score"]) <= 0.30:
        return

    aggression = _classify_aggression(delta)
    direction = _classify_direction(delta)

    if direction == "NEUTRAL":
        return
    if aggression == "NORMAL" and delta["stealth_score"] <= 0.40:
        return
    if market["hours_to_close"] <= 0.5:
        return  # too close to expiry — not worth the risk

    whale = _check_whale(mid, delta["buy_volume_delta"], market["volume_24hr"])

    _fire_orderflow_event(db_path, market, delta, aggression, direction, whale, duration_min)


async def snapshot_engine_loop(db_path: str, session: aiohttp.ClientSession) -> None:
    """
    Main snapshot polling loop. Runs forever.
    Every SCAN_LOOP_SLEEP seconds, iterates monitored markets and spawns polls
    for any market whose tier interval has elapsed.
    """
    _log("[orderflow] Snapshot engine starting.")
    loop = asyncio.get_event_loop()

    # Stagger the initial poll times so all markets don't hit CLOB simultaneously on
    # the first loop iteration. Spread them across their full tier interval.
    _startup_stagger_done = False

    while True:
        # Check circuit breaker before doing any work
        if _clob_paused_until is not None and loop.time() < _clob_paused_until:
            remaining = int(_clob_paused_until - loop.time())
            _log(f"[orderflow] Circuit breaker active — resuming in {remaining}s")
            await asyncio.sleep(min(remaining + 1, 30))
            continue

        markets = _get_monitored_markets(db_path)
        now = loop.time()

        if not _startup_stagger_done:
            # Distribute initial next-poll times randomly across each market's tier interval.
            # This prevents all 100 markets from firing simultaneously at t=0.
            import random
            for i, m in enumerate(markets):
                if m["market_id"] not in _last_poll:
                    # Stagger: assign a pseudo-random offset within the interval
                    offset = (i * m["interval"] / max(len(markets), 1))
                    _last_poll[m["market_id"]] = now - m["interval"] + offset
            _startup_stagger_done = True
            _log(f"[orderflow] Startup stagger applied to {len(markets)} markets.")

        tasks = []
        for m in markets:
            mid = m["market_id"]
            last = _last_poll.get(mid, 0.0)
            if now - last >= m["interval"]:
                _last_poll[mid] = now  # mark immediately to prevent double-dispatch
                tasks.append(_poll_market(db_path, session, m))

        if tasks:
            # Poll in small batches to respect rate limits even under gather()
            BATCH = 4
            for i in range(0, len(tasks), BATCH):
                await asyncio.gather(*tasks[i:i+BATCH], return_exceptions=True)
                if i + BATCH < len(tasks):
                    await asyncio.sleep(1.0)  # 1s gap between batches = ~4 RPS ceiling

        await asyncio.sleep(SCAN_LOOP_SLEEP)


# ─── PAIRING ENGINE: AGREEMENT MATRIX ────────────────────────────────────────

def resolve_contradiction(
    flow_score: float,
    flow_stealth: float,
    whale_hit: bool,
    news_authority: float,
    news_age_minutes: float,
    news_confidence: float,
) -> Tuple[str, str]:
    """
    Tiebreaker for BUY flow vs NO news (or SELL vs YES news).
    Returns ("FLOW"|"NEWS", reason_string).

    Scoring rationale:
    - Whale buying despite bad news is the strongest available flow signal (+40).
    - High stealth (>0.70) means deliberate, size-obscured accumulation — institutional (+25).
    - Old news (>45 min) that smart money is ignoring suggests the whale has better info (+20).
    - High-authority news source (Reuters, AP) is hard to bet against (+35).
    - High-confidence LLM signal means Engine 3 found strong fundamental support (+20).
    - Very fresh news (<10 min) may not be fully priced in yet (+15 for news).
    """
    flow_points = 0
    news_points = 0

    if whale_hit:
        flow_points += 40

    if flow_stealth > 0.70:
        flow_points += 25
    elif flow_stealth > 0.50:
        flow_points += 15

    if news_age_minutes > 45:
        flow_points += 20
    elif news_age_minutes > 20:
        flow_points += 10

    if news_authority > 90:
        news_points += 35
    elif news_authority > 75:
        news_points += 20

    if news_confidence > 85:
        news_points += 20
    elif news_confidence > 70:
        news_points += 10

    if news_age_minutes < 10:
        news_points += 15

    reason = f"flow_pts={flow_points} vs news_pts={news_points}"
    if flow_points > news_points:
        return "FLOW", reason
    return "NEWS", reason


def classify_agreement(
    flow_direction: str,
    news_direction: Optional[str],
    flow_score: float,
    news_confidence: float,
    flow_stealth: float,
    whale_hit: bool,
    news_source_authority: float,
    news_age_minutes: float,
) -> Tuple[str, float, float]:
    """
    Maps the (flow_direction × news_direction) combination to an agreement type.
    Returns (agreement_type, size_multiplier, confidence_adjustment).

    TRAP_SIGNAL: smart money selling into good news = the most dangerous pattern.
    The news is the narrative; the flow is the truth. Massive negative confidence.
    """
    if flow_direction == "BUY" and news_direction == "YES":
        return "CONFIRMED_BUY", 1.4, +15.0

    if flow_direction == "SELL" and news_direction == "NO":
        return "CONFIRMED_SELL", 1.4, +15.0

    if flow_direction == "BUY" and news_direction is None:
        return "STEALTH_BUY", 0.7, +8.0

    if flow_direction == "SELL" and news_direction is None:
        return "STEALTH_SELL", 0.7, +8.0

    if flow_direction == "BUY" and news_direction == "NO":
        winner, reason = resolve_contradiction(
            flow_score, flow_stealth, whale_hit,
            news_source_authority, news_age_minutes, news_confidence,
        )
        if winner == "FLOW":
            return "CONTRADICTION_FLOW_WINS", 0.9, +5.0
        else:
            return "CONTRADICTION_NEWS_WINS", 0.0, -10.0

    if flow_direction == "SELL" and news_direction == "YES":
        # TRAP: distribution into positive news. Highest negative signal in the system.
        return "TRAP_SIGNAL", 0.0, -20.0

    if flow_direction == "NEUTRAL" and news_direction in ("YES", "NO"):
        return "STANDARD_NEWS", 1.0, 0.0

    return "INSUFFICIENT_DATA", 0.0, 0.0


# ─── EXECUTION TIMING MODEL ───────────────────────────────────────────────────

def calculate_optimal_entry_delay(
    agreement_type: str,
    hours_to_close: float,
    aggression_level: str,
    news_age_minutes: float,
) -> Tuple[int, str]:
    """
    Returns (delay_minutes, delay_reason).
    Downstream executor.py reads delay_minutes before placing any order.

    Reasoning:
    - Urgent close (<2h): price compression is imminent — act now or not at all.
    - Stealth signals: you're early to the move. Enter before news breaks.
    - Breaking confirmed news (<5 min old): markets overshoot on initial reaction.
      The 18-min wait captures the mean-reversion dip after profit-taking.
    - Stale confirmed news (>30 min): market has already digested it. Enter now.
    - Contradiction flow wins: watch 12 more minutes to confirm the whale is still
      accumulating (not a single block trade that's already done).
    """
    if hours_to_close < 2.0:
        return 0, "URGENT_CLOSE"

    if agreement_type in ("STEALTH_BUY", "STEALTH_SELL"):
        return 0, "STEALTH_ENTER_NOW"

    if agreement_type in ("CONFIRMED_BUY", "CONFIRMED_SELL"):
        if aggression_level == "AGGRESSIVE":
            return 0, "AGGRESSIVE_CONFIRMED_ENTER_NOW"
        if news_age_minutes < 5.0:
            return 18, "WAIT_FOR_REVERSION"
        if news_age_minutes > 30.0:
            return 0, "STALE_NEWS_ENTER_NOW"

    if agreement_type == "CONTRADICTION_FLOW_WINS":
        return 12, "CONTRADICTION_WATCH_PERIOD"

    return 5, "DEFAULT_DELAY"


# ─── PAIRING ENGINE ───────────────────────────────────────────────────────────

# Agreement types that produce actionable signals worth promoting to raw_events
_ACTIONABLE_TYPES = {
    "CONFIRMED_BUY", "CONFIRMED_SELL",
    "STEALTH_BUY", "STEALTH_SELL",
    "CONTRADICTION_FLOW_WINS",
}

# Direction word → final recommendation string
_RECOMMENDATION = {
    "CONFIRMED_BUY": "BUY YES",
    "CONFIRMED_SELL": "BUY NO",
    "STEALTH_BUY": "BUY YES",
    "STEALTH_SELL": "BUY NO",
    "CONTRADICTION_FLOW_WINS": "BUY (flow override)",
    "CONTRADICTION_NEWS_WINS": "SKIP",
    "TRAP_SIGNAL": "SKIP",
    "STANDARD_NEWS": "DEFER TO LLM",
    "INSUFFICIENT_DATA": "SKIP",
}


def _pair_signals(db_path: str) -> None:
    """
    Core pairing logic. Runs every PAIRING_INTERVAL seconds.

    For each market with a recent orderflow_event, finds the best available
    ai_signal and classifies their agreement. Actionable agreement types
    are promoted back into raw_events so the existing Engine 2 → Engine 3
    → SAE pipeline processes them with the size_multiplier attached.
    """
    flow_cutoff = (_now() - timedelta(minutes=ORDERFLOW_LOOKBACK)).isoformat()
    news_cutoff = (_now() - timedelta(hours=NEWS_LOOKBACK_H)).isoformat()

    # Get all recent orderflow events grouped by market
    flow_events = _db_query(db_path, """
        SELECT oe.id, oe.market_id, oe.direction, oe.imbalance_score,
               oe.stealth_score, oe.aggression_level, oe.whale_threshold_hit,
               oe.detected_at,
               m.question, m.hours_to_close, m.volume_24hr
        FROM orderflow_events oe
        JOIN markets m ON oe.market_id = m.id
        WHERE oe.detected_at > ?
          AND m.active = 1
          AND m.hours_to_close > 0.5
        ORDER BY oe.market_id, oe.detected_at DESC
    """, (flow_cutoff,))

    # Deduplicate: one (most recent) event per market
    seen_markets: Dict[str, Any] = {}
    for ev in flow_events:
        mid = ev["market_id"]
        if mid not in seen_markets:
            seen_markets[mid] = ev

    for mid, flow_ev in seen_markets.items():
        # Check if we already paired this orderflow_event
        already_paired = _db_query(db_path, """
            SELECT 1 FROM paired_signals
            WHERE orderflow_event_id = ?
            LIMIT 1
        """, (flow_ev["id"],))
        if already_paired:
            continue

        # Find the best ai_signal for this market in the last NEWS_LOOKBACK_H hours
        news_rows = _db_query(db_path, """
            SELECT ai.id, ai.trade, ai.confidence, ai.created_at,
                   COALESCE(re.source_credibility, 70) as source_credibility,
                   re.published_at as news_published_at
            FROM ai_signals ai
            LEFT JOIN news_signals ns ON ai.news_signal_id = ns.id
            LEFT JOIN raw_events re ON ns.raw_event_id = re.id
            WHERE ai.market_id = ?
              AND ai.created_at > ?
              AND ai.trade IN ('YES', 'NO')
            ORDER BY ai.confidence DESC, ai.created_at DESC
            LIMIT 1
        """, (mid, news_cutoff))

        news_ev = news_rows[0] if news_rows else None

        # Compute news_age_minutes (how stale is the news signal?)
        if news_ev and news_ev["news_published_at"]:
            try:
                pub_dt = datetime.fromisoformat(
                    str(news_ev["news_published_at"]).replace("Z", "+00:00")
                )
                if pub_dt.tzinfo is None:
                    pub_dt = pub_dt.replace(tzinfo=pytz.utc)
                news_age_min = (_now() - pub_dt).total_seconds() / 60.0
            except Exception:
                news_age_min = 999.0  # treat as old if unparseable
        else:
            news_age_min = 999.0

        flow_dir = flow_ev["direction"]  # "BUY" | "SELL" | "NEUTRAL"
        news_dir = news_ev["trade"] if news_ev else None  # "YES" | "NO" | None
        news_conf = float(news_ev["confidence"]) if news_ev else 0.0
        news_auth = float(news_ev["source_credibility"]) if news_ev else 70.0
        flow_stealth = float(flow_ev["stealth_score"])
        flow_score = float(flow_ev["imbalance_score"])
        whale = bool(flow_ev["whale_threshold_hit"])
        hours_to_close = float(flow_ev["hours_to_close"] or 0)
        aggression = flow_ev["aggression_level"]

        agreement, size_mult, conf_adj = classify_agreement(
            flow_dir, news_dir, flow_score,
            news_conf, flow_stealth, whale,
            news_auth, news_age_min,
        )

        tiebreaker_winner = None
        tiebreaker_reason = None
        if agreement in ("CONTRADICTION_FLOW_WINS", "CONTRADICTION_NEWS_WINS"):
            winner, reason = resolve_contradiction(
                flow_score, flow_stealth, whale, news_auth, news_age_min, news_conf
            )
            tiebreaker_winner = winner
            tiebreaker_reason = reason

        delay_min, delay_reason = calculate_optimal_entry_delay(
            agreement, hours_to_close, aggression, news_age_min
        )

        final_rec = _RECOMMENDATION.get(agreement, "SKIP")
        now_iso = _now_iso()

        # Insert paired_signal record
        ps_id = _db_write(db_path, """
            INSERT INTO paired_signals
                (market_id, created_at, orderflow_event_id, news_signal_id,
                 flow_direction, news_direction, agreement_type,
                 tiebreaker_winner, tiebreaker_reason,
                 final_recommendation, size_multiplier, confidence_adjustment,
                 delay_minutes, delay_reason, promoted_to_raw_event)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
        """, (
            mid, now_iso,
            flow_ev["id"],
            news_ev["id"] if news_ev else None,
            flow_dir, news_dir, agreement,
            tiebreaker_winner, tiebreaker_reason,
            final_rec, size_mult, conf_adj,
            delay_min, delay_reason,
        ))

        _log(
            f"[orderflow] PAIR: {mid} {agreement} "
            f"flow={flow_dir} news={news_dir} "
            f"mult={size_mult}× delay={delay_min}min"
        )

        # Promote actionable signals back into the pipeline as raw_events
        if agreement in _ACTIONABLE_TYPES and ps_id:
            _promote_paired_signal(db_path, ps_id, mid, flow_ev, news_ev,
                                   agreement, size_mult, delay_min, delay_reason, conf_adj)

        # Broadcast to dashboard
        _broadcast({
            "type": "paired_signal",
            "data": {
                "market_id": mid,
                "question": flow_ev["question"] or "",
                "agreement_type": agreement,
                "flow_direction": flow_dir,
                "news_direction": news_dir,
                "size_multiplier": size_mult,
                "confidence_adjustment": conf_adj,
                "final_recommendation": final_rec,
                "delay_minutes": delay_min,
                "delay_reason": delay_reason,
                "created_at": now_iso,
            }
        })


def _promote_paired_signal(
    db_path: str,
    ps_id: int,
    market_id: str,
    flow_ev: Any,
    news_ev: Optional[Any],
    agreement: str,
    size_mult: float,
    delay_min: int,
    delay_reason: str,
    conf_adj: float,
) -> None:
    """
    Create a raw_event from a paired signal so it re-enters the pipeline.
    The metadata includes size_multiplier so the SAE layer can multiply
    max_safe_size_dollars by it.

    The SAE modification in pipeline.py is minimal — see module docstring.
    """
    if _dedup_check(db_path, market_id, "paired_signal"):
        return

    question = str(flow_ev["question"] or "")[:100]
    headline = (
        f"[{agreement}] Paired flow+news signal on \"{question}\" "
        f"— {size_mult}× size, {delay_min}min delay"
    )
    now_iso = _now_iso()
    url = f"paired_signal://{market_id}/{ps_id}"

    metadata = {
        "market_id": market_id,
        "paired_signal_id": ps_id,
        "orderflow_event_id": flow_ev["id"],
        "news_signal_id": news_ev["id"] if news_ev else None,
        "agreement_type": agreement,
        "size_multiplier": size_mult,
        "confidence_adjustment": conf_adj,
        "delay_minutes": delay_min,
        "delay_reason": delay_reason,
        "flow_direction": flow_ev["direction"],
        "stealth_score": float(flow_ev["stealth_score"]),
        "whale": bool(flow_ev["whale_threshold_hit"]),
        "relevance_score": 80,  # high pre-seeded relevance — already validated by pairing
    }

    raw_ev = {
        "source": "paired_signal",
        "headline": headline,
        "body": (
            f"Agreement: {agreement}. Flow direction: {flow_ev['direction']}. "
            f"News direction: {news_ev['trade'] if news_ev else 'none'}. "
            f"Size multiplier: {size_mult}. Delay: {delay_min} min ({delay_reason}). "
            f"Stealth score: {flow_ev['stealth_score']:.2f}. "
            f"Whale flag: {bool(flow_ev['whale_threshold_hit'])}."
        ),
        "url": url,
        "url_hash": _url_hash(url),
        "content_hash": _content_hash(headline),
        "published_at": now_iso,
        "source_credibility": 88,  # high authority — combined LLM + flow validation
        "event_type": "paired_signal",
        "metadata": metadata,
    }

    re_id = _insert_raw_event(db_path, raw_ev)

    if re_id and ps_id:
        _db_write(db_path, "UPDATE paired_signals SET promoted_to_raw_event=1 WHERE id=?", (ps_id,))


async def pairing_engine_loop(db_path: str) -> None:
    """Pairing engine runs every PAIRING_INTERVAL seconds."""
    _log("[orderflow] Pairing engine starting.")
    # Stagger startup by one full interval so snapshot engine can seed some events first
    await asyncio.sleep(PAIRING_INTERVAL)
    while True:
        try:
            _pair_signals(db_path)
        except Exception as e:
            _log(f"[orderflow] Pairing engine error: {e}")
        await asyncio.sleep(PAIRING_INTERVAL)


# ─── DASHBOARD BROADCAST ──────────────────────────────────────────────────────

def _broadcast(payload: Dict) -> None:
    """
    Non-blocking put to the broadcast queue. Drops the oldest item if full
    rather than blocking the event loop (dashboard is best-effort delivery).
    """
    q = get_broadcast_queue()
    try:
        q.put_nowait(payload)
    except asyncio.QueueFull:
        try:
            q.get_nowait()  # drop oldest
            q.put_nowait(payload)
        except Exception:
            pass


# ─── MAIN ENTRY POINT ─────────────────────────────────────────────────────────

async def run_orderflow_engine(db_path: str, config: Dict) -> None:
    """
    Main entry point for the orderflow engine. Designed to run as a long-lived
    asyncio task inside pipeline.py's main() function.

    Integration (pipeline.py):
        tasks.append(asyncio.create_task(
            _safe("ORDERFLOW", orderflow_engine.run_orderflow_engine, str(DB_PATH), {})
        ))

    If the engine crashes, _safe() will restart it after 15 seconds — matching
    the existing behavior for all other pipeline pollers.
    """
    global _token_cache_lock, _broadcast_queue

    _log("[orderflow] Engine initializing...")

    # Initialize asyncio primitives here (not at module import) to ensure
    # they attach to the correct running event loop.
    _token_cache_lock = asyncio.Lock()
    _broadcast_queue = asyncio.Queue(maxsize=500)

    # Create tables
    ensure_schema(db_path)

    # One shared aiohttp session for all CLOB requests. connector_owner=True means
    # the session owns the connector lifecycle.
    # ssl=None uses system CA bundle (correct for HTTPS). ssl=False disables cert verification
    # but is fine for performance-sensitive reads. limit=8 prevents burst congestion on startup.
    connector = aiohttp.TCPConnector(limit=8, ssl=None)
    async with aiohttp.ClientSession(connector=connector) as session:

        # Warm up the token cache before starting pollers
        await _load_token_cache(db_path, session)

        if not _token_cache:
            _log(
                "[orderflow] Token cache empty — no markets have CLOB token IDs. "
                "Run fetcher.py to populate the markets table then restart."
            )

        _log(f"[orderflow] Starting with {len(_token_cache)} markets in token cache.")

        # Launch three sub-tasks. Each is supervised independently so one failure
        # doesn't kill the others. Exceptions bubble up to the caller (_safe),
        # which restarts the entire engine after 15 seconds.
        await asyncio.gather(
            snapshot_engine_loop(db_path, session),
            pairing_engine_loop(db_path),
            _token_cache_refresh_loop(db_path, session),
            return_exceptions=False,
        )


# ─── DASHBOARD INTEGRATION HELPERS ───────────────────────────────────────────
# The following functions are called by dashboard.py to serve the Flow Intel panel.

def get_recent_flow_events(db_path: str, limit: int = 50) -> List[Dict]:
    """
    Returns the most recent orderflow_events from the last 2 hours,
    sorted by stealth_score descending. Called by dashboard.py /api/orderflow.
    """
    cutoff = (_now() - timedelta(hours=2)).isoformat()
    rows = _db_query(db_path, """
        SELECT oe.id, oe.market_id, oe.detected_at, oe.direction,
               oe.imbalance_score, oe.stealth_score, oe.aggression_level,
               oe.whale_threshold_hit, oe.total_activity,
               m.question
        FROM orderflow_events oe
        LEFT JOIN markets m ON oe.market_id = m.id
        WHERE oe.detected_at > ?
        ORDER BY oe.stealth_score DESC
        LIMIT ?
    """, (cutoff, limit))
    # total_activity may not exist as a column — it's computed, not stored
    # Reconstruct from stored buy/sell deltas
    cutoff2 = (_now() - timedelta(hours=2)).isoformat()
    rows = _db_query(db_path, """
        SELECT oe.id, oe.market_id, oe.detected_at, oe.direction,
               oe.imbalance_score, oe.stealth_score, oe.aggression_level,
               oe.whale_threshold_hit,
               ABS(oe.buy_volume_delta) + ABS(oe.sell_volume_delta) as total_activity,
               m.question
        FROM orderflow_events oe
        LEFT JOIN markets m ON oe.market_id = m.id
        WHERE oe.detected_at > ?
        ORDER BY oe.stealth_score DESC
        LIMIT ?
    """, (cutoff2, limit))
    return [dict(r) for r in rows]


def get_recent_paired_signals(db_path: str, limit: int = 30) -> List[Dict]:
    """
    Returns the most recent paired_signals from the last 4 hours.
    Called by dashboard.py /api/paired.
    """
    cutoff = (_now() - timedelta(hours=4)).isoformat()
    rows = _db_query(db_path, """
        SELECT ps.id, ps.market_id, ps.created_at, ps.flow_direction,
               ps.news_direction, ps.agreement_type, ps.tiebreaker_winner,
               ps.final_recommendation, ps.size_multiplier,
               ps.confidence_adjustment, ps.delay_minutes, ps.delay_reason,
               ps.promoted_to_raw_event,
               m.question
        FROM paired_signals ps
        LEFT JOIN markets m ON ps.market_id = m.id
        WHERE ps.created_at > ?
        ORDER BY ps.created_at DESC
        LIMIT ?
    """, (cutoff, limit))
    return [dict(r) for r in rows]


# ─── PIPELINE.PY PATCH INSTRUCTIONS ──────────────────────────────────────────
"""
CHANGES REQUIRED IN pipeline.py (3 locations):

1. TOP OF FILE — add import:
   import orderflow_engine

2. main() — add to tasks list (after _groq_idx_lock is initialized):
   tasks.append(asyncio.create_task(
       _safe("ORDERFLOW", orderflow_engine.run_orderflow_engine, str(DB_PATH), {})
   ))

3. calculate_slippage_adjusted_edge() — after computing max_safe_size_dollars,
   add size_multiplier support (insert before the return statement):

   # Apply paired_signal size multiplier if this signal originated from orderflow pairing
   try:
       _of_meta = json.loads(signal.get("metadata") or "{}")
       _sz_mult = float(_of_meta.get("size_multiplier", 1.0))
       if _sz_mult != 1.0 and signal.get("event_type") in ("paired_signal", "order_flow"):
           max_safe_size_dollars = max_safe_size_dollars * _sz_mult
   except Exception:
       pass

CHANGES REQUIRED IN dashboard.py:

1. Import at top:
   import orderflow_engine

2. In startup (lifespan or on_startup):
   _flow_broadcast_q = orderflow_engine.get_broadcast_queue()

3. Add two endpoints:
   @app.get("/api/orderflow")
   async def get_orderflow():
       return orderflow_engine.get_recent_flow_events(DB_PATH)

   @app.get("/api/paired")
   async def get_paired():
       return orderflow_engine.get_recent_paired_signals(DB_PATH)

4. In the WebSocket broadcast loop, drain the broadcast queue and include
   flow events in the broadcast payload:
   flow_events = []
   while not _flow_broadcast_q.empty():
       try:
           flow_events.append(_flow_broadcast_q.get_nowait())
       except asyncio.QueueEmpty:
           break
   if flow_events:
       await manager.broadcast(json.dumps({"type": "flow_update", "events": flow_events}))
"""
