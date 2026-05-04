#!/usr/bin/env python3
"""Polymarket Gamma API fetcher — stores to SQLite, runs analysis."""

import sqlite3
import json
import requests
import time
from datetime import datetime, timezone
from typing import Optional

DB_PATH = "polymarket_research.db"
BASE_URL = "https://gamma-api.polymarket.com"

# ---------------------------------------------------------------------------
# DB setup
# ---------------------------------------------------------------------------

SCHEMA = """
CREATE TABLE IF NOT EXISTS markets (
  id                        TEXT PRIMARY KEY,
  question                  TEXT NOT NULL,
  slug                      TEXT,
  condition_id              TEXT,
  question_id               TEXT,
  yes_token_id              TEXT,
  no_token_id               TEXT,

  yes_price                 REAL,
  no_price                  REAL,
  last_trade_price          REAL,
  best_bid                  REAL,
  best_ask                  REAL,
  spread                    REAL,
  midpoint                  REAL,

  opening_yes_price         REAL,
  opening_no_price          REAL,
  opening_scenario          TEXT,

  volume                    REAL,
  volume_24hr               REAL,
  liquidity                 REAL,
  open_interest             REAL,

  start_date                TEXT,
  end_date                  TEXT,
  created_at                TEXT,
  updated_at                TEXT,
  hours_to_close            REAL,
  hours_to_close_updated_at TEXT,

  active                    INTEGER,
  closed                    INTEGER,
  enable_order_book         INTEGER,

  category                  TEXT,
  tags_json                 TEXT,

  event_id                  TEXT,
  event_title               TEXT,
  event_description         TEXT,

  resolution                TEXT,
  resolution_source         TEXT,

  popularity_score          REAL,
  popularity_reason         TEXT,
  is_new_listing            INTEGER,
  fetch_timestamp           TEXT,

  volatile_score            REAL    DEFAULT 0,
  needs_live_context        INTEGER DEFAULT 0,
  final_price               REAL,
  resolved_at               TEXT
);

CREATE TABLE IF NOT EXISTS market_snapshots (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  market_id         TEXT,
  fetch_timestamp   TEXT,
  yes_price         REAL,
  no_price          REAL,
  volume            REAL,
  volume_24hr       REAL,
  liquidity         REAL,
  spread            REAL,
  FOREIGN KEY (market_id) REFERENCES markets(id)
);

CREATE TABLE IF NOT EXISTS fetch_log (
  id              INTEGER PRIMARY KEY AUTOINCREMENT,
  fetch_timestamp TEXT,
  endpoint        TEXT,
  markets_fetched INTEGER,
  new_markets     INTEGER,
  errors          TEXT
);

CREATE INDEX IF NOT EXISTS idx_category         ON markets(category);
CREATE INDEX IF NOT EXISTS idx_active           ON markets(active);
CREATE INDEX IF NOT EXISTS idx_volume           ON markets(volume DESC);
CREATE INDEX IF NOT EXISTS idx_start            ON markets(start_date DESC);
CREATE INDEX IF NOT EXISTS idx_is_new           ON markets(is_new_listing);
CREATE INDEX IF NOT EXISTS idx_hours_to_close   ON markets(hours_to_close);
CREATE INDEX IF NOT EXISTS idx_snapshots_market ON market_snapshots(market_id);
"""

def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript(SCHEMA)
    # Migrate existing DBs — mirrors pipeline.py open_pipeline_db() migrations
    # so both scripts enforce the exact same schema state on every connection.
    _mkt_migrate = [
        ("hours_to_close_updated_at", "TEXT"),
        ("volatile_score",            "REAL DEFAULT 0"),
        ("needs_live_context",        "INTEGER DEFAULT 0"),
        ("final_price",               "REAL"),
        ("resolved_at",               "TEXT"),
    ]
    existing = {row[1] for row in conn.execute("PRAGMA table_info(markets)").fetchall()}
    for col, typedef in _mkt_migrate:
        if col not in existing:
            conn.execute(f"ALTER TABLE markets ADD COLUMN {col} {typedef}")
    # Ensure new indexes exist on pre-existing DBs created before this version
    conn.execute("CREATE INDEX IF NOT EXISTS idx_hours_to_close   ON markets(hours_to_close)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_snapshots_market ON market_snapshots(market_id)")
    conn.commit()
    return conn

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def safe_float(v, default=None):
    if v is None:
        return default
    try:
        return float(v)
    except (ValueError, TypeError):
        return default

def now_iso():
    return datetime.now(timezone.utc).isoformat()

def hours_until(iso_str: Optional[str]) -> Optional[float]:
    if not iso_str:
        return None
    try:
        end = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
        delta = end - datetime.now(timezone.utc)
        return delta.total_seconds() / 3600
    except Exception:
        return None

def is_new_24h(iso_str: Optional[str]) -> int:
    if not iso_str:
        return 0
    try:
        created = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
        delta = datetime.now(timezone.utc) - created
        return 1 if delta.total_seconds() < 86400 else 0
    except Exception:
        return 0

def opening_scenario(yes_price: Optional[float]) -> Optional[str]:
    if yes_price is None:
        return None
    p = yes_price
    if p > 0.95 or p < 0.05:
        return "near_certain"
    if (0.80 <= p <= 0.95) or (0.05 <= p < 0.20):
        return "90/10"
    if (0.60 <= p < 0.80) or (0.20 < p <= 0.40):
        return "70/30"
    if 0.45 <= p <= 0.55:
        return "50/50"
    return "other"

def compute_popularity(market: dict, yes_price: Optional[float], hours_close: Optional[float]) -> tuple[float, str]:
    score = 0
    reasons = []

    category = (market.get("category") or "").lower()
    cat_map = {
        "politics": 30, "election": 30, "geopolitics": 22,
        "crypto": 20, "sports": 18, "ai": 15,
        "weather": 5, "niche": 5
    }
    for k, v in cat_map.items():
        if k in category:
            score += v
            reasons.append(f"cat:{category}+{v}")
            break

    vol = safe_float(market.get("volume24hr") or market.get("volume_24hr"), 0)
    if vol > 50000:   score += 25; reasons.append("vol>50k+25")
    elif vol > 10000: score += 18; reasons.append("vol>10k+18")
    elif vol > 1000:  score += 10; reasons.append("vol>1k+10")
    elif vol > 100:   score += 4;  reasons.append("vol>100+4")

    liq = safe_float(market.get("liquidity"), 0)
    if liq > 10000:   score += 15; reasons.append("liq>10k+15")
    elif liq > 1000:  score += 8;  reasons.append("liq>1k+8")

    if hours_close is not None:
        days = hours_close / 24
        if days < 1:      score -= 10; reasons.append("closes<1d-10")
        elif days <= 7:   score += 8;  reasons.append("closes1-7d+8")
        elif days <= 30:  score += 15; reasons.append("closes7-30d+15")
        else:             score += 5;  reasons.append("closes>30d+5")

    if yes_price is not None:
        dev = abs(yes_price - 0.5)
        if dev > 0.3:
            score += 10; reasons.append("skewed_open+10")

    return min(max(score, 0), 100), "; ".join(reasons)

# ---------------------------------------------------------------------------
# API
# ---------------------------------------------------------------------------

SESSION = requests.Session()
SESSION.headers.update({"Accept": "application/json"})

def fetch(endpoint: str, params: dict = None, retries=3) -> Optional[list | dict]:
    url = f"{BASE_URL}{endpoint}"
    for attempt in range(retries):
        try:
            r = SESSION.get(url, params=params, timeout=15)
            r.raise_for_status()
            return r.json()
        except Exception as e:
            if attempt == retries - 1:
                print(f"  [ERR] {url} → {e}")
                return None
            time.sleep(1.5 ** attempt)

def fetch_paginated(endpoint: str, params: dict, max_pages=10) -> list:
    all_items = []
    offset = 0
    limit = params.get("limit", 100)
    for _ in range(max_pages):
        p = {**params, "offset": offset}
        data = fetch(endpoint, p)
        if not data:
            break
        if isinstance(data, list):
            batch = data
        elif isinstance(data, dict):
            batch = data.get("data") or data.get("markets") or data.get("events") or []
        else:
            break
        all_items.extend(batch)
        if len(batch) < limit:
            break
        offset += limit
        time.sleep(0.05)
    return all_items

# ---------------------------------------------------------------------------
# Parse market row
# ---------------------------------------------------------------------------

def parse_market(m: dict, tags_map: dict, ts: str) -> dict:
    # Token IDs
    clob_ids = m.get("clobTokenIds") or []
    if isinstance(clob_ids, str):
        try: clob_ids = json.loads(clob_ids)
        except: clob_ids = []
    yes_tok = clob_ids[0] if len(clob_ids) > 0 else None
    no_tok  = clob_ids[1] if len(clob_ids) > 1 else None

    # Prices
    op = m.get("outcomePrices") or []
    if isinstance(op, str):
        try: op = json.loads(op)
        except: op = []
    yes_price = safe_float(op[0]) if len(op) > 0 else None
    no_price  = safe_float(op[1]) if len(op) > 1 else None

    # Spread
    bid = safe_float(m.get("bestBid"))
    ask = safe_float(m.get("bestAsk"))
    spread = round(ask - bid, 6) if bid is not None and ask is not None else None
    midpoint = round((ask + bid) / 2, 6) if bid is not None and ask is not None else None

    # Category from tags
    tags = m.get("tags") or []
    if isinstance(tags, str):
        try: tags = json.loads(tags)
        except: tags = []
    category = None
    if tags:
        first_tag = tags[0]
        if isinstance(first_tag, dict):
            tag_id = str(first_tag.get("id", ""))
            category = tags_map.get(tag_id) or first_tag.get("label") or first_tag.get("slug")
        elif isinstance(first_tag, str):
            category = tags_map.get(str(first_tag)) or first_tag

    # Timing
    end_date = m.get("endDate")
    created  = m.get("createdAt")
    hours_close = hours_until(end_date)
    is_new = is_new_24h(created)

    # Popularity
    pop_score, pop_reason = compute_popularity(m, yes_price, hours_close)

    # Event context
    event = m.get("events") or m.get("event") or {}
    if isinstance(event, list):
        event = event[0] if event else {}

    return {
        "id":                str(m.get("id") or ""),
        "question":          m.get("question") or m.get("title") or "",
        "slug":              m.get("slug"),
        "condition_id":      m.get("conditionId"),
        "question_id":       m.get("questionId"),
        "yes_token_id":      yes_tok,
        "no_token_id":       no_tok,
        "yes_price":         yes_price,
        "no_price":          no_price,
        "last_trade_price":  safe_float(m.get("lastTradePrice")),
        "best_bid":          bid,
        "best_ask":          ask,
        "spread":            spread,
        "midpoint":          midpoint,
        "opening_scenario":  opening_scenario(yes_price),
        "volume":            safe_float(m.get("volume")),
        "volume_24hr":       safe_float(m.get("volume24hr")),
        "liquidity":         safe_float(m.get("liquidity")),
        "open_interest":     safe_float(m.get("openInterest")),
        "start_date":        m.get("startDate"),
        "end_date":          end_date,
        "created_at":        created,
        "updated_at":        m.get("updatedAt"),
        "hours_to_close":            hours_close,
        "hours_to_close_updated_at": ts,
        "active":                    int(bool(m.get("active"))),
        "closed":            int(bool(m.get("closed"))),
        "enable_order_book": int(bool(m.get("enableOrderBook"))),
        "category":          category,
        "tags_json":         json.dumps(tags),
        "event_id":          str(event.get("id") or ""),
        "event_title":       event.get("title"),
        "event_description": event.get("description"),
        "resolution":        m.get("resolution"),
        "resolution_source": m.get("resolutionSource"),
        "popularity_score":  pop_score,
        "popularity_reason": pop_reason,
        "is_new_listing":    is_new,
        "fetch_timestamp":   ts,
    }

# ---------------------------------------------------------------------------
# Upsert
# ---------------------------------------------------------------------------

UPSERT = """
INSERT INTO markets (
  id, question, slug, condition_id, question_id, yes_token_id, no_token_id,
  yes_price, no_price, last_trade_price, best_bid, best_ask, spread, midpoint,
  opening_yes_price, opening_no_price, opening_scenario,
  volume, volume_24hr, liquidity, open_interest,
  start_date, end_date, created_at, updated_at,
  hours_to_close, hours_to_close_updated_at,
  active, closed, enable_order_book,
  category, tags_json, event_id, event_title, event_description,
  resolution, resolution_source, popularity_score, popularity_reason,
  is_new_listing, fetch_timestamp
) VALUES (
  :id, :question, :slug, :condition_id, :question_id, :yes_token_id, :no_token_id,
  :yes_price, :no_price, :last_trade_price, :best_bid, :best_ask, :spread, :midpoint,
  :yes_price, :no_price, :opening_scenario,
  :volume, :volume_24hr, :liquidity, :open_interest,
  :start_date, :end_date, :created_at, :updated_at,
  :hours_to_close, :hours_to_close_updated_at,
  :active, :closed, :enable_order_book,
  :category, :tags_json, :event_id, :event_title, :event_description,
  :resolution, :resolution_source, :popularity_score, :popularity_reason,
  :is_new_listing, :fetch_timestamp
)
ON CONFLICT(id) DO UPDATE SET
  question=excluded.question, slug=excluded.slug,
  yes_price=excluded.yes_price, no_price=excluded.no_price,
  last_trade_price=excluded.last_trade_price,
  best_bid=excluded.best_bid, best_ask=excluded.best_ask,
  spread=excluded.spread, midpoint=excluded.midpoint,
  -- opening prices: NEVER overwrite once set
  opening_yes_price=COALESCE(markets.opening_yes_price, excluded.opening_yes_price),
  opening_no_price=COALESCE(markets.opening_no_price, excluded.opening_no_price),
  opening_scenario=COALESCE(markets.opening_scenario, excluded.opening_scenario),
  volume=excluded.volume, volume_24hr=excluded.volume_24hr,
  liquidity=excluded.liquidity, open_interest=excluded.open_interest,
  hours_to_close=excluded.hours_to_close,
  -- anchor: always refresh so ghost-trade lock computes actual_close_utc correctly
  hours_to_close_updated_at=excluded.hours_to_close_updated_at,
  active=excluded.active, closed=excluded.closed,
  enable_order_book=excluded.enable_order_book,
  category=COALESCE(excluded.category, markets.category),
  tags_json=excluded.tags_json,
  event_id=excluded.event_id, event_title=excluded.event_title,
  event_description=excluded.event_description,
  resolution=excluded.resolution, resolution_source=excluded.resolution_source,
  popularity_score=excluded.popularity_score,
  popularity_reason=excluded.popularity_reason,
  is_new_listing=excluded.is_new_listing,
  fetch_timestamp=excluded.fetch_timestamp
"""

SNAP = """
INSERT INTO market_snapshots
  (market_id, fetch_timestamp, yes_price, no_price, volume, volume_24hr, liquidity, spread)
VALUES
  (:id, :fetch_timestamp, :yes_price, :no_price, :volume, :volume_24hr, :liquidity, :spread)
"""

def prune_snapshots(conn):
    deleted = conn.execute(
        "DELETE FROM market_snapshots WHERE fetch_timestamp < datetime('now', '-7 days')"
    ).rowcount
    conn.commit()
    if deleted:
        print(f"      [PRUNE] removed {deleted} snapshots older than 7 days")

def store_markets(conn, rows: list[dict]) -> int:
    new = 0
    cur = conn.cursor()
    for r in rows:
        if not r["id"]:
            continue
        existing = cur.execute("SELECT id FROM markets WHERE id=?", (r["id"],)).fetchone()
        if not existing:
            new += 1
        cur.execute(UPSERT, r)
        cur.execute(SNAP, r)
    conn.commit()
    return new

# ---------------------------------------------------------------------------
# Analysis queries
# ---------------------------------------------------------------------------

def run_analysis(conn):
    print("\n" + "="*60)
    print("ANALYSIS QUERIES")
    print("="*60)

    # 1. Category breakdown
    print("\n[1] Category breakdown:")
    rows = conn.execute("""
        SELECT category,
               COUNT(*) as cnt,
               AVG(volume) as avg_vol,
               AVG(volume_24hr) as avg_24h,
               AVG(spread) as avg_spread,
               AVG(yes_price) as avg_yes
        FROM markets WHERE active=1
        GROUP BY category ORDER BY avg_vol DESC
        LIMIT 15
    """).fetchall()
    print(f"  {'Category':<20} {'Count':>6} {'AvgVol':>12} {'Avg24h':>10} {'AvgSpread':>10} {'AvgYes':>8}")
    for r in rows:
        cat = (r['category'] or 'Unknown')[:20]
        print(f"  {cat:<20} {r['cnt']:>6} {(r['avg_vol'] or 0):>12,.0f} {(r['avg_24h'] or 0):>10,.0f} {(r['avg_spread'] or 0):>10.4f} {(r['avg_yes'] or 0):>8.3f}")

    # 2. Opening ratio distribution
    print("\n[2] Opening ratio distribution:")
    rows = conn.execute("""
        SELECT opening_scenario, COUNT(*) as cnt,
               AVG(volume) as avg_vol, AVG(spread) as avg_spread
        FROM markets WHERE opening_scenario IS NOT NULL
        GROUP BY opening_scenario ORDER BY cnt DESC
    """).fetchall()
    for r in rows:
        print(f"  {r['opening_scenario']:<15} {r['cnt']:>5} markets | avg_vol=${(r['avg_vol'] or 0):,.0f} | avg_spread={r['avg_spread'] or 0:.4f}")

    # 3. New listings
    print("\n[3] New listings (last 24h) by popularity:")
    rows = conn.execute("""
        SELECT question, yes_price, volume_24hr, liquidity,
               spread, hours_to_close, popularity_score, category
        FROM markets WHERE is_new_listing=1
        ORDER BY popularity_score DESC LIMIT 20
    """).fetchall()
    if not rows:
        print("  (none found — createdAt field may be missing from API)")
    for r in rows:
        q = (r['question'] or '')[:60]
        print(f"  [{r['popularity_score'] or 0:.0f}] {q}")
        print(f"       YES={r['yes_price'] or 0:.3f} | vol24h=${r['volume_24hr'] or 0:,.0f} | spread={r['spread'] or 0:.4f} | closes in {r['hours_to_close'] or 0:.1f}h | {r['category']}")

    # 4. Price drift from opening
    print("\n[4] Biggest price drift from opening:")
    rows = conn.execute("""
        SELECT question, opening_yes_price, yes_price,
               ABS(yes_price - opening_yes_price) as drift, category
        FROM markets
        WHERE opening_yes_price IS NOT NULL AND yes_price IS NOT NULL
        ORDER BY drift DESC LIMIT 10
    """).fetchall()
    for r in rows:
        q = (r['question'] or '')[:55]
        print(f"  drift={r['drift']:.3f} | open={r['opening_yes_price']:.3f} → now={r['yes_price']:.3f} | {q}")

    # 5. Spread vs volume buckets
    print("\n[5] Spread vs volume buckets:")
    rows = conn.execute("""
        SELECT
          CASE WHEN volume > 1000000 THEN '>$1M'
               WHEN volume > 100000  THEN '$100K-1M'
               WHEN volume > 10000   THEN '$10K-100K'
               ELSE '<$10K' END as bucket,
          COUNT(*) as cnt,
          AVG(spread) as avg_spread,
          AVG(liquidity) as avg_liq
        FROM markets WHERE active=1
        GROUP BY bucket
    """).fetchall()
    for r in rows:
        print(f"  {r['bucket']:<14} {r['cnt']:>5} markets | avg_spread={r['avg_spread'] or 0:.4f} | avg_liq=${r['avg_liq'] or 0:,.0f}")

    # 6. Yes+No anomalies
    print("\n[6] Price anomalies (yes+no ≠ 1.0, tolerance >0.05):")
    rows = conn.execute("""
        SELECT question, yes_price, no_price,
               yes_price + no_price as total
        FROM markets
        WHERE yes_price IS NOT NULL AND no_price IS NOT NULL
          AND ABS(yes_price + no_price - 1.0) > 0.05
        ORDER BY ABS(yes_price + no_price - 1.0) DESC
        LIMIT 10
    """).fetchall()
    if not rows:
        print("  None — all prices sum to ~1.0 ✓")
    for r in rows:
        q = (r['question'] or '')[:55]
        print(f"  sum={r['total']:.4f} | yes={r['yes_price']:.3f} no={r['no_price']:.3f} | {q}")

# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------

def print_summary(conn, ts: str, total: int, new: int):
    print("\n" + "="*60)
    print("POLYMARKET FETCH SUMMARY")
    print("="*60)
    print(f"Timestamp : {ts}")
    print(f"Total stored : {total}")
    print(f"New this run : {new}")

    # Category totals
    print("\nMarkets by category:")
    rows = conn.execute("""
        SELECT category, COUNT(*) as cnt, AVG(volume) as avg_vol, AVG(yes_price) as avg_yes
        FROM markets WHERE active=1
        GROUP BY category ORDER BY cnt DESC LIMIT 12
    """).fetchall()
    for r in rows:
        cat = (r['category'] or 'Unknown')[:18]
        print(f"  {cat:<18} {r['cnt']:>5} markets | avg_vol=${(r['avg_vol'] or 0):>10,.0f} | avg_yes={r['avg_yes'] or 0:.3f}")

    # Opening ratio dist
    print("\nOpening ratio distribution:")
    rows = conn.execute("""
        SELECT opening_scenario, COUNT(*) as cnt,
               ROUND(100.0*COUNT()/SUM(COUNT()) OVER (), 1) as pct
        FROM markets WHERE opening_scenario IS NOT NULL
        GROUP BY opening_scenario ORDER BY cnt DESC
    """).fetchall()
    for r in rows:
        bar = "#" * int(r['pct'] / 2)
        print(f"  {r['opening_scenario']:<14} {r['pct']:>5}%  {bar}")

    # Spread summary
    print("\nSpread analysis:")
    rows = conn.execute("""
        SELECT 'ALL' as cat, AVG(spread) as s FROM markets WHERE active=1 AND spread IS NOT NULL
        UNION ALL
        SELECT category, AVG(spread)
        FROM markets WHERE active=1 AND spread IS NOT NULL AND category IS NOT NULL
        GROUP BY category ORDER BY s ASC LIMIT 6
    """).fetchall()
    for r in rows:
        print(f"  {(r['cat'] or '?'):<18} avg_spread = {r['s'] or 0:.5f}")

    # Hot new listings
    print("\n🔥 HOT NEW LISTINGS (score > 50):")
    rows = conn.execute("""
        SELECT question, popularity_score, yes_price, volume_24hr, hours_to_close
        FROM markets WHERE is_new_listing=1 AND popularity_score > 50
        ORDER BY popularity_score DESC LIMIT 10
    """).fetchall()
    if not rows:
        print("  (none — either no new listings or createdAt field unavailable)")
    for r in rows:
        q = (r['question'] or '')[:65]
        print(f"  [{r['popularity_score']:.0f}] {q}")
        print(f"       YES={r['yes_price'] or 0:.3f} | vol24h=${r['volume_24hr'] or 0:,.0f} | closes in {r['hours_to_close'] or 0:.1f}h")

    # Thin markets
    thin = conn.execute("SELECT COUNT(*) FROM markets WHERE volume < 1000 AND active=1").fetchone()[0]
    print(f"\n⚠️  Thin markets (vol<$1000): {thin} — skip for trading")

# ---------------------------------------------------------------------------
# Main fetch loop
# ---------------------------------------------------------------------------

def main():
    conn = get_db()
    ts = now_iso()
    total_new = 0

    # ---- Step 1: Tags ----
    print("[1/5] Fetching tags...")
    tags_data = fetch("/tags") or []
    tags_map = {}
    if isinstance(tags_data, list):
        for t in tags_data:
            if isinstance(t, dict):
                tid = str(t.get("id") or "")
                label = t.get("label") or t.get("slug") or ""
                if tid:
                    tags_map[tid] = label
    print(f"      {len(tags_map)} tags loaded: {', '.join(list(tags_map.values())[:10])}{'...' if len(tags_map)>10 else ''}")

    # ---- Step 2: New listings ----
    print("[2/5] Fetching new listings (sorted by start_date)...")
    new_listings = fetch_paginated("/markets", {
        "active": "true", "limit": 100,
        "order": "start_date", "ascending": "false"
    }, max_pages=3)
    print(f"      {len(new_listings)} markets fetched")
    # Peek at first raw record
    if new_listings:
        first = new_listings[0]
        print(f"\n  [RAW FIELD SAMPLE — first market]")
        for k, v in first.items():
            vstr = str(v)
            if len(vstr) > 80:
                vstr = vstr[:80] + "..."
            print(f"    {k:<25} = {vstr!r}")

    rows = [parse_market(m, tags_map, ts) for m in new_listings]
    n = store_markets(conn, rows)
    total_new += n
    print(f"      {n} new records inserted")

    # ---- Step 3: High volume ----
    print("[3/5] Fetching high-volume markets...")
    hv = fetch_paginated("/markets", {
        "active": "true", "limit": 100,
        "order": "volume_24hr", "ascending": "false"
    }, max_pages=50)
    print(f"      {len(hv)} markets fetched")
    rows = [parse_market(m, tags_map, ts) for m in hv]
    n = store_markets(conn, rows)
    total_new += n
    print(f"      {n} new records inserted")

    # ---- Step 4: By category (all tags, no cap) ----
    print(f"[4/5] Fetching by category tag ({len(tags_map)} tags)...")
    cat_new = 0
    for tid, label in tags_map.items():
        cat_data = fetch_paginated("/markets", {
            "active": "true", "limit": 100, "tag_id": tid
        }, max_pages=2)
        rows = [parse_market(m, tags_map, ts) for m in cat_data]
        n = store_markets(conn, rows)
        cat_new += n
        print(f"      [{label:<15}] {len(cat_data):>4} markets | {n} new")
    total_new += cat_new

    # ---- Step 5: Prune + final totals ----
    prune_snapshots(conn)
    total_stored = conn.execute("SELECT COUNT(*) FROM markets").fetchone()[0]
    print(f"\n[5/5] Total in DB: {total_stored} | New this run: {total_new}")

    # Log
    conn.execute(
        "INSERT INTO fetch_log (fetch_timestamp, endpoint, markets_fetched, new_markets, errors) VALUES (?,?,?,?,?)",
        (ts, "multi", total_stored, total_new, None)
    )
    conn.commit()

    # Summary + analysis
    print_summary(conn, ts, total_stored, total_new)
    run_analysis(conn)
    conn.close()
    print(f"\nDB saved → {DB_PATH}")

if __name__ == "__main__":
    main()
