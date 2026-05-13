#!/usr/bin/env python3
"""
Polymarket Live Dashboard
─────────────────────────
python3 dashboard.py  →  http://localhost:8000
"""

import ast, asyncio, json, re, sqlite3, time as _time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

import httpx, uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse

try:
    import orderflow_engine
    ORDERFLOW_AVAILABLE = True
except ImportError:
    orderflow_engine = None  # type: ignore
    ORDERFLOW_AVAILABLE = False

# ── Config ────────────────────────────────────────────────────────────────────
DB_PATH  = Path("polymarket_research.db")
API_BASE = "https://gamma-api.polymarket.com"
INTERVAL = 30     # seconds between fetches
PORT     = 8000

# ── Schema ────────────────────────────────────────────────────────────────────
DDL = """
CREATE TABLE IF NOT EXISTS markets (
  id                TEXT PRIMARY KEY,
  question          TEXT,
  slug              TEXT,
  condition_id      TEXT,
  yes_token_id      TEXT,
  no_token_id       TEXT,
  yes_price         REAL,
  no_price          REAL,
  last_trade_price  REAL,
  best_bid          REAL,
  best_ask          REAL,
  spread            REAL,
  midpoint          REAL,
  opening_yes_price REAL,
  opening_no_price  REAL,
  opening_scenario  TEXT,
  volume            REAL,
  volume_24hr       REAL,
  volume_1wk        REAL,
  volume_1mo        REAL,
  liquidity         REAL,
  open_interest     REAL,
  start_date        TEXT,
  end_date          TEXT,
  created_at        TEXT,
  updated_at        TEXT,
  hours_to_close    REAL,
  active            INTEGER,
  closed            INTEGER,
  category          TEXT,
  tags_json         TEXT,
  event_id          TEXT,
  event_title       TEXT,
  one_week_change   REAL,
  competitive       REAL,
  resolution        TEXT,
  resolution_source TEXT,
  popularity_score  REAL,
  is_new_listing    INTEGER DEFAULT 0,
  fetch_ts          TEXT,
  description       TEXT,
  neg_risk          INTEGER DEFAULT 0,
  enable_order_book INTEGER DEFAULT 1,
  volatile_score    REAL DEFAULT 0,
  group_item_title  TEXT,
  price_24h_ago     REAL
);
CREATE INDEX IF NOT EXISTS ix_cat     ON markets(category);
CREATE INDEX IF NOT EXISTS ix_vol     ON markets(volume_24hr DESC);
CREATE INDEX IF NOT EXISTS ix_new     ON markets(is_new_listing);
CREATE INDEX IF NOT EXISTS ix_ends    ON markets(end_date);
CREATE INDEX IF NOT EXISTS ix_vscore  ON markets(volatile_score DESC);
"""

NEW_COLS = {
    "volume_1wk":        "REAL",
    "volume_1mo":        "REAL",
    "one_week_change":   "REAL",
    "competitive":       "REAL",
    "opening_yes_price": "REAL",
    "opening_no_price":  "REAL",
    "is_new_listing":    "INTEGER DEFAULT 0",
    "description":       "TEXT",
    "neg_risk":          "INTEGER DEFAULT 0",
    "enable_order_book": "INTEGER DEFAULT 1",
    "volatile_score":    "REAL DEFAULT 0",
    "group_item_title":  "TEXT",
    "price_24h_ago":     "REAL",
}

def open_db() -> sqlite3.Connection:
    c = sqlite3.connect(DB_PATH, check_same_thread=False)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA journal_mode=WAL")
    c.executescript(DDL)
    # migrate existing DB
    existing = {r[1] for r in c.execute("PRAGMA table_info(markets)")}
    for col, typ in NEW_COLS.items():
        if col not in existing:
            try: c.execute(f"ALTER TABLE markets ADD COLUMN {col} {typ}")
            except Exception: pass
    c.commit()
    return c

_db: Optional[sqlite3.Connection] = None
def db() -> sqlite3.Connection:
    global _db
    if _db is None:
        _db = open_db()
    return _db

# ── Category inference ────────────────────────────────────────────────────────
CATS = [
    ("Politics",      r"election|president|senate|congress|vote|democrat|republican|trump|biden|harris|parliament|governor|prime minister|mayoralty|referendum|ballot|caucus|delegate|impeach|polling|approval rating|legislation|midterm"),
    ("Crypto",        r"\bbtc\b|bitcoin|\beth\b|ethereum|\bcrypto\b|blockchain|defi|solana|\bnft\b|altcoin|coinbase|binance|doge|dogecoin|\bxrp\b|ripple|cardano|avalanche|polygon|chainlink|uniswap|stablecoin|memecoin|\bweb3\b|tether|\bbnb\b|pepe|shib"),
    ("Sports",        r"\bnba\b|\bnfl\b|\bnhl\b|\bmlb\b|\bwnba\b|soccer|football|tennis|golf|olympic|world cup|championship|league|tournament|super bowl|ncaa|ufc|boxing|formula 1|\bf1\b|wimbledon|masters|playoff|draft|\bmvp\b|stanley cup|premier league|fifa|euros|champions league|mma|cricket|rugby|cycling|marathon|triathlon"),
    ("Geopolitics",   r"war|ukraine|russia|\bchina\b|taiwan|nato|military|ceasefire|invasion|sanction|middle east|israel|iran|nuclear|missile|troops|conflict|peace treaty|diplomacy|embargo|coup|north korea|hamas|hezbollah|pakistan|india|border"),
    ("AI & Tech",     r"\bai\b|openai|\bgpt\b|\bllm\b|artificial intelligence|chatgpt|claude|anthropic|\bnvidia\b|microsoft|apple|google|meta|tech|deepmind|gemini|grok|autonomous|robot|semiconductor|chip|quantum|spacex|tesla|\bagi\b|self.driving|data center|cloud"),
    ("Entertainment", r"oscar|grammy|emmy|movie|film|album|celebrity|taylor swift|rihanna|kanye|gta|netflix|award|box office|spotify|billboard|superhero|marvel|disney|streaming|box office|tour|concert|reality tv|youtube|tiktok|twitch"),
    ("Finance",       r"\bfed\b|interest rate|inflation|\bgdp\b|stock market|s&p|nasdaq|recession|economy|earnings|ipo|dow jones|\bcpi\b|unemployment|treasury|yield|bond|oil price|gold price|silver|commodity|hedge fund|private equity|venture capital|tariff|trade deficit|budget"),
    ("Weather",       r"hurricane|typhoon|cyclone|tornado|earthquake|flood|wildfire|fire season|weather|climate|temperature|snowstorm|blizzard|el ni.o|la ni.a|monsoon|tsunami|eruption|volcano|landslide|drought|heat wave|polar vortex|named storm|cat[- ][0-9]|atlantic season|pacific season|tropical storm|atmospheric river"),
    ("Science",       r"\bnasa\b|space|rocket|launch|satellite|moon|mars|asteroid|orbit|\bfda\b|vaccine|drug approval|clinical trial|pandemic|covid|virus|genome|crispr|gene|cancer|alzheimer|particle|physics|telescope|james webb|nuclear fusion|solar"),
    ("Macro",         r"gdp growth|rate cut|rate hike|federal reserve|ecb|bank of england|quantitative|fiscal stimulus|debt ceiling|sovereign|imf|world bank|currency|forex|\busd\b|\beur\b|\bgbp\b|\bjpy\b|exchange rate|trade war|supply chain|manufacturing output|jobs report|payroll|retail sales|housing market|mortgage rate"),
]

def infer_cat(question: str, ev_title: str = "") -> str:
    text = f"{question} {ev_title}".lower()
    for cat, pat in CATS:
        if re.search(pat, text):
            return cat
    return "Other"

# ── Helpers ───────────────────────────────────────────────────────────────────
def sf(v, default=None):
    if v is None: return default
    try: return float(v)
    except: return default

def hours_until(iso: Optional[str]) -> Optional[float]:
    if not iso: return None
    try:
        end = datetime.fromisoformat(iso.replace("Z", "+00:00"))
        return (end - datetime.now(timezone.utc)).total_seconds() / 3600
    except: return None

def activation_metrics(m: dict) -> dict:
    """Vol-concentration-based activation state for one market."""
    vol    = m.get("volume") or 0
    vol24  = m.get("volume_24hr") or 0
    vol7d  = m.get("volume_1wk") or 0
    h_cls  = m.get("hours_to_close")
    if vol <= 0:
        return {"state": "no-data", "conc_24h": 0.0, "conc_7d": 0.0}
    c24 = round(vol24 / vol, 4)
    c7d = round(vol7d  / vol, 4) if vol7d else 0.0
    if c24 > 0.50:
        state = "peak"
    elif c24 > 0.20:
        state = "active"
    elif c7d > 0.50:
        state = "warming"
    elif c24 < 0.03 and (h_cls or 9999) > 168:
        state = "dormant"
    else:
        state = "steady"
    return {"state": state, "conc_24h": c24, "conc_7d": c7d}

def compute_category_activation(markets: list[dict]) -> list[dict]:
    """
    Per-category: how many hours before resolution does active trading
    typically begin?  Derived from vol concentration + hours_to_close.
    """
    by_cat: dict[str, list] = {}
    for m in markets:
        if not m.get("active"): continue
        cat = m.get("category") or "Other"
        act = activation_metrics(m)
        by_cat.setdefault(cat, []).append({
            **act,
            "h_close": m.get("hours_to_close"),
            "vol_24h": m.get("volume_24hr") or 0,
        })

    result = []
    for cat, items in sorted(by_cat.items()):
        total = len(items)
        hot   = [x for x in items if x["state"] in ("peak", "active")]
        warm  = [x for x in items if x["state"] == "warming"]
        hot_h  = [x["h_close"] for x in hot  if x.get("h_close") and x["h_close"] > 0]
        warm_h = [x["h_close"] for x in warm if x.get("h_close") and x["h_close"] > 0]
        avg_conc = round(sum(x["conc_24h"] for x in items) / total, 4) if total else 0
        avg_h_hot  = round(sum(hot_h)  / len(hot_h),  1) if hot_h  else None
        avg_h_warm = round(sum(warm_h) / len(warm_h), 1) if warm_h else None
        bid_start_h = avg_h_hot if avg_h_hot is not None else avg_h_warm
        result.append({
            "category":     cat,
            "total":        total,
            "peak":         sum(1 for x in items if x["state"] == "peak"),
            "active":       sum(1 for x in items if x["state"] == "active"),
            "warming":      sum(1 for x in items if x["state"] == "warming"),
            "steady":       sum(1 for x in items if x["state"] == "steady"),
            "dormant":      sum(1 for x in items if x["state"] == "dormant"),
            "avg_conc_24h": avg_conc,
            "bid_start_h":  bid_start_h,
            "avg_h_hot":    avg_h_hot,
            "avg_h_warm":   avg_h_warm,
        })

    result.sort(key=lambda x: -x["total"])
    return result

def opening_bucket(p: Optional[float]) -> Optional[str]:
    if p is None: return None
    if p > 0.95 or p < 0.05: return "near_certain"
    if (0.80 <= p) or (p <= 0.20):  return "90/10"
    if (0.60 <= p) or (p <= 0.40):  return "70/30"
    if 0.45 <= p <= 0.55:           return "50/50"
    return "other"

def parse_ev(raw) -> dict:
    if not raw: return {}
    if isinstance(raw, list):   ev = raw[0] if raw else {}
    elif isinstance(raw, dict): ev = raw
    elif isinstance(raw, str):
        for fn in (json.loads, ast.literal_eval):
            try:
                parsed = fn(raw)
                ev = parsed[0] if isinstance(parsed, list) else parsed
                break
            except: ev = {}
    else: ev = {}
    return ev if isinstance(ev, dict) else {}

def compute_volatile_score(yes_p, h_close, vol, vol24, spread, comp) -> float:
    """0-100 score: how volatile/tradeable this market is right now."""
    s = 0.0
    if yes_p is not None:
        s += (1 - abs(yes_p - 0.5) * 2) * 25   # near 50/50 = max 25 pts
    if h_close is not None and h_close > 0:
        if h_close < 6:    s += 35
        elif h_close < 24:  s += 28
        elif h_close < 72:  s += 18
        elif h_close < 168: s += 10
        elif h_close < 336: s +=  5
    if vol and vol24:
        s += min((vol24 / vol) * 20, 20)        # recent vol concentration
    if spread is not None:
        s += max(0, (0.08 - spread) * 150)      # tighter spread = more tradeable
    if comp and comp > 0.9:
        s += 10
    return min(round(s, 1), 100)

def parse_market(m: dict, ts: str) -> dict:
    clob = m.get("clobTokenIds") or []
    if isinstance(clob, str):
        try: clob = json.loads(clob)
        except: clob = []
    yes_tok = clob[0] if len(clob) > 0 else None
    no_tok  = clob[1] if len(clob) > 1 else None

    op = m.get("outcomePrices") or []
    if isinstance(op, str):
        try: op = json.loads(op)
        except: op = []
    yes_p = sf(op[0]) if len(op) > 0 else None
    no_p  = sf(op[1]) if len(op) > 1 else None

    bid    = sf(m.get("bestBid"))
    ask    = sf(m.get("bestAsk"))
    spread = sf(m.get("spread")) or (round(ask - bid, 6) if bid is not None and ask is not None else None)
    mid    = round((ask + bid) / 2, 6) if bid is not None and ask is not None else None

    ev       = parse_ev(m.get("events") or m.get("event"))
    ev_title = ev.get("title") or ev.get("slug") or ""
    ev_id    = str(ev.get("id") or "")
    ev_cat   = (ev.get("category") or "").strip()

    question = m.get("question") or m.get("title") or ""
    category = ev_cat or infer_cat(question, ev_title)

    tags = m.get("tags") or []
    if isinstance(tags, str):
        try: tags = json.loads(tags)
        except: tags = []

    end_date = m.get("endDate")
    h_close  = hours_until(end_date)
    vol24    = sf(m.get("volume24hr") or m.get("volume_24hr"), 0.0)
    liq      = sf(m.get("liquidity"), 0.0)

    # popularity score
    score = 0
    cl = category.lower()
    for k, v in [("politics",30),("geopolitics",22),("crypto",20),("sports",18),
                 ("ai",15),("finance",10),("entertainment",8)]:
        if k in cl: score += v; break
    if vol24 > 50000:   score += 25
    elif vol24 > 10000: score += 18
    elif vol24 > 1000:  score += 10
    elif vol24 > 100:   score += 4
    if liq > 10000:     score += 15
    elif liq > 1000:    score += 8
    if h_close:
        d = h_close / 24
        if d < 1:        score -= 10
        elif d <= 7:     score += 8
        elif d <= 30:    score += 15
        else:            score += 5
    if yes_p is not None and abs(yes_p - 0.5) > 0.3: score += 10

    comp = sf(m.get("competitive"))
    vol_total = sf(m.get("volume") or m.get("volumeClob"))
    vol_1wk   = sf(m.get("volume1wk") or m.get("volume1wkClob"))
    vol_1mo   = sf(m.get("volume1mo") or m.get("volume1moClob"))

    return {
        "id":               str(m.get("id") or ""),
        "question":         question,
        "slug":             m.get("slug"),
        "condition_id":     m.get("conditionId"),
        "yes_token_id":     yes_tok,
        "no_token_id":      no_tok,
        "yes_price":        yes_p,
        "no_price":         no_p,
        "last_trade_price": sf(m.get("lastTradePrice")),
        "best_bid":         bid,
        "best_ask":         ask,
        "spread":           spread,
        "midpoint":         mid,
        "opening_scenario": opening_bucket(yes_p),
        "volume":           vol_total,
        "volume_24hr":      vol24,
        "volume_1wk":       vol_1wk,
        "volume_1mo":       vol_1mo,
        "liquidity":        liq,
        "open_interest":    sf(m.get("openInterest")),
        "start_date":       m.get("startDate"),
        "end_date":         end_date,
        "created_at":       m.get("createdAt"),
        "updated_at":       m.get("updatedAt"),
        "hours_to_close":   h_close,
        "active":           int(bool(m.get("active"))),
        "closed":           int(bool(m.get("closed"))),
        "category":         category,
        "tags_json":        json.dumps(tags),
        "event_id":         ev_id,
        "event_title":      ev_title,
        "one_week_change":  sf(m.get("oneWeekPriceChange")),
        "competitive":      comp,
        "resolution":       m.get("resolution"),
        "resolution_source":m.get("resolutionSource"),
        "popularity_score": min(max(score, 0), 100),
        "is_new_listing":   0,
        "fetch_ts":         ts,
        "description":      (m.get("description") or "")[:2000],
        "neg_risk":         int(bool(m.get("negRisk"))),
        "enable_order_book":int(bool(m.get("enableOrderBook", True))),
        "volatile_score":   compute_volatile_score(yes_p, h_close, vol_total, vol24, spread, comp),
        "group_item_title": m.get("groupItemTitle") or m.get("groupItemTagTitle") or "",
    }

# ── WebSocket Manager ─────────────────────────────────────────────────────────
class WSManager:
    def __init__(self):
        self._clients: set[WebSocket] = set()

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self._clients.add(ws)

    def disconnect(self, ws: WebSocket):
        self._clients.discard(ws)

    async def send_one(self, ws: WebSocket, data: dict):
        try: await ws.send_text(json.dumps(data, default=str))
        except Exception: self.disconnect(ws)

    async def broadcast(self, data: dict):
        if not self._clients: return
        msg = json.dumps(data, default=str)
        dead: set = set()
        for ws in list(self._clients):
            try: await ws.send_text(msg)
            except Exception: dead.add(ws)
        self._clients -= dead

mgr = WSManager()

# ── In-memory cache ───────────────────────────────────────────────────────────
_cache:         dict[str, dict] = {}
_history_cache: dict[str, dict] = {}   # token_id → {data, ts}
HISTORY_TTL  = 60    # seconds before history re-fetch
CLOB_BASE    = "https://clob.polymarket.com"

# ── Stats ─────────────────────────────────────────────────────────────────────
def compute_stats(markets: list[dict]) -> dict:
    active = [m for m in markets if m.get("active")]
    spreads = [m["spread"] for m in active if m.get("spread") is not None]
    by_cat: dict[str, int] = {}
    for m in active:
        c = m.get("category") or "Other"
        by_cat[c] = by_cat.get(c, 0) + 1
    # Count markets whose true opening price has been fetched from CLOB
    # (opening differs from current, OR we've confirmed it opened at the same price)
    opening_done = sum(
        1 for m in active
        if m.get("opening_yes_price") is not None
        and abs((m["opening_yes_price"] or 0) - (m.get("yes_price") or 0)) > 0.0001
    )
    # Most drift in last 24h
    movers = [m for m in active if m.get("price_24h_ago") is not None]
    top_movers = sorted(movers, key=lambda m: abs((m["yes_price"] or 0) - (m["price_24h_ago"] or 0)), reverse=True)[:5]
    
    return {
        "total":          len(markets),
        "active":         len(active),
        "vol_24h":        sum(m.get("volume_24hr") or 0 for m in active),
        "avg_spread":     round(sum(spreads) / len(spreads), 5) if spreads else 0,
        "new_listings":   sum(1 for m in active if m.get("is_new_listing")),
        "by_category":    sorted(by_cat.items(), key=lambda x: -x[1]),
        "opening_done":   opening_done,
        "opening_verified": _opening_verified,
        "top_movers":     [{"q": m["question"][:40], "d": round(((m["yes_price"] or 0) - (m["price_24h_ago"] or 0)) * 100, 1)} for m in top_movers]
    }

# ── Price history helpers ─────────────────────────────────────────────────────

def smart_history_params(start_iso: Optional[str]) -> dict:
    """
    Pick the right CLOB interval+fidelity based on market age so that:
      - Very new markets  (<24 h) → hourly from today
      - Recent markets    (1–7 d) → hourly from the last week (covers full life)
      - Medium markets    (7–30d) → 4-hour intervals for last month
      - Old markets       (>30 d) → daily from launch (max retention)
    Also returns two keys used to build the timeline: human label + description.
    """
    defaults = {
        "interval": "max", "fidelity": 1440,
        "label": "daily", "desc": "Daily since launch",
    }
    if not start_iso:
        return defaults
    try:
        start   = datetime.fromisoformat(start_iso.replace("Z", "+00:00"))
        age_h   = (datetime.now(timezone.utc) - start).total_seconds() / 3600
    except Exception:
        return defaults

    if age_h < 24:
        return {"interval": "1d",  "fidelity": 60,   "label": "1-hour",  "desc": "Hourly (launched today)"}
    if age_h < 168:
        return {"interval": "1w",  "fidelity": 60,   "label": "1-hour",  "desc": "Hourly for past week"}
    if age_h < 720:
        return {"interval": "1m",  "fidelity": 240,  "label": "4-hour",  "desc": "4-hour intervals"}
    return         {"interval": "max", "fidelity": 1440, "label": "daily",   "desc": "Daily since launch"}

def build_timeline(history: list[dict], max_rows: int = 24) -> list[dict]:
    """
    Smart-sample a raw price array into a readable timeline table.
    Always keeps: first (launch), last (current), global peak, global trough.
    Fills remaining slots with evenly-spaced points.
    Each point gets a human 'rel' label (e.g. '3h ago', 'Apr 21').
    """
    if not history:
        return []

    n = len(history)
    prices = [h["p"] for h in history]
    peak_i   = prices.index(max(prices))
    trough_i = prices.index(min(prices))

    if n <= max_rows:
        pinned = set(range(n))
    else:
        pinned = {0, n - 1, peak_i, trough_i}
        step   = (n - 1) / (max_rows - len(pinned))
        x      = step
        while len(pinned) < max_rows and x < n:
            pinned.add(min(int(round(x)), n - 1))
            x += step

    now_ts = _time.time()
    result = []
    for idx in sorted(pinned):
        h      = history[idx]
        age_s  = now_ts - h["t"]
        age_h  = age_s / 3600

        if age_h < 1:
            rel = f"{int(age_s/60)}m ago"
        elif age_h < 24:
            rel = f"{age_h:.1f}h ago"
        elif age_h < 168:
            rel = f"{int(age_h/24)}d ago"
        else:
            rel = datetime.fromtimestamp(h["t"], tz=timezone.utc).strftime("%b %-d")

        note = ""
        if idx == 0:         note = "launch"
        elif idx == peak_i:  note = "peak"
        elif idx == trough_i:note = "trough"
        if idx == n - 1:     note = "current" if note == "" else note + "+current"

        result.append({"t": h["t"], "p": h["p"], "rel": rel, "note": note, "idx": idx})

    return result

# ── Fetch strategy: 20 concurrent slices ─────────────────────────────────────
FETCH_TASKS = [
    # Volume 24h — top 4 pages (most active right now)
    {"active":"true","limit":100,"order":"volume_24hr","ascending":"false","offset":0},
    {"active":"true","limit":100,"order":"volume_24hr","ascending":"false","offset":100},
    {"active":"true","limit":100,"order":"volume_24hr","ascending":"false","offset":200},
    {"active":"true","limit":100,"order":"volume_24hr","ascending":"false","offset":300},
    # Total volume — top 3 pages
    {"active":"true","limit":100,"order":"volume","ascending":"false","offset":0},
    {"active":"true","limit":100,"order":"volume","ascending":"false","offset":100},
    {"active":"true","limit":100,"order":"volume","ascending":"false","offset":200},
    # Liquidity — 2 pages
    {"active":"true","limit":100,"order":"liquidity","ascending":"false","offset":0},
    {"active":"true","limit":100,"order":"liquidity","ascending":"false","offset":100},
    # Newest listings — 2 pages (catch new markets)
    {"active":"true","limit":100,"order":"start_date","ascending":"false","offset":0},
    {"active":"true","limit":100,"order":"start_date","ascending":"false","offset":100},
    # CLOSING SOONEST = highest volatility (price swings in final hours) — 5 pages
    {"active":"true","limit":100,"order":"end_date","ascending":"true","offset":0},
    {"active":"true","limit":100,"order":"end_date","ascending":"true","offset":100},
    {"active":"true","limit":100,"order":"end_date","ascending":"true","offset":200},
    {"active":"true","limit":100,"order":"end_date","ascending":"true","offset":300},
    {"active":"true","limit":100,"order":"end_date","ascending":"true","offset":400},
    # Competitive (near 50/50) — volatile by price proximity — 2 pages
    {"active":"true","limit":100,"order":"competitive","ascending":"false","offset":0},
    {"active":"true","limit":100,"order":"competitive","ascending":"false","offset":100},
    # Open interest — 1 page
    {"active":"true","limit":100,"order":"open_interest","ascending":"false","offset":0},
    # 1-week volume — catches categories with long soak times (weather, slow politics)
    {"active":"true","limit":100,"order":"volume1wk","ascending":"false","offset":0},
]

# ── Fetch ─────────────────────────────────────────────────────────────────────
async def fetch_page(client: httpx.AsyncClient, params: dict) -> list[dict]:
    out: list[dict] = []
    limit  = int(params.get("limit", 100))
    offset = 0
    for _ in range(5):
        try:
            r = await client.get(f"{API_BASE}/markets",
                                 params={**params, "offset": offset}, timeout=15)
            r.raise_for_status()
            d = r.json()
            batch = d if isinstance(d, list) else (d.get("markets") or d.get("data") or [])
            out.extend(batch)
            if len(batch) < limit: break
            offset += limit
            await asyncio.sleep(0.04)
        except Exception as e:
            print(f"  [fetch error] {e}")
            break
    return out

UPSERT_SQL = """
INSERT INTO markets (
  id, question, slug, condition_id,
  yes_token_id, no_token_id,
  yes_price, no_price, last_trade_price,
  best_bid, best_ask, spread, midpoint,
  opening_yes_price, opening_no_price, opening_scenario,
  volume, volume_24hr, volume_1wk, volume_1mo,
  liquidity, open_interest,
  start_date, end_date, created_at, updated_at, hours_to_close,
  active, closed, category, tags_json,
  event_id, event_title,
  one_week_change, competitive,
  resolution, resolution_source,
  popularity_score, is_new_listing, fetch_ts,
  description, neg_risk, enable_order_book, volatile_score, group_item_title, price_24h_ago
) VALUES (
  :id, :question, :slug, :condition_id,
  :yes_token_id, :no_token_id,
  :yes_price, :no_price, :last_trade_price,
  :best_bid, :best_ask, :spread, :midpoint,
  :yes_price, :no_price, :opening_scenario,
  :volume, :volume_24hr, :volume_1wk, :volume_1mo,
  :liquidity, :open_interest,
  :start_date, :end_date, :created_at, :updated_at, :hours_to_close,
  :active, :closed, :category, :tags_json,
  :event_id, :event_title,
  :one_week_change, :competitive,
  :resolution, :resolution_source,
  :popularity_score, :is_new_listing, :fetch_ts,
  :description, :neg_risk, :enable_order_book, :volatile_score, :group_item_title, :price_24h_ago
)
ON CONFLICT(id) DO UPDATE SET
  question          = excluded.question,
  yes_price         = excluded.yes_price,
  no_price          = excluded.no_price,
  last_trade_price  = excluded.last_trade_price,
  best_bid          = excluded.best_bid,
  best_ask          = excluded.best_ask,
  spread            = excluded.spread,
  midpoint          = excluded.midpoint,
  opening_yes_price = COALESCE(markets.opening_yes_price, excluded.yes_price),
  opening_no_price  = COALESCE(markets.opening_no_price,  excluded.no_price),
  opening_scenario  = COALESCE(markets.opening_scenario,  excluded.opening_scenario),
  volume            = excluded.volume,
  volume_24hr       = excluded.volume_24hr,
  volume_1wk        = excluded.volume_1wk,
  volume_1mo        = excluded.volume_1mo,
  liquidity         = excluded.liquidity,
  hours_to_close    = excluded.hours_to_close,
  active            = excluded.active,
  closed            = excluded.closed,
  category          = COALESCE(excluded.category, markets.category),
  one_week_change   = excluded.one_week_change,
  competitive       = excluded.competitive,
  resolution        = excluded.resolution,
  popularity_score  = excluded.popularity_score,
  volatile_score    = excluded.volatile_score,
  description       = COALESCE(excluded.description, markets.description),
  neg_risk          = excluded.neg_risk,
  enable_order_book = excluded.enable_order_book,
  group_item_title  = COALESCE(excluded.group_item_title, markets.group_item_title),
  is_new_listing    = excluded.is_new_listing,
  price_24h_ago     = COALESCE(markets.price_24h_ago, excluded.price_24h_ago),
  fetch_ts          = excluded.fetch_ts
"""

async def run_fetch() -> tuple[list[dict], int]:
    ts  = datetime.now(timezone.utc).isoformat()
    cur = db().cursor()
    changed: list[dict] = []
    new_count = 0
    sem = asyncio.Semaphore(8)

    async def fetch_one_page(client: httpx.AsyncClient, params: dict) -> list[dict]:
        async with sem:
            try:
                r = await client.get(f"{API_BASE}/markets", params=params, timeout=20)
                r.raise_for_status()
                d = r.json()
                return d if isinstance(d, list) else (d.get("markets") or d.get("data") or [])
            except Exception as e:
                print(f"  [fetch] {params.get('order','?')}@{params.get('offset',0)}: {e}")
                return []

    async with httpx.AsyncClient(headers={"Accept": "application/json"}) as client:
        batches = await asyncio.gather(*[fetch_one_page(client, p) for p in FETCH_TASKS])

    seen: dict[str, dict] = {}
    for batch in batches:
        for m in batch:
            mid = str(m.get("id") or "")
            if mid: seen[mid] = m

    print(f"[fetch] {len(seen)} unique markets from {len(FETCH_TASKS)} tasks")

    for mid, raw in seen.items():
        row = parse_market(raw, ts)
        if not row["id"]: continue

        existing = cur.execute(
            "SELECT yes_price, volume_24hr, opening_yes_price, price_24h_ago FROM markets WHERE id=?",
            (row["id"],)
        ).fetchone()

        if not existing:
            row["is_new_listing"] = 1
            row["price_24h_ago"] = row["yes_price"] # new listing: start of 24h is now
            new_count += 1
            changed.append(row)
        else:
            row["is_new_listing"] = 0
            row["price_24h_ago"] = existing["price_24h_ago"]
            prev_yes = existing["yes_price"]
            prev_vol = existing["volume_24hr"] or 0
            price_moved = (
                prev_yes is None and row["yes_price"] is not None
            ) or (
                row["yes_price"] is not None
                and abs((row["yes_price"] or 0) - (prev_yes or 0)) > 0.0001
            )
            vol_moved = abs((row.get("volume_24hr") or 0) - prev_vol) > 0.5
            if price_moved or vol_moved:
                changed.append(row)

        cur.execute(UPSERT_SQL, row)
        _cache[row["id"]] = row

    db().commit()
    return changed, new_count

# ── Background task: live price updates ──────────────────────────────────────
async def bg_fetch():
    await asyncio.sleep(1)
    while True:
        t = datetime.now().strftime("%H:%M:%S")
        try:
            changed, new = await run_fetch()
            stats = compute_stats(list(_cache.values()))
            await mgr.broadcast({
                "type":    "update",
                "changed": changed,
                "stats":   stats,
                "ts":      datetime.now(timezone.utc).isoformat(),
                "new":     new,
                "total":   len(_cache),
            })
            print(f"[{t}] cache={len(_cache)} changed={len(changed)} new={new} clients={len(mgr._clients)}")
        except Exception as e:
            print(f"[{t}] fetch error: {e}")
        await asyncio.sleep(INTERVAL)

# ── Background task: populate TRUE opening prices (concurrent, fast) ──────────
# Track how many markets have been verified this session
_opening_verified: int = 0

async def bg_opening_prices():
    """
    Fetches true opening prices from CLOB for all markets concurrently.
    Uses Semaphore(20) so we run 20 parallel requests — 300 markets in ~5s.
    Broadcasts batches of 15 as they resolve so the table updates in real-time.
    """
    global _opening_verified
    await asyncio.sleep(5)
    conn = db()

    while True:
        targets = [
            m for m in _cache.values()
            if m.get("yes_token_id")
            and (
                m.get("opening_yes_price") is None
                or abs((m.get("opening_yes_price") or 0) - (m.get("yes_price") or 0)) < 0.0001
            )
        ]

        if not targets:
            await asyncio.sleep(600)
            continue

        n = len(targets)
        print(f"[opening] fetching true open prices for {n} markets (concurrency=20)…")
        _opening_verified = 0

        sem      = asyncio.Semaphore(20)
        batch:   list[dict] = []
        db_rows: list[tuple] = []
        lock     = asyncio.Lock()

        async def fetch_one(client: httpx.AsyncClient, m: dict):
            global _opening_verified
            async with sem:
                mid = m["id"]
                tid = m["yes_token_id"]
                try:
                    r = await client.get(
                        f"{CLOB_BASE}/prices-history",
                        params={"market": tid, "interval": "max", "fidelity": 1440},
                        timeout=12,
                    )
                    r.raise_for_status()
                    history = r.json().get("history") or []
                except Exception:
                    history = []

                async with lock:
                    _opening_verified += 1

                    if history:
                        true_open = float(history[0]["p"])
                        scenario  = opening_bucket(true_open)
                        _cache[mid]["opening_yes_price"] = true_open
                        _cache[mid]["opening_scenario"]  = scenario
                        db_rows.append((true_open, scenario, mid))
                        batch.append({
                            "id":               mid,
                            "opening_yes_price": true_open,
                            "opening_scenario":  scenario,
                        })

                    # Flush every 15 resolved items
                    if len(batch) >= 15:
                        flush = batch.copy();  batch.clear()
                        await mgr.broadcast({
                            "type":    "update",
                            "changed": flush,
                            "stats":   compute_stats(list(_cache.values())),
                            "ts":      datetime.now(timezone.utc).isoformat(),
                            "new": 0,  "total": len(_cache),
                            "opening_verified": _opening_verified,
                            "opening_total":    n,
                        })

        async with httpx.AsyncClient(headers={"Accept": "application/json"}) as client:
            await asyncio.gather(*[fetch_one(client, m) for m in targets])

        # Final flush for any remaining
        if batch:
            await mgr.broadcast({
                "type":    "update",
                "changed": batch,
                "stats":   compute_stats(list(_cache.values())),
                "ts":      datetime.now(timezone.utc).isoformat(),
                "new": 0,  "total": len(_cache),
                "opening_verified": _opening_verified,
                "opening_total":    n,
            })

        if db_rows:
            conn.executemany(
                "UPDATE markets SET opening_yes_price=?, opening_scenario=? WHERE id=?",
                db_rows,
            )
            conn.commit()
            print(f"[opening] done — {len(db_rows)}/{n} updated")

        await asyncio.sleep(600)
    
# ── Signals helpers ───────────────────────────────────────────────────────────
def get_top_signals(conn: sqlite3.Connection, limit: int = 5) -> list[dict]:
    """Read latest top-signals batch written by pipeline.py aggregator.
    Handles both legacy list payload and new {signals, health} envelope."""
    try:
        row = conn.execute(
            "SELECT payload FROM top_signals ORDER BY rowid DESC LIMIT 1"
        ).fetchone()
        if not row:
            return []
        payload = json.loads(row["payload"])
        # New format: {"signals": [...], "health": {...}}
        if isinstance(payload, dict) and "signals" in payload:
            return payload["signals"][:limit]
        # Legacy format: plain list
        return payload[:limit]
    except Exception:
        return []


def get_pipeline_health(conn: sqlite3.Connection) -> dict:
    """Read latest health snapshot from aggregator payload."""
    try:
        row = conn.execute(
            "SELECT payload FROM top_signals ORDER BY rowid DESC LIMIT 1"
        ).fetchone()
        if not row:
            return {}
        payload = json.loads(row["payload"])
        if isinstance(payload, dict):
            return payload.get("health", {})
        return {}
    except Exception:
        return {}


async def bg_signal_broadcast():
    """Poll top_signals every 30s; broadcast delta to all WS clients."""
    await asyncio.sleep(20)
    conn = db()
    # create table in case pipeline.py hasn't run yet
    try:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS top_signals (
              fetched_at TEXT NOT NULL,
              payload    TEXT NOT NULL
            )
        """)
        conn.commit()
    except Exception:
        pass
    last_payload = ""
    while True:
        try:
            signals = get_top_signals(conn)
            health  = get_pipeline_health(conn)
            cur_payload = json.dumps(signals, default=str)
            if signals and cur_payload != last_payload:
                await mgr.broadcast({
                    "type":    "trade_signals",
                    "signals": signals,
                    "health":  health,
                    "ts":      datetime.now(timezone.utc).isoformat(),
                })
                last_payload = cur_payload
                print(f"[signals] broadcast {len(signals)} top signals")
        except Exception as e:
            print(f"[signals] error: {e}")
        await asyncio.sleep(30)


async def bg_24h_prices():
    """
    Fetches the price from exactly 24h ago for all active markets.
    Uses CLOB history with interval=1d, fidelity=60 (hourly).
    The first point in this history is the price at T-24h.
    For markets launched within the last 24h, the first point is the launch price.
    """
    await asyncio.sleep(15) # Wait for initial loads
    while True:
        targets = [
            m for m in _cache.values()
            if m.get("yes_token_id")
            and (
                m.get("price_24h_ago") is None
                or abs((m.get("price_24h_ago") or 0) - (m.get("yes_price") or 0)) < 0.0001
            )
        ]
        
        if not targets:
            await asyncio.sleep(1800)
            continue
            
        print(f"[drift] verifying 24h prices for {len(targets)} markets…")
        sem = asyncio.Semaphore(15)
        batch: list[dict] = []
        db_rows: list[tuple] = []
        lock = asyncio.Lock()
        
        async def fetch_24h(client: httpx.AsyncClient, m: dict):
            async with sem:
                mid = m["id"]
                tid = m["yes_token_id"]
                try:
                    r = await client.get(
                        f"{CLOB_BASE}/prices-history",
                        params={"market": tid, "interval": "1d", "fidelity": 60},
                        timeout=12
                    )
                    r.raise_for_status()
                    history = r.json().get("history") or []
                except Exception:
                    history = []
                
                async with lock:
                    if history:
                        p24 = float(history[0]["p"])
                        _cache[mid]["price_24h_ago"] = p24
                        db_rows.append((p24, mid))
                        batch.append({"id": mid, "price_24h_ago": p24})
                        
                    if len(batch) >= 15:
                        flush = batch.copy(); batch.clear()
                        await mgr.broadcast({
                            "type": "update",
                            "changed": flush,
                            "stats": compute_stats(list(_cache.values())),
                            "ts": datetime.now(timezone.utc).isoformat()
                        })

        async with httpx.AsyncClient(headers={"Accept": "application/json"}) as client:
            await asyncio.gather(*[fetch_24h(client, m) for m in targets])
            
        if batch:
            await mgr.broadcast({
                "type": "update",
                "changed": batch,
                "stats": compute_stats(list(_cache.values())),
                "ts": datetime.now(timezone.utc).isoformat()
            })
            
        if db_rows:
            conn = db()
            conn.executemany("UPDATE markets SET price_24h_ago=? WHERE id=?", db_rows)
            conn.commit()
            print(f"[drift] updated 24h prices for {len(db_rows)} markets")
            
        await asyncio.sleep(1800) # Re-verify every 30m

async def bg_orderflow_broadcast():
    """Drain the orderflow engine broadcast queue and push events to WS clients."""
    if not ORDERFLOW_AVAILABLE:
        return
    q = orderflow_engine.get_broadcast_queue()
    while True:
        try:
            events = []
            while not q.empty():
                try:
                    events.append(q.get_nowait())
                except asyncio.QueueEmpty:
                    break
            if events:
                await mgr.broadcast({
                    "type": "flow_update",
                    "events": events,
                    "ts": datetime.now(timezone.utc).isoformat(),
                })
        except Exception as e:
            print(f"[orderflow_broadcast] error: {e}")
        await asyncio.sleep(5)


# ── App ───────────────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    # Load existing DB into cache, backfilling category via inference
    try:
        conn = db()
        rows = conn.execute(
            "SELECT * FROM markets WHERE active=1 ORDER BY volume_24hr DESC LIMIT 2000"
        ).fetchall()
        to_update: list[tuple[str, str]] = []
        for r in rows:
            row = dict(r)
            cat = row.get("category")
            if not cat or cat in ("Unknown", "Other", ""):
                cat = infer_cat(row.get("question") or "", row.get("event_title") or "")
                row["category"] = cat
                to_update.append((cat, row["id"]))
            _cache[row["id"]] = row
        if to_update:
            conn.executemany("UPDATE markets SET category=? WHERE id=?", to_update)
            conn.commit()
        print(f"Loaded {len(_cache)} markets from DB ({len(to_update)} categories inferred)")
    except Exception as e:
        print(f"DB load: {e}")

    t1 = asyncio.create_task(bg_fetch())
    t2 = asyncio.create_task(bg_opening_prices())
    t3 = asyncio.create_task(bg_24h_prices())
    t4 = asyncio.create_task(bg_signal_broadcast())
    t5 = asyncio.create_task(bg_orderflow_broadcast()) if ORDERFLOW_AVAILABLE else None
    yield
    for t in (t1, t2, t3, t4, t5):
        if t is None:
            continue
        t.cancel()
        try: await t
        except asyncio.CancelledError: pass

app = FastAPI(title="Polymarket Live", lifespan=lifespan)

@app.get("/", response_class=HTMLResponse)
async def root():
    return Path("index.html").read_text()

@app.get("/api/markets")
async def api_markets(
    category: str = "",
    search: str = "",
    sort: str = "volume_24hr",
    asc: bool = False,
    limit: int = 2000,
    offset: int = 0,
):
    data = list(_cache.values())
    if category and category != "All":
        data = [m for m in data if (m.get("category") or "") == category]
    if search:
        q = search.lower()
        data = [m for m in data if q in (m.get("question") or "").lower()
                or q in (m.get("event_title") or "").lower()
                or q in (m.get("group_item_title") or "").lower()]
    allowed = {"volume_24hr","volume","yes_price","spread","liquidity",
               "hours_to_close","one_week_change","popularity_score",
               "volatile_score","open_interest","competitive"}
    if sort in allowed:
        data.sort(key=lambda m: (m.get(sort) or 0), reverse=not asc)
    return JSONResponse({
        "markets": data[offset:offset + limit],
        "total":   len(data),
        "stats":   compute_stats(list(_cache.values())),
    })

@app.get("/api/activation-stats")
async def api_activation_stats():
    return JSONResponse(compute_category_activation(list(_cache.values())))

@app.get("/api/signals")
async def api_signals():
    conn = db()
    top = get_top_signals(conn)
    try:
        rows = conn.execute(
            """SELECT a.id, a.market_id, a.trade, a.confidence,
                      a.edge_estimate_cents, a.reasoning, a.counterargument,
                      a.time_sensitivity, a.signal_quality, a.position_size_pct,
                      a.model_used, a.created_at, a.news_url,
                      a.temporal_ceiling_applied, a.master_impact_score,
                      a.narrative_signal, a.impact_tier,
                      m.question, m.category, m.yes_price, m.no_price,
                      m.slug, m.hours_to_close, m.spread, m.volume_24hr,
                      m.liquidity, m.best_bid, m.best_ask, m.yes_token_id
               FROM ai_signals a
               JOIN markets m ON a.market_id = m.id
               WHERE a.trade != 'SKIP'
               ORDER BY a.created_at DESC LIMIT 50"""
        ).fetchall()
        recent = [dict(r) for r in rows]
    except Exception:
        recent = []
    return JSONResponse({"top": top, "recent": recent})

@app.get("/api/signals/{market_id}")
async def api_signals_market(market_id: str):
    conn = db()
    try:
        rows = conn.execute(
            """SELECT a.id, a.trade, a.confidence, a.edge_estimate_cents,
                      a.reasoning, a.counterargument, a.time_sensitivity,
                      a.signal_quality, a.position_size_pct, a.model_used,
                      a.created_at, a.news_url,
                      a.temporal_ceiling_applied, a.master_impact_score,
                      a.narrative_signal, a.impact_tier,
                      re.headline, re.source, re.event_type
               FROM ai_signals a
               LEFT JOIN news_signals ns ON a.news_signal_id = ns.id
               LEFT JOIN raw_events re   ON ns.raw_event_id  = re.id
               WHERE a.market_id = ?
               ORDER BY a.created_at DESC LIMIT 20""",
            (market_id,)
        ).fetchall()
        return JSONResponse([dict(r) for r in rows])
    except Exception:
        return JSONResponse([])

@app.get("/api/calibration")
async def api_calibration():
    conn = db()
    # Overall accuracy stats from graded signals
    try:
        row = conn.execute("""
            SELECT
                COUNT(*)                                                   AS total_trades,
                ROUND(100.0 * SUM(was_correct) / NULLIF(COUNT(*), 0), 1)  AS win_rate_pct,
                ROUND(AVG(brier_score), 4)                                 AS avg_brier,
                ROUND(AVG(confidence_at_signal), 1)                        AS avg_confidence
            FROM signal_accuracy
        """).fetchone()
        overall = dict(row) if row and row["total_trades"] else {}
    except Exception:
        overall = {}
    # Per-model-per-category Brier breakdown
    try:
        rows = conn.execute("""
            SELECT model_used, category, avg_brier, sample_size,
                   half_life_adj, updated_at
            FROM dynamic_calibration
            ORDER BY avg_brier ASC
        """).fetchall()
        by_category = [dict(r) for r in rows]
    except Exception:
        by_category = []
    # Last 20 graded signals for sparkline
    try:
        rows = conn.execute("""
            SELECT was_correct, brier_score, confidence_at_signal,
                   category, lag_tier, recorded_at
            FROM signal_accuracy
            ORDER BY recorded_at DESC LIMIT 20
        """).fetchall()
        recent = [dict(r) for r in rows]
    except Exception:
        recent = []
    return JSONResponse({"overall": overall, "by_category": by_category, "recent": recent})

@app.get("/api/stats")
async def api_stats():
    return JSONResponse(compute_stats(list(_cache.values())))

@app.get("/api/history/{token_id}")
async def api_history(token_id: str, market_id: str = ""):
    """
    Returns price history for a YES token.
    Automatically selects the right CLOB interval based on market age.
    Response includes:
      - history:       full raw [{t, p}] for the chart
      - timeline:      smart-sampled rows for the timeline table
      - opening_price / current_price / peak / trough
      - fidelity / desc: human labels explaining the granularity
    """
    # Serve from cache if fresh
    cached = _history_cache.get(token_id)
    if cached and (_time.time() - cached["ts"]) < HISTORY_TTL:
        return JSONResponse(cached["data"])

    # Look up market to determine age
    market    = _cache.get(market_id) if market_id else None
    start_iso = None
    if market:
        start_iso = market.get("start_date") or market.get("created_at")

    params = smart_history_params(start_iso)

    try:
        async with httpx.AsyncClient(headers={"Accept": "application/json"}) as client:
            r = await client.get(
                f"{CLOB_BASE}/prices-history",
                params={"market": token_id, "interval": params["interval"],
                        "fidelity": params["fidelity"]},
                timeout=12,
            )
            r.raise_for_status()
            raw_data = r.json()
    except Exception as exc:
        return JSONResponse({"error": str(exc), "history": [], "timeline": [],
                             "points": 0, "fidelity": params["label"]})

    raw = raw_data.get("history") or []

    # Clean + deduplicate (timestamp is key)
    seen:    set[int]        = set()
    history: list[dict[str, float]] = []
    for h in raw:
        try:
            ti = int(float(h["t"]))
            pi = float(h["p"])
            if ti not in seen:
                history.append({"t": ti, "p": round(pi, 6)})
                seen.add(ti)
        except Exception:
            pass
    history.sort(key=lambda x: x["t"])

    # Compute opening price from a second "max/1440" call if current params
    # don't reach launch (e.g. interval=1w for a 5-day market is fine, but
    # interval=1d for a market launched 3h ago is also fine because it starts
    # from market open today — so opening_price IS the first returned point).
    opening = history[0]["p"]  if history else None
    current = history[-1]["p"] if history else None
    peak    = max(h["p"] for h in history) if history else None
    trough  = min(h["p"] for h in history) if history else None

    result = {
        "history":       history,
        "timeline":      build_timeline(history),
        "fidelity":      params["label"],
        "interval":      params["interval"],
        "desc":          params["desc"],
        "opening_price": opening,
        "current_price": current,
        "peak":          peak,
        "trough":        trough,
        "points":        len(history),
        "start_iso":     start_iso,
    }

    _history_cache[token_id] = {"data": result, "ts": _time.time()}

    # Immediately persist the true opening price to DB + cache so the table
    # column reflects it without waiting for bg_opening_prices to run.
    if opening is not None and market_id and market_id in _cache:
        stored = _cache[market_id].get("opening_yes_price")
        if stored is None or abs(stored - (_cache[market_id].get("yes_price") or stored)) < 0.0001:
            scenario = opening_bucket(opening)
            _cache[market_id]["opening_yes_price"] = opening
            _cache[market_id]["opening_scenario"]  = scenario
            try:
                conn = db()
                conn.execute(
                    "UPDATE markets SET opening_yes_price=?, opening_scenario=? WHERE id=?",
                    (opening, scenario, market_id),
                )
                conn.commit()
            except Exception:
                pass

    return JSONResponse(result)

@app.get("/api/orderflow")
async def api_orderflow(limit: int = 50):
    conn = db()
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
    try:
        rows = conn.execute("""
            SELECT oe.id, oe.market_id, oe.detected_at, oe.direction,
                   oe.imbalance_score, oe.stealth_score, oe.aggression_level,
                   oe.whale_threshold_hit,
                   ABS(oe.buy_volume_delta) + ABS(oe.sell_volume_delta) AS total_activity,
                   m.question
            FROM orderflow_events oe
            LEFT JOIN markets m ON oe.market_id = m.id
            WHERE oe.detected_at > ?
            ORDER BY oe.stealth_score DESC
            LIMIT ?
        """, (cutoff, min(limit, 100))).fetchall()
        return JSONResponse([dict(r) for r in rows])
    except Exception as e:
        return JSONResponse({"error": str(e), "events": []})


@app.get("/api/paired")
async def api_paired(limit: int = 30):
    conn = db()
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=4)).isoformat()
    try:
        rows = conn.execute("""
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
        """, (cutoff, min(limit, 100))).fetchall()
        return JSONResponse([dict(r) for r in rows])
    except Exception as e:
        return JSONResponse({"error": str(e), "events": []})


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await mgr.connect(ws)
    try:
        snapshot = sorted(_cache.values(), key=lambda m: -(m.get("volume_24hr") or 0))
        await mgr.send_one(ws, {
            "type":    "full",
            "markets": list(snapshot),
            "stats":   compute_stats(list(snapshot)),
            "ts":      datetime.now(timezone.utc).isoformat(),
        })
        while True:
            try: await asyncio.wait_for(ws.receive_text(), timeout=25)
            except asyncio.TimeoutError:
                await ws.send_text('{"type":"ping"}')
    except (WebSocketDisconnect, Exception):
        pass
    finally:
        mgr.disconnect(ws)

if __name__ == "__main__":
    print(f"\n  Polymarket Live  →  http://localhost:{PORT}\n")
    uvicorn.run(app, host="0.0.0.0", port=PORT, log_level="warning")
