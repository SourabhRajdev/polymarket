#!/usr/bin/env python3
"""
news_impact.py — Impact enrichment module for the Polymarket Signal Pipeline.

Single public entry point:
    async def enrich_event(event: dict, conn: sqlite3.Connection) -> dict

Populates event["metadata"]["impact"] with a serializable ImpactBundle dict.
Never raises — all failures catch-and-return a default low-impact bundle.
"""

import asyncio, json, math, re, sqlite3
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Optional

import httpx
import pytz

# ── Optional dependency: pytrends ─────────────────────────────────────────────
try:
    from pytrends.request import TrendReq
    PYTRENDS_AVAILABLE = True
except ImportError:
    PYTRENDS_AVAILABLE = False

# ── Feature A — publication lag regex patterns (checked in order) ─────────────
_RX_JUST_NOW     = re.compile(r'\b(just now|breaking|moments ago)\b', re.I)
_RX_MIN_AGO      = re.compile(r'(\d+)\s*(?:minute|min)s?\s*ago', re.I)
_RX_HOUR_AGO     = re.compile(r'(\d+)\s*hours?\s*ago', re.I)
_RX_THIS_MORNING = re.compile(r'\b(this morning|earlier today|today)\b', re.I)
_RX_YESTERDAY    = re.compile(r'\byesterday\b', re.I)
_RX_EXPLICIT_ET  = re.compile(r'at\s+(\d{1,2}:\d{2})\s*(AM|PM)\s*(ET|EST|EDT)', re.I)
_RX_EXPLICIT_UTC = re.compile(r'at\s+(\d{2}:\d{2})\s*UTC', re.I)

SOURCE_LAG_HEURISTIC: dict = {
    "Reuters": 5, "AP": 4, "Bloomberg": 4, "AFP": 6,
    "BBC": 20, "NPR": 25, "CNN": 22, "CNBC": 18,
    "NYT": 45, "Guardian": 50, "WSJ": 40,
    "CoinTelegraph": 12, "CoinDesk": 10,
    "social": 1,
    "default": 60,
}

# ── Feature B — platform tier definitions ─────────────────────────────────────
PLATFORM_TIERS: dict = {
    "WIRE":    {"sources": ["Reuters", "AP", "Bloomberg", "AFP"],
                "score": 95},
    "MAJOR":   {"sources": ["BBC", "NYT", "WSJ", "Washington Post", "CNN", "CNBC",
                            "FT", "Financial Times"],
                "score": 85},
    "DIGITAL": {"sources": ["Guardian", "NPR", "Axios", "Politico", "The Hill"],
                "score": 75},
    "CRYPTO":  {"sources": ["CoinDesk", "CoinTelegraph", "Decrypt", "The Block"],
                "score": 68},
    "SOCIAL":  {"sources": ["social"], "score": None},
    "BLOG":    {"sources": [],          "score": 50},
}

PLATFORM_AUDIENCE: dict = {
    "WIRE": 15_000_000, "MAJOR": 8_000_000, "DIGITAL": 2_000_000,
    "CRYPTO": 600_000,  "SOCIAL": 0,        "BLOG": 100_000,
}

HIGH_AUTHORITY_HANDLES: dict = {
    "realdonaldtrump": 99, "elonmusk": 97, "potus": 96,
    "federalreserve": 95,  "sec_gov": 94,
}

_STOPWORDS = frozenset({
    "that", "this", "with", "from", "have", "will", "been", "were",
    "about", "says", "said", "after", "before", "more", "some", "over",
})


# ═══════════════════════════════════════════════════════════════════════════════
#  FEATURE A — PUBLICATION LAG DETECTOR
# ═══════════════════════════════════════════════════════════════════════════════

def _detect_lag(event: dict) -> dict:
    text   = f"{event.get('headline', '')} {event.get('body', '') or ''}"
    source = event.get("source", "default")
    lag_minutes: float = float(SOURCE_LAG_HEURISTIC.get(source, SOURCE_LAG_HEURISTIC["default"]))
    lag_detected = False

    if _RX_JUST_NOW.search(text):
        lag_minutes, lag_detected = 1.0, True
    else:
        m = _RX_MIN_AGO.search(text)
        if m:
            lag_minutes, lag_detected = float(m.group(1)), True
        else:
            m = _RX_HOUR_AGO.search(text)
            if m:
                lag_minutes, lag_detected = float(m.group(1)) * 60, True
            elif _RX_THIS_MORNING.search(text):
                lag_minutes, lag_detected = 90.0, True
            elif _RX_YESTERDAY.search(text):
                lag_minutes, lag_detected = 18 * 60.0, True

    if lag_minutes < 5:
        lag_tier = "BREAKING"
    elif lag_minutes < 30:
        lag_tier = "FAST"
    elif lag_minutes < 120:
        lag_tier = "STANDARD"
    else:
        lag_tier = "DELAYED"

    lag_alpha_score = max(20.0, 100.0 - (lag_minutes / 240.0) * 80.0)

    return {
        "lag_minutes":     round(lag_minutes, 1),
        "lag_detected":    lag_detected,
        "lag_tier":        lag_tier,
        "lag_alpha_score": round(lag_alpha_score, 2),
    }


# ═══════════════════════════════════════════════════════════════════════════════
#  FEATURE B — SOURCE IMPACT SCORER
# ═══════════════════════════════════════════════════════════════════════════════

def _score_source(event: dict) -> dict:
    source     = event.get("source", "")
    event_type = event.get("event_type", "")
    meta       = event.get("metadata") or {}
    cred       = float(event.get("source_credibility", 70))

    platform_tier  = "BLOG"
    platform_score = 50.0

    for tier, cfg in PLATFORM_TIERS.items():
        if event_type == "social" and tier == "SOCIAL":
            platform_tier  = "SOCIAL"
            platform_score = 0.0
            break
        if source in cfg["sources"]:
            platform_tier  = tier
            platform_score = float(cfg["score"])
            break

    if event_type == "social":
        handle          = (meta.get("handle") or "").lower().lstrip("@")
        follower_tier   = float(meta.get("follower_tier", 40))
        authority_score = float(HIGH_AUTHORITY_HANDLES.get(handle, follower_tier))
        platform_score  = authority_score
        audience_est    = max(2, int(10 ** (follower_tier / 20)))
    else:
        authority_score = platform_score
        audience_est    = PLATFORM_AUDIENCE.get(platform_tier, 100_000)

    reach_mult = min(1.0, math.log10(max(audience_est, 2)) / math.log10(10_000_000))
    source_impact_score = min(
        100.0,
        max(0.0, (platform_score * 0.5 + authority_score * 0.35) * reach_mult * (cred / 100))
    )

    handle_key = (meta.get("handle") or "").lower().lstrip("@")
    is_primary = (
        platform_tier == "WIRE" or
        (event_type == "social" and handle_key in HIGH_AUTHORITY_HANDLES)
    )

    return {
        "platform_tier":       platform_tier,
        "platform_score":      round(platform_score, 1),
        "authority_score":     round(authority_score, 1),
        "reach_multiplier":    round(reach_mult, 3),
        "source_impact_score": round(source_impact_score, 2),
        "is_primary_source":   is_primary,
        "author_handle":       meta.get("handle"),
    }


# ═══════════════════════════════════════════════════════════════════════════════
#  FEATURE C — TRENDING SCORE (three concurrent async fetches, 6s timeout each)
# ═══════════════════════════════════════════════════════════════════════════════

def _extract_keywords(text: str, n: int = 2) -> list:
    tokens = re.findall(r'\b[a-zA-Z]{4,}\b', text.lower())
    seen, out = set(), []
    for t in tokens:
        if t not in _STOPWORDS and t not in seen:
            seen.add(t)
            out.append(t)
            if len(out) >= n:
                break
    return out


async def _trending_google(keyword: str, conn: sqlite3.Connection) -> Optional[float]:
    if not PYTRENDS_AVAILABLE:
        return None
    cache_key = f"gtrends:{keyword}"
    try:
        row = conn.execute(
            "SELECT payload, fetched_at FROM fallback_cache WHERE cache_key=?",
            (cache_key,)
        ).fetchone()
        if row:
            from dateutil import parser as _dp
            fetched = _dp.parse(row["fetched_at"])
            if fetched.tzinfo is None:
                fetched = fetched.replace(tzinfo=pytz.utc)
            age_s = (datetime.now(pytz.utc) - fetched).total_seconds()
            if age_s < 300:
                return float(json.loads(row["payload"]).get("score", 0))
    except Exception:
        pass
    try:
        loop = asyncio.get_running_loop()

        def _sync_fetch():
            pt = TrendReq(hl="en-US", tz=0, timeout=(4, 6))
            pt.build_payload([keyword], timeframe="now 4-H", geo="")
            df = pt.interest_over_time()
            if df.empty or keyword not in df.columns:
                return 0.0
            vals = df[keyword].dropna()
            return float(vals.iloc[-1]) if len(vals) > 0 else 0.0

        score = await asyncio.wait_for(
            loop.run_in_executor(None, _sync_fetch), timeout=6.0
        )
        try:
            conn.execute(
                """INSERT INTO fallback_cache (cache_key, payload, fetched_at, ttl_seconds)
                   VALUES (?,?,?,?)
                   ON CONFLICT(cache_key) DO UPDATE SET
                     payload=excluded.payload,
                     fetched_at=excluded.fetched_at,
                     ttl_seconds=excluded.ttl_seconds""",
                (cache_key, json.dumps({"score": score}),
                 datetime.now(pytz.utc).isoformat(), 300.0)
            )
            conn.commit()
        except Exception:
            pass
        return score
    except Exception:
        return None


async def _trending_gdelt(keyword: str) -> Optional[float]:
    try:
        async with httpx.AsyncClient(timeout=6) as client:
            r = await client.get(
                "https://api.gdeltproject.org/api/v2/doc/doc",
                params={"query": keyword, "mode": "artlist",
                        "maxrecords": "25", "format": "json"}
            )
            r.raise_for_status()
            articles = r.json().get("articles", [])
        now = datetime.now(pytz.utc)
        fresh_count = 0
        for art in articles:
            try:
                from dateutil import parser as _dp
                seen_dt = _dp.parse(art.get("seendate", ""))
                if seen_dt.tzinfo is None:
                    seen_dt = seen_dt.replace(tzinfo=pytz.utc)
                if (now - seen_dt).total_seconds() < 900:
                    fresh_count += 1
            except Exception:
                pass
        total = len(articles)
        surge_ratio = (fresh_count * 8) / max(total, 1)
        return min(surge_ratio * 25, 100.0)
    except Exception:
        return None


async def _trending_ddg(keyword: str) -> Optional[float]:
    try:
        async with httpx.AsyncClient(timeout=6) as client:
            r = await client.get(
                "https://api.duckduckgo.com/",
                params={"q": keyword, "format": "json", "t": "polysignal"}
            )
            r.raise_for_status()
            data = r.json()
        topics = data.get("RelatedTopics", [])
        kw_lower = keyword.lower()
        count = sum(
            1 for t in topics
            if isinstance(t, dict) and kw_lower in (t.get("Text") or "").lower()
        )
        return min(float(count) * 12, 100.0)
    except Exception:
        return None


async def _fetch_trending(keywords: list, conn: sqlite3.Connection) -> dict:
    if not keywords:
        return {
            "trending_score_google": None, "trending_score_gdelt": None,
            "trending_score_social": None, "trending_score": 0.0,
            "trending_tier": "NORMAL",     "keywords_used": [],
        }
    kw = keywords[0]
    results = await asyncio.gather(
        _trending_google(kw, conn),
        _trending_gdelt(kw),
        _trending_ddg(kw),
        return_exceptions=True,
    )
    g = results[0] if not isinstance(results[0], Exception) else None
    d = results[1] if not isinstance(results[1], Exception) else None
    s = results[2] if not isinstance(results[2], Exception) else None

    score = (g or 0) * 0.45 + (d or 0) * 0.35 + (s or 0) * 0.20
    tier  = (
        "VIRAL"  if score >= 80 else
        "HOT"    if score >= 60 else
        "RISING" if score >= 40 else
        "NORMAL"
    )
    return {
        "trending_score_google": round(g, 2) if g is not None else None,
        "trending_score_gdelt":  round(d, 2) if d is not None else None,
        "trending_score_social": round(s, 2) if s is not None else None,
        "trending_score":        round(score, 2),
        "trending_tier":         tier,
        "keywords_used":         keywords,
    }


# ═══════════════════════════════════════════════════════════════════════════════
#  FEATURE D — MASTER IMPACT SCORE AND IMPACT BUNDLE
# ═══════════════════════════════════════════════════════════════════════════════

@dataclass
class ImpactBundle:
    lag_minutes:              float
    lag_detected:             bool
    lag_tier:                 str
    lag_alpha_score:          float
    platform_tier:            str
    platform_score:           float
    authority_score:          float
    reach_multiplier:         float
    source_impact_score:      float
    is_primary_source:        bool
    author_handle:            Optional[str]
    trending_score:           float
    trending_tier:            str
    trending_score_google:    Optional[float]
    trending_score_gdelt:     Optional[float]
    trending_score_social:    Optional[float]
    keywords_used:            list
    crowd_velocity:           float
    crowd_reaction_sentiment: str
    master_impact_score:      float
    impact_tier:              str
    scored_at_utc:            str


def _default_bundle() -> dict:
    return asdict(ImpactBundle(
        lag_minutes=60, lag_detected=False, lag_tier="STANDARD",
        lag_alpha_score=80.0, platform_tier="BLOG", platform_score=50.0,
        authority_score=50.0, reach_multiplier=0.5, source_impact_score=25.0,
        is_primary_source=False, author_handle=None,
        trending_score=0.0, trending_tier="NORMAL",
        trending_score_google=None, trending_score_gdelt=None,
        trending_score_social=None, keywords_used=[],
        crowd_velocity=0.0, crowd_reaction_sentiment="NEUTRAL",
        master_impact_score=35.0, impact_tier="LOW",
        scored_at_utc=datetime.now(pytz.utc).isoformat(),
    ))


def _infer_crowd_sentiment(headline: str) -> str:
    h = (headline or "").lower()
    if any(w in h for w in ("crash", "war", "attack", "collapse", "crisis", "panic",
                             "killed", "explosion", "disaster", "terror")):
        return "FEAR"
    if any(w in h for w in ("rally", "surge", "record", "boom", "breakthrough",
                             "soar", "highs", "bullish", "moon")):
        return "GREED"
    if any(w in h for w in ("angry", "outrage", "fury", "rage", "protest",
                             "condemns", "outraged", "backlash")):
        return "RAGE"
    return "NEUTRAL"


# ═══════════════════════════════════════════════════════════════════════════════
#  PUBLIC ENTRY POINT
# ═══════════════════════════════════════════════════════════════════════════════

async def enrich_event(event: dict, conn: sqlite3.Connection) -> dict:
    """
    Populate event["metadata"]["impact"] with a serializable ImpactBundle dict.
    Also updates raw_events.metadata in the DB if the row already exists.
    Never raises — all failures return a default low-impact bundle.
    """
    try:
        lag      = _detect_lag(event)
        source   = _score_source(event)
        text     = f"{event.get('headline', '')} {event.get('body', '') or ''}"
        keywords = _extract_keywords(text, n=2)
        trending = await _fetch_trending(keywords, conn)

        meta            = event.get("metadata") or {}
        crowd_vel       = float(meta.get("crowd_velocity", 0))
        crowd_sentiment = _infer_crowd_sentiment(event.get("headline", "") or "")

        master = min(100.0, max(0.0,
            lag["lag_alpha_score"]        * 0.30 +
            source["source_impact_score"] * 0.40 +
            trending["trending_score"]    * 0.30
        ))
        impact_tier = (
            "CRITICAL" if master >= 80 else
            "HIGH"     if master >= 60 else
            "MEDIUM"   if master >= 40 else
            "LOW"
        )

        bundle = ImpactBundle(
            lag_minutes              = lag["lag_minutes"],
            lag_detected             = lag["lag_detected"],
            lag_tier                 = lag["lag_tier"],
            lag_alpha_score          = lag["lag_alpha_score"],
            platform_tier            = source["platform_tier"],
            platform_score           = source["platform_score"],
            authority_score          = source["authority_score"],
            reach_multiplier         = source["reach_multiplier"],
            source_impact_score      = source["source_impact_score"],
            is_primary_source        = source["is_primary_source"],
            author_handle            = source["author_handle"],
            trending_score           = trending["trending_score"],
            trending_tier            = trending["trending_tier"],
            trending_score_google    = trending["trending_score_google"],
            trending_score_gdelt     = trending["trending_score_gdelt"],
            trending_score_social    = trending["trending_score_social"],
            keywords_used            = trending["keywords_used"],
            crowd_velocity           = crowd_vel,
            crowd_reaction_sentiment = crowd_sentiment,
            master_impact_score      = round(master, 2),
            impact_tier              = impact_tier,
            scored_at_utc            = datetime.now(pytz.utc).isoformat(),
        )
        bundle_dict = asdict(bundle)

        if not isinstance(event.get("metadata"), dict):
            event["metadata"] = {}
        event["metadata"]["impact"] = bundle_dict

        # Back-fill DB row with impact metadata if row already exists
        try:
            uh = event.get("url_hash", "")
            if uh:
                row = conn.execute(
                    "SELECT id, metadata FROM raw_events WHERE url_hash=? LIMIT 1", (uh,)
                ).fetchone()
                if row:
                    try:
                        existing_meta = json.loads(row["metadata"] or "{}")
                    except Exception:
                        existing_meta = {}
                    existing_meta["impact"] = bundle_dict
                    conn.execute(
                        "UPDATE raw_events SET metadata=? WHERE id=?",
                        (json.dumps(existing_meta), row["id"])
                    )
                    conn.commit()
        except Exception:
            pass

        return event

    except Exception:
        if not isinstance(event.get("metadata"), dict):
            event["metadata"] = {}
        event["metadata"]["impact"] = _default_bundle()
        return event
