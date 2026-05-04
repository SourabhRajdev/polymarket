#!/usr/bin/env python3
"""
Fresh signal scanner — bypasses all dedup, pulls live news NOW, scores with Gemini.
Run: python3 fresh_scan.py
Run without Gemini: python3 fresh_scan.py --no-gemini
"""
import asyncio, hashlib, json, math, os, re, sqlite3, sys, time as _time
from datetime import datetime, timezone, timedelta
import httpx, pytz

NO_GEMINI = "--no-gemini" in sys.argv

GEMINI_API_KEY  = os.getenv("GEMINI_API_KEY", "")
NEWSDATA_KEY    = os.getenv("NEWSDATA_API_KEY") or os.getenv("NEWSDATA_KEY", "")
GEMINI_PRO      = "gemini-2.5-pro"
GEMINI_FLASH    = "gemini-2.5-flash"
GEMINI_BASE     = "https://generativelanguage.googleapis.com/v1beta/models"
DB_PATH         = "polymarket_research.db"
MIN_RELEVANCE   = 55
MAX_RESULTS     = 10   # stop after 10 good signals

# ── RSS feeds that don't need a key ──────────────────────────────────────────
RSS_SOURCES = [
    {"url": "http://feeds.bbci.co.uk/news/rss.xml",                        "source": "BBC",     "cred": 90},
    {"url": "https://feeds.npr.org/1001/rss.xml",                           "source": "NPR",     "cred": 82},
    {"url": "https://www.theguardian.com/world/rss",                        "source": "Guardian","cred": 85},
    {"url": "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=100003114",
                                                                             "source": "CNBC",    "cred": 78},
    {"url": "https://rss.nytimes.com/services/xml/rss/nyt/HomePage.xml",    "source": "NYT",     "cred": 87},
    {"url": "https://cointelegraph.com/rss",                                 "source": "CoinTelegraph","cred":70},
    {"url": "https://www.coindesk.com/arc/outboundfeeds/rss/",              "source": "CoinDesk","cred": 72},
]

CATS = [
    ("Politics",    r"election|president|senate|congress|trump|biden|harris|democrat|republican|vote|legislation"),
    ("Crypto",      r"\bbtc\b|bitcoin|\beth\b|ethereum|crypto|blockchain|solana|defi|coinbase|binance|nft"),
    ("Sports",      r"\bnba\b|\bnfl\b|\bnhl\b|\bmlb\b|soccer|football|tennis|golf|olympic|championship|playoff|super bowl"),
    ("Geopolitics", r"war|ukraine|russia|china|taiwan|nato|military|ceasefire|iran|israel|nuclear|missile|sanction|middle east"),
    ("AI & Tech",   r"\bai\b|openai|\bgpt\b|llm|artificial intelligence|chatgpt|claude|nvidia|microsoft|apple|google|meta|gemini"),
    ("Finance",     r"\bfed\b|interest rate|inflation|\bgdp\b|stock market|s&p|nasdaq|recession|earnings|tariff|treasury|bond"),
    ("Weather",     r"hurricane|typhoon|tornado|earthquake|flood|wildfire|weather|temperature|storm|climate"),
    ("Science",     r"nasa|space|rocket|fda|vaccine|drug approval|pandemic|covid|genome|cancer|physics"),
    ("Macro",       r"gdp growth|rate cut|rate hike|federal reserve|ecb|bank of england|debt ceiling|imf|forex"),
    ("Entertainment",r"oscar|grammy|emmy|movie|film|album|celebrity|taylor swift|netflix|disney|spotify"),
]

YES_WORDS = {"wins","won","approved","rises","surges","confirmed","beats","launched","gains","higher","record","bullish","positive","success","advances","expands","grows","increases"}
NO_WORDS  = {"loses","lost","rejected","falls","fell","collapses","denied","fails","dropped","lower","bearish","crash","halted","blocked","defeated","withdraws","banned","declines"}
NEGATION  = {"not","no","never","doesn't","don't","won't","isn't","aren't","wasn't","cannot","can't"}

now_utc = datetime.now(pytz.utc)

def log(msg): print(f"[{datetime.now(pytz.utc).strftime('%H:%M:%S')}] {msg}", flush=True)

def infer_cat(text):
    text = text.lower()
    best, best_n = "Other", 0
    for cat, pat in CATS:
        n = len(re.findall(pat, text))
        if n > best_n: best_n, best = n, cat
    return best

def detect_direction(text):
    tokens = text.lower().split()
    y = n = 0
    for i, t in enumerate(tokens):
        c = re.sub(r"[^a-z]","",t)
        neg = any(re.sub(r"[^a-z']","",w) in NEGATION for w in tokens[max(0,i-3):i])
        if c in YES_WORDS: n+=1 if neg else 0; y+=0 if neg else 1
        elif c in NO_WORDS: y+=1 if neg else 0; n+=0 if neg else 1
    if y>n: return "SUPPORTS_YES", min(y-n,3)
    if n>y: return "SUPPORTS_NO",  min(n-y,3)
    return "NEUTRAL", 0

def score_match(headline, body, question, category, mkt_cat):
    score = 0.0
    ev_cat = infer_cat(f"{headline} {body}")
    if ev_cat == mkt_cat and ev_cat != "Other": score += 30
    hl = set(re.findall(r'\b\w{4,}\b', headline.lower()))
    qw = set(re.findall(r'\b\w{3,}\b', question.lower()))
    overlap = hl & qw
    score += min(len(overlap)*5, 35)
    if ev_cat == mkt_cat: score += 15
    return min(score, 100.0)

async def fetch_rss_articles():
    articles = []
    import feedparser
    async with httpx.AsyncClient(timeout=10, follow_redirects=True) as client:
        for feed in RSS_SOURCES:
            try:
                r = await client.get(feed["url"], headers={"User-Agent":"PolySignal/2.0"})
                r.raise_for_status()
                parsed = feedparser.parse(r.text)
                for e in parsed.entries[:15]:
                    headline = (e.get("title") or "").strip()
                    body     = re.sub(r"<[^>]+>"," ", e.get("summary","") or "")[:400].strip()
                    if not headline: continue
                    articles.append({
                        "source": feed["source"], "credibility": feed["cred"],
                        "headline": headline, "body": body,
                        "url": e.get("link",""), "published_at": now_utc.isoformat(),
                    })
                log(f"  RSS {feed['source']:14} → {len(parsed.entries[:15])} articles")
            except Exception as ex:
                log(f"  RSS {feed['source']} error: {ex}")
    return articles

async def fetch_newsdata_articles():
    if not NEWSDATA_KEY:
        log("  NewsData: no key")
        return []
    articles = []
    queries = [
        {"language":"en","category":"politics,world,business"},
        {"language":"en","category":"science,technology,sports"},
        {"language":"en","q":"bitcoin crypto ethereum blockchain"},
        {"language":"en","q":"trump fed inflation tariff nasdaq"},
    ]
    async with httpx.AsyncClient(timeout=15) as client:
        for q in queries:
            try:
                r = await client.get("https://newsdata.io/api/1/latest",
                                     params={"apikey": NEWSDATA_KEY, **q})
                r.raise_for_status()
                for art in r.json().get("results",[])[:20]:
                    headline = (art.get("title") or "").strip()
                    body     = re.sub(r"<[^>]+>"," ", art.get("description") or art.get("content") or "")[:400].strip()
                    if not headline: continue
                    articles.append({
                        "source": art.get("source_name") or "NewsData",
                        "credibility": 72,
                        "headline": headline, "body": body,
                        "url": art.get("link") or "",
                        "published_at": art.get("pubDate") or now_utc.isoformat(),
                    })
                log(f"  NewsData {str(q.get('category',q.get('q','?')))[:20]:20} → {len(r.json().get('results',[])[:20])} articles")
            except Exception as ex:
                log(f"  NewsData error: {ex}")
    return articles

async def call_gemini(model, prompt):
    if not GEMINI_API_KEY: return None
    url = f"{GEMINI_BASE}/{model}:generateContent"
    payload = {
        "contents": [{"role":"user","parts":[{"text":prompt}]}],
        "generationConfig": {
            "temperature":0.1,"topP":0.95,"maxOutputTokens":2048,
            "responseMimeType":"application/json",
            "thinkingConfig":{"thinkingBudget":512 if "flash" in model else 1024},
        }
    }
    for attempt in range(2):
        try:
            async with httpx.AsyncClient(timeout=90) as client:
                r = await client.post(url, params={"key":GEMINI_API_KEY}, json=payload)
                r.raise_for_status()
                parts = r.json()["candidates"][0]["content"]["parts"]
                raw   = next((p["text"] for p in reversed(parts)
                              if not p.get("thought") and "text" in p), "")
                return json.loads(raw) if raw else None
        except httpx.HTTPStatusError as e:
            if e.response.status_code == 429:
                log(f"  Gemini 429 — sleeping 20s")
                await asyncio.sleep(20)
            else:
                log(f"  Gemini HTTP {e.response.status_code}")
                return None
        except Exception as ex:
            log(f"  Gemini error: {ex}")
            await asyncio.sleep(5)
    return None

def build_prompt(article, market, relevance, direction):
    yes_p = (market.get("yes_price") or 0.5)*100
    no_p  = (market.get("no_price")  or 0.5)*100
    h     = market.get("hours_to_close") or 0
    cat   = market.get("category") or "Other"
    return f"""You are a senior quant analyst at a prediction market hedge fund.
Current UTC: {now_utc.isoformat()}

NEWS SIGNAL (LIVE — fetched just now):
  Source    : {article['source']} (credibility: {article['credibility']}/100)
  Headline  : {article['headline']}
  Body      : {article['body'][:300]}
  Direction : {direction}
  Relevance : {relevance:.0f}/100

MARKET:
  Question  : {market['question']}
  Category  : {cat}
  YES price : {yes_p:.1f}¢   NO price: {no_p:.1f}¢
  Closes in : {h:.2f} hours
  Liquidity : ${market.get('liquidity') or 0:,.0f}
  Spread    : {market.get('spread') or 0:.4f}

Analyze this signal vs this market. Output strict JSON only:
{{
  "trade": "YES" | "NO" | "SKIP",
  "confidence": <integer 0-100>,
  "edge_estimate_cents": <float>,
  "position_size_pct": <float 0-0.25>,
  "time_sensitivity": "ACT_NOW" | "WAIT_1H" | "WAIT_4H" | "LOW_PRIORITY",
  "signal_quality": "STRONG" | "MODERATE" | "WEAK",
  "reasoning": "<4-6 sentences, cite the headline and market price>",
  "counterargument": "<2-3 sentences>",
  "scored_at_utc": "{now_utc.isoformat()}"
}}"""

def analytical_score(article, market, relevance, direction, strength):
    """Derive signal without Gemini using credibility + direction + price gap."""
    cred      = article.get("credibility", 70)
    yes_p     = (market.get("yes_price") or 0.5) * 100
    no_p      = (market.get("no_price")  or 0.5) * 100
    h_close   = market.get("hours_to_close") or 0

    # Base confidence from credibility + relevance
    base = 50 + (cred - 70) * 0.3 + (relevance - 55) * 0.4

    if direction == "SUPPORTS_YES":
        trade = "YES"
        conf  = min(92, base + strength * 5)
        edge  = (100 - yes_p) * (conf / 100) - yes_p * (1 - conf / 100)
        price = yes_p
    elif direction == "SUPPORTS_NO":
        trade = "NO"
        conf  = min(92, base + strength * 5)
        edge  = (100 - no_p) * (conf / 100) - no_p * (1 - conf / 100)
        price = no_p
    else:
        return None  # NEUTRAL — no trade

    edge = round(edge, 1)
    conf = round(conf)

    if conf < 58 or edge <= 0:
        return None

    urgency = ("ACT_NOW" if h_close < 6 else
               "WAIT_1H" if h_close < 24 else
               "WAIT_4H" if h_close < 72 else "LOW_PRIORITY")

    quality = ("STRONG" if conf >= 75 and edge >= 10 else
               "MODERATE" if conf >= 65 else "WEAK")

    return {
        "trade": trade, "confidence": conf, "edge": edge,
        "quality": quality, "urgency": urgency, "model": "ANALYTICAL",
        "source": article["source"], "headline": article["headline"],
        "question": market["question"],
        "yes_price": yes_p, "no_price": no_p,
        "hours_to_close": h_close,
        "liquidity": market.get("liquidity") or 0,
        "category": market.get("category") or "Other",
        "slug": market.get("slug") or "",
        "reasoning": (f"Source {article['source']} (cred={cred}/100) reports: "
                      f'"{article["headline"][:120]}". '
                      f"Direction={direction} (strength={strength}), relevance={relevance:.0f}/100. "
                      f"Current market price {price:.0f}¢ implies {price:.0f}% probability. "
                      f"News signal {'supports' if trade=='YES' else 'contradicts'} this — "
                      f"estimated edge {edge:+.1f}¢ on {trade} side."),
        "counterargument": (f"Market at {price:.0f}¢ may already reflect this news. "
                             f"Analytical scoring has no Gemini validation — treat as preliminary."),
    }

async def main():
    log("="*70)
    mode = "NO-GEMINI ANALYTICAL MODE" if NO_GEMINI else "FRESH SIGNAL SCAN"
    log(f"{mode} — bypassing dedup, live news only")
    log("="*70)

    if not GEMINI_API_KEY and not NO_GEMINI:
        log("ERROR: GEMINI_API_KEY not set — run with --no-gemini for analytical mode"); return
    if not NEWSDATA_KEY:
        log("WARNING: no NewsData key — RSS only")

    # 1. Fetch fresh articles
    log("\n── Fetching live articles ──")
    rss_arts, nd_arts = await asyncio.gather(fetch_rss_articles(), fetch_newsdata_articles())
    articles = rss_arts + nd_arts
    log(f"\nTotal articles fetched: {len(articles)}")

    # Deduplicate by headline within this batch only
    seen_hl, unique = set(), []
    for a in articles:
        key = a["headline"][:60].lower()
        if key not in seen_hl:
            seen_hl.add(key)
            unique.append(a)
    log(f"Unique headlines: {len(unique)}")

    # 2. Load active markets
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    markets = [dict(r) for r in conn.execute(
        "SELECT id,question,category,yes_price,no_price,hours_to_close,"
        "liquidity,spread,volatile_score,volume,volume_24hr,slug "
        "FROM markets WHERE active=1 AND hours_to_close > 0.25 "
        "ORDER BY RANDOM() LIMIT 3000"
    ).fetchall()]
    log(f"Markets loaded: {len(markets)}")

    # 3. Score each article against markets
    log("\n── Scoring articles vs markets ──")
    candidates = []
    for art in unique:
        text = f"{art['headline']} {art['body']}"
        cat  = infer_cat(text)
        direction, strength = detect_direction(text)

        best_mkt, best_score = None, 0
        for mkt in markets:
            s = score_match(art["headline"], art["body"],
                            mkt["question"], cat, mkt.get("category","Other"))
            if s > best_score:
                best_score, best_mkt = s, mkt

        if best_score >= MIN_RELEVANCE and best_mkt:
            candidates.append({
                "article": art, "market": best_mkt,
                "relevance": best_score, "direction": direction,
                "strength": strength, "category": cat,
            })

    # Sort by relevance
    candidates.sort(key=lambda x: -x["relevance"])
    top_candidates = candidates[:20]
    log(f"High-relevance matches: {len(candidates)} → scoring top {len(top_candidates)}")

    signals = []

    if NO_GEMINI:
        # 4a. Analytical scoring — no Gemini
        log("\n── Analytical scoring (no Gemini) ──")
        for i, c in enumerate(top_candidates):
            art = c["article"]
            mkt = c["market"]
            log(f"  [{i+1}/{len(top_candidates)}] rel={c['relevance']:.0f} | {art['source']:14} | {art['headline'][:60]}")
            sig = analytical_score(art, mkt, c["relevance"], c["direction"], c["strength"])
            if sig:
                signals.append({**sig, "rank": len(signals)+1})
                log(f"    → SIGNAL: {sig['trade']} conf={sig['confidence']}% edge={sig['edge']:+.1f}c")
            if len(signals) >= MAX_RESULTS:
                break
    else:
        # 4b. Gemini scoring
        log("\n── Gemini scoring ──")
        gemini_calls = []

        for i, c in enumerate(top_candidates):
            art     = c["article"]
            mkt     = c["market"]
            model   = GEMINI_PRO if (c["relevance"] >= 80 or (mkt.get("volume") or 0) > 50_000) else GEMINI_FLASH
            prompt  = build_prompt(art, mkt, c["relevance"], c["direction"])

            # Rate limit — max 10 RPM
            now_t = _time.time()
            gemini_calls = [t for t in gemini_calls if now_t - t < 60]
            if len(gemini_calls) >= 9:
                wait = 62 - (now_t - gemini_calls[0])
                if wait > 0:
                    log(f"  Rate limit — sleeping {wait:.0f}s")
                    await asyncio.sleep(wait)

            log(f"  [{i+1}/{len(top_candidates)}] {model.split('-')[1].upper()} | rel={c['relevance']:.0f} | {art['source']:12} | {art['headline'][:55]}")
            resp = await call_gemini(model, prompt)
            gemini_calls.append(_time.time())

            if not resp: continue
            trade = resp.get("trade","SKIP")
            if trade not in ("YES","NO"): continue
            conf  = int(resp.get("confidence",0))
            edge  = float(resp.get("edge_estimate_cents",0))
            if conf < 60 or edge <= 0: continue

            yes_p = (mkt.get("yes_price") or 0.5)*100
            no_p  = (mkt.get("no_price")  or 0.5)*100

            signals.append({
                "rank": len(signals)+1,
                "trade": trade, "confidence": conf, "edge": edge,
                "quality": resp.get("signal_quality","?"),
                "urgency": resp.get("time_sensitivity","?"),
                "model": model,
                "source": art["source"], "headline": art["headline"],
                "question": mkt["question"],
                "yes_price": yes_p, "no_price": no_p,
                "hours_to_close": mkt.get("hours_to_close",0),
                "liquidity": mkt.get("liquidity",0),
                "category": mkt.get("category","Other"),
                "slug": mkt.get("slug",""),
                "reasoning": resp.get("reasoning",""),
                "counterargument": resp.get("counterargument",""),
            })
            log(f"    → SIGNAL: {trade} conf={conf}% edge={edge:+.1f}c  '{mkt['question'][:50]}'")

            if len(signals) >= MAX_RESULTS:
                log(f"  Reached {MAX_RESULTS} signals — stopping early")
                break

    # 5. Print results
    print()
    print("="*100)
    print(f"  LIVE SIGNALS — {datetime.now(pytz.utc).strftime('%Y-%m-%d %H:%M:%S')} UTC")
    print(f"  Articles scanned: {len(unique)}  |  Matches: {len(candidates)}  |  Signals: {len(signals)}")
    print("="*100)

    if not signals:
        print("  No signals cleared the 60% confidence + positive edge bar.")
        print("  Markets may already be pricing in the available news.")
        return

    for s in signals:
        print(f"""
#{s['rank']}  BET {s['trade']} — {s['question']}
    Source    : {s['source']} → "{s['headline'][:80]}"
    Price     : YES={s['yes_price']:.0f}c  NO={s['no_price']:.0f}c  |  Closes {s['hours_to_close']:.1f}h  |  Liq=${s['liquidity']:,.0f}  |  {s['category']}
    Signal    : conf={s['confidence']}%  edge={s['edge']:+.1f}c  quality={s['quality']}  urgency={s['urgency']}  model={s['model'].split('/')[-1]}
    Why       : {s['reasoning'][:350]}
    Bear case : {s['counterargument'][:180]}""")
        if s['slug']:
            print(f"    Link      : https://polymarket.com/event/{s['slug']}")

    print()
    print("="*100)

if __name__ == "__main__":
    asyncio.run(main())
