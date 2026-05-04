
import sqlite3
import re

def infer_category(q):
    if not q: return "Other"
    q = q.lower()
    # Broaden Sports
    if any(w in q for w in ["nfl", "nba", "nhl", "mlb", "wnba", "ufc", "boxing",
                              "champions league", "premier league", "soccer", "football",
                              "golf", "tennis", "formula 1", "f1", "playoff",
                              "super bowl", "world series", "stanley cup", "grand slam",
                              "pga", "masters", "wimbledon", "scores", "results today",
                              "vs.", "o/u", "over/under", "spread:", "match", "tournament"]):
        return "Sports"
    # Broaden Crypto
    if any(w in q for w in ["bitcoin", "ethereum", "crypto", "solana", "nft",
                              "defi", "blockchain", "binance", "coinbase", "btc", "eth", "sol",
                              "hyperliquid", "arbitrum", "base", "pump.fun", "token"]):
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
                              "tariff", "trade deal", "politics", "biden"]):
        return "Politics"
    if any(w in q for w in ["elon musk", "tweet", "x.com", "posts"]):
        return "Entertainment" # or Social Media
    return "Other"

conn = sqlite3.connect('polymarket_research.db')
cursor = conn.cursor()
cursor.execute("SELECT question, category FROM markets ORDER BY created_at DESC LIMIT 500")
rows = cursor.fetchall()

categories = {}
for question, db_cat in rows:
    cat = db_cat
    if cat == "Other" or not cat:
        cat = infer_category(question)
    
    # Even if DB says something else, let's trust our inference if it finds a strong signal
    # But for now let's just use inference to fill "Other"
    # inferred = infer_category(question)
    # if inferred != "Other": cat = inferred
    
    categories[cat] = categories.get(cat, 0) + 1

total = len(rows)
sorted_cats = sorted(categories.items(), key=lambda x: x[1], reverse=True)

print(f"Total markets analyzed: {total}")
for cat, count in sorted_cats:
    percentage = (count / total) * 100
    print(f"{cat}: {count} ({percentage:.1f}%)")

conn.close()
