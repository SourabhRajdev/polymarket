import sqlite3
import requests
import json
from datetime import datetime, timezone

DB_PATH = "polymarket_research.db"

def get_top_weather_markets():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    
    # Query to find top weather markets by drift
    query = """
        SELECT id, question, yes_token_id, opening_yes_price, yes_price, 
               ABS(yes_price - opening_yes_price) as drift,
               volume, end_date
        FROM markets 
        WHERE category = 'Weather' 
          AND opening_yes_price IS NOT NULL 
          AND yes_price IS NOT NULL
          AND yes_token_id IS NOT NULL
        ORDER BY drift DESC 
        LIMIT 20
    """
    rows = conn.execute(query).fetchall()
    return [dict(r) for r in rows]

def get_max_price_shift(token_id):
    url = "https://clob.polymarket.com/prices-history"
    params = {"market": token_id, "interval": "max", "fidelity": 60}
    try:
        r = requests.get(url, params=params, timeout=10)
        if r.status_code == 200:
            hist = r.json().get("history", [])
            if not hist: return None
            
            # Find the largest price jump between consecutive points (which are 1 hour apart for fidelity 60)
            max_jump = 0
            max_jump_time = None
            prev_p = None
            prev_t = None
            
            for point in hist:
                t = int(point["t"])
                p = float(point["p"])
                
                if prev_p is not None:
                    jump = abs(p - prev_p)
                    if jump > max_jump:
                        max_jump = jump
                        max_jump_time = (prev_t, t)
                
                prev_p = p
                prev_t = t
                
            return {
                "max_jump_cents": max_jump * 100,
                "time_before": max_jump_time[0] if max_jump_time else None,
                "time_after": max_jump_time[1] if max_jump_time else None
            }
    except Exception as e:
        print(f"Error fetching history for {token_id}: {e}")
    return None

def main():
    markets = get_top_weather_markets()
    print(f"Found {len(markets)} weather markets with largest open-to-now drift.\\n")
    
    results = []
    for m in markets:
        print(f"Analyzing: {m['question']}")
        print(f"  Overall Drift: {m['drift']*100:.1f}¢ (Open: {m['opening_yes_price']*100:.1f}¢ -> Now: {m['yes_price']*100:.1f}¢)")
        
        shift = get_max_price_shift(m['yes_token_id'])
        if shift and shift['max_jump_cents'] > 0:
            t1 = datetime.fromtimestamp(shift['time_before'], tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
            t2 = datetime.fromtimestamp(shift['time_after'], tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
            print(f"  Biggest 1-hour shift: {shift['max_jump_cents']:.1f}¢ between {t1} and {t2}")
            m['max_shift'] = shift
        else:
            print("  Could not fetch or calculate price shift.")
        print("-" * 50)
        results.append(m)

if __name__ == "__main__":
    main()
