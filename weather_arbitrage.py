import asyncio
import sqlite3
import re
import httpx
import json
from datetime import datetime, timezone

# We'll use the CITY_COORDS from pipeline.py
CITY_COORDS = {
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

# Cache to store previous hour's forecasts to calculate delta
_forecast_memory = {}

def extract_target_temp(question: str):
    # Parse target temp from question (e.g. "above 25°C", "exceed 80°F", "be 19°C")
    match = re.search(r'(\d{1,3})\s*°([CF])', question)
    if match:
        val = float(match.group(1))
        unit = match.group(2)
        target_c = (val - 32) * 5 / 9 if unit == "F" else val
        return target_c
    return None

def log(msg: str):
    print(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] {msg}", flush=True)

async def weather_arb_poller(conn: sqlite3.Connection):
    """
    Poller specifically targeting the T-3 to T-1 hour window before market close.
    Calculates forecast delta and emits high-confidence arb signals.
    """
    log("[WX-ARB] Weather arbitrage poller started")
    await asyncio.sleep(10)
    
    while True:
        try:
            now_utc = datetime.now(timezone.utc)
            # Query active weather markets closing in the next 0 to 4 hours
            rows = conn.execute(
                "SELECT id, question, yes_price, no_price, hours_to_close, "
                "hours_to_close_updated_at, slug "
                "FROM markets WHERE active=1 AND category='Weather' "
                "AND hours_to_close > 0 AND hours_to_close <= 4"
            ).fetchall()
            
            city_to_markets = {}
            for row in rows:
                q = (row["question"] or "").lower()
                for city, coords in CITY_COORDS.items():
                    if city in q:
                        city_to_markets.setdefault(city, []).append(dict(row))
                        
            async with httpx.AsyncClient(timeout=10) as client:
                for city, mkts in city_to_markets.items():
                    lat, lon = CITY_COORDS[city]
                    try:
                        r = await client.get(
                            "https://api.open-meteo.com/v1/forecast",
                            params={
                                "latitude":  lat, "longitude": lon,
                                "hourly":    "temperature_2m",
                                "forecast_days": 2, "timezone": "auto",
                            }
                        )
                        r.raise_for_status()
                        wx = r.json()
                        temps = wx["hourly"]["temperature_2m"][:6] # Next 6 hours
                        avg_temp = sum(temps) / len(temps)
                        
                        # Compare with previous forecast to find delta
                        prev_temp = _forecast_memory.get(city)
                        delta = avg_temp - prev_temp if prev_temp is not None else 0.0
                        _forecast_memory[city] = avg_temp
                        
                        # Only act if we have a significant forecast update
                        if prev_temp is not None and abs(delta) >= 0.5:
                            for mkt in mkts:
                                target_c = extract_target_temp(mkt["question"])
                                if target_c is None: continue
                                
                                # Are we crossing the threshold?
                                margin_now = avg_temp - target_c
                                margin_prev = prev_temp - target_c
                                
                                crossed_up = margin_prev < 0 and margin_now >= 0
                                crossed_down = margin_prev >= 0 and margin_now < 0
                                
                                arb_signal = None
                                if crossed_up or (margin_now > 0 and delta > 0.5):
                                    arb_signal = "YES"
                                elif crossed_down or (margin_now < 0 and delta < -0.5):
                                    arb_signal = "NO"
                                    
                                if arb_signal:
                                    h_close = mkt["hours_to_close"]

                                    # GHOST_TRADE HARD GATE — compute actual close UTC
                                    # If updated_at is missing or market already closed, kill signal.
                                    updated_at_str = mkt.get("hours_to_close_updated_at")
                                    if not updated_at_str:
                                        log(f"[WX-ARB] GHOST_TRADE_BLOCK market={mkt['id']} reason=NO_TIMESTAMP")
                                        continue
                                    try:
                                        upd = datetime.fromisoformat(updated_at_str)
                                        if upd.tzinfo is None:
                                            upd = upd.replace(tzinfo=timezone.utc)
                                        from datetime import timedelta
                                        actual_close_utc = upd + timedelta(hours=h_close)
                                        actual_h_remaining = (actual_close_utc - now_utc).total_seconds() / 3600
                                        if actual_h_remaining <= 0:
                                            log(f"[WX-ARB] GHOST_TRADE_BLOCK market={mkt['id']} "
                                                f"closed={actual_close_utc.isoformat()} "
                                                f"dead_hours={abs(actual_h_remaining):.1f}h ago")
                                            continue
                                        h_close = actual_h_remaining  # use real remaining time
                                    except Exception as te:
                                        log(f"[WX-ARB] GHOST_TRADE_BLOCK market={mkt['id']} ts_parse_error={te}")
                                        continue

                                    headline = (
                                        f"[WX-ARB] FRONT-RUN: {city.title()} forecast shifted "
                                        f"{delta:+.1f}°C (Now {avg_temp:.1f}°C). "
                                        f"Threshold is {target_c:.1f}°C. Trade {arb_signal}."
                                    )
                                    
                                    market_price = mkt["yes_price"] if arb_signal == "YES" else mkt["no_price"]
                                    edge = (0.99 - (market_price or 0.5)) * 100
                                    
                                    if edge > 5: # Only act if there's real edge
                                        log(f"[WX-ARB] Found opportunity on {mkt['id']}: {headline}")
                                        
                                        now_iso = datetime.now(timezone.utc).isoformat()
                                        conn.execute(
                                            '''INSERT INTO ai_signals 
                                               (market_id, trade, confidence, edge_estimate_cents, reasoning, 
                                                time_sensitivity, signal_quality, created_at, model_used, research_block_fetched,
                                                sources_reviewed)
                                               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)''',
                                            (mkt["id"], arb_signal, 95, round(edge, 1), 
                                             f"Algorithmic Weather Arbitrage: API forecast for {city.title()} shifted by {delta:+.1f}°C in the critical T-{h_close:.1f}h window, crossing or solidifying the threshold of {target_c:.1f}°C.",
                                             "ACT_NOW", "STRONG", now_iso, "alg-wx-arb", 1, 1)
                                        )
                                        conn.commit()
                                        
                    except Exception as e:
                        log(f"[WX-ARB] Error fetching city {city}: {e}")
                        
                    await asyncio.sleep(0.5) # Rate limit
                    
        except Exception as e:
            log(f"[WX-ARB] Outer loop error: {e}")
            
        # Poll every 5 minutes (300s) to catch forecast updates quickly
        await asyncio.sleep(300)
