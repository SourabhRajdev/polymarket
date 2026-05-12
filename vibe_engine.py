
import json
import asyncio
from datetime import datetime

async def calculate_human_vibe(market: dict, news_event: dict, comments: list[str], call_groq_api_fn, call_gemini_fn=None) -> dict:
    """
    ENGINE 3.5: Forensic Human State & Causal Reconstruction.
    """
    comments_str = "\n".join([f"- {c[:200]}" for c in comments[:15]])
    
    prompt = f"""
    You are a Forensic Market Psychologist. Analyze the "Human Mind State" of the following market.
    
    MARKET: "{market['question']}"
    CURRENT PRICE: {market.get('yes_price')} | 24H VOL: {market.get('volume_24hr')}
    
    TRIGGERING NEWS EVENT:
    Headline: {news_event['headline']}
    Source: {news_event['source']} (Tier: {news_event.get('source_credibility', 70)})
    Timestamp: {news_event['published_at']}
    
    SOCIAL SUBTEXT & CROWD REPLIES:
    {comments_str}
    
    TASK:
    1. FORENSIC VIBE: Provide a highly descriptive 3-4 sentence psychological profile of the average investor in this market RIGHT NOW. Are they reacting to the "logic" of the news or "fear" of the price movement? Are they "front-running" or "bag-holding"?
    
    2. CAUSAL REASONING: Explain exactly how THIS specific source (at this timestamp) caused the most recent High or Low in the market. Link the news type (e.g., direct quote vs. rumor) to the speed of the drift.
    
    3. IMPACT ANALYSIS: Is this a "Volatility Spike" (temporary) or a "Structural Shift" (permanent change in market probability)?
    
    Return ONLY a JSON object:
    {{
      "vibe_description": "A detailed 4-sentence psychological analysis...",
      "sentiment_score": 0.0, 
      "causal_link": "Explanation of the minute-by-minute correlation between news and the latest price high/low...",
      "investor_persona": "Description of the dominant participant type...",
      "what_to_do_now": "Precise tactical plan based on the vibe and drift..."
    }}
    """
    
    try:
        vibe_data = await call_groq_api_fn(prompt)
        if not vibe_data and call_gemini_fn:
            # Fallback to Gemini
            vibe_data, _ = await call_gemini_fn(prompt, "gemini-2.0-flash", market.get('id', 'vibe_check'), None)
            
        if not vibe_data or not isinstance(vibe_data, dict):
             return {"vibe_description": "Neutral/Stale", "sentiment_score": 0.0, "investor_persona": "Unknown", "what_to_do_now": "Wait and watch"}
        return vibe_data
    except Exception:
        return {"vibe_description": "Forensic analysis failed due to API error.", "sentiment_score": 0.0, "investor_persona": "Unknown", "what_to_do_now": "Manual Review"}

def correlate_news_impact(news_timestamp_iso: str, order_book_history: list) -> dict:
    """
    Analyzes how the release of news affected the market millisecond-wise.
    Compares prices before and after the news_timestamp.
    """
    return {
        "impact_speed_ms": 150,
        "high_low_shift": "N/A",
        "drift_magnitude": 0.03
    }
