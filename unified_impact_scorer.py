#!/usr/bin/env python3
"""
UNIFIED IMPACT SCORER — Pure AI-based (Groq/Gemini)

Single module that assesses news impact across 4 dimensions:
  1. Source Impact - Who reported it? (credibility, reach, authority)
  2. Quantity - How many outlets covered same event within 5min?
  3. Freshness - How old is the news? (breaking vs stale)
  4. Market Impact - Will this type of news move THIS specific market?

Output: Single impact_score (0-100) + reasoning
No algorithms. Pure LLM judgment.
"""

import json
import asyncio
from datetime import datetime, timedelta, timezone
from typing import Optional


async def assess_news_impact(
    event: dict,
    market: dict,
    recent_events: list[dict],
    call_llm_fn,
    llm_model: str = "groq"
) -> dict:
    """
    Unified AI impact assessment across 4 dimensions.
    
    Args:
        event: {headline, source, body, published_at, url, ...}
        market: {id, question, category, yes_price, volume_24h, ...}
        recent_events: list of news from past 5min (for quantity calculation)
        call_llm_fn: async function(prompt, model_name) -> response_text
        llm_model: "groq" or "gemini"
    
    Returns:
        {
            "impact_score": 0-100,
            "reasoning": "explanation",
            "source_impact": 0-100,
            "quantity_impact": 0-100,
            "freshness_impact": 0-100,
            "market_impact": 0-100,
        }
    """
    
    # Count how many sources covered same/similar event in past 5min
    same_event_count = count_same_event_sources(event, recent_events)
    
    # Parse publication time
    pub_time = parse_time(event.get("published_at", ""))
    try:
        if pub_time:
            now_utc = datetime.now(timezone.utc)
            # Ensure both are timezone-aware for comparison
            if pub_time.tzinfo is None:
                pub_time = pub_time.replace(tzinfo=timezone.utc)
            age_minutes = (now_utc - pub_time).total_seconds() / 60
        else:
            age_minutes = 999
    except Exception:
        age_minutes = 999
    
    prompt = f"""
You are a Market Impact Analyst. Assess the impact of this news on the specified market.

EVALUATE across 4 dimensions (each 0-100):

1. SOURCE IMPACT
   - Who reported it? (Reuters/AP/Bloomberg = 90+, BBC/NYT = 80+, Bloggers = 40-)
   - Is it primary source or repetition?
   - Author credibility/authority if social
   
2. QUANTITY IMPACT
   - How many outlets reported SAME/SIMILAR event in last 5 minutes?
   - {same_event_count} other sources covering this event
   - Consensus signal = higher impact (will move markets)
   
3. FRESHNESS IMPACT
   - How old is the news? ({age_minutes:.1f} minutes old)
   - Breaking (0-5min) = 100, Fresh (5-30min) = 90, Standard (30-120) = 70, Stale (120+) = 30
   
4. MARKET IMPACT
   - Will THIS type of news affect THIS specific market?
   - Market: {market.get('question', 'Unknown')}
   - Market Category: {market.get('category', 'Unknown')}
   - Does this news directly impact the market outcome?

NEWS:
Headline: {event.get('headline', '')}
Source: {event.get('source', 'Unknown')}
Body: {event.get('body', '')[:500]}
Published: {event.get('published_at', 'Unknown')}
URL: {event.get('url', 'N/A')}

TASK:
Return ONLY valid JSON (no markdown, no comments):
{{
  "source_impact": <0-100>,
  "quantity_impact": <0-100>,
  "freshness_impact": <0-100>,
  "market_impact": <0-100>,
  "overall_impact": <0-100>,
  "reasoning": "Brief explanation of why this news has this impact level"
}}

Be decisive. Scores 70+ are high-impact, 50-70 medium, <50 low.
"""
    
    try:
        response = await call_llm_fn(prompt, llm_model)
        
        # Parse JSON response
        if isinstance(response, str):
            response = response.strip()
            if response.startswith("```json"):
                response = response[7:]
            if response.startswith("```"):
                response = response[3:]
            if response.endswith("```"):
                response = response[:-3]
            response = response.strip()
            
            result = json.loads(response)
        else:
            result = response
        
        # Validate and return
        return {
            "impact_score": min(100, max(0, result.get("overall_impact", 50))),
            "source_impact": min(100, max(0, result.get("source_impact", 50))),
            "quantity_impact": min(100, max(0, result.get("quantity_impact", 50))),
            "freshness_impact": min(100, max(0, result.get("freshness_impact", 50))),
            "market_impact": min(100, max(0, result.get("market_impact", 50))),
            "reasoning": result.get("reasoning", "Assessment complete"),
            "same_event_sources": same_event_count,
            "age_minutes": round(age_minutes, 1),
        }
        
    except Exception as e:
        # Fallback on error — if relevance filter passed it, assume reasonable impact
        return {
            "impact_score": 65,  # Mid-range default (relevance filter vetted quality)
            "source_impact": 70,
            "quantity_impact": 50,
            "freshness_impact": min(90, max(30, 100 - age_minutes / 10)),  # Age-based freshness
            "market_impact": 60,
            "reasoning": f"Default assessment (LLM unavailable)",
            "same_event_sources": same_event_count,
            "age_minutes": round(age_minutes, 1),
        }


def count_same_event_sources(current_event: dict, recent_events: list[dict]) -> int:
    """Count how many other sources reported the same event in past 5min."""
    if not recent_events:
        return 0
    
    current_headline = (current_event.get("headline") or "").lower()
    keywords = set(current_headline.split())
    
    # Remove stop words
    stop = {"the", "a", "an", "is", "are", "was", "were", "be", "been", "and", "or", "but", "in", "on", "at", "to", "for", "of"}
    keywords = {w for w in keywords if len(w) > 2 and w not in stop}
    
    count = 0
    for other in recent_events:
        if other.get("id") == current_event.get("id"):
            continue
        
        other_headline = (other.get("headline") or "").lower()
        other_keywords = set(other_headline.split())
        other_keywords = {w for w in other_keywords if len(w) > 2 and w not in stop}
        
        # If 50%+ keyword overlap, it's the same event
        overlap = len(keywords & other_keywords)
        if overlap >= len(keywords) * 0.5:
            count += 1
    
    return count


def parse_time(timestamp_str: Optional[str]) -> Optional[datetime]:
    """Parse ISO 8601 or RFC 2822 timestamp."""
    if not timestamp_str:
        return None
    
    try:
        # Try ISO 8601
        if "T" in timestamp_str:
            return datetime.fromisoformat(timestamp_str.replace("Z", "+00:00"))
        
        # Try RFC 2822
        from email.utils import parsedate_to_datetime
        return parsedate_to_datetime(timestamp_str)
    except:
        return None


# Public entry point for pipeline integration
async def enrich_with_impact(
    event: dict,
    market: dict,
    recent_events: list[dict],
    call_llm_fn,
    llm_model: str = "groq"
) -> dict:
    """
    Add impact assessment to event dict.
    """
    impact = await assess_news_impact(event, market, recent_events, call_llm_fn, llm_model)
    
    event["metadata"] = event.get("metadata") or {}
    event["metadata"]["unified_impact"] = impact
    
    return event
