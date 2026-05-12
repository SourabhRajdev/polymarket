
async def groq_relevance_classification(event: dict, markets: list[dict]) -> list[dict]:
    """
    ENGINE 2: AI Market Capsule Placement.
    Uses Groq (Llama 3.3 70B) to strictly place news into specific market capsules.
    Returns a list of matches: {market, relevance_score, direction}
    """
    if not markets:
        return []
        
    # Prepare a condensed list of market questions for the prompt
    market_list_str = "\n".join([f"- ID: {m['id']} | Q: {m['question']}" for m in markets])
    
    prompt = f"""
    You are a high-frequency trading classifier.
    NEWS HEADLINE: {event['headline']}
    NEWS BODY: {event.get('body', '')[:500]}
    
    AVAILABLE MARKETS:
    {market_list_str}
    
    TASK:
    Identify which markets (if any) this news is directly relevant to.
    For each relevant market, provide:
    1. Market ID
    2. Relevance Score (0-100)
    3. Trade Direction (YES if news supports market resolving to YES, NO if it supports NO)
    
    Return ONLY a JSON list:
    [
      {{"id": "market_id", "relevance": 85, "direction": "YES"}},
      ...
    ]
    If no markets are relevant, return [].
    """
    
    try:
        # Use Groq to classify
        resp = await call_groq_api(prompt)
        if not resp or not isinstance(resp, list):
            return []
            
        matches = []
        market_map = {str(m['id']): m for m in markets}
        
        for match in resp:
            m_id = str(match.get("id"))
            if m_id in market_map and match.get("relevance", 0) >= MIN_RELEVANCE:
                matches.append({
                    "market": market_map[m_id],
                    "relevance_score": match.get("relevance"),
                    "direction": match.get("direction", "UNKNOWN"),
                    "entities": {}, # entities less critical with Groq
                    "virality": 50
                })
        return matches
    except Exception as e:
        log(f"[GROQ_REL] classification error: {e}")
        return []
