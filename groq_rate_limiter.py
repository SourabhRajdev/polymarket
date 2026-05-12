#!/usr/bin/env python3
"""
GROQ Rate Limiter + Multi-Key Router

Manages 3 Groq API keys with intelligent rotation:
  • Key 1: Primary (Relevance matching)
  • Key 2: Impact assessment
  • Key 3: Fallback (overflow + 429 recovery)

Tracks RPM (requests/minute) per key, auto-rotates on limits.
"""

import asyncio
import time
from collections import defaultdict
from datetime import datetime, timedelta
from typing import Optional
import httpx
import json


class GroqKeyRotator:
    def __init__(self, keys: list[str]):
        """
        Initialize rotator with 3 Groq API keys.
        
        Args:
            keys: list of 3 Groq API keys in order:
                  [relevance_key, impact_key, fallback_key]
        """
        self.keys = keys[:3]  # Enforce exactly 3 keys
        self.current_idx = 0
        
        # Track requests per minute per key
        self.request_history = defaultdict(list)  # key_idx -> [timestamps]
        
        # Rotation stats
        self.rotations = defaultdict(int)  # key_idx -> rotation count
        self.last_rotation = datetime.now()
        
        self.RPM_LIMIT = 20  # Stay well below 30 RPM limit (2/3 safety)
        self.MODEL = "llama-3.1-8b-instant"
        self.BASE_URL = "https://api.groq.com/openai/v1/chat/completions"
    
    def get_current_key(self) -> str:
        """Get current active key."""
        return self.keys[self.current_idx]
    
    def get_key_for_task(self, task: str) -> str:
        """
        Get the best key for a specific task.
        
        Args:
            task: "relevance" | "impact" | "any"
        
        Returns:
            API key string
        """
        if task == "relevance":
            return self.keys[0]  # Key 1: Relevance
        elif task == "impact":
            return self.keys[1]  # Key 2: Impact assessment
        else:
            return self.get_best_available_key()
    
    def get_best_available_key(self) -> str:
        """
        Find key with lowest request count in current minute.
        Rotates if current key is approaching RPM limit.
        """
        now = datetime.now()
        min_ago = now - timedelta(minutes=1)
        
        key_loads = []
        for idx, key in enumerate(self.keys):
            # Count requests in last minute
            recent = [ts for ts in self.request_history[idx] if ts > min_ago]
            key_loads.append((idx, len(recent)))
        
        # Find key with lowest load
        best_idx, best_load = min(key_loads, key=lambda x: x[1])
        
        # If best key is approaching limit, rotate anyway
        if best_load >= self.RPM_LIMIT * 0.8:  # 80% of limit
            self.rotate_key(reason=f"approaching_limit (load={best_load})")
            return self.get_current_key()
        
        # Switch to best key if different from current
        if best_idx != self.current_idx:
            self.current_idx = best_idx
        
        return self.keys[best_idx]
    
    def rotate_key(self, reason: str = "rotation"):
        """Rotate to next key."""
        old_idx = self.current_idx
        self.current_idx = (self.current_idx + 1) % len(self.keys)
        self.rotations[self.current_idx] += 1
        self.last_rotation = datetime.now()
        
        print(f"[GROQ] Key rotation: {old_idx}→{self.current_idx} ({reason})")
    
    def record_request(self, key_idx: int):
        """Record a successful request for rate tracking."""
        self.request_history[key_idx].append(datetime.now())
        
        # Cleanup old entries (older than 2 minutes)
        cutoff = datetime.now() - timedelta(minutes=2)
        self.request_history[key_idx] = [
            ts for ts in self.request_history[key_idx] if ts > cutoff
        ]
    
    def get_stats(self) -> dict:
        """Get current rate limiting stats."""
        now = datetime.now()
        min_ago = now - timedelta(minutes=1)
        
        stats = {}
        for idx, key in enumerate(self.keys):
            recent = [ts for ts in self.request_history[idx] if ts > min_ago]
            stats[idx] = {
                "key": key[:20] + "...",
                "rpm_current": len(recent),
                "rpm_limit": self.RPM_LIMIT,
                "safe": len(recent) < self.RPM_LIMIT,
                "rotations": self.rotations[idx],
            }
        return stats
    
    async def call_groq(
        self,
        prompt: str,
        task: str = "any",
        temperature: float = 0.1,
        max_tokens: int = 2000,
    ) -> tuple[Optional[str], bool]:
        """
        Call Groq API with automatic key rotation on rate limit.
        
        Args:
            prompt: The prompt to send
            task: "relevance" | "impact" | "any"
            temperature: Model temperature
            max_tokens: Max response tokens
        
        Returns:
            (response_text, success) tuple
        """
        key = self.get_key_for_task(task)
        key_idx = self.keys.index(key)
        
        headers = {
            "Authorization": f"Bearer {key}",
            "Content-Type": "application/json",
        }
        
        payload = {
            "model": self.MODEL,
            "messages": [{"role": "user", "content": prompt}],
            "temperature": temperature,
            "max_tokens": max_tokens,
        }
        
        try:
            async with httpx.AsyncClient(timeout=30) as client:
                response = await client.post(
                    self.BASE_URL,
                    json=payload,
                    headers=headers,
                )
            
            # Success
            if response.status_code == 200:
                self.record_request(key_idx)
                data = response.json()
                text = data.get("choices", [{}])[0].get("message", {}).get("content", "")
                return (text, True)
            
            # Rate limit hit
            elif response.status_code == 429:
                print(f"[GROQ] 429 on key {key_idx}, rotating...")
                self.rotate_key(reason="429_rate_limit")
                # Retry with new key (recursive call)
                await asyncio.sleep(0.5)
                return await self.call_groq(prompt, task, temperature, max_tokens)
            
            # Other error
            else:
                print(f"[GROQ] Error {response.status_code}: {response.text[:100]}")
                return (None, False)
        
        except Exception as e:
            print(f"[GROQ] Exception: {str(e)[:100]}")
            return (None, False)


# Global instance
_rotator: Optional[GroqKeyRotator] = None

def init_rotator(keys: list[str]):
    """Initialize global rotator with 3 API keys."""
    global _rotator
    _rotator = GroqKeyRotator(keys)
    print(f"[GROQ] Initialized rotator with {len(keys)} keys")

def get_rotator() -> GroqKeyRotator:
    """Get global rotator instance."""
    global _rotator
    if _rotator is None:
        raise RuntimeError("Rotator not initialized. Call init_rotator() first.")
    return _rotator

async def call_groq(prompt: str, task: str = "any") -> str:
    """Call Groq with automatic routing."""
    rotator = get_rotator()
    text, success = await rotator.call_groq(prompt, task)
    return text or ""
