import sqlite3
import os

print(f"GEMINI_API_KEY present: {bool(os.environ.get('GEMINI_API_KEY'))}")
print(f"NEWSAPI_KEY present: {bool(os.environ.get('NEWSAPI_KEY'))}")
print(f"NEWSDATA_KEY present: {bool(os.environ.get('NEWSDATA_KEY'))}")

try:
    conn = sqlite3.connect("polymarket_research.db")
    conn.row_factory = sqlite3.Row
    rows = conn.execute("""
        SELECT m.question, a.trade, a.confidence, a.edge_estimate_cents, a.reasoning, a.created_at
        FROM ai_signals a
        JOIN markets m ON a.market_id = m.id
        WHERE a.trade IN ('YES', 'NO')
        ORDER BY a.confidence DESC, a.created_at DESC
        LIMIT 10
    """).fetchall()

    if not rows:
        print("No ai signals found.")
    else:
        print("--- EXISTING SIGNALS ---")
        for r in rows:
            print(f"Market: {r['question']}")
            print(f"Trade: {r['trade']} (Confidence: {r['confidence']}%, Edge: {r['edge_estimate_cents']}¢)")
            print(f"Reasoning: {r['reasoning']}")
            print("-" * 40)
except Exception as e:
    print("Error:", e)
