import sqlite3

try:
    conn = sqlite3.connect("polymarket_research.db")
    conn.row_factory = sqlite3.Row
    rows = conn.execute("""
        SELECT a.market_id, m.question, a.trade, a.confidence, a.edge_estimate_cents, a.reasoning
        FROM ai_signals a
        JOIN markets m ON a.market_id = m.id
        WHERE a.trade IN ('YES', 'NO')
        GROUP BY a.market_id
        ORDER BY a.confidence DESC, a.edge_estimate_cents DESC
        LIMIT 10
    """).fetchall()

    if not rows:
        print("No ai signals found.")
    else:
        print("--- EXISTING SIGNALS ---")
        for i, r in enumerate(rows, 1):
            print(f"{i}. {r['question']}")
            print(f"Trade: {r['trade']} (Confidence: {r['confidence']}%, Edge: {r['edge_estimate_cents']}¢)")
            print(f"Reasoning: {r['reasoning']}\n")
except Exception as e:
    print("Error:", e)
