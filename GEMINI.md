# Polymarket Live: Institutional Quant Architecture

## Core Philosophy
This project operates as an Institutional-Grade Mid-Frequency Statistical Arbitrage Engine. All code and analysis must adhere to high-signal, zero-filler, and mathematically validated standards.

## The 4-Engine Intelligence Pipeline
1.  **Engine 1 (Ingestion):** High-concurrency `asyncio` pollers (Serper, RSS, NewsAPI, Price Shocks).
2.  **Engine 2 (Relevance):** Vectorized BM25 + SentenceTransformer (all-MiniLM-L6-v2) scoring for semantic market matching.
3.  **Engine 3 (The Brain):** Deep Research + LLM Scoring (Groq Llama 3.3 70B / Gemini 2.5).
4.  **Engine 4 (The Gatekeeper):** 13-Check Gate enforcing the "Ghost Trade Lock" and SAE (Slippage-Adjusted Edge) math.

## Critical Procedures
- **Market Categorization:** Always ensure markets are categorized (using `infer_event_category`) before generating Serper queries. This is vital for the "Market-Derived News Engine."
- **Ghost Trade Lock:** Rigorously protect against temporal rot. Signals > 180m old are suppressed.
- **Accuracy Tracking:** Hourly Brier scoring is mandatory for dynamic source calibration.

## Operational Standards
- **SQLite WAL Mode:** Must remain on for all connections.
- **Model Rotation:** Groq model index mutations must be guarded by `async with _groq_idx_lock`.
