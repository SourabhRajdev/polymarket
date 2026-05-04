#!/usr/bin/env python3
"""
monitor.py — Polymarket Signal Pipeline Terminal Dashboard
Run: python3 monitor.py
No pip installs required. Pure stdlib curses.
Read-only. Never writes to the DB.
"""

import curses
import sqlite3
import json
import os
import time
from datetime import datetime, timezone

DB_PATH  = os.path.join(os.path.dirname(__file__), "polymarket_research.db")
LOG_PATH = "/tmp/pipeline_live.log"
REFRESH  = 2  # seconds

# ── Color pair indices ────────────────────────────────────────────────────────
C_HEADER   = 1   # bright white on dark blue
C_LABEL    = 2   # cyan
C_GREEN    = 3   # green (YES / positive)
C_RED      = 4   # red   (NO / negative / alert)
C_YELLOW   = 5   # yellow (warnings / edge)
C_DIM      = 6   # dim white (secondary text)
C_TITLE    = 7   # bold white
C_BORDER   = 8   # blue borders
C_MAGENTA  = 9   # magenta (model name)
C_PULSE    = 10  # bright cyan (live numbers)


def open_db():
    conn = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True,
                           timeout=10, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def q(conn, sql, params=()):
    try:
        return conn.execute(sql, params).fetchall()
    except Exception:
        return []


def q1(conn, sql, params=()):
    try:
        r = conn.execute(sql, params).fetchone()
        return r[0] if r else None
    except Exception:
        return None


def fetch_data(conn):
    data = {}

    # ── System Pulse ─────────────────────────────────────────────────────────
    data["markets_active"]   = q1(conn, "SELECT COUNT(*) FROM markets WHERE active=1") or 0
    data["events_60m"]       = q1(conn,
        "SELECT COUNT(*) FROM raw_events WHERE ingested_at > datetime('now','-60 minutes')") or 0
    data["signals_today"]    = q1(conn,
        "SELECT COUNT(*) FROM ai_signals WHERE created_at > date('now')") or 0

    # Executable = in top_signals payload with max_safe_size_dollars > 0
    data["executable"]       = 0
    ts_row = q1(conn, "SELECT payload FROM top_signals ORDER BY fetched_at DESC LIMIT 1")
    data["top_signals_raw"]  = ts_row
    if ts_row:
        try:
            payload = json.loads(ts_row)
            sigs = payload.get("signals", [])
            data["executable"] = sum(1 for s in sigs if (s.get("max_safe_size_dollars") or 0) > 0)
            data["top_signals"] = sigs[:5]
        except Exception:
            data["top_signals"] = []
    else:
        data["top_signals"] = []

    # ── LLM Engine ───────────────────────────────────────────────────────────
    data["active_model"] = q1(conn,
        "SELECT model_used FROM ai_signals ORDER BY created_at DESC LIMIT 1") or "—"
    data["scored_1h"] = q1(conn,
        "SELECT COUNT(*) FROM ai_signals WHERE created_at > datetime('now','-60 minutes')") or 0

    data["last_ops"] = q(conn,
        """SELECT a.trade, a.confidence, a.edge_estimate_cents, a.signal_quality,
                  a.model_used, a.created_at, a.skip_reason,
                  m.question
           FROM ai_signals a JOIN markets m ON m.id = a.market_id
           ORDER BY a.created_at DESC LIMIT 5""")

    # ── Price Shocks ─────────────────────────────────────────────────────────
    data["shocks"] = q(conn,
        """SELECT headline, ingested_at,
                  json_extract(metadata,'$.signed_delta_cents') as delta
           FROM raw_events
           WHERE event_type='price_shock'
           ORDER BY ingested_at DESC LIMIT 5""")

    # ── Weather Arb ──────────────────────────────────────────────────────────
    data["wx_arbs"] = q(conn,
        """SELECT a.trade, a.edge_estimate_cents, a.created_at, m.question
           FROM ai_signals a JOIN markets m ON m.id = a.market_id
           WHERE a.model_used='alg-wx-arb'
           ORDER BY a.created_at DESC LIMIT 3""")

    # ── Pipeline health proxy ─────────────────────────────────────────────────
    data["events_5m"] = q1(conn,
        "SELECT COUNT(*) FROM raw_events WHERE ingested_at > datetime('now','-5 minutes')") or 0
    data["news_signals_5m"] = q1(conn,
        "SELECT COUNT(*) FROM news_signals WHERE created_at > datetime('now','-5 minutes')") or 0
    data["last_event_at"] = q1(conn,
        "SELECT MAX(ingested_at) FROM raw_events") or "—"

    return data


def tail_log(n=6):
    try:
        with open(LOG_PATH, "r") as f:
            lines = f.readlines()
        clean = [l.rstrip() for l in lines if l.strip() and
                 "Nitter" not in l and "SOCIAL" not in l and
                 "KALSHI" not in l and "401" not in l]
        return clean[-n:]
    except Exception:
        return ["[log not found]"]


def trunc(s, n):
    s = str(s or "")
    return s if len(s) <= n else s[:n-1] + "…"


def fmt_time(iso):
    try:
        dt = datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
        return dt.strftime("%H:%M:%S")
    except Exception:
        return "??:??:??"


def fmt_delta(delta):
    try:
        d = float(delta)
        sign = "+" if d >= 0 else ""
        return f"{sign}{d:.1f}¢"
    except Exception:
        return "  ?¢ "


def color_delta(d):
    try:
        return C_GREEN if float(d) >= 0 else C_RED
    except Exception:
        return C_DIM


def draw_hline(win, y, x, width, char="─"):
    try:
        win.addstr(y, x, char * width, curses.color_pair(C_BORDER))
    except curses.error:
        pass


def safe_add(win, y, x, text, attr=0):
    try:
        h, w = win.getmaxyx()
        if y >= h - 1 or x >= w:
            return
        avail = w - x - 1
        if avail <= 0:
            return
        win.addstr(y, x, str(text)[:avail], attr)
    except curses.error:
        pass


def draw_box_title(win, y, x, w, title, pair=C_HEADER):
    safe_add(win, y, x, "┌" + "─" * (w - 2) + "┐", curses.color_pair(C_BORDER))
    label = f" {title} "
    lx = x + (w - len(label)) // 2
    safe_add(win, y, lx, label, curses.color_pair(pair) | curses.A_BOLD)


def draw_screen(stdscr, data):
    stdscr.erase()
    H, W = stdscr.getmaxyx()
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    # ── Top bar ───────────────────────────────────────────────────────────────
    top_bar = f" POLYMARKET SIGNAL MONITOR  ─  {now} "
    safe_add(stdscr, 0, 0, "█" * W, curses.color_pair(C_HEADER) | curses.A_BOLD)
    safe_add(stdscr, 0, max(0, (W - len(top_bar)) // 2), top_bar,
             curses.color_pair(C_HEADER) | curses.A_BOLD)

    row = 1

    # ── SYSTEM PULSE ─────────────────────────────────────────────────────────
    safe_add(stdscr, row, 0, "─" * W, curses.color_pair(C_BORDER))
    row += 1
    pulse_label = " SYSTEM PULSE "
    safe_add(stdscr, row, 0, pulse_label, curses.color_pair(C_LABEL) | curses.A_BOLD)

    # four pulse boxes across the row
    cols = [
        ("MARKETS",  f"{data['markets_active']:,}"),
        ("EVT/60m",  f"{data['events_60m']:,}"),
        ("SIG TODAY",f"{data['signals_today']}"),
        ("EXECUTABLE",f"{data['executable']}"),
    ]
    pulse_x = len(pulse_label) + 2
    box_w = max(18, (W - pulse_x) // len(cols))
    for i, (label, val) in enumerate(cols):
        bx = pulse_x + i * box_w
        vc = C_PULSE if (i < 2) else (C_GREEN if int(val or 0) > 0 else C_RED)
        safe_add(stdscr, row, bx, f"│ {label}: ", curses.color_pair(C_DIM))
        safe_add(stdscr, row, bx + 4 + len(label), val,
                 curses.color_pair(vc) | curses.A_BOLD)

    row += 1
    # health sub-row
    ev5  = data["events_5m"]
    ns5  = data["news_signals_5m"]
    last = fmt_time(data["last_event_at"])
    health_str = (f"  ingest/5m: {ev5:3d} events │ matched/5m: {ns5:3d} news_signals │ "
                  f"last event: {last}")
    ec = C_GREEN if ev5 > 0 else C_RED
    safe_add(stdscr, row, 0, health_str, curses.color_pair(ec))
    row += 1
    safe_add(stdscr, row, 0, "─" * W, curses.color_pair(C_BORDER))
    row += 1

    # ── MIDDLE SPLIT ─────────────────────────────────────────────────────────
    mid_top = row
    left_w  = W // 2
    right_w = W - left_w

    # left panel header
    safe_add(stdscr, row, 0, "┌" + "─" * (left_w - 2) + "┐",
             curses.color_pair(C_BORDER))
    safe_add(stdscr, row, 2, " LLM ENGINE ", curses.color_pair(C_LABEL) | curses.A_BOLD)
    # right panel header
    safe_add(stdscr, row, left_w, "┌" + "─" * (right_w - 2) + "┐",
             curses.color_pair(C_BORDER))
    safe_add(stdscr, row, left_w + 2, " MARKET PHYSICS ",
             curses.color_pair(C_LABEL) | curses.A_BOLD)
    row += 1

    # --- LEFT: LLM Engine ---
    lr = row
    safe_add(stdscr, lr, 1, "Model: ", curses.color_pair(C_DIM))
    safe_add(stdscr, lr, 8, trunc(data["active_model"], left_w - 10),
             curses.color_pair(C_MAGENTA) | curses.A_BOLD)
    lr += 1
    sc1h = data["scored_1h"]
    safe_add(stdscr, lr, 1, "Scored/1h: ", curses.color_pair(C_DIM))
    safe_add(stdscr, lr, 12, str(sc1h),
             curses.color_pair(C_GREEN if sc1h > 0 else C_RED) | curses.A_BOLD)
    lr += 1
    safe_add(stdscr, lr, 1, "─" * (left_w - 3), curses.color_pair(C_BORDER))
    lr += 1
    safe_add(stdscr, lr, 1, "LAST OPERATIONS", curses.color_pair(C_DIM) | curses.A_BOLD)
    lr += 1

    ops = data.get("last_ops", [])
    if not ops:
        safe_add(stdscr, lr, 2, "no signals yet", curses.color_pair(C_DIM))
        lr += 1
    for op in ops[:4]:
        if lr >= H - 8:
            break
        trade = op["trade"] or "SKIP"
        conf  = op["confidence"] or 0
        edge  = op["edge_estimate_cents"] or 0
        qual  = op["signal_quality"] or ""
        q_text = trunc(op["question"], left_w - 4)
        t_col = C_GREEN if trade == "YES" else (C_RED if trade == "NO" else C_DIM)
        safe_add(stdscr, lr, 2, q_text, curses.color_pair(C_DIM))
        lr += 1
        safe_add(stdscr, lr, 3,
                 f"{trade:<4} {conf:>3}%  {edge:>+6.1f}¢  {qual}",
                 curses.color_pair(t_col) | curses.A_BOLD)
        lr += 1

    # --- RIGHT: Market Physics ---
    rr = row
    safe_add(stdscr, rr, left_w + 1, "PRICE SHOCKS",
             curses.color_pair(C_YELLOW) | curses.A_BOLD)
    rr += 1

    shocks = data.get("shocks", [])
    if not shocks:
        safe_add(stdscr, rr, left_w + 2, "none detected yet", curses.color_pair(C_DIM))
        rr += 1
    for sh in shocks[:4]:
        if rr >= H - 8:
            break
        ts   = fmt_time(sh["ingested_at"])
        dt   = sh["delta"]
        hl   = trunc(sh["headline"] or "", right_w - 14)
        # strip [PRICE SHOCK] prefix
        hl = hl.replace("[PRICE SHOCK] ", "").replace("[WX-ARB] ", "")
        dc = color_delta(dt)
        safe_add(stdscr, rr, left_w + 1, f"{ts} ", curses.color_pair(C_DIM))
        safe_add(stdscr, rr, left_w + 10, f"{fmt_delta(dt):>7} ", curses.color_pair(dc) | curses.A_BOLD)
        safe_add(stdscr, rr, left_w + 19, trunc(hl, right_w - 21), curses.color_pair(C_DIM))
        rr += 1

    rr += 1
    safe_add(stdscr, rr, left_w + 1, "WEATHER ARB", curses.color_pair(C_YELLOW) | curses.A_BOLD)
    rr += 1
    wx = data.get("wx_arbs", [])
    if not wx:
        safe_add(stdscr, rr, left_w + 2, "none (ghost gate active)", curses.color_pair(C_DIM))
        rr += 1
    for w in wx[:3]:
        if rr >= H - 8:
            break
        ts   = fmt_time(w["created_at"])
        side = w["trade"]
        edge = w["edge_estimate_cents"] or 0
        q_   = trunc(w["question"], right_w - 20)
        sc   = C_GREEN if side == "YES" else C_RED
        safe_add(stdscr, rr, left_w + 1,
                 f"{ts} {side:<3} {edge:>+5.1f}¢  {q_}",
                 curses.color_pair(sc))
        rr += 1

    # fill left/right borders down to execution tape
    mid_bottom = max(lr, rr) + 1
    for y in range(row, mid_bottom):
        safe_add(stdscr, y, 0, "│", curses.color_pair(C_BORDER))
        safe_add(stdscr, y, left_w - 1, "│", curses.color_pair(C_BORDER))
        safe_add(stdscr, y, W - 1, "│", curses.color_pair(C_BORDER))

    safe_add(stdscr, mid_bottom, 0,
             "└" + "─" * (left_w - 2) + "┘" + "└" + "─" * (right_w - 2) + "┘",
             curses.color_pair(C_BORDER))
    row = mid_bottom + 1

    # ── EXECUTION TAPE ───────────────────────────────────────────────────────
    safe_add(stdscr, row, 0, "─" * W, curses.color_pair(C_BORDER))
    row += 1
    safe_add(stdscr, row, 0, " EXECUTION TAPE — TOP SIGNALS ",
             curses.color_pair(C_LABEL) | curses.A_BOLD)
    row += 1

    hdr = f"  {'#':>2}  {'TIME':8}  {'MARKET':<40}  {'SIDE':<4}  {'CONF':>4}  {'SAE':>6}  {'DEPLOY':>8}"
    safe_add(stdscr, row, 0, hdr, curses.color_pair(C_DIM) | curses.A_BOLD)
    row += 1
    safe_add(stdscr, row, 0, "─" * W, curses.color_pair(C_BORDER))
    row += 1

    sigs = data.get("top_signals", [])
    if not sigs:
        safe_add(stdscr, row, 2, "no executable signals yet — pipeline building signal queue",
                 curses.color_pair(C_DIM))
        row += 1
    for i, sig in enumerate(sigs[:5]):
        if row >= H - 4:
            break
        ts    = fmt_time(sig.get("created_at", ""))
        mkt   = trunc(sig.get("question", "—"), 40)
        trade = sig.get("trade", "?")
        conf  = sig.get("confidence", 0)
        sae   = sig.get("slippage_adjusted_edge_cents", 0) or 0
        dep   = sig.get("max_safe_size_dollars", 0) or 0
        tc    = C_GREEN if trade == "YES" else C_RED
        line  = f"  {i+1:>2}  {ts:8}  {mkt:<40}  "
        safe_add(stdscr, row, 0, line, curses.color_pair(C_DIM))
        x_trade = len(line)
        safe_add(stdscr, row, x_trade, f"{trade:<4}", curses.color_pair(tc) | curses.A_BOLD)
        rest = f"  {conf:>3}%  {sae:>+6.1f}¢  ${dep:>7,.0f}"
        safe_add(stdscr, row, x_trade + 4, rest, curses.color_pair(C_YELLOW))
        row += 1

    # ── PIPELINE LOG ─────────────────────────────────────────────────────────
    safe_add(stdscr, row, 0, "─" * W, curses.color_pair(C_BORDER))
    row += 1
    if row < H - 1:
        safe_add(stdscr, row, 0, " PIPELINE LOG ",
                 curses.color_pair(C_LABEL) | curses.A_BOLD)
        row += 1
    log_lines = tail_log(max(1, H - row - 1))
    for line in log_lines:
        if row >= H - 1:
            break
        # color-code by content
        lc = C_DIM
        if "GROQ" in line or "GEMINI" in line:
            lc = C_MAGENTA
        elif "SIGNAL" in line or "SCORED" in line or "TRADE" in line:
            lc = C_GREEN
        elif "ERROR" in line or "ALERT" in line or "429" in line:
            lc = C_RED
        elif "SHOCK" in line:
            lc = C_YELLOW
        elif "RELEVANCE" in line or "TEMPORAL" in line:
            lc = C_LABEL
        safe_add(stdscr, row, 1, trunc(line, W - 2), curses.color_pair(lc))
        row += 1

    # ── Footer ────────────────────────────────────────────────────────────────
    footer = f" q=quit  r=refresh  ↑↓=scroll │ refreshing every {REFRESH}s "
    safe_add(stdscr, H - 1, 0, " " * W, curses.color_pair(C_HEADER))
    safe_add(stdscr, H - 1, 0, footer, curses.color_pair(C_HEADER) | curses.A_BOLD)

    stdscr.refresh()


def init_colors():
    curses.start_color()
    curses.use_default_colors()
    curses.init_pair(C_HEADER,  curses.COLOR_BLACK,  curses.COLOR_CYAN)
    curses.init_pair(C_LABEL,   curses.COLOR_CYAN,   -1)
    curses.init_pair(C_GREEN,   curses.COLOR_GREEN,  -1)
    curses.init_pair(C_RED,     curses.COLOR_RED,    -1)
    curses.init_pair(C_YELLOW,  curses.COLOR_YELLOW, -1)
    curses.init_pair(C_DIM,     curses.COLOR_WHITE,  -1)
    curses.init_pair(C_TITLE,   curses.COLOR_WHITE,  -1)
    curses.init_pair(C_BORDER,  curses.COLOR_BLUE,   -1)
    curses.init_pair(C_MAGENTA, curses.COLOR_MAGENTA,-1)
    curses.init_pair(C_PULSE,   curses.COLOR_CYAN,   -1)


def main(stdscr):
    curses.curs_set(0)
    stdscr.nodelay(True)
    stdscr.timeout(REFRESH * 1000)
    init_colors()

    conn = None
    err_msg = ""
    try:
        conn = open_db()
    except Exception as e:
        err_msg = str(e)

    while True:
        ch = stdscr.getch()
        if ch in (ord('q'), ord('Q'), 27):
            break
        if ch == curses.KEY_RESIZE:
            curses.resizeterm(*stdscr.getmaxyx())

        if conn is None:
            stdscr.erase()
            safe_add(stdscr, 1, 2, f"DB connection failed: {err_msg}",
                     curses.color_pair(C_RED) | curses.A_BOLD)
            safe_add(stdscr, 2, 2, f"Expected: {DB_PATH}", curses.color_pair(C_DIM))
            safe_add(stdscr, 3, 2, "Press q to quit", curses.color_pair(C_DIM))
            stdscr.refresh()
        else:
            try:
                data = fetch_data(conn)
                draw_screen(stdscr, data)
            except Exception as e:
                try:
                    safe_add(stdscr, 0, 0, f"render error: {e}", curses.color_pair(C_RED))
                    stdscr.refresh()
                except Exception:
                    pass


if __name__ == "__main__":
    try:
        curses.wrapper(main)
    except KeyboardInterrupt:
        pass
    finally:
        print("\nMonitor closed.")
