"""
Kalshi 15-minute swing bot  (fully automated, speed-tuned)
-----------------------------------------------------------
- Watches the current 15-min market of each series (BTC, ETH, SOL, XRP...) in parallel
- Scores each market by how many times it crosses the 50c target line this window
- Trades only the most volatile one, ONE position at a time
- Swing up   -> buy YES, exit when it swings back down
- Swing down -> buy NO,  exit when it swings back up
- No entries in the last 3 minutes; any open position is closed at that mark
- Never uses more than 25% of the portfolio on a trade
- PAPER mode by default (real prices, fake money). No prompts, no confirmations.

Paper mode needs ONLY the `requests` package (works on iPhone apps like Pythonista / a-Shell).
Not financial advice. Short-term markets are a gamble; fees + spreads eat small edges.
"""
import argparse
import base64
import csv
import math
import os
import sys
import time
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import requests
from requests.adapters import HTTPAdapter


def load_env(path=".env"):
    """Tiny .env reader so no extra packages are needed (good for phones)."""
    try:
        with open(path) as f:
            for line in f:
                line = line.split("#", 1)[0].strip()
                if "=" in line:
                    k, v = line.split("=", 1)
                    os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))
    except OSError:
        pass


load_env()


def env_f(name, default):
    return float(os.getenv(name, default))


# ----------------------------- CONFIG ---------------------------------------
CFG = {
    "ENV": os.getenv("KALSHI_ENV", "demo"),        # demo = Kalshi demo exchange, prod = real money
    "SERIES": [s.strip() for s in os.getenv(
        "SERIES", "KXBTC15M,KXETH15M,KXSOL15M,KXXRP15M").split(",") if s.strip()],
    "PORTFOLIO_FRACTION": env_f("PORTFOLIO_FRACTION", 0.25),    # max 25% per trade
    "PAPER_START_BALANCE": env_f("PAPER_START_BALANCE", 1000),  # dollars, paper only
    # --- speed ---
    "POLL_SECONDS": env_f("POLL_SECONDS", 0.5),            # scan rate when flat
    "POSITION_POLL_SECONDS": env_f("POSITION_POLL_SECONDS", 0.25),  # rate when in a trade
    "ENTRY_SLIPPAGE_CENTS": env_f("ENTRY_SLIPPAGE_CENTS", 2),  # max we pay above the ask
    "EXIT_SLIPPAGE_CENTS": env_f("EXIT_SLIPPAGE_CENTS", 3),    # how far below bid we'll sell
    "PAPER_SLIPPAGE_CENTS": env_f("PAPER_SLIPPAGE_CENTS", 1),  # paper fills are made worse on purpose
    # --- timing ---
    "WINDOW_MINUTES": 15,
    "NO_ENTRY_LAST_SECS": env_f("NO_ENTRY_LAST_SECS", 180),    # last 3 min: no entries
    "FLATTEN_AT_CUTOFF": os.getenv("FLATTEN_AT_CUTOFF", "true").lower() == "true",
    "WARMUP_SECS": env_f("WARMUP_SECS", 120),
    # --- signal ---
    "LOOKBACK_SECS": env_f("LOOKBACK_SECS", 30),
    "ENTRY_MOVE_CENTS": env_f("ENTRY_MOVE_CENTS", 5),
    "MIN_SCORE": env_f("MIN_SCORE", 12),
    "MIN_CROSSINGS": int(env_f("MIN_CROSSINGS", 2)),   # must cross target this many times this window
    "DEADBAND_CENTS": env_f("DEADBAND_CENTS", 2),
    "MAX_SPREAD_CENTS": env_f("MAX_SPREAD_CENTS", 4),
    "MIN_PRICE": env_f("MIN_PRICE", 20),
    "MAX_PRICE": env_f("MAX_PRICE", 80),
    # --- loss protection ---
    "STOP_LOSS_CENTS": env_f("STOP_LOSS_CENTS", 6),
    "TAKE_PROFIT_CENTS": env_f("TAKE_PROFIT_CENTS", 10),
    "REVERSAL_CENTS": env_f("REVERSAL_CENTS", 4),
    "MAX_DAILY_LOSS_PCT": env_f("MAX_DAILY_LOSS_PCT", 0.05),
    "MAX_CONSEC_LOSSES": int(env_f("MAX_CONSEC_LOSSES", 3)),
    "COOLDOWN_SECS": env_f("COOLDOWN_SECS", 900),
    "MAX_TRADES_PER_WINDOW": int(env_f("MAX_TRADES_PER_WINDOW", 2)),
    "STATUS_SECONDS": env_f("STATUS_SECONDS", 30),     # heartbeat line so you can see it's alive
    "TRADE_LOG": "trades.csv",
}

BASES = {
    "demo": "https://demo-api.kalshi.co/trade-api/v2",
    "prod": "https://api.elections.kalshi.com/trade-api/v2",
}


# ----------------------------- KALSHI CLIENT --------------------------------
class Kalshi:
    def __init__(self, env, key_id, key_path):
        self.base = BASES[env]
        self.key_id = key_id
        self.key = None
        if key_path and os.path.exists(key_path):
            from cryptography.hazmat.primitives import serialization  # live mode only
            with open(key_path, "rb") as f:
                self.key = serialization.load_pem_private_key(f.read(), password=None)
        self.s = requests.Session()
        self.s.mount("https://", HTTPAdapter(pool_connections=8, pool_maxsize=16))

    def _headers(self, method, path):
        if not self.key:
            return {}
        from cryptography.hazmat.primitives import hashes
        from cryptography.hazmat.primitives.asymmetric import padding
        ts = str(int(time.time() * 1000))
        msg = (ts + method + "/trade-api/v2" + path).encode()
        sig = self.key.sign(
            msg,
            padding.PSS(mgf=padding.MGF1(hashes.SHA256()),
                        salt_length=padding.PSS.DIGEST_LENGTH),
            hashes.SHA256(),
        )
        return {
            "KALSHI-ACCESS-KEY": self.key_id,
            "KALSHI-ACCESS-TIMESTAMP": ts,
            "KALSHI-ACCESS-SIGNATURE": base64.b64encode(sig).decode(),
            "Content-Type": "application/json",
        }

    def req(self, method, path, params=None, body=None):
        r = self.s.request(method, self.base + path, params=params, json=body,
                           headers=self._headers(method, path), timeout=5)
        if r.status_code == 429:           # rate limited: back off briefly
            time.sleep(0.5)
        r.raise_for_status()
        return r.json()

    def balance_cents(self):
        return self.req("GET", "/portfolio/balance")["balance"]

    def open_markets(self, series):
        return self.req("GET", "/markets",
                        params={"series_ticker": series, "status": "open", "limit": 10})["markets"]

    def market(self, ticker):
        return self.req("GET", f"/markets/{ticker}")["market"]

    def order(self, ticker, action, side, count, price_cents):
        """Immediate-or-cancel limit order: fills instantly at/better than the
        limit or is cancelled. Never rests in the book."""
        body = {
            "ticker": ticker, "action": action, "side": side, "count": count,
            "type": "limit", "time_in_force": "immediate_or_cancel",
            "client_order_id": str(uuid.uuid4()),
        }
        body["yes_price" if side == "yes" else "no_price"] = int(price_cents)
        return self.req("POST", "/portfolio/orders", body=body)["order"]

    def get_order(self, order_id):
        return self.req("GET", f"/portfolio/orders/{order_id}")["order"]


# ----------------------------- HELPERS --------------------------------------
def cents(m, name):
    """Price in cents; supports both cent and dollar-string API fields."""
    v = m.get(name)
    if v is not None:
        return float(v)
    d = m.get(name + "_dollars")
    return float(d) * 100 if d is not None else None


def quote(m):
    yb, ya = cents(m, "yes_bid"), cents(m, "yes_ask")
    if yb is None or ya is None or ya <= 0:
        return None
    nb, na = cents(m, "no_bid"), cents(m, "no_ask")
    nb = 100 - ya if nb is None else nb
    na = 100 - yb if na is None else na
    return {"yes_bid": yb, "yes_ask": ya, "no_bid": nb, "no_ask": na,
            "mid": (yb + ya) / 2, "spread": ya - yb}


def fee_cents(count, price_cents):
    """Kalshi taker fee approx: ceil(0.07 * C * P * (1-P)) dollars -> cents."""
    p = price_cents / 100
    return math.ceil(0.07 * count * p * (1 - p) * 100)


def parse_time(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def now():
    return datetime.now(timezone.utc)


def filled_qty(o):
    for k in ("fill_count", "fill_count_fp"):
        if o.get(k) is not None:
            return int(float(o[k]))
    return None


def avg_price(o, qty, fallback):
    cost = o.get("taker_fill_cost")
    if cost is not None and qty:
        p = float(cost) / qty
        if 1 <= p <= 99:
            return p
    return fallback


def log_trade(row):
    new = not os.path.exists(CFG["TRADE_LOG"])
    with open(CFG["TRADE_LOG"], "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row.keys()))
        if new:
            w.writeheader()
        w.writerow(row)


# ----------------------------- BOT ------------------------------------------
class Bot:
    def __init__(self, api, live):
        self.api = api
        self.live = live
        self.pool = ThreadPoolExecutor(max_workers=max(4, len(CFG["SERIES"])))
        self.hist = {}               # ticker -> deque[(t, mid)]
        self.cache = {}              # series -> (ticker, close_time)
        self.pos = None
        self.paper_balance = CFG["PAPER_START_BALANCE"] * 100
        self.start_balance = self.balance()
        self.realized = 0.0
        self.consec_losses = 0
        self.cooldown_until = 0
        self.trades_in_window = {}
        self.halted = False
        self.day = datetime.now().date()

    def balance(self):
        return self.api.balance_cents() if self.live else self.paper_balance

    # --- market data (parallel, cached) -----------------------------------
    def fetch_series(self, s):
        """Return the current market dict for a series, using a cached ticker so
        most loops are a single light request."""
        try:
            c = self.cache.get(s)
            if c and c[1] > now():
                m = self.api.market(c[0])
                if m.get("status", "open") in ("open", "active"):
                    return m
            ms = [m for m in self.api.open_markets(s) if parse_time(m["close_time"]) > now()]
            if not ms:
                self.cache.pop(s, None)
                return None
            m = min(ms, key=lambda x: parse_time(x["close_time"]))
            self.cache[s] = (m["ticker"], parse_time(m["close_time"]))
            return m
        except Exception as e:
            print(f"[warn] {s}: {e}")
            return None

    def current_markets(self):
        return [m for m in self.pool.map(self.fetch_series, CFG["SERIES"]) if m]

    def record(self, m):
        q = quote(m)
        if not q:
            return None
        h = self.hist.setdefault(m["ticker"], deque(maxlen=1200))
        h.append((time.time(), q["mid"]))
        return q

    # --- analysis ----------------------------------------------------------
    def crossings(self, ticker):
        """Times price truly crossed the 50c target this window (dead-band
        filters out bid/ask noise sitting on the line)."""
        db = CFG["DEADBAND_CENTS"]
        side, n = 0, 0
        for _, p in self.hist.get(ticker, []):
            cur = 1 if p > 50 + db else -1 if p < 50 - db else 0
            if cur and side and cur != side:
                n += 1
            if cur:
                side = cur
        return n

    def score(self, ticker):
        h = [p for _, p in self.hist.get(ticker, [])]
        if len(h) < 10:
            return 0
        return self.crossings(ticker) * 8 + (max(h) - min(h))

    def swing(self, ticker):
        """Net move in the lookback window (+ up, - down)."""
        t0 = time.time() - CFG["LOOKBACK_SECS"]
        pts = [p for t, p in self.hist.get(ticker, []) if t >= t0]
        if len(pts) < 4:
            return 0
        if pts[-1] >= pts[0]:
            return pts[-1] - min(pts)
        return pts[-1] - max(pts)

    # --- execution ---------------------------------------------------------
    def enter(self, m, q, direction):
        ticker = m["ticker"]
        side = "yes" if direction > 0 else "no"
        ask = q["yes_ask"] if side == "yes" else q["no_ask"]
        slip = CFG["PAPER_SLIPPAGE_CENTS"] if not self.live else CFG["ENTRY_SLIPPAGE_CENTS"]
        limit = min(99, ask + slip)
        # size on the WORST-case price so we can never exceed the 25% cap
        count = int(self.balance() * CFG["PORTFOLIO_FRACTION"] // (limit + 1))
        if count < 1:
            print("[skip] budget too small")
            return
        if self.live:
            try:
                o = self.api.order(ticker, "buy", side, count, limit)
                f = filled_qty(o)
                if f is None:
                    f = filled_qty(self.api.get_order(o["order_id"])) or 0
            except Exception as e:
                print(f"[error] entry order failed: {e}")
                return
            if f < 1:
                print(f"[miss] entry not filled ({ticker} {side} limit {limit}c)")
                return
            price = avg_price(o, f, ask)
        else:
            f, price = count, limit
            self.paper_balance -= f * price + fee_cents(f, price)
        self.pos = {"ticker": ticker, "side": side, "count": f, "orig": f, "entry": price,
                    "peak": price, "proceeds": 0.0, "tries": 0}
        self.trades_in_window[ticker] = self.trades_in_window.get(ticker, 0) + 1
        print(f"[ENTER] {side.upper()} x{f} {ticker} @ {price:.0f}c "
              f"({'LIVE' if self.live else 'paper'})")

    def exit(self, q, reason):
        p = self.pos
        bid = q["yes_bid"] if p["side"] == "yes" else q["no_bid"]
        if self.live:
            slip = CFG["EXIT_SLIPPAGE_CENTS"] * (1 + p["tries"])   # widen each retry
            try:
                o = self.api.order(p["ticker"], "sell", p["side"], p["count"],
                                   max(1, bid - slip))
                f = filled_qty(o)
                if f is None:
                    f = filled_qty(self.api.get_order(o["order_id"])) or 0
            except Exception as e:
                print(f"[error] exit order failed: {e}")
                p["tries"] += 1
                return
            if f > 0:
                p["proceeds"] += f * avg_price(o, f, bid)
                p["count"] -= f
            if p["count"] > 0:
                p["tries"] += 1
                print(f"[retry] {p['count']} contracts left to sell, widening limit")
                return                      # next loop retries immediately
        else:
            price = max(1, bid - CFG["PAPER_SLIPPAGE_CENTS"])
            p["proceeds"] += p["count"] * price
            self.paper_balance += p["count"] * price - fee_cents(p["count"], price)
            p["count"] = 0

        n = p["orig"]
        exit_avg = p["proceeds"] / n
        pnl = p["proceeds"] - n * p["entry"] - fee_cents(n, p["entry"]) - fee_cents(n, exit_avg)
        self.realized += pnl
        self.consec_losses = self.consec_losses + 1 if pnl < 0 else 0
        if self.consec_losses >= CFG["MAX_CONSEC_LOSSES"]:
            self.cooldown_until = time.time() + CFG["COOLDOWN_SECS"]
            self.consec_losses = 0
            print(f"[cooldown] {CFG['COOLDOWN_SECS']:.0f}s after consecutive losses")
        print(f"[EXIT ] {reason} {p['side'].upper()} {p['ticker']} @ {exit_avg:.0f}c "
              f"pnl ${pnl / 100:.2f} | session ${self.realized / 100:.2f}")
        log_trade({"time": now().isoformat(), "ticker": p["ticker"], "side": p["side"],
                   "count": n, "entry": round(p["entry"], 1), "exit": round(exit_avg, 1),
                   "pnl_usd": round(pnl / 100, 2), "reason": reason,
                   "mode": "live" if self.live else "paper"})
        self.pos = None
        if self.realized <= -CFG["MAX_DAILY_LOSS_PCT"] * self.start_balance:
            self.halted = True
            print("[HALT] daily loss limit hit. No more trades today.")

    def manage(self, q, secs_left):
        p = self.pos
        val = q["yes_bid"] if p["side"] == "yes" else q["no_bid"]
        p["peak"] = max(p["peak"], val)
        if CFG["FLATTEN_AT_CUTOFF"] and secs_left <= CFG["NO_ENTRY_LAST_SECS"]:
            return self.exit(q, "cutoff")
        if val <= p["entry"] - CFG["STOP_LOSS_CENTS"]:
            return self.exit(q, "stop_loss")
        if val >= p["entry"] + CFG["TAKE_PROFIT_CENTS"]:
            return self.exit(q, "take_profit")
        if p["peak"] > p["entry"] and val <= p["peak"] - CFG["REVERSAL_CENTS"]:
            return self.exit(q, "swing_reversal")

    # --- main tick ---------------------------------------------------------
    def step(self):
        # new day -> reset daily loss counters
        today = datetime.now().date()
        if today != self.day:
            self.day, self.realized, self.halted = today, 0.0, False
            self.start_balance = self.balance()

        # in a trade: poll ONLY the position's market, as fast as possible
        if self.pos:
            m = self.api.market(self.pos["ticker"])
            q = quote(m)
            if q:
                self.manage(q, (parse_time(m["close_time"]) - now()).total_seconds())
            return

        markets = self.current_markets()
        quotes = {}
        for m in markets:
            q = self.record(m)
            if q:
                quotes[m["ticker"]] = (m, q)

        live_tickers = {m["ticker"] for m in markets}
        for k in list(self.hist):                    # drop finished markets
            if k not in live_tickers:
                del self.hist[k]
        for k in list(self.trades_in_window):
            if k not in live_tickers:
                del self.trades_in_window[k]

        if self.halted or time.time() < self.cooldown_until:
            return

        for t in sorted(quotes, key=self.score, reverse=True):
            m, q = quotes[t]
            secs_left = (parse_time(m["close_time"]) - now()).total_seconds()
            elapsed = CFG["WINDOW_MINUTES"] * 60 - secs_left
            if secs_left <= CFG["NO_ENTRY_LAST_SECS"] or elapsed < CFG["WARMUP_SECS"]:
                continue
            if self.crossings(t) < CFG["MIN_CROSSINGS"]:
                continue
            if self.score(t) < CFG["MIN_SCORE"] or q["spread"] > CFG["MAX_SPREAD_CENTS"]:
                continue
            if not (CFG["MIN_PRICE"] <= q["mid"] <= CFG["MAX_PRICE"]):
                continue
            if self.trades_in_window.get(t, 0) >= CFG["MAX_TRADES_PER_WINDOW"]:
                continue
            mv = self.swing(t)
            if abs(mv) >= CFG["ENTRY_MOVE_CENTS"]:
                print(f"[signal] {t} score={self.score(t):.0f} "
                      f"crossings={self.crossings(t)} swing={mv:+.1f}c")
                self.enter(m, q, 1 if mv > 0 else -1)
                return
            break    # only ever consider the single most volatile market

    def status(self):
        ts = datetime.now().strftime("%H:%M:%S")
        if self.pos:
            p = self.pos
            print(f"[{ts}] IN TRADE {p['side'].upper()} x{p['count']} {p['ticker']} "
                  f"entry {p['entry']:.0f}c | session ${self.realized / 100:.2f}")
            return
        if self.halted:
            print(f"[{ts}] HALTED (daily loss limit) | session ${self.realized / 100:.2f}")
            return
        if time.time() < self.cooldown_until:
            print(f"[{ts}] COOLDOWN {self.cooldown_until - time.time():.0f}s left")
            return
        parts = []
        for t, h in self.hist.items():
            if h:
                parts.append(f"{t.split('-')[0]} {h[-1][1]:.0f}c x{self.crossings(t)}")
        print(f"[{ts}] watching | " + (" | ".join(parts) if parts else "no markets yet")
              + f" | session ${self.realized / 100:.2f}")

    def run(self):
        last_status = 0
        mode = "LIVE" if self.live else "PAPER"
        print(f"Kalshi swing bot | {mode} | env={CFG['ENV']} | series={CFG['SERIES']}")
        print(f"Balance: ${self.start_balance / 100:.2f} | "
              f"max per trade: {CFG['PORTFOLIO_FRACTION'] * 100:.0f}%")
        while True:
            t0 = time.time()
            try:
                self.step()
            except KeyboardInterrupt:
                print("\nStopping.")
                if self.pos:
                    print("WARNING: open position still held:", self.pos["ticker"])
                break
            except Exception as e:
                print(f"[error] {e}")
            if time.time() - last_status >= CFG["STATUS_SECONDS"]:
                self.status()
                last_status = time.time()
            gap = CFG["POSITION_POLL_SECONDS"] if self.pos else CFG["POLL_SECONDS"]
            time.sleep(max(0, gap - (time.time() - t0)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--live", action="store_true",
                    help="place real orders on the exchange set by KALSHI_ENV (demo or prod)")
    args = ap.parse_args()

    key_id = os.getenv("KALSHI_KEY_ID", "")
    key_path = os.getenv("KALSHI_KEY_PATH", "kalshi_private_key.pem")
    api = Kalshi(CFG["ENV"], key_id, key_path)

    if args.live and (not api.key or not key_id):
        sys.exit("Live mode needs KALSHI_KEY_ID and KALSHI_KEY_PATH in .env")
    Bot(api, args.live).run()


if __name__ == "__main__":
    main()
