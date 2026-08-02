"""
strategy_evaluator.py - Terminal 5 (lightweight): Signal Outcome Tracker
--------------------------------------------------------------------------
Not a full backtester - this is the minimum needed to find out whether T3's
signals actually have any edge before T4 (risk/sizing) or T6 (execution)
touch real money. It periodically walks every signal Terminal 3 has ever
logged (signal:{symbol}:{timestamp}, indexed in signal_log_index) and, for
each pending 1-day / 3-day / 7-day horizon that's now due, fetches the
current price and records the % return since the signal fired.
"""

import asyncio
import json
import os
import sys
import time

import yfinance as yf
import redis.asyncio as aioredis

REDIS_HOST = "localhost"
REDIS_PORT = 6379
CHECK_INTERVAL_SECONDS = 900  # 15 minutes - outcomes resolve over days, no need to poll harder
HORIZONS_SECONDS = {"1d": 86400, "3d": 3 * 86400, "7d": 7 * 86400}


class SuppressStderr:
    """Mutes C-level stderr output from yfinance to keep console logs clean."""
    def __enter__(self):
        self._original_stderr = sys.stderr
        sys.stderr = open(os.devnull, 'w')
    def __exit__(self, exc_type, exc_val, exc_tb):
        sys.stderr.close()
        sys.stderr = self._original_stderr


def clean_yf_symbol(symbol: str) -> str:
    return f"{symbol.split('-')[0].strip()}.NS"


async def fetch_current_price(symbol: str):
    yf_sym = clean_yf_symbol(symbol)

    def _fetch():
        with SuppressStderr():
            try:
                hist = yf.Ticker(yf_sym).history(period="5d", interval="1d")
                if hist is None or hist.empty:
                    return None
                return float(hist["Close"].iloc[-1])
            except Exception:
                return None

    return await asyncio.to_thread(_fetch)


async def main():
    print("==================================================")
    print("TERMINAL 5: STRATEGY EVALUATOR (SIGNAL OUTCOME TRACKER)")
    print("==================================================")

    r = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)

    try:
        await r.ping()
        print("[T5 System] Connected to Redis. Tracking logged signal outcomes...")
    except Exception as e:
        print(f"[T5 FATAL] Cannot connect to Redis: {e}")
        return

    try:
        while True:
            now = time.time()
            all_keys = await r.zrange("signal_log_index", 0, -1)

            if not all_keys:
                print("[T5] No signals logged yet. Idling...")
                await asyncio.sleep(CHECK_INTERVAL_SECONDS)
                continue

            checked = 0
            updated = 0

            for key in all_keys:
                raw = await r.get(key)
                if not raw:
                    continue
                try:
                    entry = json.loads(raw)
                except json.JSONDecodeError:
                    continue

                age = now - entry.get("logged_at", now)
                dirty = False

                for label, horizon_seconds in HORIZONS_SECONDS.items():
                    if entry.get("outcomes", {}).get(label) is not None:
                        continue  # already filled in
                    if age < horizon_seconds:
                        continue  # not due yet
                    if not entry.get("entry_price"):
                        entry["outcomes"][label] = "no_entry_price"
                        dirty = True
                        continue

                    checked += 1
                    price = await fetch_current_price(entry["symbol"])
                    if price is None:
                        continue  # try again next cycle

                    pct_return = round((price - entry["entry_price"]) / entry["entry_price"] * 100, 2)
                    entry["outcomes"][label] = pct_return
                    dirty = True
                    print(f"  -> {entry['symbol']:<15} | {label:<3} return: {pct_return:+6.2f}% "
                          f"(signal was {entry['trading_signal']})")

                if dirty:
                    await r.set(key, json.dumps(entry))
                    updated += 1

            if checked:
                print(f"[T5] Checked {checked} pending outcomes, updated {updated} signal records.")
            else:
                print(f"[T5] {len(all_keys)} signals tracked total - none due for a new outcome check yet. Idling...")

            await asyncio.sleep(CHECK_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print("\n[T5] Terminal 5 stopped by user.")
    finally:
        await r.aclose()


if __name__ == "__main__":
    asyncio.run(main())
