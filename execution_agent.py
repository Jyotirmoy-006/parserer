"""
execution_agent.py - Terminal 6: Order Execution & Active Portfolio Manager
----------------------------------------------------------------------------
Listens on 'execution:queue' for orders approved by Terminal 4. Handles paper
trading execution, deducts/credits paper cash in the wallet, tracks ledger 
history, and monitors active trades against Stop-Loss and Take-Profit targets.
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
POSITION_CHECK_INTERVAL = 30  # Check open positions every 30 seconds

class SuppressStderr:
    """Mutes C-level stderr output from yfinance."""
    def __enter__(self):
        self._original_stderr = sys.stderr
        sys.stderr = open(os.devnull, 'w')
    def __exit__(self, exc_type, exc_val, exc_tb):
        sys.stderr.close()
        sys.stderr = self._original_stderr

def clean_yf_symbol(symbol: str) -> str:
    return f"{symbol.split('-')[0].strip()}.NS"

async def fetch_live_price(symbol: str) -> float:
    yf_sym = clean_yf_symbol(symbol)
    def _fetch():
        with SuppressStderr():
            try:
                hist = yf.Ticker(yf_sym).history(period="1d", interval="1m")
                if hist is not None and not hist.empty:
                    return float(hist["Close"].iloc[-1])
            except Exception:
                pass
            return None
    return await asyncio.to_thread(_fetch)

async def process_new_orders(r: aioredis.Redis):
    queue_item = await r.blpop("execution:queue", timeout=2)
    if not queue_item:
        return

    _, raw_order = queue_item
    try:
        order = json.loads(raw_order)
    except json.JSONDecodeError:
        return

    symbol = order["symbol"]
    entry_price = order["entry_price"]
    qty = order["quantity"]
    sl = order["stop_loss"]
    tp = order["take_profit"]
    cost = order["cost"]

    now_ts = time.time()

    pipeline = r.pipeline()
    
    # 1. Deduct cost from available cash in wallet
    pipeline.hincrbyfloat("portfolio:wallet", "available_cash", -cost)
    
    # 2. Save active position record
    pipeline.hset(f"portfolio:position:{symbol}", mapping={
        "symbol": symbol,
        "entry_price": entry_price,
        "quantity": qty,
        "stop_loss": sl,
        "take_profit": tp,
        "cost": cost,
        "opened_at": now_ts
    })
    
    # 3. Write BUY entry to Ledger
    ledger_entry = {
        "type": "BUY",
        "symbol": symbol,
        "qty": qty,
        "price": entry_price,
        "amount": -cost,
        "timestamp": now_ts
    }
    pipeline.lpush("portfolio:ledger", json.dumps(ledger_entry))
    
    await pipeline.execute()

    print(f"\n[T6 BOUGHT] {symbol:<15} | Qty: {qty:<4} | Fill: ₹{entry_price:<8.2f} | Cost: ₹{cost:<8.2f}")

async def monitor_open_positions(r: aioredis.Redis):
    active_symbols = await r.smembers("risk:active_positions")
    if not active_symbols:
        return

    for symbol in active_symbols:
        pos = await r.hgetall(f"portfolio:position:{symbol}")
        if not pos:
            # Clean up ghost entries if any
            await r.srem("risk:active_positions", symbol)
            continue

        entry_price = float(pos.get("entry_price", 0.0))
        sl = float(pos.get("stop_loss", 0.0))
        tp = float(pos.get("take_profit", 0.0))
        qty = int(pos.get("quantity", 0))

        current_price = await fetch_live_price(symbol)
        if current_price is None:
            continue

        pnl_pct = ((current_price - entry_price) / entry_price) * 100.0

        if current_price <= sl:
            print(f"\n[T6 EXIT - STOP LOSS] {symbol:<15} | Exit: ₹{current_price:<8.2f} | PnL: {pnl_pct:+6.2f}%")
            await close_position(r, symbol, current_price, qty, "STOP_LOSS", pnl_pct)

        elif current_price >= tp:
            print(f"\n[T6 EXIT - TAKE PROFIT] {symbol:<15} | Exit: ₹{current_price:<8.2f} | PnL: {pnl_pct:+6.2f}%")
            await close_position(r, symbol, current_price, qty, "TAKE_PROFIT", pnl_pct)

async def close_position(r: aioredis.Redis, symbol: str, exit_price: float, qty: int, reason: str, pnl_pct: float):
    revenue = exit_price * qty
    now_ts = time.time()
    
    pipeline = r.pipeline()
    
    # 1. Clean up active risk state
    pipeline.srem("risk:active_positions", symbol)
    pipeline.delete(f"portfolio:position:{symbol}")
    
    # 2. Add revenue back to available cash in wallet
    pipeline.hincrbyfloat("portfolio:wallet", "available_cash", revenue)
    
    # 3. Write trade outcome to Strategy Evaluator history
    trade_log = {
        "symbol": symbol,
        "exit_price": exit_price,
        "reason": reason,
        "pnl_pct": round(pnl_pct, 2),
        "closed_at": now_ts
    }
    pipeline.rpush("portfolio:trade_history", json.dumps(trade_log))
    
    # 4. Write SELL entry to Ledger
    ledger_entry = {
        "type": "SELL",
        "symbol": symbol,
        "qty": qty,
        "price": exit_price,
        "amount": revenue,
        "reason": reason,
        "timestamp": now_ts
    }
    pipeline.lpush("portfolio:ledger", json.dumps(ledger_entry))
    
    await pipeline.execute()

async def main():
    print("==================================================")
    print("TERMINAL 6: BROKER EXECUTION & POSITION TRACKER")
    print("==================================================")

    r = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)

    try:
        await r.ping()
        print("[T6 System] Connected to Redis. Listening for orders...")
    except Exception as e:
        print(f"[T6 FATAL] Cannot connect to Redis: {e}")
        return

    last_position_check = 0

    try:
        while True:
            await process_new_orders(r)

            now = time.time()
            if now - last_position_check >= POSITION_CHECK_INTERVAL:
                await monitor_open_positions(r)
                last_position_check = now

            await asyncio.sleep(0.5)

    except KeyboardInterrupt:
        print("\n[T6] Terminal 6 stopped by user.")
    finally:
        await r.aclose()

if __name__ == "__main__":
    asyncio.run(main())