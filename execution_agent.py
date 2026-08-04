"""
execution_agent.py - Terminal 6: Order Execution & Active Portfolio Manager
----------------------------------------------------------------------------
Paper-only. Handles execution, slippage, real Kotak-style fee/STCG modeling,
ledger history, and monitors active trades against Stop-Loss / Take-Profit.

LIVE PRICE STRATEGY:
  - Initializes an independent KotakNeoClient session.
  - At startup, attempts to read a TOTP from Redis (`system:pending_totp`) 
    placed there by app.py during dashboard login.
  - Re-quotes orders via Kotak live LTP right before filling them.
  - Queries `system:instrument_tokens` from Redis to get the correct broker token.
  - Falls back to yfinance transparently if the broker session drops or token is missing.
"""

import asyncio
import json
import os
import sys
import time

import redis.asyncio as aioredis
from kotak_api import KotakNeoClient, KotakAPIError

# --- CONFIGURATION ---
REDIS_HOST = "localhost"
REDIS_PORT = 6379
POSITION_CHECK_INTERVAL = 30       # Check open positions every 30 seconds
MAX_DAILY_DRAWDOWN_PCT = 5.0       # Stop trading if account loses 5% in a day
SLIPPAGE_PCT = 0.1                 # Simulated bid/ask crossing cost per trade leg

# Kotak Credentials (Must match app.py)
CONSUMER_KEY = "782e551d-a5ee-4f8a-9d33-9b5d7f34333c"
MOBILE_NUMBER = "+918334906283"
UCC = "W1PFG"
MPIN = "180506"
ENVIRONMENT = "prod"

# Initialize Kotak Client (Independent T6 instance)
neo_client = KotakNeoClient(consumer_key=CONSUMER_KEY, ucc=UCC, environment=ENVIRONMENT)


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


async def authenticate_broker(totp: str):
    """Performs an independent login for T6 using a TOTP passed via Redis."""
    try:
        print("[T6 Broker] Authenticating independent Kotak session...")
        neo_client.start_login(mobile_number=MOBILE_NUMBER, ucc=UCC, totp=totp)
        neo_client.confirm_mpin(mpin=MPIN)
        print(f"[T6 Broker] Auth successful for {UCC}")
        return True
    except KotakAPIError as e:
        print(f"[T6 Broker Auth Error] {e}")
        return False
    except Exception as e:
        print(f"[T6 Broker Auth Fatal] {e}")
        return False


async def fetch_yf_price(symbol: str):
    """Fallback path when a live Kotak quote isn't available."""
    import yfinance as yf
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


async def fetch_live_price(symbol: str, r: aioredis.Redis):
    base = symbol.split("-")[0].strip().upper()
    token_key = f"{base}-EQ"

    token = await r.hget("system:instrument_tokens", token_key)
    print(f"[T6 DEBUG] symbol={symbol} token={token} authenticated={neo_client.authenticated}")
    if token and neo_client.authenticated:
        try:
            quote = await asyncio.to_thread(neo_client.get_quote, str(token), "nse_cm")
            print(f"[T6 DEBUG] quote result: {quote}") 
            if quote and quote.get("ltp"):
                return float(quote["ltp"])
        except Exception as e:
            import traceback
            print(f"[T6 Quote Warning] API fetch failed for {symbol}: {e}")
            traceback.print_exc()

    return await fetch_yf_price(symbol)


def calculate_real_pnl(entry_price: float, exit_price: float, qty: int) -> dict:
    """
    Calculates exact Net PnL mirroring the Kotak Neo Trade Free Youth (Delivery) fee structure.
    """
    buy_value = entry_price * qty
    sell_value = exit_price * qty
    turnover = buy_value + sell_value

    gross_pnl = sell_value - buy_value

    # --- Kotak Neo (Trade Free Youth) Delivery Charges ---
    brokerage = 0.0
    stt = turnover * 0.001  # 0.1% on buy + sell
    exchange_charges = turnover * 0.0000297  # ~0.00297% NSE charge
    sebi_charges = turnover * 0.000001  # 0.0001%
    stamp_duty = buy_value * 0.00015  # 0.015% on buy side only
    dp_charge = 20.0  # Flat DP charge per sell

    # GST (18% on Brokerage, Exchange, and SEBI charges)
    gst = 0.18 * (brokerage + exchange_charges + sebi_charges)
    total_charges = stt + exchange_charges + sebi_charges + stamp_duty + dp_charge + gst
    net_profit_before_tax = gross_pnl - total_charges

    # STCG (Short-Term Capital Gains Tax) - 20% only if profitable.
    stcg_tax = 0.0
    if net_profit_before_tax > 0:
        stcg_tax = net_profit_before_tax * 0.20

    final_net_pnl = net_profit_before_tax - stcg_tax
    final_net_pnl_pct = (final_net_pnl / buy_value) * 100.0 if buy_value > 0 else 0.0

    return {
        "gross_pnl": round(gross_pnl, 2),
        "total_charges": round(total_charges, 2),
        "stcg_tax": round(stcg_tax, 2),
        "final_net_pnl": round(final_net_pnl, 2),
        "final_net_pnl_pct": round(final_net_pnl_pct, 2)
    }


async def process_new_orders(r: aioredis.Redis):
    """Pops orders from execution queue, fetches fresh live LTP, and processes fill."""
    queue_item = await r.blpop("execution:queue", timeout=2)
    if not queue_item:
        return

    _, raw_order = queue_item
    try:
        order = json.loads(raw_order)
    except json.JSONDecodeError:
        return

    symbol = order["symbol"]
    fallback_price = order["entry_price"]  # T1's snapshot price, passed through T3/T4
    qty = order["quantity"]
    sl = order["stop_loss"]
    tp = order["take_profit"]

    # 1. Duplicate position guard
    position_exists = await r.exists(f"portfolio:position:{symbol}")
    if position_exists:
        print(f"\n[T6 ERROR] Rejected duplicate execution for {symbol} - position already open!")
        await r.srem("risk:active_positions", symbol)
        return

    # 2. Re-quote right before filling using independent broker session
    live_price = await fetch_live_price(symbol, r)
    raw_entry_price = live_price if live_price else fallback_price

    # --- APPLY ENTRY SLIPPAGE ---
    actual_fill_price = round(raw_entry_price * (1 + (SLIPPAGE_PCT / 100.0)), 2)
    actual_cost = round(actual_fill_price * qty, 2)

    # 3. Cash sufficiency guard
    wallet = await r.hgetall("portfolio:wallet")
    available_cash = float(wallet.get("available_cash", 0.0)) if wallet else 0.0

    if actual_cost > available_cash:
        print(f"\n[T6 REJECTED] Insufficient cash for {symbol}! Required: ₹{actual_cost:.2f}, Available: ₹{available_cash:.2f}")
        await r.srem("risk:active_positions", symbol)
        return

    now_ts = time.time()
    pipeline = r.pipeline()

    pipeline.hincrbyfloat("portfolio:wallet", "available_cash", -actual_cost)

    pipeline.hset(f"portfolio:position:{symbol}", mapping={
        "symbol": symbol,
        "entry_price": actual_fill_price,
        "quantity": qty,
        "stop_loss": sl,
        "take_profit": tp,
        "cost": actual_cost,
        "opened_at": now_ts
    })

    ledger_entry = {
        "type": "BUY",
        "symbol": symbol,
        "qty": qty,
        "price": actual_fill_price,
        "amount": -actual_cost,
        "timestamp": now_ts
    }
    pipeline.lpush("portfolio:ledger", json.dumps(ledger_entry))

    await pipeline.execute()
    price_source = "Kotak Live" if live_price else "yfinance Fallback"
    print(f"\n[T6 BOUGHT] {symbol:<15} | Qty: {qty:<4} | Target: ₹{fallback_price:.2f} | "
          f"Actual Fill: ₹{actual_fill_price:.2f} ({price_source}) | Cost: ₹{actual_cost:<8.2f}")


async def monitor_open_positions(r: aioredis.Redis):
    """Monitors active trades against SL/TP using live Kotak LTP."""
    active_symbols = await r.smembers("risk:active_positions")
    if not active_symbols:
        return

    wallet = await r.hgetall("portfolio:wallet")
    available_cash = float(wallet.get("available_cash", 0.0)) if wallet else 0.0
    initial_capital = float(wallet.get("initial_capital", 100000.0)) if wallet else 100000.0

    unrealized_positions_value = 0.0
    positions_to_close = []

    for symbol in active_symbols:
        pos = await r.hgetall(f"portfolio:position:{symbol}")
        if not pos:
            await r.srem("risk:active_positions", symbol)
            continue

        entry_price = float(pos.get("entry_price", 0.0))
        sl = float(pos.get("stop_loss", 0.0))
        tp = float(pos.get("take_profit", 0.0))
        qty = int(pos.get("quantity", 0))

        current_market_price = await fetch_live_price(symbol, r)
        if current_market_price is None:
            unrealized_positions_value += (entry_price * qty)
            continue

        unrealized_positions_value += (current_market_price * qty)

        if current_market_price <= sl or current_market_price >= tp:
            reason = "STOP_LOSS" if current_market_price <= sl else "TAKE_PROFIT"

            # --- APPLY EXIT SLIPPAGE ---
            actual_exit_price = round(current_market_price * (1 - (SLIPPAGE_PCT / 100.0)), 2)
            metrics = calculate_real_pnl(entry_price, actual_exit_price, qty)
            positions_to_close.append((symbol, actual_exit_price, current_market_price, qty, reason, metrics))

    # =========================================================================
    # GLOBAL CIRCUIT BREAKER LOGIC
    # =========================================================================
    total_current_equity = available_cash + unrealized_positions_value
    drawdown_pct = ((initial_capital - total_current_equity) / initial_capital) * 100.0

    if drawdown_pct >= MAX_DAILY_DRAWDOWN_PCT:
        is_tripped = await r.get("system:circuit_breaker")
        if is_tripped != "TRIPPED":
            await r.set("system:circuit_breaker", "TRIPPED")
            print(f"\n[CRITICAL] CIRCUIT BREAKER TRIPPED!")
            print(f"  -> Total Equity: ₹{total_current_equity:.2f} | Drawdown: {drawdown_pct:.2f}% (Limit: {MAX_DAILY_DRAWDOWN_PCT}%)")
            print(f"  -> T4 has been signaled to halt all new BUY orders.")

    for sym, actual_exit, trigger_price, qt, reason, met in positions_to_close:
        print(f"\n[T6 EXIT - {reason}] {sym:<15} | Trigger: ₹{trigger_price:.2f} | Actual Fill: ₹{actual_exit:.2f}")
        print(f"  -> Gross PnL: ₹{met['gross_pnl']} | Charges/Tax: ₹{met['total_charges'] + met['stcg_tax']:.2f}")
        print(f"  -> NET PnL: ₹{met['final_net_pnl']} ({met['final_net_pnl_pct']}%)")
        await close_position(r, sym, actual_exit, qt, reason, met)


async def close_position(r: aioredis.Redis, symbol: str, exit_price: float, qty: int, reason: str, metrics: dict):
    cost = qty * float(await r.hget(f"portfolio:position:{symbol}", "entry_price"))
    net_revenue_to_wallet = cost + metrics["final_net_pnl"]

    now_ts = time.time()
    pipeline = r.pipeline()

    pipeline.srem("risk:active_positions", symbol)
    pipeline.delete(f"portfolio:position:{symbol}")
    pipeline.hincrbyfloat("portfolio:wallet", "available_cash", net_revenue_to_wallet)

    trade_log = {
        "symbol": symbol,
        "exit_price": exit_price,
        "reason": reason,
        "gross_pnl": metrics["gross_pnl"],
        "fees_and_taxes": metrics["total_charges"] + metrics["stcg_tax"],
        "net_pnl_pct": metrics["final_net_pnl_pct"],
        "closed_at": now_ts
    }
    pipeline.rpush("portfolio:trade_history", json.dumps(trade_log))

    ledger_entry = {
        "type": "SELL",
        "symbol": symbol,
        "qty": qty,
        "price": exit_price,
        "amount": net_revenue_to_wallet,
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
        print("[T6 System] Connected to Redis. Initializing...")
    except Exception as e:
        print(f"[T6 FATAL] Cannot connect to Redis: {e}")
        return

    # Attempt independent login using a TOTP shared by app.py at dashboard login
    totp = await r.get("system:pending_totp") 
    if totp:
        auth_success = await authenticate_broker(totp)
        if not auth_success:
             print("[T6 Warning] Broker auth failed. Live quotes will fallback to yfinance.")
        # Clear it so it doesn't get reused or expire in place
        await r.delete("system:pending_totp")
    else:
        print("[T6 Warning] No TOTP found in Redis. Awaiting next dashboard login for live quotes.")
        print("             Execution will fallback to yfinance in the meantime.")

    print("[T6] Listening for new orders on 'execution:queue'...")
    last_position_check = 0

    try:
        while True:
            # Check for new trades and execute
            await process_new_orders(r)

            # Check open positions periodically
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