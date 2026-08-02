"""
risk_agent.py - Terminal 4: Risk Management & Position Sizing Agent
---------------------------------------------------------------------
Monitors 'risk:queue' populated by Terminal 3 BUY signals. Evaluates
technical trade parameters, validates market conditions, calculates 
exact position sizes, checks available paper cash, and sets explicit 
Stop-Loss / Take-Profit price targets.

Validated trades are queued into 'execution:queue' for Terminal 6.
"""

import asyncio
import json
import time
import redis.asyncio as aioredis

# --- CONFIGURATION & RISK PARAMETERS ---
REDIS_HOST = "localhost"
REDIS_PORT = 6379

# Capital & Portfolio Risk Settings
TOTAL_PORTFOLIO_CAPITAL = 100000.0  # Total trading account balance in INR
MAX_RISK_PER_TRADE_PCT = 2.0        # Max portfolio percentage to risk on a single trade (2%)
MAX_POSITION_CAPITAL_PCT = 10.0     # Max portfolio percentage allocated to a single position (10%)
MAX_OPEN_POSITIONS = 10             # Upgraded to 10 concurrent open positions

# Exit Rule Thresholds
STOP_LOSS_PCT = 2.0                 # Default Stop-Loss percentage (-2.0%)
TAKE_PROFIT_PCT = 4.0               # Default Take-Profit percentage (+4.0%)

# Technical Filters
MIN_STOCK_PRICE = 50.0              # Reject penny stocks under ₹50
MIN_ALLOWABLE_RSI = 55.0            # Require minimum active momentum (RSI >= 55)
MAX_ALLOWABLE_RSI = 70.0            # Block BUY if RSI > 70 (Overbought)
REQUIRE_PRICE_ABOVE_SMA20 = True    # Require Close > SMA20 (Confirm Uptrend)


async def get_or_create_wallet(r: aioredis.Redis) -> float:
    """Fetches available cash from Redis, initializing if missing."""
    wallet = await r.hgetall("portfolio:wallet")
    if not wallet:
        await r.hset("portfolio:wallet", mapping={
            "initial_capital": TOTAL_PORTFOLIO_CAPITAL,
            "available_cash": TOTAL_PORTFOLIO_CAPITAL
        })
        return TOTAL_PORTFOLIO_CAPITAL
    return float(wallet.get("available_cash", TOTAL_PORTFOLIO_CAPITAL))


def calculate_position_size(entry_price: float, available_cash: float) -> dict:
    """
    Calculates exact position quantity and risk parameters.
    Uses Fixed Risk Sizing based on total portfolio equity and available cash.
    """
    if entry_price <= 0:
        return None

    # Maximum monetary loss allowed for this trade
    max_trade_loss = TOTAL_PORTFOLIO_CAPITAL * (MAX_RISK_PER_TRADE_PCT / 100.0)
    
    # Monetary stop-loss per share
    sl_distance_per_share = entry_price * (STOP_LOSS_PCT / 100.0)
    
    # Shares based on risk amount
    risk_based_qty = int(max_trade_loss / sl_distance_per_share)
    
    # Shares based on maximum position cap
    max_position_val = TOTAL_PORTFOLIO_CAPITAL * (MAX_POSITION_CAPITAL_PCT / 100.0)
    cap_based_qty = int(max_position_val / entry_price)

    # Shares based on actual cash available in the wallet right now
    cash_based_qty = int(available_cash / entry_price)
    
    # Final quantity is the lowest of the three limits
    quantity = max(1, min(risk_based_qty, cap_based_qty, cash_based_qty))
    
    allocated_capital = round(quantity * entry_price, 2)
    
    # Failsafe: Ensure we do not overdraw the paper wallet
    if allocated_capital > available_cash:
        return None

    stop_loss_price = round(entry_price * (1.0 - (STOP_LOSS_PCT / 100.0)), 2)
    take_profit_price = round(entry_price * (1.0 + (TAKE_PROFIT_PCT / 100.0)), 2)

    return {
        "quantity": quantity,
        "allocated_capital": allocated_capital,
        "stop_loss_price": stop_loss_price,
        "take_profit_price": take_profit_price,
        "risk_reward_ratio": round(TAKE_PROFIT_PCT / STOP_LOSS_PCT, 2)
    }


async def evaluate_risk(symbol: str, r: aioredis.Redis) -> dict:
    """Fetches telemetry and applies technical risk validation filters."""
    # 1. Fetch Terminal 1 Quant Telemetry
    quant_data = await r.hgetall(f"quant:{symbol}")
    if not quant_data:
        return {"approved": False, "reason": "Missing Terminal 1 Quant telemetry"}

    price = float(quant_data.get("close", 0.0))
    sma20 = float(quant_data.get("sma20", 0.0))
    rsi = float(quant_data.get("rsi", 50.0))

    # 2. Filter: Minimum Price check (Reject cheap penny stocks)
    if price < MIN_STOCK_PRICE:
        return {"approved": False, "reason": f"Price (₹{price:.2f}) is below minimum threshold (₹{MIN_STOCK_PRICE:.2f})"}

    # 3. Filter: Check if price is above SMA20 (Uptrend requirement)
    if REQUIRE_PRICE_ABOVE_SMA20 and price < sma20:
        return {"approved": False, "reason": f"Price (₹{price:.2f}) is below SMA20 (₹{sma20:.2f})"}

    # 4. Filter: Check RSI bounds (Require active momentum, reject overbought)
    if not (MIN_ALLOWABLE_RSI <= rsi <= MAX_ALLOWABLE_RSI):
        return {"approved": False, "reason": f"RSI ({rsi:.1f}) outside target momentum zone ({MIN_ALLOWABLE_RSI}-{MAX_ALLOWABLE_RSI})"}

    # 5. Check active open positions count
    active_positions = await r.scard("risk:active_positions")
    if active_positions >= MAX_OPEN_POSITIONS:
        return {"approved": False, "reason": f"Portfolio full ({active_positions}/{MAX_OPEN_POSITIONS} active positions)"}

    # 6. Check actual available cash in paper wallet
    available_cash = await get_or_create_wallet(r)

    # 7. Calculate sizing and exits
    sizing = calculate_position_size(price, available_cash)
    if not sizing:
        return {"approved": False, "reason": f"Insufficient paper cash (₹{available_cash:.2f} available)"}

    return {
        "approved": True,
        "symbol": symbol,
        "entry_price": price,
        "sma20": sma20,
        "rsi": rsi,
        "sizing": sizing,
        "timestamp": time.time()
    }


async def main():
    print("==================================================")
    print("TERMINAL 4: RISK MANAGEMENT & POSITION SIZER")
    print("==================================================")

    r = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)

    try:
        await r.ping()
        print("[T4 System] Connected to Redis. Listening on 'risk:queue'...")
    except Exception as e:
        print(f"[T4 FATAL] Cannot connect to Redis: {e}")
        return

    try:
        while True:
            # Pop next symbol from T3 Risk Queue
            queue_item = await r.blpop("risk:queue", timeout=2)
            if not queue_item:
                await asyncio.sleep(0.1)
                continue

            _, symbol = queue_item

            # Evaluate risk parameters
            decision = await evaluate_risk(symbol, r)

            if decision["approved"]:
                sz = decision["sizing"]
                sym = decision["symbol"]
                price = decision["entry_price"]
                qty = sz["quantity"]
                sl = sz["stop_loss_price"]
                tp = sz["take_profit_price"]
                cost = sz["allocated_capital"]

                print(f"  [APPROVED] {sym:<15} | Qty: {qty:<4} | Entry: ₹{price:<8.2f} | Cost: ₹{cost:<8.2f}")

                # Construct execution order payload
                order_payload = {
                    "symbol": sym,
                    "action": "BUY",
                    "quantity": qty,
                    "entry_price": price,
                    "cost": cost,
                    "stop_loss": sl,
                    "take_profit": tp,
                    "timestamp": decision["timestamp"]
                }

                # Push order to execution queue for T6
                pipeline = r.pipeline()
                pipeline.rpush("execution:queue", json.dumps(order_payload))
                pipeline.sadd("risk:active_positions", sym)
                await pipeline.execute()

            else:
                reason = decision.get("reason", "Unknown risk filter violation")
                print(f"  [REJECTED] {symbol:<15} | Reason: {reason}")

    except KeyboardInterrupt:
        print("\n[T4] Terminal 4 stopped by user.")
    finally:
        await r.aclose()


if __name__ == "__main__":
    asyncio.run(main())