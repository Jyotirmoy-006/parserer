import asyncio
import json
import logging
import os
import sys
import time
import pandas as pd
import numpy as np
import yfinance as yf
import redis.asyncio as aioredis

# --- MUTE LOGGING & HTTP WARNING NOISE ---
logging.getLogger("yfinance").setLevel(logging.CRITICAL)
logging.getLogger("urllib3").setLevel(logging.CRITICAL)

class SuppressStderr:
    """Mutes C-level stderr output from yfinance to keep console logs clean."""
    def __enter__(self):
        self._original_stderr = sys.stderr
        sys.stderr = open(os.devnull, 'w')
    def __exit__(self, exc_type, exc_val, exc_tb):
        sys.stderr.close()
        sys.stderr = self._original_stderr

# --- CONFIGURATION ---
REDIS_HOST = "localhost"
REDIS_PORT = 6379
JSON_FILE_PATH = "tradable_universe.json"
COOLDOWN_SECONDS = 1800  # 30-minute penalty box for hotlisted stocks
HOTLIST_SIZE = 50        # Top 50 candidates passed to T2
BATCH_SIZE = 150         # Process 150 tickers per single yf.download HTTP payload


def load_symbols_from_json(file_path: str) -> list[str]:
    """Loads clean stock symbols directly from tradable_universe.json."""
    target_path = file_path if os.path.exists(file_path) else "tradableuniverse.json"
    
    if not os.path.exists(target_path):
        print(f"[T1 ERROR] Could not find '{file_path}' or 'tradableuniverse.json'.")
        return []

    try:
        with open(target_path, "r", encoding="utf-8") as f:
            data = json.load(f)

        symbols = []
        if isinstance(data, list):
            for item in data:
                if isinstance(item, str):
                    symbols.append(item.strip().upper())
                elif isinstance(item, dict):
                    sym = item.get("symbol") or item.get("trading_symbol") or item.get("ticker")
                    if sym:
                        symbols.append(str(sym).strip().upper())

        formatted_symbols = []
        for sym in symbols:
            clean_base = sym.split("-")[0].replace(".NS", "").strip()
            if clean_base and not clean_base[0].isdigit():
                formatted_symbols.append(f"{clean_base}-EQ")

        unique_list = sorted(list(set(formatted_symbols)))
        print(f"[T1 DATA] Successfully loaded {len(unique_list)} stocks from '{target_path}'.")
        return unique_list

    except Exception as e:
        print(f"[T1 ERROR] Failed to parse '{target_path}': {e}")
        return []


def clean_yf_symbol(symbol: str) -> str:
    """Converts NSE exchange symbol format (RELIANCE-EQ) to YFinance ticker (RELIANCE.NS)."""
    base = symbol.split("-")[0].strip()
    return f"{base}.NS"


def extract_stock_df(data: pd.DataFrame, yf_ticker: str) -> pd.DataFrame:
    """Extracts a clean single-stock DataFrame with Close/Volume columns from yf.download result."""
    if data.empty:
        return pd.DataFrame()
    
    if not isinstance(data.columns, pd.MultiIndex):
        # Single ticker case
        return data.dropna(subset=["Close", "Volume"]) if "Close" in data.columns else pd.DataFrame()
    
    try:
        # If group_by='ticker', ticker is in Level 0
        if yf_ticker in data.columns.levels[0]:
            return data[yf_ticker].dropna(subset=["Close", "Volume"])
        # Default yf.download format: price type in Level 0, ticker in Level 1
        elif len(data.columns.levels) > 1 and yf_ticker in data.columns.levels[1]:
            return data.xs(yf_ticker, axis=1, level=1).dropna(subset=["Close", "Volume"])
    except Exception:
        pass
        
    return pd.DataFrame()


def calculate_indicators(symbol: str, df: pd.DataFrame) -> dict:
    """Computes SMA20, RSI14, and Volume Delta from historical daily candles."""
    try:
        close_series = df["Close"].astype(float)
        volume_series = df["Volume"].astype(float)
        
        if len(close_series) < 15:
            return None

        current_close = float(close_series.iloc[-1])
        current_volume = float(volume_series.iloc[-1])
        
        # 20-period Simple Moving Average
        sma_20 = float(close_series.tail(20).mean())
        sma_dev_pct = ((current_close - sma_20) / (sma_20 + 1e-9)) * 100.0
        
        # 14-period Relative Strength Index
        delta = close_series.diff()
        gain = (delta.where(delta > 0, 0)).rolling(window=14).mean()
        loss = (-delta.where(delta < 0, 0)).rolling(window=14).mean()
        rs = gain / (loss + 1e-9)
        rsi_val = float((100 - (100 / (1 + rs))).iloc[-1])
        if pd.isna(rsi_val):
            rsi_val = 50.0

        # Volume Delta (% volume spike relative to 20-day average)
        avg_volume = float(volume_series.tail(20).mean())
        volume_delta = ((current_volume - avg_volume) / (avg_volume + 1e-9)) * 100.0

        return {
            "symbol": symbol,
            "close": round(current_close, 2),
            "sma20": round(sma_20, 2),
            "rsi": round(rsi_val, 2),
            "sma_dev_pct": round(sma_dev_pct, 2),
            "volume": current_volume,
            "volume_delta": round(volume_delta, 2)
        }
    except Exception:
        return None


async def fetch_batch_data(batch_symbols: list[str]) -> list[dict]:
    """Downloads and computes indicators for 150 stocks in a single HTTP payload."""
    yf_map = {clean_yf_symbol(sym): sym for sym in batch_symbols}
    yf_tickers = list(yf_map.keys())

    def _download():
        with SuppressStderr():
            return yf.download(
                tickers=yf_tickers,
                period="1mo",
                interval="1d",
                group_by="ticker",
                progress=False,
                threads=True
            )

    try:
        data = await asyncio.to_thread(_download)
        results = []

        if data.empty:
            return results

        for yf_sym, original_sym in yf_map.items():
            stock_df = extract_stock_df(data, yf_sym)
            if not stock_df.empty:
                metrics = calculate_indicators(original_sym, stock_df)
                if metrics:
                    results.append(metrics)

        return results
    except Exception:
        return []


async def main():
    print("==================================================")
    print("TERMINAL 1: FULL-MARKET QUANT AGENT (TOP 50 ENGINE)")
    print("==================================================")
    
    r = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)
    
    try:
        await r.ping()
        print("[T1 System] Connected to Redis successfully.")
    except Exception as e:
        print(f"[T1 FATAL] Cannot connect to Redis: {e}")
        return

    universe = load_symbols_from_json(JSON_FILE_PATH)
    if not universe:
        print("[T1 FATAL] No symbols loaded from universe file. Aborting.")
        await r.aclose()
        return

    # Divide full 2,200+ universe into batches of 150
    batches = [universe[i:i + BATCH_SIZE] for i in range(0, len(universe), BATCH_SIZE)]

    try:
        while True:
            print(f"\n[T1] Starting FULL scan across ALL {len(universe)} stocks ({len(batches)} batches)...")
            cycle_start = time.time()
            all_market_data = []

            # 1. FETCH & PROCESS ALL STOCKS IN BATCHES
            for idx, batch in enumerate(batches, 1):
                batch_results = await fetch_batch_data(batch)
                all_market_data.extend(batch_results)
                
                # Store numerical data in Redis for EVERY scanned stock (powers global search bar)
                pipeline = r.pipeline()
                for stock in batch_results:
                    pipeline.hset(f"quant:{stock['symbol']}", mapping={
                        "symbol": stock["symbol"],
                        "close": stock["close"],
                        "sma20": stock["sma20"],
                        "rsi": stock["rsi"],
                        "sma_dev_pct": stock["sma_dev_pct"],
                        "volume_delta": stock["volume_delta"],
                        "timestamp": time.time()
                    })
                await pipeline.execute()

                print(f"  -> Batch [{idx:02d}/{len(batches):02d}] complete. Scanned: {len(all_market_data)}/{len(universe)} stocks")
                await asyncio.sleep(0.15)  # Slight pause between bulk payloads to keep API happy

            scan_duration = time.time() - cycle_start
            print(f"\n[T1] ALL {len(all_market_data)}/{len(universe)} stocks evaluated in {scan_duration:.2f}s.")
            print("[T1] Ranking entire market data to select Top 50 Hotlist...")

            # 2. FILTER OUT STOCKS CURRENTLY ON COOLDOWN BEFORE RANKING
            eligible_candidates = []
            for stock in all_market_data:
                symbol = stock["symbol"]
                if not await r.exists(f"cooldown:{symbol}"):
                    eligible_candidates.append(stock)

            # 3. SORT ALL ELIGIBLE STOCKS BY VOLUME DELTA & PICK TOP 50
            eligible_candidates.sort(key=lambda x: x["volume_delta"], reverse=True)
            hotlist = eligible_candidates[:HOTLIST_SIZE]

            if not hotlist:
                print("[T1] No eligible candidates found for hotlist.")
            else:
                hotlist_summary = []
                print(f"\n[T1] TOP {len(hotlist)} MARKET-WIDE VOLUME SPIKES HOTLIST:")
                print("=" * 80)
                print(f"{'Rank':<5} {'Symbol':<15} {'Price (₹)':<12} {'Vol Spike (%)':<15} {'RSI':<10} {'SMA20 (₹)':<12}")
                print("-" * 80)

                pipeline = r.pipeline()
                for rank, stock in enumerate(hotlist, 1):
                    symbol = stock["symbol"]
                    print(f"{rank:02d}    {symbol:<15} ₹{stock['close']:<10.2f} +{stock['volume_delta']:<14.1f}% {stock['rsi']:<10.1f} ₹{stock['sma20']:<10.2f}")

                    # Apply 30-minute rotation penalty box
                    pipeline.set(f"cooldown:{symbol}", "active", ex=COOLDOWN_SECONDS)

                    hotlist_summary.append({
                        "symbol": symbol,
                        "price": stock["close"],
                        "vol_delta": stock["volume_delta"],
                        "rsi": stock["rsi"],
                        "sma20": stock["sma20"]
                    })

                # Publish unified Top 50 Hotlist JSON string to Redis
                pipeline.set("quant:hotlist", json.dumps(hotlist_summary))
                await pipeline.execute()

                print("=" * 80)

            print(f"[T1] Full cycle finished in {time.time() - cycle_start:.2f}s. Sleeping 60s before next full sweep...")
            await asyncio.sleep(60)

    except KeyboardInterrupt:
        print("\n[T1] Terminal 1 process stopped by user.")
    finally:
        await r.aclose()


if __name__ == "__main__":
    asyncio.run(main())
