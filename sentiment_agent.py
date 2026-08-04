"""
strategy_agent.py - Terminal 3: Fast FinBERT Sentiment & Strategy Agent
----------------------------------------------------------------------------
Listens on 'sentiment:queue', reads pre-fetched news from Redis, and uses 
FinBERT to calculate a highly accurate sentiment score. Outputs the exact 
same JSON schema and pushes BULLISH setups to 'risk:queue' for Terminal 4.
"""

import asyncio
import json
import time
import os
import sys
import redis.asyncio as aioredis
from transformers import BertTokenizer, BertForSequenceClassification, pipeline

# --- CONFIGURATION ---
REDIS_HOST = "localhost"
REDIS_PORT = 6379

class SuppressStderr:
    """Mutes C-level warnings from huggingface/transformers"""
    def __enter__(self):
        self._original_stderr = sys.stderr
        sys.stderr = open(os.devnull, 'w')
    def __exit__(self, exc_type, exc_val, exc_tb):
        sys.stderr.close()
        sys.stderr = self._original_stderr

print("[T3] Loading FinBERT model into memory (yiyanghkust/finbert-tone)...")
os.environ["TF_CPP_MIN_LOG_LEVEL"] = "3"
with SuppressStderr():
    # Explicitly load model and tokenizer to prevent config.json errors on Windows
    model = BertForSequenceClassification.from_pretrained('yiyanghkust/finbert-tone', num_labels=3)
    tokenizer = BertTokenizer.from_pretrained('yiyanghkust/finbert-tone')
    finbert = pipeline("sentiment-analysis", model=model, tokenizer=tokenizer)
print("[T3] FinBERT loaded and ready.")


def run_finbert_sync(headlines: list[str]) -> tuple[float, int]:
    """Synchronous CPU-bound batch processing for FinBERT."""
    if not headlines:
        return 0.0, 0
        
    results = finbert(headlines)
    total_score = 0.0
    
    for res in results:
        label = res['label']
        confidence = res['score']
        if label == "Positive":
            total_score += confidence
        elif label == "Negative":
            total_score -= confidence
            
    avg_score = total_score / len(headlines)
    return avg_score, len(headlines)


async def evaluate_sentiment_fast(symbol: str, headlines: list[str]) -> dict:
    """Evaluates sentiment using FinBERT, maintaining the legacy output structure."""
    if not headlines:
        return None

    start_time = time.time()
    try:
        # Run FinBERT in a background thread so it doesn't block the async event loop
        avg_score, count = await asyncio.to_thread(run_finbert_sync, headlines)
        elapsed = time.time() - start_time

        # Map the continuous FinBERT score to the legacy discrete strings
        if avg_score > 0.32:
            sentiment = "BULLISH"
            trading_signal = "BUY"
        elif avg_score < -0.22:
            sentiment = "BEARISH"
            trading_signal = "AVOID"
        else:
            sentiment = "NEUTRAL"
            trading_signal = "HOLD"

        reason = f"FinBERT score {avg_score:+.2f} across {count} headlines"

        return {
            "symbol": symbol,
            "sentiment_score": round(avg_score, 3),
            "trading_signal": trading_signal,
            "market_sentiment": sentiment,
            "reasoning": reason,
            "latency": round(elapsed, 2)
        }

    except Exception as e:
        elapsed = time.time() - start_time
        return {
            "symbol": symbol,
            "sentiment_score": 0.0,
            "trading_signal": "HOLD",
            "market_sentiment": "NEUTRAL",
            "reasoning": f"Error: {str(e)}",
            "latency": round(elapsed, 2)
        }


async def log_signal_for_tracking(r: aioredis.Redis, pipeline, symbol: str, analysis: dict):
    """Permanently records this signal for Terminal 5 (Evaluator) to check back on."""
    entry_price = None
    try:
        quant_raw = await r.hgetall(f"quant:{symbol}")
        if quant_raw and quant_raw.get("close"):
            entry_price = float(quant_raw["close"])
    except Exception:
        pass

    logged_at = time.time()
    entry = {
        "symbol": symbol,
        "logged_at": logged_at,
        "entry_price": entry_price,
        "trading_signal": analysis["trading_signal"],
        "market_sentiment": analysis["market_sentiment"],
        "score": analysis["sentiment_score"],
        "reasoning": analysis["reasoning"],
        "outcomes": {"1d": None, "3d": None, "7d": None},
    }
    log_key = f"signal:{symbol}:{int(logged_at)}"
    pipeline.set(log_key, json.dumps(entry))
    pipeline.zadd("signal_log_index", {log_key: logged_at})


async def main():
    print("==================================================")
    print("TERMINAL 3: FAST FINBERT SENTIMENT AGENT")
    print("==================================================")

    r = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)

    try:
        await r.ping()
        print("[T3 System] Connected to Redis. Listening on 'sentiment:queue'...")
    except Exception as e:
        print(f"[T3 FATAL] Cannot connect to Redis: {e}")
        return

    try:
        while True:
            queue_item = await r.blpop("sentiment:queue", timeout=2)
            if not queue_item:
                await asyncio.sleep(0.1)
                continue

            _, symbol = queue_item

            if await r.exists(f"sentiment:{symbol}"):
                continue

            raw_news = await r.get(f"news:{symbol}")
            if not raw_news:
                continue

            news_data = json.loads(raw_news)
            headlines = []
            for a in news_data:
                title = a.get("title", "")
                if not title:
                    continue
                description = a.get("description", "")
                # Combine title + description for more context per article -
                # the scraper already drops description when it's just a
                # repeat of the title, so no redundant text here.
                headlines.append(f"{title}. {description}" if description else title)

            analysis = await evaluate_sentiment_fast(symbol, headlines)
            if not analysis:
                continue

            sig = analysis["trading_signal"]
            market_sent = analysis["market_sentiment"]
            score = analysis["sentiment_score"]
            reason = analysis["reasoning"]
            latency = analysis["latency"]

            # Clean structured visual alignment for the console
            color_tag = "[BUY]" if sig == "BUY" else "[HOLD]" if sig == "HOLD" else "[AVOID]"
            print(f"  {color_tag:<7} {symbol:<15} | Bias: {market_sent:<8} | Score: {score:>+5.2f} | Time: {latency}s | Reason: {reason}")

            pipeline = r.pipeline()
            pipeline.set(f"sentiment:{symbol}", json.dumps(analysis), ex=86400)

            # Permanent track-record log for Terminal 5
            await log_signal_for_tracking(r, pipeline, symbol, analysis)

            if sig == "BUY":
                pipeline.rpush("risk:queue", symbol)

            await pipeline.execute()

    except KeyboardInterrupt:
        print("\n[T3] Terminal 3 stopped by user.")
    finally:
        await r.aclose()


if __name__ == "__main__":
    asyncio.run(main())