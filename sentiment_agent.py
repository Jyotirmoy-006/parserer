import asyncio
import json
import time
import aiohttp
import redis.asyncio as aioredis

# --- CONFIGURATION ---
REDIS_HOST = "localhost"
REDIS_PORT = 6379
OLLAMA_API_URL = "http://localhost:11434/v1/chat/completions"
LLM_MODEL = "llama3:latest"


async def evaluate_sentiment_fast(symbol: str, headlines: list[str], session: aiohttp.ClientSession) -> dict:
    """Evaluates sentiment using plain-text generation, clean terms, and sub-3s latency."""
    if not headlines:
        return None

    combined_news = "\n".join(f"- {h}" for h in headlines[:2])
    
    system_prompt = (
        "You are a ruthless quantitative hedge fund analyst. Analyze the headlines for the given company.\n"
        "Classify overall sentiment strictly as one of these three terms: BULLISH, BEARISH, or NEUTRAL.\n"
        "STRICT RULES:\n"
        "- BULLISH: ONLY for massive financial catalysts (huge earnings beat, major contracts, key acquisitions).\n"
        "- BEARISH: Direct bad news (lawsuits, regulatory fines, missed earnings, financial distress).\n"
        "- NEUTRAL: Everything else (PR fluff, awards, CEO talks, vague partnerships, general market noise).\n"
        "Format your response exactly on two lines:\n"
        "LINE 1: SENTIMENT: [BULLISH/BEARISH/NEUTRAL]\n"
        "LINE 2: REASON: [Concise max 10-word explanation]"
    )

    payload = {
        "model": LLM_MODEL,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": f"Stock: {symbol}\nHeadlines:\n{combined_news}"}
        ],
        "temperature": 0.0,
        "max_tokens": 40
    }

    start_time = time.time()
    try:
        async with session.post(OLLAMA_API_URL, json=payload, timeout=10) as response:
            elapsed = time.time() - start_time
            if response.status == 200:
                data = await response.json()
                content = data["choices"][0]["message"]["content"].strip()

                sentiment = "NEUTRAL"
                reason = "No clear catalyst identified."

                for line in content.split('\n'):
                    line_upper = line.upper()
                    if "BULLISH" in line_upper:
                        sentiment = "BULLISH"
                    elif "BEARISH" in line_upper:
                        sentiment = "BEARISH"
                    elif "NEUTRAL" in line_upper:
                        sentiment = "NEUTRAL"

                    if "REASON:" in line_upper:
                        reason = line.split(":", 1)[-1].strip()

                # Align score and signals accurately with explicit market terms
                if sentiment == "BULLISH":
                    trading_signal = "BUY"
                    score = +0.8
                elif sentiment == "BEARISH":
                    trading_signal = "AVOID"
                    score = -0.8
                else:
                    trading_signal = "HOLD"
                    score = 0.0

                return {
                    "symbol": symbol,
                    "sentiment_score": score,
                    "trading_signal": trading_signal,
                    "market_sentiment": sentiment,
                    "reasoning": reason,
                    "latency": round(elapsed, 2)
                }
            else:
                return {
                    "symbol": symbol,
                    "sentiment_score": 0.0,
                    "trading_signal": "HOLD",
                    "market_sentiment": "NEUTRAL",
                    "reasoning": f"Ollama HTTP {response.status}",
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
    """
    Permanently records this signal (independent of the 24h-expiring sentiment:{symbol}
    key) so Terminal 5 can check back on it later and fill in what the price actually
    did afterward. This is written now, at the moment T3 fires, because the entry
    price and the exact news snapshot behind this call can't be reconstructed later -
    Google News RSS isn't archived and quant:{symbol}'s price is a live, overwritten
    value, not history.
    """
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
        # Filled in later by strategy_evaluator.py (Terminal 5) as each horizon passes.
        "outcomes": {"1d": None, "3d": None, "7d": None},
    }
    log_key = f"signal:{symbol}:{int(logged_at)}"
    pipeline.set(log_key, json.dumps(entry))
    pipeline.zadd("signal_log_index", {log_key: logged_at})


async def main():
    print("==================================================")
    print("TERMINAL 3: FAST TEXT-PARSER SENTIMENT AGENT")
    print("==================================================")

    r = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)

    try:
        await r.ping()
        print("[T3 System] Connected to Redis. Listening on 'sentiment:queue'...")
    except Exception as e:
        print(f"[T3 FATAL] Cannot connect to Redis: {e}")
        return

    async with aiohttp.ClientSession() as session:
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
                headlines = [a.get("title", "") for a in news_data if a.get("title")]

                analysis = await evaluate_sentiment_fast(symbol, headlines, session)
                if not analysis:
                    continue

                sig = analysis["trading_signal"]
                market_sent = analysis["market_sentiment"]
                score = analysis["sentiment_score"]
                reason = analysis["reasoning"]
                latency = analysis["latency"]

                # Clean structured visual alignment for the console
                color_tag = "[BUY]" if sig == "BUY" else "[HOLD]" if sig == "HOLD" else "[AVOID]"
                print(f"  {color_tag:<7} {symbol:<15} | Bias: {market_sent:<8} | Score: {score:>+4.1f} | Time: {latency}s | Reason: {reason}")

                pipeline = r.pipeline()
                pipeline.set(f"sentiment:{symbol}", json.dumps(analysis), ex=86400)

                # Permanent track-record log for Terminal 5 - independent of the
                # 24h-expiring key above, and written regardless of BUY/HOLD/AVOID
                # so the track record includes what T3 chose *not* to flag too.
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
