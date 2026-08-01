import asyncio
import json
import time
import redis.asyncio as aioredis
from openai import AsyncOpenAI

REDIS_HOST = "localhost"
REDIS_PORT = 6379

async def main():
    print("[SYSTEM] Initializing Terminal 2: Fast Text-Parser Sentiment Worker...")
    print("==================================================")
    print("TERMINAL 2: ROBUST FAST SENTIMENT WORKER ACTIVE")
    print("==================================================")
    
    r = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)
    llm_client = AsyncOpenAI(api_key="EMPTY", base_url="http://localhost:8000/v1")
    
    print("[SYSTEM] Listening for items in 'raw_news_queue'...")
    print("-" * 50)
    
    try:
        while True:
            queue_item = await r.blpop("raw_news_queue", timeout=1)
            if not queue_item:
                await asyncio.sleep(0.5)
                continue

            _, raw_data = queue_item
            payload = json.loads(raw_data)
            symbol = payload.get("symbol")
            headlines = payload.get("headlines", [])
            
            print(f"[EVAL] Processing {symbol} with {len(headlines)} headlines...")
            
            combined_news = "\n".join(f"- {h}" for h in headlines)
            system_prompt = (
                "You are a strict financial risk manager. Analyze the headlines. "
                "Classify overall sentiment as exactly one of: BULLISH, BEARISH, or NEUTRAL. "
                "Format response on line 1: SENTIMENT: [BULLISH/BEARISH/NEUTRAL]. "
                "On line 2, write 'REASON: [Short 10-word explanation]'."
            )
            
            try:
                response = await llm_client.chat.completions.create(
                    model="llama3:latest",
                    messages=[
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": f"Stock: {symbol}\nHeadlines:\n{combined_news}"}
                    ],
                    temperature=0.0,
                    max_tokens=40
                )
                content = response.choices[0].message.content.strip()
                
                sentiment = "NEUTRAL"
                reason = "Parsed successfully."
                for line in content.split('\n'):
                    if "BULLISH" in line.upper(): sentiment = "BULLISH"
                    elif "BEARISH" in line.upper(): sentiment = "BEARISH"
                    elif "NEUTRAL" in line.upper(): sentiment = "NEUTRAL"
                    if "REASON:" in line.upper():
                        reason = line.split(":", 1)[-1].strip()
                        
                # Store evaluated payload back into Redis
                await r.hset(f"news:{symbol}", mapping={
                    "headline": headlines[0] if headlines else "N/A",
                    "sentiment": sentiment,
                    "reason": reason,
                    "timestamp": time.time()
                })
                print(f"[SUCCESS] {symbol} -> {sentiment} | {reason}")
                
            except Exception as llm_err:
                print(f"[FATAL] Sentiment worker error for {symbol}: {str(llm_err)}")
                
    except Exception as e:
        print(f"[FATAL] Connection loop error: {str(e)}")
    finally:
        await r.aclose()

if __name__ == "__main__":
    asyncio.run(main())