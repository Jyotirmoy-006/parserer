"""
news_scraper_agent.py - Terminal 2a: News Scraper Agent (Google RSS Engine)
----------------------------------------------------------------------------
Listens for the quant hotlist, fetches up to 15 recent headlines per stock 
using concurrent XML parsing, and stages the data in Redis for Terminal 2b.
"""

import asyncio
import json
import time
import urllib.parse
import xml.etree.ElementTree as ET
import aiohttp
import redis.asyncio as aioredis

# --- CONFIGURATION ---
REDIS_HOST = "localhost"
REDIS_PORT = 6379
CONCURRENCY_LIMIT = 10     # Max parallel Google News requests
NEWS_EXPIRY = 86400        # Keep news in Redis for 24 hours
MAX_ARTICLES_PER_STOCK = 15 # Increased to 15 headlines for robust FinBERT batch context


def get_google_news_url(symbol: str) -> str:
    """Formats a Google News RSS URL optimized for Indian NSE stocks."""
    # Strip the '-EQ' and build a targeted search query
    clean_sym = symbol.split('-')[0]
    # E.g., "RELIANCE" AND ("NSE" OR "Stock" OR "Share")
    query = f'"{clean_sym}" (NSE OR stock OR share)'
    encoded_query = urllib.parse.quote(query)
    
    # hl=en-IN & gl=IN ensures we get Indian financial news sources
    return f"https://news.google.com/rss/search?q={encoded_query}&hl=en-IN&gl=IN&ceid=IN:en"


async def fetch_news_for_stock(symbol: str, session: aiohttp.ClientSession, semaphore: asyncio.Semaphore) -> dict:
    """Asynchronously fetches and parses RSS news for a single stock."""
    async with semaphore:
        url = get_google_news_url(symbol)
        articles = []
        
        try:
            # 10-second timeout so a bad connection doesn't hang the loop
            async with session.get(url, timeout=10) as response:
                if response.status == 200:
                    xml_data = await response.text()
                    
                    # Parse the RSS XML tree
                    root = ET.fromstring(xml_data)
                    
                    # Find all <item> tags (articles) and grab the top 15
                    for item in root.findall('.//channel/item')[:MAX_ARTICLES_PER_STOCK]:
                        title = item.findtext('title')
                        pub_date = item.findtext('pubDate')
                        link = item.findtext('link')
                        
                        if title:
                            articles.append({
                                "title": title,
                                "published": pub_date,
                                "link": link
                            })
                            
        except Exception as e:
            # Silent fail for individual network timeouts
            pass

        return {"symbol": symbol, "articles": articles}


async def main():
    print("==================================================")
    print("TERMINAL 2a: NEWS SCRAPER AGENT (GOOGLE RSS ENGINE)")
    print("==================================================")
    
    r = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)
    
    try:
        await r.ping()
        print("[T2a System] Connected to Redis successfully. Waiting for Quant Hotlist...")
    except Exception as e:
        print(f"[T2a FATAL] Cannot connect to Redis: {e}")
        return

    semaphore = asyncio.Semaphore(CONCURRENCY_LIMIT)
    last_processed_hash = None

    # Persistent HTTP session for speed
    async with aiohttp.ClientSession() as session:
        try:
            while True:
                # 1. Fetch the latest hotlist from T1
                raw_hotlist = await r.get("quant:hotlist")
                
                if not raw_hotlist:
                    await asyncio.sleep(5)
                    continue
                
                # 2. Check if we've already processed this exact list to avoid re-scraping
                current_hash = hash(raw_hotlist)
                if current_hash == last_processed_hash:
                    await asyncio.sleep(5)
                    continue
                
                print("\n[T2a] New Hotlist detected! Commencing news sweep...")
                cycle_start = time.time()
                last_processed_hash = current_hash
                
                hotlist = json.loads(raw_hotlist)
                symbols = [stock["symbol"] for stock in hotlist]
                
                # 3. Fetch news concurrently for all 50 hotlisted stocks
                tasks = [fetch_news_for_stock(sym, session, semaphore) for sym in symbols]
                results = await asyncio.gather(*tasks)
                
                valid_news_count = 0
                pipeline = r.pipeline()
                
                for res in results:
                    symbol = res["symbol"]
                    articles = res["articles"]
                    
                    if articles:
                        valid_news_count += 1
                        print(f"  -> {symbol:<15} | Found {len(articles)} recent headlines")
                        
                        # Save news data to Redis for the Dashboard
                        pipeline.set(f"news:{symbol}", json.dumps(articles), ex=NEWS_EXPIRY)
                        
                        # Push symbol to the T2b Sentiment Queue so FinBERT knows what to read next
                        pipeline.rpush("sentiment:queue", symbol)
                    else:
                        print(f"  -> {symbol:<15} | No recent news found")
                
                await pipeline.execute()
                
                elapsed = time.time() - cycle_start
                print("-" * 60)
                print(f"[T2a] Sweep complete in {elapsed:.2f}s. Fetched news for {valid_news_count}/{len(symbols)} stocks.")
                print(f"[T2a] Pushed {valid_news_count} symbols to T2b FinBERT Queue. Idling...\n")
                
        except KeyboardInterrupt:
            print("\n[T2a] Scraper Agent process stopped by user.")
        finally:
            await r.aclose()


if __name__ == "__main__":
    asyncio.run(main())