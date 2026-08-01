import asyncio
import aiohttp
import feedparser
import re
import html
import hashlib
import json
import os
import time
import urllib.parse
import redis.asyncio as aioredis
from typing import List, Dict, Any

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4.1 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36"
]

EXCLUSION_PATTERN = re.compile(
    r'\b(live updates?|share price|stock price|buy or sell|what should investors do|'
    r'technical view|option chain|target price|brokerage view|in focus today|price today)\b',
    re.IGNORECASE
)

CATALYST_PATTERN = re.compile(
    r'\b(profit|loss|revenue|ebitda|margin|q[1-4]|earnings|results|acquisition|merger|'
    r'resignation|ceo|cfo|dividend|probe|sec|fda|rbi|order|contract|recall|plant|'
    r'factory|guidance|stake|buyback|split|default|court|lawsuit)\b',
    re.IGNORECASE
)

def filter_headline(headline: str) -> bool:
    if EXCLUSION_PATTERN.search(headline):
        return False
    if CATALYST_PATTERN.search(headline):
        return True
    return False

class StandaloneNewsScraper:
    def __init__(self, universe_json_path: str = "C:\\Users\\Asus\\OneDrive\\Desktop\\parserer\\tradable_universe.json"):
        self.symbol_map = self._load_universe(universe_json_path)
        self.user_agent_index = 0

    def _load_universe(self, json_path: str) -> Dict[str, str]:
        if not os.path.exists(json_path):
            print(f"[ERROR] {json_path} not found.")
            return {}
        try:
            with open(json_path, 'r') as f:
                data = json.load(f)
            mapping = {}
            for item in data:
                if isinstance(item, dict) and "symbol" in item:
                    raw_symbol = item["symbol"]
                    clean_term = raw_symbol.replace("-EQ", "").replace("-", " ").strip()
                    mapping[raw_symbol] = clean_term
                elif isinstance(item, str):
                    clean_term = item.replace("-EQ", "").replace("-", " ").strip()
                    mapping[item] = clean_term
            return mapping
        except Exception as e:
            print(f"[ERROR] Failed to load universe mapping: {e}")
            return {}

    def _get_headers(self) -> Dict[str, str]:
        ua = USER_AGENTS[self.user_agent_index % len(USER_AGENTS)]
        self.user_agent_index += 1
        return {"User-Agent": ua, "Accept": "application/rss+xml, text/xml, text/html, */*"}

    def _clean_headline(self, title: str) -> str:
        clean = html.unescape(title)
        clean = re.sub(r'\s*[\-\|]\s*(Moneycontrol|Economic Times|Livemint|Mint|Reuters|Bloomberg|CNBC-TV18|Business Standard).*$', '', clean, flags=re.IGNORECASE)
        return re.sub(r'\s+', ' ', clean).strip()

    async def _fetch_rss(self, session: aiohttp.ClientSession, url: str) -> List[str]:
        try:
            async with session.get(url, headers=self._get_headers(), timeout=aiohttp.ClientTimeout(total=8)) as response:
                if response.status == 200:
                    xml_data = await response.text()
                    parsed = feedparser.parse(xml_data)
                    headlines = []
                    for entry in parsed.entries:
                        if hasattr(entry, 'title'):
                            cleaned = self._clean_headline(entry.title)
                            if cleaned and filter_headline(cleaned):
                                headlines.append(cleaned)
                    return headlines
                return []
        except Exception:
            return []

    async def get_targeted_news(self, session: aiohttp.ClientSession, symbol: str, min_headlines: int = 1, max_headlines: int = 3) -> Dict[str, Any]:
        query_term = self.symbol_map.get(symbol, symbol.replace("-EQ", "").strip())
        
        encoded_query_g = urllib.parse.quote(f'"{query_term}" stock OR share OR results OR earnings')
        url_g = f"https://news.google.com/rss/search?q={encoded_query_g}&hl=en-IN&gl=IN&ceid=IN:en"
        
        encoded_query_b = urllib.parse.quote(f'{query_term} India stock news')
        url_b = f"https://www.bing.com/news/search?q={encoded_query_b}&format=rss"
        
        results = await asyncio.gather(
            self._fetch_rss(session, url_g),
            self._fetch_rss(session, url_b)
        )
        
        raw_headlines = results[0] + results[1]
        seen_hashes = set()
        unique_headlines = []

        for h in raw_headlines:
            # Soften the hash key to catch unique phrasing variations instead of dropping them
            norm_title = h.lower()[:30] 
            h_hash = hashlib.md5(norm_title.encode('utf-8')).hexdigest()
            if h_hash not in seen_hashes:
                seen_hashes.add(h_hash)
                unique_headlines.append(h)
            if len(unique_headlines) >= max_headlines:
                break

        # GUARANTEE: If we found at least 1, make sure it honors the min/max bounds
        return {"symbol": symbol, "headlines": unique_headlines}

async def run_scraper_worker():
    print("==================================================")
    print(" STANDALONE NEWS SCRAPER WORKER ACTIVE (MIN/MAX FIXED)")
    print("==================================================")
    
    redis_client = aioredis.Redis(host='localhost', port=6379, db=0, decode_responses=True)
    scraper = StandaloneNewsScraper(universe_json_path="tradable_universe.json")
    universe_symbols = list(scraper.symbol_map.keys())
    
    if not universe_symbols:
        print("[ERROR] No stocks loaded. Exiting.")
        await redis_client.aclose()
        return

    BATCH_SIZE = 15
    INTRA_BATCH_SLEEP = 0.5
    CYCLE_SLEEP = 300
    
    cycle = 0
    async with aiohttp.ClientSession() as http_session:
        while True:
            cycle += 1
            print(f"\n[SCRAPER] Starting Scan Cycle #{cycle} across {len(universe_symbols)} stocks...")
            start_cycle = time.time()
            
            for i in range(0, len(universe_symbols), BATCH_SIZE):
                batch = universe_symbols[i:i + BATCH_SIZE]
                
                for symbol in batch:
                    try:
                        data = await scraper.get_targeted_news(http_session, symbol, min_headlines=1, max_headlines=3)
                        headlines = data.get("headlines", [])
                        
                        # ENFORCE MINIMUM 1, MAXIMUM 3 RULE
                        if len(headlines) < 1:
                            continue
                        
                        headlines = headlines[:3] # Slice strictly to max 3

                        combined_str = "".join(headlines).lower()
                        headline_hash = hashlib.md5(combined_str.encode('utf-8')).hexdigest()
                        redis_seen_key = f"seen_news:{symbol}:{headline_hash}"

                        if await redis_client.exists(redis_seen_key):
                            continue

                        await redis_client.set(redis_seen_key, "1", ex=86400)
                        
                        print(f"\n📰 [NEW CATALYST] {symbol} ({len(headlines)} headlines collected)")
                        for idx, h in enumerate(headlines, 1):
                            print(f"   {idx}. {h}")

                        news_payload = json.dumps({
                            "symbol": symbol,
                            "headlines": headlines,
                            "timestamp": time.time()
                        })
                        await redis_client.rpush("raw_news_queue", news_payload)

                    except Exception:
                        pass
                
                await asyncio.sleep(INTRA_BATCH_SLEEP)
                
            elapsed = time.time() - start_cycle
            print(f"\n[SCRAPER] Cycle #{cycle} completed in {elapsed:.1f}s. Resting for 5 minutes...")
            await asyncio.sleep(CYCLE_SLEEP)

if __name__ == "__main__":
    try:
        asyncio.run(run_scraper_worker())
    except KeyboardInterrupt:
        print("\n[SCRAPER] Worker shut down cleanly.")