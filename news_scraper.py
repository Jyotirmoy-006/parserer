"""
news_scraper_agent.py - Terminal 2a: News Scraper Agent (Google RSS Engine)
----------------------------------------------------------------------------
Listens for the quant hotlist, fetches up to 15 recent headlines per stock 
using concurrent XML parsing, and stages the data in Redis for Terminal 2b.
"""

import asyncio
import csv
import json
import os
import re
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
INSTRUMENTS_CSV = "nse_instruments.csv"

# Corporate suffixes stripped when building the search query - the full legal
# name ("GAIL (India) Limited") rarely appears verbatim in headlines, so we
# search on the shorter common name instead while still disambiguating from
# tickers that collide with ordinary English words (PTC, ABB, GAIL, etc.)
_NAME_SUFFIXES = re.compile(
    r"\s*\b(limited|ltd\.?|industries|company|corp\.?|corporation)\b\s*$",
    re.IGNORECASE,
)


def load_company_names(csv_path: str = INSTRUMENTS_CSV) -> dict:
    """Builds a {base_symbol: company_name} map from nse_instruments.csv so
    the news query can disambiguate short/generic tickers (e.g. 'PTC', 'ABB')
    using the real company name instead of just the raw symbol text."""
    names = {}
    if not os.path.exists(csv_path):
        print(f"[T2a Warning] {csv_path} not found - falling back to symbol-only queries.")
        return names

    try:
        with open(csv_path, newline="", encoding="utf-8-sig") as f:
            reader = csv.DictReader(f)
            for row in reader:
                trd_symbol = (row.get("pTrdSymbol") or "").strip().upper()
                display_name = (row.get("pSymbolName") or row.get("pDesc") or "").strip()
                if not trd_symbol or not display_name:
                    continue
                base_symbol = trd_symbol.replace("-EQ", "").strip()
                cleaned = _NAME_SUFFIXES.sub("", display_name).strip()
                if cleaned and base_symbol not in names:
                    names[base_symbol] = cleaned
    except Exception as e:
        print(f"[T2a Warning] Failed to load company names from {csv_path}: {e}")

    return names


def get_google_news_url(symbol: str, company_name: str = None) -> str:
    """Formats a Google News RSS URL optimized for Indian NSE stocks."""
    clean_sym = symbol.split('-')[0]

    if company_name and company_name.upper() != clean_sym.upper():
        # Match on the ticker OR the real company name - the name alone
        # disambiguates generic/short tickers (ABB, GAIL, PTC) from
        # unrelated news that happens to contain the same letters.
        query = f'("{clean_sym}" OR "{company_name}") (NSE OR BSE OR stock OR share)'
    else:
        query = f'"{clean_sym}" (NSE OR stock OR share)'

    encoded_query = urllib.parse.quote(query)
    
    # hl=en-IN & gl=IN ensures we get Indian financial news sources
    return f"https://news.google.com/rss/search?q={encoded_query}&hl=en-IN&gl=IN&ceid=IN:en"


_SOURCE_SUFFIX = re.compile(r"\s*-\s*[^-]+$")  # Google News appends " - Publisher Name"
_NON_ALNUM = re.compile(r"[^a-z0-9 ]")
_HTML_TAG = re.compile(r"<[^>]+>")


def _clean_description(raw: str, title: str) -> str:
    """Google News RSS descriptions are often raw HTML (an anchor-wrapped
    repeat of the title, sometimes a list of related-article links). Strip
    tags, and drop it entirely if it's just the title again with no new info."""
    if not raw:
        return ""
    text = _HTML_TAG.sub(" ", raw)
    text = re.sub(r"\s+", " ", text).strip()
    if not text or text.lower() == (title or "").strip().lower():
        return ""
    return text


def _normalize_for_dedup(title: str) -> str:
    """Strips the trailing publisher name and punctuation so re-posts of the
    same wire story (identical headline, different outlet) collapse to one
    entry instead of being scored by FinBERT multiple times as if they were
    independent corroborating signals."""
    stripped = _SOURCE_SUFFIX.sub("", title).strip().lower()
    return _NON_ALNUM.sub("", stripped).strip()


def dedupe_articles(articles: list) -> list:
    """Drops near-duplicate headlines (same story, different publisher)."""
    seen = set()
    unique = []
    for article in articles:
        key = _normalize_for_dedup(article.get("title", ""))
        if key and key not in seen:
            seen.add(key)
            unique.append(article)
    return unique


async def fetch_news_for_stock(symbol: str, company_names: dict, session: aiohttp.ClientSession,
                                semaphore: asyncio.Semaphore) -> dict:
    """Asynchronously fetches and parses RSS news for a single stock."""
    async with semaphore:
        base_symbol = symbol.split('-')[0].strip().upper()
        company_name = company_names.get(base_symbol)
        url = get_google_news_url(symbol, company_name)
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
                        description = item.findtext('description')
                        pub_date = item.findtext('pubDate')
                        link = item.findtext('link')
                        
                        if title:
                            articles.append({
                                "title": title,
                                "description": _clean_description(description, title),
                                "published": pub_date,
                                "link": link
                            })

        except Exception as e:
            # Silent fail for individual network timeouts
            pass

        articles = dedupe_articles(articles)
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

    company_names = load_company_names()
    print(f"[T2a System] Loaded {len(company_names)} company names for query disambiguation.")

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
                tasks = [fetch_news_for_stock(sym, company_names, session, semaphore) for sym in symbols]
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