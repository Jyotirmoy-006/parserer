import os
import re
import csv
import json
import logging
import feedparser

try:
    from dotenv import load_dotenv
    if os.path.exists(".env"):
        load_dotenv()
except ImportError:
    pass

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("SinglePassMarketPipeline")

class SinglePassMarketPipeline:
    def __init__(self, csv_filepath: str):
        self.csv_filepath = csv_filepath
        self.rss_sources = [
            "https://economictimes.indiatimes.com/markets/stocks/rssfeeds/2146842.cms",
            "https://www.moneycontrol.com/rss/latestnews.xml",
            "https://www.moneycontrol.com/rss/marketreports.xml"
        ]

    def load_all_symbols(self, segment_filter="nse_cm") -> list:
        """Loads every single trading symbol from your Kotak Neo instrument CSV."""
        symbols = set()
        if not os.path.exists(self.csv_filepath):
            logger.error(f"Instrument master CSV not found at: {self.csv_filepath}")
            return []

        logger.info(f"Loading complete symbol registry from: {self.csv_filepath}")
        try:
            with open(self.csv_filepath, mode='r', encoding='utf-8', errors='ignore') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    sym = (
                        row.get('pTrdSymbol') or 
                        row.get('pSymbolName') or 
                        row.get('TRADING_SYMBOL')
                    )
                    segment = row.get('pExchSeg') or row.get('pSegment') or ''

                    if sym:
                        sym = sym.strip().upper()
                        if segment_filter and segment:
                            if segment_filter.lower() in segment.lower():
                                symbols.add(sym)
                        else:
                            symbols.add(sym)
                            
            logger.info(f"Successfully loaded {len(symbols)} unique symbols into memory registry.")
        except Exception as e:
            logger.error(f"Error parsing CSV registry: {e}")

        return list(symbols)

    def fetch_master_news_pool(self) -> list:
        """Pulls all available articles from RSS feeds ONCE to avoid rate limits."""
        master_pool = []
        logger.info("Fetching global financial news streams (Single-pass network call)...")

        for url in self.rss_sources:
            try:
                parsed_data = feedparser.parse(url)
                for entry in parsed_data.entries:
                    title = getattr(entry, 'title', '')
                    summary = getattr(entry, 'summary', '')
                    published = getattr(entry, 'published', 'Recent timestamp')

                    clean_title = self._sanitise_text(title)
                    clean_summary = self._sanitise_text(summary)

                    if clean_title:
                        master_pool.append({
                            "title": clean_title,
                            "summary": clean_summary,
                            "published": published,
                            "source_feed": url,
                            "corpus": f"{clean_title} {clean_summary}".lower()
                        })
            except Exception as e:
                logger.error(f"Error reading feed {url}: {str(e)}")

        # Deduplicate articles globally based on title
        unique_articles = []
        seen_titles = set()
        for art in master_pool:
            if art['title'] not in seen_titles:
                seen_titles.add(art['title'])
                unique_articles.append(art)

        logger.info(f"Collected and cleaned {len(unique_articles)} unique master articles from the web.")
        return unique_articles

    def run_pipeline(self, output_filename="compiled_market_news.json"):
        """Maps thousands of exchange symbols against the master news pool locally in memory."""
        symbols = self.load_all_symbols()
        if not symbols:
            logger.warning("No symbols found. Verify your CSV path.")
            return

        articles = self.fetch_master_news_pool()
        if not articles:
            logger.warning("No news articles fetched from feeds.")
            return

        logger.info(f"Mapping {len(symbols)} symbols against {len(articles)} master articles locally...")
        
        matched_dataset = []
        matched_count = 0

        # High-speed local memory matching loop (No extra network calls)
        for symbol in symbols:
            pattern = r'\b{}\b'.format(re.escape(symbol.lower()))
            
            for art in articles:
                if re.search(pattern, art['corpus']):
                    matched_dataset.append({
                        "symbol": symbol,
                        "title": art['title'],
                        "summary": art['summary'],
                        "published": art['published'],
                        "source_feed": art['source_feed']
                    })
                    matched_count += 1

        # Fallback: If strict matching yields nothing for some symbols, attach general market pulse
        if not matched_dataset:
            logger.info("No direct symbol matches found. Attaching general market intelligence stream as fallback.")
            for art in articles[:15]:
                matched_dataset.append({
                    "symbol": "MARKET_WIDE",
                    "title": art['title'],
                    "summary": art['summary'],
                    "published": art['published'],
                    "source_feed": art['source_feed']
                })

        with open(output_filename, 'w', encoding='utf-8') as f:
            json.dump(matched_dataset, f, indent=4)

        logger.info(f"Pipeline complete! Mapped {matched_count} total hits across your symbol registry. Saved to '{output_filename}'.")

    @staticmethod
    def _sanitise_text(raw_html: str) -> str:
        if not raw_html:
            return ""
        cleaner = re.compile('<.*?>')
        clean_text = re.sub(cleaner, '', raw_html)
        return " ".join(clean_text.split()).strip()

if __name__ == "__main__":
    kotak_csv_path = "C:\\Users\\Asus\\OneDrive\\Desktop\\parserer\\nse_instruments.csv"
    pipeline = SinglePassMarketPipeline(csv_filepath=kotak_csv_path)
    pipeline.run_pipeline(output_filename="compiled_market_news.json")