import os
import csv
import json
import logging
from news_scraper import EnterpriseNewsScraper

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("BatchProcessor")

class MarketDataBatchProcessor:
    def __init__(self, csv_filepath: str):
        self.csv_filepath = csv_filepath
        self.scraper = EnterpriseNewsScraper()

    def load_symbols_from_kotak_csv(self, segment_filter="EQ") -> list:
        symbols = []
        if not os.path.exists(self.csv_filepath):
            logger.error(f"Instrument master CSV not found at: {self.csv_filepath}")
            return symbols

        logger.info(f"Loading symbols from Kotak Neo master: {self.csv_filepath}")
        try:
            with open(self.csv_filepath, mode='r', encoding='utf-8', errors='ignore') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    # Common column name lookups for Kotak Neo instrument exports
                    sym = (
                        row.get('TRADING_SYMBOL') or 
                        row.get('pSymbol') or 
                        row.get('symbol') or 
                        row.get('TradingSymbol') or
                        row.get('Symbol')
                    )
                    segment = (
                        row.get('SEGMENT') or 
                        row.get('pSegment') or 
                        row.get('Segment') or ''
                    )

                    if sym:
                        sym = sym.strip().upper()
                        if segment_filter and segment:
                            if segment_filter.upper() in segment.upper():
                                symbols.append(sym)
                        else:
                            symbols.append(sym)
                            
            symbols = list(set(symbols))
            logger.info(f"Successfully loaded {len(symbols)} unique symbols from instrument master.")
        except Exception as e:
            logger.error(f"Error parsing Kotak CSV file: {e}")

        return symbols

    def run_batch_pipeline(self, output_filename="compiled_market_news.json", limit_stocks=20):
        symbols = self.load_symbols_from_kotak_csv()
        if not symbols:
            logger.warning("No symbols found to process. Check your CSV file path and column mappings.")
            return

        target_symbols = symbols[:limit_stocks]
        logger.info(f"Initiating batch news aggregation for {len(target_symbols)} symbols...")

        master_dataset = []

        for idx, ticker in enumerate(target_symbols, 1):
            logger.info(f"[{idx}/{len(target_symbols)}] Fetching news matrix for: {ticker}")
            articles = self.scraper.fetch_live_feed(ticker)
            
            if articles:
                master_dataset.extend(articles)

        with open(output_filename, 'w', encoding='utf-8') as f:
            json.dump(master_dataset, f, indent=4)

        logger.info(f"Batch processing complete! Compiled {len(master_dataset)} articles into '{output_filename}'")

if __name__ == "__main__":
    # Make sure this matches the actual file name of your Kotak Neo CSV in the folder
    kotak_csv_path = "C:\\Users\\Asus\\OneDrive\\Desktop\\parserer\\nse_instruments.csv" 
    
    processor = MarketDataBatchProcessor(csv_filepath=kotak_csv_path)
    processor.run_batch_pipeline(output_filename="compiled_market_news.json", limit_stocks=10)