import os
import csv
import json
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("UniverseScreener")

class UniverseScreener:
    def __init__(self, input_csv="C:\\Users\\Asus\\OneDrive\\Desktop\\parserer\\nse_instruments.csv", output_json="C:\\Users\\Asus\\OneDrive\\Desktop\\parserer\\tradable_universe.json"):
        self.input_csv = input_csv
        self.output_json = output_json

    def screen_universe(self):
        if not os.path.exists(self.input_csv):
            logger.error(f"Input file {self.input_csv} not found. Make sure it's in the same folder.")
            return

        tradable_stocks = []
        total_rows = 0

        logger.info("Starting institutional screening process on exchange master...")
        
        with open(self.input_csv, mode='r', encoding='utf-8', errors='ignore') as f:
            reader = csv.DictReader(f)
            for row in reader:
                total_rows += 1
                
                # 1. Identify Symbol, Segment, and Series (Adjusted for Kotak Neo column headers)
                symbol = row.get('pTrdSymbol') or row.get('pSymbolName') or row.get('TRADING_SYMBOL', '')
                segment = row.get('pExchSeg') or row.get('pSegment') or ''
                series = row.get('pSeries') or row.get('SERIES') or row.get('pGroup') or ''
                
                if not symbol:
                    continue
                    
                symbol = symbol.strip().upper()
                
                # 2. Institutional Filters
                
                # Filter A: Must be Cash Market (Equities) - Drops Futures, Options, Currency
                if segment.lower() not in ['nse_cm', 'c', 'equities', 'bse_cm']:
                    continue
                    
                # Filter B: Must be 'EQ' (Equity) Series - Drops SME, Trade-to-Trade, Bonds, ETFs
                if series and series.upper() != 'EQ':
                    continue
                    
                # Filter C: Exclude complex index names, NIFTY derivatives, or symbols with numbers
                if "NIFTY" in symbol or "SENSEX" in symbol or any(char.isdigit() for char in symbol):
                    continue
                    
                # Format for global data APIs (Yahoo Finance compatibility)
                yf_ticker = f"{symbol}.NS" if "nse" in segment.lower() else f"{symbol}.BO"
                
                tradable_stocks.append({
                    "symbol": symbol,
                    "yf_ticker": yf_ticker,
                    "segment": segment,
                    "series": series
                })

        # Deduplicate to ensure no overlapping tokens
        unique_stocks_dict = {stock['symbol']: stock for stock in tradable_stocks}
        final_list = list(unique_stocks_dict.values())

        logger.info("Screening complete!")
        logger.info(f"Raw instruments processed: {total_rows}")
        logger.info(f"Clean tradable equities extracted: {len(final_list)}")

        # Output the clean, liquid list for the news monitor to consume
        with open(self.output_json, 'w', encoding='utf-8') as f:
            json.dump(final_list, f, indent=4)
            
        logger.info(f"Tradable universe saved to '{self.output_json}'. Ready for pipeline ingestion.")

if __name__ == "__main__":
    screener = UniverseScreener()
    screener.screen_universe()