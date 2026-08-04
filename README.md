# 📈 Quant Command & Control Desk

A **multi-agent algorithmic trading system** for the Indian stock market (NSE) with live broker integration via **Kotak Neo API**. The system runs six autonomous terminal agents orchestrated through a real-time FastAPI dashboard, communicating via Redis pub/sub queues.

> **⚠️ Paper Trading Only** — All trade execution is simulated against a virtual ₹1,00,000 paper wallet. No real orders are placed unless you explicitly modify the execution agent.

---

## 🏗️ Architecture Overview

The system is composed of **6 autonomous agents (Terminals)** that form a data pipeline, plus a central **Command & Control dashboard (Terminal 0)** that manages them all:

```
┌──────────────────────────────────────────────────────────────────────┐
│                    TERMINAL 0 — Command & Control                    │
│              FastAPI Dashboard (localhost:8080)                       │
│    Manages all agents · Live UI · Kotak Neo Login · Search Modal     │
└───────────┬──────────────┬──────────────┬──────────────┬─────────────┘
            │              │              │              │
     ┌──────▼──────┐ ┌────▼────┐  ┌──────▼──────┐ ┌────▼────────┐
     │ Terminal 1  │ │Terminal 2│  │ Terminal 3  │ │ Terminal 5   │
     │ Quant Agent │→│  News   │→ │  Sentiment  │ │  Strategy    │
     │ (Scanner)   │ │ Scraper │  │   Agent     │ │  Evaluator   │
     └─────────────┘ └─────────┘  └──────┬──────┘ └──────────────┘
                                         │
                                  ┌──────▼──────┐
                                  │ Terminal 4  │
                                  │ Risk Agent  │
                                  └──────┬──────┘
                                         │
                                  ┌──────▼──────┐
                                  │ Terminal 6  │
                                  │  Execution  │
                                  │   Agent     │
                                  └─────────────┘
```

### Data Flow

```
Tradable Universe (1800+ NSE stocks)
  → T1 scans all stocks, ranks by volume spike → Top 50 Hotlist
    → T2 scrapes Google News RSS for each hotlisted stock
      → T3 runs FinBERT NLP sentiment on headlines → BUY / HOLD / AVOID
        → T4 validates risk filters, position sizing, correlation checks
          → T6 executes paper trade with slippage & real fee modeling
            → T5 tracks 1d/3d/7d signal outcomes for strategy validation
```

---

## 🧩 Agent Breakdown

### Terminal 1 — Quant Agent (`quant_agent.py`)

Full-market quantitative scanner that evaluates the entire tradable universe every 60 seconds.

- **Data Source**: Yahoo Finance (batch downloads via `yfinance`)
- **Indicators Computed**: SMA20, RSI14, Volume Delta (% spike vs 20-day avg)
- **Output**: Top 50 stocks ranked by volume spike → published to `quant:hotlist` in Redis
- **Features**:
  - Processes ~1800 stocks in batches of 150 per HTTP payload
  - 30-minute cooldown penalty box to prevent re-hotlisting the same stock
  - Caches all quant telemetry per-stock in Redis for dashboard lookup

### Terminal 2 — News Scraper (`news_scraper.py`)

Concurrent headline scraper triggered by the Quant Agent's hotlist.

- **Data Source**: Google News RSS (Indian financial sources, `hl=en-IN&gl=IN`)
- **Concurrency**: Up to 10 parallel async HTTP requests via `aiohttp`
- **Output**: Up to 15 headlines per stock → stored in Redis, symbols pushed to `sentiment:queue`
- **Cycle**: Detects new hotlist via hash comparison to avoid redundant scrapes

### Terminal 3 — Sentiment Agent (`sentiment_agent.py`)

NLP-powered sentiment classifier using **FinBERT** (`yiyanghkust/finbert-tone`).

- **Model**: Pre-trained BERT for financial sentiment (Positive / Negative / Neutral)
- **Process**: Reads headlines from Redis, runs batch inference, maps scores to trading signals
- **Signal Thresholds**:
  - Score > +0.32 → **BULLISH / BUY**
  - Score < -0.22 → **BEARISH / AVOID**
  - Otherwise → **NEUTRAL / HOLD**
- **Output**: BUY signals pushed to `risk:queue` for Terminal 4; all signals logged permanently for Terminal 5

### Terminal 4 — Risk Agent (`risk_agent.py`)

Multi-layered risk management and position sizing engine.

- **Filters Applied** (in order):
  1. Global circuit breaker check (halts trading if daily drawdown > 5%)
  2. Duplicate position guard
  3. Minimum price filter (rejects stocks < ₹40)
  4. Price > SMA20 (uptrend confirmation)
  5. RSI bounds (53–75 momentum zone)
  6. Max open positions cap (20)
  7. **Statistical correlation diversification** — downloads 30-day price history and blocks a new stock if it's highly correlated (>0.75) with 3+ existing holdings
  8. Cash sufficiency check
- **Position Sizing**: Fixed-risk model (1% portfolio risk per trade, 5% max position cap)
- **Exit Rules**: 2.5% stop-loss, 4.5% take-profit
- **Output**: Validated orders pushed to `execution:queue`

### Terminal 5 — Strategy Evaluator (`strategy_evaluator.py`)

Backtesting and signal outcome tracker that validates the system's predictive accuracy.

- **Horizons Tracked**: 1-day, 3-day, 7-day returns after each signal
- **Check Interval**: Every 15 minutes
- **Statistical Gate**: Warns against trusting metrics until at least 30 resolved outcomes exist (minimum sample size for significance)
- **Output**: Updates signal records in Redis with actual outcome returns; prints win-rate reports

### Terminal 6 — Execution Agent (`execution_agent.py`)

Paper trading execution engine with realistic market simulation.

- **Live Price Strategy**:
  1. Attempts Kotak Neo live LTP quote (independent broker session)
  2. Falls back to Yahoo Finance if broker session unavailable
- **Realistic Simulation**:
  - 0.1% slippage on both entry and exit fills
  - Full Kotak Neo Trade Free Youth fee modeling (STT, exchange charges, SEBI, stamp duty, DP charges, GST)
  - 20% STCG tax on profitable trades
- **Position Monitoring**: Checks open positions every 30 seconds against stop-loss / take-profit
- **Circuit Breaker**: Trips a global halt if total equity drawdown exceeds 5%

---

## 🔧 Supporting Modules

### `kotak_api.py` — Kotak Neo API Wrapper

Thin data-access layer around the `neo_api_client` SDK with four responsibilities:

| Class | Purpose |
|---|---|
| `KotakNeoClient` | Two-step TOTP login, in-memory session management, live quote fetching |
| `PublicHistoricalData` | Historical OHLC from Yahoo Finance (Kotak has no chart endpoint) |
| `InstrumentSearch` | Loads `nse_instruments.csv` for symbol/name search |
| `KotakAPIError` | Unified exception type for clean JSON error responses |

### `screener.py` — Universe Screener

Pre-processing utility that filters `nse_instruments.csv` (~50,000 raw instruments) down to a clean tradable universe:
- Filters to NSE Cash Market (Equity series only)
- Excludes index derivatives, SME, bonds, ETFs, penny tickers
- Outputs `tradable_universe.json` (~1800 stocks)

### `app.py` — Command & Control Dashboard (Terminal 0)

FastAPI web server that ties everything together:

- **Subprocess Management**: Launches/stops each agent as a real child process with live stdout streaming
- **Kotak Neo Integration**: TOTP login modal, session status, live broker quotes for holdings
- **Instrument Token Sync**: Loads all NSE cash segment tokens from CSV into Redis at login
- **API Endpoints**: Wallet, holdings, search, signals, stock detail
- **Frontend**: Single-page dark-themed dashboard (TailwindCSS + JetBrains Mono) with real-time polling

---

## 🚀 Getting Started

### Prerequisites

- **Python 3.10+**
- **Redis** server running on `localhost:6379`
- **Kotak Neo Trading Account** (for live quotes — system works without it via Yahoo Finance fallback)

### Installation

```bash
# Clone the repository
git clone https://github.com/Jyotirmoy-006/parserer.git
cd parserer

# Create and activate virtual environment
python -m venv .venv

# Windows
.venv\Scripts\activate

# Linux/macOS
source .venv/bin/activate

# Install dependencies
pip install -r requirements.txt

# Install Kotak Neo SDK (optional — for live broker integration)
pip install "git+https://github.com/Kotak-Neo/Kotak-neo-api-v2.git@v2.0.2#egg=neo_api_client"
```

### First-Time Setup

```bash
# 1. Generate the tradable universe from the NSE instrument master
python screener.py

# 2. (Optional) Test FinBERT model download
python test_finbert.py

# 3. Start the dashboard
python app.py
```

Then open **http://localhost:8080** in your browser.

### Running the System

1. Open the dashboard at `http://localhost:8080`
2. **(Optional)** Click **Login (TOTP)** and enter your Kotak Neo TOTP for live broker quotes
3. Click **Start** on each Terminal card in order: T1 → T2 → T3 → T4 → T5 → T6
4. Watch the pipeline process stocks in real-time through the log panels

---

## 📡 API Reference

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/` | Dashboard HTML |
| `GET` | `/state` | Worker status, logs, hotlist, Redis status |
| `POST` | `/toggle/{worker_id}` | Start/stop an agent (`quant`, `news`, `sentiment`, `risk`, `evaluator`, `execution`) |
| `POST` | `/api/login` | Kotak Neo TOTP authentication (`{"totp": "123456"}`) |
| `POST` | `/api/logout` | End Kotak Neo session |
| `GET` | `/api/session/status` | Kotak authentication state |
| `GET` | `/api/wallet` | Paper wallet balance, invested capital, total equity, ledger |
| `GET` | `/api/holdings` | Active portfolio positions with live PnL |
| `GET` | `/api/search?q=REL` | Search tradable universe symbols |
| `GET` | `/api/stock/{symbol}` | Per-stock quant, news, and sentiment data |
| `GET` | `/api/signals?limit=100` | Signal track record with 1d/3d/7d outcomes |

---

## 🗄️ Redis Key Schema

| Key Pattern | Type | Source | Description |
|---|---|---|---|
| `quant:hotlist` | String (JSON) | T1 | Current Top 50 hotlist |
| `quant:{SYMBOL}` | Hash | T1 | Per-stock quant metrics (close, sma20, rsi, volume_delta) |
| `cooldown:{SYMBOL}` | String | T1 | 30-min hotlist rotation penalty |
| `news:{SYMBOL}` | String (JSON) | T2 | Cached headlines (24h TTL) |
| `sentiment:queue` | List | T2→T3 | Symbols awaiting FinBERT analysis |
| `sentiment:{SYMBOL}` | String (JSON) | T3 | Sentiment analysis result (24h TTL) |
| `risk:queue` | List | T3→T4 | BUY symbols awaiting risk evaluation |
| `risk:active_positions` | Set | T4/T6 | Currently open position symbols |
| `execution:queue` | List | T4→T6 | Validated order payloads |
| `portfolio:wallet` | Hash | T4/T6 | Paper wallet (initial_capital, available_cash) |
| `portfolio:position:{SYMBOL}` | Hash | T6 | Open position details |
| `portfolio:ledger` | List | T6 | BUY/SELL transaction history |
| `portfolio:trade_history` | List | T6 | Closed trade log with PnL |
| `signal:{SYMBOL}:{TIMESTAMP}` | String (JSON) | T3 | Individual signal record |
| `signal_log_index` | Sorted Set | T3/T5 | Signal index ordered by timestamp |
| `system:pending_totp` | String | T0 | Shared TOTP for T6 broker auth (120s TTL) |
| `system:instrument_tokens` | Hash | T0 | NSE instrument token map |
| `system:circuit_breaker` | String | T6 | Global trading halt flag |

---

## 📁 Project Structure

```
parserer/
├── app.py                    # Terminal 0 — FastAPI dashboard & subprocess manager
├── quant_agent.py            # Terminal 1 — Full-market quant scanner
├── news_scraper.py           # Terminal 2 — Google News RSS scraper
├── sentiment_agent.py        # Terminal 3 — FinBERT sentiment classifier
├── risk_agent.py             # Terminal 4 — Risk management & position sizing
├── strategy_evaluator.py     # Terminal 5 — Signal outcome tracker
├── execution_agent.py        # Terminal 6 — Paper trade execution engine
├── kotak_api.py              # Kotak Neo API wrapper & data access layer
├── screener.py               # NSE instrument universe screener
├── test_finbert.py           # FinBERT model smoke test
├── requirements.txt          # Python dependencies
├── nse_instruments.csv       # NSE instrument master (~50K rows)
├── tradable_universe.json    # Screened tradable stocks (~1800)
├── market_signals.json       # Cached market signals
├── session.json              # Kotak Neo session metadata (non-secret)
├── .env                      # Environment variables
└── .gitignore
```

---

## 🛠️ Tech Stack

| Component | Technology |
|---|---|
| **Backend** | Python 3.10+, FastAPI, Uvicorn |
| **Message Broker** | Redis (async via `redis.asyncio`) |
| **NLP Model** | FinBERT (`yiyanghkust/finbert-tone`) via HuggingFace Transformers |
| **Market Data** | Yahoo Finance (`yfinance`) |
| **Broker API** | Kotak Neo SDK (`neo_api_client`) |
| **Frontend** | Single-page HTML, TailwindCSS, Vanilla JS |
| **Data Processing** | Pandas, NumPy |

---

## ⚠️ Security Notice

> **Important**: The current codebase contains hardcoded broker credentials (consumer key, mobile number, UCC, MPIN) in `app.py` and `execution_agent.py`. Before deploying or sharing:
> 1. Move all credentials to environment variables or `.env`
> 2. Ensure `.env` is in `.gitignore` (✅ already done)
> 3. Rotate any credentials that have been committed to version control

---

## 📜 License

This project is for educational and research purposes. Use at your own risk. The authors are not responsible for any financial losses incurred through the use of this software.
