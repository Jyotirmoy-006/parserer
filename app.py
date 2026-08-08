"""
app.py - Terminal 0: Command & Control Dashboard (Integrated with Kotak Neo & Live Data)
------------------------------------------------------------------------------------
Manages T1 through T6 as real subprocesses, streams live console output, 
and surfaces:
  - Paper Wallet & Live Trade Ledger (T4 / T6)
  - Active Holdings, Real-Time Asset Values vs. Invested Cost, and Live PnL Status (T6)
  - T1 Hotlist
  - Signal Track Record (T3 x T5)
  - Per-Stock Search Modal & Kotak Neo Session Status / Live Broker Quotes
"""

import asyncio
import json
import logging
import os
import sys
import time
import csv

import redis.asyncio as aioredis
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse

# Import Kotak Neo client SDK components
from kotak_api import InstrumentSearch, KotakAPIError, KotakNeoClient, PublicHistoricalData

# --------------------------------------------------------------------------
# CONFIG & KOTAK CREDENTIALS
# --------------------------------------------------------------------------
REDIS_HOST = "localhost"
REDIS_PORT = 6379
DASHBOARD_PORT = 8080

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
MAX_LOG_LINES = 300

# Kotak credentials now come from config.py (.env-backed) instead of being
# hardcoded here - see config.py's docstring for setup.
from config import CONSUMER_KEY, MOBILE_NUMBER, UCC, MPIN, ENVIRONMENT

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("app")

# Initialize Kotak Singleton and Instrument Search
neo_client = KotakNeoClient(consumer_key=CONSUMER_KEY, ucc=UCC, environment=ENVIRONMENT)
instrument_search = InstrumentSearch()

WORKERS = {
    "quant": {"label": "Terminal 1 - Quant Agent", "script": "quant_agent.py"},
    "news": {"label": "Terminal 2 - News Scraper", "script": "news_scraper.py"},
    "sentiment": {"label": "Terminal 3 - Sentiment Agent", "script": "sentiment_agent.py"},
    "risk": {"label": "Terminal 4 - Risk Agent", "script": "risk_agent.py"},
    "evaluator": {"label": "Terminal 5 - Strategy Evaluator", "script": "strategy_evaluator.py"},
    "execution": {"label": "Terminal 6 - Execution Agent", "script": "execution_agent.py"}
}

app = FastAPI(title="Quant Command & Control Desk with Kotak Neo")

worker_states = {wid: False for wid in WORKERS}
worker_logs = {wid: [] for wid in WORKERS}
_processes = {wid: None for wid in WORKERS}
_readers = {wid: None for wid in WORKERS}

_redis_client = None
_universe_cache = None


# --------------------------------------------------------------------------
# SUBPROCESS MANAGEMENT
# --------------------------------------------------------------------------
def log_msg(worker_id: str, msg: str):
    ts = time.strftime("%H:%M:%S")
    buf = worker_logs[worker_id]
    buf.append(f"[{ts}] {msg}")
    if len(buf) > MAX_LOG_LINES:
        del buf[0]


async def _stream_output(worker_id: str, process: asyncio.subprocess.Process):
    try:
        assert process.stdout is not None
        while True:
            line = await process.stdout.readline()
            if not line:
                break
            text = line.decode("utf-8", errors="replace").rstrip()
            if text:
                log_msg(worker_id, text)
    except Exception as e:
        log_msg(worker_id, f"[log-stream error] {e}")
    finally:
        return_code = await process.wait()
        log_msg(worker_id, f"Process exited with code {return_code}.")
        worker_states[worker_id] = False
        _processes[worker_id] = None


async def _start_worker(worker_id: str):
    cfg = WORKERS[worker_id]
    script_path = os.path.join(BASE_DIR, cfg["script"])
    if not os.path.exists(script_path):
        log_msg(worker_id, f"ERROR: {cfg['script']} not found next to app.py.")
        return
    if _processes[worker_id] is not None:
        log_msg(worker_id, "Already running.")
        return

    log_msg(worker_id, f"Launching {cfg['script']} ...")
    env = os.environ.copy()
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONUTF8"] = "1"

    try:
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-u", script_path,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            cwd=BASE_DIR,
            env=env,
        )
    except OSError as e:
        log_msg(worker_id, f"ERROR: failed to launch subprocess: {e}")
        return

    worker_states[worker_id] = True
    _processes[worker_id] = process
    _readers[worker_id] = asyncio.create_task(_stream_output(worker_id, process))


def _stop_worker(worker_id: str):
    process = _processes.get(worker_id)
    if process and process.returncode is None:
        process.terminate()
        log_msg(worker_id, "Stop requested - terminating subprocess...")
    worker_states[worker_id] = False


# --------------------------------------------------------------------------
# REDIS / DATA ACCESS
# --------------------------------------------------------------------------
async def get_redis():
    global _redis_client
    if _redis_client is None:
        _redis_client = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)
    return _redis_client


def load_universe():
    global _universe_cache
    if _universe_cache is not None:
        return _universe_cache
    path = os.path.join(BASE_DIR, "tradable_universe.json")
    symbols = []
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        for item in data:
            if isinstance(item, str):
                symbols.append(item.strip().upper())
            elif isinstance(item, dict):
                sym = item.get("symbol") or item.get("trading_symbol") or item.get("ticker")
                if sym:
                    symbols.append(str(sym).strip().upper())
    except (OSError, json.JSONDecodeError):
        symbols = []
    _universe_cache = sorted({s.split("-")[0].replace(".NS", "") for s in symbols if s})
    return _universe_cache


async def load_recent_signals(r, limit=100):
    try:
        keys = await r.zrevrange("signal_log_index", 0, limit - 1)
    except Exception:
        return []
    if not keys:
        return []
    signals = []
    for key in keys:
        raw = await r.get(key)
        if not raw:
            continue
        try:
            signals.append(json.loads(raw))
        except json.JSONDecodeError:
            continue
    return signals


def compute_signal_stats(signals):
    stats = {}
    for horizon in ("1d", "3d", "7d"):
        returns = []
        for s in signals:
            if s.get("trading_signal") != "BUY":
                continue
            val = s.get("outcomes", {}).get(horizon)
            if isinstance(val, (int, float)):
                returns.append(val)
        if returns:
            wins = sum(1 for v in returns if v > 0)
            stats[horizon] = {
                "count": len(returns),
                "win_rate": round(wins / len(returns) * 100, 1),
                "avg_return": round(sum(returns) / len(returns), 2),
            }
        else:
            stats[horizon] = {"count": 0, "win_rate": None, "avg_return": None}
    return stats


# --------------------------------------------------------------------------
# INSTRUMENT TOKEN CACHING LOGIC
# --------------------------------------------------------------------------
async def sync_tradable_universe_tokens():
    """Loads all NSE cash segment instrument tokens from nse_instruments.csv directly into Redis."""
    r = await get_redis()
    
    csv_path = "nse_instruments.csv"
    if not os.path.exists(csv_path):
        csv_path = "nse_instruments.csv"
        if not os.path.exists(csv_path):
            logger.error("Failed to sync tokens: nse_instruments.csv not found.")
            return

    try:
        filtered_tokens = {}
        with open(csv_path, mode="r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                exch_seg = row.get("pExchSeg", "").strip().lower()
                trd_symbol = row.get("pTrdSymbol", "").strip().upper()
                token_id = row.get("pSymbol", "").strip()
                
                # Filter strictly for NSE cash segment entries
                if exch_seg == "nse_cm" and trd_symbol and token_id:
                    # Clean up symbol formatting to match your holdings (e.g. RELIANCE-EQ)
                    base_symbol = trd_symbol.replace("-EQ", "").strip()
                    formatted_key = f"{base_symbol}-EQ"
                    
                    filtered_tokens[formatted_key] = token_id

        if filtered_tokens:
            await r.delete("system:instrument_tokens")
            await r.hset("system:instrument_tokens", mapping=filtered_tokens)
            logger.info(f"Successfully loaded {len(filtered_tokens)} NSE instrument tokens into Redis.")
        else:
            logger.warning("CSV parsed, but no valid nse_cm tokens were found.")
            
    except Exception as e:
        logger.error(f"Failed to parse local nse_instruments.csv: {e}")

# --------------------------------------------------------------------------
# API ROUTES (INCLUDES KOTAK NEO AUTH & LIVE DATA)
# --------------------------------------------------------------------------
@app.post("/api/login")
async def api_login(request: Request):
    """Step-by-step TOTP login for Kotak Neo session state."""
    body = await request.json()
    totp = str(body.get("totp", "")).strip()
    if not totp or not totp.isdigit() or len(totp) != 6:
        return JSONResponse({"success": False, "error": "Enter the 6-digit TOTP code."}), 400

    try:
        neo_client.start_login(mobile_number=MOBILE_NUMBER, ucc=UCC, totp=totp)
        neo_client.confirm_mpin(mpin=MPIN)
        
        # Immediately filter and cache instrument tokens for the Execution Agent
        await sync_tradable_universe_tokens()
        
    except KotakAPIError as e:
        logger.warning("Kotak login failed: %s", e)
        return JSONResponse({"success": False, "error": str(e)}), 401
    except Exception as e:
        logger.exception("Unexpected login error")
        return JSONResponse({"success": False, "error": f"Unexpected error during login: {e}"}, 500)
    await (await get_redis()).set("system:pending_totp", totp, ex=120)
    return {"success": True, "ucc": UCC}


@app.post("/api/logout")
async def api_logout():
    neo_client.logout()
    return {"success": True}


@app.get("/api/session/status")
async def api_session_status():
    return {
        "authenticated": neo_client.authenticated,
        "ucc": neo_client.ucc,
        "login_time": neo_client.login_time.isoformat() if neo_client.login_time else None,
    }


@app.post("/toggle/{worker_id}")
async def toggle_worker(worker_id: str):
    if worker_id not in WORKERS:
        return JSONResponse({"error": "unknown worker"}, status_code=404)
    if worker_states[worker_id]:
        _stop_worker(worker_id)
    else:
        await _start_worker(worker_id)
    return {"worker": worker_id, "running": worker_states[worker_id]}


@app.get("/state")
async def get_state():
    r = await get_redis()
    hotlist = []
    redis_ok = True
    try:
        await r.ping()
        raw = await r.get("quant:hotlist")
        if raw:
            hotlist = json.loads(raw)
    except Exception:
        redis_ok = False

    return {
        "redis_connected": redis_ok,
        "workers": {
            wid: {
                "label": cfg["label"],
                "running": worker_states[wid],
                "logs": worker_logs[wid][-100:],
            }
            for wid, cfg in WORKERS.items()
        },
        "hotlist": hotlist,
        "kotak_authenticated": neo_client.authenticated
    }


@app.get("/api/wallet")
async def get_wallet():
    """Returns paper wallet balance, invested capital, total equity, and ledger."""
    r = await get_redis()
    wallet = await r.hgetall("portfolio:wallet")
    if not wallet:
        await r.hset("portfolio:wallet", mapping={"initial_capital": 100000.0, "available_cash": 100000.0})
        wallet = {"initial_capital": "100000.0", "available_cash": "100000.0"}
    
    available = float(wallet.get("available_cash", 100000.0))
    invested = 0.0
    current_asset_value = 0.0

    active_symbols = await r.smembers("risk:active_positions")
    for sym in active_symbols:
        pos = await r.hgetall(f"portfolio:position:{sym}")
        if pos:
            qty = int(pos.get("quantity", 0))
            entry_p = float(pos.get("entry_price", 0))
            invested += qty * entry_p
            
            # Fetch current live price if available from Redis quant cache or Kotak
            quant_data = await r.hgetall(f"quant:{sym}") or {}
            curr_p = float(quant_data.get("close", entry_p))
            current_asset_value += qty * curr_p
    
    ledger_raw = await r.lrange("portfolio:ledger", 0, 19)
    ledger = [json.loads(l) for l in ledger_raw]
    
    total_equity = available + current_asset_value
    return {
        "available": available,
        "invested": invested,
        "current_asset_value": current_asset_value,
        "total_equity": total_equity,
        "ledger": ledger
    }


@app.get("/api/holdings")
async def get_holdings():
    r = await get_redis()
    
    position_keys = await r.keys("portfolio:position:*")
    if not position_keys:
        return {"holdings": []}

    # Pipeline all position hgetalls in one round-trip instead of N sequential awaits
    pos_pipe = r.pipeline()
    for key in position_keys:
        pos_pipe.hgetall(key)
    pos_results = await pos_pipe.execute()
    positions = [pos for pos in pos_results if pos]

    live_prices = {}

    if neo_client.authenticated and positions:
        # Pipeline all token lookups in one round-trip
        token_pipe = r.pipeline()
        symbol_lookup_order = []
        for pos in positions:
            raw_symbol = pos.get("symbol", "")  # e.g. "SUPRAJIT-EQ"
            base_symbol = raw_symbol.split("-")[0].strip().upper()
            token_pipe.hget("system:instrument_tokens", raw_symbol)
            token_pipe.hget("system:instrument_tokens", f"{base_symbol}-EQ")
            token_pipe.hget("system:instrument_tokens", base_symbol)
            symbol_lookup_order.append(raw_symbol)
        token_results = await token_pipe.execute()

        raw_symbol_to_token = {}
        for i, raw_symbol in enumerate(symbol_lookup_order):
            t1, t2, t3 = token_results[i * 3], token_results[i * 3 + 1], token_results[i * 3 + 2]
            token = t1 or t2 or t3
            if token:
                raw_symbol_to_token[raw_symbol] = token
            else:
                print(f"[Token Missing] No Redis token found for symbol: {raw_symbol}")

        async def _fetch_quotes_fallback(symbol_to_token: dict):
            """Per-symbol concurrent calls - only used if the single bulk call fails."""
            async def _fetch_quote(raw_symbol, token):
                try:
                    quote = await asyncio.to_thread(neo_client.get_quote, str(token), "nse_cm")
                    if quote and quote.get("ltp"):
                        return raw_symbol, float(quote["ltp"])
                except Exception as e:
                    print(f"[Live Quote Error] {raw_symbol} (Token: {token}): {e}")
                return raw_symbol, None

            results = await asyncio.gather(
                *[_fetch_quote(sym, tok) for sym, tok in symbol_to_token.items()]
            )
            return {sym: ltp for sym, ltp in results if ltp is not None}

        if raw_symbol_to_token:
            token_to_symbol = {}
            for sym, tok in raw_symbol_to_token.items():
                token_to_symbol.setdefault(str(tok), sym)  # de-dupe shared tokens, if any

            try:
                # ONE API call for every holding instead of N calls (concurrent or not) -
                # avoids any per-second rate limit Kotak's API may enforce.
                bulk_quotes = await asyncio.to_thread(
                    neo_client.get_quotes_bulk, list(token_to_symbol.keys()), "nse_cm"
                )
                for tok, quote in bulk_quotes.items():
                    if quote and quote.get("ltp"):
                        sym = token_to_symbol.get(tok)
                        if sym:
                            live_prices[sym] = float(quote["ltp"])

                missing = set(raw_symbol_to_token) - set(live_prices)
                if missing:
                    print(f"[Bulk Quote] No row returned for: {', '.join(sorted(missing))}")
            except Exception as e:
                print(f"[Bulk Quote Error] Falling back to per-symbol calls: {e}")
                live_prices.update(await _fetch_quotes_fallback(raw_symbol_to_token))

    # Pipeline the fallback cached-close lookups for any symbol missing a live price
    fallback_symbols = [pos["symbol"] for pos in positions if pos["symbol"] not in live_prices]
    fallback_prices = {}
    if fallback_symbols:
        fallback_pipe = r.pipeline()
        for sym in fallback_symbols:
            fallback_pipe.hget(f"quant:{sym}", "close")
        fallback_results = await fallback_pipe.execute()
        fallback_prices = dict(zip(fallback_symbols, fallback_results))

    holdings = []
    for pos in positions:
        sym = pos["symbol"]
        entry_price = float(pos.get("entry_price", 0.0))
        qty = int(pos.get("quantity", 0))
        
        if sym in live_prices:
            current_price = live_prices[sym]
            price_source = "KOTAK_LIVE"
        else:
            cached_close = fallback_prices.get(sym)
            current_price = float(cached_close) if cached_close else entry_price
            price_source = "YFINANCE_FALLBACK"

        invested_val = round(entry_price * qty, 2)
        current_val = round(current_price * qty, 2)
        pnl_pct = round(((current_price - entry_price) / entry_price) * 100.0, 2) if entry_price > 0 else 0.0

        holdings.append({
            "symbol": sym,
            "quantity": qty,
            "entry_price": entry_price,
            "current_price": round(current_price, 2),
            "invested_value": invested_val,
            "current_asset_value": current_val,
            "stop_loss": float(pos.get("stop_loss", 0.0)),
            "take_profit": float(pos.get("take_profit", 0.0)),
            "pnl_pct": pnl_pct,
            "opened_at": float(pos.get("opened_at", 0.0)),
            "price_source": price_source
        })

    return {"holdings": holdings}


@app.get("/api/search")
async def search_symbols(q: str = ""):
    q = q.strip().upper()
    if not q:
        return {"results": []}
    universe = load_universe()
    starts = [s for s in universe if s.startswith(q)]
    contains = [s for s in universe if q in s and s not in starts]
    return {"results": (starts + contains)[:15]}


@app.get("/api/stock/{symbol}")
async def stock_detail(symbol: str):
    clean = symbol.strip().upper().split("-")[0]
    key_symbol = f"{clean}-EQ"
    r = await get_redis()

    quant, news, sentiment = None, [], None
    try:
        quant = await r.hgetall(f"quant:{key_symbol}") or None
    except Exception:
        pass
    try:
        news_raw = await r.get(f"news:{key_symbol}")
        if news_raw:
            news = json.loads(news_raw)
    except Exception:
        pass
    try:
        sentiment_raw = await r.get(f"sentiment:{key_symbol}")
        if sentiment_raw:
            sentiment = json.loads(sentiment_raw)
    except Exception:
        pass

    return {"symbol": key_symbol, "quant": quant, "news": news, "sentiment": sentiment}


@app.get("/api/signals")
async def api_signals(limit: int = 100):
    r = await get_redis()
    signals = await load_recent_signals(r, limit=limit)
    stats = compute_signal_stats(signals)
    return {"signals": signals, "stats": stats}


@app.get("/", response_class=HTMLResponse)
async def dashboard():
    return HTMLResponse(DASHBOARD_HTML)


# --------------------------------------------------------------------------
# FRONTEND DASHBOARD HTML (ENHANCED WITH ASSET VALUE COMPARISON & KOTAK LOGIN)
# --------------------------------------------------------------------------
DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Quant Command &amp; Control Desk with Kotak Neo</title>
<script src="https://cdn.tailwindcss.com"></script>
<script>
  tailwind.config = {
    theme: { extend: { colors: {
      base: '#0a0e17', surface: '#151b28', surface2: '#1c2333', border: '#232b3d',
      buy: '#00c853', sell: '#ff3d00', accent: '#3b82f6'
    } } }
  }
</script>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@400;500;600&display=swap" rel="stylesheet">
<script src="https://unpkg.com/@phosphor-icons/web"></script>
<style>
  body { font-family: 'Inter', sans-serif; background: #0a0e17; color: #e5e7eb; }
  .mono { font-family: 'JetBrains Mono', monospace; }
  ::-webkit-scrollbar { width: 8px; height: 8px; }
  ::-webkit-scrollbar-track { background: #0a0e17; }
  ::-webkit-scrollbar-thumb { background: #232b3d; border-radius: 4px; }
  .log-box { background: #0a0e17; }
  .pulse-dot { animation: pulseDot 1.6s ease-in-out infinite; }
  @keyframes pulseDot { 0%,100% { opacity: 1; } 50% { opacity: .35; } }
  .fade-in { animation: fadeIn .2s ease-out; }
  @keyframes fadeIn { from { opacity: 0; transform: translateY(4px);} to { opacity: 1; transform: translateY(0);} }
</style>
</head>
<body class="antialiased">

<header class="h-16 shrink-0 bg-surface border-b border-border flex items-center gap-4 px-5 sticky top-0 z-30">
  <div class="flex items-center gap-2.5">
    <div class="w-8 h-8 rounded-lg bg-accent/10 border border-accent/30 flex items-center justify-center">
      <i class="ph-fill ph-terminal-window text-accent text-base"></i>
    </div>
    <span class="font-bold text-white tracking-tight">Quant Desk &amp; Kotak Neo Integration</span>
  </div>

  <div class="relative flex-1 max-w-md ml-4">
    <i class="ph ph-magnifying-glass absolute left-3 top-1/2 -translate-y-1/2 text-gray-500"></i>
    <input id="search-input" type="text" autocomplete="off" placeholder="Search any of the tradable universe..."
           class="w-full bg-surface2 border border-border rounded-xl pl-9 pr-3 py-2 text-sm text-white placeholder-gray-500 focus:outline-none focus:border-accent transition-colors">
    <div id="search-dropdown" class="hidden absolute top-full mt-2 left-0 right-0 bg-surface2 border border-border rounded-xl shadow-2xl shadow-black/50 overflow-hidden max-h-72 overflow-y-auto z-40"></div>
  </div>

  <div class="flex-1"></div>

  <!-- KOTAK NEO LOGIN STATUS / BUTTON -->
  <div id="kotak-auth-widget" class="flex items-center gap-2">
    <div id="kotak-status-pill" class="flex items-center gap-2 bg-surface2 border border-border rounded-full px-3 py-1.5 text-xs text-gray-400">
      <span id="kotak-dot" class="w-2 h-2 rounded-full bg-gray-600"></span>
      <span id="kotak-text">Kotak Logged Out</span>
    </div>
    <button id="kotak-login-btn" onclick="openLoginModal()" class="bg-accent text-white text-xs font-semibold px-3 py-1.5 rounded-lg hover:bg-accent/80 transition">
      Login (TOTP)
    </button>
  </div>

  <div id="redis-status" class="flex items-center gap-2 bg-surface2 border border-border rounded-full px-3 py-1.5 text-xs text-gray-400">
    <span id="redis-dot" class="w-2 h-2 rounded-full bg-gray-600"></span>
    <span id="redis-text">Checking Redis…</span>
  </div>
</header>

<main class="max-w-6xl mx-auto px-5 py-6 space-y-6">

  <!-- PAPER WALLET & LEDGER -->
  <div class="grid grid-cols-1 lg:grid-cols-3 gap-4">
    <div class="bg-surface border border-border rounded-2xl p-5 flex flex-col justify-between">
      <div>
        <span class="text-xs font-semibold uppercase tracking-wider text-gray-500">Paper Wallet (Total Equity)</span>
        <div id="wallet-equity" class="text-3xl font-extrabold text-white mono mt-1">₹0.00</div>
      </div>
      <div class="grid grid-cols-2 gap-3 border-t border-border pt-3 mt-4 text-xs">
        <div>
          <span class="text-gray-500 block">Available Cash</span>
          <span id="wallet-cash" class="font-bold text-buy mono text-sm">₹0.00</span>
        </div>
        <div>
          <span class="text-gray-500 block">Invested Cost</span>
          <span id="wallet-invested" class="font-bold text-accent mono text-sm">₹0.00</span>
        </div>
      </div>
    </div>

    <div class="lg:col-span-2 bg-surface border border-border rounded-2xl p-4 flex flex-col h-44">
      <span class="text-xs font-semibold uppercase tracking-wider text-gray-500 mb-2">Trade Ledger (Latest Transactions)</span>
      <div class="flex-1 overflow-y-auto bg-base border border-border rounded-lg p-2">
        <table class="w-full text-xs text-left mono">
          <tbody id="ledger-body">
            <tr><td class="text-gray-600 py-4 text-center">No transactions recorded yet.</td></tr>
          </tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- WORKER CONTROL CARDS -->
  <div id="worker-cards" class="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-3 gap-4"></div>

  <!-- ACTIVE HOLDINGS (T6) WITH ASSET VALUE COMPARISON -->
  <div class="bg-surface border border-border rounded-2xl p-4">
    <div class="flex items-center justify-between mb-3">
      <span class="text-xs font-semibold uppercase tracking-wider text-gray-500">Active Portfolio Holdings (Terminal 6) — Asset Value vs Invested Cost</span>
      <button onclick="loadHoldings()" class="text-xs text-gray-500 hover:text-white flex items-center gap-1">
        <i class="ph ph-arrow-clockwise"></i> Refresh
      </button>
    </div>
    <div id="holdings-empty" class="text-sm text-gray-600 py-6 text-center">
      No open positions currently active.
    </div>
    <div id="holdings-table-wrap" class="hidden overflow-x-auto">
      <table class="w-full text-sm">
        <thead>
          <tr class="text-left text-xs uppercase tracking-wider text-gray-500 border-b border-border">
            <th class="py-2 pr-4">Symbol</th>
            <th class="py-2 pr-4">Qty</th>
            <th class="py-2 pr-4">Invested Value (₹)</th>
            <th class="py-2 pr-4">Current Asset Value (₹)</th>
            <th class="py-2 pr-4">Live PnL %</th>
            <th class="py-2 pr-4">Stop Loss ₹</th>
            <th class="py-2 pr-4">Take Profit ₹</th>
          </tr>
        </thead>
        <tbody id="holdings-body" class="mono"></tbody>
      </table>
    </div>
  </div>

  <!-- HOTLIST (T1) -->
  <div class="bg-surface border border-border rounded-2xl p-4">
    <div class="flex items-center justify-between mb-3">
      <span class="text-xs font-semibold uppercase tracking-wider text-gray-500">Top 50 Hotlist (Terminal 1)</span>
      <span id="hotlist-count" class="text-xs text-gray-600 mono"></span>
    </div>
    <div id="hotlist-empty" class="text-sm text-gray-600 py-6 text-center">
      No hotlist yet - start the Quant Agent and wait for its first full market sweep to finish.
    </div>
    <div id="hotlist-table-wrap" class="hidden overflow-x-auto">
      <table class="w-full text-sm">
        <thead>
          <tr class="text-left text-xs uppercase tracking-wider text-gray-500 border-b border-border">
            <th class="py-2 pr-4">Rank</th><th class="py-2 pr-4">Symbol</th><th class="py-2 pr-4">Price</th>
            <th class="py-2 pr-4">Vol Spike</th><th class="py-2 pr-4">RSI</th><th class="py-2 pr-4">SMA20</th>
          </tr>
        </thead>
        <tbody id="hotlist-body" class="mono"></tbody>
      </table>
    </div>
  </div>

  <!-- SIGNAL TRACK RECORD (T3 x T5) -->
  <div class="bg-surface border border-border rounded-2xl p-4">
    <div class="flex items-center justify-between mb-3">
      <span class="text-xs font-semibold uppercase tracking-wider text-gray-500">Signal Track Record (Terminal 3 x Terminal 5)</span>
      <button onclick="loadSignals()" class="text-xs text-gray-500 hover:text-white flex items-center gap-1">
        <i class="ph ph-arrow-clockwise"></i> Refresh
      </button>
    </div>

    <div id="signal-stats" class="grid grid-cols-3 gap-3 mb-4"></div>

    <div id="signals-empty" class="text-sm text-gray-600 py-6 text-center">
      No signals logged yet - start Terminal 3 (Sentiment Agent) to begin building a track record.
    </div>
    <div id="signals-table-wrap" class="hidden overflow-x-auto">
      <table class="w-full text-sm">
        <thead>
          <tr class="text-left text-xs uppercase tracking-wider text-gray-500 border-b border-border">
            <th class="py-2 pr-4">When</th><th class="py-2 pr-4">Symbol</th><th class="py-2 pr-4">Signal</th>
            <th class="py-2 pr-4">Entry ₹</th><th class="py-2 pr-4">1D</th><th class="py-2 pr-4">3D</th><th class="py-2 pr-4">7D</th>
          </tr>
        </thead>
        <tbody id="signals-body" class="mono"></tbody>
      </table>
    </div>
  </div>

</main>

<!-- KOTAK NEO LOGIN MODAL -->
<div id="login-modal" class="hidden fixed inset-0 z-50 flex items-center justify-center px-4 bg-black/70 backdrop-blur-sm">
  <div class="bg-surface border border-border rounded-2xl w-full max-w-sm p-6 fade-in">
    <div class="flex items-center justify-between mb-4">
      <h3 class="font-bold text-white text-base">Kotak Neo Authentication</h3>
      <button onclick="closeLoginModal()" class="text-gray-500 hover:text-white"><i class="ph-bold ph-x text-lg"></i></button>
    </div>
    <p class="text-xs text-gray-400 mb-4">Enter your 6-digit TOTP code to establish a live trading session for today.</p>
    <div class="space-y-3">
      <input id="totp-input" type="text" maxlength="6" placeholder="Enter 6-digit TOTP" class="w-full bg-surface2 border border-border rounded-xl px-4 py-2.5 text-center tracking-widest text-lg text-white mono focus:outline-none focus:border-accent">
      <button onclick="submitKotakLogin()" class="w-full bg-accent hover:bg-accent/80 text-white font-semibold py-2.5 rounded-xl transition text-sm">Authenticate Session</button>
      <div id="login-msg" class="text-xs text-center text-red-400"></div>
    </div>
  </div>
</div>

<!-- STOCK DETAIL MODAL -->
<div id="detail-modal" class="hidden fixed inset-0 z-50 flex items-center justify-center px-4 bg-black/60 backdrop-blur-sm">
  <div class="bg-surface border border-border rounded-2xl w-full max-w-lg p-6 fade-in max-h-[85vh] overflow-y-auto">
    <div class="flex items-center justify-between mb-4">
      <h3 id="detail-symbol" class="font-bold text-white text-lg mono">—</h3>
      <button onclick="closeDetail()" class="text-gray-500 hover:text-white"><i class="ph-bold ph-x text-lg"></i></button>
    </div>
    <div id="detail-body" class="space-y-4"></div>
  </div>
</div>

<script>
const WORKER_IDS = ['quant', 'news', 'sentiment', 'risk', 'evaluator', 'execution'];

function workerCardHtml(wid) {
  return `
    <div class="bg-surface border border-border rounded-2xl p-4" id="card-${wid}">
      <div class="flex items-center justify-between mb-3">
        <div class="flex items-center gap-2 min-w-0">
          <span id="dot-${wid}" class="w-2 h-2 rounded-full bg-gray-600 shrink-0"></span>
          <span id="label-${wid}" class="font-semibold text-white text-xs truncate">—</span>
        </div>
        <button id="btn-${wid}" onclick="toggleWorker('${wid}')"
                class="text-xs font-semibold px-3 py-1 rounded-lg transition bg-buy text-black shrink-0">Start</button>
      </div>
      <div id="log-${wid}" class="log-box border border-border rounded-lg p-3 h-40 overflow-y-auto text-xs mono text-gray-400 space-y-0.5"></div>
    `;
}

document.addEventListener('DOMContentLoaded', () => {
  const container = document.getElementById('worker-cards');
  WORKER_IDS.forEach(wid => { container.innerHTML += workerCardHtml(wid); });
  pollState();
  checkSessionStatus();
  loadWallet();
  loadHoldings();
  loadSignals();
  setInterval(pollState, 2000);
  setInterval(checkSessionStatus, 10000);
  setInterval(loadWallet, 4000);
  setInterval(loadHoldings, 2000);
  setInterval(loadSignals, 15000);

  const input = document.getElementById('search-input');
  let searchTimer = null;
  input.addEventListener('input', () => {
    clearTimeout(searchTimer);
    const q = input.value.trim();
    const dropdown = document.getElementById('search-dropdown');
    if (!q) { dropdown.classList.add('hidden'); return; }
    searchTimer = setTimeout(() => runSearch(q), 200);
  });
  document.addEventListener('click', (e) => {
    const dropdown = document.getElementById('search-dropdown');
    if (!dropdown.contains(e.target) && e.target !== input) dropdown.classList.add('hidden');
  });
});

async function toggleWorker(wid) {
  await fetch(`/toggle/${wid}`, { method: 'POST' });
  pollState();
}

async function checkSessionStatus() {
  try {
    const res = await fetch('/api/session/status');
    const data = await res.json();
    const dot = document.getElementById('kotak-dot');
    const text = document.getElementById('kotak-text');
    const btn = document.getElementById('kotak-login-btn');
    if (data.authenticated) {
      dot.className = 'w-2 h-2 rounded-full bg-buy pulse-dot';
      text.textContent = `Kotak Connected (${data.ucc})`;
      btn.textContent = 'Logout';
      btn.onclick = logoutKotak;
    } else {
      dot.className = 'w-2 h-2 rounded-full bg-gray-600';
      text.textContent = 'Kotak Logged Out';
      btn.textContent = 'Login (TOTP)';
      btn.onclick = openLoginModal;
    }
  } catch(e) {}
}

function openLoginModal() { document.getElementById('login-modal').classList.remove('hidden'); }
function closeLoginModal() { document.getElementById('login-modal').classList.add('hidden'); document.getElementById('login-msg').textContent = ''; }

async function submitKotakLogin() {
  const totp = document.getElementById('totp-input').value.trim();
  const msg = document.getElementById('login-msg');
  msg.textContent = '';
  if (totp.length !== 6) { msg.textContent = 'Enter a valid 6-digit TOTP.'; return; }
  try {
    const res = await fetch('/api/login', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({totp})
    });
    const data = await res.json();
    if (data.success) {
      closeLoginModal();
      checkSessionStatus();
    } else {
      msg.textContent = data.error || 'Login failed.';
    }
  } catch(e) {
    msg.textContent = 'Network error during login.';
  }
}

async function logoutKotak() {
  await fetch('/api/logout', {method: 'POST'});
  checkSessionStatus();
}

async function pollState() {
  try {
    const res = await fetch('/state');
    const data = await res.json();
    renderRedisStatus(data.redis_connected);
    renderWorkers(data.workers);
    renderHotlist(data.hotlist);
  } catch (e) {
    renderRedisStatus(false);
  }
}

function renderRedisStatus(ok) {
  const dot = document.getElementById('redis-dot');
  const text = document.getElementById('redis-text');
  if (ok) { dot.className = 'w-2 h-2 rounded-full bg-buy pulse-dot'; text.textContent = 'Redis connected'; }
  else { dot.className = 'w-2 h-2 rounded-full bg-sell'; text.textContent = 'Redis unreachable'; }
}

function renderWorkers(workers) {
  for (const wid of WORKER_IDS) {
    const w = workers[wid];
    if (!w) continue;
    document.getElementById(`label-${wid}`).textContent = w.label;

    const dot = document.getElementById(`dot-${wid}`);
    const btn = document.getElementById(`btn-${wid}`);
    if (w.running) {
      dot.className = 'w-2 h-2 rounded-full bg-buy pulse-dot';
      btn.textContent = 'Stop';
      btn.className = 'text-xs font-semibold px-3 py-1 rounded-lg transition bg-sell text-white shrink-0';
    } else {
      dot.className = 'w-2 h-2 rounded-full bg-gray-600';
      btn.textContent = 'Start';
      btn.className = 'text-xs font-semibold px-3 py-1 rounded-lg transition bg-buy text-black shrink-0';
    }

    const logBox = document.getElementById(`log-${wid}`);
    const wasAtBottom = logBox.scrollTop + logBox.clientHeight >= logBox.scrollHeight - 10;
    logBox.innerHTML = w.logs.map(l => `<div>${escapeHtml(l)}</div>`).join('') || '<div class="text-gray-700">No logs yet.</div>';
    if (wasAtBottom) logBox.scrollTop = logBox.scrollHeight;
  }
}

async function loadWallet() {
  try {
    const res = await fetch('/api/wallet');
    const data = await res.json();
    document.getElementById('wallet-equity').textContent = '₹' + data.total_equity.toLocaleString('en-IN', {minimumFractionDigits: 2});
    document.getElementById('wallet-cash').textContent = '₹' + data.available.toLocaleString('en-IN', {minimumFractionDigits: 2});
    document.getElementById('wallet-invested').textContent = '₹' + data.invested.toLocaleString('en-IN', {minimumFractionDigits: 2});

    const lBody = document.getElementById('ledger-body');
    if (data.ledger && data.ledger.length > 0) {
      lBody.innerHTML = data.ledger.map(l => {
        const d = new Date(l.timestamp * 1000);
        const timeStr = d.toLocaleTimeString([], {hour: '2-digit', minute: '2-digit'});
        const typeCls = l.type === 'BUY' ? 'text-accent' : 'text-buy';
        const amtCls = l.amount > 0 ? 'text-buy' : 'text-gray-400';
        return `
          <tr class="border-b border-border/50 hover:bg-surface2">
            <td class="py-1 text-gray-500">${timeStr}</td>
            <td class="py-1 font-bold ${typeCls}">${l.type}</td>
            <td class="py-1 text-white">${escapeHtml(l.symbol.replace('-EQ', ''))}</td>
            <td class="py-1 text-gray-400">x${l.qty} @ ₹${Number(l.price).toFixed(2)}</td>
            <td class="py-1 ${amtCls}">${l.amount > 0 ? '+' : ''}₹${Math.abs(l.amount).toFixed(2)}</td>
            <td class="py-1 text-gray-500">${l.reason || ''}</td>
          </tr>`;
      }).join('');
    }
  } catch (e) {}
}

async function loadHoldings() {
  try {
    const res = await fetch('/api/holdings');
    const data = await res.json();
    renderHoldings(data.holdings);
  } catch (e) {}
}

function renderHoldings(holdings) {
  const empty = document.getElementById('holdings-empty');
  const wrap = document.getElementById('holdings-table-wrap');
  const body = document.getElementById('holdings-body');

  if (!holdings || holdings.length === 0) {
    empty.classList.remove('hidden'); wrap.classList.add('hidden'); return;
  }
  empty.classList.add('hidden'); wrap.classList.remove('hidden');

  body.innerHTML = holdings.map(h => {
    const pnlCls = h.pnl_pct >= 0 ? 'text-buy' : 'text-sell';
    return `
    <tr class="border-b border-border hover:bg-surface2 cursor-pointer" onclick="showDetail('${h.symbol}')">
      <td class="py-2 pr-4 text-white font-semibold">${escapeHtml(h.symbol.replace('-EQ', ''))}</td>
      <td class="py-2 pr-4 text-gray-300">${h.quantity}</td>
      <td class="py-2 pr-4 text-accent font-mono">₹${Number(h.invested_value).toFixed(2)} <span class="text-xs text-gray-500">(₹${Number(h.entry_price).toFixed(2)})</span></td>
      <td class="py-2 pr-4 text-white font-mono font-bold">₹${Number(h.current_asset_value).toFixed(2)} <span class="text-xs text-gray-500">(₹${Number(h.current_price).toFixed(2)})</span></td>
      <td class="py-2 pr-4 font-bold ${pnlCls}">${h.pnl_pct >= 0 ? '+' : ''}${Number(h.pnl_pct).toFixed(2)}%</td>
      <td class="py-2 pr-4 text-sell">₹${Number(h.stop_loss).toFixed(2)}</td>
      <td class="py-2 pr-4 text-buy">₹${Number(h.take_profit).toFixed(2)}</td>
    </tr>`;
  }).join('');
}

function renderHotlist(hotlist) {
  const empty = document.getElementById('hotlist-empty');
  const wrap = document.getElementById('hotlist-table-wrap');
  const body = document.getElementById('hotlist-body');
  const count = document.getElementById('hotlist-count');

  if (!hotlist || hotlist.length === 0) {
    empty.classList.remove('hidden'); wrap.classList.add('hidden'); count.textContent = ''; return;
  }
  empty.classList.add('hidden'); wrap.classList.remove('hidden');
  count.textContent = `${hotlist.length} stocks`;

  body.innerHTML = hotlist.map((s, i) => `
    <tr class="border-b border-border hover:bg-surface2 cursor-pointer" onclick="showDetail('${s.symbol}')">
      <td class="py-2 pr-4 text-gray-500">${i + 1}</td>
      <td class="py-2 pr-4 text-white font-semibold">${escapeHtml(s.symbol.replace('-EQ', ''))}</td>
      <td class="py-2 pr-4">₹${Number(s.price).toFixed(2)}</td>
      <td class="py-2 pr-4 ${s.vol_delta >= 0 ? 'text-buy' : 'text-sell'}">${s.vol_delta >= 0 ? '+' : ''}${Number(s.vol_delta).toFixed(1)}%</td>
      <td class="py-2 pr-4">${Number(s.rsi).toFixed(1)}</td>
      <td class="py-2 pr-4">₹${Number(s.sma20).toFixed(2)}</td>
    </tr>`).join('');
}

async function loadSignals() {
  try {
    const res = await fetch('/api/signals?limit=100');
    const data = await res.json();
    renderSignalStats(data.stats);
    renderSignals(data.signals);
  } catch (e) {}
}

function renderSignalStats(stats) {
  const el = document.getElementById('signal-stats');
  const horizons = [['1d', '1-Day'], ['3d', '3-Day'], ['7d', '7-Day']];
  el.innerHTML = horizons.map(([key, label]) => {
    const s = stats[key];
    if (!s || s.count === 0) {
      return `<div class="bg-surface2 rounded-xl px-4 py-3">
        <p class="text-xs text-gray-500">${label} BUY win rate</p>
        <p class="text-lg font-semibold text-gray-600 mt-1">No data yet</p></div>`;
    }
    const good = s.win_rate >= 50;
    return `<div class="bg-surface2 rounded-xl px-4 py-3">
      <p class="text-xs text-gray-500">${label} BUY win rate (n=${s.count})</p>
      <p class="text-lg font-semibold ${good ? 'text-buy' : 'text-sell'} mt-1">${s.win_rate}%</p>
      <p class="text-xs text-gray-500 mt-0.5">avg return: ${s.avg_return >= 0 ? '+' : ''}${s.avg_return}%</p>
    </div>`;
  }).join('');
}

function outcomeCell(val) {
  if (val === null || val === undefined) return '<span class="text-gray-700">pending</span>';
  if (val === 'no_entry_price') return '<span class="text-gray-700">n/a</span>';
  const cls = val >= 0 ? 'text-buy' : 'text-sell';
  return `<span class="${cls}">${val >= 0 ? '+' : ''}${val}%</span>`;
}

function renderSignals(signals) {
  const empty = document.getElementById('signals-empty');
  const wrap = document.getElementById('signals-table-wrap');
  const body = document.getElementById('signals-body');

  if (!signals || signals.length === 0) {
    empty.classList.remove('hidden'); wrap.classList.add('hidden'); return;
  }
  empty.classList.add('hidden'); wrap.classList.remove('hidden');

  const sigColor = { BUY: 'text-buy', AVOID: 'text-sell', HOLD: 'text-gray-400' };
  body.innerHTML = signals.map(s => {
    const when = new Date(s.logged_at * 1000);
    const whenStr = when.toLocaleDateString(undefined, { month: 'short', day: 'numeric' }) + ' ' +
                  when.toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' });
    return `
    <tr class="border-b border-border hover:bg-surface2 cursor-pointer" onclick="showDetail('${s.symbol}')">
      <td class="py-2 pr-4 text-gray-500">${whenStr}</td>
      <td class="py-2 pr-4 text-white font-semibold">${escapeHtml(s.symbol.replace('-EQ', ''))}</td>
      <td class="py-2 pr-4 ${sigColor[s.trading_signal] || ''}">${escapeHtml(s.trading_signal)}</td>
      <td class="py-2 pr-4">${s.entry_price ? '₹' + Number(s.entry_price).toFixed(2) : '—'}</td>
      <td class="py-2 pr-4">${outcomeCell(s.outcomes && s.outcomes['1d'])}</td>
      <td class="py-2 pr-4">${outcomeCell(s.outcomes && s.outcomes['3d'])}</td>
      <td class="py-2 pr-4">${outcomeCell(s.outcomes && s.outcomes['7d'])}</td>
    </tr>`;
  }).join('');
}

async function runSearch(q) {
  const res = await fetch('/api/search?q=' + encodeURIComponent(q));
  const data = await res.json();
  const dropdown = document.getElementById('search-dropdown');
  if (!data.results || data.results.length === 0) {
    dropdown.innerHTML = '<div class="px-4 py-3 text-sm text-gray-500">No matches.</div>';
    dropdown.classList.remove('hidden'); return;
  }
  dropdown.innerHTML = data.results.map(sym => `
    <div class="px-4 py-2.5 hover:bg-surface text-sm text-gray-200 cursor-pointer border-b border-border last:border-b-0"
         onclick="showDetail('${sym}'); document.getElementById('search-dropdown').classList.add('hidden'); document.getElementById('search-input').value='';">
      ${escapeHtml(sym)}
    </div>`).join('');
  dropdown.classList.remove('hidden');
}

async function showDetail(symbol) {
  const res = await fetch(`/api/stock/${encodeURIComponent(symbol)}`);
  const data = await res.json();
  document.getElementById('detail-symbol').textContent = data.symbol;
  const body = document.getElementById('detail-body');
  let html = '';

  html += '<div><p class="text-xs uppercase tracking-wider text-gray-500 mb-2">Quant Telemetry (Terminal 1)</p>';
  if (data.quant) {
    html += `<div class="grid grid-cols-2 gap-2 text-sm">
      <div class="bg-surface2 rounded-lg px-3 py-2"><span class="text-gray-500">Price</span><br>₹${Number(data.quant.close).toFixed(2)}</div>
      <div class="bg-surface2 rounded-lg px-3 py-2"><span class="text-gray-500">SMA20</span><br>₹${Number(data.quant.sma20).toFixed(2)}</div>
      <div class="bg-surface2 rounded-lg px-3 py-2"><span class="text-gray-500">RSI</span><br>${Number(data.quant.rsi).toFixed(1)}</div>
      <div class="bg-surface2 rounded-lg px-3 py-2"><span class="text-gray-500">Vol Delta</span><br>${Number(data.quant.volume_delta).toFixed(1)}%</div>
    </div>`;
  } else {
    html += '<p class="text-sm text-gray-600">Not scanned yet.</p>';
  }
  html += '</div>';

  html += '<div><p class="text-xs uppercase tracking-wider text-gray-500 mb-2">News (Terminal 2)</p>';
  if (data.news && data.news.length > 0) {
    html += '<div class="space-y-2">' + data.news.map(a => `
      <a href="${a.link || '#'}" target="_blank" rel="noopener" class="block bg-surface2 rounded-lg px-3 py-2 text-sm hover:bg-border transition">
        <p class="text-gray-200">${escapeHtml(a.title || '')}</p>
        <p class="text-xs text-gray-600 mt-0.5">${escapeHtml(a.published || '')}</p>
      </a>`).join('') + '</div>';
  } else {
    html += '<p class="text-sm text-gray-600">No news cached for this symbol right now.</p>';
  }
  html += '</div>';

  html += '<div><p class="text-xs uppercase tracking-wider text-gray-500 mb-2">Sentiment (Terminal 3)</p>';
  if (data.sentiment) {
    const sent = data.sentiment.market_sentiment || 'NEUTRAL';
    const cls = sent === 'BULLISH' ? 'text-buy' : sent === 'BEARISH' ? 'text-sell' : 'text-gray-400';
    html += `<div class="bg-surface2 rounded-lg px-3 py-2 text-sm">
      <p class="${cls} font-semibold">${escapeHtml(sent)} · ${escapeHtml(data.sentiment.trading_signal || '')}</p>
      <p class="text-gray-500 mt-1">${escapeHtml(data.sentiment.reasoning || '')}</p>
    </div>`;
  } else {
    html += '<p class="text-sm text-gray-600">No sentiment recorded for this symbol right now.</p>';
  }
  html += '</div>';

  body.innerHTML = html;
  document.getElementById('detail-modal').classList.remove('hidden');
}

function closeDetail() { document.getElementById('detail-modal').classList.add('hidden'); }

function escapeHtml(str) {
  const d = document.createElement('div');
  d.textContent = str == null ? '' : String(str);
  return d.innerHTML;
}
</script>
</body>
</html>
"""

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=DASHBOARD_PORT)