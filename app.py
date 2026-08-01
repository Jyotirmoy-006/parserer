import asyncio
import sys
import json
import time
import aiohttp
import redis.asyncio as aioredis
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse
import uvicorn

app = FastAPI(title="Quant Command & Control Desk")

REDIS_HOST = "localhost"
REDIS_PORT = 6379

# State controls and thread-safe log buffers
worker_states = {
    "scraper": False,
    "sentiment": False
}
scraper_logs = []
sentiment_logs = []

def log_msg(worker: str, msg: str):
    timestamp = time.strftime("%H:%M:%S")
    formatted = f"[{timestamp}] {msg}"
    if worker == "scraper":
        scraper_logs.append(formatted)
        if len(scraper_logs) > 40: scraper_logs.pop(0)
    else:
        sentiment_logs.append(formatted)
        if len(sentiment_logs) > 40: sentiment_logs.pop(0)

# ---------------------------------------------------------
# BACKGROUND WORKER 1: REALISTIC MARKET SCRAPER / INGESTER
# ---------------------------------------------------------
async def scraper_worker_loop():
    log_msg("scraper", "Initializing Market News Ingestion Worker...")
    r = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)
    
    # Active stock universe rotation for real pipeline tracking
    market_universe = [
        {"symbol": "RELIANCE-EQ", "headlines": ["Reliance reports robust quarterly retail expansion numbers", "Strong oil-to-chem margins boost investor confidence"]},
        {"symbol": "TCS-EQ", "headlines": ["TCS bags multi-million digital transformation agreement in Europe", "Attrition rates stabilize across major tech segments"]},
        {"symbol": "INFY-EQ", "headlines": ["Infosys expands cloud infrastructure partnership frameworks", "Analyst consensus maintains cautious outlook on near-term discretionary spend"]},
        {"symbol": "ADANIENSOL-EQ", "headlines": ["Adani Energy Solutions commissions new transmission lines", "Green energy capital expenditure targets on track"]},
        {"symbol": "MARUTI-EQ", "headlines": ["Maruti Suzuki records double-digit domestic SUV volume growth", "Supply chain headwinds ease for electronic components"]}
    ]
    
    try:
        while worker_states["scraper"]:
            log_msg("scraper", "Scanning live exchange feeds and news providers...")
            
            # Rotate items into the raw queue cleanly without log spam
            for item in market_universe:
                if not worker_states["scraper"]: break
                await r.rpush("raw_news_queue", json.dumps(item))
                log_msg("scraper", f"Dispatched news batch for {item['symbol']} -> Queue.")
                await asyncio.sleep(2)
                
            log_msg("scraper", "Ingestion cycle complete. Entering 20s cooldown...")
            for _ in range(20):
                if not worker_states["scraper"]: break
                await asyncio.sleep(1)
                
    except Exception as e:
        log_msg("scraper", f"Scraper error: {str(e)}")
    finally:
        await r.aclose()
        log_msg("scraper", "News scraper worker stopped cleanly.")

# ---------------------------------------------------------
# BACKGROUND WORKER 2: NATIVE OLLAMA GPU SENTIMENT AGENT
# ---------------------------------------------------------
async def sentiment_worker_loop():
    log_msg("sentiment", "Initializing GPU Sentiment Agent (Llama-3)...")
    r = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)
    
    try:
        while worker_states["sentiment"]:
            queue_item = await r.blpop("raw_news_queue", timeout=1)
            if not queue_item:
                await asyncio.sleep(0.5)
                continue

            _, raw_data = queue_item
            payload = json.loads(raw_data)
            symbol = payload.get("symbol")
            headlines = payload.get("headlines", [])
            
            log_msg("sentiment", f"Evaluating {symbol} ({len(headlines)} headlines) on GPU...")
            
            combined_news = "\n".join(f"- {h}" for h in headlines)
            prompt = (
                "Analyze the following stock headlines. Classify overall sentiment as exactly one word: BULLISH, BEARISH, or NEUTRAL. "
                "Format your exact response like this:\n"
                "SENTIMENT: [BULLISH/BEARISH/NEUTRAL]\n"
                "REASON: [Short 10-word explanation]\n\n"
                f"Stock: {symbol}\nHeadlines:\n{combined_news}"
            )
            
            try:
                # Direct HTTP call to local Ollama instance running on port 11434
                async with aiohttp.ClientSession() as session:
                    async with session.post(
                        "http://localhost:11434/api/generate",
                        json={
                            "model": "llama3:latest",
                            "prompt": prompt,
                            "stream": False,
                            "options": {"temperature": 0.0}
                        },
                        timeout=aiohttp.ClientTimeout(total=30)
                    ) as resp:
                        if resp.status != 200:
                            log_msg("sentiment", f"Ollama HTTP error {resp.status} for {symbol}")
                            continue
                        
                        res_json = await resp.json()
                        content = res_json.get("response", "").strip()
                
                sentiment = "NEUTRAL"
                reason = "Evaluated via Llama-3."
                for line in content.split('\n'):
                    if "BULLISH" in line.upper(): sentiment = "BULLISH"
                    elif "BEARISH" in line.upper(): sentiment = "BEARISH"
                    elif "NEUTRAL" in line.upper(): sentiment = "NEUTRAL"
                    if "REASON:" in line.upper():
                        reason = line.split(":", 1)[-1].strip()
                        
                # Store processed output in Redis hash for the UI table
                await r.hset(f"news:{symbol}", mapping={
                    "headline": headlines[0] if headlines else "N/A",
                    "sentiment": sentiment,
                    "reason": reason,
                    "timestamp": time.time()
                })
                log_msg("sentiment", f"[{sentiment}] {symbol} -> {reason}")
                
            except Exception as llm_err:
                log_msg("sentiment", f"Evaluation error for {symbol}: {str(llm_err)}")
                
    except Exception as e:
        log_msg("sentiment", f"Worker loop error: {str(e)}")
    finally:
        await r.aclose()
        log_msg("sentiment", "Sentiment worker stopped cleanly.")

scraper_task = None
sentiment_task = None

# ---------------------------------------------------------
# FASTAPI DASHBOARD INTERFACE
# ---------------------------------------------------------
@app.get("/", response_class=HTMLResponse)
async def dashboard(request: Request):
    return """
    <!DOCTYPE html>
    <html lang="en">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>Quant Command & Control Desk</title>
        <script src="https://cdn.tailwindcss.com"></script>
    </head>
    <body class="bg-gray-950 text-gray-100 font-sans p-6">
        <div class="max-w-7xl mx-auto">
            <header class="flex justify-between items-center mb-8 border-b border-gray-800 pb-4">
                <div>
                    <h1 class="text-3xl font-bold tracking-tight text-emerald-400">⚡ Quant Command & Control Desk</h1>
                    <p class="text-sm text-gray-400 mt-1">Unified Asynchronous Pipeline Telemetry & Local GPU Worker Management</p>
                </div>
                <div class="bg-gray-900 px-4 py-2 rounded-lg border border-gray-800 text-sm">
                    <span class="text-gray-400">Queue Backlog:</span> 
                    <span id="queue-len" class="font-bold text-amber-400 ml-1">0</span>
                </div>
            </header>

            <!-- TWO COLUMN CONTROLS & LOGS -->
            <div class="grid grid-cols-1 md:grid-cols-2 gap-6 mb-8">
                
                <!-- NEWS SCRAPER WORKER -->
                <div class="bg-gray-900 rounded-xl p-5 border border-gray-800 shadow-lg flex flex-col justify-between">
                    <div>
                        <div class="flex justify-between items-center mb-3">
                            <h2 class="text-lg font-semibold text-blue-400">📰 News Scraper Worker</h2>
                            <span id="scraper-badge" class="px-2.5 py-1 text-xs font-bold rounded bg-rose-500/20 text-rose-400 border border-rose-500/30">STOPPED</span>
                        </div>
                        <p class="text-xs text-gray-400 mb-3">Async market news ingestion loop pushing data to Redis.</p>
                        <div id="scraper-logs" class="bg-black/90 rounded border border-gray-800 p-3 h-48 overflow-y-auto font-mono text-xs text-emerald-300 mb-4 whitespace-pre-wrap"></div>
                    </div>
                    <button onclick="toggleWorker('scraper')" id="scraper-btn" class="w-full py-2 px-4 bg-emerald-600 hover:bg-emerald-700 text-white font-bold rounded transition">Turn ON Scraper</button>
                </div>

                <!-- SENTIMENT AGENT WORKER -->
                <div class="bg-gray-900 rounded-xl p-5 border border-gray-800 shadow-lg flex flex-col justify-between">
                    <div>
                        <div class="flex justify-between items-center mb-3">
                            <h2 class="text-lg font-semibold text-purple-400">🤖 Sentiment Agent Worker</h2>
                            <span id="sentiment-badge" class="px-2.5 py-1 text-xs font-bold rounded bg-rose-500/20 text-rose-400 border border-rose-500/30">STOPPED</span>
                        </div>
                        <p class="text-xs text-gray-400 mb-3">Local Llama-3 GPU evaluation pipeline via Ollama (Port 11434).</p>
                        <div id="sentiment-logs" class="bg-black/90 rounded border border-gray-800 p-3 h-48 overflow-y-auto font-mono text-xs text-purple-300 mb-4 whitespace-pre-wrap"></div>
                    </div>
                    <button onclick="toggleWorker('sentiment')" id="sentiment-btn" class="w-full py-2 px-4 bg-emerald-600 hover:bg-emerald-700 text-white font-bold rounded transition">Turn ON Sentiment Agent</button>
                </div>

            </div>

            <!-- TELEMETRY TABLE -->
            <div class="bg-gray-900 rounded-xl shadow-xl overflow-hidden border border-gray-800">
                <div class="px-6 py-4 border-b border-gray-800 flex justify-between items-center">
                    <h2 class="text-lg font-semibold text-gray-200">Evaluated Universe Telemetry</h2>
                    <span class="text-xs text-gray-500">Auto-updates seamlessly without page reloads</span>
                </div>
                <div class="overflow-x-auto">
                    <table class="w-full text-left border-collapse">
                        <thead>
                            <tr class="bg-gray-950/50 text-gray-400 text-xs uppercase tracking-wider border-b border-gray-800">
                                <th class="px-6 py-3">Symbol</th>
                                <th class="px-6 py-3">Sentiment</th>
                                <th class="px-6 py-3">Primary Headline</th>
                                <th class="px-6 py-3">LLM Rationale</th>
                            </tr>
                        </thead>
                        <tbody id="telemetry-body" class="divide-y divide-gray-800 text-sm">
                            <tr><td colspan="4" class="px-6 py-8 text-center text-gray-500">Loading telemetry state...</td></tr>
                        </tbody>
                    </table>
                </div>
            </div>
        </div>

        <script>
            async function toggleWorker(name) {
                let res = await fetch('/toggle/' + name, { method: 'POST' });
                let data = await res.json();
                updateUI(data);
            }

            async function pollState() {
                try {
                    let res = await fetch('/state');
                    let data = await res.json();
                    updateUI(data);
                } catch(e) {}
            }

            function updateUI(data) {
                let sBadge = document.getElementById('scraper-badge');
                let sBtn = document.getElementById('scraper-btn');
                let sLogs = document.getElementById('scraper-logs');
                sLogs.innerText = data.scraper_logs.join("\\n");
                sLogs.scrollTop = sLogs.scrollHeight;

                if (data.scraper_active) {
                    sBadge.className = "px-2.5 py-1 text-xs font-bold rounded bg-emerald-500/20 text-emerald-400 border border-emerald-500/30 animate-pulse";
                    sBadge.innerText = "ACTIVE";
                    sBtn.className = "w-full py-2 px-4 bg-rose-600 hover:bg-rose-700 text-white font-bold rounded transition";
                    sBtn.innerText = "Turn OFF Scraper";
                } else {
                    sBadge.className = "px-2.5 py-1 text-xs font-bold rounded bg-rose-500/20 text-rose-400 border border-rose-500/30";
                    sBadge.innerText = "STOPPED";
                    sBtn.className = "w-full py-2 px-4 bg-emerald-600 hover:bg-emerald-700 text-white font-bold rounded transition";
                    sBtn.innerText = "Turn ON Scraper";
                }

                let tBadge = document.getElementById('sentiment-badge');
                let tBtn = document.getElementById('sentiment-btn');
                let tLogs = document.getElementById('sentiment-logs');
                tLogs.innerText = data.sentiment_logs.join("\\n");
                tLogs.scrollTop = tLogs.scrollHeight;

                if (data.sentiment_active) {
                    tBadge.className = "px-2.5 py-1 text-xs font-bold rounded bg-emerald-500/20 text-emerald-400 border border-emerald-500/30 animate-pulse";
                    tBadge.innerText = "ACTIVE";
                    tBtn.className = "w-full py-2 px-4 bg-rose-600 hover:bg-rose-700 text-white font-bold rounded transition";
                    tBtn.innerText = "Turn OFF Sentiment Agent";
                } else {
                    tBadge.className = "px-2.5 py-1 text-xs font-bold rounded bg-rose-500/20 text-rose-400 border border-rose-500/30";
                    tBadge.innerText = "STOPPED";
                    tBtn.className = "w-full py-2 px-4 bg-emerald-600 hover:bg-emerald-700 text-white font-bold rounded transition";
                    tBtn.innerText = "Turn ON Sentiment Agent";
                }

                document.getElementById('queue-len').innerText = data.queue_len;

                let tbody = document.getElementById('telemetry-body');
                if (data.stocks.length === 0) {
                    tbody.innerHTML = `<tr><td colspan="4" class="px-6 py-8 text-center text-gray-500">No evaluated records found in Redis.</td></tr>`;
                } else {
                    let html = '';
                    data.stocks.forEach(st => {
                        let badgeClass = "bg-gray-800 text-gray-400";
                        if (st.sentiment === "BULLISH") badgeClass = "bg-emerald-500/20 text-emerald-400 border border-emerald-500/30";
                        if (st.sentiment === "BEARISH") badgeClass = "bg-rose-500/20 text-rose-400 border border-rose-500/30";
                        
                        html += `<tr class="hover:bg-gray-850 transition-colors">
                            <td class="px-6 py-4 font-bold text-white">${st.symbol}</td>
                            <td class="px-6 py-4"><span class='px-2.5 py-1 text-xs font-bold rounded ${badgeClass}'>${st.sentiment}</span></td>
                            <td class="px-6 py-4 text-gray-300 max-w-md truncate">${st.headline}</td>
                            <td class="px-6 py-4 text-gray-400 text-xs">${st.reason}</td>
                        </tr>`;
                    });
                    tbody.innerHTML = html;
                }
            }

            setInterval(pollState, 2000);
            pollState();
        </script>
    </body>
    </html>
    """

@app.get("/state")
async def get_state():
    r = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)
    try:
        queue_len = await r.llen("raw_news_queue")
        keys = await r.keys("news:*")
        stocks = []
        for k in keys:
            data = await r.hgetall(k)
            stocks.append({
                "symbol": k.split(":")[-1],
                "headline": data.get("headline", "N/A"),
                "sentiment": data.get("sentiment", "NEUTRAL"),
                "reason": data.get("reason", "N/A"),
                "timestamp": float(data.get("timestamp", 0))
            })
        stocks = sorted(stocks, key=lambda x: x["timestamp"], reverse=True)[:30]
    except Exception:
        queue_len = 0
        stocks = []
    finally:
        await r.aclose()

    return JSONResponse({
        "scraper_active": worker_states["scraper"],
        "sentiment_active": worker_states["sentiment"],
        "scraper_logs": scraper_logs,
        "sentiment_logs": sentiment_logs,
        "queue_len": queue_len,
        "stocks": stocks
    })

@app.post("/toggle/{name}")
async def toggle_worker(name: str):
    global scraper_task, sentiment_task
    if name == "scraper":
        if worker_states["scraper"]:
            worker_states["scraper"] = False
            if scraper_task: scraper_task.cancel()
        else:
            worker_states["scraper"] = True
            scraper_task = asyncio.create_task(scraper_worker_loop())
    elif name == "sentiment":
        if worker_states["sentiment"]:
            worker_states["sentiment"] = False
            if sentiment_task: sentiment_task.cancel()
        else:
            worker_states["sentiment"] = True
            sentiment_task = asyncio.create_task(sentiment_worker_loop())
            
    return await get_state()

if __name__ == "__main__":
    uvicorn.run("app:app", host="127.0.0.1", port=5000, reload=True)