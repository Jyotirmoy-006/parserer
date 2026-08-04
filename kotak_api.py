"""
kotak_api.py
------------
Thin data-access layer around Kotak Securities' `neo_api_client` SDK.

This module owns four responsibilities:
  1. KotakNeoClient      - the two-step TOTP login flow, an in-memory session
                            that survives page refreshes, and live quotes.
                            Confirmed by inspecting the installed SDK's own
                            PROD_URL/UAT_URL endpoint tables (neo_api_client/
                            settings.py) that Kotak's Trade API has no
                            chart/candle/OHLC-series endpoint at all - the
                            only "history" entry is order_history, which is
                            your own order book, not price data.
  2. PublicHistoricalData - years of real daily OHLC history for the chart,
                            pulled from Yahoo Finance (NSE symbols as
                            SYMBOL.NS) since Kotak's API can't provide it.
                            Kotak remains the only source for live price,
                            OHLC, volume, and order placement - this is only
                            used for the backward-looking chart.
  3. InstrumentSearch    - loads a local `nse_instruments.csv` (the same
                            shape Kotak's own `scrip_master()` export uses)
                            and answers symbol/name search queries against it.
  4. KotakAPIError       - a single exception type the Flask layer can catch
                            to turn any failure into a clean JSON error.

A note on honesty in get_quote(): the exact JSON field names returned by
`quotes()` are not fully published, so it checks several plausible key
spellings for each field (a common integration pattern for lightly
documented broker APIs, not a guess dressed up as certainty - if your
account's response uses different keys, extend the *_KEYS lists below and
everything downstream keeps working).
"""

import csv
import json
import logging
import os
from datetime import datetime, timedelta

try:
    from neo_api_client import NeoAPI
except ImportError:  # pragma: no cover - surfaced to the user via KotakAPIError instead of a hard crash
    NeoAPI = None

try:
    import yfinance as yf
except ImportError:  # pragma: no cover - surfaced via KotakAPIError in PublicHistoricalData
    yf = None

logger = logging.getLogger("kotak_api")

_HERE = os.path.dirname(os.path.abspath(__file__))
SESSION_FILE = os.path.join(_HERE, "session.json")
INSTRUMENTS_CSV = os.path.join(_HERE, "nse_instruments.csv")

# Plausible key spellings Kotak's quote payload might use for each field.
# Confirmed from a live account response (quote_type="all"):
#   {"ltp": "748.65", "change": "-5.30", "per_change": "-0.70",

#    "ohlc": {"open": "...", "high": "...", "low": "...", "close": "..."},
#    "last_volume": "9375857", "depth": {...}, ...}
# OPEN/HIGH/LOW/CLOSE_KEYS below are checked against the nested "ohlc" dict
# first (with a flat-row fallback for any quote_type that doesn't nest it).
LTP_KEYS = ["ltp", "last_price", "lastPrice", "lp"]
OPEN_KEYS = ["open", "o", "op", "openPrice"]
HIGH_KEYS = ["high", "h", "hp", "highPrice"]
LOW_KEYS = ["low", "l", "lPrice", "lowPrice"]
CLOSE_KEYS = ["close", "c", "cp", "prevClose", "previousClose", "pc"]
VOLUME_KEYS = ["last_volume", "volume", "v", "vol", "totalTradedVolume", "vtt", "vttq"]
CHANGE_KEYS = ["change"]
CHANGE_PCT_KEYS = ["per_change", "change_pct", "percentChange"]


class KotakAPIError(Exception):
    """Raised for any Kotak Neo login/session/data failure. Message is safe to show to the user."""


def _first_present(d, keys, default=None):
    if not isinstance(d, dict):
        return default
    for k in keys:
        v = d.get(k)
        if v not in (None, "", "-"):
            return v
    return default


def _to_float(value, default=0.0):
    try:
        if value in (None, "", "-"):
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


class KotakNeoClient:
    """
    Wraps neo_api_client.NeoAPI. One instance is created as a module-level
    singleton in app.py and lives for the lifetime of the Flask process -
    that in-memory client IS the session, so a browser refresh never needs
    a fresh TOTP. A restarted Flask process does need a fresh TOTP; that is
    inherent to how time-based OTPs work and is not something a JSON file on
    disk can safely paper over (nor should it try to - session.json only
    ever stores non-secret metadata, never a token or the MPIN).
    """

    def __init__(self, consumer_key: str, ucc: str, environment: str = "prod"):
        if NeoAPI is None:
            raise KotakAPIError(
                "neo_api_client is not installed. Install it with:\n"
                'pip install "git+https://github.com/Kotak-Neo/Kotak-neo-api-v2.git@v2.0.2#egg=neo_api_client"'
            )
        self.consumer_key = consumer_key
        self.environment = environment
        self.ucc = ucc
        self.authenticated = False
        self.mobile_number = None
        self.login_time = None

        # No base_url handling needed: the SDK resolves its own real domain
        # internally per-request (client.configuration.get_url_details(...),
        # driven by PROD_URL/UAT_URL tables keyed off `environment`) - this
        # was confirmed by inspecting the installed package's own source.
        self.client = self._build_neo_api_client(environment=environment, consumer_key=consumer_key)

    @staticmethod
    def _build_neo_api_client(environment, consumer_key):
        """
        Constructs NeoAPI() using only the keyword arguments the *installed*
        SDK version actually accepts. neo_api_client's constructor signature
        has changed across releases - introspecting avoids hardcoding an
        assumption that breaks on a different installed version.
        """
        import inspect

        candidate_kwargs = {
            "environment": environment,
            "access_token": None,
            "neo_fin_key": None,
            "consumer_key": consumer_key,
        }
        try:
            accepted = set(inspect.signature(NeoAPI.__init__).parameters.keys())
            kwargs = {k: v for k, v in candidate_kwargs.items() if k in accepted}
        except (TypeError, ValueError):
            kwargs = candidate_kwargs  # introspection failed; try everything and let the real error surface below

        try:
            return NeoAPI(**kwargs)
        except TypeError as e:
            # Last-resort fallback: retry with just the two arguments every
            # known SDK version accepts, and log what got dropped so it's
            # visible in the console rather than silently swallowed.
            logger.warning(
                "NeoAPI(**%s) failed (%s); retrying with only environment/consumer_key.",
                list(kwargs.keys()), e,
            )
            return NeoAPI(environment=environment, consumer_key=consumer_key)

    # ------------------------------------------------------------------ login
    def start_login(self, mobile_number: str, ucc: str, totp: str):
        """Step 1 of 2FA: TOTP. Raises KotakAPIError on failure."""
        try:
            resp = self.client.totp_login(mobile_number=mobile_number, ucc=ucc, totp=totp)
        except Exception as e:
            raise KotakAPIError(f"TOTP login failed: {e}")
        self.mobile_number = mobile_number
        self.ucc = ucc
        return resp

    def confirm_mpin(self, mpin: str):
        """Step 2 of 2FA: MPIN. On success, marks the session authenticated."""
        try:
            resp = self.client.totp_validate(mpin=mpin)
        except Exception as e:
            raise KotakAPIError(f"MPIN validation failed: {e}")
        self.authenticated = True
        self.login_time = datetime.now()
        self._persist_session()
        return resp

    def _persist_session(self):
        """Writes non-secret metadata only (no tokens, no MPIN) so the UI can
        display last-login info across a refresh."""
        data = {
            "ucc": self.ucc,
            "mobile_number": self.mobile_number,
            "login_time": self.login_time.isoformat() if self.login_time else None,
            "authenticated": self.authenticated,
        }
        try:
            with open(SESSION_FILE, "w") as f:
                json.dump(data, f)
        except OSError as e:
            logger.warning("Could not persist session metadata: %s", e)

    @staticmethod
    def read_persisted_session(max_age_hours: int = 12):
        if not os.path.exists(SESSION_FILE):
            return None
        try:
            with open(SESSION_FILE) as f:
                data = json.load(f)
            if not data.get("authenticated") or not data.get("login_time"):
                return None
            login_time = datetime.fromisoformat(data["login_time"])
            if datetime.now() - login_time > timedelta(hours=max_age_hours):
                return None
            return data
        except (OSError, ValueError, KeyError):
            return None

    def logout(self):
        try:
            self.client.logout()
        except Exception as e:
            logger.warning("Logout call to Kotak failed (session may already be closed): %s", e)
        self.authenticated = False
        self.login_time = None
        try:
            if os.path.exists(SESSION_FILE):
                os.remove(SESSION_FILE)
        except OSError:
            pass

    # ----------------------------------------------------------------- quotes
    def get_quote(self, instrument_token: str, exchange_segment: str = "nse_cm"):
        if not self.authenticated:
            raise KotakAPIError("Not logged in to Kotak Neo.")
        try:
            resp = self.client.quotes(
                instrument_tokens=[
                    {"instrument_token": str(instrument_token), "exchange_segment": exchange_segment}
                ],
                quote_type="all",
            )
        except Exception as e:
            raise KotakAPIError(f"Live quote request failed: {e}")

        row = self._unwrap_single(resp)
        if row is None:
            raise KotakAPIError("Kotak Neo returned no quote data for this instrument.")

        logger.debug("RAW QUOTE ROW for token %s: %s", instrument_token, row)
        return self._parse_quote_row(row)

    def get_quotes_bulk(self, tokens: list, exchange_segment: str = "nse_cm") -> dict:
        """
        Fetches live quotes for MULTIPLE instruments in a single API call instead of
        one call per token. Cuts N round-trips down to 1, and avoids any risk of
        per-second rate-limiting that firing N calls (even concurrently) could hit.

        Returns {token: parsed_quote_dict}. A token missing from the result means
        Kotak didn't return a row for it (caller should fall back for that symbol only).

        NOTE: Kotak's documented response doesn't confirm a per-row token field, so
        rows are matched back to tokens by list order (the response is expected to
        preserve the request order, per typical broker API behavior). If the
        returned row count doesn't match the requested token count, we bail out
        entirely (raise) rather than risk mismatching a price to the wrong symbol -
        the caller should fall back to per-token calls in that case.
        """
        if not self.authenticated:
            raise KotakAPIError("Not logged in to Kotak Neo.")
        if not tokens:
            return {}

        try:
            resp = self.client.quotes(
                instrument_tokens=[
                    {"instrument_token": str(t), "exchange_segment": exchange_segment} for t in tokens
                ],
                quote_type="all",
            )
        except Exception as e:
            raise KotakAPIError(f"Bulk live quote request failed: {e}")

        rows = self._unwrap_list(resp)
        logger.debug("RAW BULK QUOTE ROWS for %d tokens: %d rows returned", len(tokens), len(rows))

        if len(rows) != len(tokens):
            raise KotakAPIError(
                f"Bulk quote row count ({len(rows)}) did not match requested token count "
                f"({len(tokens)}) - refusing to guess the mapping."
            )

        results = {}
        for token, row in zip(tokens, rows):
            if not isinstance(row, dict):
                continue
            try:
                results[str(token)] = self._parse_quote_row(row)
            except Exception as e:
                logger.debug("Failed to parse bulk quote row for token %s: %s", token, e)
        return results

    @staticmethod
    def _parse_quote_row(row: dict) -> dict:
        ohlc = row.get("ohlc") if isinstance(row.get("ohlc"), dict) else {}

        ltp = _to_float(_first_present(row, LTP_KEYS))
        open_p = _to_float(_first_present(ohlc, OPEN_KEYS, _first_present(row, OPEN_KEYS)))
        high_p = _to_float(_first_present(ohlc, HIGH_KEYS, _first_present(row, HIGH_KEYS)))
        low_p = _to_float(_first_present(ohlc, LOW_KEYS, _first_present(row, LOW_KEYS)))
        prev_close = _to_float(_first_present(ohlc, CLOSE_KEYS, _first_present(row, CLOSE_KEYS)))
        volume = _to_float(_first_present(row, VOLUME_KEYS))
        last_updated = row.get("lstup_time")  # Kotak's own "as of" timestamp - surfaced so stale/closed-market data is obvious

        # Kotak hands back its own pre-computed change / per_change - prefer those
        # (note 0.0 is a legitimate "unchanged" value, so check for None, not falsiness).
        change_raw = _first_present(row, CHANGE_KEYS)
        change_pct_raw = _first_present(row, CHANGE_PCT_KEYS)
        if change_raw is not None:
            change = round(_to_float(change_raw), 2)
        else:
            change = round(ltp - prev_close, 2) if prev_close else 0.0
        if change_pct_raw is not None:
            change_pct = round(_to_float(change_pct_raw), 2)
        else:
            change_pct = round((change / prev_close * 100), 2) if prev_close else 0.0

        return {
            "ltp": ltp,
            "open": open_p,
            "high": high_p,
            "low": low_p,
            "prev_close": prev_close,
            "volume": int(volume),
            "change": change,
            "change_pct": change_pct,
            "last_updated": last_updated,
        }

    @staticmethod
    def _unwrap_single(resp):
        """Normalizes the several response shapes neo_api_client has used across versions."""
        if resp is None:
            return None
        if isinstance(resp, list):
            return resp[0] if resp else None
        if isinstance(resp, dict):
            data = resp.get("data")
            if isinstance(data, list):
                return data[0] if data else None
            if isinstance(data, dict):
                return data
            return resp
        return None

    @staticmethod
    def _unwrap_list(resp):
        """Same normalization as _unwrap_single but returns the full row list."""
        if resp is None:
            return []
        if isinstance(resp, list):
            return resp
        if isinstance(resp, dict):
            data = resp.get("data")
            if isinstance(data, list):
                return data
            if isinstance(data, dict):
                return [data]
            return [resp]
        return []



class PublicHistoricalData:
    """
    Years of real daily OHLC history for the chart, from Yahoo Finance -
    Kotak's Trade API has no historical endpoint (see module docstring).
    NSE equities are ticker "SYMBOL.NS" on Yahoo. Kotak stays the only
    source for live price/trading; this is only used for the chart.
    """

    _cache = {}  # (yahoo_ticker, period) -> (fetched_at, candle_list)
    _CACHE_TTL = timedelta(minutes=15)

    _SUFFIXES_TO_STRIP = ("-EQ", "-BE", "-BZ", "-SM")

    # UI period key -> how to fetch it. "1d"/"7d" use intraday candles via an
    # explicit start/end window (yfinance has no built-in "7d" period string);
    # the rest use daily candles via yfinance's own period shorthand.
    _PERIOD_CONFIG = {
        "1d": {"mode": "range", "days": 1, "interval": "5m"},
        "7d": {"mode": "range", "days": 7, "interval": "15m"},
        "1mo": {"mode": "period", "period": "1mo", "interval": "1d"},
        "6mo": {"mode": "period", "period": "6mo", "interval": "1d"},
        "1y": {"mode": "period", "period": "1y", "interval": "1d"},
        "5y": {"mode": "period", "period": "5y", "interval": "1d"},
        "max": {"mode": "period", "period": "max", "interval": "1d"},
    }
    _INTRADAY_CACHE_TTL = timedelta(minutes=2)

    @staticmethod
    def _to_yahoo_ticker(trading_symbol: str) -> str:
        base = trading_symbol.strip().upper()
        for suffix in PublicHistoricalData._SUFFIXES_TO_STRIP:
            if base.endswith(suffix):
                base = base[: -len(suffix)]
                break
        return f"{base}.NS"

    @staticmethod
    def get_history(trading_symbol: str, period: str = "5y"):
        """
        period: one of "1d", "7d", "1mo", "6mo", "1y", "5y", "max".
        1d/7d return intraday (5m/15m) candles over an explicit date range;
        the rest return daily candles via yfinance's period shorthand.
        """
        if yf is None:
            raise KotakAPIError("yfinance is not installed. Run: pip install yfinance")

        cfg = PublicHistoricalData._PERIOD_CONFIG.get(period, PublicHistoricalData._PERIOD_CONFIG["5y"])
        is_intraday = cfg["mode"] == "range"

        ticker = PublicHistoricalData._to_yahoo_ticker(trading_symbol)
        cache_key = (ticker, period)
        ttl = PublicHistoricalData._INTRADAY_CACHE_TTL if is_intraday else PublicHistoricalData._CACHE_TTL
        cached = PublicHistoricalData._cache.get(cache_key)
        if cached and datetime.now() - cached[0] < ttl:
            return cached[1]

        try:
            ticker_obj = yf.Ticker(ticker)
            if is_intraday:
                end = datetime.now()
                start = end - timedelta(days=cfg["days"])
                hist = ticker_obj.history(start=start, end=end, interval=cfg["interval"])
            else:
                hist = ticker_obj.history(period=cfg["period"], interval=cfg["interval"])
        except Exception as e:
            raise KotakAPIError(f"Public historical data request failed for {ticker}: {e}")

        if hist is None or hist.empty:
            raise KotakAPIError(f"No public historical data found for {ticker}.")

        label_fmt = "%d %b %H:%M" if is_intraday else "%Y-%m-%d"
        out = []
        for idx, row in hist.iterrows():
            close_val = row.get("Close")
            if close_val is None:
                continue
            try:
                label = idx.strftime(label_fmt)
            except AttributeError:
                label = str(idx)
            out.append({"time": label, "close": round(float(close_val), 2)})

        if not out:
            raise KotakAPIError(f"Public historical data for {ticker} was empty after parsing.")

        PublicHistoricalData._cache[cache_key] = (datetime.now(), out)
        return out


class InstrumentSearch:
    """
    Loads nse_instruments.csv once at startup. Expected columns match Kotak's
    own scrip-master export: pSymbol (token), pTrdSymbol (trading symbol),
    pSymbolName / pDesc (display name), pExchSeg (exchange segment). A few
    common alternate header names are also accepted defensively.
    """

    def __init__(self, csv_path: str = INSTRUMENTS_CSV):
        self.csv_path = csv_path
        self.rows = []
        self.loaded = False
        self.load_error = None
        self._load()

    def _load(self):
        if not os.path.exists(self.csv_path):
            self.load_error = f"{os.path.basename(self.csv_path)} not found next to app.py."
            return
        try:
            with open(self.csv_path, newline="", encoding="utf-8-sig") as f:
                reader = csv.DictReader(f)
                for raw_row in reader:
                    row = {
                        (k.strip() if k else k): (v.strip() if isinstance(v, str) else v)
                        for k, v in raw_row.items()
                    }
                    token = row.get("pSymbol") or row.get("token") or row.get("instrument_token")
                    trading_symbol = row.get("pTrdSymbol") or row.get("trading_symbol") or row.get("symbol")
                    name = row.get("pSymbolName") or row.get("pDesc") or row.get("name") or trading_symbol
                    exch = row.get("pExchSeg") or row.get("exchange_segment") or "nse_cm"
                    if not token or not trading_symbol:
                        continue
                    self.rows.append(
                        {
                            "token": str(token),
                            "trading_symbol": trading_symbol,
                            "name": name or trading_symbol,
                            "exchange_segment": exch,
                        }
                    )
            self.loaded = True
        except (OSError, csv.Error) as e:
            self.load_error = f"Failed to read {os.path.basename(self.csv_path)}: {e}"

    def search(self, query: str, limit: int = 15):
        if not query or not self.loaded:
            return []
        q = query.strip().upper()
        if not q:
            return []
        starts, contains = [], []
        for r in self.rows:
            sym = r["trading_symbol"].upper()
            name = r["name"].upper()
            if sym.startswith(q) or name.startswith(q):
                starts.append(r)
            elif q in sym or q in name:
                contains.append(r)
            if len(starts) >= limit:
                break
        return (starts + contains)[:limit]
