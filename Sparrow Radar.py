#!/usr/bin/env python3
"""
Sparrow Macro & Multi-Asset Radar v2 (Full India Universe)
-----------------------------------------------------------
Developed by : MALPRA India
Copyright (c) 2026 MALPRA India. All rights reserved.

Scans Indian markets across three selectable universes:
  --universe liquid  -> 3 Indices + 5 MCX global proxies + ~50 liquid F&O stocks (fast)
  --universe fno     -> 3 Indices + 5 MCX global proxies + 180+ NSE F&O stocks (default)
  --universe all     -> Official NSE EQUITY_L.csv (2,000+ listed stocks) + F&O + Indices + MCX

Anchored by 25 global macro tickers (US/Europe/Asia indices, DXY, US10Y/2Y,
USD/INR, BTC/ETH, Brent/WTI/NatGas/Gold/Silver/Copper, India VIX) and 5
national + international news/event RSS feeds (RBI, Fed/FOMC, CPI, GDP, Budget,
OPEC+, Tariffs, Earnings, FII/DII, Geopolitics).

Quality over Noise (NO hard 20-trade cap by default):
- MAX_ALERTS_PER_DAY defaults to 0 (unlimited — fire 15 on a calm day or 25+ on a trend day)
- Quiet in mid-range chop (skips low ADX or non-zone symbols)
- Every alert AND blocked conflict is logged with a plain-English reason
- Writes sparrow_signals.json + sparrow_radar.log + optional Telegram HTML alerts

Usage:
  pip install yfinance pandas requests
  python sparrow_radar.py --universe fno --once   # Single full F&O scan
  python sparrow_radar.py --universe fno          # Continuous every 180s
  python sparrow_radar.py --universe all --once   # Full NSE listed universe (chunked)

Optional Environment Variables:
  UPSTOX_ACCESS_TOKEN   -> Enables live Nifty/BankNifty/FinNifty OI Walls & ±1 ATM ΔOI
  TELEGRAM_BOT_TOKEN    -> Enables instant Telegram alert push
  TELEGRAM_CHAT_ID      -> Target Telegram chat/group ID
  MAX_ALERTS_PER_DAY    -> Default 0 (unlimited); set e.g. 15, 20, or 25 to cap
  MIN_CONVICTION_SCORE  -> Default 65 (0-100)
  MIN_ADX_TREND         -> Default 18.0
  ZONE_TOLERANCE_PCT    -> Default 0.35

Disclaimer: Analytical & educational research tool only — NOT SEBI-registered
investment advice and does NOT place automated orders.
"""

import csv
import datetime
import io
import json
import os
import sys
import time
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Dict, List, Optional, Tuple

try:
    import pandas as pd
    import requests
    import yfinance as yf
except ImportError as exc:
    print(f"Missing dependency: {exc}\nRun: pip install yfinance pandas requests")
    sys.exit(1)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
MAX_ALERTS_PER_DAY = int(os.getenv("MAX_ALERTS_PER_DAY", "0"))   # 0 = unlimited
SCAN_INTERVAL_SEC = int(os.getenv("SCAN_INTERVAL_SEC", "180"))   # 3-min calm cycle
COOLDOWN_MINUTES = int(os.getenv("COOLDOWN_MINUTES", "45"))      # Same symbol cooldown
ZONE_TOLERANCE_PCT = float(os.getenv("ZONE_TOLERANCE_PCT", "0.65"))
MIN_ADX_TREND = float(os.getenv("MIN_ADX_TREND", "15.0"))
MIN_CONVICTION_SCORE = int(os.getenv("MIN_CONVICTION_SCORE", "55"))
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "40"))

UPSTOX_TOKEN = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip()
TG_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TG_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

LOG_FILE = Path("sparrow_radar.log")
JSON_OUT = Path("sparrow_signals.json")
STATE_FILE = Path("sparrow_radar_state.json")
UNIVERSE_CSV = Path("nse_universe.csv")
BSE_UNIVERSE_CSV = Path("bse_universe.csv")

# MCX Indian unit conversion factors from COMEX/NYMEX USD prices (fallback when no broker MCX token is set)
MCX_UNIT_INFO = {
    "CRUDEOIL (MCX)": {"unit": "bbl", "mult": 1.0},
    "NATURALGAS (MCX)": {"unit": "mmBtu", "mult": 1.0},
    "GOLD (MCX)": {"unit": "10g", "mult": 10.0 / 31.1035},
    "SILVER (MCX)": {"unit": "kg", "mult": 1000.0 / 31.1035},
    "COPPER (MCX)": {"unit": "kg", "mult": 2.20462},
}
MCX_PROXIES_INR = {
    "CRUDEOIL (MCX)": {"yf": "CL=F", "cat": "COMMODITY", "sector": "ENERGY", "upstox_query": "CRUDEOIL"},
    "NATURALGAS (MCX)": {"yf": "NG=F", "cat": "COMMODITY", "sector": "GAS", "upstox_query": "NATURALGAS"},
    "GOLD (MCX)": {"yf": "GC=F", "cat": "COMMODITY", "sector": "BULLION", "upstox_query": "GOLD"},
    "SILVER (MCX)": {"yf": "SI=F", "cat": "COMMODITY", "sector": "BULLION", "upstox_query": "SILVER"},
    "COPPER (MCX)": {"yf": "HG=F", "cat": "COMMODITY", "sector": "METAL", "upstox_query": "COPPER"},
}

NSE_EQUITY_CSV_URL = "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv"

# ---------------------------------------------------------------------------
# Layer 1: Global Macro Context (25 tickers — context only, not traded directly)
# ---------------------------------------------------------------------------
GLOBAL_SYMBOLS = {
    # US & Europe
    "SP500": "^GSPC",
    "NASDAQ": "^IXIC",
    "DOW": "^DJI",
    "RUSSELL2000": "^RUT",
    "VIX_US": "^VIX",
    "DAX": "^GDAXI",
    "FTSE": "^FTSE",
    # Asia
    "NIKKEI": "^N225",
    "HANGSENG": "^HSI",
    "SHANGHAI": "000001.SS",
    # FX & Rates
    "DXY": "DX-Y.NYB",
    "US10Y": "^TNX",
    "US2Y": "^IRX",
    "USDINR": "INR=X",
    "EURUSD": "EURUSD=X",
    "USDJPY": "JPY=X",
    # Crypto (24/7 liquidity proxy)
    "BTC": "BTC-USD",
    "ETH": "ETH-USD",
    # Commodities
    "BRENT": "BZ=F",
    "WTI": "CL=F",
    "NATGAS": "NG=F",
    "GOLD": "GC=F",
    "SILVER": "SI=F",
    "COPPER": "HG=F",
    # India Volatility
    "INDIA_VIX": "^INDIAVIX",
}

INDIA_INDEX_UNIVERSE = {
    "NIFTY 50": {"yf": "^NSEI", "cat": "INDEX", "sector": "BROAD", "upstox_key": "NSE_INDEX|Nifty 50"},
    "BANKNIFTY": {"yf": "^NSEBANK", "cat": "INDEX", "sector": "BANK", "upstox_key": "NSE_INDEX|Nifty Bank"},
    "FINNIFTY": {"yf": "NIFTY_FIN_SERVICE.NS", "cat": "INDEX", "sector": "FIN", "upstox_key": "NSE_INDEX|Nifty Fin Service"},
}

MCX_PROXIES = {
    "CRUDEOIL (Global Ref)": {"yf": "CL=F", "cat": "COMMODITY", "sector": "ENERGY"},
    "NATURALGAS (Global Ref)": {"yf": "NG=F", "cat": "COMMODITY", "sector": "GAS"},
    "GOLD (Global Ref)": {"yf": "GC=F", "cat": "COMMODITY", "sector": "BULLION"},
    "SILVER (Global Ref)": {"yf": "SI=F", "cat": "COMMODITY", "sector": "BULLION"},
    "COPPER (Global Ref)": {"yf": "HG=F", "cat": "COMMODITY", "sector": "METAL"},
}

# Core 50 liquid stocks (used by --universe liquid)
LIQUID_FNO_CORE: Dict[str, str] = {
    "RELIANCE.NS": "ENERGY", "HDFCBANK.NS": "BANK", "ICICIBANK.NS": "BANK",
    "SBIN.NS": "BANK", "AXISBANK.NS": "BANK", "KOTAKBANK.NS": "BANK",
    "INDUSINDBK.NS": "BANK", "BAJFINANCE.NS": "FIN", "BAJAJFINSV.NS": "FIN",
    "TCS.NS": "IT", "INFY.NS": "IT", "HCLTECH.NS": "IT", "WIPRO.NS": "IT",
    "TECHM.NS": "IT", "LTIM.NS": "IT",
    "ONGC.NS": "UPSTREAM_OIL", "OIL.NS": "UPSTREAM_OIL", "BPCL.NS": "OMC_OIL",
    "IOC.NS": "OMC_OIL", "HINDPETRO.NS": "OMC_OIL", "ASIANPAINT.NS": "PAINT",
    "BERGEPAINT.NS": "PAINT", "MRF.NS": "TYRE", "APOLLOTYRE.NS": "TYRE",
    "TATASTEEL.NS": "METAL", "HINDALCO.NS": "METAL", "JSWSTEEL.NS": "METAL",
    "VEDL.NS": "METAL", "COALINDIA.NS": "METAL",
    "TATAMOTORS.NS": "AUTO", "M&M.NS": "AUTO", "MARUTI.NS": "AUTO",
    "BAJAJ-AUTO.NS": "AUTO", "SUNPHARMA.NS": "PHARMA", "DRREDDY.NS": "PHARMA",
    "CIPLA.NS": "PHARMA", "ITC.NS": "FMCG", "HINDUNILVR.NS": "FMCG",
    "TITAN.NS": "BULLION_RETAIL", "LT.NS": "INFRA", "ADANIENT.NS": "INFRA",
    "ADANIPORTS.NS": "INFRA", "NTPC.NS": "POWER", "POWERGRID.NS": "POWER",
    "BHARTIARTL.NS": "TELECOM", "TRENT.NS": "RETAIL", "HAL.NS": "DEFENCE",
    "BEL.NS": "DEFENCE", "ULTRACEMCO.NS": "CEMENT",
}

# Full built-in NSE F&O universe (180+ stocks across sectors)
NSE_FNO_FULL: Dict[str, str] = {
    **LIQUID_FNO_CORE,
    # Banking & Financials
    "AUBANK.NS": "BANK", "BANDHANBNK.NS": "BANK", "BANKBARODA.NS": "BANK",
    "BANKINDIA.NS": "BANK", "CANBK.NS": "BANK", "FEDERALBNK.NS": "BANK",
    "IDFCFIRSTB.NS": "BANK", "INDIANB.NS": "BANK", "PNB.NS": "BANK",
    "RBLBANK.NS": "BANK", "UNIONBANK.NS": "BANK", "YESBANK.NS": "BANK",
    "ABCAPITAL.NS": "FIN", "ANGELONE.NS": "FIN", "BSE.NS": "FIN",
    "CDSL.NS": "FIN", "CHOLAFIN.NS": "FIN", "HDFCAMC.NS": "FIN",
    "HDFCLIFE.NS": "FIN", "ICICIGI.NS": "FIN", "ICICIPRULI.NS": "FIN",
    "JIOFIN.NS": "FIN", "LICHSGFIN.NS": "FIN", "LICI.NS": "FIN",
    "LTF.NS": "FIN", "M&MFIN.NS": "FIN", "MANAPPURAM.NS": "FIN",
    "MCX.NS": "FIN", "MFSL.NS": "FIN", "MUTHOOTFIN.NS": "FIN",
    "PEL.NS": "FIN", "PFC.NS": "FIN", "POONAWALLA.NS": "FIN",
    "RECLTD.NS": "FIN", "SBICARD.NS": "FIN", "SBILIFE.NS": "FIN",
    "SHRIRAMFIN.NS": "FIN", "HUDCO.NS": "FIN",
    # IT & Tech
    "BSOFT.NS": "IT", "COFORGE.NS": "IT", "CYIENT.NS": "IT",
    "KPITTECH.NS": "IT", "LTTS.NS": "IT", "MPHASIS.NS": "IT",
    "NAUKRI.NS": "IT", "OFSS.NS": "IT", "PAYTM.NS": "IT",
    "PERSISTENT.NS": "IT", "POLICYBZR.NS": "IT", "TATAELXSI.NS": "IT",
    "TATACOMM.NS": "IT", "ZOMATO.NS": "TECH",
    # Energy, Oil, Gas, Chemicals, Paints
    "GAIL.NS": "GAS", "GUJGASLTD.NS": "GAS", "IGL.NS": "GAS",
    "MGL.NS": "GAS", "PETRONET.NS": "GAS", "ATGL.NS": "GAS",
    "AARTIIND.NS": "CHEM", "ATUL.NS": "CHEM", "CHAMBLFERT.NS": "CHEM",
    "COROMANDEL.NS": "CHEM", "DEEPAKNTR.NS": "CHEM", "GNFC.NS": "CHEM",
    "NAVINFLUOR.NS": "CHEM", "PIIND.NS": "CHEM", "PIDILITIND.NS": "CHEM",
    "SRF.NS": "CHEM", "TATACHEM.NS": "CHEM", "UPL.NS": "CHEM",
    "INDIGO.NS": "AVIATION", "BALKRISIND.NS": "TYRE",
    # Metals & Mining
    "HINDCOPPER.NS": "METAL", "HINDZINC.NS": "METAL", "JINDALSTEL.NS": "METAL",
    "NATIONALUM.NS": "METAL", "NMDC.NS": "METAL", "SAIL.NS": "METAL",
    "APLAPOLLO.NS": "METAL", "JSWENERGY.NS": "POWER",
    # Power & Renewables
    "ADANIENSOL.NS": "POWER", "ADANIGREEN.NS": "POWER", "CESC.NS": "POWER",
    "NHPC.NS": "POWER", "SJVN.NS": "POWER", "TATAPOWER.NS": "POWER",
    "TORNTPOWER.NS": "POWER", "IREDA.NS": "POWER", "IEX.NS": "POWER",
    # Auto & Ancillaries
    "ASHOKLEY.NS": "AUTO", "BHARATFORG.NS": "AUTO", "BOSCHLTD.NS": "AUTO",
    "EICHERMOT.NS": "AUTO", "ESCORTS.NS": "AUTO", "EXIDEIND.NS": "AUTO",
    "HEROMOTOCO.NS": "AUTO", "MOTHERSON.NS": "AUTO", "SONACOMS.NS": "AUTO",
    "TIINDIA.NS": "AUTO", "TVSMOTOR.NS": "AUTO", "UNOMINDA.NS": "AUTO",
    # Pharma & Healthcare
    "ABBOTINDIA.NS": "PHARMA", "ALKEM.NS": "PHARMA", "APOLLOHOSP.NS": "PHARMA",
    "AUROPHARMA.NS": "PHARMA", "BIOCON.NS": "PHARMA", "DIVISLAB.NS": "PHARMA",
    "GLENMARK.NS": "PHARMA", "GRANULES.NS": "PHARMA", "IPCALAB.NS": "PHARMA",
    "LALPATHLAB.NS": "PHARMA", "LAURUSLABS.NS": "PHARMA", "LUPIN.NS": "PHARMA",
    "MAXHEALTH.NS": "PHARMA", "METROPOLIS.NS": "PHARMA", "SYNGENE.NS": "PHARMA",
    "TORNTPHARM.NS": "PHARMA", "ZYDUSLIFE.NS": "PHARMA",
    # FMCG, Retail, Consumer
    "BRITANNIA.NS": "FMCG", "COLPAL.NS": "FMCG", "DABUR.NS": "FMCG",
    "GODREJCP.NS": "FMCG", "MARICO.NS": "FMCG", "NESTLEIND.NS": "FMCG",
    "TATACONSUM.NS": "FMCG", "UBL.NS": "FMCG", "UNITDSPR.NS": "FMCG",
    "VBL.NS": "FMCG", "DMART.NS": "RETAIL", "JUBLFOOD.NS": "RETAIL",
    "NYKAA.NS": "RETAIL", "PAGEIND.NS": "RETAIL", "KALYANKJIL.NS": "BULLION_RETAIL",
    "CROMPTON.NS": "CONSUMER", "DIXON.NS": "CONSUMER", "HAVELLS.NS": "CONSUMER",
    "POLYCAB.NS": "CONSUMER", "VOLTAS.NS": "CONSUMER",
    # Infra, Capital Goods, Defence, Cement, Realty, Telecom
    "ABB.NS": "CAPGOODS", "BHEL.NS": "CAPGOODS", "CGPOWER.NS": "CAPGOODS",
    "CUMMINSIND.NS": "CAPGOODS", "SIEMENS.NS": "CAPGOODS", "NCC.NS": "INFRA",
    "CONCOR.NS": "LOGISTICS", "DELHIVERY.NS": "LOGISTICS", "GMRAIRPORT.NS": "INFRA",
    "IRCTC.NS": "INFRA", "IRFC.NS": "INFRA", "KEI.NS": "INFRA",
    "RVNL.NS": "INFRA", "SUPREMEIND.NS": "INFRA", "ASTRAL.NS": "INFRA",
    "GRASIM.NS": "CEMENT", "ACC.NS": "CEMENT", "AMBUJACEM.NS": "CEMENT",
    "DALBHARAT.NS": "CEMENT", "JKCEMENT.NS": "CEMENT", "RAMCOCEM.NS": "CEMENT",
    "SHREECEM.NS": "CEMENT",
    "DLF.NS": "REALTY", "GODREJPROP.NS": "REALTY", "LODHA.NS": "REALTY",
    "OBEROIRLTY.NS": "REALTY", "PRESTIGE.NS": "REALTY",
    "INDUSTOWER.NS": "TELECOM", "IDEA.NS": "TELECOM",
    "PVRINOX.NS": "MEDIA", "SUNTV.NS": "MEDIA",
    "MAZDOCK.NS": "DEFENCE", "BDL.NS": "DEFENCE", "COCHINSHIP.NS": "DEFENCE",
}

# National & International Event / News RSS Feeds
NEWS_RSS_FEEDS = [
    ("CNBC_TV18", "https://www.cnbctv18.com/commonfeeds/v1/cne/rss/market.xml"),
    ("CNBC_ECON", "https://www.cnbctv18.com/commonfeeds/v1/cne/rss/economy.xml"),
    ("CNBC_WORLD", "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=100003114"),
    ("ET_MARKETS", "https://economictimes.indiatimes.com/markets/rssfeeds/1977021501.cms"),
    ("ET_ECONOMY", "https://economictimes.indiatimes.com/news/economy/rssfeeds/1373380680.cms"),
    ("MC_LATEST", "https://www.moneycontrol.com/rss/latestnews.xml"),
    ("IN_EVENTS", "https://news.google.com/rss/search?q=(RBI+OR+SEBI+OR+Budget+OR+FII+OR+DII+OR+earnings+OR+GDP+OR+inflation+OR+election)+India+market&hl=en-IN&gl=IN&ceid=IN:en"),
    ("GLOBAL_EVENTS", "https://news.google.com/rss/search?q=(Fed+OR+FOMC+OR+ECB+OR+BOJ+OR+OPEC+OR+tariff+OR+sanction+OR+war+OR+crude+oil+OR+CPI)+stock+market&hl=en-IN&gl=IN&ceid=IN:en"),
]

RISK_OFF_WORDS = {
    "war", "sanction", "strike", "attack", "crash", "plunge", "tariff",
    "inflation spike", "rate hike", "hawkish", "selloff", "rout", "recession",
    "missile", "blockade", "downgrade", "slump", "fii outflow", "tumble",
}
RISK_ON_WORDS = {
    "rate cut", "dovish", "ceasefire", "stimulus", "rally", "surge", "breakout",
    "record high", "fii buying", "gdp beat", "upgrade", "deal", "easing",
    "boom", "inflow", "strong earnings",
}

EVENT_TAG_KEYWORDS = {
    "RBI": {"rbi", "repo rate", "monetary policy", "mpc"},
    "FED/FOMC": {"fed", "fomc", "powell", "us rate"},
    "INFLATION/CPI": {"cpi", "wpi", "inflation", "gdp", "iip"},
    "BUDGET/TAX": {"budget", "gst", "tax", "fiscal"},
    "OPEC/OIL": {"opec", "crude", "brent", "oil price"},
    "TARIFF/TRADE": {"tariff", "trade war", "export ban", "customs"},
    "GEOPOLITICAL": {"war", "missile", "sanction", "attack", "border", "red sea", "ceasefire"},
    "FII/DII": {"fii", "dii", "foreign investor", "outflow", "inflow"},
    "EARNINGS": {"q1", "q2", "q3", "q4", "earnings", "profit", "results"},
    "ELECTION": {"election", "poll", "parliament", "mandate"},
}


# ---------------------------------------------------------------------------
# Logging & State Helpers
# ---------------------------------------------------------------------------
def log_line(tag: str, msg: str) -> None:
    ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{ts}] [{tag}] {msg}"
    print(line)
    try:
        with LOG_FILE.open("a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def load_state() -> dict:
    today = datetime.date.today().isoformat()
    if STATE_FILE.exists():
        try:
            st = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            if st.get("date") == today:
                return st
        except Exception:
            pass
    return {"date": today, "alerts_sent": 0, "last_alert": {}}


def save_state(st: dict) -> None:
    try:
        STATE_FILE.write_text(json.dumps(st, indent=2), encoding="utf-8")
    except Exception:
        pass


def send_telegram(html_msg: str) -> None:
    if not TG_TOKEN or not TG_CHAT_ID:
        return
    try:
        url = f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage"
        requests.post(
            url,
            json={"chat_id": TG_CHAT_ID, "text": html_msg, "parse_mode": "HTML", "disable_web_page_preview": True},
            timeout=8,
        )
    except Exception as exc:
        log_line("TG_ERR", str(exc))


# ---------------------------------------------------------------------------
# Universe Loader (liquid / fno / all NSE listed stocks)
# ---------------------------------------------------------------------------
def load_nse_all_listed() -> Dict[str, str]:
    """Loads all NSE listed equities from local nse_universe.csv or official NSE EQUITY_L.csv."""
    stocks: Dict[str, str] = dict(NSE_FNO_FULL)

    raw_csv = None
    if UNIVERSE_CSV.exists():
        try:
            raw_csv = UNIVERSE_CSV.read_text(encoding="utf-8", errors="ignore")
            log_line("UNIVERSE", f"Loaded local {UNIVERSE_CSV}")
        except Exception:
            pass

    if not raw_csv:
        try:
            resp = requests.get(
                NSE_EQUITY_CSV_URL,
                timeout=12,
                headers={"User-Agent": "Mozilla/5.0 (compatible; SparrowRadar/2.0)"},
            )
            if resp.ok and "SYMBOL" in resp.text[:200].upper():
                raw_csv = resp.text
                UNIVERSE_CSV.write_text(raw_csv, encoding="utf-8")
                log_line("UNIVERSE", f"Downloaded NSE EQUITY_L.csv -> saved {UNIVERSE_CSV}")
        except Exception as exc:
            log_line("UNIVERSE_WARN", f"Could not fetch EQUITY_L.csv ({exc}); falling back to built-in 180+ F&O list.")

    if raw_csv:
        reader = csv.DictReader(io.StringIO(raw_csv))
        for row in reader:
            sym = (row.get("SYMBOL") or row.get("symbol") or "").strip().upper()
            series = (row.get(" SERIES") or row.get("SERIES") or "EQ").strip().upper()
            if not sym or series not in {"EQ", "BE", ""}:
                continue
            yf_sym = f"{sym}.NS"
            if yf_sym not in stocks:
                stocks[yf_sym] = "CASH_EQ"

    # Optional BSE universe CSV (add bse_universe.csv with SYMBOL column for full ~4,500 NSE+BSE coverage)
    if BSE_UNIVERSE_CSV.exists():
        try:
            bse_raw = BSE_UNIVERSE_CSV.read_text(encoding="utf-8", errors="ignore")
            for row in csv.DictReader(io.StringIO(bse_raw)):
                sym = (row.get("SYMBOL") or row.get("Security Id") or row.get("symbol") or "").strip().upper()
                if not sym:
                    continue
                if f"{sym}.NS" not in stocks:
                    stocks[f"{sym}.BO"] = "CASH_EQ"
            log_line("UNIVERSE", f"Merged BSE symbols from {BSE_UNIVERSE_CSV} -> total {len(stocks)} stocks")
        except Exception as exc:
            log_line("UNIVERSE_WARN", f"Could not load {BSE_UNIVERSE_CSV}: {exc}")

    return stocks


def get_equity_universe(mode: str) -> Dict[str, str]:
    mode = (mode or "fno").lower()
    if mode == "liquid":
        return dict(LIQUID_FNO_CORE)
    if mode == "all":
        return load_nse_all_listed()
    return dict(NSE_FNO_FULL)


# ---------------------------------------------------------------------------
# Technical Indicator Helpers (pure pandas)
# ---------------------------------------------------------------------------
def calc_ema(series: pd.Series, span: int) -> pd.Series:
    return series.ewm(span=span, adjust=False).mean()


def calc_rsi(close: pd.Series, period: int = 14) -> Optional[float]:
    if len(close) < period + 2:
        return None
    delta = close.diff()
    gain = delta.clip(lower=0).ewm(alpha=1 / period, adjust=False).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1 / period, adjust=False).mean()
    rs = gain / loss.replace(0, float("nan"))
    rsi = 100 - (100 / (1 + rs))
    val = rsi.iloc[-1]
    return None if pd.isna(val) else float(val)


def calc_adx(df: pd.DataFrame, period: int = 14) -> Optional[float]:
    if len(df) < period * 2:
        return None
    h, l, c = df["High"], df["Low"], df["Close"]
    tr = pd.concat([(h - l), (h - c.shift()).abs(), (l - c.shift()).abs()], axis=1).max(axis=1)
    up_move = h.diff()
    dn_move = -l.diff()
    plus_dm = up_move.where((up_move > dn_move) & (up_move > 0), 0.0)
    minus_dm = dn_move.where((dn_move > up_move) & (dn_move > 0), 0.0)
    atr = tr.ewm(alpha=1 / period, adjust=False).mean().replace(0, float("nan"))
    plus_di = 100 * plus_dm.ewm(alpha=1 / period, adjust=False).mean() / atr
    minus_di = 100 * minus_dm.ewm(alpha=1 / period, adjust=False).mean() / atr
    dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, float("nan"))
    adx = dx.ewm(alpha=1 / period, adjust=False).mean().iloc[-1]
    return None if pd.isna(adx) else float(adx)



def calc_atr(df: pd.DataFrame, period: int = 14) -> float:
    if df is None or len(df) < period + 2:
        return 0.0
    h, l, c = df["High"], df["Low"], df["Close"]
    tr = pd.concat([(h - l), (h - c.shift()).abs(), (l - c.shift()).abs()], axis=1).max(axis=1)
    val = tr.ewm(alpha=1 / period, adjust=False).mean().iloc[-1]
    return 0.0 if pd.isna(val) else float(val)


def fetch_upstox_ltp(instrument_keys: List[str]) -> Dict[str, float]:
    """Fetches live LTP in ₹ from Upstox market-quote API when UPSTOX_ACCESS_TOKEN is set."""
    if not UPSTOX_TOKEN or not instrument_keys:
        return {}
    headers = {"Authorization": f"Bearer {UPSTOX_TOKEN}", "Accept": "application/json"}
    out: Dict[str, float] = {}
    try:
        r = requests.get(
            "https://api.upstox.com/v2/market-quote/ltp",
            params={"instrument_key": ",".join(instrument_keys)},
            headers=headers,
            timeout=6,
        )
        data = (r.json() or {}).get("data") or {}
        for k, v in data.items():
            ltp = v.get("last_price")
            if ltp:
                out[k] = float(ltp)
    except Exception:
        pass
    return out


def compute_trade_levels(direction: str, ltp: float, atr: float, zones: dict) -> dict:
    """Computes concrete Entry Ref, Stop-Loss Ref, Target 1 & Target 2 levels in real units."""
    risk = max(atr * 1.2, ltp * 0.0035)
    if direction == "BULLISH":
        entry = round(ltp, 2)
        sl = round(entry - risk, 2)
        t1 = round(entry + risk * 1.6, 2)
        t2 = round(entry + risk * 2.8, 2)
        # Snap T1 to nearby resistance/OI wall if within sensible range
        for rk in ("OI_RES", "R1", "PDH"):
            zv = zones.get(rk)
            if zv and (entry + risk * 1.1) <= zv <= (entry + risk * 2.2):
                t1 = round(float(zv), 2)
                break
    else:
        entry = round(ltp, 2)
        sl = round(entry + risk, 2)
        t1 = round(entry - risk * 1.6, 2)
        t2 = round(entry - risk * 2.8, 2)
        for sk in ("OI_SUP", "S1", "PDL"):
            zv = zones.get(sk)
            if zv and (entry - risk * 2.2) <= zv <= (entry - risk * 1.1):
                t1 = round(float(zv), 2)
                break
    rr1 = round(abs(t1 - entry) / max(abs(entry - sl), 0.01), 1)
    rr2 = round(abs(t2 - entry) / max(abs(entry - sl), 0.01), 1)
    return {
        "entry_level": entry,
        "sl_level": sl,
        "t1_level": t1,
        "t2_level": t2,
        "rr_t1": f"1:{rr1}",
        "rr_t2": f"1:{rr2}",
    }

def calc_cpr_pivots(prev_h: float, prev_l: float, prev_c: float) -> dict:
    p = (prev_h + prev_l + prev_c) / 3.0
    bc = (prev_h + prev_l) / 2.0
    tc = (p - bc) + p
    if tc < bc:
        tc, bc = bc, tc
    r1 = 2 * p - prev_l
    s1 = 2 * p - prev_h
    return {"P": p, "TC": tc, "BC": bc, "R1": r1, "S1": s1, "PDH": prev_h, "PDL": prev_l}


# ---------------------------------------------------------------------------
# Layer 1: Global Macro & National/International Event RSS
# ---------------------------------------------------------------------------
def fetch_global_macro() -> Tuple[dict, dict]:
    quotes = {}
    tickers = list(GLOBAL_SYMBOLS.values())
    try:
        batch = yf.download(tickers, period="5d", interval="1d", progress=False, auto_adjust=False, group_by="ticker", threads=True)
    except Exception:
        batch = None

    for name, ticker in GLOBAL_SYMBOLS.items():
        try:
            df = None
            if batch is not None and isinstance(batch.columns, pd.MultiIndex) and ticker in batch.columns.get_level_values(0):
                df = batch[ticker].dropna(how="all")
            else:
                df = yf.download(ticker, period="5d", interval="1d", progress=False, auto_adjust=False)
            if df is not None and len(df) >= 2:
                close = df["Close"].squeeze().dropna()
                if len(close) >= 2:
                    last_c = float(close.iloc[-1])
                    prev_c = float(close.iloc[-2])
                    pct = ((last_c - prev_c) / prev_c) * 100 if prev_c else 0.0
                    quotes[name] = {"price": round(last_c, 2), "pct": round(pct, 2)}
        except Exception:
            continue

    score = 0
    reasons = []
    for key, label, pos_thr, neg_thr, pos_pts, neg_pts in [
        ("SP500", "S&P", 0.3, -0.3, 12, -12),
        ("NASDAQ", "Nasdaq", 0.4, -0.4, 12, -12),
        ("NIKKEI", "Nikkei", 0.5, -0.5, 6, -6),
        ("HANGSENG", "HSI", 0.6, -0.6, 6, -6),
        ("DXY", "DXY", -0.2, 0.25, 10, -10),
        ("USDINR", "USD/INR", -0.2, 0.25, 8, -10),
        ("BRENT", "Brent", -1.5, 1.5, 10, -12),
        ("US10Y", "US10Y", -1.0, 1.5, 6, -8),
        ("BTC", "BTC", 2.0, -2.5, 6, -6),
        ("INDIA_VIX", "VIX", -3.0, 4.0, 8, -12),
    ]:
        if key not in quotes:
            continue
        p = quotes[key]["pct"]
        if key in {"DXY", "USDINR", "BRENT", "US10Y", "INDIA_VIX"}:
            if p <= pos_thr:
                score += pos_pts
            elif p >= neg_thr:
                score += neg_pts
        else:
            if p >= pos_thr:
                score += pos_pts
            elif p <= neg_thr:
                score += neg_pts
        if key in {"SP500", "NASDAQ", "DXY", "USDINR", "BRENT", "BTC", "INDIA_VIX"}:
            reasons.append(f"{label} {p:+.2f}%")

    bias = "RISK-ON" if score >= 20 else ("RISK-OFF" if score <= -20 else "NEUTRAL")
    return quotes, {"score": max(-100, min(100, score)), "label": bias, "reasons": reasons}


def fetch_geo_news() -> dict:
    headlines: List[str] = []
    seen = set()
    event_flags = set()
    tone_score = 0

    for src, url in NEWS_RSS_FEEDS:
        try:
            resp = requests.get(url, timeout=8, headers={"User-Agent": "SparrowRadar/2.0"})
            if not resp.ok:
                continue
            root = ET.fromstring(resp.content)
            for item in root.findall(".//item")[:8]:
                title = (item.findtext("title") or "").strip()
                if not title or title.lower() in seen:
                    continue
                seen.add(title.lower())
                low = title.lower()
                hit_off = any(w in low for w in RISK_OFF_WORDS)
                hit_on = any(w in low for w in RISK_ON_WORDS)
                if hit_off:
                    tone_score -= 1
                if hit_on:
                    tone_score += 1
                for tag, kws in EVENT_TAG_KEYWORDS.items():
                    if any(k in low for k in kws):
                        event_flags.add(tag)
                if hit_off or hit_on or len(headlines) < 6:
                    headlines.append(f"[{src}] {title[:120]}")
        except Exception:
            continue

    tone = "CAUTION" if tone_score <= -2 else ("SUPPORTIVE" if tone_score >= 2 else "NEUTRAL")
    return {
        "tone": tone,
        "tone_score": tone_score,
        "event_flags": sorted(event_flags),
        "headlines": headlines[:12],
    }




# ---------------------------------------------------------------------------
# Layer 1B: NSE Official Bulk & Block Deals
# ---------------------------------------------------------------------------
def fetch_nse_bulk_deals(limit: int = 25) -> List[dict]:
    """Fetches latest Bulk & Block deals directly from NSE India's public snapshot API."""
    deals: List[dict] = []
    sess = requests.Session()
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": "https://www.nseindia.com/market-data/bulk-deals",
    }
    try:
        # Warm up NSE session cookies
        sess.get("https://www.nseindia.com", headers=headers, timeout=8)
        resp = sess.get(
            "https://www.nseindia.com/api/snapshot-capital-market-largedeal",
            headers=headers,
            timeout=10,
        )
        if not resp.ok:
            log_line("BULK_WARN", f"NSE large-deal endpoint returned HTTP {resp.status_code}")
            return deals
        payload = resp.json() or {}
        for kind, key in [("BULK", "BULK_DEALS_DATA"), ("BLOCK", "BLOCK_DEALS_DATA")]:
            for row in (payload.get(key) or [])[:limit]:
                sym = str(row.get("symbol") or "").strip().upper()
                if not sym:
                    continue
                side = str(row.get("buySell") or row.get("buy_sell") or "").strip().upper()
                qty = row.get("qty") or row.get("quantity") or 0
                price = row.get("watp") or row.get("avgPrice") or row.get("price") or 0
                client = str(row.get("clientName") or row.get("client") or "").strip()
                dt = str(row.get("date") or datetime.date.today().isoformat()).strip()
                deals.append({
                    "type": kind,
                    "symbol": sym,
                    "side": side,
                    "client": client[:60],
                    "qty": int(float(str(qty).replace(",", "") or 0)),
                    "price": round(float(str(price).replace(",", "") or 0), 2),
                    "date": dt,
                })
        log_line("BULK", f"Fetched {len(deals)} NSE Bulk/Block deals")
    except Exception as exc:
        log_line("BULK_WARN", f"NSE bulk deals unavailable this cycle: {exc}")
    return deals[:limit]


# ---------------------------------------------------------------------------
# Layer 2: Optional Upstox Live Option Chain Hook (Index OI Walls & ±1 ΔOI)
# ---------------------------------------------------------------------------
def fetch_upstox_oi_context(instrument_key: str) -> Optional[dict]:
    if not UPSTOX_TOKEN or not instrument_key:
        return None
    headers = {"Authorization": f"Bearer {UPSTOX_TOKEN}", "Accept": "application/json"}
    try:
        r = requests.get(
            "https://api.upstox.com/v2/option/contract",
            params={"instrument_key": instrument_key},
            headers=headers,
            timeout=6,
        )
        expiries = sorted({c.get("expiry") for c in (r.json().get("data") or []) if c.get("expiry")})
        if not expiries:
            return None
        today = datetime.date.today().isoformat()
        exp = next((e for e in expiries if e >= today), expiries[0])
        cr = requests.get(
            "https://api.upstox.com/v2/option/chain",
            params={"instrument_key": instrument_key, "expiry_date": exp},
            headers=headers,
            timeout=8,
        )
        chain = cr.json().get("data") or []
        if not chain:
            return None
        spot = chain[0].get("underlying_spot_price") or 0
        ordered = sorted(chain, key=lambda x: x.get("strike_price", 0))
        atm_idx = min(range(len(ordered)), key=lambda i: abs(ordered[i].get("strike_price", 0) - spot))
        win3 = ordered[max(0, atm_idx - 1): atm_idx + 2]
        win11 = ordered[max(0, atm_idx - 5): atm_idx + 6]
        c_chg = sum(((x.get("call_options", {}).get("market_data", {}).get("oi", 0) or 0) - (x.get("call_options", {}).get("market_data", {}).get("prev_oi", 0) or 0)) for x in win3)
        p_chg = sum(((x.get("put_options", {}).get("market_data", {}).get("oi", 0) or 0) - (x.get("put_options", {}).get("market_data", {}).get("prev_oi", 0) or 0)) for x in win3)
        oi_res = max(win11, key=lambda x: x.get("call_options", {}).get("market_data", {}).get("oi", 0) or 0).get("strike_price")
        oi_sup = max(win11, key=lambda x: x.get("put_options", {}).get("market_data", {}).get("oi", 0) or 0).get("strike_price")
        return {"spot": spot, "expiry": exp, "oi_res": oi_res, "oi_sup": oi_sup, "intra_net": p_chg - c_chg}
    except Exception:
        return None



# ---------------------------------------------------------------------------
# Layer 2B: Lightweight Backend Fundamental Check (Cached per symbol per run)
# ---------------------------------------------------------------------------
_FUND_CACHE: Dict[str, dict] = {}

def fetch_fundamentals(ticker: str, cat: str) -> dict:
    """Runs lightweight fundamental quality check in the backend for equities/F&O."""
    if cat not in {"FNO", "EQUITY"} or not ticker.endswith(".NS"):
        return {"ok": True, "summary": ""}
    if ticker in _FUND_CACHE:
        return _FUND_CACHE[ticker]
    info_out = {"ok": True, "summary": "", "pe": None, "roe": None, "de": None}
    try:
        info = yf.Ticker(ticker).info or {}
        pe = info.get("trailingPE")
        roe = info.get("returnOnEquity")
        de = info.get("debtToEquity")
        info_out["pe"] = round(float(pe), 1) if isinstance(pe, (int, float)) else None
        info_out["roe"] = round(float(roe) * 100, 1) if isinstance(roe, (int, float)) else None
        info_out["de"] = round(float(de), 1) if isinstance(de, (int, float)) else None
        notes = []
        if info_out["roe"] is not None and info_out["roe"] >= 15:
            notes.append("strong ROE")
        if info_out["de"] is not None and info_out["de"] <= 80:
            notes.append("manageable debt")
        if info_out["pe"] is not None and 0 < info_out["pe"] <= 35:
            notes.append("reasonable valuation")
        info_out["summary"] = ", ".join(notes)
    except Exception:
        pass
    _FUND_CACHE[ticker] = info_out
    return info_out


# ---------------------------------------------------------------------------
# Layer 3: Zone + Trigger Evaluator (Zero Chop Spam)
# ---------------------------------------------------------------------------
def macro_conflict_check(direction: str, sector: str, quotes: dict, geo: dict) -> Tuple[bool, str]:
    brent = quotes.get("BRENT", {}).get("pct", 0.0)
    nasdaq = quotes.get("NASDAQ", {}).get("pct", 0.0)
    copper = quotes.get("COPPER", {}).get("pct", 0.0)
    dxy = quotes.get("DXY", {}).get("pct", 0.0)
    us10y = quotes.get("US10Y", {}).get("pct", 0.0)

    if direction == "BULLISH":
        if sector in {"PAINT", "TYRE", "OMC_OIL", "AVIATION", "CHEM"} and brent >= 1.5:
            return True, f"Brent Crude {brent:+.2f}% pressures {sector} margins"
        if sector == "IT" and nasdaq <= -1.2:
            return True, f"Nasdaq {nasdaq:+.2f}% headwind for IT"
        if sector == "METAL" and copper <= -1.5:
            return True, f"Copper {copper:+.2f}% headwind for Metals"
        if geo["tone"] == "CAUTION" and sector in {"BANK", "FIN", "BROAD", "REALTY"} and (dxy >= 0.5 or us10y >= 2.0):
            return True, f"Geo caution + macro tightening (DXY {dxy:+.2f}%, US10Y {us10y:+.2f}%)"
    elif direction == "BEARISH":
        if sector == "UPSTREAM_OIL" and brent >= 1.8:
            return True, f"Brent Crude {brent:+.2f}% supports upstream oil"
        if sector == "IT" and nasdaq >= 1.5:
            return True, f"Nasdaq {nasdaq:+.2f}% supports IT"
    return False, ""


def evaluate_frames(
    name: str,
    daily: Optional[pd.DataFrame],
    intra: Optional[pd.DataFrame],
    cat: str,
    sector: str,
    quotes: dict,
    geo: dict,
    upstox_key: str = "",
    blocked_list: Optional[List[dict]] = None,
) -> Optional[dict]:
    if daily is None or len(daily) < 2 or intra is None or len(intra) < 40:
        return None
    daily = daily.dropna(subset=["High", "Low", "Close"])
    intra = intra.dropna(subset=["High", "Low", "Close"])
    if len(daily) < 2 or len(intra) < 40:
        return None

    prev_h = float(daily["High"].iloc[-2])
    prev_l = float(daily["Low"].iloc[-2])
    prev_c = float(daily["Close"].iloc[-2])
    if prev_c <= 0:
        return None
    zones = calc_cpr_pivots(prev_h, prev_l, prev_c)

    oi_ctx = fetch_upstox_oi_context(upstox_key) if (upstox_key and "|" in upstox_key) else None
    if oi_ctx:
        if oi_ctx.get("oi_res"):
            zones["OI_RES"] = float(oi_ctx["oi_res"])
        if oi_ctx.get("oi_sup"):
            zones["OI_SUP"] = float(oi_ctx["oi_sup"])

    close = intra["Close"]
    ltp = float(close.iloc[-1])
    if ltp <= 0:
        return None
    e10 = float(calc_ema(close, 10).iloc[-1])
    e20 = float(calc_ema(close, 20).iloc[-1])
    e50 = float(calc_ema(close, 50).iloc[-1])
    rsi = calc_rsi(close, 14)
    adx = calc_adx(intra, 14)

    # 1. Chop Gate
    if adx is None or adx < MIN_ADX_TREND:
        return None

    # 2. Zone Proximity Gate
    near_zones = []
    for zname, zval in zones.items():
        dist_pct = abs(ltp - zval) / ltp * 100
        if dist_pct <= ZONE_TOLERANCE_PCT:
            near_zones.append((zname, zval, dist_pct))
    if not near_zones:
        return None
    near_zones.sort(key=lambda x: x[2])
    best_zone_name, best_zone_val, best_dist = near_zones[0]

    # 3. Directional Momentum & Volume Confirmation
    vol_ratio = 1.0
    if "Volume" in intra.columns:
        v = intra["Volume"].tail(20)
        v_avg = float(v.iloc[:-1].mean() or 0)
        if v_avg > 0:
            vol_ratio = float(v.iloc[-1] / v_avg)

    if e10 > e20 and ltp >= e20 and (rsi is not None and rsi >= 50):
        direction = "BULLISH"
    elif e10 < e20 and ltp <= e20 and (rsi is not None and rsi <= 50):
        direction = "BEARISH"
    else:
        return None

    # 4. Macro & Geopolitical Conflict Gate
    blocked, conflict_reason = macro_conflict_check(direction, sector, quotes, geo)
    if blocked:
        log_line("BLOCK", f"{name} ({direction}) blocked at Risk Gate — {conflict_reason}")
        if blocked_list is not None:
            blocked_list.append({
                "symbol": name.replace(".NS", ""),
                "category": cat,
                "sector": sector,
                "direction": direction,
                "ltp": round(ltp, 2),
                "zone": best_zone_name,
                "reason": conflict_reason,
                "ts": datetime.datetime.now().strftime("%H:%M"),
            })
        return None

    # 5. Conviction Score (0–100)
    score = 45
    reasons = [f"Near {best_zone_name} ({best_zone_val:.1f}, {best_dist:.2f}%)", f"5m ADX {adx:.1f}"]
    if (direction == "BULLISH" and e20 > e50) or (direction == "BEARISH" and e20 < e50):
        score += 15
        reasons.append("10/20/50 EMA aligned")
    if vol_ratio >= 1.3:
        score += 15
        reasons.append(f"Vol {vol_ratio:.1f}x")
    if oi_ctx:
        if (direction == "BULLISH" and oi_ctx["intra_net"] > 0) or (direction == "BEARISH" and oi_ctx["intra_net"] < 0):
            score += 15
            reasons.append(f"±1 ATM ΔOI aligned ({oi_ctx['intra_net']:+.0f})")
    if (direction == "BULLISH" and geo["tone"] == "SUPPORTIVE") or (direction == "BEARISH" and geo["tone"] == "CAUTION"):
        score += 10
        reasons.append(f"Geo tone {geo['tone']}")

    if score < MIN_CONVICTION_SCORE:
        return None

    fund = fetch_fundamentals(name, cat)
    if fund.get("summary"):
        score = min(100, score + 5)
        reasons.append(f"Fundamentals: {fund['summary']}")

    plain_parts = ["Trend & key level aligned"]
    if vol_ratio >= 1.3:
        plain_parts.append("strong participation")
    if oi_ctx and ((direction == "BULLISH" and oi_ctx["intra_net"] > 0) or (direction == "BEARISH" and oi_ctx["intra_net"] < 0)):
        plain_parts.append("options positioning supportive")
    if fund.get("summary"):
        plain_parts.append("solid fundamentals")
    if (direction == "BULLISH" and geo["tone"] == "SUPPORTIVE") or (direction == "BEARISH" and geo["tone"] == "CAUTION"):
        plain_parts.append("macro & news aligned")
    plain_reason = ", ".join(plain_parts[:3]).capitalize() + "."

    atr = calc_atr(intra, 14)
    levels = compute_trade_levels(direction, ltp, atr, zones)

    # Convert MCX commodity proxy USD prices to Indian ₹ equivalent (or use broker MCX ₹ when wired)
    display_ltp = round(ltp, 2)
    currency = "INR"
    price_unit = ""
    is_est_inr = False
    if cat == "COMMODITY" and name in MCX_UNIT_INFO:
        usdinr = float((quotes.get("USDINR") or {}).get("price") or 84.5)
        uinfo = MCX_UNIT_INFO[name]
        mult = usdinr * float(uinfo["mult"])
        display_ltp = round(ltp * mult, 2)
        levels["entry_level"] = round(levels["entry_level"] * mult, 2)
        levels["sl_level"] = round(levels["sl_level"] * mult, 2)
        levels["t1_level"] = round(levels["t1_level"] * mult, 2)
        levels["t2_level"] = round(levels["t2_level"] * mult, 2)
        best_zone_val = round(best_zone_val * mult, 2)
        e20 = round(e20 * mult, 2)
        price_unit = f"/{uinfo['unit']}"
        is_est_inr = True

    return {
        "symbol": name.replace(".NS", "").replace(".BO", ""),
        "category": cat,
        "sector": sector,
        "direction": direction,
        "ltp": display_ltp,
        "currency": currency,
        "unit": price_unit,
        "is_est_inr": is_est_inr,
        "entry_level": levels["entry_level"],
        "sl_level": levels["sl_level"],
        "t1_level": levels["t1_level"],
        "t2_level": levels["t2_level"],
        "rr_t1": levels["rr_t1"],
        "rr_t2": levels["rr_t2"],
        "zone": best_zone_name,
        "zone_val": round(best_zone_val, 2),
        "ema20": round(e20, 2),
        "rsi": round(rsi, 1) if rsi is not None else None,
        "adx": round(adx, 1),
        "vol_ratio": round(vol_ratio, 2),
        "fundamentals": fund,
        "score": min(100, score),
        "plain_reason": plain_reason,
        "reasons": reasons,
        "ts": datetime.datetime.now().strftime("%H:%M"),
    }


def _extract_ticker_df(batch: Optional[pd.DataFrame], ticker: str, single: bool = False) -> Optional[pd.DataFrame]:
    if batch is None or batch.empty:
        return None
    if single:
        df = batch.copy()
        if isinstance(df.columns, pd.MultiIndex):
            df.columns = df.columns.get_level_values(0)
        return df
    if isinstance(batch.columns, pd.MultiIndex) and ticker in batch.columns.get_level_values(0):
        return batch[ticker].copy()
    return None


def scan_chunked(
    items: List[Tuple[str, str, str, str, str]],
    quotes: dict,
    geo: dict,
    blocked_signals: List[dict],
) -> List[dict]:
    """Batch-downloads daily & 5m candles in chunks for speed across F&O and full NSE universes."""
    found: List[dict] = []
    for i in range(0, len(items), BATCH_SIZE):
        chunk = items[i: i + BATCH_SIZE]
        tickers = [c[1] for c in chunk]
        single = len(tickers) == 1
        try:
            d_batch = yf.download(tickers, period="10d", interval="1d", progress=False, auto_adjust=False, group_by="ticker", threads=True)
            i_batch = yf.download(tickers, period="7d", interval="5m", progress=False, auto_adjust=False, group_by="ticker", threads=True)
        except Exception as exc:
            log_line("BATCH_ERR", f"Chunk {i // BATCH_SIZE + 1}: {exc}")
            continue

        for name, ticker, cat, sector, upstox_key in chunk:
            try:
                ddf = _extract_ticker_df(d_batch, ticker, single=single)
                idf = _extract_ticker_df(i_batch, ticker, single=single)
                res = evaluate_frames(name, ddf, idf, cat, sector, quotes, geo, upstox_key, blocked_signals)
                if res:
                    found.append(res)
            except Exception:
                continue
    return found


# ---------------------------------------------------------------------------
# Main Scan Cycle
# ---------------------------------------------------------------------------
def run_scan_cycle(universe_mode: str = "fno") -> None:
    state = load_state()
    cap_label = f"{MAX_ALERTS_PER_DAY}" if MAX_ALERTS_PER_DAY > 0 else "UNLIMITED"
    log_line("SCAN", f"Starting cycle ({universe_mode.upper()}) | Alerts today: {state['alerts_sent']}/{cap_label}")

    quotes, macro_sum = fetch_global_macro()
    geo = fetch_geo_news()
    bulk_deals = fetch_nse_bulk_deals(25)
    ev_str = ", ".join(geo["event_flags"][:6]) if geo["event_flags"] else "none"
    log_line("MACRO", f"Bias: {macro_sum['label']} ({macro_sum['score']:+d}) | Geo: {geo['tone']} | Events: {ev_str}")

    eq_map = get_equity_universe(universe_mode)
    work_items: List[Tuple[str, str, str, str, str]] = []
    for nm, cfg in INDIA_INDEX_UNIVERSE.items():
        work_items.append((nm, cfg["yf"], cfg["cat"], cfg["sector"], cfg.get("upstox_key", "")))
    for nm, cfg in MCX_PROXIES_INR.items():
        work_items.append((nm, cfg["yf"], cfg["cat"], cfg["sector"], cfg.get("upstox_query", "")))
    for ticker, sector in eq_map.items():
        eq_cat = "EQUITY" if sector == "CASH_EQ" else "FNO"
        work_items.append((ticker, ticker, eq_cat, sector, ""))

    log_line("UNIVERSE", f"Scanning {len(work_items)} instruments in batches of {BATCH_SIZE}...")

    blocked_signals: List[dict] = []
    candidates = scan_chunked(work_items, quotes, geo, blocked_signals)
    candidates.sort(key=lambda x: x["score"], reverse=True)

    emitted = []
    now_ts = time.time()
    for c in candidates:
        if MAX_ALERTS_PER_DAY > 0 and state["alerts_sent"] >= MAX_ALERTS_PER_DAY:
            log_line("LIMIT", f"Daily cap ({MAX_ALERTS_PER_DAY}) reached — holding further alerts.")
            break
        last_ts = state["last_alert"].get(c["symbol"], 0)
        if (now_ts - last_ts) < COOLDOWN_MINUTES * 60:
            continue

        state["alerts_sent"] += 1
        state["last_alert"][c["symbol"]] = now_ts
        emitted.append(c)

        reason_str = " · ".join(c["reasons"])
        log_line("ALERT", f"{c['symbol']} [{c['category']}] {c['direction']} @ {c['ltp']} | Score {c['score']} | {reason_str}")

        tg_msg = (
            f"<b>Sparrow Signal #{state['alerts_sent']} [{c['category']}]</b>\n"
            f"<b>{c['symbol']}</b> — <b>{c['direction']}</b> @ ₹{c['ltp']}{c.get('unit','')}\n"
            f"• Entry Ref: <b>₹{c['entry_level']}</b> | SL: ₹{c['sl_level']}\n"
            f"• T1: ₹{c['t1_level']} ({c['rr_t1']}) | T2: ₹{c['t2_level']} ({c['rr_t2']})\n"
            f"• Conviction: <b>{c['score']}/100</b>\n"
            f"• Why: {c['plain_reason']}\n"
            f"<i>Analytical &amp; educational tool only — not SEBI-registered advice.</i>"
        )
        send_telegram(tg_msg)

    save_state(state)

    snapshot = {
        "updated_at": datetime.datetime.now().isoformat(),
        "universe_mode": universe_mode.upper(),
        "total_scanned": len(work_items),
        "alerts_today": state["alerts_sent"],
        "max_alerts_per_day": MAX_ALERTS_PER_DAY,  # 0 = unlimited
        "macro": macro_sum,
        "global_quotes": quotes,
        "geo_news": geo,
        "bulk_deals": bulk_deals,
        "active_signals": candidates[:100],
        "new_alerts": emitted,
        "blocked_signals": blocked_signals[:50],
    }
    JSON_OUT.write_text(json.dumps(snapshot, indent=2), encoding="utf-8")
    log_line("DONE", f"Cycle complete | Scanned: {len(work_items)} | Qualified: {len(candidates)} | New alerts: {len(emitted)} | Blocked: {len(blocked_signals)}")


def parse_universe_arg() -> str:
    for idx, arg in enumerate(sys.argv):
        if arg == "--universe" and idx + 1 < len(sys.argv):
            val = sys.argv[idx + 1].strip().lower()
            if val in {"liquid", "fno", "all"}:
                return val
    return os.getenv("SPARROW_UNIVERSE", "fno").strip().lower()


if __name__ == "__main__":
    once = "--once" in sys.argv
    mode = parse_universe_arg()
    cap_label = f"{MAX_ALERTS_PER_DAY}/day" if MAX_ALERTS_PER_DAY > 0 else "unlimited (quality-gated)"
    if once:
        run_scan_cycle(mode)
    else:
        log_line("START", f"Sparrow Radar v2 started | Universe: {mode.upper()} | Alerts: {cap_label} | Every {SCAN_INTERVAL_SEC}s")
        while True:
            try:
                run_scan_cycle(mode)
            except KeyboardInterrupt:
                log_line("STOP", "Stopped by user.")
                break
            except Exception as exc:
                log_line("ERROR", str(exc))
            time.sleep(SCAN_INTERVAL_SEC)