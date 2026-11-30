#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
analiza_btc_onchain.py - v10.0
Raport BTC + ETH: ETF flows, market volume proxy si corporate treasury.
Genereaza dashboard HTML, il publica pe GitHub Pages si trimite rezumat pe Discord.
SQLite local, creare automata, scrieri conditionale pentru microSD.
"""

import os
import re
import json
import base64
import shutil
import subprocess
import time
import sqlite3
import warnings
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from typing import Optional, Dict, List
from contextlib import contextmanager

warnings.filterwarnings("ignore")

import requests
import pandas as pd
import numpy as np

# ==================== CONFIGURARE ====================

WEBHOOK_URL = os.environ.get(
    "DISCORD_WEBHOOK",
    "https://discord.com/api/webhooks/1500631437617922259/pRZBNaTgyTC2JJw7Xc9mEl9j2RiuyywVB_nolWSrK9Wxfjdz6AyEamwZ6_Zm2c5Rumet"
).strip()

SEC_USER_AGENT = os.environ.get(
    "SEC_USER_AGENT", "CryptoResearchBot contact@example.com"
)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.environ.get(
    "CRYPTO_DB_PATH", os.path.join(BASE_DIR, "crypto_reports.sqlite3")
)
DEBUG = os.environ.get("DEBUG", "0") == "1"
BUCHAREST = ZoneInfo("Europe/Bucharest")

ETF_MAP = {
    "BTC": {
        "farside_url": "https://farside.co.uk/bitcoin-etf-flow-all-data/",
        "binance_symbol": "BTCUSDT",
        "cg_id": "bitcoin",
        "etfs": {
            "IBIT": "BlackRock", "FBTC": "Fidelity", "BITB": "Bitwise",
            "ARKB": "ARK/21Shares", "BTCO": "Invesco Galaxy",
            "HODL": "VanEck", "BRRR": "Valkyrie", "EZBC": "Franklin",
            "BTCW": "WisdomTree", "GBTC": "Grayscale", "BTC": "Grayscale Mini",
        },
    },
    "ETH": {
        "farside_url": "https://farside.co.uk/ethereum-etf-flow-all-data/",
        "binance_symbol": "ETHUSDT",
        "cg_id": "ethereum",
        "etfs": {
            "ETHE": "Grayscale", "ETH": "Grayscale Mini",
            "ETHA": "BlackRock", "ETHB": "BlackRock Staked",
            "ETHW": "Bitwise", "FETH": "Fidelity", "ETHV": "VanEck",
            "EZET": "Franklin", "TETH": "21Shares", "QETH": "Invesco",
        },
    },
}

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; CryptoResearchBot/9.0)",
    "Accept": "text/html,application/json,*/*",
}
SEC_HEADERS = {
    "User-Agent": SEC_USER_AGENT,
    "Accept": "application/json,text/html",
}
SESSION = requests.Session()
SESSION.headers.update(HEADERS)

RATE_LIMITS = {
    "farside": 3.0, "coingecko": 1.5, "binance": 0.3,
    "blockchain": 1.0, "sec": 0.4, "default": 1.0,
}
LAST_REQUEST = {}


# ==================== HTTP ====================

def _domain_key(url: str) -> str:
    u = url.lower()
    for key in RATE_LIMITS:
        if key in u:
            return key
    return "default"


def _get(url: str, params=None, headers=None, timeout=20, retries=3):
    domain = _domain_key(url)
    request_headers = headers or HEADERS

    for attempt in range(1, retries + 1):
        elapsed = time.time() - LAST_REQUEST.get(domain, 0)
        wait = RATE_LIMITS[domain] - elapsed
        if wait > 0:
            time.sleep(wait)
        LAST_REQUEST[domain] = time.time()

        try:
            response = SESSION.get(
                url, params=params, headers=request_headers, timeout=timeout
            )
            if response.status_code == 200:
                return response
            if response.status_code == 429:
                retry_after = response.headers.get("Retry-After", "")
                try:
                    delay = min(float(retry_after), 60)
                except (TypeError, ValueError):
                    delay = min(2 ** attempt, 30)
                time.sleep(delay)
                continue
            if response.status_code in (401, 403, 404):
                if DEBUG:
                    print(f"[HTTP] {response.status_code}: {url}")
                return None
            if response.status_code >= 500:
                time.sleep(min(attempt * 2, 10))
                continue
            if DEBUG:
                print(f"[HTTP] {response.status_code}: {url}")
        except requests.RequestException as exc:
            if DEBUG:
                print(f"[HTTP] {type(exc).__name__}: {exc}")
            if attempt < retries:
                time.sleep(min(attempt * 2, 10))
    return None


# ==================== SQLITE ====================

@contextmanager
def db_connect():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    try:
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA temp_store=MEMORY")
        conn.execute("PRAGMA cache_size=-2000")
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_database():
    os.makedirs(os.path.dirname(os.path.abspath(DB_PATH)), exist_ok=True)
    with db_connect() as conn:
        conn.execute("PRAGMA journal_mode=DELETE")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS etf_daily_flows (
                asset TEXT NOT NULL,
                flow_date TEXT NOT NULL,
                ticker TEXT NOT NULL,
                flow_musd REAL NOT NULL,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY(asset, flow_date, ticker)
            )
        """)
        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_etf_asset_date
            ON etf_daily_flows(asset, flow_date)
        """)
        conn.execute("PRAGMA user_version=1")


def save_etf_history(asset: str, rows: List[Dict]) -> int:
    if not rows:
        return 0
    changed = 0
    with db_connect() as conn:
        for row in rows:
            date_value = pd.to_datetime(row["date"], errors="coerce")
            if pd.isna(date_value):
                continue
            date_str = date_value.strftime("%Y-%m-%d")
            for ticker, value in row.get("flows", {}).items():
                value = round(float(value), 6)
                old = conn.execute(
                    """SELECT flow_musd FROM etf_daily_flows
                       WHERE asset=? AND flow_date=? AND ticker=?""",
                    (asset, date_str, ticker),
                ).fetchone()
                if old is not None and abs(float(old[0]) - value) < 0.000001:
                    continue
                conn.execute("""
                    INSERT INTO etf_daily_flows(asset,flow_date,ticker,flow_musd)
                    VALUES(?,?,?,?)
                    ON CONFLICT(asset,flow_date,ticker) DO UPDATE SET
                        flow_musd=excluded.flow_musd,
                        updated_at=CURRENT_TIMESTAMP
                """, (asset, date_str, ticker, value))
                changed += 1
    return changed


def load_etf_history(asset: str, days: int = 800) -> List[Dict]:
    with db_connect() as conn:
        rows = conn.execute("""
            SELECT flow_date,ticker,flow_musd
            FROM etf_daily_flows
            WHERE asset=? AND flow_date >= date('now', ?)
            ORDER BY flow_date,ticker
        """, (asset, f"-{int(days)} days")).fetchall()

    grouped = {}
    for date_str, ticker, value in rows:
        item = grouped.setdefault(
            date_str, {"date": pd.to_datetime(date_str), "flows": {}}
        )
        item["flows"][ticker] = float(value)

    result = []
    for item in grouped.values():
        item["total_net"] = round(sum(item["flows"].values()), 2)
        result.append(item)
    return result


# ==================== PRET ====================

def get_current_price(asset: str) -> Optional[float]:
    cfg = ETF_MAP[asset]
    response = _get(
        "https://api.binance.com/api/v3/ticker/price",
        params={"symbol": cfg["binance_symbol"]},
    )
    if response:
        try:
            return float(response.json()["price"])
        except (ValueError, KeyError, TypeError):
            pass

    pair = "XBTUSD" if asset == "BTC" else "ETHUSD"
    response = _get(
        "https://api.kraken.com/0/public/Ticker",
        params={"pair": pair},
    )
    if response:
        try:
            return float(list(response.json()["result"].values())[0]["c"][0])
        except (ValueError, KeyError, TypeError, IndexError):
            pass

    response = _get(
        "https://api.coingecko.com/api/v3/simple/price",
        params={"ids": cfg["cg_id"], "vs_currencies": "usd"},
    )
    if response:
        try:
            return float(response.json()[cfg["cg_id"]]["usd"])
        except (ValueError, KeyError, TypeError):
            pass
    return None


# ==================== ETF FLOWS ====================

def parse_flow_cell(cell) -> float:
    text = cell.get_text(strip=True)
    if not text or text.upper() in {"-", "—", "–", "N/A", "--"}:
        return 0.0

    negative = text.startswith("(") and text.endswith(")")
    if negative:
        text = text[1:-1].strip()

    red = False
    nodes = [cell] + cell.find_all(["span", "font", "b", "strong"])
    for node in nodes:
        style = (node.get("style") or "").replace(" ", "").lower()
        classes = " ".join(node.get("class") or []).lower()
        color = (node.get("color") or "").lower()
        if "color:red" in style or "negative" in classes or color == "red":
            red = True
            break

    has_minus = any(ch in text for ch in ("-", "−", "–"))
    text = (text.replace("−", "-").replace("–", "-")
            .replace("—", "").replace("$", "").replace("+", "").strip())

    suffix = ""
    if text and text[-1].upper() in ("K", "M"):
        suffix = text[-1].upper()
        text = text[:-1].strip()

    if "," in text and "." in text:
        text = text.replace(",", "")
    elif "," in text:
        if re.fullmatch(r"\d{1,3}(,\d{3})+", text):
            text = text.replace(",", "")
        else:
            text = text.replace(",", ".")

    try:
        value = float(text)
    except ValueError:
        match = re.search(r"\d+(?:\.\d+)?", text)
        if not match:
            return 0.0
        value = float(match.group())

    if negative or red or has_minus:
        value = -abs(value)
    if suffix == "K":
        value *= 1_000
    elif suffix == "M":
        value *= 1_000_000
    return value


def scrape_farside(asset: str) -> Optional[List[Dict]]:
    try:
        from bs4 import BeautifulSoup
    except ImportError:
        print("Lipseste beautifulsoup4: pip install beautifulsoup4")
        return None

    cfg = ETF_MAP[asset]
    response = _get(cfg["farside_url"], timeout=30)
    if not response:
        return None

    try:
        soup = BeautifulSoup(response.text, "lxml")
    except Exception:
        soup = BeautifulSoup(response.text, "html.parser")

    known = set(cfg["etfs"])
    best_table = None
    best_header = {}
    best_score = 0

    for table in soup.find_all("table"):
        rows = table.find_all("tr")
        for header_row in rows[:4]:
            cells = header_row.find_all(["th", "td"])
            columns = [c.get_text(" ", strip=True).upper() for c in cells]
            score = sum(1 for ticker in known if ticker in columns)
            if score > best_score:
                best_score = score
                best_table = table
                best_header = {i: col for i, col in enumerate(columns)}

    if best_table is None or best_score < 2:
        if DEBUG:
            print(f"[Farside] Nu am identificat tabelul {asset}.")
        return None

    date_col = next(
        (i for i, col in best_header.items()
         if col in {"DATE", "TIME", "TIME(UTC)"}), 0
    )
    etf_cols = {
        col: i for i, col in best_header.items() if col in known
    }
    missing = known - set(etf_cols)
    if missing:
        print(f"[Farside {asset}] Tickere lipsa: {', '.join(sorted(missing))}")

    parsed_rows = []
    for tr in best_table.find_all("tr")[1:]:
        cells = tr.find_all(["td", "th"])
        if date_col >= len(cells):
            continue
        date_value = pd.to_datetime(
            cells[date_col].get_text(" ", strip=True), errors="coerce"
        )
        if pd.isna(date_value):
            continue

        flows = {}
        for ticker, col_idx in etf_cols.items():
            if col_idx < len(cells):
                flows[ticker] = parse_flow_cell(cells[col_idx])

        parsed_rows.append({
            "date": date_value,
            "flows": flows,
            "total_net": round(sum(flows.values()), 2),
        })

    parsed_rows.sort(key=lambda row: row["date"])
    return parsed_rows or None


def yfinance_estimate(asset: str) -> Dict:
    try:
        import yfinance as yf
    except ImportError:
        return {"error": "yfinance lipsa", "source": "N/A", "rows": []}

    flows = {}
    errors = []
    last_date = None
    for ticker in ETF_MAP[asset]["etfs"]:
        try:
            hist = yf.Ticker(ticker).history(
                period="30d", interval="1d", auto_adjust=True
            )
            hist = hist.dropna(subset=["Close", "Volume"])
            if len(hist) < 3:
                errors.append(ticker)
                continue

            close_now = float(hist["Close"].iloc[-1])
            close_prev = float(hist["Close"].iloc[-2])
            volume = float(hist["Volume"].iloc[-1])
            avg_volume = float(hist["Volume"].tail(20).mean())
            ratio = volume / avg_volume if avg_volume > 0 else 1.0
            direction = 1 if close_now >= close_prev else -1
            estimated_musd = volume * close_now / 1_000_000
            flows[ticker] = round(
                direction * estimated_musd * min(ratio, 3) * 0.3, 2
            )
            last_date = str(hist.index[-1].date())
        except Exception:
            errors.append(ticker)

    if not flows:
        return {"error": "Nicio estimare disponibila", "source": "N/A", "rows": []}

    return {
        "date": last_date,
        "flows": flows,
        "total_net_musd": round(sum(flows.values()), 2),
        "source": "yfinance proxy - ESTIMARE, nu fluxuri reale",
        "method": "yfinance_proxy",
        "error": None,
        "rows": [],
        "all_rows_data": [],
        "n_positive": sum(v > 0 for v in flows.values()),
        "n_negative": sum(v < 0 for v in flows.values()),
    }


def summarize_flows(rows: List[Dict]) -> Dict:
    if not rows:
        return {"error": "Istoric ETF indisponibil"}

    # Folosim zilele calendaristice de raportare care au cel putin o valoare nenula.
    trading = [
        r for r in rows
        if any(abs(v) > 0.01 for v in r.get("flows", {}).values())
    ]
    if not trading:
        return {"error": "Nu exista sesiuni ETF cu fluxuri nenule"}

    latest_date = pd.to_datetime(trading[-1]["date"])
    periods = {
        "7d": trading[-7:],
        "30d": trading[-30:],
        "1y": [
            r for r in trading
            if pd.to_datetime(r["date"]) >= latest_date - timedelta(days=365)
        ],
    }

    output = {}
    for key, period_rows in periods.items():
        total = sum(sum(r["flows"].values()) for r in period_rows)
        aggregate = {}
        for row in period_rows:
            for ticker, value in row["flows"].items():
                aggregate[ticker] = aggregate.get(ticker, 0.0) + value

        buyers = sorted(
            [(ticker, value) for ticker, value in aggregate.items() if value > 0],
            key=lambda x: x[1], reverse=True
        )
        sellers = sorted(
            [(ticker, value) for ticker, value in aggregate.items() if value < 0],
            key=lambda x: x[1]
        )
        output[key] = {
            "total": round(total, 1),
            "sessions": len(period_rows),
            "buyer": buyers[0] if buyers else None,
            "seller": sellers[0] if sellers else None,
        }
    return output


def get_etf_flows(asset: str) -> Dict:
    rows = None
    for attempt in range(2):
        rows = scrape_farside(asset)
        if rows:
            break
        if attempt == 0:
            time.sleep(2)

    if rows:
        try:
            saved = save_etf_history(asset, rows)
            if DEBUG:
                print(f"[SQLite] {asset}: {saved} valori noi/modificate.")
        except sqlite3.Error as exc:
            print(f"[SQLite] Scriere esuata: {exc}")

        try:
            cached = load_etf_history(asset)
            if cached:
                rows = cached
        except sqlite3.Error as exc:
            print(f"[SQLite] Citire esuata: {exc}")

        active = [
            row for row in rows
            if any(abs(v) > 0.01 for v in row["flows"].values())
        ]
        if not active:
            return {
                "error": "Farside nu are fluxuri nenule pentru perioada recenta",
                "source": "Farside", "rows": rows,
                "all_rows_data": rows,
            }

        latest = active[-1]
        flows = latest["flows"]
        return {
            "date": pd.to_datetime(latest["date"]).strftime("%Y-%m-%d"),
            "flows": flows,
            "total_net_musd": round(sum(flows.values()), 2),
            "source": "Farside",
            "method": "direct",
            "error": None,
            "rows": rows,
            "all_rows_data": rows,
            "n_positive": sum(v > 0 for v in flows.values()),
            "n_negative": sum(v < 0 for v in flows.values()),
            "summary": summarize_flows(rows),
        }

    print(f"[ETF {asset}] Farside indisponibil; incerc istoricul local.")
    try:
        cached = load_etf_history(asset)
    except sqlite3.Error:
        cached = []

    if cached:
        active = [
            row for row in cached
            if any(abs(v) > 0.01 for v in row["flows"].values())
        ]
        if active:
            latest = active[-1]
            flows = latest["flows"]
            return {
                "date": pd.to_datetime(latest["date"]).strftime("%Y-%m-%d"),
                "flows": flows,
                "total_net_musd": round(sum(flows.values()), 2),
                "source": "Farside cache local",
                "method": "cache",
                "cached": True,
                "error": None,
                "rows": cached,
                "all_rows_data": cached,
                "n_positive": sum(v > 0 for v in flows.values()),
                "n_negative": sum(v < 0 for v in flows.values()),
                "summary": summarize_flows(cached),
            }

    print(f"[ETF {asset}] Fara cache; folosesc proxy yfinance.")
    return yfinance_estimate(asset)


# ==================== VOLUM / ON-CHAIN ====================

def get_market_activity(asset: str) -> Dict:
    result = {
        "volume_24h_usd": None,
        "volume_7d_change_pct": None,
        "tx_count_24h": None,
        "estimated_btc_sent": None,
        "source": [],
        "error": None,
        "signal": "DATE INDISPONIBILE",
    }

    cg_id = ETF_MAP[asset]["cg_id"]
    response = _get(
        f"https://api.coingecko.com/api/v3/coins/{cg_id}/market_chart",
        params={"vs_currency": "usd", "days": "14"},
    )

    if response:
        try:
            data = response.json()
            points = data.get("total_volumes", [])
            if len(points) >= 8:
                # Datele sunt timestamp + volum. Grupam pe zi UTC, nu presupunem
                # ca fiecare punct reprezinta o ora fixa.
                frame = pd.DataFrame(points, columns=["timestamp", "volume"])
                frame["date"] = pd.to_datetime(
                    frame["timestamp"], unit="ms", utc=True
                ).dt.date
                daily = frame.groupby("date")["volume"].last().sort_index()

                if len(daily) >= 8:
                    last7 = daily.iloc[-7:]
                    previous7 = daily.iloc[-14:-7]
                    avg_current = float(last7.mean())
                    avg_previous = float(previous7.mean()) if len(previous7) else 0
                    result["volume_24h_usd"] = float(daily.iloc[-1])
                    if avg_previous > 0:
                        result["volume_7d_change_pct"] = round(
                            (avg_current / avg_previous - 1) * 100, 1
                        )
                    result["source"].append("CoinGecko")
        except Exception as exc:
            if DEBUG:
                print(f"[CoinGecko volume] {exc}")

    if asset == "BTC":
        response = _get("https://blockchain.info/stats?format=json")
        if response:
            try:
                data = response.json()
                result["tx_count_24h"] = int(data.get("n_tx", 0)) or None
                sent = float(data.get("estimated_btc_sent", 0)) / 1e8
                result["estimated_btc_sent"] = sent if sent > 0 else None
                result["source"].append("Blockchain.info")
            except Exception as exc:
                if DEBUG:
                    print(f"[Blockchain.info] {exc}")

    change = result["volume_7d_change_pct"]
    if change is not None:
        if change > 15:
            result["signal"] = "VOLUM IN CRESTERE"
        elif change < -15:
            result["signal"] = "VOLUM IN SCADERE"
        else:
            result["signal"] = "VOLUM STABIL"

    if not result["source"]:
        result["error"] = "Surse indisponibile"
    return result


# ==================== CORPORATE TREASURY ====================

def sec_recent_8k(cik: str) -> List[Dict]:
    url = f"https://data.sec.gov/submissions/CIK{cik.zfill(10)}.json"
    response = _get(url, headers=SEC_HEADERS, timeout=20)
    if not response:
        return []
    try:
        recent = response.json().get("filings", {}).get("recent", {})
        forms = recent.get("form", [])
        dates = recent.get("filingDate", [])
        accessions = recent.get("accessionNumber", [])
        return [
            {"date": date, "accession": accession}
            for form, date, accession in zip(forms, dates, accessions)
            if form == "8-K"
        ][:10]
    except (ValueError, TypeError):
        return []


def sec_filing_text(cik: str, accession: str) -> str:
    accession_compact = accession.replace("-", "")
    base = (
        f"https://www.sec.gov/Archives/edgar/data/"
        f"{int(cik)}/{accession_compact}/"
    )
    response = _get(base + f"{accession}-index.htm", headers=SEC_HEADERS, timeout=20)
    if not response:
        return ""

    try:
        from bs4 import BeautifulSoup
        soup = BeautifulSoup(response.text, "html.parser")
        links = []
        for link in soup.find_all("a", href=True):
            href = link["href"]
            label = (link.get_text(" ", strip=True) + " " + href).lower()
            if href.lower().endswith((".htm", ".html")) and (
                "ex99" in label or "exhibit" in label or "8-k" in label
            ):
                if href.startswith("/"):
                    links.append("https://www.sec.gov" + href)
                else:
                    links.append(base + href)
        for url in links[:5]:
            doc = _get(url, headers=SEC_HEADERS, timeout=20)
            if doc and len(doc.text) > 500:
                text = BeautifulSoup(doc.text, "html.parser").get_text(" ", strip=True)
                if text:
                    return re.sub(r"\s+", " ", text)
        return soup.get_text(" ", strip=True)
    except ImportError:
        return re.sub(r"<[^>]+>", " ", response.text)


def extract_reported_holdings(text: str, asset: str) -> Optional[float]:
    """Extrage cantitati explicite din formularea de holdings din filing."""
    token = asset.upper()
    patterns = [
        rf"(?:holds?|holding|owned|owns|acquired|purchased|totaling|comprised of)\s+"
        rf"([\d,]+(?:\.\d+)?)\s*{token}\b",
        rf"([\d,]+(?:\.\d+)?)\s*{token}\s+(?:in its|as of|at)\b",
        rf"(?:holds?|holding|owned|owns|acquired|purchased|totaling)\s+"
        rf"([\d.]+)\s+million\s+{token}\b",
    ]
    candidates = []
    for pattern in patterns:
        for match in re.finditer(pattern, text, re.IGNORECASE):
            raw = match.group(1).replace(",", "")
            try:
                value = float(raw)
                if "million" in match.group(0).lower():
                    value *= 1_000_000
                if 100 < value < 100_000_000:
                    candidates.append(value)
            except ValueError:
                continue
    return max(candidates) if candidates else None


# === TREASURY LIVE START ===
# treasury v10.5
import json
import os
import re
import time
from datetime import date as _tr_date, datetime as _tr_datetime
from pathlib import Path
from typing import Dict, List, Optional

import requests

TR_BASE = Path(__file__).resolve().parent
TR_CACHE = TR_BASE / "treasury_cache.json"
TR_STALE_DAYS = 10
TR_MAX_FILINGS = 30

# Ultimele cifre verificate din raportarile oficiale. Sunt doar prag minim:
# orice raportare SEC mai noua le inlocuieste automat.
TR_SEED = {
    "BTC": {"holdings": 851305.0, "date": "2026-11-22"},
    "ETH": {"holdings": 6085564.0, "date": "2026-11-22"},
}

TR_CONFIG = {
    "BTC": {"company": "Strategy", "ticker": "MSTR",
            "cik": "0001050446", "cg_id": "bitcoin"},
    "ETH": {"company": "BitMine", "ticker": "BMNR",
            "cik": "0001829311", "cg_id": "ethereum"},
}

TR_MONTH_DATE = r"([A-Z][a-z]+ \d{1,2}, ?\d{4})"


def _tr_env(name: str) -> str:
    """Citeste din environment, apoi din .env de langa script."""
    value = os.environ.get(name, "").strip()
    if value:
        return value
    try:
        for line in (TR_BASE / ".env").read_text(encoding="utf-8-sig").splitlines():
            key, sep, raw = line.strip().partition("=")
            if sep and key.replace("export ", "").strip() == name:
                return raw.strip().strip("\"'")
    except OSError:
        pass
    return ""


def _tr_fetch(url: str, headers: Dict, params: Optional[Dict] = None):
    for attempt in range(3):
        try:
            response = requests.get(url, headers=headers, params=params, timeout=25)
            if response.status_code == 200:
                return response
            print(f"[Treasury] HTTP {response.status_code}: {url}")
            if response.status_code not in (429, 500, 502, 503, 504):
                return None
        except requests.RequestException as exc:
            print(f"[Treasury] {type(exc).__name__}: {url}")
        if attempt < 2:
            time.sleep(2 * (attempt + 1))
    return None


def _tr_sec(url: str):
    time.sleep(0.2)  # SEC limiteaza la 10 cereri/secunda
    return _tr_fetch(url, {"User-Agent": _tr_env("SEC_USER_AGENT"),
                           "Accept-Encoding": "gzip, deflate"})


def _tr_iso(text: str) -> Optional[str]:
    try:
        clean = text.replace(",", " ")
        return _tr_datetime.strptime(" ".join(clean.split()), "%B %d %Y").date().isoformat()
    except ValueError:
        return None


def _tr_text(html: str) -> str:
    from bs4 import BeautifulSoup
    text = BeautifulSoup(html, "html.parser").get_text(" ", strip=True)
    return re.sub(r"\s+", " ", text.replace("\xa0", " ")).strip()


def _tr_parse_mstr(html: str) -> List[Dict]:
    """Cauta tripletul: detineri, cost total (mld $), cost mediu ($).

    Lucreaza pe textul plat, deci nu depinde de structura tabelelor HTML.
    Tripletul e acceptat doar daca detineri x cost mediu = cost total (+/-2%).
    """
    text = _tr_text(html)
    if not re.search(r"Aggregate\s*BTC\s*Holdings", text, re.I):
        return []
    text = re.sub(r"\(\s*\d\s*\)", " ", text)  # note de subsol
    triple = re.compile(
        r"(?<![\d,.$])(\d{1,3}(?:,\d{3})+)\s+"
        r"\$\s*(\d+(?:\.\d+)?)(?:\s*billion)?\s+"
        r"\$\s*(\d{1,3}(?:,\d{3})+)"
    )
    found = []
    for match in triple.finditer(text):
        holdings, total_bn, average = (
            float(g.replace(",", "")) for g in match.groups()
        )
        if holdings < 100_000 or total_bn <= 0:
            continue
        if abs(holdings * average / 1e9 / total_bn - 1) >= 0.02:
            continue
        # Data corecta este ultimul "As of ..." dinaintea cifrei.
        dates = re.findall(r"As of\s+" + TR_MONTH_DATE,
                           text[:match.start()], re.I)
        as_of = _tr_iso(dates[-1]) if dates else None
        if as_of:
            found.append({"holdings": holdings, "date": as_of})
    return found


def _tr_parse_bmnr(html: str) -> List[Dict]:
    text = _tr_text(html)
    pattern = (r"As of " + TR_MONTH_DATE +
               r".{0,120}?crypto\s+holdings\s+(?:are\s+|were\s+)?"
               r"(?:comprised|consisting)\s+of\s+([\d,]{7,})\s*ETH\b")
    found = []
    for match in re.finditer(pattern, text, re.I):
        as_of = _tr_iso(match.group(1))
        if as_of:
            found.append({"holdings": float(match.group(2).replace(",", "")),
                          "date": as_of})
    return found


def _tr_from_sec(asset: str) -> Optional[Dict]:
    agent = _tr_env("SEC_USER_AGENT")
    if "@" not in agent or "example.com" in agent.lower():
        print("[Treasury] SEC_USER_AGENT lipsa/invalid in .env; sar peste SEC.")
        return None

    cik = TR_CONFIG[asset]["cik"]
    response = _tr_sec(f"https://data.sec.gov/submissions/CIK{cik}.json")
    if not response:
        return None
    try:
        recent = response.json()["filings"]["recent"]
        filings = [
            (acc, doc) for form, acc, doc in zip(
                recent["form"], recent["accessionNumber"], recent["primaryDocument"])
            if form in ("8-K", "8-K/A")
        ][:TR_MAX_FILINGS]
    except (ValueError, KeyError, TypeError):
        print("[Treasury] Raspuns SEC neasteptat.")
        return None

    parser = _tr_parse_mstr if asset == "BTC" else _tr_parse_bmnr
    for accession, primary in filings:  # de la cel mai nou la cel mai vechi
        base = (f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/"
                f"{accession.replace('-', '')}/")
        doc = _tr_sec(base + primary)
        hits = parser(doc.text) if doc else []
        if not hits:
            index = _tr_sec(base + "index.json")
            try:
                items = index.json()["directory"]["item"] if index else []
                names = [
                    i["name"] for i in items
                    if i["name"].lower().endswith((".htm", ".html"))
                    and i["name"] != primary
                    and "index" not in i["name"].lower()
                    and not re.fullmatch(r"R\d+\.htm", i["name"])
                ]
            except (ValueError, KeyError, TypeError):
                names = []
            for name in names[:6]:
                extra = _tr_sec(base + name)
                hits = parser(extra.text) if extra else []
                if hits:
                    break
        if hits:
            best = max(hits, key=lambda h: h["date"])
            return {**best, "source": "SEC EDGAR 8-K (v10.5)"}
    print(f"[Treasury] {asset}: nicio cifra gasita in {len(filings)} filing-uri 8-K.")
    return None


def _tr_coingecko_headers() -> Dict:
    headers = {"accept": "application/json"}
    key = _tr_env("COINGECKO_API_KEY")
    if key:
        headers["x-cg-demo-api-key"] = key
    return headers


def _tr_supply(asset: str) -> Optional[float]:
    response = _tr_fetch(
        "https://api.coingecko.com/api/v3/coins/markets",
        _tr_coingecko_headers(),
        {"vs_currency": "usd", "ids": TR_CONFIG[asset]["cg_id"]},
    )
    try:
        return float(response.json()[0]["circulating_supply"]) if response else None
    except (ValueError, KeyError, TypeError, IndexError):
        return None


def _tr_read_cache() -> Dict:
    try:
        return json.loads(TR_CACHE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def _tr_write_cache(data: Dict) -> None:
    try:
        temp = TR_CACHE.with_suffix(".tmp")
        temp.write_text(json.dumps(data, indent=2), encoding="utf-8")
        os.replace(temp, TR_CACHE)
    except OSError as exc:
        print(f"[Treasury] Nu pot scrie cache-ul: {exc}")


def _tr_age(iso_date: str) -> int:
    return (_tr_date.today() - _tr_date.fromisoformat(iso_date)).days


def get_treasury(asset: str, price: Optional[float] = None) -> Dict:
    cfg = TR_CONFIG[asset]
    cache = _tr_read_cache()
    cached = cache.get(asset)
    try:
        live = _tr_from_sec(asset)
    except Exception as exc:  # o eroare SEC nu trebuie sa opreasca raportul
        print(f"[Treasury] Eroare SEC {asset}: {type(exc).__name__}: {exc}")
        live = None

    # Baza: cea mai noua dintre valoarea verificata si cache.
    data = {**TR_SEED[asset],
            "source": "Raportare oficiala, valoare fixa verificata (nu live)"}
    try:
        if cached and cached["date"] > data["date"]:
            data = {"holdings": float(cached["holdings"]), "date": cached["date"],
                    "source": "Cache local SEC EDGAR"}
    except (KeyError, TypeError, ValueError):
        pass

    if live and live["date"] >= data["date"]:
        data = live
        cache[asset] = {"holdings": live["holdings"], "date": live["date"]}
        _tr_write_cache(cache)

    result = {
        "company": cfg["company"], "ticker": cfg["ticker"], "cik": cfg["cik"],
        "holdings": None, "holdings_value_musd": None, "pct_supply": None,
        "date": None, "source": "Indisponibil",
    }
    if data is None:
        return result

    result.update(data)
    if result["date"] and _tr_age(result["date"]) > TR_STALE_DAYS:
        result["source"] += f" - VECHI ({_tr_age(result['date'])} zile)"
    if price:
        result["holdings_value_musd"] = round(result["holdings"] * price / 1e6, 1)
    supply = _tr_supply(asset)
    if supply:
        result["pct_supply"] = round(result["holdings"] / supply * 100, 4)
    return result
# === TREASURY LIVE END ===


def get_circulating_supply(asset: str) -> Optional[float]:
    response = _get(
        f"https://api.coingecko.com/api/v3/coins/{ETF_MAP[asset]['cg_id']}",
        params={
            "localization": "false", "tickers": "false",
            "market_data": "true", "community_data": "false",
        },
    )
    if response:
        try:
            return float(response.json()["market_data"]["circulating_supply"])
        except (KeyError, TypeError, ValueError):
            pass
    return None


# ==================== RAPORT TEXT (consola) ====================

def fmt_money_m(value):
    return f"{value:+,.1f}M" if value is not None else "N/A"


def fmt_date(value):
    try:
        return pd.to_datetime(value).strftime("%d.%m.%Y")
    except Exception:
        return str(value or "N/A")


def build_report(asset: str, price, etf: Dict, activity: Dict, treasury: Dict) -> str:
    icon = "🟠" if asset == "BTC" else "🔷"
    now = datetime.now(BUCHAREST)
    lines = [
        f"{icon} RAPORT {asset} · ETF & ON-CHAIN",
        f"{now:%d.%m.%Y · %H:%M} Romania",
        "",
        "💰 PRET",
        f"{asset}  ${price:,.2f}" if price else f"{asset}  N/A",
        "",
        "📊 ETF FLOWS",
    ]

    if etf.get("error"):
        lines.append(f"Date indisponibile: {etf['error']}")
    else:
        lines.append(f"Ultima sesiune  {fmt_money_m(etf.get('total_net_musd'))}")
        lines.append(f"Data  {fmt_date(etf.get('date'))}")
        lines.append(
            f"Intrari / iesiri  {etf.get('n_positive', 0)} / {etf.get('n_negative', 0)} ETF-uri"
        )
        summary = etf.get("summary", {})
        if summary and not summary.get("error"):
            for key, label in (("7d", "7 zile"), ("30d", "30 zile"), ("1y", "1 an")):
                item = summary.get(key)
                if item:
                    lines.append(
                        f"{label}  {fmt_money_m(item['total'])}  ({item['sessions']} sesiuni)"
                    )

            lines.extend(["", "🏆 TOP ETF"])
            for key, label in (("30d", "30z"), ("1y", "1an")):
                item = summary.get(key, {})
                buyer = item.get("buyer")
                seller = item.get("seller")
                if buyer:
                    lines.append(
                        f"{label} intrari  {fmt_money_m(buyer[1])}  "
                        f"{ETF_MAP[asset]['etfs'].get(buyer[0], buyer[0])} ({buyer[0]})"
                    )
                if seller:
                    lines.append(
                        f"{label} iesiri  {fmt_money_m(seller[1])}  "
                        f"{ETF_MAP[asset]['etfs'].get(seller[0], seller[0])} ({seller[0]})"
                    )

    lines.extend(["", "⛓️ ON-CHAIN & MARKET ACTIVITY"])
    if activity.get("volume_24h_usd") is not None:
        lines.append(f"Volum 24h  ${activity['volume_24h_usd']/1e9:.2f}B")
    if activity.get("volume_7d_change_pct") is not None:
        lines.append(
            f"Trend volum  {activity['volume_7d_change_pct']:+.1f}%  "
            "(media 7z vs 7z precedente)"
        )
    if activity.get("tx_count_24h") is not None:
        lines.append(f"Tranzactii  {activity['tx_count_24h']:,}  24h")
    if activity.get("estimated_btc_sent") is not None:
        lines.append(
            f"BTC transferat  {activity['estimated_btc_sent']:,.0f}  estimare 24h"
        )
    lines.append(f"Activitate  {activity.get('signal', 'N/A')}")
    if activity.get("error"):
        lines.append(f"Nota  {activity['error']}")

    lines.extend([
        "",
        f"🏦 CORPORATE TREASURY · {treasury['company']} ({treasury['ticker']})",
    ])
    if treasury.get("holdings") is not None:
        lines.append(f"Holdings  {treasury['holdings']:,.0f} {asset}")
    if treasury.get("holdings_value_musd") is not None:
        lines.append(f"Valoare  ${treasury['holdings_value_musd']:,.1f}M")
    if treasury.get("pct_supply") is not None:
        lines.append(f"% Supply  {treasury['pct_supply']:.4f}%")
    lines.append(f"Sursa holdings  {treasury.get('source', 'N/A')}")
    lines.append(f"Data holdings  {fmt_date(treasury.get('date'))}")

    notes = []
    if "yfinance" in str(etf.get("source", "")).lower():
        notes.append("ETF flows sunt estimari yfinance, nu fluxuri reale.")
    if etf.get("cached"):
        notes.append("Farside indisponibil: s-a folosit cache local.")
    if treasury.get("source", "").startswith("FALLBACK"):
        notes.append("Treasury foloseste date statice, care pot fi depasite.")
    if notes:
        lines.extend(["", "🔎 DATA QUALITY"])
        lines.extend([f"• {note}" for note in notes])

    lines.extend(["", "ℹ️ Date educative. Nu constituie sfaturi financiare."])
    return "\n".join(lines)


# ==================== DASHBOARD (HTML) ====================

DASHBOARD_TEMPLATE = r"""<!DOCTYPE html>
<html lang="ro">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>Crypto Dashboard</title>
<link rel="icon" href="data:image/svg+xml,<svg xmlns=%22http://www.w3.org/2000/svg%22 viewBox=%220 0 100 100%22><text y=%22.9em%22 font-size=%2290%22>📊</text></svg>">
<style>
:root{--bg:#0b0f17;--card:#131a26;--card2:#1a2331;--bd:#223049;--tx:#e8edf5;--mut:#8a97ab;--pos:#22c55e;--neg:#ef4444;--acc:#f7931a;--warn:#f59e0b}
@media (prefers-color-scheme: light){:root{--bg:#f3f5f9;--card:#ffffff;--card2:#eef2f8;--bd:#dfe5ef;--tx:#101828;--mut:#5b6678}}
body[data-asset=ETH]{--acc:#627eea}
*{box-sizing:border-box}
html{-webkit-text-size-adjust:100%}
body{margin:0;background:var(--bg);color:var(--tx);font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Helvetica,Arial,sans-serif;
padding:env(safe-area-inset-top,0) env(safe-area-inset-right,0) env(safe-area-inset-bottom,0) env(safe-area-inset-left,0)}
.wrap{max-width:920px;margin:0 auto;padding:16px 14px 40px}
header{display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:14px}
h1{font-size:18px;margin:0;letter-spacing:.3px}
.upd{font-size:12px;color:var(--mut);text-align:right}
.tabs{display:flex;gap:8px;margin-bottom:14px}
.tab{flex:1;padding:11px;border-radius:12px;border:1px solid var(--bd);background:var(--card);color:var(--mut);font-weight:700;font-size:14px;cursor:pointer}
.tab.on{color:#fff;background:var(--acc);border-color:var(--acc)}
.card{background:var(--card);border:1px solid var(--bd);border-radius:16px;padding:16px;margin-bottom:12px}
.hero{display:flex;justify-content:space-between;align-items:flex-end;gap:10px;flex-wrap:wrap}
.lbl{font-size:11px;letter-spacing:.8px;color:var(--mut);text-transform:uppercase;font-weight:600}
.price{font-size:38px;font-weight:800;letter-spacing:-.5px;margin-top:4px}
.badge{font-size:11px;font-weight:700;padding:5px 10px;border-radius:999px;border:1px solid currentColor}
.badge.live{color:var(--pos)}.badge.warn{color:var(--warn)}.badge.bad{color:var(--neg)}
h2{font-size:13px;letter-spacing:.8px;text-transform:uppercase;color:var(--mut);margin:20px 2px 10px}
.g4{display:grid;grid-template-columns:repeat(2,1fr);gap:10px}
@media(min-width:700px){.g4{grid-template-columns:repeat(4,1fr)}}
.stat{background:var(--card);border:1px solid var(--bd);border-radius:16px;padding:14px}
.stat .val{font-size:26px;font-weight:800;margin:6px 0 4px;letter-spacing:-.3px}
.sub{font-size:12px;color:var(--mut)}
.pos{color:var(--pos)}.neg{color:var(--neg)}
svg.chart{width:100%;height:auto;display:block}
.bar-pos{fill:var(--pos)}.bar-neg{fill:var(--neg)}
.zero{stroke:var(--bd);stroke-width:1}
.cum{fill:none;stroke:var(--acc);stroke-width:2.5;stroke-linejoin:round}
.legend{display:flex;gap:14px;font-size:12px;color:var(--mut);margin-top:8px;flex-wrap:wrap}
.dot{display:inline-block;width:9px;height:9px;border-radius:3px;margin-right:5px}
table{width:100%;border-collapse:collapse;font-size:14px}
th{font-size:11px;letter-spacing:.7px;text-transform:uppercase;color:var(--mut);text-align:right;padding:6px 4px;font-weight:600}
th:first-child,td:first-child{text-align:left}
td{padding:10px 4px;border-top:1px solid var(--bd);text-align:right;font-variant-numeric:tabular-nums}
td small{display:block;color:var(--mut);font-size:11px}
.hrow{display:grid;grid-template-columns:78px 1fr 84px;align-items:center;gap:8px;padding:6px 0;font-size:13px}
.hrow .t{font-weight:700}
.track{height:10px;background:var(--card2);border-radius:6px;position:relative;overflow:hidden}
.fill{position:absolute;top:0;bottom:0;border-radius:6px}
.hrow .v{text-align:right;font-variant-numeric:tabular-nums}
.kv{display:flex;justify-content:space-between;gap:12px;padding:10px 0;border-top:1px solid var(--bd);font-size:14px}
.kv:first-child{border-top:0}
.kv span:first-child{color:var(--mut)}
.kv span:last-child{font-weight:600;text-align:right;font-variant-numeric:tabular-nums}
.note{background:var(--card2);border-left:3px solid var(--warn);border-radius:8px;padding:10px 12px;font-size:13px;margin-bottom:8px;color:var(--mut)}
footer{margin-top:22px;font-size:12px;color:var(--mut);text-align:center}
</style>
</head>
<body data-asset="BTC">
<div class="wrap">
  <header>
    <h1>📊 Crypto Dashboard</h1>
    <div class="upd" id="upd"></div>
  </header>
  <div class="tabs" id="tabs"></div>
  <div id="app"></div>
  <footer>Date educative. Nu constituie sfaturi financiare.</footer>
</div>
<script>
const D = __DATA__;
const $ = s => document.querySelector(s);
const esc = s => String(s ?? "").replace(/[&<>"]/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]));
const cls = v => v > 0 ? "pos" : v < 0 ? "neg" : "";
const usd = (m, dec = 1) => {
  if (m == null) return "N/A";
  const s = m > 0 ? "+" : m < 0 ? "-" : "";
  const a = Math.abs(m);
  if (a >= 1000) return `${s}$${(a / 1000).toFixed(2)}B`;
  return `${s}$${a.toLocaleString("en-US", {minimumFractionDigits: dec, maximumFractionDigits: dec})}M`;
};
const num = n => n == null ? "N/A" : Math.round(n).toLocaleString("en-US");
const dt = s => { if (!s) return "N/A"; const p = String(s).slice(0, 10).split("-"); return p.length === 3 ? `${p[2]}.${p[1]}.${p[0]}` : s; };

function dailyChart(daily) {
  if (!daily.length) return "<div class='sub'>Fara date.</div>";
  const W = 640, H = 220, p = 8, n = daily.length;
  const vals = daily.map(x => x.v);
  const mx = Math.max(0, ...vals), mn = Math.min(0, ...vals), rng = (mx - mn) || 1;
  const y = v => p + (mx - v) / rng * (H - 2 * p);
  const bw = (W - 2 * p) / n;
  const bars = daily.map((x, i) => {
    const y0 = y(0), y1 = y(x.v);
    return `<rect x="${(p + i * bw + 1).toFixed(1)}" y="${Math.min(y0, y1).toFixed(1)}" width="${(bw - 2).toFixed(1)}" height="${Math.max(1, Math.abs(y1 - y0)).toFixed(1)}" rx="2" class="${x.v >= 0 ? "bar-pos" : "bar-neg"}"><title>${dt(x.d)}: ${usd(x.v)}</title></rect>`;
  }).join("");
  return `<svg class="chart" viewBox="0 0 ${W} ${H}"><line class="zero" x1="0" x2="${W}" y1="${y(0)}" y2="${y(0)}"/>${bars}</svg>`;
}

function cumChart(daily) {
  if (daily.length < 2) return "";
  const W = 640, H = 160, p = 10;
  let c = 0; const cum = daily.map(x => (c += x.v));
  const mx = Math.max(0, ...cum), mn = Math.min(0, ...cum), rng = (mx - mn) || 1;
  const y = v => p + (mx - v) / rng * (H - 2 * p);
  const step = (W - 2 * p) / (cum.length - 1);
  const pts = cum.map((v, i) => `${(p + i * step).toFixed(1)},${y(v).toFixed(1)}`).join(" ");
  return `<svg class="chart" viewBox="0 0 ${W} ${H}"><line class="zero" x1="0" x2="${W}" y1="${y(0)}" y2="${y(0)}"/><polyline class="cum" points="${pts}"/></svg>`;
}

function etfBars(list) {
  if (!list.length) return "<div class='sub'>Fara date.</div>";
  const mx = Math.max(...list.map(x => Math.abs(x.v))) || 1;
  return list.map(x => {
    const w = Math.abs(x.v) / mx * 100;
    const col = x.v >= 0 ? "var(--pos)" : "var(--neg)";
    return `<div class="hrow"><div class="t" title="${esc(x.n)}">${esc(x.t)}</div>
      <div class="track"><div class="fill" style="left:0;width:${w.toFixed(1)}%;background:${col}"></div></div>
      <div class="v ${cls(x.v)}">${usd(x.v)}</div></div>`;
  }).join("");
}

function leaders(L) {
  const row = (label, k) => {
    const it = L[k] || {};
    const b = it.buyer, s = it.seller;
    return `<tr><td>${label}</td>
      <td class="pos">${b ? usd(b[1]) : "-"}<small>${b ? esc(b[0]) + " · " + esc(b[2]) : ""}</small></td>
      <td class="neg">${s ? usd(s[1]) : "-"}<small>${s ? esc(s[0]) + " · " + esc(s[2]) : ""}</small></td></tr>`;
  };
  return `<table><thead><tr><th>Perioada</th><th>Top inflows</th><th>Top outflows</th></tr></thead>
    <tbody>${row("30 zile", "30d")}${row("1 an", "1y")}</tbody></table>`;
}

const kv = (k, v) => `<div class="kv"><span>${k}</span><span>${v}</span></div>`;

function render(a) {
  const A = D.assets[a];
  document.body.dataset.asset = a;
  const badgeCls = A.badge.startsWith("LIVE") ? "live" : (A.badge.startsWith("NO") ? "bad" : "warn");
  let h = `<div class="card hero"><div><div class="lbl">${esc(A.name)} PRICE</div>
    <div class="price">${A.price != null ? "$" + A.price.toLocaleString("en-US", {minimumFractionDigits: 2, maximumFractionDigits: 2}) : "N/A"}</div></div>
    <span class="badge ${badgeCls}">${esc(A.badge)}</span></div>`;

  h += `<h2>📊 ETF Flows</h2>`;
  if (A.etf_error) {
    h += `<div class="card">Date indisponibile: ${esc(A.etf_error)}</div>`;
  } else {
    const S = A.session, P = A.periods;
    const card = (l, v, s) => `<div class="stat"><div class="lbl">${l}</div><div class="val ${cls(v)}">${usd(v, l === "Ultima sesiune" ? 0 : 1)}</div><div class="sub">${s}</div></div>`;
    h += `<div class="g4">
      ${card("Ultima sesiune", S.total, `${S.pos} inflows / ${S.neg} outflows<br>${dt(S.date)}`)}
      ${P["7d"] ? card("7 zile", P["7d"].total, P["7d"].sessions + " sesiuni") : ""}
      ${P["30d"] ? card("30 zile", P["30d"].total, P["30d"].sessions + " sesiuni") : ""}
      ${P["1y"] ? card("1 an", P["1y"].total, P["1y"].sessions + " sesiuni") : ""}
    </div>`;
    if (A.daily.length) {
      h += `<h2>Flux net zilnic · ultimele ${A.daily.length} sesiuni</h2><div class="card">${dailyChart(A.daily)}
        <div class="legend"><span><i class="dot" style="background:var(--pos)"></i>Inflow</span><span><i class="dot" style="background:var(--neg)"></i>Outflow</span></div></div>`;
      h += `<h2>Flux cumulat</h2><div class="card">${cumChart(A.daily)}
        <div class="legend"><span>Total perioada: <b class="${cls(A.daily.reduce((s, x) => s + x.v, 0))}">${usd(A.daily.reduce((s, x) => s + x.v, 0))}</b></span></div></div>`;
    }
    if (Object.keys(A.leaders).length) h += `<h2>🏆 ETF Leaders</h2><div class="card">${leaders(A.leaders)}</div>`;
    if (A.per_etf.length) h += `<h2>Pe ETF · ${dt(S.date)}</h2><div class="card">${etfBars(A.per_etf)}</div>`;
  }

  const V = A.activity;
  let act = "";
  if (V.vol24 != null) act += kv("Volume 24h", "$" + (V.vol24 / 1e9).toFixed(2) + "B");
  if (V.vol_change != null) act += kv("Trend volum (media 7z vs 7z)", `<span class="${cls(V.vol_change)}">${(V.vol_change > 0 ? "+" : "") + V.vol_change.toFixed(1)}%</span>`);
  if (V.tx != null) act += kv("Tranzactii 24h", num(V.tx));
  if (V.btc_sent != null) act += kv("BTC transferat (est.)", num(V.btc_sent) + " BTC");
  act += kv("Activitate", esc(V.signal));
  if (V.error) act += `<div class="sub">${esc(V.error)}</div>`;
  h += `<h2>⛓️ On-chain & Market Activity</h2><div class="card">${act}</div>`;

  const T = A.treasury;
  let tr = kv("Holdings", `${num(T.holdings)} ${A.asset}`);
  if (T.value_musd != null) tr += kv("Valoare", "$" + (T.value_musd / 1000).toFixed(2) + "B");
  if (T.pct_supply != null) tr += kv("% din supply", T.pct_supply.toFixed(4) + "%");
  tr += kv("Data", dt(T.date));
  tr += `<div class="sub" style="margin-top:8px">Sursa: ${esc(T.source)}</div>`;
  h += `<h2>🏦 Corporate Treasury · ${esc(T.company)} (${esc(T.ticker)})</h2><div class="card">${tr}</div>`;

  if (A.notes.length) h += `<h2>🔎 Data Quality</h2>` + A.notes.map(n => `<div class="note">${esc(n)}</div>`).join("");
  $("#app").innerHTML = h;
}

function init() {
  $("#upd").innerHTML = "Actualizat<br>" + esc(D.generated);
  const keys = Object.keys(D.assets);
  $("#tabs").innerHTML = keys.map(k => `<button class="tab" data-k="${k}">${k === "BTC" ? "🟠" : "🔷"} ${k}</button>`).join("");
  const show = k => {
    if (!D.assets[k]) k = keys[0];
    document.querySelectorAll(".tab").forEach(b => b.classList.toggle("on", b.dataset.k === k));
    render(k);
  };
  document.querySelectorAll(".tab").forEach(b => b.onclick = () => { location.hash = b.dataset.k; });
  window.addEventListener("hashchange", () => show(location.hash.slice(1)));
  show(location.hash.slice(1));
}
init();
</script>
</body>
</html>
"""


def _f(value, nd=2):
    try:
        return None if value is None else round(float(value), nd)
    except (TypeError, ValueError):
        return None


def build_asset_payload(result: Dict) -> Dict:
    asset = result["asset"]
    etf, activity, treasury = result["etf"], result["activity"], result["treasury"]
    names = ETF_MAP[asset]["etfs"]
    summary = etf.get("summary") or {}
    src = str(etf.get("source", "")).lower()

    if etf.get("error"):
        badge = "NO DATA"
    elif "yfinance" in src:
        badge = "ESTIMATE"
    elif etf.get("cached"):
        badge = "CACHED"
    else:
        badge = "LIVE DATA"

    rows = etf.get("rows") or []
    active = [
        r for r in rows if any(abs(v) > 0.01 for v in r.get("flows", {}).values())
    ][-30:]
    daily = [
        {"d": pd.to_datetime(r["date"]).strftime("%Y-%m-%d"),
         "v": round(sum(r["flows"].values()), 1)}
        for r in active
    ]

    per_etf = sorted(
        [{"t": t, "n": names.get(t, t), "v": round(float(v), 1)}
         for t, v in (etf.get("flows") or {}).items() if abs(v) > 0.01],
        key=lambda x: x["v"], reverse=True,
    )

    periods, leaders = {}, {}
    if summary and not summary.get("error"):
        for key in ("7d", "30d", "1y"):
            item = summary.get(key)
            if item:
                periods[key] = {"total": item["total"], "sessions": item["sessions"]}
        for key in ("30d", "1y"):
            item = summary.get(key) or {}
            entry = {}
            for side in ("buyer", "seller"):
                pair = item.get(side)
                if pair:
                    entry[side] = [pair[0], round(float(pair[1]), 1), names.get(pair[0], pair[0])]
            if entry:
                leaders[key] = entry

    notes = []
    if "yfinance" in src:
        notes.append("ETF flows sunt estimari, nu fluxuri reale.")
    if etf.get("cached"):
        notes.append("Farside indisponibil: date din cache local.")
    if str(treasury.get("source", "")).startswith("FALLBACK"):
        notes.append("Treasury foloseste valori statice, posibil depasite.")

    return {
        "asset": asset,
        "name": ASSET_NAMES.get(asset, asset),
        "price": _f(result["price"]),
        "badge": badge,
        "etf_error": etf.get("error"),
        "session": {
            "date": etf.get("date"),
            "total": _f(etf.get("total_net_musd"), 1),
            "pos": int(etf.get("n_positive", 0)),
            "neg": int(etf.get("n_negative", 0)),
        },
        "periods": periods,
        "leaders": leaders,
        "daily": daily,
        "per_etf": per_etf,
        "activity": {
            "vol24": _f(activity.get("volume_24h_usd"), 0),
            "vol_change": _f(activity.get("volume_7d_change_pct"), 1),
            "tx": activity.get("tx_count_24h"),
            "btc_sent": _f(activity.get("estimated_btc_sent"), 0),
            "signal": activity.get("signal", "N/A"),
            "error": activity.get("error"),
        },
        "treasury": {
            "company": treasury.get("company"),
            "ticker": treasury.get("ticker"),
            "holdings": _f(treasury.get("holdings"), 0),
            "value_musd": _f(treasury.get("holdings_value_musd"), 1),
            "pct_supply": _f(treasury.get("pct_supply"), 4),
            "date": treasury.get("date"),
            "source": treasury.get("source", "N/A"),
        },
        "notes": notes,
    }


ASSET_NAMES = {"BTC": "BITCOIN", "ETH": "ETHEREUM"}


def render_dashboard_html(results: List[Dict]) -> str:
    payload = {
        "generated": datetime.now(BUCHAREST).strftime("%d.%m.%Y %H:%M"),
        "assets": {r["asset"]: build_asset_payload(r) for r in results},
    }
    data = json.dumps(payload, ensure_ascii=False, default=str).replace("</", "<\\/")
    return DASHBOARD_TEMPLATE.replace("__DATA__", data)


def save_dashboard_local(html: str) -> Optional[str]:
    path = os.path.join(BASE_DIR, "dashboard.html")
    try:
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(html)
        return path
    except OSError as exc:
        print(f"[Dashboard] Scriere locala esuata: {exc}")
        return None


def publish_github(html: str) -> Optional[str]:
    """Urca dashboard-ul pe GitHub Pages prin API (nu are nevoie de git pe Pi)."""
    token = os.environ.get("GITHUB_TOKEN", "").strip()
    repo = os.environ.get("GITHUB_REPO", "").strip()  # ex: utilizator/crypto-dashboard
    if not token or not repo or "/" not in repo:
        print("[GitHub] Lipsesc GITHUB_TOKEN / GITHUB_REPO; omit publicarea.")
        return None

    branch = os.environ.get("GITHUB_BRANCH", "main")
    file_path = os.environ.get("GITHUB_FILE", "index.html")
    api = f"https://api.github.com/repos/{repo}/contents/{file_path}"
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "User-Agent": "CryptoResearchBot",
        "X-GitHub-Api-Version": "2022-11-28",
    }

    sha = None
    existing = _get(api, params={"ref": branch}, headers=headers, timeout=20)
    if existing:
        try:
            sha = existing.json().get("sha")
        except ValueError:
            pass

    body = {
        "message": f"Update dashboard {datetime.now(BUCHAREST):%Y-%m-%d %H:%M}",
        "content": base64.b64encode(html.encode("utf-8")).decode("ascii"),
        "branch": branch,
    }
    if sha:
        body["sha"] = sha

    try:
        response = SESSION.put(api, json=body, headers=headers, timeout=30)
    except requests.RequestException as exc:
        print(f"[GitHub] Eroare: {type(exc).__name__}")
        return None

    if response.status_code not in (200, 201):
        print(f"[GitHub] Eroare HTTP {response.status_code}.")
        if DEBUG:
            print(response.text[:500])
        return None

    owner, name = repo.split("/", 1)
    default_url = (
        f"https://{owner}.github.io/"
        if name.lower() == f"{owner.lower()}.github.io"
        else f"https://{owner}.github.io/{name}/"
    )
    url = os.environ.get("DASHBOARD_URL", "").strip() or default_url
    print(f"[GitHub] Dashboard publicat: {url}")
    return url


def _pages_url(remote: str) -> Optional[str]:
    override = os.environ.get("DASHBOARD_URL", "").strip()
    if override:
        return override
    match = re.search(r"github\.com[:/]([^/]+)/(.+?)(?:\.git)?/?$", remote)
    if not match:
        return None
    owner, name = match.group(1), match.group(2)
    if name.lower() == f"{owner.lower()}.github.io":
        return f"https://{owner}.github.io/"
    return f"https://{owner}.github.io/{name}/"


def _git(args: List[str], cwd: Optional[str] = None, timeout: int = 90):
    env = dict(os.environ)
    env["GIT_TERMINAL_PROMPT"] = "0"
    env.setdefault(
        "GIT_SSH_COMMAND",
        "ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new",
    )
    return subprocess.run(
        ["git"] + args, cwd=cwd, env=env, timeout=timeout,
        capture_output=True, text=True,
    )


def publish_git(html: str) -> Optional[str]:
    """Publica dashboard-ul pe GitHub Pages prin git peste SSH."""
    if shutil.which("git") is None:
        print("[Git] git nu este instalat; omit publicarea.")
        return None

    remote = os.environ.get("GIT_REMOTE", "git@github.com:petruvlad123/Dashbord-.git")
    branch = os.environ.get("GITHUB_BRANCH", "main")
    repo_dir = os.environ.get(
        "GIT_DASHBOARD_DIR", os.path.join(BASE_DIR, "dashboard_repo")
    )
    file_name = os.environ.get("GITHUB_FILE", "index.html")

    try:
        if not os.path.isdir(os.path.join(repo_dir, ".git")):
            if os.path.exists(repo_dir):
                shutil.rmtree(repo_dir)
            result = _git(["clone", "--branch", branch, remote, repo_dir], timeout=180)
            if result.returncode != 0:
                print(f"[Git] Clone esuat: {result.stderr.strip()[:300]}")
                return None
        else:
            result = _git(["fetch", "origin", branch], cwd=repo_dir)
            if result.returncode != 0:
                print(f"[Git] Fetch esuat: {result.stderr.strip()[:300]}")
                return None
            _git(["reset", "--hard", f"origin/{branch}"], cwd=repo_dir)

        with open(os.path.join(repo_dir, file_name), "w", encoding="utf-8") as fh:
            fh.write(html)
        # Pages: fara procesare Jekyll
        open(os.path.join(repo_dir, ".nojekyll"), "a").close()

        _git(["add", file_name, ".nojekyll"], cwd=repo_dir)
        if _git(["diff", "--cached", "--quiet"], cwd=repo_dir).returncode == 0:
            print("[Git] Nicio schimbare de publicat.")
            return _pages_url(remote)

        message = f"Update dashboard {datetime.now(BUCHAREST):%Y-%m-%d %H:%M}"
        result = _git(
            ["-c", "user.name=CryptoReportBot",
             "-c", "user.email=bot@users.noreply.github.com",
             "commit", "-m", message],
            cwd=repo_dir,
        )
        if result.returncode != 0:
            print(f"[Git] Commit esuat: {result.stderr.strip()[:300]}")
            return None

        result = _git(["push", "origin", branch], cwd=repo_dir, timeout=120)
        if result.returncode != 0:
            print(f"[Git] Push esuat: {result.stderr.strip()[:300]}")
            return None
    except (OSError, subprocess.SubprocessError) as exc:
        print(f"[Git] Eroare: {type(exc).__name__}: {exc}")
        return None

    url = _pages_url(remote)
    print(f"[Git] Dashboard publicat: {url or 'OK'}")
    return url


def publish_dashboard(html: str) -> Optional[str]:
    """Git/SSH mai intai; daca esueaza si exista token, API-ul GitHub."""
    url = publish_git(html)
    if url:
        return url
    if os.environ.get("GITHUB_TOKEN") and os.environ.get("GITHUB_REPO"):
        return publish_github(html)
    return None


# ==================== DISCORD (rezumat scurt + link) ====================

def fmt_usd_m(value, dec=1):
    if value is None:
        return "N/A"
    sign = "+" if value > 0 else ("-" if value < 0 else "")
    a = abs(value)
    if a >= 1000:
        return f"{sign}${a / 1000:.2f}B"
    return f"{sign}${a:,.{dec}f}M"


def build_summary_embed(results: List[Dict], dashboard_url: Optional[str]) -> Dict:
    now = datetime.now(BUCHAREST)
    fields = []
    first_flow = None

    for r in results:
        asset, price = r["asset"], r["price"]
        etf, activity = r["etf"], r["activity"]
        icon = "🟠" if asset == "BTC" else "🔷"
        if first_flow is None:
            first_flow = etf.get("total_net_musd")

        lines = []
        if etf.get("error"):
            lines.append(f"ETF: {etf['error']}")
        else:
            summary = etf.get("summary") or {}
            dot = "🟢" if (etf.get("total_net_musd") or 0) >= 0 else "🔴"
            lines.append(
                f"{dot} Ultima sesiune: **{fmt_usd_m(etf.get('total_net_musd'), 0)}** "
                f"({fmt_date(etf.get('date'))})"
            )
            parts = []
            for key, label in (("7d", "7z"), ("30d", "30z"), ("1y", "1an")):
                item = summary.get(key) if summary and not summary.get("error") else None
                if item:
                    parts.append(f"{label} {fmt_usd_m(item['total'])}")
            if parts:
                lines.append(" · ".join(parts))
        if activity.get("volume_7d_change_pct") is not None:
            lines.append(
                f"Volum trend: {activity['volume_7d_change_pct']:+.1f}% · "
                f"{activity.get('signal', '')}"
            )
        fields.append({
            "name": f"{icon} {asset}  ·  ${price:,.0f}" if price else f"{icon} {asset}",
            "value": "\n".join(lines)[:1024],
            "inline": False,
        })

    description = f"{now:%d.%m.%Y · %H:%M} Romania"
    if dashboard_url:
        description += f"\n\n**[📈 Deschide dashboard-ul complet]({dashboard_url})**"

    embed = {
        "title": "📊 Crypto Market Report",
        "description": description,
        "color": _money_color(first_flow),
        "fields": fields,
        "footer": {"text": "Educational data, not financial advice"},
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    if dashboard_url:
        embed["url"] = dashboard_url
    return embed


def _money_color(value):
    if value is None:
        return 0x5865F2
    if value > 0:
        return 0x2ECC71
    if value < 0:
        return 0xE74C3C
    return 0x5865F2


def send_discord_summary(results: List[Dict], dashboard_url: Optional[str]):
    if not WEBHOOK_URL:
        print("[Discord] Webhook neconfigurat; omit trimiterea.")
        return
    payload = {"embeds": [build_summary_embed(results, dashboard_url)]}
    try:
        response = SESSION.post(WEBHOOK_URL, json=payload, timeout=15)
        if response.status_code in (200, 204):
            print("[Discord] Rezumat trimis.")
        else:
            print(f"[Discord] Eroare HTTP {response.status_code}.")
            if DEBUG:
                print(response.text[:500])
    except requests.RequestException as exc:
        print(f"[Discord] Eroare: {type(exc).__name__}")


# ==================== EXECUTIE ====================

def run_report(asset: str) -> Dict:
    asset = asset.upper()
    if asset not in ETF_MAP:
        raise ValueError(f"Asset nesuportat: {asset}")

    print(f"\n{'=' * 58}")
    print(f"  RAPORT {asset}")
    print(f"{'=' * 58}")
    started = time.time()

    print("[1/4] Pret...")
    price = get_current_price(asset)
    print(f"      ${price:,.2f}" if price else "      N/A")

    print("[2/4] ETF flows...")
    etf = get_etf_flows(asset)
    print(f"      {etf.get('source', 'N/A')}")

    print("[3/4] Market activity...")
    activity = get_market_activity(asset)
    print(f"      {activity.get('signal', 'N/A')}")

    print("[4/4] Corporate treasury...")
    treasury = get_treasury(asset, price)
    supply = get_circulating_supply(asset)
    if supply and treasury.get("holdings"):
        treasury["pct_supply"] = round(
            treasury["holdings"] / supply * 100, 4
        )
    print(f"      {treasury.get('company')}")

    print("\n" + build_report(asset, price, etf, activity, treasury) + "\n")
    print(f"Durata {asset}: {time.time() - started:.1f}s")

    return {
        "asset": asset, "price": price, "etf": etf,
        "activity": activity, "treasury": treasury,
    }


def main():
    try:
        init_database()
        print(f"[SQLite] {DB_PATH}")
    except sqlite3.Error as exc:
        print(f"[SQLite] Baza indisponibila: {exc}")
        print("[SQLite] Raportul nu poate continua fara initializarea bazei.")
        return

    results = []
    for index, asset in enumerate(("BTC", "ETH")):
        if index:
            time.sleep(3)
        results.append(run_report(asset))

    print("\n[Dashboard] Generez pagina...")
    html = render_dashboard_html(results)
    local = save_dashboard_local(html)
    if local:
        print(f"[Dashboard] Salvat local: {local}")
    url = publish_dashboard(html)

    send_discord_summary(results, url)


if __name__ == "__main__":
    main()
