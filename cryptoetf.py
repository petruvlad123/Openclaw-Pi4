#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
analiza_btc_onchain.py - v9.1
Raport BTC + ETH: ETF flows, market volume proxy si corporate treasury.
SQLite local, creare automata, scrieri conditionale pentru microSD.
"""

import os
import re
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


def get_treasury(asset: str, price: Optional[float]) -> Dict:
    config = {
        "BTC": {"company": "Strategy", "ticker": "MSTR", "cik": "0001050446"},
        "ETH": {"company": "BitMine", "ticker": "BMNR", "cik": "0001829311"},
    }[asset]
    result = {
        **config, "holdings": None, "holdings_value_musd": None,
        "pct_supply": None, "date": None, "source": "N/A",
    }

    # Incercam mai intai filing-urile SEC recente. Parsingul automat este
    # conservator: nu afisam o cantitate daca nu gasim o formulare explicita.
    for filing in sec_recent_8k(config["cik"])[:5]:
        filing_text = sec_filing_text(config["cik"], filing["accession"])
        if not filing_text:
            continue
        holdings = extract_reported_holdings(filing_text, asset)
        if holdings:
            result["holdings"] = holdings
            result["date"] = filing["date"]
            result["source"] = "SEC EDGAR 8-K (extractie automata; verificati filing-ul)"
            break

    # Fallback-urile sunt valori statice; nu trebuie confundate cu o valoare live.
    if result["holdings"] is None:
        fallback = {
            "BTC": {"holdings": 553555, "date": "2026-04-07"},
            "ETH": {"holdings": 5078386, "date": "2026-04-26"},
        }[asset]
        result["holdings"] = float(fallback["holdings"])
        result["date"] = fallback["date"]
        result["source"] = "FALLBACK STATIC - verificati data"

    if price and result["holdings"]:
        result["holdings_value_musd"] = round(
            result["holdings"] * price / 1_000_000, 1
        )
    return result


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


# ==================== DISCORD EMBED ====================

ASSET_NAMES = {"BTC": "BITCOIN", "ETH": "ETHEREUM"}
SPACER = {"name": "\u200b", "value": "\u200b", "inline": True}


def _usd(value, dec=1):
    """Valoare in milioane USD -> $389M / $3.20B, cu semn."""
    if value is None:
        return "N/A"
    sign = "+" if value > 0 else ("-" if value < 0 else "")
    a = abs(value)
    if a >= 1000:
        return f"{sign}${a / 1000:.2f}B"
    return f"{sign}${a:,.{dec}f}M"


def _diff(text):
    """Bloc diff: + = verde, - = rosu (functioneaza si pe mobil)."""
    prefix = "" if text[:1] in "+-" else " "
    return f"```diff\n{prefix}{text}\n```"


def _kv(pairs, width=32):
    """Tabel eticheta ... valoare, aliniat, in bloc monospace."""
    lines = []
    for key, val in pairs:
        gap = max(1, width - len(key) - len(val))
        lines.append(f"{key}{' ' * gap}{val}")
    return "```\n" + "\n".join(lines) + "\n```"


def _leaders_block(asset, summary):
    rows = [f"{'PERIOADA':<9}{'INFLOWS':>10}{'OUTFLOWS':>11}"]
    for key, label in (("30d", "30 zile"), ("1y", "1 an")):
        item = summary.get(key) or {}
        buyer, seller = item.get("buyer"), item.get("seller")
        b_val = _usd(buyer[1]) if buyer else "-"
        s_val = _usd(seller[1]) if seller else "-"
        b_tk = buyer[0] if buyer else ""
        s_tk = seller[0] if seller else ""
        rows.append(f"{label:<9}{b_val:>10}{s_val:>11}")
        rows.append(f"{'':<9}{b_tk:>10}{s_tk:>11}")
    return "```\n" + "\n".join(rows) + "\n```"


def _money_color(value):
    if value is None:
        return 0x5865F2
    if value > 0:
        return 0x2ECC71
    if value < 0:
        return 0xE74C3C
    return 0x5865F2


def build_embed(asset: str, price, etf: Dict, activity: Dict, treasury: Dict) -> Dict:
    icon = "🟠" if asset == "BTC" else "🔷"
    name = ASSET_NAMES.get(asset, asset)
    now = datetime.now(BUCHAREST)

    # Status badge
    src = str(etf.get("source", "")).lower()
    if etf.get("error"):
        badge = "🔴 NO DATA"
    elif "yfinance" in src:
        badge = "🟡 ESTIMATE"
    elif etf.get("cached"):
        badge = "🟡 CACHED"
    else:
        badge = "🟢 LIVE DATA"

    price_txt = f"${price:,.2f}" if price else "N/A"
    description = (
        f"{badge}  ·  {now:%d.%m.%Y · %H:%M} Romania\n\n"
        f"**{name} PRICE**\n## {price_txt}"
    )

    fields = []

    # ---------- ETF FLOWS ----------
    if etf.get("error"):
        fields.append({
            "name": "📊 ETF FLOWS",
            "value": f"Date indisponibile: {etf['error']}"[:1024],
            "inline": False,
        })
    else:
        summary = etf.get("summary") or {}
        pos, neg = etf.get("n_positive", 0), etf.get("n_negative", 0)
        fields.append({
            "name": "📊 ETF FLOWS",
            "value": f"Sesiune {fmt_date(etf.get('date'))}",
            "inline": False,
        })

        last = etf.get("total_net_musd")
        fields.append({
            "name": "ULTIMA SESIUNE",
            "value": _diff(_usd(last, 0)) + f"{pos} inflows / {neg} outflows",
            "inline": True,
        })
        item7 = summary.get("7d") if summary and not summary.get("error") else None
        fields.append({
            "name": "7 ZILE",
            "value": (_diff(_usd(item7["total"])) + f"{item7['sessions']} sesiuni")
            if item7 else "N/A",
            "inline": True,
        })
        fields.append(SPACER)

        if summary and not summary.get("error"):
            for key, label in (("30d", "30 ZILE"), ("1y", "1 AN")):
                item = summary.get(key)
                fields.append({
                    "name": label,
                    "value": (_diff(_usd(item["total"])) + f"{item['sessions']} sesiuni")
                    if item else "N/A",
                    "inline": True,
                })
            fields.append(SPACER)

            fields.append({
                "name": "🏆 ETF LEADERS",
                "value": _leaders_block(asset, summary)[:1024],
                "inline": False,
            })

    # ---------- ON-CHAIN & MARKET ACTIVITY ----------
    pairs = []
    if activity.get("volume_24h_usd") is not None:
        pairs.append(("Volume 24h", f"${activity['volume_24h_usd'] / 1e9:.2f}B"))
    if activity.get("volume_7d_change_pct") is not None:
        pairs.append(("Trend volum (7z)", f"{activity['volume_7d_change_pct']:+.1f}%"))
    if activity.get("tx_count_24h") is not None:
        pairs.append(("Tranzactii 24h", f"{activity['tx_count_24h']:,}"))
    if activity.get("estimated_btc_sent") is not None:
        pairs.append(("BTC transferat", f"{activity['estimated_btc_sent']:,.0f} BTC"))
    pairs.append(("Activitate", str(activity.get("signal", "N/A"))))

    value = _kv(pairs)
    if activity.get("error"):
        value += f"\n_{activity['error']}_"
    fields.append({
        "name": "⛓️ ON-CHAIN & MARKET ACTIVITY",
        "value": value[:1024],
        "inline": False,
    })

    # ---------- CORPORATE TREASURY ----------
    t_pairs = []
    if treasury.get("holdings") is not None:
        t_pairs.append(("Holdings", f"{treasury['holdings']:,.0f} {asset}"))
    if treasury.get("holdings_value_musd") is not None:
        t_pairs.append(("Valoare", _usd(treasury["holdings_value_musd"]).lstrip("+")))
    if treasury.get("pct_supply") is not None:
        t_pairs.append(("% Supply", f"{treasury['pct_supply']:.4f}%"))
    t_pairs.append(("Data", fmt_date(treasury.get("date"))))

    fields.append({
        "name": f"🏦 CORPORATE TREASURY · {treasury['company']} ({treasury['ticker']})",
        "value": (_kv(t_pairs) + f"_Sursa: {treasury.get('source', 'N/A')}_")[:1024],
        "inline": False,
    })

    # ---------- DATA QUALITY ----------
    notes = []
    if "yfinance" in src:
        notes.append("ETF flows sunt estimari, nu fluxuri reale.")
    if etf.get("cached"):
        notes.append("Farside indisponibil: date din cache local.")
    if str(treasury.get("source", "")).startswith("FALLBACK"):
        notes.append("Treasury foloseste valori statice, posibil depasite.")
    if notes:
        fields.append({
            "name": "🔎 DATA QUALITY",
            "value": "\n".join(f"• {n}" for n in notes)[:1024],
            "inline": False,
        })

    return {
        "title": f"{icon} {name} MARKET REPORT",
        "description": description,
        "color": _money_color(etf.get("total_net_musd")),
        "fields": fields[:25],
        "footer": {
            "text": "Crypto Analytics · Educational data, not financial advice"
        },
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def send_discord_report(asset: str, price, etf: Dict, activity: Dict, treasury: Dict):
    if not WEBHOOK_URL:
        print("[Discord] Webhook neconfigurat; omit trimiterea.")
        return

    embed = build_embed(asset, price, etf, activity, treasury)
    payload = {"embeds": [embed]}

    try:
        response = SESSION.post(WEBHOOK_URL, json=payload, timeout=15)
        if response.status_code in (200, 204):
            print(f"[Discord] Raport {asset} trimis.")
        else:
            print(f"[Discord] Eroare HTTP {response.status_code}.")
            if DEBUG:
                print(response.text[:500])
    except requests.RequestException as exc:
        print(f"[Discord] Eroare: {type(exc).__name__}")


# ==================== EXECUTIE ====================

def run_report(asset: str):
    asset = asset.upper()
    if asset not in ETF_MAP:
        raise ValueError(f"Asset nesuportat: {asset}")

    print(f"\n{'=' * 58}")
    print(f"  RAPORT {asset}")
    print(f"{'=' * 58}")
    started = time.time()

    print("[1/5] Pret...")
    price = get_current_price(asset)
    print(f"      ${price:,.2f}" if price else "      N/A")

    print("[2/5] ETF flows...")
    etf = get_etf_flows(asset)
    print(f"      {etf.get('source', 'N/A')}")

    print("[3/5] Market activity...")
    activity = get_market_activity(asset)
    print(f"      {activity.get('signal', 'N/A')}")

    print("[4/5] Corporate treasury...")
    treasury = get_treasury(asset, price)
    supply = get_circulating_supply(asset)
    if supply and treasury.get("holdings"):
        treasury["pct_supply"] = round(
            treasury["holdings"] / supply * 100, 4
        )
    print(f"      {treasury.get('company')}")

    report = build_report(asset, price, etf, activity, treasury)
    print("\n" + report + "\n")

    print("[5/5] Discord...")
    send_discord_report(asset, price, etf, activity, treasury)

    print(f"Durata: {time.time() - started:.1f}s")


def main():
    try:
        init_database()
        print(f"[SQLite] {DB_PATH}")
    except sqlite3.Error as exc:
        print(f"[SQLite] Baza indisponibila: {exc}")
        print("[SQLite] Raportul nu poate continua fara initializarea bazei.")
        return

    run_report("BTC")
    time.sleep(3)
    run_report("ETH")


if __name__ == "__main__":
    main()
