"""analiza_btc_onchain.py  —  v8.5 (SQLite, microSD friendly)
Raporteaza BTC + ETH: ETF Flows (Farside) + Volum tranzactionare (proxy)
Istoric ETF local in SQLite; creare automata a bazei la prima pornire.

API-uri (toate free, fara cheie):
  - Binance / Kraken / CoinGecko  → pret curent
  - Farside                        → ETF flows
  - CoinGecko                      → volum tranzactionare (proxy)
  - Blockchain.info                → BTC tx volume proxy

CHANGELOG v8.4:
  - [C1] Corectat parse_cell pentru separatoare de mii (1,105.4 → 1105.4)
  - [C2] Detectare corecta a numerelor negative in paranteze (21.5)
  - [I1] Adaugat SEC_USER_AGENT cu email real si respectare rate-limit (sec: 0.4s)
  - [I2] WARNING pentru tickere ETF din config care lipsesc din tabelul Farside
  - [I3] Fallback bitcointreasuries.net limitat doar la BTC (MSTR)
  - [I4] Resample autom al datelor CoinGecko daca sunt orare (len > 20)
  - [I5] Redenumit sectiunea "Exchange Netflow" → "Volum tranzactionare (proxy)"
  - [I5] Redenumit last_purchase_value_musd → holdings_value_musd
  - [R1] Eliminat cod mort (soup = resp.text, import dublu)
  - [R2] Setat error in get_exchange_netflow cand ambele surse esueaza
  - [R3] _get afiseaza exceptia la ultima incercare si gestioneaza Retry-After non-numeric
  - [R4] Folosire requests.Session() pentru persistenta conexiunii
  - [R5] Parser HTML: incearca lxml, fallback html.parser
  - [R6] Adaugat DEBUG flag pentru print-uri de debug
  - [R7] Marcat clar in raport cand datele ETF sunt estimari yfinance
  - [R8] Afisare top 5 ETF-uri pe 1 an in consola (din etf_1y_breakdown)
"""

import os, sys, time, json, warnings, traceback, re, sqlite3
from contextlib import contextmanager
from typing import Optional, Dict, List, Tuple

warnings.filterwarnings("ignore")

import requests
import pandas as pd
import numpy as np
from datetime import datetime, timezone, timedelta

# ==================== CONFIGURARE ====================
SYMBOL = "BTC"  # default, suprascris in run_report

# Pastreaza webhook-ul original; variabila de mediu il poate suprascrie.
WEBHOOK_URL = os.environ.get(
    "DISCORD_WEBHOOK",
    "https://discord.com/api/webhooks/1500631437617922259/pRZBNaTgyTC2Jkw7Xc9mEl9j2RiuyywVB_nolWSrK9Wxfjdz6AyEamwZ6_Zm2c5Rumet"
).strip()

ETF_MAP = {
    "BTC": {
        "farside_url":  "https://farside.co.uk/bitcoin-etf-flow-all-data/",
        "spot_ticker":  "BTC-USD",
        "futures":      "BTCUSDT",
        "cg_id":        "bitcoin",
        "etfs": {
            "IBIT": ("BlackRock",      0.25),
            "FBTC": ("Fidelity",       0.25),
            "BITB": ("Bitwise",        0.20),
            "ARKB": ("ARK/21Shares",   0.21),
            "BTCO": ("Invesco Galaxy", 0.25),
            "HODL": ("VanEck",         0.20),
            "BRRR": ("Valkyrie",       0.25),
            "EZBC": ("Franklin",       0.19),
            "BTCW": ("WisdomTree",     0.25),
            "GBTC": ("Grayscale",      1.50),
            "BTC":  ("Grayscale Mini", 0.15),
            "MSBT": ("MicroStrategy",  0.00),
        },
    },
    "ETH": {
        "farside_url":  "https://farside.co.uk/ethereum-etf-flow-all-data/",
        "spot_ticker":  "ETH-USD",
        "futures":      "ETHUSDT",
        "cg_id":        "ethereum",
        "etfs": {
            "ETHE": ("Grayscale",      2.50),
            "ETH":  ("Grayscale Mini", 0.15),
            "ETHA": ("BlackRock",      0.25),
            "ETHB": ("BlackRock",      0.25),
            "ETHW": ("Bitwise",        0.20),
            "FETH": ("Fidelity",       0.25),
            "ETHV": ("VanEck",         0.20),
            "EZET": ("Franklin",       0.19),
            "TETH": ("21Shares",       0.21),
            "QETH": ("Invesco",        0.25),
        },
    },
}

cfg        = ETF_MAP["BTC"]  # actualizat in run_report()
KNOWN_ETFS = set(cfg["etfs"].keys())  # actualizat in run_report()

# Culori terminal
G = "\033[92m\033[1m"; R = "\033[91m\033[1m"; Y = "\033[93m\033[1m"
C = "\033[96m\033[1m"; W = "\033[97m\033[1m"; D = "\033[2m"
X = "\033[0m";          B = "\033[1m"

BROWSER_HEADERS = {
    "User-Agent":      "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Accept":          "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Cache-Control":   "no-cache",
}
API_HEADERS = {**BROWSER_HEADERS, "Accept": "application/json"}

# Agent pentru SEC EDGAR (conform politicii)
SEC_USER_AGENT = os.environ.get("SEC_USER_AGENT", "Petru <petruvlad560@gmail.com>")
SEC_HEADERS = {
    "User-Agent": SEC_USER_AGENT,
    "Accept": "application/json, text/html",
}

_last_request_time: Dict[str, float] = {}
_MIN_INTERVAL = {
    "farside":    3.0,
    "binance":    0.3,
    "coingecko":  1.5,
    "blockchain": 1.0,
    "sec":        0.4,
    "default":    1.0,
}

# Session reutilizabila pentru request-uri
_session = requests.Session()
_session.headers.update(BROWSER_HEADERS)

# Debug flag
DEBUG = os.environ.get("DEBUG", "0") == "1"

# ==================== SQLITE (optimizat pentru microSD) ====================
# Un singur fisier local. Nu folosim WAL, daemon sau servicii externe.
# Scriem numai cand valoarea pentru o zi/ticker este noua sau s-a schimbat.
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.environ.get("CRYPTO_DB_PATH", os.path.join(BASE_DIR, "crypto_reports.sqlite3"))
DB_TIMEOUT = 10
DB_AVAILABLE = True


@contextmanager
def _db_connect():
    conn = sqlite3.connect(DB_PATH, timeout=DB_TIMEOUT)
    try:
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA temp_store=MEMORY")
        conn.execute("PRAGMA cache_size=-2000")  # aproximativ 2 MB RAM
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_database():
    """Creeaza automat baza si tabelele la prima pornire; nu rescrie datele existente."""
    global DB_AVAILABLE
    os.makedirs(os.path.dirname(os.path.abspath(DB_PATH)), exist_ok=True)
    with _db_connect() as conn:
        conn.execute("PRAGMA journal_mode=DELETE")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS etf_daily_flows (
                asset TEXT NOT NULL,
                flow_date TEXT NOT NULL,
                ticker TEXT NOT NULL,
                flow_musd REAL NOT NULL,
                source TEXT NOT NULL DEFAULT 'Farside',
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (asset, flow_date, ticker)
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_etf_daily_asset_date ON etf_daily_flows(asset, flow_date)")
        if conn.execute("PRAGMA user_version").fetchone()[0] != 1:
            conn.execute("PRAGMA user_version=1")
    DB_AVAILABLE = True


def save_etf_history(asset: str, rows_data: List[Dict]) -> int:
    """Persistenta idempotenta: nu executa UPDATE daca valorile sunt identice."""
    global DB_AVAILABLE
    if not DB_AVAILABLE or not rows_data:
        return 0
    changed = 0
    try:
        with _db_connect() as conn:
            existing = {
                (date_str, ticker): float(value)
                for date_str, ticker, value in conn.execute(
                    "SELECT flow_date, ticker, flow_musd FROM etf_daily_flows WHERE asset=?",
                    (asset,),
                ).fetchall()
            }
            pending = []
            for row in rows_data:
                dt = row.get("date")
                date_str = dt.strftime("%Y-%m-%d") if hasattr(dt, "strftime") else str(dt)[:10]
                for ticker, value in row.get("flows", {}).items():
                    value = round(float(value), 6)
                    old = existing.get((date_str, ticker))
                    if old is None or abs(old - value) > 0.000001:
                        pending.append((asset, date_str, ticker, value))
            if pending:
                conn.executemany("""
                    INSERT INTO etf_daily_flows(asset, flow_date, ticker, flow_musd, source, updated_at)
                    VALUES (?, ?, ?, ?, 'Farside', CURRENT_TIMESTAMP)
                    ON CONFLICT(asset, flow_date, ticker) DO UPDATE SET
                        flow_musd=excluded.flow_musd,
                        source=excluded.source,
                        updated_at=CURRENT_TIMESTAMP
                """, pending)
                changed = len(pending)
    except sqlite3.Error as e:
        DB_AVAILABLE = False
        print(f"{Y}SQLite: scrierea istoricului a esuat; dezactivez cache-ul pentru aceasta rulare: {e}]{X}")
    return changed

def load_etf_history(asset: str, days: int = 800) -> List[Dict]:
    """Citeste istoricul salvat. Citirea nu produce scrieri pe card."""
    global DB_AVAILABLE
    if not DB_AVAILABLE:
        return []
    try:
        with _db_connect() as conn:
            rows = conn.execute("""
                SELECT flow_date, ticker, flow_musd
                FROM etf_daily_flows
                WHERE asset=? AND flow_date >= date('now', ?)
                ORDER BY flow_date ASC, ticker ASC
            """, (asset, f"-{int(days)} days")).fetchall()
    except sqlite3.Error as e:
        DB_AVAILABLE = False
        print(f"{Y}SQLite: citirea istoricului a esuat; dezactivez cache-ul pentru aceasta rulare: {e}]{X}")
        return []
    grouped = {}
    for flow_date, ticker, value in rows:
        item = grouped.setdefault(flow_date, {"date": pd.to_datetime(flow_date), "flows": {}, "total_net": 0.0})
        item["flows"][ticker] = float(value)
    result = []
    for item in grouped.values():
        item["total_net"] = round(sum(item["flows"].values()), 2)
        result.append(item)
    return result


def _rate_limit(domain: str) -> None:
    interval = _MIN_INTERVAL.get(domain, _MIN_INTERVAL["default"])
    last     = _last_request_time.get(domain, 0)
    elapsed  = time.time() - last
    if elapsed < interval:
        time.sleep(interval - elapsed)
    _last_request_time[domain] = time.time()

def _domain_key(url: str) -> str:
    for key in _MIN_INTERVAL:
        if key in url.lower():
            return key
    return "default"

def _get(url: str, params: dict = None, retries: int = 3,
         backoff: float = 2.0, timeout: int = 20,
         headers: dict = None) -> Optional[requests.Response]:
    hdrs   = headers if headers is not None else API_HEADERS.copy()
    domain = _domain_key(url)
    for attempt in range(1, retries + 1):
        _rate_limit(domain)
        try:
            resp = _session.get(url, params=params, headers=hdrs, timeout=timeout)
            if resp.status_code == 200:
                return resp
            if resp.status_code == 429:
                retry_after = resp.headers.get("Retry-After")
                try:
                    wait = float(retry_after)
                except (TypeError, ValueError):
                    wait = backoff * (2 ** attempt)
                wait = min(wait, 60)
                print(f"\n  {Y}Rate limit [{domain}], astept {wait:.0f}s...{X}")
                time.sleep(wait)
                continue
            if resp.status_code in (401, 403, 404):
                return None
            if resp.status_code >= 500:
                time.sleep(backoff * attempt)
                continue
        except Exception as e:
            if attempt == retries:
                print(f"\n  {Y}Eroare la request: {type(e).__name__}: {e}]{X}")
            else:
                time.sleep(backoff * attempt)
            continue
        if attempt < retries:
            time.sleep(backoff * attempt)
    return None

def _sep(char="─", width=68): return char * width

def _section(title): print(f"\n{C}{_sep('═')}{X}\n{B}{C}  {title}{X}\n{C}{_sep('─')}]{X}")

def _extract_name(ticker): return cfg["etfs"][ticker][0] if ticker in cfg["etfs"] else ticker


# ========================= 1. Pret curent =========================
def get_current_price() -> Optional[float]:
    resp = _get("https://api.binance.com/api/v3/ticker/price",
                params={"symbol": cfg["futures"]})
    if resp:
        try:
            return float(resp.json()["price"])
        except Exception:
            pass
    sym  = "XBT" if SYMBOL == "BTC" else "ETH"
    resp = _get("https://api.kraken.com/0/public/Ticker", params={"pair": f"{sym}USD"})
    if resp:
        try:
            return float(list(resp.json()["result"].values())[0]["c"][0])
        except Exception:
            pass
    resp = _get("https://api.coingecko.com/api/v3/simple/price",
                params={"ids": cfg["cg_id"], "vs_currencies": "usd"})
    if resp:
        try:
            return float(resp.json()[cfg["cg_id"]]["usd"])
        except Exception:
            pass
    return None


# ========================= 2. ETF flows (Farside) =========================
def _build_flow_result(flows: Dict[str, float], date_str: str,
                       source: str, price_usd: Optional[float]) -> Dict:
    total_net = round(sum(flows.values()), 2)
    rows = [
        {"ticker": t, "name": _extract_name(t), "musd": round(v, 2)}
        for t, v in flows.items() if v != 0.0
    ]
    rows.sort(key=lambda r: r["musd"], reverse=True)

    buyer = seller = None
    if flows:
        bt = max(flows, key=lambda k: flows[k])
        st = min(flows, key=lambda k: flows[k])
        if flows[bt] > 0:
            buyer = {
                "ticker": bt, "name": _extract_name(bt), "musd": flows[bt],
                "units": (flows[bt] * 1_000_000 / price_usd) if price_usd else None,
            }
        if flows[st] < 0:
            seller = {
                "ticker": st, "name": _extract_name(st), "musd": flows[st],
                "units": (abs(flows[st]) * 1_000_000 / price_usd) if price_usd else None,
            }

    return {
        "source":         source,
        "date":           date_str,
        "total_net_musd": total_net,
        "biggest_buyer":  buyer,
        "biggest_seller": seller,
        "rows":           rows,
        "error":          None,
        "method":         "direct",
        "all_zero":       all(v == 0 for v in flows.values()),
        "n_active":       sum(1 for v in flows.values() if v != 0),
        "n_positive":     sum(1 for v in flows.values() if v > 0),
        "n_negative":     sum(1 for v in flows.values() if v < 0),
    }


def _farside_scraping_flow(price_usd: Optional[float]) -> Optional[Dict]:
    try:
        from bs4 import BeautifulSoup
        from bs4.exceptions import FeatureNotFound
    except ImportError:
        print(f"\n  {R}Lipseste beautifulsoup4. Ruleaza: pip install beautifulsoup4{X}")
        return None

    try:
        url  = cfg["farside_url"]
        resp = _get(url, timeout=25, headers=BROWSER_HEADERS)
        if DEBUG:
            print(f"\n  {D}[DEBUG2] {SYMBOL} Farside url={url} resp={resp.status_code if resp else None}]{X}")
        if not resp:
            return None

        # Incercam lxml, fallback html.parser
        try:
            soup = BeautifulSoup(resp.text, "lxml")
        except (ImportError, ValueError, FeatureNotFound):  # FeatureNotFound pentru lxml lipsa
            soup = BeautifulSoup(resp.text, "html.parser")

        tables = soup.find_all("table")
        if DEBUG:
            print(f"  {D}[DEBUG2] {SYMBOL} tabele={len(tables)} KNOWN_ETFS={KNOWN_ETFS}]{X}")
        if not tables:
            return None

        target_table    = None
        best_score      = 0
        target_header_map: Dict[int, str] = {}

        for table in tables:
            all_trs = table.find_all("tr")
            if not all_trs:
                continue
            combined_cols: Dict[int, str] = {}
            best_row_score = 0
            for header_tr in all_trs[:3]:
                ths  = header_tr.find_all(["th", "td"])
                cols = [th.get_text(strip=True).upper() for th in ths]
                score = sum(1 for etf in KNOWN_ETFS if etf in cols)
                if score > best_row_score:
                    best_row_score = score
                    combined_cols  = {i: col for i, col in enumerate(cols)}
            if best_row_score > best_score:
                best_score        = best_row_score
                target_table      = table
                target_header_map = combined_cols
            if DEBUG:
                print(f"  {D}[DEBUG2] {SYMBOL} tabel score={best_row_score} cols={list(combined_cols.values())[:10]}]{X}")

        if target_table is None or best_score < 2:
            return None

        date_col_idx = 0
        etf_col_idx: Dict[str, int] = {}
        for i, col in target_header_map.items():
            if col in ("DATE", "TIME", "TIME(UTC)") and date_col_idx == 0:
                date_col_idx = i
            if col in KNOWN_ETFS:
                etf_col_idx[col] = i

        # [I2] Verificam tickerele din config care lipsesc
        missing = KNOWN_ETFS - set(etf_col_idx.keys())
        if missing:
            print(f"\n  {Y}WARNING: Urmatoarele tickere ETF nu au fost gasite in tabelul Farside: {', '.join(sorted(missing))}]{X}")

        def parse_cell(td) -> float:
            text = td.get_text(strip=True)
            if not text or text in ("-", "—", "–", "N/A", "n/a", "--", ""):
                return 0.0

            # Detectare negativ in paranteze
            negative = False
            if text.startswith("(") and text.endswith(")"):
                negative = True
                text = text[1:-1].strip()

            # Detectare minus textual
            has_text_minus = any(ch in text for ch in ("-", "\u2212", "\u2013", "\u2014"))

            # Detectare culoare rosie (CSS inline / clasa)
            def _is_red_node(node) -> bool:
                style      = (node.get("style") or "").replace(" ", "").lower()
                classes    = " ".join(node.get("class") or []).lower()
                color_attr = (node.get("color") or "").lower()
                return (
                    "color:red" in style
                    or "red" in classes
                    or "negative" in classes
                    or color_attr == "red"
                )

            is_red = _is_red_node(td)
            if not is_red:
                for child in td.find_all(["span", "font", "b", "strong"]):
                    if _is_red_node(child):
                        is_red = True
                        break

            # Eliminam caracterele speciale
            s = (text
                 .replace("\u2212", "-").replace("\u2013", "-").replace("\u2014", "")
                 .replace("$", "").replace("+", "").strip())

            # Sufix K/M
            suffix = ""
            if s and s[-1].upper() in ("K", "M"):
                suffix = s[-1].upper()
                s      = s[:-1].strip()

            # [C1] Curatare separatoare de mii si zecimale
            if "," in s and "." in s:
                s = s.replace(",", "")            # 1,105.4 -> 1105.4
            elif "," in s:
                # Verificam daca este separator de mii (ex: 1,105)
                if re.fullmatch(r"\d{1,3}(,\d{3})+", s):
                    s = s.replace(",", "")        # 1,105 -> 1105
                else:
                    s = s.replace(",", ".")       # 12,5 -> 12.5 (zecimal european)

            try:
                num = float(s)
            except ValueError:
                m = re.search(r"[\d]+\.?[\d]*", s)
                if m:
                    num = float(m.group())
                else:
                    return 0.0

            if is_red or has_text_minus or negative:
                num = -abs(num)
            if suffix == "K":
                num *= 1000.0
            elif suffix == "M":
                num *= 1_000_000.0

            return num

        rows_data: List[Dict] = []
        all_rows = target_table.find_all("tr")

        for tr in all_rows[1:]:
            cells = tr.find_all(["td", "th"])
            if not cells:
                continue
            date_text = (cells[date_col_idx].get_text(strip=True)
                         if date_col_idx < len(cells) else "")
            try:
                date_val = pd.to_datetime(date_text, errors="coerce")
            except Exception:
                date_val = pd.NaT
            if pd.isna(date_val):
                continue

            row_flows: Dict[str, float] = {}
            for ticker, col_i in etf_col_idx.items():
                row_flows[ticker] = parse_cell(cells[col_i]) if col_i < len(cells) else 0.0
            row_total = round(sum(row_flows.values()), 2)
            rows_data.append({"date": date_val, "flows": row_flows, "total_net": row_total})

        if not rows_data:
            return None

        rows_data.sort(key=lambda r: r["date"])

        non_zero_days = [r for r in rows_data if any(abs(v) > 0.01 for v in r["flows"].values())]
        if DEBUG:
            print(f"\n  {D}[DEBUG] {SYMBOL}: {len(rows_data)} randuri total, "
                  f"{len(non_zero_days)} cu flows, "
                  f"ETF cols detectate: {list(etf_col_idx.keys())}]{X}")
        if rows_data:
            last = rows_data[-1]
            if DEBUG:
                print(f"  {D}[DEBUG] Ultimul rand: {last['date'].date()} "
                      f"flows={[(k,v) for k,v in last['flows'].items() if abs(v)>0.01]}]{X}")

        selected = None
        for entry in reversed(rows_data):
            non_zero = [t for t, v in entry["flows"].items() if v != 0]
            if len(non_zero) >= 2:
                selected = entry
                break
        if selected is None:
            for entry in reversed(rows_data):
                if any(v != 0 for v in entry["flows"].values()):
                    selected = entry
                    break
        if selected is None:
            selected = rows_data[-1]

        date_str   = selected["date"].strftime("%Y-%m-%d")
        flows_musd = {t: v for t, v in selected["flows"].items() if v != 0}

        if not flows_musd:
            return None

        result = _build_flow_result(flows_musd, date_str, "Farside", price_usd)
        result["all_rows_data"] = rows_data
        return result

    except Exception as e:
        print(f" {Y}Farside error: {e}]{X}")
        traceback.print_exc()
        return None


def _compute_7d_summary(etf_data: Dict) -> Dict:
    """
    Calculeaza sumare pentru perioadele:
      - 7 zile de trading
      - 30 zile de trading
      - 1 an (365 zile calendaristice → ultimele ~252 zile de trading)

    Returneaza top cumparator si vanzator agregat pentru fiecare perioada.
    """
    rows_data = etf_data.get("all_rows_data", [])
    if not rows_data:
        return {"error": "Fara date istorice pentru calcul perioade"}

    trading_days = [
        r for r in rows_data
        if any(abs(v) > 0.01 for v in r["flows"].values())
    ]
    if not trading_days:
        trading_days = [r for r in rows_data if r.get("flows")]
    if not trading_days:
        return {"error": "Nicio zi de trading gasita"}

    last_7    = trading_days[-7:]
    last_30   = trading_days[-30:]

    # ── 1 AN: toate zilele din ultimele 365 de zile calendaristice ──
    cutoff_1y = trading_days[-1]["date"] - timedelta(days=365)
    last_1y   = [r for r in trading_days if r["date"] >= cutoff_1y]

    def _top_buyer_seller(days: List[Dict]) -> Tuple[Optional[Dict], Optional[Dict]]:
        """Agrega flows per ticker si returneaza top buyer si seller."""
        agg: Dict[str, float] = {}
        for r in days:
            for ticker, val in r["flows"].items():
                if abs(val) > 0.01:
                    agg[ticker] = agg.get(ticker, 0.0) + val
        buyer = seller = None
        if agg:
            bt = max(agg, key=lambda k: agg[k])
            st = min(agg, key=lambda k: agg[k])
            if agg[bt] > 0:
                buyer  = {"ticker": bt, "name": _extract_name(bt), "musd": round(agg[bt], 1)}
            if agg[st] < 0:
                seller = {"ticker": st, "name": _extract_name(st), "musd": round(agg[st], 1)}
        return buyer, seller

    buyer30,  seller30  = _top_buyer_seller(last_30)
    buyer1y,  seller1y  = _top_buyer_seller(last_1y)

    # ── Breakdown per ETF pe 1 an (pentru afisare detaliata) ──────────
    etf_1y_agg: Dict[str, float] = {}
    for r in last_1y:
        for ticker, val in r["flows"].items():
            if abs(val) > 0.01:
                etf_1y_agg[ticker] = etf_1y_agg.get(ticker, 0.0) + val

    # Sortat descrescator pentru raport
    etf_1y_sorted = sorted(
        [{"ticker": t, "name": _extract_name(t), "musd": round(v, 1)}
         for t, v in etf_1y_agg.items()],
        key=lambda x: x["musd"],
        reverse=True,
    )

    return {
        # 7 zile
        "total_7d_musd":  round(sum(r["total_net"] for r in last_7), 2),
        "n_7d":           len(last_7),
        # 30 zile
        "total_30d_musd": round(sum(r["total_net"] for r in last_30), 2),
        "n_30d":          len(last_30),
        "top_buyer30":    buyer30,
        "top_seller30":   seller30,
        # 1 an
        "total_1y_musd":  round(sum(r["total_net"] for r in last_1y), 2),
        "n_1y":           len(last_1y),
        "top_buyer1y":    buyer1y,
        "top_seller1y":   seller1y,
        "etf_1y_breakdown": etf_1y_sorted,   # lista completa per ETF
        "1y_from_date":   cutoff_1y.strftime("%Y-%m-%d"),
        "error":          None,
    }


def _etf_flow_yfinance(price_usd: Optional[float]) -> Dict:
    try:
        import yfinance as yf
    except ImportError:
        return {
            "source": "N/A", "date": "N/A", "total_net_musd": None,
            "biggest_buyer": None, "biggest_seller": None, "rows": [],
            "error": "pip install yfinance", "method": "none", "all_zero": True,
        }

    etf_tickers = list(cfg["etfs"].keys())
    flows:  Dict[str, float] = {}
    errors: List[str]        = []
    date_str = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")

    for ticker in etf_tickers:
        try:
            hist = yf.Ticker(ticker).history(period="30d", interval="1d", auto_adjust=True)
            if hist is None or len(hist) < 3:
                errors.append(ticker)
                continue
            hist       = hist.dropna(subset=["Close", "Volume"])
            close_now  = float(hist["Close"].iloc[-1])
            close_prev = float(hist["Close"].iloc[-2])
            vol_now    = float(hist["Volume"].iloc[-1])
            vol_mean20 = (float(hist["Volume"].iloc[-20:].mean())
                          if len(hist) >= 20 else float(hist["Volume"].mean()))
            if hasattr(hist.index[-1], "date"):
                date_str = str(hist.index[-1].date())
            direction = 1.0 if close_now >= close_prev else -1.0
            vol_ratio = vol_now / vol_mean20 if vol_mean20 > 0 else 1.0
            val_musd  = vol_now * close_now / 1_000_000
            flows[ticker] = round(direction * val_musd * min(vol_ratio, 3.0) * 0.3, 2)
        except Exception:
            errors.append(ticker)

    if not flows:
        return {
            "source": "N/A", "date": "N/A", "total_net_musd": None,
            "biggest_buyer": None, "biggest_seller": None, "rows": [],
            "error": "Nicio sursa ETF", "method": "none", "all_zero": True,
        }

    err_note = f" ({len(errors)} fara date)" if errors else ""
    result   = _build_flow_result(flows, date_str, f"yfinance estimare{err_note}", price_usd)
    result["method"] = "yfinance_proxy"
    return result


def get_etf_flows(price_usd: Optional[float]) -> Dict:
    print(f"\n  {D}  [ETF] Farside scraping...{X}", end="", flush=True)
    for attempt in range(2):
        res = _farside_scraping_flow(price_usd)
        if res:
            print(f" {G}OK{X}")
            # Salvam numai datele Farside reale, nu proxy-ul yfinance.
            rows = res.get("all_rows_data", [])
            writes = save_etf_history(SYMBOL, rows)
            # Istoricul din DB completeaza zilele care nu mai apar in pagina sursa.
            cached = load_etf_history(SYMBOL)
            if cached:
                res["all_rows_data"] = cached
            if DEBUG:
                print(f"  {D}[DB] {len(rows)} zile primite; {writes} valori noi/modificate salvate.{X}")
            return res
        if attempt == 0:
            time.sleep(2)

    print(f" {Y}Farside indisponibil; verific istoric local...{X}")
    cached = load_etf_history(SYMBOL)
    if cached:
        latest = cached[-1]
        flows = {k: v for k, v in latest["flows"].items() if v != 0}
        result = _build_flow_result(flows, latest["date"].strftime("%Y-%m-%d"), "Farside cache local", price_usd)
        result["all_rows_data"] = cached
        result["cached"] = True
        return result

    print(f"  {Y}Nu exista istoric local; fallback yfinance{X}")
    return _etf_flow_yfinance(price_usd)


# ========================= 3. ON-CHAIN METRICS =========================

def get_exchange_netflow() -> Dict:
    result: Dict = {
        "netflow_proxy":        None,
        "volume_24h_usd":       None,
        "volume_7d_change_pct": None,
        "tx_count_24h":         None,
        "signal":               "NECUNOSCUT",
        "source":               "N/A",
        "error":                None,
    }

    cg_ok = False
    try:
        cg_resp = _get(
            f"https://api.coingecko.com/api/v3/coins/{cfg['cg_id']}/market_chart",
            params={"vs_currency": "usd", "days": "14", "interval": "daily"},
        )
        if cg_resp:
            data = cg_resp.json()
            volumes = [v[1] for v in data.get("total_volumes", [])]
            if volumes:
                cg_ok = True
                # [I4] Resample daca datele sunt orare (len > 20)
                if len(volumes) > 20:
                    # Presupunem ca avem 14 zile * 24 ore = 336 puncte
                    # Luam ultimele 14*24 puncte, le grupam in 14 zile
                    n_days = 14
                    n_points = len(volumes)
                    # Luam ultimele n_days*24 puncte daca sunt disponibile
                    if n_points >= n_days * 24:
                        vol_hourly = volumes[-n_days*24:]
                        # Grupam cate 24
                        daily_volumes = []
                        for i in range(0, len(vol_hourly), 24):
                            group = vol_hourly[i:i+24]
                            daily_volumes.append(sum(group))
                        volumes = daily_volumes
                    else:
                        # Daca nu avem destule, luam ultimele 14 puncte
                        volumes = volumes[-14:]

                # Acum volumes ar trebui sa fie zilnice, 14 puncte
                if len(volumes) >= 8:
                    vol_24h    = volumes[-1]
                    vol_7d_avg = np.mean(volumes[-8:-1])
                    vol_prev7  = np.mean(volumes[-15:-8]) if len(volumes) >= 15 else vol_7d_avg
                    change_pct = ((vol_7d_avg - vol_prev7) / vol_prev7 * 100) if vol_prev7 > 0 else 0.0
                    result["volume_24h_usd"]       = vol_24h
                    result["volume_7d_change_pct"] = round(change_pct, 1)
                    result["source"]               = "CoinGecko 14d"
    except Exception:
        pass

    if SYMBOL == "BTC":
        try:
            bc_resp = _get("https://blockchain.info/stats?format=json")
            if bc_resp:
                bc = bc_resp.json()
                tx_count = int(bc.get("n_tx", 0))
                est_btc  = float(bc.get("estimated_btc_sent", 0)) / 1e8
                result["tx_count_24h"]  = tx_count
                result["netflow_proxy"] = round(est_btc, 2)
                if result["source"] == "N/A":
                    result["source"] = "blockchain.info"
                else:
                    result["source"] += " + blockchain.info"
        except Exception:
            pass

    # [R2] Setare error daca ambele surse esueaza
    if not cg_ok and not result.get("tx_count_24h"):
        result["error"] = "Date indisponibile (CoinGecko + blockchain.info)"

    vc = result.get("volume_7d_change_pct")
    if vc is not None:
        if vc > 15:
            result["signal"] = "DISTRIBUTIE"
        elif vc < -15:
            result["signal"] = "ACUMULARE"
        else:
            result["signal"] = "NEUTRU"

    return result


# ========================= 4. Corporate Treasury =========================

def _coingecko_supply(asset: str) -> Optional[float]:
    cg_id = "bitcoin" if asset == "BTC" else "ethereum"
    try:
        resp = _get(f"https://api.coingecko.com/api/v3/coins/{cg_id}",
                    params={"localization": "false", "market_data": "true",
                            "tickers": "false", "community_data": "false"})
        if resp:
            return float(resp.json()["market_data"]["circulating_supply"])
    except Exception:
        pass
    return None


def _sec_edgar_get_recent_8k(cik: str) -> List[Dict]:
    try:
        url  = f"https://data.sec.gov/submissions/CIK{cik.zfill(10)}.json"
        resp = _get(url, timeout=15, headers=SEC_HEADERS)
        if not resp:
            return []
        data     = resp.json()
        filings  = data.get("filings", {}).get("recent", {})
        forms    = filings.get("form", [])
        dates    = filings.get("filingDate", [])
        accnums  = filings.get("accessionNumber", [])
        result   = []
        for form, date, acc in zip(forms, dates, accnums):
            if form == "8-K":
                result.append({"date": date, "accession": acc})
            if len(result) >= 10:
                break
        return result
    except Exception:
        return []


def _sec_fetch_exhibit_text(accession: str, cik: str) -> str:
    sec_headers = SEC_HEADERS.copy()
    acc_nodash  = accession.replace("-", "")
    index_url = (f"https://www.sec.gov/Archives/edgar/data/{cik.lstrip('0')}/"
                 f"{acc_nodash}/{accession}-index.htm")
    try:
        resp = _get(index_url, timeout=15, headers=sec_headers)
        if resp:
            matches = re.findall(
                r'href="(/Archives/edgar/data/[^"]+(?:ex99[^"]*\.htm|exhibit[^"]*\.htm)[^"]*)"',
                resp.text, re.IGNORECASE
            )
            if not matches:
                matches = re.findall(
                    r'href="(/Archives/edgar/data/' + cik.lstrip('0') + r'/' + acc_nodash + r'/[^\"]+\.htm)"',
                    resp.text, re.IGNORECASE
                )
            for path in matches[:3]:
                ex_resp = _get(f"https://www.sec.gov{path}", timeout=20, headers=sec_headers)
                if ex_resp and len(ex_resp.text) > 500:
                    text = re.sub(r"<[^>]+>", " ", ex_resp.text)
                    text = re.sub(r"\s+", " ", text)
                    return text
    except Exception:
        pass

    direct_url = (f"https://www.sec.gov/Archives/edgar/data/{cik.lstrip('0')}/"
                  f"{acc_nodash}/ex99-1.htm")
    try:
        resp = _get(direct_url, timeout=20, headers=sec_headers)
        if resp and len(resp.text) > 500:
            text = re.sub(r"<[^>]+>", " ", resp.text)
            return re.sub(r"\s+", " ", text)
    except Exception:
        pass
    return ""


def _extract_holdings_from_text(text: str, asset: str) -> Optional[float]:
    asset_upper = asset.upper()

    SUPPLY_CTX = re.compile(
        r'(?:total\s+)?(?:eth\s+|token\s+|coin\s+)?supply|circulating|outstanding',
        re.IGNORECASE
    )

    def _is_supply_context(full_text: str, match_start: int, match_end: int,
                           window: int = 80) -> bool:
        ctx = full_text[max(0, match_start - window): match_end + window]
        return bool(SUPPLY_CTX.search(ctx))

    candidates = []

    pos_ctx = (
        r'(?:comprised?\s+of|holds?|holding|acquired?|totaling|including|'
        r'owns?\s*(?:more\s+than)?)\s+'
        r'([\d]{1,3}(?:,[\d]{3})+)'
        r'\s*' + asset_upper
    )
    for m in re.finditer(pos_ctx, text, re.IGNORECASE):
        if not _is_supply_context(text, m.start(), m.end()):
            try:
                candidates.append(float(m.group(1).replace(",", "")))
            except Exception:
                pass

    price_ctx = (
        r'([\d]{1,3}(?:,[\d]{3})+)'
        r'\s*' + asset_upper +
        r'\s+at\s+\$[\d,.]+'
    )
    for m in re.finditer(price_ctx, text, re.IGNORECASE):
        try:
            candidates.append(float(m.group(1).replace(",", "")))
        except Exception:
            pass

    mil_ctx = (
        r'(?:comprised?\s+of|holds?|holding|acquired?|totaling|including|'
        r'owns?\s*(?:more\s+than)?|reach(?:es)?|exceed)\s+'
        r'([\d]+\.[\d]+)\s*million\s*' + asset_upper
    )
    for m in re.finditer(mil_ctx, text, re.IGNORECASE):
        if not _is_supply_context(text, m.start(), m.end()):
            try:
                candidates.append(float(m.group(1)) * 1_000_000)
            except Exception:
                pass

    for m in re.finditer(
        r'([\d]{1,3}(?:,[\d]{3}){2,})\s*' + asset_upper,
        text, re.IGNORECASE
    ):
        if not _is_supply_context(text, m.start(), m.end()):
            try:
                v = float(m.group(1).replace(",", ""))
                if 10_000 < v < 50_000_000:
                    candidates.append(v)
            except Exception:
                pass

    if not candidates:
        return None
    return max(candidates)


def get_corporate_treasury(asset: str, price: Optional[float]) -> Dict:
    CONFIGS = {
        "BTC": {"ticker": "MSTR",  "company": "MicroStrategy", "cik": "0001050446"},
        "ETH": {"ticker": "BMNR",  "company": "BitMine",       "cik": "0001829311"},
    }
    cfg_t = CONFIGS.get(asset)
    if not cfg_t:
        return {"error": f"Asset necunoscut: {asset}"}

    result: Dict = {
        "company":                  cfg_t["company"],
        "ticker":                   cfg_t["ticker"],
        "asset":                    asset,
        "holdings":                 None,
        "last_purchase_date":       None,
        "holdings_value_musd":      None,   # [I5] redenumit
        "pct_supply":               None,
        "source":                   "N/A",
        "error":                    None,
    }

    filings = _sec_edgar_get_recent_8k(cfg_t["cik"])
    for filing in filings[:5]:
        text = _sec_fetch_exhibit_text(filing["accession"], cfg_t["cik"])
        if not text:
            continue
        holdings = _extract_holdings_from_text(text, asset)
        if holdings and holdings > 100:
            result["holdings"]           = holdings
            result["last_purchase_date"] = filing["date"]
            result["source"]             = "SEC EDGAR 8-K"
            if DEBUG:
                print(f"\n  {D}[DEBUG Treasury] {asset}: {holdings:,.0f} din filing {filing['date']}]{X}")
            break

    # [I3] Fallback bitcointreasuries.net doar pentru BTC
    if result["holdings"] is None and asset == "BTC":
        try:
            from bs4 import BeautifulSoup
            resp = _get("https://bitcointreasuries.net", timeout=20, headers=BROWSER_HEADERS)
            if resp:
                soup = BeautifulSoup(resp.text, "html.parser")
                ticker = cfg_t["ticker"]
                for row in soup.find_all("tr"):
                    row_text = row.get_text(" ", strip=True).upper()
                    if ticker in row_text:
                        cells = [td.get_text(strip=True) for td in row.find_all(["td", "th"])]
                        for cell in cells:
                            clean = cell.replace(",", "").replace(" ", "")
                            try:
                                val = float(re.sub(r"[^\d.]", "", clean))
                                if val > 1000:
                                    result["holdings"] = val
                                    result["source"]   = "bitcointreasuries.net"
                                    break
                            except Exception:
                                pass
                        if result["holdings"]:
                            break
        except Exception:
            pass

    KNOWN_HOLDINGS = {
        "BMNR": {"holdings": 5_078_386, "date": "2026-04-26"},
        "MSTR": {"holdings": 553_555,   "date": "2026-04-07"},
    }
    ticker = cfg_t["ticker"]
    if result["holdings"] is None and ticker in KNOWN_HOLDINGS:
        kh = KNOWN_HOLDINGS[ticker]
        result["holdings"]           = float(kh["holdings"])
        result["last_purchase_date"] = kh["date"]
        result["source"]             = f"fallback hardcodat ({kh['date']})"
        print(f"\n  {Y}[Treasury] Surse live indisponibile — folosesc fallback: "
              f"{ticker} = {kh['holdings']:,} {asset} ({kh['date']}){X}")

    if result["holdings"] and price:
        supply = _coingecko_supply(asset)
        if supply and supply > 0:
            result["pct_supply"] = round(result["holdings"] / supply * 100, 4)
        result["holdings_value_musd"] = round(result["holdings"] * price / 1e6, 1)

    return result


def _signal_color(signal: str) -> str:
    s = signal.upper()
    if any(x in s for x in ("ACUMUL", "INTRARE", "LTH ACUMUL")):
        return G
    if any(x in s for x in ("DISTRIBU", "IESIRE", "LTH DISTRIBU")):
        return R
    return Y

def print_report(price, etf_data, onchain: Dict, symbol: str = "BTC"):
    ICON = "🟠" if symbol == "BTC" else "🔷"
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"\n{B}{C}{'='*68}]{X}")
    print(f"{B}{C}  {ICON} RAPORT {symbol}  --  {now}]{X}")
    print(f"{B}{C}{'='*68}]{X}")

    if price:
        print(f"\n  💰 Pret curent {symbol}:  {C}{B}${price:,.2f} USD{X}")
    else:
        print(f"  {W}Pret curent:{X} {Y}N/A{X}")

    # ── ETF Flows ──────────────────────────────────────────────────────
    w7 = etf_data.get("_7d_summary", {})
    _section(f"📊 ETF FLUXURI  [{etf_data.get('date', 'N/A')}]")
    if etf_data.get("error") or etf_data.get("total_net_musd") is None:
        print(f"  {R}!  Date ETF indisponibile{X}")
    elif etf_data.get("all_zero"):
        print(f"  {Y}!  Weekend / sarbatoare — date lipsa{X}")
    else:
        total = etf_data["total_net_musd"]
        tc    = G if total > 0 else R
        ts    = "+" if total >= 0 else ""
        print(f"  📅 Azi:    {tc}{B}{ts}{total:.1f}M USD{X}  "
              f"{D}({etf_data.get('n_positive',0)} in / {etf_data.get('n_negative',0)} out){X}")

        # [R7] Marcare estimare yfinance
        if etf_data.get("method") == "yfinance_proxy" or "yfinance" in etf_data.get("source", "").lower():
            print(f"  {Y}⚠️  Datele ETF sunt ESTIMARI din volum, NU fluxuri reale!{X}")

        if w7 and not w7.get("error"):
            t7   = w7["total_7d_musd"]
            t30  = w7["total_30d_musd"]
            t1y  = w7.get("total_1y_musd")
            c7   = G if t7  > 0 else R
            c30  = G if t30 > 0 else R
            s7   = "+" if t7  >= 0 else ""
            s30  = "+" if t30 >= 0 else ""

            print(f"  📈 7z:    {c7}{B}{s7}{t7:.1f}M USD{X}  {D}({w7['n_7d']} zile){X}")
            print(f"  📆 30z:   {c30}{B}{s30}{t30:.1f}M USD{X}  {D}({w7['n_30d']} zile){X}")

            # ── TOP per 30 zile ──
            b30  = w7.get("top_buyer30")
            s30e = w7.get("top_seller30")
            if b30:
                print(f"  🟢 Top 30z +: {B}{b30['name']}{X} ({b30['ticker']})  {G}+{b30['musd']:.1f}M USD{X}")
            if s30e:
                print(f"  🔴 Top 30z -: {B}{s30e['name']}{X} ({s30e['ticker']})  {R}{s30e['musd']:.1f}M USD{X}")

            # ── 1 AN ──────────────────────────────────────────────────
            if t1y is not None:
                c1y = G if t1y > 0 else R
                s1y = "+" if t1y >= 0 else ""
                from_dt = w7.get("1y_from_date", "")
                print(f"\n  {C}{B}{'─'*50}]{X}")
                print(f"  📅 1 AN ({from_dt} → azi):")
                print(f"  {'─'*44}")
                print(f"  Total net:  {c1y}{B}{s1y}{t1y:.1f}M USD{X}  {D}({w7.get('n_1y',0)} zile de trading){X}")

                # Top buyer / seller 1 an
                b1y  = w7.get("top_buyer1y")
                s1ye = w7.get("top_seller1y")
                if b1y:
                    print(f"  🟢 Top 1y +: {B}{b1y['name']}{X} ({b1y['ticker']})  {G}+{b1y['musd']:.1f}M USD{X}")
                if s1ye:
                    print(f"  🔴 Top 1y -: {B}{s1ye['name']}{X} ({s1ye['ticker']})  {R}{s1ye['musd']:.1f}M USD{X}")

                # [R8] Afisare top 5 ETF-uri pe 1 an
                breakdown = w7.get("etf_1y_breakdown", [])
                if breakdown:
                    print(f"\n  Top 5 ETF-uri pe 1 an:")
                    for i, item in enumerate(breakdown[:5], 1):
                        sign = "+" if item["musd"] >= 0 else ""
                        col = G if item["musd"] >= 0 else R
                        print(f"    {i}. {item['name']} ({item['ticker']})  {col}{sign}{item['musd']:.1f}M USD{X}")

    # ── Volum tranzactionare (proxy) ─────────────────────────────────
    nf = onchain.get("netflow", {})
    _section("⛓️  VOLUM TRANZACTIONARE (PROXY)")
    if nf.get("error") and not nf.get("volume_24h_usd"):
        print(f"  {Y}!  {nf.get('error', 'indisponibil')}]{X}")
    else:
        sc = _signal_color(nf.get("signal", ""))
        print(f"  Sursa:            {D}{nf.get('source', 'N/A')}]{X}")
        if nf.get("volume_24h_usd"):
            vol_b = nf["volume_24h_usd"] / 1e9
            print(f"  Volum 24h:        {D}${vol_b:.2f}B USD{X}")
        if nf.get("volume_7d_change_pct") is not None:
            chg  = nf["volume_7d_change_pct"]
            col  = G if chg < -10 else (R if chg > 10 else D)
            sign = "+" if chg >= 0 else ""
            print(f"  Var volum 7d:     {col}{sign}{chg:.1f}%{X}  "
                  f"{D}(scadere = acumulare silentioasa){X}")
        if nf.get("tx_count_24h"):
            print(f"  Tranzactii 24h:   {D}{nf['tx_count_24h']:,}]{X}")
        if nf.get("netflow_proxy"):
            print(f"  Est. volum BTC:   {D}{nf['netflow_proxy']:,.0f} BTC{X}")
        sig_val = nf.get("signal", "N/A")
        sig_em  = "🟢" if "ACUMUL" in sig_val else ("🔴" if "DISTRIBU" in sig_val else "🟡")
        print(f"  {sig_em} Semnal:  {sc}{B}{sig_val}]{X}")

    # ── Treasury ──────────────────────────────────────────────────────
    tr = onchain.get("treasury", {})
    if tr and not tr.get("error"):
        _section(f"🏦 CORPORATE TREASURY  [{tr.get('ticker','?')}]")
        print(f"  Companie:    {B}{tr['company']}{X} ({tr['ticker']})")
        if tr.get("holdings"):
            print(f"  Holdings:    {C}{B}{tr['holdings']:,.0f} {symbol}]{X}")
        if tr.get("holdings_value_musd"):
            print(f"  Valoare pozitie: {C}{B}${tr['holdings_value_musd']:,.1f}M USD{X}")
        if tr.get("pct_supply") is not None:
            pct = tr["pct_supply"]
            col = G if pct > 1 else (Y if pct > 0.1 else D)
            print(f"  % Supply:    {col}{B}{pct:.4f}%{X}")
        if tr.get("last_purchase_date"):
            print(f"  Ultima data: {D}{tr['last_purchase_date']}{X}  {D}(SEC 8-K){X}")
        if tr.get("source"):
            print(f"  Sursa:       {D}{tr['source']}]{X}")

    print(f"\n{C}{_sep('=')}]{X}")
    print(f"{D}  ⚠️  Date educative. Nu constituie sfaturi financiare.{X}")
    print(f"{C}{_sep('=')}{X}\n")


# ========================= 5. Discord =========================
def send_discord_report(price, etf_data, onchain: Dict, symbol: str = "BTC"):
    if not WEBHOOK_URL:
        if DEBUG:
            print(f"{D}DISCORD_WEBHOOK nu este setat; omit trimiterea.{X}")
        return

    now  = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    nf   = onchain.get("netflow", {})
    w7   = etf_data.get("_7d_summary", {})
    ICON = "🟠" if symbol == "BTC" else "🔷"

    SEP  = "─" * 44
    SEP2 = "━" * 44

    def sign(v): return "+" if v >= 0 else ""

    lines = []

    # ── HEADER ──────────────────────────────────────────────────
    lines.append(f"**{ICON} RAPORT {symbol}  |  {now}**")
    if price:
        lines.append(f"💰 **{symbol}:** `${price:,.2f} USD`")
    lines.append(f"`{SEP2}`")

    # ── ETF ─────────────────────────────────────────────────────
    lines.append(f"**📊 ETF  |  {etf_data.get('date','N/A')}**")
    if etf_data.get("error") or etf_data.get("total_net_musd") is None:
        lines.append("  date indisponibile")
    elif etf_data.get("all_zero"):
        lines.append("  weekend / sarbatoare")
    else:
        total = etf_data["total_net_musd"]
        lines.append(f"  📅 Azi:   `{sign(total)}{total:.1f}M`  "
                     f"({etf_data.get('n_positive',0)} in / {etf_data.get('n_negative',0)} out)")
        # [R7] Marcare estimare yfinance
        if etf_data.get("method") == "yfinance_proxy" or "yfinance" in etf_data.get("source", "").lower():
            lines.append("  ⚠️ **Date ETF sunt ESTIMARI din volum, NU fluxuri reale!**")

        if w7 and not w7.get("error"):
            t7   = w7["total_7d_musd"]
            t30  = w7["total_30d_musd"]
            t1y  = w7.get("total_1y_musd")
            b30  = w7.get("top_buyer30")
            s30e = w7.get("top_seller30")
            b1y  = w7.get("top_buyer1y")
            s1ye = w7.get("top_seller1y")

            lines.append(f"  📈 7z:   `{sign(t7)}{t7:.1f}M`  ({w7['n_7d']} zile)")
            lines.append(f"  📆 30z:  `{sign(t30)}{t30:.1f}M`  ({w7['n_30d']} zile)")
            if b30:
                lines.append(f"  🟢 30z+: {b30['name']} ({b30['ticker']})  `+{b30['musd']:.1f}M`")
            if s30e:
                lines.append(f"  🔴 30z-: {s30e['name']} ({s30e['ticker']})  `{s30e['musd']:.1f}M`")

            # ── 1 AN ─────────────────────────────────────────────
            if t1y is not None:
                from_dt = w7.get("1y_from_date", "")
                lines.append(f"`{SEP}`")
                lines.append(f"**📅 1 AN  ({from_dt} → azi)**")
                lines.append(f"  Total net:  `{sign(t1y)}{t1y:.1f}M USD`  ({w7.get('n_1y',0)} zile)")
                if b1y:
                    lines.append(f"  🟢 Top +: {b1y['name']} ({b1y['ticker']})  `+{b1y['musd']:.1f}M`")
                if s1ye:
                    lines.append(f"  🔴 Top -: {s1ye['name']} ({s1ye['ticker']})  `{s1ye['musd']:.1f}M`")
                # Nu afisam breakdown in Discord (prea lung)

    lines.append(f"`{SEP}`")

    # ── Volum tranzactionare (proxy) ─────────────────────────────────
    lines.append("**⛓️ VOLUM TRANZACTIONARE (PROXY)**")
    if not nf.get("error") or nf.get("volume_24h_usd"):
        if nf.get("volume_24h_usd"):
            lines.append(f"  Vol 24h:  `${nf['volume_24h_usd']/1e9:.2f}B`")
        if nf.get("volume_7d_change_pct") is not None:
            chg = nf["volume_7d_change_pct"]
            lines.append(f"  Vol 7d:   `{sign(chg)}{chg:.1f}%`")
        if nf.get("tx_count_24h"):
            lines.append(f"  Tx 24h:   `{nf['tx_count_24h']:,}`")
        sig    = nf.get("signal", "N/A")
        sig_em = "🟢" if "ACUMUL" in sig else ("🔴" if "DISTRIBU" in sig else "🟡")
        lines.append(f"  {sig_em} `{sig}`")
    else:
        lines.append("  indisponibil")

    lines.append("")

    # ── TREASURY ─────────────────────────────────────────────────
    tr = onchain.get("treasury", {})
    if tr and not tr.get("error"):
        lines.append(f"**🏦 TREASURY  |  {tr.get('ticker','?')}**")
        lines.append(f"  {tr['company']} ({tr['ticker']})")
        if tr.get("holdings"):
            lines.append(f"  Holdings:  `{tr['holdings']:,.0f} {symbol}`")
        if tr.get("holdings_value_musd"):
            lines.append(f"  Valoare pozitie:  `${tr['holdings_value_musd']:,.1f}M USD`")
        if tr.get("pct_supply") is not None:
            lines.append(f"  % Supply:  `{tr['pct_supply']:.4f}%`")
        if tr.get("last_purchase_date"):
            lines.append(f"  Ultima achizitie: `{tr['last_purchase_date']}`  _(SEC 8-K)_")

    lines.append(f"`{SEP2}`")

    # ── TRIMITERE ────────────────────────────────────────────────
    content_msg = "\n".join(lines)

    def split_msg(text: str, limit: int = 1990) -> List[str]:
        parts = []
        while len(text) > limit:
            cut = text.rfind("\n", 0, limit)
            if cut == -1:
                cut = limit
            parts.append(text[:cut])
            text = text[cut:].lstrip("\n")
        if text:
            parts.append(text)
        return parts

    try:
        for chunk in split_msg(content_msg):
            r = requests.post(WEBHOOK_URL, json={"content": chunk}, timeout=15)
            if r.status_code not in (200, 204):
                print(f"{R}! Eroare Discord ({r.status_code}): {r.text[:200]}]{X}")
                return
            time.sleep(0.3)
        print(f"{G}OK Raport trimis pe Discord (text pur)!{X}")
    except Exception as e:
        print(f"{R}! Exceptie Discord: {e}]{X}")


# ========================= MAIN =========================

def run_report(symbol: str) -> None:
    global SYMBOL, cfg, KNOWN_ETFS

    # Permite apelarea run_report() si din alte scripturi, nu doar prin main().
    if not getattr(run_report, "_db_initialized", False):
        try:
            init_database()
            run_report._db_initialized = True
        except sqlite3.Error as e:
            print(f"{Y}Atentie: SQLite indisponibil ({e}); raportul continua fara cache local.{X}")

    SYMBOL     = symbol.upper()
    cfg        = ETF_MAP.get(SYMBOL, ETF_MAP["BTC"])
    KNOWN_ETFS = set(cfg["etfs"].keys())

    ICON = "🟠" if SYMBOL == "BTC" else "🔷"
    print(f"\n{B}{C}  {ICON} Analiza {SYMBOL} — start...{X}")
    t0 = time.time()

    print(f"\n  {D}[1/4] Pret curent...{X}", end="", flush=True)
    price = get_current_price()
    print(f" {G}${price:,.2f}{X}" if price else f" {Y}N/A{X}")

    print(f"  {D}[2/4] Date ETF Farside...{X}", end="", flush=True)
    etf_data = get_etf_flows(price)
    etf_data["_7d_summary"] = _compute_7d_summary(etf_data)
    src_ok = not etf_data.get("error")
    print(f" {G if src_ok else R}[{etf_data['source']}]{X}")

    print(f"  {D}[3/4] Volum tranzactionare...{X}", end="", flush=True)
    nf = get_exchange_netflow()
    print(f" {G if not nf.get('error') else Y}{nf.get('signal','?')}]{X}")

    print(f"  {D}[4/4] Corporate Treasury...{X}", end="", flush=True)
    treasury = get_corporate_treasury(SYMBOL, price)
    t_ok = not treasury.get("error") and treasury.get("holdings")
    print(f" {G if t_ok else Y}{treasury.get('company','?')} "
          f"{'%.0f' % treasury['holdings'] + ' ' + SYMBOL if t_ok else 'N/A'}]{X}")

    onchain = {"netflow": nf, "treasury": treasury}

    print(f"\n  {D}Date colectate in {round(time.time()-t0, 1)}s{X}")
    print_report(price, etf_data, onchain, symbol=SYMBOL)
    send_discord_report(price, etf_data, onchain, symbol=SYMBOL)


def main():
    try:
        init_database()
        run_report._db_initialized = True
        if DEBUG:
            print(f"{D}[DB] Baza SQLite: {DB_PATH}]{X}")
    except sqlite3.Error as e:
        print(f"{Y}Atentie: baza SQLite nu a putut fi initializata: {e}. Continui fara persistenta.{X}")

    SEP = "═" * 68
    print(f"\n{B}{C}{SEP}]{X}")
    print(f"{B}{C}  📡 RAPORT ZILNIC  —  BTC + ETH{X}")
    print(f"{B}{C}{SEP}]{X}")

    run_report("BTC")

    print(f"\n{B}{C}{SEP}]{X}")
    print(f"{B}{C}  ─── ETH ───────────────────────────────────────────────────────{X}")
    print(f"{B}{C}{SEP}]{X}")

    time.sleep(3)
    run_report("ETH")


if __name__ == "__main__":
    main()
