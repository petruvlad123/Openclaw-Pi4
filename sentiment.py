"""
MARKET SENTIMENT ANALYZER v4.5

v4.5:
- DE URMARIT, VIX: doar peste 30
- DE URMARIT, US2Y / US10Y: doar la salt zilnic relativ de minim 5% / 10%
- DE URMARIT, USDT: peste 7% (top istoric ~9%) sau sub 6% (suport 4%)

v4.4:
- US2Y si diferenta 10Y-2Y (FRED DGS2 / DGS10, aceeasi zi)
- Inversiunea curbei: adancime, durata si minimul perioadei
- Inversiunea se incheie dupa 3 observatii consecutive cu diferenta >= 0

v4.3:
- Fear & Greed: arata de cate zile e in zona de frica / lacomie (si in extrema)
- DE URMARIT: F&G apare doar dupa minim 14 zile in zona extrema
- Perioada se reseteaza dupa 3 valori zilnice consecutive iesite spre neutru
- Zilele se calculeaza din istoricul sursei (CNN: doar zilele luni-vineri)

v4.2:
- Card Discord: calendarul are acelasi stil ca restul sectiunilor
- Nota despre datele de rezerva apare doar daca un rand afisat le foloseste

v4.1:
- Dominanta ETH in raport

v4.0:
- Discord: raport sub forma de card (embed)
- --discord-test: trimite cardul fara a salva fisierul sau istoricul

v3.9:
- Emoji la titlurile sectiunilor si la comentarii

v3.8:
- Aspect sobru, coloane aliniate (bloc de cod in Discord)
- Comentariile sunt grupate in sectiunea DE URMARIT

v3.7:
- Aspect nou; comentarii doar la valori care ies din zona obisnuita

v3.6:
- Raport: doar sectiunile alese, cu explicatii
- Scorurile se calculeaza si se salveaza in SQLite, dar nu se afiseaza

v3.5:
- Raport compact
- IPO: doar cele neevaluate inca, cu data in urmatoarele 30 de zile

v3.4:
- Calendar CPI / Employment: API oficial FRED (cheie gratuita)
- BLS iCal doar cu User-Agent care include emailul de contact; fara imitare de browser
- CMC optional: fara cheie nu mai apare ca eroare

Modificari fata de v3.2:
- Calendar BLS: iCal -> pagini HTML -> rezerva statica (marcata in raport)
- Rata somajului SUA (BLS Public API v1, fara cheie)
- FOMC: sedinte pe doua luni; exclude 26-27.10.2027 (fara decizie)
- Event Risk = N/A fara calendar; marcat INCOMPLET daca e PARTIAL
- Dominanta: CoinGecko /global ca rezerva pentru CMC
- IPO: eroarea e separata de lista goala
- SQLite UPSERT, Discord taiat pe linii, cod de iesire 1 la eroare
- Data cotatiei Yahoo, incarcare .env, motivul erorilor in raport

Dependinte: pip install aiohttp
Variabile (mediu sau .env langa script):
    FRED_API_KEY       recomandat (calendar CPI / Employment, US2Y)
    DISCORD_WEBHOOK    optional
    CMC_API_KEY        optional
    BLS_CONTACT_EMAIL  optional (rezerva BLS iCal)

Test fara Discord, fisier TXT si SQLite:
    python3 sentiment_v4_5.py --test
"""

import asyncio
import os
import re
import sqlite3
import sys
from datetime import datetime, timezone, date, time
from html.parser import HTMLParser
from zoneinfo import ZoneInfo

import aiohttp


# ============================================================
# CONFIGURATIE
# ============================================================

def load_env_file():
    """Incarca .env de langa script (cron nu mosteneste mediul shell-ului)."""
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    if not os.path.isfile(path):
        return
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.replace("export ", "").strip()
            if not os.environ.get(key):
                os.environ[key] = value.strip().strip("\"'")


load_env_file()

CONFIG = {
    "version": "4.5",
    "vix_alert": 30,
    # variatie relativa a dobanzii fata de sesiunea anterioara, in %
    "rate_jump_pct": 5,
    "rate_big_jump_pct": 10,
    "usdt_high": 7,
    "usdt_top": 9,
    "usdt_low": 6,
    "usdt_support": 4,
    "yc_reset_days": 3,     # observatii consecutive >= 0 care inchid inversiunea
    "yc_history_start": "2000-01-01",
    "fg_alert_days": 14,    # zile calendaristice in extrema (21 = 3 saptamani)
    "fg_reset_days": 3,     # valori consecutive in afara zonei pentru resetare
    "fg_history_limit": 400,
    "ipo_window_days": 30,
    "fred_api_key": os.getenv("FRED_API_KEY") or "7bf70cdd18ef3af6add2e49be98bf021",
    "bls_contact_email": os.getenv("BLS_CONTACT_EMAIL", ""),
    "output_dir": os.getenv("SENTIMENT_OUTPUT_DIR", "/home/pi/productie/raport_sentiment/"),
    "database": os.getenv("SENTIMENT_DB", "/home/pi/productie/raport_sentiment/sentiment.db"),
    "cmc_api_key": os.getenv("CMC_API_KEY", ""),
    # Discord webhook: poate fi suprascris prin variabila de mediu DISCORD_WEBHOOK.
    # Daca nu este setata, se foloseste implicit webhook-ul configurat mai jos.
    "discord_webhook": os.getenv(
        "DISCORD_WEBHOOK",
        "https://discord.com/api/webhooks/1495438191405039728/xvjJDYdRuV9Ltq2TDVgjNCcl9nyFYqXO4_aRFCysZsSH741Me55F15Zvq2JbMmq5_9_U",
    ),
    "momentum_range": 0.05,
    "macro_momentum_range": 0.01,
    "us10y_point_range": 0.10,
    "minimum_data_quality": 60,
    "ipo_deal_alert_b": 1.5,
    "ipo_mcap_threshold_b": 100,
    "ipo_float_min": 0.02,
    "ipo_float_max": 0.10,
    "weights": {
        "dxy": 0.10, "vix": 0.10, "us10y": 0.05,
        "cnn_fg": 0.10, "sp500": 0.05, "nasdaq": 0.05,
        "crypto_fg": 0.10, "btc_momentum": 0.10, "eth_momentum": 0.15,
        "altseason": 0.10, "usdt_dominance": 0.10,
    },
}

HEADERS = {"User-Agent": "Mozilla/5.0", "Accept": "application/json"}

BROWSER_HEADERS = {
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/128.0 Safari/537.36"),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
}

STABLECOINS = {
    "usdt", "usdc", "dai", "busd", "tusd", "usde", "usds", "usdd",
    "frax", "usdp", "gusd", "fdusd", "pyusd", "crvusd", "susd",
}
WRAPPED_COINS = {"wbtc", "weth", "steth", "wsteth", "cbeth", "reth", "wbnb"}

ET = ZoneInfo("America/New_York")
BUCHAREST = ZoneInfo("Europe/Bucharest")

# Ultima eroare pentru fiecare sursa, afisata in raport
ERRORS = {}


# ============================================================
# HELPERS
# ============================================================

def clamp(value, minimum=0, maximum=100):
    return max(minimum, min(maximum, value))


def safe_float(value):
    try:
        if value is None:
            return None
        result = float(value)
        return None if result != result else result
    except (ValueError, TypeError):
        return None


def normalize_momentum(change, range_value=None):
    if change is None:
        return None
    if range_value is None:
        range_value = CONFIG["momentum_range"]
    if range_value <= 0:
        return 50.0
    return clamp((change + range_value) / (2 * range_value) * 100)


def get_sentiment_label(score):
    if score <= 20:
        return "EXTREME FEAR"
    if score <= 40:
        return "FEAR"
    if score <= 59:
        return "NEUTRAL"
    if score <= 79:
        return "GREED"
    return "EXTREME GREED"


def get_altseason_label(index):
    if index >= 75:
        return "ALTCOIN SEASON"
    if index >= 25:
        return "MIXED / TRANSITION"
    return "BITCOIN SEASON"


def get_vix_score(value):
    if value < 15:
        return 90, "LOW"
    if value <= 20:
        return 65, "MEDIUM"
    if value <= 30:
        return 35, "HIGH"
    return 10, "EXTREME"


def format_score(value):
    return "N/A" if value is None else f"{value:.1f}/100"


def parse_billions(value):
    if not value:
        return 0.0
    clean = str(value).replace("$", "").replace(",", "").upper().strip()
    try:
        for suffix, divisor in (("B", 1), ("M", 1000), ("K", 1000000)):
            if clean.endswith(suffix):
                return float(clean[:-1]) / divisor
        number = float(clean)
        return number / 1e9 if number > 1000 else number
    except (ValueError, TypeError):
        return 0.0


def parse_price_range(value):
    numbers = re.findall(r"\d+(?:\.\d+)?", str(value or "").replace(",", ""))
    if not numbers:
        return None
    return sum(float(x) for x in numbers) / len(numbers)


def weighted_score(values):
    available = [(s, w) for s, w in values.values() if s is not None]
    total = sum(w for _, w in available)
    if total <= 0:
        return None, 0.0
    expected = sum(w for _, w in values.values())
    result = sum(s * w for s, w in available) / total
    return round(result, 2), round(total / expected * 100, 1)


# ============================================================
# HTTP
# ============================================================

async def request(session, name, url, headers=None, as_json=True, timeout=20, retries=1):
    """Cerere GET comuna. Nu afiseaza antetele (contin cheia API)."""
    for attempt in range(retries + 1):
        try:
            async with session.get(
                url,
                headers=headers or HEADERS,
                timeout=aiohttp.ClientTimeout(total=timeout),
            ) as response:
                if response.status == 200:
                    result = (await response.json(content_type=None)
                              if as_json else await response.text())
                    ERRORS.pop(name, None)
                    return result
                body = (await response.text())[:150].replace("\n", " ")
                ERRORS[name] = f"HTTP {response.status}"
                print(f"[WARN] {name}: HTTP {response.status} | {body}")
                if response.status not in (429, 500, 502, 503, 504):
                    return None
        except asyncio.TimeoutError:
            ERRORS[name] = "Timeout"
            print(f"[WARN] {name}: timeout")
        except Exception as error:
            ERRORS[name] = type(error).__name__
            print(f"[WARN] {name}: {type(error).__name__}")
        if attempt < retries:
            await asyncio.sleep(2)
    return None


def parse_failed(name, error):
    ERRORS.setdefault(name, f"Format neasteptat ({type(error).__name__})")
    print(f"[WARN] {name}: parsare esuata: {error}")
    return None


# ============================================================
# DURATA IN ZONELE FEAR & GREED
# ============================================================

# Aceleasi limite ca in fear_greed_text
FG_ZONES = {
    "extreme_fear": lambda v: v <= 20,
    "fear": lambda v: v <= 40,
    "greed": lambda v: v > 59,
    "extreme_greed": lambda v: v >= 80,
}


def parse_fg_history(items, time_key, value_key, divisor=1):
    """Returneaza {data UTC: valoare}; la dubluri ramane cea mai noua."""
    points = []
    for item in items:
        stamp = safe_float(item.get(time_key))
        value = safe_float(item.get(value_key))
        if stamp is not None and value is not None:
            points.append((stamp / divisor, clamp(value)))
    return {datetime.fromtimestamp(stamp, timezone.utc).date(): value
            for stamp, value in sorted(points)}


def fg_streak(history, zone):
    """
    Perioada activa intr-o zona. Incepe la prima valoare din zona si se
    incheie doar dupa fg_reset_days valori consecutive in afara ei.
    """
    inside = FG_ZONES[zone]
    start, outside, previous = None, 0, None
    truncated, first_segment = False, True
    for day, value in sorted(history.items()):
        # gol mare in date: nu presupunem continuitate
        gap = previous is not None and (day - previous).days > 7
        if gap:
            start, outside, first_segment = None, 0, True
        if inside(value):
            if start is None:
                start = day
                truncated = first_segment  # poate fi inceput inainte de date
            outside = 0
        elif start is not None:
            outside += 1
            if outside >= CONFIG["fg_reset_days"]:
                start, outside = None, 0
        previous, first_segment = day, False
    if start is None:
        return None
    return {"days": (previous - start).days + 1, "pause": outside,
            "truncated": truncated}


def fg_duration(history, value, today, weekdays_only):
    """Adauga valoarea curenta in istoric si calculeaza perioadele."""
    if not history:
        return {}
    points = {d: v for d, v in history.items()
              if d <= today and not (weekdays_only and d.weekday() >= 5)}
    if not points or (today - max(points)).days > 7:
        return {}  # istoric invechit
    if not (weekdays_only and today.weekday() >= 5):
        points[today] = value
    return {zone: fg_streak(points, zone) for zone in FG_ZONES}


def fg_days_text(streak):
    prefix = "min. " if streak["truncated"] else ""
    unit = "zi" if streak["days"] == 1 and not prefix else "zile"
    return f"{prefix}{streak['days']} {unit}"


def fg_pause_text(streak):
    if not streak["pause"]:
        return ""
    return f" (pauza {streak['pause']}/{CONFIG['fg_reset_days']})"


def fg_describe(value, streaks):
    """Returneaza (text langa valoare, randuri suplimentare, alerte)."""
    label = fear_greed_text(value)
    extra, details, alerts = label, [], []
    for side, name, extreme_note in (
        ("fear", "frica", ", dar nu confirma un minim"),
        ("greed", "lacomie", ": atentie la corectii"),
    ):
        broad = streaks.get(side)
        extreme = streaks.get(f"extreme_{side}")
        current = FG_ZONES[side](value)
        in_extreme = FG_ZONES[f"extreme_{side}"](value)
        if current:
            main = extreme if in_extreme else broad
            if main:
                extra = f"{label} · {fg_days_text(main)}"
            if in_extreme and broad:
                details.append(f"in zona de {name}: {fg_days_text(broad)}")
        elif broad:  # iesire temporara, perioada nu s-a resetat
            details.append(
                f"{name}: {fg_days_text(broad)}{fg_pause_text(broad)}")
        if extreme and not in_extreme:
            details.append(f"{name} extrema: {fg_days_text(extreme)}"
                           f"{fg_pause_text(extreme)}")
        if extreme and extreme["days"] >= CONFIG["fg_alert_days"]:
            alerts.append(f"{name.capitalize()} extrema de {fg_days_text(extreme)}"
                          f"{fg_pause_text(extreme)}{extreme_note}")
    return extra, details, alerts


# ============================================================
# CNN SI CRYPTO F&G
# ============================================================

async def fetch_cnn_fg(session):
    headers = {
        **BROWSER_HEADERS,
        "Origin": "https://edition.cnn.com",
        "Referer": "https://edition.cnn.com/",
    }
    data = await request(
        session, "CNN F&G",
        "https://production.dataviz.cnn.io/index/fearandgreed/graphdata",
        headers=headers,
    )
    if data is None:
        return None
    try:
        score = safe_float(data.get("fear_and_greed", {}).get("score"))
        if score is None:
            score = safe_float(data["fear_and_greed_historical"]["data"][-1]["y"])
        if score is None:
            raise ValueError("scor lipsa")
    except Exception as error:
        return parse_failed("CNN F&G", error)
    try:
        history = parse_fg_history(
            data["fear_and_greed_historical"]["data"], "x", "y", 1000)
    except Exception as error:
        print(f"[WARN] CNN F&G istoric: {type(error).__name__}")
        history = {}
    if not history:
        ERRORS["CNN F&G istoric"] = "Indisponibil; durata nu poate fi calculata"
    return {"value": clamp(score), "history": history}


async def fetch_cmc(session, name, endpoint):
    key = CONFIG["cmc_api_key"]
    if not key:
        return None
    return await request(
        session, name, "https://pro-api.coinmarketcap.com" + endpoint,
        headers={"X-CMC_PRO_API_KEY": key, "Accept": "application/json"},
    )


async def fetch_cmc_fng(session):
    data = await fetch_cmc(session, "CMC F&G", "/v3/fear-and-greed/latest")
    if data is None:
        return None
    try:
        item = data["data"]
        if isinstance(item, list):
            item = item[0]
        value = safe_float(item["value"])
        if value is None:
            return None
    except Exception as error:
        return parse_failed("CMC F&G", error)
    history = {}
    past = await fetch_cmc(
        session, "CMC F&G istoric",
        f"/v3/fear-and-greed/historical?limit={CONFIG['fg_history_limit']}")
    if past is not None:
        try:
            history = parse_fg_history(past["data"], "timestamp", "value")
        except Exception as error:
            parse_failed("CMC F&G istoric", error)
    return {"value": clamp(value), "history": history}


async def fetch_alternative_fng(session):
    data = await request(
        session, "Alternative F&G",
        f"https://api.alternative.me/fng/?limit={CONFIG['fg_history_limit']}")
    if data is None:
        return None
    try:
        value = safe_float(data["data"][0]["value"])
        if value is None:
            return None
    except Exception as error:
        return parse_failed("Alternative F&G", error)
    try:
        history = parse_fg_history(data["data"], "timestamp", "value")
    except Exception as error:
        print(f"[WARN] Alternative F&G istoric: {type(error).__name__}")
        history = {}
    return {"value": clamp(value), "history": history}


async def fetch_cmc_global(session):
    data = await fetch_cmc(session, "CMC Global", "/v1/global-metrics/quotes/latest")
    if data is None:
        return None
    try:
        metrics = data["data"]
        return {
            "total_mcap": safe_float(metrics["quote"]["USD"]["total_market_cap"]),
            "btc_dominance": safe_float(metrics.get("btc_dominance")),
            "eth_dominance": safe_float(metrics.get("eth_dominance")),
        }
    except Exception as error:
        return parse_failed("CMC Global", error)


async def fetch_usdt_marketcap(session):
    data = await fetch_cmc(
        session, "CMC USDT",
        "/v1/cryptocurrency/quotes/latest?symbol=USDT&convert=USD",
    )
    if data is None:
        return None
    try:
        item = data["data"]["USDT"]
        if isinstance(item, list):
            item = item[0]
        return safe_float(item["quote"]["USD"]["market_cap"])
    except Exception as error:
        return parse_failed("CMC USDT", error)


# ============================================================
# COINGECKO
# ============================================================

async def fetch_coingecko_markets(session):
    url = ("https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd"
           "&order=market_cap_desc&per_page=100&page=1&sparkline=false"
           "&price_change_percentage=7d%2C30d")
    data = await request(session, "CoinGecko", url, timeout=25)
    return data if isinstance(data, list) and data else None


async def fetch_coingecko_global(session):
    data = await request(session, "CoinGecko Global", "https://api.coingecko.com/api/v3/global")
    if data is None:
        return None
    try:
        shares = data["data"]["market_cap_percentage"]
        return {key: safe_float(shares.get(key)) for key in ("btc", "eth", "usdt")}
    except Exception as error:
        return parse_failed("CoinGecko Global", error)


def analyze_coingecko(coins):
    if not coins:
        return {}, None
    result = {}
    for coin in coins:
        coin_id = coin.get("id")
        if coin_id not in ("bitcoin", "ethereum"):
            continue
        price = safe_float(coin.get("current_price"))
        change = safe_float(coin.get("price_change_percentage_7d_in_currency"))
        if price is not None:
            result[f"{coin_id}_price"] = price
        if change is not None:
            result[coin_id] = change / 100

    for period in ("30d", "7d"):
        key = f"price_change_percentage_{period}_in_currency"
        btc_change, altcoins = None, []
        for coin in coins:
            symbol = str(coin.get("symbol", "")).lower()
            change = safe_float(coin.get(key))
            if change is None or symbol in STABLECOINS or symbol in WRAPPED_COINS:
                continue
            if coin.get("id") == "bitcoin":
                btc_change = change
            elif coin.get("id") != "ethereum":
                altcoins.append(change)
        if btc_change is None or len(altcoins) < 20:
            continue
        outperformed = sum(1 for c in altcoins if c > btc_change)
        index = round(outperformed / len(altcoins) * 100)
        return result, {"index": index, "period": period,
                        "label": get_altseason_label(index)}
    return result, None


# ============================================================
# YAHOO FINANCE
# ============================================================

async def fetch_yahoo(session, name, tickers):
    for ticker in tickers:
        url = (f"https://query1.finance.yahoo.com/v8/finance/chart/{ticker}"
               "?range=1mo&interval=1d&includePrePost=false")
        data = await request(session, name, url)
        if data is None:
            continue
        try:
            chart = data["chart"]["result"][0]
            pairs = [
                (stamp, safe_float(close))
                for stamp, close in zip(chart["timestamp"],
                                        chart["indicators"]["quote"][0]["close"])
                if safe_float(close) is not None
            ]
            closes = [close for _, close in pairs]
            if len(closes) < 2 or closes[-2] == 0:
                raise ValueError("istoric insuficient")
            zone = ZoneInfo(chart.get("meta", {}).get("exchangeTimezoneName")
                            or "America/New_York")
            weekly = None
            if len(closes) >= 6 and closes[-6] > 0:
                weekly = (closes[-1] - closes[-6]) / closes[-6]
            ERRORS.pop(name, None)
            return {
                "price": closes[-1],
                "previous_price": closes[-2],
                "daily_change": (closes[-1] - closes[-2]) / closes[-2],
                "weekly_change": weekly,
                "date": datetime.fromtimestamp(pairs[-1][0], zone).date(),
            }
        except Exception as error:
            parse_failed(name, error)
    return None


# ============================================================
# CURBA DOBANZILOR 10Y-2Y (FRED)
# ============================================================

def parse_fred_series(data):
    """Returneaza {data: valoare}; FRED marcheaza zilele fara valoare cu '.'."""
    result = {}
    for item in data["observations"]:
        value = safe_float(item.get("value"))
        if value is not None:
            result[date.fromisoformat(item["date"])] = value
    if not result:
        raise ValueError("serie goala")
    return result


def inversion_streak(spreads):
    """
    Perioada de inversiune activa. Incepe la prima diferenta negativa si se
    incheie dupa yc_reset_days observatii consecutive >= 0.
    """
    items = sorted(spreads.items())
    start, outside, lowest = None, 0, None
    truncated = False
    for position, (day, spread) in enumerate(items):
        if spread < 0:
            if start is None:
                start, lowest = day, spread
                truncated = position == 0
            lowest = min(lowest, spread)
            outside = 0
        elif start is not None:
            outside += 1
            if outside >= CONFIG["yc_reset_days"]:
                start, outside, lowest = None, 0, None
    if start is None:
        return None
    return {"start": start, "days": (items[-1][0] - start).days + 1,
            "pause": outside, "lowest": lowest, "truncated": truncated}


def analyze_yield_curve(us2y, us10y):
    common = sorted(set(us2y) & set(us10y))
    if len(common) < 2:
        raise ValueError("date comune insuficiente")
    spreads = {d: round(us10y[d] - us2y[d], 2) for d in common}
    last, previous = common[-1], common[-2]
    return {"date": last, "us2y": us2y[last],
            "us2y_delta": us2y[last] - us2y[previous],
            "spread": spreads[last], "inversion": inversion_streak(spreads)}


async def fetch_yield_curve(session):
    key = CONFIG["fred_api_key"]
    if not key:
        ERRORS["FRED US2Y"] = "FRED_API_KEY lipseste"
        return None
    series = []
    for name, series_id in (("FRED US2Y", "DGS2"), ("FRED DGS10", "DGS10")):
        data = await request(
            session, name,
            "https://api.stlouisfed.org/fred/series/observations"
            f"?series_id={series_id}&api_key={key}&file_type=json"
            f"&observation_start={CONFIG['yc_history_start']}",
            timeout=30)
        if data is None:
            return None
        try:
            series.append(parse_fred_series(data))
        except Exception as error:
            # fara textul erorii: raspunsul sau URL-ul pot contine cheia
            ERRORS[name] = f"Format neasteptat ({type(error).__name__})"
            return None
    try:
        curve = analyze_yield_curve(*series)
    except Exception as error:
        ERRORS["FRED US2Y"] = f"Format neasteptat ({type(error).__name__})"
        return None
    if (datetime.now(timezone.utc).date() - curve["date"]).days > 10:
        ERRORS["FRED US2Y"] = f"Date vechi ({curve['date']:%d.%m.%Y})"
        return None
    return curve


# ============================================================
# RATA SOMAJULUI (BLS Public API v1)
# ============================================================

def parse_unemployment(data):
    if data.get("status") != "REQUEST_SUCCEEDED":
        raise ValueError(f"status BLS: {data.get('status')}")
    points = {}
    for item in data["Results"]["series"][0]["data"]:
        period = item.get("period", "")
        value = safe_float(item.get("value"))
        # M13 este media anuala; valorile lipsa vin ca '-'
        if re.fullmatch(r"M(0[1-9]|1[0-2])", period) and value is not None:
            points[(int(item["year"]), int(period[1:]))] = value
    if not points:
        raise ValueError("serie goala")
    year, month = max(points)
    previous_key = (year, month - 1) if month > 1 else (year - 1, 12)
    return {
        "value": points[(year, month)],
        "previous": points.get(previous_key),
        "period": f"{month:02d}.{year}",
    }


async def fetch_unemployment(session):
    data = await request(
        session, "BLS Unemployment",
        "https://api.bls.gov/publicAPI/v1/timeseries/data/LNS14000000",
    )
    if data is None:
        return None
    try:
        return parse_unemployment(data)
    except Exception as error:
        return parse_failed("BLS Unemployment", error)


# ============================================================
# CALENDAR ECONOMIC
# ============================================================

TITLES = {
    "CPI": "US CPI Report",
    "EMPLOYMENT": "US Employment Situation (Unemployment Rate + NFP)",
    "FOMC": "US FOMC Rate Decision",
}

# Rezerva: date verificate pe bls.gov la 28.11.2026, ora 08:30 ET.
# Se folosesc doar daca sursa live nu are evenimentul. BLS le poate modifica.
BLS_FALLBACK = (
    ("EMPLOYMENT", date(2026, 12, 4)),
    ("CPI", date(2026, 12, 10)),
    ("EMPLOYMENT", date(2027, 1, 8)),
    ("EMPLOYMENT", date(2027, 2, 5)),
    ("EMPLOYMENT", date(2027, 3, 5)),
)

# 26-27.10.2027: sedinta de strategie, fara decizie de politica monetara
FOMC_NO_DECISION = {date(2027, 10, 27)}


def make_event(category, when, source, fallback=False):
    when = when.astimezone(timezone.utc)
    return {"category": category, "title": TITLES[category],
            "datetime": when, "source": source, "fallback": fallback}


def bls_category(summary):
    """Potrivire stricta: exclude 'Employment Situation of Veterans'."""
    match = re.fullmatch(
        r"(?:the )?(consumer price index|employment situation)(?: for .+)?",
        summary.strip(), re.IGNORECASE,
    )
    if not match:
        return None
    return "CPI" if match.group(1).lower().startswith("consumer") else "EMPLOYMENT"


def parse_bls_ics(text):
    text = re.sub(r"\r?\n[ \t]", "", text)
    results = []
    for block in re.findall(r"BEGIN:VEVENT(.*?)END:VEVENT", text, re.DOTALL):
        summary = re.search(r"^SUMMARY[^:\n]*:(.*)$", block, re.MULTILINE)
        start = re.search(r"^DTSTART[^:\n]*:(\d{8}T\d{6})(Z?)", block, re.MULTILINE)
        if not summary or not start:
            continue
        category = bls_category(summary.group(1))
        if category:
            when = datetime.strptime(start.group(1), "%Y%m%dT%H%M%S")
            when = when.replace(tzinfo=timezone.utc if start.group(2) else ET)
            results.append(make_event(category, when, "BLS iCal"))
    return results


class TextParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.parts = []
        self.skip = 0

    def handle_starttag(self, tag, attrs):
        if tag in ("script", "style"):
            self.skip += 1

    def handle_endtag(self, tag):
        if tag in ("script", "style") and self.skip:
            self.skip -= 1

    def handle_data(self, data):
        text = " ".join(data.split())
        if text and not self.skip:
            self.parts.append(text)


def html_to_text(html):
    parser = TextParser()
    parser.feed(html)
    return "\n".join(parser.parts)


def parse_fomc(html):
    months = {m: i for i, m in enumerate(
        ("jan", "feb", "mar", "apr", "may", "jun",
         "jul", "aug", "sep", "oct", "nov", "dec"), 1)}
    name = (r"(?:January|February|March|April|May|June|July|August|September|"
            r"October|November|December|Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sept|Sep|"
            r"Oct|Nov|Dec)")
    meeting = re.compile(
        rf"\b({name})(?:\s*/\s*({name}))?\s+(\d{{1,2}})\s*[-–]\s*(\d{{1,2}})(?!\d)"
        r"(?!\s*,\s*\d{4})"  # ignora nota de subsol cu an explicit
    )
    text = html_to_text(html)
    headings = list(re.finditer(r"(\d{4})\s+FOMC\s+Meetings", text))
    results = []
    for position, heading in enumerate(headings):
        end = (headings[position + 1].start()
               if position + 1 < len(headings) else len(text))
        for match in meeting.finditer(text[heading.end():end]):
            month_name = match.group(2) or match.group(1)
            try:
                day = date(int(heading.group(1)),
                           months[month_name[:3].lower()], int(match.group(4)))
            except ValueError:
                continue
            if day not in FOMC_NO_DECISION:
                results.append(make_event(
                    "FOMC", datetime.combine(day, time(14, 0), ET), "Federal Reserve"))
    return results


def upcoming(events, now):
    unique = {(e["category"], e["datetime"]): e for e in events if e["datetime"] > now}
    return sorted(unique.values(), key=lambda e: e["datetime"])


FRED_RELEASES = {"CPI": 10, "EMPLOYMENT": 50}


def parse_fred_dates(data, category):
    """FRED da doar data; ora 08:30 ET este ora obisnuita BLS."""
    return [
        make_event(category,
                   datetime.combine(date.fromisoformat(item["date"]), time(8, 30), ET),
                   "FRED (data; ora standard 08:30 ET)")
        for item in data["release_dates"]
    ]


async def fetch_fred_events(session, now):
    key = CONFIG["fred_api_key"]
    if not key:
        return []
    events = []
    for category, release_id in FRED_RELEASES.items():
        name = f"FRED {category}"
        url = ("https://api.stlouisfed.org/fred/release/dates"
               f"?release_id={release_id}&api_key={key}&file_type=json"
               "&include_release_dates_with_no_data=true"
               f"&realtime_start={now.astimezone(ET).year}-01-01"
               "&sort_order=asc&limit=1000")
        data = await request(session, name, url)
        if data is None:
            continue
        try:
            found = upcoming(parse_fred_dates(data, category), now)
            if not found:
                ERRORS[name] = "Nicio data viitoare in raspuns"
            events += found
        except Exception as error:
            # fara textul erorii: URL-ul contine cheia
            ERRORS[name] = f"Format neasteptat ({type(error).__name__})"
    return events


async def fetch_bls_events(session, now):
    """FRED, apoi BLS iCal pentru categoriile lipsa."""
    events = await fetch_fred_events(session, now)
    found = {e["category"] for e in events}
    email = CONFIG["bls_contact_email"]
    if found != set(FRED_RELEASES) and email:
        text = await request(
            session, "BLS iCal", "https://www.bls.gov/schedule/news_release/bls.ics",
            headers={"User-Agent": f"MarketSentimentAnalyzer/3.4 ({email})",
                     "Accept": "text/calendar"},
            as_json=False, timeout=25, retries=0,
        )
        if text:
            events += [e for e in parse_bls_ics(text) if e["category"] not in found]
    elif not found and not CONFIG["fred_api_key"]:
        ERRORS["Calendar CPI/Employment"] = "FRED_API_KEY lipseste; folosesc rezerva"
    return upcoming(events, now)


def merge_fallback(live, now):
    """Completeaza lunile lipsa cu datele de rezerva."""
    covered = {(e["category"], e["datetime"].year, e["datetime"].month) for e in live}
    extra = [
        make_event(category, datetime.combine(day, time(8, 30), ET),
                   "Rezerva statica BLS (verificata 28.11.2026)", True)
        for category, day in BLS_FALLBACK
        if (category, day.year, day.month) not in covered
    ]
    return upcoming(live + extra, now)


def calendar_state(bls_live, fed_live, now):
    """OK doar daca fiecare categorie are un eveniment live apropiat."""
    limits = {"CPI": 50, "EMPLOYMENT": 50, "FOMC": 90}
    missing = [
        category for category, days in limits.items()
        if not any(e["category"] == category and (e["datetime"] - now).days <= days
                   for e in bls_live + fed_live)
    ]
    events = merge_fallback(bls_live, now) + fed_live
    events = upcoming(events, now)
    if not events:
        status = "UNAVAILABLE"
    else:
        status = "PARTIAL" if missing else "OK"
    return {"status": status, "events": events, "missing": missing}


async def fetch_events(session):
    now = datetime.now(timezone.utc)

    async def fed():
        html = await request(
            session, "Fed Calendar",
            "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm",
            headers={**BROWSER_HEADERS, "Accept": "text/html"},
            as_json=False, timeout=25,
        )
        return upcoming(parse_fomc(html), now) if html else []

    results = await asyncio.gather(
        fetch_bls_events(session, now), fed(), return_exceptions=True)
    clean = []
    for result in results:
        if isinstance(result, Exception):
            print(f"[WARN] Calendar: {result}")
            result = []
        clean.append(result)
    return calendar_state(clean[0], clean[1], now)


def calculate_event_risk(events, now):
    future = upcoming(events, now)
    if not future:
        return None
    hours = (future[0]["datetime"] - now).total_seconds() / 3600
    for limit, risk in ((24, 70), (48, 50), (168, 30), (336, 15)):
        if hours <= limit:
            return risk
    return 0


def format_countdown(event, now):
    seconds = max(0, int((event["datetime"] - now).total_seconds()))
    days, rest = divmod(seconds, 86400)
    hours, rest = divmod(rest, 3600)
    return f"{days}d {hours}h {rest // 60}m"


# ============================================================
# IPO
# ============================================================

def upcoming_ipos(ipos, today):
    """Doar IPO-uri viitoare (azi + 30 zile). Fara data = excluse."""
    result = []
    for ipo in ipos:
        if ipo["section"] == "priced":
            continue
        try:
            day = datetime.strptime(ipo["date"], "%m/%d/%Y").date()
        except (ValueError, TypeError):
            continue
        if 0 <= (day - today).days <= CONFIG["ipo_window_days"]:
            result.append({**ipo, "day": day})
    return sorted(result, key=lambda item: item["day"])


def extract_ipo_rows(data):
    """Returneaza None daca structura nu e recunoscuta."""
    raw = data.get("data") if isinstance(data, dict) else None
    if not isinstance(raw, dict):
        return None
    rows, recognized = [], False
    for section in ("upcoming", "priced", "filed"):
        block = raw.get(section)
        if not isinstance(block, dict):
            continue
        table = block.get(f"{section}Table", block)
        if isinstance(table, dict) and "rows" in table:
            recognized = True
            rows += [(section, row) for row in table["rows"] or []]
    return rows if recognized else None


async def fetch_ipos(session):
    """None = sursa indisponibila; [] = niciun IPO eligibil."""
    data = await request(
        session, "Nasdaq IPO", "https://api.nasdaq.com/api/ipo/calendar",
        headers={**BROWSER_HEADERS, "Origin": "https://www.nasdaq.com",
                 "Referer": "https://www.nasdaq.com/"},
    )
    if data is None:
        return None
    rows = extract_ipo_rows(data)
    if rows is None:
        ERRORS["Nasdaq IPO"] = "Structura JSON necunoscuta"
        return None

    results = []
    for section, row in rows:
        exchange = str(row.get("proposedExchange") or row.get("exchange") or "").upper()
        if "NASDAQ" not in exchange and "NYSE" not in exchange:
            continue
        deal = parse_billions(
            row.get("dollarValueOfSharesOffered") or row.get("dealValue"))
        if deal == 0:
            shares = safe_float(str(row.get("sharesOffered", "")).replace(",", ""))
            price = parse_price_range(
                row.get("proposedSharePrice") or row.get("priceRange"))
            if shares is not None and price is not None:
                deal = shares * price / 1e9
        notes = " ".join(str(row.get(f, "")) for f in
                         ("ipoType", "listingType", "notes")).lower()
        direct = any(t in notes for t in ("direct listing", "spin-off", "spinoff"))
        low = deal / CONFIG["ipo_float_max"]
        high = deal / CONFIG["ipo_float_min"]
        mega = low >= CONFIG["ipo_mcap_threshold_b"]
        if not (deal >= CONFIG["ipo_deal_alert_b"] or mega or direct):
            continue
        results.append({
            "company": row.get("companyName", "N/A"),
            "ticker": row.get("proposedTickerSymbol") or row.get("symbol") or "TBD",
            "exchange": exchange, "section": section, "deal": deal,
            "low": low, "high": high, "mega": mega, "direct": direct,
            "date": (row.get("expectedPriceDate") or row.get("pricedDate")
                     or row.get("filedDate") or "TBD"),
        })
    return sorted(results, key=lambda item: item["deal"], reverse=True)


# ============================================================
# INTERPRETARE
# ============================================================

def interpret_market(vix, cnn_fg, crypto_fg, dxy, us10y, spy, qqq,
                     btc, eth, usdt_dom, altseason):
    signals = []

    def add(level, title, message):
        signals.append((level, title, message))

    if vix:
        value = vix["price"]
        if value >= 40:
            add("HIGH", "PANIC / EXTREME VOLATILITY",
                "VIX peste 40. Stres extrem. Poate crea oportunitati de acumulare "
                "graduala, dar nu confirma un minim al pietei.")
        elif value >= 30:
            add("HIGH", "VIX EXTREME - OPPORTUNITY WATCH",
                "VIX peste 30. Context potential favorabil acumularii graduale, "
                "nu semnal automat.")
        elif value < 12:
            add("MEDIUM", "LOW VOLATILITY / COMPLACENCY",
                "VIX sub 12. Poate indica subestimarea riscului.")
        elif value < 15:
            add("LOW", "LOW MARKET VOLATILITY",
                "Mediu relativ calm, dar riscul nu dispare.")

    if cnn_fg is not None:
        if cnn_fg <= 20:
            add("HIGH", "EQUITY EXTREME FEAR",
                "CNN F&G cel mult 20. Sentiment foarte negativ pe actiuni.")
        elif cnn_fg >= 80:
            add("MEDIUM", "EQUITY EXTREME GREED",
                "CNN F&G cel putin 80. Atentie la riscul de corectie.")

    if crypto_fg is not None:
        if crypto_fg <= 20:
            add("HIGH", "CRYPTO EXTREME FEAR",
                "Crypto F&G cel mult 20. Nu confirma un minim BTC.")
        elif crypto_fg >= 80:
            add("MEDIUM", "CRYPTO EXTREME GREED",
                "Crypto F&G cel putin 80. Risc de supraincalzire.")

    if dxy:
        if dxy["daily_change"] >= 0.005:
            add("MEDIUM", "STRONG US DOLLAR",
                "DXY creste puternic; presiune posibila pe activele riscante.")
        elif dxy["daily_change"] <= -0.005:
            add("LOW", "WEAKENING US DOLLAR",
                "DXY scade puternic; context potential favorabil.")

    delta = us10y["price"] - us10y["previous_price"] if us10y else None
    if delta is not None:
        if delta >= 0.05:
            add("MEDIUM", "RISING US TREASURY YIELDS",
                "US10Y +5 bps sau mai mult in ultima sesiune disponibila.")
        elif delta <= -0.05:
            add("LOW", "FALLING US TREASURY YIELDS",
                "US10Y -5 bps sau mai mult in ultima sesiune disponibila.")

    for label, data in (("S&P 500", spy), ("NASDAQ", qqq)):
        if data and data["weekly_change"] is not None:
            if data["weekly_change"] <= -0.05:
                add("MEDIUM", f"{label} WEEKLY WEAKNESS",
                    "Scadere de cel putin 5% in cinci sesiuni.")
            elif data["weekly_change"] >= 0.05:
                add("LOW", f"{label} STRONG MOMENTUM",
                    "Crestere de cel putin 5% in cinci sesiuni.")

    if btc is not None and eth is not None:
        if btc > 0 and eth > 0:
            add("LOW", "CRYPTO MOMENTUM POSITIVE", "BTC si ETH pozitive pe 7 zile.")
        elif btc < 0 and eth < 0:
            add("MEDIUM", "CRYPTO MOMENTUM NEGATIVE", "BTC si ETH negative pe 7 zile.")

    if usdt_dom is not None:
        if usdt_dom >= 7:
            add("MEDIUM", "HIGH USDT DOMINANCE",
                "Peste 7%; poate reflecta pozitionare defensiva.")
        elif usdt_dom <= 3:
            add("LOW", "LOW USDT DOMINANCE",
                "Sub 3%; singura nu dovedeste intrari de capital.")

    if altseason:
        if altseason["index"] >= 75:
            add("MEDIUM", "ALTCOIN SEASON",
                "Cel putin 75% dintre altcoins analizate au depasit BTC.")
        elif altseason["index"] <= 25:
            add("LOW", "BITCOIN SEASON", "BTC depaseste majoritatea altcoins.")

    if vix and vix["price"] >= 30 and cnn_fg is not None and cnn_fg <= 20:
        add("HIGH", "EQUITY CAPITULATION WATCH",
            "VIX ridicat si frica extrema simultan.")

    # Prag +3% BTC: euristica, netestata pe istoric
    if crypto_fg is not None and crypto_fg <= 20 and btc is not None and btc >= 0.03:
        add("MEDIUM", "CRYPTO FEAR WITH POSITIVE BTC MOMENTUM",
            "Divergenta de urmarit; nu confirma o inversare.")

    if dxy and delta is not None and dxy["daily_change"] >= 0.005 and delta >= 0.05:
        add("HIGH", "MACRO PRESSURE", "DXY si US10Y cresc simultan.")

    order = {"HIGH": 0, "MEDIUM": 1, "LOW": 2}
    return sorted(signals, key=lambda s: order[s[0]])


# ============================================================
# SQLITE SI DISCORD
# ============================================================

def save_history(record):
    """Un rand pe zi; ultima rulare inlocuieste valorile anterioare."""
    columns = ("report_date", "timestamp", "global_score", "macro_score",
               "equity_score", "crypto_score", "structure_score", "event_risk",
               "data_quality", "btc_price", "eth_price", "vix", "dxy", "us10y")
    directory = os.path.dirname(CONFIG["database"])
    if directory:
        os.makedirs(directory, exist_ok=True)
    connection = sqlite3.connect(CONFIG["database"], timeout=10)
    try:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA synchronous=NORMAL")
        definitions = ", ".join(
            ["report_date TEXT PRIMARY KEY", "timestamp TEXT"]
            + [f"{c} REAL" for c in columns[2:]])
        connection.execute(
            f"CREATE TABLE IF NOT EXISTS sentiment_history ({definitions})")
        updates = ", ".join(f"{c}=excluded.{c}" for c in columns[1:])
        connection.execute(
            f"INSERT INTO sentiment_history ({', '.join(columns)}) "
            f"VALUES ({', '.join('?' * len(columns))}) "
            f"ON CONFLICT(report_date) DO UPDATE SET {updates}",
            [record[c] for c in columns])
        connection.commit()
    finally:
        connection.close()


def split_message(report, limit=1900):
    chunks, current = [], ""
    for line in report.splitlines(keepends=True):
        while len(line) > limit:
            if current:
                chunks.append(current)
                current = ""
            chunks.append(line[:limit])
            line = line[limit:]
        if len(current) + len(line) > limit:
            chunks.append(current)
            current = ""
        current += line
    if current:
        chunks.append(current)
    return [c for c in chunks if c.strip()]


def format_embed_line(title, line):
    """Transforma un rand din raportul text in format pentru card."""
    parts = re.split(r"\s{2,}", line.strip())
    if "CALENDAR" in title and len(parts) >= 3 and re.match(r"\d\d\.\d\d ", parts[0]):
        flag = " \\*" if parts[2].endswith(" *") else ""
        return f"{parts[1]}  **{parts[0]}**  ·  {parts[2].removesuffix(' *')}{flag}"
    if "CALENDAR" in title and line.startswith("* "):
        return "\\" + line  # altfel Discord o afiseaza ca lista cu punct
    if any(key in title for key in ("MACRO", "SENTIMENT", "DOMINANTA")) and len(parts) >= 2:
        extra = f"  ·  {' '.join(parts[2:])}" if len(parts) > 2 else ""
        return f"{parts[0]}  **{parts[1]}**{extra}"
    if "URMARIT" in title:
        if line.startswith("🔸"):
            return f"🔸 **{line[1:].strip()}**"
        return line.strip()
    return line


def build_embed(report):
    blocks = report.strip().split("\n\n")
    header = blocks[0].splitlines()
    fields = []
    for block in blocks[1:]:
        lines = block.splitlines()
        title = lines[0]
        body = [format_embed_line(title, x) for x in lines[1:] if set(x) != {"─"}]
        fields.append({"name": title, "value": "\n".join(body) or "—",
                       "inline": False})
    return {"title": header[0], "description": header[1],
            "color": 0x2F6FED, "fields": fields}


def embed_fits(embed):
    """Limitele Discord pentru un card."""
    total = len(embed["title"]) + len(embed["description"])
    for field in embed["fields"]:
        if len(field["name"]) > 256 or len(field["value"]) > 1024:
            return False
        total += len(field["name"]) + len(field["value"])
    return total <= 6000 and len(embed["fields"]) <= 25


async def send_discord(session, report):
    if not CONFIG["discord_webhook"]:
        print("[INFO] Discord neconfigurat")
        return True
    embed = build_embed(report)
    if embed_fits(embed):
        payloads = [{"embeds": [embed]}]
    else:
        payloads = [{"content": chunk} for chunk in split_message(report)]
    for payload in payloads:
        try:
            async with session.post(
                CONFIG["discord_webhook"], json=payload,
                timeout=aiohttp.ClientTimeout(total=15),
            ) as response:
                if response.status not in (200, 204):
                    print(f"[ERROR] Discord HTTP {response.status}")
                    return False
        except Exception as error:
            # Nu afisam textul erorii: poate contine webhook-ul
            print(f"[ERROR] Discord: {type(error).__name__}")
            return False
        await asyncio.sleep(0.5)
    print("[OK] Discord trimis")
    return True


# ============================================================
# COMENTARII (None = valoare obisnuita, fara comentariu)
# ============================================================

def note_dxy(change):
    if change >= 0.005:
        return "Dolar in crestere puternica: presiune pe actiuni si crypto"
    if change <= -0.005:
        return "Dolar in scadere puternica: posibil favorabil activelor riscante"
    return None


def note_vix(value):
    if value > CONFIG["vix_alert"]:
        return f"VIX peste {CONFIG['vix_alert']}: istoric e zona de oportunitate"
    return None


def rate_change_pct(current, delta):
    """Variatia relativa: de la 4.00% la 4.20% inseamna +5%."""
    previous = current - delta
    if previous <= 0:
        return None
    return round(delta / previous * 100, 2)


def note_rate(current, delta):
    change = rate_change_pct(current, delta)
    if change is None or abs(change) < CONFIG["rate_jump_pct"]:
        return None
    size = ("Salt major" if abs(change) >= CONFIG["rate_big_jump_pct"] else "Salt")
    direction = "in sus" if change > 0 else "in jos"
    return f"{size} {direction}: {change:+.1f}%, acum {current:.2f}%"


def note_usdt(value):
    if value > CONFIG["usdt_high"]:
        return (f"Acum {value:.2f}%. Zona istorica de top: "
                f"aproximativ {CONFIG['usdt_top']}%")
    if value < CONFIG["usdt_low"]:
        return (f"Zona de suport importanta: {CONFIG['usdt_support']}%. "
                f"Acum suntem la {value:.2f}%")
    return None


def fear_greed_text(value):
    if value <= 20:
        return "frica extrema"
    if value <= 40:
        return "frica"
    if value <= 59:
        return "neutru"
    if value < 80:
        return "lacomie"
    return "lacomie extrema"


# Semnale deja acoperite de comentariile de langa indicatori
INLINE_SIGNALS = {
    "PANIC / EXTREME VOLATILITY", "VIX EXTREME - OPPORTUNITY WATCH",
    "LOW VOLATILITY / COMPLACENCY", "EQUITY EXTREME FEAR",
    "EQUITY EXTREME GREED", "CRYPTO EXTREME FEAR", "CRYPTO EXTREME GREED",
    "STRONG US DOLLAR", "RISING US TREASURY YIELDS", "HIGH USDT DOMINANCE",
}


# ============================================================
# RAPORT
# ============================================================

def build_report(data, now):
    dxy, vix, us10y = data.get("dxy"), data.get("vix"), data.get("us10y")
    spy, qqq = data.get("spy"), data.get("qqq")
    cnn_data = data.get("cnn_fg") or {}
    cnn_fg = cnn_data.get("value")

    if data.get("cmc_fg") is not None:
        crypto_data = data["cmc_fg"]
    else:
        crypto_data = data.get("alternative_fg") or {}
    crypto_fg = crypto_data.get("value")

    today = now.astimezone(timezone.utc).date()
    cnn_streaks = ({} if cnn_fg is None else fg_duration(
        cnn_data.get("history"), cnn_fg, today, weekdays_only=True))
    crypto_streaks = ({} if crypto_fg is None else fg_duration(
        crypto_data.get("history"), crypto_fg, today, weekdays_only=False))

    momentum, altseason = analyze_coingecko(data.get("coingecko"))
    btc, eth = momentum.get("bitcoin"), momentum.get("ethereum")
    btc_price = momentum.get("bitcoin_price")
    eth_price = momentum.get("ethereum_price")

    # Dominanta: CMC, apoi CoinGecko pentru valorile lipsa
    cmc = data.get("cmc_global") or {}
    gecko = data.get("gecko_global") or {}
    usdt_cmc = None
    if data.get("usdt_mcap") is not None and (cmc.get("total_mcap") or 0) > 0:
        usdt_cmc = data["usdt_mcap"] / cmc["total_mcap"] * 100

    def pick(primary, key):
        if primary is not None:
            return primary, "CMC"
        value = gecko.get(key)
        return value, "CoinGecko" if value is not None else None

    btc_dom = pick(cmc.get("btc_dominance"), "btc")
    eth_dom = pick(cmc.get("eth_dominance"), "eth")
    usdt_dom = pick(usdt_cmc, "usdt")

    vix_score, vix_zone = get_vix_score(vix["price"]) if vix else (None, "N/A")
    delta = us10y["price"] - us10y["previous_price"] if us10y else None
    scores = {
        "dxy": (normalize_momentum(-dxy["daily_change"],
                                   CONFIG["macro_momentum_range"]) if dxy else None),
        "vix": vix_score,
        "us10y": normalize_momentum(
            -delta if delta is not None else None, CONFIG["us10y_point_range"]),
        "cnn_fg": cnn_fg,
        "sp500": normalize_momentum(spy["weekly_change"]) if spy else None,
        "nasdaq": normalize_momentum(qqq["weekly_change"]) if qqq else None,
        "crypto_fg": crypto_fg,
        "btc_momentum": normalize_momentum(btc),
        "eth_momentum": normalize_momentum(eth),
        "altseason": altseason["index"] if altseason else None,
        "usdt_dominance": (normalize_momentum(-(usdt_dom[0] - 5.0) / 100, 0.015)
                           if usdt_dom[0] is not None else None),
    }
    weights = CONFIG["weights"]

    def component(*names):
        return weighted_score({n: (scores[n], weights[n]) for n in names})

    components = (
        ("🌐 Macro", component("dxy", "vix", "us10y")),
        ("📈 Equity", component("cnn_fg", "sp500", "nasdaq")),
        ("₿ Crypto", component("crypto_fg", "btc_momentum", "eth_momentum")),
        ("🔄 Structure", component("altseason", "usdt_dominance")),
    )
    global_score, quality = component(*weights)
    valid = global_score is not None and quality >= CONFIG["minimum_data_quality"]

    calendar = data.get("calendar") or {
        "status": "UNAVAILABLE", "events": [], "missing": []}
    events = upcoming(calendar["events"], now)
    risk = calculate_event_risk(events, now)

    local_now = now.astimezone(BUCHAREST)
    rule = "─" * 38
    lines = ["📊 MARKET SENTIMENT", f"{local_now:%d.%m.%Y · %H:%M} (Romania)"]
    notes = []

    def section(title):
        lines.extend(["", title, rule])

    def row(name, value, extra="", note=None):
        lines.append(f"{name:<13}{value:>8}   {extra}".rstrip())
        if note:
            notes.append((name, note))

    macro = [q for q in (dxy, vix, us10y) if q]
    dates = {q["date"] for q in macro}

    def tag(item):
        return f" [{item['date']:%d.%m}]" if len(dates) > 1 else ""

    section("🌍 MACRO" + (f" · sesiunea {next(iter(dates)):%d.%m}"
                       if len(dates) == 1 else ""))
    if dxy:
        row("DXY", f"{dxy['price']:.2f}",
            f"{dxy['daily_change']*100:+.2f}%{tag(dxy)}", note_dxy(dxy["daily_change"]))
    else:
        row("DXY", "N/A")
    if vix:
        zone = {"LOW": "scazut", "MEDIUM": "moderat",
                "HIGH": "ridicat", "EXTREME": "extrem"}[vix_zone]
        row("VIX", f"{vix['price']:.2f}", zone + tag(vix), note_vix(vix["price"]))
    else:
        row("VIX", "N/A")
    if us10y:
        row("US10Y", f"{us10y['price']:.2f}%",
            f"{delta:+.3f} pp{tag(us10y)}", note_rate(us10y["price"], delta))
    else:
        row("US10Y", "N/A")

    # FRED publica mai tarziu decat Yahoo, deci data este afisata separat
    curve = data.get("yield_curve")
    if not curve:
        row("US2Y", "N/A")
        row("10Y-2Y", "N/A")
    else:
        row("US2Y", f"{curve['us2y']:.2f}%",
            f"{curve['us2y_delta']:+.2f} pp [{curve['date']:%d.%m}]",
            note_rate(curve["us2y"], curve["us2y_delta"]))
        inversion = curve["inversion"]
        if inversion is None:
            row("10Y-2Y", f"{curve['spread']:+.2f} pp", "fara inversiune")
        else:
            duration = fg_days_text(inversion)
            pause = (f" (pauza {inversion['pause']}/{CONFIG['yc_reset_days']})"
                     if inversion["pause"] else "")
            state = "iesire temporara" if inversion["pause"] else "inversata"
            row("10Y-2Y", f"{curve['spread']:+.2f} pp", f"{state} · {duration}")
            since = ("cel putin din" if inversion["truncated"] else "din")
            lines.append(f"   ↳ {since} {inversion['start']:%d.%m.%Y}, "
                         f"minim {inversion['lowest']:+.2f} pp{pause}")
            notes.append(("10Y-2Y",
                          f"Inversiune de {duration}{pause}: semnal istoric de "
                          "recesiune, fara moment precis"))

    section("🧭 SENTIMENT")
    for name, value, streaks in (("Actiuni F&G", cnn_fg, cnn_streaks),
                                 ("Crypto F&G", crypto_fg, crypto_streaks)):
        if value is None:
            row(name, "N/A")
            continue
        extra, details, alerts = fg_describe(value, streaks)
        row(name, f"{value:.0f}/100", extra)
        lines.extend(f"   ↳ {detail}" for detail in details)
        notes.extend((name, alert) for alert in alerts)

    section("₿ DOMINANTA CRYPTO")
    for name, value, note in (("BTC", btc_dom[0], None),
                              ("ETH", eth_dom[0], None),
                              ("USDT", usdt_dom[0],
                               note_usdt(usdt_dom[0])
                               if usdt_dom[0] is not None else None)):
        row(name, "N/A" if value is None else f"{value:.2f}%", note=note)

    section("🗓️ CALENDAR SUA · ora Romaniei")
    names = {"EMPLOYMENT": "NFP + somaj", "FOMC": "Decizie FOMC", "CPI": "Inflatie CPI"}
    shown = set()
    for event in events:
        if event["category"] in shown:
            continue
        shown.add(event["category"])
        local = event["datetime"].astimezone(BUCHAREST)
        days = (local.date() - local_now.date()).days
        when = "azi" if days == 0 else "maine" if days == 1 else f"{days} zile"
        lines.append(f"{local:%d.%m %H:%M}  {names[event['category']]:<15}{when:>9}"
                     + (" *" if event["fallback"] else ""))
        if (event["datetime"] - now).total_seconds() <= 48 * 3600:
            notes.append((names[event["category"]],
                          "In cel mult 48h: posibila volatilitate ridicata"))
    # primul eveniment din fiecare categorie este cel afisat
    first = {}
    for event in events:
        first.setdefault(event["category"], event)
    if any(e["fallback"] for e in first.values()):
        lines.append("* include date de rezerva")
    if not events:
        lines.append("Calendar indisponibil")
    elif calendar["status"] != "OK":
        lines.append("Calendar incomplet: " + ", ".join(calendar["missing"]))
    if risk is not None:
        lines.append(f"Risc eveniment: {risk}/100"
                     + (" (incomplet)" if calendar["status"] != "OK" else ""))

    # Semnale HIGH/MEDIUM care nu sunt deja acoperite de comentarii
    # Semnalele combinate cu F&G extrem cer aceeasi durata minima
    def long_fear(streaks):
        streak = streaks.get("extreme_fear")
        return bool(streak) and streak["days"] >= CONFIG["fg_alert_days"]

    gated = {"EQUITY CAPITULATION WATCH": long_fear(cnn_streaks),
             "CRYPTO FEAR WITH POSITIVE BTC MOMENTUM": long_fear(crypto_streaks)}
    # Presiune macro: doar daca US10Y are si el un salt dupa regula noua
    jump = rate_change_pct(us10y["price"], delta) if us10y else None
    gated["MACRO PRESSURE"] = (jump is not None
                               and jump >= CONFIG["rate_jump_pct"])
    notes += [(title, message) for level, title, message in interpret_market(
        vix, cnn_fg, crypto_fg, dxy, us10y, spy, qqq,
        btc, eth, usdt_dom[0], altseason)
        if level != "LOW" and title not in INLINE_SIGNALS
        and gated.get(title, True)]
    if notes:
        section("🔎 DE URMARIT")
        for name, note in notes:
            lines.extend([f"🔸 {name}", f"   {note}"])

    section(f"🚀 IPO MAJORE · {CONFIG['ipo_window_days']} zile")
    ipos = data.get("ipos")
    if ipos is None:
        lines.append("Sursa indisponibila")
    else:
        future = upcoming_ipos(ipos, now.astimezone(ET).date())
        for ipo in future:
            deal = f" · ${ipo['deal']:.2f}B" if ipo["deal"] > 0 else ""
            lines.append(f"{ipo['day']:%d.%m}  {ipo['company']} ({ipo['ticker']}){deal}")
        if not future:
            lines.append("—")

    if ERRORS:
        section("⚠️ ERORI SURSE")
        lines.extend(f"{name}: {reason}" for name, reason in sorted(ERRORS.items()))

    record = {
        "report_date": f"{now.astimezone(BUCHAREST):%Y-%m-%d}",
        "timestamp": now.isoformat(),
        "global_score": global_score,
        "macro_score": components[0][1][0],
        "equity_score": components[1][1][0],
        "crypto_score": components[2][1][0],
        "structure_score": components[3][1][0],
        "event_risk": risk, "data_quality": quality,
        "btc_price": btc_price, "eth_price": eth_price,
        "vix": vix["price"] if vix else None,
        "dxy": dxy["price"] if dxy else None,
        "us10y": us10y["price"] if us10y else None,
    }
    return "\n".join(lines), record


# ============================================================
# MAIN
# ============================================================

async def main(test_mode=False, discord_test=False):
    print(f"MARKET SENTIMENT ANALYZER v{CONFIG['version']}")
    for label, key in (("FRED_API_KEY", "fred_api_key"),
                       ("CMC_API_KEY (optional)", "cmc_api_key")):
        print(f"{label}: {'setata' if CONFIG[key] else 'LIPSA'}")
    success = True

    async with aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(limit=8, ttl_dns_cache=300)
    ) as session:
        tasks = {
            "dxy": fetch_yahoo(session, "Yahoo DXY", ["DX-Y.NYB", "DX=F"]),
            "vix": fetch_yahoo(session, "Yahoo VIX", ["^VIX"]),
            "us10y": fetch_yahoo(session, "Yahoo US10Y", ["^TNX"]),
            "spy": fetch_yahoo(session, "Yahoo SPY", ["SPY"]),
            "qqq": fetch_yahoo(session, "Yahoo QQQ", ["QQQ"]),
            "cnn_fg": fetch_cnn_fg(session),
            "cmc_fg": fetch_cmc_fng(session),
            "alternative_fg": fetch_alternative_fng(session),
            "cmc_global": fetch_cmc_global(session),
            "usdt_mcap": fetch_usdt_marketcap(session),
            "coingecko": fetch_coingecko_markets(session),
            "gecko_global": fetch_coingecko_global(session),
            "unemployment": fetch_unemployment(session),
            "yield_curve": fetch_yield_curve(session),
            "calendar": fetch_events(session),
            "ipos": fetch_ipos(session),
        }
        results = await asyncio.gather(*tasks.values(), return_exceptions=True)
        data = {}
        for name, result in zip(tasks, results):
            if isinstance(result, Exception):
                ERRORS[name] = type(result).__name__
                print(f"[WARN] {name}: {result}")
                result = None
            data[name] = result

        now = datetime.now(timezone.utc)
        report, record = build_report(data, now)
        print("\n" + report)

        if discord_test:
            if not CONFIG["discord_webhook"]:
                print("[ERROR] DISCORD_WEBHOOK lipseste")
                return False
            return await send_discord(session, report)

        if test_mode:
            print("\n[TEST] Fara fisier, SQLite sau Discord.")
            return True

        try:
            os.makedirs(CONFIG["output_dir"], exist_ok=True)
            path = os.path.join(
                CONFIG["output_dir"],
                f"sentiment_report_{record['report_date']}.txt")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(report)
            print(f"[OK] Raport salvat: {path}")
        except Exception as error:
            print(f"[ERROR] Salvare raport: {error}")
            success = False

        try:
            save_history(record)
            print("[OK] SQLite salvat")
        except Exception as error:
            print(f"[ERROR] SQLite: {error}")
            success = False

        if not await send_discord(session, report):
            success = False

    return success


if __name__ == "__main__":
    try:
        if not asyncio.run(main("--test" in sys.argv, "--discord-test" in sys.argv)):
            raise SystemExit(1)
    except KeyboardInterrupt:
        print("\n[INFO] Intrerupt.")
        raise SystemExit(130)
    except Exception as error:
        print(f"\n[FATAL] {type(error).__name__}: {error}")
        raise SystemExit(1)
