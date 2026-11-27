"""
MARKET SENTIMENT ANALYZER v3.0

Features:
- Macro, Equity, Crypto and Market Structure scores
- Independent Event Risk score
- Data Quality monitoring
- CNN Fear & Greed
- CoinMarketCap API
- CoinGecko API
- BTC / ETH momentum
- DXY / VIX / US10Y
- S&P500 / Nasdaq momentum
- USDT Dominance
- Altcoin Season Index
- Economic Calendar
- IPO monitoring
- SQLite historical database
- Discord reporting

Designed for Raspberry Pi.
"""

import asyncio
import aiohttp
import yfinance as yf
import sqlite3
import os
import json

from datetime import datetime, timezone, timedelta
from typing import Optional, Dict, List


# ============================================================
# CONFIGURATION
# ============================================================

CONFIG = {
    "version": "3.0",

    "output_dir": os.getenv(
        "SENTIMENT_OUTPUT_DIR",
        "/home/pi/productie/raport_sentiment/"
    ),

    "database": os.getenv(
        "SENTIMENT_DB",
        "/home/pi/productie/raport_sentiment/sentiment.db"
    ),

    "cmc_api_key": os.getenv("CMC_API_KEY", ""),

    "discord_webhook": os.getenv("DISCORD_WEBHOOK", ""),

    # Normalization ranges for weekly momentum.
    # +/- 5% = 0 / 100
    "momentum_range": 0.05,

    # DXY and US10Y daily changes.
    "macro_momentum_range": 0.01,

    # IPO settings
    "ipo_deal_alert_b": 1.5,
    "ipo_mcap_threshold_b": 100,

    # Illustrative float range.
    # NOT an actual valuation estimate.
    "ipo_float_min": 0.02,
    "ipo_float_max": 0.10,

    "calendar_keywords": [
        "CPI",
        "PPI",
        "PCE",
        "GDP",
        "Unemployment",
        "Non-Farm",
        "Nonfarm",
        "Employment Change",
        "Payroll",
        "FOMC",
        "Federal Funds Rate",
        "Monetary Policy",
        "Retail Sales",
        "ISM",
        "PMI",
        "Trade Balance",
        "Consumer Confidence",
        "Durable Goods",
        "Housing",
    ],

    # Indicator weights.
    # Total = 100%

    "weights": {
        "dxy": 0.10,
        "vix": 0.10,
        "us10y": 0.05,

        "cnn_fg": 0.10,
        "sp500": 0.05,
        "nasdaq": 0.05,

        "crypto_fg": 0.10,
        "btc_momentum": 0.10,
        "eth_momentum": 0.15,

        "altseason": 0.10,
        "usdt_dominance": 0.10,
    }
}


HEADERS = {
    "User-Agent": "Mozilla/5.0",
    "Accept": "application/json"
}


USD_CURRENCIES = {"USD", "US"}

STABLECOINS = {
    "usdt", "usdc", "dai", "busd",
    "tusd", "usde", "usds", "usdd",
    "frax", "usdp", "gusd", "fdusd",
    "pyusd", "crvusd", "susd"
}

WRAPPED_COINS = {
    "wbtc", "weth", "steth", "wsteth",
    "cbeth", "reth", "wbnb"
}


# ============================================================
# HELPERS
# ============================================================

def clamp(value, minimum=0, maximum=100):

    return max(minimum, min(maximum, value))


def normalize_momentum(change, range_value=None):

    if range_value is None:
        range_value = CONFIG["momentum_range"]

    if range_value <= 0:
        return 50.0

    return clamp(
        ((change + range_value) / (2 * range_value)) * 100
    )


def get_vix_score(value):

    if value < 15:
        return 90, "LOW"

    if value <= 20:
        return 65, "MEDIUM"

    if value <= 30:
        return 35, "HIGH"

    return 10, "EXTREME"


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


def parse_billions(value):

    if not value:
        return 0.0

    clean = str(value).replace("$", "").replace(",", "").upper().strip()

    try:

        if clean.endswith("B"):
            return float(clean[:-1])

        if clean.endswith("M"):
            return float(clean[:-1]) / 1000

        if clean.endswith("K"):
            return float(clean[:-1]) / 1000000

        number = float(clean)

        return number / 1e9 if number > 1000 else number

    except (ValueError, TypeError):

        return 0.0


def weighted_score(values):

    """
    values:
        {
            "indicator": (score, weight)
        }

    Missing indicators are excluded.
    Remaining weights are normalized.
    """

    available = {
        name: (score, weight)
        for name, (score, weight) in values.items()
        if score is not None
    }

    if not available:
        return None, 0

    total_weight = sum(
        weight for score, weight in available.values()
    )

    if total_weight <= 0:
        return None, 0

    result = sum(
        score * weight
        for score, weight in available.values()
    ) / total_weight

    coverage = (
        total_weight /
        sum(weight for _, weight in values.values())
    ) * 100

    return round(result, 2), round(coverage, 1)


def format_score(value):

    return "N/A" if value is None else f"{value:.1f}/100"


# ============================================================
# HTTP HELPER
# ============================================================

async def get_json(session, url, headers=None, timeout=15):

    try:

        async with session.get(
            url,
            headers=headers or HEADERS,
            timeout=aiohttp.ClientTimeout(total=timeout)
        ) as response:

            if response.status != 200:

                print(
                    f"[WARN] HTTP {response.status}: {url[:90]}"
                )

                return None

            return await response.json(content_type=None)

    except Exception as error:

        print(f"[WARN] Request failed: {error}")

        return None


# ============================================================
# CNN FEAR & GREED
# ============================================================

async def fetch_cnn_fg(session):

    url = (
        "https://production.dataviz.cnn.io/"
        "index/fearandgreed/graphdata"
    )

    data = await get_json(session, url)

    if not data:
        return None

    try:

        score = data.get(
            "fear_and_greed", {}
        ).get("score")

        if score is not None:

            score = clamp(float(score))

            print(f"[OK] CNN F&G: {score}")

            return score

        history = data.get(
            "fear_and_greed_historical", {}
        ).get("data", [])

        if history:

            score = clamp(float(history[-1]["y"]))

            print(f"[OK] CNN historical F&G: {score}")

            return score

    except Exception as error:

        print(f"[WARN] CNN parsing error: {error}")

    return None


# ============================================================
# COINMARKETCAP
# ============================================================

async def fetch_cmc(session, endpoint):

    key = CONFIG["cmc_api_key"]

    if not key:
        return None

    headers = {
        "X-CMC_PRO_API_KEY": key,
        "Accept": "application/json"
    }

    url = (
        "https://pro-api.coinmarketcap.com"
        + endpoint
    )

    return await get_json(
        session,
        url,
        headers=headers
    )


async def fetch_cmc_fng(session):

    for version in ("v3", "v2"):

        data = await fetch_cmc(
            session,
            f"/{version}/fear-and-greed/latest"
        )

        try:

            value = data["data"]["value"]

            return {
                "value": clamp(float(value)),
                "label": data["data"].get(
                    "value_classification", ""
                )
            }

        except Exception:

            continue

    return None


async def fetch_cmc_global(session):

    data = await fetch_cmc(
        session,
        "/v1/global-metrics/quotes/latest"
    )

    try:

        metrics = data["data"]

        return {
            "total_mcap": float(
                metrics["quote"]["USD"]["total_market_cap"]
            ),

            "btc_dominance": float(
                metrics["btc_dominance"]
            ),

            "eth_dominance": float(
                metrics.get("eth_dominance", 0)
            )
        }

    except Exception as error:

        print(f"[WARN] CMC global: {error}")

        return None


async def fetch_usdt_marketcap(session):

    data = await fetch_cmc(
        session,
        "/v1/cryptocurrency/quotes/latest?symbol=USDT&convert=USD"
    )

    try:

        return float(
            data["data"]["USDT"][0]["quote"]["USD"]["market_cap"]
        )

    except Exception as error:

        print(f"[WARN] USDT market cap: {error}")

        return None


# ============================================================
# CRYPTO FEAR & GREED FALLBACK
# ============================================================

async def fetch_alternative_fng(session):

    url = "https://api.alternative.me/fng/?limit=1"

    data = await get_json(session, url)

    try:

        return clamp(
            float(data["data"][0]["value"])
        )

    except Exception:

        return None


# ============================================================
# COINGECKO
# ============================================================

async def fetch_coingecko_markets(session):

    url = (
        "https://api.coingecko.com/api/v3/coins/markets"
        "?vs_currency=usd"
        "&order=market_cap_desc"
        "&per_page=100"
        "&page=1"
        "&sparkline=false"
        "&price_change_percentage=7d,30d"
    )

    return await get_json(
        session,
        url,
        timeout=25
    )


async def fetch_altseason(session):

    coins = await fetch_coingecko_markets(session)

    if not coins:
        return None

    for period in ("30d", "7d"):

        key = f"price_change_percentage_{period}_in_currency"

        btc_change = None
        altcoins = []

        for coin in coins:

            symbol = coin.get("symbol", "").lower()

            coin_id = coin.get("id", "")

            change = coin.get(key)

            if change is None:
                continue

            if symbol in STABLECOINS or symbol in WRAPPED_COINS:
                continue

            if coin_id == "bitcoin":
                btc_change = float(change)
                continue

            altcoins.append(float(change))

        if btc_change is None or len(altcoins) < 20:
            continue

        outperformed = sum(
            1 for change in altcoins
            if change > btc_change
        )

        index = round(
            outperformed / len(altcoins) * 100
        )

        return {
            "index": index,
            "outperformed": outperformed,
            "total": len(altcoins),
            "period": period,
            "label": get_altseason_label(index)
        }

    return None


async def fetch_crypto_momentum(session):

    coins = await fetch_coingecko_markets(session)

    if not coins:
        return None

    results = {}

    for coin in coins:

        coin_id = coin.get("id")

        if coin_id not in ("bitcoin", "ethereum"):
            continue

        change = coin.get(
            "price_change_percentage_7d_in_currency"
        )

        if change is None:
            continue

        results[coin_id] = float(change) / 100

    return results


# ============================================================
# YFINANCE
# ============================================================

def _fetch_yfinance(ticker):

    try:

        hist = yf.Ticker(ticker).history(
            period="15d",
            interval="1d",
            auto_adjust=True
        )

        hist = hist.dropna(subset=["Close"])

        if len(hist) < 2:
            return None

        current = float(hist["Close"].iloc[-1])

        previous = float(hist["Close"].iloc[-2])

        if previous == 0:
            return None

        daily_change = (
            current - previous
        ) / previous

        weekly_change = None

        if len(hist) >= 6:

            reference = float(
                hist["Close"].iloc[-6]
            )

            if reference > 0:

                weekly_change = (
                    current - reference
                ) / reference

        return {
            "price": current,
            "daily_change": daily_change,
            "weekly_change": weekly_change
        }

    except Exception as error:

        print(f"[WARN] yfinance {ticker}: {error}")

        return None


async def fetch_yfinance(ticker):

    loop = asyncio.get_running_loop()

    return await loop.run_in_executor(
        None,
        _fetch_yfinance,
        ticker
    )


# ============================================================
# ECONOMIC CALENDAR
# ============================================================

async def fetch_events(session):

    url = (
        "https://nfs.faireconomy.media/"
        "ff_calendar_thisweek.json"
    )

    events = await get_json(session, url)

    if not events:
        return []

    today = datetime.now(timezone.utc).date()

    results = []

    for event in events:

        if event.get("impact") != "High":
            continue

        currency = (
            event.get("country")
            or event.get("currency", "")
        ).upper()

        if currency not in USD_CURRENCIES:
            continue

        title = event.get("title", "")

        if not any(
            keyword.lower() in title.lower()
            for keyword in CONFIG["calendar_keywords"]
        ):
            continue

        try:

            event_date = datetime.strptime(
                event["date"][:10],
                "%Y-%m-%d"
            ).date()

            diff = (event_date - today).days

            if not 0 <= diff <= 2:
                continue

            results.append({
                "title": title,
                "date": str(event_date),
                "time": event.get("time", "N/A"),
                "diff": diff,
                "currency": currency
            })

        except Exception:

            continue

    return results


def calculate_event_risk(events):

    """
    Event Risk is independent of market sentiment.

    0 = no relevant events
    35 = upcoming events
    70 = high-impact events today
    90 = multiple events today
    """

    if not events:
        return 0

    today_count = sum(
        1 for event in events
        if event["diff"] == 0
    )

    if today_count >= 2:
        return 90

    if today_count == 1:
        return 70

    return 35


# ============================================================
# IPO DETECTOR
# ============================================================

async def fetch_ipos(session):

    url = "https://api.nasdaq.com/api/ipo/calendar"

    headers = {
        **HEADERS,
        "Referer": "https://www.nasdaq.com/market-activity/ipos",
        "Accept": "application/json, text/plain, */*"
    }

    data = await get_json(
        session,
        url,
        headers=headers
    )

    if not data:
        return []

    rows = []

    raw_data = data.get("data", {})

    for section in ("upcoming", "priced", "filed"):

        table = raw_data.get(section, {}).get(
            f"{section}Table", {}
        )

        for row in table.get("rows", []) or []:

            rows.append((section, row))

    results = []

    for section, row in rows:

        company = row.get(
            "companyName", "N/A"
        )

        ticker = (
            row.get("proposedTickerSymbol")
            or row.get("symbol", "TBD")
        )

        exchange = (
            row.get("proposedExchange")
            or row.get("exchange", "")
        ).upper()

        if not any(
            exchange_name in exchange
            for exchange_name in ("NASDAQ", "NYSE")
        ):
            continue

        deal = parse_billions(
            row.get("dollarValueOfSharesOffered")
            or row.get("dealValue")
        )

        if deal == 0:

            try:

                shares = float(
                    str(row.get("sharesOffered", "0"))
                    .replace(",", "")
                )

                price = str(
                    row.get("proposedSharePrice")
                    or row.get("priceRange")
                    or ""
                ).replace("$", "").strip()

                if "-" in price:

                    low, high = price.split("-")

                    price_value = (
                        float(low) + float(high)
                    ) / 2

                else:

                    price_value = float(price)

                deal = shares * price_value / 1e9

            except Exception:

                deal = 0

        # An explicit listing type is required.
        # Missing deal data alone does NOT prove a direct listing.

        listing_type = " ".join(
            str(row.get(field, ""))
            for field in (
                "ipoType",
                "listingType",
                "notes"
            )
        ).lower()

        direct_listing = any(
            term in listing_type
            for term in (
                "direct listing",
                "spin-off",
                "spinoff"
            )
        )

        float_min = CONFIG["ipo_float_min"]
        float_max = CONFIG["ipo_float_max"]

        estimated_low = (
            deal / float_max
            if deal > 0 else 0
        )

        estimated_high = (
            deal / float_min
            if deal > 0 else 0
        )

        notable = (
            deal >= CONFIG["ipo_deal_alert_b"]
        )

        mega = (
            estimated_low >= CONFIG["ipo_mcap_threshold_b"]
        )

        if not (
            notable
            or mega
            or direct_listing
        ):
            continue

        results.append({
            "company": company,
            "ticker": ticker,
            "exchange": exchange,
            "section": section,
            "deal": deal,
            "estimated_low": estimated_low,
            "estimated_high": estimated_high,
            "mega": mega,
            "direct": direct_listing,
            "date": (
                row.get("expectedPriceDate")
                or row.get("pricedDate")
                or "TBD"
            ),
            "price": (
                row.get("proposedSharePrice")
                or row.get("priceRange")
                or "TBD"
            )
        })

    return sorted(
        results,
        key=lambda item: item["deal"],
        reverse=True
    )


# ============================================================
# SQLITE
# ============================================================

def save_history(record):

    os.makedirs(
        os.path.dirname(CONFIG["database"]),
        exist_ok=True
    )

    connection = sqlite3.connect(
        CONFIG["database"],
        timeout=10
    )

    try:

        connection.execute("""
            CREATE TABLE IF NOT EXISTS sentiment_history (

                report_date TEXT PRIMARY KEY,

                timestamp TEXT,

                global_score REAL,

                macro_score REAL,

                equity_score REAL,

                crypto_score REAL,

                structure_score REAL,

                event_risk REAL,

                data_quality REAL,

                btc_price REAL,

                eth_price REAL,

                vix REAL,

                dxy REAL,

                us10y REAL

            )
        """)

        connection.execute("""
            INSERT OR IGNORE INTO sentiment_history
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            record["date"],
            record["timestamp"],
            record["global"],
            record["macro"],
            record["equity"],
            record["crypto"],
            record["structure"],
            record["event_risk"],
            record["quality"],
            record["btc"],
            record["eth"],
            record["vix"],
            record["dxy"],
            record["us10y"]
        ))

        connection.commit()

    finally:

        connection.close()


# ============================================================
# DISCORD
# ============================================================

async def send_discord(session, report):

    webhook = CONFIG["discord_webhook"]

    if not webhook:
        return

    chunks = [
        report[i:i + 1900]
        for i in range(0, len(report), 1900)
    ]

    for chunk in chunks:

        try:

            async with session.post(
                webhook,
                json={"content": chunk},
                timeout=aiohttp.ClientTimeout(total=15)
            ) as response:

                if response.status not in (200, 204):

                    print(
                        f"[WARN] Discord HTTP {response.status}"
                    )

        except Exception as error:

            print(f"[WARN] Discord: {error}")


# ============================================================
# MAIN
# ============================================================

async def main():

    print("=" * 60)

    print("MARKET SENTIMENT ANALYZER v3.0")

    print("=" * 60)

    os.makedirs(
        CONFIG["output_dir"],
        exist_ok=True
    )

    timeout = aiohttp.ClientTimeout(total=30)

    connector = aiohttp.TCPConnector(
        limit=10,
        ttl_dns_cache=300
    )

    async with aiohttp.ClientSession(
        timeout=timeout,
        connector=connector
    ) as session:

        # ----------------------------------------------------
        # FETCH DATA
        # ----------------------------------------------------

        print("\n[1] Fetching market data...")

        (
            dxy,
            vix,
            us10y,
            spy,
            qqq,
            cnn_fg,
            cmc_fg,
            alternative_fg,
            cmc_global,
            usdt_mcap,
            altseason,
            crypto_momentum,
            events,
            ipos
        ) = await asyncio.gather(

            fetch_yfinance("DX-Y.NYB"),

            fetch_yfinance("^VIX"),

            fetch_yfinance("^TNX"),

            fetch_yfinance("SPY"),

            fetch_yfinance("QQQ"),

            fetch_cnn_fg(session),

            fetch_cmc_fng(session),

            fetch_alternative_fng(session),

            fetch_cmc_global(session),

            fetch_usdt_marketcap(session),

            fetch_altseason(session),

            fetch_crypto_momentum(session),

            fetch_events(session),

            fetch_ipos(session),

            return_exceptions=True
        )

        # ----------------------------------------------------
        # CLEAN FAILED RESULTS
        # ----------------------------------------------------

        results = [
            dxy, vix, us10y, spy, qqq,
            cnn_fg, cmc_fg, alternative_fg,
            cmc_global, usdt_mcap, altseason,
            crypto_momentum, events, ipos
        ]

        cleaned = []

        for item in results:

            if isinstance(item, Exception):

                print(f"[WARN] Fetch task failed: {item}")

                cleaned.append(None)

            else:

                cleaned.append(item)

        (
            dxy,
            vix,
            us10y,
            spy,
            qqq,
            cnn_fg,
            cmc_fg,
            alternative_fg,
            cmc_global,
            usdt_mcap,
            altseason,
            crypto_momentum,
            events,
            ipos
        ) = cleaned

        events = events or []
        ipos = ipos or []

        # ----------------------------------------------------
        # CRYPTO F&G
        # ----------------------------------------------------

        if cmc_fg:

            crypto_fg = cmc_fg["value"]

            crypto_fg_source = "CMC"

        elif alternative_fg is not None:

            crypto_fg = alternative_fg

            crypto_fg_source = "Alternative.me"

        else:

            crypto_fg = None

            crypto_fg_source = "UNAVAILABLE"

        # ----------------------------------------------------
        # DOMINANCE
        # ----------------------------------------------------

        btc_dom = None
        eth_dom = None
        usdt_dom = None

        if cmc_global:

            btc_dom = cmc_global["btc_dominance"]

            eth_dom = cmc_global["eth_dominance"]

            total_mcap = cmc_global["total_mcap"]

            if (
                usdt_mcap is not None
                and total_mcap > 0
            ):

                usdt_dom = (
                    usdt_mcap / total_mcap
                ) * 100

        # ----------------------------------------------------
        # INDICATOR SCORES
        # ----------------------------------------------------

        scores = {}

        # DXY

        if dxy:

            scores["dxy"] = normalize_momentum(
                -dxy["daily_change"],
                CONFIG["macro_momentum_range"]
            )

        else:

            scores["dxy"] = None

        # VIX

        if vix:

            scores["vix"], vix_zone = get_vix_score(
                vix["price"]
            )

        else:

            scores["vix"] = None

            vix_zone = "N/A"

        # US10Y

        if us10y:

            scores["us10y"] = normalize_momentum(
                -us10y["daily_change"],
                CONFIG["macro_momentum_range"]
            )

        else:

            scores["us10y"] = None

        # CNN

        scores["cnn_fg"] = cnn_fg

        # SP500

        scores["sp500"] = (
            normalize_momentum(
                spy["weekly_change"]
            )
            if spy and spy["weekly_change"] is not None
            else None
        )

        # NASDAQ

        scores["nasdaq"] = (
            normalize_momentum(
                qqq["weekly_change"]
            )
            if qqq and qqq["weekly_change"] is not None
            else None
        )

        # CRYPTO F&G

        scores["crypto_fg"] = crypto_fg

        # BTC MOMENTUM

        btc_change = None
        eth_change = None

        if crypto_momentum:

            btc_change = crypto_momentum.get("bitcoin")

            eth_change = crypto_momentum.get("ethereum")

        scores["btc_momentum"] = (
            normalize_momentum(btc_change)
            if btc_change is not None
            else None
        )

        scores["eth_momentum"] = (
            normalize_momentum(eth_change)
            if eth_change is not None
            else None
        )

        # ALTSEASON

        scores["altseason"] = (
            altseason["index"]
            if altseason
            else None
        )

        # USDT DOMINANCE
        #
        # Higher USDT dominance = more defensive positioning.
        # This is a heuristic, not a direct flow measurement.

        if usdt_dom is not None:

            scores["usdt_dominance"] = normalize_momentum(
                -(usdt_dom - 5.0) / 100,
                0.015
            )

        else:

            scores["usdt_dominance"] = None

        # ----------------------------------------------------
        # COMPONENT SCORES
        # ----------------------------------------------------

        weights = CONFIG["weights"]

        macro_score, macro_quality = weighted_score({

            "dxy": (
                scores["dxy"],
                weights["dxy"]
            ),

            "vix": (
                scores["vix"],
                weights["vix"]
            ),

            "us10y": (
                scores["us10y"],
                weights["us10y"]
            )

        })

        equity_score, equity_quality = weighted_score({

            "cnn_fg": (
                scores["cnn_fg"],
                weights["cnn_fg"]
            ),

            "sp500": (
                scores["sp500"],
                weights["sp500"]
            ),

            "nasdaq": (
                scores["nasdaq"],
                weights["nasdaq"]
            )

        })

        crypto_score, crypto_quality = weighted_score({

            "crypto_fg": (
                scores["crypto_fg"],
                weights["crypto_fg"]
            ),

            "btc_momentum": (
                scores["btc_momentum"],
                weights["btc_momentum"]
            ),

            "eth_momentum": (
                scores["eth_momentum"],
                weights["eth_momentum"]
            )

        })

        structure_score, structure_quality = weighted_score({

            "altseason": (
                scores["altseason"],
                weights["altseason"]
            ),

            "usdt_dominance": (
                scores["usdt_dominance"],
                weights["usdt_dominance"]
            )

        })

        # ----------------------------------------------------
        # GLOBAL SCORE
        # ----------------------------------------------------

        global_score, data_quality = weighted_score({

            name: (
                scores.get(name),
                weight
            )

            for name, weight in weights.items()

        })

        # Avoid presenting a low-coverage score as reliable.

        MINIMUM_DATA_QUALITY = 60

        if (
            data_quality < MINIMUM_DATA_QUALITY
            or global_score is None
        ):

            score_status = "INSUFFICIENT DATA"

        else:

            score_status = "VALID"

        # ----------------------------------------------------
        # EVENT RISK
        # ----------------------------------------------------

        event_risk = calculate_event_risk(events)

        # ----------------------------------------------------
        # REPORT
        # ----------------------------------------------------

        now = datetime.now(timezone.utc)

        lines = [

            f"MARKET SENTIMENT ANALYZER v{CONFIG['version']}",

            f"Date: {now.strftime('%Y-%m-%d %H:%M UTC')}",

            "=" * 45,

            "",

            "GLOBAL MARKET SENTIMENT",

            f"Score: {format_score(global_score)}",

            f"Status: {score_status}",

            f"Data Quality: {data_quality:.1f}%",

            (
                f"Sentiment: {get_sentiment_label(global_score)}"
                if global_score is not None
                else "Sentiment: UNAVAILABLE"
            ),

            "",

            "COMPONENT SCORES",

            f"Macro: {format_score(macro_score)} "
            f"(coverage {macro_quality}%)",

            f"Equity: {format_score(equity_score)} "
            f"(coverage {equity_quality}%)",

            f"Crypto: {format_score(crypto_score)} "
            f"(coverage {crypto_quality}%)",

            f"Market Structure: {format_score(structure_score)} "
            f"(coverage {structure_quality}%)",

            "",

            "MACRO INDICATORS",

            (
                f"DXY: {dxy['price']:.2f} "
                f"({dxy['daily_change'] * 100:+.2f}%)"
                if dxy else "DXY: N/A"
            ),

            (
                f"VIX: {vix['price']:.2f} "
                f"[{vix_zone}]"
                if vix else "VIX: N/A"
            ),

            (
                f"US10Y: {us10y['price']:.2f} "
                f"({us10y['daily_change'] * 100:+.2f}%)"
                if us10y else "US10Y: N/A"
            ),

            "",

            "EQUITY MARKET",

            (
                f"CNN Fear & Greed: {cnn_fg:.1f}/100"
                if cnn_fg is not None
                else "CNN F&G: N/A"
            ),

            (
                f"SP500 5-session momentum: "
                f"{spy['weekly_change'] * 100:+.2f}%"
                if spy and spy["weekly_change"] is not None
                else "SP500 Momentum: N/A"
            ),

            (
                f"NASDAQ 5-session momentum: "
                f"{qqq['weekly_change'] * 100:+.2f}%"
                if qqq and qqq["weekly_change"] is not None
                else "NASDAQ Momentum: N/A"
            ),

            "",

            "CRYPTO MARKET",

            (
                f"Crypto Fear & Greed: "
                f"{crypto_fg}/100 [{crypto_fg_source}]"
                if crypto_fg is not None
                else "Crypto F&G: N/A"
            ),

            (
                f"BTC 7d: {btc_change * 100:+.2f}%"
                if btc_change is not None
                else "BTC Momentum: N/A"
            ),

            (
                f"ETH 7d: {eth_change * 100:+.2f}%"
                if eth_change is not None
                else "ETH Momentum: N/A"
            ),

            (
                f"BTC Dominance: {btc_dom:.2f}%"
                if btc_dom is not None
                else "BTC Dominance: N/A"
            ),

            (
                f"ETH Dominance: {eth_dom:.2f}%"
                if eth_dom is not None
                else "ETH Dominance: N/A"
            ),

            (
                f"USDT Dominance: {usdt_dom:.2f}%"
                if usdt_dom is not None
                else "USDT Dominance: N/A"
            ),

            (
                f"Altcoin Season: {altseason['label']} "
                f"({altseason['index']}/100, "
                f"{altseason['period']})"
                if altseason
                else "Altcoin Season: N/A"
            ),

            "",

            "=" * 45,

            "ECONOMIC EVENT RISK",

            f"Event Risk: {event_risk}/100",

            ""
        ]

        if events:

            for event in events:

                label = {
                    0: "TODAY",
                    1: "TOMORROW",
                    2: "IN 2 DAYS"
                }.get(event["diff"], "")

                lines.append(
                    f"- {event['title']} | "
                    f"{event['date']} | "
                    f"{event['time']} | {label}"
                )

        else:

            lines.append(
                "No matching high-impact USD events detected."
            )

        lines.extend([

            "",

            "=" * 45,

            "IPO MONITOR",

            ""
        ])

        if ipos:

            for ipo in ipos:

                if ipo["direct"]:

                    tag = "POTENTIAL DIRECT LISTING / SPIN-OFF"

                elif ipo["mega"]:

                    tag = "MEGA-CAP CANDIDATE"

                else:

                    tag = "MAJOR IPO"

                lines.extend([

                    f"{tag}: {ipo['company']}",

                    f"Ticker: {ipo['ticker']} | "
                    f"Exchange: {ipo['exchange']}",

                    f"Status: {ipo['section']}",

                    f"Date: {ipo['date']}",

                    f"Deal: ${ipo['deal']:.2f}B",

                    (
                        f"Illustrative implied value: "
                        f"${ipo['estimated_low']:.0f}B - "
                        f"${ipo['estimated_high']:.0f}B"
                        if ipo["deal"] > 0
                        else "Implied value: unavailable"
                    ),

                    "Note: implied value is NOT a confirmed valuation.",

                    ""

                ])

        else:

            lines.append(
                "No qualifying major IPOs detected."
            )

        lines.extend([

            "=" * 45,

            "END OF REPORT"

        ])

        report = "\n".join(lines)

        # ----------------------------------------------------
        # SAVE REPORT
        # ----------------------------------------------------

        print("\n" + report)

        filepath = os.path.join(

            CONFIG["output_dir"],

            f"sentiment_report_{now.strftime('%Y-%m-%d')}.txt"

        )

        try:

            with open(
                filepath,
                "w",
                encoding="utf-8"
            ) as file:

                file.write(report)

            print(f"\n[OK] Report saved: {filepath}")

        except Exception as error:

            print(f"[ERROR] Report save: {error}")

        # ----------------------------------------------------
        # SAVE SQLITE
        # ----------------------------------------------------

        try:

            record = {

                "date": now.strftime("%Y-%m-%d"),

                "timestamp": now.isoformat(),

                "global": global_score,

                "macro": macro_score,

                "equity": equity_score,

                "crypto": crypto_score,

                "structure": structure_score,

                "event_risk": event_risk,

                "quality": data_quality,

                "btc": None,

                "eth": None,

                "vix": vix["price"] if vix else None,

                "dxy": dxy["price"] if dxy else None,

                "us10y": us10y["price"] if us10y else None

            }

            # INSERT OR IGNORE prevents repeated daily writes.

            save_history(record)

            print("[OK] SQLite history saved.")

        except Exception as error:

            print(f"[ERROR] SQLite: {error}")

        # ----------------------------------------------------
        # DISCORD
        # ----------------------------------------------------

        await send_discord(session, report)


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":

    try:

        asyncio.run(main())

    except KeyboardInterrupt:

        print("\n[INFO] Script interrupted.")

    except Exception as error:

        print(f"\n[FATAL] {error}")
