
"""
MARKET SENTIMENT ANALYZER v3.1

Features:
- Macro, Equity, Crypto and Market Structure scores
- Independent Economic Event Risk
- Data Quality monitoring
- CNN Fear & Greed
- CoinMarketCap API
- CoinGecko API (one request)
- Yahoo Finance Chart API (no yfinance dependency)
- BTC / ETH momentum and prices
- DXY / VIX / US10Y
- S&P500 / Nasdaq momentum
- BTC / ETH / USDT Dominance
- Altcoin Season Index
- Market interpretation and opportunity alerts
- Economic Calendar
- IPO monitoring
- SQLite historical database
- Discord reporting
- Raspberry Pi / microSD friendly

Dependencies:
    pip install aiohttp

Environment:
    CMC_API_KEY
    DISCORD_WEBHOOK
"""

import asyncio
import aiohttp
import sqlite3
import os
import re

from datetime import datetime, timezone
from typing import Optional


# ============================================================
# CONFIGURATION
# ============================================================

CONFIG = {
    "version": "3.1",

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

    "momentum_range": 0.05,

    "macro_momentum_range": 0.01,

    # US10Y daily movement in percentage points.
    "us10y_point_range": 0.10,

    "minimum_data_quality": 60,

    "ipo_deal_alert_b": 1.5,
    "ipo_mcap_threshold_b": 100,

    "ipo_float_min": 0.02,
    "ipo_float_max": 0.10,

    "calendar_keywords": [
        "CPI", "PPI", "PCE", "GDP",
        "Unemployment", "Non-Farm",
        "Nonfarm", "Employment Change",
        "Payroll", "FOMC",
        "Federal Funds Rate",
        "Monetary Policy",
        "Retail Sales", "ISM", "PMI",
        "Trade Balance", "Consumer Confidence",
        "Durable Goods", "Housing"
    ],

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
        "usdt_dominance": 0.10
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

    if change is None:
        return None

    if range_value is None:
        range_value = CONFIG["momentum_range"]

    if range_value <= 0:
        return 50.0

    return clamp(
        ((change + range_value) / (2 * range_value)) * 100
    )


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


def safe_float(value):

    try:
        if value is None:
            return None

        result = float(value)

        if result != result:
            return None

        return result

    except (ValueError, TypeError):
        return None


def parse_billions(value):

    if not value:
        return 0.0

    clean = (
        str(value)
        .replace("$", "")
        .replace(",", "")
        .upper()
        .strip()
    )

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

    available = {
        name: (score, weight)
        for name, (score, weight) in values.items()
        if score is not None
    }

    if not available:
        return None, 0.0

    total_weight = sum(
        weight for score, weight in available.values()
    )

    if total_weight <= 0:
        return None, 0.0

    result = sum(
        score * weight
        for score, weight in available.values()
    ) / total_weight

    expected_weight = sum(
        weight for score, weight in values.values()
    )

    coverage = (
        total_weight / expected_weight * 100
        if expected_weight > 0 else 0
    )

    return round(result, 2), round(coverage, 1)


def parse_price_range(value):

    if not value:
        return None

    text = str(value).replace("$", "").replace(",", "")

    numbers = re.findall(r"\d+(?:\.\d+)?", text)

    if not numbers:
        return None

    try:

        values = [float(x) for x in numbers]

        return sum(values) / len(values)

    except (ValueError, TypeError):
        return None


# ============================================================
# HTTP HELPER
# ============================================================

async def get_json(
    session,
    url,
    headers=None,
    timeout=20,
    retries=1
):

    for attempt in range(retries + 1):

        try:

            async with session.get(
                url,
                headers=headers or HEADERS,
                timeout=aiohttp.ClientTimeout(total=timeout)
            ) as response:

                if response.status != 200:

                    body = await response.text()

                    print(
                        f"[WARN] HTTP {response.status}: "
                        f"{url[:85]} | {body[:180]}"
                    )

                    if response.status in (429, 500, 502, 503, 504):
                        if attempt < retries:
                            await asyncio.sleep(2)
                            continue

                    return None

                return await response.json(content_type=None)

        except asyncio.TimeoutError:

            print(f"[WARN] Timeout: {url[:85]}")

        except Exception as error:

            print(f"[WARN] Request failed: {url[:65]} | {error}")

        if attempt < retries:
            await asyncio.sleep(1)

    return None


# ============================================================
# CNN FEAR & GREED
# ============================================================

async def fetch_cnn_fg(session):

    url = (
        "https://production.dataviz.cnn.io/"
        "index/fearandgreed/graphdata"
    )

    headers = {
        **HEADERS,
        "Referer": "https://www.cnn.com/markets/fear-and-greed"
    }

    data = await get_json(
        session,
        url,
        headers=headers
    )

    if not isinstance(data, dict):
        return None

    try:

        current = data.get("fear_and_greed", {})

        score = safe_float(current.get("score"))

        if score is not None:

            score = clamp(score)

            print(f"[OK] CNN F&G: {score}")

            return score

        history = data.get(
            "fear_and_greed_historical", {}
        ).get("data", [])

        if history:

            score = safe_float(history[-1].get("y"))

            if score is not None:

                print(f"[OK] CNN historical F&G: {score}")

                return clamp(score)

    except Exception as error:

        print(f"[WARN] CNN parsing: {error}")

    print("[WARN] CNN F&G unavailable")

    return None


# ============================================================
# COINMARKETCAP
# ============================================================

async def fetch_cmc(session, endpoint):

    key = CONFIG["cmc_api_key"]

    if not key:
        print("[WARN] CMC_API_KEY not configured")
        return None

    headers = {
        "X-CMC_PRO_API_KEY": key,
        "Accept": "application/json"
    }

    url = (
        "https://pro-api.coinmarketcap.com"
        + endpoint
    )

    data = await get_json(
        session,
        url,
        headers=headers
    )

    if isinstance(data, dict) and data.get("status", {}).get("error_code", 0):

        print(
            "[WARN] CMC API: "
            + str(data["status"].get("error_message", "Unknown error"))
        )

    return data


async def fetch_cmc_fng(session):

    for version in ("v3", "v2"):

        data = await fetch_cmc(
            session,
            f"/{version}/fear-and-greed/latest"
        )

        try:

            item = data["data"]

            if isinstance(item, list):
                item = item[0]

            value = safe_float(item.get("value"))

            if value is not None:

                print(f"[OK] CMC Crypto F&G: {value}")

                return {
                    "value": clamp(value),
                    "label": item.get(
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

        result = {
            "total_mcap": safe_float(
                metrics["quote"]["USD"]["total_market_cap"]
            ),

            "btc_dominance": safe_float(
                metrics.get("btc_dominance")
            ),

            "eth_dominance": safe_float(
                metrics.get("eth_dominance")
            )
        }

        if result["total_mcap"] is not None:
            print("[OK] CMC global metrics")

        return result

    except Exception as error:

        print(f"[WARN] CMC global parsing: {error}")

        return None


async def fetch_usdt_marketcap(session):

    data = await fetch_cmc(
        session,
        "/v1/cryptocurrency/quotes/latest?symbol=USDT&convert=USD"
    )

    try:

        item = data["data"]["USDT"]

        # CMC normally returns a list for symbol queries,
        # but handle both list and dictionary formats.

        if isinstance(item, list):
            item = item[0]

        market_cap = safe_float(
            item["quote"]["USD"]["market_cap"]
        )

        if market_cap is not None:
            print("[OK] CMC USDT market cap")

        return market_cap

    except Exception as error:

        print(f"[WARN] USDT market cap parsing: {error}")

        return None


# ============================================================
# ALTERNATIVE.ME CRYPTO FEAR & GREED
# ============================================================

async def fetch_alternative_fng(session):

    url = "https://api.alternative.me/fng/?limit=1"

    data = await get_json(session, url)

    try:

        value = safe_float(data["data"][0]["value"])

        if value is not None:

            print(f"[OK] Alternative.me F&G: {value}")

            return clamp(value)

    except Exception:
        pass

    print("[WARN] Alternative.me F&G unavailable")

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
        "&price_change_percentage=7d%2C30d"
    )

    data = await get_json(
        session,
        url,
        timeout=25
    )

    if not isinstance(data, list):
        print("[WARN] CoinGecko markets unavailable")
        return None

    print(f"[OK] CoinGecko markets: {len(data)} assets")

    return data


def analyze_coingecko(coins):

    if not coins:
        return None, None

    crypto_results = {}

    for coin in coins:

        coin_id = coin.get("id")

        if coin_id not in ("bitcoin", "ethereum"):
            continue

        price = safe_float(coin.get("current_price"))

        change = safe_float(
            coin.get("price_change_percentage_7d_in_currency")
        )

        # Fallback for API responses with a different field.

        if change is None:
            change = safe_float(
                coin.get("price_change_percentage_7d")
            )

        if price is not None:
            crypto_results[f"{coin_id}_price"] = price

        if change is not None:
            crypto_results[coin_id] = change / 100

    # Altcoin season calculation.

    altseason = None

    for period in ("30d", "7d"):

        key = f"price_change_percentage_{period}_in_currency"

        btc_change = None
        altcoins = []

        for coin in coins:

            symbol = str(
                coin.get("symbol", "")
            ).lower()

            coin_id = coin.get("id", "")

            if symbol in STABLECOINS or symbol in WRAPPED_COINS:
                continue

            change = safe_float(coin.get(key))

            if change is None:
                continue

            if coin_id == "bitcoin":
                btc_change = change
                continue

            if coin_id == "ethereum":
                continue

            altcoins.append(change)

        if btc_change is None or len(altcoins) < 20:
            continue

        outperformed = sum(
            1 for change in altcoins
            if change > btc_change
        )

        index = round(
            outperformed / len(altcoins) * 100
        )

        altseason = {
            "index": index,
            "outperformed": outperformed,
            "total": len(altcoins),
            "period": period,
            "label": get_altseason_label(index)
        }

        break

    return crypto_results, altseason


# ============================================================
# YAHOO FINANCE CHART API
# ============================================================

async def fetch_yahoo_ticker(session, ticker):

    url = (
        "https://query1.finance.yahoo.com/v8/finance/chart/"
        + ticker
        + "?range=1mo&interval=1d&includePrePost=false"
    )

    data = await get_json(
        session,
        url,
        timeout=20
    )

    try:

        result = data["chart"]["result"][0]

        quote = result["indicators"]["quote"][0]

        closes = [
            safe_float(value)
            for value in quote["close"]
        ]

        closes = [
            value for value in closes
            if value is not None
        ]

        if len(closes) < 2:
            return None

        current = closes[-1]
        previous = closes[-2]

        if previous == 0:
            return None

        daily_change = (
            current - previous
        ) / previous

        weekly_change = None

        # Six closing prices = five trading-session intervals.

        if len(closes) >= 6:

            reference = closes[-6]

            if reference > 0:

                weekly_change = (
                    current - reference
                ) / reference

        result_data = {
            "price": current,
            "daily_change": daily_change,
            "weekly_change": weekly_change,
            "previous_price": previous
        }

        print(f"[OK] Yahoo {ticker}: {current:.2f}")

        return result_data

    except Exception as error:

        print(f"[WARN] Yahoo parsing {ticker}: {error}")

        return None


async def fetch_yahoo_with_fallback(session, tickers):

    for ticker in tickers:

        result = await fetch_yahoo_ticker(
            session,
            ticker
        )

        if result is not None:
            return result

    print(
        "[WARN] All Yahoo ticker alternatives failed: "
        + ", ".join(tickers)
    )

    return None


async def fetch_dxy(session):

    return await fetch_yahoo_with_fallback(
        session,
        ["DX-Y.NYB", "DX=F"]
    )


async def fetch_vix(session):

    return await fetch_yahoo_with_fallback(
        session,
        ["^VIX"]
    )


async def fetch_us10y(session):

    return await fetch_yahoo_with_fallback(
        session,
        ["^TNX"]
    )


async def fetch_spy(session):

    return await fetch_yahoo_with_fallback(
        session,
        ["SPY"]
    )


async def fetch_qqq(session):

    return await fetch_yahoo_with_fallback(
        session,
        ["QQQ"]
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

    if not isinstance(events, list):
        return []

    today = datetime.now(timezone.utc).date()

    results = []

    for event in events:

        if str(event.get("impact", "")).lower() != "high":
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

    print(f"[OK] Economic calendar: {len(results)} events")

    return results


def calculate_event_risk(events):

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
# IPO MONITOR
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

    raw_data = data.get("data", {})

    rows = []

    for section in ("upcoming", "priced", "filed"):

        table = raw_data.get(section, {}).get(
            f"{section}Table", {}
        )

        for row in table.get("rows", []) or []:
            rows.append((section, row))

    results = []

    for section, row in rows:

        company = row.get("companyName", "N/A")

        ticker = (
            row.get("proposedTickerSymbol")
            or row.get("symbol", "TBD")
        )

        exchange = (
            row.get("proposedExchange")
            or row.get("exchange", "")
        ).upper()

        if not any(
            name in exchange
            for name in ("NASDAQ", "NYSE")
        ):
            continue

        deal = parse_billions(
            row.get("dollarValueOfSharesOffered")
            or row.get("dealValue")
        )

        if deal == 0:

            try:

                shares = safe_float(
                    str(row.get("sharesOffered", "0"))
                    .replace(",", "")
                )

                price = parse_price_range(
                    row.get("proposedSharePrice")
                    or row.get("priceRange")
                )

                if shares is not None and price is not None:
                    deal = shares * price / 1e9

            except Exception:
                deal = 0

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
            deal / float_max if deal > 0 else 0
        )

        estimated_high = (
            deal / float_min if deal > 0 else 0
        )

        notable = (
            deal >= CONFIG["ipo_deal_alert_b"]
        )

        mega = (
            estimated_low >= CONFIG["ipo_mcap_threshold_b"]
        )

        if not (notable or mega or direct_listing):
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

    print(f"[OK] IPO monitor: {len(results)} qualifying IPOs")

    return sorted(
        results,
        key=lambda item: item["deal"],
        reverse=True
    )


# ============================================================
# MARKET INTERPRETATION
# ============================================================

def interpret_market(
    vix,
    cnn_fg,
    crypto_fg,
    dxy,
    us10y,
    spy,
    qqq,
    btc_change,
    eth_change,
    btc_dom,
    usdt_dom,
    altseason
):

    signals = []

    def add(level, title, message):
        signals.append({
            "level": level,
            "title": title,
            "message": message
        })

    # --------------------------------------------------------
    # VIX
    # --------------------------------------------------------

    if vix:

        value = vix["price"]

        if value >= 40:

            add(
                "HIGH",
                "PANIC / EXTREME VOLATILITY",
                "VIX peste 40. Nivel asociat istoric cu perioade "
                "de stres extrem. Poate crea oportunitati de "
                "acumulare graduala pe actiuni, dar nu confirma "
                "un minim al pietei."
            )

        elif value >= 30:

            add(
                "HIGH",
                "VIX EXTREME - OPPORTUNITY WATCH",
                "VIX peste 30. Istoric, nivelurile ridicate ale "
                "VIX au fost asociate cu randamente ulterioare "
                "peste medie pentru S&P 500. Context potential "
                "favorabil acumularii graduale, nu semnal automat."
            )

        elif value < 12:

            add(
                "MEDIUM",
                "LOW VOLATILITY / COMPLACENCY",
                "VIX sub 12. Volatilitate foarte scazuta. "
                "Poate indica complacenta si subestimarea riscului."
            )

        elif value < 15:

            add(
                "LOW",
                "LOW MARKET VOLATILITY",
                "Volatilitate redusa. Mediul este relativ calm, "
                "dar riscul nu dispare."
            )

    # --------------------------------------------------------
    # CNN FEAR & GREED
    # --------------------------------------------------------

    if cnn_fg is not None:

        if cnn_fg <= 20:

            add(
                "HIGH",
                "EQUITY EXTREME FEAR",
                "CNN Fear & Greed sub 20. Sentiment foarte negativ. "
                "Context contrarian potential favorabil acumularii "
                "graduale de actiuni."
            )

        elif cnn_fg >= 80:

            add(
                "MEDIUM",
                "EQUITY EXTREME GREED",
                "CNN Fear & Greed peste 80. Optimism ridicat. "
                "Atentie la evaluari si la riscul de corectie."
            )

    # --------------------------------------------------------
    # CRYPTO FEAR & GREED
    # --------------------------------------------------------

    if crypto_fg is not None:

        if crypto_fg <= 20:

            add(
                "HIGH",
                "CRYPTO EXTREME FEAR",
                "Crypto Fear & Greed sub 20. Sentiment extrem de "
                "negativ. Poate crea oportunitati pentru investitorii "
                "cu orizont lung, dar nu confirma un minim BTC."
            )

        elif crypto_fg >= 80:

            add(
                "MEDIUM",
                "CRYPTO EXTREME GREED",
                "Crypto Fear & Greed peste 80. Optimism excesiv. "
                "Atentie la riscul de supraincalzire."
            )

    # --------------------------------------------------------
    # DXY
    # --------------------------------------------------------

    if dxy:

        change = dxy["daily_change"] * 100

        if change >= 0.5:

            add(
                "MEDIUM",
                "STRONG US DOLLAR",
                "DXY creste puternic. Un dolar mai puternic poate "
                "pune presiune asupra activelor riscante."
            )

        elif change <= -0.5:

            add(
                "LOW",
                "WEAKENING US DOLLAR",
                "DXY scade puternic. Context potential favorabil "
                "activelor riscante, inclusiv crypto."
            )

    # --------------------------------------------------------
    # US10Y
    # --------------------------------------------------------

    if us10y:

        # Difference in percentage points, not relative percent.
        delta = (
            us10y["price"] - us10y["previous_price"]
        )

        if delta >= 0.05:

            add(
                "MEDIUM",
                "RISING US TREASURY YIELDS",
                "Randamentul US10Y creste cu cel putin 5 puncte "
                "de baza intr-o sesiune. Poate pune presiune "
                "asupra activelor riscante."
            )

        elif delta <= -0.05:

            add(
                "LOW",
                "FALLING US TREASURY YIELDS",
                "Randamentul US10Y scade. Poate reduce presiunea "
                "asupra activelor riscante."
            )

    # --------------------------------------------------------
    # EQUITY MOMENTUM
    # --------------------------------------------------------

    if spy and spy["weekly_change"] is not None:

        if spy["weekly_change"] <= -0.05:

            add(
                "MEDIUM",
                "S&P 500 WEEKLY WEAKNESS",
                "S&P 500 a scazut cu cel putin 5% in cinci sesiuni. "
                "Corectie semnificativa pe termen scurt."
            )

        elif spy["weekly_change"] >= 0.05:

            add(
                "LOW",
                "S&P 500 STRONG MOMENTUM",
                "S&P 500 a crescut cu cel putin 5% in cinci sesiuni. "
                "Momentum pozitiv puternic."
            )

    if qqq and qqq["weekly_change"] is not None:

        if qqq["weekly_change"] <= -0.05:

            add(
                "MEDIUM",
                "NASDAQ WEEKLY WEAKNESS",
                "NASDAQ a scazut cu cel putin 5% in cinci sesiuni."
            )

    # --------------------------------------------------------
    # BTC / ETH MOMENTUM
    # --------------------------------------------------------

    if btc_change is not None and eth_change is not None:

        if btc_change > 0 and eth_change > 0:

            add(
                "LOW",
                "CRYPTO MOMENTUM POSITIVE",
                "BTC si ETH au momentum pozitiv pe 7 zile. "
                "Tendinta recenta este constructiva."
            )

        elif btc_change < 0 and eth_change < 0:

            add(
                "MEDIUM",
                "CRYPTO MOMENTUM NEGATIVE",
                "BTC si ETH au momentum negativ pe 7 zile. "
                "Tendinta recenta este slaba."
            )

    # --------------------------------------------------------
    # USDT DOMINANCE
    # --------------------------------------------------------

    if usdt_dom is not None:

        if usdt_dom >= 7:

            add(
                "MEDIUM",
                "HIGH USDT DOMINANCE",
                "USDT Dominance peste 7%. Pondere ridicata a "
                "stablecoin-ului in capitalizarea crypto. "
                "Poate reflecta pozitionare defensiva."
            )

        elif usdt_dom <= 3:

            add(
                "LOW",
                "LOW USDT DOMINANCE",
                "USDT Dominance sub 3%. Pondere relativ scazuta "
                "a USDT in piata crypto. Nu reprezinta singura "
                "o dovada a intrarilor de capital."
            )

    # --------------------------------------------------------
    # ALTCOIN SEASON
    # --------------------------------------------------------

    if altseason:

        index = altseason["index"]

        if index >= 75:

            add(
                "MEDIUM",
                "ALTCOIN SEASON",
                "Cel putin 75% dintre altcoin-urile analizate "
                "au depasit BTC pe perioada selectata. "
                "Exista semne de rotatie catre risc mai ridicat."
            )

        elif index <= 25:

            add(
                "LOW",
                "BITCOIN SEASON",
                "BTC depaseste majoritatea altcoin-urilor analizate. "
                "Dominanta performantei este la Bitcoin."
            )

    # --------------------------------------------------------
    # COMBINED SIGNALS
    # --------------------------------------------------------

    if (
        vix
        and vix["price"] >= 30
        and cnn_fg is not None
        and cnn_fg <= 20
    ):

        add(
            "HIGH",
            "EQUITY CAPITULATION WATCH",
            "VIX ridicat si CNN Fear & Greed in zona de frica "
            "extrema. Semnalele combinate indica stres important "
            "pe piata de actiuni."
        )

    if (
        crypto_fg is not None
        and crypto_fg <= 20
        and btc_change is not None
        and btc_change > 0
    ):

        add(
            "HIGH",
            "CRYPTO FEAR WITH POSITIVE BTC MOMENTUM",
            "Sentiment crypto extrem de negativ, dar BTC are "
            "momentum pozitiv pe 7 zile. Divergenta interesanta "
            "de urmarit; nu este confirmare de inversare."
        )

    if (
        dxy
        and us10y
        and dxy["daily_change"] >= 0.005
        and (
            us10y["price"] - us10y["previous_price"]
        ) >= 0.05
    ):

        add(
            "HIGH",
            "MACRO PRESSURE",
            "DXY si randamentul US10Y cresc simultan. "
            "Combinatie potential nefavorabila activelor riscante."
        )

    return signals


# ============================================================
# SQLITE
# ============================================================

def save_history(record):

    db_dir = os.path.dirname(CONFIG["database"])

    if db_dir:
        os.makedirs(db_dir, exist_ok=True)

    connection = sqlite3.connect(
        CONFIG["database"],
        timeout=10
    )

    try:

        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA synchronous=NORMAL")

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
        print("[INFO] Discord webhook not configured")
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

                else:

                    print("[OK] Discord message sent")

        except Exception as error:

            print(f"[WARN] Discord: {error}")


# ============================================================
# REPORT HELPERS
# ============================================================

def add_interpretation_lines(lines, signals):

    lines.extend([
        "",
        "=" * 45,
        "🧠 MARKET INTERPRETATION",
        ""
    ])

    if not signals:

        lines.append(
            "ℹ️ No notable interpretation signals detected."
        )

        return

    priority = {
        "HIGH": 0,
        "MEDIUM": 1,
        "LOW": 2
    }

    signals = sorted(
        signals,
        key=lambda item: priority[item["level"]]
    )

    icons = {
        "HIGH": "🔴",
        "MEDIUM": "🟡",
        "LOW": "🟢"
    }

    for signal in signals:

        lines.append(
            f"{icons[signal['level']]} "
            f"{signal['level']} | {signal['title']}"
        )

        lines.append(
            f"   {signal['message']}"
        )

        lines.append("")


# ============================================================
# MAIN
# ============================================================

async def main():

    print("=" * 55)
    print(f"MARKET SENTIMENT ANALYZER v{CONFIG['version']}")
    print("=" * 55)

    os.makedirs(
        CONFIG["output_dir"],
        exist_ok=True
    )

    connector = aiohttp.TCPConnector(
        limit=8,
        ttl_dns_cache=300
    )

    timeout = aiohttp.ClientTimeout(total=30)

    async with aiohttp.ClientSession(
        timeout=timeout,
        connector=connector
    ) as session:

        print("\n[1] Fetching market data...")

        results = await asyncio.gather(

            fetch_dxy(session),
            fetch_vix(session),
            fetch_us10y(session),

            fetch_spy(session),
            fetch_qqq(session),

            fetch_cnn_fg(session),

            fetch_cmc_fng(session),
            fetch_alternative_fng(session),

            fetch_cmc_global(session),
            fetch_usdt_marketcap(session),

            fetch_coingecko_markets(session),

            fetch_events(session),
            fetch_ipos(session),

            return_exceptions=True
        )

        names = [
            "dxy", "vix", "us10y",
            "spy", "qqq",
            "cnn_fg",
            "cmc_fg", "alternative_fg",
            "cmc_global", "usdt_mcap",
            "coingecko",
            "events", "ipos"
        ]

        data = {}

        for name, result in zip(names, results):

            if isinstance(result, Exception):

                print(
                    f"[WARN] {name} task failed: {result}"
                )

                data[name] = None

            else:

                data[name] = result

        dxy = data["dxy"]
        vix = data["vix"]
        us10y = data["us10y"]

        spy = data["spy"]
        qqq = data["qqq"]

        cnn_fg = data["cnn_fg"]

        cmc_fg = data["cmc_fg"]
        alternative_fg = data["alternative_fg"]

        cmc_global = data["cmc_global"]
        usdt_mcap = data["usdt_mcap"]

        events = data["events"] or []
        ipos = data["ipos"] or []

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
        # COINGECKO ANALYSIS
        # ----------------------------------------------------

        crypto_momentum, altseason = analyze_coingecko(
            data["coingecko"]
        )

        btc_change = None
        eth_change = None

        btc_price = None
        eth_price = None

        if crypto_momentum:

            btc_change = crypto_momentum.get("bitcoin")
            eth_change = crypto_momentum.get("ethereum")

            btc_price = crypto_momentum.get("bitcoin_price")
            eth_price = crypto_momentum.get("ethereum_price")

        # ----------------------------------------------------
        # DOMINANCE
        # ----------------------------------------------------

        btc_dom = None
        eth_dom = None
        usdt_dom = None

        if cmc_global:

            btc_dom = cmc_global.get("btc_dominance")
            eth_dom = cmc_global.get("eth_dominance")

            total_mcap = cmc_global.get("total_mcap")

            if (
                usdt_mcap is not None
                and total_mcap is not None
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

        scores["dxy"] = (
            normalize_momentum(
                -dxy["daily_change"],
                CONFIG["macro_momentum_range"]
            )
            if dxy else None
        )

        # VIX

        if vix:

            scores["vix"], vix_zone = get_vix_score(
                vix["price"]
            )

        else:

            scores["vix"] = None
            vix_zone = "N/A"

        # US10Y
        # Use absolute percentage-point change, not relative percent.

        if us10y:

            us10y_delta = (
                us10y["price"] - us10y["previous_price"]
            )

            scores["us10y"] = normalize_momentum(
                -us10y_delta,
                CONFIG["us10y_point_range"]
            )

        else:

            scores["us10y"] = None

        # CNN F&G

        scores["cnn_fg"] = cnn_fg

        # S&P 500

        scores["sp500"] = (
            normalize_momentum(spy["weekly_change"])
            if spy and spy["weekly_change"] is not None
            else None
        )

        # NASDAQ

        scores["nasdaq"] = (
            normalize_momentum(qqq["weekly_change"])
            if qqq and qqq["weekly_change"] is not None
            else None
        )

        # Crypto F&G

        scores["crypto_fg"] = crypto_fg

        # BTC / ETH momentum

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

        # Altseason

        scores["altseason"] = (
            altseason["index"]
            if altseason else None
        )

        # USDT dominance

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

            "dxy": (scores["dxy"], weights["dxy"]),
            "vix": (scores["vix"], weights["vix"]),
            "us10y": (scores["us10y"], weights["us10y"])

        })

        equity_score, equity_quality = weighted_score({

            "cnn_fg": (scores["cnn_fg"], weights["cnn_fg"]),
            "sp500": (scores["sp500"], weights["sp500"]),
            "nasdaq": (scores["nasdaq"], weights["nasdaq"])

        })

        crypto_score, crypto_quality = weighted_score({

            "crypto_fg": (scores["crypto_fg"], weights["crypto_fg"]),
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

        if (
            global_score is None
            or data_quality < CONFIG["minimum_data_quality"]
        ):

            score_status = "INSUFFICIENT DATA"

        else:

            score_status = "VALID"

        # ----------------------------------------------------
        # EVENT RISK
        # ----------------------------------------------------

        event_risk = calculate_event_risk(events)

        # ----------------------------------------------------
        # MARKET INTERPRETATION
        # ----------------------------------------------------

        signals = interpret_market(
            vix=vix,
            cnn_fg=cnn_fg,
            crypto_fg=crypto_fg,
            dxy=dxy,
            us10y=us10y,
            spy=spy,
            qqq=qqq,
            btc_change=btc_change,
            eth_change=eth_change,
            btc_dom=btc_dom,
            usdt_dom=usdt_dom,
            altseason=altseason
        )

        # ----------------------------------------------------
        # REPORT
        # ----------------------------------------------------

        now = datetime.now(timezone.utc)

        lines = [

            f"📊 MARKET SENTIMENT ANALYZER v{CONFIG['version']}",

            f"🕒 Date: {now.strftime('%Y-%m-%d %H:%M UTC')}",

            "=" * 45,

            "",

            "🌍 GLOBAL MARKET SENTIMENT",

            f"Score: {format_score(global_score)}",

            f"Status: {score_status}",

            f"Data Quality: {data_quality:.1f}%",

            (
                f"Sentiment: {get_sentiment_label(global_score)}"
                if global_score is not None
                else "Sentiment: UNAVAILABLE"
            ),

            "",

            "📊 COMPONENT SCORES",

            f"🌐 Macro: {format_score(macro_score)} "
            f"(coverage {macro_quality}%)",

            f"📈 Equity: {format_score(equity_score)} "
            f"(coverage {equity_quality}%)",

            f"₿ Crypto: {format_score(crypto_score)} "
            f"(coverage {crypto_quality}%)",

            f"🔄 Market Structure: {format_score(structure_score)} "
            f"(coverage {structure_quality}%)",

            "",

            "🌐 MACRO INDICATORS",

            (
                f"💵 DXY: {dxy['price']:.2f} "
                f"({dxy['daily_change'] * 100:+.2f}%)"
                if dxy else "💵 DXY: N/A"
            ),

            (
                f"⚡ VIX: {vix['price']:.2f} [{vix_zone}]"
                if vix else "⚡ VIX: N/A"
            ),

            (
                f"📉 US10Y: {us10y['price']:.2f}% "
                f"({(us10y['price'] - us10y['previous_price']):+.3f} pp)"
                if us10y else "📉 US10Y: N/A"
            ),

            "",

            "📈 EQUITY MARKET",

            (
                f"😨 CNN Fear & Greed: {cnn_fg:.1f}/100"
                if cnn_fg is not None
                else "CNN F&G: N/A"
            ),

            (
                f"🇺🇸 S&P 500 5-session: "
                f"{spy['weekly_change'] * 100:+.2f}%"
                if spy and spy["weekly_change"] is not None
                else "S&P 500 Momentum: N/A"
            ),

            (
                f"💻 NASDAQ 5-session: "
                f"{qqq['weekly_change'] * 100:+.2f}%"
                if qqq and qqq["weekly_change"] is not None
                else "NASDAQ Momentum: N/A"
            ),

            "",

            "₿ CRYPTO MARKET",

            (
                f"😨 Crypto Fear & Greed: "
                f"{crypto_fg:.1f}/100 [{crypto_fg_source}]"
                if crypto_fg is not None
                else "Crypto F&G: N/A"
            ),

            (
                f"🟠 BTC: ${btc_price:,.2f} | "
                f"7d: {btc_change * 100:+.2f}%"
                if btc_price is not None and btc_change is not None
                else (
                    f"🟠 BTC 7d: {btc_change * 100:+.2f}%"
                    if btc_change is not None
                    else "🟠 BTC: N/A"
                )
            ),

            (
                f"🔵 ETH: ${eth_price:,.2f} | "
                f"7d: {eth_change * 100:+.2f}%"
                if eth_price is not None and eth_change is not None
                else (
                    f"🔵 ETH 7d: {eth_change * 100:+.2f}%"
                    if eth_change is not None
                    else "🔵 ETH: N/A"
                )
            ),

            (
                f"₿ BTC Dominance: {btc_dom:.2f}%"
                if btc_dom is not None
                else "BTC Dominance: N/A"
            ),

            (
                f"🔵 ETH Dominance: {eth_dom:.2f}%"
                if eth_dom is not None
                else "ETH Dominance: N/A"
            ),

            (
                f"💵 USDT Dominance: {usdt_dom:.2f}%"
                if usdt_dom is not None
                else "USDT Dominance: N/A"
            ),

            (
                f"🔄 Altcoin Season: {altseason['label']} "
                f"({altseason['index']}/100, {altseason['period']})"
                if altseason
                else "Altcoin Season: N/A"
            ),

            "",

            "=" * 45,

            "⚠️ ECONOMIC EVENT RISK",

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
                    f"📅 {event['title']} | "
                    f"{event['date']} | "
                    f"{event['time']} | {label}"
                )

        else:

            lines.append(
                "ℹ️ No matching high-impact USD events detected."
            )

        # ----------------------------------------------------
        # INTERPRETATION
        # ----------------------------------------------------

        add_interpretation_lines(lines, signals)

        # ----------------------------------------------------
        # DATA QUALITY DIAGNOSTICS
        # ----------------------------------------------------

        lines.extend([
            "",
            "=" * 45,
            "🔍 DATA SOURCE STATUS",
            ""
        ])

        source_status = [
            ("Yahoo DXY", dxy),
            ("Yahoo VIX", vix),
            ("Yahoo US10Y", us10y),
            ("Yahoo SPY", spy),
            ("Yahoo QQQ", qqq),
            ("CNN F&G", cnn_fg),
            ("CMC Global", cmc_global),
            ("CMC USDT", usdt_mcap),
            ("CoinGecko", data["coingecko"]),
            ("Economic Calendar", events),
            ("Nasdaq IPO", ipos)
        ]

        for name, value in source_status:

            available = (
                value is not None
                and value != []
            )

            lines.append(
                f"{'✅' if available else '❌'} {name}: "
                f"{'OK' if available else 'UNAVAILABLE'}"
            )

        # ----------------------------------------------------
        # IPO REPORT
        # ----------------------------------------------------

        lines.extend([
            "",
            "=" * 45,
            "🏦 IPO MONITOR",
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

                    f"🚀 {tag}: {ipo['company']}",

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

                    "Note: NOT a confirmed valuation.",

                    ""

                ])

        else:

            lines.append(
                "ℹ️ No qualifying major IPOs detected."
            )

        lines.extend([
            "",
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
        # SQLITE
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

                "btc": btc_price,
                "eth": eth_price,

                "vix": vix["price"] if vix else None,
                "dxy": dxy["price"] if dxy else None,
                "us10y": us10y["price"] if us10y else None
            }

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
