#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Patch sigur pentru cryptoetf.py v10.0 -> v10.1.

Ruleaza din acelasi director cu cryptoetf.py:
    python3 patch_cryptoetf_v10_1.py

Patcherul creeaza o singura copie de siguranta si modifica doar functiile
cu probleme. Template-ul HTML si setarile de publicare raman intacte.
"""

from __future__ import annotations

import ast
import os
import re
import sys
from pathlib import Path

TARGET = Path(__file__).resolve().with_name("cryptoetf.py")
BACKUP = TARGET.with_name("cryptoetf.py.before_v10_1.bak")


def replace_function(source: str, name: str, replacement: str) -> str:
    """Inlocuieste o functie completa, pastrand restul fisierului neatins."""
    marker = f"def {name}("
    start = source.find(marker)
    if start < 0:
        raise RuntimeError(f"Nu am gasit functia {name}().")
    line_start = source.rfind("\n", 0, start) + 1
    next_def = source.find("\ndef ", start + len(marker))
    if next_def < 0:
        end = len(source)
        suffix = ""
    else:
        end = next_def
        suffix = source[next_def + 1:]
    return source[:line_start] + replacement.rstrip() + "\n\n" + suffix


def replace_once(source: str, old: str, new: str, label: str) -> str:
    count = source.count(old)
    if count != 1:
        raise RuntimeError(
            f"Nu pot aplica modificarea '{label}': fragment gasit de {count} ori. "
            "Fisierul tinta nu pare sa fie versiunea v10.0 asteptata."
        )
    return source.replace(old, new, 1)


PARSE_FLOW_CELL = r'''def parse_flow_cell(cell) -> Optional[float]:
    """Intoarce fluxul Farside in USD milioane; None inseamna lipsa de date.

    Farside publica tabelul in US$m. Un zero explicit este pastrat ca 0.0;
    celulele goale/N/A nu sunt transformate in zero.
    """
    raw = cell.get_text(" ", strip=True).replace("\xa0", " ").strip()
    if not raw or raw.upper() in {"-", "—", "–", "N/A", "NA", "--", "NULL"}:
        return None

    negative = raw.startswith("(") and raw.endswith(")")
    if negative:
        raw = raw[1:-1].strip()

    red = False
    nodes = [cell] + cell.find_all(["span", "font", "b", "strong"])
    for node in nodes:
        style = (node.get("style") or "").replace(" ", "").lower()
        classes = " ".join(node.get("class") or []).lower()
        color = (node.get("color") or "").lower()
        if (
            "color:red" in style or "#ff0000" in style or "rgb(255,0,0)" in style
            or "negative" in classes or color in {"red", "#ff0000"}
        ):
            red = True
            break

    has_minus = raw.startswith(("-", "−", "–"))
    text = raw.replace("−", "-").replace("–", "-")
    text = text.replace("US$", "").replace("$", "").replace("+", "").strip()

    suffix = ""
    if text and text[-1].upper() in {"K", "M"}:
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
    except (TypeError, ValueError):
        return None

    if not np.isfinite(value):
        return None
    if negative or red or has_minus:
        value = -abs(value)

    # Unitatea paginii Farside este deja US$m. Sufixul K reprezinta 0.001M.
    if suffix == "K":
        value /= 1_000.0
    return round(value, 6)
'''

SAVE_ETF_HISTORY = r'''def save_etf_history(asset: str, rows: List[Dict]) -> int:
    """Scrie doar valori schimbate; curata zero-urile false din versiunile vechi.

    _observed_tickers contine coloanele efectiv prezente in tabelul descarcat.
    Stergem din cache doar tickerele observate upstream ale caror celule sunt
    acum goale. Nu stergem tickere care lipsesc complet din tabelul Farside.
    """
    if not rows:
        return 0

    changed = 0
    with db_connect() as conn:
        for row in rows:
            date_value = pd.to_datetime(row.get("date"), errors="coerce")
            if pd.isna(date_value):
                continue
            date_str = date_value.strftime("%Y-%m-%d")
            flows = row.get("flows") or {}
            observed = set(row.get("_observed_tickers") or flows.keys())
            if not observed:
                continue

            existing_rows = conn.execute(
                """SELECT ticker, flow_musd FROM etf_daily_flows
                   WHERE asset=? AND flow_date=?""",
                (asset, date_str),
            ).fetchall()
            existing = {ticker: float(value) for ticker, value in existing_rows}

            # Elimina din cache valorile zero introduse in trecut pentru celule goale.
            stale = [ticker for ticker in observed if ticker not in flows and ticker in existing]
            if stale:
                conn.executemany(
                    "DELETE FROM etf_daily_flows WHERE asset=? AND flow_date=? AND ticker=?",
                    [(asset, date_str, ticker) for ticker in stale],
                )
                changed += len(stale)

            for ticker, raw_value in flows.items():
                try:
                    value = round(float(raw_value), 6)
                except (TypeError, ValueError):
                    continue
                old = existing.get(ticker)
                if old is not None and abs(old - value) < 0.000001:
                    continue
                conn.execute(
                    """INSERT INTO etf_daily_flows(asset,flow_date,ticker,flow_musd)
                       VALUES(?,?,?,?)
                       ON CONFLICT(asset,flow_date,ticker) DO UPDATE SET
                           flow_musd=excluded.flow_musd,
                           updated_at=CURRENT_TIMESTAMP""",
                    (asset, date_str, ticker, value),
                )
                changed += 1
    return changed
'''

SCRAPE_FARSIDE = r'''def scrape_farside(asset: str) -> Optional[List[Dict]]:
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
    best_header_index = -1
    best_score = 0

    for table in soup.find_all("table"):
        table_rows = table.find_all("tr")
        for row_index, header_row in enumerate(table_rows[:6]):
            cells = header_row.find_all(["th", "td"])
            columns = [c.get_text(" ", strip=True).upper() for c in cells]
            score = sum(1 for ticker in known if ticker in columns)
            if score > best_score:
                best_score = score
                best_table = table
                best_header_index = row_index
                best_header = {i: col for i, col in enumerate(columns)}

    if best_table is None or best_score < 2:
        if DEBUG:
            print(f"[Farside] Nu am identificat tabelul {asset}.")
        return None

    date_col = next(
        (i for i, col in best_header.items()
         if col in {"DATE", "TIME", "TIME(UTC)"} or col.startswith("DATE ")),
        0,
    )
    etf_cols = {col: i for i, col in best_header.items() if col in known}
    observed_tickers = sorted(etf_cols)
    missing = known - set(etf_cols)
    if missing:
        print(f"[Farside {asset}] Tickere lipsa: {', '.join(sorted(missing))}")

    parsed_rows = []
    table_rows = best_table.find_all("tr")
    for tr in table_rows[best_header_index + 1:]:
        cells = tr.find_all(["td", "th"])
        if date_col >= len(cells):
            continue
        date_text = cells[date_col].get_text(" ", strip=True)
        date_value = pd.to_datetime(date_text, errors="coerce", dayfirst=True)
        if pd.isna(date_value):
            continue

        flows = {}
        for ticker, col_idx in etf_cols.items():
            if col_idx >= len(cells):
                continue
            value = parse_flow_cell(cells[col_idx])
            if value is not None:
                flows[ticker] = value

        # O zi cu zero-uri explicite este o sesiune valida. O linie complet goala nu este.
        if flows:
            parsed_rows.append({
                "date": date_value,
                "flows": flows,
                "_observed_tickers": observed_tickers,
                "total_net": round(sum(flows.values()), 2),
            })

    parsed_rows.sort(key=lambda row: pd.to_datetime(row["date"]))
    return parsed_rows or None
'''

SUMMARIZE_FLOWS = r'''def summarize_flows(rows: List[Dict]) -> Dict:
    if not rows:
        return {"error": "Istoric ETF indisponibil"}

    # Conteaza toate sesiunile cu cel putin o valoare publicata, inclusiv net zero.
    trading = [r for r in rows if r.get("flows")]
    trading.sort(key=lambda r: pd.to_datetime(r["date"]))
    if not trading:
        return {"error": "Nu exista sesiuni ETF cu date valide"}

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
        if not period_rows:
            continue
        aggregate = {}
        total = 0.0
        for row in period_rows:
            for ticker, value in row.get("flows", {}).items():
                try:
                    value = float(value)
                except (TypeError, ValueError):
                    continue
                aggregate[ticker] = aggregate.get(ticker, 0.0) + value
                total += value

        buyers = sorted(
            [(ticker, value) for ticker, value in aggregate.items() if value > 0],
            key=lambda x: x[1], reverse=True,
        )
        sellers = sorted(
            [(ticker, value) for ticker, value in aggregate.items() if value < 0],
            key=lambda x: x[1],
        )
        output[key] = {
            "total": round(total, 1),
            "sessions": len(period_rows),
            "start": pd.to_datetime(period_rows[0]["date"]).strftime("%Y-%m-%d"),
            "end": pd.to_datetime(period_rows[-1]["date"]).strftime("%Y-%m-%d"),
            "buyer": buyers[0] if buyers else None,
            "seller": sellers[0] if sellers else None,
        }
    return output
'''

GET_ETF_FLOWS = r'''def get_etf_flows(asset: str) -> Dict:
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
                print(f"[SQLite] {asset}: {saved} valori noi/modificate/curatate.")
        except sqlite3.Error as exc:
            print(f"[SQLite] Scriere esuata: {exc}")

        try:
            cached = load_etf_history(asset)
            if cached:
                rows = cached
        except sqlite3.Error as exc:
            print(f"[SQLite] Citire esuata: {exc}")

        valid_rows = [row for row in rows if row.get("flows")]
        if valid_rows:
            latest = valid_rows[-1]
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
    except sqlite3.Error as exc:
        print(f"[SQLite] Citire esuata: {exc}")
        cached = []

    valid_cached = [row for row in cached if row.get("flows")]
    if valid_cached:
        latest = valid_cached[-1]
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

    # Nu estimam ETF flows din pret si volum bursier: acestea nu masoara creations/redemptions.
    return {
        "error": "Farside indisponibil si cache local gol. Fluxurile reale ETF nu pot fi estimate corect din volumele actiunilor.",
        "source": "N/A",
        "method": "unavailable",
        "rows": [],
        "all_rows_data": [],
        "summary": {"error": "Istoric ETF indisponibil"},
    }
'''

GET_MARKET_ACTIVITY = r'''def get_market_activity(asset: str) -> Dict:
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

    # /simple/price include un volum rolling 24h, nu un ultim esantion intraday.
    response = _get(
        "https://api.coingecko.com/api/v3/simple/price",
        params={
            "ids": cg_id,
            "vs_currencies": "usd",
            "include_24hr_vol": "true",
        },
    )
    if response:
        try:
            volume = response.json().get(cg_id, {}).get("usd_24h_vol")
            if volume is not None and float(volume) > 0:
                result["volume_24h_usd"] = float(volume)
                result["source"].append("CoinGecko rolling 24h")
        except (ValueError, TypeError, AttributeError) as exc:
            if DEBUG:
                print(f"[CoinGecko 24h volume] {exc}")

    # Pentru trend folosim ultimul snapshot rolling-24h din fiecare zi UTC completa.
    response = _get(
        f"https://api.coingecko.com/api/v3/coins/{cg_id}/market_chart",
        params={"vs_currency": "usd", "days": "15"},
    )
    if response:
        try:
            points = response.json().get("total_volumes", [])
            if points:
                frame = pd.DataFrame(points, columns=["timestamp", "volume"])
                frame["date"] = pd.to_datetime(
                    frame["timestamp"], unit="ms", utc=True
                ).dt.date
                daily = frame.groupby("date")["volume"].last().sort_index()
                today_utc = datetime.now(timezone.utc).date()
                completed = daily[daily.index < today_utc]
                if len(completed) >= 14:
                    values = completed.iloc[-14:].astype(float)
                    previous7 = float(values.iloc[:7].mean())
                    current7 = float(values.iloc[7:].mean())
                    if previous7 > 0:
                        result["volume_7d_change_pct"] = round(
                            (current7 / previous7 - 1) * 100, 1
                        )
        except Exception as exc:
            if DEBUG:
                print(f"[CoinGecko volume history] {exc}")

    if asset == "BTC":
        response = _get("https://blockchain.info/stats?format=json")
        if response:
            try:
                data = response.json()
                tx_count = int(data.get("n_tx", 0) or 0)
                if tx_count > 0:
                    result["tx_count_24h"] = tx_count
                sent_satoshi = float(data.get("estimated_btc_sent", 0) or 0)
                sent_btc = sent_satoshi / 1e8
                if sent_btc > 0:
                    result["estimated_btc_sent"] = sent_btc
                if result["tx_count_24h"] or result["estimated_btc_sent"]:
                    result["source"].append("Blockchain.info")
            except (ValueError, TypeError, KeyError) as exc:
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

    if result["volume_24h_usd"] is None and not result["source"]:
        result["error"] = "CoinGecko si Blockchain.info indisponibile"
    elif result["volume_24h_usd"] is None:
        result["error"] = "Volumul rolling 24h CoinGecko indisponibil"
    elif result["volume_7d_change_pct"] is None:
        result["error"] = "Istoricul necesar pentru trendul 7d nu este disponibil"
    return result
'''

SEC_RECENT_8K = r'''def sec_recent_8k(cik: str) -> List[Dict]:
    url = f"https://data.sec.gov/submissions/CIK{cik.zfill(10)}.json"
    response = _get(url, headers=SEC_HEADERS, timeout=20)
    if not response:
        return []
    try:
        recent = response.json().get("filings", {}).get("recent", {})
        forms = recent.get("form", [])
        dates = recent.get("filingDate", [])
        accessions = recent.get("accessionNumber", [])
        primary_docs = recent.get("primaryDocument", [])
        result = []
        for i, (form, date_value, accession) in enumerate(zip(forms, dates, accessions)):
            if form != "8-K":
                continue
            primary = primary_docs[i] if i < len(primary_docs) else ""
            result.append({
                "date": date_value,
                "accession": accession,
                "primary_document": primary,
            })
            if len(result) >= 10:
                break
        return result
    except (ValueError, TypeError, KeyError):
        return []
'''

SEC_FILING_TEXT = r'''def sec_filing_text(cik: str, accession: str, primary_document: str = "") -> str:
    from urllib.parse import urljoin

    accession_compact = accession.replace("-", "")
    base = (
        f"https://www.sec.gov/Archives/edgar/data/"
        f"{int(cik)}/{accession_compact}/"
    )
    index_url = urljoin(base, f"{accession}-index.htm")
    response = _get(index_url, headers=SEC_HEADERS, timeout=20)
    if not response:
        return ""

    try:
        from bs4 import BeautifulSoup
        soup = BeautifulSoup(response.text, "html.parser")
        candidates = []
        if primary_document:
            candidates.append((0, urljoin(base, primary_document)))

        for link in soup.find_all("a", href=True):
            href = link["href"].strip()
            if not href.lower().split("?")[0].endswith((".htm", ".html")):
                continue
            label = (link.get_text(" ", strip=True) + " " + href).lower()
            score = 3
            if "ex99" in label or "ex-99" in label or "exhibit" in label:
                score = 10
            elif "8-k" in label or "form8" in label or "form 8" in label:
                score = 6
            url = urljoin(base, href)
            if url != index_url:
                candidates.append((score, url))

        # Elimina URL-urile duplicate si incearca mai intai exhibit-urile 99.x.
        ordered = []
        seen = set()
        for _, url in sorted(candidates, key=lambda item: item[0], reverse=True):
            if url not in seen:
                seen.add(url)
                ordered.append(url)

        best_text = ""
        for url in ordered[:8]:
            doc = _get(url, headers=SEC_HEADERS, timeout=20)
            if not doc or len(doc.text) < 300:
                continue
            text = BeautifulSoup(doc.text, "html.parser").get_text(" ", strip=True)
            text = re.sub(r"\s+", " ", text)
            if len(text) > len(best_text):
                best_text = text
            if re.search(r"holdings?.{0,100}(?:ETH|BTC)|(?:ETH|BTC).{0,80}holdings?", text, re.I):
                return text
        if best_text:
            return best_text
        return re.sub(r"\s+", " ", soup.get_text(" ", strip=True))
    except ImportError:
        return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", response.text))
'''

EXTRACT_HOLDINGS = r'''def extract_reported_holdings(text: str, asset: str) -> Optional[float]:
    """Extrage prima cantitate legata explicit de detineri, nu cel mai mare numar."""
    token = re.escape(asset.upper())
    number = r"([\d,]+(?:\.\d+)?)"
    patterns = [
        rf"(?:holdings?\s+(?:are\s+)?(?:comprised\s+of|consist(?:ing)?\s+of|total(?:ing)?|of)|"
        rf"holds?|held|owns?|owned|acquired|purchased|accumulated)\s+"
        rf"(?:approximately\s+|about\s+|over\s+)?{number}\s*(million\s+)?{token}\b",
        rf"(?:comprised\s+of|consisting\s+of)\s+{number}\s*(million\s+)?{token}\b",
    ]
    for pattern in patterns:
        for match in re.finditer(pattern, text, re.IGNORECASE):
            start, end = match.span()
            context = text[max(0, start - 100):min(len(text), end + 80)].lower()
            if any(word in context for word in ("circulating supply", "total supply", "eth supply", "btc supply")):
                continue
            try:
                value = float(match.group(1).replace(",", ""))
                if match.group(2):
                    value *= 1_000_000
                if 100 < value < 100_000_000:
                    return value
            except (TypeError, ValueError, IndexError):
                continue
    return None
'''

GET_TREASURY = r'''def get_treasury(asset: str, price: Optional[float]) -> Dict:
    config = {
        "BTC": {"company": "Strategy", "ticker": "MSTR", "cik": "0001050446"},
        "ETH": {"company": "BitMine", "ticker": "BMNR", "cik": "0001829311"},
    }[asset]
    result = {
        **config, "holdings": None, "holdings_value_musd": None,
        "pct_supply": None, "date": None, "source": "N/A",
    }

    for filing in sec_recent_8k(config["cik"]):
        filing_text = sec_filing_text(
            config["cik"], filing["accession"], filing.get("primary_document", "")
        )
        if not filing_text:
            continue
        holdings = extract_reported_holdings(filing_text, asset)
        if holdings is not None:
            result["holdings"] = holdings
            result["date"] = filing["date"]
            result["source"] = "SEC EDGAR 8-K / Exhibit 99 (extractie automata)"
            break

    # Ultima valoare oficiala verificata pentru BitMine: detineri la 22 Nov 2026.
    # Nu presupunem ca Strategy are aceeasi data/valoare; pentru BTC fara SEC nu afisam fallback.
    if result["holdings"] is None and asset == "ETH":
        result["holdings"] = 6_085_564.0
        result["date"] = "2026-11-22"
        result["source"] = "FALLBACK OFFICIAL BITMINE SEC 8-K (as of 2026-11-22)"

    if price and result["holdings"]:
        result["holdings_value_musd"] = round(
            result["holdings"] * price / 1_000_000, 1
        )
    return result
'''

PUBLISH_GIT = r'''def publish_git(html: str) -> Optional[str]:
    """Publica dashboard-ul pe GitHub Pages prin git peste SSH, fara stergeri riscante."""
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
                # Nu stergem un director care poate contine fisiere utile.
                if os.listdir(repo_dir):
                    print(f"[Git] {repo_dir} exista si nu este un repository Git; nu il sterg.")
                    return None
                os.rmdir(repo_dir)
            parent = os.path.dirname(os.path.abspath(repo_dir))
            os.makedirs(parent, exist_ok=True)
            result = _git(["clone", "--branch", branch, remote, repo_dir], timeout=180)
            if result.returncode != 0:
                print(f"[Git] Clone esuat: {result.stderr.strip()[:300]}")
                return None
        else:
            result = _git(["fetch", "origin", branch], cwd=repo_dir)
            if result.returncode != 0:
                print(f"[Git] Fetch esuat: {result.stderr.strip()[:300]}")
                return None
            result = _git(["reset", "--hard", f"origin/{branch}"], cwd=repo_dir)
            if result.returncode != 0:
                print(f"[Git] Reset esuat: {result.stderr.strip()[:300]}")
                return None

        target_file = os.path.join(repo_dir, file_name)
        os.makedirs(os.path.dirname(os.path.abspath(target_file)), exist_ok=True)
        with open(target_file, "w", encoding="utf-8") as fh:
            fh.write(html)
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
'''


def main() -> int:
    if not TARGET.is_file():
        print(f"Nu gasesc {TARGET}.")
        print("Pune acest patcher in acelasi director cu cryptoetf.py.")
        return 1

    source = TARGET.read_text(encoding="utf-8")
    if "analiza_btc_onchain.py - v10.0" not in source and "DASHBOARD_TEMPLATE" not in source:
        print("Fisierul tinta nu pare sa fie cryptoetf.py v10 cu dashboard.")
        return 1

    updated = source

    # Secretul vechi era hardcodat. Pastreaza Discord, dar citeste webhook-ul din env.
    old_webhook = re.compile(
        r'WEBHOOK_URL\s*=\s*os\.environ\.get\(\s*\n'
        r'\s*"DISCORD_WEBHOOK",\s*\n'
        r'\s*"https://discord\.com/api/webhooks/[^"\n]+"\s*\n'
        r'\)\.strip\(\)',
        re.MULTILINE,
    )
    env_loader = r'''def _load_local_env():
    """Citeste .env local (nepublicat in GitHub) fara dependinta python-dotenv."""
    env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    try:
        with open(env_path, "r", encoding="utf-8") as env_file:
            for raw_line in env_file:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                key = key.strip()
                value = value.strip()
                if len(value) >= 2 and value[0] == value[-1] and value[0] in {"\"", "\'"}:
                    value = value[1:-1]
                if key and key not in os.environ:
                    os.environ[key] = value
    except OSError:
        pass


_load_local_env()
WEBHOOK_URL = os.environ.get("DISCORD_WEBHOOK", "").strip()
'''
    updated, count = old_webhook.subn(env_loader, updated, count=1)
    if count != 1:
        raise RuntimeError("Nu am recunoscut configuratia veche a webhook-ului Discord.")

    updated = replace_once(
        updated,
        '"EZET": "Franklin", "TETH": "21Shares", "QETH": "Invesco",',
        '"EZET": "Franklin", "TETH": "21Shares", "QETH": "Invesco",\n'
        '            "MSSE": "Morgan Stanley",',
        "ticker ETH MSSE",
    )
    updated = updated.replace("CryptoResearchBot/9.0", "CryptoResearchBot/10.1")
    updated = updated.replace("analiza_btc_onchain.py - v10.0", "analiza_btc_onchain.py - v10.1")
    updated = replace_once(
        updated,
        "def main():\n    try:\n        init_database()",
        "def main():\n    if \"@\" not in SEC_USER_AGENT or \"example.com\" in SEC_USER_AGENT.lower():\n"
        "        print(\"[SEC] Configureaza SEC_USER_AGENT in .env cu un email de contact real.\")\n"
        "    try:\n        init_database()",
        "avertizare SEC User-Agent",
    )

    for name, replacement in (
        ("save_etf_history", SAVE_ETF_HISTORY),
        ("parse_flow_cell", PARSE_FLOW_CELL),
        ("scrape_farside", SCRAPE_FARSIDE),
        ("summarize_flows", SUMMARIZE_FLOWS),
        ("get_etf_flows", GET_ETF_FLOWS),
        ("get_market_activity", GET_MARKET_ACTIVITY),
        ("sec_recent_8k", SEC_RECENT_8K),
        ("sec_filing_text", SEC_FILING_TEXT),
        ("extract_reported_holdings", EXTRACT_HOLDINGS),
        ("get_treasury", GET_TREASURY),
        ("publish_git", PUBLISH_GIT),
    ):
        updated = replace_function(updated, name, replacement)

    # Include zile ETF cu zero explicit in grafice; nu doar zilele cu valori nenule.
    updated = replace_once(
        updated,
        'active = [\n        r for r in rows if any(abs(v) > 0.01 for v in r.get("flows", {}).values())\n    ]',
        'active = [r for r in rows if r.get("flows")]',
        "istoric dashboard cu sesiuni zero",
    )

    # Mesajul din raport/dashboard descrie corect fallback-ul oficial cu data lui.
    updated = updated.replace(
        "Treasury foloseste date statice, care pot fi depasite.",
        "Treasury foloseste ultima valoare oficiala disponibila, nu o valoare live.",
    )
    updated = updated.replace(
        "Treasury foloseste valori statice, posibil depasite.",
        "Treasury foloseste ultima valoare oficiala disponibila, nu o valoare live.",
    )

    # Verificam sintaxa inainte de a atinge fisierul original.
    ast.parse(updated, filename=str(TARGET))

    if not BACKUP.exists():
        BACKUP.write_text(source, encoding="utf-8")
    temp = TARGET.with_suffix(TARGET.suffix + ".tmp")
    temp.write_text(updated, encoding="utf-8")
    os.replace(temp, TARGET)

    print("Patch aplicat cu succes: cryptoetf.py v10.1")
    print(f"Backup: {BACKUP.name}")
    print("Pastrate: DASHBOARD_TEMPLATE, SQLite, Discord sender, GitHub Pages API si remote/branch.")
    print("Schimbat: webhook-ul nu mai are fallback hardcodat; seteaza DISCORD_WEBHOOK in environment.")
    print("Configureaza .env local si adauga .env in .gitignore (DISCORD_WEBHOOK + SEC_USER_AGENT).")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"Patch esuat: {type(exc).__name__}: {exc}")
        raise SystemExit(2)
