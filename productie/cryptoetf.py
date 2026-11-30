#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Repara treasury (v10.5) in codul care genereaza dashboardul.

Rulare:  python3 repara_cryptoetf.py

Cauta in home, /opt, /srv si in folderele din crontab orice .py care produce
treasury (indiferent de nume), face backup, repara si testeaza live BTC si ETH.
Testul nu trimite pe Discord si nu publica pe GitHub.
"""

import ast
import os
import re
import subprocess
import sys
from datetime import datetime
from pathlib import Path

START = "# === TREASURY LIVE START ==="
END = "# === TREASURY LIVE END ==="

BLOCK = r'''# === TREASURY LIVE START ===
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
'''


def _defs(source: str):
    return [n for n in ast.parse(source).body
            if isinstance(n, ast.FunctionDef) and n.name == "get_treasury"]


def apply_patch(source: str) -> str:
    """Pune blocul nou si elimina orice alta definitie get_treasury()."""
    marker = "# __TREASURY_PLACEHOLDER__\n"
    if START in source and END in source:
        start = source.index(START)
        end = source.index(END) + len(END)
        source = source[:start] + marker + source[end:].lstrip("\r\n")

    # De la ultima la prima, ca numerele de linie sa ramana corecte.
    nodes = _defs(source)
    placed = marker in source
    for position, node in reversed(list(enumerate(nodes))):
        lines = source.splitlines(keepends=True)
        first = min([node.lineno] + [d.lineno for d in node.decorator_list])
        insert = marker if (position == 0 and not placed) else ""
        source = "".join(lines[:first - 1]) + insert + "".join(lines[node.end_lineno:])

    if marker not in source:
        raise RuntimeError("Nu am gasit get_treasury() in fisier.")
    updated = source.replace(marker, BLOCK, 1)
    ast.parse(updated)
    if len(_defs(updated)) != 1:
        raise RuntimeError("Rezultat invalid: get_treasury() nu este unica.")
    return updated


def live_test(target: Path) -> None:
    if "__main__" not in target.read_text(encoding="utf-8"):
        print("Sar peste testul live (lipseste garda __main__).")
        return
    code = (
        "import sys; sys.path.insert(0, '.')\n"
        f"import {target.stem} as c\n"
        "for a in ('BTC', 'ETH'):\n"
        "    r = c.get_treasury(a)\n"
        "    print(a, '|', r['holdings'], '|', r['date'], '|', r['source'])\n"
    )
    print("--- Test live treasury ---", flush=True)
    try:
        subprocess.run([sys.executable, "-c", code], cwd=target.parent, timeout=600)
    except subprocess.TimeoutExpired:
        print("Testul live a depasit 10 minute.")


def _cron_text() -> str:
    try:
        return subprocess.run(["crontab", "-l"], capture_output=True, text=True).stdout
    except OSError:
        return ""


def scan() -> tuple:
    """Returneaza (fisiere de reparat, fisiere cu FALLBACK STATIC nereparabile)."""
    me = Path(__file__).resolve()
    roots = {Path.home(), me.parent, Path("/opt"), Path("/srv")}
    for path in re.findall(r"(/[^\s'\";&|>]+)", _cron_text()):
        p = Path(path)
        folder = p if p.is_dir() else p.parent
        if folder.is_dir() and str(folder).startswith(("/home/", "/root", "/opt", "/srv", "/var/www")):
            roots.add(folder)
    targets, others, seen = [], [], set()
    for root in sorted(roots):
        for folder, dirs, files in os.walk(root):
            dirs[:] = [d for d in dirs if not d.startswith(".") and d not in
                       ("venv", "env", "site-packages", "node_modules", "__pycache__")]
            for name in files:
                if not name.endswith(".py"):
                    continue
                path = (Path(folder) / name).resolve()
                if path in seen or path == me:
                    continue
                seen.add(path)
                try:
                    source = path.read_text(encoding="utf-8")
                except (OSError, UnicodeDecodeError):
                    continue
                if "__TREASURY_PLACEHOLDER__" in source:  # alt script de reparare
                    continue
                static = "FALLBACK STATIC" in source
                if not (static or name == "cryptoetf.py" or START in source):
                    continue
                try:
                    nodes = _defs(source)
                except SyntaxError:
                    others.append(path)
                    continue
                if nodes:
                    targets.append(path)
                elif static or name == "cryptoetf.py":
                    others.append(path)
    return sorted(targets), sorted(others)


def show_static(path: Path) -> None:
    """Arata contextul liniilor care mai contin textul vechi."""
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return
    for n, line in enumerate(lines):
        if "FALLBACK STATIC" in line:
            print(f"--- {path}, linia {n + 1}")
            for i in range(max(0, n - 8), min(len(lines), n + 3)):
                print(f"{i + 1:5}: {lines[i]}")


def ensure_user_agent(folder: Path) -> None:
    """SEC cere un User-Agent cu email; fara el nu exista date live."""
    env = folder / ".env"
    try:
        text = env.read_text(encoding="utf-8-sig") if env.exists() else ""
    except OSError:
        return
    current = os.environ.get("SEC_USER_AGENT", "")
    for line in text.splitlines():
        key, sep, raw = line.strip().partition("=")
        if sep and key.replace("export ", "").strip() == "SEC_USER_AGENT":
            current = current or raw.strip().strip("\"'")
    if "@" in current and "example.com" not in current.lower():
        return
    if not sys.stdin.isatty():
        print(f"Adauga in {env}:  SEC_USER_AGENT=Nume email@domeniu")
        return
    email = input("Email pentru SEC (necesar pentru date live, Enter = sar): ").strip()
    if "@" not in email:
        return
    keep = [l for l in text.splitlines()
            if l.split("=")[0].replace("export ", "").strip() != "SEC_USER_AGENT"]
    keep.append(f'SEC_USER_AGENT="CryptoDashboard {email}"')
    env.write_text("\n".join(keep) + "\n", encoding="utf-8")
    print(f"Salvat in {env}")


def patch_file(target: Path) -> bool:
    source = target.read_text(encoding="utf-8")
    updated = apply_patch(source)
    if updated != source:
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        backup = target.with_name(f"{target.name}.{stamp}.bak")
        backup.write_text(source, encoding="utf-8")
        temp = target.with_name(f"{target.name}.new")
        temp.write_text(updated, encoding="utf-8")
        info = target.stat()
        os.chmod(temp, info.st_mode)
        try:  # pastreaza proprietarul daca rulezi cu sudo
            os.chown(temp, info.st_uid, info.st_gid)
        except (OSError, AttributeError):
            pass
        os.replace(temp, target)
        print(f"REPARAT (backup: {backup.name})")
    else:
        print("v10.5 este deja aplicat.")
    show_static(target)
    return True


def main() -> int:
    targets, others = scan()
    errors = 0
    for target in targets:
        print(f"\n=== {target}", flush=True)
        try:
            patch_file(target)
            ensure_user_agent(target.parent)
            live_test(target)
            print(f"Publica dashboard-ul cu:\n  cd '{target.parent}' && "
                  f"python3 {target.name}")
        except Exception as exc:
            errors += 1
            print(f"Nereparat: {type(exc).__name__}: {exc}")
    for path in others:
        print(f"\n=== {path}\nFara get_treasury() reparabil; nu l-am modificat.")
        show_static(path)
    if not targets:
        print("\nNimic reparat. Daca nu apare niciun fisier mai sus, codul care "
              "publica dashboard-ul nu este pe acest calculator (sau e la alt user: "
              "incearca cu sudo).")
    print("\n--- Cron ---", flush=True)
    lines = [l for l in _cron_text().splitlines()
             if l.strip() and not l.lstrip().startswith("#")]
    print("\n".join(lines) or "Crontab gol pentru acest user.")
    return 2 if errors else (0 if targets else 1)


if __name__ == "__main__":
    raise SystemExit(main())
