#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Dashboard modular cu meniu in stanga.

  python3 Dashbord.py              construieste dashboard-ul in ./site
  python3 Dashbord.py --ruleaza    modulele isi ruleaza intai scripturile
  python3 Dashbord.py --server     construieste si porneste http://localhost:8000

Modul nou: un fisier .py in ./module care defineste:
  NUME  = "Text afisat in meniu"
  ORDINE = 2                        # pozitia in meniu
  def genereaza(ruleaza: bool) -> str:   # returneaza pagina HTML completa
"""

import argparse
import html
import importlib.util
import json
import sys
import traceback
from datetime import datetime
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BAZA = Path(__file__).resolve().parent
DIR_MODULE = BAZA / "module"
DIR_SITE = BAZA / "site"
DIR_PAGINI = DIR_SITE / "pagini"
MARCAJ = "<!-- DASHBORD-SHELL -->"

SABLON = """<!DOCTYPE html>
__MARCAJ__
<html lang="ro">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Dashboard</title>
<style>
* { box-sizing: border-box; margin: 0; padding: 0; }
body { display: flex; height: 100vh; height: 100dvh;
       font-family: system-ui, sans-serif; background: #0d1117; color: #e6edf3; }
nav { width: 220px; flex-shrink: 0; display: flex; flex-direction: column;
      gap: 4px; padding: 16px 10px; background: #161b22;
      border-right: 1px solid #30363d; overflow: auto; }
nav h1 { font-size: 17px; padding: 0 10px 14px; }
nav button { text-align: left; padding: 10px 12px; border: 0; border-radius: 6px;
             background: transparent; color: #8b949e; font-size: 15px;
             cursor: pointer; white-space: nowrap; }
nav button:hover { background: #21262d; color: #e6edf3; }
nav button.activ { background: #1f6feb; color: #fff; }
nav small { margin-top: auto; padding: 10px; color: #6e7681; font-size: 11px; }
main { flex: 1; min-width: 0; min-height: 0; }
iframe { width: 100%; height: 100%; border: 0; display: block; }
@media (max-width: 700px) {
  body { flex-direction: column; }
  nav { width: 100%; flex-direction: row; padding: 8px;
        border-right: 0; border-bottom: 1px solid #30363d; }
  nav h1, nav small { display: none; }
}
</style>
</head>
<body>
<nav id="meniu"><h1>Dashboard</h1><small>Generat: __DATA__</small></nav>
<main><iframe id="cadru" title="Modul"></iframe></main>
<script>
const MODULE = __MODULE__;
const meniu = document.getElementById("meniu");
const cadru = document.getElementById("cadru");
const subsol = meniu.querySelector("small");

for (const m of MODULE) {
  const b = document.createElement("button");
  b.textContent = m.nume;
  b.dataset.id = m.id;
  b.onclick = () => { location.hash = m.id; };
  meniu.insertBefore(b, subsol);
}

function arata() {
  const id = location.hash.slice(1);
  const m = MODULE.find(x => x.id === id) || MODULE[0];
  if (!m) return;
  if (cadru.getAttribute("src") !== m.pagina) cadru.src = m.pagina;
  for (const b of meniu.querySelectorAll("button"))
    b.classList.toggle("activ", b.dataset.id === m.id);
}
window.addEventListener("hashchange", arata);
arata();
</script>
</body>
</html>
"""


def incarca_module() -> list:
    """Incarca modulele din ./module, sortate dupa ORDINE."""
    module = []
    for cale in sorted(DIR_MODULE.glob("*.py")):
        if cale.name.startswith("_"):
            continue
        try:
            # Prefix "mod_" ca sa nu se confunde cu scriptul original.
            spec = importlib.util.spec_from_file_location(f"mod_{cale.stem}", cale)
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            if not callable(getattr(mod, "genereaza", None)):
                raise AttributeError("lipseste functia genereaza()")
            module.append({
                "id": cale.stem,
                "nume": str(getattr(mod, "NUME", cale.stem)),
                "ordine": int(getattr(mod, "ORDINE", 100)),
                "mod": mod,
            })
        except Exception:
            print(f"[Dashbord] Modul ignorat: {cale.name}")
            traceback.print_exc()
    return sorted(module, key=lambda m: (m["ordine"], m["nume"]))


def pagina_eroare(nume: str, mesaj: str) -> str:
    return (
        '<!DOCTYPE html><html lang="ro"><meta charset="utf-8">'
        '<body style="font-family:system-ui;background:#0d1117;color:#e6edf3;padding:24px">'
        f"<h2>{html.escape(nume)}: indisponibil</h2>"
        f'<pre style="white-space:pre-wrap;margin-top:12px">{html.escape(mesaj)}</pre>'
    )


def construieste(ruleaza: bool) -> int:
    """Genereaza site-ul. Returneaza numarul de module cu erori."""
    module = incarca_module()
    if not module:
        print(f"[Dashbord] Niciun modul valid in {DIR_MODULE}")
        return 1
    DIR_PAGINI.mkdir(parents=True, exist_ok=True)

    erori, meniu = 0, []
    for m in module:
        iesire = DIR_PAGINI / f"{m['id']}.html"
        try:
            continut = m["mod"].genereaza(ruleaza)
            iesire.write_text(continut, encoding="utf-8")
            print(f"[Dashbord] OK: {m['nume']}")
        except Exception as exc:  # un modul stricat nu opreste restul
            erori += 1
            print(f"[Dashbord] EROARE {m['nume']}: {exc}")
            if iesire.exists():
                print("           Pastrez pagina generata anterior (poate fi veche).")
            else:
                iesire.write_text(pagina_eroare(m["nume"], str(exc)), encoding="utf-8")
        meniu.append({"id": m["id"], "nume": m["nume"],
                      "pagina": f"pagini/{m['id']}.html"})

    date_js = json.dumps(meniu, ensure_ascii=False).replace("<", "\\u003c")
    shell = (SABLON.replace("__MARCAJ__", MARCAJ)
             .replace("__DATA__", datetime.now().strftime("%d.%m.%Y %H:%M"))
             .replace("__MODULE__", date_js))
    (DIR_SITE / "index.html").write_text(shell, encoding="utf-8")
    print(f"[Dashbord] Gata: {DIR_SITE / 'index.html'}")
    return erori


def porneste_server(port: int) -> None:
    handler = partial(SimpleHTTPRequestHandler, directory=str(DIR_SITE))
    with ThreadingHTTPServer(("0.0.0.0", port), handler) as server:
        print(f"[Dashbord] http://localhost:{port}  (Ctrl+C pentru oprire)")
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            print()


def main() -> int:
    p = argparse.ArgumentParser(description="Dashboard modular")
    p.add_argument("--ruleaza", action="store_true",
                   help="ruleaza scripturile modulelor inainte de generare")
    p.add_argument("--server", action="store_true", help="porneste server local")
    p.add_argument("--port", type=int, default=8000)
    args = p.parse_args()
    erori = construieste(args.ruleaza)
    if args.server and (DIR_SITE / "index.html").exists():
        porneste_server(args.port)
    return 1 if erori else 0


if __name__ == "__main__":
    sys.exit(main())
