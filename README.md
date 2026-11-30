# Openclaw-Pi4

Automation and scripts for a Raspberry Pi 4 running OpenClaw. The repository is organized to separate OpenClaw agent files from production code and data.

## Structure

- `openclaw/` — OpenClaw agent metadata and personality files
  - `AGENTS.md`, `SOUL.md`, `IDENTITY.md`, `USER.md`, `DREAMS.md`
- `productie/` — production code and local SQLite databases
  - Scripts: `test.py`, `cryptoetf.py`, `sentiment.py`
  - Databases: `crypto_reports.sqlite3`, `sentiment.db`
- `openclaw/scripts/` — helper scripts (e.g., `backup.sh`)
- `openclaw/docs/`, `dashboard_repo/`, `data/`, `openclaw/output/`, `openclaw/memory/`, `tmp_dash/`

Local checkout on the Pi (default): `~/.openclaw/workspace/sefu/Openclaw-Pi4`

## Usage (production scripts)

Run from the repository root on the Pi.

### 1) ETF + on-chain dashboard and report
- Script: `productie/test.py` (comprehensive BTC/ETH report, HTML dashboard, Discord summary)
- Datastore: `productie/crypto_reports.sqlite3` (implicit default)
- Example:
  ```bash
  python3 productie/test.py
  ```
  Optional environment:
  - `DISCORD_WEBHOOK` — Discord webhook URL
  - `CRYPTO_DB_PATH` — override path to the SQLite DB (defaults to `productie/crypto_reports.sqlite3`)
  - `DEBUG=1` — verbose logging

### 2) ETF flows (standalone)
- Script: `productie/cryptoetf.py`
- Datastore: `productie/crypto_reports.sqlite3`
- Example:
  ```bash
  python3 productie/cryptoetf.py
  ```

### 3) Market sentiment
- Script: `productie/sentiment.py`
- Datastore: `productie/sentiment.db` (recommended). The script supports an env override.
- Example:
  ```bash
  SENTIMENT_DB="$(pwd)/productie/sentiment.db" \
  python3 productie/sentiment.py
  ```
  Optional environment commonly used by the script:
  - `FRED_API_KEY` — for CPI/Employment calendar and US rates
  - `DISCORD_WEBHOOK` — send the summary card to Discord
  - `CMC_API_KEY` — optional CoinMarketCap access
  - `BLS_CONTACT_EMAIL` — used for respectful access to BLS pages (optional)

## Scheduling (optional)

If you automate via cron/systemd, point commands to the `productie/` scripts and ensure the working directory is the repo root so relative DB defaults resolve to `productie/*.db`.

Examples (UTC/Bucharest as desired):
- `test.py` weekly report
- `openclaw/scripts/backup.sh` for periodic backups (see `openclaw/docs/BACKUP.md`)

## Backup Automation

Automatic git commits and push of local changes.
- Script: `openclaw/scripts/backup.sh`
- See: `openclaw/docs/BACKUP.md`

## Remote

- GitHub: `https://github.com/petruvlad123/Openclaw-Pi4.git`
