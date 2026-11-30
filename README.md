# Openclaw-Pi4

This repository contains automation and scripts running on a Raspberry Pi 4 with OpenClaw.

## Crypto On-Chain & ETF Flow Analysis

Automated script to analyze Bitcoin and Ethereum ETF flows, on-chain volume proxies, and corporate treasury holdings, with SQLite local caching and Discord reporting.

- Script: `cryptoetf.py`
- Schedule: every Saturday at 15:00 Europe/Bucharest via cron
- Log: `/home/pi/.openclaw/workspace/sefu/cron.log`
- Discord: posts via configured webhook

## Backup Automation

Automatic git commits and push of local changes.
- Script: `scripts/backup.sh`
- Schedule: every Saturday at 15:10 Europe/Bucharest via cron
- Docs: `docs/BACKUP.md`

## Repository paths

- Root: `/home/pi/.openclaw/workspace/sefu`
- Main docs: `README.md`, `docs/ARCHITECTURE.md`, `docs/BACKUP.md`

## Remote

- GitHub: `https://github.com/petruvlad123/Openclaw-Pi4.git`
