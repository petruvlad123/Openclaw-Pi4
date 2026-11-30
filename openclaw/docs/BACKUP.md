# Backup automation

This repository is auto-backed up by committing and pushing any local changes on a weekly schedule.

- What: auto-commit and push of repository changes
- Where: repo path `/home/pi/.openclaw/workspace/sefu`
- How: `scripts/backup.sh`
- Schedule: every Saturday at 15:10 Europe/Bucharest (cron)
- Log: appended to `/home/pi/.openclaw/workspace/sefu/cron.log`

## Manual run

```bash
cd /home/pi/.openclaw/workspace/sefu
./scripts/backup.sh
```

## Exclusions (.gitignore)

The backup respects `.gitignore`. Defaults exclude:
- `.venv/`
- `__pycache__/`
- `*.pyc`
- `*.log`
- `cron.log`
- `.DS_Store`

If you add files containing secrets, ensure they are ignored.

## Restore

Clone or pull the repository like any Git project:

```bash
git clone git@github.com:petruvlad123/Openclaw-Pi4.git
cd Openclaw-Pi4
# or, from an existing clone:
git pull
```

Each backup creates a commit with message `Auto backup: <UTC timestamp>`.

## Schedule details

Cron entry (installed on the Raspberry Pi):

```
10 15 * * 6 cd /home/pi/.openclaw/workspace/sefu && ./scripts/backup.sh >> /home/pi/.openclaw/workspace/sefu/cron.log 2>&1
```

To change the time, edit the crontab and adjust the minute/hour fields.
