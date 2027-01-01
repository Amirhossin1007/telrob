<div align="center">

# tg2rb

**Fast, fair, multi-user Telegram to Rubika file relay bot**

[English](README.md) · [فارسی](README-fa.md)

[![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![Platform](https://img.shields.io/badge/Platform-Ubuntu%20%7C%20Debian-E95420?logo=ubuntu&logoColor=white)](https://ubuntu.com/)
[![Rubika](https://img.shields.io/badge/rubpy-7.3.5-2CA5E0)](https://github.com/shayanheidari01/rubika)
[![Telegram](https://img.shields.io/badge/Telegram-%40FSITPro-26A5E4?logo=telegram&logoColor=white)](https://t.me/FSITPro)

</div>

---

`tg2rb` transfers files, photos, videos, and audio directly from Telegram into each user's own **Rubika Saved Messages**. Every user signs in with their own isolated Rubika session, downloads run in parallel via Telethon MTProto, and uploads run in a separate fault-tolerant worker process with fair round-robin queueing.

## Architecture

```text
Telegram User
     │
     ▼
bot.py     (Telethon + cryptg + uvloop, 6×2 parallel download, inline UI & admin panel)
     │
     ▼
database.py (SQLite WAL — fair FIFO + 5-min round-robin queue, quotas, admins, force-join)
     │
     ▼
worker.py   (Isolated upload worker — rubpy 7.3.5, 1MB chunks, DC failover, part splitting)
     │
     ▼
Rubika Saved Messages
```

## Features

### Transfer Engine
- **Isolated per-user Rubika sessions** — in-bot login with Iranian phone validation, optional two-step passkey (3 attempts), and 6-digit OTP (supports Persian and Arabic digits).
- **High-speed parallel Telegram downloads** — `Telethon` + `cryptg` + `uvloop` (Linux) with `6×2` pipelining, 30s per-chunk timeout, safe `os.pwrite` synchronization, short `FloodWait` recovery, AIMD global pacing guard, and asymmetric-EMA remaining-time estimation.
- **Fault-tolerant Rubika upload worker** — separate `systemd` service uploading in a dedicated subprocess with `1MB` chunks, fast failover across unhealthy Rubika DCs, configurable timeout, up to 3 automatic retries per part, and instant cancellation at any stage.
- **Smart ZIP compression** — shows original and compressed sizes (`387.95MB → 72.26MB`) when compression shrinks the file.
- **AES-256 encrypted ZIP** — random or user-defined password via `pyzipper` before uploading.
- **Automatic part splitting** — splits large files into `<stem>_P<N>.zip` parts with a toggleable `99MB` mandatory split lock and resumes from the exact failed part.
- **Fair hybrid queue** — FIFO combined with 5-minute window round-robin interleaving across multi-part tasks, with live queue position and wait-time ETA.
- **Pre-upload rename** — rename any file before it enters the queue.
- **My Files** — stacked inline button list with the active task pinned at top (blue) and paginated history with full per-task details.

### Admin Panel & Access Control
- **Clean UX split** — inline edit-in-place menus for regular users; dedicated reply-keyboard admin panel for admins (start link previews disabled).
- **Multi-admin support** — configure admins via `.env` (`ADMIN_USER_ID=id1,id2`) and/or manage them live from the bot (`admins` table).
- **Multi-channel force-join** — add channels via a verified 2-step wizard (checks bot admin rights), toggle individually, reorder, and accurately catches `member not found` / `user not found`.
- **Quotas & limits** — configurable per-file size limit, rolling 24h daily user quota (with manual MB input), VIP exemption, and global download speed limit (token bucket).
- **Broadcast & direct messages** — copy or forward broadcasts to all non-banned users with live preview and confirmation modal, plus direct admin-to-user messaging.
- **Sectioned system settings** — organized into clean groups (files/splitting, speed/timeout, limits/quotas, pause/resume queue).
- **Live stats & privacy-respecting user view** — active/connected/banned counts, 24h & lifetime transfers, success rate, average speed, free disk space, ban/unban, and VIP toggle. Admin views show Telegram ID, name, and `@username` while keeping Rubika phone numbers and names private.

### Security & Data Minimization
- `.env` is locked down with `chmod 600`.
- Passwords, captions, and local file paths are wiped from the database once a task finishes or is cancelled.
- Logging out or removing a session purges the user's Rubika profile and sensitive history.
- Server installs use Git sparse-checkout so repo documentation files are not kept inside `/opt/tg2rb`.

## Requirements

- Ubuntu or Debian Linux server with `sudo`
- `BOT_TOKEN` from [@BotFather](https://t.me/BotFather)
- `API_ID` and `API_HASH` from [my.telegram.org](https://my.telegram.org) (required for Telethon MTProto downloads up to 2GB)
- Numeric Telegram ID(s) for admin access

## Quick Install

### Official Release (Stable — Recommended)

```bash
sudo curl -fsSL https://github.com/Amirhossin1007/tg2rb/releases/latest/download/install.sh -o /root/install.sh && sudo bash /root/install.sh install stable
```

### Development Branch (`dev` — Latest Changes)

```bash
sudo curl -fsSL https://raw.githubusercontent.com/Amirhossin1007/tg2rb/dev/install.sh -o /root/install.sh && sudo bash /root/install.sh install dev
```

This installs the project into `/opt/tg2rb`, sets up the Python virtual environment, configures `telegram-bot` and `rubika-worker` systemd services, and installs the `tg2rb` CLI at `/usr/local/bin/tg2rb`.

Open the interactive management panel anytime with:

```bash
tg2rb
```

## Release Channels

| Branch / Trigger | Behavior |
|---|---|
| `dev` | Active development commits — **no release** is created |
| `main` | Automatically creates a GitHub **pre-release** (`pre-YYYYMMDD-<sha>`) ready to promote |
| `v*` tag / manual publish | Publishes an **official release** with `tg2rb-<tag>.tar.gz`, `install.sh`, and `SHA256SUMS.txt` |

## CLI Commands

| Command | Description |
|---|---|
| `tg2rb` | Open interactive panel with live service, channel, queue, and disk status |
| `tg2rb <1-10>` | Run a menu action directly by number |
| `tg2rb install [stable\|dev]` | Full fresh installation (official release or `dev` branch) |
| `tg2rb update [stable\|dev]` | Update or switch channel (skips `pip install` when unchanged) and restart |
| `tg2rb start\|stop\|restart [bot\|worker\|all]` | Control systemd services |
| `tg2rb reinstall [stable\|dev]` | Rebuild `venv` and systemd units (keeps `.env`, DB, and sessions) |
| `tg2rb status` | Show service and queue status |
| `tg2rb logs` | Stream live logs for both services |
| `tg2rb config` | Edit `.env` and apply changes |
| `tg2rb uninstall` | Remove services, `tg2rb` command, and optionally `/opt/tg2rb` |

## Environment Variables (`.env`)

| Variable | Description |
|---|---|
| `API_ID` | Telegram API ID from `my.telegram.org` |
| `API_HASH` | 32-character hex API hash from `my.telegram.org` |
| `BOT_TOKEN` | Telegram bot token from `@BotFather` |
| `ADMIN_USER_ID` | One or more comma-separated numeric Telegram user IDs |

## Project Structure

| File | Role |
|---|---|
| `bot.py` | Telegram bot, parallel downloader, Rubika login flow, My Files, and admin panel |
| `worker.py` | Isolated Rubika upload worker (1MB chunks, DC failover, part builder, encryption) |
| `database.py` | Shared SQLite (`WAL`) layer for queue, settings, admins, force-join, quotas, and stats |
| `install.sh` | Installer, updater, and interactive `tg2rb` service manager |
| `requirements.txt` | Pinned Python dependencies (`telethon`, `cryptg`, `uvloop`, `pyzipper`, `rubpy==7.3.5`, etc.) |
| `.github/workflows/release.yml` | GitHub Actions workflow for `main` pre-releases and official releases |
| `README.md` | English documentation (default) |
| `README-fa.md` | Persian documentation |

## License

Released under the [MIT License](LICENSE).

---

<div align="center">

Developed by **Amirhossein** · [Telegram @FSITPro](https://t.me/FSITPro)

</div>
