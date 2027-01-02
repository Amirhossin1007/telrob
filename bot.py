"""
Telegram-to-Rubika relay bot:
- Saved Messages ("me") only.
- Global default settings managed exclusively inside the Admin Panel.
- Separate per-file toggles for ZIP compression and partitioning (split locked ON above 99 MB).
- All file flow messages reply directly to the user's original file message.
- Interactive inline-button UI for Users list (with details/actions/ban/kick) and Upload Queue (prioritize/retry/cancel/user).
- Clean status-based Bot API button colors (success / danger / primary).
- Single-slot-per-user with replace confirmation & per-part resumable 60s upload retry.
- Clear error message if the original file message is deleted/unavailable before download.
- English-only server logs/comments/errors; Persian UI with Persian digits for counts/times and compact Latin sizes/speeds.
"""
import asyncio
import json
import os
import secrets
import shutil
import string
import time
import zipfile
from collections import deque
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
from dotenv import load_dotenv
from telethon import TelegramClient, events
from telethon.errors import FileReferenceExpiredError, FloodWaitError
from telethon.sessions import StringSession
from telethon.tl.custom import Message
from telethon.tl.functions.upload import GetFileRequest
from telethon.tl.types import (
    DocumentAttributeAudio,
    DocumentAttributeFilename,
    DocumentAttributeSticker,
    DocumentAttributeVideo,
    InputDocumentFileLocation,
    InputPhotoFileLocation,
    MessageMediaDocument,
    MessageMediaPhoto,
    MessageMediaWebPage,
)

import database as db

load_dotenv()

def _safe_env_int(name: str, default: int = 0) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        raise RuntimeError(f"{name} must be a valid integer in .env.")


def _parse_env_admin_ids(name: str = "ADMIN_USER_ID") -> List[int]:
    raw = os.getenv(name, "").strip()
    ids: List[int] = []
    for part in raw.replace(";", ",").split(","):
        p = part.strip()
        if not p:
            continue
        try:
            uid = int(p)
            if uid > 0 and uid not in ids:
                ids.append(uid)
        except ValueError:
            raise RuntimeError(f"{name} contains an invalid integer: {p}")
    return ids


API_ID = _safe_env_int("API_ID", 0)
API_HASH = os.getenv("API_HASH", "").strip()
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ENV_ADMIN_IDS = _parse_env_admin_ids("ADMIN_USER_ID")
ADMIN_USER_ID = ENV_ADMIN_IDS[0] if ENV_ADMIN_IDS else 0

if not API_ID or not API_HASH or not BOT_TOKEN or not ENV_ADMIN_IDS:
    raise RuntimeError("API_ID, API_HASH, BOT_TOKEN, or ADMIN_USER_ID is missing in .env.")

BASE_DIR = Path(__file__).resolve().parent
DOWNLOAD_DIR = BASE_DIR / "downloads"
PARTS_DIR = DOWNLOAD_DIR / "parts"
SESSIONS_DIR = BASE_DIR / "sessions"
SESSION_FILE = BASE_DIR / "bot_session.txt"

DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
PARTS_DIR.mkdir(parents=True, exist_ok=True)
SESSIONS_DIR.mkdir(parents=True, exist_ok=True)

NUM_CONNECTIONS = 6
REQUESTS_PER_CONNECTION = 2
CHUNK_SIZE = 512 * 1024
ZIP_COPY_BUF = 4 * 1024 * 1024
MAX_DOWNLOAD_RETRIES = 2
STATE_TTL_SECONDS = 15 * 60
DISK_SAFETY_MARGIN_BYTES = 100 * 1024 * 1024
ACCOUNT_INFO_TIMEOUT_SEC = 12.0
USERS_PER_PAGE = 8

ALREADY_COMPRESSED_EXTS = {
    ".zip", ".rar", ".7z", ".gz", ".bz2", ".xz", ".tar", ".tgz", ".zst",
    ".mp4", ".mkv", ".avi", ".mov", ".webm", ".flv", ".wmv", ".m4v",
    ".mp3", ".m4a", ".ogg", ".opus", ".aac", ".flac", ".wma",
    ".jpg", ".jpeg", ".png", ".webp", ".gif", ".heic", ".avif",
    ".apk", ".ipa", ".dmg", ".iso",
}

BLOCKED_RUBIKA_EXTS = {
    ".apk", ".xapk", ".exe", ".msi", ".bat", ".cmd", ".sh",
}

pending_files: Dict[Tuple[int, int], Dict[str, Any]] = {}
login_state: Dict[int, Dict[str, Any]] = {}
edit_state: Dict[int, Dict[str, Any]] = {}
admin_input_state: Dict[int, Dict[str, Any]] = {}
broadcast_state: Dict[int, Dict[str, Any]] = {}
_broadcast_running = False
grouped_replied: Dict[int, float] = {}

user_dl_workers: Dict[int, asyncio.Task] = {}
active_dl_cancel_events: Dict[int, asyncio.Event] = {}
_last_queue_texts: Dict[int, str] = {}


class _DownloadFloodGuard:
    """Shared global cooldown + AIMD pacing + token-bucket speed cap across all downloads."""

    def __init__(self) -> None:
        self.flood_until: float = 0.0
        self.delay: float = 0.0
        self.ok_streak: int = 0
        self._bucket_tokens: float = 0.0
        self._bucket_last: float = time.monotonic()
        self._cached_limit_mbs: int = 0
        self._limit_checked_at: float = 0.0

    def _get_limit_bps(self) -> float:
        now = time.monotonic()
        if now - self._limit_checked_at >= 2.0:
            self._limit_checked_at = now
            try:
                self._cached_limit_mbs = int(db.get_global_settings().get("dl_speed_limit_mbs") or 0)
            except Exception:
                pass
        return float(self._cached_limit_mbs) * 1000.0 * 1000.0 if self._cached_limit_mbs > 0 else 0.0

    async def wait_turn(self, cancel_event: asyncio.Event, nbytes: int = CHUNK_SIZE) -> None:
        while not cancel_event.is_set():
            now = time.monotonic()
            remaining = self.flood_until - now
            if remaining > 0:
                await asyncio.sleep(min(remaining, 1.0))
                continue
            break
        if self.delay > 0 and not cancel_event.is_set():
            await asyncio.sleep(self.delay)

        limit_bps = self._get_limit_bps()
        if limit_bps > 0 and not cancel_event.is_set():
            while not cancel_event.is_set():
                now = time.monotonic()
                elapsed = max(now - self._bucket_last, 0.0)
                self._bucket_last = now
                burst = max(limit_bps * 0.5, float(CHUNK_SIZE * 2))
                self._bucket_tokens = min(burst, self._bucket_tokens + elapsed * limit_bps)
                if self._bucket_tokens >= nbytes:
                    self._bucket_tokens -= nbytes
                    break
                wait_s = min((nbytes - self._bucket_tokens) / limit_bps, 0.5)
                await asyncio.sleep(max(wait_s, 0.02))

    def on_flood(self, wait_seconds: int) -> None:
        now = time.monotonic()
        self.flood_until = max(self.flood_until, now + max(wait_seconds, 1) + 0.5)
        self.delay = min(max(self.delay * 1.5, 0.05), 0.5)
        self.ok_streak = 0

    def on_success(self) -> None:
        if self.delay <= 0:
            return
        self.ok_streak += 1
        if self.ok_streak >= 50:
            self.ok_streak = 0
            self.delay = 0.0 if self.delay < 0.01 else self.delay * 0.8


_dl_flood_guard = _DownloadFloodGuard()

TG_API_BASE = f"https://api.telegram.org/bot{BOT_TOKEN}"
_http_session: Optional[aiohttp.ClientSession] = None


async def _get_http_session() -> aiohttp.ClientSession:
    global _http_session
    if _http_session is None or _http_session.closed:
        _http_session = aiohttp.ClientSession()
    return _http_session


def _make_inline(rows: list) -> dict:
    keyboard = []
    for row in rows:
        kb_row = []
        for btn in row:
            b: Dict[str, Any] = {"text": btn["text"]}
            if btn.get("url"):
                b["url"] = btn["url"]
            else:
                b["callback_data"] = btn["callback_data"]
            if btn.get("style"):
                b["style"] = btn["style"]
            kb_row.append(b)
        keyboard.append(kb_row)
    return {"inline_keyboard": keyboard}


def _make_reply_kb(rows: list, resize: bool = True, one_time: bool = False) -> dict:
    keyboard = []
    for row in rows:
        kb_row = []
        for btn in row:
            b: Dict[str, Any] = {"text": btn["text"]}
            if btn.get("request_contact"):
                b["request_contact"] = True
            if btn.get("style"):
                b["style"] = btn["style"]
            kb_row.append(b)
        keyboard.append(kb_row)
    return {"keyboard": keyboard, "resize_keyboard": resize, "one_time_keyboard": one_time}


def _empty_inline() -> dict:
    return {"inline_keyboard": []}


def _remove_reply_kb() -> dict:
    return {"remove_keyboard": True}


async def bot_api_delete(chat_id: int, message_id: int) -> bool:
    if not chat_id or not message_id:
        return False
    try:
        session = await _get_http_session()
        async with session.post(
            f"{TG_API_BASE}/deleteMessage",
            json={"chat_id": int(chat_id), "message_id": int(message_id)},
            timeout=aiohttp.ClientTimeout(total=10),
        ) as resp:
            data = await resp.json()
            return bool(data.get("ok"))
    except Exception:
        return False


async def bot_api_copy_or_forward(
    chat_id: int,
    from_chat_id: int,
    message_id: int,
    mode: str = "copy",
) -> Tuple[bool, str, int]:
    """Returns (ok, error_kind, retry_after). error_kind in ('', 'blocked', 'rate_limit', 'other')."""
    method = "forwardMessage" if mode == "forward" else "copyMessage"
    payload = {
        "chat_id": int(chat_id),
        "from_chat_id": int(from_chat_id),
        "message_id": int(message_id),
    }
    try:
        session = await _get_http_session()
        async with session.post(
            f"{TG_API_BASE}/{method}",
            json=payload,
            timeout=aiohttp.ClientTimeout(total=15),
        ) as resp:
            data = await resp.json()
            if data.get("ok"):
                return True, "", 0
            code = int(data.get("error_code") or 0)
            desc = str(data.get("description") or "").lower()
            if code == 429:
                retry_after = int(data.get("parameters", {}).get("retry_after", 3))
                return False, "rate_limit", max(retry_after, 1)
            if code in (403,) or "blocked" in desc or "deactivated" in desc or "not found" in desc:
                return False, "blocked", 0
            return False, "other", 0
    except Exception:
        return False, "other", 0


async def bot_api_get_chat(chat_id_or_username: str) -> Optional[Dict[str, Any]]:
    try:
        session = await _get_http_session()
        async with session.get(
            f"{TG_API_BASE}/getChat",
            params={"chat_id": chat_id_or_username},
            timeout=aiohttp.ClientTimeout(total=10),
        ) as resp:
            data = await resp.json()
            if data.get("ok"):
                return data.get("result")
    except Exception:
        pass
    return None


_cached_bot_id: Optional[int] = None


async def bot_api_get_bot_id() -> Optional[int]:
    global _cached_bot_id
    if _cached_bot_id:
        return _cached_bot_id
    try:
        session = await _get_http_session()
        async with session.get(
            f"{TG_API_BASE}/getMe",
            timeout=aiohttp.ClientTimeout(total=10),
        ) as resp:
            data = await resp.json()
            if data.get("ok"):
                _cached_bot_id = int(data["result"]["id"])
                return _cached_bot_id
    except Exception:
        pass
    return None


async def bot_api_get_member_status(chat_id_or_username: str, user_id: int) -> Optional[str]:
    try:
        session = await _get_http_session()
        async with session.get(
            f"{TG_API_BASE}/getChatMember",
            params={"chat_id": chat_id_or_username, "user_id": int(user_id)},
            timeout=aiohttp.ClientTimeout(total=10),
        ) as resp:
            data = await resp.json()
            if data.get("ok"):
                return str(data.get("result", {}).get("status") or "")
    except Exception:
        pass
    return None


async def bot_api_is_member(chat_id_or_username: str, user_id: int) -> Optional[bool]:
    """Returns True if member, False if not member, None if API check failed."""
    try:
        session = await _get_http_session()
        async with session.get(
            f"{TG_API_BASE}/getChatMember",
            params={"chat_id": chat_id_or_username, "user_id": int(user_id)},
            timeout=aiohttp.ClientTimeout(total=10),
        ) as resp:
            data = await resp.json()
            if not data.get("ok"):
                desc = str(data.get("description") or "").lower()
                if any(k in desc for k in ("member not found", "user not found", "participant_id_invalid", "user_not_participant")):
                    return False
                print(f"[force_join] getChatMember({chat_id_or_username}, {user_id}) failed: {data.get('description')}", flush=True)
                return None
            status = str(data.get("result", {}).get("status") or "")
            if status in ("creator", "administrator", "member"):
                return True
            if status == "restricted":
                return bool(data.get("result", {}).get("is_member", False))
            return False
    except Exception:
        return None


async def bot_api_send(
    chat_id: int,
    text: str,
    reply_markup: Optional[dict] = None,
    reply_to_message_id: Optional[int] = None,
    parse_mode: str = "HTML",
    disable_preview: bool = False,
) -> Optional[int]:
    payload: Dict[str, Any] = {
        "chat_id": int(chat_id),
        "text": text,
        "parse_mode": parse_mode,
    }
    if disable_preview:
        payload["link_preview_options"] = {"is_disabled": True}
    if reply_markup is not None:
        payload["reply_markup"] = json.dumps(reply_markup)
    if reply_to_message_id:
        payload["reply_to_message_id"] = int(reply_to_message_id)
        payload["allow_sending_without_reply"] = True
    try:
        session = await _get_http_session()
        async with session.post(
            f"{TG_API_BASE}/sendMessage",
            json=payload,
            timeout=aiohttp.ClientTimeout(total=15),
        ) as resp:
            data = await resp.json()
            if data.get("ok"):
                return int(data["result"]["message_id"])
            print(f"[bot_api_send] Error: {data.get('description')}", flush=True)
    except Exception as e:
        print(f"[bot_api_send] Exception: {e}", flush=True)
    return None


async def bot_api_edit(
    chat_id: int,
    message_id: int,
    text: str,
    reply_markup: Optional[dict] = None,
    parse_mode: str = "HTML",
    important: bool = False,
    disable_preview: bool = False,
) -> bool:
    if not chat_id or not message_id:
        return False
    payload: Dict[str, Any] = {
        "chat_id": int(chat_id),
        "message_id": int(message_id),
        "text": text,
        "parse_mode": parse_mode,
    }
    if disable_preview:
        payload["link_preview_options"] = {"is_disabled": True}
    if reply_markup is not None:
        payload["reply_markup"] = json.dumps(reply_markup)

    attempts = 3 if important else 1
    for attempt in range(attempts):
        try:
            session = await _get_http_session()
            async with session.post(
                f"{TG_API_BASE}/editMessageText",
                json=payload,
                timeout=aiohttp.ClientTimeout(total=15),
            ) as resp:
                data = await resp.json()
                if data.get("ok"):
                    return True
                desc = str(data.get("description", ""))
                if "message is not modified" in desc.lower():
                    return True
                if data.get("error_code") == 429 and important and attempt < attempts - 1:
                    wait = min(int(data.get("parameters", {}).get("retry_after", 3)) + 1, 15)
                    await asyncio.sleep(wait)
                    continue
                if important:
                    print(f"[bot_api_edit] Error: {desc}", flush=True)
                return False
        except Exception as e:
            if important and attempt < attempts - 1:
                await asyncio.sleep(1.5)
                continue
            print(f"[bot_api_edit] Exception: {e}", flush=True)
            return False
    return False


def _load_session() -> StringSession:
    if SESSION_FILE.exists():
        saved = SESSION_FILE.read_text(encoding="utf-8").strip()
        if saved:
            print("[Bot] Loaded saved Telegram session.", flush=True)
            return StringSession(saved)
        SESSION_FILE.unlink(missing_ok=True)
    print("[Bot] Creating new Telegram session.", flush=True)
    return StringSession()


def _save_session(c: TelegramClient) -> None:
    try:
        s = c.session.save()
        if s:
            SESSION_FILE.write_text(s, encoding="utf-8")
    except Exception as e:
        print(f"[Bot] Failed to save session: {e}", flush=True)


def _delete_session() -> None:
    SESSION_FILE.unlink(missing_ok=True)


client = TelegramClient(_load_session(), API_ID, API_HASH, flood_sleep_threshold=60)


async def send_error_report(stage: str, detail: str, error: str) -> None:
    try:
        await bot_api_send(
            ADMIN_USER_ID,
            (
                f"⚠️ <b>خطای سیستم ({db.escape_html(stage)})</b>\n"
                f"جزئیات: <code>{db.escape_html(detail)}</code>\n"
                f"خطا: <code>{db.escape_html(error[:500])}</code>"
            ),
        )
    except Exception:
        pass


def get_user_session_path(user_id: int) -> Path:
    return SESSIONS_DIR / f"{user_id}"


def get_user_session_name(user_id: int) -> str:
    return str(get_user_session_path(user_id))


def user_has_session(user_id: int) -> bool:
    base = get_user_session_path(user_id)
    for suffix in ("", ".session", ".sqlite", ".rp"):
        p = base.with_suffix(suffix)
        if p.exists():
            try:
                if p.stat().st_size > 100:
                    return True
            except Exception:
                pass
    return False


def delete_user_session(user_id: int) -> None:
    base = get_user_session_path(user_id)
    for suffix in ("", ".session", ".sqlite", ".rp", ".json"):
        p = base.with_suffix(suffix)
        if p.exists():
            try:
                p.unlink()
                print(f"[Session] Deleted session file: {p.name}", flush=True)
            except Exception as e:
                print(f"[Session] Failed to delete {p.name}: {e}", flush=True)
    db.purge_user_sensitive_data(user_id)


def _cleanup_incomplete_session(user_id: int) -> None:
    base = get_user_session_path(user_id)
    deleted = False
    for suffix in ("", ".session", ".sqlite", ".rp", ".json"):
        p = base.with_suffix(suffix)
        if p.exists():
            try:
                p.unlink()
                deleted = True
            except Exception as e:
                print(f"[Session] Failed to remove incomplete file {p.name}: {e}", flush=True)
    if deleted:
        print(f"[Session] Cleaned incomplete session for user {user_id}.", flush=True)


def get_user_rubika_info(user_id: int) -> Optional[Dict[str, Any]]:
    if not user_has_session(user_id):
        return None
    try:
        from rubpy import Client as RubikaClient

        rub = RubikaClient(name=get_user_session_name(user_id), timeout=10)
        rub.start()
        try:
            me = rub.get_me()
            raw = getattr(me, "original_update", None)
            if isinstance(raw, dict):
                user_data = raw.get("user") or raw
                first = user_data.get("first_name", "") or ""
                last = user_data.get("last_name", "") or ""
                phone = user_data.get("phone", "") or ""
                guid = user_data.get("user_guid", "") or ""
                name = f"{first} {last}".strip()
                db.update_user_rubika_profile(user_id, name, phone)
                return {"name": name, "phone": phone, "user_guid": guid}
            first = getattr(me, "first_name", "") or ""
            last = getattr(me, "last_name", "") or ""
            name = f"{first} {last}".strip()
            db.update_user_rubika_profile(user_id, name, "")
            return {"name": name, "phone": "", "user_guid": ""}
        finally:
            try:
                rub.disconnect()
            except Exception:
                pass
    except Exception as e:
        print(f"[Session] get_user_rubika_info error for {user_id}: {e}", flush=True)
        return None


def normalize_phone(raw: str) -> Optional[str]:
    s = db.to_ascii_digits(raw).strip().replace(" ", "").replace("-", "").replace("(", "").replace(")", "")
    if s.startswith("+"):
        s = s[1:]
    if s.startswith("00"):
        s = s[2:]
    if not s.isascii() or not s.isdigit():
        return None
    if s.startswith("98") and len(s) == 12:
        return s
    if s.startswith("980") and len(s) == 13:
        return "98" + s[3:]
    if s.startswith("09") and len(s) == 11:
        return "98" + s[1:]
    if s.startswith("9") and not s.startswith("98") and len(s) == 10:
        return "98" + s
    return None


def _has_enough_disk_space(file_size: int, needs_zip: bool, slice_bytes: int) -> bool:
    try:
        free = shutil.disk_usage(DOWNLOAD_DIR).free
        needed = int(file_size or 0)
        if needs_zip:
            needed += int(file_size or 0)
        if slice_bytes > 0:
            needed += int(slice_bytes)
        needed += DISK_SAFETY_MARGIN_BYTES
        return free >= needed
    except Exception as e:
        print(f"[Disk] Failed to check disk usage: {e}", flush=True)
        return True


def _remove_file_quiet(file_path: Optional[str]) -> None:
    if not file_path:
        return
    try:
        p = Path(file_path)
        if p.exists():
            p.unlink()
            print(f"[Bot] Deleted file: {p.name}", flush=True)
    except Exception as e:
        print(f"[Bot] Failed to delete file {file_path}: {e}", flush=True)


def _cleanup_orphan_downloads() -> Tuple[int, int]:
    kept = db.get_all_kept_file_paths()
    removed = 0
    freed = 0
    for p in DOWNLOAD_DIR.iterdir():
        if p.is_file() and str(p.resolve()) not in kept:
            try:
                sz = p.stat().st_size
                p.unlink()
                removed += 1
                freed += sz
            except Exception as e:
                print(f"[Cleanup] Failed to remove orphan {p.name}: {e}", flush=True)
    if PARTS_DIR.exists():
        for p in PARTS_DIR.iterdir():
            if p.is_file():
                try:
                    sz = p.stat().st_size
                    p.unlink()
                    removed += 1
                    freed += sz
                except Exception:
                    pass
    if removed:
        print(f"[Cleanup] Removed {removed} orphan file(s) ({db.format_size(freed)}).", flush=True)
    return removed, freed


def _get_disk_free_line() -> str:
    try:
        usage = shutil.disk_usage(DOWNLOAD_DIR)
        return f"💾 فضای آزاد دیسک: {db.format_size(usage.free)} از {db.format_size(usage.total)}"
    except Exception:
        return "💾 فضای آزاد دیسک: نامشخص"


def _generate_zip_password(length: int = 8) -> str:
    alphabet = string.ascii_letters + string.digits
    return "".join(secrets.choice(alphabet) for _ in range(length))


def _create_zip_sync(
    source_path: Path,
    zip_path: Path,
    arc_name: str,
    task_id: int,
    zip_password: str = "",
) -> Path:
    ext = source_path.suffix.lower()
    if ext == ".zip" and not zip_password:
        if source_path != zip_path:
            source_path.replace(zip_path)
        return zip_path

    if ext in ALREADY_COMPRESSED_EXTS:
        compression = zipfile.ZIP_STORED
        compresslevel = None
    else:
        compression = zipfile.ZIP_DEFLATED
        compresslevel = 1

    zip_path.unlink(missing_ok=True)
    if zip_password:
        try:
            import pyzipper
        except ImportError:
            raise OSError("pyzipper is required for Safe Mode encrypted ZIP.")
        with pyzipper.AESZipFile(
            zip_path,
            mode="w",
            compression=compression,
            compresslevel=compresslevel,
            encryption=pyzipper.WZ_AES,
            allowZip64=True,
        ) as zf, open(source_path, "rb") as src:
            zf.setpassword(zip_password.encode("utf-8"))
            with zf.open(arc_name, mode="w", force_zip64=True) as dst:
                while True:
                    if db.is_cancel_requested(task_id):
                        raise InterruptedError("Cancelled during zip packaging.")
                    chunk = src.read(ZIP_COPY_BUF)
                    if not chunk:
                        break
                    dst.write(chunk)
    else:
        with zipfile.ZipFile(
            zip_path,
            mode="w",
            compression=compression,
            compresslevel=compresslevel,
            allowZip64=True,
        ) as zf, open(source_path, "rb") as src:
            with zf.open(arc_name, mode="w", force_zip64=True) as dst:
                while True:
                    if db.is_cancel_requested(task_id):
                        raise InterruptedError("Cancelled during zip packaging.")
                    chunk = src.read(ZIP_COPY_BUF)
                    if not chunk:
                        break
                    dst.write(chunk)

    source_path.unlink(missing_ok=True)
    return zip_path


async def _touch_event_user(event) -> None:
    try:
        sender = await event.get_sender()
        first = (getattr(sender, "first_name", None) or "").strip()
        last = (getattr(sender, "last_name", None) or "").strip()
        tg_name = f"{first} {last}".strip() or None
        tg_username = getattr(sender, "username", None)
        db.touch_user(event.sender_id, tg_name=tg_name, tg_username=tg_username)
    except Exception:
        db.touch_user(event.sender_id)


def is_admin_user(user_id: int) -> bool:
    uid = int(user_id)
    if uid in ENV_ADMIN_IDS:
        return True
    try:
        return uid in db.get_db_admin_ids()
    except Exception:
        return False


def _normalize_channel_ref(raw: str) -> Optional[str]:
    s = (raw or "").strip()
    if not s:
        return None
    if s.startswith("https://t.me/"):
        s = "@" + s[len("https://t.me/"):].split("?", 1)[0].strip("/")
    elif s.startswith("http://t.me/"):
        s = "@" + s[len("http://t.me/"):].split("?", 1)[0].strip("/")
    elif s.startswith("t.me/"):
        s = "@" + s[len("t.me/"):].split("?", 1)[0].strip("/")
    if s.startswith("@"):
        return s if len(s) >= 4 else None
    clean_num = db.to_ascii_digits(s)
    if clean_num.lstrip("-").isdigit() and clean_num.startswith("-"):
        return clean_num
    return None


def _channel_url(channel_ref: str) -> Optional[str]:
    if channel_ref.startswith("@"):
        return f"https://t.me/{channel_ref[1:]}"
    return None


async def check_force_join_missing(user_id: int) -> List[Dict[str, Any]]:
    if is_admin_user(user_id):
        return []
    s = db.get_global_settings()
    if not s.get("force_join_enabled"):
        return []
    channels = db.get_force_channels(only_enabled=True)
    missing: List[Dict[str, Any]] = []
    for ch in channels:
        is_mem = await bot_api_is_member(ch["channel_ref"], user_id)
        if is_mem is False:
            missing.append(ch)
    return missing


def _force_join_markup(missing: List[Dict[str, Any]]) -> dict:
    rows = []
    for idx, ch in enumerate(missing, start=1):
        label = ch.get("title") or ch["channel_ref"]
        url = _channel_url(ch["channel_ref"])
        if url:
            rows.append([{"text": f"📢 عضویت در {label}", "url": url}])
    rows.append([{"text": "✅ عضو شدم (بررسی)", "callback_data": "check_force_join", "style": "success"}])
    return _make_inline(rows)


async def send_force_join_prompt(chat_id: int, missing: List[Dict[str, Any]], edit_msg_id: Optional[int] = None) -> None:
    lines = [
        "🔐 <b>عضویت در کانال‌ها</b>",
        "",
        "برای استفاده از ربات، اول توی کانال‌های زیر عضو شو و بعد روی «عضو شدم» بزن:",
    ]
    for ch in missing:
        lines.append(f"• {db.escape_html(ch.get('title') or ch['channel_ref'])}")
    text = "\n".join(lines)
    markup = _force_join_markup(missing)
    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
    else:
        await bot_api_send(chat_id, text, reply_markup=markup)


def _main_menu_text(has_session: bool = False) -> str:
    if not has_session:
        return (
            "درود 👋\n\n"
            "فایلت رو برام بفرست یا فوروارد کن تا مستقیم ببرمش توی سیو مسیج روبیکات.\n\n"
            "• برای ارسال، اول از دکمه زیر وارد اکانت روبیکای خودت شو تا بهش دسترسی داشته باشم.\n"
            "• بعد هر فایلی فرستادی، خودکار دانلود می‌شه و برات ارسال می‌کنم.\n\n"
            'توسعه‌یافته توسط <a href="https://github.com/Amirhossin1007/tg2rb">GitHub</a> - <a href="https://t.me/FSITPro">@FSITPro</a>'
        )
    return (
        "درود 👋\n\n"
        "اکانت روبیکات متصله و همه‌چیز آماده‌ست.\n\n"
        "• کافیه فایلت رو بفرستی یا فوروارد کنی تا مستقیم ببرمش توی سیو مسیج روبیکات.\n"
        "• فایل‌های بالای 99MB به‌صورت خودکار پارت‌بندی می‌شن.\n\n"
        'توسعه‌یافته توسط <a href="https://github.com/Amirhossin1007/tg2rb">GitHub</a> - <a href="https://t.me/FSITPro">@FSITPro</a>'
    )


def get_main_keyboard(is_admin: bool = False, has_session: bool = False) -> dict:
    if has_session:
        rows = [
            [
                {"text": "👤 اکانت من", "callback_data": "nav_account"},
                {"text": "📁 فایل‌های من", "callback_data": "nav_myfiles"},
            ]
        ]
    else:
        rows = [
            [
                {"text": "➕ ثبت اکانت روبیکا", "callback_data": "acct_add", "style": "success"},
            ]
        ]
    if is_admin:
        rows.append([{"text": "🛠 پنل مدیریت", "callback_data": "nav_admin", "style": "primary"}])
    return _make_inline(rows)


def get_admin_panel_keyboard() -> dict:
    return _make_reply_kb(
        [
            [{"text": "📊 آمار کلی"}, {"text": "👥 کاربران"}],
            [{"text": "📋 صف آپلود"}, {"text": "📣 ارسال همگانی"}],
            [{"text": "🔐 جوین اجباری"}, {"text": "👑 ادمین‌ها"}],
            [{"text": "⚙️ تنظیمات سیستم"}],
            [{"text": "🔙 بازگشت"}],
        ],
        resize=True,
        one_time=False,
    )


def get_account_kb_none() -> dict:
    return _make_inline([
        [{"text": "➕ افزودن اکانت", "callback_data": "acct_add", "style": "success"}],
        [{"text": "↩️ بازگشت", "callback_data": "nav_home"}],
    ])


def get_account_kb_connected() -> dict:
    return _make_inline([
        [{"text": "🗑 حذف و خروج از اکانت", "callback_data": "acct_logout", "style": "danger"}],
        [{"text": "↩️ بازگشت", "callback_data": "nav_home"}],
    ])


def get_logout_confirm_kb() -> dict:
    return _make_inline([
        [
            {"text": "🗑 بله، خارج شو", "callback_data": "acct_logout_confirm", "style": "danger"},
            {"text": "↩️ انصراف", "callback_data": "acct_logout_cancel"},
        ]
    ])


def get_phone_confirm_kb() -> dict:
    return _make_inline([
        [
            {"text": "✅ تأیید", "callback_data": "phone_confirm_yes", "style": "success"},
            {"text": "✏️ ویرایش", "callback_data": "phone_confirm_edit"},
        ]
    ])


def get_add_account_kb() -> dict:
    return _make_reply_kb(
        [
            [{"text": "📱 ارسال شماره", "request_contact": True}],
            [{"text": "🛑 انصراف", "style": "danger"}],
        ],
        resize=True,
        one_time=False,
    )


def get_login_cancel_kb() -> dict:
    return _make_reply_kb([[{"text": "🛑 انصراف", "style": "danger"}]], one_time=False)


def get_send_confirm_kb(
    original_msg_id: int,
    file_size: int,
    zip_enabled: bool,
    split_enabled: bool,
    part_mb: int,
    is_already_zip: bool,
    safe_mode: bool = False,
) -> dict:
    rows = [
        [{"text": "🚀 شروع دانلود و ارسال", "callback_data": f"send_save:{original_msg_id}", "style": "success"}],
    ]

    if is_already_zip:
        rows.append([{"text": "🗜 فایل ZIP است", "callback_data": "zip_already"}])
    else:
        z_label = "🗜 فشرده‌سازی ZIP: روشن" if zip_enabled else "🗜 فشرده‌سازی ZIP: خاموش"
        rows.append([{"text": z_label, "callback_data": f"toggle_file_zip:{original_msg_id}"}])

    safe_label = "🔐 رمزگذاری فایل: روشن" if safe_mode else "🔐 رمزگذاری فایل: خاموش"
    rows.append([{"text": safe_label, "callback_data": f"toggle_file_safe:{original_msg_id}"}])
    rows.append([{"text": "✏️ تغییر نام فایل", "callback_data": f"edit_file_name:{original_msg_id}"}])

    if file_size > db.AUTO_SPLIT_THRESHOLD_BYTES and bool(db.get_global_settings().get("force_split_enabled", True)):
        rows.append([
            {
                "text": f"🔒 پارت‌بندی: اجباری ({part_mb}MB)",
                "callback_data": "split_locked",
            }
        ])
    else:
        s_label = f"🧩 پارت‌بندی: روشن ({part_mb}MB)" if split_enabled else "🧩 پارت‌بندی: خاموش"
        rows.append([{"text": s_label, "callback_data": f"toggle_file_split:{original_msg_id}"}])

    rows.append([{"text": "🛑 انصراف", "callback_data": f"send_cancel:{original_msg_id}", "style": "danger"}])
    return _make_inline(rows)


def get_replace_confirm_kb(original_msg_id: int) -> dict:
    return _make_inline([
        [{"text": "🗑 حذف قبلی و دریافت جدید", "callback_data": f"replace_yes:{original_msg_id}", "style": "danger"}],
        [{"text": "↩️ نگه‌داشتن فایل قبلی", "callback_data": f"replace_no:{original_msg_id}"}],
    ])


def get_task_cancel_kb(task_id: int, label: str = "🛑 لغو") -> dict:
    return _make_inline([[{"text": label, "callback_data": f"cancel_task:{task_id}", "style": "danger"}]])


def get_admin_settings_kb(s: Dict[str, Any], section: str = "main") -> dict:
    def _size_btn(mb: int) -> dict:
        selected = s["split_part_mb"] == mb
        b: Dict[str, Any] = {
            "text": f"✅ {mb}MB" if selected else f"{mb}MB",
            "callback_data": f"adm_set_mb:{mb}",
        }
        if selected:
            b["style"] = "primary"
        return b

    def _speed_btn(mbs: int) -> dict:
        selected = int(s.get("dl_speed_limit_mbs") or 0) == mbs
        label = "نامحدود" if mbs == 0 else f"{mbs}MB/s"
        b: Dict[str, Any] = {
            "text": f"✅ {label}" if selected else label,
            "callback_data": f"adm_set_dl:{mbs}",
        }
        if selected:
            b["style"] = "primary"
        return b

    def _timeout_btn(sec: int) -> dict:
        selected = int(s.get("upload_timeout_sec") or 60) == sec
        b: Dict[str, Any] = {
            "text": f"✅ {sec}s" if selected else f"{sec}s",
            "callback_data": f"adm_set_ul_to:{sec}",
        }
        if selected:
            b["style"] = "primary"
        return b

    def _max_file_btn(mb: int) -> dict:
        selected = int(s.get("max_file_mb") or 0) == mb
        label = "نامحدود" if mb == 0 else (f"{mb // 1000}GB" if mb >= 1000 and mb % 1000 == 0 else f"{mb}MB")
        b: Dict[str, Any] = {
            "text": f"✅ {label}" if selected else label,
            "callback_data": f"adm_set_max_file:{mb}",
        }
        if selected:
            b["style"] = "primary"
        return b

    def _quota_btn(mb: int) -> dict:
        selected = int(s.get("daily_quota_mb") or 0) == mb
        label = "نامحدود" if mb == 0 else (f"{mb // 1000}GB" if mb >= 1000 and mb % 1000 == 0 else f"{mb}MB")
        b: Dict[str, Any] = {
            "text": f"✅ {label}" if selected else label,
            "callback_data": f"adm_set_quota:{mb}",
        }
        if selected:
            b["style"] = "primary"
        return b

    if section == "files":
        zip_label = "🗜 فشرده‌سازی پیش‌فرض: روشن" if s["zip_enabled"] else "🗜 فشرده‌سازی پیش‌فرض: خاموش"
        zip_btn: Dict[str, Any] = {"text": zip_label, "callback_data": "adm_toggle_zip"}
        if s["zip_enabled"]:
            zip_btn["style"] = "success"

        split_label = (
            "🧩 پارت‌بندی پیش‌فرض (زیر 99MB): روشن"
            if s["split_enabled"]
            else "🧩 پارت‌بندی پیش‌فرض (زیر 99MB): خاموش"
        )
        split_btn: Dict[str, Any] = {"text": split_label, "callback_data": "adm_toggle_split"}
        if s["split_enabled"]:
            split_btn["style"] = "success"

        force_split_on = bool(s.get("force_split_enabled", True))
        force_split_label = (
            "🔒 قفل پارت‌بندی اجباری: روشن"
            if force_split_on
            else "🔓 قفل پارت‌بندی اجباری: خاموش"
        )
        force_split_btn: Dict[str, Any] = {"text": force_split_label, "callback_data": "adm_toggle_force_split"}
        if force_split_on:
            force_split_btn["style"] = "success"

        return _make_inline([
            [zip_btn],
            [split_btn],
            [force_split_btn],
            [_size_btn(20), _size_btn(45), _size_btn(95)],
            [{"text": "↩️ بازگشت به تنظیمات", "callback_data": "adm_set_sec:main"}],
        ])

    if section == "perf":
        return _make_inline([
            [_speed_btn(0), _speed_btn(10), _speed_btn(15), _speed_btn(25)],
            [_timeout_btn(45), _timeout_btn(60), _timeout_btn(90), _timeout_btn(120)],
            [{"text": "↩️ بازگشت به تنظیمات", "callback_data": "adm_set_sec:main"}],
        ])

    if section == "limits":
        return _make_inline([
            [_max_file_btn(0), _max_file_btn(100), _max_file_btn(500), _max_file_btn(1000)],
            [{"text": "✍️ سقف حجم دلخواه (MB)", "callback_data": "adm_manual_max_file"}],
            [_quota_btn(0), {"text": "✍️ سهمیه‌ی دلخواه (MB)", "callback_data": "adm_manual_quota"}],
            [{"text": "↩️ بازگشت به تنظیمات", "callback_data": "adm_set_sec:main"}],
        ])

    bot_on = bool(s.get("bot_enabled", True))
    power_label = "🟢 ربات روشن است (خاموش کردن)" if bot_on else "🔴 ربات خاموش است (روشن کردن)"
    power_style = "success" if bot_on else "danger"
    pause_label = "▶️ از سرگیری صف آپلود" if s["uploads_paused"] else "⏸ توقف موقت صف آپلود"
    pause_style = "success" if s["uploads_paused"] else "danger"
    return _make_inline([
        [{"text": power_label, "callback_data": "adm_toggle_bot", "style": power_style}],
        [{"text": "🧩 پارت‌بندی و فشرده‌سازی", "callback_data": "adm_set_sec:files"}],
        [
            {"text": "⚡ سرعت و مهلت", "callback_data": "adm_set_sec:perf"},
            {"text": "🛡 محدودیت و سهمیه", "callback_data": "adm_set_sec:limits"},
        ],
        [{"text": pause_label, "callback_data": "adm_toggle_pause", "style": pause_style}],
    ])


def format_progress_bar(percent: float, width: int = 16) -> str:
    percent = max(0.0, min(100.0, percent))
    filled = int(width * percent / 100)
    return "█" * filled + "░" * (width - filled)


def _status_label_fa(status: str, queue_pos: int = 0, total_queued: int = 0) -> str:
    if status == "waiting_download":
        return "⏳ در انتظار دانلود"
    if status == "downloading":
        return "📥 در حال دانلود"
    if status == "queued":
        if queue_pos and total_queued:
            return f"📬 در صف آپلود ({db.fa_num(queue_pos)} از {db.fa_num(total_queued)})"
        return "📬 در صف آپلود"
    if status == "uploading":
        return "☁️ در حال آپلود"
    if status == "failed_upload":
        return "⚠️ ناموفق (آماده‌ی تلاش مجدد)"
    if status == "done":
        return "✅ موفق"
    if status == "cancelled":
        return "🛑 لغو یا حذف‌شده"
    return "❌ ناموفق"


def _build_send_confirm_text(file_info: Dict[str, Any]) -> str:
    file_size = int(file_info.get("file_size") or 0)
    file_name = file_info.get("file_name") or "file"
    ext = Path(file_name).suffix.lower()
    is_zip = ext == ".zip"
    zip_on = bool(file_info.get("zip_enabled", False))
    split_on = bool(file_info.get("split_enabled", False))
    part_mb = int(file_info.get("split_part_mb") or db.DEFAULT_SPLIT_PART_MB)

    g = db.get_global_settings()
    force_split_on = bool(g.get("force_split_enabled", True))
    _, total_parts, part_sizes = db.compute_split_plan(file_size, split_on, part_mb, force_split=force_split_on)

    lines = [
        "📦 <b>آماده‌سازی ارسال فایل</b>",
        "",
        f"• نام: <code>{db.escape_html(file_name)}</code>",
        f"• حجم: {db.format_size(file_size)}",
        "• مقصد: سیو مسیج روبیکا",
    ]

    if total_parts > 1:
        summary = db.format_part_sizes_summary(part_sizes)
        lines.extend(["", f"• پارت‌ها: {db.fa_num(total_parts)} پارت\n{summary}"])
        if force_split_on and file_size > db.AUTO_SPLIT_THRESHOLD_BYTES and zip_on and not is_zip and ext not in ALREADY_COMPRESSED_EXTS:
            lines.append("اگه بعد از فشرده‌سازی زیر 99MB بشه، یک‌جا ارسال می‌شه.")
    if ext in BLOCKED_RUBIKA_EXTS:
        lines.extend(["", "• روبیکا این پسوند را مستقیم قبول نمی‌کند؛ بهتر است با ZIP ارسال شود."])

    ul_timeout = int(g.get("upload_timeout_sec") or 60)
    avg_ul_speed = db.get_avg_upload_speed()
    eta_sec = db.estimate_upload_seconds(file_size, total_parts, avg_ul_speed, inter_part_delay_sec=5.0)
    eta_line = f"• تخمین آپلود: {db.format_eta_fa(eta_sec)}" if eta_sec > 0 else ""

    footer = [f"• مهلت هر آپلود یا پارت: {db.fa_num(ul_timeout)} ثانیه"]
    if eta_line:
        footer.append(eta_line)
    lines.extend(["", *footer])
    return "\n".join(lines)


def get_media_info(message: Message) -> Optional[Dict[str, Any]]:
    if not message.media:
        return None
    media = message.media
    if isinstance(media, MessageMediaPhoto):
        photo = media.photo
        file_id = getattr(photo.sizes[-1], "id", photo.id) if getattr(photo, "sizes", None) else photo.id
        file_size = getattr(photo, "size", 0) or (
            max((getattr(s, "size", 0) for s in photo.sizes), default=0)
            if getattr(photo, "sizes", None)
            else 0
        )
        return {
            "media_type": "photo",
            "file_id": file_id,
            "file_size": file_size,
            "caption": message.text or "",
            "file_name": f"photo_{file_id}.jpg",
        }
    if isinstance(media, MessageMediaDocument):
        doc = media.document
        file_name = None
        media_type = "document"
        for attr in doc.attributes:
            if isinstance(attr, DocumentAttributeSticker):
                return None
            if isinstance(attr, DocumentAttributeFilename):
                file_name = attr.file_name
            if isinstance(attr, DocumentAttributeVideo):
                media_type = "video"
            elif isinstance(attr, DocumentAttributeAudio):
                media_type = "voice" if getattr(attr, "voice", False) else "audio"
        if not file_name:
            ext = {"video": ".mp4", "audio": ".mp3", "voice": ".ogg", "document": ".bin"}.get(media_type, ".bin")
            file_name = f"{media_type}_{doc.id}{ext}"
        return {
            "media_type": media_type,
            "file_id": doc.id,
            "file_size": doc.size,
            "caption": message.text or "",
            "file_name": file_name,
        }
    return None


async def show_admin_settings(chat_id: int, edit_msg_id: Optional[int] = None, section: str = "main") -> None:
    s = db.get_global_settings()
    if section == "files":
        text = (
            "🧩 <b>پارت‌بندی و فشرده‌سازی</b>\n\n"
            "تنظیم پیش‌فرض ZIP، پارت‌بندی و اندازه‌ی پارت (ردیف آخر):"
        )
    elif section == "perf":
        text = (
            "⚡ <b>سرعت و مهلت</b>\n\n"
            "• ردیف اول: سقف سرعت دانلود سراسری\n"
            "• ردیف دوم: مهلت آپلود هر پارت"
        )
    elif section == "limits":
        max_f = int(s.get("max_file_mb") or 0)
        max_f_txt = "نامحدود" if max_f == 0 else f"{max_f}MB"
        quota = int(s.get("daily_quota_mb") or 0)
        quota_txt = "نامحدود" if quota == 0 else f"{quota}MB"
        text = (
            "🛡 <b>محدودیت و سهمیه</b>\n\n"
            f"• سقف حجم هر فایل: {max_f_txt}\n"
            f"• سهمیه‌ی روزانه کاربر: {quota_txt}"
        )
    else:
        dl_limit = int(s.get("dl_speed_limit_mbs") or 0)
        dl_txt = "نامحدود" if dl_limit == 0 else f"{dl_limit}MB/s"
        max_f = int(s.get("max_file_mb") or 0)
        max_f_txt = "نامحدود" if max_f == 0 else f"{max_f}MB"
        quota = int(s.get("daily_quota_mb") or 0)
        quota_txt = "نامحدود" if quota == 0 else f"{quota}MB"
        bot_state_txt = "🟢 روشن" if s.get("bot_enabled", True) else "🔴 خاموش (تعمیرات)"
        text = (
            "⚙️ <b>تنظیمات سیستم</b>\n\n"
            f"• وضعیت ربات: {bot_state_txt}\n"
            f"• سایز پارت: {s['split_part_mb']}MB | قفل اجباری: {'روشن' if s.get('force_split_enabled', True) else 'خاموش'}\n"
            f"• سقف دانلود: {dl_txt} | مهلت آپلود: {int(s.get('upload_timeout_sec') or 60)}s\n"
            f"• سقف فایل: {max_f_txt} | سهمیه روزانه: {quota_txt}\n\n"
            "بخش مورد نظر را انتخاب کنید:"
        )
    markup = get_admin_settings_kb(s, section=section)
    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
    else:
        await bot_api_send(chat_id, text, reply_markup=markup)


async def show_admin_force_join(chat_id: int, edit_msg_id: Optional[int] = None) -> None:
    s = db.get_global_settings()
    enabled = bool(s.get("force_join_enabled"))
    channels = db.get_force_channels(only_enabled=False)
    lines = [
        "🔐 <b>مدیریت جوین اجباری</b>",
        "",
        f"• تعداد کانال‌ها: <i>{db.fa_num(len(channels))}</i>",
    ]
    rows = [
        [
            {
                "text": "🔐 جوین اجباری: روشن" if enabled else "🔐 جوین اجباری: خاموش",
                "callback_data": "adm_fj_toggle",
                "style": "success" if enabled else None,
            }
        ],
        [{"text": "➕ افزودن کانال", "callback_data": "adm_fj_add", "style": "primary"}],
    ]
    if channels:
        lines.append("")
        for idx, ch in enumerate(channels, start=1):
            cid = int(ch["id"])
            st_icon = "✅" if ch["is_enabled"] else "⏸"
            title = db.escape_html(ch.get("title") or ch["channel_ref"])
            lines.append(f"{db.fa_num(idx)}. {st_icon} {title} (<code>{db.escape_html(ch['channel_ref'])}</code>)")
            ctrl_row = [
                {"text": f"{st_icon} {db.fa_num(idx)}", "callback_data": f"adm_fj_ch_toggle:{cid}"},
            ]
            if idx > 1:
                ctrl_row.append({"text": "⬆️", "callback_data": f"adm_fj_move:{cid}:up"})
            if idx < len(channels):
                ctrl_row.append({"text": "⬇️", "callback_data": f"adm_fj_move:{cid}:down"})
            ctrl_row.append({"text": "🗑", "callback_data": f"adm_fj_del:{cid}", "style": "danger"})
            rows.append(ctrl_row)
    else:
        lines.append("\nهنوز کانالی اضافه نشده است.")
    text = "\n".join(lines)
    markup = _make_inline(rows)
    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
    else:
        await bot_api_send(chat_id, text, reply_markup=markup)


async def show_admin_admins(chat_id: int, edit_msg_id: Optional[int] = None) -> None:
    db_admins = db.get_db_admins()
    lines = [
        "👑 <b>مدیریت ادمین‌ها</b>",
        "",
        "<b>مالکان اصلی (.env):</b>",
    ]
    for uid in ENV_ADMIN_IDS:
        lines.append(f"• <code>{uid}</code> (👑 مالک)")
    rows = [[{"text": "➕ افزودن ادمین", "callback_data": "adm_add_admin", "style": "primary"}]]
    if db_admins:
        lines.extend(["", "<b>ادمین‌های اضافه‌شده:</b>"])
        for a in db_admins:
            uid = int(a["user_id"])
            if uid in ENV_ADMIN_IDS:
                continue
            lines.append(f"• <code>{uid}</code>")
            rows.append([{"text": f"🗑 حذف {uid}", "callback_data": f"adm_del_admin:{uid}", "style": "danger"}])
    text = "\n".join(lines)
    markup = _make_inline(rows)
    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
    else:
        await bot_api_send(chat_id, text, reply_markup=markup)


async def show_admin_broadcast_menu(chat_id: int, edit_msg_id: Optional[int] = None) -> None:
    total = len(db.get_broadcast_user_ids())
    busy_note = "\n\n⚠️ هم‌اکنون یک ارسال همگانی در حال اجراست." if _broadcast_running else ""
    text = (
        "📣 <b>ارسال همگانی</b>\n\n"
        f"• گیرندگان فعال (غیرمسدود): <i>{db.fa_num(total)}</i> نفر\n\n"
        "حالت ارسال را انتخاب کنید:"
        f"{busy_note}"
    )
    markup = _make_inline([
        [
            {"text": "📝 پیام همگانی (کپی)", "callback_data": "adm_bc_mode:copy", "style": "primary"},
            {"text": "📨 فوروارد همگانی", "callback_data": "adm_bc_mode:forward"},
        ]
    ])
    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
    else:
        await bot_api_send(chat_id, text, reply_markup=markup)


async def _run_broadcast_task(admin_chat_id: int, from_chat_id: int, msg_id: int, mode: str, status_msg_id: int) -> None:
    global _broadcast_running
    _broadcast_running = True
    try:
        user_ids = db.get_broadcast_user_ids()
        total = len(user_ids)
        sent = 0
        blocked = 0
        failed = 0
        for idx, uid in enumerate(user_ids, start=1):
            ok, err_kind, retry_after = await bot_api_copy_or_forward(uid, from_chat_id, msg_id, mode=mode)
            if ok:
                sent += 1
            elif err_kind == "rate_limit":
                await asyncio.sleep(min(retry_after + 1, 30))
                ok2, err_kind2, _ = await bot_api_copy_or_forward(uid, from_chat_id, msg_id, mode=mode)
                if ok2:
                    sent += 1
                elif err_kind2 == "blocked":
                    blocked += 1
                else:
                    failed += 1
            elif err_kind == "blocked":
                blocked += 1
            else:
                failed += 1

            if idx % 20 == 0 or idx == total:
                await bot_api_edit(
                    admin_chat_id,
                    status_msg_id,
                    (
                        "📣 <b>در حال ارسال همگانی...</b>\n\n"
                        f"• پیشرفت: <i>{db.fa_num(idx)}</i> از <i>{db.fa_num(total)}</i>\n"
                        f"• موفق: <i>{db.fa_num(sent)}</i> | مسدود/حذف: <i>{db.fa_num(blocked)}</i> | خطا: <i>{db.fa_num(failed)}</i>"
                    ),
                )
            await asyncio.sleep(0.06)

        await bot_api_edit(
            admin_chat_id,
            status_msg_id,
            (
                "✅ <b>ارسال همگانی تمام شد</b>\n\n"
                f"• کل گیرندگان: <i>{db.fa_num(total)}</i>\n"
                f"• موفق: <i>{db.fa_num(sent)}</i>\n"
                f"• بلاک/حذف: <i>{db.fa_num(blocked)}</i>\n"
                f"• ناموفق: <i>{db.fa_num(failed)}</i>"
            ),
            reply_markup=_empty_inline(),
            important=True,
        )
    finally:
        _broadcast_running = False


async def show_account_management(chat_id: int, user_id: int, edit_msg_id: Optional[int] = None) -> None:
    if not user_has_session(user_id):
        text = (
            "👤 <b>اکانت روبیکا</b>\n\n"
            "هنوز اکانتی متصل نکردی. برای شروع روی «افزودن اکانت» بزن."
        )
        markup = get_account_kb_none()
        if edit_msg_id:
            await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
        else:
            await bot_api_send(chat_id, text, reply_markup=markup)
        return

    slot = db.get_user_slot_task(user_id)
    saved_note = ""
    if slot:
        st_txt = _status_label_fa(slot["status"], slot.get("queue_pos", 0), slot.get("total_queued", 0))
        saved_note = f"\n• فایل روی سرور: <code>#{slot['id']}</code> ({st_txt})"

    markup = get_account_kb_connected()
    cached = db.get_user_detail(user_id) or {}
    cached_name = (cached.get("rubika_name") or "").strip()
    cached_phone = (cached.get("rubika_phone") or "").strip()
    if cached_name or cached_phone:
        lines = [
            "👤 <b>اکانت روبیکا</b>",
            "",
            "• وضعیت: متصل",
        ]
        if cached_name:
            lines.append(f"• نام: {db.escape_html(cached_name)}")
        if cached_phone:
            lines.append(f"• شماره: <code>{db.escape_html(cached_phone)}</code>")
        if saved_note:
            lines.append(saved_note.lstrip("\n"))
        final_text = "\n".join(lines)
        if edit_msg_id:
            await bot_api_edit(chat_id, edit_msg_id, final_text, reply_markup=markup)
        else:
            await bot_api_send(chat_id, final_text, reply_markup=markup)
        return

    loading_text = (
        "👤 <b>اکانت روبیکا</b>\n\n"
        "⏳ در حال گرفتن اطلاعات اکانت از روبیکا..."
        f"{saved_note}"
    )
    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, loading_text, reply_markup=markup)
        msg_id = edit_msg_id
    else:
        msg_id = await bot_api_send(chat_id, loading_text, reply_markup=markup) or 0

    if not msg_id:
        return

    async def _fetch_and_update() -> None:
        loop = asyncio.get_running_loop()
        info = None
        timed_out = False
        try:
            info = await asyncio.wait_for(
                loop.run_in_executor(None, get_user_rubika_info, user_id),
                timeout=ACCOUNT_INFO_TIMEOUT_SEC,
            )
        except asyncio.TimeoutError:
            timed_out = True
        except Exception as e:
            print(f"[Account] Failed to fetch info for {user_id}: {e}", flush=True)

        if not user_has_session(user_id):
            return

        if info:
            name = db.escape_html(info.get("name") or "نامشخص")
            phone = db.escape_html(info.get("phone") or "")
            phone_line = f"\n📱 شماره: <code>{phone}</code>" if phone else ""
            final_text = (
                "👤 <b>اکانت روبیکا</b>\n\n"
                "• وضعیت: متصل\n"
                f"• نام: {name}{phone_line}{saved_note}"
            )
        elif timed_out:
            final_text = (
                "👤 <b>اکانت روبیکا</b>\n\n"
                "⚠️ اکانتت ثبت شده، ولی روبیکا فعلاً جواب نداد. یکم بعد دوباره امتحان کن."
                f"{saved_note}"
            )
        else:
            final_text = (
                "👤 <b>اکانت روبیکا</b>\n\n"
                "⚠️ اکانتت ثبت شده، ولی گرفتن اطلاعاتش فعلاً ممکن نشد."
                f"{saved_note}"
            )
        await bot_api_edit(chat_id, msg_id, final_text, reply_markup=markup, important=True)

    asyncio.create_task(_fetch_and_update())


def _short_status_icon(status: str) -> str:
    if status == "done":
        return "✅"
    if status in ("uploading", "queued", "downloading", "waiting_download"):
        return "⏳"
    if status == "cancelled":
        return "🛑"
    if status == "failed_upload":
        return "⚠️"
    return "❌"


def _format_my_file_view(
    task: Optional[Dict[str, Any]],
    has_session: Optional[bool] = None,
    history: Optional[List[Dict[str, Any]]] = None,
    page: int = 0,
    total_tasks: int = 0,
    page_size: int = 6,
):
    rows = []
    lines = ["📁 <b>فایل‌های من</b>", ""]
    if not history:
        c = db.get_queue_counts()
        lines.append("هنوز فایلی ارسال نکردی.")
        lines.append(f"• در صف کل سیستم: {db.fa_num(c['queued'] + c['uploading'])}")
        if has_session is False:
            lines.append("• هنوز اکانت روبیکا متصل نیست؛ از «➕ ثبت اکانت روبیکا» وارد شو.")
    else:
        total_pages = max((total_tasks + page_size - 1) // page_size, 1)
        if not task:
            c = db.get_queue_counts()
            lines.append(f"فایل فعالی نداری · در صف سیستم: {db.fa_num(c['queued'] + c['uploading'])}")
        else:
            lines.append("فایل فعال بالای لیست (آبی) هست.")
        lines.append(f"صفحه {db.fa_num(page + 1)} از {db.fa_num(total_pages)} ({db.fa_num(total_tasks)} فایل)")
        lines.append("\nبرای دیدن جزئیات، روی هر فایل بزن:")

        for h in history:
            tid = int(h["id"])
            st = h["status"]
            icon = _short_status_icon(st)
            h_name = (h.get("file_name") or "file").strip()
            short_name = (h_name[:22] + "…") if len(h_name) > 23 else h_name
            h_sz = db.format_size(h.get("file_size") or 0)
            btn: Dict[str, Any] = {
                "text": f"{icon} #{tid} · {short_name} ({h_sz})",
                "callback_data": f"my_task:{tid}:{page}",
            }
            if st in db.SLOT_STATUSES:
                btn["style"] = "primary"
            rows.append([btn])

        if total_pages > 1:
            nav = []
            if page > 0:
                nav.append({"text": "◀️ قبلی", "callback_data": f"myfiles_page:{page - 1}"})
            if page + 1 < total_pages:
                nav.append({"text": "بعدی ▶️", "callback_data": f"myfiles_page:{page + 1}"})
            if nav:
                rows.append(nav)

    rows.append([
        {"text": "🔄 به‌روزرسانی", "callback_data": f"myfiles_page:{page}"},
        {"text": "↩️ بازگشت", "callback_data": "nav_home"},
    ])
    return "\n".join(lines), _make_inline(rows)


async def show_my_task_detail(
    chat_id: int,
    user_id: int,
    task_id: int,
    back_page: int = 0,
    edit_msg_id: Optional[int] = None,
) -> None:
    t = db.get_task(task_id)
    if not t or (not is_admin_user(user_id) and int(t["user_id"]) != int(user_id)):
        text = "⚠️ این فایل پیدا نشد."
        markup = _make_inline([[{"text": "↩️ بازگشت", "callback_data": f"myfiles_page:{back_page}"}]])
        if edit_msg_id:
            await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
        else:
            await bot_api_send(chat_id, text, reply_markup=markup)
        return

    st = t["status"]
    nm = t.get("stored_name") or t.get("file_name") or "file"
    st_fa = _status_label_fa(st, t.get("queue_pos", 0), t.get("total_queued", 0))
    total_parts = max(int(t.get("total_parts") or 1), 1)
    file_size = int(t.get("file_size") or 0)
    orig_size = int(t.get("original_size") or 0)
    zip_on = bool(t.get("zip_enabled"))
    size_line = db.format_size_with_compression(file_size, orig_size, zip_on)
    active_p = int(t.get("current_part") or 0) if st == "uploading" else 0
    p_state = db.parse_parts_state(t.get("parts_state_json"), total_parts, int(t.get("uploaded_parts") or 0))
    done_cnt, failed_cnt, pending_cnt = db.count_parts_state(p_state, total_parts)

    lines = [
        f"🗂 <b>جزئیات فایل #{task_id}</b>",
        "",
        f"• نام: <code>{db.escape_html(nm)}</code>",
        f"• حجم: {size_line}",
        f"• وضعیت: {st_fa}",
    ]
    if total_parts > 1:
        lines.extend([
            f"• پارت‌ها: {db.format_parts_strip(p_state, total_parts, active_part=active_p)}",
            f"موفق: {db.fa_num(done_cnt)} | ناموفق: {db.fa_num(failed_cnt)} | مانده: {db.fa_num(pending_cnt)}",
        ])
    ul_dur = float(t.get("ul_duration") or 0.0)
    if st == "done" and ul_dur > 0:
        lines.append(f"• زمان آپلود: {db.format_duration_fa(ul_dur)}")
        lines.append(f"• سرعت میانگین: {db.format_speed(file_size / ul_dur)}")
    if t.get("error_code") and st in ("failed_upload", "failed_final"):
        lines.append(f"• کد خطا: <code>{db.escape_html(t['error_code'])}</code>")
    if t.get("created_at"):
        lines.append(f"• ثبت‌شده: {db.format_relative_fa(t.get('created_at'))}")

    rows = []
    if st == "failed_upload":
        next_part = db.first_unfinished_part(p_state, total_parts) or 1
        retry_label = f"🔁 تلاش مجدد پارت {db.fa_num(next_part)}" if total_parts > 1 else "🔁 تلاش مجدد"
        rows.append([
            {"text": retry_label, "callback_data": f"retry_task:{task_id}", "style": "success"},
            {"text": "🗑 حذف فایل", "callback_data": f"delete_task:{task_id}", "style": "danger"},
        ])
    elif st in db.SLOT_STATUSES and not t.get("cancel_requested"):
        rows.append([{"text": "🛑 لغو و حذف فایل", "callback_data": f"cancel_task:{task_id}", "style": "danger"}])

    rows.append([
        {"text": "🔄 به‌روزرسانی", "callback_data": f"my_task:{task_id}:{back_page}"},
        {"text": "↩️ بازگشت", "callback_data": f"myfiles_page:{back_page}"},
    ])
    text = "\n".join(lines)
    markup = _make_inline(rows)
    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
    else:
        await bot_api_send(chat_id, text, reply_markup=markup)


async def show_my_files(chat_id: int, user_id: int, edit_msg_id: Optional[int] = None, page: int = 0) -> None:
    page_size = 6
    task = db.get_user_slot_task(user_id)
    history, total_tasks = db.get_user_tasks_page(user_id, page=page, page_size=page_size)
    total_pages = max((total_tasks + page_size - 1) // page_size, 1)
    safe_page = min(max(page, 0), total_pages - 1)
    if safe_page != page:
        history, total_tasks = db.get_user_tasks_page(user_id, page=safe_page, page_size=page_size)
    text, markup = _format_my_file_view(
        task,
        has_session=user_has_session(user_id),
        history=history,
        page=safe_page,
        total_tasks=total_tasks,
        page_size=page_size,
    )
    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
    else:
        await bot_api_send(chat_id, text, reply_markup=markup)


async def show_admin_users(chat_id: int, page: int = 0, edit_msg_id: Optional[int] = None) -> None:
    users, total = db.get_users_page(page=page, page_size=USERS_PER_PAGE)
    total_pages = max((total + USERS_PER_PAGE - 1) // USERS_PER_PAGE, 1)
    page = min(max(page, 0), total_pages - 1)

    if not users:
        text = "👥 <b>کاربران</b>\n\nهنوز کاربری ثبت نشده است."
        markup = _make_inline([[{"text": "🔄 به‌روزرسانی", "callback_data": "adm_users:0"}]])
    else:
        text = (
            f"👥 <b>مدیریت کاربران</b> ({db.fa_num(total)} نفر)\n"
            f"صفحه {db.fa_num(page + 1)} از {db.fa_num(total_pages)}\n\n"
            "برای دیدن جزئیات و مدیریت، روی هر کاربر بزنید:"
        )
        rows = []
        for u in users:
            uid = int(u["user_id"])
            has_sess = user_has_session(uid)
            is_banned = bool(u.get("is_banned"))
            is_vip = bool(u.get("is_vip"))
            active_badge = " 📦" if int(u.get("active_cnt") or 0) > 0 else ""
            vip_badge = " ⭐️" if is_vip else ""
            name = (u.get("tg_name") or "").strip()
            short_name = (name[:14] + "…") if len(name) > 15 else name
            label_main = f"{short_name} ({uid})" if short_name else f"{uid}"
            if is_banned:
                rows.append([{"text": f"🚫 {label_main}{vip_badge}{active_badge}", "callback_data": f"adm_user:{uid}:{page}", "style": "danger"}])
            elif has_sess:
                rows.append([{"text": f"🟢 {label_main}{vip_badge}{active_badge}", "callback_data": f"adm_user:{uid}:{page}", "style": "success"}])
            else:
                rows.append([{"text": f"⚪️ {label_main}{vip_badge}{active_badge}", "callback_data": f"adm_user:{uid}:{page}"}])

        nav = []
        if page > 0:
            nav.append({"text": "◀️ قبلی", "callback_data": f"adm_users:{page - 1}"})
        nav.append({"text": "🔄", "callback_data": f"adm_users:{page}"})
        if page + 1 < total_pages:
            nav.append({"text": "بعدی ▶️", "callback_data": f"adm_users:{page + 1}"})
        rows.append(nav)
        markup = _make_inline(rows)

    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
    else:
        await bot_api_send(chat_id, text, reply_markup=markup)


async def show_admin_user_detail(
    chat_id: int,
    target_uid: int,
    back_page: int = 0,
    edit_msg_id: Optional[int] = None,
) -> None:
    u = db.get_user_detail(target_uid)
    if not u:
        text = "⚠️ کاربر پیدا نشد."
        markup = _make_inline([[{"text": "🔙 بازگشت به کاربران", "callback_data": f"adm_users:{back_page}"}]])
        if edit_msg_id:
            await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
        else:
            await bot_api_send(chat_id, text, reply_markup=markup)
        return

    has_sess = user_has_session(target_uid)
    is_banned = bool(u.get("is_banned"))
    is_vip = bool(u.get("is_vip"))
    tg_name = db.escape_html((u.get("tg_name") or "").strip())
    tg_username = db.escape_html((u.get("tg_username") or "").strip().lstrip("@"))
    sess_line = "متصل" if has_sess else "قطع"
    if is_banned:
        access_line = "🚫 مسدود"
    elif is_vip:
        access_line = "⭐️ ویژه (بدون محدودیت)"
    else:
        access_line = "عادی"

    lines = [
        "👤 <b>جزئیات کاربر</b>",
        "",
        f"• شناسه تلگرام: <code>{target_uid}</code>",
    ]
    if tg_name:
        lines.append(f"• نام: {tg_name}")
    if tg_username:
        lines.append(f"• نام کاربری: @{tg_username}")

    lines.extend([
        f"• نشست روبیکا: {sess_line}",
        f"• دسترسی: {access_line}",
        f"• اولین ورود: {db.format_relative_fa(u.get('first_seen'))}",
        f"• آخرین فعالیت: {db.format_relative_fa(u.get('last_seen'))}",
        "",
        f"• کل فایل‌ها: <i>{db.fa_num(u.get('total_tasks') or 0)}</i> "
        f"(موفق: <i>{db.fa_num(u['done_cnt'])}</i> | ناموفق: <i>{db.fa_num(u['failed_cnt'])}</i> | لغو: <i>{db.fa_num(u['cancelled_cnt'])}</i>)",
    ])
    if int(u.get("bytes_ul") or 0) > 0:
        spd_note = f" | میانگین سرعت: {db.format_speed(u['avg_ul_speed'])}" if float(u.get("avg_ul_speed") or 0) > 0 else ""
        lines.append(f"• حجم کل آپلود: {db.format_size(u['bytes_ul'])}{spd_note}")
    used_24h = int(u.get("used_24h_bytes") or 0)
    quota_mb = int(db.get_global_settings().get("daily_quota_mb") or 0)
    if is_vip:
        lines.append(f"• مصرف ۲۴ ساعت اخیر: {db.format_size(used_24h)} (معاف از محدودیت)")
    elif used_24h > 0 or quota_mb > 0:
        q_note = f" از {quota_mb}MB" if quota_mb > 0 else ""
        lines.append(f"• مصرف ۲۴ ساعت اخیر: {db.format_size(used_24h)}{q_note}")

    rows = []
    active_task = u.get("active_task")
    if active_task:
        tid = int(active_task["id"])
        st_fa = _status_label_fa(active_task["status"], active_task.get("queue_pos", 0), active_task.get("total_queued", 0))
        lines.append(f"\n📦 فایل فعلی: <code>#{tid}</code> ({st_fa})")
        rows.append([{"text": f"📋 مدیریت فایل #{tid}", "callback_data": f"adm_task:{tid}", "style": "primary"}])
        if active_task["status"] == "failed_upload":
            rows.append([
                {"text": "🔁 تلاش مجدد", "callback_data": f"retry_task:{tid}", "style": "success"},
                {"text": "🗑 حذف فایل", "callback_data": f"delete_task:{tid}", "style": "danger"},
            ])
        elif not active_task.get("cancel_requested"):
            rows.append([{"text": "🛑 لغو و حذف فایل کاربر", "callback_data": f"cancel_task:{tid}", "style": "danger"}])

    if has_sess:
        rows.append([{"text": "🔐 حذف نشست روبیکا", "callback_data": f"adm_kick_ask:{target_uid}:{back_page}", "style": "danger"}])

    rows.append([{"text": "💬 ارسال پیام به کاربر", "callback_data": f"adm_dm_ask:{target_uid}:{back_page}"}])

    if not is_admin_user(target_uid):
        if is_vip:
            rows.append([{"text": "⭐️ لغو اشتراک ویژه", "callback_data": f"adm_unvip:{target_uid}:{back_page}"}])
        else:
            rows.append([{"text": "⭐️ ویژه کردن (بدون محدودیت)", "callback_data": f"adm_vip:{target_uid}:{back_page}", "style": "success"}])
        if is_banned:
            rows.append([{"text": "✅ رفع مسدودیت", "callback_data": f"adm_unban:{target_uid}:{back_page}", "style": "success"}])
        else:
            rows.append([{"text": "🚫 مسدود کردن کاربر", "callback_data": f"adm_ban:{target_uid}:{back_page}", "style": "danger"}])

    rows.append([
        {"text": "🔄 به‌روزرسانی", "callback_data": f"adm_user:{target_uid}:{back_page}"},
        {"text": "🔙 کاربران", "callback_data": f"adm_users:{back_page}"},
    ])

    text = "\n".join(lines)
    markup = _make_inline(rows)
    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
    else:
        await bot_api_send(chat_id, text, reply_markup=markup)


async def show_admin_queue(chat_id: int, edit_msg_id: Optional[int] = None) -> None:
    tasks = db.get_all_active_tasks()
    counts = db.get_queue_counts()
    paused_badge = " | ⏸ متوقف" if counts["paused"] else ""
    header = (
        f"📋 <b>صف آپلود و فایل‌های فعال</b>{paused_badge}\n"
        f"☁️ {db.fa_num(counts['uploading'])} | 📬 {db.fa_num(counts['queued'])} | "
        f"📥 {db.fa_num(counts['downloading'])} | ⚠️ {db.fa_num(counts['failed_upload'])}"
    )

    if not tasks:
        text = f"{header}\n\nهیچ فایل فعالی روی سرور نیست."
        markup = _make_inline([
            [
                {"text": "🔄 به‌روزرسانی", "callback_data": "adm_queue"},
                {"text": "🧹 پاک‌سازی فایل‌های اضافی", "callback_data": "adm_cleanup", "style": "danger"},
            ]
        ])
    else:
        text = f"{header}\n\nبرای مدیریت هر مورد، روی دکمه‌اش بزنید:"
        rows = []
        for t in tasks[:15]:
            tid = int(t["id"])
            st = t["status"]
            total_parts = max(int(t.get("total_parts") or 1), 1)
            done_c = int(t.get("uploaded_parts") or 0)
            part_txt = f" ({db.fa_num(done_c)}/{db.fa_num(total_parts)})" if total_parts > 1 else ""
            sz = db.format_size(t.get("file_size", 0))
            btn: Dict[str, Any] = {"callback_data": f"adm_task:{tid}"}
            if st == "uploading":
                icon = "☁️"
                btn["style"] = "success"
            elif st == "queued":
                icon = "📬"
            elif st == "downloading":
                icon = "📥"
                btn["style"] = "primary"
            elif st == "failed_upload":
                icon = "⚠️"
                btn["style"] = "danger"
            else:
                icon = "⏳"
            btn["text"] = f"{icon} #{tid} | {sz}{part_txt}"
            rows.append([btn])
        if counts["failed_upload"] > 0:
            rows.append([{"text": f"🔁 تلاش مجدد همه‌ی خطاها ({db.fa_num(counts['failed_upload'])})", "callback_data": "adm_q_retry_all", "style": "success"}])
        rows.append([
            {"text": "🔄 به‌روزرسانی", "callback_data": "adm_queue"},
            {"text": "🧹 پاک‌سازی اضافی", "callback_data": "adm_cleanup", "style": "danger"},
        ])
        markup = _make_inline(rows)

    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
    else:
        await bot_api_send(chat_id, text, reply_markup=markup)


async def show_admin_task_detail(chat_id: int, task_id: int, edit_msg_id: Optional[int] = None) -> None:
    t = db.get_task(task_id)
    if not t:
        text = "⚠️ این فایل دیگر در سیستم نیست."
        markup = _make_inline([[{"text": "🔙 بازگشت به صف", "callback_data": "adm_queue"}]])
        if edit_msg_id:
            await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
        else:
            await bot_api_send(chat_id, text, reply_markup=markup)
        return

    st = t["status"]
    st_fa = _status_label_fa(st, t.get("queue_pos", 0), t.get("total_queued", 0))
    nm = t.get("stored_name") or t.get("file_name") or "file"
    total_parts = max(int(t.get("total_parts") or 1), 1)
    p_state = db.parse_parts_state(t.get("parts_state_json"), total_parts, int(t.get("uploaded_parts") or 0))
    active_p = int(t.get("current_part") or 0) if st == "uploading" else 0

    lines = [
        f"📄 <b>فایل #{task_id}</b>",
        "",
        f"• کاربر: <code>{t['user_id']}</code>",
        f"• نام: <code>{db.escape_html(nm)}</code>",
        f"• حجم: {db.format_size(t.get('file_size', 0))}",
        f"• وضعیت: {st_fa}",
    ]
    if total_parts > 1:
        lines.append(f"• پارت‌ها: {db.format_parts_strip(p_state, total_parts, active_part=active_p)}")
    if t.get("error_code"):
        lines.append(f"• کد خطا: <code>{db.escape_html(t['error_code'])}</code>")

    rows = []
    if st == "queued" and int(t.get("queue_pos") or 0) > 1:
        rows.append([{"text": "⬆️ ارسال بعدی (اولویت)", "callback_data": f"adm_prio:{task_id}", "style": "primary"}])
    if st == "failed_upload":
        rows.append([
            {"text": "🔁 تلاش مجدد", "callback_data": f"retry_task:{task_id}", "style": "success"},
            {"text": "🗑 حذف فایل", "callback_data": f"delete_task:{task_id}", "style": "danger"},
        ])
    elif st in db.SLOT_STATUSES and not t.get("cancel_requested"):
        rows.append([{"text": "🛑 لغو و حذف فایل", "callback_data": f"cancel_task:{task_id}", "style": "danger"}])

    rows.append([
        {"text": "👤 مشاهده کاربر", "callback_data": f"adm_user:{t['user_id']}:0"},
        {"text": "🔙 صف آپلود", "callback_data": "adm_queue"},
    ])
    text = "\n".join(lines)
    markup = _make_inline(rows)
    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
    else:
        await bot_api_send(chat_id, text, reply_markup=markup)


async def show_admin_panel(chat_id: int) -> None:
    s = db.get_simple_stats()
    c = s["counts"]
    pause_line = "\n⏸ صف آپلود موقتاً متوقف است." if c["paused"] else ""
    text = (
        "🛠 <b>پنل مدیریت</b>\n\n"
        f"☁️ آپلود فعال: {db.fa_num(c['uploading'])} | 📬 صف: {db.fa_num(c['queued'])}\n"
        f"📥 دانلود فعال: {db.fa_num(c['downloading'])} | ⚠️ منتظر تلاش مجدد: {db.fa_num(c['failed_upload'])}{pause_line}\n\n"
        f"👥 کاربران: {db.fa_num(s['total_users'])}\n"
        f"✅ موفق: {db.fa_num(s['done'])} | ❌ ناموفق: {db.fa_num(s['failed'])} | 🛑 لغو: {db.fa_num(s['cancelled'])}\n"
        f"{_get_disk_free_line()}"
    )
    await bot_api_send(chat_id, text, reply_markup=get_admin_panel_keyboard())


async def show_admin_stats(chat_id: int) -> None:
    s = db.get_simple_stats()
    c = s["counts"]
    finished = s["done"] + s["failed"]
    if finished > 0:
        rate_str = f"{(s['done'] / finished * 100):.1f}"
        rate = f"{rate_str}%"
    else:
        rate = "ندارد"
    avg_spd = db.format_speed(s["avg_ul_speed"]) if s["avg_ul_speed"] > 0 else "ندارد"
    connected_uids = set()
    if SESSIONS_DIR.exists():
        for p in SESSIONS_DIR.iterdir():
            if p.is_file() and p.stem.isdigit() and p.stat().st_size > 100:
                connected_uids.add(p.stem)
    disk_line = _get_disk_free_line().replace("💾 ", "")
    pause_state = "متوقف موقت" if c["paused"] else "فعال"
    text = (
        "📊 <b>آمار کلی ربات</b>\n\n"
        "<b>کاربران</b>\n"
        f"• کل: <i>{db.fa_num(s['total_users'])}</i> | فعال ۲۴ ساعت: <i>{db.fa_num(s.get('active_24h', 0))}</i>\n"
        f"• متصل به روبیکا: <i>{db.fa_num(len(connected_uids))}</i> | ویژه: <i>{db.fa_num(s.get('vip_users', 0))}</i> | مسدود: <i>{db.fa_num(s['banned_users'])}</i>\n\n"
        "<b>انتقال‌ها</b>\n"
        f"• موفق: <i>{db.fa_num(s['done'])}</i> | ناموفق: <i>{db.fa_num(s['failed'])}</i> | لغو: <i>{db.fa_num(s['cancelled'])}</i>\n"
        f"• نرخ موفقیت: {rate} | کل پارت‌ها: <i>{db.fa_num(s.get('total_parts_ul', 0))}</i>\n"
        f"• ۲۴ ساعت اخیر: <i>{db.fa_num(s.get('done_24h', 0))}</i> فایل ({db.format_size(s.get('bytes_24h', 0))})\n"
        f"• حجم کل آپلود: {db.format_size(s['total_ul_bytes'])}\n"
        f"• میانگین سرعت: {avg_spd}\n\n"
        "<b>صف و سرور</b>\n"
        f"• وضعیت صف: {pause_state}\n"
        f"• آپلود: <i>{db.fa_num(c['uploading'])}</i> | صف: <i>{db.fa_num(c['queued'])}</i> | دانلود: <i>{db.fa_num(c['downloading'])}</i> | منتظر تلاش: <i>{db.fa_num(c['failed_upload'])}</i>\n"
        f"• {disk_line}"
    )
    await bot_api_send(chat_id, text, reply_markup=get_admin_panel_keyboard())


def _get_file_location(message):
    media = message.media
    if isinstance(media, MessageMediaDocument):
        doc = media.document
        return (
            InputDocumentFileLocation(
                id=doc.id,
                access_hash=doc.access_hash,
                file_reference=doc.file_reference,
                thumb_size="",
            ),
            doc.dc_id,
        )
    if isinstance(media, MessageMediaPhoto):
        photo = media.photo
        largest = photo.sizes[-1]
        return (
            InputPhotoFileLocation(
                id=photo.id,
                access_hash=photo.access_hash,
                file_reference=photo.file_reference,
                thumb_size=largest.type,
            ),
            photo.dc_id,
        )
    return None, None


async def fast_download(
    message,
    output_path: Path,
    file_size: int,
    cancel_event: asyncio.Event,
    on_progress=None,
) -> Optional[Path]:
    location, dc_id = _get_file_location(message)
    if location is None or file_size <= 0:
        async def _prog(c, t):
            if cancel_event.is_set():
                raise asyncio.CancelledError()
            if on_progress:
                await on_progress(c, t)

        result = await client.download_media(message, file=str(output_path), progress_callback=_prog)
        return Path(result) if result else None

    num_parts = (file_size + CHUNK_SIZE - 1) // CHUNK_SIZE
    bytes_done = [0]
    failed = [False]
    failed_err: List[Optional[Exception]] = [None]
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(output_path), os.O_RDWR | os.O_CREAT | os.O_TRUNC)
    try:
        os.ftruncate(fd, file_size)
    except Exception:
        os.close(fd)
        raise

    senders = []
    actual_connections = min(NUM_CONNECTIONS, max(1, num_parts))
    for _ in range(actual_connections):
        try:
            s = await client._borrow_exported_sender(dc_id)
            if hasattr(s, "is_connected") and not s.is_connected():
                await client._return_exported_sender(s)
                continue
            senders.append(s)
        except Exception:
            break

    if not senders:
        os.close(fd)
        output_path.unlink(missing_ok=True)

        async def _prog_fb(c, t):
            if cancel_event.is_set():
                raise asyncio.CancelledError()
            if on_progress:
                await on_progress(c, t)

        result = await client.download_media(message, file=str(output_path), progress_callback=_prog_fb)
        return Path(result) if result else None

    chunk_queue = deque(range(num_parts))
    loop = asyncio.get_running_loop()

    pending_writes: set = set()
    chunk_retries: Dict[int, int] = {}

    async def connection_worker(sender):
        while True:
            if not chunk_queue or cancel_event.is_set() or failed[0]:
                return
            idx = chunk_queue.popleft()
            offset = idx * CHUNK_SIZE
            try:
                await _dl_flood_guard.wait_turn(cancel_event)
                if cancel_event.is_set() or failed[0]:
                    return
                result = await asyncio.wait_for(
                    sender.send(
                        GetFileRequest(location=location, offset=offset, limit=CHUNK_SIZE, cdn_supported=False)
                    ),
                    timeout=30.0,
                )
                chunk_data = result.bytes
                wf = loop.run_in_executor(None, lambda d=chunk_data, o=offset: os.pwrite(fd, d, o))
                pending_writes.add(wf)
                try:
                    await asyncio.shield(wf)
                finally:
                    pending_writes.discard(wf)
                _dl_flood_guard.on_success()
                bytes_done[0] += len(chunk_data)
                if on_progress:
                    try:
                        await on_progress(bytes_done[0], file_size)
                    except Exception:
                        pass
            except asyncio.CancelledError:
                raise
            except FloodWaitError as e:
                wait_s = max(int(getattr(e, "seconds", 1) or 1), 1)
                _dl_flood_guard.on_flood(wait_s)
                if wait_s <= 30 and not cancel_event.is_set() and not failed[0]:
                    print(
                        f"[Download] Chunk {idx} FloodWait ({wait_s}s); global pause & pacing={_dl_flood_guard.delay:.2f}s",
                        flush=True,
                    )
                    chunk_queue.appendleft(idx)
                    await asyncio.sleep(wait_s + 0.5)
                    continue
                failed[0] = True
                if failed_err[0] is None:
                    failed_err[0] = e
                print(f"[Download] Chunk {idx} FloodWait ({wait_s}s) too long.", flush=True)
                return
            except asyncio.TimeoutError:
                tries = chunk_retries.get(idx, 0) + 1
                chunk_retries[idx] = tries
                if tries <= 3 and not cancel_event.is_set() and not failed[0]:
                    print(f"[Download] Chunk {idx} timeout (retry {tries}/3); re-queuing chunk.", flush=True)
                    chunk_queue.appendleft(idx)
                    await asyncio.sleep(1.0)
                    continue
                failed[0] = True
                if failed_err[0] is None:
                    failed_err[0] = TimeoutError(f"Chunk {idx} timed out after {tries} retries")
                print(f"[Download] Chunk {idx} timed out after {tries} retries.", flush=True)
                return
            except Exception as e:
                failed[0] = True
                if failed_err[0] is None:
                    failed_err[0] = e
                print(f"[Download] Chunk {idx} error: {type(e).__name__}: {e}", flush=True)
                return

    workers = [
        asyncio.create_task(connection_worker(s))
        for s in senders
        for _ in range(REQUESTS_PER_CONNECTION)
    ]
    try:
        pending_w = set(workers)
        while pending_w:
            done_w, pending_w = await asyncio.wait(pending_w, return_when=asyncio.FIRST_COMPLETED)
            for w in done_w:
                try:
                    w.result()
                except asyncio.CancelledError:
                    pass
                except Exception as e:
                    failed[0] = True
                    if failed_err[0] is None:
                        failed_err[0] = e
            if failed[0] or cancel_event.is_set():
                for w in pending_w:
                    w.cancel()
                if pending_w:
                    await asyncio.gather(*pending_w, return_exceptions=True)
                break
    finally:
        if pending_writes:
            await asyncio.gather(*list(pending_writes), return_exceptions=True)
        os.close(fd)
        for s in senders:
            try:
                await client._return_exported_sender(s)
            except Exception:
                pass

    if cancel_event.is_set():
        output_path.unlink(missing_ok=True)
        return None
    if failed[0]:
        output_path.unlink(missing_ok=True)
        if failed_err[0] is not None:
            raise failed_err[0]
        raise RuntimeError("Parallel download failed.")
    if on_progress:
        try:
            await on_progress(file_size, file_size)
        except Exception:
            pass
    return output_path


def _format_queued_text(
    task_id: int,
    display_name: str,
    pos: int,
    total: int,
    file_size: int,
    slice_bytes: int,
    total_parts: int,
    parts_state: Dict[str, str],
    uploads_paused: Optional[bool] = None,
    original_size: int = 0,
    zip_enabled: bool = False,
    wait_eta_sec: float = 0.0,
) -> str:
    pos_line = f"{db.fa_num(pos)} از {db.fa_num(total)}" if total > 1 else "نوبت بعدی"
    lines = [
        "📬 <b>در صف آپلود</b>",
        "",
        f"• کد: <code>#{task_id}</code>",
        f"• فایل: <code>{db.escape_html(display_name)}</code>",
        f"• حجم: {db.format_size_with_compression(file_size, original_size, zip_enabled)}",
        f"• جایگاه: {pos_line}",
    ]
    if wait_eta_sec > 0:
        lines.append(f"• زمان تقریبی انتظار: {db.format_eta_fa(wait_eta_sec)}")
    if total_parts > 1 and slice_bytes > 0:
        sizes: List[int] = []
        rem = file_size
        while rem > 0:
            c = min(slice_bytes, rem)
            sizes.append(c)
            rem -= c
        lines.extend(["", f"• پارت‌ها: {db.fa_num(total_parts)} پارت\n{db.format_part_sizes_summary(sizes)}"])
        done_cnt, _, _ = db.count_parts_state(parts_state, total_parts)
        if done_cnt > 0:
            lines.append(f"• وضعیت: {db.format_parts_strip(parts_state, total_parts)}")
    elif (
        zip_enabled
        and original_size > db.AUTO_SPLIT_THRESHOLD_BYTES
        and file_size < original_size
    ):
        lines.extend(["", "بعد از فشرده‌سازی زیر 99MB شد و یک‌جا ارسال می‌شه."])
    paused = db.are_uploads_paused() if uploads_paused is None else uploads_paused
    if paused:
        lines.extend(["", "صف آپلود موقتاً متوقفه."])
    return "\n".join(lines)


async def progress_display_task(
    task_id: int,
    chat_id: int,
    status_msg_id: int,
    progress_state: Dict[str, int],
    cancel_event: asyncio.Event,
    done_event: asyncio.Event,
    display_name: str,
) -> None:
    start_time = time.time()
    last_sample_time = start_time
    last_bytes = 0
    prev_text = ""
    ema_speed = 0.0
    smooth_remaining = 0.0
    slow_streak = 0
    stall_since: Optional[float] = None
    first_calc = True
    last_wall_tick = start_time

    while not done_event.is_set():
        if db.is_cancel_requested(task_id):
            cancel_event.set()
            return
        if cancel_event.is_set():
            return

        current = progress_state.get("downloaded", 0)
        total = progress_state.get("total", 1) or 1
        now = time.time()
        wall_dt = max(now - last_wall_tick, 0.0)
        last_wall_tick = now

        interval = now - last_sample_time
        if interval >= 0.5:
            inst_speed = max((current - last_bytes) / interval, 0.0)
            last_bytes = current
            last_sample_time = now
            if inst_speed > 0:
                stall_since = None
                if ema_speed <= 0:
                    ema_speed = inst_speed
                else:
                    alpha = 0.20 if inst_speed >= ema_speed else 0.10
                    ema_speed = alpha * inst_speed + (1.0 - alpha) * ema_speed
            elif current > 0:
                if stall_since is None:
                    stall_since = now
                avg_so_far = current / max(now - start_time, 0.1)
                ema_speed = 0.90 * ema_speed + 0.10 * avg_so_far if ema_speed > 0 else avg_so_far

        percent = min((current / total) * 100.0, 100.0)
        if percent >= 100.0:
            time_str = "پایان"
        elif stall_since is not None and (now - stall_since) >= 8.0:
            time_str = "در حال انتظار..."
        elif ema_speed > 0 and current < total:
            remaining_bytes = max(total - current, 0)
            target_eta = remaining_bytes / ema_speed
            if first_calc:
                smooth_remaining = target_eta
                first_calc = False
            else:
                smooth_remaining = max(smooth_remaining - wall_dt, 0.0)
                diff = target_eta - smooth_remaining
                if diff < 0:
                    slow_streak = 0
                    smooth_remaining = max(smooth_remaining + diff * 0.35, 0.0)
                else:
                    deadband = max(smooth_remaining * 0.15, 5.0)
                    if diff > deadband:
                        slow_streak += 1
                        if slow_streak >= 3:
                            max_step = max(smooth_remaining * 0.10, 3.0)
                            smooth_remaining += min(diff * 0.15, max_step)
                    else:
                        slow_streak = 0
            time_str = db.format_eta_fa(max(smooth_remaining, 1.0))
        else:
            time_str = "در حال محاسبه"

        pct_str = f"{percent:.1f}"
        speed_str = db.format_speed(ema_speed) if ema_speed > 0 else "در حال محاسبه"
        text = (
            "📥 <b>در حال دانلود از تلگرام</b>\n\n"
            f"• کد: <code>#{task_id}</code>\n"
            f"• فایل: <code>{db.escape_html(display_name)}</code>\n"
            f"• حجم: {db.format_size(current)} از {db.format_size(total)}\n"
            f"• پیشرفت: {pct_str}%\n\n"
            f"• سرعت: {speed_str}\n"
            f"• باقی‌مانده: {time_str}\n"
            f"<code>{format_progress_bar(percent)}</code>"
        )
        if text != prev_text:
            ok = await bot_api_edit(
                chat_id,
                status_msg_id,
                text,
                reply_markup=get_task_cancel_kb(task_id, "🛑 لغو دانلود"),
            )
            if ok:
                prev_text = text

        await asyncio.sleep(1.5)


async def _stop_monitor(monitor_task: Optional[asyncio.Task]) -> None:
    if monitor_task and not monitor_task.done():
        monitor_task.cancel()
        try:
            await monitor_task
        except asyncio.CancelledError:
            pass


async def _run_single_download(task: Dict[str, Any]) -> None:
    task_id = int(task["id"])
    user_id = int(task["user_id"])
    chat_id = int(task["chat_id"])
    original_msg_id = int(task["original_msg_id"])
    status_msg_id = int(task["status_msg_id"] or 0)
    file_name = task["file_name"]
    file_size = int(task.get("file_size") or 0)
    zip_enabled = bool(task.get("zip_enabled"))
    safe_mode = bool(task.get("safe_mode"))
    zip_password = str(task.get("zip_password") or "") if safe_mode else ""
    split_enabled = bool(task.get("split_enabled"))
    split_part_mb = int(task.get("split_part_mb") or db.DEFAULT_SPLIT_PART_MB)
    requested_slice = int(task.get("split_part_bytes") or 0)

    raw_stored_name = db.make_safe_stored_name(file_name, task_id)
    download_path = DOWNLOAD_DIR / raw_stored_name
    is_already_zip = Path(raw_stored_name).suffix.lower() == ".zip"
    should_zip = (zip_enabled and not is_already_zip) or (safe_mode and not is_already_zip)
    if safe_mode and is_already_zip:
        final_stored_name = f"{Path(raw_stored_name).stem}_safe.zip"
        should_zip = True
    else:
        final_stored_name = f"{Path(raw_stored_name).stem}.zip" if should_zip else raw_stored_name
    final_path = DOWNLOAD_DIR / final_stored_name

    db.set_task_file(task_id, raw_stored_name, str(download_path))

    if not status_msg_id:
        status_msg_id = await bot_api_send(
            chat_id,
            f"📥 در حال آماده‌سازی دانلود...\n🔢 کد: <code>#{task_id}</code>",
            reply_markup=get_task_cancel_kb(task_id, "🛑 لغو دانلود"),
            reply_to_message_id=original_msg_id,
        ) or 0
        if status_msg_id:
            db.set_task_status_msg(task_id, status_msg_id)

    cancel_event = asyncio.Event()
    active_dl_cancel_events[task_id] = cancel_event
    monitor_task: Optional[asyncio.Task] = None
    actual_path: Optional[Path] = None
    download_success = False
    last_error = ""
    source_unavailable = False

    try:
        if not user_has_session(user_id):
            db.mark_task_failed_final(task_id, "session_removed", "User session missing before download", stage="session")
            if status_msg_id:
                await bot_api_edit(
                    chat_id, status_msg_id,
                    "🔐 نشست روبیکا یافت نشد. دانلود متوقف شد؛ دوباره وارد اکانت شوید.",
                    reply_markup=_empty_inline(), important=True,
                )
            return

        if not _has_enough_disk_space(file_size, should_zip, requested_slice):
            db.mark_task_failed_final(task_id, "disk_full", "Insufficient disk space", stage="download")
            if status_msg_id:
                await bot_api_edit(
                    chat_id, status_msg_id,
                    "⚠️ فضای خالی سرور برای دریافت این فایل کافی نیست. کمی بعد دوباره امتحان کنید.",
                    reply_markup=_empty_inline(), important=True,
                )
            await send_error_report("disk", f"#{task_id} ({db.format_size(file_size)})", "Low disk space")
            return

        for attempt in range(1, MAX_DOWNLOAD_RETRIES + 1):
            if cancel_event.is_set() or db.is_cancel_requested(task_id):
                cancel_event.set()
                break

            done_event = asyncio.Event()
            progress_state = {"downloaded": 0, "total": file_size}
            try:
                original_msg = await client.get_messages(chat_id, ids=original_msg_id)
                if not original_msg or not original_msg.media:
                    source_unavailable = True
                    raise RuntimeError("Original message not found or has no media.")

                monitor_task = asyncio.create_task(
                    progress_display_task(
                        task_id=task_id,
                        chat_id=chat_id,
                        status_msg_id=status_msg_id,
                        progress_state=progress_state,
                        cancel_event=cancel_event,
                        done_event=done_event,
                        display_name=raw_stored_name,
                    )
                )

                async def on_progress(c, t):
                    progress_state["downloaded"] = c
                    progress_state["total"] = t or file_size

                result_path = await fast_download(
                    message=original_msg,
                    output_path=download_path,
                    file_size=file_size,
                    cancel_event=cancel_event,
                    on_progress=on_progress,
                )
                done_event.set()
                await _stop_monitor(monitor_task)

                if cancel_event.is_set() or db.is_cancel_requested(task_id):
                    cancel_event.set()
                    break

                if not result_path or not result_path.exists():
                    raise RuntimeError("Download returned no file.")

                actual_path = result_path
                actual_size = actual_path.stat().st_size
                if actual_size == 0:
                    raise RuntimeError("Downloaded file is empty.")
                if file_size > 0 and actual_size < file_size * 0.9:
                    raise RuntimeError(
                        f"Incomplete download ({db.format_size(actual_size)} / {db.format_size(file_size)})."
                    )
                download_success = True
                break

            except asyncio.CancelledError:
                done_event.set()
                cancel_event.set()
                break
            except FileReferenceExpiredError:
                done_event.set()
                last_error = "Telegram file reference expired."
                await _stop_monitor(monitor_task)
                if attempt < MAX_DOWNLOAD_RETRIES:
                    download_path.unlink(missing_ok=True)
                    await asyncio.sleep(1)
                    continue
                break
            except FloodWaitError as e:
                done_event.set()
                wait_s = max(int(getattr(e, "seconds", 1) or 1), 1)
                last_error = f"Telegram FloodWait ({wait_s}s)"
                await _stop_monitor(monitor_task)
                if wait_s <= 30 and attempt < MAX_DOWNLOAD_RETRIES and not cancel_event.is_set():
                    if status_msg_id:
                        await bot_api_edit(
                            chat_id, status_msg_id,
                            "⏳ دانلود به‌زودی ادامه پیدا می‌کند...",
                            reply_markup=get_task_cancel_kb(task_id, "🛑 لغو دانلود"),
                        )
                    await asyncio.sleep(wait_s + 1)
                    continue
                break
            except Exception as e:
                done_event.set()
                last_error = str(e).strip() or type(e).__name__
                await _stop_monitor(monitor_task)
                if source_unavailable or cancel_event.is_set() or db.is_cancel_requested(task_id):
                    break
                if attempt < MAX_DOWNLOAD_RETRIES:
                    if status_msg_id:
                        await bot_api_edit(
                            chat_id, status_msg_id,
                            f"⚠️ دانلود در تلاش {db.fa_num(attempt)} ناموفق بود. در حال تلاش دوباره...",
                            reply_markup=get_task_cancel_kb(task_id, "🛑 لغو دانلود"),
                        )
                    download_path.unlink(missing_ok=True)
                    actual_path = None
                    await asyncio.sleep(2)
                    continue
                break

        if cancel_event.is_set() or db.is_cancel_requested(task_id):
            download_path.unlink(missing_ok=True)
            final_path.unlink(missing_ok=True)
            db.mark_task_cancelled(task_id)
            if status_msg_id:
                await bot_api_edit(
                    chat_id, status_msg_id,
                    f"🛑 <b>دانلود لغو شد و فایل پاک شد</b>\n\n🔢 کد: <code>#{task_id}</code>",
                    reply_markup=_empty_inline(), important=True,
                )
            return

        if download_success and actual_path and actual_path.exists():
            prepared_path = actual_path
            prepared_name = raw_stored_name

            if should_zip:
                if status_msg_id:
                    await bot_api_edit(
                        chat_id, status_msg_id,
                        (
                            "🗜 <b>در حال فشرده‌سازی به ZIP</b>\n\n"
                            f"🔢 کد: <code>#{task_id}</code>\n"
                            f"📄 فایل: <code>{db.escape_html(final_stored_name)}</code>"
                        ),
                        reply_markup=get_task_cancel_kb(task_id, "🛑 لغو"),
                    )
                try:
                    loop = asyncio.get_running_loop()
                    force_split_on = bool(db.get_global_settings().get("force_split_enabled", True))
                    _, total_parts_est, _ = db.compute_split_plan(
                        actual_path.stat().st_size, split_enabled, split_part_mb, force_split=force_split_on
                    )
                    zip_already_encrypted = bool(safe_mode and total_parts_est <= 1 and zip_password)
                    prepared_path = await loop.run_in_executor(
                        None,
                        _create_zip_sync,
                        actual_path,
                        final_path,
                        db.safe_filename(file_name),
                        task_id,
                        zip_password if zip_already_encrypted else "",
                    )
                    prepared_name = final_stored_name
                except InterruptedError:
                    download_path.unlink(missing_ok=True)
                    final_path.unlink(missing_ok=True)
                    db.mark_task_cancelled(task_id)
                    if status_msg_id:
                        await bot_api_edit(
                            chat_id, status_msg_id,
                            f"🛑 <b>عملیات لغو شد و فایل پاک شد</b>\n\n🔢 کد: <code>#{task_id}</code>",
                            reply_markup=_empty_inline(), important=True,
                        )
                    return
                except OSError as e:
                    download_path.unlink(missing_ok=True)
                    final_path.unlink(missing_ok=True)
                    err_txt = (
                        "فضای دیسک سرور هنگام فشرده‌سازی پر شد."
                        if "no space" in str(e).lower()
                        else "فشرده‌سازی فایل به ZIP ناموفق بود."
                    )
                    db.mark_task_failed_final(task_id, "zip_error", str(e), stage="download")
                    if status_msg_id:
                        await bot_api_edit(
                            chat_id, status_msg_id,
                            f"❌ <b>{err_txt}</b>\n\n🔢 کد: <code>#{task_id}</code>",
                            reply_markup=_empty_inline(), important=True,
                        )
                    await send_error_report("zip", f"#{task_id} - {raw_stored_name}", str(e))
                    return
            else:
                zip_already_encrypted = False

            final_size = prepared_path.stat().st_size
            force_split_on = bool(db.get_global_settings().get("force_split_enabled", True))
            slice_bytes, total_parts, _ = db.compute_split_plan(
                final_size, split_enabled, split_part_mb, force_split=force_split_on
            )
            if safe_mode and zip_password and total_parts <= 1 and not zip_already_encrypted:
                enc_name = f"{Path(prepared_name).stem}_safe.zip"
                enc_path = DOWNLOAD_DIR / enc_name
                loop = asyncio.get_running_loop()
                try:
                    enc_out = await loop.run_in_executor(
                        None,
                        _create_zip_sync,
                        prepared_path,
                        enc_path,
                        db.safe_filename(prepared_name),
                        task_id,
                        zip_password,
                    )
                except InterruptedError:
                    download_path.unlink(missing_ok=True)
                    final_path.unlink(missing_ok=True)
                    enc_path.unlink(missing_ok=True)
                    db.mark_task_cancelled(task_id)
                    if status_msg_id:
                        await bot_api_edit(
                            chat_id, status_msg_id,
                            f"🛑 <b>عملیات لغو شد و فایل پاک شد</b>\n\n🔢 کد: <code>#{task_id}</code>",
                            reply_markup=_empty_inline(), important=True,
                        )
                    return
                except OSError as e:
                    download_path.unlink(missing_ok=True)
                    final_path.unlink(missing_ok=True)
                    enc_path.unlink(missing_ok=True)
                    err_txt = (
                        "فضای دیسک سرور هنگام رمزگذاری پر شد."
                        if "no space" in str(e).lower()
                        else "رمزگذاری فایل ناموفق بود."
                    )
                    db.mark_task_failed_final(task_id, "zip_error", str(e), stage="download")
                    if status_msg_id:
                        await bot_api_edit(
                            chat_id, status_msg_id,
                            f"❌ <b>{err_txt}</b>\n\n🔢 کد: <code>#{task_id}</code>",
                            reply_markup=_empty_inline(), important=True,
                        )
                    await send_error_report("zip", f"#{task_id} - {raw_stored_name}", str(e))
                    return
                if prepared_path != enc_out:
                    prepared_path.unlink(missing_ok=True)
                prepared_path = enc_out
                prepared_name = enc_name
                final_size = prepared_path.stat().st_size
                slice_bytes, total_parts, _ = db.compute_split_plan(
                    final_size, split_enabled, split_part_mb, force_split=force_split_on
                )

            pos = db.mark_task_queued(
                task_id=task_id,
                stored_name=prepared_name,
                file_path=str(prepared_path),
                file_size=final_size,
                split_part_bytes=slice_bytes,
                total_parts=total_parts,
            )
            if pos is None:
                prepared_path.unlink(missing_ok=True)
                if status_msg_id:
                    await bot_api_edit(
                        chat_id, status_msg_id,
                        f"🛑 <b>عملیات لغو شد و فایل پاک شد</b>\n\n🔢 کد: <code>#{task_id}</code>",
                        reply_markup=_empty_inline(), important=True,
                    )
                return

            _, total_q = db.get_queue_position(task_id)
            p_state = db.make_initial_parts_state(total_parts)
            q_text = _format_queued_text(
                task_id, prepared_name, pos, total_q,
                final_size, slice_bytes, total_parts, p_state,
                original_size=file_size, zip_enabled=should_zip,
            )
            _last_queue_texts[task_id] = q_text
            if status_msg_id:
                await bot_api_edit(
                    chat_id, status_msg_id, q_text,
                    reply_markup=get_task_cancel_kb(task_id, "🛑 لغو از صف"),
                    important=True,
                )
            return

        download_path.unlink(missing_ok=True)
        final_path.unlink(missing_ok=True)
        err_msg = last_error or "Unknown download error"
        err_code = "source_deleted" if source_unavailable else "download_error"
        db.mark_task_failed_final(task_id, err_code, err_msg, stage="download")
        if source_unavailable:
            user_err = "فایل مربوطه دیگر در دسترس نیست. احتمالاً پیام اصلی حذف شده است؛ لطفاً دوباره فایل را بفرستید."
        elif "floodwait" in err_msg.lower():
            user_err = "تلگرام موقتاً دانلود را محدود کرده است. کمی بعد دوباره امتحان کنید."
        else:
            user_err = "دانلود فایل از تلگرام انجام نشد. دوباره امتحان کنید."
        if status_msg_id:
            await bot_api_edit(
                chat_id, status_msg_id,
                f"❌ <b>دانلود انجام نشد</b>\n\n🔢 کد: <code>#{task_id}</code>\n{user_err}",
                reply_markup=_empty_inline(), important=True,
            )
        if not source_unavailable:
            await send_error_report("download", f"#{task_id} - {raw_stored_name}", err_msg)

    except Exception as e:
        download_path.unlink(missing_ok=True)
        final_path.unlink(missing_ok=True)
        db.mark_task_failed_final(task_id, "download_exception", str(e), stage="download")
        if status_msg_id:
            await bot_api_edit(
                chat_id, status_msg_id,
                f"❌ <b>خطا در دانلود یا آماده‌سازی</b>\n\n🔢 کد: <code>#{task_id}</code>\nدوباره فایل را بفرستید.",
                reply_markup=_empty_inline(), important=True,
            )
        await send_error_report("download", f"#{task_id} - {raw_stored_name}", str(e))
    finally:
        if monitor_task and not monitor_task.done():
            monitor_task.cancel()
            try:
                await monitor_task
            except asyncio.CancelledError:
                pass
        active_dl_cancel_events.pop(task_id, None)


async def _user_download_loop(user_id: int) -> None:
    try:
        while True:
            task = db.claim_next_download_for_user(user_id)
            if not task:
                return
            await _run_single_download(task)
    finally:
        user_dl_workers.pop(user_id, None)


def _ensure_user_download_worker(user_id: int) -> None:
    existing = user_dl_workers.get(user_id)
    if existing and not existing.done():
        return
    user_dl_workers[user_id] = asyncio.create_task(_user_download_loop(user_id))


async def _start_or_prompt_replace(
    user_id: int,
    chat_id: int,
    original_msg_id: int,
    status_msg_id: int,
    file_info: Dict[str, Any],
    replace_existing: bool = False,
) -> None:
    if not user_has_session(user_id):
        await bot_api_edit(
            chat_id, status_msg_id,
            "🔐 برای ارسال فایل ابتدا باید اکانت روبیکا را متصل کنید.",
            reply_markup=get_account_kb_none(),
        )
        return

    file_size = int(file_info.get("file_size") or 0)
    zip_on = bool(file_info.get("zip_enabled", False))
    safe_on = bool(file_info.get("safe_mode", False))
    zip_pw = (str(file_info.get("zip_password") or "").strip() or _generate_zip_password()) if safe_on else ""
    split_on = bool(file_info.get("split_enabled", False))
    part_mb = int(file_info.get("split_part_mb") or db.DEFAULT_SPLIT_PART_MB)
    force_split_on = bool(db.get_global_settings().get("force_split_enabled", True))
    slice_bytes, total_parts, _ = db.compute_split_plan(file_size, split_on, part_mb, force_split=force_split_on)

    new_task_id, other_task = db.create_or_replace_task(
        user_id=user_id,
        chat_id=chat_id,
        original_msg_id=original_msg_id,
        file_name=file_info.get("file_name", "file"),
        caption=file_info.get("caption", ""),
        file_size=file_size,
        user_session=get_user_session_name(user_id),
        zip_enabled=zip_on,
        split_enabled=split_on,
        split_part_mb=part_mb,
        split_part_bytes=slice_bytes,
        total_parts=total_parts,
        status_msg_id=status_msg_id,
        replace_existing=replace_existing,
        safe_mode=safe_on,
        zip_password=zip_pw,
    )

    if new_task_id is None and other_task is not None:
        file_info["created_at"] = time.time()
        pending_files[(chat_id, original_msg_id)] = file_info
        old_name = other_task.get("stored_name") or other_task.get("file_name") or "file"
        old_status = _status_label_fa(
            other_task["status"],
            other_task.get("queue_pos", 0),
            other_task.get("total_queued", 0),
        )
        await bot_api_edit(
            chat_id, status_msg_id,
            (
                "⚠️ <b>فقط یک فایل از شما می‌تواند روی سرور باشد</b>\n\n"
                f"📄 فایل فعلی: <code>#{other_task['id']}</code> (<code>{db.escape_html(old_name)}</code>)\n"
                f"📍 وضعیت: {old_status}\n\n"
                "می‌خواهید فایل قبلی پاک شود و فایل جدید دانلود شود؟"
            ),
            reply_markup=get_replace_confirm_kb(original_msg_id),
        )
        return

    if other_task is not None:
        old_id = int(other_task["id"])
        old_status = other_task["status"]
        _last_queue_texts.pop(old_id, None)
        ev = active_dl_cancel_events.get(old_id)
        if ev:
            ev.set()
        if old_status != "uploading":
            _remove_file_quiet(other_task.get("file_path"))
        old_msg_id = int(other_task.get("status_msg_id") or 0)
        if old_msg_id and old_msg_id != status_msg_id:
            await bot_api_edit(
                chat_id, old_msg_id,
                f"🗑 <b>فایل جایگزین و پاک شد</b>\n\n🔢 کد: <code>#{old_id}</code>",
                reply_markup=_empty_inline(),
            )

    stored_name = db.make_safe_stored_name(file_info.get("file_name", "file"), new_task_id)
    await bot_api_edit(
        chat_id, status_msg_id,
        (
            "📥 <b>در حال شروع دانلود</b>\n\n"
            f"🔢 کد: <code>#{new_task_id}</code>\n"
            f"📄 فایل: <code>{db.escape_html(stored_name)}</code>"
        ),
        reply_markup=get_task_cancel_kb(new_task_id, "🛑 لغو"),
    )
    _ensure_user_download_worker(user_id)


async def queue_position_monitor() -> None:
    while True:
        try:
            all_active = db.get_all_active_tasks()
            uploading_tasks = [t for t in all_active if t["status"] == "uploading"]
            queued_tasks = [t for t in all_active if t["status"] == "queued"]
            if queued_tasks:
                oldest_q = min(float(t.get("queued_at") or t.get("created_at") or 0.0) for t in queued_tasks)
                queued_tasks.sort(
                    key=lambda t: (
                        0 if (float(t.get("queued_at") or t.get("created_at") or 0.0) - oldest_q) <= 300.0 else 1,
                        float(t.get("last_part_at") or 0.0)
                        if (float(t.get("queued_at") or t.get("created_at") or 0.0) - oldest_q) <= 300.0
                        else 0.0,
                        float(t.get("queued_at") or t.get("created_at") or 0.0),
                        int(t["id"]),
                    )
                )
            uploads_paused = db.are_uploads_paused()
            avg_ul_speed = db.get_avg_upload_speed()
            total_queued = len(queued_tasks)

            ahead_bytes = 0
            ahead_parts = 0
            for ut in uploading_tasks:
                rb, rp = db.get_remaining_bytes_for_task(ut)
                ahead_bytes += rb
                ahead_parts += rp

            active_ids = set()
            for pos, t in enumerate(queued_tasks, start=1):
                tid = int(t["id"])
                active_ids.add(tid)
                chat_id = int(t.get("chat_id") or 0)
                status_msg_id = int(t.get("status_msg_id") or 0)
                if not chat_id or not status_msg_id or t.get("cancel_requested"):
                    continue
                nm = t.get("stored_name") or t.get("file_name") or "file"
                total_parts = max(int(t.get("total_parts") or 1), 1)
                p_state = db.parse_parts_state(
                    t.get("parts_state_json"), total_parts, int(t.get("uploaded_parts") or 0)
                )
                wait_eta = (
                    db.estimate_upload_seconds(ahead_bytes, ahead_parts, avg_ul_speed, inter_part_delay_sec=5.0)
                    if (ahead_parts > 0 and avg_ul_speed > 0)
                    else (ahead_parts * 15.0 if ahead_parts > 0 else 0.0)
                )
                text = _format_queued_text(
                    tid, nm, pos, total_queued,
                    int(t.get("file_size") or 0),
                    int(t.get("split_part_bytes") or 0),
                    total_parts, p_state,
                    uploads_paused=uploads_paused,
                    original_size=int(t.get("original_size") or 0),
                    zip_enabled=bool(t.get("zip_enabled")),
                    wait_eta_sec=wait_eta,
                )
                if _last_queue_texts.get(tid) != text:
                    ok = await bot_api_edit(
                        chat_id, status_msg_id, text,
                        reply_markup=get_task_cancel_kb(tid, "🛑 لغو از صف"),
                    )
                    if ok:
                        _last_queue_texts[tid] = text
                rb, rp = db.get_remaining_bytes_for_task(t)
                ahead_bytes += rb
                ahead_parts += rp

            for tid in list(_last_queue_texts.keys()):
                if tid not in active_ids:
                    _last_queue_texts.pop(tid, None)
        except Exception as e:
            print(f"[queue_position_monitor] Exception: {e}", flush=True)
        await asyncio.sleep(2.0)


async def state_cleanup_task() -> None:
    while True:
        await asyncio.sleep(60.0)
        now = time.time()
        try:
            for msg_id in [k for k, v in pending_files.items() if now - v.get("created_at", now) > STATE_TTL_SECONDS]:
                pending_files.pop(msg_id, None)

            for gid in [k for k, ts in grouped_replied.items() if now - ts > 60]:
                grouped_replied.pop(gid, None)

            for uid in [k for k, v in edit_state.items() if now - v.get("created_at", now) > STATE_TTL_SECONDS]:
                edit_state.pop(uid, None)

            for uid in [k for k, v in admin_input_state.items() if now - v.get("created_at", now) > STATE_TTL_SECONDS]:
                admin_input_state.pop(uid, None)

            for uid in [k for k, v in broadcast_state.items() if now - v.get("created_at", now) > STATE_TTL_SECONDS]:
                broadcast_state.pop(uid, None)

            expired_logins = [
                uid for uid, st in login_state.items()
                if now - st.get("created_at", now) > STATE_TTL_SECONDS
            ]
            for uid in expired_logins:
                st = login_state.pop(uid, None) or {}
                rub_c = st.get("rubika_client")
                if rub_c:
                    try:
                        await rub_c.disconnect()
                    except Exception:
                        pass
                _cleanup_incomplete_session(uid)
                chat_id = int(st.get("chat_id") or 0)
                if chat_id:
                    await bot_api_send(
                        chat_id,
                        "⏱ زمان ورود به اکانت روبیکا به پایان رسید. هر وقت خواستید از «➕ ثبت اکانت روبیکا» دوباره شروع کنید.",
                        reply_markup=get_main_keyboard(is_admin_user(uid), has_session=user_has_session(uid)),
                    )
                print(f"[TTL] Cleaned expired login state for user {uid}.", flush=True)
        except Exception as e:
            print(f"[state_cleanup_task] Exception: {e}", flush=True)


async def _cancel_active_step(chat_id: int, user_id: int) -> bool:
    if user_id in login_state:
        await _abort_login_if_active(user_id)
        await bot_api_send(chat_id, "🛑 ورود به اکانت لغو شد.", reply_markup=_remove_reply_kb())
        await show_account_management(chat_id, user_id)
        return True
    if user_id in edit_state:
        est = edit_state.pop(user_id)
        label = "تنظیم رمز فایل" if est.get("mode") == "password" else "تغییر نام فایل"
        await bot_api_send(chat_id, f"🛑 {label} لغو شد.", reply_markup=_remove_reply_kb())
        pk = (est["chat_id"], est["msg_id"])
        info = pending_files.get(pk)
        if info and int(info.get("user_id") or 0) == int(user_id):
            is_zip = Path(info["file_name"]).suffix.lower() == ".zip"
            await bot_api_send(
                chat_id,
                _build_send_confirm_text(info),
                reply_markup=get_send_confirm_kb(
                    est["msg_id"], int(info["file_size"]),
                    info["zip_enabled"], info["split_enabled"], int(info["split_part_mb"]), is_zip,
                    safe_mode=bool(info.get("safe_mode", False)),
                ),
            )
        else:
            has_sess = user_has_session(user_id)
            await bot_api_send(
                chat_id,
                _main_menu_text(has_sess),
                reply_markup=get_main_keyboard(is_admin_user(user_id), has_session=has_sess),
                disable_preview=True,
            )
        return True
    if user_id in admin_input_state:
        ast_data = admin_input_state.pop(user_id)
        mode = ast_data.get("mode")
        if mode == "add_admin":
            await bot_api_send(chat_id, "🛑 افزودن ادمین لغو شد.", reply_markup=get_admin_panel_keyboard())
            await show_admin_admins(chat_id)
        elif mode in ("add_channel_title", "add_channel_ref"):
            await bot_api_send(chat_id, "🛑 افزودن کانال لغو شد.", reply_markup=get_admin_panel_keyboard())
            await show_admin_force_join(chat_id)
        elif mode == "broadcast_msg":
            broadcast_state.pop(user_id, None)
            await bot_api_send(chat_id, "🛑 ارسال همگانی لغو شد.", reply_markup=get_admin_panel_keyboard())
            await show_admin_broadcast_menu(chat_id)
        elif mode in ("set_max_file", "set_quota"):
            await bot_api_send(chat_id, "🛑 تنظیم مقدار لغو شد.", reply_markup=get_admin_panel_keyboard())
            await show_admin_settings(chat_id, section="limits")
        elif mode == "dm_user":
            await bot_api_send(chat_id, "🛑 ارسال پیام به کاربر لغو شد.", reply_markup=get_admin_panel_keyboard())
            await show_admin_user_detail(chat_id, int(ast_data["target_uid"]), back_page=int(ast_data.get("back_page") or 0))
        else:
            await bot_api_send(chat_id, "🛑 عملیات لغو شد.", reply_markup=get_admin_panel_keyboard())
        return True
    return False


async def _abort_login_if_active(user_id: int) -> None:
    st = login_state.pop(user_id, None)
    if st:
        rub_c = st.get("rubika_client")
        if rub_c:
            try:
                await rub_c.disconnect()
            except Exception:
                pass
        _cleanup_incomplete_session(user_id)


async def handle_login_phone_input(event) -> None:
    user_id = event.sender_id
    text = (event.text or "").strip()
    state = login_state.get(user_id, {})
    from_contact = state.get("from_contact", False)
    phone = normalize_phone(text)
    if not phone:
        await bot_api_send(
            event.chat_id,
            "⚠️ این شماره معتبر نیست. یه شماره‌ی موبایل ایرانی درست بفرست:",
            reply_markup=get_add_account_kb(),
        )
        return
    login_state[user_id]["phone"] = phone
    login_state[user_id]["state"] = "phone_confirm"
    login_state[user_id]["created_at"] = time.time()
    if from_contact:
        await _proceed_send_otp(event.chat_id, user_id, phone)
        return
    await bot_api_send(
        event.chat_id,
        f"📱 شماره‌ای که زدی: <code>+{phone}</code>\n\nاین شماره درسته؟",
        reply_markup=get_phone_confirm_kb(),
    )


async def _proceed_send_otp(chat_id: int, user_id: int, phone: str) -> None:
    login_state[user_id]["state"] = "otp"
    login_state[user_id]["otp_attempts"] = 0
    login_state[user_id]["created_at"] = time.time()
    status_msg_id = await bot_api_send(chat_id, "⏳ در حال ارسال کد تأیید از روبیکا...")
    try:
        from rubpy import Client as RubikaClient
        from rubpy.crypto import Crypto

        rub = RubikaClient(name=get_user_session_name(user_id), timeout=20)
        await rub.connect()
        send_result = await rub.send_code(phone_number=phone, send_type="SMS")

        if getattr(send_result, "status", "") == "SendPassKey":
            hint = db.escape_html(getattr(send_result, "hint_pass_key", ""))
            login_state[user_id]["rubika_client"] = rub
            login_state[user_id]["send_result"] = send_result
            login_state[user_id]["state"] = "passkey"
            login_state[user_id]["passkey_attempts"] = 0
            login_state[user_id]["created_at"] = time.time()
            hint_line = f"\nراهنما: <code>{hint}</code>" if hint else ""
            if status_msg_id:
                await bot_api_edit(
                    chat_id, status_msg_id,
                    f"🔐 این اکانت رمز دومرحله‌ای روبیکا داره.{hint_line}\n\nلطفاً رمز رو وارد کن:",
                    reply_markup=_empty_inline(),
                )
            await bot_api_send(chat_id, "اگه منصرف شدی روی «انصراف» بزن.", reply_markup=get_login_cancel_kb())
            return

        public_key, private_key = Crypto.create_keys()
        login_state[user_id]["rubika_client"] = rub
        login_state[user_id]["phone_code_hash"] = getattr(send_result, "phone_code_hash", "")
        login_state[user_id]["public_key"] = public_key
        login_state[user_id]["private_key"] = private_key

        if status_msg_id:
            await bot_api_edit(
                chat_id, status_msg_id,
                f"✅ کد تأیید به <code>+{phone}</code> ارسال شد.\n\nکد ۶ رقمی رو وارد کن:",
                reply_markup=_empty_inline(),
            )
        await bot_api_send(chat_id, "کد فقط ۶ رقم عددیه.", reply_markup=get_login_cancel_kb())
    except Exception as e:
        print(f"[Login] send_code failed for {user_id}: {e}", flush=True)
        login_state.pop(user_id, None)
        _cleanup_incomplete_session(user_id)
        if status_msg_id:
            await bot_api_edit(
                chat_id, status_msg_id,
                "❌ کد تأیید ارسال نشد. یکم بعد دوباره امتحان کن.",
                reply_markup=_empty_inline(),
            )
        await bot_api_send(chat_id, "↩️ به منوی اصلی برگشتید.", reply_markup=get_main_keyboard(is_admin_user(user_id), has_session=user_has_session(user_id)))


async def handle_login_passkey_input(event) -> None:
    from rubpy.crypto import Crypto

    user_id = event.sender_id
    text = (event.text or "").strip()
    state = login_state.get(user_id, {})
    rub = state.get("rubika_client")
    phone = state.get("phone", "")
    if not rub:
        login_state.pop(user_id, None)
        return
    status_msg_id = await bot_api_send(event.chat_id, "⏳ در حال بررسی رمز...")
    try:
        send_result = await rub.send_code(phone_number=phone, pass_key=text)
        if getattr(send_result, "status", "") != "OK":
            attempts = int(state.get("passkey_attempts", 0)) + 1
            login_state[user_id]["passkey_attempts"] = attempts
            login_state[user_id]["created_at"] = time.time()
            if attempts >= 3:
                try:
                    await rub.disconnect()
                except Exception:
                    pass
                login_state.pop(user_id, None)
                _cleanup_incomplete_session(user_id)
                if status_msg_id:
                    await bot_api_edit(
                        event.chat_id, status_msg_id,
                        "❌ سه بار رمز اشتباه وارد شد. دوباره از «➕ ثبت اکانت روبیکا» شروع کنید.",
                        reply_markup=_empty_inline(),
                    )
                await bot_api_send(
                    event.chat_id, "↩️ به منوی اصلی برگشتید.",
                    reply_markup=get_main_keyboard(is_admin_user(user_id), has_session=user_has_session(user_id)),
                )
                return
            remaining = 3 - attempts
            hint = db.escape_html(getattr(send_result, "hint_pass_key", ""))
            hint_line = f"\nراهنما: <code>{hint}</code>" if hint else ""
            if status_msg_id:
                await bot_api_edit(
                    event.chat_id, status_msg_id,
                    f"❌ رمز اشتباه است.{hint_line}\n{db.fa_num(remaining)} تلاش باقی مانده؛ دوباره وارد کنید:",
                    reply_markup=_empty_inline(),
                )
            return
        public_key, private_key = Crypto.create_keys()
        login_state[user_id]["phone_code_hash"] = getattr(send_result, "phone_code_hash", "")
        login_state[user_id]["public_key"] = public_key
        login_state[user_id]["private_key"] = private_key
        login_state[user_id]["state"] = "otp"
        login_state[user_id]["created_at"] = time.time()
        if status_msg_id:
            await bot_api_edit(
                event.chat_id, status_msg_id,
                "✅ کد تأیید ارسال شد. کد ۶ رقمی را وارد کنید:",
                reply_markup=_empty_inline(),
            )
    except Exception as e:
        print(f"[Login] passkey failed for {user_id}: {e}", flush=True)
        try:
            await rub.disconnect()
        except Exception:
            pass
        login_state.pop(user_id, None)
        _cleanup_incomplete_session(user_id)
        if status_msg_id:
            await bot_api_edit(
                event.chat_id, status_msg_id,
                "❌ بررسی رمز انجام نشد. دوباره از «➕ ثبت اکانت روبیکا» شروع کنید.",
                reply_markup=_empty_inline(),
            )
        await bot_api_send(event.chat_id, "↩️ به منوی اصلی برگشتید.", reply_markup=get_main_keyboard(is_admin_user(user_id), has_session=user_has_session(user_id)))


async def handle_login_otp_input(event) -> None:
    from Crypto.PublicKey import RSA
    from Crypto.Signature import pkcs1_15
    from rubpy.crypto import Crypto

    user_id = event.sender_id
    text = db.to_ascii_digits(event.text or "").strip().replace(" ", "").replace("-", "")
    state = login_state.get(user_id, {})
    if not text.isascii() or not text.isdigit() or len(text) != 6:
        await bot_api_send(
            event.chat_id,
            "⚠️ کد باید دقیقاً ۶ رقم باشد. دوباره وارد کنید:",
            reply_markup=get_login_cancel_kb(),
        )
        return

    phone = state.get("phone", "")
    phone_code_hash = state.get("phone_code_hash", "")
    public_key = state.get("public_key", "")
    private_key = state.get("private_key", "")
    rub = state.get("rubika_client")
    attempts = int(state.get("otp_attempts", 0))
    if not rub or not phone_code_hash:
        login_state.pop(user_id, None)
        await bot_api_send(
            event.chat_id,
            "⏱ زمان ورود تمام شده است. دوباره از «➕ ثبت اکانت روبیکا» شروع کنید.",
            reply_markup=get_main_keyboard(is_admin_user(user_id), has_session=user_has_session(user_id)),
        )
        return

    status_msg_id = await bot_api_send(event.chat_id, "⏳ در حال تأیید کد...")
    try:
        sign_result = await rub.sign_in(
            phone_code=text,
            phone_number=phone,
            phone_code_hash=phone_code_hash,
            public_key=public_key,
        )
        if getattr(sign_result, "status", "") != "OK":
            raise RuntimeError(f"Invalid sign_in status: {getattr(sign_result, 'status', '?')}")

        auth = Crypto.decrypt_RSA_OAEP(private_key, sign_result.auth)
        rub.key = Crypto.passphrase(auth)
        rub.auth = auth
        rub.decode_auth = Crypto.decode_auth(auth)
        rub.import_key = pkcs1_15.new(RSA.import_key(private_key.encode()))
        try:
            user_guid = sign_result.user.user_guid
        except Exception:
            user_guid = ""
        try:
            user_phone = sign_result.user.phone
        except Exception:
            user_phone = phone

        rub.session.insert(
            auth=auth,
            guid=user_guid,
            user_agent=rub.user_agent,
            phone_number=user_phone,
            private_key=private_key,
        )
        await rub.register_device(device_model="Enteqal")
        await rub.disconnect()
        login_state.pop(user_id, None)

        name = "اکانت روبیکا"
        try:
            first = sign_result.user.first_name or ""
            last = sign_result.user.last_name or ""
            name = f"{first} {last}".strip() or name
        except Exception:
            pass
        db.update_user_rubika_profile(user_id, name, user_phone)

        if status_msg_id:
            await bot_api_edit(
                event.chat_id, status_msg_id,
                f"✅ ورود انجام شد. اکانت «{db.escape_html(name)}» متصل است.",
                reply_markup=_empty_inline(),
            )
        await bot_api_send(
            event.chat_id, "🚀 همه‌چی آماده است! فایلت رو بفرست یا فوروارد کن تا برات به سیو مسیج روبیکا ارسال کنم.",
            reply_markup=get_main_keyboard(is_admin_user(user_id), has_session=True),
        )

    except Exception as e:
        print(f"[Login] sign_in error for {user_id}: {e}", flush=True)
        attempts += 1
        if user_id in login_state:
            login_state[user_id]["otp_attempts"] = attempts
            login_state[user_id]["created_at"] = time.time()
        err_str = str(e)
        wrong_code_keywords = ("InvalidPhoneCode", "CodeIsInvalid", "CodeExpired", "InvalidCode", "invalid")
        is_wrong_code = any(k.lower() in err_str.lower() for k in wrong_code_keywords)
        if is_wrong_code and attempts < 3:
            remaining = 3 - attempts
            if status_msg_id:
                await bot_api_edit(
                    event.chat_id, status_msg_id,
                    f"❌ کد اشتباه است. {db.fa_num(remaining)} تلاش باقی مانده؛ دوباره وارد کنید:",
                    reply_markup=_empty_inline(),
                )
        else:
            try:
                await rub.disconnect()
            except Exception:
                pass
            login_state.pop(user_id, None)
            _cleanup_incomplete_session(user_id)
            msg = (
                "❌ سه بار کد اشتباه وارد شد. دوباره از «➕ ثبت اکانت روبیکا» شروع کنید."
                if attempts >= 3
                else "❌ تأیید کد انجام نشد. دوباره از «➕ ثبت اکانت روبیکا» شروع کنید."
            )
            if status_msg_id:
                await bot_api_edit(event.chat_id, status_msg_id, msg, reply_markup=_empty_inline())
            await bot_api_send(
                event.chat_id, "↩️ به منوی اصلی برگشتید.",
                reply_markup=get_main_keyboard(is_admin_user(user_id), has_session=user_has_session(user_id)),
            )


def _is_bot_enabled() -> bool:
    return bool(db.get_global_settings().get("bot_enabled", True))


_BOT_OFF_TEXT = (
    "🔧 <b>ربات فعلاً خاموش است</b>\n\n"
    "سرویس‌ها موقتاً برای به‌روزرسانی یا نگهداری متوقف شده‌اند.\n"
    "لطفاً کمی بعد دوباره امتحان کن."
)


@client.on(events.NewMessage(pattern=r"^/start$"))
async def start_handler(event: events.NewMessage.Event):
    if event.out:
        return
    user_id = event.sender_id
    try:
        await _touch_event_user(event)
        await _abort_login_if_active(user_id)
        edit_state.pop(user_id, None)
        admin_input_state.pop(user_id, None)
        broadcast_state.pop(user_id, None)

        if not is_admin_user(user_id) and not _is_bot_enabled():
            await bot_api_send(event.chat_id, _BOT_OFF_TEXT)
            return

        if not is_admin_user(user_id) and db.is_user_banned(user_id):
            await bot_api_send(event.chat_id, "🚫 دسترسی شما به این ربات مسدود شده است.")
            return

        missing_ch = await check_force_join_missing(user_id)
        if missing_ch:
            if is_admin_user(user_id):
                await bot_api_send(event.chat_id, "🏠", reply_markup=_remove_reply_kb())
            await send_force_join_prompt(event.chat_id, missing_ch)
            return

        if is_admin_user(user_id):
            await bot_api_send(event.chat_id, "🏠", reply_markup=_remove_reply_kb())
        has_sess = user_has_session(user_id)
        await bot_api_send(
            event.chat_id,
            _main_menu_text(has_sess),
            reply_markup=get_main_keyboard(is_admin_user(user_id), has_session=has_sess),
            disable_preview=True,
        )
    except Exception as e:
        print(f"[start_handler] Error for {user_id}: {e}", flush=True)
        await bot_api_send(event.chat_id, "⚠️ خطایی در اجرای دستور رخ داد. لطفاً دوباره /start را بزنید.")
        await send_error_report("start_handler", f"user={user_id}", str(e))


@client.on(events.NewMessage(func=lambda e: e.is_private and (e.text or "").startswith("/") and (e.text or "").strip() != "/start"))
async def unknown_command_handler(event: events.NewMessage.Event):
    if event.out:
        return
    user_id = event.sender_id
    try:
        if not is_admin_user(user_id) and not _is_bot_enabled():
            await bot_api_send(event.chat_id, _BOT_OFF_TEXT)
            return
        if not is_admin_user(user_id) and db.is_user_banned(user_id):
            await bot_api_send(event.chat_id, "🚫 دسترسی شما به این ربات مسدود شده است.")
            return
        cmd = (event.text or "").strip().split()[0].lower().split("@", 1)[0]
        if cmd == "/help":
            await bot_api_send(
                event.chat_id,
                (
                    "ℹ️ <b>راهنمای استفاده</b>\n\n"
                    "• اول از «➕ ثبت اکانت روبیکا» وارد اکانت خودت شو.\n"
                    "• بعد هر فایل، عکس، ویدیو یا صدایی رو بفرست یا فوروارد کن تا مستقیم بره توی سیو مسیج روبیکات.\n"
                    "• دستورهای سریع: /start ، /account ، /file ، /cancel ، /help"
                ),
                reply_markup=get_main_keyboard(is_admin_user(user_id), has_session=user_has_session(user_id)),
            )
            return
        if cmd == "/account":
            await _abort_login_if_active(user_id)
            await show_account_management(event.chat_id, user_id)
            return
        if cmd == "/file":
            await _abort_login_if_active(user_id)
            await show_my_files(event.chat_id, user_id)
            return
        if cmd == "/admin" and is_admin_user(user_id):
            await _abort_login_if_active(user_id)
            await show_admin_panel(event.chat_id)
            return
        if cmd == "/cancel" and (user_id in login_state or user_id in edit_state or user_id in admin_input_state):
            await _cancel_active_step(event.chat_id, user_id)
            return
        await bot_api_send(
            event.chat_id,
            "ℹ️ این دستور رو نمی‌شناسم. از دکمه‌های منو استفاده کن یا /help رو بزن.",
            reply_markup=get_main_keyboard(is_admin_user(user_id), has_session=user_has_session(user_id)),
        )
    except Exception as e:
        print(f"[unknown_command_handler] Error for {user_id}: {e}", flush=True)


@client.on(events.NewMessage(func=lambda e: e.is_private and bool(e.contact)))
async def contact_handler(event: events.NewMessage.Event):
    if event.out:
        return
    user_id = event.sender_id
    try:
        if not is_admin_user(user_id) and db.is_user_banned(user_id):
            return
        state = login_state.get(user_id, {})
        if state.get("state") != "phone":
            await bot_api_send(
                event.chat_id,
                "ℹ️ برای اتصال اکانت روبیکا، اول از منو روی «➕ ثبت اکانت روبیکا» بزن.",
                reply_markup=get_main_keyboard(is_admin_user(user_id), has_session=user_has_session(user_id)),
            )
            return
        contact = event.message.contact
        phone = contact.phone_number if contact else ""
        normalized = normalize_phone(phone) if phone else None
        if not normalized:
            await bot_api_send(
                event.chat_id,
                "⚠️ شماره‌ی دریافت‌شده معتبر نیست. لطفاً دستی وارد کنید:",
                reply_markup=get_add_account_kb(),
            )
            return
        login_state[user_id]["phone"] = normalized
        login_state[user_id]["from_contact"] = True
        await _proceed_send_otp(event.chat_id, user_id, normalized)
    except Exception as e:
        print(f"[contact_handler] Error for {user_id}: {e}", flush=True)
        await bot_api_send(event.chat_id, "⚠️ خطایی در پردازش شماره رخ داد. دوباره امتحان کنید.")
        await send_error_report("contact_handler", f"user={user_id}", str(e))


@client.on(events.NewMessage(func=lambda e: e.is_private and bool(e.media) and not bool(e.contact) and not isinstance(e.media, MessageMediaWebPage)))
async def media_handler(event: events.NewMessage.Event):
    if event.out:
        return
    user_id = event.sender_id
    await _touch_event_user(event)

    if not is_admin_user(user_id) and not _is_bot_enabled():
        await bot_api_send(event.chat_id, _BOT_OFF_TEXT, reply_to_message_id=event.message.id)
        return

    if not is_admin_user(user_id) and db.is_user_banned(user_id):
        await bot_api_send(
            event.chat_id,
            "🚫 دسترسی شما به این ربات مسدود شده است.",
            reply_to_message_id=event.message.id,
        )
        return

    if is_admin_user(user_id) and user_id in admin_input_state and admin_input_state[user_id].get("mode") == "dm_user":
        ast_data = admin_input_state.pop(user_id)
        t_uid = int(ast_data["target_uid"])
        back_page = int(ast_data.get("back_page") or 0)
        ok, err_kind, _ = await bot_api_copy_or_forward(t_uid, event.chat_id, event.message.id, mode="copy")
        if ok:
            msg_res = f"✅ پیام به کاربر <code>{t_uid}</code> ارسال شد."
        elif err_kind == "blocked":
            msg_res = f"⚠️ کاربر <code>{t_uid}</code> ربات را مسدود یا حذف کرده است."
        else:
            msg_res = f"❌ ارسال پیام به کاربر <code>{t_uid}</code> ناموفق بود."
        await bot_api_send(event.chat_id, msg_res, reply_markup=get_admin_panel_keyboard())
        await show_admin_user_detail(event.chat_id, t_uid, back_page=back_page)
        return

    if is_admin_user(user_id) and user_id in admin_input_state and admin_input_state[user_id].get("mode") == "broadcast_msg":
        bc_st = admin_input_state.pop(user_id)
        bc_mode = bc_st.get("bc_mode", "copy")
        total = len(db.get_broadcast_user_ids())
        broadcast_state[user_id] = {
            "from_chat_id": event.chat_id,
            "msg_id": event.message.id,
            "mode": bc_mode,
            "created_at": time.time(),
        }
        await bot_api_send(event.chat_id, "پیش‌نمایش پیام:", reply_markup=get_admin_panel_keyboard())
        await bot_api_copy_or_forward(event.chat_id, event.chat_id, event.message.id, mode=bc_mode)
        mode_fa = "فوروارد همگانی" if bc_mode == "forward" else "پیام همگانی (کپی)"
        await bot_api_send(
            event.chat_id,
            (
                "📣 <b>تأیید ارسال همگانی</b>\n\n"
                f"• حالت: {mode_fa}\n"
                f"• تعداد گیرندگان: <i>{db.fa_num(total)}</i> نفر\n\n"
                "پیش‌نمایش بالا برای همه ارسال شود؟"
            ),
            reply_markup=_make_inline([
                [
                    {"text": "✅ تأیید و ارسال", "callback_data": "adm_bc_confirm", "style": "success"},
                    {"text": "🛑 انصراف", "callback_data": "adm_bc_cancel", "style": "danger"},
                ]
            ]),
        )
        return

    missing_ch = await check_force_join_missing(user_id)
    if missing_ch:
        await send_force_join_prompt(event.chat_id, missing_ch)
        return

    if user_id in edit_state:
        await bot_api_send(
            event.chat_id,
            "ℹ️ الان منتظر متن برای تغییر نام فایل یا رمز هستم. مقدار را بفرستید یا «انصراف» بزنید.",
            reply_to_message_id=event.message.id,
        )
        return

    if is_admin_user(user_id) and user_id in admin_input_state and admin_input_state[user_id].get("mode") != "broadcast_msg":
        await bot_api_send(
            event.chat_id,
            "ℹ️ الان منتظر ورودی متنی مرحله‌ی فعال هستم. مقدار را بفرستید یا «انصراف» بزنید.",
            reply_to_message_id=event.message.id,
        )
        return

    if user_id in login_state:
        await bot_api_send(
            event.chat_id,
            "ℹ️ الان در حال ورود به اکانت روبیکا هستید. برای ارسال فایل، ابتدا ورود را کامل کنید یا «🛑 انصراف» را بزنید.",
            reply_markup=get_login_cancel_kb(),
            reply_to_message_id=event.message.id,
        )
        return

    if not user_has_session(user_id):
        await bot_api_send(
            event.chat_id,
            "🔐 برای ارسال فایل ابتدا باید اکانت روبیکا را متصل کنید.",
            reply_markup=get_account_kb_none(),
            reply_to_message_id=event.message.id,
        )
        return

    if event.grouped_id:
        gid = event.grouped_id
        if gid in grouped_replied:
            return
        grouped_replied[gid] = time.time()
        await bot_api_send(
            event.chat_id,
            "⚠️ چند فایل با هم ارسال شد. چون از هر کاربر فقط یک فایل روی سرور می‌ماند، فایل‌ها را یکی‌یکی بفرستید.",
            reply_to_message_id=event.message.id,
        )
        return

    try:
        media_info = get_media_info(event.message)
        if not media_info:
            await bot_api_send(
                event.chat_id,
                "⚠️ این نوع فایل پشتیبانی نمی‌شود.",
                reply_to_message_id=event.message.id,
            )
            return

        g = db.get_global_settings()
        is_zip = Path(media_info["file_name"]).suffix.lower() == ".zip"
        file_size = int(media_info["file_size"] or 0)
        if file_size <= 0:
            await bot_api_send(
                event.chat_id,
                "⚠️ حجم این فایل نامشخص یا صفر است و قابل انتقال نیست.",
                reply_to_message_id=event.message.id,
            )
            return
        g = db.get_global_settings()
        if not is_admin_user(user_id) and not db.is_user_vip(user_id):
            max_file_mb = int(g.get("max_file_mb") or 0)
            if max_file_mb > 0 and file_size > max_file_mb * 1000 * 1000:
                await bot_api_send(
                    event.chat_id,
                    f"⚠️ حجم این فایل ({db.format_size(file_size)}) از سقف مجاز ({max_file_mb}MB) بیشتر است.",
                    reply_to_message_id=event.message.id,
                )
                return
            daily_quota_mb = int(g.get("daily_quota_mb") or 0)
            if daily_quota_mb > 0:
                used = db.get_user_daily_used_bytes(user_id)
                limit_bytes = daily_quota_mb * 1000 * 1000
                if used + file_size > limit_bytes:
                    rem_bytes = max(limit_bytes - used, 0)
                    await bot_api_send(
                        event.chat_id,
                        (
                            "⚠️ <b>سهمیه‌ی روزانه شما کافی نیست</b>\n\n"
                            f"• سهمیه روزانه: {daily_quota_mb}MB\n"
                            f"• مصرف ۲۴ ساعت اخیر: {db.format_size(used)}\n"
                            f"• باقی‌مانده: {db.format_size(rem_bytes)}"
                        ),
                        reply_to_message_id=event.message.id,
                    )
                    return
        ext_lower = Path(media_info["file_name"]).suffix.lower()
        file_info = {
            "media_type": media_info["media_type"],
            "caption": media_info["caption"],
            "file_size": file_size,
            "user_id": user_id,
            "file_name": db.safe_filename(media_info["file_name"]),
            "zip_enabled": True if ext_lower in BLOCKED_RUBIKA_EXTS else (False if is_zip else bool(g["zip_enabled"])),
            "safe_mode": False,
            "split_enabled": (
                True
                if (bool(g.get("force_split_enabled", True)) and file_size > db.AUTO_SPLIT_THRESHOLD_BYTES)
                else bool(g["split_enabled"])
            ),
            "split_part_mb": int(g["split_part_mb"]),
            "created_at": time.time(),
        }
        pending_files[(event.chat_id, event.message.id)] = file_info

        existing = db.get_user_slot_task(user_id)
        if existing:
            old_name = existing.get("stored_name") or existing.get("file_name") or "file"
            old_status = _status_label_fa(
                existing["status"],
                existing.get("queue_pos", 0),
                existing.get("total_queued", 0),
            )
            await bot_api_send(
                event.chat_id,
                (
                    "⚠️ <b>فقط یک فایل از شما می‌تواند روی سرور باشد</b>\n\n"
                    f"📄 فایل فعلی: <code>#{existing['id']}</code> (<code>{db.escape_html(old_name)}</code>)\n"
                    f"📍 وضعیت: {old_status}\n\n"
                    f"📥 فایل جدید: <code>{db.escape_html(file_info['file_name'])}</code> ({db.format_size(file_size)})\n\n"
                    "می‌خواهید فایل قبلی پاک شود و فایل جدید دانلود شود؟"
                ),
                reply_markup=get_replace_confirm_kb(event.message.id),
                reply_to_message_id=event.message.id,
            )
            return

        text = _build_send_confirm_text(file_info)
        markup = get_send_confirm_kb(
            event.message.id,
            file_size,
            file_info["zip_enabled"],
            file_info["split_enabled"],
            file_info["split_part_mb"],
            is_zip,
            safe_mode=file_info["safe_mode"],
        )
        await bot_api_send(
            event.chat_id, text,
            reply_markup=markup,
            reply_to_message_id=event.message.id,
        )
    except Exception as e:
        await bot_api_send(
            event.chat_id,
            "⚠️ در پردازش این فایل خطایی رخ داد. لطفاً دوباره امتحان کنید.",
            reply_to_message_id=event.message.id,
        )
        await send_error_report("receive_media", f"user={user_id}", str(e))


@client.on(events.NewMessage(func=lambda e: e.is_private and (not e.media or isinstance(e.media, MessageMediaWebPage)) and not (e.text or "").startswith("/")))
async def text_handler(event: events.NewMessage.Event):
    if event.out:
        return
    user_id = event.sender_id
    await _touch_event_user(event)
    text = (event.text or "").strip()
    if not text:
        return

    if not is_admin_user(user_id) and not _is_bot_enabled():
        await bot_api_send(event.chat_id, _BOT_OFF_TEXT)
        return

    if not is_admin_user(user_id) and db.is_user_banned(user_id):
        await bot_api_send(event.chat_id, "🚫 دسترسی شما به این ربات مسدود شده است.")
        return

    if text in ("🛑 انصراف", "انصراف") and (user_id in login_state or user_id in edit_state or user_id in admin_input_state):
        await _cancel_active_step(event.chat_id, user_id)
        return

    if is_admin_user(user_id) and user_id in admin_input_state:
        ast_data = admin_input_state[user_id]
        mode = ast_data.get("mode")
        if mode == "add_admin":
            raw_uid = db.to_ascii_digits(text).strip()
            if not raw_uid.isdigit():
                await bot_api_send(event.chat_id, "⚠️ آیدی باید فقط عدد باشد. دوباره بفرستید (یا «انصراف»):")
                return
            admin_input_state.pop(user_id, None)
            new_uid = int(raw_uid)
            added = db.add_db_admin(new_uid, added_by=user_id)
            await bot_api_send(
                event.chat_id,
                f"✅ کاربر <code>{new_uid}</code> به لیست ادمین‌ها اضافه شد." if added else "ℹ️ این کاربر از قبل ادمین است.",
                reply_markup=get_admin_panel_keyboard(),
            )
            await show_admin_admins(event.chat_id)
            return
        if mode in ("set_max_file", "set_quota"):
            raw_mb = db.to_ascii_digits(text).strip()
            if not raw_mb.isdigit():
                await bot_api_send(event.chat_id, "⚠️ مقدار باید فقط عدد (بر حسب MB، و 0 برای نامحدود) باشد. دوباره بفرستید (یا «انصراف»):")
                return
            val_mb = int(raw_mb)
            if val_mb > 200000:
                await bot_api_send(event.chat_id, "⚠️ مقدار بیش از حد مجاز است (حداکثر 200000MB). دوباره بفرستید (یا «انصراف»):")
                return
            admin_input_state.pop(user_id, None)
            setting_key = "global_max_file_mb" if mode == "set_max_file" else "global_daily_quota_mb"
            db.set_global_setting(setting_key, str(val_mb))
            label = "سقف حجم هر فایل" if mode == "set_max_file" else "سهمیه‌ی روزانه کاربر"
            val_txt = "نامحدود" if val_mb == 0 else f"{val_mb}MB"
            await bot_api_send(event.chat_id, f"✅ {label} روی {val_txt} تنظیم شد.", reply_markup=get_admin_panel_keyboard())
            await show_admin_settings(event.chat_id, section="limits")
            return
        if mode == "add_channel_title":
            title = text.strip()[:60]
            if len(title) < 2:
                await bot_api_send(event.chat_id, "⚠️ اسم کانال باید حداقل ۲ حرف باشد. دوباره بفرستید (یا «انصراف»):")
                return
            admin_input_state[user_id] = {"mode": "add_channel_ref", "title": title, "created_at": time.time()}
            await bot_api_send(
                event.chat_id,
                (
                    f"✅ نام کانال ثبت شد: <b>{db.escape_html(title)}</b>\n\n"
                    "حالا یوزرنیم یا لینک کانال را بفرستید (مثلاً <code>@mychannel</code> یا <code>https://t.me/mychannel</code>).\n"
                    "قبل از افزودن، ادمین بودن ربات بررسی می‌شود. (یا «انصراف»)"
                ),
            )
            return
        if mode == "add_channel_ref":
            custom_title = ast_data.get("title") or ""
            ref = _normalize_channel_ref(text)
            if not ref:
                await bot_api_send(
                    event.chat_id,
                    "⚠️ فرمت کانال نامعتبر است. نمونه: <code>@mychannel</code> یا <code>https://t.me/mychannel</code>\nدوباره بفرستید (یا «انصراف»):",
                )
                return
            info = await bot_api_get_chat(ref)
            if not info:
                await bot_api_send(
                    event.chat_id,
                    "⚠️ کانال پیدا نشد یا ربات به آن دسترسی ندارد. ابتدا ربات را در کانال ادمین کنید و دوباره لینک/یوزرنیم را بفرستید (یا «انصراف»).",
                )
                return
            bot_id = await bot_api_get_bot_id()
            if bot_id:
                bot_status = await bot_api_get_member_status(ref, bot_id)
                if bot_status not in ("administrator", "creator"):
                    await bot_api_send(
                        event.chat_id,
                        "⚠️ ربات در این کانال <b>ادمین نیست</b>. ابتدا ربات را ادمین کنید و دوباره لینک/یوزرنیم را بفرستید (یا «انصراف»).",
                    )
                    return
            admin_input_state.pop(user_id, None)
            final_title = custom_title or info.get("title") or ref
            cid = db.add_force_channel(ref, title=final_title)
            if cid is None:
                await bot_api_send(event.chat_id, "ℹ️ این کانال قبلاً اضافه شده است.", reply_markup=get_admin_panel_keyboard())
            else:
                await bot_api_send(
                    event.chat_id,
                    f"✅ کانال <b>{db.escape_html(final_title)}</b> (<code>{db.escape_html(ref)}</code>) تأیید و اضافه شد.",
                    reply_markup=get_admin_panel_keyboard(),
                )
            await show_admin_force_join(event.chat_id)
            return
        if mode == "dm_user":
            admin_input_state.pop(user_id, None)
            t_uid = int(ast_data["target_uid"])
            back_page = int(ast_data.get("back_page") or 0)
            ok, err_kind, _ = await bot_api_copy_or_forward(t_uid, event.chat_id, event.message.id, mode="copy")
            if ok:
                msg_res = f"✅ پیام به کاربر <code>{t_uid}</code> ارسال شد."
            elif err_kind == "blocked":
                msg_res = f"⚠️ کاربر <code>{t_uid}</code> ربات را مسدود یا حذف کرده است."
            else:
                msg_res = f"❌ ارسال پیام به کاربر <code>{t_uid}</code> ناموفق بود."
            await bot_api_send(event.chat_id, msg_res, reply_markup=get_admin_panel_keyboard())
            await show_admin_user_detail(event.chat_id, t_uid, back_page=back_page)
            return
        if mode == "broadcast_msg":
            admin_input_state.pop(user_id, None)
            bc_mode = ast_data.get("bc_mode", "copy")
            total = len(db.get_broadcast_user_ids())
            broadcast_state[user_id] = {
                "from_chat_id": event.chat_id,
                "msg_id": event.message.id,
                "mode": bc_mode,
            }
            await bot_api_send(event.chat_id, "پیش‌نمایش پیام:", reply_markup=get_admin_panel_keyboard())
            await bot_api_copy_or_forward(event.chat_id, event.chat_id, event.message.id, mode=bc_mode)
            mode_fa = "فوروارد همگانی" if bc_mode == "forward" else "پیام همگانی (کپی)"
            await bot_api_send(
                event.chat_id,
                (
                    "📣 <b>تأیید ارسال همگانی</b>\n\n"
                    f"• حالت: {mode_fa}\n"
                    f"• تعداد گیرندگان: <i>{db.fa_num(total)}</i> نفر\n\n"
                    "پیش‌نمایش بالا برای همه ارسال شود؟"
                ),
                reply_markup=_make_inline([
                    [
                        {"text": "✅ تأیید و ارسال", "callback_data": "adm_bc_confirm", "style": "success"},
                        {"text": "🛑 انصراف", "callback_data": "adm_bc_cancel", "style": "danger"},
                    ]
                ]),
            )
            return

    if user_id in edit_state:
        est = edit_state[user_id]
        pk = (est["chat_id"], est["msg_id"])
        info = pending_files.get(pk)
        if not info or int(info.get("user_id") or 0) != int(user_id):
            edit_state.pop(user_id, None)
            await bot_api_send(event.chat_id, "⏱ اطلاعات فایل منقضی شده است.", reply_markup=_remove_reply_kb())
            return
        if est["mode"] == "password":
            pw = text.strip()
            if len(pw) < 3 or len(pw) > 64:
                await bot_api_send(event.chat_id, "⚠️ رمز باید بین ۳ تا ۶۴ کاراکتر باشد. دوباره بفرستید (یا «انصراف»):")
                return
            edit_state.pop(user_id, None)
            info["safe_mode"] = True
            info["zip_password"] = pw
            await bot_api_send(
                event.chat_id,
                f"✅ رمز فایل ثبت شد: <code>{db.escape_html(pw)}</code>",
                reply_markup=_remove_reply_kb(),
            )
        else:
            edit_state.pop(user_id, None)
            old_name = info.get("file_name") or "file"
            old_ext = Path(old_name).suffix
            new_name = db.safe_filename(text)
            if old_ext and not Path(new_name).suffix:
                new_name = f"{new_name}{old_ext}"
            info["file_name"] = new_name
            await bot_api_send(
                event.chat_id,
                f"✅ نام فایل تغییر کرد: <code>{db.escape_html(new_name)}</code>",
                reply_markup=_remove_reply_kb(),
            )
        info["created_at"] = time.time()
        is_zip = Path(info["file_name"]).suffix.lower() == ".zip"
        await bot_api_send(
            est["chat_id"],
            _build_send_confirm_text(info),
            reply_markup=get_send_confirm_kb(
                est["msg_id"], int(info["file_size"]),
                info["zip_enabled"], info["split_enabled"], int(info["split_part_mb"]), is_zip,
                safe_mode=bool(info.get("safe_mode", False)),
            ),
        )
        return

    if text in ("👤 مدیریت اکانت", "مدیریت اکانت"):
        await _abort_login_if_active(user_id)
        await show_account_management(event.chat_id, user_id)
        return

    if text in ("📋 فایل من", "فایل من"):
        await _abort_login_if_active(user_id)
        await show_my_files(event.chat_id, user_id)
        return

    if is_admin_user(user_id):
        if text in ("🛠 پنل مدیریت", "پنل مدیریت"):
            await _abort_login_if_active(user_id)
            await show_admin_panel(event.chat_id)
            return
        if text in ("📊 آمار کلی", "آمار کلی"):
            await show_admin_stats(event.chat_id)
            return
        if text in ("👥 کاربران", "کاربران"):
            await show_admin_users(event.chat_id, page=0)
            return
        if text in ("📋 صف آپلود", "صف آپلود"):
            await show_admin_queue(event.chat_id)
            return
        if text in ("📣 ارسال همگانی", "ارسال همگانی"):
            await show_admin_broadcast_menu(event.chat_id)
            return
        if text in ("🔐 جوین اجباری", "جوین اجباری"):
            await show_admin_force_join(event.chat_id)
            return
        if text in ("👑 ادمین‌ها", "ادمین‌ها"):
            await show_admin_admins(event.chat_id)
            return
        if text in ("⚙️ تنظیمات سیستم", "تنظیمات سیستم"):
            await show_admin_settings(event.chat_id)
            return
        if text in ("🔙 بازگشت", "بازگشت"):
            admin_input_state.pop(user_id, None)
            broadcast_state.pop(user_id, None)
            await bot_api_send(event.chat_id, "🏠", reply_markup=_remove_reply_kb())
            has_sess = user_has_session(user_id)
            await bot_api_send(
                event.chat_id,
                _main_menu_text(has_sess),
                reply_markup=get_main_keyboard(True, has_session=has_sess),
                disable_preview=True,
            )
            return

    if user_id in login_state:
        st = login_state[user_id]
        if st.get("state") == "phone":
            await handle_login_phone_input(event)
            return
        if st.get("state") == "otp":
            await handle_login_otp_input(event)
            return
        if st.get("state") == "passkey":
            await handle_login_passkey_input(event)
            return
        if st.get("state") == "phone_confirm":
            await bot_api_send(
                event.chat_id,
                "ℹ️ از دکمه‌های «✅ تأیید» یا «✏️ ویرایش» بالای همین چت استفاده کن (یا «🛑 انصراف» رو بزن).",
                reply_markup=get_login_cancel_kb(),
            )
            return

    await bot_api_send(
        event.chat_id,
        "📦 هر فایل، عکس، ویدیو یا صدایی رو بفرست یا فوروارد کن تا مستقیم ببرمش توی سیو مسیج روبیکات.",
        reply_markup=get_main_keyboard(is_admin_user(user_id), has_session=user_has_session(user_id)),
    )


@client.on(events.CallbackQuery())
async def callback_handler(event: events.CallbackQuery.Event):
    user_id = event.sender_id
    data = event.data.decode("utf-8", errors="ignore")
    is_admin = is_admin_user(user_id)

    answered = False

    async def _ans(text: str = "", alert: bool = False) -> None:
        nonlocal answered
        if not answered:
            answered = True
            try:
                await event.answer(text or None, alert=alert)
            except Exception:
                pass

    try:
        await _handle_callback_inner(event, user_id, data, is_admin, _ans)
    except Exception as e:
        print(f"[callback_handler] Unexpected error for user={user_id} data={data}: {e}", flush=True)
        await _ans("خطای غیرمنتظره‌ای رخ داد. لطفاً دوباره امتحان کنید.", alert=True)
        await send_error_report("callback_handler", f"user={user_id} data={data[:80]}", str(e))


async def _handle_callback_inner(event: events.CallbackQuery.Event, user_id: int, data: str, is_admin: bool, _ans) -> None:

    if not is_admin and not _is_bot_enabled():
        await _ans("ربات فعلاً خاموش است. کمی بعد دوباره امتحان کن.", alert=True)
        return

    if not is_admin and db.is_user_banned(user_id):
        await _ans("دسترسی شما مسدود شده است.", alert=True)
        return

    message = await event.get_message()
    if not message:
        await _ans("پیام دیگر در دسترس نیست.", alert=True)
        return

    if data == "nav_home":
        await _ans()
        await _abort_login_if_active(user_id)
        has_sess = user_has_session(user_id)
        await bot_api_edit(
            event.chat_id,
            message.id,
            _main_menu_text(has_sess),
            reply_markup=get_main_keyboard(is_admin, has_session=has_sess),
            disable_preview=True,
        )
        return

    if data == "nav_account":
        await _ans()
        await _abort_login_if_active(user_id)
        await show_account_management(event.chat_id, user_id, edit_msg_id=message.id)
        return

    if data == "nav_myfiles":
        await _ans()
        await _abort_login_if_active(user_id)
        await show_my_files(event.chat_id, user_id, edit_msg_id=message.id)
        return

    if data == "nav_admin":
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        await _ans()
        await _abort_login_if_active(user_id)
        await bot_api_delete(event.chat_id, message.id)
        await show_admin_panel(event.chat_id)
        return

    if data == "check_force_join":
        missing = await check_force_join_missing(user_id)
        if missing:
            await _ans("هنوز در همه‌ی کانال‌ها عضو نشده‌اید.", alert=True)
            await send_force_join_prompt(event.chat_id, missing, edit_msg_id=message.id)
            return
        await _ans("✅ عضویت تأیید شد")
        has_sess = user_has_session(user_id)
        await bot_api_edit(
            event.chat_id,
            message.id,
            _main_menu_text(has_sess),
            reply_markup=get_main_keyboard(is_admin, has_session=has_sess),
            disable_preview=True,
        )
        return

    if data.startswith("edit_file_name:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        pk = (event.chat_id, original_msg_id)
        info = pending_files.get(pk)
        if not info or int(info.get("user_id") or 0) != int(user_id):
            await _ans("اطلاعات فایل منقضی شده است.", alert=True)
            return
        edit_state[user_id] = {
            "mode": "name",
            "chat_id": event.chat_id,
            "msg_id": original_msg_id,
            "confirm_msg_id": message.id,
            "created_at": time.time(),
        }
        await _ans()
        await bot_api_send(
            event.chat_id,
            "✏️ نام جدید فایل را بفرستید (یا «انصراف»):",
            reply_markup=get_login_cancel_kb(),
        )
        return

    if data.startswith("adm_set_max_file:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        try:
            mb = int(data.split(":", 1)[1])
        except Exception:
            await _ans("مقدار نامعتبر است.", alert=True)
            return
        if mb not in (0, 100, 500, 1000):
            await _ans("مقدار نامعتبر است.", alert=True)
            return
        db.set_global_setting("global_max_file_mb", str(mb))
        await _ans("ذخیره شد")
        await show_admin_settings(event.chat_id, edit_msg_id=message.id, section="limits")
        return

    if data.startswith("adm_set_quota:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        try:
            mb = int(data.split(":", 1)[1])
        except Exception:
            await _ans("مقدار نامعتبر است.", alert=True)
            return
        if mb not in (0, 500, 1000, 3000):
            await _ans("مقدار نامعتبر است.", alert=True)
            return
        db.set_global_setting("global_daily_quota_mb", str(mb))
        await _ans("ذخیره شد")
        await show_admin_settings(event.chat_id, edit_msg_id=message.id, section="limits")
        return

    if data == "adm_manual_max_file" or data == "adm_manual_quota":
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        mode = "set_max_file" if data == "adm_manual_max_file" else "set_quota"
        admin_input_state[user_id] = {"mode": mode, "created_at": time.time()}
        await _ans()
        title = "سقف حجم هر فایل" if mode == "set_max_file" else "سهمیه‌ی روزانه‌ی کاربر"
        await bot_api_send(
            event.chat_id,
            f"✍️ مقدار {title} را بر حسب <b>MB</b> بفرستید (مثلاً <code>250</code> یا <code>0</code> برای نامحدود).\nبرای لغو «انصراف» بفرستید.",
            reply_markup=get_login_cancel_kb(),
        )
        return

    if data.startswith("adm_set_sec:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        sec = data.split(":", 1)[1]
        if sec not in ("main", "files", "perf", "limits"):
            sec = "main"
        await _ans()
        await show_admin_settings(event.chat_id, edit_msg_id=message.id, section=sec)
        return

    if data == "adm_fj_toggle":
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        s = db.get_global_settings()
        db.set_global_setting("global_force_join_enabled", "0" if s["force_join_enabled"] else "1")
        await _ans("ذخیره شد")
        await show_admin_force_join(event.chat_id, edit_msg_id=message.id)
        return

    if data == "adm_fj_add":
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        admin_input_state[user_id] = {"mode": "add_channel_title", "created_at": time.time()}
        await _ans()
        await bot_api_send(
            event.chat_id,
            "➕ ابتدا <b>نام نمایشی کانال</b> را بفرستید (نامی که روی دکمه به کاربر نشان داده می‌شود).\nبرای لغو «انصراف» بفرستید.",
            reply_markup=get_login_cancel_kb(),
        )
        return

    if data.startswith("adm_fj_ch_toggle:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        try:
            cid = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        db.toggle_force_channel(cid)
        await _ans("ذخیره شد")
        await show_admin_force_join(event.chat_id, edit_msg_id=message.id)
        return

    if data.startswith("adm_fj_move:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        parts = data.split(":")
        try:
            cid = int(parts[1])
            direction = parts[2]
        except Exception:
            await _ans("خطا", alert=True)
            return
        db.move_force_channel(cid, direction)
        await _ans("ترتیب تغییر کرد")
        await show_admin_force_join(event.chat_id, edit_msg_id=message.id)
        return

    if data.startswith("adm_fj_del:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        try:
            cid = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        db.delete_force_channel(cid)
        await _ans("کانال حذف شد")
        await show_admin_force_join(event.chat_id, edit_msg_id=message.id)
        return

    if data == "adm_add_admin":
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        admin_input_state[user_id] = {"mode": "add_admin", "created_at": time.time()}
        await _ans()
        await bot_api_send(event.chat_id, "➕ آیدی عددی تلگرام ادمین جدید را بفرستید (یا «انصراف»):", reply_markup=get_login_cancel_kb())
        return

    if data.startswith("adm_del_admin:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        try:
            target_uid = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        if target_uid in ENV_ADMIN_IDS:
            await _ans("امکان حذف مالک اصلی وجود ندارد.", alert=True)
            return
        db.remove_db_admin(target_uid)
        await _ans("ادمین حذف شد")
        await show_admin_admins(event.chat_id, edit_msg_id=message.id)
        return

    if data.startswith("adm_bc_mode:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        if _broadcast_running:
            await _ans("یک ارسال همگانی در حال اجراست.", alert=True)
            return
        bc_mode = "forward" if data.endswith(":forward") else "copy"
        admin_input_state[user_id] = {"mode": "broadcast_msg", "bc_mode": bc_mode, "created_at": time.time()}
        await _ans()
        label = "فوروارد" if bc_mode == "forward" else "پیام"
        await bot_api_send(
            event.chat_id,
            f"📣 حالا {label} مورد نظر را بفرستید (متن یا فایل/مدیا). برای لغو «انصراف» بفرستید.",
            reply_markup=get_login_cancel_kb(),
        )
        return

    if data == "adm_bc_cancel":
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        broadcast_state.pop(user_id, None)
        await _ans("لغو شد")
        await bot_api_edit(event.chat_id, message.id, "🛑 ارسال همگانی لغو شد.", reply_markup=_empty_inline())
        return

    if data == "adm_bc_confirm":
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        if _broadcast_running:
            await _ans("یک ارسال همگانی در حال اجراست.", alert=True)
            return
        bc = broadcast_state.pop(user_id, None)
        if not bc:
            await _ans("پیام همگانی پیدا نشد.", alert=True)
            return
        await _ans("ارسال شروع شد")
        await bot_api_edit(
            event.chat_id,
            message.id,
            "📣 <b>ارسال همگانی شروع شد...</b>",
            reply_markup=_empty_inline(),
        )
        asyncio.create_task(
            _run_broadcast_task(event.chat_id, bc["from_chat_id"], bc["msg_id"], bc["mode"], message.id)
        )
        return

    if data == "split_locked":
        await _ans(
            "حجم این فایل بالای 99MB است. به دلیل محدودیت روبیکا، پارت‌بندی برای امکان آپلود حتماً باید فعال باشد.",
            alert=True,
        )
        return

    if data == "zip_already":
        await _ans("این فایل خودش ZIP است و نیازی به فشرده‌سازی مجدد ندارد.", alert=True)
        return

    if data == "acct_add":
        if user_has_session(user_id):
            await _ans("اکانت شما هم‌اکنون متصل است.", alert=True)
            await show_account_management(event.chat_id, user_id, edit_msg_id=message.id)
            return
        await _ans()
        await _abort_login_if_active(user_id)
        login_state[user_id] = {
            "state": "phone",
            "from_contact": False,
            "chat_id": event.chat_id,
            "created_at": time.time(),
        }
        await bot_api_edit(
            event.chat_id, message.id,
            "📱 <b>افزودن اکانت روبیکا</b>\n\nشماره‌ی موبایل خود را بنویسید یا از دکمه‌ی پایین صفحه بفرستید.",
            reply_markup=_empty_inline(),
        )
        await bot_api_send(event.chat_id, "منتظر شماره‌ی شما هستم.", reply_markup=get_add_account_kb())
        return

    if data == "acct_logout":
        await _ans()
        slot = db.get_user_slot_task(user_id)
        extra = "\n\nفایلی هم که الان از شما روی سرور است پاک می‌شود." if slot else ""
        await bot_api_edit(
            event.chat_id, message.id,
            f"🗑 مطمئن هستید که می‌خواهید از اکانت روبیکا خارج شوید؟{extra}",
            reply_markup=get_logout_confirm_kb(),
        )
        return

    if data == "acct_logout_confirm":
        await _ans("در حال خروج...")
        affected = db.cancel_user_tasks_on_logout(user_id)
        had_saved = len(affected) > 0
        for t in affected:
            tid = int(t["id"])
            _last_queue_texts.pop(tid, None)
            ev = active_dl_cancel_events.get(tid)
            if ev:
                ev.set()
            if t.get("prev_status") != "uploading":
                _remove_file_quiet(t.get("file_path"))
            t_msg_id = int(t.get("status_msg_id") or 0)
            if t_msg_id and t_msg_id != message.id:
                await bot_api_edit(
                    event.chat_id, t_msg_id,
                    f"🗑 <b>فایل پاک شد</b>\n\n🔢 کد: <code>#{tid}</code>\nچون اکانت روبیکا حذف شد، این فایل هم پاک شد.",
                    reply_markup=_empty_inline(),
                )
        delete_user_session(user_id)
        note = " و فایل ذخیره‌شده‌تان هم پاک شد." if had_saved else "."
        await bot_api_edit(
            event.chat_id, message.id,
            f"✅ اکانت روبیکا حذف شد{note}",
            reply_markup=get_account_kb_none(),
        )
        return

    if data == "acct_logout_cancel":
        await _ans()
        await show_account_management(event.chat_id, user_id, edit_msg_id=message.id)
        return

    if data == "phone_confirm_yes":
        state = login_state.get(user_id, {})
        if state.get("state") != "phone_confirm":
            await _ans("زمان تأیید تمام شده است.", alert=True)
            return
        await _ans()
        phone = state.get("phone", "")
        await bot_api_edit(
            event.chat_id, message.id,
            f"✅ شماره‌ی <code>+{phone}</code> تأیید شد.",
            reply_markup=_empty_inline(),
        )
        await _proceed_send_otp(event.chat_id, user_id, phone)
        return

    if data == "phone_confirm_edit":
        await _ans()
        login_state[user_id] = {
            "state": "phone",
            "from_contact": False,
            "chat_id": event.chat_id,
            "created_at": time.time(),
        }
        await bot_api_edit(event.chat_id, message.id, "✏️ شماره را دوباره وارد کنید.", reply_markup=_empty_inline())
        return

    if data.startswith("toggle_file_zip:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        info = pending_files.get((event.chat_id, original_msg_id))
        if not info or int(info.get("user_id") or 0) != int(user_id):
            await _ans("اطلاعات فایل منقضی شده است.", alert=True)
            return
        await _ans()
        is_zip = Path(info["file_name"]).suffix.lower() == ".zip"
        if not is_zip:
            info["zip_enabled"] = not bool(info.get("zip_enabled", False))
        info["created_at"] = time.time()
        await bot_api_edit(
            event.chat_id, message.id,
            _build_send_confirm_text(info),
            reply_markup=get_send_confirm_kb(
                original_msg_id, int(info["file_size"]),
                info["zip_enabled"], info["split_enabled"], int(info["split_part_mb"]), is_zip,
                safe_mode=bool(info.get("safe_mode", False)),
            ),
        )
        return

    if data.startswith("toggle_file_safe:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        info = pending_files.get((event.chat_id, original_msg_id))
        if not info or int(info.get("user_id") or 0) != int(user_id):
            await _ans("اطلاعات فایل منقضی شده است.", alert=True)
            return
        await _ans()
        if bool(info.get("safe_mode", False)):
            info["safe_mode"] = False
            info["zip_password"] = ""
            info["created_at"] = time.time()
            is_zip = Path(info["file_name"]).suffix.lower() == ".zip"
            await bot_api_edit(
                event.chat_id, message.id,
                _build_send_confirm_text(info),
                reply_markup=get_send_confirm_kb(
                    original_msg_id, int(info["file_size"]),
                    info["zip_enabled"], info["split_enabled"], int(info["split_part_mb"]), is_zip,
                    safe_mode=False,
                ),
            )
            return
        await bot_api_edit(
            event.chat_id,
            message.id,
            (
                "🔐 <b>رمزگذاری فایل</b>\n\n"
                "نوع رمز را انتخاب کنید:\n"
                "• <b>رمز تصادفی:</b> ربات رمز را می‌سازد و پس از اتمام ارسال به شما می‌دهد.\n"
                "• <b>رمز دستی:</b> رمز دلخواه خودتان را وارد می‌کنید."
            ),
            reply_markup=_make_inline([
                [
                    {"text": "🎲 رمز تصادفی", "callback_data": f"safe_pw_auto:{original_msg_id}"},
                    {"text": "✍️ رمز دستی", "callback_data": f"safe_pw_manual:{original_msg_id}"},
                ],
                [{"text": "↩️ بازگشت", "callback_data": f"safe_pw_back:{original_msg_id}"}],
            ]),
        )
        return

    if data.startswith("safe_pw_auto:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        info = pending_files.get((event.chat_id, original_msg_id))
        if not info or int(info.get("user_id") or 0) != int(user_id):
            await _ans("اطلاعات فایل منقضی شده است.", alert=True)
            return
        info["safe_mode"] = True
        info["zip_password"] = _generate_zip_password()
        info["created_at"] = time.time()
        await _ans("رمز تصادفی فعال شد")
        is_zip = Path(info["file_name"]).suffix.lower() == ".zip"
        await bot_api_edit(
            event.chat_id, message.id,
            _build_send_confirm_text(info),
            reply_markup=get_send_confirm_kb(
                original_msg_id, int(info["file_size"]),
                info["zip_enabled"], info["split_enabled"], int(info["split_part_mb"]), is_zip,
                safe_mode=True,
            ),
        )
        return

    if data.startswith("safe_pw_manual:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        info = pending_files.get((event.chat_id, original_msg_id))
        if not info or int(info.get("user_id") or 0) != int(user_id):
            await _ans("اطلاعات فایل منقضی شده است.", alert=True)
            return
        edit_state[user_id] = {
            "mode": "password",
            "chat_id": event.chat_id,
            "msg_id": original_msg_id,
            "confirm_msg_id": message.id,
            "created_at": time.time(),
        }
        await _ans()
        await bot_api_send(
            event.chat_id,
            "✍️ رمز دلخواه فایل را بفرستید (بین ۳ تا ۶۴ کاراکتر، یا «انصراف»):",
            reply_markup=get_login_cancel_kb(),
        )
        return

    if data.startswith("safe_pw_back:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        info = pending_files.get((event.chat_id, original_msg_id))
        if not info or int(info.get("user_id") or 0) != int(user_id):
            await _ans("اطلاعات فایل منقضی شده است.", alert=True)
            return
        await _ans()
        is_zip = Path(info["file_name"]).suffix.lower() == ".zip"
        await bot_api_edit(
            event.chat_id, message.id,
            _build_send_confirm_text(info),
            reply_markup=get_send_confirm_kb(
                original_msg_id, int(info["file_size"]),
                info["zip_enabled"], info["split_enabled"], int(info["split_part_mb"]), is_zip,
                safe_mode=bool(info.get("safe_mode", False)),
            ),
        )
        return

    if data.startswith("toggle_file_split:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        info = pending_files.get((event.chat_id, original_msg_id))
        if not info or int(info.get("user_id") or 0) != int(user_id):
            await _ans("اطلاعات فایل منقضی شده است.", alert=True)
            return
        if int(info.get("file_size") or 0) > db.AUTO_SPLIT_THRESHOLD_BYTES and bool(db.get_global_settings().get("force_split_enabled", True)):
            await _ans(
                "حجم این فایل بالای 99MB است و پارت‌بندی اجباری است.",
                alert=True,
            )
            return
        await _ans()
        info["split_enabled"] = not bool(info.get("split_enabled", False))
        info["created_at"] = time.time()
        is_zip = Path(info["file_name"]).suffix.lower() == ".zip"
        await bot_api_edit(
            event.chat_id, message.id,
            _build_send_confirm_text(info),
            reply_markup=get_send_confirm_kb(
                original_msg_id, int(info["file_size"]),
                info["zip_enabled"], info["split_enabled"], int(info["split_part_mb"]), is_zip,
                safe_mode=bool(info.get("safe_mode", False)),
            ),
        )
        return

    if data.startswith("send_save:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        pk = (event.chat_id, original_msg_id)
        existing_info = pending_files.get(pk)
        if not existing_info or int(existing_info.get("user_id") or 0) != int(user_id):
            await _ans("اطلاعات فایل منقضی شده است.", alert=True)
            await bot_api_edit(
                event.chat_id, message.id,
                "⏱ زمان انتخاب تمام شده است. فایل را دوباره بفرستید.",
                reply_markup=_empty_inline(),
            )
            return
        file_info = pending_files.pop(pk, None)
        if not is_admin:
            missing_ch = await check_force_join_missing(user_id)
            if missing_ch:
                pending_files[pk] = file_info
                await _ans("ابتدا در کانال‌های معرفی‌شده عضو شوید.", alert=True)
                await send_force_join_prompt(event.chat_id, missing_ch)
                return
        await _ans("ثبت شد")
        await _start_or_prompt_replace(
            user_id=user_id, chat_id=event.chat_id,
            original_msg_id=original_msg_id, status_msg_id=message.id,
            file_info=file_info, replace_existing=False,
        )
        return

    if data.startswith("send_cancel:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        pk = (event.chat_id, original_msg_id)
        existing_info = pending_files.get(pk)
        if existing_info and int(existing_info.get("user_id") or 0) == int(user_id):
            pending_files.pop(pk, None)
        await _ans("لغو شد")
        await bot_api_edit(event.chat_id, message.id, "🛑 ارسال فایل لغو شد.", reply_markup=_empty_inline())
        return

    if data.startswith("replace_yes:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        pk = (event.chat_id, original_msg_id)
        existing_info = pending_files.get(pk)
        if not existing_info or int(existing_info.get("user_id") or 0) != int(user_id):
            await _ans("اطلاعات فایل جدید منقضی شده است.", alert=True)
            await bot_api_edit(
                event.chat_id, message.id,
                "⏱ زمان جایگزینی تمام شده است. فایل را دوباره بفرستید.",
                reply_markup=_empty_inline(),
            )
            return
        file_info = pending_files.pop(pk, None)
        if not is_admin:
            missing_ch = await check_force_join_missing(user_id)
            if missing_ch:
                pending_files[pk] = file_info
                await _ans("ابتدا در کانال‌های معرفی‌شده عضو شوید.", alert=True)
                await send_force_join_prompt(event.chat_id, missing_ch)
                return
        await _ans("فایل قبلی پاک می‌شود")
        await _start_or_prompt_replace(
            user_id=user_id, chat_id=event.chat_id,
            original_msg_id=original_msg_id, status_msg_id=message.id,
            file_info=file_info, replace_existing=True,
        )
        return

    if data.startswith("replace_no:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        pk = (event.chat_id, original_msg_id)
        existing_info = pending_files.get(pk)
        if existing_info and int(existing_info.get("user_id") or 0) == int(user_id):
            pending_files.pop(pk, None)
        await _ans("فایل قبلی نگه داشته شد")
        await bot_api_edit(
            event.chat_id, message.id,
            "↩️ فایل جدید رد شد و فایل قبلی باقی ماند.",
            reply_markup=_empty_inline(),
        )
        return

    if data == "myfiles_refresh" or data.startswith("myfiles_page:"):
        page = 0
        if data.startswith("myfiles_page:"):
            try:
                page = int(data.split(":", 1)[1])
            except Exception:
                page = 0
        await _ans("به‌روز شد")
        await show_my_files(event.chat_id, user_id, edit_msg_id=message.id, page=page)
        return

    if data.startswith("my_task:"):
        parts = data.split(":")
        try:
            task_id = int(parts[1])
            back_page = int(parts[2]) if len(parts) > 2 else 0
        except Exception:
            await _ans("خطا", alert=True)
            return
        await _ans()
        await show_my_task_detail(event.chat_id, user_id, task_id, back_page=back_page, edit_msg_id=message.id)
        return

    if data == "adm_toggle_zip":
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        s = db.get_global_settings()
        db.set_global_setting("global_zip_enabled", "0" if s["zip_enabled"] else "1")
        await _ans("ذخیره شد")
        await show_admin_settings(event.chat_id, edit_msg_id=message.id, section="files")
        return

    if data == "adm_toggle_split":
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        s = db.get_global_settings()
        db.set_global_setting("global_split_enabled", "0" if s["split_enabled"] else "1")
        await _ans("ذخیره شد")
        await show_admin_settings(event.chat_id, edit_msg_id=message.id, section="files")
        return

    if data == "adm_toggle_force_split":
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        s = db.get_global_settings()
        new_val = "0" if s.get("force_split_enabled", True) else "1"
        db.set_global_setting("global_force_split_enabled", new_val)
        await _ans("قفل پارت‌بندی اجباری روشن شد" if new_val == "1" else "قفل پارت‌بندی اجباری خاموش شد")
        await show_admin_settings(event.chat_id, edit_msg_id=message.id, section="files")
        return

    if data.startswith("adm_set_mb:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        try:
            mb = int(data.split(":", 1)[1])
        except Exception:
            await _ans("مقدار نامعتبر است.", alert=True)
            return
        if mb not in (20, 45, 95):
            await _ans("مقدار نامعتبر است.", alert=True)
            return
        db.set_global_setting("global_split_part_mb", str(mb))
        await _ans("ذخیره شد")
        await show_admin_settings(event.chat_id, edit_msg_id=message.id, section="files")
        return

    if data.startswith("adm_set_dl:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        try:
            mbs = int(data.split(":", 1)[1])
        except Exception:
            await _ans("مقدار نامعتبر است.", alert=True)
            return
        if mbs not in (0, 10, 15, 25):
            await _ans("مقدار نامعتبر است.", alert=True)
            return
        db.set_global_setting("global_dl_speed_limit_mbs", str(mbs))
        _dl_flood_guard._limit_checked_at = 0.0
        await _ans("نامحدود شد" if mbs == 0 else f"سقف سرعت روی {mbs}MB/s تنظیم شد")
        await show_admin_settings(event.chat_id, edit_msg_id=message.id, section="perf")
        return

    if data.startswith("adm_set_ul_to:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        try:
            sec = int(data.split(":", 1)[1])
        except Exception:
            await _ans("مقدار نامعتبر است.", alert=True)
            return
        if sec not in (45, 60, 90, 120):
            await _ans("مقدار نامعتبر است.", alert=True)
            return
        db.set_global_setting("global_upload_timeout_sec", str(sec))
        await _ans(f"مهلت آپلود روی {sec}s تنظیم شد")
        await show_admin_settings(event.chat_id, edit_msg_id=message.id, section="perf")
        return

    if data == "adm_toggle_bot":
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        s = db.get_global_settings()
        new_val = "0" if s.get("bot_enabled", True) else "1"
        db.set_global_setting("global_bot_enabled", new_val)
        db.set_global_setting("global_uploads_paused", "1" if new_val == "0" else "0")
        await _ans(
            "ربات خاموش شد و صف آپلود متوقف شد." if new_val == "0" else "ربات روشن شد و همه‌چیز فعال است.",
            alert=True,
        )
        await show_admin_settings(event.chat_id, edit_msg_id=message.id)
        return

    if data == "adm_toggle_pause":
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        s = db.get_global_settings()
        new_val = "0" if s["uploads_paused"] else "1"
        db.set_global_setting("global_uploads_paused", new_val)
        await _ans("صف آپلود متوقف شد" if new_val == "1" else "صف آپلود فعال شد")
        await show_admin_settings(event.chat_id, edit_msg_id=message.id)
        return

    if data.startswith("adm_users:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        try:
            page = int(data.split(":", 1)[1])
        except Exception:
            page = 0
        await _ans()
        await show_admin_users(event.chat_id, page=page, edit_msg_id=message.id)
        return

    if data.startswith("adm_user:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        parts = data.split(":")
        try:
            target_uid = int(parts[1])
            back_page = int(parts[2]) if len(parts) > 2 else 0
        except Exception:
            await _ans("خطا", alert=True)
            return
        await _ans()
        await show_admin_user_detail(event.chat_id, target_uid, back_page=back_page, edit_msg_id=message.id)
        return

    if data.startswith("adm_kick_ask:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        parts = data.split(":")
        try:
            target_uid = int(parts[1])
            back_page = int(parts[2]) if len(parts) > 2 else 0
        except Exception:
            await _ans("خطا", alert=True)
            return
        await _ans()
        await bot_api_edit(
            event.chat_id, message.id,
            (
                f"🔐 <b>حذف نشست روبیکای کاربر</b> <code>{target_uid}</code>\n\n"
                "مطمئن هستید؟ نشست کاربر حذف می‌شود و اگر فایلی روی سرور داشته باشد پاک خواهد شد."
            ),
            reply_markup=_make_inline([
                [
                    {"text": "🗑 بله، حذف نشست", "callback_data": f"adm_kick_yes:{target_uid}:{back_page}", "style": "danger"},
                    {"text": "↩️ انصراف", "callback_data": f"adm_user:{target_uid}:{back_page}"},
                ]
            ]),
        )
        return

    if data.startswith("adm_kick_yes:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        parts = data.split(":")
        try:
            target_uid = int(parts[1])
            back_page = int(parts[2]) if len(parts) > 2 else 0
        except Exception:
            await _ans("خطا", alert=True)
            return
        await _ans("نشست حذف شد")
        affected = db.cancel_user_tasks_on_logout(target_uid)
        for t in affected:
            tid = int(t["id"])
            _last_queue_texts.pop(tid, None)
            ev = active_dl_cancel_events.get(tid)
            if ev:
                ev.set()
            if t.get("prev_status") != "uploading":
                _remove_file_quiet(t.get("file_path"))
            t_chat = int(t.get("chat_id") or 0)
            t_msg = int(t.get("status_msg_id") or 0)
            if t_chat and t_msg:
                await bot_api_edit(
                    t_chat, t_msg,
                    f"🔐 <b>نشست روبیکای شما توسط ادمین حذف شد</b>\n\n🔢 کد فایل پاک‌شده: <code>#{tid}</code>",
                    reply_markup=_empty_inline(),
                )
        delete_user_session(target_uid)
        await show_admin_user_detail(event.chat_id, target_uid, back_page=back_page, edit_msg_id=message.id)
        return

    if data.startswith("adm_vip:") or data.startswith("adm_unvip:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        is_vip_action = data.startswith("adm_vip:")
        parts = data.split(":")
        try:
            target_uid = int(parts[1])
            back_page = int(parts[2]) if len(parts) > 2 else 0
        except Exception:
            await _ans("خطا", alert=True)
            return
        db.set_user_vip(target_uid, is_vip_action)
        await _ans("کاربر ویژه شد" if is_vip_action else "وضعیت ویژه لغو شد")
        await show_admin_user_detail(event.chat_id, target_uid, back_page=back_page, edit_msg_id=message.id)
        return

    if data.startswith("adm_dm_ask:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        parts = data.split(":")
        try:
            target_uid = int(parts[1])
            back_page = int(parts[2]) if len(parts) > 2 else 0
        except Exception:
            await _ans("خطا", alert=True)
            return
        admin_input_state[user_id] = {
            "mode": "dm_user",
            "target_uid": target_uid,
            "back_page": back_page,
            "created_at": time.time(),
        }
        await _ans()
        await bot_api_send(
            event.chat_id,
            f"✉️ پیام مورد نظر برای کاربر <code>{target_uid}</code> را بفرستید (متن یا مدیا).\nبرای لغو «انصراف» بفرستید.",
            reply_markup=get_login_cancel_kb(),
        )
        return

    if data.startswith("adm_ban:") or data.startswith("adm_unban:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        is_ban_action = data.startswith("adm_ban:")
        parts = data.split(":")
        try:
            target_uid = int(parts[1])
            back_page = int(parts[2]) if len(parts) > 2 else 0
        except Exception:
            await _ans("خطا", alert=True)
            return
        if is_admin_user(target_uid):
            await _ans("امکان مسدود کردن ادمین وجود ندارد.", alert=True)
            return
        db.set_user_banned(target_uid, is_ban_action)
        if is_ban_action:
            affected = db.cancel_user_tasks_on_logout(target_uid)
            for t in affected:
                tid = int(t["id"])
                _last_queue_texts.pop(tid, None)
                ev = active_dl_cancel_events.get(tid)
                if ev:
                    ev.set()
                if t.get("prev_status") != "uploading":
                    _remove_file_quiet(t.get("file_path"))
                t_chat = int(t.get("chat_id") or 0)
                t_msg = int(t.get("status_msg_id") or 0)
                if t_chat and t_msg:
                    await bot_api_edit(
                        t_chat, t_msg,
                        f"🚫 <b>دسترسی شما مسدود شد و فایل پاک شد</b>\n\n🔢 کد: <code>#{tid}</code>",
                        reply_markup=_empty_inline(),
                    )
        await _ans("کاربر مسدود شد" if is_ban_action else "مسدودیت برداشته شد")
        await show_admin_user_detail(event.chat_id, target_uid, back_page=back_page, edit_msg_id=message.id)
        return

    if data == "adm_queue":
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        await _ans("به‌روز شد")
        await show_admin_queue(event.chat_id, edit_msg_id=message.id)
        return

    if data == "adm_q_retry_all":
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        requeued = db.retry_all_failed_tasks()
        if not requeued:
            await _ans("فایل ناموفقی برای تلاش مجدد وجود ندارد.", alert=True)
            await show_admin_queue(event.chat_id, edit_msg_id=message.id)
            return
        for u in requeued:
            tid = int(u["id"])
            nm = u.get("stored_name") or u.get("file_name") or "file"
            total_parts = max(int(u.get("total_parts") or 1), 1)
            p_state = db.parse_parts_state(u.get("parts_state_json"), total_parts, int(u.get("uploaded_parts") or 0))
            q_text = _format_queued_text(
                tid, nm, u.get("queue_pos", 1), u.get("total_queued", 1),
                int(u.get("file_size") or 0),
                int(u.get("split_part_bytes") or 0),
                total_parts, p_state,
                original_size=int(u.get("original_size") or 0),
                zip_enabled=bool(u.get("zip_enabled")),
            )
            t_chat_id = int(u.get("chat_id") or 0)
            t_msg_id = int(u.get("status_msg_id") or 0)
            _last_queue_texts[tid] = q_text
            if t_chat_id and t_msg_id:
                await bot_api_edit(
                    t_chat_id, t_msg_id, q_text,
                    reply_markup=get_task_cancel_kb(tid, "🛑 لغو از صف"),
                    important=True,
                )
        await _ans(f"{db.fa_num(len(requeued))} فایل دوباره به صف اضافه شد.", alert=True)
        await show_admin_queue(event.chat_id, edit_msg_id=message.id)
        return

    if data == "adm_cleanup":
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        removed, freed = _cleanup_orphan_downloads()
        if removed:
            await _ans(f"{db.fa_num(removed)} فایل اضافی ({db.format_size(freed)}) پاک شد.", alert=True)
        else:
            await _ans("فایل اضافی برای پاک‌سازی وجود ندارد.", alert=True)
        await show_admin_queue(event.chat_id, edit_msg_id=message.id)
        return

    if data.startswith("adm_task:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        try:
            task_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        await _ans()
        await show_admin_task_detail(event.chat_id, task_id, edit_msg_id=message.id)
        return

    if data.startswith("adm_prio:"):
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        try:
            task_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        ok, code, _ = db.prioritize_queued_task(task_id)
        if not ok:
            await _ans("این فایل در صف نیست.", alert=True)
            return
        await _ans("اولویت داده شد")
        await show_admin_task_detail(event.chat_id, task_id, edit_msg_id=message.id)
        return

    if data.startswith("retry_task:"):
        try:
            task_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("شناسه نامعتبر است.", alert=True)
            return
        task = db.get_task(task_id)
        if not task:
            await _ans("این فایل پیدا نشد.", alert=True)
            return
        if not is_admin and int(task["user_id"]) != int(user_id):
            await _ans("اجازه دسترسی ندارید.", alert=True)
            return
        if task["status"] != "failed_upload":
            await _ans("این فایل در وضعیت تلاش مجدد نیست.", alert=True)
            return

        owner_id = int(task["user_id"])
        fp = task.get("file_path") or ""
        if not user_has_session(owner_id):
            _remove_file_quiet(fp)
            db.mark_task_failed_final(task_id, "session_invalid", "Session removed before retry", stage="session")
            await _ans("نشست روبیکا موجود نیست.", alert=True)
            await bot_api_edit(
                event.chat_id, message.id,
                "🔐 نشست روبیکا موجود نیست. فایل ذخیره‌شده هم پاک شد؛ دوباره وارد اکانت شوید.",
                reply_markup=_empty_inline(),
            )
            return

        if not fp or not Path(fp).exists():
            db.mark_task_failed_final(task_id, "file_missing", "File missing before retry", stage="upload")
            await _ans("فایل دیگر روی سرور نیست.", alert=True)
            await bot_api_edit(
                event.chat_id, message.id,
                "🗑 فایل ذخیره‌شده دیگر روی سرور پیدا نشد. لطفاً دوباره بفرستید.",
                reply_markup=_empty_inline(),
            )
            return

        ok, _, updated = db.retry_failed_task(task_id, requester_id=user_id, is_admin=is_admin)
        if not ok or not updated:
            await _ans("امکان تلاش مجدد نبود.", alert=True)
            return

        await _ans("در صف قرار گرفت")
        nm = updated.get("stored_name") or updated.get("file_name") or "file"
        total_parts = max(int(updated.get("total_parts") or 1), 1)
        p_state = db.parse_parts_state(updated.get("parts_state_json"), total_parts, int(updated.get("uploaded_parts") or 0))
        q_text = _format_queued_text(
            task_id, nm, updated.get("queue_pos", 1), updated.get("total_queued", 1),
            int(updated.get("file_size") or 0),
            int(updated.get("split_part_bytes") or 0),
            total_parts, p_state,
            original_size=int(updated.get("original_size") or 0),
            zip_enabled=bool(updated.get("zip_enabled")),
        )
        t_chat_id = int(updated.get("chat_id") or 0)
        t_msg_id = int(updated.get("status_msg_id") or 0)
        _last_queue_texts[task_id] = q_text
        if t_chat_id and t_msg_id:
            await bot_api_edit(
                t_chat_id, t_msg_id, q_text,
                reply_markup=get_task_cancel_kb(task_id, "🛑 لغو از صف"),
                important=True,
            )
        if message.id != t_msg_id:
            msg_txt = message.text or ""
            if is_admin and f"فایل #{task_id}" in msg_txt and "جزئیات فایل #" not in msg_txt:
                await show_admin_task_detail(event.chat_id, task_id, edit_msg_id=message.id)
            elif is_admin and "جزئیات کاربر" in msg_txt:
                await show_admin_user_detail(event.chat_id, owner_id, edit_msg_id=message.id)
            elif is_admin and "صف آپلود" in msg_txt:
                await show_admin_queue(event.chat_id, edit_msg_id=message.id)
            else:
                await show_my_files(event.chat_id, user_id, edit_msg_id=message.id)
        return

    if data.startswith("cancel_task:") or data.startswith("delete_task:"):
        try:
            task_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("شناسه نامعتبر است.", alert=True)
            return

        ok, code, task = db.request_cancel_or_delete(task_id, requester_id=user_id, is_admin=is_admin)
        if not ok or not task:
            if code == "not_found":
                await _ans("این فایل پیدا نشد.", alert=True)
            elif code == "forbidden":
                await _ans("اجازه لغو این فایل را ندارید.", alert=True)
            else:
                await _ans("این فایل قبلاً تمام شده یا پاک شده است.", alert=True)
            return

        nm = task.get("stored_name") or task.get("file_name") or "file"
        t_chat_id = int(task.get("chat_id") or 0)
        t_msg_id = int(task.get("status_msg_id") or 0)
        owner_id = int(task["user_id"])

        if code == "cancelled_now":
            _remove_file_quiet(task.get("file_path"))
            _last_queue_texts.pop(task_id, None)
            await _ans("فایل پاک شد")
            if t_chat_id and t_msg_id:
                await bot_api_edit(
                    t_chat_id, t_msg_id,
                    f"🛑 <b>عملیات لغو شد و فایل پاک شد</b>\n\n🔢 کد: <code>#{task_id}</code>\n📄 فایل: <code>{db.escape_html(nm)}</code>",
                    reply_markup=_empty_inline(),
                    important=True,
                )
        else:
            ev = active_dl_cancel_events.get(task_id)
            if ev:
                ev.set()
            await _ans("در حال توقف...")
            if t_chat_id and t_msg_id and task.get("prev_status") == "uploading":
                await bot_api_edit(
                    t_chat_id, t_msg_id,
                    f"🛑 <b>در حال لغو آپلود</b>\n\n🔢 کد: <code>#{task_id}</code>",
                    reply_markup=_empty_inline(),
                )

        if message.id != t_msg_id:
            msg_txt = message.text or ""
            if is_admin and f"فایل #{task_id}" in msg_txt and "جزئیات فایل #" not in msg_txt:
                await show_admin_task_detail(event.chat_id, task_id, edit_msg_id=message.id)
            elif is_admin and "جزئیات کاربر" in msg_txt:
                await show_admin_user_detail(event.chat_id, owner_id, edit_msg_id=message.id)
            elif is_admin and "صف آپلود" in msg_txt:
                await show_admin_queue(event.chat_id, edit_msg_id=message.id)
            else:
                await show_my_files(event.chat_id, user_id, edit_msg_id=message.id)


async def _notify_recovered_downloads(recovered: List[Dict[str, Any]]) -> None:
    for t in recovered:
        _remove_file_quiet(t.get("file_path"))
        chat_id = int(t.get("chat_id") or 0)
        msg_id = int(t.get("status_msg_id") or 0)
        if not chat_id or not msg_id:
            continue
        if t.get("cancel_requested"):
            text = f"🛑 <b>دانلود لغو شد و فایل پاک شد</b>\n\n🔢 کد: <code>#{t['id']}</code>"
        else:
            text = f"❌ <b>دانلود به دلیل ری‌استارت متوقف شد</b>\n\n🔢 کد: <code>#{t['id']}</code>\nلطفاً دوباره فایل را بفرستید."
        await bot_api_edit(chat_id, msg_id, text, reply_markup=_empty_inline())


async def main() -> None:
    from telethon.errors import (
        AuthKeyDuplicatedError,
        AuthKeyError,
        AuthKeyUnregisteredError,
    )

    db.init_db()
    recovered = db.recover_interrupted_downloads()
    _cleanup_orphan_downloads()

    bg_tasks: List[asyncio.Task] = []
    try:
        await client.start(bot_token=BOT_TOKEN)
        _save_session(client)
        print("[Bot] Telegram bot started.", flush=True)

        if recovered:
            print(f"[Recovery] Cleaned {len(recovered)} interrupted download(s).", flush=True)
            await _notify_recovered_downloads(recovered)

        bg_tasks.append(asyncio.create_task(queue_position_monitor()))
        bg_tasks.append(asyncio.create_task(state_cleanup_task()))
        await client.run_until_disconnected()
    except (AuthKeyError, AuthKeyDuplicatedError, AuthKeyUnregisteredError) as e:
        print(f"[Bot] Invalid Telegram session: {type(e).__name__}", flush=True)
        _delete_session()
    except FloodWaitError as e:
        print(f"[Bot] FloodWait: {e.seconds}s", flush=True)
    except KeyboardInterrupt:
        print("[Bot] Interrupted by user.", flush=True)
    except Exception as e:
        print(f"[Bot] Fatal error: {type(e).__name__}: {e}", flush=True)
    finally:
        for t in bg_tasks:
            t.cancel()
        for t in list(user_dl_workers.values()):
            t.cancel()
        for st in list(login_state.values()):
            rub_c = st.get("rubika_client")
            if rub_c:
                try:
                    await rub_c.disconnect()
                except Exception:
                    pass
        if _http_session and not _http_session.closed:
            await _http_session.close()
        try:
            await client.disconnect()
        except Exception:
            pass


if __name__ == "__main__":
    try:
        import uvloop
        print("[Bot] Using uvloop event loop.", flush=True)
        uvloop.run(main())
    except ImportError:
        asyncio.run(main())