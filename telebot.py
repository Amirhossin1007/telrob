"""
Telegram-to-Rubika relay bot:
- Saved Messages ("me") only; send-to-other-users removed.
- SQLite-backed single-slot-per-user storage (queue_db.py).
- Unlimited concurrent downloads across users; global FIFO upload queue in rub.py.
- Automatic 95 MB splitting above 99 MB + optional user toggle & part size (20/45/95 MB).
- Retryable upload failures keep the file on disk with retry/delete buttons.
- Sending a new file while one exists asks whether to replace and delete the old file.
- Response-first UX: immediate replies/answers before any network calls.
- English-only logs/comments/errors; clean natural Persian UI strings.
"""
import asyncio
import json
import os
import shutil
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import aiohttp
from dotenv import load_dotenv
from telethon import TelegramClient, events
from telethon.sessions import StringSession
from telethon.tl.custom import Message
from telethon.tl.functions.upload import GetFileRequest
from telethon.tl.types import (
    DocumentAttributeAudio,
    DocumentAttributeFilename,
    DocumentAttributeVideo,
    InputDocumentFileLocation,
    InputPhotoFileLocation,
    MessageMediaDocument,
    MessageMediaPhoto,
)

import queue_db as db

load_dotenv()

API_ID = int(os.getenv("API_ID", "0"))
API_HASH = os.getenv("API_HASH", "").strip()
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_USER_ID = int(os.getenv("ADMIN_USER_ID", "0"))

if not API_ID or not API_HASH or not BOT_TOKEN or not ADMIN_USER_ID:
    raise RuntimeError("API_ID, API_HASH, BOT_TOKEN, or ADMIN_USER_ID is missing in .env.")

BASE_DIR = Path(__file__).resolve().parent
DOWNLOAD_DIR = BASE_DIR / "downloads"
PARTS_DIR = DOWNLOAD_DIR / "parts"
SESSIONS_DIR = BASE_DIR / "sessions"
SESSION_FILE = BASE_DIR / "bot_session.txt"

DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
PARTS_DIR.mkdir(parents=True, exist_ok=True)
SESSIONS_DIR.mkdir(parents=True, exist_ok=True)

NUM_CONNECTIONS = 12
REQUESTS_PER_CONNECTION = 6
CHUNK_SIZE = 512 * 1024
MAX_DOWNLOAD_RETRIES = 2
STATE_TTL_SECONDS = 15 * 60
DISK_SAFETY_MARGIN_BYTES = 100 * 1024 * 1024
ACCOUNT_INFO_TIMEOUT_SEC = 12.0

# ─── Temporary in-memory state (with TTL) ────────────────────────────────────
pending_files: Dict[int, Dict[str, Any]] = {}          # original_msg_id -> file_info
login_state: Dict[int, Dict[str, Any]] = {}            # user_id -> state
grouped_replied: Dict[int, float] = {}                 # grouped_id -> timestamp

# ─── Active downloads in this process ────────────────────────────────────────
user_dl_workers: Dict[int, asyncio.Task] = {}          # user_id -> asyncio.Task
active_dl_cancel_events: Dict[int, asyncio.Event] = {} # task_id -> Event
_last_queue_texts: Dict[int, str] = {}                 # task_id -> last queue message text

# ─── Bot API HTTP (aiohttp + HTML) ───────────────────────────────────────────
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
            b = {"text": btn["text"], "callback_data": btn["callback_data"]}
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


async def bot_api_send(
    chat_id: int,
    text: str,
    reply_markup: Optional[dict] = None,
    parse_mode: str = "HTML",
) -> Optional[int]:
    payload: Dict[str, Any] = {
        "chat_id": int(chat_id),
        "text": text,
        "parse_mode": parse_mode,
    }
    if reply_markup is not None:
        payload["reply_markup"] = json.dumps(reply_markup)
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
) -> bool:
    if not chat_id or not message_id:
        return False
    payload: Dict[str, Any] = {
        "chat_id": int(chat_id),
        "message_id": int(message_id),
        "text": text,
        "parse_mode": parse_mode,
    }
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


# ─── Telegram bot session ────────────────────────────────────────────────────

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
                f"<b>گزارش خطای سیستم ({db.escape_html(stage)})</b>\n"
                f"جزئیات: <code>{db.escape_html(detail)}</code>\n"
                f"خطا: <code>{db.escape_html(error[:700])}</code>"
            ),
        )
    except Exception:
        pass


# ─── Per-user Rubika session helpers ─────────────────────────────────────────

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
                return {"name": f"{first} {last}".strip(), "phone": phone, "user_guid": guid}
            first = getattr(me, "first_name", "") or ""
            last = getattr(me, "last_name", "") or ""
            return {"name": f"{first} {last}".strip(), "phone": "", "user_guid": ""}
        finally:
            try:
                rub.disconnect()
            except Exception:
                pass
    except Exception as e:
        print(f"[Session] get_user_rubika_info error for {user_id}: {e}", flush=True)
        return None


def normalize_phone(raw: str) -> Optional[str]:
    s = raw.strip().replace(" ", "").replace("-", "")
    if s.startswith("+"):
        s = s[1:]
    if not s.isdigit():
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


def _has_enough_disk_space(file_size: int, part_bytes: int) -> bool:
    try:
        free = shutil.disk_usage(DOWNLOAD_DIR).free
        needed = int(file_size or 0) + (int(part_bytes) if part_bytes > 0 else 0) + DISK_SAFETY_MARGIN_BYTES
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


# ─── Keyboards & UI helpers ──────────────────────────────────────────────────

def is_admin_user(user_id: int) -> bool:
    return int(user_id) == int(ADMIN_USER_ID)


def get_main_keyboard(is_admin: bool = False) -> dict:
    row1 = [{"text": "مدیریت اکانت"}, {"text": "فایل من"}]
    row2 = [{"text": "تنظیمات"}]
    if is_admin:
        row2.append({"text": "پنل مدیریت"})
    return _make_reply_kb([row1, row2], resize=True, one_time=False)


def get_admin_panel_keyboard() -> dict:
    return _make_reply_kb(
        [
            [{"text": "آمار کلی"}, {"text": "کاربران"}],
            [{"text": "صف آپلود"}, {"text": "بازگشت"}],
        ],
        resize=True,
        one_time=False,
    )


def get_account_kb_none() -> dict:
    return _make_inline([
        [{"text": "افزودن اکانت", "callback_data": "acct_add", "style": "success"}],
    ])


def get_account_kb_connected() -> dict:
    return _make_inline([
        [{"text": "حذف و خروج از اکانت", "callback_data": "acct_logout", "style": "danger"}],
    ])


def get_logout_confirm_kb() -> dict:
    return _make_inline([
        [
            {"text": "بله، خارج شو", "callback_data": "acct_logout_confirm", "style": "danger"},
            {"text": "انصراف", "callback_data": "acct_logout_cancel", "style": "primary"},
        ]
    ])


def get_phone_confirm_kb() -> dict:
    return _make_inline([
        [
            {"text": "تأیید", "callback_data": "phone_confirm_yes", "style": "success"},
            {"text": "ویرایش", "callback_data": "phone_confirm_edit", "style": "primary"},
        ]
    ])


def get_add_account_kb() -> dict:
    return _make_reply_kb(
        [
            [{"text": "ارسال شماره", "request_contact": True}],
            [{"text": "انصراف", "style": "danger"}],
        ],
        resize=True,
        one_time=False,
    )


def get_login_cancel_kb() -> dict:
    return _make_reply_kb([[{"text": "انصراف", "style": "danger"}]], one_time=False)


def get_send_confirm_kb(original_msg_id: int, file_size: int, split_enabled: bool, part_mb: int) -> dict:
    rows = [
        [{"text": "ارسال به پیام‌های ذخیره‌شده", "callback_data": f"send_save:{original_msg_id}", "style": "success"}],
    ]
    if file_size <= db.AUTO_SPLIT_THRESHOLD_BYTES:
        if split_enabled:
            toggle_text = f"تکه‌بندی: روشن ({db.to_fa_digits(part_mb)} مگابایت)"
            toggle_style = "primary"
        else:
            toggle_text = "تکه‌بندی: خاموش"
            toggle_style = ""
        btn = {"text": toggle_text, "callback_data": f"toggle_file_split:{original_msg_id}"}
        if toggle_style:
            btn["style"] = toggle_style
        rows.append([btn])
    rows.append([{"text": "انصراف", "callback_data": f"send_cancel:{original_msg_id}", "style": "danger"}])
    return _make_inline(rows)


def get_replace_confirm_kb(original_msg_id: int) -> dict:
    return _make_inline([
        [{"text": "حذف قبلی و دریافت جدید", "callback_data": f"replace_yes:{original_msg_id}", "style": "danger"}],
        [{"text": "نگه‌داشتن فایل قبلی", "callback_data": f"replace_no:{original_msg_id}", "style": "primary"}],
    ])


def get_task_cancel_kb(task_id: int, label: str = "لغو") -> dict:
    return _make_inline([
        [{"text": label, "callback_data": f"cancel_task:{task_id}", "style": "danger"}]
    ])


def get_task_retry_kb(task_id: int) -> dict:
    return _make_inline([
        [
            {"text": "تلاش مجدد", "callback_data": f"retry_task:{task_id}", "style": "success"},
            {"text": "حذف فایل", "callback_data": f"delete_task:{task_id}", "style": "danger"},
        ]
    ])


def get_settings_kb(split_enabled: bool, part_mb: int) -> dict:
    toggle_label = "تکه‌بندی دستی: روشن" if split_enabled else "تکه‌بندی دستی: خاموش"
    toggle_style = "success" if split_enabled else "primary"

    def _size_btn(mb: int) -> dict:
        selected = part_mb == mb
        b = {
            "text": f"{db.to_fa_digits(mb)} مگابایت{' (انتخاب‌شده)' if selected else ''}",
            "callback_data": f"set_part_mb:{mb}",
        }
        if selected:
            b["style"] = "primary"
        return b

    return _make_inline([
        [{"text": toggle_label, "callback_data": "toggle_split", "style": toggle_style}],
        [_size_btn(20), _size_btn(45), _size_btn(95)],
    ])


def format_progress_bar(percent: float, width: int = 16) -> str:
    percent = max(0.0, min(100.0, percent))
    filled = int(width * percent / 100)
    return "█" * filled + "░" * (width - filled)


def _status_label_fa(status: str, queue_pos: int = 0, total_queued: int = 0) -> str:
    if status == "waiting_download":
        return "در انتظار دانلود"
    if status == "downloading":
        return "در حال دانلود"
    if status == "queued":
        if queue_pos and total_queued:
            return f"در صف آپلود (نفر {db.to_fa_digits(queue_pos)} از {db.to_fa_digits(total_queued)})"
        return "در صف آپلود"
    if status == "uploading":
        return "در حال آپلود"
    if status == "failed_upload":
        return "ناموفق (آماده‌ی تلاش مجدد)"
    if status == "done":
        return "موفق"
    if status == "cancelled":
        return "لغو یا حذف‌شده"
    return "ناموفق"


def _build_send_confirm_text(file_info: Dict[str, Any], split_enabled: bool, part_mb: int) -> str:
    file_size = int(file_info.get("file_size") or 0)
    file_name = file_info.get("file_name") or "file"
    type_label = {
        "photo": "عکس",
        "video": "ویدیو",
        "audio": "فایل صوتی",
        "voice": "پیام صوتی",
        "document": "سند",
    }.get(file_info.get("media_type", "document"), "فایل")

    part_bytes, total_parts = db.compute_split_plan(file_size, split_enabled, part_mb)
    lines = [
        f"<b>{type_label} آماده ارسال به پیام‌های ذخیره‌شده روبیکا است</b>",
        "",
        f"نام فایل: <code>{db.escape_html(file_name)}</code>",
    ]
    if file_size > 0:
        lines.append(f"حجم: {db.format_size_fa(file_size)}")

    if file_size > db.AUTO_SPLIT_THRESHOLD_BYTES:
        eff_mb = part_bytes // (1000 * 1000)
        lines.append(
            f"تکه‌بندی: خودکار در {db.to_fa_digits(total_parts)} بخش ({db.to_fa_digits(eff_mb)} مگابایتی) "
            "چون حجم از ۹۹ مگابایت بیشتر است."
        )
    elif total_parts > 1:
        eff_mb = part_bytes // (1000 * 1000)
        lines.append(f"تکه‌بندی: روشن ({db.to_fa_digits(total_parts)} بخش {db.to_fa_digits(eff_mb)} مگابایتی)")
    elif split_enabled:
        lines.append("تکه‌بندی: روشن است، ولی این فایل کوچک‌تر از اندازه‌ی بخش انتخاب‌شده است و یک‌جا ارسال می‌شود.")
    else:
        lines.append("تکه‌بندی: خاموش")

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


# ─── Settings screen ─────────────────────────────────────────────────────────

async def show_settings(chat_id: int, user_id: int, edit_msg_id: Optional[int] = None) -> None:
    s = db.get_user_settings(user_id)
    split_enabled = s["split_enabled"]
    part_mb = s["split_part_mb"]
    state_text = "روشن" if split_enabled else "خاموش"
    text = (
        "<b>تنظیمات تکه‌بندی فایل‌ها</b>\n\n"
        f"وضعیت تکه‌بندی دستی: {state_text}\n"
        f"اندازه‌ی هر بخش: {db.to_fa_digits(part_mb)} مگابایت\n\n"
        "فایل‌های بزرگ‌تر از ۹۹ مگابایت همیشه به‌صورت خودکار به بخش‌های ۹۵ مگابایتی "
        "(یا اندازه‌ی کوچک‌تر انتخاب‌شده) تقسیم می‌شوند. "
        "بخش‌ها با پسوند <code>.001</code> و <code>.002</code> ارسال می‌شوند "
        "و با برنامه‌هایی مثل ZArchiver یا 7-Zip دوباره یکی می‌شوند."
    )
    markup = get_settings_kb(split_enabled, part_mb)
    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
    else:
        await bot_api_send(chat_id, text, reply_markup=markup)


# ─── Account management (response-first!) ─────────────────────────────────────

async def show_account_management(chat_id: int, user_id: int, edit_msg_id: Optional[int] = None) -> None:
    if not user_has_session(user_id):
        text = (
            "<b>مدیریت اکانت روبیکا</b>\n\n"
            "فعلاً هیچ اکانتی متصل نیست. برای شروع، از دکمه‌ی «افزودن اکانت» استفاده کنید."
        )
        markup = get_account_kb_none()
        if edit_msg_id:
            await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
        else:
            await bot_api_send(chat_id, text, reply_markup=markup)
        return

    # Reply immediately FIRST before calling Rubika network API
    slot = db.get_user_slot_task(user_id)
    saved_note = ""
    if slot:
        saved_note = f"\nفایل فعلی روی سرور: <code>#{slot['id']}</code> ({_status_label_fa(slot['status'], slot.get('queue_pos', 0), slot.get('total_queued', 0))})"
    loading_text = (
        "<b>مدیریت اکانت روبیکا</b>\n\n"
        "یک اکانت روبیکا ثبت شده است. در حال دریافت اطلاعات از روبیکا..."
        f"{saved_note}"
    )
    markup = get_account_kb_connected()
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
            phone_line = f"\nشماره: <code>{phone}</code>" if phone else ""
            final_text = (
                "<b>مدیریت اکانت روبیکا</b>\n\n"
                "وضعیت: متصل\n"
                f"نام: {name}{phone_line}{saved_note}"
            )
        elif timed_out:
            final_text = (
                "<b>مدیریت اکانت روبیکا</b>\n\n"
                "یک اکانت ثبت شده است، اما روبیکا در این لحظه پاسخ نداد. کمی بعد دوباره امتحان کنید."
                f"{saved_note}"
            )
        else:
            final_text = (
                "<b>مدیریت اکانت روبیکا</b>\n\n"
                "یک اکانت ثبت شده است، اما دریافت اطلاعاتش ممکن نشد. اگر آپلود هم خطا داد، خارج شوید و دوباره وارد شوید."
                f"{saved_note}"
            )
        await bot_api_edit(chat_id, msg_id, final_text, reply_markup=markup, important=True)

    asyncio.create_task(_fetch_and_update())


# ─── My file & admin views ───────────────────────────────────────────────────

def _format_my_file_view(task: Optional[Dict[str, Any]]):
    if not task:
        return (
            "<b>فایل من</b>\n\n"
            "الان فایلی از شما روی سرور نیست. هر فایلی بفرستید، اینجا نمایش داده می‌شود."
        ), _make_inline([[{"text": "به‌روزرسانی", "callback_data": "myfiles_refresh", "style": "primary"}]])

    tid = task["id"]
    nm = task.get("stored_name") or task.get("file_name") or "file"
    st = task["status"]
    st_fa = _status_label_fa(st, task.get("queue_pos", 0), task.get("total_queued", 0))
    total_parts = int(task.get("total_parts") or 1)
    uploaded_parts = int(task.get("uploaded_parts") or 0)
    current_part = int(task.get("current_part") or 0)

    lines = [
        "<b>فایل من</b>",
        "",
        f"کد فایل: <code>#{tid}</code>",
        f"نام فایل: <code>{db.escape_html(nm)}</code>",
        f"حجم: {db.format_size_fa(task.get('file_size', 0))}",
        f"وضعیت: {st_fa}",
    ]
    if total_parts > 1:
        if st == "uploading" and current_part > 0:
            lines.append(f"پیشرفت بخش‌ها: در حال ارسال بخش {db.to_fa_digits(current_part)} از {db.to_fa_digits(total_parts)}")
        else:
            lines.append(f"پیشرفت بخش‌ها: {db.to_fa_digits(uploaded_parts)} از {db.to_fa_digits(total_parts)}")

    if task.get("cancel_requested") and st in ("downloading", "uploading"):
        lines.append("درخواست لغو ثبت شده و در حال توقف است.")
        rows = [[{"text": "به‌روزرسانی", "callback_data": "myfiles_refresh", "style": "primary"}]]
    elif st == "failed_upload":
        rows = [
            [
                {"text": "تلاش مجدد", "callback_data": f"retry_task:{tid}", "style": "success"},
                {"text": "حذف فایل", "callback_data": f"delete_task:{tid}", "style": "danger"},
            ],
            [{"text": "به‌روزرسانی", "callback_data": "myfiles_refresh", "style": "primary"}],
        ]
    else:
        rows = [
            [{"text": "لغو و حذف فایل", "callback_data": f"cancel_task:{tid}", "style": "danger"}],
            [{"text": "به‌روزرسانی", "callback_data": "myfiles_refresh", "style": "primary"}],
        ]
    return "\n".join(lines), _make_inline(rows)


async def show_my_files(chat_id: int, user_id: int, edit_msg_id: Optional[int] = None) -> None:
    task = db.get_user_slot_task(user_id)
    text, markup = _format_my_file_view(task)
    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
    else:
        await bot_api_send(chat_id, text, reply_markup=markup)


async def show_admin_queue(chat_id: int, edit_msg_id: Optional[int] = None) -> None:
    tasks = db.get_all_active_tasks()
    if not tasks:
        text = "<b>صف فعلی سیستم</b>\n\nهیچ فایل فعالی روی سرور نیست."
        markup = _make_inline([[{"text": "به‌روزرسانی", "callback_data": "adminqueue_refresh", "style": "primary"}]])
    else:
        lines = [f"<b>صف فعلی سیستم</b> ({db.to_fa_digits(len(tasks))} فایل)"]
        buttons = []
        for t in tasks[:15]:
            tid = t["id"]
            nm = t.get("stored_name") or t.get("file_name") or "file"
            short_nm = nm[:26] + "..." if len(nm) > 29 else nm
            st_fa = _status_label_fa(t["status"], t.get("queue_pos", 0), t.get("total_queued", 0))
            parts_info = ""
            if int(t.get("total_parts") or 1) > 1:
                parts_info = f"\nبخش‌ها: {db.to_fa_digits(t.get('uploaded_parts', 0))} از {db.to_fa_digits(t['total_parts'])}"
            lines.append(
                f"\nکد: <code>#{tid}</code> | کاربر: <code>{t['user_id']}</code>\n"
                f"نام: <code>{db.escape_html(short_nm)}</code> ({db.format_size_fa(t.get('file_size', 0))})\n"
                f"وضعیت: {st_fa}{parts_info}"
            )
            if not t.get("cancel_requested"):
                if t["status"] == "failed_upload":
                    buttons.append([
                        {"text": f"تلاش مجدد #{tid}", "callback_data": f"retry_task:{tid}", "style": "success"},
                        {"text": f"حذف #{tid}", "callback_data": f"delete_task:{tid}", "style": "danger"},
                    ])
                else:
                    buttons.append([
                        {"text": f"لغو #{tid}", "callback_data": f"cancel_task:{tid}", "style": "danger"}
                    ])
        if len(tasks) > 15:
            lines.append(f"\nو {db.to_fa_digits(len(tasks) - 15)} مورد دیگر.")
        buttons.append([{"text": "به‌روزرسانی", "callback_data": "adminqueue_refresh", "style": "primary"}])
        text = "\n".join(lines)
        markup = _make_inline(buttons)

    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
    else:
        await bot_api_send(chat_id, text, reply_markup=markup)


def _opt_dur(val: Any) -> str:
    return db.format_duration_persian(float(val)) if val and float(val) > 0 else "ندارد"


def _opt_spd(val: Any) -> str:
    return db.format_speed_fa(float(val)) if val and float(val) > 0 else "ندارد"


def _opt_size(val: Any) -> str:
    return db.format_size_fa(int(val)) if val and int(val) > 0 else "ندارد"


def format_stats_message(snap: Dict[str, Any]) -> str:
    total_done = snap["total_done"]
    total_failed_dl = snap["total_failed_dl"]
    total_failed_ul = snap["total_failed_ul"]
    total_failed = snap["total_failed"]
    total_cancelled = snap["total_cancelled"]
    counts = snap["counts"]
    ul = snap["ul"]
    dl = snap["dl"]

    finished = total_done + total_failed
    rate = f"{db.to_fa_digits(f'{(total_done / finished * 100):.1f}')} درصد" if finished > 0 else "ندارد"

    type_labels = {
        "photo": "عکس",
        "video": "ویدیو",
        "audio": "صدا",
        "voice": "پیام صوتی",
        "document": "سند",
    }
    type_lines = [
        f"  {label}: {db.to_fa_digits(snap['file_types'].get(ft, 0))}"
        for ft, label in type_labels.items()
        if snap["file_types"].get(ft, 0) > 0
    ]
    types_str = "\n".join(type_lines) if type_lines else "  آماری ثبت نشده است."

    recent_str = ""
    if snap["recent_files"]:
        r_lines = ["", "<b>پنج فایل اخیر:</b>"]
        for f in snap["recent_files"]:
            nm = f.get("stored_name") or f.get("file_name") or "file"
            if len(nm) > 28:
                nm = nm[:25] + "..."
            st_fa = _status_label_fa(f.get("status", ""))
            r_lines.append(
                f"  کد <code>#{f['id']}</code> | کاربر <code>{f['user_id']}</code> | "
                f"<code>{db.escape_html(nm)}</code> ({db.format_size_fa(f.get('file_size', 0))})\n"
                f"  دانلود: {_opt_dur(f.get('dl_duration'))} | آپلود: {_opt_dur(f.get('ul_duration'))} | وضعیت: {st_fa}"
            )
        recent_str = "\n" + "\n".join(r_lines)

    eta_str = f"حدود {db.format_duration_persian(snap['eta_queue_sec'])}" if snap["eta_queue_sec"] > 0 else "خالی"

    return (
        "<b>آمار کلی ربات</b>\n\n"
        f"موفق: {db.to_fa_digits(total_done)}\n"
        f"ناموفق: {db.to_fa_digits(total_failed)} "
        f"(دانلود: {db.to_fa_digits(total_failed_dl)}، آپلود: {db.to_fa_digits(total_failed_ul)})\n"
        f"لغو یا حذف‌شده: {db.to_fa_digits(total_cancelled)}\n"
        f"نرخ موفقیت بدون لغو: {rate}\n"
        f"کل کاربران: {db.to_fa_digits(snap['total_users'])}\n\n"
        "<b>آپلودهای موفق:</b>\n"
        f"  حجم کل: {db.format_size_fa(ul.get('total_bytes', 0))}\n"
        f"  میانگین سرعت: {_opt_spd(ul.get('avg_spd'))}\n"
        f"  بیشترین سرعت: {_opt_spd(ul.get('max_spd'))}\n"
        f"  کمترین سرعت: {_opt_spd(ul.get('min_spd'))}\n"
        f"  میانگین زمان: {_opt_dur(ul.get('avg_time'))}\n"
        f"  میانگین حجم: {_opt_size(ul.get('avg_size'))}\n\n"
        "<b>دانلودها:</b>\n"
        f"  حجم کل: {db.format_size_fa(dl.get('total_bytes', 0))}\n"
        f"  میانگین سرعت: {_opt_spd(dl.get('avg_spd'))}\n"
        f"  میانگین زمان: {_opt_dur(dl.get('avg_time'))}\n\n"
        "<b>نوع فایل‌ها:</b>\n"
        f"{types_str}\n\n"
        "<b>وضعیت لحظه‌ای سرور:</b>\n"
        f"  در حال آپلود: {db.to_fa_digits(counts['uploading'])}\n"
        f"  در صف آپلود: {db.to_fa_digits(counts['queued'])}\n"
        f"  در حال دانلود: {db.to_fa_digits(counts['downloading'])}\n"
        f"  نگه‌داشته‌شده برای تلاش مجدد: {db.to_fa_digits(counts['failed_upload'])}\n"
        f"  تخمین پایان صف: {eta_str}"
        f"{recent_str}"
    )


async def show_admin_panel(chat_id: int) -> None:
    snap = db.get_stats_snapshot()
    c = snap["counts"]
    finished = snap["total_done"] + snap["total_failed"]
    rate = f"{db.to_fa_digits(f'{(snap[\"total_done\"] / finished * 100):.1f}')} درصد" if finished > 0 else "ندارد"
    text = (
        "<b>پنل مدیریت</b>\n\n"
        f"در حال آپلود: {db.to_fa_digits(c['uploading'])}\n"
        f"در صف آپلود: {db.to_fa_digits(c['queued'])}\n"
        f"در حال دانلود: {db.to_fa_digits(c['downloading'])}\n"
        f"منتظر تلاش مجدد: {db.to_fa_digits(c['failed_upload'])}\n\n"
        f"کاربران: {db.to_fa_digits(snap['total_users'])}\n"
        f"موفق: {db.to_fa_digits(snap['total_done'])} | ناموفق: {db.to_fa_digits(snap['total_failed'])}\n"
        f"نرخ موفقیت: {rate}"
    )
    await bot_api_send(chat_id, text, reply_markup=get_admin_panel_keyboard())


async def _send_long_html(chat_id: int, text: str, reply_markup: Optional[dict] = None) -> None:
    if len(text) <= 3900:
        await bot_api_send(chat_id, text, reply_markup=reply_markup)
        return
    chunks: List[str] = []
    current = ""
    for line in text.splitlines(keepends=True):
        if len(current) + len(line) > 3900:
            chunks.append(current)
            current = line
        else:
            current += line
    if current:
        chunks.append(current)
    for i, ch in enumerate(chunks):
        await bot_api_send(chat_id, ch, reply_markup=(reply_markup if i == len(chunks) - 1 else None))


async def show_admin_stats(chat_id: int) -> None:
    await _send_long_html(chat_id, format_stats_message(db.get_stats_snapshot()), reply_markup=get_admin_panel_keyboard())


async def show_admin_users(chat_id: int) -> None:
    snap = db.get_stats_snapshot()
    users = snap["users"]
    if not users:
        await bot_api_send(chat_id, "هنوز کاربری ثبت نشده است.", reply_markup=get_admin_panel_keyboard())
        return
    lines = [f"<b>کاربران</b> ({db.to_fa_digits(len(users))} نفر)\n"]
    for u in users:
        uid = u["user_id"]
        sess_state = "متصل" if user_has_session(int(uid)) else "بدون نشست"
        lines.append(
            f"شناسه: <code>{uid}</code> ({sess_state})\n"
            f"  فایل‌ها: {db.to_fa_digits(u['total_files'])} | "
            f"موفق: {db.to_fa_digits(u['success_cnt'])} | "
            f"ناموفق: {db.to_fa_digits(u['failed_cnt'])} | "
            f"لغو: {db.to_fa_digits(u['cancelled_cnt'])}\n"
            f"  حجم دانلود: {db.format_size_fa(u['bytes_dl'])} | "
            f"حجم آپلود: {db.format_size_fa(u['bytes_ul'])}\n"
        )
    await _send_long_html(chat_id, "\n".join(lines), reply_markup=get_admin_panel_keyboard())


# ─── Parallel MTProto download ───────────────────────────────────────────────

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

    chunk_queue = list(range(num_parts))
    queue_lock = asyncio.Lock()
    loop = asyncio.get_running_loop()

    async def connection_worker(sender, sem):
        while True:
            async with queue_lock:
                if not chunk_queue or cancel_event.is_set() or failed[0]:
                    return
                idx = chunk_queue.pop(0)
            offset = idx * CHUNK_SIZE
            async with sem:
                if cancel_event.is_set():
                    return
                try:
                    result = await sender.send(
                        GetFileRequest(location=location, offset=offset, limit=CHUNK_SIZE, cdn_supported=False)
                    )
                    chunk_data = result.bytes
                    await loop.run_in_executor(None, lambda d=chunk_data, o=offset: os.pwrite(fd, d, o))
                    bytes_done[0] += len(chunk_data)
                    if on_progress:
                        try:
                            await on_progress(bytes_done[0], file_size)
                        except Exception:
                            pass
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    failed[0] = True
                    print(f"[Download] Chunk {idx} error: {e}", flush=True)
                    return

    workers = [
        asyncio.create_task(connection_worker(s, asyncio.Semaphore(REQUESTS_PER_CONNECTION)))
        for s in senders
    ]
    try:
        await asyncio.gather(*workers)
    finally:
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
    total_parts: int,
    uploaded_parts: int,
) -> str:
    eta_sec = db.estimate_upload_seconds(file_size)
    if eta_sec and uploaded_parts > 0 and total_parts > 1:
        eta_sec = eta_sec * ((total_parts - uploaded_parts) / total_parts)
    pos_line = (
        f"نفر {db.to_fa_digits(pos)} از {db.to_fa_digits(total)}"
        if total > 1
        else "نوبت بعدی"
    )
    lines = [
        "<b>در صف آپلود روبیکا</b>",
        "",
        f"کد فایل: <code>#{task_id}</code>",
        f"نام فایل: <code>{db.escape_html(display_name)}</code>",
        f"حجم: {db.format_size_fa(file_size)}",
    ]
    if total_parts > 1:
        lines.append(f"تعداد بخش‌ها: {db.to_fa_digits(total_parts)} (ارسال‌شده: {db.to_fa_digits(uploaded_parts)})")
    lines.append(f"جایگاه در صف: {pos_line}")
    if eta_sec:
        lines.append(f"تخمین زمان آپلود: حدود {db.format_duration_persian(eta_sec)}")
    return "\n".join(lines)


async def progress_display_task(
    task_id: int,
    chat_id: int,
    status_msg_id: int,
    progress_state: Dict[str, int],
    cancel_event: asyncio.Event,
    done_event: asyncio.Event,
    display_name: str,
    total_parts: int,
) -> None:
    start_time = time.time()
    last_sample_time = start_time
    last_bytes = 0
    prev_text = ""
    smooth_remaining = 0.0
    first_calc = True
    last_wall_tick = time.time()

    while not done_event.is_set():
        if db.is_cancel_requested(task_id):
            cancel_event.set()
            return
        if cancel_event.is_set():
            return

        current = progress_state.get("downloaded", 0)
        total = progress_state.get("total", 1) or 1
        now = time.time()
        interval = now - last_sample_time
        speed = 0.0
        if interval >= 0.5:
            speed = (current - last_bytes) / interval
            last_bytes = current
            last_sample_time = now

        percent = min((current / total) * 100.0, 100.0)
        if speed > 0 and current < total:
            actual_remaining = (total - current) / speed
            if first_calc:
                smooth_remaining = actual_remaining
                first_calc = False
                last_wall_tick = now
            else:
                wall_elapsed = now - last_wall_tick
                last_wall_tick = now
                smooth_remaining = max(smooth_remaining - wall_elapsed, 0.0)
                diff = actual_remaining - smooth_remaining
                if abs(diff) > max(smooth_remaining * 0.10, 10.0):
                    smooth_remaining = smooth_remaining + diff * 0.30
            time_str = db.format_duration_persian(smooth_remaining)
        elif percent >= 100.0:
            time_str = "پایان"
        else:
            time_str = "در حال محاسبه..."

        speed_str = db.format_speed_fa(speed) if speed > 0 else "در حال محاسبه..."
        parts_line = (
            f"\nپس از دانلود در {db.to_fa_digits(total_parts)} بخش ارسال می‌شود."
            if total_parts > 1
            else ""
        )
        text = (
            "<b>در حال دانلود از تلگرام</b>\n\n"
            f"کد فایل: <code>#{task_id}</code>\n"
            f"نام فایل: <code>{db.escape_html(display_name)}</code>\n"
            f"پیشرفت: {db.to_fa_digits(f'{percent:.1f}')} درصد\n"
            f"حجم: {db.format_size_fa(current)} از {db.format_size_fa(total)}\n"
            f"سرعت: {speed_str}\n"
            f"زمان باقی‌مانده: {time_str}{parts_line}\n"
            f"<code>{format_progress_bar(percent)}</code>"
        )
        if text != prev_text:
            ok = await bot_api_edit(
                chat_id,
                status_msg_id,
                text,
                reply_markup=get_task_cancel_kb(task_id, "لغو دانلود"),
            )
            if ok:
                prev_text = text

        await asyncio.sleep(1.5)


async def _run_single_download(task: Dict[str, Any]) -> None:
    task_id = int(task["id"])
    user_id = int(task["user_id"])
    chat_id = int(task["chat_id"])
    original_msg_id = int(task["original_msg_id"])
    status_msg_id = int(task["status_msg_id"] or 0)
    file_name = task["file_name"]
    file_size = int(task.get("file_size") or 0)
    part_bytes = int(task.get("split_part_bytes") or 0)
    total_parts = max(int(task.get("total_parts") or 1), 1)

    stored_name = db.make_safe_stored_name(file_name, task_id)
    download_path = DOWNLOAD_DIR / stored_name
    db.set_task_file(task_id, stored_name, str(download_path))

    if not status_msg_id:
        status_msg_id = await bot_api_send(
            chat_id,
            f"در حال آماده‌سازی دانلود...\nکد فایل: <code>#{task_id}</code>",
            reply_markup=get_task_cancel_kb(task_id, "لغو دانلود"),
        ) or 0
        if status_msg_id:
            db.set_task_status_msg(task_id, status_msg_id)

    cancel_event = asyncio.Event()
    active_dl_cancel_events[task_id] = cancel_event
    monitor_task: Optional[asyncio.Task] = None
    actual_path: Optional[Path] = None
    download_success = False
    dl_start_time = time.time()
    last_error = ""

    try:
        if not user_has_session(user_id):
            db.mark_task_failed_final(task_id, "session_removed", "User session missing before download", stage="session")
            if status_msg_id:
                await bot_api_edit(
                    chat_id,
                    status_msg_id,
                    "نشست روبیکا یافت نشد. دانلود متوقف شد؛ دوباره وارد اکانت شوید.",
                    reply_markup=_empty_inline(),
                    important=True,
                )
            return

        if not _has_enough_disk_space(file_size, part_bytes):
            db.mark_task_failed_final(task_id, "disk_full", "Insufficient disk space", stage="download")
            if status_msg_id:
                await bot_api_edit(
                    chat_id,
                    status_msg_id,
                    "فضای خالی سرور برای دریافت این فایل کافی نیست. کمی بعد دوباره امتحان کنید.",
                    reply_markup=_empty_inline(),
                    important=True,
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
                monitor_task = asyncio.create_task(
                    progress_display_task(
                        task_id=task_id,
                        chat_id=chat_id,
                        status_msg_id=status_msg_id,
                        progress_state=progress_state,
                        cancel_event=cancel_event,
                        done_event=done_event,
                        display_name=stored_name,
                        total_parts=total_parts,
                    )
                )
                original_msg = await client.get_messages(chat_id, ids=original_msg_id)
                if not original_msg or not original_msg.media:
                    raise RuntimeError("Original Telegram message not found or media deleted.")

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
                if monitor_task and not monitor_task.done():
                    monitor_task.cancel()
                    try:
                        await monitor_task
                    except asyncio.CancelledError:
                        pass

                if cancel_event.is_set() or db.is_cancel_requested(task_id):
                    cancel_event.set()
                    break

                if not result_path or not result_path.exists():
                    raise RuntimeError("Download returned no file.")

                actual_path = result_path
                actual_size = actual_path.stat().st_size
                if actual_size == 0:
                    raise RuntimeError("Downloaded file is empty.")
                if file_size > 0 and actual_size < file_size * 0.8:
                    raise RuntimeError(
                        f"Incomplete download ({db.format_size(actual_size)} / {db.format_size(file_size)})."
                    )
                download_success = True
                break

            except asyncio.CancelledError:
                done_event.set()
                cancel_event.set()
                break
            except Exception as e:
                done_event.set()
                last_error = str(e)
                if monitor_task and not monitor_task.done():
                    monitor_task.cancel()
                    try:
                        await monitor_task
                    except asyncio.CancelledError:
                        pass
                if cancel_event.is_set() or db.is_cancel_requested(task_id):
                    cancel_event.set()
                    break
                if attempt < MAX_DOWNLOAD_RETRIES and "not found" not in last_error.lower():
                    if status_msg_id:
                        await bot_api_edit(
                            chat_id,
                            status_msg_id,
                            (
                                f"دانلود در تلاش {db.to_fa_digits(attempt)} ناموفق بود. "
                                "در حال تلاش دوباره..."
                            ),
                            reply_markup=get_task_cancel_kb(task_id, "لغو دانلود"),
                        )
                    download_path.unlink(missing_ok=True)
                    actual_path = None
                    await asyncio.sleep(2)
                    continue
                break

        if cancel_event.is_set() or db.is_cancel_requested(task_id):
            download_path.unlink(missing_ok=True)
            db.mark_task_cancelled(task_id)
            if status_msg_id:
                await bot_api_edit(
                    chat_id,
                    status_msg_id,
                    (
                        "<b>دانلود لغو شد و فایل پاک شد</b>\n\n"
                        f"کد فایل: <code>#{task_id}</code>\n"
                        f"نام فایل: <code>{db.escape_html(stored_name)}</code>"
                    ),
                    reply_markup=_empty_inline(),
                    important=True,
                )
            return

        if download_success and actual_path and actual_path.exists():
            dl_duration = max(time.time() - dl_start_time, 0.1)
            actual_size = actual_path.stat().st_size
            dl_speed = actual_size / dl_duration

            # Recompute split plan from the actual downloaded byte count
            settings = db.get_user_settings(user_id)
            part_bytes, total_parts = db.compute_split_plan(
                actual_size,
                split_enabled=bool(part_bytes > 0) or settings["split_enabled"],
                split_part_mb=(part_bytes // (1000 * 1000)) if part_bytes > 0 else settings["split_part_mb"],
            )

            pos = db.mark_task_queued(
                task_id=task_id,
                file_path=str(actual_path),
                file_size=actual_size,
                dl_duration=dl_duration,
                dl_speed=dl_speed,
                split_part_bytes=part_bytes,
                total_parts=total_parts,
            )
            if pos is None:
                actual_path.unlink(missing_ok=True)
                if status_msg_id:
                    await bot_api_edit(
                        chat_id,
                        status_msg_id,
                        (
                            "<b>عملیات لغو شد و فایل پاک شد</b>\n\n"
                            f"کد فایل: <code>#{task_id}</code>"
                        ),
                        reply_markup=_empty_inline(),
                        important=True,
                    )
                return

            _, total_q = db.get_queue_position(task_id)
            q_text = _format_queued_text(task_id, stored_name, pos, total_q, actual_size, total_parts, 0)
            _last_queue_texts[task_id] = q_text
            if status_msg_id:
                await bot_api_edit(
                    chat_id,
                    status_msg_id,
                    q_text,
                    reply_markup=get_task_cancel_kb(task_id, "لغو از صف"),
                    important=True,
                )
            return

        # Download failure
        download_path.unlink(missing_ok=True)
        err_msg = last_error or "Unknown download error"
        db.mark_task_failed_final(task_id, "download_error", err_msg, stage="download")
        if "not found" in err_msg.lower():
            user_err = "پیام اصلی پیدا نشد یا حذف شده است. فایل را دوباره بفرستید."
        else:
            user_err = "دانلود از تلگرام انجام نشد. لطفاً دوباره فایل را بفرستید."
        if status_msg_id:
            await bot_api_edit(
                chat_id,
                status_msg_id,
                (
                    "<b>دانلود ناموفق بود</b>\n\n"
                    f"کد فایل: <code>#{task_id}</code>\n"
                    f"{user_err}"
                ),
                reply_markup=_empty_inline(),
                important=True,
            )
        await send_error_report("download", f"#{task_id} - {stored_name}", err_msg)

    except Exception as e:
        download_path.unlink(missing_ok=True)
        db.mark_task_failed_final(task_id, "download_exception", str(e), stage="download")
        if status_msg_id:
            await bot_api_edit(
                chat_id,
                status_msg_id,
                (
                    "<b>دانلود با خطا متوقف شد</b>\n\n"
                    f"کد فایل: <code>#{task_id}</code>\n"
                    "لطفاً دوباره فایل را بفرستید."
                ),
                reply_markup=_empty_inline(),
                important=True,
            )
        await send_error_report("download", f"#{task_id} - {stored_name}", str(e))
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
            chat_id,
            status_msg_id,
            "برای ارسال فایل ابتدا باید اکانت روبیکا را متصل کنید.",
            reply_markup=get_account_kb_none(),
        )
        return

    file_size = int(file_info.get("file_size") or 0)
    use_split = bool(file_info.get("split_enabled", False))
    part_mb = int(file_info.get("split_part_mb") or db.DEFAULT_SPLIT_PART_MB)
    part_bytes, total_parts = db.compute_split_plan(file_size, use_split, part_mb)

    new_task_id, other_task = db.create_or_replace_task(
        user_id=user_id,
        chat_id=chat_id,
        original_msg_id=original_msg_id,
        file_name=file_info.get("file_name", "file"),
        caption=file_info.get("caption", ""),
        file_type=file_info.get("media_type", "document"),
        file_size=file_size,
        user_session=get_user_session_name(user_id),
        split_part_bytes=part_bytes,
        total_parts=total_parts,
        status_msg_id=status_msg_id,
        replace_existing=replace_existing,
    )

    if new_task_id is None and other_task is not None:
        # User already has a file on the server — ask for confirmation to replace
        file_info["created_at"] = time.time()
        pending_files[original_msg_id] = file_info
        old_name = other_task.get("stored_name") or other_task.get("file_name") or "file"
        old_status = _status_label_fa(
            other_task["status"],
            other_task.get("queue_pos", 0),
            other_task.get("total_queued", 0),
        )
        await bot_api_edit(
            chat_id,
            status_msg_id,
            (
                "<b>فقط یک فایل از شما می‌تواند روی سرور باشد</b>\n\n"
                f"فایل فعلی: <code>#{other_task['id']}</code> (<code>{db.escape_html(old_name)}</code>)\n"
                f"وضعیت فعلی: {old_status}\n\n"
                "می‌خواهید فایل قبلی پاک شود و این فایل جدید دانلود شود؟"
            ),
            reply_markup=get_replace_confirm_kb(original_msg_id),
        )
        return

    # Cleanup replaced task if one existed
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
            old_name = other_task.get("stored_name") or other_task.get("file_name") or "file"
            await bot_api_edit(
                chat_id,
                old_msg_id,
                (
                    "<b>این فایل با فایل جدید جایگزین و پاک شد</b>\n\n"
                    f"کد فایل: <code>#{old_id}</code>\n"
                    f"نام فایل: <code>{db.escape_html(old_name)}</code>"
                ),
                reply_markup=_empty_inline(),
            )

    stored_name = db.make_safe_stored_name(file_info.get("file_name", "file"), new_task_id)
    await bot_api_edit(
        chat_id,
        status_msg_id,
        (
            "<b>در حال شروع دانلود</b>\n\n"
            f"کد فایل: <code>#{new_task_id}</code>\n"
            f"نام فایل: <code>{db.escape_html(stored_name)}</code>"
        ),
        reply_markup=get_task_cancel_kb(new_task_id, "لغو"),
    )
    _ensure_user_download_worker(user_id)


# ─── Background monitors ─────────────────────────────────────────────────────

async def queue_position_monitor() -> None:
    while True:
        try:
            queued_tasks = db.get_queued_tasks_with_positions()
            active_ids = set()
            for t in queued_tasks:
                tid = int(t["id"])
                active_ids.add(tid)
                chat_id = int(t.get("chat_id") or 0)
                status_msg_id = int(t.get("status_msg_id") or 0)
                if not chat_id or not status_msg_id or t.get("cancel_requested"):
                    continue
                nm = t.get("stored_name") or t.get("file_name") or "file"
                text = _format_queued_text(
                    tid, nm, t["position"], t["total_queued"],
                    int(t.get("file_size") or 0),
                    int(t.get("total_parts") or 1),
                    int(t.get("uploaded_parts") or 0),
                )
                if _last_queue_texts.get(tid) != text:
                    ok = await bot_api_edit(
                        chat_id,
                        status_msg_id,
                        text,
                        reply_markup=get_task_cancel_kb(tid, "لغو از صف"),
                    )
                    if ok:
                        _last_queue_texts[tid] = text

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
                print(f"[TTL] Cleaned expired login state for user {uid}.", flush=True)
        except Exception as e:
            print(f"[state_cleanup_task] Exception: {e}", flush=True)


# ─── Rubika login flow (preserved from working version) ──────────────────────

async def handle_login_phone_input(event) -> None:
    user_id = event.sender_id
    text = (event.text or "").strip()
    state = login_state.get(user_id, {})
    from_contact = state.get("from_contact", False)
    phone = normalize_phone(text)
    if not phone:
        await bot_api_send(
            event.chat_id,
            "شماره واردشده معتبر نیست. لطفاً شماره‌ی موبایل ایرانی معتبر بفرستید.",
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
        f"شماره‌ی واردشده: <code>+{phone}</code>\n\nاین شماره درست است؟",
        reply_markup=get_phone_confirm_kb(),
    )


async def _proceed_send_otp(chat_id: int, user_id: int, phone: str) -> None:
    login_state[user_id]["state"] = "otp"
    login_state[user_id]["otp_attempts"] = 0
    login_state[user_id]["created_at"] = time.time()
    status_msg_id = await bot_api_send(chat_id, "در حال ارسال کد تأیید از روبیکا...")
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
            login_state[user_id]["created_at"] = time.time()
            hint_line = f"\nراهنما: <code>{hint}</code>" if hint else ""
            msg = f"این اکانت رمز دومرحله‌ای روبیکا دارد.{hint_line}\n\nلطفاً رمز را وارد کنید:"
            if status_msg_id:
                await bot_api_edit(chat_id, status_msg_id, msg, reply_markup=_empty_inline())
            await bot_api_send(chat_id, "برای برگشت از دکمه‌ی «انصراف» استفاده کنید.", reply_markup=get_login_cancel_kb())
            return

        public_key, private_key = Crypto.create_keys()
        login_state[user_id]["rubika_client"] = rub
        login_state[user_id]["phone_code_hash"] = getattr(send_result, "phone_code_hash", "")
        login_state[user_id]["public_key"] = public_key
        login_state[user_id]["private_key"] = private_key

        msg = f"کد تأیید به شماره‌ی <code>+{phone}</code> ارسال شد.\n\nکد ۶ رقمی را وارد کنید:"
        if status_msg_id:
            await bot_api_edit(chat_id, status_msg_id, msg, reply_markup=_empty_inline())
        await bot_api_send(chat_id, "کد فقط باید ۶ رقم عددی باشد.", reply_markup=get_login_cancel_kb())
    except Exception as e:
        print(f"[Login] send_code failed for {user_id}: {e}", flush=True)
        login_state.pop(user_id, None)
        _cleanup_incomplete_session(user_id)
        err_msg = "ارسال کد تأیید از روبیکا انجام نشد. کمی بعد دوباره امتحان کنید."
        if status_msg_id:
            await bot_api_edit(chat_id, status_msg_id, err_msg, reply_markup=_empty_inline())
        await bot_api_send(chat_id, "به منوی اصلی برگشتید.", reply_markup=get_main_keyboard(is_admin_user(user_id)))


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
    status_msg_id = await bot_api_send(event.chat_id, "در حال بررسی رمز...")
    try:
        send_result = await rub.send_code(phone_number=phone, pass_key=text)
        if getattr(send_result, "status", "") != "OK":
            hint = db.escape_html(getattr(send_result, "hint_pass_key", ""))
            hint_line = f"\nراهنما: <code>{hint}</code>" if hint else ""
            msg = f"رمز واردشده اشتباه است.{hint_line}\n\nدوباره وارد کنید:"
            if status_msg_id:
                await bot_api_edit(event.chat_id, status_msg_id, msg, reply_markup=_empty_inline())
            return
        public_key, private_key = Crypto.create_keys()
        login_state[user_id]["phone_code_hash"] = getattr(send_result, "phone_code_hash", "")
        login_state[user_id]["public_key"] = public_key
        login_state[user_id]["private_key"] = private_key
        login_state[user_id]["state"] = "otp"
        login_state[user_id]["created_at"] = time.time()
        msg = "کد تأیید ارسال شد. کد ۶ رقمی را وارد کنید:"
        if status_msg_id:
            await bot_api_edit(event.chat_id, status_msg_id, msg, reply_markup=_empty_inline())
    except Exception as e:
        print(f"[Login] passkey failed for {user_id}: {e}", flush=True)
        try:
            await rub.disconnect()
        except Exception:
            pass
        login_state.pop(user_id, None)
        _cleanup_incomplete_session(user_id)
        if status_msg_id:
            await bot_api_edit(event.chat_id, status_msg_id, "بررسی رمز انجام نشد. دوباره از «مدیریت اکانت» شروع کنید.", reply_markup=_empty_inline())
        await bot_api_send(event.chat_id, "به منوی اصلی برگشتید.", reply_markup=get_main_keyboard(is_admin_user(user_id)))


async def handle_login_otp_input(event) -> None:
    from Crypto.PublicKey import RSA
    from Crypto.Signature import pkcs1_15
    from rubpy.crypto import Crypto

    user_id = event.sender_id
    text = (event.text or "").strip()
    state = login_state.get(user_id, {})
    if not text.isdigit() or len(text) != 6:
        await bot_api_send(
            event.chat_id,
            "کد باید دقیقاً ۶ رقم باشد. دوباره وارد کنید:",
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
            "زمان ورود به پایان رسید. دوباره از «مدیریت اکانت» شروع کنید.",
            reply_markup=get_main_keyboard(is_admin_user(user_id)),
        )
        return

    status_msg_id = await bot_api_send(event.chat_id, "در حال تأیید کد...")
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

        done_msg = f"ورود انجام شد. اکانت «{db.escape_html(name)}» به ربات متصل است."
        if status_msg_id:
            await bot_api_edit(event.chat_id, status_msg_id, done_msg, reply_markup=_empty_inline())
        await bot_api_send(
            event.chat_id,
            "الان می‌توانید فایل‌هایتان را بفرستید.",
            reply_markup=get_main_keyboard(is_admin_user(user_id)),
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
            msg = f"کد واردشده اشتباه است. {db.to_fa_digits(remaining)} تلاش باقی مانده؛ دوباره وارد کنید:"
            if status_msg_id:
                await bot_api_edit(event.chat_id, status_msg_id, msg, reply_markup=_empty_inline())
        else:
            try:
                await rub.disconnect()
            except Exception:
                pass
            login_state.pop(user_id, None)
            _cleanup_incomplete_session(user_id)
            if attempts >= 3:
                msg = "سه بار کد اشتباه وارد شد. دوباره از «مدیریت اکانت» شروع کنید."
            else:
                msg = "تأیید کد انجام نشد. دوباره از «مدیریت اکانت» شروع کنید."
            if status_msg_id:
                await bot_api_edit(event.chat_id, status_msg_id, msg, reply_markup=_empty_inline())
            await bot_api_send(
                event.chat_id,
                "به منوی اصلی برگشتید.",
                reply_markup=get_main_keyboard(is_admin_user(user_id)),
            )


# ─── Telegram event handlers ─────────────────────────────────────────────────

@client.on(events.NewMessage(pattern=r"^/start$"))
async def start_handler(event: events.NewMessage.Event):
    if event.out:
        return
    user_id = event.sender_id
    db.touch_user(user_id)
    is_admin = is_admin_user(user_id)
    text = (
        "<b>ربات انتقال فایل از تلگرام به روبیکا</b>\n\n"
        "فایل‌ها فقط به پیام‌های ذخیره‌شده‌ی اکانت روبیکای خودتان ارسال می‌شوند.\n"
        "از «مدیریت اکانت» اکانت روبیکا را متصل کنید و بعد فایل بفرستید.\n\n"
        "نکته‌ها:\n"
        "• از هر کاربر هم‌زمان فقط یک فایل روی سرور نگه داشته می‌شود.\n"
        "• فایل‌های بزرگ‌تر از ۹۹ مگابایت خودکار در بخش‌های ۹۵ مگابایتی ارسال می‌شوند.\n"
        "• اگر آپلود خطا بخورد، فایل پاک نمی‌شود و می‌توانید دوباره تلاش کنید."
    )
    await bot_api_send(event.chat_id, text, reply_markup=get_main_keyboard(is_admin))


@client.on(events.NewMessage(func=lambda e: e.is_private and bool(e.contact)))
async def contact_handler(event: events.NewMessage.Event):
    if event.out:
        return
    user_id = event.sender_id
    state = login_state.get(user_id, {})
    if state.get("state") != "phone":
        return
    contact = event.message.contact
    phone = contact.phone_number if contact else ""
    normalized = normalize_phone(phone) if phone else None
    if not normalized:
        await bot_api_send(
            event.chat_id,
            "شماره‌ی دریافت‌شده معتبر نیست. لطفاً دستی وارد کنید:",
            reply_markup=get_add_account_kb(),
        )
        return
    login_state[user_id]["phone"] = normalized
    login_state[user_id]["from_contact"] = True
    await _proceed_send_otp(event.chat_id, user_id, normalized)


@client.on(events.NewMessage(func=lambda e: e.is_private and bool(e.media) and not bool(e.contact)))
async def media_handler(event: events.NewMessage.Event):
    if event.out:
        return
    user_id = event.sender_id
    db.touch_user(user_id)
    if user_id in login_state:
        return

    if not user_has_session(user_id):
        await bot_api_send(
            event.chat_id,
            "برای ارسال فایل ابتدا باید اکانت روبیکا را متصل کنید.",
            reply_markup=get_account_kb_none(),
        )
        return

    if event.grouped_id:
        gid = event.grouped_id
        if gid in grouped_replied:
            return
        grouped_replied[gid] = time.time()
        await bot_api_send(
            event.chat_id,
            "چند فایل با هم ارسال شد. چون از هر کاربر فقط یک فایل روی سرور می‌ماند، فایل‌ها را یکی‌یکی بفرستید.",
        )
        return

    try:
        media_info = get_media_info(event.message)
        if not media_info:
            await bot_api_send(event.chat_id, "این نوع پیام یا فایل پشتیبانی نمی‌شود.")
            return

        settings = db.get_user_settings(user_id)
        file_info = {
            "media_type": media_info["media_type"],
            "caption": media_info["caption"],
            "file_size": media_info["file_size"],
            "user_id": user_id,
            "file_name": db.safe_filename(media_info["file_name"]),
            "split_enabled": settings["split_enabled"],
            "split_part_mb": settings["split_part_mb"],
            "created_at": time.time(),
        }
        pending_files[event.message.id] = file_info

        # Check immediately if user already has a file on the server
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
                    "<b>فقط یک فایل از شما می‌تواند روی سرور باشد</b>\n\n"
                    f"فایل فعلی روی سرور: <code>#{existing['id']}</code> (<code>{db.escape_html(old_name)}</code>)\n"
                    f"وضعیت فعلی: {old_status}\n\n"
                    f"فایل جدید: <code>{db.escape_html(file_info['file_name'])}</code> "
                    f"({db.format_size_fa(file_info['file_size'])})\n\n"
                    "می‌خواهید فایل قبلی پاک شود و این فایل جدید دانلود شود؟"
                ),
                reply_markup=get_replace_confirm_kb(event.message.id),
            )
            return

        text = _build_send_confirm_text(file_info, settings["split_enabled"], settings["split_part_mb"])
        markup = get_send_confirm_kb(
            event.message.id,
            int(file_info["file_size"]),
            settings["split_enabled"],
            settings["split_part_mb"],
        )
        await bot_api_send(event.chat_id, text, reply_markup=markup)
    except Exception as e:
        await send_error_report("receive_media", f"user={user_id}", str(e))


@client.on(events.NewMessage(func=lambda e: e.is_private and not e.media and not (e.text or "").startswith("/")))
async def text_handler(event: events.NewMessage.Event):
    if event.out:
        return
    user_id = event.sender_id
    db.touch_user(user_id)
    text = (event.text or "").strip()
    if not text:
        return

    if text == "مدیریت اکانت":
        st = login_state.pop(user_id, None)
        if st and st.get("rubika_client"):
            try:
                await st["rubika_client"].disconnect()
            except Exception:
                pass
            _cleanup_incomplete_session(user_id)
        await show_account_management(event.chat_id, user_id)
        return

    if text == "فایل من":
        await show_my_files(event.chat_id, user_id)
        return

    if text == "تنظیمات":
        await show_settings(event.chat_id, user_id)
        return

    if is_admin_user(user_id):
        if text == "پنل مدیریت":
            await show_admin_panel(event.chat_id)
            return
        if text == "آمار کلی":
            await show_admin_stats(event.chat_id)
            return
        if text == "کاربران":
            await show_admin_users(event.chat_id)
            return
        if text == "صف آپلود":
            await show_admin_queue(event.chat_id)
            return
        if text == "بازگشت":
            await bot_api_send(
                event.chat_id,
                "به منوی اصلی برگشتید.",
                reply_markup=get_main_keyboard(True),
            )
            return

    if text == "انصراف" and user_id in login_state:
        st = login_state.pop(user_id, {})
        rub_client = st.get("rubika_client")
        if rub_client:
            try:
                await rub_client.disconnect()
            except Exception:
                pass
        _cleanup_incomplete_session(user_id)
        await bot_api_send(
            event.chat_id,
            "ورود به اکانت لغو شد.",
            reply_markup=get_main_keyboard(is_admin_user(user_id)),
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
            return

    await bot_api_send(
        event.chat_id,
        "یک فایل، عکس، ویدیو یا پیام صوتی بفرستید تا به پیام‌های ذخیره‌شده‌ی روبیکا منتقل شود.",
        reply_markup=get_main_keyboard(is_admin_user(user_id)),
    )


@client.on(events.CallbackQuery())
async def callback_handler(event: events.CallbackQuery.Event):
    user_id = event.sender_id
    data = event.data.decode("utf-8", errors="ignore")
    is_admin = is_admin_user(user_id)

    # Answer immediately for snappy UI feel in every case
    answered = False

    async def _ans(text: str = "", alert: bool = False) -> None:
        nonlocal answered
        if not answered:
            answered = True
            try:
                await event.answer(text or None, alert=alert)
            except Exception:
                pass

    message = await event.get_message()

    # ─── Account management ───
    if data == "acct_add":
        await _ans()
        login_state[user_id] = {"state": "phone", "from_contact": False, "created_at": time.time()}
        await bot_api_edit(
            event.chat_id,
            message.id,
            "<b>افزودن اکانت روبیکا</b>\n\nشماره‌ی موبایل خود را بنویسید یا از دکمه‌ی پایین صفحه بفرستید.",
            reply_markup=_empty_inline(),
        )
        await bot_api_send(event.chat_id, "منتظر شماره‌ی شما هستم.", reply_markup=get_add_account_kb())
        return

    if data == "acct_logout":
        await _ans()
        slot = db.get_user_slot_task(user_id)
        extra = ""
        if slot:
            extra = "\n\nفایلی هم که الان از شما روی سرور است پاک خواهد شد."
        await bot_api_edit(
            event.chat_id,
            message.id,
            f"مطمئن هستید که می‌خواهید از اکانت روبیکا خارج شوید؟{extra}",
            reply_markup=get_logout_confirm_kb(),
        )
        return

    if data == "acct_logout_confirm":
        await _ans("در حال خروج...")
        affected = db.cancel_user_tasks_on_logout(user_id)
        had_saved_file = len(affected) > 0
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
                    event.chat_id,
                    t_msg_id,
                    (
                        "<b>فایل پاک شد</b>\n\n"
                        f"کد فایل: <code>#{tid}</code>\n"
                        "چون اکانت روبیکا حذف شد، این فایل هم از سرور پاک شد."
                    ),
                    reply_markup=_empty_inline(),
                )
        delete_user_session(user_id)
        note = " و فایل ذخیره‌شده‌تان هم پاک شد." if had_saved_file else "."
        await bot_api_edit(
            event.chat_id,
            message.id,
            f"اکانت روبیکا حذف شد{note}",
            reply_markup=get_account_kb_none(),
        )
        return

    if data == "acct_logout_cancel":
        await _ans()
        await show_account_management(event.chat_id, user_id, edit_msg_id=message.id)
        return

    # ─── Phone confirm ───
    if data == "phone_confirm_yes":
        state = login_state.get(user_id, {})
        if state.get("state") != "phone_confirm":
            await _ans("زمان تأیید شماره تمام شده است.", alert=True)
            return
        await _ans()
        phone = state.get("phone", "")
        await bot_api_edit(
            event.chat_id,
            message.id,
            f"شماره‌ی <code>+{phone}</code> تأیید شد.",
            reply_markup=_empty_inline(),
        )
        await _proceed_send_otp(event.chat_id, user_id, phone)
        return

    if data == "phone_confirm_edit":
        await _ans()
        login_state[user_id] = {"state": "phone", "from_contact": False, "created_at": time.time()}
        await bot_api_edit(event.chat_id, message.id, "شماره را دوباره وارد کنید.", reply_markup=_empty_inline())
        return

    # ─── Settings ───
    if data == "toggle_split":
        await _ans("ذخیره شد")
        s = db.get_user_settings(user_id)
        db.set_user_split_enabled(user_id, not s["split_enabled"])
        await show_settings(event.chat_id, user_id, edit_msg_id=message.id)
        return

    if data.startswith("set_part_mb:"):
        try:
            mb = int(data.split(":", 1)[1])
        except Exception:
            await _ans("مقدار نامعتبر است.", alert=True)
            return
        await _ans("ذخیره شد")
        db.set_user_split_part_mb(user_id, mb)
        await show_settings(event.chat_id, user_id, edit_msg_id=message.id)
        return

    # ─── Per-file split toggle before download ───
    if data.startswith("toggle_file_split:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        info = pending_files.get(original_msg_id)
        if not info:
            await _ans("اطلاعات فایل منقضی شده است.", alert=True)
            return
        await _ans()
        info["split_enabled"] = not bool(info.get("split_enabled", False))
        info["created_at"] = time.time()
        text = _build_send_confirm_text(info, info["split_enabled"], int(info["split_part_mb"]))
        markup = get_send_confirm_kb(original_msg_id, int(info["file_size"]), info["split_enabled"], int(info["split_part_mb"]))
        await bot_api_edit(event.chat_id, message.id, text, reply_markup=markup)
        return

    # ─── Send / Replace / Cancel before download ───
    if data.startswith("send_save:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        file_info = pending_files.pop(original_msg_id, None)
        if not file_info:
            await _ans("اطلاعات فایل منقضی شده است.", alert=True)
            await bot_api_edit(
                event.chat_id,
                message.id,
                "زمان انتخاب برای این فایل تمام شده است. فایل را دوباره بفرستید.",
                reply_markup=_empty_inline(),
            )
            return
        await _ans("ثبت شد")
        await _start_or_prompt_replace(
            user_id=user_id,
            chat_id=event.chat_id,
            original_msg_id=original_msg_id,
            status_msg_id=message.id,
            file_info=file_info,
            replace_existing=False,
        )
        return

    if data.startswith("send_cancel:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        pending_files.pop(original_msg_id, None)
        await _ans("لغو شد")
        await bot_api_edit(event.chat_id, message.id, "ارسال فایل لغو شد.", reply_markup=_empty_inline())
        return

    if data.startswith("replace_yes:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        file_info = pending_files.pop(original_msg_id, None)
        if not file_info:
            await _ans("اطلاعات فایل جدید منقضی شده است.", alert=True)
            await bot_api_edit(
                event.chat_id,
                message.id,
                "زمان جایگزینی برای فایل جدید تمام شده است. فایل را دوباره بفرستید.",
                reply_markup=_empty_inline(),
            )
            return
        await _ans("فایل قبلی حذف می‌شود")
        await _start_or_prompt_replace(
            user_id=user_id,
            chat_id=event.chat_id,
            original_msg_id=original_msg_id,
            status_msg_id=message.id,
            file_info=file_info,
            replace_existing=True,
        )
        return

    if data.startswith("replace_no:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await _ans("خطا", alert=True)
            return
        pending_files.pop(original_msg_id, None)
        await _ans("فایل قبلی نگه داشته شد")
        await bot_api_edit(
            event.chat_id,
            message.id,
            "فایل جدید رد شد و فایل قبلی شما روی سرور باقی ماند.",
            reply_markup=_empty_inline(),
        )
        return

    # ─── Refresh views ───
    if data == "myfiles_refresh":
        await _ans("به‌روز شد")
        await show_my_files(event.chat_id, user_id, edit_msg_id=message.id)
        return

    if data == "adminqueue_refresh":
        if not is_admin:
            await _ans("دسترسی ندارید.", alert=True)
            return
        await _ans("به‌روز شد")
        await show_admin_queue(event.chat_id, edit_msg_id=message.id)
        return

    # ─── Retry failed upload ───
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
                event.chat_id,
                message.id,
                "نشست روبیکا دیگر موجود نیست. فایل ذخیره‌شده هم پاک شد؛ دوباره وارد اکانت شوید.",
                reply_markup=_empty_inline(),
            )
            return

        if not fp or not Path(fp).exists():
            db.mark_task_failed_final(task_id, "file_missing", "File missing before retry", stage="upload")
            await _ans("فایل دیگر روی سرور نیست.", alert=True)
            await bot_api_edit(
                event.chat_id,
                message.id,
                "فایل ذخیره‌شده دیگر روی سرور پیدا نشد. لطفاً دوباره فایل را بفرستید.",
                reply_markup=_empty_inline(),
            )
            return

        ok, code, updated = db.retry_failed_task(task_id, requester_id=user_id, is_admin=is_admin)
        if not ok or not updated:
            await _ans("امکان تلاش مجدد نبود.", alert=True)
            return

        await _ans("در صف آپلود قرار گرفت")
        nm = updated.get("stored_name") or updated.get("file_name") or "file"
        q_text = _format_queued_text(
            task_id,
            nm,
            updated.get("queue_pos", 1),
            updated.get("total_queued", 1),
            int(updated.get("file_size") or 0),
            int(updated.get("total_parts") or 1),
            int(updated.get("uploaded_parts") or 0),
        )
        t_chat_id = int(updated.get("chat_id") or 0)
        t_msg_id = int(updated.get("status_msg_id") or 0)
        _last_queue_texts[task_id] = q_text
        if t_chat_id and t_msg_id:
            await bot_api_edit(
                t_chat_id,
                t_msg_id,
                q_text,
                reply_markup=get_task_cancel_kb(task_id, "لغو از صف"),
                important=True,
            )
        if message.id != t_msg_id:
            if is_admin and "صف فعلی سیستم" in (message.text or ""):
                await show_admin_queue(event.chat_id, edit_msg_id=message.id)
            else:
                await show_my_files(event.chat_id, user_id, edit_msg_id=message.id)
        return

    # ─── Cancel or delete task ───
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

        if code == "cancelled_now":
            _remove_file_quiet(task.get("file_path"))
            _last_queue_texts.pop(task_id, None)
            await _ans("فایل پاک شد")
            done_text = (
                "<b>عملیات لغو شد و فایل از سرور پاک شد</b>\n\n"
                f"کد فایل: <code>#{task_id}</code>\n"
                f"نام فایل: <code>{db.escape_html(nm)}</code>"
            )
            if t_chat_id and t_msg_id:
                await bot_api_edit(t_chat_id, t_msg_id, done_text, reply_markup=_empty_inline(), important=True)
        else:
            ev = active_dl_cancel_events.get(task_id)
            if ev:
                ev.set()
            await _ans("در حال توقف...")
            if t_chat_id and t_msg_id and task.get("prev_status") == "uploading":
                await bot_api_edit(
                    t_chat_id,
                    t_msg_id,
                    (
                        "<b>در حال لغو آپلود</b>\n\n"
                        f"کد فایل: <code>#{task_id}</code>\n"
                        f"نام فایل: <code>{db.escape_html(nm)}</code>"
                    ),
                    reply_markup=_empty_inline(),
                )

        if message.id != t_msg_id:
            if is_admin and "صف فعلی سیستم" in (message.text or ""):
                await show_admin_queue(event.chat_id, edit_msg_id=message.id)
            else:
                await show_my_files(event.chat_id, user_id, edit_msg_id=message.id)


# ─── Startup recovery & main ─────────────────────────────────────────────────

async def _notify_recovered_downloads(recovered: List[Dict[str, Any]]) -> None:
    for t in recovered:
        _remove_file_quiet(t.get("file_path"))
        chat_id = int(t.get("chat_id") or 0)
        msg_id = int(t.get("status_msg_id") or 0)
        if not chat_id or not msg_id:
            continue
        if t.get("cancel_requested"):
            text = (
                "<b>دانلود لغو شد و فایل پاک شد</b>\n\n"
                f"کد فایل: <code>#{t['id']}</code>"
            )
        else:
            text = (
                "<b>دانلود به دلیل راه‌اندازی مجدد ربات متوقف شد</b>\n\n"
                f"کد فایل: <code>#{t['id']}</code>\n"
                "لطفاً دوباره فایل را بفرستید."
            )
        await bot_api_edit(chat_id, msg_id, text, reply_markup=_empty_inline())


async def main() -> None:
    from telethon.errors import (
        AuthKeyDuplicatedError,
        AuthKeyError,
        AuthKeyUnregisteredError,
        FloodWaitError,
    )

    db.init_db()
    recovered = db.recover_interrupted_downloads()

    bg_tasks: List[asyncio.Task] = []
    try:
        await client.start(bot_token=BOT_TOKEN)
        _save_session(client)
        print("[Bot] Telegram bot started (SQLite single-slot + auto-split).", flush=True)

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
    asyncio.run(main())