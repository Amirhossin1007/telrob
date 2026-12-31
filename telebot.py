"""
ربات تلگرام انتقال فایل به روبیکا:
- صف و آمار تراکنشی روی SQLite (queue_db.py).
- دانلود نامحدود هم‌زمان بین کاربران؛ هر کاربر ۱ دانلود فعال و بقیه فایل‌ها خودکار در انتظار (waiting_download).
- آپلود کاملاً FIFO در worker جداگانه (rub.py).
- پیام واحد زنده برای هر فایل + بخش «فایل‌های من» + صف فعلی ادمین.
- حفظ کامل لاگین روبیکا (تأیید دستی / contact share / پسورد / کد ۶ رقمی / Enteqal).
- Parse mode HTML + escape_html برای جلوگیری از شکست پیام‌ها روی کاراکترهای خاص.
"""
import asyncio
import json
import os
import re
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
    raise RuntimeError("مقادیر API_ID، API_HASH، BOT_TOKEN و ADMIN_USER_ID در .env ناقص است.")

BASE_DIR = Path(__file__).resolve().parent
DOWNLOAD_DIR = BASE_DIR / "downloads"
SESSIONS_DIR = BASE_DIR / "sessions"
SESSION_FILE = BASE_DIR / "bot_session.txt"

DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
SESSIONS_DIR.mkdir(parents=True, exist_ok=True)

NUM_CONNECTIONS = 20
REQUESTS_PER_CONNECTION = 8
CHUNK_SIZE = 512 * 1024
MAX_DOWNLOAD_RETRIES = 2
STATE_TTL_SECONDS = 15 * 60  # ۱۵ دقیقه انقضای stateهای نیمه‌کاره

# ─── State های موقت (همه دارای created_at برای TTL) ─────────────────────────
pending_confirmations: Dict[int, Dict[str, Any]] = {}   # original_msg_id -> info
pending_username_input: Dict[int, Dict[str, Any]] = {}  # user_id -> info
pending_target_confirm: Dict[int, Dict[str, Any]] = {}  # user_id -> info
login_state: Dict[int, Dict[str, Any]] = {}             # user_id -> state
grouped_replied: Dict[int, float] = {}                  # grouped_id -> timestamp

# ─── کنترل دانلودهای فعال در این پروسس ────────────────────────────────────────
user_dl_workers: Dict[int, asyncio.Task] = {}           # user_id -> asyncio.Task
active_dl_cancel_events: Dict[int, asyncio.Event] = {}  # task_id -> Event
_last_queue_texts: Dict[int, str] = {}                  # task_id -> last edited queue text

# ─── Bot API HTTP (aiohttp + HTML) ────────────────────────────────────────────
TG_API_BASE = f"https://api.telegram.org/bot{BOT_TOKEN}"
_http_session: Optional[aiohttp.ClientSession] = None


async def _get_http_session() -> aiohttp.ClientSession:
    global _http_session
    if _http_session is None or _http_session.closed:
        _http_session = aiohttp.ClientSession()
    return _http_session


def _make_styled_inline_keyboard(rows: list) -> dict:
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


def _make_styled_reply_keyboard(rows: list, resize: bool = True, one_time: bool = False) -> dict:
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
        async with session.post(f"{TG_API_BASE}/sendMessage", json=payload, timeout=aiohttp.ClientTimeout(total=15)) as resp:
            data = await resp.json()
            if data.get("ok"):
                return int(data["result"]["message_id"])
            print(f"[bot_api_send] خطا: {data.get('description')}")
    except Exception as e:
        print(f"[bot_api_send] خطا: {e}")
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
                    print(f"[bot_api_edit] خطا: {desc}")
                return False
        except Exception as e:
            if important and attempt < attempts - 1:
                await asyncio.sleep(1.5)
                continue
            print(f"[bot_api_edit] خطا: {e}")
            return False
    return False


async def bot_api_delete(chat_id: int, message_id: int) -> bool:
    try:
        session = await _get_http_session()
        async with session.post(
            f"{TG_API_BASE}/deleteMessage",
            json={"chat_id": int(chat_id), "message_id": int(message_id)},
            timeout=aiohttp.ClientTimeout(total=10),
        ) as resp:
            data = await resp.json()
            return bool(data.get("ok", False))
    except Exception as e:
        print(f"[bot_api_delete] خطا: {e}")
    return False


# ─── سشن تلگرام ربات ──────────────────────────────────────────────────────────

def _load_session() -> StringSession:
    if SESSION_FILE.exists():
        saved = SESSION_FILE.read_text(encoding="utf-8").strip()
        if saved:
            print("📂 session ذخیره‌شده پیدا شد")
            return StringSession(saved)
        SESSION_FILE.unlink(missing_ok=True)
    print("🆕 session جدید ساخته می‌شود")
    return StringSession()


def _save_session(c: TelegramClient) -> None:
    try:
        s = c.session.save()
        if s:
            SESSION_FILE.write_text(s, encoding="utf-8")
    except Exception as e:
        print(f"⚠️ خطا در ذخیره session: {e}")


def _delete_session() -> None:
    SESSION_FILE.unlink(missing_ok=True)


client = TelegramClient(_load_session(), API_ID, API_HASH, flood_sleep_threshold=60)


async def send_error_report(stage: str, detail: str, error: str) -> None:
    try:
        await bot_api_send(
            ADMIN_USER_ID,
            (
                f"🚨 <b>خطا در {db.escape_html(stage)}</b>\n\n"
                f"📄 {db.escape_html(detail)}\n"
                f"❌ خطا: <code>{db.escape_html(error[:800])}</code>"
            ),
        )
    except Exception:
        pass


# ─── سشن روبیکا per-user ─────────────────────────────────────────────────────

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
                print(f"سشن حذف شد (لاگ‌اوت): {p.name}")
            except Exception as e:
                print(f"خطا در حذف سشن: {e}")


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
                print(f"خطا در حذف سشن ناقص: {e}")
    if deleted:
        print(f"سشن ناقص کاربر {user_id} پاکسازی شد")


def get_user_rubika_info(user_id: int) -> Optional[Dict[str, Any]]:
    if not user_has_session(user_id):
        return None
    try:
        from rubpy import Client as RubikaClient

        rub = RubikaClient(name=get_user_session_name(user_id))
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
        print(f"get_user_rubika_info error: {e}")
        return None


def normalize_phone(raw: str) -> Optional[str]:
    """تبدیل فرمت‌های +98912... / 98912... / +980912... / 980912... / 0912... / 912... به 98912XXXXXXX."""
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


# ─── ابزارهای کمکی UI ─────────────────────────────────────────────────────────

def is_admin_user(user_id: int) -> bool:
    return int(user_id) == int(ADMIN_USER_ID)


def get_main_keyboard(is_admin: bool = False) -> dict:
    rows = [[{"text": "👤 مدیریت اکانت‌ها"}, {"text": "📋 فایل‌های من"}]]
    if is_admin:
        rows.append([{"text": "⚙️ پنل مدیریت"}])
    return _make_styled_reply_keyboard(rows, resize=True, one_time=False)


def get_admin_panel_keyboard() -> dict:
    return _make_styled_reply_keyboard(
        [
            [{"text": "📊 آمار کلی"}, {"text": "👥 کاربران"}],
            [{"text": "📋 صف فعلی"}, {"text": "🔙 بازگشت"}],
        ],
        resize=True,
        one_time=False,
    )


def get_destination_keyboard_markup(original_msg_id: int) -> dict:
    return _make_styled_inline_keyboard([
        [{"text": "✅ 💾 ارسال به سیو مسیج", "callback_data": f"dest_saved:{original_msg_id}", "style": "success"}],
        [{"text": "👤 ارسال به یوزرنیم دیگران", "callback_data": f"dest_other:{original_msg_id}", "style": "primary"}],
        [{"text": "🔴 انصراف", "callback_data": f"dest_cancel:{original_msg_id}", "style": "danger"}],
    ])


def get_target_confirm_keyboard_markup(original_msg_id: int) -> dict:
    return _make_styled_inline_keyboard([
        [{"text": "✅ تایید و ارسال", "callback_data": f"target_confirm:{original_msg_id}", "style": "success"}],
        [{"text": "✏️ تغییر یوزرنیم", "callback_data": f"target_edit:{original_msg_id}", "style": "primary"}],
        [{"text": "🔴 لغو", "callback_data": f"target_cancel:{original_msg_id}", "style": "danger"}],
    ])


def get_task_cancel_markup(task_id: int, label: str = "🔴 لغو عملیات") -> dict:
    return _make_styled_inline_keyboard([
        [{"text": label, "callback_data": f"cancel_task:{task_id}", "style": "danger"}]
    ])


def get_back_keyboard_markup() -> dict:
    return _make_styled_reply_keyboard([[{"text": "🔴 بازگشت", "style": "danger"}]], one_time=False)


def get_account_mgmt_keyboard_no_account() -> dict:
    return _make_styled_inline_keyboard([
        [{"text": "➕ اضافه کردن اکانت", "callback_data": "acct_add", "style": "success"}],
    ])


def get_account_mgmt_keyboard_has_account() -> dict:
    return _make_styled_inline_keyboard([
        [{"text": "🗑 حذف و لاگ‌اوت", "callback_data": "acct_logout", "style": "danger"}],
    ])


def get_phone_confirm_keyboard() -> dict:
    return _make_styled_inline_keyboard([
        [
            {"text": "✅ تایید", "callback_data": "phone_confirm_yes", "style": "success"},
            {"text": "✏️ ویرایش", "callback_data": "phone_confirm_edit", "style": "primary"},
        ],
    ])


def get_logout_confirm_keyboard() -> dict:
    return _make_styled_inline_keyboard([
        [
            {"text": "✅ بله، لاگ‌اوت کن", "callback_data": "acct_logout_confirm", "style": "danger"},
            {"text": "❌ انصراف", "callback_data": "acct_logout_cancel", "style": "primary"},
        ],
    ])


def get_add_account_keyboard() -> dict:
    return _make_styled_reply_keyboard(
        [
            [{"text": "📱 شیر کردن شماره", "request_contact": True}],
            [{"text": "🔴 انصراف", "style": "danger"}],
        ],
        resize=True,
        one_time=False,
    )


def get_login_cancel_keyboard() -> dict:
    return _make_styled_reply_keyboard([[{"text": "🔴 انصراف", "style": "danger"}]], one_time=False)


def format_progress_bar(percent: float, width: int = 20) -> str:
    percent = max(0.0, min(100.0, percent))
    filled = int(width * percent / 100)
    return f"[{'█' * filled}{'▒' * (width - filled)}]"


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


def _status_label_fa(status: str, queue_pos: int = 0, total_queued: int = 0) -> str:
    if status == "waiting_download":
        return "⏳ در انتظار دانلود"
    if status == "downloading":
        return "📥 در حال دانلود"
    if status == "queued":
        if queue_pos and total_queued:
            return f"📬 در صف آپلود (نفر {queue_pos} از {total_queued})"
        return "📬 در صف آپلود"
    if status == "uploading":
        return "☁️ در حال آپلود"
    if status == "done":
        return "✅ موفق"
    if status == "cancelled":
        return "🔴 لغو شد"
    if status == "failed":
        return "❌ ناموفق"
    return status


# ─── نمایش آمار و پنل مدیریت ──────────────────────────────────────────────────

def _opt_dur(val: Any) -> str:
    return db.format_duration_persian(float(val)) if val and float(val) > 0 else "—"


def _opt_spd(val: Any) -> str:
    return db.format_speed(float(val)) if val and float(val) > 0 else "—"


def _opt_size(val: Any) -> str:
    return db.format_size(int(val)) if val and int(val) > 0 else "—"


def format_stats_message(snap: Dict[str, Any]) -> str:
    total_done = snap["total_done"]
    total_failed_dl = snap["total_failed_dl"]
    total_failed_ul = snap["total_failed_ul"]
    total_failed = snap["total_failed"]
    total_cancelled = snap["total_cancelled"]
    total_tasks = snap["total_tasks"]
    total_users = snap["total_users"]
    counts = snap["counts"]
    ul = snap["ul"]
    dl = snap["dl"]

    finished_for_rate = total_done + total_failed
    rate = f"{(total_done / finished_for_rate * 100):.1f}%" if finished_for_rate > 0 else "—"

    type_icons = {"photo": "🖼", "video": "🎬", "audio": "🎵", "voice": "🎤", "document": "📄"}
    types_lines = [
        f"  {icon} {ft}: <code>{snap['file_types'].get(ft, 0)}</code>"
        for ft, icon in type_icons.items()
        if snap["file_types"].get(ft, 0) > 0
    ]
    types_str = "\n".join(types_lines) if types_lines else "  هنوز آماری ثبت نشده"

    queue_status = (
        f"☁️ آپلود: <code>{counts['uploading']}</code> | "
        f"📬 صف: <code>{counts['queued']}</code> | "
        f"📥 دانلود: <code>{counts['downloading']}</code> | "
        f"⏳ انتظار: <code>{counts['waiting_download']}</code>"
    )
    eta_str = f"~{db.format_duration_persian(snap['eta_queue_sec'])}" if snap["eta_queue_sec"] > 0 else "—"

    recent_str = ""
    if snap["recent_files"]:
        lines = ["\n\n📜 <b>۵ فایل اخیر:</b>"]
        for f in snap["recent_files"]:
            nm = f.get("stored_name") or f.get("file_name") or "فایل"
            if len(nm) > 28:
                nm = nm[:25] + "..."
            dl_t = _opt_dur(f.get("dl_duration"))
            ul_t = _opt_dur(f.get("ul_duration"))
            st_fa = _status_label_fa(f.get("status", ""))
            lines.append(
                f"  • <code>#{f['id']}</code> 👤 <code>{f['user_id']}</code> | "
                f"<code>{db.escape_html(nm)}</code> ({db.format_size(f.get('file_size', 0))})\n"
                f"    🎯 {db.escape_html(f.get('target_display', ''))} | 📥 {dl_t} | ☁️ {ul_t} [{st_fa}]"
            )
        recent_str = "\n".join(lines)

    return (
        "📊 <b>آمار پیشرفته ربات</b>\n"
        "━━━━━━━━━━━━━━━━━━━━\n\n"
        f"✅ <b>موفق:</b> <code>{total_done}</code> | "
        f"❌ <b>ناموفق:</b> <code>{total_failed}</code> "
        f"(📥{total_failed_dl} / ☁️{total_failed_ul}) | "
        f"🔴 <b>لغو:</b> <code>{total_cancelled}</code>\n"
        f"📈 <b>نرخ موفقیت (بدون لغو):</b> <code>{rate}</code>\n"
        f"📦 <b>کل تسک‌های ثبت‌شده:</b> <code>{total_tasks}</code>\n\n"
        "☁️ <b>آمار آپلود (فایل‌های موفق):</b>\n"
        f"  💾 حجم کل آپلود: <code>{db.format_size(ul.get('total_bytes', 0))}</code>\n"
        f"  🚀 میانگین سرعت: <code>{_opt_spd(ul.get('avg_spd'))}</code>\n"
        f"  ⚡️ بیشترین: <code>{_opt_spd(ul.get('max_spd'))}</code> | 🐢 کمترین: <code>{_opt_spd(ul.get('min_spd'))}</code>\n"
        f"  ⏱ میانگین زمان: <code>{_opt_dur(ul.get('avg_time'))}</code>\n"
        f"  ⚡️ سریع‌ترین: <code>{_opt_dur(ul.get('min_time'))}</code> | کندترین: <code>{_opt_dur(ul.get('max_time'))}</code>\n"
        f"  📏 میانگین حجم: <code>{_opt_size(ul.get('avg_size'))}</code> | کوچک: <code>{_opt_size(ul.get('min_size'))}</code> | بزرگ: <code>{_opt_size(ul.get('max_size'))}</code>\n\n"
        "📥 <b>آمار دانلود:</b>\n"
        f"  💾 حجم کل دانلود: <code>{db.format_size(dl.get('total_bytes', 0))}</code>\n"
        f"  🚀 میانگین سرعت: <code>{_opt_spd(dl.get('avg_spd'))}</code>\n"
        f"  ⬆️ بیشترین: <code>{_opt_spd(dl.get('max_spd'))}</code> | ⬇️ کمترین: <code>{_opt_spd(dl.get('min_spd'))}</code>\n"
        f"  ⏱ میانگین زمان: <code>{_opt_dur(dl.get('avg_time'))}</code>\n"
        f"  📏 میانگین حجم: <code>{_opt_size(dl.get('avg_size'))}</code> | کوچک: <code>{_opt_size(dl.get('min_size'))}</code> | بزرگ: <code>{_opt_size(dl.get('max_size'))}</code>\n\n"
        f"🗂 <b>انواع فایل:</b>\n{types_str}\n\n"
        f"📬 <b>وضعیت زنده:</b> {queue_status}\n"
        f"🕐 <b>زمان تخمینی پایان صف آپلود:</b> <code>{eta_str}</code>\n"
        f"👥 <b>تعداد کاربران:</b> <code>{total_users}</code>"
        f"{recent_str}\n"
        "━━━━━━━━━━━━━━━━━━━━"
    )


async def show_admin_panel(chat_id: int) -> None:
    snap = db.get_stats_snapshot()
    counts = snap["counts"]
    finished = snap["total_done"] + snap["total_failed"]
    rate = f"{(snap['total_done'] / finished * 100):.1f}%" if finished > 0 else "—"
    if counts["uploading"] > 0:
        icon = "🟡"
        state_text = f"در حال آپلود ({counts['queued']} فایل در صف)"
    elif counts["queued"] > 0:
        icon = "🟠"
        state_text = f"{counts['queued']} فایل در صف انتظار آپلود"
    elif counts["downloading"] > 0 or counts["waiting_download"] > 0:
        icon = "🔵"
        state_text = f"{counts['downloading']} دانلود فعال / {counts['waiting_download']} در انتظار"
    else:
        icon = "🟢"
        state_text = "صف خالی و آماده"

    text = (
        "⚙️ <b>پنل مدیریت</b>\n"
        "━━━━━━━━━━━━━━━━\n\n"
        f"{icon} <b>وضعیت:</b> {state_text}\n\n"
        f"👥 کاربران: <code>{snap['total_users']}</code>\n"
        f"✅ موفق: <code>{snap['total_done']}</code> | ❌ ناموفق: <code>{snap['total_failed']}</code> | 🔴 لغو: <code>{snap['total_cancelled']}</code>\n"
        f"📈 نرخ موفقیت: <code>{rate}</code>\n"
        f"📥 دانلود شده: <code>{db.format_size(snap['dl'].get('total_bytes', 0))}</code>\n"
        f"☁️ آپلود شده: <code>{db.format_size(snap['ul'].get('total_bytes', 0))}</code>"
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
    snap = db.get_stats_snapshot()
    await _send_long_html(chat_id, format_stats_message(snap), reply_markup=get_admin_panel_keyboard())


async def show_admin_users(chat_id: int) -> None:
    snap = db.get_stats_snapshot()
    users = snap["users"]
    if not users:
        await bot_api_send(chat_id, "👥 هنوز هیچ کاربری ثبت نشده.", reply_markup=get_admin_panel_keyboard())
        return
    type_icons = {"photo": "🖼", "video": "🎬", "audio": "🎵", "voice": "🎤", "document": "📄"}
    lines = [f"👥 <b>کاربران ربات</b> ({len(users)} نفر)\n━━━━━━━━━━━━━━━━\n"]
    for u in users:
        uid = u["user_id"]
        sess_icon = "🟢" if user_has_session(int(uid)) else "🔴"
        u_types = [
            f"{icon}{u[f'{ft}_cnt']}"
            for ft, icon in type_icons.items()
            if (u.get(f"{ft}_cnt") or 0) > 0
        ]
        types_str = " ".join(u_types) if u_types else "—"
        lines.append(
            f"{sess_icon} <code>{uid}</code>\n"
            f"  📦 {u['total_files']} فایل | ✅ {u['success_cnt']} | ❌ {u['failed_cnt']} | 🔴 {u['cancelled_cnt']}\n"
            f"  📥 {db.format_size(u['bytes_dl'])} | ☁️ {db.format_size(u['bytes_ul'])}\n"
            f"  ⚡️ {db.format_speed(u['max_ul_spd'])} | {types_str}\n"
        )
    await _send_long_html(chat_id, "\n".join(lines), reply_markup=get_admin_panel_keyboard())


def _build_tasks_list_view(tasks: List[Dict[str, Any]], is_admin_view: bool = False):
    if not tasks:
        text = (
            "📋 <b>صف فعلی سیستم</b>\n\n✅ هیچ فایل فعالی در صف نیست."
            if is_admin_view
            else "📋 <b>فایل‌های من</b>\n\n✅ الان هیچ فایل فعالی نداری."
        )
        refresh_cb = "adminqueue_refresh" if is_admin_view else "myfiles_refresh"
        markup = _make_styled_inline_keyboard([
            [{"text": "🔄 به‌روزرسانی", "callback_data": refresh_cb, "style": "primary"}]
        ])
        return text, markup

    title = f"📋 <b>صف فعلی سیستم</b> ({len(tasks)} فایل)" if is_admin_view else f"📋 <b>فایل‌های من</b> ({len(tasks)} فایل)"
    lines = [title, "━━━━━━━━━━━━━━━━"]
    buttons = []

    for t in tasks[:15]:
        tid = t["id"]
        nm = t.get("stored_name") or t.get("file_name") or "فایل"
        short_nm = nm[:26] + "..." if len(nm) > 29 else nm
        st_fa = _status_label_fa(t["status"], t.get("queue_pos", 0), t.get("total_queued", 0))
        cancel_note = " (در حال لغو...)" if t.get("cancel_requested") else ""
        owner_part = f" | 👤 <code>{t['user_id']}</code>" if is_admin_view else ""
        lines.append(
            f"\n🆔 <code>#{tid}</code>{owner_part}\n"
            f"📄 <code>{db.escape_html(short_nm)}</code> ({db.format_size(t.get('file_size', 0))})\n"
            f"🎯 {db.escape_html(t.get('target_display', ''))}\n"
            f"📍 وضعیت: {st_fa}{cancel_note}"
        )
        if not t.get("cancel_requested"):
            buttons.append([
                {"text": f"🔴 لغو #{tid}", "callback_data": f"cancel_task:{tid}", "style": "danger"}
            ])

    if len(tasks) > 15:
        lines.append(f"\n… و {len(tasks) - 15} فایل دیگر")

    refresh_cb = "adminqueue_refresh" if is_admin_view else "myfiles_refresh"
    buttons.append([{"text": "🔄 به‌روزرسانی", "callback_data": refresh_cb, "style": "primary"}])
    return "\n".join(lines), _make_styled_inline_keyboard(buttons)


async def show_my_files(chat_id: int, user_id: int, edit_msg_id: Optional[int] = None) -> None:
    tasks = db.get_user_active_tasks(user_id)
    text, markup = _build_tasks_list_view(tasks, is_admin_view=False)
    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
    else:
        await bot_api_send(chat_id, text, reply_markup=markup)


async def show_admin_queue(chat_id: int, edit_msg_id: Optional[int] = None) -> None:
    tasks = db.get_all_active_tasks()
    text, markup = _build_tasks_list_view(tasks, is_admin_view=True)
    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
    else:
        await bot_api_send(chat_id, text, reply_markup=markup)


# ─── صفحه مدیریت اکانت ────────────────────────────────────────────────────────

async def show_account_management(chat_id: int, user_id: int, edit_msg_id: Optional[int] = None) -> None:
    if user_has_session(user_id):
        loop = asyncio.get_running_loop()
        info = await loop.run_in_executor(None, get_user_rubika_info, user_id)
        if info:
            name = db.escape_html(info.get("name") or "نامشخص")
            phone = db.escape_html(info.get("phone") or "")
            phone_part = f"\n📞 شماره: <code>{phone}</code>" if phone else ""
            text = (
                "👤 <b>مدیریت اکانت روبیکا</b>\n\n"
                f"✅ اکانت متصل:\n"
                f"🏷 نام: <b>{name}</b>{phone_part}\n\n"
                "برای لاگ‌اوت از دکمه زیر استفاده کنید:"
            )
            markup = get_account_mgmt_keyboard_has_account()
        else:
            text = (
                "👤 <b>مدیریت اکانت روبیکا</b>\n\n"
                "⚠️ سشن موجود است ولی اطلاعات دریافت نشد.\n"
                "ممکن است نیاز به لاگین مجدد باشد."
            )
            markup = get_account_mgmt_keyboard_has_account()
    else:
        text = (
            "👤 <b>مدیریت اکانت روبیکا</b>\n\n"
            "❌ شما هنوز اکانت روبیکا اضافه نکرده‌اید.\n\n"
            "برای شروع، روی دکمه زیر بزنید:"
        )
        markup = get_account_mgmt_keyboard_no_account()

    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
    else:
        await bot_api_send(chat_id, text, reply_markup=markup)


# ─── دانلود موازی MTProto ─────────────────────────────────────────────────────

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
                    print(f"  خطا در chunk {idx}: {e}")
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
        raise RuntimeError("دانلود موازی ناموفق بود.")
    if on_progress:
        try:
            await on_progress(file_size, file_size)
        except Exception:
            pass
    return output_path


async def progress_display_task(
    task_id: int,
    chat_id: int,
    status_msg_id: int,
    progress_state: Dict[str, int],
    cancel_event: asyncio.Event,
    done_event: asyncio.Event,
    display_name: str,
    target_display: str,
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

        speed_str = db.format_speed(speed) if speed > 0 else "در حال محاسبه..."
        text = (
            "📥 <b>در حال دانلود فایل از تلگرام...</b>\n\n"
            f"🆔 کد: <code>#{task_id}</code>\n"
            f"📄 فایل: <code>{db.escape_html(display_name)}</code>\n"
            f"🎯 مقصد: {db.escape_html(target_display)}\n"
            f"📊 پیشرفت: {percent:.1f}%\n"
            f"🚀 سرعت: {speed_str}\n"
            f"⏳ زمان باقیمانده: {time_str}\n"
            f"📦 حجم: {db.format_size(current)} / {db.format_size(total)}\n\n"
            f"<code>{format_progress_bar(percent)}</code>"
        )
        if text != prev_text:
            ok = await bot_api_edit(
                chat_id,
                status_msg_id,
                text,
                reply_markup=get_task_cancel_markup(task_id, "🔴 لغو دانلود"),
            )
            if ok:
                prev_text = text

        await asyncio.sleep(1.5)


def _format_queued_text(task_id: int, display_name: str, target_display: str, pos: int, total: int, file_size: int) -> str:
    eta_sec = db.estimate_upload_seconds(file_size)
    eta_line = f"\n⏱ تخمین زمان آپلود: ~{db.format_duration_persian(eta_sec)}" if eta_sec else ""
    pos_line = f"نفر <b>{pos}</b> از <b>{total}</b>" if total > 1 else "نوبت بعدی (آماده شروع)"
    return (
        "📬 <b>دانلود تمام شد — در صف آپلود روبیکا</b>\n\n"
        f"🆔 کد: <code>#{task_id}</code>\n"
        f"📄 فایل: <code>{db.escape_html(display_name)}</code>\n"
        f"📦 حجم: {db.format_size(file_size)}\n"
        f"🎯 مقصد: {db.escape_html(target_display)}\n"
        f"🔢 جایگاه در صف: {pos_line}{eta_line}"
    )


async def _run_single_download(task: Dict[str, Any]) -> None:
    task_id = int(task["id"])
    chat_id = int(task["chat_id"])
    original_msg_id = int(task["original_msg_id"])
    status_msg_id = int(task["status_msg_id"] or 0)
    file_name = task["file_name"]
    file_size = int(task.get("file_size") or 0)
    target_display = task.get("target_display") or "💾 سیو مسیج"

    stored_name = db.make_safe_stored_name(file_name, task_id)
    download_path = DOWNLOAD_DIR / stored_name
    db.set_task_file(task_id, stored_name, str(download_path))

    if not status_msg_id:
        status_msg_id = await bot_api_send(
            chat_id,
            f"🔄 در حال آماده‌سازی دانلود...\n🆔 کد: <code>#{task_id}</code>",
            reply_markup=get_task_cancel_markup(task_id, "🔴 لغو دانلود"),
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
                        target_display=target_display,
                    )
                )
                original_msg = await client.get_messages(chat_id, ids=original_msg_id)
                if not original_msg or not original_msg.media:
                    raise RuntimeError("پیام اصلی یافت نشد یا فاقد فایل است.")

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
                    raise RuntimeError("دانلود ناموفق: فایل دریافت نشد.")

                actual_path = result_path
                actual_size = actual_path.stat().st_size
                if actual_size == 0:
                    raise RuntimeError("فایل دانلودشده صفر بایت است.")
                if file_size > 0 and actual_size < file_size * 0.8:
                    raise RuntimeError(
                        f"فایل ناقص دریافت شد ({db.format_size(actual_size)} از {db.format_size(file_size)})."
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
                if attempt < MAX_DOWNLOAD_RETRIES:
                    if status_msg_id:
                        await bot_api_edit(
                            chat_id,
                            status_msg_id,
                            (
                                f"⚠️ <b>خطا در دانلود (تلاش {attempt}/{MAX_DOWNLOAD_RETRIES}):</b>\n"
                                f"<code>{db.escape_html(last_error[:400])}</code>\n\n"
                                "🔄 در حال تلاش مجدد..."
                            ),
                            reply_markup=get_task_cancel_markup(task_id, "🔴 لغو دانلود"),
                        )
                    download_path.unlink(missing_ok=True)
                    actual_path = None
                    await asyncio.sleep(2)
                    continue
                break

        # بررسی لغو
        if cancel_event.is_set() or db.is_cancel_requested(task_id):
            download_path.unlink(missing_ok=True)
            db.mark_task_cancelled(task_id)
            if status_msg_id:
                await bot_api_edit(
                    chat_id,
                    status_msg_id,
                    (
                        f"🔴 <b>دانلود لغو شد و فایل حذف گردید.</b>\n\n"
                        f"🆔 کد: <code>#{task_id}</code>\n"
                        f"📄 فایل: <code>{db.escape_html(stored_name)}</code>"
                    ),
                    reply_markup=_empty_inline(),
                    important=True,
                )
            return

        if download_success and actual_path and actual_path.exists():
            dl_duration = max(time.time() - dl_start_time, 0.1)
            actual_size = actual_path.stat().st_size
            dl_speed = actual_size / dl_duration
            pos = db.mark_task_queued(task_id, str(actual_path), actual_size, dl_duration, dl_speed)
            if pos is None:
                # دقیقاً لحظه پایان دانلود لغو شد
                actual_path.unlink(missing_ok=True)
                if status_msg_id:
                    await bot_api_edit(
                        chat_id,
                        status_msg_id,
                        (
                            f"🔴 <b>عملیات لغو شد و فایل حذف گردید.</b>\n\n"
                            f"🆔 کد: <code>#{task_id}</code>\n"
                            f"📄 فایل: <code>{db.escape_html(stored_name)}</code>"
                        ),
                        reply_markup=_empty_inline(),
                        important=True,
                    )
                return

            _, total_q = db.get_queue_position(task_id)
            q_text = _format_queued_text(task_id, stored_name, target_display, pos, total_q, actual_size)
            _last_queue_texts[task_id] = q_text
            if status_msg_id:
                await bot_api_edit(
                    chat_id,
                    status_msg_id,
                    q_text,
                    reply_markup=get_task_cancel_markup(task_id, "🔴 لغو از صف"),
                    important=True,
                )
            return

        # شکست دانلود
        download_path.unlink(missing_ok=True)
        err_msg = last_error or "خطای نامشخص در دانلود"
        db.mark_task_failed(task_id, err_msg, stage="download")
        if status_msg_id:
            await bot_api_edit(
                chat_id,
                status_msg_id,
                (
                    f"❌ <b>دانلود ناموفق بود.</b>\n\n"
                    f"🆔 کد: <code>#{task_id}</code>\n"
                    f"📄 فایل: <code>{db.escape_html(stored_name)}</code>\n"
                    f"<code>{db.escape_html(err_msg[:400])}</code>"
                ),
                reply_markup=_empty_inline(),
                important=True,
            )
        await send_error_report("دانلود", f"#{task_id} - {stored_name}", err_msg)

    except Exception as e:
        download_path.unlink(missing_ok=True)
        db.mark_task_failed(task_id, str(e), stage="download")
        if status_msg_id:
            await bot_api_edit(
                chat_id,
                status_msg_id,
                (
                    f"❌ <b>خطای غیرمنتظره در دانلود.</b>\n\n"
                    f"🆔 کد: <code>#{task_id}</code>\n"
                    f"<code>{db.escape_html(str(e)[:400])}</code>"
                ),
                reply_markup=_empty_inline(),
                important=True,
            )
        await send_error_report("دانلود", f"#{task_id} - {stored_name}", str(e))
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


async def enqueue_download_task(
    user_id: int,
    chat_id: int,
    original_msg_id: int,
    status_msg_id: Optional[int],
    file_info: Dict[str, Any],
    rubika_target: str,
    target_display: str,
) -> None:
    if not user_has_session(user_id):
        text = "⚠️ برای ارسال فایل ابتدا باید اکانت روبیکا خود را اضافه کنید."
        markup = _make_styled_inline_keyboard([
            [{"text": "➕ اضافه کردن اکانت", "callback_data": "acct_add", "style": "success"}]
        ])
        if status_msg_id:
            await bot_api_edit(chat_id, status_msg_id, text, reply_markup=markup)
        else:
            await bot_api_send(chat_id, text, reply_markup=markup)
        return

    user_session = get_user_session_name(user_id)
    task_id = db.create_task(
        user_id=user_id,
        chat_id=chat_id,
        original_msg_id=original_msg_id,
        file_name=file_info.get("file_name", "file"),
        caption=file_info.get("caption", ""),
        file_type=file_info.get("media_type", "document"),
        file_size=int(file_info.get("file_size") or 0),
        rubika_target=rubika_target,
        target_display=target_display,
        user_session=user_session,
        status_msg_id=status_msg_id,
    )

    stored_name = db.make_safe_stored_name(file_info.get("file_name", "file"), task_id)
    wait_text = (
        "⏳ <b>در انتظار شروع دانلود...</b>\n\n"
        f"🆔 کد: <code>#{task_id}</code>\n"
        f"📄 فایل: <code>{db.escape_html(stored_name)}</code>\n"
        f"🎯 مقصد: {db.escape_html(target_display)}\n"
        "💡 به‌محض پایان دانلود قبلی شما، این فایل خودکار دانلود می‌شود."
    )
    if status_msg_id:
        await bot_api_edit(
            chat_id,
            status_msg_id,
            wait_text,
            reply_markup=get_task_cancel_markup(task_id, "🔴 لغو"),
        )
    else:
        new_msg_id = await bot_api_send(
            chat_id,
            wait_text,
            reply_markup=get_task_cancel_markup(task_id, "🔴 لغو"),
        )
        if new_msg_id:
            db.set_task_status_msg(task_id, new_msg_id)

    _ensure_user_download_worker(user_id)


# ─── مانیتور صف آپلود و پاکسازی TTL ──────────────────────────────────────────

async def queue_position_monitor() -> None:
    """به‌روزرسانی خودکار موقعیت فایل‌های queued در پیام ثابت خودشان."""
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
                nm = t.get("stored_name") or t.get("file_name") or "فایل"
                text = _format_queued_text(
                    tid, nm, t.get("target_display") or "💾 سیو مسیج",
                    t["position"], t["total_queued"], int(t.get("file_size") or 0),
                )
                if _last_queue_texts.get(tid) != text:
                    ok = await bot_api_edit(
                        chat_id,
                        status_msg_id,
                        text,
                        reply_markup=get_task_cancel_markup(tid, "🔴 لغو از صف"),
                    )
                    if ok:
                        _last_queue_texts[tid] = text

            for tid in list(_last_queue_texts.keys()):
                if tid not in active_ids:
                    _last_queue_texts.pop(tid, None)
        except Exception as e:
            print(f"[queue_position_monitor] خطا: {e}")
        await asyncio.sleep(2.0)


async def state_cleanup_task() -> None:
    """پاکسازی stateهای نیمه‌کاره و disconnect کلاینت‌های لاگین رهاشده."""
    while True:
        await asyncio.sleep(60.0)
        now = time.time()
        try:
            for msg_id in [k for k, v in pending_confirmations.items() if now - v.get("created_at", now) > STATE_TTL_SECONDS]:
                pending_confirmations.pop(msg_id, None)

            for uid in [k for k, v in pending_username_input.items() if now - v.get("created_at", now) > STATE_TTL_SECONDS]:
                pending_username_input.pop(uid, None)

            for uid in [k for k, v in pending_target_confirm.items() if now - v.get("created_at", now) > STATE_TTL_SECONDS]:
                pending_target_confirm.pop(uid, None)

            for gid in [k for k, ts in grouped_replied.items() if now - ts > 60]:
                grouped_replied.pop(gid, None)

            expired_logins = [
                uid for uid, st in login_state.items()
                if now - st.get("created_at", now) > STATE_TTL_SECONDS
            ]
            for uid in expired_logins:
                st = login_state.pop(uid, None) or {}
                rub_client = st.get("rubika_client")
                if rub_client:
                    try:
                        await rub_client.disconnect()
                    except Exception:
                        pass
                _cleanup_incomplete_session(uid)
                print(f"[TTL] وضعیت لاگین منقضی شده کاربر {uid} پاکسازی شد.")
        except Exception as e:
            print(f"[state_cleanup_task] خطا: {e}")


# ─── هندلرهای لاگین روبیکا (حفظ کامل جریان قبلی) ─────────────────────────────

async def handle_login_phone_input(event) -> None:
    user_id = event.sender_id
    text = (event.text or "").strip()
    state = login_state.get(user_id, {})
    from_contact = state.get("from_contact", False)
    phone = normalize_phone(text)
    if not phone:
        await bot_api_send(
            event.chat_id,
            "❌ شماره وارد شده معتبر نیست!\n\nلطفاً شماره موبایل ایرانی معتبر وارد کنید:",
            reply_markup=get_add_account_keyboard(),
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
        f"📱 شماره وارد شده:\n\n<code>+{phone}</code>\n\nآیا این شماره درست است؟",
        reply_markup=get_phone_confirm_keyboard(),
    )


async def _proceed_send_otp(chat_id: int, user_id: int, phone: str) -> None:
    login_state[user_id]["state"] = "otp"
    login_state[user_id]["otp_attempts"] = 0
    login_state[user_id]["created_at"] = time.time()
    loading = await client.send_message(chat_id, "⏳ در حال ارسال کد تأیید...")
    try:
        from rubpy import Client as RubikaClient
        from rubpy.crypto import Crypto

        rub = RubikaClient(name=get_user_session_name(user_id))
        await rub.connect()
        send_result = await rub.send_code(phone_number=phone, send_type="SMS")

        if getattr(send_result, "status", "") == "SendPassKey":
            await loading.delete()
            hint = db.escape_html(getattr(send_result, "hint_pass_key", ""))
            login_state[user_id]["rubika_client"] = rub
            login_state[user_id]["send_result"] = send_result
            login_state[user_id]["state"] = "passkey"
            login_state[user_id]["created_at"] = time.time()
            await bot_api_send(
                chat_id,
                f"🔐 این اکانت دارای <b>پسورد روبیکا</b> است.\n📌 راهنما: <code>{hint}</code>\n\nلطفاً پسورد خود را وارد کنید:",
                reply_markup=get_login_cancel_keyboard(),
            )
            return

        public_key, private_key = Crypto.create_keys()
        phone_code_hash = getattr(send_result, "phone_code_hash", "")
        login_state[user_id]["rubika_client"] = rub
        login_state[user_id]["phone_code_hash"] = phone_code_hash
        login_state[user_id]["public_key"] = public_key
        login_state[user_id]["private_key"] = private_key

        await loading.delete()
        await bot_api_send(
            chat_id,
            f"✅ کد تأیید به شماره <code>+{phone}</code> ارسال شد.\n\n🔢 لطفاً <b>کد ۶ رقمی</b> دریافت شده را وارد کنید:",
            reply_markup=get_login_cancel_keyboard(),
        )
    except Exception as e:
        await loading.delete()
        login_state.pop(user_id, None)
        _cleanup_incomplete_session(user_id)
        await bot_api_send(
            chat_id,
            f"❌ خطا در ارسال کد:\n<code>{db.escape_html(str(e)[:400])}</code>\n\nلطفاً دوباره تلاش کنید.",
            reply_markup=get_main_keyboard(is_admin_user(user_id)),
        )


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
    loading = await client.send_message(event.chat_id, "⏳ در حال بررسی پسورد...")
    try:
        send_result = await rub.send_code(phone_number=phone, pass_key=text)
        if getattr(send_result, "status", "") != "OK":
            await loading.delete()
            hint = db.escape_html(getattr(send_result, "hint_pass_key", ""))
            await bot_api_send(
                event.chat_id,
                f"❌ پسورد اشتباه است.\n📌 راهنما: <code>{hint}</code>\n\nلطفاً مجدداً وارد کنید:",
                reply_markup=get_login_cancel_keyboard(),
            )
            return
        public_key, private_key = Crypto.create_keys()
        login_state[user_id]["phone_code_hash"] = getattr(send_result, "phone_code_hash", "")
        login_state[user_id]["public_key"] = public_key
        login_state[user_id]["private_key"] = private_key
        login_state[user_id]["state"] = "otp"
        login_state[user_id]["created_at"] = time.time()
        await loading.delete()
        await bot_api_send(
            event.chat_id,
            "✅ کد تأیید ارسال شد. لطفاً <b>کد ۶ رقمی</b> را وارد کنید:",
            reply_markup=get_login_cancel_keyboard(),
        )
    except Exception as e:
        await loading.delete()
        try:
            await rub.disconnect()
        except Exception:
            pass
        login_state.pop(user_id, None)
        _cleanup_incomplete_session(user_id)
        await bot_api_send(
            event.chat_id,
            f"❌ خطا: <code>{db.escape_html(str(e)[:400])}</code>",
            reply_markup=get_main_keyboard(is_admin_user(user_id)),
        )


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
            "❌ کد باید دقیقاً <b>۶ رقم</b> باشد!\n\nلطفاً مجدداً وارد کنید:",
            reply_markup=get_login_cancel_keyboard(),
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
            "⚠️ وضعیت لاگین منقضی شده. لطفاً دوباره شروع کنید.",
            reply_markup=get_main_keyboard(is_admin_user(user_id)),
        )
        return

    loading = await client.send_message(event.chat_id, "⏳ در حال تأیید کد...")
    try:
        sign_result = await rub.sign_in(
            phone_code=text,
            phone_number=phone,
            phone_code_hash=phone_code_hash,
            public_key=public_key,
        )
        if getattr(sign_result, "status", "") != "OK":
            raise RuntimeError(f"وضعیت نامعتبر: {getattr(sign_result, 'status', '?')}")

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
        await loading.delete()
        login_state.pop(user_id, None)

        name = "اکانت روبیکا"
        try:
            first = sign_result.user.first_name or ""
            last = sign_result.user.last_name or ""
            name = f"{first} {last}".strip() or name
        except Exception:
            pass

        await bot_api_send(
            event.chat_id,
            (
                "🎉 <b>لاگین موفق!</b>\n\n"
                f"✅ خوش آمدید، <b>{db.escape_html(name)}</b>!\n\n"
                "اکانت روبیکا به ربات متصل شد."
            ),
            reply_markup=get_main_keyboard(is_admin_user(user_id)),
        )

    except Exception as e:
        await loading.delete()
        attempts += 1
        if user_id in login_state:
            login_state[user_id]["otp_attempts"] = attempts
            login_state[user_id]["created_at"] = time.time()
        err_str = str(e)
        wrong_code_keywords = ["InvalidPhoneCode", "CodeIsInvalid", "CodeExpired", "InvalidCode", "Invalid", "invalid"]
        is_wrong_code = any(x in err_str for x in wrong_code_keywords)
        if is_wrong_code and attempts < 3:
            remaining = 3 - attempts
            await bot_api_send(
                event.chat_id,
                (
                    "❌ کد وارد شده اشتباه است!\n\n"
                    f"⚠️ {remaining} تلاش باقی مانده.\n\n"
                    "لطفاً مجدداً کد ۶ رقمی را وارد کنید:"
                ),
                reply_markup=get_login_cancel_keyboard(),
            )
        else:
            try:
                await rub.disconnect()
            except Exception:
                pass
            login_state.pop(user_id, None)
            _cleanup_incomplete_session(user_id)
            if attempts >= 3:
                msg = "❌ ۳ بار تلاش ناموفق.\n\nلطفاً دوباره از مدیریت اکانت شروع کنید."
            else:
                msg = f"❌ خطا در تأیید کد:\n<code>{db.escape_html(err_str[:400])}</code>\n\nلطفاً دوباره از مدیریت اکانت شروع کنید."
            await bot_api_send(
                event.chat_id,
                msg,
                reply_markup=get_main_keyboard(is_admin_user(user_id)),
            )


# ─── هندلرهای تلگرام ──────────────────────────────────────────────────────────

@client.on(events.NewMessage(pattern=r"^/start$"))
async def start_handler(event: events.NewMessage.Event):
    if event.out:
        return
    user_id = event.sender_id
    db.touch_user(user_id)
    is_admin = is_admin_user(user_id)
    text = (
        f"👋 سلام{' ادمین عزیز' if is_admin else ''}!\n\n"
        "🤖 <b>ربات انتقال فایل تلگرام ← روبیکا</b> آماده‌ست.\n\n"
        "📌 <b>نحوه کار:</b>\n"
        "• از منوی زیر اکانت روبیکای خود را متصل کنید.\n"
        "• هر تعداد فایل خواستید بفرستید؛ دانلود هم‌زمان بین کاربران آزاد است و آپلودها به ترتیب در صف انجام می‌شوند.\n"
        "• وضعیت و لغو فایل‌های فعال همیشه در «📋 فایل‌های من» در دسترس است."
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
            "❌ شماره دریافت شده معتبر نیست. لطفاً دستی وارد کنید:",
            reply_markup=get_add_account_keyboard(),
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
            "⚠️ برای استفاده از ربات ابتدا باید اکانت روبیکا خود را اضافه کنید.",
            reply_markup=_make_styled_inline_keyboard([
                [{"text": "➕ اضافه کردن اکانت", "callback_data": "acct_add", "style": "success"}]
            ]),
        )
        return

    if event.grouped_id:
        gid = event.grouped_id
        if gid in grouped_replied:
            return
        grouped_replied[gid] = time.time()
        await bot_api_send(
            event.chat_id,
            "⚠️ چندین فایل به‌صورت آلبوم ارسال کردید!\n\n📎 لطفاً فایل‌ها را <b>یک‌به‌یک</b> ارسال کنید تا هرکدام جداگانه در صف قرار بگیرند.",
        )
        return

    try:
        media_info = get_media_info(event.message)
        if not media_info:
            await bot_api_send(event.chat_id, "⚠️ این نوع فایل پشتیبانی نمی‌شود.")
            return

        safe_name = db.safe_filename(media_info["file_name"])
        pending_confirmations[event.message.id] = {
            "media_type": media_info["media_type"],
            "caption": media_info["caption"],
            "file_size": media_info["file_size"],
            "user_id": user_id,
            "file_name": safe_name,
            "created_at": time.time(),
        }
        type_label = {
            "photo": "🖼 عکس",
            "video": "🎬 ویدیو",
            "audio": "🎵 صدا",
            "voice": "🎤 پیام صوتی",
            "document": "📄 سند",
        }.get(media_info["media_type"], "📎 فایل")
        size_text = f"\n📦 حجم: {db.format_size(media_info['file_size'])}" if media_info["file_size"] else ""
        name_text = f"\n🏷 نام: <code>{db.escape_html(safe_name)}</code>" if safe_name else ""

        await bot_api_send(
            event.chat_id,
            f"{type_label} دریافت شد ✔️{size_text}{name_text}\n\n🎯 مقصد ارسال در روبیکا را انتخاب کنید:",
            reply_markup=get_destination_keyboard_markup(event.message.id),
        )
    except Exception as e:
        await send_error_report("دریافت فایل", f"user={user_id}", str(e))


@client.on(events.NewMessage(func=lambda e: e.is_private and not e.media and not (e.text or "").startswith("/")))
async def text_handler(event: events.NewMessage.Event):
    if event.out:
        return
    user_id = event.sender_id
    db.touch_user(user_id)
    text = (event.text or "").strip()
    if not text:
        return

    # دکمه‌های عمومی
    if text == "👤 مدیریت اکانت‌ها":
        st = login_state.pop(user_id, None)
        if st and st.get("rubika_client"):
            try:
                await st["rubika_client"].disconnect()
            except Exception:
                pass
            _cleanup_incomplete_session(user_id)
        await show_account_management(event.chat_id, user_id)
        return

    if text == "📋 فایل‌های من":
        await show_my_files(event.chat_id, user_id)
        return

    # دکمه‌های پنل ادمین
    if is_admin_user(user_id):
        if text == "⚙️ پنل مدیریت":
            await show_admin_panel(event.chat_id)
            return
        if text == "📊 آمار کلی":
            await show_admin_stats(event.chat_id)
            return
        if text == "👥 کاربران":
            await show_admin_users(event.chat_id)
            return
        if text == "📋 صف فعلی":
            await show_admin_queue(event.chat_id)
            return
        if text == "🔙 بازگشت":
            await bot_api_send(
                event.chat_id,
                "🏠 به منوی اصلی بازگشتید.",
                reply_markup=get_main_keyboard(True),
            )
            return

    # انصراف از لاگین
    if text in ("🔴 انصراف", "انصراف") and user_id in login_state:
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
            "❌ عملیات لاگین لغو شد.",
            reply_markup=get_main_keyboard(is_admin_user(user_id)),
        )
        return

    # state machine لاگین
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

    # بازگشت از ورود یوزرنیم
    if text == "🔴 بازگشت" and user_id in pending_username_input:
        input_info = pending_username_input.pop(user_id, None)
        pending_target_confirm.pop(user_id, None)
        if input_info and input_info["original_msg_id"] in pending_confirmations:
            orig_id = input_info["original_msg_id"]
            await bot_api_send(
                event.chat_id,
                "🎯 مقصد ارسال در روبیکا را انتخاب کنید:",
                reply_markup=get_destination_keyboard_markup(orig_id),
            )
        else:
            await bot_api_send(
                event.chat_id,
                "⚠️ اطلاعات فایل منقضی شده. لطفاً فایل را دوباره ارسال کنید.",
                reply_markup=get_main_keyboard(is_admin_user(user_id)),
            )
        return

    if user_id in pending_username_input:
        await handle_username_input(event)
        return

    await bot_api_send(
        event.chat_id,
        "📎 لطفاً یک فایل، عکس، ویدیو یا صدا ارسال کنید تا به روبیکا منتقل شود.",
        reply_markup=get_main_keyboard(is_admin_user(user_id)),
    )


async def handle_username_input(event) -> None:
    user_id = event.sender_id
    input_info = pending_username_input.get(user_id)
    if not input_info:
        return
    raw = (event.text or "").strip()
    clean = raw.lstrip("@").strip()
    valid = bool(clean) and len(clean) >= 5 and bool(re.match(r"^[a-zA-Z0-9_]+$", clean))
    if not valid:
        await bot_api_send(
            event.chat_id,
            (
                "⚠️ فرمت وارد شده معتبر نیست!\n\n"
                "📌 لطفاً <b>یوزرنیم روبیکا</b> را وارد کنید:\n"
                "✅ حروف انگلیسی، اعداد و <code>_</code> مجاز است\n"
                "✅ حداقل ۵ کاراکتر"
            ),
            reply_markup=get_back_keyboard_markup(),
        )
        return

    original_msg_id = input_info["original_msg_id"]
    file_info = input_info["file_info"]
    loading_msg = await client.send_message(event.chat_id, "🔍 در حال دریافت اطلاعات کاربر روبیکا...")
    user_name_display = f"@{clean}"
    found = False
    user_guid = None
    try:
        loop = asyncio.get_running_loop()
        from rub import get_rubika_user_info_with_session

        session_name = get_user_session_name(user_id) if user_has_session(user_id) else None
        info = await loop.run_in_executor(
            None, lambda: get_rubika_user_info_with_session(clean, session_name)
        )
        if info and info.get("user_guid"):
            user_guid = info["user_guid"]
            user_name_display = f"{info['name']} (@{clean})" if info.get("name") else f"@{clean}"
            found = True
    except Exception as e:
        print(f"  خطا در دریافت اطلاعات یوزرنیم: {e}")
    await loading_msg.delete()

    if not found or not user_guid:
        await bot_api_send(
            event.chat_id,
            "❌ یوزرنیم وارد شده در روبیکا یافت نشد.\n\nلطفاً مجدداً وارد کنید:",
            reply_markup=get_back_keyboard_markup(),
        )
        return

    pending_username_input.pop(user_id, None)
    pending_target_confirm[user_id] = {
        "original_msg_id": original_msg_id,
        "file_info": file_info,
        "rubika_target": user_guid,
        "display_name": user_name_display,
        "created_at": time.time(),
    }
    file_name = file_info.get("file_name", "فایل")
    file_size = file_info.get("file_size", 0)
    size_text = f"\n📦 حجم: {db.format_size(file_size)}" if file_size else ""
    await bot_api_send(
        event.chat_id,
        (
            "🔍 <b>تایید ارسال:</b>\n\n"
            f"📄 فایل: <code>{db.escape_html(file_name)}</code>{size_text}\n"
            f"👤 مقصد: <b>{db.escape_html(user_name_display)}</b>\n\n"
            "آیا ارسال به این کاربر را تایید می‌کنید؟"
        ),
        reply_markup=get_target_confirm_keyboard_markup(original_msg_id),
    )


@client.on(events.CallbackQuery())
async def callback_handler(event: events.CallbackQuery.Event):
    user_id = event.sender_id
    data = event.data.decode("utf-8", errors="ignore")
    message = await event.get_message()
    is_admin = is_admin_user(user_id)

    # ─── مدیریت اکانت ───
    if data == "acct_add":
        await event.answer()
        login_state[user_id] = {"state": "phone", "from_contact": False, "created_at": time.time()}
        await bot_api_edit(
            event.chat_id,
            message.id,
            "📱 <b>افزودن اکانت روبیکا</b>\n\nشماره تلفن خود را وارد کنید یا از دکمه پایین صفحه شیر کنید:",
            reply_markup=_empty_inline(),
        )
        await bot_api_send(
            event.chat_id,
            "📱 شماره را وارد کنید یا شیر کنید:",
            reply_markup=get_add_account_keyboard(),
        )
        return

    if data == "acct_logout":
        await event.answer()
        await bot_api_edit(
            event.chat_id,
            message.id,
            "⚠️ آیا مطمئنید که می‌خواهید از اکانت روبیکا لاگ‌اوت کنید؟\n\nسشن حذف خواهد شد.",
            reply_markup=get_logout_confirm_keyboard(),
        )
        return

    if data == "acct_logout_confirm":
        await event.answer("لاگ‌اوت انجام شد")
        delete_user_session(user_id)
        await bot_api_edit(event.chat_id, message.id, "✅ با موفقیت لاگ‌اوت شدید.", reply_markup=_empty_inline())
        await show_account_management(event.chat_id, user_id)
        return

    if data == "acct_logout_cancel":
        await event.answer()
        await show_account_management(event.chat_id, user_id, edit_msg_id=message.id)
        return

    # ─── تأیید شماره ───
    if data == "phone_confirm_yes":
        state = login_state.get(user_id, {})
        if state.get("state") != "phone_confirm":
            await event.answer("⚠️ وضعیت نامعتبر یا منقضی شده", alert=True)
            return
        await event.answer()
        phone = state.get("phone", "")
        await bot_api_edit(
            event.chat_id,
            message.id,
            f"✅ شماره <code>+{phone}</code> تأیید شد.",
            reply_markup=_empty_inline(),
        )
        await _proceed_send_otp(event.chat_id, user_id, phone)
        return

    if data == "phone_confirm_edit":
        await event.answer()
        login_state[user_id] = {"state": "phone", "from_contact": False, "created_at": time.time()}
        await bot_api_edit(event.chat_id, message.id, "✏️ لطفاً شماره را دوباره وارد کنید:", reply_markup=_empty_inline())
        return

    # ─── فایل‌های من و صف ادمین ───
    if data == "myfiles_refresh":
        await event.answer("به‌روزرسانی شد")
        await show_my_files(event.chat_id, user_id, edit_msg_id=message.id)
        return

    if data == "adminqueue_refresh":
        if not is_admin:
            await event.answer("دسترسی ندارید", alert=True)
            return
        await event.answer("به‌روزرسانی شد")
        await show_admin_queue(event.chat_id, edit_msg_id=message.id)
        return

    # ─── انتخاب مقصد ───
    if data.startswith("dest_saved:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await event.answer("⚠️ خطا", alert=True)
            return
        file_info = pending_confirmations.pop(original_msg_id, None)
        if not file_info:
            await bot_api_edit(
                event.chat_id,
                message.id,
                "⚠️ اطلاعات فایل منقضی شده یا یافت نشد. لطفاً دوباره ارسال کنید.",
                reply_markup=_empty_inline(),
            )
            return
        await event.answer("به صف اضافه شد")
        await enqueue_download_task(
            user_id=user_id,
            chat_id=event.chat_id,
            original_msg_id=original_msg_id,
            status_msg_id=message.id,
            file_info=file_info,
            rubika_target="me",
            target_display="💾 سیو مسیج",
        )
        return

    if data.startswith("dest_other:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await event.answer("⚠️ خطا", alert=True)
            return
        file_info = pending_confirmations.get(original_msg_id)
        if not file_info:
            await bot_api_edit(event.chat_id, message.id, "⚠️ اطلاعات فایل یافت نشد.", reply_markup=_empty_inline())
            return
        await event.answer()
        pending_username_input[user_id] = {
            "original_msg_id": original_msg_id,
            "file_info": file_info,
            "created_at": time.time(),
        }
        await bot_api_edit(
            event.chat_id,
            message.id,
            "✏️ لطفاً <b>یوزرنیم روبیکا</b> مخاطب موردنظر را ارسال کنید:\n\n📌 مثال: <code>@username</code> یا <code>username</code>",
            reply_markup=_empty_inline(),
        )
        await bot_api_send(
            event.chat_id,
            "برای برگشت از دکمه زیر استفاده کنید:",
            reply_markup=get_back_keyboard_markup(),
        )
        return

    if data.startswith("dest_cancel:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await event.answer("⚠️ خطا", alert=True)
            return
        pending_confirmations.pop(original_msg_id, None)
        await event.answer("لغو شد")
        await bot_api_edit(event.chat_id, message.id, "🔴 ارسال فایل لغو شد.", reply_markup=_empty_inline())
        return

    if data.startswith("target_edit:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await event.answer("⚠️ خطا", alert=True)
            return
        confirm_info = pending_target_confirm.pop(user_id, None)
        if not confirm_info:
            await bot_api_edit(event.chat_id, message.id, "⚠️ اطلاعات فایل منقضی شده.", reply_markup=_empty_inline())
            return
        await event.answer()
        pending_username_input[user_id] = {
            "original_msg_id": original_msg_id,
            "file_info": confirm_info["file_info"],
            "created_at": time.time(),
        }
        await bot_api_edit(
            event.chat_id,
            message.id,
            "✏️ لطفاً یوزرنیم جدید را وارد کنید:",
            reply_markup=_empty_inline(),
        )
        await bot_api_send(
            event.chat_id,
            "برای برگشت از دکمه زیر استفاده کنید:",
            reply_markup=get_back_keyboard_markup(),
        )
        return

    if data.startswith("target_confirm:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await event.answer("⚠️ خطا", alert=True)
            return
        confirm_info = pending_target_confirm.pop(user_id, None)
        if not confirm_info:
            await bot_api_edit(event.chat_id, message.id, "⚠️ اطلاعات تایید یافت نشد یا منقضی شده.", reply_markup=_empty_inline())
            return
        pending_confirmations.pop(original_msg_id, None)
        await event.answer("به صف اضافه شد")
        # بازگرداندن کیبورد اصلی
        await bot_api_send(
            event.chat_id,
            "✅ درخواست ثبت شد.",
            reply_markup=get_main_keyboard(is_admin),
        )
        await enqueue_download_task(
            user_id=user_id,
            chat_id=event.chat_id,
            original_msg_id=original_msg_id,
            status_msg_id=message.id,
            file_info=confirm_info["file_info"],
            rubika_target=confirm_info["rubika_target"],
            target_display=confirm_info.get("display_name") or "@user",
        )
        return

    if data.startswith("target_cancel:"):
        try:
            original_msg_id = int(data.split(":", 1)[1])
        except Exception:
            await event.answer("⚠️ خطا", alert=True)
            return
        pending_target_confirm.pop(user_id, None)
        pending_confirmations.pop(original_msg_id, None)
        pending_username_input.pop(user_id, None)
        await event.answer("لغو شد")
        await bot_api_edit(event.chat_id, message.id, "🔴 عملیات لغو شد.", reply_markup=_empty_inline())
        await bot_api_send(
            event.chat_id,
            "🏠 به منوی اصلی بازگشتید.",
            reply_markup=get_main_keyboard(is_admin),
        )
        return

    # ─── لغو یکپارچه با task_id ───
    if data.startswith("cancel_task:"):
        try:
            task_id = int(data.split(":", 1)[1])
        except Exception:
            await event.answer("⚠️ شناسه نامعتبر", alert=True)
            return

        ok, code, task = db.request_cancel(task_id, requester_id=user_id, is_admin=is_admin)
        if not ok:
            if code == "not_found":
                await event.answer("تسک یافت نشد.", alert=True)
            elif code == "forbidden":
                await event.answer("اجازه لغو این فایل را ندارید.", alert=True)
            else:
                await event.answer("این فایل قبلاً تمام شده یا لغو شده است.", alert=True)
            return

        if not task:
            return

        nm = task.get("stored_name") or task.get("file_name") or "فایل"
        t_chat_id = int(task.get("chat_id") or 0)
        t_msg_id = int(task.get("status_msg_id") or 0)

        if code == "cancelled_now":
            # فوراً از waiting_download یا queued حذف شده
            fp = task.get("file_path")
            if fp:
                Path(fp).unlink(missing_ok=True)
            _last_queue_texts.pop(task_id, None)
            await event.answer("لغو شد ✅")
            cancelled_text = (
                f"🔴 <b>عملیات لغو شد و فایل حذف گردید.</b>\n\n"
                f"🆔 کد: <code>#{task_id}</code>\n"
                f"📄 فایل: <code>{db.escape_html(nm)}</code>"
            )
            if t_chat_id and t_msg_id:
                await bot_api_edit(t_chat_id, t_msg_id, cancelled_text, reply_markup=_empty_inline(), important=True)
            if message.id != t_msg_id:
                # از «فایل‌های من» یا «صف فعلی» کلیک شده
                if is_admin and "صف فعلی سیستم" in (message.text or ""):
                    await show_admin_queue(event.chat_id, edit_msg_id=message.id)
                else:
                    await show_my_files(event.chat_id, user_id, edit_msg_id=message.id)
        else:
            # در downloading یا uploading است
            ev = active_dl_cancel_events.get(task_id)
            if ev:
                ev.set()
            await event.answer("درخواست لغو ثبت شد، در حال توقف...")
            if t_chat_id and t_msg_id and task.get("status") == "uploading":
                await bot_api_edit(
                    t_chat_id,
                    t_msg_id,
                    (
                        f"⏳ <b>در حال لغو آپلود...</b>\n\n"
                        f"🆔 کد: <code>#{task_id}</code>\n"
                        f"📄 فایل: <code>{db.escape_html(nm)}</code>"
                    ),
                    reply_markup=_empty_inline(),
                )
            if message.id != t_msg_id:
                if is_admin and "صف فعلی سیستم" in (message.text or ""):
                    await show_admin_queue(event.chat_id, edit_msg_id=message.id)
                else:
                    await show_my_files(event.chat_id, user_id, edit_msg_id=message.id)


# ─── main ─────────────────────────────────────────────────────────────────────

async def _notify_recovered_downloads(recovered: List[Dict[str, Any]]) -> None:
    for t in recovered:
        fp = t.get("file_path")
        if fp:
            Path(fp).unlink(missing_ok=True)
        chat_id = int(t.get("chat_id") or 0)
        msg_id = int(t.get("status_msg_id") or 0)
        if not chat_id or not msg_id:
            continue
        nm = t.get("stored_name") or t.get("file_name") or "فایل"
        if t.get("cancel_requested"):
            text = (
                f"🔴 <b>دانلود لغو شد.</b>\n\n"
                f"🆔 کد: <code>#{t['id']}</code>\n"
                f"📄 فایل: <code>{db.escape_html(nm)}</code>"
            )
        else:
            text = (
                f"❌ <b>دانلود به دلیل ری‌استارت ربات متوقف شد.</b>\n\n"
                f"🆔 کد: <code>#{t['id']}</code>\n"
                f"📄 فایل: <code>{db.escape_html(nm)}</code>\n"
                "🔁 لطفاً فایل را مجدداً ارسال کنید."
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
        print("🤖 ربات تلگرام (SQLite) راه‌اندازی شد")

        if recovered:
            print(f"[Recovery] {len(recovered)} دانلود نیمه‌کاره پاکسازی شد.")
            await _notify_recovered_downloads(recovered)

        bg_tasks.append(asyncio.create_task(queue_position_monitor()))
        bg_tasks.append(asyncio.create_task(state_cleanup_task()))
        await client.run_until_disconnected()
    except (AuthKeyError, AuthKeyDuplicatedError, AuthKeyUnregisteredError) as e:
        print(f"🔑 session نامعتبر: {type(e).__name__}")
        _delete_session()
    except FloodWaitError as e:
        print(f"⏳ FloodWait: {e.seconds} ثانیه")
    except KeyboardInterrupt:
        print("\n👋 ربات متوقف شد")
    except Exception as e:
        print(f"⚠️ خطا: {type(e).__name__}: {e}")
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