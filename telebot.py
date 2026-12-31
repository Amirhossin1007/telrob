# telebot.py
import os
import json
import asyncio
import time
import uuid
import random
import re
import aiohttp
from pathlib import Path
from typing import Optional, Dict, Any

from dotenv import load_dotenv
from telethon import TelegramClient, events, Button
from telethon.sessions import StringSession
from telethon.errors.rpcerrorlist import MessageNotModifiedError
from telethon.tl.types import (
    MessageMediaDocument, MessageMediaPhoto,
    DocumentAttributeFilename, DocumentAttributeVideo, DocumentAttributeAudio,
    InputDocumentFileLocation, InputPhotoFileLocation,
)
from telethon.tl.functions.upload import GetFileRequest
from telethon.tl.custom import Message

load_dotenv()

API_ID        = int(os.getenv("API_ID", "0"))
API_HASH      = os.getenv("API_HASH", "").strip()
BOT_TOKEN     = os.getenv("BOT_TOKEN", "").strip()
ADMIN_USER_ID = int(os.getenv("ADMIN_USER_ID", "0"))

if not API_ID or not API_HASH or not BOT_TOKEN or not ADMIN_USER_ID:
    raise RuntimeError("مقادیر API_ID، API_HASH، BOT_TOKEN و ADMIN_USER_ID در .env ناقص است.")

BASE_DIR      = Path(__file__).resolve().parent
DOWNLOAD_DIR  = BASE_DIR / "downloads"
QUEUE_DIR     = BASE_DIR / "queue"
SESSIONS_DIR  = BASE_DIR / "sessions"
QUEUE_FILE    = QUEUE_DIR / "tasks.jsonl"
PROCESSING_FILE = QUEUE_DIR / "processing.json"
SESSION_FILE  = BASE_DIR / "bot_session.txt"
STATS_FILE    = BASE_DIR / "stats.json"

for d in (DOWNLOAD_DIR, QUEUE_DIR, SESSIONS_DIR):
    d.mkdir(parents=True, exist_ok=True)

NUM_CONNECTIONS         = 20
REQUESTS_PER_CONNECTION = 8
CHUNK_SIZE              = 512 * 1024
MAX_DOWNLOAD_RETRIES    = 2

# ─── شمارنده فایل ────────────────────────────────────────────────────────────
_file_counter_lock = asyncio.Lock()

def _get_next_file_number() -> int:
    stats = load_stats()
    return stats.get("total_files_queued", 0) + 1

def make_numbered_filename(original_name: str, number: int) -> str:
    p = Path(original_name)
    return f"{p.stem}-{number}{p.suffix}"

def generate_unique_prefix() -> str:
    import random as _random
    return f"{_random.randint(1000, 9999)}"

# ─── state machines ──────────────────────────────────────────────────────────
user_busy: Dict[int, bool] = {}
active_downloads: Dict[int, asyncio.Event] = {}
pending_confirmations: Dict[int, Dict[str, Any]] = {}
pending_target_selection: Dict[int, Dict[str, Any]] = {}
pending_username_input: Dict[int, Dict[str, Any]] = {}
pending_target_confirm: Dict[int, Dict[str, Any]] = {}
grouped_replied: Dict[int, bool] = {}
upload_cancel_keys: Dict[str, str] = {}
upload_live_cancel_keys: Dict[str, str] = {}
upload_live_cancel_events: Dict[str, bool] = {}
upload_done_flags: Dict[str, asyncio.Event] = {}

# ─── login state per user ────────────────────────────────────────────────────
# state: 'phone' | 'phone_confirm' | 'otp'
login_state: Dict[int, Dict[str, Any]] = {}

# ─── Bot API HTTP ─────────────────────────────────────────────────────────────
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

def _make_styled_reply_keyboard(rows: list, resize: bool = True, one_time: bool = True) -> dict:
    keyboard = []
    for row in rows:
        kb_row = []
        for btn in row:
            b = {"text": btn["text"]}
            if btn.get("style"):
                b["style"] = btn["style"]
            kb_row.append(b)
        keyboard.append(kb_row)
    return {"keyboard": keyboard, "resize_keyboard": resize, "one_time_keyboard": one_time}

async def bot_api_send(chat_id: int, text: str, reply_markup: dict = None, parse_mode: str = "Markdown") -> Optional[int]:
    payload = {"chat_id": chat_id, "text": text, "parse_mode": parse_mode}
    if reply_markup:
        payload["reply_markup"] = json.dumps(reply_markup)
    try:
        session = await _get_http_session()
        async with session.post(f"{TG_API_BASE}/sendMessage", json=payload) as resp:
            data = await resp.json()
            if data.get("ok"):
                return data["result"]["message_id"]
    except Exception as e:
        print(f"[bot_api_send] خطا: {e}")
    return None

async def bot_api_edit(chat_id: int, message_id: int, text: str, reply_markup: dict = None, parse_mode: str = "Markdown") -> bool:
    payload = {"chat_id": chat_id, "message_id": message_id, "text": text, "parse_mode": parse_mode}
    if reply_markup is not None:
        payload["reply_markup"] = json.dumps(reply_markup)
    try:
        session = await _get_http_session()
        async with session.post(f"{TG_API_BASE}/editMessageText", json=payload) as resp:
            data = await resp.json()
            return data.get("ok", False)
    except Exception as e:
        print(f"[bot_api_edit] خطا: {e}")
    return False

async def bot_api_delete(chat_id: int, message_id: int) -> bool:
    payload = {"chat_id": chat_id, "message_id": message_id}
    try:
        session = await _get_http_session()
        async with session.post(f"{TG_API_BASE}/deleteMessage", json=payload) as resp:
            data = await resp.json()
            return data.get("ok", False)
    except Exception as e:
        print(f"[bot_api_delete] خطا: {e}")
    return False

# ─── سشن روبیکا per-user ─────────────────────────────────────────────────────

def get_user_session_path(user_id: int) -> Path:
    return SESSIONS_DIR / f"{user_id}"

def user_has_session(user_id: int) -> bool:
    """فقط سشن‌های کامل (با داده معتبر) رو True برمیگردونه"""
    base = get_user_session_path(user_id)
    for suffix in ("", ".session", ".sqlite", ".rp"):
        p = base.with_suffix(suffix)
        if p.exists():
            # فایل باید حداقل 100 بایت داشته باشه — سشن‌های ناقص معمولاً خالی یا خیلی کوچکن
            try:
                if p.stat().st_size > 100:
                    return True
            except Exception:
                pass
    return False

def get_user_session_name(user_id: int) -> str:
    """نام session برای rubpy (بدون پسوند)"""
    return str(get_user_session_path(user_id))

def delete_user_session(user_id: int) -> None:
    """
    لاگ‌اوت از روبیکا و حذف سشن.
    با حذف فایل سشن SQLite، توکن در روبیکا invalid میشه = لاگ‌اوت واقعی.
    """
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
    """حذف سشن ناقص (بدون لاگ‌اوت — چون لاگین کامل نشده)"""
    base = get_user_session_path(user_id)
    deleted = False
    for suffix in ("", ".session", ".sqlite", ".rp", ".json"):
        p = base.with_suffix(suffix)
        if p.exists():
            try: p.unlink(); deleted = True; print(f"سشن ناقص حذف شد: {p.name}")
            except Exception as e: print(f"خطا در حذف سشن ناقص: {e}")
    if deleted:
        print(f"سشن ناقص کاربر {user_id} پاکسازی شد")


def get_user_rubika_info(user_id: int) -> Optional[Dict[str, Any]]:
    """اطلاعات اکانت روبیکا کاربر رو از سشن می‌خونه"""
    if not user_has_session(user_id):
        return None
    try:
        from rubpy import Client as RubikaClient
        session_name = get_user_session_name(user_id)
        rub = RubikaClient(name=session_name)
        rub.start()
        try:
            me = rub.get_me()
            raw = getattr(me, 'original_update', None)
            if isinstance(raw, dict):
                user_data = raw.get('user') or raw
                first = user_data.get('first_name', '') or ''
                last  = user_data.get('last_name', '') or ''
                phone = user_data.get('phone', '') or ''
                guid  = user_data.get('user_guid', '') or ''
                return {"name": f"{first} {last}".strip(), "phone": phone, "user_guid": guid}
            # fallback به attribute
            first = getattr(me, 'first_name', '') or ''
            last  = getattr(me, 'last_name',  '') or ''
            return {"name": f"{first} {last}".strip(), "phone": "", "user_guid": ""}
        finally:
            try: rub.disconnect()
            except: pass
    except Exception as e:
        print(f"get_user_rubika_info error: {e}")
        return None

# ─── نرمال‌سازی شماره تلفن ──────────────────────────────────────────────────

def normalize_phone(raw: str) -> Optional[str]:
    """
    فرمت‌های قابل قبول و تبدیل به 98912XXXXXXX:
    +98912... (13 کاراکتر با +) → 12 رقم بدون +
    98912...  (12 رقم)
    +980912.. (14 کاراکتر با +) → 13 رقم
    980912... (13 رقم)
    0912...   (11 رقم)
    912...    (10 رقم)
    """
    s = raw.strip().replace(" ", "").replace("-", "")
    # حذف + از ابتدا
    if s.startswith("+"):
        s = s[1:]
    # حالا باید فقط عدد باشه
    if not s.isdigit():
        return None
    # فرمت‌ها:
    if s.startswith("98") and len(s) == 12:      # 98912XXXXXXX
        return s
    if s.startswith("980") and len(s) == 13:     # 980912XXXXXXX → 98912...
        return "98" + s[3:]                       # حذف 0 اضافه
    if s.startswith("09") and len(s) == 11:      # 09123456789
        return "98" + s[1:]
    if s.startswith("9") and not s.startswith("98") and len(s) == 10:  # 9123456789
        return "98" + s
    return None

# ─── آمار ────────────────────────────────────────────────────────────────────

def load_stats() -> Dict[str, Any]:
    if STATS_FILE.exists():
        try:
            return json.loads(STATS_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {
        "total_success": 0, "total_failed": 0, "total_bytes": 0,
        "total_upload_bytes": 0, "total_files_queued": 0,
        "max_upload_speed": 0,
        "upload_times": [], "upload_bytes_list": [], "upload_history": [],
        "users": {},
        "file_types": {"photo": 0, "video": 0, "audio": 0, "voice": 0, "document": 0},
        "download_times": [], "download_bytes_list": [], "download_speeds": [],
        "total_download_bytes": 0, "download_history": [], "recent_files": [],
    }

def save_stats(stats: Dict[str, Any]) -> None:
    try:
        STATS_FILE.write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception as e:
        print(f"⚠️ خطا در ذخیره آمار: {e}")

def record_download(user_id: int, file_name: str, file_size: int, duration: float, speed_bps: float) -> None:
    import datetime
    stats = load_stats()
    for key in ("download_times","download_bytes_list","download_speeds","download_history","recent_files"):
        if key not in stats: stats[key] = []
    if "total_download_bytes" not in stats: stats["total_download_bytes"] = 0
    stats["download_times"].append(duration)
    stats["download_bytes_list"].append(file_size)
    stats["download_speeds"].append(speed_bps)
    stats["total_download_bytes"] = stats.get("total_download_bytes", 0) + file_size
    stats["download_history"].append({"size": file_size, "duration": round(duration,1), "speed": round(speed_bps,0), "timestamp": datetime.datetime.now().strftime("%Y-%m-%d %H:%M")})
    stats["recent_files"].append({"user_id": user_id, "file_name": file_name, "size": file_size, "dl_duration": round(duration,1), "dl_speed": round(speed_bps,0), "ul_duration": 0, "ul_speed": 0, "target": "", "timestamp": datetime.datetime.now().strftime("%Y-%m-%d %H:%M"), "status": "در حال آپلود"})
    for key in ("download_times","download_bytes_list","download_speeds"):
        if len(stats[key]) > 50: stats[key] = stats[key][-50:]
    if len(stats["download_history"]) > 20: stats["download_history"] = stats["download_history"][-20:]
    if len(stats["recent_files"]) > 200: stats["recent_files"] = stats["recent_files"][-200:]
    save_stats(stats)

def record_queued(user_id: int, file_size: int, file_type: str = "document") -> None:
    stats = load_stats()
    stats["total_files_queued"] = stats.get("total_files_queued", 0) + 1
    user_key = str(user_id)
    if user_key not in stats["users"]:
        stats["users"][user_key] = {"queued":0,"success":0,"failed":0,"bytes_queued":0,"bytes_uploaded":0,"max_upload_speed":0,"photo":0,"video":0,"audio":0,"voice":0,"document":0}
    stats["users"][user_key]["queued"] = stats["users"][user_key].get("queued",0) + 1
    stats["users"][user_key]["bytes_queued"] = stats["users"][user_key].get("bytes_queued",0) + file_size
    stats["users"][user_key]["bytes"] = stats["users"][user_key].get("bytes_queued",0)
    stats["users"][user_key][file_type] = stats["users"][user_key].get(file_type,0) + 1
    stats["total_bytes"] = stats.get("total_bytes",0) + file_size
    if "file_types" not in stats: stats["file_types"] = {"photo":0,"video":0,"audio":0,"voice":0,"document":0}
    stats["file_types"][file_type] = stats["file_types"].get(file_type,0) + 1
    save_stats(stats)

def format_duration_persian(seconds: float) -> str:
    seconds = max(int(seconds), 1)
    if seconds < 60: return f"{seconds} ثانیه"
    elif seconds < 3600:
        m = seconds // 60; s = seconds % 60
        return f"{m} دقیقه و {s} ثانیه" if s else f"{m} دقیقه"
    else:
        h = seconds // 3600; m = (seconds % 3600) // 60
        return f"{h} ساعت و {m} دقیقه" if m else f"{h} ساعت"

def estimate_upload_time_average(file_size: int) -> str:
    """
    میانگین زمان ۱۰ فایل اخیر که نزدیک‌ترین حجم به فایل فعلی دارند.
    اگه داده کافی نبود خالی برمیگردونه.
    """
    stats = load_stats()
    times = stats.get("upload_times", [])
    sizes = stats.get("upload_bytes_list", [])
    if not times or not sizes or len(times) != len(sizes):
        return ""
    valid = [(t, s) for t, s in zip(times, sizes) if t > 0 and s > 0]
    if not valid:
        return ""
    # نزدیک‌ترین ۱۰ فایل به حجم فعلی
    closest = sorted(valid, key=lambda x: abs(x[1] - file_size))[:10]
    avg_sec = sum(t for t, s in closest) / len(closest)
    return f"~{format_duration_persian(avg_sec)}"

def get_avg_upload_speed_bps() -> Optional[float]:
    stats = load_stats()
    times = stats.get("upload_times",[]); sizes = stats.get("upload_bytes_list",[])
    if not times or not sizes or len(times)!=len(sizes): return None
    valid = [(t,s) for t,s in zip(times,sizes) if t>0 and s>0]
    if not valid: return None
    return sum(s/t for t,s in valid)/len(valid)

def estimate_queue_time(queue_count: int) -> str:
    avg_speed = get_avg_upload_speed_bps()
    if avg_speed and avg_speed > 0:
        stats = load_stats(); sizes = stats.get("upload_bytes_list",[])
        if sizes:
            avg_size = sum(sizes)/len(sizes)
            return f"~{format_duration_persian(max((avg_size/avg_speed)*queue_count,4))}"
    return f"~{format_duration_persian(queue_count*5*60)}"

def is_system_busy() -> bool:
    return PROCESSING_FILE.exists()

def get_queue_count() -> int:
    if not QUEUE_FILE.exists(): return 0
    try:
        lines = [l for l in QUEUE_FILE.read_text(encoding="utf-8").splitlines() if l.strip()]
        return len(lines)
    except: return 0

def format_stats_message(stats: Dict[str, Any]) -> str:
    total_success = stats.get("total_success",0); total_failed = stats.get("total_failed",0)
    total_bytes = stats.get("total_bytes",0); total_queued = stats.get("total_files_queued",0)
    sys_max_spd = stats.get("max_upload_speed",0); total_users = len(stats.get("users",{}))
    total_upload_bytes = stats.get("total_upload_bytes",0) or sum(stats.get("upload_bytes_list",[]))
    queue_count = get_queue_count(); is_uploading = is_system_busy()
    rate = f"{(total_success/(total_success+total_failed)*100):.1f}%" if (total_success+total_failed)>0 else "N/A"
    avg_speed = get_avg_upload_speed_bps()
    speed_str = format_speed(avg_speed) if avg_speed and avg_speed>0 else "N/A"
    sys_max_spd_str = format_speed(sys_max_spd) if sys_max_spd and sys_max_spd>0 else "N/A"
    _ul_times = stats.get("upload_times",[]); _ul_sizes = stats.get("upload_bytes_list",[])
    _ul_spds = [s/t for t,s in zip(_ul_times,_ul_sizes) if t>0 and s>0]
    sys_min_spd_str = format_speed(min(_ul_spds)) if _ul_spds else "N/A"
    times = stats.get("upload_times",[])
    if times:
        avg_time_str=format_duration_persian(sum(times)/len(times)); min_time_str=format_duration_persian(min(times)); max_time_str=format_duration_persian(max(times))
    else: avg_time_str=min_time_str=max_time_str="N/A"
    sizes = stats.get("upload_bytes_list",[])
    if sizes:
        avg_size_str=format_size(int(sum(sizes)/len(sizes))); max_size_str=format_size(max(sizes)); min_size_str=format_size(min(sizes))
    else: avg_size_str=max_size_str=min_size_str="N/A"
    dl_times=stats.get("download_times",[]); dl_sizes=stats.get("download_bytes_list",[]); dl_speeds=stats.get("download_speeds",[]); dl_total_bytes=stats.get("total_download_bytes",0)
    if dl_times:
        dl_avg_time_str=format_duration_persian(sum(dl_times)/len(dl_times)); dl_min_time_str=format_duration_persian(min(dl_times)); dl_max_time_str=format_duration_persian(max(dl_times))
    else: dl_avg_time_str=dl_min_time_str=dl_max_time_str="N/A"
    if dl_speeds:
        dl_avg_spd_str=format_speed(sum(dl_speeds)/len(dl_speeds)); dl_max_spd_str=format_speed(max(dl_speeds)); dl_min_spd_str=format_speed(min(dl_speeds))
    else: dl_avg_spd_str=dl_max_spd_str=dl_min_spd_str="N/A"
    if dl_sizes:
        dl_avg_size=format_size(int(sum(dl_sizes)/len(dl_sizes))); dl_max_size=format_size(max(dl_sizes)); dl_min_size=format_size(min(dl_sizes))
    else: dl_avg_size=dl_max_size=dl_min_size="N/A"
    file_types=stats.get("file_types",{}); types_str=""; type_icons={"photo":"🖼","video":"🎬","audio":"🎵","voice":"🎤","document":"📄"}; total_file_count=0
    for ft,icon in type_icons.items():
        cnt=file_types.get(ft,0); total_file_count+=cnt
        if cnt>0: types_str+=f"  {icon} {ft}: `{cnt}`\n"
    if not types_str: types_str="  هنوز آماری ثبت نشده\n"
    recent_files=stats.get("recent_files",[]); recent_str=""
    if recent_files:
        recent_str="\n\n📜 **۵ فایل پردازش‌شده اخیر:**\n"
        for f in recent_files[-5:]:
            sz=format_size(f.get("size",0)); nm=f.get("file_name","نامشخص"); nm=(nm[:20]+"...") if len(nm)>20 else nm
            u_id=f.get("user_id","?"); dl_time=format_duration_persian(f.get("dl_duration",0))
            ul_dur_raw=f.get("ul_duration",0); ul_time=format_duration_persian(ul_dur_raw) if ul_dur_raw>0 else "در انتظار"
            stat=f.get("status",""); target=f.get("target",""); target_part=f" | 🎯 {target}" if target else ""
            recent_str+=f"  • 👤 `{u_id}` | 📄 `{nm}` ({sz}){target_part}\n    📥 {dl_time} | ☁️ {ul_time} [{stat}]\n"
    if is_uploading and queue_count==0: queue_status="⚙️ یک فایل در حال آپلود"
    elif is_uploading: queue_status=f"⚙️ در حال آپلود + {queue_count} فایل در انتظار"
    elif queue_count>0: queue_status=f"📋 {queue_count} فایل در صف"
    else: queue_status="✅ صف خالی"
    est_str=estimate_queue_time(queue_count+(1 if is_uploading else 0)) if (queue_count>0 or is_uploading) else "—"
    users_detail=""
    users_data=stats.get("users",{})
    if users_data:
        users_detail="\n\n👥 **آمار کاربران:**\n"
        for uid,udata in users_data.items():
            q=udata.get("queued",0); b_queued=udata.get("bytes_queued",udata.get("bytes",0)); b_uploaded=udata.get("bytes_uploaded",0)
            u_max_spd=format_speed(udata.get("max_upload_speed",0))
            u_types=[]; [u_types.append(f"{icon}{udata.get(ft,0)}") for ft,icon in type_icons.items() if udata.get(ft,0)>0]
            types_part=" | "+" ".join(u_types) if u_types else ""
            users_detail+=f"  • `{uid}` — {q} فایل | دریافتی: {format_size(b_queued)}{(' | آپلود: '+format_size(b_uploaded)) if b_uploaded else ''} | بالاترین سرعت: {u_max_spd}{types_part}\n"
    return (
        "📊 **آمار پیشرفته ربات**\n━━━━━━━━━━━━━━━━━━━━\n\n"
        f"✅ **موفق:** `{total_success}` | ❌ **ناموفق:** `{total_failed}` | 📈 **نرخ:** `{rate}`\n\n"
        f"📦 **مجموع کل فایل‌ها:** `{total_file_count}` فایل\n"
        f"💽 **حجم کل دریافتی:** `{format_size(total_bytes)}`\n"
        f"☁️ **حجم کل آپلود شده:** `{format_size(total_upload_bytes)}`\n"
        f"📋 **کل فایل‌های در صف:** `{total_queued}`\n\n"
        "☁️ **آمار آپلود:**\n"
        f"  🚀 میانگین سرعت: `{speed_str}`\n"
        f"  ⚡️ بیشترین سرعت: `{sys_max_spd_str}` | 🐢 کمترین: `{sys_min_spd_str}`\n"
        f"  ⏱ میانگین زمان: `{avg_time_str}`\n"
        f"  ⚡️ سریع‌ترین: `{min_time_str}` | کندترین: `{max_time_str}`\n"
        f"  📏 میانگین حجم: `{avg_size_str}` | کوچک: `{min_size_str}` | بزرگ: `{max_size_str}`\n\n"
        "📥 **آمار دانلود:**\n"
        f"  💾 حجم کل دانلود: `{format_size(dl_total_bytes)}`\n"
        f"  🚀 میانگین سرعت: `{dl_avg_spd_str}`\n"
        f"  ⬆️ بیشترین سرعت: `{dl_max_spd_str}` | ⬇️ کمترین: `{dl_min_spd_str}`\n"
        f"  ⏱ میانگین زمان: `{dl_avg_time_str}`\n"
        f"  ⚡️ سریع‌ترین: `{dl_min_time_str}` | کندترین: `{dl_max_time_str}`\n"
        f"  📏 میانگین حجم: `{dl_avg_size}` | کوچک: `{dl_min_size}` | بزرگ: `{dl_max_size}`\n\n"
        f"🗂 **انواع فایل ارسال‌شده:**\n{types_str}\n"
        f"📬 **وضعیت صف:** {queue_status}\n"
        f"🕐 **زمان تخمینی تا پایان صف:** `{est_str}`\n\n"
        f"👥 **تعداد کاربران:** `{total_users}`"
        f"{users_detail}{recent_str}\n"
        "━━━━━━━━━━━━━━━━━━━━"
    )

# ─── session ──────────────────────────────────────────────────────────────────

def _load_session() -> StringSession:
    if SESSION_FILE.exists():
        saved = SESSION_FILE.read_text().strip()
        if saved:
            print("📂 session ذخیره‌شده پیدا شد")
            return StringSession(saved)
        SESSION_FILE.unlink()
    print("🆕 session جدید ساخته می‌شود")
    return StringSession()

def _save_session(c: TelegramClient) -> None:
    try:
        s = c.session.save()
        if s: SESSION_FILE.write_text(s)
    except Exception as e:
        print(f"⚠️ خطا در ذخیره session: {e}")

def _delete_session() -> None:
    if SESSION_FILE.exists():
        SESSION_FILE.unlink()

client = TelegramClient(_load_session(), API_ID, API_HASH, flood_sleep_threshold=60)

# ─── ابزارهای کمکی ────────────────────────────────────────────────────────────

async def send_error_report(stage: str, detail: str, error: str) -> None:
    try:
        await client.send_message(ADMIN_USER_ID, f"🚨 **خطا در {stage}**\n\n📄 {detail}\n❌ خطا: `{error}`")
    except: pass

def safe_filename(name: str) -> str:
    return name.replace('/','_').replace('\\','_').replace('\0','').strip()

def format_size(size_bytes: int) -> str:
    if size_bytes < 1024: return f"{size_bytes}B"
    elif size_bytes < 1024**2: return f"{size_bytes/1024:.1f}KB"
    elif size_bytes < 1024**3: return f"{size_bytes/1024**2:.2f}MB"
    else: return f"{size_bytes/1024**3:.2f}GB"

def format_speed(speed_bps: float) -> str:
    if speed_bps < 1024: return f"{speed_bps:.0f}B/s"
    elif speed_bps < 1024**2: return f"{speed_bps/1024:.1f}KB/s"
    elif speed_bps < 1024**3: return f"{speed_bps/1024**2:.2f}MB/s"
    else: return f"{speed_bps/1024**3:.2f}GB/s"

def format_progress_bar(percent: float, width: int = 20) -> str:
    filled = int(width * percent / 100)
    return f"[{'█'*filled}{'▒'*(width-filled)}]"

def get_media_info(message: Message) -> Optional[Dict[str, Any]]:
    if not message.media: return None
    media = message.media
    if isinstance(media, MessageMediaPhoto):
        photo = media.photo
        file_id = getattr(photo.sizes[-1],'id',photo.id) if hasattr(photo,'sizes') and photo.sizes else photo.id
        file_size = getattr(photo,'size',0) or (sum(getattr(s,'size',0) for s in photo.sizes) if hasattr(photo,'sizes') else 0)
        return {"media_type":"photo","file_id":file_id,"file_size":file_size,"caption":message.text or "","file_name":f"photo_{file_id}.jpg"}
    elif isinstance(media, MessageMediaDocument):
        doc=media.document; file_name=None; media_type="document"
        for attr in doc.attributes:
            if isinstance(attr, DocumentAttributeFilename): file_name=attr.file_name
            if isinstance(attr, DocumentAttributeVideo): media_type="video"
            elif isinstance(attr, DocumentAttributeAudio): media_type="voice" if getattr(attr,'voice',False) else "audio"
        if not file_name:
            ext={"video":".mp4","audio":".mp3","voice":".ogg","document":".bin"}.get(media_type,".bin")
            file_name=f"{media_type}_{doc.id}{ext}"
        return {"media_type":media_type,"file_id":doc.id,"file_size":doc.size,"caption":message.text or "","file_name":file_name}
    return None

def append_task(task: Dict[str, Any]) -> None:
    with open(QUEUE_FILE,"a",encoding="utf-8") as f:
        f.write(json.dumps(task, ensure_ascii=False)+"\n")

def remove_task_from_queue(path: str) -> None:
    if not QUEUE_FILE.exists(): return
    try:
        lines=[l for l in QUEUE_FILE.read_text(encoding="utf-8").splitlines() if l.strip()]
        new_lines=[]
        for line in lines:
            try:
                t=json.loads(line)
                if t.get("path")!=path: new_lines.append(line)
            except: new_lines.append(line)
        QUEUE_FILE.write_text("\n".join(new_lines)+("\n" if new_lines else ""),encoding="utf-8")
    except Exception as e:
        print(f"خطا در حذف تسک از صف: {e}")

def cleanup_file_completely(file_path: str) -> None:
    try:
        p=Path(file_path)
        if p.exists(): p.unlink(); print(f"فایل حذف شد: {p.name}")
    except Exception as e:
        print(f"خطا در حذف فایل: {e}")
    remove_task_from_queue(file_path)

# ─── کیبوردهای استایل‌دار ─────────────────────────────────────────────────────

def get_main_keyboard():
    """کیبورد اصلی با دکمه مدیریت اکانت"""
    return _make_styled_reply_keyboard(
        [[{"text": "👤 مدیریت اکانت‌ها"}]],
        resize=True, one_time=False
    )

def get_admin_keyboard() -> dict:
    """کیبورد اصلی ادمین با دکمه پنل مدیریت"""
    return _make_styled_reply_keyboard(
        [
            [{"text": "👤 مدیریت اکانت‌ها"}, {"text": "⚙️ پنل مدیریت"}],
        ],
        resize=True, one_time=False
    )

def get_admin_panel_keyboard() -> dict:
    """کیبورد داخل پنل مدیریت"""
    return _make_styled_reply_keyboard(
        [
            [{"text": "📊 آمار کلی"}, {"text": "👥 کاربران"}],
            [{"text": "🔙 بازگشت"}],
        ],
        resize=True, one_time=False
    )

async def show_admin_panel(chat_id: int) -> None:
    """نمایش وضعیت کلی سیستم برای ادمین"""
    stats = load_stats()
    queue_count = get_queue_count()
    is_uploading = is_system_busy()
    total_users = len(stats.get("users", {}))
    total_success = stats.get("total_success", 0)
    total_failed = stats.get("total_failed", 0)
    total_queued = stats.get("total_files_queued", 0)
    total_bytes = stats.get("total_bytes", 0)
    total_upload_bytes = stats.get("total_upload_bytes", 0) or sum(stats.get("upload_bytes_list", []))

    if is_uploading and queue_count == 0:
        queue_status = "⚙️ یک فایل در حال آپلود"
        queue_icon = "🟡"
    elif is_uploading:
        queue_status = f"⚙️ آپلود + {queue_count} در صف"
        queue_icon = "🟡"
    elif queue_count > 0:
        queue_status = f"📋 {queue_count} فایل در صف"
        queue_icon = "🟠"
    else:
        queue_status = "✅ صف خالی"
        queue_icon = "🟢"

    rate = f"{(total_success/(total_success+total_failed)*100):.1f}%" if (total_success+total_failed)>0 else "—"

    lines = [
        "⚙️ *پنل مدیریت*",
        "━━━━━━━━━━━━━━━━",
        "",
        f"{queue_icon} *وضعیت:* {queue_status}",
        "",
        f"👥 کاربران: `{total_users}`",
        f"✅ موفق: `{total_success}` | ❌ ناموفق: `{total_failed}` | نرخ: `{rate}`",
        f"📦 کل فایل‌ها: `{total_queued}`",
        f"💽 دریافتی: `{format_size(total_bytes)}`",
        f"☁️ آپلود شده: `{format_size(total_upload_bytes)}`",
    ]
    text = "\n".join(lines)
    await bot_api_send(chat_id, text, reply_markup=get_admin_panel_keyboard())


async def show_admin_stats(chat_id: int) -> None:
    """نمایش آمار کامل"""
    stats = load_stats()
    msg = format_stats_message(stats)
    # چون ممکنه پیام بلند باشه، split کنیم
    if len(msg) > 4000:
        parts = [msg[i:i+4000] for i in range(0, len(msg), 4000)]
        for part in parts:
            await bot_api_send(chat_id, part)
    else:
        await bot_api_send(chat_id, msg)

async def show_admin_users(chat_id: int) -> None:
    """نمایش لیست کاربران"""
    stats = load_stats()
    users_data = stats.get("users", {})
    if not users_data:
        await bot_api_send(chat_id, "👥 هنوز هیچ کاربری ثبت نشده.", reply_markup=get_admin_panel_keyboard())
        return
    type_icons = {"photo":"🖼","video":"🎬","audio":"🎵","voice":"🎤","document":"📄"}
    header = f"👥 *کاربران ربات* ({len(users_data)} نفر)\n━━━━━━━━━━━━━━━━\n\n"
    entries = []
    for uid, udata in users_data.items():
        q = udata.get("queued", 0)
        success = udata.get("success", 0)
        b_queued = udata.get("bytes_queued", udata.get("bytes", 0))
        b_uploaded = udata.get("bytes_uploaded", 0)
        max_spd = format_speed(udata.get("max_upload_speed", 0))
        has_sess = user_has_session(int(uid)) if uid.isdigit() else False
        sess_icon = "🟢" if has_sess else "🔴"
        u_types = [f"{icon}{udata.get(ft,0)}" for ft,icon in type_icons.items() if udata.get(ft,0)>0]
        types_str = " ".join(u_types) if u_types else "—"
        entry_lines = [
            f"{sess_icon} `{uid}`",
            f"  📤 {q} فایل | ✅ {success} موفق",
            f"  💽 {format_size(b_queued)} دریافت | ☁️ {format_size(b_uploaded)} آپلود",
            f"  ⚡️ {max_spd} | {types_str}",
            "",
        ]
        entries.append("\n".join(entry_lines))
    text = header + "\n".join(entries)
    if len(text) > 4000:
        parts = [text[i:i+4000] for i in range(0, len(text), 4000)]
        for part in parts:
            await bot_api_send(chat_id, part)
        await bot_api_send(chat_id, "↩️", reply_markup=get_admin_panel_keyboard())
    else:
        await bot_api_send(chat_id, text, reply_markup=get_admin_panel_keyboard())


def get_destination_keyboard_markup(original_msg_id: int) -> dict:
    return _make_styled_inline_keyboard([
        [{"text": "✅ 💾 ارسال به سیو مسیج", "callback_data": f"dest_saved:{original_msg_id}", "style": "success"}],
        [{"text": "👤 ارسال به یوزرنیم دیگران", "callback_data": f"dest_other:{original_msg_id}", "style": "primary"}],
    ])

def get_cancel_keyboard_markup() -> dict:
    return _make_styled_inline_keyboard([[{"text": "🔴 لغو عملیات", "callback_data": "cancel_process", "style": "danger"}]])

def get_cancel_keyboard():
    return [[Button.inline("🔴 لغو عملیات", data="cancel_process")]]

def get_upload_cancel_keyboard(task_path: str) -> list:
    """دکمه لغو آپلود از صف با UUID کوتاه"""
    key = str(uuid.uuid4())[:8]
    upload_cancel_keys[key] = task_path
    return [[Button.inline("🔴 لغو آپلود", data=f"cu:{key}")]]

def get_upload_in_progress_cancel_keyboard_markup(key: str) -> dict:
    return _make_styled_inline_keyboard([[{"text": "🔴 لغو آپلود", "callback_data": f"cu_live:{key}", "style": "danger"}]])

def get_back_keyboard_markup() -> dict:
    return _make_styled_reply_keyboard([[{"text": "🔴 بازگشت", "style": "danger"}]])

def get_target_confirm_keyboard_markup(original_msg_id: int) -> dict:
    return _make_styled_inline_keyboard([
        [{"text": "✅ تایید و ارسال", "callback_data": f"target_confirm:{original_msg_id}", "style": "success"}],
        [{"text": "🔴 لغو و حذف فایل", "callback_data": f"target_cancel:{original_msg_id}", "style": "danger"}],
    ])

# ─── کیبوردهای مدیریت اکانت ──────────────────────────────────────────────────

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
        [{"text": "✅ تایید", "callback_data": "phone_confirm_yes", "style": "success"},
         {"text": "✏️ ویرایش", "callback_data": "phone_confirm_edit", "style": "primary"}],
    ])

def get_logout_confirm_keyboard() -> dict:
    return _make_styled_inline_keyboard([
        [{"text": "✅ بله، لاگ‌اوت کن", "callback_data": "acct_logout_confirm", "style": "danger"},
         {"text": "❌ انصراف", "callback_data": "acct_logout_cancel", "style": "primary"}],
    ])

def get_add_account_keyboard() -> dict:
    """دکمه request_contact برای شیر کردن شماره + انصراف"""
    return {
        "keyboard": [
            [{"text": "📱 شیر کردن شماره", "request_contact": True}],
            [{"text": "🔴 انصراف", "style": "danger"}],
        ],
        "resize_keyboard": True,
        "one_time_keyboard": False,
    }

# ─── نمایش صفحه مدیریت اکانت ─────────────────────────────────────────────────

async def show_account_management(chat_id: int, user_id: int, edit_msg_id: int = None) -> None:
    """نمایش وضعیت اکانت روبیکا کاربر"""
    has_sess = user_has_session(user_id)

    if has_sess:
        loop = asyncio.get_event_loop()
        info = await loop.run_in_executor(None, get_user_rubika_info, user_id)
        if info:
            name = info.get("name", "نامشخص")
            phone = info.get("phone", "")
            phone_part = f"\n📞 شماره: `{phone}`" if phone else ""
            text = (
                f"👤 **مدیریت اکانت روبیکا**\n\n"
                f"✅ اکانت متصل:\n"
                f"🏷 نام: **{name}**{phone_part}\n\n"
                f"برای لاگ‌اوت از دکمه زیر استفاده کنید:"
            )
            markup = get_account_mgmt_keyboard_has_account()
        else:
            text = "👤 **مدیریت اکانت روبیکا**\n\n⚠️ سشن موجود است ولی اطلاعات دریافت نشد.\nممکن است نیاز به لاگین مجدد باشد."
            markup = get_account_mgmt_keyboard_has_account()
    else:
        text = (
            "👤 **مدیریت اکانت روبیکا**\n\n"
            "❌ شما هنوز اکانت روبیکا اضافه نکرده‌اید.\n\n"
            "برای شروع، روی دکمه زیر بزنید:"
        )
        markup = get_account_mgmt_keyboard_no_account()

    if edit_msg_id:
        await bot_api_edit(chat_id, edit_msg_id, text, reply_markup=markup)
    else:
        await bot_api_send(chat_id, text, reply_markup=markup)

# ─── دانلود موازی ─────────────────────────────────────────────────────────────

def _get_file_location(message):
    media = message.media
    if isinstance(media, MessageMediaDocument):
        doc = media.document
        return (InputDocumentFileLocation(id=doc.id,access_hash=doc.access_hash,file_reference=doc.file_reference,thumb_size=''), doc.dc_id)
    elif isinstance(media, MessageMediaPhoto):
        photo=media.photo; largest=photo.sizes[-1]
        return (InputPhotoFileLocation(id=photo.id,access_hash=photo.access_hash,file_reference=photo.file_reference,thumb_size=largest.type), photo.dc_id)
    return None, None

async def fast_download(message, output_path: Path, file_size: int, cancel_event: asyncio.Event, on_progress=None) -> Optional[Path]:
    import os as _os
    location, dc_id = _get_file_location(message)
    if location is None or file_size <= 0:
        async def _prog(c,t):
            if on_progress: await on_progress(c,t)
        result = await client.download_media(message, file=str(output_path), progress_callback=_prog)
        return Path(result) if result else None
    num_parts=(file_size+CHUNK_SIZE-1)//CHUNK_SIZE; bytes_done=[0]; failed=[False]
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fd=_os.open(str(output_path),_os.O_RDWR|_os.O_CREAT|_os.O_TRUNC)
    try: _os.ftruncate(fd, file_size)
    except: _os.close(fd); raise
    senders=[]; actual_connections=min(NUM_CONNECTIONS,max(1,num_parts))
    for _ in range(actual_connections):
        try: s=await client._borrow_exported_sender(dc_id); senders.append(s)
        except: break
    if not senders:
        _os.close(fd); output_path.unlink(missing_ok=True)
        async def _prog(c,t):
            if on_progress: await on_progress(c,t)
        result=await client.download_media(message,file=str(output_path),progress_callback=_prog)
        return Path(result) if result else None
    chunk_queue=list(range(num_parts)); queue_lock=asyncio.Lock(); loop=asyncio.get_event_loop()
    async def connection_worker(sender, sem):
        while True:
            async with queue_lock:
                if not chunk_queue or cancel_event.is_set() or failed[0]: return
                idx=chunk_queue.pop(0)
            offset=idx*CHUNK_SIZE
            async with sem:
                try:
                    result=await sender.send(GetFileRequest(location=location,offset=offset,limit=CHUNK_SIZE,cdn_supported=False))
                    chunk_data=result.bytes
                    await loop.run_in_executor(None, lambda d=chunk_data,o=offset: _os.pwrite(fd,d,o))
                    bytes_done[0]+=len(chunk_data)
                    if on_progress:
                        try: await on_progress(bytes_done[0],file_size)
                        except: pass
                except asyncio.CancelledError: raise
                except Exception as e: failed[0]=True; print(f"  خطا در chunk {idx}: {e}"); return
    tasks=[asyncio.create_task(connection_worker(s,asyncio.Semaphore(REQUESTS_PER_CONNECTION))) for s in senders]
    try: await asyncio.gather(*tasks)
    finally:
        _os.close(fd)
        for s in senders:
            try: await client._return_exported_sender(s)
            except: pass
    if cancel_event.is_set(): output_path.unlink(missing_ok=True); return None
    if failed[0]: output_path.unlink(missing_ok=True); raise RuntimeError("دانلود موازی ناموفق بود.")
    if on_progress:
        try: await on_progress(file_size,file_size)
        except: pass
    return output_path

async def upload_countdown_task(chat_id, status_msg_id, file_name, target_display, eta_text, live_key, cancel_event, done_event):
    elapsed=0; prev_text=""; done_flag_path=QUEUE_DIR/f"done_{live_key}"
    while not done_event.is_set():
        if cancel_event and cancel_event.is_set(): upload_done_flags.pop(live_key,None); return
        if done_flag_path.exists():
            try: done_flag_path.unlink()
            except: pass
            upload_done_flags.pop(live_key,None); return
        elapsed+=1
        if elapsed<60: elapsed_str=f"{elapsed} ثانیه"
        else:
            m=elapsed//60; s=elapsed%60; elapsed_str=f"{m} دقیقه و {s} ثانیه" if s else f"{m} دقیقه"
        eta_line=f"\n⏱ زمان تخمینی: {eta_text}" if eta_text else ""
        text=(f"☁️ در حال آپلود فایل به روبیکا...\n\n📄 فایل: `{file_name}`\n🎯 مقصد: {target_display}{eta_line}\n⏳ زمان گذشته: {elapsed_str}")
        if text!=prev_text:
            await bot_api_edit(chat_id,status_msg_id,text,reply_markup=get_upload_in_progress_cancel_keyboard_markup(live_key))
            prev_text=text
        await asyncio.sleep(1.0)
    upload_done_flags.pop(live_key,None)

async def progress_display_task(chat_id, status_msg_id, progress_state, cancel_event, done_event, file_name="", file_size=0):
    start_time=time.time(); last_sample_time=start_time; last_bytes=0; prev_text=""
    smooth_remaining=0.0; first_calc=True; last_wall_tick=time.time()
    while not done_event.is_set():
        if cancel_event.is_set(): return
        current=progress_state.get("downloaded",0); total=progress_state.get("total",1) or 1; now=time.time()
        interval=now-last_sample_time; speed=0
        if interval>=0.5:
            speed=(current-last_bytes)/interval; last_bytes=current; last_sample_time=now
        percent=min((current/total)*100,100)
        if speed>0 and current<total:
            actual_remaining=(total-current)/speed
            if first_calc: smooth_remaining=actual_remaining; first_calc=False; last_wall_tick=now
            else:
                wall_elapsed=now-last_wall_tick; last_wall_tick=now; smooth_remaining=max(smooth_remaining-wall_elapsed,0)
                diff=actual_remaining-smooth_remaining
                if abs(diff)>max(smooth_remaining*0.10,10): smooth_remaining=smooth_remaining+diff*0.30
            smooth_remaining=max(smooth_remaining,0); time_str=format_duration_persian(smooth_remaining)
        elif percent>=100: time_str="پایان"
        else: time_str="در حال محاسبه..."
        speed_str=format_speed(speed) if speed>0 else "در حال محاسبه..."
        name_line=f"📄 فایل: `{file_name}`\n" if file_name else ""
        text=(f"📥 در حال دانلود فایل از تلگرام...\n\n{name_line}📊 پیشرفت: {percent:.1f}%\n🚀 سرعت: {speed_str}\n⏳ زمان باقیمانده: {time_str}\n📦 حجم: {format_size(current)} / {format_size(total)}\n\n{format_progress_bar(percent)}")
        if text!=prev_text:
            ok=await bot_api_edit(chat_id,status_msg_id,text,reply_markup=get_cancel_keyboard_markup())
            if ok: prev_text=text
        await asyncio.sleep(1.0)
        if done_event.is_set(): break

# ─── دانلود و صف ─────────────────────────────────────────────────────────────

async def do_download_and_queue(user_id, chat_id, original_msg_id, file_info, rubika_target, target_display_name=""):
    status_msg_id=None; monitor_task=None; actual_path=None
    try:
        status_msg_id=await bot_api_send(chat_id,"🔄 در حال آماده‌سازی دانلود...",reply_markup=get_cancel_keyboard_markup())
        if not status_msg_id:
            msg=await client.send_message(chat_id,"🔄 در حال آماده‌سازی دانلود...",buttons=get_cancel_keyboard())
            status_msg_id=msg.id
        cancel_event=asyncio.Event(); active_downloads[status_msg_id]=cancel_event
        caption=file_info.get("caption",""); safe_name=safe_filename(file_info.get("file_name","file"))
        file_number=_get_next_file_number()
        unique_name=make_numbered_filename(safe_name, file_number)
        download_path=DOWNLOAD_DIR/unique_name; file_size=file_info["file_size"]
        download_success=False; dl_start_time=time.time()
        for attempt in range(1,MAX_DOWNLOAD_RETRIES+1):
            if cancel_event.is_set(): break
            done_event=asyncio.Event(); progress_state={"downloaded":0,"total":file_size}
            try:
                download_path.parent.mkdir(parents=True,exist_ok=True)
                monitor_task=asyncio.create_task(progress_display_task(chat_id,status_msg_id,progress_state,cancel_event,done_event,file_name=safe_name,file_size=file_size))
                original_msg=await client.get_messages(chat_id,ids=original_msg_id)
                if not original_msg or not original_msg.media: raise RuntimeError("پیام اصلی یافت نشد یا فاقد فایل است.")
                async def on_progress(c,t): progress_state["downloaded"]=c; progress_state["total"]=t or file_size
                result_path=await fast_download(message=original_msg,output_path=download_path,file_size=file_size,cancel_event=cancel_event,on_progress=on_progress)
                done_event.set()
                if monitor_task and not monitor_task.done():
                    monitor_task.cancel()
                    try: await monitor_task
                    except asyncio.CancelledError: pass
                if cancel_event.is_set(): break
                if not result_path or not result_path.exists(): raise RuntimeError("دانلود ناموفق: فایل دریافت نشد.")
                actual_path=result_path; actual_size=actual_path.stat().st_size
                if actual_size==0: raise RuntimeError("فایل دانلودشده صفر بایت است.")
                if file_size>0 and actual_size<file_size*0.8: raise RuntimeError(f"فایل ناقص. انتظار: {format_size(file_size)}، دریافت: {format_size(actual_size)}")
                download_success=True; break
            except asyncio.CancelledError:
                done_event.set(); cleanup_file_completely(str(download_path)); break
            except Exception as e:
                done_event.set()
                if monitor_task and not monitor_task.done():
                    monitor_task.cancel()
                    try: await monitor_task
                    except asyncio.CancelledError: pass
                if cancel_event.is_set(): break
                if attempt<MAX_DOWNLOAD_RETRIES:
                    await bot_api_edit(chat_id,status_msg_id,f"⚠️ خطا در دانلود (تلاش {attempt}/{MAX_DOWNLOAD_RETRIES}):\n`{e}`\n\n🔄 در حال تلاش مجدد...",reply_markup=get_cancel_keyboard_markup())
                    if actual_path and actual_path.exists(): actual_path.unlink(); actual_path=None
                    await asyncio.sleep(2); continue
                else:
                    await bot_api_edit(chat_id,status_msg_id,f"❌ دانلود ناموفق بود.\n`{e}`",reply_markup={})
                    await send_error_report("دانلود",str(download_path),str(e)); break
        if cancel_event.is_set():
            cleanup_file_completely(str(download_path)); await bot_api_delete(chat_id,status_msg_id)
            user_busy[user_id]=False; active_downloads.pop(status_msg_id,None); return
        if download_success and actual_path and actual_path.exists():
            dl_duration=time.time()-dl_start_time; actual_size=actual_path.stat().st_size
            dl_speed=actual_size/dl_duration if dl_duration>0 else 0
            record_download(user_id,unique_name,actual_size,dl_duration,dl_speed)
            file_type=file_info.get("media_type","document"); record_queued(user_id,actual_size,file_type)
            if rubika_target=="me": target_display="💾 سیو مسیج"
            elif target_display_name: target_display=f"👤 {target_display_name}"
            else: target_display=f"👤 @{rubika_target.lstrip('@')}"
            eta_text=estimate_upload_time_average(actual_size); task_path=str(actual_path)
            # پاک کردن active_downloads چون دانلود تموم شد — لغو دانلود دیگه ممکن نیست
            active_downloads.pop(status_msg_id, None)
            live_key=str(uuid.uuid4())[:8]; upload_live_cancel_keys[live_key]=task_path
            upload_done_event=asyncio.Event(); upload_done_flags[live_key]=upload_done_event
            # سشن کاربر برای worker
            user_session=get_user_session_name(user_id) if user_has_session(user_id) else ""
            append_task({"type":"local_file","path":task_path,"caption":caption,"chat_id":chat_id,"status_message_id":status_msg_id,"rubika_target":rubika_target,"target_display":target_display,"file_type":file_type,"live_cancel_key":live_key,"display_name":unique_name,"user_id":user_id,"user_session":user_session})
            eta_line=f"\n⏱ زمان تخمینی: {eta_text}" if eta_text else ""
            await bot_api_edit(chat_id,status_msg_id,f"☁️ در حال آپلود فایل به روبیکا...\n\n📄 فایل: `{unique_name}`\n🎯 مقصد: {target_display}{eta_line}\n⏳ زمان گذشته: ۰ ثانیه",reply_markup=get_upload_in_progress_cancel_keyboard_markup(live_key))
            asyncio.create_task(upload_countdown_task(chat_id=chat_id,status_msg_id=status_msg_id,file_name=unique_name,target_display=target_display,eta_text=eta_text,live_key=live_key,cancel_event=cancel_event,done_event=upload_done_event))
        else:
            if actual_path and actual_path.exists(): actual_path.unlink()
    except Exception as e:
        await send_error_report("do_download_and_queue",str(file_info),str(e))
    finally:
        if monitor_task and not monitor_task.done():
            monitor_task.cancel()
            try: await monitor_task
            except asyncio.CancelledError: pass
        if status_msg_id: active_downloads.pop(status_msg_id,None)
        user_busy[user_id]=False

# ─── هندلرهای لاگین روبیکا ───────────────────────────────────────────────────

async def handle_login_phone_input(event) -> None:
    """پردازش شماره تلفن ورودی"""
    user_id=event.sender_id; text=event.text.strip()
    state=login_state.get(user_id,{}); from_contact=state.get("from_contact",False)
    phone=normalize_phone(text)
    if not phone:
        await bot_api_send(event.chat_id,
            "❌ شماره وارد شده معتبر نیست!\n\nلطفاً شماره موبایل ایرانی معتبر وارد کنید:",
            reply_markup=_make_styled_reply_keyboard([
                [{"text": "📱 شیر کردن شماره", "request_contact": True}],
                [{"text": "🔴 انصراف", "style": "danger"}],
            ])
        ); return
    login_state[user_id]["phone"]=phone; login_state[user_id]["state"]="phone_confirm"
    # اگه از contact share اومد، تایید رو رد می‌کنیم
    if from_contact:
        await _proceed_send_otp(event.chat_id, user_id, phone); return
    # دستی وارد کرده — تایید بخواه
    await bot_api_send(event.chat_id,
        f"📱 شماره وارد شده:\n\n`+{phone}`\n\nآیا این شماره درست است؟",
        reply_markup=get_phone_confirm_keyboard()
    )

async def _proceed_send_otp(chat_id: int, user_id: int, phone: str) -> None:
    """ارسال OTP به روبیکا با async API"""
    login_state[user_id]["state"] = "otp"
    login_state[user_id]["otp_attempts"] = 0
    loading = await client.send_message(chat_id, "⏳ در حال ارسال کد تأیید...")
    try:
        from rubpy import Client as RubikaClient
        from rubpy.crypto import Crypto
        session_name = get_user_session_name(user_id)
        rub = RubikaClient(name=session_name)
        await rub.connect()
        send_result = await rub.send_code(phone_number=phone, send_type="SMS")

        if getattr(send_result, "status", "") == "SendPassKey":
            await loading.delete()
            hint = getattr(send_result, "hint_pass_key", "")
            login_state[user_id]["rubika_client"] = rub
            login_state[user_id]["send_result"] = send_result
            login_state[user_id]["state"] = "passkey"
            await bot_api_send(chat_id,
                f"🔐 این اکانت دارای **پسورد روبیکا** است.\n📌 راهنما: `{hint}`\n\nلطفاً پسورد خود را وارد کنید:",
                reply_markup=_make_styled_reply_keyboard([[{"text": "🔴 انصراف", "style": "danger"}]])
            )
            return

        public_key, private_key = Crypto.create_keys()
        phone_code_hash = getattr(send_result, "phone_code_hash", "")
        login_state[user_id]["rubika_client"] = rub
        login_state[user_id]["phone_code_hash"] = phone_code_hash
        login_state[user_id]["public_key"] = public_key
        login_state[user_id]["private_key"] = private_key

        await loading.delete()
        await bot_api_send(chat_id,
            f"✅ کد تأیید به شماره `+{phone}` ارسال شد.\n\n🔢 لطفاً **کد ۶ رقمی** دریافت شده را وارد کنید:",
            reply_markup=_make_styled_reply_keyboard([[{"text": "🔴 انصراف", "style": "danger"}]])
        )
    except Exception as e:
        await loading.delete()
        login_state.pop(user_id, None)
        _cleanup_incomplete_session(user_id)
        await bot_api_send(chat_id, f"❌ خطا در ارسال کد:\n`{e}`\n\nلطفاً دوباره تلاش کنید.", reply_markup=get_main_keyboard())


async def handle_login_passkey_input(event) -> None:
    """پردازش پسورد روبیکا"""
    from rubpy.crypto import Crypto
    user_id = event.sender_id; text = event.text.strip()
    state = login_state.get(user_id, {})
    rub = state.get("rubika_client"); phone = state.get("phone", "")
    if not rub: login_state.pop(user_id, None); return
    loading = await client.send_message(event.chat_id, "⏳ در حال بررسی پسورد...")
    try:
        send_result = await rub.send_code(phone_number=phone, pass_key=text)
        if getattr(send_result, "status", "") != "OK":
            await loading.delete()
            hint = getattr(send_result, "hint_pass_key", "")
            await bot_api_send(event.chat_id,
                f"❌ پسورد اشتباه است.\n📌 راهنما: `{hint}`\n\nلطفاً مجدداً وارد کنید:",
                reply_markup=_make_styled_reply_keyboard([[{"text": "🔴 انصراف", "style": "danger"}]])
            ); return
        public_key, private_key = Crypto.create_keys()
        phone_code_hash = getattr(send_result, "phone_code_hash", "")
        login_state[user_id]["phone_code_hash"] = phone_code_hash
        login_state[user_id]["public_key"] = public_key
        login_state[user_id]["private_key"] = private_key
        login_state[user_id]["state"] = "otp"
        await loading.delete()
        await bot_api_send(event.chat_id, "✅ کد تأیید ارسال شد. لطفاً **کد ۶ رقمی** را وارد کنید:",
            reply_markup=_make_styled_reply_keyboard([[{"text": "🔴 انصراف", "style": "danger"}]]))
    except Exception as e:
        await loading.delete(); login_state.pop(user_id, None)
        await bot_api_send(event.chat_id, f"❌ خطا: `{e}`", reply_markup=get_main_keyboard())


async def handle_login_otp_input(event) -> None:
    """پردازش کد OTP"""
    from rubpy.crypto import Crypto
    from Crypto.PublicKey import RSA
    from Crypto.Signature import pkcs1_15
    user_id = event.sender_id; text = event.text.strip()
    state = login_state.get(user_id, {})
    if not text.isdigit() or len(text) != 6:
        await client.send_message(event.chat_id, "❌ کد باید دقیقاً **۶ رقم** باشد!\n\nلطفاً مجدداً وارد کنید:"); return
    phone = state.get("phone", "")
    phone_code_hash = state.get("phone_code_hash", "")
    public_key = state.get("public_key", "")
    private_key = state.get("private_key", "")
    rub = state.get("rubika_client")
    attempts = state.get("otp_attempts", 0)
    if not rub or not phone_code_hash:
        login_state.pop(user_id, None)
        await bot_api_send(event.chat_id, "⚠️ وضعیت لاگین منقضی شده. لطفاً دوباره شروع کنید.", reply_markup=get_main_keyboard()); return
    loading = await client.send_message(event.chat_id, "⏳ در حال تأیید کد...")
    try:
        sign_result = await rub.sign_in(
            phone_code=text, phone_number=phone,
            phone_code_hash=phone_code_hash, public_key=public_key,
        )
        if getattr(sign_result, "status", "") != "OK":
            raise RuntimeError(f"وضعیت نامعتبر: {getattr(sign_result,'status','?')}")

        auth = Crypto.decrypt_RSA_OAEP(private_key, sign_result.auth)
        rub.key = Crypto.passphrase(auth)
        rub.auth = auth
        rub.decode_auth = Crypto.decode_auth(auth)
        rub.import_key = pkcs1_15.new(RSA.import_key(private_key.encode()))
        try: user_guid = sign_result.user.user_guid
        except: user_guid = ""
        try: user_phone = sign_result.user.phone
        except: user_phone = phone
        rub.session.insert(auth=auth, guid=user_guid, user_agent=rub.user_agent, phone_number=user_phone, private_key=private_key)
        await rub.register_device(device_model="Enteqal")
        await rub.disconnect()
        await loading.delete()
        login_state.pop(user_id, None)
        print(f"سشن کاربر {user_id} با موفقیت ذخیره شد: {get_user_session_name(user_id)}")
        name = "اکانت روبیکا"
        try:
            first = sign_result.user.first_name or ""; last = sign_result.user.last_name or ""
            name = f"{first} {last}".strip() or name
        except: pass
        await bot_api_send(event.chat_id, f"🎉 **لاگین موفق!**\n\n✅ خوش آمدید، **{name}**!\n\nاکانت روبیکا به ربات متصل شد.", reply_markup=get_main_keyboard())

    except Exception as e:
        await loading.delete(); attempts += 1; login_state[user_id]["otp_attempts"] = attempts
        err_str = str(e)
        # تشخیص کد اشتباه — CodeIsInvalid یا Invalid در پاسخ روبیکا
        wrong_code_keywords = ["InvalidPhoneCode", "CodeIsInvalid", "CodeExpired", "InvalidCode", "Invalid", "invalid"]
        is_wrong_code = any(x in err_str for x in wrong_code_keywords)
        if is_wrong_code and attempts < 3:
            remaining = 3 - attempts
            await bot_api_send(event.chat_id,
                f"❌ کد وارد شده اشتباه است!\n\n⚠️ {remaining} تلاش باقی مانده.\n\nلطفاً مجدداً کد ۶ رقمی را وارد کنید:",
                reply_markup=_make_styled_reply_keyboard([[{"text": "🔴 انصراف", "style": "danger"}]])
            )
        elif attempts >= 3:
            try: await rub.disconnect()
            except: pass
            login_state.pop(user_id, None)
            delete_user_session(user_id)
            await bot_api_send(event.chat_id, "❌ ۳ بار تلاش ناموفق.\n\nلطفاً دوباره از مدیریت اکانت شروع کنید.", reply_markup=get_main_keyboard())
        else:
            try: await rub.disconnect()
            except: pass
            login_state.pop(user_id, None)
            delete_user_session(user_id)
            await bot_api_send(event.chat_id, f"❌ خطا در تأیید کد:\n`{err_str}`\n\nلطفاً دوباره از مدیریت اکانت شروع کنید.", reply_markup=get_main_keyboard())


# ─── هندلرها ──────────────────────────────────────────────────────────────────

@client.on(events.NewMessage(pattern=r"^/start$"))
async def start_handler(event: events.NewMessage.Event):
    if event.out: return
    is_admin = event.sender_id == ADMIN_USER_ID
    text = (
        f"👋 سلام{'ادمین عزیز' if is_admin else ''}!\n\n"
        "🤖 **ربات انتقال فایل تلگرام → روبیکا** آماده‌ست.\n\n"
        "📌 **راهنمای استفاده:**\n"
        "ابتدا از منوی زیر اکانت روبیکا خود را اضافه کنید،\n"
        "سپس فایل، ویدیو، عکس یا صدای خود را ارسال کنید."
    )
    keyboard = get_admin_keyboard() if is_admin else get_main_keyboard()
    await bot_api_send(event.chat_id, text, reply_markup=keyboard)



@client.on(events.NewMessage(func=lambda e: e.is_private and e.contact))
async def contact_handler(event: events.NewMessage.Event):
    """دریافت contact share برای لاگین"""
    if event.out: return
    user_id=event.sender_id; state=login_state.get(user_id,{})
    if state.get("state")!="phone":
        return
    contact=event.message.contact
    phone=contact.phone_number if contact else ""
    normalized=normalize_phone(phone) if phone else None
    if not normalized:
        await client.send_message(event.chat_id,"❌ شماره دریافت شده معتبر نیست. لطفاً دستی وارد کنید."); return
    login_state[user_id]["phone"]=normalized; login_state[user_id]["from_contact"]=True
    # contact share رو مستقیم تأیید می‌کنیم
    await _proceed_send_otp(event.chat_id,user_id,normalized)

@client.on(events.NewMessage(func=lambda e: e.is_private and e.media and not e.contact))
async def media_handler(event: events.NewMessage.Event):
    if event.out: return
    user_id=event.sender_id
    # اگه در حالت لاگین هست ignore کن
    if user_id in login_state: return
    # چک سشن
    if not user_has_session(user_id):
        await bot_api_send(event.chat_id,
            "⚠️ برای استفاده از ربات ابتدا باید اکانت روبیکا خود را اضافه کنید.",
            reply_markup=_make_styled_inline_keyboard([[{"text":"➕ اضافه کردن اکانت","callback_data":"acct_add","style":"success"}]])
        ); return
    if event.grouped_id:
        gid=event.grouped_id
        if grouped_replied.get(gid): return
        grouped_replied[gid]=True
        await client.send_message(event.chat_id,"⚠️ چندین فایل باهم ارسال کردید!\n\n📎 لطفاً فایل‌ها را **یک به یک** ارسال کنید.")
        async def _clear(): await asyncio.sleep(10); grouped_replied.pop(gid,None)
        asyncio.create_task(_clear()); return
    if user_busy.get(user_id,False) or is_system_busy() or get_queue_count()>0:
        if is_system_busy() and get_queue_count()>0: detail=f"⚙️ یک فایل در حال آپلود است و {get_queue_count()} فایل دیگر در صف انتظار."
        elif is_system_busy(): detail="⚙️ یک فایل در حال آپلود به روبیکا است."
        elif get_queue_count()>0: detail=f"📋 {get_queue_count()} فایل در صف انتظار آپلود وجود دارد."
        else: detail="⏳ یک فایل دیگر در حال پردازش است."
        await client.send_message(event.chat_id,f"🔴 **عملیات دیگری در جریان است!**\n\n{detail}\n\n⏳ لطفاً صبر کنید."); return
    try:
        media_info=get_media_info(event.message)
        if not media_info:
            await client.send_message(event.chat_id,"⚠️ این نوع فایل پشتیبانی نمی‌شود."); return
        safe_name=safe_filename(media_info["file_name"])
        file_number=_get_next_file_number()
        unique_name=make_numbered_filename(safe_name, file_number)
        download_path=DOWNLOAD_DIR/unique_name
        pending_confirmations[event.message.id]={"media_type":media_info["media_type"],"download_path":str(download_path),"caption":media_info["caption"],"file_size":media_info["file_size"],"user_id":user_id,"file_name":safe_name}
        type_label={"photo":"🖼 عکس","video":"🎬 ویدیو","audio":"🎵 صدا","voice":"🎤 پیام صوتی","document":"📄 سند"}.get(media_info["media_type"],"📎 فایل")
        size_text=f"\n📦 حجم: {format_size(media_info['file_size'])}" if media_info["file_size"] else ""
        name_text=f"\n🏷 نام: `{safe_name}`" if safe_name else ""
        await bot_api_send(event.chat_id,f"{type_label} دریافت شد ✔️{size_text}{name_text}\n\n🎯 می‌خوای فایل توی روبیکا به کجا ارسال بشه؟",reply_markup=get_destination_keyboard_markup(event.message.id))
    except Exception as e:
        await send_error_report("دریافت فایل","unknown",str(e))

@client.on(events.NewMessage(func=lambda e: e.is_private and not e.media and not e.text.startswith("/")))
async def text_handler(event: events.NewMessage.Event):
    if event.out: return
    user_id=event.sender_id; text=event.text.strip()

    # دکمه مدیریت اکانت
    if text=="👤 مدیریت اکانت‌ها":
        login_state.pop(user_id,None)
        await show_account_management(event.chat_id, user_id); return

    # دکمه‌های پنل ادمین (فقط برای ادمین)
    if user_id == ADMIN_USER_ID:
        if text=="⚙️ پنل مدیریت":
            await show_admin_panel(event.chat_id); return
        if text=="📊 آمار کلی":
            await show_admin_stats(event.chat_id); return
        if text=="👥 کاربران":
            await show_admin_users(event.chat_id); return
        if text=="🔙 بازگشت":
            await bot_api_send(event.chat_id, "🏠 به منوی اصلی بازگشتید.", reply_markup=get_admin_keyboard()); return

    # دکمه انصراف از لاگین
    if text in ("🔴 انصراف","انصراف") and user_id in login_state:
        state = login_state.get(user_id, {})
        # اگه کلاینت روبیکا باز بود، disconnect کن
        rub_client = state.get("rubika_client")
        if rub_client:
            try: await rub_client.disconnect()
            except: pass
        login_state.pop(user_id, None)
        # سشن ناقص رو حذف کن
        _cleanup_incomplete_session(user_id)
        try: clear_msg=await client.send_message(event.chat_id,"✔",buttons=Button.clear()); await clear_msg.delete()
        except: pass
        await bot_api_send(event.chat_id,"❌ عملیات لغو شد.",reply_markup=get_main_keyboard()); return

    # state machine لاگین
    if user_id in login_state:
        state=login_state[user_id]
        if state.get("state")=="phone":
            await handle_login_phone_input(event); return
        elif state.get("state")=="otp":
            await handle_login_otp_input(event); return
        elif state.get("state")=="passkey":
            await handle_login_passkey_input(event); return
        elif state.get("state")=="phone_confirm":
            # در این حالت منتظر callback هستیم، متن رو ignore کن
            return

    # دکمه بازگشت در انتخاب یوزرنیم
    if text=="🔴 بازگشت" and user_id in pending_username_input:
        input_info=pending_username_input.pop(user_id,None); pending_target_confirm.pop(user_id,None)
        try: await event.delete()
        except: pass
        if input_info:
            original_msg_id=input_info["original_msg_id"]
            if original_msg_id in pending_confirmations:
                try: clear_msg=await client.send_message(event.chat_id,"↩",buttons=Button.clear()); await clear_msg.delete()
                except: pass
                await bot_api_send(event.chat_id,"🎯 می‌خوای فایل توی روبیکا به کجا ارسال بشه؟",reply_markup=get_destination_keyboard_markup(original_msg_id))
            else:
                try: clear_msg=await client.send_message(event.chat_id,"✔",buttons=Button.clear()); await clear_msg.delete()
                except: pass
                await client.send_message(event.chat_id,"⚠️ اطلاعات فایل منقضی شده. لطفاً فایل را دوباره ارسال کنید.")
        return

    if user_id in pending_username_input:
        await handle_username_input(event); return

    await client.send_message(event.chat_id,"📎 لطفاً یک فایل، عکس، ویدیو یا صدا ارسال کنید تا به روبیکا منتقل شود.")

async def handle_username_input(event) -> None:
    user_id=event.sender_id; input_info=pending_username_input.get(user_id)
    if not input_info: return
    raw=event.text.strip(); clean=raw.lstrip("@").strip()
    valid=(bool(clean) and len(clean)>=5 and bool(re.match(r'^[a-zA-Z0-9_]+$',clean)))
    if not valid:
        await bot_api_send(event.chat_id,"⚠️ فرمت وارد شده معتبر نیست!\n\n📌 لطفاً *یوزرنیم روبیکا* را وارد کنید:\n✅ حروف انگلیسی، اعداد و `_` مجاز است\n✅ حداقل ۵ کاراکتر\n❌ فاصله، @، # و کاراکترهای فارسی قبول نمی‌شوند",reply_markup=get_back_keyboard_markup()); return
    original_msg_id=input_info["original_msg_id"]; file_info=input_info["file_info"]
    loading_msg=await client.send_message(event.chat_id,"🔍 در حال دریافت اطلاعات کاربر روبیکا...")
    user_name_display=f"@{clean}"; found=False; user_guid=None
    try:
        loop=asyncio.get_event_loop(); from rub import get_rubika_user_info_with_session
        user_id_tg=user_id; session_name=get_user_session_name(user_id_tg) if user_has_session(user_id_tg) else None
        info=await loop.run_in_executor(None,lambda: get_rubika_user_info_with_session(clean,session_name))
        if info and info.get("user_guid"):
            user_guid=info["user_guid"]; user_name_display=f"{info['name']} (@{clean})" if info.get("name") else f"@{clean}"; found=True
        elif info: print(f"  info دریافت شد ولی user_guid نداشت: {info}")
    except Exception as e:
        print(f"  اطلاعات کاربر روبیکا: {e}")
    await loading_msg.delete()
    if not found or not user_guid:
        await bot_api_send(event.chat_id,"❌ یوزرنیم وارد شده در روبیکا یافت نشد.\n\nلطفاً مجدداً وارد کنید:",reply_markup=get_back_keyboard_markup()); return
    del pending_username_input[user_id]
    try: clear_msg=await client.send_message(event.chat_id,"✔",buttons=Button.clear()); await clear_msg.delete()
    except: pass
    pending_target_confirm[user_id]={"original_msg_id":original_msg_id,"file_info":file_info,"rubika_target":user_guid,"display_name":user_name_display}
    file_name=file_info.get("file_name","فایل"); file_size=file_info.get("file_size",0)
    size_text=f"\n📦 حجم: {format_size(file_size)}" if file_size else ""
    await bot_api_send(event.chat_id,f"🔍 *تایید ارسال:*\n\n📄 فایل: `{file_name}`{size_text}\n👤 مقصد: *{user_name_display}*\n\n✅ آیا تایید می‌کنی که فایل به این کاربر ارسال شود؟",reply_markup=get_target_confirm_keyboard_markup(original_msg_id))

@client.on(events.CallbackQuery())
async def callback_handler(event: events.CallbackQuery.Event):
    user_id=event.sender_id; data=event.data.decode("utf-8"); message=await event.get_message()

    # ─── مدیریت اکانت ───
    if data=="acct_add":
        login_state[user_id]={"state":"phone","from_contact":False}
        await bot_api_edit(event.chat_id,message.id,"📱 **افزودن اکانت روبیکا**\n\nشماره تلفن خود را وارد کنید یا از دکمه زیر شیر کنید:",reply_markup={})
        await bot_api_send(event.chat_id,"📱 شماره را وارد کنید یا شیر کنید:",reply_markup=get_add_account_keyboard())
        return

    if data=="acct_logout":
        await event.answer()
        await bot_api_edit(event.chat_id,message.id,"⚠️ آیا مطمئنید که می‌خواهید از اکانت روبیکا لاگ‌اوت کنید؟\n\nسشن حذف خواهد شد.",reply_markup=get_logout_confirm_keyboard())
        return

    if data=="acct_logout_confirm":
        delete_user_session(user_id)
        await bot_api_edit(event.chat_id,message.id,"✅ با موفقیت لاگ‌اوت شدید.",reply_markup={})
        await show_account_management(event.chat_id,user_id); return

    if data=="acct_logout_cancel":
        await show_account_management(event.chat_id,user_id,edit_msg_id=message.id); return

    # ─── تایید شماره ───
    if data=="phone_confirm_yes":
        state=login_state.get(user_id,{})
        if state.get("state")!="phone_confirm":
            await event.answer("⚠️ وضعیت نامعتبر",alert=True); return
        phone=state.get("phone","")
        await bot_api_edit(event.chat_id,message.id,f"✅ شماره `+{phone}` تأیید شد.",reply_markup={})
        await _proceed_send_otp(event.chat_id,user_id,phone); return

    if data=="phone_confirm_edit":
        state=login_state.get(user_id,{})
        login_state[user_id]={"state":"phone","from_contact":False}
        await bot_api_edit(event.chat_id,message.id,"✏️ لطفاً شماره را دوباره وارد کنید:",reply_markup={})
        return

    # ─── انتخاب مقصد ───
    if data.startswith("dest_saved:"):
        try: original_msg_id=int(data.split(":")[1])
        except: await event.answer("⚠️ خطا",alert=True); return
        file_info=pending_confirmations.pop(original_msg_id,None)
        if not file_info:
            await bot_api_edit(event.chat_id,message.id,"⚠️ اطلاعات فایل یافت نشد. لطفاً دوباره ارسال کنید.",reply_markup={}); return
        if user_busy.get(user_id,False) or is_system_busy() or get_queue_count()>0:
            await event.answer("🔴 یک فایل دیگر در حال پردازش است!",alert=True); return
        user_busy[user_id]=True; await bot_api_delete(event.chat_id,message.id)
        asyncio.create_task(do_download_and_queue(user_id,event.chat_id,original_msg_id,file_info,"me"))

    elif data.startswith("dest_other:"):
        try: original_msg_id=int(data.split(":")[1])
        except: await event.answer("⚠️ خطا",alert=True); return
        file_info=pending_confirmations.get(original_msg_id)
        if not file_info:
            await bot_api_edit(event.chat_id,message.id,"⚠️ اطلاعات فایل یافت نشد.",reply_markup={}); return
        pending_username_input[user_id]={"original_msg_id":original_msg_id,"file_info":file_info}
        await bot_api_delete(event.chat_id,message.id)
        await bot_api_send(event.chat_id,"✏️ لطفاً *یوزرنیم روبیکا* مخاطب موردنظر را ارسال کنید:\n\n📌 مثال: `@username` یا `username`",reply_markup=get_back_keyboard_markup())

    elif data.startswith("target_confirm:"):
        try: original_msg_id=int(data.split(":")[1])
        except: await event.answer("⚠️ خطا",alert=True); return
        confirm_info=pending_target_confirm.pop(user_id,None)
        if not confirm_info:
            await bot_api_edit(event.chat_id,message.id,"⚠️ اطلاعات تایید یافت نشد.",reply_markup={}); return
        file_info=confirm_info["file_info"]; rubika_target=confirm_info["rubika_target"]; display_name=confirm_info.get("display_name","")
        pending_confirmations.pop(original_msg_id,None)
        if user_busy.get(user_id,False) or is_system_busy() or get_queue_count()>0:
            await event.answer("🔴 یک فایل دیگر در حال پردازش است!",alert=True); return
        user_busy[user_id]=True; await bot_api_delete(event.chat_id,message.id)
        asyncio.create_task(do_download_and_queue(user_id,event.chat_id,original_msg_id,file_info,rubika_target,target_display_name=display_name))

    elif data.startswith("target_cancel:"):
        try: original_msg_id=int(data.split(":")[1])
        except: await event.answer("⚠️ خطا",alert=True); return
        confirm_info=pending_target_confirm.pop(user_id,None); pending_confirmations.pop(original_msg_id,None); pending_username_input.pop(user_id,None)
        if confirm_info:
            fp=Path(confirm_info["file_info"].get("download_path",""))
            cleanup_file_completely(str(fp))
        await bot_api_edit(event.chat_id,message.id,"🔴 عملیات لغو شد و فایل حذف گردید.",reply_markup={})

    elif data=="cancel_process":
        cancel_event=active_downloads.get(message.id)
        if cancel_event:
            cancel_event.set()
        else:
            # شاید دانلود تموم شده و الان آپلود هست — دکمه لغو آپلود رو هم چک کن
            # اگه هیچ عملیاتی نبود پیام بده
            await bot_api_edit(event.chat_id,message.id,"ℹ️ دانلود قبلاً تکمیل شده است. برای لغو آپلود از دکمه لغو آپلود استفاده کنید.",reply_markup={})

    elif data.startswith("cu:"):
        key=data.split(":",1)[1]; task_path=upload_cancel_keys.pop(key,None)
        if task_path:
            cleanup_file_completely(task_path); await bot_api_edit(event.chat_id,message.id,"🔴 آپلود لغو شد و فایل حذف گردید.",reply_markup={}); user_busy[user_id]=False
        else:
            await bot_api_edit(event.chat_id,message.id,"ℹ️ آپلود قبلاً شروع شده یا لغو شده است.",reply_markup={})

    elif data.startswith("cu_live:"):
        key=data.split(":",1)[1]; task_path=upload_live_cancel_keys.pop(key,None)
        if task_path:
            upload_live_cancel_events[key]=True
            done_ev=upload_done_flags.pop(key,None)
            if done_ev: done_ev.set()
            cleanup_file_completely(task_path); await bot_api_edit(event.chat_id,message.id,"🔴 آپلود لغو شد و فایل حذف گردید.",reply_markup={}); user_busy[user_id]=False
        else:
            await bot_api_edit(event.chat_id,message.id,"ℹ️ آپلود قبلاً تمام شده یا لغو شده است.",reply_markup={})

# ─── main ─────────────────────────────────────────────────────────────────────

async def main() -> None:
    from telethon.errors import FloodWaitError, AuthKeyError, AuthKeyDuplicatedError, AuthKeyUnregisteredError
    try:
        await client.start(bot_token=BOT_TOKEN); _save_session(client); print("🤖 ربات تلگرام راه‌اندازی شد")
        await client.run_until_disconnected()
    except (AuthKeyError,AuthKeyDuplicatedError,AuthKeyUnregisteredError) as e:
        print(f"🔑 session نامعتبر: {type(e).__name__}"); _delete_session()
    except FloodWaitError as e:
        print(f"⏳ FloodWait: {e.seconds} ثانیه")
    except KeyboardInterrupt:
        print("\n👋 ربات متوقف شد")
    except Exception as e:
        print(f"⚠️ خطا: {type(e).__name__}: {e}")
    finally:
        try: await client.disconnect()
        except: pass

if __name__=="__main__":
    asyncio.run(main())
