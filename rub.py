# rub.py
import os
import json
import time
import asyncio
import threading
import requests
from pathlib import Path
from typing import Optional, Dict, Any

from dotenv import load_dotenv
from rubpy import Client as RubikaClient
from telethon import TelegramClient
from telethon.sessions import StringSession

load_dotenv()

SESSION       = os.getenv("RUBIKA_SESSION", "rubika_session").strip()
BOT_TOKEN     = os.getenv("BOT_TOKEN", "").strip()
ADMIN_USER_ID = int(os.getenv("ADMIN_USER_ID", "0"))
API_ID        = int(os.getenv("API_ID", "0"))
API_HASH      = os.getenv("API_HASH", "").strip()

BASE_DIR        = Path(__file__).resolve().parent
DOWNLOAD_DIR    = BASE_DIR / "downloads"
QUEUE_DIR       = BASE_DIR / "queue"
QUEUE_FILE      = QUEUE_DIR / "tasks.jsonl"
PROCESSING_FILE = QUEUE_DIR / "processing.json"
FAILED_FILE     = QUEUE_DIR / "failed.jsonl"
STATS_FILE      = BASE_DIR / "stats.json"

MAX_RETRIES    = 2
UPLOAD_TIMEOUT = 1800
DEFAULT_TARGET = "me"
RETRY_DELAY    = 30

DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
QUEUE_DIR.mkdir(parents=True, exist_ok=True)

TG_API_BASE = f"https://api.telegram.org/bot{BOT_TOKEN}"

tg_client: TelegramClient = TelegramClient(StringSession(), API_ID, API_HASH)
_tg_loop: Optional[asyncio.AbstractEventLoop] = None


# ─── Bot API HTTP helpers (sync) ─────────────────────────────────────────────

def _tg_api_edit(chat_id: int, message_id: int, text: str, reply_markup: dict = None) -> bool:
    """ادیت پیام از طریق Bot API HTTP (sync) — بدون MessageNotModifiedError"""
    payload = {
        "chat_id": chat_id,
        "message_id": message_id,
        "text": text,
        "parse_mode": "Markdown",
    }
    if reply_markup is not None:
        payload["reply_markup"] = json.dumps(reply_markup)
    try:
        resp = requests.post(f"{TG_API_BASE}/editMessageText", json=payload, timeout=10)
        data = resp.json()
        return data.get("ok", False)
    except Exception as e:
        print(f"[tg_api_edit] خطا: {e}")
    return False


def _tg_api_send(chat_id: int, text: str, reply_markup: dict = None) -> Optional[int]:
    """ارسال پیام از طریق Bot API HTTP (sync)"""
    payload = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "Markdown",
    }
    if reply_markup:
        payload["reply_markup"] = json.dumps(reply_markup)
    try:
        resp = requests.post(f"{TG_API_BASE}/sendMessage", json=payload, timeout=10)
        data = resp.json()
        if data.get("ok"):
            return data["result"]["message_id"]
    except Exception as e:
        print(f"[tg_api_send] خطا: {e}")
    return None


def _tg_api_delete(chat_id: int, message_id: int) -> bool:
    """حذف پیام از طریق Bot API HTTP (sync)"""
    payload = {"chat_id": chat_id, "message_id": message_id}
    try:
        resp = requests.post(f"{TG_API_BASE}/deleteMessage", json=payload, timeout=10)
        return resp.json().get("ok", False)
    except Exception as e:
        print(f"[tg_api_delete] خطا: {e}")
    return False


# ─── آمار ────────────────────────────────────────────────────────────────────

def load_stats() -> Dict[str, Any]:
    if STATS_FILE.exists():
        try:
            return json.loads(STATS_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {
        "total_success": 0,
        "total_failed": 0,
        "total_bytes": 0,
        "total_upload_bytes": 0,
        "total_files_queued": 0,
        "max_upload_speed": 0,
        "upload_times": [],
        "upload_bytes_list": [],
        "recent_files": [],
        "users": {},
    }


def save_stats(stats: Dict[str, Any]) -> None:
    try:
        STATS_FILE.write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception as e:
        print(f"⚠️ خطا در ذخیره آمار: {e}")


def record_success(file_path: str, upload_duration: float, target: str, user_id: int, file_name: str) -> None:
    stats = load_stats()
    stats["total_success"] = stats.get("total_success", 0) + 1
    size = 0
    try:
        size = Path(file_path).stat().st_size if Path(file_path).exists() else 0
        stats["total_bytes"] = stats.get("total_bytes", 0) + size
        # حجم کل آپلود شده
        stats["total_upload_bytes"] = stats.get("total_upload_bytes", 0) + size
    except Exception:
        pass

    if "upload_times" not in stats: stats["upload_times"] = []
    if "upload_bytes_list" not in stats: stats["upload_bytes_list"] = []

    stats["upload_times"].append(upload_duration)
    stats["upload_bytes_list"].append(size)

    speed = size / upload_duration if upload_duration > 0 else 0

    # بیشترین سرعت آپلود سیستم
    if speed > stats.get("max_upload_speed", 0):
        stats["max_upload_speed"] = speed

    # آمار کاربر
    user_key = str(user_id)
    if user_key in stats.get("users", {}):
        if speed > stats["users"][user_key].get("max_upload_speed", 0):
            stats["users"][user_key]["max_upload_speed"] = speed
        # حجم آپلود شده کاربر
        stats["users"][user_key]["bytes_uploaded"] = (
            stats["users"][user_key].get("bytes_uploaded", 0) + size
        )
        stats["users"][user_key]["success"] = stats["users"][user_key].get("success", 0) + 1

    # آپدیت recent_files
    if "recent_files" in stats:
        for req in reversed(stats["recent_files"]):
            if req.get("file_name") == file_name and req.get("user_id") == user_id:
                req["ul_duration"] = round(upload_duration, 1)
                req["ul_speed"]    = round(speed, 0)
                req["target"]      = target
                req["status"]      = "✅ آپلود موفق"
                break

    if len(stats["upload_times"]) > 50:
        stats["upload_times"]      = stats["upload_times"][-50:]
        stats["upload_bytes_list"] = stats["upload_bytes_list"][-50:]

    save_stats(stats)


def record_failure(user_id: int, file_name: str) -> None:
    stats = load_stats()
    stats["total_failed"] = stats.get("total_failed", 0) + 1
    user_key = str(user_id)
    if user_key in stats.get("users", {}):
        stats["users"][user_key]["failed"] = stats["users"][user_key].get("failed", 0) + 1
    if "recent_files" in stats:
        for req in reversed(stats["recent_files"]):
            if req.get("file_name") == file_name and req.get("user_id") == user_id:
                req["status"] = "❌ ناموفق"
                break
    save_stats(stats)


def format_duration_persian(seconds: float) -> str:
    seconds = max(int(seconds), 1)
    if seconds < 60:
        return f"{seconds} ثانیه"
    elif seconds < 3600:
        m = seconds // 60
        s = seconds % 60
        if s > 0:
            return f"{m} دقیقه و {s} ثانیه"
        return f"{m} دقیقه"
    else:
        h = seconds // 3600
        m = (seconds % 3600) // 60
        if m > 0:
            return f"{h} ساعت و {m} دقیقه"
        return f"{h} ساعت"


# ─── کمکی‌های تلگرام (sync-safe از طریق thread) ─────────────────────────────

def _tg_run(coro) -> None:
    if _tg_loop is None or not _tg_loop.is_running():
        return
    future = asyncio.run_coroutine_threadsafe(coro, _tg_loop)
    try:
        future.result(timeout=10)
    except Exception as e:
        print(f"[TG] خطا: {e}")


def tg_send(chat_id: int, text: str) -> None:
    _tg_api_send(chat_id, text)


def tg_delete(chat_id: int, msg_id: int) -> None:
    _tg_api_delete(chat_id, msg_id)


# ─── مدیریت سشن روبیکا ───────────────────────────────────────────────────────

def has_session(session_name: str) -> bool:
    candidates = [
        Path(session_name),
        Path(f"{session_name}.session"),
        Path(f"{session_name}.sqlite"),
    ]
    return any(p.exists() for p in candidates)


def ensure_session() -> None:
    if has_session(SESSION):
        return
    client = RubikaClient(name=SESSION)
    try:
        client.start()
        print("سشن روبیکا ذخیره شد.")
    finally:
        try:
            client.disconnect()
        except Exception:
            pass


# ─── استخراج اطلاعات کاربر با یوزرنیم ───────────────────────────────────────

def get_rubika_user_info(username: str) -> Optional[Dict[str, Any]]:
    """
    اطلاعات کاربر روبیکا رو با یوزرنیم دریافت میکنه.
    برمیگردونه: {name, user_guid} یا None
    """
    clean = username.lstrip("@")
    try:
        rub = RubikaClient(name=SESSION)
        rub.start()
        try:
            result = rub.get_object_by_username(username=clean)
            if not result:
                return None

            # پاسخ API یه Update هست — مستقیم از original_update بخون
            raw = getattr(result, 'original_update', None)
            if isinstance(raw, dict):
                print(f"  get_object_by_username raw keys: {list(raw.keys())}")
                # ساختار معمول: {'user': {'user_guid': 'u0...', 'first_name': ...}, ...}
                # یا مستقیم: {'user_guid': 'u0...', ...}
                user_data = raw.get('user') or raw
                user_guid = (
                    user_data.get('user_guid')
                    or user_data.get('object_guid')
                    or user_data.get('guid')
                )
                first = user_data.get('first_name', '') or ''
                last  = user_data.get('last_name', '') or ''
                name  = f"{first} {last}".strip() or clean

                if user_guid and str(user_guid).startswith('u0'):
                    return {"name": name, "user_guid": str(user_guid)}
                else:
                    print(f"  user_guid not found or invalid: {user_guid}, raw={raw}")
                    return None

            # fallback: سعی کن از attribute بخون
            user_obj = getattr(result, 'user', None)
            if user_obj:
                user_guid = (
                    getattr(user_obj, 'user_guid', None)
                    or getattr(user_obj, 'object_guid', None)
                )
                first = getattr(user_obj, 'first_name', '') or ''
                last  = getattr(user_obj, 'last_name',  '') or ''
                name  = f"{first} {last}".strip() or clean
                if user_guid and str(user_guid).startswith('u0'):
                    return {"name": name, "user_guid": str(user_guid)}

            print(f"  نتوانستیم user_guid بگیریم، result type={type(result)}")
            return None

        except Exception as e:
            print(f"  get_object_by_username error: {e}")
            return None
        finally:
            try:
                rub.disconnect()
            except Exception:
                pass
    except Exception as e:
        print(f"  get_rubika_user_info error: {e}")
    return None


# ─── ارسال فایل به روبیکا ────────────────────────────────────────────────────

def get_per_attempt_timeout(file_path: str) -> int:
    """
    timeout کل process آپلود (multiprocessing.Process.join).
    باید بیشتر از timeout داخلی rubpy باشه.
    """
    try:
        size_mb = Path(file_path).stat().st_size / (1024 * 1024)
    except Exception:
        size_mb = 0
    if size_mb < 5:
        return 120       # فایل کوچیک: ۲ دقیقه
    elif size_mb < 50:
        return 300       # فایل متوسط: ۵ دقیقه
    elif size_mb < 200:
        return 900       # فایل بزرگ: ۱۵ دقیقه
    elif size_mb < 500:
        return 1800      # فایل خیلی بزرگ: ۳۰ دقیقه
    elif size_mb < 1000:
        return 3600      # ۶۰ دقیقه
    else:
        return 7200      # ۲ ساعت


def get_rubika_user_info_with_session(username: str, session_name: str = None) -> Optional[Dict[str, Any]]:
    """اطلاعات کاربر روبیکا با استفاده از سشن مشخص‌شده"""
    if not session_name:
        session_name = SESSION
    clean = username.lstrip("@")
    try:
        rub = RubikaClient(name=session_name)
        rub.start()
        try:
            result = rub.get_object_by_username(username=clean)
            if not result:
                return None
            raw = getattr(result, 'original_update', None)
            if isinstance(raw, dict):
                print(f"  get_object_by_username raw keys: {list(raw.keys())}")
                user_data = raw.get('user') or raw
                user_guid = (user_data.get('user_guid') or user_data.get('object_guid') or user_data.get('guid'))
                first = user_data.get('first_name', '') or ''
                last  = user_data.get('last_name', '') or ''
                name  = f"{first} {last}".strip() or clean
                if user_guid and str(user_guid).startswith('u0'):
                    return {"name": name, "user_guid": str(user_guid)}
                else:
                    print(f"  user_guid not found: {user_guid}, raw={raw}")
                    return None
            user_obj = getattr(result, 'user', None)
            if user_obj:
                user_guid = (getattr(user_obj, 'user_guid', None) or getattr(user_obj, 'object_guid', None))
                first = getattr(user_obj, 'first_name', '') or ''
                last  = getattr(user_obj, 'last_name',  '') or ''
                name  = f"{first} {last}".strip() or clean
                if user_guid and str(user_guid).startswith('u0'):
                    return {"name": name, "user_guid": str(user_guid)}
            return None
        except Exception as e:
            print(f"  get_object_by_username error: {e}")
            return None
        finally:
            try: rub.disconnect()
            except: pass
    except Exception as e:
        print(f"  get_rubika_user_info_with_session error: {e}")
    return None


def send_file_to_rubika(file_path: str, caption: str = "", target: str = "me", session_name: str = None):
    """
    ارسال فایل به روبیکا.
    target: 'me' برای سیو مسیج، یا user_guid (u0...) برای کاربر دیگه
    session_name: مسیر سشن کاربر (اگه None بود از سشن پیش‌فرض استفاده میشه)
    """
    cap = caption.strip() if caption else None
    used_session = session_name if session_name else SESSION
    # timeout بالا برای فایل‌های بزرگ
    file_size_mb = 0
    try:
        import os as _os
        file_size_mb = _os.path.getsize(file_path) / (1024 * 1024)
    except Exception:
        pass
    # timeout: حداقل 60 ثانیه، برای هر 10MB یک دقیقه اضافه
    timeout = max(60, int(file_size_mb / 10) * 60)

    rub = RubikaClient(name=used_session, timeout=timeout)
    try:
        rub.start()

        # اعمال patch برای رفع خطای text/html و chunk بزرگ‌تر
        _patch_rubpy_upload(rub)

        # تعیین object_guid مقصد
        if target == "me":
            object_guid = "me"
        elif target.startswith("u0"):
            object_guid = target
        else:
            clean = target.lstrip("@")
            info = get_rubika_user_info_with_session(clean, used_session)
            if not info or not info.get("user_guid"):
                raise RuntimeError(f"یوزرنیم '{clean}' در روبیکا یافت نشد")
            object_guid = info["user_guid"]
            print(f"  resolved '{clean}' → {object_guid}")

        print(f"  ارسال به object_guid: {object_guid} | حجم: {file_size_mb:.1f}MB | timeout: {timeout}s")
        result = rub.send_document(object_guid, file_path, caption=cap)
        if result is None:
            raise RuntimeError("send_document نتیجه‌ای برنگرداند")
        return result
    finally:
        try:
            rub.disconnect()
        except Exception:
            pass


def _patch_rubpy_upload(rub_client):
    """
    Monkey-patch روبیکا:
    1. content_type=None برای json() — جلوگیری از خطای text/html
    2. timeout بالاتر برای آپلود فایل‌های بزرگ
    """
    import aiohttp as _aiohttp
    from rubpy.network import Network

    original_upload_chunk = None

    async def _patched_upload_file(self, file, mime=None, file_name=None,
                                    chunk=2*1024*1024, callback=None,
                                    max_retries=5, backoff=2.0, *args, **kwargs):
        import os, aiofiles
        from rubpy.types import Update
        from rubpy import exceptions

        if isinstance(file, str):
            if not os.path.exists(file):
                raise ValueError("File not found.")
            file_name = file_name or os.path.basename(file)
            file_size = os.path.getsize(file)
        elif isinstance(file, bytes):
            if not file_name:
                raise ValueError("file_name required for bytes input.")
            file_size = len(file)
        else:
            raise TypeError("file must be str path or bytes.")

        mime = mime or file_name.split(".")[-1]

        result = await self.client.request_send_file(file_name, file_size, mime)
        file_id = result.id
        dc_id = result.dc_id
        upload_url = result.upload_url
        access_hash_send = result.access_hash_send
        total_parts = (file_size + chunk - 1) // chunk

        index = 0
        upload_result = None
        while index < total_parts:
            if isinstance(file, str):
                async with aiofiles.open(file, "rb") as f:
                    await f.seek(index * chunk)
                    data = await f.read(chunk)
            else:
                data = file[index * chunk:(index + 1) * chunk]

            for attempt in range(max_retries):
                try:
                    async with self.session.post(
                        url=upload_url,
                        headers={
                            "auth": self.client.auth,
                            "file-id": file_id,
                            "total-part": str(total_parts),
                            "part-number": str(index + 1),
                            "chunk-size": str(len(data)),
                            "access-hash-send": access_hash_send,
                        },
                        data=data,
                        proxy=self.client.proxy,
                        timeout=_aiohttp.ClientTimeout(total=120),
                    ) as response:
                        # content_type=None: جلوگیری از خطای text/html
                        upload_result = await response.json(content_type=None)
                        break
                except Exception as e:
                    import logging, asyncio
                    logging.getLogger("rubpy").warning(
                        f"Chunk {index+1} upload error (attempt {attempt+1}/{max_retries}): {e}"
                    )
                    if attempt < max_retries - 1:
                        await asyncio.sleep(backoff * (2 ** attempt))
                    else:
                        raise

            if upload_result and upload_result.get("status") == "ERROR_TRY_AGAIN":
                result = await self.client.request_send_file(file_name, file_size, mime)
                file_id = result.id
                dc_id = result.dc_id
                upload_url = result.upload_url
                access_hash_send = result.access_hash_send
                index = 0
                continue

            index += 1

        if (upload_result and upload_result.get("status") == "OK"
                and upload_result.get("status_det") == "OK"):
            return Update({
                "mime": mime,
                "size": file_size,
                "dc_id": dc_id,
                "file_id": file_id,
                "file_name": file_name,
                "access_hash_rec": upload_result["data"]["access_hash_rec"],
            })
        raise RuntimeError(f"آپلود ناموفق: {upload_result}")

    # patch کردن متد
    import types
    rub_client.connection.upload_file = types.MethodType(_patched_upload_file, rub_client.connection)


def _upload_worker_proc(file_path: str, caption: str, target: str, conn, session_name: str = None) -> None:
    """در process جدا اجرا میشه — نتیجه و زمان واقعی رو از طریق Pipe میفرسته"""
    import time as _time
    t0 = _time.time()
    try:
        send_file_to_rubika(file_path, caption, target, session_name=session_name)
        duration = _time.time() - t0
        conn.send(("ok", duration))
    except Exception as e:
        conn.send(("err", str(e)))
    finally:
        conn.close()


def send_with_timeout(file_path: str, caption: str, timeout: int, target: str = "me", session_name: str = None):
    import multiprocessing
    parent_conn, child_conn = multiprocessing.Pipe(duplex=False)
    p = multiprocessing.Process(
        target=_upload_worker_proc,
        args=(file_path, caption, target, child_conn, session_name),
        daemon=True,
    )
    p.start()
    child_conn.close()  # فقط child باید از این طرف بنویسه

    # منتظر نتیجه یا timeout
    has_data = parent_conn.poll(timeout)
    if not has_data:
        p.kill()
        p.join(5)
        parent_conn.close()
        raise RuntimeError(f"آپلود بعد از {timeout} ثانیه تایم‌اوت شد و لغو گردید.")

    try:
        status, payload = parent_conn.recv()
    except Exception as e:
        p.kill()
        p.join(5)
        parent_conn.close()
        raise RuntimeError(f"خطا در دریافت نتیجه آپلود: {e}")
    finally:
        parent_conn.close()

    p.join(5)

    if status == "err":
        raise RuntimeError(payload)
    # payload = زمان واقعی آپلود در child process
    return payload if isinstance(payload, float) else None


def send_with_retry(
    file_path: str,
    caption: str = "",
    target: str = "me",
    chat_id: int = 0,
    status_message_id: int = 0,
    file_name: str = "",
    session_name: str = None,
) -> Optional[float]:
    per_attempt = get_per_attempt_timeout(file_path)
    return send_with_timeout(file_path, caption, per_attempt, target, session_name=session_name)


# ─── مدیریت صف ───────────────────────────────────────────────────────────────

def pop_first_task() -> Optional[Dict[str, Any]]:
    if not QUEUE_FILE.exists():
        return None
    with open(QUEUE_FILE, "r", encoding="utf-8") as f:
        lines = [line for line in f if line.strip()]
    if not lines:
        return None
    first = lines[0]
    rest  = lines[1:]
    with open(QUEUE_FILE, "w", encoding="utf-8") as f:
        f.writelines(rest)
    return json.loads(first)


def save_processing(task: dict) -> None:
    with open(PROCESSING_FILE, "w", encoding="utf-8") as f:
        json.dump(task, f, ensure_ascii=False, indent=2)


def clear_processing() -> None:
    if PROCESSING_FILE.exists():
        PROCESSING_FILE.unlink()


def append_failed(task: dict, error: str) -> None:
    with open(FAILED_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps({"task": task, "error": error}, ensure_ascii=False) + "\n")


# ─── پردازش وظیفه ────────────────────────────────────────────────────────────

def process_task(task: dict) -> None:
    chat_id           = task.get("chat_id")
    status_message_id = task.get("status_message_id")
    file_path         = task.get("path", "")
    caption           = task.get("caption", "")
    rubika_target     = task.get("rubika_target", DEFAULT_TARGET)
    target_display    = task.get("target_display", "")   # نمایش مقصد از telebot
    display_name      = task.get("display_name", "")
    user_id           = task.get("user_id", 0)
    live_cancel_key   = task.get("live_cancel_key", "")
    user_session      = task.get("user_session", "") or SESSION  # سشن روبیکای کاربر

    original_path = Path(file_path) if file_path else None
    file_name     = display_name or (original_path.name if original_path else "فایل")

    try:
        # اگه فایل نبود یعنی لغو شده
        if not original_path or not original_path.exists():
            print(f"فایل محلی یافت نشد (لغو شده): {file_name}")
            stats = load_stats()
            if "recent_files" in stats:
                for req in reversed(stats["recent_files"]):
                    if req.get("file_name") == file_name and req.get("user_id") == user_id:
                        req["status"] = "🔴 لغو شد"
                        break
            save_stats(stats)
            # پیام status رو هم حذف کن
            if chat_id and status_message_id:
                _tg_api_delete(int(chat_id), int(status_message_id))
            return

        file_size_mb = original_path.stat().st_size / (1024 * 1024)
        print(f"شروع آپلود {file_size_mb:.1f} MB: {file_name} → {rubika_target}")

        # نمایش مقصد برای پیام موفق
        # نمایش مقصد — اگه از telebot اومده استفاده کن، وگرنه بساز
        if not target_display:
            me_account_name = None
            if rubika_target == "me":
                try:
                    rub_tmp = RubikaClient(name=SESSION)
                    rub_tmp.start()
                    try:
                        me_obj = rub_tmp.get_me()
                        first = getattr(me_obj, 'first_name', '') or ''
                        last  = getattr(me_obj, 'last_name',  '') or ''
                        me_account_name = f"{first} {last}".strip() or None
                    except Exception:
                        pass
                    finally:
                        try: rub_tmp.disconnect()
                        except: pass
                except Exception:
                    pass

            if rubika_target == "me":
                name_part = f" ({me_account_name})" if me_account_name else ""
                target_display = f"💾 سیو مسیج{name_part}"
            else:
                target_display = f"👤 @{rubika_target}"

        # پیام "در حال آپلود" قبلاً توسط telebot ارسال شده — فقط آپلود می‌کنیم
        wall_start = time.time()
        timeout_used = get_per_attempt_timeout(str(original_path))
        print(f"آپلود شروع شد: {file_name} ({original_path.stat().st_size / 1024 / 1024:.1f} MB) — timeout: {timeout_used}s")
        actual_duration = send_with_retry(
            str(original_path),
            caption,
            rubika_target,
            chat_id=int(chat_id) if chat_id else 0,
            status_message_id=int(status_message_id) if status_message_id else 0,
            file_name=file_name,
            session_name=user_session,
        )
        # زمان واقعی از child process — fallback به wall clock اگه None بود
        upload_duration = actual_duration if isinstance(actual_duration, float) and actual_duration > 0 else (time.time() - wall_start)

        print(f"آپلود موفق: {file_name} در {upload_duration:.1f}s")
        record_success(str(original_path), upload_duration, rubika_target, user_id, file_name)

        # سیگنال توقف ثانیه‌شمار به telebot
        if live_cancel_key:
            try:
                (QUEUE_DIR / f"done_{live_cancel_key}").touch()
            except Exception:
                pass

        upload_time_str = format_duration_persian(upload_duration)

        # ویرایش پیام به موفقیت — بدون دکمه
        if chat_id and status_message_id:
            _tg_api_edit(
                int(chat_id), int(status_message_id),
                f"✅ فایل با موفقیت به روبیکا ارسال شد! 🎉\n\n"
                f"📄 فایل: `{file_name}`\n"
                f"🎯 مقصد: {target_display}\n"
                f"⏱ زمان آپلود: {upload_time_str}",
                reply_markup={}
            )

    except Exception as e:
        error_str = str(e)

        # اگه فایل حین آپلود ناپدید شده، لغو شده
        if original_path and not original_path.exists():
            print(f"عملیات در حین آپلود لغو شد: {file_name}")
            stats = load_stats()
            if "recent_files" in stats:
                for req in reversed(stats["recent_files"]):
                    if req.get("file_name") == file_name and req.get("user_id") == user_id:
                        req["status"] = "🔴 لغو شد"
                        break
            save_stats(stats)
            # پیام status حذف بشه (دکمه لغو قبلاً زده شده و پیام ادیت شده)
            return

        print(f"خطا در آپلود: {error_str}")
        record_failure(user_id, file_name)

        if chat_id and status_message_id:
            _tg_api_delete(int(chat_id), int(status_message_id))
            _tg_api_send(
                int(chat_id),
                f"❌ آپلود فایل موفقیت‌آمیز نبود.\n\n"
                f"📄 فایل: `{original_path.name if original_path else file_path}`\n\n"
                f"🔁 لطفاً چند دقیقه دیگر مجدداً تلاش کنید."
            )

        _tg_api_send(
            ADMIN_USER_ID,
            f"🚨 *خطا در Worker روبیکا*\n"
            f"📄 فایل: `{file_path}`\n"
            f"❌ خطا: `{error_str if error_str else 'خطای ناشناخته'}`"
        )
        append_failed(task, error_str)

    finally:
        try:
            if original_path and original_path.exists():
                original_path.unlink()
                print(f"فایل موقت حذف شد: {original_path.name}")
        except Exception as e:
            print(f"خطا در حذف فایل موقت: {e}")


# ─── حلقه تلگرام با مدیریت FloodWait ────────────────────────────────────────

def _run_tg_loop(loop: asyncio.AbstractEventLoop) -> None:
    asyncio.set_event_loop(loop)

    async def _start():
        from telethon.errors import FloodWaitError
        while True:
            try:
                await tg_client.start(bot_token=BOT_TOKEN)
                print("کلاینت تلگرام Worker متصل شد.")
                await tg_client.run_until_disconnected()
                break
            except FloodWaitError as e:
                wait = e.seconds + 5
                print(f"FloodWait در Worker: باید {wait} ثانیه صبر کرد...")
                await asyncio.sleep(wait)
            except Exception as e:
                print(f"خطا در کلاینت تلگرام Worker: {e}. تلاش مجدد در 10 ثانیه...")
                await asyncio.sleep(10)

    loop.run_until_complete(_start())


# ─── حلقه اصلی Worker ────────────────────────────────────────────────────────

def worker_loop() -> None:
    global _tg_loop

    ensure_session()

    _tg_loop = asyncio.new_event_loop()
    tg_thread = threading.Thread(target=_run_tg_loop, args=(_tg_loop,), daemon=True)
    tg_thread.start()

    time.sleep(5)
    print("Worker روبیکا آماده دریافت وظایف...")

    try:
        while True:
            task = pop_first_task()
            if not task:
                time.sleep(0.2)
                continue
            save_processing(task)
            try:
                process_task(task)
            except Exception as e:
                print(f"خطای غیرمنتظره در process_task: {e}")
            finally:
                clear_processing()

    except KeyboardInterrupt:
        pass
    finally:
        print("Worker روبیکا متوقف شد.")
        try:
            if _tg_loop and _tg_loop.is_running():
                asyncio.run_coroutine_threadsafe(tg_client.disconnect(), _tg_loop)
        except Exception:
            pass


if __name__ == "__main__":
    try:
        worker_loop()
    except KeyboardInterrupt:
        print("برنامه توسط کاربر متوقف شد.")
