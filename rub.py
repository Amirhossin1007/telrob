# rub.py
"""
Worker آپلود روبیکا:
- بدون کلاینت اضافی Telethon (فقط Bot API HTTP برای آپدیت پیام‌ها).
- صف FIFO تراکنشی از طریق queue_db.py (SQLite WAL).
- آپلود داخل multiprocessing.Process مجزا با امکان kill فوری هنگام لغو یا تایم‌اوت.
- حفظ کامل _patch_rubpy_upload برای فایل‌های حجیم (rubpy==7.3.5).
"""
import asyncio
import json
import multiprocessing
import os
import signal
import time
import types
from pathlib import Path
from typing import Any, Dict, Optional

import aiohttp
import aiofiles
import requests
from dotenv import load_dotenv
from rubpy import Client as RubikaClient

import queue_db as db

load_dotenv()

SESSION = os.getenv("RUBIKA_SESSION", "rubika_session").strip()
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_USER_ID = int(os.getenv("ADMIN_USER_ID", "0"))

TG_API_BASE = f"https://api.telegram.org/bot{BOT_TOKEN}"
_http = requests.Session()
_shutdown = False


class _UploadCancelled(Exception):
    """وقتی کاربر یا ادمین وسط آپلود لغو می‌زند."""


def _handle_signal(signum, _frame):
    global _shutdown
    print(f"سیگنال توقف ({signum}) دریافت شد، در حال خروج امن...")
    _shutdown = True


# ─── Bot API HTTP helpers (HTML + retry_after) ───────────────────────────────

def _inline_cancel_markup(task_id: int) -> dict:
    return {
        "inline_keyboard": [
            [{"text": "🔴 لغو آپلود", "callback_data": f"cancel_task:{task_id}", "style": "danger"}]
        ]
    }


def _empty_inline_markup() -> dict:
    return {"inline_keyboard": []}


def _tg_api_edit(
    chat_id: int,
    message_id: int,
    text: str,
    reply_markup: Optional[dict] = None,
    important: bool = False,
) -> bool:
    if not BOT_TOKEN or not chat_id or not message_id:
        return False
    payload: Dict[str, Any] = {
        "chat_id": int(chat_id),
        "message_id": int(message_id),
        "text": text,
        "parse_mode": "HTML",
    }
    if reply_markup is not None:
        payload["reply_markup"] = json.dumps(reply_markup)

    attempts = 3 if important else 1
    for attempt in range(attempts):
        try:
            resp = _http.post(f"{TG_API_BASE}/editMessageText", json=payload, timeout=12)
            data = resp.json()
            if data.get("ok"):
                return True
            desc = str(data.get("description", ""))
            if "message is not modified" in desc.lower():
                return True
            if data.get("error_code") == 429 and important and attempt < attempts - 1:
                wait = min(int(data.get("parameters", {}).get("retry_after", 3)) + 1, 15)
                time.sleep(wait)
                continue
            if important:
                print(f"[tg_api_edit] خطا: {desc}")
            return False
        except Exception as e:
            if important and attempt < attempts - 1:
                time.sleep(1.5)
                continue
            print(f"[tg_api_edit] خطا: {e}")
            return False
    return False


def _tg_api_send(chat_id: int, text: str, reply_markup: Optional[dict] = None) -> Optional[int]:
    if not BOT_TOKEN or not chat_id:
        return None
    payload: Dict[str, Any] = {
        "chat_id": int(chat_id),
        "text": text,
        "parse_mode": "HTML",
    }
    if reply_markup is not None:
        payload["reply_markup"] = json.dumps(reply_markup)
    try:
        resp = _http.post(f"{TG_API_BASE}/sendMessage", json=payload, timeout=12)
        data = resp.json()
        if data.get("ok"):
            return int(data["result"]["message_id"])
    except Exception as e:
        print(f"[tg_api_send] خطا: {e}")
    return None


def _tg_api_delete(chat_id: int, message_id: int) -> bool:
    if not BOT_TOKEN or not chat_id or not message_id:
        return False
    try:
        resp = _http.post(
            f"{TG_API_BASE}/deleteMessage",
            json={"chat_id": int(chat_id), "message_id": int(message_id)},
            timeout=10,
        )
        return bool(resp.json().get("ok", False))
    except Exception as e:
        print(f"[tg_api_delete] خطا: {e}")
    return False


# ─── استخراج اطلاعات کاربر روبیکا با یوزرنیم ──────────────────────────────────

def get_rubika_user_info_with_session(
    username: str,
    session_name: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    """اطلاعات کاربر روبیکا را با استفاده از سشن مشخص‌شده دریافت می‌کند."""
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
            raw = getattr(result, "original_update", None)
            if isinstance(raw, dict):
                user_data = raw.get("user") or raw
                user_guid = (
                    user_data.get("user_guid")
                    or user_data.get("object_guid")
                    or user_data.get("guid")
                )
                first = user_data.get("first_name", "") or ""
                last = user_data.get("last_name", "") or ""
                name = f"{first} {last}".strip() or clean
                if user_guid and str(user_guid).startswith("u0"):
                    return {"name": name, "user_guid": str(user_guid)}
                print(f"  user_guid یافت نشد یا نامعتبر بود برای @{clean}")
                return None

            user_obj = getattr(result, "user", None)
            if user_obj:
                user_guid = (
                    getattr(user_obj, "user_guid", None)
                    or getattr(user_obj, "object_guid", None)
                )
                first = getattr(user_obj, "first_name", "") or ""
                last = getattr(user_obj, "last_name", "") or ""
                name = f"{first} {last}".strip() or clean
                if user_guid and str(user_guid).startswith("u0"):
                    return {"name": name, "user_guid": str(user_guid)}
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
        print(f"  get_rubika_user_info_with_session error: {e}")
    return None


# ─── ارسال فایل به روبیکا و پچ rubpy ──────────────────────────────────────────

def get_per_attempt_timeout(file_path: str) -> int:
    """timeout کل process آپلود بر اساس حجم فایل."""
    try:
        size_mb = Path(file_path).stat().st_size / (1024 * 1024)
    except Exception:
        size_mb = 0
    if size_mb < 5:
        return 120
    if size_mb < 50:
        return 300
    if size_mb < 200:
        return 900
    if size_mb < 500:
        return 1800
    if size_mb < 1000:
        return 3600
    return 7200


def _patch_rubpy_upload(rub_client) -> None:
    """
    Monkey-patch روبیکا (تست‌شده با rubpy==7.3.5):
    1. content_type=None برای جلوگیری از خطای text/html روی فایل‌های حجیم
    2. chunk size 2MB + timeout 120s per chunk + 5 retries
    """
    async def _patched_upload_file(
        self,
        file,
        mime=None,
        file_name=None,
        chunk=2 * 1024 * 1024,
        callback=None,
        max_retries=5,
        backoff=2.0,
        *args,
        **kwargs,
    ):
        import logging
        from rubpy.types import Update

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
                data = file[index * chunk : (index + 1) * chunk]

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
                        timeout=aiohttp.ClientTimeout(total=120),
                    ) as response:
                        upload_result = await response.json(content_type=None)
                        break
                except Exception as e:
                    logging.getLogger("rubpy").warning(
                        f"Chunk {index + 1} upload error (attempt {attempt + 1}/{max_retries}): {e}"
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

        if (
            upload_result
            and upload_result.get("status") == "OK"
            and upload_result.get("status_det") == "OK"
        ):
            return Update({
                "mime": mime,
                "size": file_size,
                "dc_id": dc_id,
                "file_id": file_id,
                "file_name": file_name,
                "access_hash_rec": upload_result["data"]["access_hash_rec"],
            })
        raise RuntimeError(f"آپلود ناموفق: {upload_result}")

    rub_client.connection.upload_file = types.MethodType(_patched_upload_file, rub_client.connection)


def send_file_to_rubika(
    file_path: str,
    caption: str = "",
    target: str = "me",
    session_name: Optional[str] = None,
):
    cap = caption.strip() if caption else None
    used_session = session_name if session_name else SESSION
    try:
        file_size_mb = os.path.getsize(file_path) / (1024 * 1024)
    except Exception:
        file_size_mb = 0
    timeout = max(60, int(file_size_mb / 10) * 60)

    rub = RubikaClient(name=used_session, timeout=timeout)
    try:
        rub.start()
        _patch_rubpy_upload(rub)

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


def _upload_worker_proc(
    file_path: str,
    caption: str,
    target: str,
    conn,
    session_name: Optional[str] = None,
) -> None:
    t0 = time.time()
    try:
        send_file_to_rubika(file_path, caption, target, session_name=session_name)
        conn.send(("ok", time.time() - t0))
    except Exception as e:
        conn.send(("err", str(e)))
    finally:
        conn.close()


def _format_upload_progress_text(
    task_id: int,
    display_name: str,
    target_display: str,
    eta_text: str,
    elapsed_sec: float,
) -> str:
    eta_line = f"\n⏱ زمان تخمینی: {eta_text}" if eta_text else ""
    elapsed_str = db.format_duration_persian(elapsed_sec) if elapsed_sec >= 1 else "۰ ثانیه"
    return (
        f"☁️ <b>در حال آپلود فایل به روبیکا...</b>\n\n"
        f"🆔 کد: <code>#{task_id}</code>\n"
        f"📄 فایل: <code>{db.escape_html(display_name)}</code>\n"
        f"🎯 مقصد: {db.escape_html(target_display)}{eta_line}\n"
        f"⏳ زمان گذشته: {elapsed_str}"
    )


def send_with_timeout_cancellable(
    task_id: int,
    file_path: str,
    caption: str,
    target: str,
    session_name: str,
    chat_id: int,
    status_msg_id: int,
    display_name: str,
    target_display: str,
    eta_text: str,
) -> float:
    timeout = get_per_attempt_timeout(file_path)
    parent_conn, child_conn = multiprocessing.Pipe(duplex=False)
    p = multiprocessing.Process(
        target=_upload_worker_proc,
        args=(file_path, caption, target, child_conn, session_name),
        daemon=True,
    )
    start_time = time.time()
    last_edit_time = 0.0
    p.start()
    child_conn.close()

    try:
        while True:
            if _shutdown or db.is_cancel_requested(task_id):
                p.kill()
                p.join(5)
                if _shutdown:
                    raise RuntimeError("سرویس آپلود در حال ری‌استارت/توقف بود.")
                raise _UploadCancelled()

            if parent_conn.poll(0.5):
                status, payload = parent_conn.recv()
                p.join(5)
                if status == "err":
                    raise RuntimeError(str(payload))
                return float(payload) if isinstance(payload, (int, float)) and payload > 0 else (time.time() - start_time)

            if not p.is_alive():
                # بررسی نهایی بعد از خروج ناگهانی child
                if parent_conn.poll(0.1):
                    status, payload = parent_conn.recv()
                    if status == "err":
                        raise RuntimeError(str(payload))
                    return float(payload) if isinstance(payload, (int, float)) else (time.time() - start_time)
                raise RuntimeError(f"پروسس آپلود بدون نتیجه متوقف شد (exitcode={p.exitcode}).")

            elapsed = time.time() - start_time
            if elapsed >= timeout:
                p.kill()
                p.join(5)
                raise RuntimeError(f"آپلود بعد از {timeout} ثانیه تایم‌اوت شد و لغو گردید.")

            # در ۳۰ ثانیه اول هر ۱.۵ ثانیه، بعد از آن هر ۳ ثانیه ادیت کن تا از rate-limit جلوگیری شود
            edit_interval = 1.5 if elapsed < 30 else 3.0
            if chat_id and status_msg_id and (time.time() - last_edit_time >= edit_interval):
                text = _format_upload_progress_text(task_id, display_name, target_display, eta_text, elapsed)
                _tg_api_edit(chat_id, status_msg_id, text, reply_markup=_inline_cancel_markup(task_id))
                last_edit_time = time.time()
    finally:
        parent_conn.close()
        if p.is_alive():
            p.kill()
            p.join(5)


# ─── پردازش هر تسک ────────────────────────────────────────────────────────────

def _cleanup_local_file(path: Optional[Path]) -> None:
    if not path:
        return
    try:
        if path.exists():
            path.unlink()
            print(f"فایل موقت حذف شد: {path.name}")
    except Exception as e:
        print(f"خطا در حذف فایل موقت: {e}")


def process_task(task: Dict[str, Any]) -> None:
    task_id = int(task["id"])
    chat_id = int(task.get("chat_id") or 0)
    status_msg_id = int(task.get("status_msg_id") or 0)
    file_path = task.get("file_path") or ""
    caption = task.get("caption") or ""
    rubika_target = task.get("rubika_target") or "me"
    target_display = task.get("target_display") or ""
    display_name = task.get("stored_name") or task.get("file_name") or "فایل"
    user_session = task.get("user_session") or SESSION
    original_path = Path(file_path) if file_path else None

    try:
        if db.is_cancel_requested(task_id):
            db.mark_task_cancelled(task_id)
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    (
                        f"🔴 <b>آپلود لغو شد و فایل حذف گردید.</b>\n\n"
                        f"🆔 کد: <code>#{task_id}</code>\n"
                        f"📄 فایل: <code>{db.escape_html(display_name)}</code>"
                    ),
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
            return

        if not original_path or not original_path.exists():
            db.mark_task_failed(task_id, "فایل محلی یافت نشد.", stage="upload")
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    (
                        f"❌ <b>آپلود فایل انجام نشد (فایل موقت یافت نشد).</b>\n\n"
                        f"🆔 کد: <code>#{task_id}</code>\n"
                        f"📄 فایل: <code>{db.escape_html(display_name)}</code>\n\n"
                        f"🔁 لطفاً فایل را مجدداً ارسال کنید."
                    ),
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
            return

        file_size = original_path.stat().st_size
        if not target_display:
            target_display = "💾 سیو مسیج" if rubika_target == "me" else f"👤 @{rubika_target}"

        eta_sec = db.estimate_upload_seconds(file_size)
        eta_text = f"~{db.format_duration_persian(eta_sec)}" if eta_sec else ""

        print(
            f"[Task #{task_id}] شروع آپلود {db.format_size(file_size)}: "
            f"{display_name} → {rubika_target}"
        )

        # آپدیت اولیه پیام (تحویل از telebot به worker)
        if chat_id and status_msg_id:
            _tg_api_edit(
                chat_id,
                status_msg_id,
                _format_upload_progress_text(task_id, display_name, target_display, eta_text, 0),
                reply_markup=_inline_cancel_markup(task_id),
            )

        upload_duration = send_with_timeout_cancellable(
            task_id=task_id,
            file_path=str(original_path),
            caption=caption,
            target=rubika_target,
            session_name=user_session,
            chat_id=chat_id,
            status_msg_id=status_msg_id,
            display_name=display_name,
            target_display=target_display,
            eta_text=eta_text,
        )

        upload_speed = file_size / upload_duration if upload_duration > 0 else 0.0
        db.mark_task_done(task_id, upload_duration, upload_speed)
        print(f"[Task #{task_id}] آپلود موفق در {upload_duration:.1f}s ({db.format_speed(upload_speed)})")

        if chat_id and status_msg_id:
            _tg_api_edit(
                chat_id,
                status_msg_id,
                (
                    f"✅ <b>فایل با موفقیت به روبیکا ارسال شد! 🎉</b>\n\n"
                    f"🆔 کد: <code>#{task_id}</code>\n"
                    f"📄 فایل: <code>{db.escape_html(display_name)}</code>\n"
                    f"📦 حجم: {db.format_size(file_size)}\n"
                    f"🎯 مقصد: {db.escape_html(target_display)}\n"
                    f"⏱ زمان آپلود: {db.format_duration_persian(upload_duration)}\n"
                    f"🚀 سرعت: {db.format_speed(upload_speed)}"
                ),
                reply_markup=_empty_inline_markup(),
                important=True,
            )

    except _UploadCancelled:
        print(f"[Task #{task_id}] آپلود با درخواست کاربر لغو شد: {display_name}")
        db.mark_task_cancelled(task_id)
        if chat_id and status_msg_id:
            _tg_api_edit(
                chat_id,
                status_msg_id,
                (
                    f"🔴 <b>آپلود لغو شد و فایل حذف گردید.</b>\n\n"
                    f"🆔 کد: <code>#{task_id}</code>\n"
                    f"📄 فایل: <code>{db.escape_html(display_name)}</code>"
                ),
                reply_markup=_empty_inline_markup(),
                important=True,
            )

    except Exception as e:
        error_str = str(e) or "خطای ناشناخته"
        print(f"[Task #{task_id}] خطا در آپلود: {error_str}")

        if db.is_cancel_requested(task_id):
            db.mark_task_cancelled(task_id)
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    (
                        f"🔴 <b>آپلود لغو شد و فایل حذف گردید.</b>\n\n"
                        f"🆔 کد: <code>#{task_id}</code>\n"
                        f"📄 فایل: <code>{db.escape_html(display_name)}</code>"
                    ),
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
            return

        db.mark_task_failed(task_id, error_str, stage="upload")

        if chat_id and status_msg_id:
            _tg_api_edit(
                chat_id,
                status_msg_id,
                (
                    f"❌ <b>آپلود فایل موفقیت‌آمیز نبود.</b>\n\n"
                    f"🆔 کد: <code>#{task_id}</code>\n"
                    f"📄 فایل: <code>{db.escape_html(display_name)}</code>\n\n"
                    f"🔁 لطفاً چند دقیقه دیگر مجدداً تلاش کنید."
                ),
                reply_markup=_empty_inline_markup(),
                important=True,
            )

        if ADMIN_USER_ID:
            _tg_api_send(
                ADMIN_USER_ID,
                (
                    f"🚨 <b>خطا در Worker روبیکا</b>\n"
                    f"🆔 تسک: <code>#{task_id}</code>\n"
                    f"📄 فایل: <code>{db.escape_html(display_name)}</code>\n"
                    f"❌ خطا: <code>{db.escape_html(error_str[:800])}</code>"
                ),
            )

    finally:
        _cleanup_local_file(original_path)


# ─── حلقه اصلی Worker ────────────────────────────────────────────────────────

def worker_loop() -> None:
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    db.init_db()
    recovered = db.recover_interrupted_uploads()
    for t in recovered:
        action = t.get("recovery_action")
        print(f"[Recovery] تسک #{t['id']} → {action}")
        if action == "cancelled" and t.get("file_path"):
            _cleanup_local_file(Path(t["file_path"]))
        elif action == "failed" and t.get("chat_id") and t.get("status_msg_id"):
            _tg_api_edit(
                int(t["chat_id"]),
                int(t["status_msg_id"]),
                (
                    f"❌ <b>آپلود به دلیل ری‌استارت سرویس متوقف شد.</b>\n\n"
                    f"🆔 کد: <code>#{t['id']}</code>\n"
                    f"📄 فایل: <code>{db.escape_html(t.get('stored_name') or t.get('file_name'))}</code>\n"
                    f"🔁 لطفاً فایل را مجدداً ارسال کنید."
                ),
                reply_markup=_empty_inline_markup(),
                important=True,
            )

    print("Worker روبیکا (SQLite FIFO) آماده دریافت وظایف...")
    try:
        while not _shutdown:
            task = db.claim_next_upload()
            if not task:
                time.sleep(0.4)
                continue
            try:
                process_task(task)
            except Exception as e:
                print(f"خطای غیرمنتظره در process_task (#{task.get('id')}): {e}")
    finally:
        print("Worker روبیکا متوقف شد.")


if __name__ == "__main__":
    worker_loop()