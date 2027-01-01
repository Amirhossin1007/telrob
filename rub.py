"""
Rubika upload worker:
- Strictly FIFO queue powered by queue_db.py (SQLite WAL).
- Saved Messages ("me") only.
- On-demand streaming file splitting (default 95 MB parts for files > 99 MB), resumable per part.
- Real cancel support via multiprocessing.Process.kill().
- Keeps source file on disk when a retryable upload error happens.
- Cleans up broken session + saved file on confirmed auth/session errors.
- English-only logs/comments/errors; clean natural Persian messages for Telegram users.
"""
import asyncio
import json
import logging
import multiprocessing
import os
import signal
import time
import types
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

import aiofiles
import aiohttp
import requests
from dotenv import load_dotenv
from rubpy import Client as RubikaClient

import queue_db as db

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_USER_ID = int(os.getenv("ADMIN_USER_ID", "0"))

BASE_DIR = Path(__file__).resolve().parent
PARTS_DIR = BASE_DIR / "downloads" / "parts"
PARTS_DIR.mkdir(parents=True, exist_ok=True)

TG_API_BASE = f"https://api.telegram.org/bot{BOT_TOKEN}"
COPY_BUF_SIZE = 4 * 1024 * 1024
MAX_UPLOAD_RESETS = 2
AUTO_RETRY_DELAY_SEC = 5

_http = requests.Session()
_shutdown = False


class _UploadCancelled(Exception):
    """Raised when the user/admin cancels an active upload."""


class _WorkerShutdown(Exception):
    """Raised when the worker receives SIGTERM/SIGINT."""


def _handle_signal(signum, _frame):
    global _shutdown
    print(f"[Worker] Signal {signum} received, shutting down gracefully...", flush=True)
    _shutdown = True


# ─── Session file helpers ────────────────────────────────────────────────────

def _session_exists(session_name: str) -> bool:
    if not session_name:
        return False
    base = Path(session_name)
    for suffix in ("", ".session", ".sqlite", ".rp"):
        p = base.with_suffix(suffix)
        if p.exists():
            try:
                if p.stat().st_size > 100:
                    return True
            except Exception:
                pass
    return False


def _remove_session_files(session_name: str) -> None:
    if not session_name:
        return
    base = Path(session_name)
    for suffix in ("", ".session", ".sqlite", ".rp", ".json"):
        p = base.with_suffix(suffix)
        if p.exists():
            try:
                p.unlink()
                print(f"[Worker] Removed invalid session file: {p.name}", flush=True)
            except Exception as e:
                print(f"[Worker] Failed to remove session file {p.name}: {e}", flush=True)


# ─── Error classification ────────────────────────────────────────────────────

def _classify_error(error_str: str) -> Tuple[str, str, bool]:
    """
    Returns (error_code, persian_user_message, is_retryable).
    """
    low = (error_str or "").lower()

    if any(k in low for k in ("not_registered", "invalid_auth", "unregistered", "authkey", "no session")):
        return (
            "session_invalid",
            "نشست روبیکا دیگر معتبر نیست. فایل ذخیره‌شده هم پاک شد؛ برای ادامه‌ی کار دوباره وارد اکانت شوید.",
            False,
        )

    if any(k in low for k in ("too_requests", "flood", "rate limit")):
        return (
            "rate_limit",
            "روبیکا موقتاً درخواست‌ها را محدود کرده است. فایل روی سرور نگه داشته شد؛ چند دقیقه دیگر دوباره تلاش کنید.",
            True,
        )

    if any(k in low for k in ("error_try_again", "server_error", "502", "503", "504", "bad gateway", "text/html")):
        return (
            "server_error",
            "سرور روبیکا در این لحظه پاسخ درست نداد. فایل روی سرور نگه داشته شد تا هر وقت خواستید دوباره تلاش کنید.",
            True,
        )

    if "timeout" in low or "timed out" in low:
        return (
            "timeout",
            "زمان آپلود به پایان رسید. فایل روی سرور نگه داشته شد و می‌توانید دوباره تلاش کنید.",
            True,
        )

    if any(k in low for k in ("connection", "clientconnector", "network", "dns", "reset by peer", "eof")):
        return (
            "network_error",
            "ارتباط با سرور روبیکا برقرار نشد. فایل روی سرور نگه داشته شد؛ کمی بعد دوباره تلاش کنید.",
            True,
        )

    if any(k in low for k in ("file too large", "size_limit", "too_big")):
        return (
            "size_limit",
            "روبیکا این حجم را قبول نکرد. فایل نگه داشته شد؛ در تنظیمات اندازه‌ی بخش‌ها را کوچک‌تر کنید یا دوباره تلاش کنید.",
            True,
        )

    if "file not found" in low:
        return (
            "file_missing",
            "فایل ذخیره‌شده روی سرور پیدا نشد. لطفاً دوباره فایل را بفرستید.",
            False,
        )

    return (
        "unknown",
        "آپلود به روبیکا انجام نشد. فایل روی سرور نگه داشته شد تا بتوانید دوباره تلاش کنید.",
        True,
    )


# ─── Bot API HTTP helpers (HTML + retry_after) ───────────────────────────────

def _inline_cancel_markup(task_id: int) -> dict:
    return {
        "inline_keyboard": [
            [{"text": "لغو آپلود", "callback_data": f"cancel_task:{task_id}", "style": "danger"}]
        ]
    }


def _inline_retry_markup(task_id: int) -> dict:
    return {
        "inline_keyboard": [
            [
                {"text": "تلاش مجدد", "callback_data": f"retry_task:{task_id}", "style": "success"},
                {"text": "حذف فایل", "callback_data": f"delete_task:{task_id}", "style": "danger"},
            ]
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
                print(f"[tg_api_edit] Error: {desc}", flush=True)
            return False
        except Exception as e:
            if important and attempt < attempts - 1:
                time.sleep(1.5)
                continue
            print(f"[tg_api_edit] Exception: {e}", flush=True)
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
        print(f"[tg_api_send] Exception: {e}", flush=True)
    return None


# ─── Rubpy upload patch (tested with rubpy==7.3.5) ───────────────────────────

def get_per_attempt_timeout(file_path: str) -> int:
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
    return 1800


def _patch_rubpy_upload(rub_client) -> None:
    """
    Monkey-patch rubpy==7.3.5 upload_file:
    1. content_type=None to avoid text/html JSON decode errors.
    2. 2MB chunks, 120s per-chunk timeout, 5 retries with exponential backoff.
    3. Capped ERROR_TRY_AGAIN full resets (MAX_UPLOAD_RESETS) to prevent infinite loops.
    4. English progress logging for debugging large uploads.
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
        log = logging.getLogger("rubpy")

        result = await self.client.request_send_file(file_name, file_size, mime)
        file_id = result.id
        dc_id = result.dc_id
        upload_url = result.upload_url
        access_hash_send = result.access_hash_send
        total_parts = max((file_size + chunk - 1) // chunk, 1)

        index = 0
        resets = 0
        last_pct_logged = -1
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
                    log.warning(
                        f"Chunk {index + 1}/{total_parts} error (attempt {attempt + 1}/{max_retries}): {e}"
                    )
                    if attempt < max_retries - 1:
                        await asyncio.sleep(backoff * (2 ** attempt))
                    else:
                        raise

            if upload_result and upload_result.get("status") == "ERROR_TRY_AGAIN":
                resets += 1
                print(
                    f"[Upload] Server returned ERROR_TRY_AGAIN at chunk {index + 1}/{total_parts} "
                    f"(reset {resets}/{MAX_UPLOAD_RESETS})",
                    flush=True,
                )
                if resets > MAX_UPLOAD_RESETS:
                    raise RuntimeError(f"Upload failed: {upload_result}")
                await asyncio.sleep(2.0)
                result = await self.client.request_send_file(file_name, file_size, mime)
                file_id = result.id
                dc_id = result.dc_id
                upload_url = result.upload_url
                access_hash_send = result.access_hash_send
                index = 0
                last_pct_logged = -1
                continue

            index += 1
            pct = int((index / total_parts) * 100)
            bucket = (pct // 25) * 25
            if bucket > last_pct_logged and total_parts >= 4:
                print(f"[Upload] Progress {index}/{total_parts} chunks ({pct}%)", flush=True)
                last_pct_logged = bucket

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
        raise RuntimeError(f"Upload failed: {upload_result}")

    rub_client.connection.upload_file = types.MethodType(_patched_upload_file, rub_client.connection)


def send_file_to_rubika(file_path: str, caption: str, session_name: str) -> float:
    """Uploads file_path to Saved Messages ("me") using session_name. Returns upload seconds."""
    if not _session_exists(session_name):
        raise RuntimeError("No session found for user.")
    if not os.path.exists(file_path):
        raise RuntimeError("File not found.")

    cap = caption.strip() if caption else None
    file_size_mb = os.path.getsize(file_path) / (1024 * 1024)
    timeout = max(90, int(file_size_mb / 10) * 60 + 60)

    rub = RubikaClient(name=session_name, timeout=timeout)
    try:
        rub.start()
        _patch_rubpy_upload(rub)
        print(f"[Upload] Sending to me | size={file_size_mb:.1f}MB | client_timeout={timeout}s", flush=True)
        t_upload = time.time()
        result = rub.send_document("me", file_path, caption=cap)
        upload_seconds = max(time.time() - t_upload, 0.1)
        if result is None:
            raise RuntimeError("send_document returned None")
        return upload_seconds
    finally:
        try:
            rub.disconnect()
        except Exception:
            pass


def _upload_worker_proc(file_path: str, caption: str, session_name: str, conn) -> None:
    try:
        upload_seconds = send_file_to_rubika(file_path, caption, session_name)
        conn.send(("ok", upload_seconds))
    except Exception as e:
        conn.send(("err", str(e)))
    finally:
        conn.close()


# ─── Streaming split helper ──────────────────────────────────────────────────

def _extract_part_file(
    source_path: Path,
    part_path: Path,
    part_index: int,
    part_bytes: int,
    total_size: int,
) -> int:
    start = (part_index - 1) * part_bytes
    remaining = min(part_bytes, max(total_size - start, 0))
    part_path.parent.mkdir(parents=True, exist_ok=True)
    written = 0
    with open(source_path, "rb") as src, open(part_path, "wb") as dst:
        src.seek(start)
        while remaining > 0:
            if _shutdown:
                raise _WorkerShutdown()
            to_read = min(COPY_BUF_SIZE, remaining)
            chunk = src.read(to_read)
            if not chunk:
                break
            dst.write(chunk)
            written += len(chunk)
            remaining -= len(chunk)
    return written


# ─── Message formatting (clean natural Persian) ──────────────────────────────

def _format_upload_text(
    task_id: int,
    display_name: str,
    part_index: int,
    total_parts: int,
    file_size: int,
    eta_text: str,
    elapsed_sec: float,
) -> str:
    elapsed_str = db.format_duration_persian(elapsed_sec) if elapsed_sec >= 1 else "کمتر از ۱ ثانیه"
    lines = [
        "<b>در حال آپلود به روبیکا</b>",
        "",
        f"کد فایل: <code>#{task_id}</code>",
        f"نام فایل: <code>{db.escape_html(display_name)}</code>",
        f"حجم: {db.format_size_fa(file_size)}",
    ]
    if total_parts > 1:
        lines.append(f"بخش: {db.to_fa_digits(part_index)} از {db.to_fa_digits(total_parts)}")
    if eta_text:
        lines.append(f"تخمین زمان باقی‌مانده: {eta_text}")
    lines.append(f"زمان گذشته: {elapsed_str}")
    return "\n".join(lines)


def _send_one_part_cancellable(
    task_id: int,
    upload_path: str,
    caption: str,
    session_name: str,
    chat_id: int,
    status_msg_id: int,
    display_name: str,
    part_index: int,
    total_parts: int,
    total_file_size: int,
    eta_text: str,
) -> Tuple[float, float]:
    """Returns (child_upload_seconds, parent_wall_seconds)."""
    timeout = get_per_attempt_timeout(upload_path)
    parent_conn, child_conn = multiprocessing.Pipe(duplex=False)
    p = multiprocessing.Process(
        target=_upload_worker_proc,
        args=(upload_path, caption, session_name, child_conn),
        daemon=True,
    )
    start_time = time.time()
    last_edit_time = 0.0
    p.start()
    child_conn.close()

    try:
        while True:
            if _shutdown:
                p.kill()
                p.join(5)
                raise _WorkerShutdown()
            if db.is_cancel_requested(task_id):
                p.kill()
                p.join(5)
                raise _UploadCancelled()

            if parent_conn.poll(0.5):
                status, payload = parent_conn.recv()
                p.join(5)
                wall = max(time.time() - start_time, 0.1)
                if status == "err":
                    raise RuntimeError(str(payload))
                child_s = float(payload) if isinstance(payload, (int, float)) and payload > 0 else wall
                return child_s, wall

            if not p.is_alive():
                if parent_conn.poll(0.1):
                    status, payload = parent_conn.recv()
                    wall = max(time.time() - start_time, 0.1)
                    if status == "err":
                        raise RuntimeError(str(payload))
                    child_s = float(payload) if isinstance(payload, (int, float)) and payload > 0 else wall
                    return child_s, wall
                raise RuntimeError(f"Upload subprocess exited unexpectedly (exitcode={p.exitcode}).")

            elapsed = time.time() - start_time
            if elapsed >= timeout:
                p.kill()
                p.join(5)
                raise RuntimeError(f"Upload timeout exceeded ({timeout}s).")

            edit_interval = 1.5 if elapsed < 30 else 3.0
            if chat_id and status_msg_id and (time.time() - last_edit_time >= edit_interval):
                text = _format_upload_text(
                    task_id, display_name, part_index, total_parts,
                    total_file_size, eta_text, elapsed,
                )
                _tg_api_edit(chat_id, status_msg_id, text, reply_markup=_inline_cancel_markup(task_id))
                last_edit_time = time.time()
    finally:
        parent_conn.close()
        if p.is_alive():
            p.kill()
            p.join(5)


def _sleep_cancellable(task_id: int, seconds: float) -> None:
    deadline = time.time() + seconds
    while time.time() < deadline:
        if _shutdown:
            raise _WorkerShutdown()
        if db.is_cancel_requested(task_id):
            raise _UploadCancelled()
        time.sleep(0.5)


def _remove_file_quiet(path: Optional[Path]) -> None:
    if not path:
        return
    try:
        if path.exists():
            path.unlink()
            print(f"[Worker] Deleted file: {path.name}", flush=True)
    except Exception as e:
        print(f"[Worker] Could not delete file {path}: {e}", flush=True)


# ─── Task processor ──────────────────────────────────────────────────────────

def process_task(task: Dict[str, Any]) -> None:
    task_id = int(task["id"])
    chat_id = int(task.get("chat_id") or 0)
    status_msg_id = int(task.get("status_msg_id") or 0)
    file_path = task.get("file_path") or ""
    base_caption = task.get("caption") or ""
    display_name = task.get("stored_name") or task.get("file_name") or "file"
    user_session = task.get("user_session") or ""
    original_path = Path(file_path) if file_path else None

    part_bytes = int(task.get("split_part_bytes") or 0)
    uploaded_parts = int(task.get("uploaded_parts") or 0)
    total_ul_duration = float(task.get("ul_duration") or 0.0)
    total_parts = max(int(task.get("total_parts") or 1), 1)

    try:
        if db.is_cancel_requested(task_id):
            db.mark_task_cancelled(task_id)
            _remove_file_quiet(original_path)
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    (
                        "<b>آپلود لغو شد</b>\n\n"
                        f"کد فایل: <code>#{task_id}</code>\n"
                        f"نام فایل: <code>{db.escape_html(display_name)}</code>"
                    ),
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
            return

        if not _session_exists(user_session):
            print(f"[Task #{task_id}] Session missing, deleting saved file.", flush=True)
            db.mark_task_failed_final(task_id, "session_invalid", "Rubika session missing", stage="upload")
            _remove_file_quiet(original_path)
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    (
                        "<b>نشست روبیکا یافت نشد</b>\n\n"
                        f"کد فایل: <code>#{task_id}</code>\n"
                        "فایل ذخیره‌شده هم پاک شد. از «مدیریت اکانت» دوباره وارد شوید."
                    ),
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
            return

        if not original_path or not original_path.exists():
            print(f"[Task #{task_id}] Local file missing.", flush=True)
            db.mark_task_failed_final(task_id, "file_missing", "Local file missing on server", stage="upload")
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    (
                        "<b>فایل روی سرور پیدا نشد</b>\n\n"
                        f"کد فایل: <code>#{task_id}</code>\n"
                        "لطفاً دوباره فایل را بفرستید."
                    ),
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
            return

        file_size = original_path.stat().st_size
        # Enforce auto-split above 99 MB even if task metadata had old values
        if part_bytes <= 0 and file_size > db.AUTO_SPLIT_THRESHOLD_BYTES:
            part_bytes = db.MAX_SPLIT_PART_BYTES
        if part_bytes > 0 and file_size > part_bytes:
            total_parts = (file_size + part_bytes - 1) // part_bytes
        else:
            part_bytes = 0
            total_parts = 1

        if uploaded_parts < 0 or uploaded_parts >= total_parts:
            uploaded_parts = 0

        eta_sec = db.estimate_upload_seconds(file_size)
        if eta_sec and uploaded_parts > 0 and total_parts > 1:
            eta_sec = eta_sec * ((total_parts - uploaded_parts) / total_parts)
        eta_text = f"حدود {db.format_duration_persian(eta_sec)}" if eta_sec else ""

        print(
            f"[Task #{task_id}] Start upload | size={db.format_size(file_size)} | "
            f"parts={total_parts} | resume_from={uploaded_parts + 1}",
            flush=True,
        )

        # Sequential upload of parts (resumable)
        for part_idx in range(uploaded_parts + 1, total_parts + 1):
            if _shutdown:
                raise _WorkerShutdown()
            if db.is_cancel_requested(task_id):
                raise _UploadCancelled()

            db.set_task_part_progress(task_id, total_parts, uploaded_parts, part_idx, total_ul_duration)
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    _format_upload_text(
                        task_id, display_name, part_idx, total_parts,
                        file_size, eta_text, total_ul_duration,
                    ),
                    reply_markup=_inline_cancel_markup(task_id),
                )

            temp_part: Optional[Path] = None
            try:
                if total_parts == 1:
                    upload_target_path = original_path
                    part_caption = base_caption
                else:
                    temp_part = PARTS_DIR / f"{display_name}.{part_idx:03d}"
                    written = _extract_part_file(original_path, temp_part, part_idx, part_bytes, file_size)
                    print(
                        f"[Task #{task_id}] Prepared part {part_idx}/{total_parts} ({db.format_size(written)})",
                        flush=True,
                    )
                    upload_target_path = temp_part
                    header = f"بخش {db.to_fa_digits(part_idx)} از {db.to_fa_digits(total_parts)}"
                    part_caption = f"{header}\n{base_caption}" if (part_idx == 1 and base_caption) else header

                # One automatic retry for transient server/network glitches
                last_err: Optional[Exception] = None
                for attempt in range(2):
                    try:
                        child_s, wall_s = _send_one_part_cancellable(
                            task_id=task_id,
                            upload_path=str(upload_target_path),
                            caption=part_caption,
                            session_name=user_session,
                            chat_id=chat_id,
                            status_msg_id=status_msg_id,
                            display_name=display_name,
                            part_index=part_idx,
                            total_parts=total_parts,
                            total_file_size=file_size,
                            eta_text=eta_text,
                        )
                        print(
                            f"[Task #{task_id}] Part {part_idx}/{total_parts} uploaded "
                            f"(upload={child_s:.1f}s, wall={wall_s:.1f}s)",
                            flush=True,
                        )
                        total_ul_duration += child_s
                        uploaded_parts = part_idx
                        db.set_task_part_progress(task_id, total_parts, uploaded_parts, part_idx, total_ul_duration)
                        last_err = None
                        break
                    except (_UploadCancelled, _WorkerShutdown):
                        raise
                    except Exception as e:
                        last_err = e
                        code, _, is_retryable = _classify_error(str(e))
                        if is_retryable and code in ("server_error", "network_error") and attempt == 0:
                            print(
                                f"[Task #{task_id}] Transient error on part {part_idx}/{total_parts} ({code}), "
                                f"retrying in {AUTO_RETRY_DELAY_SEC}s: {e}",
                                flush=True,
                            )
                            _sleep_cancellable(task_id, AUTO_RETRY_DELAY_SEC)
                            continue
                        raise

                if last_err is not None:
                    raise last_err
            finally:
                if temp_part is not None:
                    _remove_file_quiet(temp_part)

        # All parts uploaded cleanly
        ul_speed = file_size / total_ul_duration if total_ul_duration > 0 else 0.0
        db.mark_task_done(task_id, total_ul_duration, ul_speed, total_parts)
        _remove_file_quiet(original_path)
        print(
            f"[Task #{task_id}] Completed in {total_ul_duration:.1f}s "
            f"({db.format_speed(ul_speed)}, parts={total_parts})",
            flush=True,
        )

        if chat_id and status_msg_id:
            parts_line = f"\nتعداد بخش‌ها: {db.to_fa_digits(total_parts)}" if total_parts > 1 else ""
            _tg_api_edit(
                chat_id,
                status_msg_id,
                (
                    "<b>فایل با موفقیت به روبیکا ارسال شد</b>\n\n"
                    f"کد فایل: <code>#{task_id}</code>\n"
                    f"نام فایل: <code>{db.escape_html(display_name)}</code>\n"
                    f"حجم: {db.format_size_fa(file_size)}{parts_line}\n"
                    f"زمان آپلود: {db.format_duration_persian(total_ul_duration)}\n"
                    f"میانگین سرعت: {db.format_speed_fa(ul_speed)}"
                ),
                reply_markup=_empty_inline_markup(),
                important=True,
            )

    except _WorkerShutdown:
        print(f"[Task #{task_id}] Interrupted by worker shutdown; keeping file for recovery.", flush=True)
        # Leave status='uploading' with uploaded_parts saved so next startup requeues cleanly.

    except _UploadCancelled:
        print(f"[Task #{task_id}] Cancelled by user/admin.", flush=True)
        db.mark_task_cancelled(task_id)
        _remove_file_quiet(original_path)
        if chat_id and status_msg_id:
            _tg_api_edit(
                chat_id,
                status_msg_id,
                (
                    "<b>آپلود لغو شد و فایل از سرور پاک شد</b>\n\n"
                    f"کد فایل: <code>#{task_id}</code>\n"
                    f"نام فایل: <code>{db.escape_html(display_name)}</code>"
                ),
                reply_markup=_empty_inline_markup(),
                important=True,
            )

    except Exception as e:
        error_str = str(e) or "unknown error"
        if db.is_cancel_requested(task_id):
            print(f"[Task #{task_id}] Cancelled during error handling.", flush=True)
            db.mark_task_cancelled(task_id)
            _remove_file_quiet(original_path)
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    (
                        "<b>آپلود لغو شد و فایل از سرور پاک شد</b>\n\n"
                        f"کد فایل: <code>#{task_id}</code>\n"
                        f"نام فایل: <code>{db.escape_html(display_name)}</code>"
                    ),
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
            return

        code, user_msg, is_retryable = _classify_error(error_str)
        print(
            f"[Task #{task_id}] Upload error ({code}, retryable={is_retryable}): {error_str}",
            flush=True,
        )

        if code == "session_invalid":
            _remove_session_files(user_session)
            _remove_file_quiet(original_path)
            db.mark_task_failed_final(task_id, code, error_str, stage="upload")
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    (
                        "<b>آپلود متوقف شد</b>\n\n"
                        f"کد فایل: <code>#{task_id}</code>\n"
                        f"{user_msg}"
                    ),
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
        elif not is_retryable or not original_path or not original_path.exists():
            _remove_file_quiet(original_path)
            db.mark_task_failed_final(task_id, code, error_str, stage="upload")
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    (
                        "<b>آپلود انجام نشد</b>\n\n"
                        f"کد فایل: <code>#{task_id}</code>\n"
                        f"{user_msg}"
                    ),
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
        else:
            # Keep original file on disk so the user can retry from the exact failed part
            db.mark_task_failed_retryable(
                task_id=task_id,
                error_code=code,
                error_text=error_str,
                uploaded_parts=uploaded_parts,
                total_parts=total_parts,
                ul_duration=total_ul_duration,
            )
            progress_note = ""
            if total_parts > 1:
                progress_note = (
                    f"\nوضعیت بخش‌ها: {db.to_fa_digits(uploaded_parts)} از "
                    f"{db.to_fa_digits(total_parts)} ارسال شده (تلاش مجدد از بخش "
                    f"{db.to_fa_digits(uploaded_parts + 1)} ادامه می‌یابد)."
                )
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    (
                        "<b>آپلود انجام نشد</b>\n\n"
                        f"کد فایل: <code>#{task_id}</code>\n"
                        f"نام فایل: <code>{db.escape_html(display_name)}</code>\n\n"
                        f"{user_msg}{progress_note}"
                    ),
                    reply_markup=_inline_retry_markup(task_id),
                    important=True,
                )

        if ADMIN_USER_ID:
            _tg_api_send(
                ADMIN_USER_ID,
                (
                    "<b>گزارش خطای آپلود</b>\n"
                    f"کد تسک: <code>#{task_id}</code>\n"
                    f"کد خطا: <code>{db.escape_html(code)}</code>\n"
                    f"نام فایل: <code>{db.escape_html(display_name)}</code>\n"
                    f"جزئیات: <code>{db.escape_html(error_str[:700])}</code>"
                ),
            )


# ─── Cleanup orphan temp part files on startup ───────────────────────────────

def _cleanup_temp_parts() -> None:
    if not PARTS_DIR.exists():
        return
    for p in PARTS_DIR.iterdir():
        try:
            if p.is_file():
                p.unlink()
        except Exception:
            pass


# ─── Main worker loop ────────────────────────────────────────────────────────

def worker_loop() -> None:
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    db.init_db()
    _cleanup_temp_parts()

    recovered = db.recover_interrupted_uploads()
    for t in recovered:
        action = t.get("recovery_action")
        print(f"[Recovery] Task #{t['id']} -> {action}", flush=True)
        if action == "cancelled" and t.get("file_path"):
            _remove_file_quiet(Path(t["file_path"]))
        elif action == "failed" and t.get("chat_id") and t.get("status_msg_id"):
            _tg_api_edit(
                int(t["chat_id"]),
                int(t["status_msg_id"]),
                (
                    "<b>آپلود به دلیل راه‌اندازی مجدد سرویس متوقف شد</b>\n\n"
                    f"کد فایل: <code>#{t['id']}</code>\n"
                    "فایل موقت پیدا نشد. لطفاً دوباره فایل را بفرستید."
                ),
                reply_markup=_empty_inline_markup(),
                important=True,
            )

    print("[Worker] Rubika worker (SQLite FIFO + auto-split) ready.", flush=True)
    try:
        while not _shutdown:
            task = db.claim_next_upload()
            if not task:
                time.sleep(0.4)
                continue
            try:
                process_task(task)
            except Exception as e:
                print(f"[Worker] Unexpected error in process_task (#{task.get('id')}): {e}", flush=True)
    finally:
        _cleanup_temp_parts()
        print("[Worker] Stopped.", flush=True)


if __name__ == "__main__":
    worker_loop()