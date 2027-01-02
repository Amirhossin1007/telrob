"""
Rubika upload worker:
- Strictly FIFO queue powered by database.py (SQLite WAL), respecting admin pause flag.
- Saved Messages ("me") only.
- Single files upload as-is (or .zip if compression was enabled).
- Split files wrap each slice as <stem>_P<N>.zip (ZIP_STORED) containing <display_name>.00N
  so Rubika always accepts MIME=zip and every filename clearly shows P1, P2, etc.
- Explicit while-loop over unfinished parts with 2s cooldown and a strict post-loop completion guard.
- Hard 60s timeout per file or per part.
- Per-part persistent state: completed parts stay done, failed part is marked failed,
  remaining parts stay pending; retry resumes at the failed part and finishes all remaining parts.
- English-only logs/comments/errors; Persian Telegram UI with Latin task IDs and compact sizes/speeds.
"""
import asyncio
import builtins
import json
import logging
import multiprocessing
import os
import shutil
import signal
import time
import types
import zipfile
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import aiofiles
import aiohttp
import requests
from dotenv import load_dotenv
from rubpy import Client as RubikaClient

import database as db

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_USER_ID = int(os.getenv("ADMIN_USER_ID", "0"))

BASE_DIR = Path(__file__).resolve().parent
PARTS_DIR = BASE_DIR / "downloads" / "parts"
PARTS_DIR.mkdir(parents=True, exist_ok=True)

TG_API_BASE = f"https://api.telegram.org/bot{BOT_TOKEN}"
COPY_BUF_SIZE = 4 * 1024 * 1024
PART_UPLOAD_TIMEOUT_SEC = 60
INTER_PART_DELAY_SEC = 5.0
MAX_UPLOAD_RESETS = 2
AUTO_PART_RETRIES = 10
AUTO_RETRY_COOLDOWN_SEC = 4.0

_http = requests.Session()
_shutdown = False


class _UploadCancelled(Exception):
    """Raised when user/admin cancels an active upload."""


class _WorkerShutdown(Exception):
    """Raised on SIGTERM/SIGINT."""


class _UploadTimeout(Exception):
    """Raised when a single file or part exceeds 60 seconds."""


def _handle_signal(signum, _frame):
    global _shutdown
    print(f"[Worker] Signal {signum} received, shutting down gracefully...", flush=True)
    _shutdown = True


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


def _classify_error(error_str: str, timeout_sec: int = PART_UPLOAD_TIMEOUT_SEC) -> Tuple[str, str, bool]:
    low = (error_str or "").lower()

    if any(k in low for k in ("امکان ارسال پیام با این پسوند", "پسوند وجود ندارد", "extension not allowed", "forbidden extension")):
        return (
            "file_type_blocked",
            "روبیکا اجازه‌ی ارسال این پسوند (مثل APK) را نمی‌دهد. فایل را با گزینه‌ی فشرده‌سازی (ZIP) بفرستید.",
            False,
        )

    if any(
        k in low
        for k in (
            "not_registered",
            "invalid_auth",
            "unregistered",
            "authkey",
            "auth_not_found",
            "no session",
            "eof when reading a line",
            "eoferror",
        )
    ):
        return (
            "session_invalid",
            "نشست روبیکا دیگر معتبر نیست. فایل ذخیره‌شده هم پاک شد؛ دوباره وارد اکانت شوید.",
            False,
        )

    if any(k in low for k in ("no space left", "enospc", "disk full")):
        return (
            "disk_full",
            "فضای خالی سرور برای ساخت پارت موقت کافی نیست. کمی بعد دوباره تلاش کنید.",
            True,
        )

    if any(k in low for k in ("permission denied", "eacces", "read-only file system")):
        return (
            "permission_error",
            "خطای دسترسی فایل روی سرور رخ داد. این مورد به ادمین گزارش شد.",
            False,
        )

    if any(k in low for k in ("badzipfile", "not a zip file", "invalid zip")):
        return (
            "zip_error",
            "ساخت فایل فشرده (ZIP) برای این پارت ناموفق بود.",
            False,
        )

    if "timeout" in low or "timed out" in low:
        return (
            "timeout",
            f"آپلود بیش از {db.fa_num(timeout_sec)} ثانیه طول کشید و متوقف شد.",
            True,
        )

    if any(k in low for k in ("too_requests", "flood", "rate limit", "429")):
        return (
            "rate_limit",
            "روبیکا موقتاً درخواست‌ها را محدود کرده است. کمی بعد دوباره تلاش کنید.",
            True,
        )

    if any(
        k in low
        for k in (
            "error_try_again",
            "server_error",
            "502",
            "503",
            "504",
            "bad gateway",
            "text/html",
            "jsondecodeerror",
            "expecting value",
            "invalid_input",
            "error_generic",
            "upload failed: {}",
            "'data': none",
            "nonetype",
            "send_document returned none",
        )
    ):
        return (
            "server_error",
            "سرور روبیکا خطای موقت داد و پاسخ درست برنگرداند.",
            True,
        )

    if any(k in low for k in ("connection", "clientconnector", "network", "dns", "reset by peer", "eof", "ssl", "certificate", "broken pipe")):
        return (
            "network_error",
            "ارتباط با سرور روبیکا قطع شد.",
            True,
        )

    if any(k in low for k in ("database is locked", "sqlite3.operationalerror")):
        return (
            "db_busy",
            "پایگاه‌داده موقتاً شلوغ بود. دوباره تلاش کنید.",
            True,
        )

    if any(k in low for k in ("memoryerror", "out of memory", "cannot allocate memory")):
        return (
            "memory_error",
            "حافظه‌ی سرور موقتاً پر شد. کمی بعد دوباره تلاش کنید.",
            True,
        )

    if any(k in low for k in ("file too large", "size_limit", "too_big")):
        return (
            "size_limit",
            "روبیکا این حجم را قبول نکرد. پارت‌بندی را با اندازه‌ی کوچک‌تر امتحان کنید.",
            True,
        )

    if "file not found" in low:
        return (
            "file_missing",
            "فایل ذخیره‌شده روی سرور پیدا نشد.",
            False,
        )

    return (
        "unknown",
        "آپلود به روبیکا ناموفق بود.",
        True,
    )


def _inline_cancel_markup(task_id: int) -> dict:
    return {
        "inline_keyboard": [
            [{"text": "🛑 لغو آپلود", "callback_data": f"cancel_task:{task_id}", "style": "danger"}]
        ]
    }


def _inline_retry_markup(task_id: int, failed_part: int, total_parts: int) -> dict:
    retry_label = f"🔁 تلاش مجدد P{failed_part}" if total_parts > 1 else "🔁 تلاش مجدد"
    return {
        "inline_keyboard": [
            [
                {"text": retry_label, "callback_data": f"retry_task:{task_id}", "style": "success"},
                {"text": "🗑 لغو و حذف", "callback_data": f"delete_task:{task_id}", "style": "danger"},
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


def _tg_api_delete(chat_id: int, message_id: int) -> bool:
    if not BOT_TOKEN or not chat_id or not message_id:
        return False
    try:
        resp = _http.post(
            f"{TG_API_BASE}/deleteMessage",
            json={"chat_id": int(chat_id), "message_id": int(message_id)},
            timeout=10,
        )
        return bool(resp.json().get("ok"))
    except Exception:
        return False


def _tg_api_send(
    chat_id: int,
    text: str,
    reply_markup: Optional[dict] = None,
    reply_to_message_id: Optional[int] = None,
) -> Optional[int]:
    if not BOT_TOKEN or not chat_id:
        return None
    payload: Dict[str, Any] = {
        "chat_id": int(chat_id),
        "text": text,
        "parse_mode": "HTML",
    }
    if reply_markup is not None:
        payload["reply_markup"] = json.dumps(reply_markup)
    if reply_to_message_id:
        payload["reply_to_message_id"] = int(reply_to_message_id)
        payload["allow_sending_without_reply"] = True
    try:
        resp = _http.post(f"{TG_API_BASE}/sendMessage", json=payload, timeout=12)
        data = resp.json()
        if data.get("ok"):
            return int(data["result"]["message_id"])
    except Exception as e:
        print(f"[tg_api_send] Exception: {e}", flush=True)
    return None


def _patch_rubpy_upload(rub_client, timeout_sec: int = PART_UPLOAD_TIMEOUT_SEC) -> None:
    async def _patched_upload_file(
        self,
        file,
        mime=None,
        file_name=None,
        chunk=1 * 1024 * 1024,
        callback=None,
        max_retries=2,
        backoff=1.5,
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

        mime = mime or (file_name.rsplit(".", 1)[-1] if "." in file_name else "bin")
        log = logging.getLogger("rubpy")
        effective_retries = min(max(int(max_retries or 2), 1), 2)

        result = await self.client.request_send_file(file_name, file_size, mime)
        file_id = result.id
        dc_id = result.dc_id
        upload_url = result.upload_url
        access_hash_send = result.access_hash_send
        total_parts = max((file_size + chunk - 1) // chunk, 1)
        print(f"[Upload] request_send_file OK | file_id={file_id} | dc={dc_id} | chunks={total_parts}", flush=True)

        index = 0
        resets = 0
        upload_result = None
        upload_started = time.monotonic()

        while index < total_parts:
            if isinstance(file, str):
                async with aiofiles.open(file, "rb") as f:
                    await f.seek(index * chunk)
                    data = await f.read(chunk)
            else:
                data = file[index * chunk : (index + 1) * chunk]

            chunk_err: Optional[Exception] = None
            for attempt in range(effective_retries):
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
                        timeout=aiohttp.ClientTimeout(total=12),
                    ) as response:
                        upload_result = await response.json(content_type=None)
                        if not isinstance(upload_result, dict):
                            raise RuntimeError(f"Invalid upload JSON response: {str(upload_result)[:120]}")
                        chunk_err = None
                        break
                except Exception as e:
                    chunk_err = e
                    log.warning(
                        f"Chunk {index + 1}/{total_parts} dc={dc_id} error (attempt {attempt + 1}/{effective_retries}): {e}"
                    )
                    if index == 0 and resets < MAX_UPLOAD_RESETS:
                        break
                    if attempt < effective_retries - 1:
                        await asyncio.sleep(backoff)

            if chunk_err is not None:
                if index == 0 and resets < MAX_UPLOAD_RESETS:
                    resets += 1
                    print(f"[Upload] Dead DC {dc_id} on chunk 1; requesting a fresh DC...", flush=True)
                    result = await self.client.request_send_file(file_name, file_size, mime)
                    file_id = result.id
                    dc_id = result.dc_id
                    upload_url = result.upload_url
                    access_hash_send = result.access_hash_send
                    print(f"[Upload] Switched to dc={dc_id} | file_id={file_id}", flush=True)
                    continue
                raise chunk_err

            is_last_chunk = (index + 1) == total_parts
            transient_dict = (
                not isinstance(upload_result, dict)
                or not upload_result
                or upload_result.get("status") in ("ERROR_TRY_AGAIN", "ERROR_GENERIC")
                or upload_result.get("status_det") == "INVALID_INPUT"
                or (
                    is_last_chunk
                    and upload_result.get("status") == "OK"
                    and not isinstance(upload_result.get("data"), dict)
                )
            )
            if transient_dict:
                resets += 1
                remaining_budget = timeout_sec - (time.monotonic() - upload_started)
                print(
                    f"[Upload] Transient upload reply at chunk {index + 1}/{total_parts}: {upload_result} "
                    f"(reset {resets}/{MAX_UPLOAD_RESETS}, budget={remaining_budget:.1f}s)",
                    flush=True,
                )
                if resets > MAX_UPLOAD_RESETS or remaining_budget < 20.0:
                    raise RuntimeError(f"Upload failed: {upload_result}")
                await asyncio.sleep(1.5)
                result = await self.client.request_send_file(file_name, file_size, mime)
                file_id = result.id
                dc_id = result.dc_id
                upload_url = result.upload_url
                access_hash_send = result.access_hash_send
                index = 0
                continue

            index += 1

        if (
            isinstance(upload_result, dict)
            and upload_result.get("status") == "OK"
            and upload_result.get("status_det") == "OK"
            and isinstance(upload_result.get("data"), dict)
            and upload_result["data"].get("access_hash_rec")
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


def send_file_to_rubika(
    file_path: str,
    caption: str,
    session_name: str,
    timeout_sec: int = PART_UPLOAD_TIMEOUT_SEC,
) -> float:
    if not _session_exists(session_name):
        raise RuntimeError("No session found for user.")
    if not os.path.exists(file_path):
        raise RuntimeError("File not found.")

    cap = caption.strip() if caption else None
    file_size = os.path.getsize(file_path)

    def _no_input(_prompt=""):
        raise RuntimeError("AUTH_NOT_FOUND")

    builtins.input = _no_input
    rub = RubikaClient(name=session_name, timeout=12, max_retries=2, parse_mode=None)
    try:
        rub.start()
        _patch_rubpy_upload(rub, timeout_sec=timeout_sec)
        print(
            f"[Upload] rub.start OK | sending {os.path.basename(file_path)} | size={db.format_size(file_size)} | timeout={timeout_sec}s",
            flush=True,
        )
        t_upload = time.time()
        result = rub.send_document("me", file_path, caption=cap, parse_mode=None)
        elapsed = max(time.time() - t_upload, 0.1)
        if result is None:
            raise RuntimeError("send_document returned None")
        return elapsed
    finally:
        try:
            rub.disconnect()
        except Exception:
            pass


def _upload_worker_proc(file_path: str, caption: str, session_name: str, timeout_sec: int, conn) -> None:
    try:
        upload_seconds = send_file_to_rubika(file_path, caption, session_name, timeout_sec=timeout_sec)
        conn.send(("ok", upload_seconds))
    except Exception as e:
        conn.send(("err", str(e)))
    finally:
        conn.close()


def _build_part_zip(
    source_path: Path,
    part_zip_path: Path,
    inner_member_name: str,
    part_index: int,
    slice_bytes: int,
    total_size: int,
    zip_password: str = "",
) -> int:
    start = (part_index - 1) * slice_bytes
    remaining = min(slice_bytes, max(total_size - start, 0))
    if remaining <= 0:
        raise RuntimeError(
            f"Empty slice for part {part_index} (start={start}, total_size={total_size}, slice_bytes={slice_bytes})."
        )
    part_zip_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        free_bytes = shutil.disk_usage(part_zip_path.parent).free
        if free_bytes < remaining + 50 * 1000 * 1000:
            raise OSError("No space left on device (ENOSPC) for temporary part archive.")
    except OSError:
        raise
    except Exception:
        pass
    if part_zip_path.exists():
        part_zip_path.unlink(missing_ok=True)

    if zip_password:
        try:
            import pyzipper
        except ImportError:
            raise RuntimeError("pyzipper is required for Safe Mode encrypted ZIP.")
        with open(source_path, "rb") as src, pyzipper.AESZipFile(
            part_zip_path, mode="w", compression=zipfile.ZIP_STORED, encryption=pyzipper.WZ_AES, allowZip64=True
        ) as zf:
            zf.setpassword(zip_password.encode("utf-8"))
            src.seek(start)
            with zf.open(inner_member_name, mode="w", force_zip64=False) as dst:
                while remaining > 0:
                    if _shutdown:
                        raise _WorkerShutdown()
                    chunk = src.read(min(COPY_BUF_SIZE, remaining))
                    if not chunk:
                        break
                    dst.write(chunk)
                    remaining -= len(chunk)
    else:
        with open(source_path, "rb") as src, zipfile.ZipFile(
            part_zip_path, mode="w", compression=zipfile.ZIP_STORED, allowZip64=True
        ) as zf:
            src.seek(start)
            with zf.open(inner_member_name, mode="w", force_zip64=False) as dst:
                while remaining > 0:
                    if _shutdown:
                        raise _WorkerShutdown()
                    chunk = src.read(min(COPY_BUF_SIZE, remaining))
                    if not chunk:
                        break
                    dst.write(chunk)
                    remaining -= len(chunk)

    size = part_zip_path.stat().st_size
    if size <= 0:
        raise RuntimeError(f"Generated empty part archive: {part_zip_path.name}")
    return size


def _format_upload_text(
    task_id: int,
    display_name: str,
    part_index: int,
    total_parts: int,
    part_size: int,
    total_size: int,
    parts_state: Dict[str, str],
    elapsed_sec: float,
    original_size: int = 0,
    zip_enabled: bool = False,
    timeout_sec: int = PART_UPLOAD_TIMEOUT_SEC,
    eta_sec: float = 0.0,
    min_total_sec: float = 0.0,
    max_total_sec: float = 0.0,
) -> str:
    lines = [
        "⬆️ <b>در حال آپلود به روبیکا</b>",
        "",
        f"• کد: <code>#{task_id}</code>",
        f"• فایل: <code>{db.escape_html(display_name)}</code>",
    ]
    if total_parts > 1:
        lines.extend([
            "",
            f"• پارت {db.fa_num(part_index)} از {db.fa_num(total_parts)} "
            f"({db.format_size(part_size)} از {db.format_size(total_size)})",
            f"• وضعیت: {db.format_parts_strip(parts_state, total_parts, active_part=part_index)}",
        ])
    else:
        lines.append(f"• حجم: {db.format_size_with_compression(total_size, original_size, zip_enabled)}")
    lines.extend([
        "",
        f"• زمان: {db.format_duration_fa(elapsed_sec)} از {db.fa_num(timeout_sec)} ثانیه",
    ])
    if min_total_sec > 0 and max_total_sec >= min_total_sec:
        lines.append(f"• زمان تقریبی: {db.format_eta_fa(min_total_sec)} تا {db.format_eta_fa(max_total_sec)}")
    elif eta_sec > 0:
        lines.append(f"• زمان تقریبی: {db.format_eta_fa(eta_sec)}")
    return "\n".join(lines)


def _sleep_cancellable(task_id: int, seconds: float) -> None:
    deadline = time.time() + seconds
    while time.time() < deadline:
        if _shutdown:
            raise _WorkerShutdown()
        if db.is_cancel_requested(task_id):
            raise _UploadCancelled()
        time.sleep(0.25)


def _stop_process_gracefully(p: multiprocessing.Process, term_timeout: float = 2.0) -> None:
    if not p.is_alive():
        return
    try:
        p.terminate()
        p.join(term_timeout)
    except Exception:
        pass
    if p.is_alive():
        try:
            p.kill()
            p.join(5.0)
        except Exception:
            pass


def _send_one_part_with_timeout(
    task_id: int,
    upload_path: str,
    caption: str,
    session_name: str,
    chat_id: int,
    status_msg_id: int,
    display_name: str,
    part_index: int,
    total_parts: int,
    part_size: int,
    total_size: int,
    parts_state: Dict[str, str],
    original_size: int = 0,
    zip_enabled: bool = False,
    timeout_sec: int = PART_UPLOAD_TIMEOUT_SEC,
    eta_total_sec: float = 0.0,
    min_total_sec: float = 0.0,
    max_total_sec: float = 0.0,
) -> float:
    parent_conn, child_conn = multiprocessing.Pipe(duplex=False)
    p = multiprocessing.Process(
        target=_upload_worker_proc,
        args=(upload_path, caption, session_name, timeout_sec, child_conn),
        daemon=True,
    )
    start_time = time.time()
    last_edit_time = 0.0
    p.start()
    child_conn.close()

    try:
        while True:
            if _shutdown:
                _stop_process_gracefully(p)
                raise _WorkerShutdown()
            if db.is_cancel_requested(task_id):
                _stop_process_gracefully(p)
                raise _UploadCancelled()

            if parent_conn.poll(0.4):
                status, payload = parent_conn.recv()
                p.join(5)
                wall = max(time.time() - start_time, 0.1)
                if status == "err":
                    raise RuntimeError(str(payload))
                return float(payload) if isinstance(payload, (int, float)) and payload > 0 else wall

            if not p.is_alive():
                if parent_conn.poll(0.1):
                    status, payload = parent_conn.recv()
                    wall = max(time.time() - start_time, 0.1)
                    if status == "err":
                        raise RuntimeError(str(payload))
                    return float(payload) if isinstance(payload, (int, float)) and payload > 0 else wall
                raise RuntimeError(f"Upload subprocess exited unexpectedly (exitcode={p.exitcode}).")

            elapsed = time.time() - start_time
            if elapsed >= timeout_sec:
                _stop_process_gracefully(p)
                raise _UploadTimeout(f"Upload timeout exceeded ({timeout_sec}s).")

            if chat_id and status_msg_id and (time.time() - last_edit_time >= 2.0):
                rem_eta = max(eta_total_sec - elapsed, 1.0) if eta_total_sec > 0 else 0.0
                text = _format_upload_text(
                    task_id, display_name, part_index, total_parts,
                    part_size, total_size, parts_state, elapsed,
                    original_size=original_size, zip_enabled=zip_enabled,
                    timeout_sec=timeout_sec, eta_sec=rem_eta,
                    min_total_sec=min_total_sec, max_total_sec=max_total_sec,
                )
                _tg_api_edit(chat_id, status_msg_id, text, reply_markup=_inline_cancel_markup(task_id))
                last_edit_time = time.time()
    finally:
        parent_conn.close()
        _stop_process_gracefully(p)


def _remove_file_quiet(path: Optional[Path]) -> None:
    if not path:
        return
    try:
        if path.exists():
            path.unlink()
            print(f"[Worker] Deleted file: {path.name}", flush=True)
    except Exception as e:
        print(f"[Worker] Failed to delete {path}: {e}", flush=True)


def process_task(task: Dict[str, Any]) -> None:
    task_id = int(task["id"])
    chat_id = int(task.get("chat_id") or 0)
    status_msg_id = int(task.get("status_msg_id") or 0)
    file_path = task.get("file_path") or ""
    base_caption = task.get("caption") or ""
    display_name = task.get("stored_name") or task.get("file_name") or "file"
    user_session = task.get("user_session") or ""
    source_path = Path(file_path) if file_path else None

    slice_bytes = int(task.get("split_part_bytes") or 0)
    db_total_parts = max(int(task.get("total_parts") or 1), 1)
    original_size = int(task.get("original_size") or 0)
    zip_enabled_flag = bool(task.get("zip_enabled"))
    safe_mode_flag = bool(task.get("safe_mode"))
    zip_password = str(task.get("zip_password") or "") if safe_mode_flag else ""
    split_enabled_flag = bool(task.get("split_enabled"))
    split_part_mb_cfg = int(task.get("split_part_mb") or db.DEFAULT_SPLIT_PART_MB)
    total_ul_duration = float(task.get("ul_duration") or 0.0)
    active_part = 0
    total_parts = db_total_parts
    parts_state = db.make_initial_parts_state(1)
    upload_timeout_sec = PART_UPLOAD_TIMEOUT_SEC
    force_split_enabled = True
    try:
        gs = db.get_global_settings()
        upload_timeout_sec = int(gs.get("upload_timeout_sec") or PART_UPLOAD_TIMEOUT_SEC)
        force_split_enabled = bool(gs.get("force_split_enabled", True))
    except Exception:
        pass
    avg_hist_speed = db.get_avg_upload_speed()

    try:
        if db.is_cancel_requested(task_id):
            db.mark_task_cancelled(task_id)
            _remove_file_quiet(source_path)
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    f"🛑 <b>آپلود لغو شد و فایل پاک شد</b>\n\n🔢 کد: <code>#{task_id}</code>",
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
            return

        if not _session_exists(user_session):
            db.mark_task_failed_final(task_id, "session_invalid", "Rubika session missing", stage="upload")
            db.clear_user_rubika_profile(int(task["user_id"]))
            _remove_file_quiet(source_path)
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    (
                        "🔐 <b>نشست روبیکا یافت نشد</b>\n\n"
                        f"🔢 کد: <code>#{task_id}</code>\n"
                        "فایل ذخیره‌شده هم پاک شد. از «➕ ثبت اکانت روبیکا» دوباره وارد شوید."
                    ),
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
            return

        if not source_path or not source_path.exists():
            db.mark_task_failed_final(task_id, "file_missing", "Local file missing on server", stage="upload")
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    (
                        "🗑 <b>فایل روی سرور پیدا نشد</b>\n\n"
                        f"🔢 کد: <code>#{task_id}</code>\n"
                        "لطفاً دوباره فایل را بفرستید."
                    ),
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
            return

        file_size = source_path.stat().st_size
        max_safe_slice = max(db.MAX_SPLIT_PART_BYTES - db.ZIP_WRAPPER_OVERHEAD_BYTES, 1024 * 1024)
        if slice_bytes > max_safe_slice:
            slice_bytes = max_safe_slice

        if slice_bytes <= 0 and ((force_split_enabled and file_size > db.AUTO_SPLIT_THRESHOLD_BYTES) or split_enabled_flag):
            calc_slice, calc_parts, _ = db.compute_split_plan(
                file_size, split_enabled_flag, split_part_mb_cfg, force_split=force_split_enabled
            )
            if calc_slice > 0 and calc_parts > 1:
                slice_bytes = calc_slice

        if slice_bytes <= 0 and db_total_parts > 1 and file_size > 0:
            slice_bytes = min(max((file_size + db_total_parts - 1) // db_total_parts, 1), max_safe_slice)

        if slice_bytes > 0 and file_size > slice_bytes:
            total_parts = (file_size + slice_bytes - 1) // slice_bytes
        else:
            slice_bytes = 0
            total_parts = 1

        parts_state = db.parse_parts_state(
            task.get("parts_state_json"),
            total_parts,
            int(task.get("uploaded_parts") or 0),
        )
        for k, v in list(parts_state.items()):
            if v == "failed":
                parts_state[k] = "pending"

        if slice_bytes != int(task.get("split_part_bytes") or 0) or total_parts != db_total_parts:
            db.update_task_split_plan(task_id, slice_bytes, total_parts, parts_state)

        stem = Path(display_name).stem
        done_cnt, _, pending_cnt = db.count_parts_state(parts_state, total_parts)
        print(
            f"[Task #{task_id}] Plan | file={display_name} | size={db.format_size(file_size)} | "
            f"split_flag={split_enabled_flag} | part_mb={split_part_mb_cfg} | "
            f"slice_bytes={slice_bytes} | db_total_parts={db_total_parts} | "
            f"total_parts={total_parts} | state={parts_state}",
            flush=True,
        )

        uploaded_names: List[str] = []
        uploaded_this_run = 0
        last_uploaded_part = 0

        while True:
            part_idx = db.first_unfinished_part(parts_state, total_parts)
            if part_idx == 0:
                break
            if _shutdown:
                raise _WorkerShutdown()
            if db.is_cancel_requested(task_id):
                raise _UploadCancelled()

            if uploaded_this_run > 0:
                print(
                    f"[Task #{task_id}] Waiting {INTER_PART_DELAY_SEC}s before part {part_idx}/{total_parts}...",
                    flush=True,
                )
                if chat_id and status_msg_id:
                    done_prev, _, _ = db.count_parts_state(parts_state, total_parts)
                    _tg_api_edit(
                        chat_id,
                        status_msg_id,
                        (
                            f"✅ <b>پارت {db.fa_num(last_uploaded_part or (part_idx - 1))} از {db.fa_num(total_parts)} آپلود شد</b>\n\n"
                            f"• کد: <code>#{task_id}</code>\n"
                            f"• فایل: <code>{db.escape_html(display_name)}</code>\n"
                            f"• وضعیت: {db.format_parts_strip(parts_state, total_parts)}\n\n"
                            f"⏳ در حال آماده‌سازی پارت {db.fa_num(part_idx)} از {db.fa_num(total_parts)}..."
                        ),
                        reply_markup=_inline_cancel_markup(task_id),
                    )
                _sleep_cancellable(task_id, INTER_PART_DELAY_SEC)

            active_part = part_idx
            db.update_task_parts_state(task_id, parts_state, total_parts, part_idx, total_ul_duration)

            temp_part_zip: Optional[Path] = None
            try:
                if total_parts == 1:
                    upload_path = source_path
                    part_display_name = display_name
                    part_size = file_size
                    part_caption = base_caption
                else:
                    part_display_name = f"{stem}_P{part_idx}.zip"
                    inner_name = f"{display_name}.{part_idx:03d}"
                    temp_part_zip = PARTS_DIR / part_display_name
                    part_size = _build_part_zip(
                        source_path=source_path,
                        part_zip_path=temp_part_zip,
                        inner_member_name=inner_name,
                        part_index=part_idx,
                        slice_bytes=slice_bytes,
                        total_size=file_size,
                        zip_password=zip_password,
                    )
                    upload_path = temp_part_zip
                    cap_head = f"پارت {db.fa_num(part_idx)} از {db.fa_num(total_parts)}"
                    part_caption = f"{cap_head}\n{base_caption}" if (part_idx == 1 and base_caption) else cap_head
                    print(
                        f"[Task #{task_id}] Built P{part_idx}/{total_parts}: "
                        f"{part_display_name} ({db.format_size(part_size)})",
                        flush=True,
                    )

                rem_parts = max(total_parts - db.count_parts_state(parts_state, total_parts)[0], 1)
                rem_bytes = max(
                    sum(
                        min(slice_bytes, max(file_size - (i - 1) * slice_bytes, 0))
                        for i in range(1, total_parts + 1)
                        if parts_state.get(str(i), "pending") != "done"
                    )
                    if (total_parts > 1 and slice_bytes > 0)
                    else file_size,
                    0,
                )
                eta_total = db.estimate_upload_seconds(
                    rem_bytes, rem_parts, avg_hist_speed, inter_part_delay_sec=INTER_PART_DELAY_SEC
                )
                min_total_sec = (
                    eta_total
                    if eta_total > 0
                    else (rem_parts * 10.0) + (max(rem_parts - 1, 0) * INTER_PART_DELAY_SEC)
                )
                max_per_part = (AUTO_PART_RETRIES + 1) * upload_timeout_sec + AUTO_PART_RETRIES * AUTO_RETRY_COOLDOWN_SEC
                max_total_sec = (rem_parts * max_per_part) + (max(rem_parts - 1, 0) * INTER_PART_DELAY_SEC)

                if chat_id and status_msg_id:
                    _tg_api_edit(
                        chat_id,
                        status_msg_id,
                        _format_upload_text(
                            task_id, part_display_name, part_idx, total_parts,
                            part_size, file_size, parts_state, 0.0,
                            original_size=original_size, zip_enabled=zip_enabled_flag,
                            timeout_sec=upload_timeout_sec, eta_sec=eta_total,
                            min_total_sec=min_total_sec, max_total_sec=max_total_sec,
                        ),
                        reply_markup=_inline_cancel_markup(task_id),
                    )

                part_seconds = _send_one_part_with_timeout(
                    task_id=task_id,
                    upload_path=str(upload_path),
                    caption=part_caption,
                    session_name=user_session,
                    chat_id=chat_id,
                    status_msg_id=status_msg_id,
                    display_name=part_display_name,
                    part_index=part_idx,
                    total_parts=total_parts,
                    part_size=part_size,
                    total_size=file_size,
                    parts_state=parts_state,
                    original_size=original_size,
                    zip_enabled=zip_enabled_flag,
                    timeout_sec=upload_timeout_sec,
                    eta_total_sec=eta_total,
                    min_total_sec=min_total_sec,
                    max_total_sec=max_total_sec,
                )

                task["auto_retries"] = 0
                total_ul_duration += part_seconds
                parts_state[str(part_idx)] = "done"
                last_uploaded_part = part_idx
                uploaded_this_run += 1
                uploaded_names.append(part_display_name)
                db.update_task_parts_state(task_id, parts_state, total_parts, part_idx, total_ul_duration)
                done_now, _, pend_now = db.count_parts_state(parts_state, total_parts)
                print(
                    f"[Task #{task_id}] P{part_idx}/{total_parts} ({part_display_name}) OK in {part_seconds:.1f}s "
                    f"| done={done_now} pending={pend_now}",
                    flush=True,
                )

                if pend_now > 0 and db.has_other_queued_tasks(task_id):
                    yielded = db.yield_task_to_queue(task_id, parts_state, total_parts, total_ul_duration)
                    if yielded:
                        print(
                            f"[Task #{task_id}] Yielding back to queue after P{part_idx}/{total_parts} for fair interleaving.",
                            flush=True,
                        )
                        if chat_id and status_msg_id:
                            _tg_api_edit(
                                chat_id,
                                status_msg_id,
                                (
                                    f"📬 <b>در صف آپلود (نوبت بعدی)</b>\n\n"
                                    f"• کد: <code>#{task_id}</code>\n"
                                    f"• فایل: <code>{db.escape_html(display_name)}</code>\n"
                                    f"• وضعیت: {db.format_parts_strip(parts_state, total_parts)}"
                                ),
                                reply_markup=_inline_cancel_markup(task_id),
                            )
                        return
                    raise _UploadCancelled()
            finally:
                if temp_part_zip is not None:
                    _remove_file_quiet(temp_part_zip)

        done_cnt, failed_cnt, pending_cnt = db.count_parts_state(parts_state, total_parts)
        all_done = all(parts_state.get(str(i)) == "done" for i in range(1, total_parts + 1))
        if not all_done or done_cnt != total_parts or failed_cnt > 0 or pending_cnt > 0:
            raise RuntimeError(
                f"Upload loop ended prematurely (done={done_cnt}, failed={failed_cnt}, pending={pending_cnt}, total={total_parts})."
            )

        marked_done = db.mark_task_done(task_id, total_ul_duration, total_parts, parts_state)
        _remove_file_quiet(source_path)
        if not marked_done:
            db.mark_task_cancelled(task_id)
            print(f"[Task #{task_id}] Upload finished after cancel/replace; marked cancelled.", flush=True)
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    (
                        "🛑 <b>آپلود لغو شد و فایل پاک شد</b>\n\n"
                        f"🔢 کد: <code>#{task_id}</code>\n"
                        f"📄 فایل: <code>{db.escape_html(display_name)}</code>"
                    ),
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
            return
        avg_spd = file_size / total_ul_duration if total_ul_duration > 0 else 0.0
        print(
            f"[Task #{task_id}] Completed ALL {total_parts} part(s) in {total_ul_duration:.1f}s "
            f"({db.format_speed(avg_spd)}) | files={uploaded_names}",
            flush=True,
        )

        if chat_id:
            parts_line = f"\n• پارت‌ها: {db.fa_num(done_cnt)} از {db.fa_num(total_parts)}" if total_parts > 1 else ""
            size_line = db.format_size_with_compression(file_size, original_size, zip_enabled_flag)
            compressed_note = (
                "\n\nپس از فشرده‌سازی زیر 99MB شد و یک‌جا ارسال گردید."
                if (
                    total_parts == 1
                    and zip_enabled_flag
                    and original_size > db.AUTO_SPLIT_THRESHOLD_BYTES
                    and file_size < original_size
                )
                else ""
            )
            password_line = (
                f"\n\n• رمز فایل فشرده: <code>{db.escape_html(zip_password)}</code>"
                if (safe_mode_flag and zip_password)
                else ""
            )
            done_text = (
                "🎉 <b>آپلود به اتمام رسید</b>\n\n"
                f"• کد: <code>#{task_id}</code>\n"
                f"• فایل: <code>{db.escape_html(display_name)}</code>\n"
                f"• حجم: {size_line}{parts_line}\n\n"
                f"• زمان: {db.format_duration_fa(total_ul_duration)}\n"
                f"• سرعت میانگین: {db.format_speed(avg_spd)}{password_line}{compressed_note}"
            )
            if status_msg_id:
                _tg_api_delete(chat_id, status_msg_id)
            _tg_api_send(
                chat_id,
                done_text,
                reply_to_message_id=int(task.get("original_msg_id") or 0) or None,
            )

    except _WorkerShutdown:
        print(f"[Task #{task_id}] Interrupted by shutdown; parts state preserved.", flush=True)

    except _UploadCancelled:
        print(f"[Task #{task_id}] Cancelled by user/admin.", flush=True)
        db.mark_task_cancelled(task_id)
        _remove_file_quiet(source_path)
        if chat_id and status_msg_id:
            _tg_api_edit(
                chat_id,
                status_msg_id,
                (
                    "🛑 <b>آپلود لغو شد و فایل پاک شد</b>\n\n"
                    f"🔢 کد: <code>#{task_id}</code>\n"
                    f"📄 فایل: <code>{db.escape_html(display_name)}</code>"
                ),
                reply_markup=_empty_inline_markup(),
                important=True,
            )

    except Exception as e:
        error_str = str(e) or "unknown error"
        if db.is_cancel_requested(task_id):
            db.mark_task_cancelled(task_id)
            _remove_file_quiet(source_path)
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    f"🛑 <b>آپلود لغو شد و فایل پاک شد</b>\n\n🔢 کد: <code>#{task_id}</code>",
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
            return

        code, reason_fa, is_retryable = _classify_error(error_str, timeout_sec=upload_timeout_sec)
        failed_part = active_part or db.first_unfinished_part(parts_state, total_parts) or 1
        print(
            f"[Task #{task_id}] FAILED at P{failed_part}/{total_parts} ({code}): {error_str}",
            flush=True,
        )

        if code == "session_invalid":
            _remove_session_files(user_session)
            db.clear_user_rubika_profile(int(task["user_id"]))
            _remove_file_quiet(source_path)
            db.mark_task_failed_final(task_id, code, error_str, stage="upload")
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    f"🔐 <b>آپلود متوقف شد</b>\n\n🔢 کد: <code>#{task_id}</code>\n{reason_fa}",
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
        elif not is_retryable or not source_path or not source_path.exists():
            _remove_file_quiet(source_path)
            db.mark_task_failed_final(task_id, code, error_str, stage="upload")
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    f"❌ <b>آپلود انجام نشد</b>\n\n🔢 کد: <code>#{task_id}</code>\n{reason_fa}",
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
        else:
            prev_retries = int(task.get("auto_retries") or 0)
            if prev_retries < AUTO_PART_RETRIES and code in ("timeout", "network_error", "server_error", "rate_limit", "unknown"):
                next_retries = prev_retries + 1
                if code == "rate_limit":
                    backoff_sec = min(180.0 + prev_retries * 120.0, 600.0)
                    db.set_global_upload_cooldown(backoff_sec)
                    print(
                        f"[Worker] Global Rubika rate-limit cooldown set for {backoff_sec:.0f}s",
                        flush=True,
                    )
                else:
                    backoff_sec = min(5.0 + prev_retries * 3.0, 25.0)
                requeued = db.requeue_task_for_retry(
                    task_id=task_id,
                    parts_state=parts_state,
                    total_parts=total_parts,
                    ul_duration=total_ul_duration,
                    auto_retries=next_retries,
                    backoff_sec=backoff_sec,
                    error_code=code,
                    error_text=error_str,
                )
                if requeued:
                    print(
                        f"[Task #{task_id}] P{failed_part}/{total_parts} ({code}) requeued "
                        f"for auto-retry {next_retries}/{AUTO_PART_RETRIES} in {backoff_sec:.0f}s",
                        flush=True,
                    )
                    if chat_id and status_msg_id:
                        if code == "rate_limit":
                            wait_min = max(int(round(backoff_sec / 60.0)), 1)
                            retry_msg = (
                                f"⏳ <b>در انتظار ادامه‌ی خودکار آپلود</b>\n\n"
                                f"• کد: <code>#{task_id}</code>\n"
                                f"• فایل: <code>{db.escape_html(display_name)}</code>\n"
                                f"روبیکا موقتاً درخواست‌ها را محدود کرده؛ حدود {db.fa_num(wait_min)} دقیقه دیگر به‌صورت خودکار دوباره ادامه پیدا می‌کند."
                            )
                        else:
                            retry_msg = (
                                f"📬 <b>در صف تلاش مجدد</b>\n\n"
                                f"• کد: <code>#{task_id}</code>\n"
                                f"• فایل: <code>{db.escape_html(display_name)}</code>\n"
                                "آپلود موقتاً با اختلال روبه‌رو شد و به‌صورت خودکار دوباره در صف بررسی می‌شود."
                            )
                        _tg_api_edit(
                            chat_id,
                            status_msg_id,
                            retry_msg,
                            reply_markup=_inline_cancel_markup(task_id),
                        )
                    return

            parts_state[str(failed_part)] = "failed"
            done_cnt, failed_cnt, pending_cnt = db.count_parts_state(parts_state, total_parts)
            updated_retryable = db.mark_task_failed_retryable(
                task_id=task_id,
                error_code=code,
                error_text=error_str,
                parts_state=parts_state,
                total_parts=total_parts,
                failed_part=failed_part,
                ul_duration=total_ul_duration,
            )
            if not updated_retryable:
                _remove_file_quiet(source_path)
                if chat_id and status_msg_id:
                    _tg_api_edit(
                        chat_id,
                        status_msg_id,
                        f"🛑 <b>آپلود لغو شد و فایل پاک شد</b>\n\n🔢 کد: <code>#{task_id}</code>",
                        reply_markup=_empty_inline_markup(),
                        important=True,
                    )
                return

            icon = "⏱" if code == "timeout" else "⚠️"
            title = (
                f"آپلود پارت {db.fa_num(failed_part)} از {db.fa_num(total_parts)} انجام نشد"
                if total_parts > 1
                else "آپلود فایل انجام نشد"
            )
            parts_summary = ""
            if total_parts > 1:
                parts_summary = (
                    f"\n\n📊 {db.format_parts_strip(parts_state, total_parts)}\n"
                    f"✅ موفق: {db.fa_num(done_cnt)} | ❌ ناموفق: {db.fa_num(failed_cnt)} | ⏳ مانده: {db.fa_num(pending_cnt)}\n"
                    f"بقیه‌ی پارت‌ها نگه داشته شدند و پس از ارسال P{failed_part}، بقیه خودکار آپلود می‌شوند."
                )

            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    (
                        f"{icon} <b>{title}</b>\n\n"
                        f"🔢 کد: <code>#{task_id}</code>\n"
                        f"📄 فایل: <code>{db.escape_html(display_name)}</code>\n"
                        f"{reason_fa}{parts_summary}"
                    ),
                    reply_markup=_inline_retry_markup(task_id, failed_part, total_parts),
                    important=True,
                )

        if ADMIN_USER_ID:
            _tg_api_send(
                ADMIN_USER_ID,
                (
                    "⚠️ <b>خطای آپلود</b>\n"
                    f"کد: <code>#{task_id}</code> | پارت: P{failed_part}/{total_parts}\n"
                    f"نوع: <code>{db.escape_html(code)}</code>\n"
                    f"فایل: <code>{db.escape_html(display_name)}</code>\n"
                    f"جزئیات: <code>{db.escape_html(error_str[:500])}</code>"
                ),
            )


def _cleanup_temp_parts() -> None:
    if not PARTS_DIR.exists():
        return
    for p in PARTS_DIR.iterdir():
        try:
            if p.is_file():
                p.unlink()
        except Exception:
            pass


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
                    "❌ <b>آپلود به دلیل ری‌استارت سرویس متوقف شد</b>\n\n"
                    f"🔢 کد: <code>#{t['id']}</code>\n"
                    "فایل موقت پیدا نشد. لطفاً دوباره بفرستید."
                ),
                reply_markup=_empty_inline_markup(),
                important=True,
            )

    print("[Worker] Rubika worker ready (FIFO, sequential P1/P2 parts, 60s timeout).", flush=True)
    try:
        while not _shutdown:
            task = db.claim_next_upload()
            if not task:
                time.sleep(0.4)
                continue
            try:
                process_task(task)
            except Exception as e:
                print(f"[Worker] Unexpected error on task #{task.get('id')}: {e}", flush=True)
                if ADMIN_USER_ID:
                    try:
                        _tg_api_send(
                            ADMIN_USER_ID,
                            (
                                "⚠️ <b>خطای غیرمنتظره در Worker</b>\n"
                                f"کد: <code>#{task.get('id')}</code>\n"
                                f"خطا: <code>{db.escape_html(str(e)[:500])}</code>"
                            ),
                        )
                    except Exception:
                        pass
    finally:
        _cleanup_temp_parts()
        print("[Worker] Stopped.", flush=True)


if __name__ == "__main__":
    worker_loop()