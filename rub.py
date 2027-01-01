# rub.py
"""
Rubika upload worker:
- Strictly FIFO queue powered by queue_db.py (SQLite WAL).
- Saved Messages ("me") only.
- Uploads valid .zip files; multi-part archives wrap each slice as <stem>_partXofN.zip
  containing <stem>.zip.00X so Rubika always sees MIME=zip and part numbers are clear.
- Hard 60-second timeout per single file or part.
- Per-part persistent state: if part K fails, completed parts stay done and remaining parts
  stay pending; retrying resumes at part K and continues through all remaining parts.
- English-only logs/comments/errors; clean Persian Telegram messages with purposeful emojis
  and Latin units/digits (MB, KB, GB, MB/s, s, m, h).
"""
import asyncio
import json
import logging
import multiprocessing
import os
import signal
import time
import types
import zipfile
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
PART_UPLOAD_TIMEOUT_SEC = 60     # strict 1-minute timeout per file or part
MAX_UPLOAD_RESETS = 1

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


# ─── Session helpers ─────────────────────────────────────────────────────────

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
    """Returns (error_code, short_persian_reason, is_retryable)."""
    low = (error_str or "").lower()

    if any(k in low for k in ("not_registered", "invalid_auth", "unregistered", "authkey", "no session")):
        return (
            "session_invalid",
            "نشست روبیکا دیگر معتبر نیست. فایل ذخیره‌شده هم پاک شد؛ دوباره وارد اکانت شوید.",
            False,
        )

    if "timeout" in low or "timed out" in low:
        return (
            "timeout",
            f"آپلود بیش از {PART_UPLOAD_TIMEOUT_SEC}s طول کشید و متوقف شد.",
            True,
        )

    if any(k in low for k in ("too_requests", "flood", "rate limit")):
        return (
            "rate_limit",
            "روبیکا موقتاً درخواست‌ها را محدود کرده است. کمی بعد دوباره تلاش کنید.",
            True,
        )

    if any(k in low for k in ("error_try_again", "server_error", "502", "503", "504", "bad gateway", "text/html")):
        return (
            "server_error",
            "سرور روبیکا خطای موقت داد و پاسخ درست برنگرداند.",
            True,
        )

    if any(k in low for k in ("connection", "clientconnector", "network", "dns", "reset by peer", "eof")):
        return (
            "network_error",
            "ارتباط با سرور روبیکا قطع شد.",
            True,
        )

    if any(k in low for k in ("file too large", "size_limit", "too_big")):
        return (
            "size_limit",
            "روبیکا این حجم را قبول نکرد. در تنظیمات اندازه‌ی پارت‌ها را کوچک‌تر کنید.",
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


# ─── Bot API HTTP helpers ────────────────────────────────────────────────────

def _inline_cancel_markup(task_id: int) -> dict:
    return {
        "inline_keyboard": [
            [{"text": "🛑 لغو آپلود", "callback_data": f"cancel_task:{task_id}", "style": "danger"}]
        ]
    }


def _inline_retry_markup(task_id: int, failed_part: int, total_parts: int) -> dict:
    retry_label = f"🔁 تلاش مجدد پارت {failed_part}" if total_parts > 1 else "🔁 تلاش مجدد"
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


# ─── Rubpy upload patch (rubpy==7.3.5, tuned for 60s timeout) ───────────────

def _patch_rubpy_upload(rub_client) -> None:
    async def _patched_upload_file(
        self,
        file,
        mime=None,
        file_name=None,
        chunk=2 * 1024 * 1024,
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

        mime = mime or (file_name.rsplit(".", 1)[-1] if "." in file_name else "zip")
        log = logging.getLogger("rubpy")

        result = await self.client.request_send_file(file_name, file_size, mime)
        file_id = result.id
        dc_id = result.dc_id
        upload_url = result.upload_url
        access_hash_send = result.access_hash_send
        total_parts = max((file_size + chunk - 1) // chunk, 1)

        index = 0
        resets = 0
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
                        timeout=aiohttp.ClientTimeout(total=20),
                    ) as response:
                        upload_result = await response.json(content_type=None)
                        break
                except Exception as e:
                    log.warning(
                        f"Chunk {index + 1}/{total_parts} error (attempt {attempt + 1}/{max_retries}): {e}"
                    )
                    if attempt < max_retries - 1:
                        await asyncio.sleep(backoff)
                    else:
                        raise

            if upload_result and upload_result.get("status") == "ERROR_TRY_AGAIN":
                resets += 1
                print(
                    f"[Upload] ERROR_TRY_AGAIN at chunk {index + 1}/{total_parts} (reset {resets}/{MAX_UPLOAD_RESETS})",
                    flush=True,
                )
                if resets > MAX_UPLOAD_RESETS:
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
    if not _session_exists(session_name):
        raise RuntimeError("No session found for user.")
    if not os.path.exists(file_path):
        raise RuntimeError("File not found.")

    cap = caption.strip() if caption else None
    file_size_mb = os.path.getsize(file_path) / (1024 * 1024)

    rub = RubikaClient(name=session_name, timeout=25)
    try:
        rub.start()
        _patch_rubpy_upload(rub)
        print(
            f"[Upload] Sending {os.path.basename(file_path)} | size={file_size_mb:.2f} MB | hard_timeout={PART_UPLOAD_TIMEOUT_SEC}s",
            flush=True,
        )
        t_upload = time.time()
        result = rub.send_document("me", file_path, caption=cap)
        elapsed = max(time.time() - t_upload, 0.1)
        if result is None:
            raise RuntimeError("send_document returned None")
        return elapsed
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


# ─── Streaming ZIP part wrapper ──────────────────────────────────────────────

def _build_part_zip(
    source_zip: Path,
    part_zip_path: Path,
    inner_member_name: str,
    part_index: int,
    slice_bytes: int,
    total_size: int,
) -> int:
    """
    Streams slice [ (part_index-1)*slice_bytes : part_index*slice_bytes ] from source_zip
    into a valid stored .zip file so Rubika always accepts it (MIME=zip) and the filename
    clearly indicates the partition number.
    """
    start = (part_index - 1) * slice_bytes
    remaining = min(slice_bytes, max(total_size - start, 0))
    part_zip_path.parent.mkdir(parents=True, exist_ok=True)
    if part_zip_path.exists():
        part_zip_path.unlink(missing_ok=True)

    with open(source_zip, "rb") as src, zipfile.ZipFile(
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

    return part_zip_path.stat().st_size


# ─── Message formatting (tasteful emojis, Latin units/digits) ───────────────

def _format_upload_text(
    task_id: int,
    display_name: str,
    part_index: int,
    total_parts: int,
    part_size: int,
    total_size: int,
    done_cnt: int,
    elapsed_sec: float,
) -> str:
    lines = [
        "☁️ <b>در حال آپلود به روبیکا</b>",
        "",
        f"🔢 کد: <code>#{task_id}</code>",
        f"📄 فایل: <code>{db.escape_html(display_name)}</code>",
    ]
    if total_parts > 1:
        lines.append(f"🧩 پارت: {part_index}/{total_parts} ({db.format_size(part_size)} از {db.format_size(total_size)})")
        if done_cnt > 0:
            lines.append(f"✅ ارسال‌شده: {done_cnt}/{total_parts}")
    else:
        lines.append(f"📏 حجم: {db.format_size(total_size)}")
    lines.append(f"⏱ زمان: {db.format_duration(elapsed_sec)} / {PART_UPLOAD_TIMEOUT_SEC}s")
    return "\n".join(lines)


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
    done_cnt: int,
) -> float:
    """Runs upload in a killable subprocess with a strict 60s timeout."""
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
            if elapsed >= PART_UPLOAD_TIMEOUT_SEC:
                p.kill()
                p.join(5)
                raise _UploadTimeout(f"Upload timeout exceeded ({PART_UPLOAD_TIMEOUT_SEC}s).")

            if chat_id and status_msg_id and (time.time() - last_edit_time >= 2.0):
                text = _format_upload_text(
                    task_id, display_name, part_index, total_parts,
                    part_size, total_size, done_cnt, elapsed,
                )
                _tg_api_edit(chat_id, status_msg_id, text, reply_markup=_inline_cancel_markup(task_id))
                last_edit_time = time.time()
    finally:
        parent_conn.close()
        if p.is_alive():
            p.kill()
            p.join(5)


def _remove_file_quiet(path: Optional[Path]) -> None:
    if not path:
        return
    try:
        if path.exists():
            path.unlink()
            print(f"[Worker] Deleted file: {path.name}", flush=True)
    except Exception as e:
        print(f"[Worker] Failed to delete {path}: {e}", flush=True)


# ─── Task processor ──────────────────────────────────────────────────────────

def process_task(task: Dict[str, Any]) -> None:
    task_id = int(task["id"])
    chat_id = int(task.get("chat_id") or 0)
    status_msg_id = int(task.get("status_msg_id") or 0)
    file_path = task.get("file_path") or ""
    base_caption = task.get("caption") or ""
    display_name = task.get("stored_name") or task.get("file_name") or "file.zip"
    user_session = task.get("user_session") or ""
    source_path = Path(file_path) if file_path else None

    slice_bytes = int(task.get("split_part_bytes") or 0)
    total_parts = max(int(task.get("total_parts") or 1), 1)
    total_ul_duration = float(task.get("ul_duration") or 0.0)
    parts_state = db.parse_parts_state(
        task.get("parts_state_json"),
        total_parts,
        int(task.get("uploaded_parts") or 0),
    )
    active_part = 0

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
            _remove_file_quiet(source_path)
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    (
                        "🔐 <b>نشست روبیکا یافت نشد</b>\n\n"
                        f"🔢 کد: <code>#{task_id}</code>\n"
                        "فایل ذخیره‌شده هم پاک شد. از «مدیریت اکانت» دوباره وارد شوید."
                    ),
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
            return

        if not source_path or not source_path.exists():
            db.mark_task_failed_final(task_id, "file_missing", "Local archive missing on server", stage="upload")
            if chat_id and status_msg_id:
                _tg_api_edit(
                    chat_id,
                    status_msg_id,
                    (
                        "🗑️ <b>فایل روی سرور پیدا نشد</b>\n\n"
                        f"🔢 کد: <code>#{task_id}</code>\n"
                        "لطفاً دوباره فایل را بفرستید."
                    ),
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
            return

        file_size = source_path.stat().st_size
        # Re-verify split plan safely
        if slice_bytes <= 0 and file_size > db.AUTO_SPLIT_THRESHOLD_BYTES:
            slice_bytes = db.MAX_SPLIT_PART_BYTES - db.ZIP_WRAPPER_OVERHEAD_BYTES
        if slice_bytes > 0 and file_size > slice_bytes:
            total_parts = (file_size + slice_bytes - 1) // slice_bytes
        else:
            slice_bytes = 0
            total_parts = 1

        parts_state = db.parse_parts_state(
            json.dumps(parts_state), total_parts, int(task.get("uploaded_parts") or 0)
        )
        # Reset any previously failed markers to pending when starting this run
        for k, v in parts_state.items():
            if v == "failed":
                parts_state[k] = "pending"

        stem = Path(display_name).stem
        done_cnt, _, _ = db.count_parts_state(parts_state, total_parts)
        print(
            f"[Task #{task_id}] Start upload | size={db.format_size(file_size)} | "
            f"parts={total_parts} | already_done={done_cnt}",
            flush=True,
        )

        # Upload every non-done part in order
        for part_idx in range(1, total_parts + 1):
            if parts_state.get(str(part_idx)) == "done":
                continue
            if _shutdown:
                raise _WorkerShutdown()
            if db.is_cancel_requested(task_id):
                raise _UploadCancelled()

            active_part = part_idx
            done_cnt, _, _ = db.count_parts_state(parts_state, total_parts)
            db.update_task_parts_state(task_id, parts_state, total_parts, part_idx, total_ul_duration)

            temp_part_zip: Optional[Path] = None
            try:
                if total_parts == 1:
                    upload_path = source_path
                    part_display_name = display_name
                    part_size = file_size
                    part_caption = base_caption
                else:
                    part_display_name = f"{stem}_part{part_idx}of{total_parts}.zip"
                    inner_name = f"{stem}.zip.{part_idx:03d}"
                    temp_part_zip = PARTS_DIR / part_display_name
                    part_size = _build_part_zip(
                        source_zip=source_path,
                        part_zip_path=temp_part_zip,
                        inner_member_name=inner_name,
                        part_index=part_idx,
                        slice_bytes=slice_bytes,
                        total_size=file_size,
                    )
                    upload_path = temp_part_zip
                    cap_head = f"پارت {part_idx} از {total_parts} ({db.format_size(part_size)})"
                    part_caption = f"{cap_head}\n{base_caption}" if (part_idx == 1 and base_caption) else cap_head
                    print(
                        f"[Task #{task_id}] Built {part_display_name} ({db.format_size(part_size)})",
                        flush=True,
                    )

                if chat_id and status_msg_id:
                    _tg_api_edit(
                        chat_id,
                        status_msg_id,
                        _format_upload_text(
                            task_id, part_display_name, part_idx, total_parts,
                            part_size, file_size, done_cnt, 0.0,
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
                    done_cnt=done_cnt,
                )

                total_ul_duration += part_seconds
                parts_state[str(part_idx)] = "done"
                db.update_task_parts_state(task_id, parts_state, total_parts, part_idx, total_ul_duration)
                print(
                    f"[Task #{task_id}] Part {part_idx}/{total_parts} uploaded in {part_seconds:.1f}s",
                    flush=True,
                )
            finally:
                if temp_part_zip is not None:
                    _remove_file_quiet(temp_part_zip)

        # All parts succeeded
        db.mark_task_done(task_id, total_ul_duration, total_parts, parts_state)
        _remove_file_quiet(source_path)
        avg_spd = file_size / total_ul_duration if total_ul_duration > 0 else 0.0
        print(
            f"[Task #{task_id}] Done in {total_ul_duration:.1f}s ({db.format_speed(avg_spd)}, parts={total_parts})",
            flush=True,
        )

        if chat_id and status_msg_id:
            parts_line = f"\n🧩 تعداد پارت: {total_parts}" if total_parts > 1 else ""
            _tg_api_edit(
                chat_id,
                status_msg_id,
                (
                    "✅ <b>آپلود کامل شد</b>\n\n"
                    f"🔢 کد: <code>#{task_id}</code>\n"
                    f"📄 فایل: <code>{db.escape_html(display_name)}</code>\n"
                    f"📏 حجم: {db.format_size(file_size)}{parts_line}\n"
                    f"⏱ زمان آپلود: {db.format_duration(total_ul_duration)}\n"
                    f"⚡ سرعت میانگین: {db.format_speed(avg_spd)}"
                ),
                reply_markup=_empty_inline_markup(),
                important=True,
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
                    (
                        "🛑 <b>آپلود لغو شد و فایل پاک شد</b>\n\n"
                        f"🔢 کد: <code>#{task_id}</code>"
                    ),
                    reply_markup=_empty_inline_markup(),
                    important=True,
                )
            return

        code, reason_fa, is_retryable = _classify_error(error_str)
        failed_part = active_part or db.first_unfinished_part(parts_state, total_parts) or 1
        print(
            f"[Task #{task_id}] Failed at part {failed_part}/{total_parts} ({code}): {error_str}",
            flush=True,
        )

        if code == "session_invalid":
            _remove_session_files(user_session)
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
            # Mark only this part as failed; keep done and pending parts intact!
            parts_state[str(failed_part)] = "failed"
            done_cnt, failed_cnt, pending_cnt = db.count_parts_state(parts_state, total_parts)
            db.mark_task_failed_retryable(
                task_id=task_id,
                error_code=code,
                error_text=error_str,
                parts_state=parts_state,
                total_parts=total_parts,
                failed_part=failed_part,
                ul_duration=total_ul_duration,
            )

            icon = "⏱" if code == "timeout" else "⚠️"
            title = (
                f"آپلود پارت {failed_part} از {total_parts} انجام نشد"
                if total_parts > 1
                else "آپلود فایل انجام نشد"
            )
            parts_summary = ""
            if total_parts > 1:
                parts_summary = (
                    f"\n✅ موفق: {done_cnt} | ❌ ناموفق: {failed_cnt} | ⏳ مانده: {pending_cnt}\n"
                    f"بقیه‌ی پارت‌ها نگه داشته شدند؛ با تلاش مجدد از پارت {failed_part} ادامه می‌یابد."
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
                    f"کد: <code>#{task_id}</code> | پارت: <code>{failed_part}/{total_parts}</code>\n"
                    f"نوع: <code>{db.escape_html(code)}</code>\n"
                    f"فایل: <code>{db.escape_html(display_name)}</code>\n"
                    f"جزئیات: <code>{db.escape_html(error_str[:500])}</code>"
                ),
            )


# ─── Startup cleanup & main loop ─────────────────────────────────────────────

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

    print("[Worker] Rubika worker ready (SQLite FIFO, ZIP parts, 60s timeout).", flush=True)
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
    finally:
        _cleanup_temp_parts()
        print("[Worker] Stopped.", flush=True)


if __name__ == "__main__":
    worker_loop()