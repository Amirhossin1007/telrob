# queue_db.py
"""
Shared SQLite database layer for telebot.py and rub.py.
- WAL mode + BEGIN IMMEDIATE transactions (race-free across processes).
- One active/saved file slot per user (waiting_download / downloading / queued / uploading / failed_upload).
- Global FIFO upload queue with resumable split-part tracking.
- English-only logs/comments/errors; formatting helpers for Persian bot UI.
"""
import html
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "queue.db"

AUTO_SPLIT_THRESHOLD_BYTES = 99 * 1000 * 1000   # 99 MB (safe under Rubika's ~100 MB limit)
MAX_SPLIT_PART_BYTES = 95 * 1000 * 1000         # 95 MB
MIN_SPLIT_PART_MB = 20
MAX_SPLIT_PART_MB = 95
DEFAULT_SPLIT_PART_MB = 95

SLOT_STATUSES = (
    "waiting_download",
    "downloading",
    "queued",
    "uploading",
    "failed_upload",
)

_FA_DIGITS_TABLE = str.maketrans("0123456789", "۰۱۲۳۴۵۶۷۸۹")


# ─── Text & formatting helpers ───────────────────────────────────────────────

def escape_html(value: Any) -> str:
    if value is None:
        return ""
    return html.escape(str(value), quote=False)


def to_fa_digits(value: Any) -> str:
    return str(value).translate(_FA_DIGITS_TABLE)


def safe_filename(name: str) -> str:
    cleaned = (name or "file").replace("/", "_").replace("\\", "_").replace("\0", "").strip()
    return cleaned or "file"


def make_safe_stored_name(original_name: str, task_id: int) -> str:
    p = Path(safe_filename(original_name))
    suffix = p.suffix[:20]
    stem = p.stem[:130] or "file"
    return f"{stem}-{task_id}{suffix}"


def format_size(size_bytes: int) -> str:
    size_bytes = max(int(size_bytes or 0), 0)
    if size_bytes < 1024:
        return f"{size_bytes}B"
    if size_bytes < 1024 ** 2:
        return f"{size_bytes / 1024:.1f}KB"
    if size_bytes < 1024 ** 3:
        return f"{size_bytes / 1024 ** 2:.2f}MB"
    return f"{size_bytes / 1024 ** 3:.2f}GB"


def format_size_fa(size_bytes: int) -> str:
    size_bytes = max(int(size_bytes or 0), 0)
    if size_bytes < 1024:
        return f"{to_fa_digits(size_bytes)} بایت"
    if size_bytes < 1024 ** 2:
        return f"{to_fa_digits(f'{size_bytes / 1024:.1f}')} کیلوبایت"
    if size_bytes < 1024 ** 3:
        return f"{to_fa_digits(f'{size_bytes / 1024 ** 2:.1f}')} مگابایت"
    return f"{to_fa_digits(f'{size_bytes / 1024 ** 3:.2f}')} گیگابایت"


def format_speed(speed_bps: float) -> str:
    speed_bps = max(float(speed_bps or 0), 0.0)
    if speed_bps < 1024:
        return f"{speed_bps:.0f}B/s"
    if speed_bps < 1024 ** 2:
        return f"{speed_bps / 1024:.1f}KB/s"
    if speed_bps < 1024 ** 3:
        return f"{speed_bps / 1024 ** 2:.2f}MB/s"
    return f"{speed_bps / 1024 ** 3:.2f}GB/s"


def format_speed_fa(speed_bps: float) -> str:
    speed_bps = max(float(speed_bps or 0), 0.0)
    if speed_bps < 1024:
        return f"{to_fa_digits(f'{speed_bps:.0f}')} بایت بر ثانیه"
    if speed_bps < 1024 ** 2:
        return f"{to_fa_digits(f'{speed_bps / 1024:.1f}')} کیلوبایت بر ثانیه"
    if speed_bps < 1024 ** 3:
        return f"{to_fa_digits(f'{speed_bps / 1024 ** 2:.2f}')} مگابایت بر ثانیه"
    return f"{to_fa_digits(f'{speed_bps / 1024 ** 3:.2f}')} گیگابایت بر ثانیه"


def format_duration_persian(seconds: float) -> str:
    seconds = max(int(round(seconds or 0)), 1)
    if seconds < 60:
        return f"{to_fa_digits(seconds)} ثانیه"
    if seconds < 3600:
        m = seconds // 60
        s = seconds % 60
        if s > 0:
            return f"{to_fa_digits(m)} دقیقه و {to_fa_digits(s)} ثانیه"
        return f"{to_fa_digits(m)} دقیقه"
    h = seconds // 3600
    m = (seconds % 3600) // 60
    if m > 0:
        return f"{to_fa_digits(h)} ساعت و {to_fa_digits(m)} دقیقه"
    return f"{to_fa_digits(h)} ساعت"


def compute_split_plan(file_size: int, split_enabled: bool, split_part_mb: int) -> Tuple[int, int]:
    """
    Returns (part_bytes, total_parts).
    part_bytes == 0 means upload as a single unsplit file.
    Files strictly above 99 MB are ALWAYS split (capped at 95 MB per part).
    """
    file_size = max(int(file_size or 0), 0)
    clamped_mb = min(max(int(split_part_mb or DEFAULT_SPLIT_PART_MB), MIN_SPLIT_PART_MB), MAX_SPLIT_PART_MB)
    part_bytes = clamped_mb * 1000 * 1000

    if file_size > AUTO_SPLIT_THRESHOLD_BYTES:
        effective_part = min(part_bytes, MAX_SPLIT_PART_BYTES)
        total_parts = (file_size + effective_part - 1) // effective_part
        return effective_part, max(total_parts, 2)

    if split_enabled and file_size > part_bytes:
        total_parts = (file_size + part_bytes - 1) // part_bytes
        if total_parts > 1:
            return part_bytes, total_parts

    return 0, 1


# ─── Connection & transactions ───────────────────────────────────────────────

def _connect() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(DB_PATH), timeout=30.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=15000;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


@contextmanager
def _tx():
    conn = _connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        yield conn
        conn.execute("COMMIT")
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except Exception:
            pass
        raise
    finally:
        conn.close()


@contextmanager
def _ro():
    conn = _connect()
    try:
        yield conn
    finally:
        conn.close()


def _row_to_dict(row: Optional[sqlite3.Row]) -> Optional[Dict[str, Any]]:
    return dict(row) if row is not None else None


def _ensure_column(conn: sqlite3.Connection, table: str, column: str, definition: str) -> None:
    cols = {r["name"] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}
    if column not in cols:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")
        print(f"[DB] Added column {table}.{column}", flush=True)


# ─── Schema initialization & safe migration ──────────────────────────────────

def init_db() -> None:
    conn = _connect()
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id       INTEGER PRIMARY KEY,
                first_seen    REAL NOT NULL,
                last_seen     REAL NOT NULL,
                split_enabled INTEGER NOT NULL DEFAULT 0,
                split_part_mb INTEGER NOT NULL DEFAULT 95
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS tasks (
                id               INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id          INTEGER NOT NULL,
                chat_id          INTEGER NOT NULL,
                original_msg_id  INTEGER NOT NULL,
                status_msg_id    INTEGER,
                file_name        TEXT NOT NULL,
                stored_name      TEXT,
                file_path        TEXT,
                caption          TEXT NOT NULL DEFAULT '',
                file_type        TEXT NOT NULL DEFAULT 'document',
                file_size        INTEGER NOT NULL DEFAULT 0,
                rubika_target    TEXT NOT NULL DEFAULT 'me',
                target_display   TEXT NOT NULL DEFAULT 'Saved Messages',
                user_session     TEXT NOT NULL DEFAULT '',
                split_part_bytes INTEGER NOT NULL DEFAULT 0,
                total_parts      INTEGER NOT NULL DEFAULT 1,
                uploaded_parts   INTEGER NOT NULL DEFAULT 0,
                current_part     INTEGER NOT NULL DEFAULT 0,
                status           TEXT NOT NULL,
                cancel_requested INTEGER NOT NULL DEFAULT 0,
                delete_requested INTEGER NOT NULL DEFAULT 0,
                dl_duration      REAL NOT NULL DEFAULT 0,
                dl_speed         REAL NOT NULL DEFAULT 0,
                ul_duration      REAL NOT NULL DEFAULT 0,
                ul_speed         REAL NOT NULL DEFAULT 0,
                error_code       TEXT,
                error_stage      TEXT,
                error_text       TEXT,
                created_at       REAL NOT NULL,
                dl_started_at    REAL,
                queued_at        REAL,
                ul_started_at    REAL,
                finished_at      REAL
            )
        """)

        # Migrations for older queue.db installations
        _ensure_column(conn, "users", "split_enabled", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(conn, "users", "split_part_mb", "INTEGER NOT NULL DEFAULT 95")

        _ensure_column(conn, "tasks", "split_part_bytes", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(conn, "tasks", "total_parts", "INTEGER NOT NULL DEFAULT 1")
        _ensure_column(conn, "tasks", "uploaded_parts", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(conn, "tasks", "current_part", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(conn, "tasks", "delete_requested", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(conn, "tasks", "error_code", "TEXT")

        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_tasks_status_queued
            ON tasks(status, queued_at, id)
        """)
        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_tasks_user_status
            ON tasks(user_id, status, id)
        """)
    finally:
        conn.close()


# ─── Users & preferences ─────────────────────────────────────────────────────

def touch_user(user_id: int) -> None:
    now = time.time()
    with _tx() as conn:
        conn.execute(
            """
            INSERT INTO users(user_id, first_seen, last_seen)
            VALUES(?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET last_seen = excluded.last_seen
            """,
            (int(user_id), now, now),
        )


def get_user_settings(user_id: int) -> Dict[str, Any]:
    touch_user(user_id)
    with _ro() as conn:
        row = conn.execute(
            "SELECT split_enabled, split_part_mb FROM users WHERE user_id = ?",
            (int(user_id),),
        ).fetchone()
    if row is None:
        return {"split_enabled": False, "split_part_mb": DEFAULT_SPLIT_PART_MB}
    mb = min(max(int(row["split_part_mb"] or DEFAULT_SPLIT_PART_MB), MIN_SPLIT_PART_MB), MAX_SPLIT_PART_MB)
    return {"split_enabled": bool(row["split_enabled"]), "split_part_mb": mb}


def set_user_split_enabled(user_id: int, enabled: bool) -> None:
    now = time.time()
    with _tx() as conn:
        conn.execute(
            """
            INSERT INTO users(user_id, first_seen, last_seen, split_enabled)
            VALUES(?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                last_seen = excluded.last_seen,
                split_enabled = excluded.split_enabled
            """,
            (int(user_id), now, now, 1 if enabled else 0),
        )


def set_user_split_part_mb(user_id: int, part_mb: int) -> None:
    clamped = min(max(int(part_mb), MIN_SPLIT_PART_MB), MAX_SPLIT_PART_MB)
    now = time.time()
    with _tx() as conn:
        conn.execute(
            """
            INSERT INTO users(user_id, first_seen, last_seen, split_part_mb)
            VALUES(?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                last_seen = excluded.last_seen,
                split_part_mb = excluded.split_part_mb
            """,
            (int(user_id), now, now, clamped),
        )


# ─── Single-slot task management ─────────────────────────────────────────────

def get_user_slot_task(user_id: int) -> Optional[Dict[str, Any]]:
    placeholders = ",".join("?" for _ in SLOT_STATUSES)
    with _ro() as conn:
        row = conn.execute(
            f"""
            SELECT * FROM tasks
            WHERE user_id = ? AND status IN ({placeholders})
            ORDER BY id DESC
            LIMIT 1
            """,
            (int(user_id), *SLOT_STATUSES),
        ).fetchone()
        if row is None:
            return None
        d = dict(row)
        pos, total = _queue_position_on_conn(conn, d["id"])
        d["queue_pos"] = pos
        d["total_queued"] = total
        return d


def create_or_replace_task(
    user_id: int,
    chat_id: int,
    original_msg_id: int,
    file_name: str,
    caption: str,
    file_type: str,
    file_size: int,
    user_session: str,
    split_part_bytes: int,
    total_parts: int,
    status_msg_id: Optional[int] = None,
    replace_existing: bool = False,
) -> Tuple[Optional[int], Optional[Dict[str, Any]]]:
    """
    Atomically checks the user's single slot.
    - If slot is occupied and replace_existing is False: returns (None, existing_task).
    - If slot is occupied and replace_existing is True: marks old task cancelled/delete_requested
      and creates the new task; returns (new_task_id, old_task_before_cancel).
    - If slot is free: creates new task; returns (new_task_id, None).
    """
    now = time.time()
    clean_name = safe_filename(file_name)
    placeholders = ",".join("?" for _ in SLOT_STATUSES)

    with _tx() as conn:
        conn.execute(
            """
            INSERT INTO users(user_id, first_seen, last_seen)
            VALUES(?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET last_seen = excluded.last_seen
            """,
            (int(user_id), now, now),
        )

        old_row = conn.execute(
            f"""
            SELECT * FROM tasks
            WHERE user_id = ? AND status IN ({placeholders})
            ORDER BY id DESC
            LIMIT 1
            """,
            (int(user_id), *SLOT_STATUSES),
        ).fetchone()

        old_task: Optional[Dict[str, Any]] = None
        if old_row is not None:
            old_task = dict(old_row)
            if not replace_existing:
                return None, old_task

            if old_task["status"] in ("waiting_download", "queued", "failed_upload"):
                conn.execute(
                    """
                    UPDATE tasks
                    SET status = 'cancelled',
                        cancel_requested = 1,
                        delete_requested = 1,
                        finished_at = ?
                    WHERE id = ?
                    """,
                    (now, old_task["id"]),
                )
            else:
                # downloading or uploading: active worker stops and deletes its file
                conn.execute(
                    """
                    UPDATE tasks
                    SET cancel_requested = 1,
                        delete_requested = 1
                    WHERE id = ?
                    """,
                    (old_task["id"],),
                )

        cur = conn.execute(
            """
            INSERT INTO tasks(
                user_id, chat_id, original_msg_id, status_msg_id,
                file_name, caption, file_type, file_size,
                rubika_target, target_display, user_session,
                split_part_bytes, total_parts, uploaded_parts, current_part,
                status, created_at
            )
            VALUES(?, ?, ?, ?, ?, ?, ?, ?, 'me', 'Saved Messages', ?, ?, ?, 0, 0, 'waiting_download', ?)
            """,
            (
                int(user_id),
                int(chat_id),
                int(original_msg_id),
                int(status_msg_id) if status_msg_id else None,
                clean_name,
                caption or "",
                file_type or "document",
                int(file_size or 0),
                user_session or "",
                int(split_part_bytes or 0),
                max(int(total_parts or 1), 1),
                now,
            ),
        )
        return int(cur.lastrowid), old_task


def set_task_status_msg(task_id: int, status_msg_id: int) -> None:
    with _tx() as conn:
        conn.execute(
            "UPDATE tasks SET status_msg_id = ? WHERE id = ?",
            (int(status_msg_id), int(task_id)),
        )


def set_task_file(task_id: int, stored_name: str, file_path: str) -> None:
    with _tx() as conn:
        conn.execute(
            "UPDATE tasks SET stored_name = ?, file_path = ? WHERE id = ?",
            (stored_name, str(file_path), int(task_id)),
        )


# ─── Download lifecycle (1 per user, unlimited across users) ─────────────────

def claim_next_download_for_user(user_id: int) -> Optional[Dict[str, Any]]:
    now = time.time()
    with _tx() as conn:
        active = conn.execute(
            "SELECT id FROM tasks WHERE user_id = ? AND status = 'downloading' LIMIT 1",
            (int(user_id),),
        ).fetchone()
        if active is not None:
            return None

        while True:
            row = conn.execute(
                """
                SELECT * FROM tasks
                WHERE user_id = ? AND status = 'waiting_download'
                ORDER BY created_at ASC, id ASC
                LIMIT 1
                """,
                (int(user_id),),
            ).fetchone()
            if row is None:
                return None

            if row["cancel_requested"]:
                conn.execute(
                    "UPDATE tasks SET status = 'cancelled', finished_at = ? WHERE id = ?",
                    (now, row["id"]),
                )
                continue

            conn.execute(
                "UPDATE tasks SET status = 'downloading', dl_started_at = ? WHERE id = ?",
                (now, row["id"]),
            )
            updated = conn.execute("SELECT * FROM tasks WHERE id = ?", (row["id"],)).fetchone()
            return _row_to_dict(updated)


def mark_task_queued(
    task_id: int,
    file_path: str,
    file_size: int,
    dl_duration: float,
    dl_speed: float,
    split_part_bytes: int,
    total_parts: int,
) -> Optional[int]:
    now = time.time()
    with _tx() as conn:
        row = conn.execute(
            "SELECT status, cancel_requested FROM tasks WHERE id = ?",
            (int(task_id),),
        ).fetchone()
        if row is None:
            return None

        if row["cancel_requested"] or row["status"] == "cancelled":
            conn.execute(
                """
                UPDATE tasks
                SET status = 'cancelled', finished_at = ?,
                    file_size = ?, dl_duration = ?, dl_speed = ?
                WHERE id = ?
                """,
                (now, int(file_size), float(dl_duration), float(dl_speed), int(task_id)),
            )
            return None

        conn.execute(
            """
            UPDATE tasks
            SET status = 'queued',
                file_path = ?,
                file_size = ?,
                dl_duration = ?,
                dl_speed = ?,
                split_part_bytes = ?,
                total_parts = ?,
                uploaded_parts = 0,
                current_part = 0,
                error_code = NULL,
                error_stage = NULL,
                error_text = NULL,
                queued_at = ?
            WHERE id = ?
            """,
            (
                str(file_path),
                int(file_size),
                float(dl_duration),
                float(dl_speed),
                int(split_part_bytes or 0),
                max(int(total_parts or 1), 1),
                now,
                int(task_id),
            ),
        )
        pos, _ = _queue_position_on_conn(conn, task_id)
        return pos or 1


# ─── Upload lifecycle (strictly FIFO, resumable parts) ───────────────────────

def claim_next_upload() -> Optional[Dict[str, Any]]:
    now = time.time()
    with _tx() as conn:
        busy = conn.execute("SELECT id FROM tasks WHERE status = 'uploading' LIMIT 1").fetchone()
        if busy is not None:
            return None

        while True:
            row = conn.execute(
                """
                SELECT * FROM tasks
                WHERE status = 'queued'
                ORDER BY queued_at ASC, id ASC
                LIMIT 1
                """
            ).fetchone()
            if row is None:
                return None

            if row["cancel_requested"]:
                conn.execute(
                    "UPDATE tasks SET status = 'cancelled', finished_at = ? WHERE id = ?",
                    (now, row["id"]),
                )
                continue

            conn.execute(
                "UPDATE tasks SET status = 'uploading', ul_started_at = ? WHERE id = ?",
                (now, row["id"]),
            )
            updated = conn.execute("SELECT * FROM tasks WHERE id = ?", (row["id"],)).fetchone()
            return _row_to_dict(updated)


def set_task_part_progress(
    task_id: int,
    total_parts: int,
    uploaded_parts: int,
    current_part: int,
    ul_duration: Optional[float] = None,
) -> None:
    with _tx() as conn:
        if ul_duration is not None:
            conn.execute(
                """
                UPDATE tasks
                SET total_parts = ?, uploaded_parts = ?, current_part = ?, ul_duration = ?
                WHERE id = ?
                """,
                (int(total_parts), int(uploaded_parts), int(current_part), float(ul_duration), int(task_id)),
            )
        else:
            conn.execute(
                """
                UPDATE tasks
                SET total_parts = ?, uploaded_parts = ?, current_part = ?
                WHERE id = ?
                """,
                (int(total_parts), int(uploaded_parts), int(current_part), int(task_id)),
            )


def mark_task_done(task_id: int, ul_duration: float, ul_speed: float, total_parts: int) -> None:
    now = time.time()
    with _tx() as conn:
        conn.execute(
            """
            UPDATE tasks
            SET status = 'done',
                total_parts = ?,
                uploaded_parts = ?,
                current_part = ?,
                ul_duration = ?,
                ul_speed = ?,
                finished_at = ?,
                error_code = NULL,
                error_stage = NULL,
                error_text = NULL
            WHERE id = ?
            """,
            (int(total_parts), int(total_parts), int(total_parts), float(ul_duration), float(ul_speed), now, int(task_id)),
        )


def mark_task_failed_retryable(
    task_id: int,
    error_code: str,
    error_text: str,
    uploaded_parts: int,
    total_parts: int,
    ul_duration: float,
) -> None:
    """Marks upload as failed_upload while keeping the file on disk for retry."""
    now = time.time()
    with _tx() as conn:
        conn.execute(
            """
            UPDATE tasks
            SET status = 'failed_upload',
                error_code = ?,
                error_stage = 'upload',
                error_text = ?,
                uploaded_parts = ?,
                total_parts = ?,
                current_part = 0,
                ul_duration = ?,
                cancel_requested = 0,
                finished_at = ?
            WHERE id = ? AND delete_requested = 0
            """,
            (
                str(error_code or "unknown"),
                str(error_text or "")[:1000],
                int(uploaded_parts),
                int(total_parts),
                float(ul_duration),
                now,
                int(task_id),
            ),
        )


def mark_task_failed_final(
    task_id: int,
    error_code: str,
    error_text: str,
    stage: str = "download",
) -> None:
    """Terminal failure (file removed or unrecoverable error)."""
    now = time.time()
    with _tx() as conn:
        conn.execute(
            """
            UPDATE tasks
            SET status = 'failed_final',
                error_code = ?,
                error_stage = ?,
                error_text = ?,
                current_part = 0,
                finished_at = ?
            WHERE id = ?
            """,
            (str(error_code or "unknown"), stage, str(error_text or "")[:1000], now, int(task_id)),
        )


def mark_task_cancelled(task_id: int) -> None:
    now = time.time()
    with _tx() as conn:
        conn.execute(
            """
            UPDATE tasks
            SET status = 'cancelled',
                cancel_requested = 1,
                delete_requested = 1,
                current_part = 0,
                finished_at = ?
            WHERE id = ?
            """,
            (now, int(task_id)),
        )


# ─── Retry, cancel, delete, logout cleanup ───────────────────────────────────

def retry_failed_task(
    task_id: int,
    requester_id: int,
    is_admin: bool = False,
) -> Tuple[bool, str, Optional[Dict[str, Any]]]:
    """Moves a failed_upload task back into the FIFO upload queue, preserving uploaded_parts."""
    now = time.time()
    with _tx() as conn:
        row = conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone()
        if row is None:
            return False, "not_found", None
        if not is_admin and int(row["user_id"]) != int(requester_id):
            return False, "forbidden", dict(row)
        if row["status"] != "failed_upload":
            return False, "not_retryable", dict(row)
        conn.execute(
            """
            UPDATE tasks
            SET status = 'queued',
                cancel_requested = 0,
                delete_requested = 0,
                error_code = NULL,
                error_stage = NULL,
                error_text = NULL,
                queued_at = ?,
                finished_at = NULL
            WHERE id = ?
            """,
            (now, int(task_id)),
        )
        updated = dict(conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone())
        pos, total = _queue_position_on_conn(conn, task_id)
        updated["queue_pos"] = pos
        updated["total_queued"] = total
        return True, "requeued", updated


def request_cancel_or_delete(
    task_id: int,
    requester_id: int,
    is_admin: bool = False,
) -> Tuple[bool, str, Optional[Dict[str, Any]]]:
    """
    Returns (ok, code, task_dict):
      - 'not_found'
      - 'forbidden'
      - 'already_finished'
      - 'cancelled_now'    (was waiting_download, queued, or failed_upload -> marked cancelled immediately)
      - 'cancel_requested' (was downloading or uploading -> active worker stops and deletes file)
    """
    now = time.time()
    with _tx() as conn:
        row = conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone()
        if row is None:
            return False, "not_found", None
        if not is_admin and int(row["user_id"]) != int(requester_id):
            return False, "forbidden", dict(row)

        status = row["status"]
        if status not in SLOT_STATUSES:
            return False, "already_finished", dict(row)

        if status in ("waiting_download", "queued", "failed_upload"):
            conn.execute(
                """
                UPDATE tasks
                SET status = 'cancelled',
                    cancel_requested = 1,
                    delete_requested = 1,
                    current_part = 0,
                    finished_at = ?
                WHERE id = ?
                """,
                (now, int(task_id)),
            )
            updated = dict(conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone())
            updated["prev_status"] = status
            return True, "cancelled_now", updated

        conn.execute(
            "UPDATE tasks SET cancel_requested = 1, delete_requested = 1 WHERE id = ?",
            (int(task_id),),
        )
        updated = dict(conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone())
        updated["prev_status"] = status
        return True, "cancel_requested", updated


def cancel_user_tasks_on_logout(user_id: int) -> List[Dict[str, Any]]:
    """Cancels all active/saved tasks belonging to a user when their Rubika session is removed."""
    now = time.time()
    placeholders = ",".join("?" for _ in SLOT_STATUSES)
    affected: List[Dict[str, Any]] = []
    with _tx() as conn:
        rows = conn.execute(
            f"SELECT * FROM tasks WHERE user_id = ? AND status IN ({placeholders})",
            (int(user_id), *SLOT_STATUSES),
        ).fetchall()
        for r in rows:
            d = dict(r)
            d["prev_status"] = d["status"]
            if d["status"] in ("waiting_download", "queued", "failed_upload"):
                conn.execute(
                    """
                    UPDATE tasks
                    SET status = 'cancelled',
                        cancel_requested = 1,
                        delete_requested = 1,
                        error_code = 'session_removed',
                        error_stage = 'session',
                        error_text = 'Rubika session removed by user',
                        current_part = 0,
                        finished_at = ?
                    WHERE id = ?
                    """,
                    (now, d["id"]),
                )
            else:
                conn.execute(
                    """
                    UPDATE tasks
                    SET cancel_requested = 1,
                        delete_requested = 1,
                        error_code = 'session_removed'
                    WHERE id = ?
                    """,
                    (d["id"],),
                )
            affected.append(d)
    return affected


def is_cancel_requested(task_id: int) -> bool:
    with _ro() as conn:
        row = conn.execute(
            "SELECT cancel_requested, status FROM tasks WHERE id = ?",
            (int(task_id),),
        ).fetchone()
        if row is None:
            return True
        return bool(row["cancel_requested"]) or row["status"] == "cancelled"


# ─── Queries & recovery ──────────────────────────────────────────────────────

def _queue_position_on_conn(conn: sqlite3.Connection, task_id: int) -> Tuple[int, int]:
    target = conn.execute(
        "SELECT status, queued_at, id FROM tasks WHERE id = ?",
        (int(task_id),),
    ).fetchone()
    total_row = conn.execute(
        "SELECT COUNT(*) AS cnt FROM tasks WHERE status = 'queued'"
    ).fetchone()
    total = int(total_row["cnt"]) if total_row else 0
    if target is None or target["status"] != "queued":
        return 0, total
    pos_row = conn.execute(
        """
        SELECT COUNT(*) AS pos FROM tasks
        WHERE status = 'queued'
          AND (queued_at < ? OR (queued_at = ? AND id <= ?))
        """,
        (target["queued_at"], target["queued_at"], target["id"]),
    ).fetchone()
    return int(pos_row["pos"]) if pos_row else 1, total


def get_task(task_id: int) -> Optional[Dict[str, Any]]:
    with _ro() as conn:
        row = conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone()
        return _row_to_dict(row)


def get_queue_position(task_id: int) -> Tuple[int, int]:
    with _ro() as conn:
        return _queue_position_on_conn(conn, task_id)


def get_queued_tasks_with_positions() -> List[Dict[str, Any]]:
    with _ro() as conn:
        rows = conn.execute(
            """
            SELECT id, user_id, chat_id, status_msg_id, file_name, stored_name,
                   file_size, total_parts, uploaded_parts, queued_at, cancel_requested
            FROM tasks
            WHERE status = 'queued'
            ORDER BY queued_at ASC, id ASC
            """
        ).fetchall()
        total = len(rows)
        result = []
        for idx, r in enumerate(rows, start=1):
            d = dict(r)
            d["position"] = idx
            d["total_queued"] = total
            result.append(d)
        return result


def get_all_active_tasks() -> List[Dict[str, Any]]:
    placeholders = ",".join("?" for _ in SLOT_STATUSES)
    with _ro() as conn:
        rows = conn.execute(
            f"""
            SELECT * FROM tasks
            WHERE status IN ({placeholders})
            ORDER BY
                CASE status
                    WHEN 'uploading' THEN 1
                    WHEN 'queued' THEN 2
                    WHEN 'downloading' THEN 3
                    WHEN 'waiting_download' THEN 4
                    WHEN 'failed_upload' THEN 5
                    ELSE 6
                END,
                COALESCE(queued_at, created_at) ASC,
                id ASC
            """,
            SLOT_STATUSES,
        ).fetchall()
        tasks = [dict(r) for r in rows]
        pos_map = {t["id"]: t["position"] for t in get_queued_tasks_with_positions()}
        total_queued = len(pos_map)
        for t in tasks:
            t["queue_pos"] = pos_map.get(t["id"], 0)
            t["total_queued"] = total_queued
        return tasks


def get_queue_counts() -> Dict[str, int]:
    placeholders = ",".join("?" for _ in SLOT_STATUSES)
    with _ro() as conn:
        rows = conn.execute(
            f"""
            SELECT status, COUNT(*) AS cnt FROM tasks
            WHERE status IN ({placeholders})
            GROUP BY status
            """,
            SLOT_STATUSES,
        ).fetchall()
        counts = {
            "waiting_download": 0,
            "downloading": 0,
            "queued": 0,
            "uploading": 0,
            "failed_upload": 0,
        }
        for r in rows:
            counts[r["status"]] = int(r["cnt"])
        counts["active_total"] = (
            counts["waiting_download"]
            + counts["downloading"]
            + counts["queued"]
            + counts["uploading"]
        )
        return counts


def recover_interrupted_downloads() -> List[Dict[str, Any]]:
    now = time.time()
    recovered: List[Dict[str, Any]] = []
    with _tx() as conn:
        rows = conn.execute(
            "SELECT * FROM tasks WHERE status IN ('waiting_download', 'downloading')"
        ).fetchall()
        for r in rows:
            d = dict(r)
            if d["cancel_requested"]:
                conn.execute(
                    "UPDATE tasks SET status = 'cancelled', finished_at = ? WHERE id = ?",
                    (now, d["id"]),
                )
            else:
                conn.execute(
                    """
                    UPDATE tasks
                    SET status = 'failed_final',
                        error_code = 'bot_restarted',
                        error_stage = 'download',
                        error_text = 'Bot restarted during download',
                        finished_at = ?
                    WHERE id = ?
                    """,
                    (now, d["id"]),
                )
            recovered.append(d)
    return recovered


def recover_interrupted_uploads() -> List[Dict[str, Any]]:
    now = time.time()
    recovered: List[Dict[str, Any]] = []
    with _tx() as conn:
        rows = conn.execute("SELECT * FROM tasks WHERE status = 'uploading'").fetchall()
        for r in rows:
            d = dict(r)
            file_path = Path(d["file_path"]) if d.get("file_path") else None
            if d["cancel_requested"]:
                conn.execute(
                    "UPDATE tasks SET status = 'cancelled', current_part = 0, finished_at = ? WHERE id = ?",
                    (now, d["id"]),
                )
                d["recovery_action"] = "cancelled"
            elif file_path and file_path.exists():
                conn.execute(
                    "UPDATE tasks SET status = 'queued', current_part = 0, ul_started_at = NULL WHERE id = ?",
                    (d["id"],),
                )
                d["recovery_action"] = "requeued"
            else:
                conn.execute(
                    """
                    UPDATE tasks
                    SET status = 'failed_final',
                        error_code = 'file_missing',
                        error_stage = 'upload',
                        error_text = 'Worker restarted and local file was missing',
                        current_part = 0,
                        finished_at = ?
                    WHERE id = ?
                    """,
                    (now, d["id"]),
                )
                d["recovery_action"] = "failed"
            recovered.append(d)
    return recovered


# ─── Estimates & statistics ──────────────────────────────────────────────────

def estimate_upload_seconds(file_size: int) -> Optional[float]:
    if not file_size or file_size <= 0:
        return None
    with _ro() as conn:
        rows = conn.execute(
            """
            SELECT ul_duration, file_size FROM tasks
            WHERE status = 'done' AND ul_duration > 0 AND file_size > 0
            ORDER BY id DESC
            LIMIT 200
            """
        ).fetchall()
    if not rows:
        return None
    closest = sorted(rows, key=lambda r: abs(int(r["file_size"]) - int(file_size)))[:10]
    avg_spd = sum(float(r["file_size"]) / float(r["ul_duration"]) for r in closest) / len(closest)
    if avg_spd <= 0:
        return None
    return max(float(file_size) / avg_spd, 1.0)


def get_stats_snapshot() -> Dict[str, Any]:
    with _ro() as conn:
        total_users_row = conn.execute("SELECT COUNT(*) AS cnt FROM users").fetchone()
        total_users = int(total_users_row["cnt"]) if total_users_row else 0

        status_rows = conn.execute(
            "SELECT status, error_stage, COUNT(*) AS cnt FROM tasks GROUP BY status, error_stage"
        ).fetchall()
        total_tasks = 0
        total_done = 0
        total_failed_dl = 0
        total_failed_ul = 0
        total_cancelled = 0
        for r in status_rows:
            cnt = int(r["cnt"])
            total_tasks += cnt
            st = r["status"]
            if st == "done":
                total_done += cnt
            elif st == "cancelled":
                total_cancelled += cnt
            elif st in ("failed_upload", "failed_final", "failed"):
                if r["error_stage"] == "download":
                    total_failed_dl += cnt
                else:
                    total_failed_ul += cnt

        ul_row = conn.execute(
            """
            SELECT
                COUNT(*) AS cnt,
                COALESCE(SUM(file_size), 0) AS total_bytes,
                AVG(ul_duration) AS avg_time,
                MIN(ul_duration) AS min_time,
                MAX(ul_duration) AS max_time,
                AVG(file_size) AS avg_size,
                MIN(file_size) AS min_size,
                MAX(file_size) AS max_size,
                AVG(ul_speed) AS avg_spd,
                MIN(ul_speed) AS min_spd,
                MAX(ul_speed) AS max_spd
            FROM tasks
            WHERE status = 'done' AND ul_duration > 0 AND file_size > 0
            """
        ).fetchone()

        dl_row = conn.execute(
            """
            SELECT
                COUNT(*) AS cnt,
                COALESCE(SUM(file_size), 0) AS total_bytes,
                AVG(dl_duration) AS avg_time,
                MIN(dl_duration) AS min_time,
                MAX(dl_duration) AS max_time,
                AVG(file_size) AS avg_size,
                MIN(file_size) AS min_size,
                MAX(file_size) AS max_size,
                AVG(dl_speed) AS avg_spd,
                MIN(dl_speed) AS min_spd,
                MAX(dl_speed) AS max_spd
            FROM tasks
            WHERE dl_duration > 0 AND file_size > 0
            """
        ).fetchone()

        type_rows = conn.execute(
            "SELECT file_type, COUNT(*) AS cnt FROM tasks GROUP BY file_type"
        ).fetchall()
        file_types = {"photo": 0, "video": 0, "audio": 0, "voice": 0, "document": 0}
        for r in type_rows:
            ft = r["file_type"]
            file_types[ft] = file_types.get(ft, 0) + int(r["cnt"])

        user_rows = conn.execute(
            """
            SELECT
                u.user_id,
                COUNT(t.id) AS total_files,
                SUM(CASE WHEN t.status = 'done' THEN 1 ELSE 0 END) AS success_cnt,
                SUM(CASE WHEN t.status IN ('failed_upload', 'failed_final', 'failed') THEN 1 ELSE 0 END) AS failed_cnt,
                SUM(CASE WHEN t.status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled_cnt,
                COALESCE(SUM(CASE WHEN t.dl_duration > 0 THEN t.file_size ELSE 0 END), 0) AS bytes_dl,
                COALESCE(SUM(CASE WHEN t.status = 'done' THEN t.file_size ELSE 0 END), 0) AS bytes_ul,
                COALESCE(MAX(CASE WHEN t.status = 'done' THEN t.ul_speed ELSE 0 END), 0) AS max_ul_spd,
                SUM(CASE WHEN t.file_type = 'photo' THEN 1 ELSE 0 END) AS photo_cnt,
                SUM(CASE WHEN t.file_type = 'video' THEN 1 ELSE 0 END) AS video_cnt,
                SUM(CASE WHEN t.file_type = 'audio' THEN 1 ELSE 0 END) AS audio_cnt,
                SUM(CASE WHEN t.file_type = 'voice' THEN 1 ELSE 0 END) AS voice_cnt,
                SUM(CASE WHEN t.file_type = 'document' THEN 1 ELSE 0 END) AS document_cnt
            FROM users u
            LEFT JOIN tasks t ON t.user_id = u.user_id
            GROUP BY u.user_id
            ORDER BY total_files DESC, u.last_seen DESC
            """
        ).fetchall()

        recent_rows = conn.execute(
            """
            SELECT id, user_id, file_name, stored_name, file_size,
                   total_parts, dl_duration, ul_duration, status, error_stage
            FROM tasks
            ORDER BY id DESC
            LIMIT 5
            """
        ).fetchall()

    counts = get_queue_counts()
    avg_ul_spd = float(ul_row["avg_spd"]) if ul_row and ul_row["avg_spd"] else 0.0
    avg_ul_size = float(ul_row["avg_size"]) if ul_row and ul_row["avg_size"] else 0.0
    pending_uploads = counts["queued"] + counts["uploading"]
    if pending_uploads == 0:
        eta_queue_sec = 0.0
    elif avg_ul_spd > 0 and avg_ul_size > 0:
        eta_queue_sec = (avg_ul_size / avg_ul_spd) * pending_uploads
    else:
        eta_queue_sec = pending_uploads * 60.0

    return {
        "total_users": total_users,
        "total_tasks": total_tasks,
        "total_done": total_done,
        "total_failed_dl": total_failed_dl,
        "total_failed_ul": total_failed_ul,
        "total_failed": total_failed_dl + total_failed_ul,
        "total_cancelled": total_cancelled,
        "counts": counts,
        "eta_queue_sec": eta_queue_sec,
        "ul": dict(ul_row) if ul_row else {},
        "dl": dict(dl_row) if dl_row else {},
        "file_types": file_types,
        "users": [dict(r) for r in user_rows],
        "recent_files": [dict(r) for r in recent_rows],
    }