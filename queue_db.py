# queue_db.py
"""
لایه دیتابیس SQLite مشترک بین telebot.py و rub.py.
- WAL mode + BEGIN IMMEDIATE برای حذف کامل race condition بین دو پروسس.
- تنها منبع حقیقت برای صف، وضعیت‌ها، لغو واقعی و آمار.
"""
import html
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "queue.db"


# ─── ابزارهای فرمت و امنیت متن ────────────────────────────────────────────────

def escape_html(value: Any) -> str:
    if value is None:
        return ""
    return html.escape(str(value), quote=False)


def safe_filename(name: str) -> str:
    cleaned = (name or "file").replace("/", "_").replace("\\", "_").replace("\0", "").strip()
    return cleaned or "file"


def make_safe_stored_name(original_name: str, task_id: int) -> str:
    """نام فایل یکتا با استفاده از ID دیتابیس و محدود کردن طول برای سیستم‌فایل لینوکس."""
    p = Path(safe_filename(original_name))
    suffix = p.suffix[:20]
    stem = p.stem[:140] or "file"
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


def format_speed(speed_bps: float) -> str:
    speed_bps = max(float(speed_bps or 0), 0.0)
    if speed_bps < 1024:
        return f"{speed_bps:.0f}B/s"
    if speed_bps < 1024 ** 2:
        return f"{speed_bps / 1024:.1f}KB/s"
    if speed_bps < 1024 ** 3:
        return f"{speed_bps / 1024 ** 2:.2f}MB/s"
    return f"{speed_bps / 1024 ** 3:.2f}GB/s"


def format_duration_persian(seconds: float) -> str:
    seconds = max(int(round(seconds or 0)), 1)
    if seconds < 60:
        return f"{seconds} ثانیه"
    if seconds < 3600:
        m = seconds // 60
        s = seconds % 60
        return f"{m} دقیقه و {s} ثانیه" if s > 0 else f"{m} دقیقه"
    h = seconds // 3600
    m = (seconds % 3600) // 60
    return f"{h} ساعت و {m} دقیقه" if m > 0 else f"{h} ساعت"


# ─── اتصال و تراکنش SQLite ────────────────────────────────────────────────────

def _connect() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        str(DB_PATH),
        timeout=30.0,
        isolation_level=None,  # مدیریت صریح تراکنش‌ها
    )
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


# ─── راه‌اندازی اسکیما ────────────────────────────────────────────────────────

def init_db() -> None:
    conn = _connect()
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id    INTEGER PRIMARY KEY,
                first_seen REAL NOT NULL,
                last_seen  REAL NOT NULL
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
                target_display   TEXT NOT NULL DEFAULT '💾 سیو مسیج',
                user_session     TEXT NOT NULL DEFAULT '',
                status           TEXT NOT NULL,
                cancel_requested INTEGER NOT NULL DEFAULT 0,
                dl_duration      REAL NOT NULL DEFAULT 0,
                dl_speed         REAL NOT NULL DEFAULT 0,
                ul_duration      REAL NOT NULL DEFAULT 0,
                ul_speed         REAL NOT NULL DEFAULT 0,
                error_stage      TEXT,
                error_text       TEXT,
                created_at       REAL NOT NULL,
                dl_started_at    REAL,
                queued_at        REAL,
                ul_started_at    REAL,
                finished_at      REAL
            )
        """)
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


# ─── کاربران ──────────────────────────────────────────────────────────────────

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


# ─── ساخت و به‌روزرسانی تسک ───────────────────────────────────────────────────

def create_task(
    user_id: int,
    chat_id: int,
    original_msg_id: int,
    file_name: str,
    caption: str,
    file_type: str,
    file_size: int,
    rubika_target: str,
    target_display: str,
    user_session: str,
    status_msg_id: Optional[int] = None,
) -> int:
    now = time.time()
    clean_name = safe_filename(file_name)
    with _tx() as conn:
        conn.execute(
            """
            INSERT INTO users(user_id, first_seen, last_seen)
            VALUES(?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET last_seen = excluded.last_seen
            """,
            (int(user_id), now, now),
        )
        cur = conn.execute(
            """
            INSERT INTO tasks(
                user_id, chat_id, original_msg_id, status_msg_id,
                file_name, caption, file_type, file_size,
                rubika_target, target_display, user_session,
                status, created_at
            )
            VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'waiting_download', ?)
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
                rubika_target or "me",
                target_display or "💾 سیو مسیج",
                user_session or "",
                now,
            ),
        )
        return int(cur.lastrowid)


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


# ─── چرخه دانلود (۱ دانلود فعال per-user، بدون محدودیت بین کاربران) ─────────

def claim_next_download_for_user(user_id: int) -> Optional[Dict[str, Any]]:
    """اگر کاربر دانلود فعالی نداشته باشد، قدیمی‌ترین فایل waiting_download او را برمی‌دارد."""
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
) -> Optional[int]:
    """
    تسک دانلودشده را به صورت اتمی وارد صف آپلود FIFO می‌کند.
    اگر حین پایان دانلود لغو درخواست شده باشد، cancelled ثبت کرده و None برمی‌گرداند.
    """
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
                queued_at = ?
            WHERE id = ?
            """,
            (
                str(file_path),
                int(file_size),
                float(dl_duration),
                float(dl_speed),
                now,
                int(task_id),
            ),
        )
        pos_row = conn.execute(
            """
            SELECT COUNT(*) AS pos FROM tasks
            WHERE status = 'queued'
              AND (queued_at < ? OR (queued_at = ? AND id <= ?))
            """,
            (now, now, int(task_id)),
        ).fetchone()
        return int(pos_row["pos"]) if pos_row else 1


# ─── چرخه آپلود (کاملاً FIFO و یکی‌یکی) ───────────────────────────────────────

def claim_next_upload() -> Optional[Dict[str, Any]]:
    """
    قدیمی‌ترین تسک صف آپلود را به صورت اتمی برمی‌دارد.
    فقط وقتی هیچ تسک uploading دیگری نباشد اجرا می‌شود.
    """
    now = time.time()
    with _tx() as conn:
        busy = conn.execute(
            "SELECT id FROM tasks WHERE status = 'uploading' LIMIT 1"
        ).fetchone()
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


def mark_task_done(task_id: int, ul_duration: float, ul_speed: float) -> None:
    now = time.time()
    with _tx() as conn:
        conn.execute(
            """
            UPDATE tasks
            SET status = 'done',
                ul_duration = ?,
                ul_speed = ?,
                finished_at = ?,
                error_stage = NULL,
                error_text = NULL
            WHERE id = ?
            """,
            (float(ul_duration), float(ul_speed), now, int(task_id)),
        )


def mark_task_failed(task_id: int, error_text: str, stage: str = "upload") -> None:
    now = time.time()
    with _tx() as conn:
        conn.execute(
            """
            UPDATE tasks
            SET status = 'failed',
                error_stage = ?,
                error_text = ?,
                finished_at = ?
            WHERE id = ?
            """,
            (stage, str(error_text)[:1000], now, int(task_id)),
        )


def mark_task_cancelled(task_id: int) -> None:
    now = time.time()
    with _tx() as conn:
        conn.execute(
            """
            UPDATE tasks
            SET status = 'cancelled',
                cancel_requested = 1,
                finished_at = ?
            WHERE id = ?
            """,
            (now, int(task_id)),
        )


# ─── لغو اتمی ─────────────────────────────────────────────────────────────────

def request_cancel(
    task_id: int,
    requester_id: int,
    is_admin: bool = False,
) -> Tuple[bool, str, Optional[Dict[str, Any]]]:
    """
    خروجی: (ok, code, task_dict)
    کدها:
      - 'not_found'
      - 'forbidden'
      - 'already_finished'
      - 'cancelled_now'      (در waiting_download یا queued بود و فوراً cancelled شد)
      - 'cancel_requested'   (در downloading یا uploading است و سیگنال لغو ثبت شد)
    """
    now = time.time()
    with _tx() as conn:
        row = conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone()
        if row is None:
            return False, "not_found", None

        if not is_admin and int(row["user_id"]) != int(requester_id):
            return False, "forbidden", _row_to_dict(row)

        status = row["status"]
        if status in ("done", "failed", "cancelled"):
            return False, "already_finished", _row_to_dict(row)

        if status in ("waiting_download", "queued"):
            conn.execute(
                """
                UPDATE tasks
                SET status = 'cancelled',
                    cancel_requested = 1,
                    finished_at = ?
                WHERE id = ?
                """,
                (now, int(task_id)),
            )
            updated = conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone()
            return True, "cancelled_now", _row_to_dict(updated)

        # downloading یا uploading
        conn.execute(
            "UPDATE tasks SET cancel_requested = 1 WHERE id = ?",
            (int(task_id),),
        )
        updated = conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone()
        return True, "cancel_requested", _row_to_dict(updated)


def is_cancel_requested(task_id: int) -> bool:
    with _ro() as conn:
        row = conn.execute(
            "SELECT cancel_requested, status FROM tasks WHERE id = ?",
            (int(task_id),),
        ).fetchone()
        if row is None:
            return True
        return bool(row["cancel_requested"]) or row["status"] == "cancelled"


# ─── کوئری‌ها و ریکاوری ───────────────────────────────────────────────────────

def get_task(task_id: int) -> Optional[Dict[str, Any]]:
    with _ro() as conn:
        row = conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone()
        return _row_to_dict(row)


def get_queue_position(task_id: int) -> Tuple[int, int]:
    """خروجی: (موقعیت ۱-مبنا, کل فایل‌های queued)."""
    with _ro() as conn:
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


def get_queued_tasks_with_positions() -> List[Dict[str, Any]]:
    with _ro() as conn:
        rows = conn.execute(
            """
            SELECT id, user_id, chat_id, status_msg_id, file_name, stored_name,
                   file_size, target_display, queued_at, cancel_requested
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


def get_user_active_tasks(user_id: int) -> List[Dict[str, Any]]:
    with _ro() as conn:
        rows = conn.execute(
            """
            SELECT * FROM tasks
            WHERE user_id = ?
              AND status IN ('waiting_download', 'downloading', 'queued', 'uploading')
            ORDER BY id ASC
            """,
            (int(user_id),),
        ).fetchall()
        tasks = [dict(r) for r in rows]
        pos_map = {t["id"]: t["position"] for t in get_queued_tasks_with_positions()}
        total_queued = len(pos_map)
        for t in tasks:
            t["queue_pos"] = pos_map.get(t["id"], 0)
            t["total_queued"] = total_queued
        return tasks


def get_all_active_tasks() -> List[Dict[str, Any]]:
    with _ro() as conn:
        rows = conn.execute(
            """
            SELECT * FROM tasks
            WHERE status IN ('uploading', 'queued', 'downloading', 'waiting_download')
            ORDER BY
                CASE status
                    WHEN 'uploading' THEN 1
                    WHEN 'queued' THEN 2
                    WHEN 'downloading' THEN 3
                    WHEN 'waiting_download' THEN 4
                    ELSE 5
                END,
                COALESCE(queued_at, created_at) ASC,
                id ASC
            """
        ).fetchall()
        tasks = [dict(r) for r in rows]
        pos_map = {t["id"]: t["position"] for t in get_queued_tasks_with_positions()}
        total_queued = len(pos_map)
        for t in tasks:
            t["queue_pos"] = pos_map.get(t["id"], 0)
            t["total_queued"] = total_queued
        return tasks


def get_queue_counts() -> Dict[str, int]:
    with _ro() as conn:
        rows = conn.execute(
            """
            SELECT status, COUNT(*) AS cnt FROM tasks
            WHERE status IN ('waiting_download', 'downloading', 'queued', 'uploading')
            GROUP BY status
            """
        ).fetchall()
        counts = {
            "waiting_download": 0,
            "downloading": 0,
            "queued": 0,
            "uploading": 0,
        }
        for r in rows:
            counts[r["status"]] = int(r["cnt"])
        counts["active_total"] = sum(counts.values())
        return counts


def recover_interrupted_downloads() -> List[Dict[str, Any]]:
    """در زمان استارت telebot، دانلودهای نیمه‌کاره قبلی را clean می‌کند."""
    now = time.time()
    recovered: List[Dict[str, Any]] = []
    with _tx() as conn:
        rows = conn.execute(
            "SELECT * FROM tasks WHERE status IN ('waiting_download', 'downloading')"
        ).fetchall()
        for r in rows:
            d = dict(r)
            recovered.append(d)
            if d["cancel_requested"]:
                conn.execute(
                    "UPDATE tasks SET status = 'cancelled', finished_at = ? WHERE id = ?",
                    (now, d["id"]),
                )
            else:
                conn.execute(
                    """
                    UPDATE tasks
                    SET status = 'failed',
                        error_stage = 'download',
                        error_text = 'ربات هنگام دانلود ری‌استارت شد.',
                        finished_at = ?
                    WHERE id = ?
                    """,
                    (now, d["id"]),
                )
    return recovered


def recover_interrupted_uploads() -> List[Dict[str, Any]]:
    """در زمان استارت rub.py، تسک‌های گیرکرده در uploading را بازیابی می‌کند."""
    now = time.time()
    recovered: List[Dict[str, Any]] = []
    with _tx() as conn:
        rows = conn.execute("SELECT * FROM tasks WHERE status = 'uploading'").fetchall()
        for r in rows:
            d = dict(r)
            file_path = Path(d["file_path"]) if d.get("file_path") else None
            if d["cancel_requested"]:
                conn.execute(
                    "UPDATE tasks SET status = 'cancelled', finished_at = ? WHERE id = ?",
                    (now, d["id"]),
                )
                d["recovery_action"] = "cancelled"
            elif file_path and file_path.exists():
                conn.execute(
                    "UPDATE tasks SET status = 'queued', ul_started_at = NULL WHERE id = ?",
                    (d["id"],),
                )
                d["recovery_action"] = "requeued"
            else:
                conn.execute(
                    """
                    UPDATE tasks
                    SET status = 'failed',
                        error_stage = 'upload',
                        error_text = 'سرویس هنگام آپلود ری‌استارت شد و فایل موقت یافت نشد.',
                        finished_at = ?
                    WHERE id = ?
                    """,
                    (now, d["id"]),
                )
                d["recovery_action"] = "failed"
            recovered.append(d)
    return recovered


# ─── تخمین و آمار دقیق ────────────────────────────────────────────────────────

def estimate_upload_seconds(file_size: int) -> Optional[float]:
    """میانگین زمان ۱۰ آپلود موفق اخیر که نزدیک‌ترین حجم را به فایل فعلی داشته‌اند."""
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
    return sum(float(r["ul_duration"]) for r in closest) / len(closest)


def get_stats_snapshot() -> Dict[str, Any]:
    """آمار کاملاً دقیق و بدون دوبارشماری از روی SQLite."""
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
            elif st == "failed":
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
                SUM(CASE WHEN t.status = 'failed' THEN 1 ELSE 0 END) AS failed_cnt,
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
        users_stats = [dict(r) for r in user_rows]

        recent_rows = conn.execute(
            """
            SELECT id, user_id, file_name, stored_name, file_size,
                   dl_duration, ul_duration, target_display, status, error_stage, created_at
            FROM tasks
            ORDER BY id DESC
            LIMIT 5
            """
        ).fetchall()
        recent_files = [dict(r) for r in recent_rows]

    counts = get_queue_counts()
    avg_ul_spd = float(ul_row["avg_spd"]) if ul_row and ul_row["avg_spd"] else 0.0
    avg_ul_size = float(ul_row["avg_size"]) if ul_row and ul_row["avg_size"] else 0.0
    pending_uploads = counts["queued"] + counts["uploading"]
    if pending_uploads == 0:
        eta_queue_sec = 0.0
    elif avg_ul_spd > 0 and avg_ul_size > 0:
        eta_queue_sec = (avg_ul_size / avg_ul_spd) * pending_uploads
    else:
        eta_queue_sec = pending_uploads * 120.0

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
        "users": users_stats,
        "recent_files": recent_files,
    }