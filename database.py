"""
Shared SQLite database layer for bot.py and worker.py.
- WAL mode + BEGIN IMMEDIATE transactions (race-free across processes).
- Global admin-managed settings table.
- User profiles, Rubika cached name/phone, and ban flag.
- Single active/saved file slot per user with separate zip_enabled / split_enabled flags.
- Per-part persistent upload tracking (parts_state_json) + task prioritization.
- Lightweight overall stats only.
- English-only logs/comments/errors.
"""
import html
import json
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "queue.db"

AUTO_SPLIT_THRESHOLD_BYTES = 99 * 1000 * 1000
MAX_SPLIT_PART_BYTES = 95 * 1000 * 1000
ZIP_WRAPPER_OVERHEAD_BYTES = 16 * 1024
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

_FA_DIGITS = str.maketrans("0123456789", "۰۱۲۳۴۵۶۷۸۹")
_ASCII_DIGITS = str.maketrans("۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩", "01234567890123456789")

DEFAULT_SETTINGS = {
    "global_zip_enabled": "1",
    "global_split_enabled": "0",
    "global_split_part_mb": str(DEFAULT_SPLIT_PART_MB),
    "global_force_split_enabled": "1",
    "global_uploads_paused": "0",
    "global_dl_speed_limit_mbs": "0",
    "global_upload_timeout_sec": "60",
    "global_force_join_enabled": "0",
    "global_max_file_mb": "0",
    "global_daily_quota_mb": "0",
    "global_bot_enabled": "1",
    "global_ul_cooldown_until": "0",
}


def escape_html(value: Any) -> str:
    if value is None:
        return ""
    return html.escape(str(value), quote=False)


def fa_num(value: Any) -> str:
    """Converts ASCII digits to Persian digits."""
    return str(value).translate(_FA_DIGITS)


def to_ascii_digits(value: Any) -> str:
    """Converts Persian and Arabic-Indic digits to ASCII digits."""
    return str(value or "").translate(_ASCII_DIGITS)


def safe_filename(name: str) -> str:
    cleaned = (name or "file").replace("/", "_").replace("\\", "_").replace("\0", "").strip()
    return cleaned or "file"


def make_safe_stored_name(original_name: str, task_id: int) -> str:
    p = Path(safe_filename(original_name))
    suffix = p.suffix[:20]
    stem = p.stem[:110] or "file"
    return f"{stem}-{task_id}{suffix}"


def format_size(size_bytes: int) -> str:
    """Latin SI size with no space before unit (e.g. '23.40MB')."""
    size_bytes = max(int(size_bytes or 0), 0)
    if size_bytes < 1000:
        return f"{size_bytes}B"
    if size_bytes < 1000 ** 2:
        return f"{size_bytes / 1000:.1f}KB"
    if size_bytes < 1000 ** 3:
        return f"{size_bytes / 1000 ** 2:.2f}MB"
    return f"{size_bytes / 1000 ** 3:.2f}GB"


def format_speed(speed_bps: float) -> str:
    """Latin SI speed with no space before unit (e.g. '10.16MB/s')."""
    speed_bps = max(float(speed_bps or 0), 0.0)
    if speed_bps < 1000:
        return f"{speed_bps:.0f}B/s"
    if speed_bps < 1000 ** 2:
        return f"{speed_bps / 1000:.1f}KB/s"
    if speed_bps < 1000 ** 3:
        return f"{speed_bps / 1000 ** 2:.2f}MB/s"
    return f"{speed_bps / 1000 ** 3:.2f}GB/s"


def format_size_with_compression(
    file_size: int,
    original_size: int = 0,
    zip_enabled: bool = False,
) -> str:
    final_sz = max(int(file_size or 0), 0)
    orig_sz = max(int(original_size or 0), 0)
    if zip_enabled and orig_sz > 0 and final_sz > 0 and orig_sz > final_sz:
        return f"{format_size(orig_sz)} → {format_size(final_sz)} (فشرده‌شده)"
    return format_size(final_sz)


def format_duration_fa(seconds: float) -> str:
    """Persian elapsed duration text with Persian digits (e.g. '۱ دقیقه و ۲۵ ثانیه')."""
    sec = max(int(round(seconds or 0)), 0)
    if sec < 60:
        return f"{fa_num(sec)} ثانیه"
    if sec < 3600:
        m = sec // 60
        s = sec % 60
        return f"{fa_num(m)} دقیقه و {fa_num(s)} ثانیه" if s > 0 else f"{fa_num(m)} دقیقه"
    h = sec // 3600
    m = (sec % 3600) // 60
    return f"{fa_num(h)} ساعت و {fa_num(m)} دقیقه" if m > 0 else f"{fa_num(h)} ساعت"


def format_eta_fa(seconds: float) -> str:
    """Standard UX remaining-time (ETA) formatting in Persian."""
    sec = max(int(round(seconds or 0)), 0)
    if sec < 10:
        return "چند ثانیه"
    if sec < 60:
        return f"{fa_num(sec)} ثانیه"
    if sec < 120:
        m = sec // 60
        s = sec % 60
        return f"حدود {fa_num(m)} دقیقه و {fa_num(s)} ثانیه" if s >= 10 else f"حدود {fa_num(m)} دقیقه"
    if sec < 3600:
        m = max(int(round(sec / 60.0)), 1)
        return f"حدود {fa_num(m)} دقیقه"
    h = sec // 3600
    m = (sec % 3600) // 60
    return f"حدود {fa_num(h)} ساعت و {fa_num(m)} دقیقه" if m > 0 else f"حدود {fa_num(h)} ساعت"


def compute_split_plan(
    file_size: int,
    split_enabled: bool,
    split_part_mb: int,
    force_split: bool = True,
) -> Tuple[int, int, List[int]]:
    """
    Returns (slice_bytes, total_parts, part_sizes_list).
    Files strictly above 99 MB are split when force_split is True.
    """
    file_size = max(int(file_size or 0), 0)
    clamped_mb = min(max(int(split_part_mb or DEFAULT_SPLIT_PART_MB), MIN_SPLIT_PART_MB), MAX_SPLIT_PART_MB)
    max_raw_bytes = clamped_mb * 1000 * 1000
    effective_slice = max(min(max_raw_bytes, MAX_SPLIT_PART_BYTES) - ZIP_WRAPPER_OVERHEAD_BYTES, 1024 * 1024)

    must_split = bool(force_split) and file_size > AUTO_SPLIT_THRESHOLD_BYTES
    should_split = must_split or (split_enabled and file_size > effective_slice)

    if not should_split or file_size <= 0:
        return 0, 1, [file_size] if file_size > 0 else []

    sizes: List[int] = []
    remaining = file_size
    while remaining > 0:
        chunk = min(effective_slice, remaining)
        sizes.append(chunk)
        remaining -= chunk

    if len(sizes) <= 1:
        return 0, 1, sizes

    return effective_slice, len(sizes), sizes


def format_part_sizes_summary(part_sizes: List[int]) -> str:
    if not part_sizes:
        return ""
    if len(part_sizes) == 1:
        return format_size(part_sizes[0])
    counts: Dict[int, int] = {}
    for sz in part_sizes:
        counts[sz] = counts.get(sz, 0) + 1
    lines = [f"{cnt} پارت × {format_size(sz)}" for sz, cnt in counts.items()]
    return "\n".join(lines)


def make_initial_parts_state(total_parts: int) -> Dict[str, str]:
    total_parts = max(int(total_parts or 1), 1)
    return {str(i): "pending" for i in range(1, total_parts + 1)}


def parse_parts_state(raw: Optional[str], total_parts: int, fallback_done: int = 0) -> Dict[str, str]:
    total_parts = max(int(total_parts or 1), 1)
    state: Dict[str, str] = {}
    if raw:
        try:
            loaded = json.loads(raw)
            if isinstance(loaded, dict):
                state = {str(k): str(v) for k, v in loaded.items()}
        except Exception:
            state = {}
    for i in range(1, total_parts + 1):
        key = str(i)
        if state.get(key) not in ("pending", "done", "failed"):
            state[key] = "done" if i <= fallback_done else "pending"
    return {str(i): state[str(i)] for i in range(1, total_parts + 1)}


def count_parts_state(state: Dict[str, str], total_parts: int) -> Tuple[int, int, int]:
    total_parts = max(int(total_parts or 1), 1)
    done_cnt = 0
    failed_cnt = 0
    pending_cnt = 0
    for i in range(1, total_parts + 1):
        st = state.get(str(i), "pending")
        if st == "done":
            done_cnt += 1
        elif st == "failed":
            failed_cnt += 1
        else:
            pending_cnt += 1
    return done_cnt, failed_cnt, pending_cnt


def first_unfinished_part(state: Dict[str, str], total_parts: int) -> int:
    total_parts = max(int(total_parts or 1), 1)
    for i in range(1, total_parts + 1):
        if state.get(str(i), "pending") != "done":
            return i
    return 0


def format_parts_strip(state: Dict[str, str], total_parts: int, active_part: int = 0) -> str:
    """Compact visual strip for parts status (shows up to 12 parts inline)."""
    total_parts = max(int(total_parts or 1), 1)
    if total_parts > 12:
        d, f, p = count_parts_state(state, total_parts)
        return f"✅ {fa_num(d)} | ❌ {fa_num(f)} | ⏳ {fa_num(p)}"
    items = []
    for i in range(1, total_parts + 1):
        st = state.get(str(i), "pending")
        if i == active_part and st != "done":
            items.append(f"P{i}:☁️")
        elif st == "done":
            items.append(f"P{i}:✅")
        elif st == "failed":
            items.append(f"P{i}:❌")
        else:
            items.append(f"P{i}:⏳")
    return "  ".join(items)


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


def init_db() -> None:
    conn = _connect()
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")

        conn.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
        """)
        for k, v in DEFAULT_SETTINGS.items():
            conn.execute(
                "INSERT OR IGNORE INTO settings(key, value) VALUES(?, ?)",
                (k, v),
            )

        conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id       INTEGER PRIMARY KEY,
                first_seen    REAL NOT NULL,
                last_seen     REAL NOT NULL,
                split_enabled INTEGER NOT NULL DEFAULT 0,
                split_part_mb INTEGER NOT NULL DEFAULT 95,
                rubika_name   TEXT,
                rubika_phone  TEXT,
                tg_name       TEXT,
                tg_username   TEXT,
                is_banned     INTEGER NOT NULL DEFAULT 0,
                is_vip        INTEGER NOT NULL DEFAULT 0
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
                original_size    INTEGER NOT NULL DEFAULT 0,
                file_size        INTEGER NOT NULL DEFAULT 0,
                user_session     TEXT NOT NULL DEFAULT '',
                zip_enabled      INTEGER NOT NULL DEFAULT 1,
                safe_mode        INTEGER NOT NULL DEFAULT 0,
                zip_password     TEXT NOT NULL DEFAULT '',
                split_enabled    INTEGER NOT NULL DEFAULT 0,
                split_part_mb    INTEGER NOT NULL DEFAULT 95,
                split_part_bytes INTEGER NOT NULL DEFAULT 0,
                total_parts      INTEGER NOT NULL DEFAULT 1,
                uploaded_parts   INTEGER NOT NULL DEFAULT 0,
                current_part     INTEGER NOT NULL DEFAULT 0,
                failed_part      INTEGER NOT NULL DEFAULT 0,
                parts_state_json TEXT NOT NULL DEFAULT '{}',
                status           TEXT NOT NULL,
                cancel_requested INTEGER NOT NULL DEFAULT 0,
                delete_requested INTEGER NOT NULL DEFAULT 0,
                ul_duration      REAL NOT NULL DEFAULT 0,
                error_code       TEXT,
                error_stage      TEXT,
                error_text       TEXT,
                auto_retries     INTEGER NOT NULL DEFAULT 0,
                retry_after      REAL NOT NULL DEFAULT 0,
                created_at       REAL NOT NULL,
                dl_started_at    REAL,
                queued_at        REAL,
                last_part_at     REAL NOT NULL DEFAULT 0,
                ul_started_at    REAL,
                finished_at      REAL
            )
        """)

        _ensure_column(conn, "users", "split_enabled", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(conn, "users", "split_part_mb", "INTEGER NOT NULL DEFAULT 95")
        _ensure_column(conn, "users", "rubika_name", "TEXT")
        _ensure_column(conn, "users", "rubika_phone", "TEXT")
        _ensure_column(conn, "users", "tg_name", "TEXT")
        _ensure_column(conn, "users", "tg_username", "TEXT")
        _ensure_column(conn, "users", "is_banned", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(conn, "users", "is_vip", "INTEGER NOT NULL DEFAULT 0")

        _ensure_column(conn, "tasks", "zip_enabled", "INTEGER NOT NULL DEFAULT 1")
        _ensure_column(conn, "tasks", "split_enabled", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(conn, "tasks", "split_part_mb", "INTEGER NOT NULL DEFAULT 95")
        _ensure_column(conn, "tasks", "split_part_bytes", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(conn, "tasks", "total_parts", "INTEGER NOT NULL DEFAULT 1")
        _ensure_column(conn, "tasks", "uploaded_parts", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(conn, "tasks", "current_part", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(conn, "tasks", "failed_part", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(conn, "tasks", "parts_state_json", "TEXT NOT NULL DEFAULT '{}'")
        _ensure_column(conn, "tasks", "delete_requested", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(conn, "tasks", "error_code", "TEXT")
        _ensure_column(conn, "tasks", "original_size", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(conn, "tasks", "safe_mode", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(conn, "tasks", "zip_password", "TEXT NOT NULL DEFAULT ''")
        _ensure_column(conn, "tasks", "last_part_at", "REAL NOT NULL DEFAULT 0")
        _ensure_column(conn, "tasks", "auto_retries", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(conn, "tasks", "retry_after", "REAL NOT NULL DEFAULT 0")
        existing_task_cols = {
            r["name"] for r in conn.execute("PRAGMA table_info(tasks)").fetchall()
        }
        for dead_col in ("file_type", "rubika_target", "target_display"):
            if dead_col in existing_task_cols:
                try:
                    conn.execute(f"ALTER TABLE tasks DROP COLUMN {dead_col}")
                    print(f"[DB] Dropped unused column tasks.{dead_col}", flush=True)
                except sqlite3.OperationalError:
                    pass

        conn.execute("""
            CREATE TABLE IF NOT EXISTS admins (
                user_id    INTEGER PRIMARY KEY,
                added_by   INTEGER NOT NULL DEFAULT 0,
                created_at REAL NOT NULL
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS force_channels (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                channel_ref TEXT UNIQUE NOT NULL,
                title       TEXT NOT NULL DEFAULT '',
                sort_order  INTEGER NOT NULL DEFAULT 0,
                is_enabled  INTEGER NOT NULL DEFAULT 1,
                created_at  REAL NOT NULL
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


def get_global_settings() -> Dict[str, Any]:
    with _ro() as conn:
        rows = conn.execute("SELECT key, value FROM settings").fetchall()
    raw = {**DEFAULT_SETTINGS, **{r["key"]: r["value"] for r in rows}}
    try:
        part_mb = min(max(int(raw["global_split_part_mb"]), MIN_SPLIT_PART_MB), MAX_SPLIT_PART_MB)
    except Exception:
        part_mb = DEFAULT_SPLIT_PART_MB
    try:
        dl_limit_mbs = max(int(raw["global_dl_speed_limit_mbs"]), 0)
    except Exception:
        dl_limit_mbs = 0
    try:
        ul_timeout = min(max(int(raw["global_upload_timeout_sec"]), 30), 300)
    except Exception:
        ul_timeout = 60
    try:
        max_file_mb = max(int(raw["global_max_file_mb"]), 0)
    except Exception:
        max_file_mb = 0
    try:
        daily_quota_mb = max(int(raw["global_daily_quota_mb"]), 0)
    except Exception:
        daily_quota_mb = 0
    return {
        "zip_enabled": raw["global_zip_enabled"] == "1",
        "split_enabled": raw["global_split_enabled"] == "1",
        "split_part_mb": part_mb,
        "force_split_enabled": raw["global_force_split_enabled"] == "1",
        "uploads_paused": raw["global_uploads_paused"] == "1",
        "dl_speed_limit_mbs": dl_limit_mbs,
        "upload_timeout_sec": ul_timeout,
        "force_join_enabled": raw["global_force_join_enabled"] == "1",
        "max_file_mb": max_file_mb,
        "daily_quota_mb": daily_quota_mb,
        "bot_enabled": raw["global_bot_enabled"] == "1",
    }


def set_global_setting(key: str, value: str) -> None:
    if key not in DEFAULT_SETTINGS:
        raise ValueError(f"Unknown setting key: {key}")
    with _tx() as conn:
        conn.execute(
            """
            INSERT INTO settings(key, value) VALUES(?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            (key, str(value)),
        )


def get_avg_upload_speed() -> float:
    """Average bytes/sec across successful uploads (0.0 if no history)."""
    with _ro() as conn:
        row = conn.execute(
            """
            SELECT
                COALESCE(SUM(file_size), 0) AS total_bytes,
                COALESCE(SUM(ul_duration), 0) AS total_seconds
            FROM tasks
            WHERE status = 'done' AND ul_duration > 0 AND file_size > 0
            """
        ).fetchone()
    if not row:
        return 0.0
    total_bytes = float(row["total_bytes"] or 0)
    total_sec = float(row["total_seconds"] or 0)
    return (total_bytes / total_sec) if total_sec > 0 else 0.0


def estimate_upload_seconds(
    file_size: int,
    total_parts: int,
    avg_speed_bps: float,
    inter_part_delay_sec: float = 5.0,
) -> float:
    if file_size <= 0 or avg_speed_bps <= 0:
        return 0.0
    parts = max(int(total_parts or 1), 1)
    transfer = float(file_size) / float(avg_speed_bps)
    overhead = (parts * 1.5) + (max(parts - 1, 0) * inter_part_delay_sec)
    return max(transfer + overhead, 1.0)


def are_uploads_paused() -> bool:
    with _ro() as conn:
        row = conn.execute(
            "SELECT value FROM settings WHERE key = 'global_uploads_paused'"
        ).fetchone()
    return bool(row and row["value"] == "1")


def set_global_upload_cooldown(seconds: float) -> float:
    """Pauses the entire upload queue until now + seconds without overwriting a longer cooldown."""
    now = time.time()
    target = now + max(float(seconds), 1.0)
    with _tx() as conn:
        row = conn.execute(
            "SELECT value FROM settings WHERE key = 'global_ul_cooldown_until'"
        ).fetchone()
        try:
            current = float(row["value"]) if row else 0.0
        except Exception:
            current = 0.0
        final_ts = max(current, target)
        conn.execute(
            "INSERT INTO settings(key, value) VALUES('global_ul_cooldown_until', ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (str(final_ts),),
        )
        return final_ts


def get_db_admins() -> List[Dict[str, Any]]:
    with _ro() as conn:
        rows = conn.execute(
            "SELECT user_id, added_by, created_at FROM admins ORDER BY created_at ASC, user_id ASC"
        ).fetchall()
    return [dict(r) for r in rows]


def get_db_admin_ids() -> Set[int]:
    with _ro() as conn:
        rows = conn.execute("SELECT user_id FROM admins").fetchall()
    return {int(r["user_id"]) for r in rows}


def add_db_admin(user_id: int, added_by: int = 0) -> bool:
    now = time.time()
    with _tx() as conn:
        cur = conn.execute(
            "INSERT OR IGNORE INTO admins(user_id, added_by, created_at) VALUES(?, ?, ?)",
            (int(user_id), int(added_by), now),
        )
        return cur.rowcount > 0


def remove_db_admin(user_id: int) -> bool:
    with _tx() as conn:
        cur = conn.execute("DELETE FROM admins WHERE user_id = ?", (int(user_id),))
        return cur.rowcount > 0


def get_force_channels(only_enabled: bool = False) -> List[Dict[str, Any]]:
    sql = "SELECT id, channel_ref, title, sort_order, is_enabled, created_at FROM force_channels"
    if only_enabled:
        sql += " WHERE is_enabled = 1"
    sql += " ORDER BY sort_order ASC, id ASC"
    with _ro() as conn:
        rows = conn.execute(sql).fetchall()
    return [dict(r) for r in rows]


def add_force_channel(channel_ref: str, title: str = "") -> Optional[int]:
    ref = (channel_ref or "").strip()
    if not ref:
        return None
    now = time.time()
    with _tx() as conn:
        existing = conn.execute(
            "SELECT id FROM force_channels WHERE LOWER(channel_ref) = LOWER(?)",
            (ref,),
        ).fetchone()
        if existing is not None:
            return None
        max_row = conn.execute("SELECT COALESCE(MAX(sort_order), 0) AS m FROM force_channels").fetchone()
        next_order = int(max_row["m"]) + 1 if max_row else 1
        cur = conn.execute(
            """
            INSERT INTO force_channels(channel_ref, title, sort_order, is_enabled, created_at)
            VALUES(?, ?, ?, 1, ?)
            """,
            (ref, (title or ref).strip()[:80], next_order, now),
        )
        return int(cur.lastrowid)


def toggle_force_channel(channel_id: int) -> Optional[bool]:
    with _tx() as conn:
        row = conn.execute("SELECT is_enabled FROM force_channels WHERE id = ?", (int(channel_id),)).fetchone()
        if row is None:
            return None
        new_val = 0 if row["is_enabled"] else 1
        conn.execute("UPDATE force_channels SET is_enabled = ? WHERE id = ?", (new_val, int(channel_id)))
        return bool(new_val)


def delete_force_channel(channel_id: int) -> bool:
    with _tx() as conn:
        cur = conn.execute("DELETE FROM force_channels WHERE id = ?", (int(channel_id),))
        return cur.rowcount > 0


def move_force_channel(channel_id: int, direction: str) -> bool:
    """Moves a force-join channel 'up' or 'down' in sort order."""
    with _tx() as conn:
        rows = conn.execute(
            "SELECT id, sort_order FROM force_channels ORDER BY sort_order ASC, id ASC"
        ).fetchall()
        ids = [int(r["id"]) for r in rows]
        if int(channel_id) not in ids:
            return False
        idx = ids.index(int(channel_id))
        swap_idx = idx - 1 if direction == "up" else idx + 1
        if swap_idx < 0 or swap_idx >= len(ids):
            return False
        ids[idx], ids[swap_idx] = ids[swap_idx], ids[idx]
        for order, cid in enumerate(ids, start=1):
            conn.execute("UPDATE force_channels SET sort_order = ? WHERE id = ?", (order, cid))
        return True


def get_user_daily_used_bytes(user_id: int, window_seconds: int = 86400) -> int:
    cutoff = time.time() - max(int(window_seconds), 60)
    with _ro() as conn:
        row = conn.execute(
            """
            SELECT COALESCE(SUM(CASE WHEN original_size > 0 THEN original_size ELSE file_size END), 0) AS used
            FROM tasks
            WHERE user_id = ?
              AND created_at >= ?
              AND cancel_requested = 0
              AND status IN ('waiting_download', 'downloading', 'queued', 'uploading', 'done')
            """,
            (int(user_id), cutoff),
        ).fetchone()
    return int(row["used"]) if row else 0


def get_broadcast_user_ids() -> List[int]:
    with _ro() as conn:
        rows = conn.execute(
            "SELECT user_id FROM users WHERE is_banned = 0 ORDER BY last_seen DESC"
        ).fetchall()
    return [int(r["user_id"]) for r in rows]


def touch_user(user_id: int, tg_name: Optional[str] = None, tg_username: Optional[str] = None) -> None:
    now = time.time()
    clean_name = (tg_name or "").strip()[:120] if tg_name is not None else None
    clean_user = (tg_username or "").strip().lstrip("@")[:64] if tg_username is not None else None
    with _tx() as conn:
        conn.execute(
            """
            INSERT INTO users(user_id, first_seen, last_seen, tg_name, tg_username)
            VALUES(?, ?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                last_seen = excluded.last_seen,
                tg_name = COALESCE(NULLIF(excluded.tg_name, ''), users.tg_name),
                tg_username = COALESCE(NULLIF(excluded.tg_username, ''), users.tg_username)
            """,
            (int(user_id), now, now, clean_name, clean_user),
        )


def is_user_vip(user_id: int) -> bool:
    with _ro() as conn:
        row = conn.execute("SELECT is_vip FROM users WHERE user_id = ?", (int(user_id),)).fetchone()
    return bool(row and row["is_vip"])


def set_user_vip(user_id: int, vip: bool) -> None:
    now = time.time()
    with _tx() as conn:
        conn.execute(
            """
            INSERT INTO users(user_id, first_seen, last_seen, is_vip)
            VALUES(?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                last_seen = excluded.last_seen,
                is_vip = excluded.is_vip
            """,
            (int(user_id), now, now, 1 if vip else 0),
        )


def update_user_rubika_profile(user_id: int, name: str, phone: str) -> None:
    now = time.time()
    with _tx() as conn:
        conn.execute(
            """
            INSERT INTO users(user_id, first_seen, last_seen, rubika_name, rubika_phone)
            VALUES(?, ?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                last_seen = excluded.last_seen,
                rubika_name = excluded.rubika_name,
                rubika_phone = excluded.rubika_phone
            """,
            (int(user_id), now, now, (name or "").strip(), (phone or "").strip()),
        )


def clear_user_rubika_profile(user_id: int) -> None:
    with _tx() as conn:
        conn.execute(
            "UPDATE users SET rubika_name = NULL, rubika_phone = NULL WHERE user_id = ?",
            (int(user_id),),
        )


def is_user_banned(user_id: int) -> bool:
    with _ro() as conn:
        row = conn.execute("SELECT is_banned FROM users WHERE user_id = ?", (int(user_id),)).fetchone()
    return bool(row and row["is_banned"])


def set_user_banned(user_id: int, banned: bool) -> None:
    now = time.time()
    with _tx() as conn:
        conn.execute(
            """
            INSERT INTO users(user_id, first_seen, last_seen, is_banned)
            VALUES(?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                last_seen = excluded.last_seen,
                is_banned = excluded.is_banned
            """,
            (int(user_id), now, now, 1 if banned else 0),
        )


def get_users_page(page: int = 0, page_size: int = 8) -> Tuple[List[Dict[str, Any]], int]:
    page = max(int(page), 0)
    page_size = max(int(page_size), 1)
    offset = page * page_size
    placeholders = ",".join("?" for _ in SLOT_STATUSES)
    with _ro() as conn:
        total = int(conn.execute("SELECT COUNT(*) FROM users").fetchone()[0])
        rows = conn.execute(
            f"""
            SELECT
                u.user_id,
                u.rubika_name,
                u.rubika_phone,
                u.tg_name,
                u.tg_username,
                u.is_banned,
                u.is_vip,
                u.last_seen,
                SUM(CASE WHEN t.status = 'done' THEN 1 ELSE 0 END) AS done_cnt,
                SUM(CASE WHEN t.status IN ('failed_upload', 'failed_final', 'failed') THEN 1 ELSE 0 END) AS failed_cnt,
                SUM(CASE WHEN t.status IN ({placeholders}) THEN 1 ELSE 0 END) AS active_cnt,
                COALESCE(SUM(CASE WHEN t.status = 'done' THEN t.file_size ELSE 0 END), 0) AS bytes_ul
            FROM users u
            LEFT JOIN tasks t ON t.user_id = u.user_id
            GROUP BY u.user_id
            ORDER BY active_cnt DESC, u.last_seen DESC
            LIMIT ? OFFSET ?
            """,
            (*SLOT_STATUSES, page_size, offset),
        ).fetchall()
    return [dict(r) for r in rows], total


def format_relative_fa(timestamp: Optional[float]) -> str:
    if not timestamp:
        return "نامشخص"
    diff = max(int(time.time() - float(timestamp)), 0)
    if diff < 60:
        return "لحظاتی پیش"
    if diff < 3600:
        return f"{fa_num(diff // 60)} دقیقه پیش"
    if diff < 86400:
        return f"{fa_num(diff // 3600)} ساعت پیش"
    return f"{fa_num(diff // 86400)} روز پیش"


def get_user_detail(user_id: int) -> Optional[Dict[str, Any]]:
    cutoff_24h = time.time() - 86400
    with _ro() as conn:
        row = conn.execute(
            """
            SELECT
                u.user_id,
                u.first_seen,
                u.last_seen,
                u.rubika_name,
                u.rubika_phone,
                u.tg_name,
                u.tg_username,
                u.is_banned,
                u.is_vip,
                COUNT(t.id) AS total_tasks,
                SUM(CASE WHEN t.status = 'done' THEN 1 ELSE 0 END) AS done_cnt,
                SUM(CASE WHEN t.status IN ('failed_upload', 'failed_final', 'failed') THEN 1 ELSE 0 END) AS failed_cnt,
                SUM(CASE WHEN t.status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled_cnt,
                COALESCE(SUM(CASE WHEN t.status = 'done' THEN t.file_size ELSE 0 END), 0) AS bytes_ul,
                COALESCE(SUM(CASE WHEN t.status = 'done' THEN t.ul_duration ELSE 0 END), 0) AS sec_ul
            FROM users u
            LEFT JOIN tasks t ON t.user_id = u.user_id
            WHERE u.user_id = ?
            GROUP BY u.user_id
            """,
            (int(user_id),),
        ).fetchone()
        if row is None:
            return None
        used_row = conn.execute(
            """
            SELECT COALESCE(SUM(CASE WHEN original_size > 0 THEN original_size ELSE file_size END), 0) AS used
            FROM tasks
            WHERE user_id = ?
              AND created_at >= ?
              AND cancel_requested = 0
              AND status IN ('waiting_download', 'downloading', 'queued', 'uploading', 'done')
            """,
            (int(user_id), cutoff_24h),
        ).fetchone()
    d = dict(row)
    d["active_task"] = get_user_slot_task(user_id)
    d["used_24h_bytes"] = int(used_row["used"]) if used_row else 0
    sec_ul = float(d.get("sec_ul") or 0.0)
    d["avg_ul_speed"] = (float(d.get("bytes_ul") or 0) / sec_ul) if sec_ul > 0 else 0.0
    return d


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
    file_size: int,
    user_session: str,
    zip_enabled: bool,
    split_enabled: bool,
    split_part_mb: int,
    split_part_bytes: int,
    total_parts: int,
    status_msg_id: Optional[int] = None,
    replace_existing: bool = False,
    safe_mode: bool = False,
    zip_password: str = "",
) -> Tuple[Optional[int], Optional[Dict[str, Any]]]:
    now = time.time()
    clean_name = safe_filename(file_name)
    placeholders = ",".join("?" for _ in SLOT_STATUSES)
    parts_json = json.dumps(make_initial_parts_state(total_parts))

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
                        current_part = 0,
                        finished_at = ?
                    WHERE id = ?
                    """,
                    (now, old_task["id"]),
                )
            else:
                conn.execute(
                    "UPDATE tasks SET cancel_requested = 1, delete_requested = 1 WHERE id = ?",
                    (old_task["id"],),
                )

        cur = conn.execute(
            """
            INSERT INTO tasks(
                user_id, chat_id, original_msg_id, status_msg_id,
                file_name, caption, original_size, file_size,
                user_session,
                zip_enabled, safe_mode, zip_password, split_enabled, split_part_mb,
                split_part_bytes, total_parts, uploaded_parts, current_part, failed_part,
                parts_state_json, status, created_at
            )
            VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, 0, ?, 'waiting_download', ?)
            """,
            (
                int(user_id),
                int(chat_id),
                int(original_msg_id),
                int(status_msg_id) if status_msg_id else None,
                clean_name,
                caption or "",
                int(file_size or 0),
                int(file_size or 0),
                user_session or "",
                1 if zip_enabled else 0,
                1 if safe_mode else 0,
                str(zip_password or ""),
                1 if split_enabled else 0,
                int(split_part_mb or DEFAULT_SPLIT_PART_MB),
                int(split_part_bytes or 0),
                max(int(total_parts or 1), 1),
                parts_json,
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
    stored_name: str,
    file_path: str,
    file_size: int,
    split_part_bytes: int,
    total_parts: int,
) -> Optional[int]:
    now = time.time()
    total_parts = max(int(total_parts or 1), 1)
    parts_json = json.dumps(make_initial_parts_state(total_parts))
    with _tx() as conn:
        row = conn.execute(
            "SELECT status, cancel_requested FROM tasks WHERE id = ?",
            (int(task_id),),
        ).fetchone()
        if row is None:
            return None

        if row["cancel_requested"] or row["status"] == "cancelled":
            conn.execute(
                "UPDATE tasks SET status = 'cancelled', finished_at = ?, file_size = ? WHERE id = ?",
                (now, int(file_size), int(task_id)),
            )
            return None

        conn.execute(
            """
            UPDATE tasks
            SET status = 'queued',
                stored_name = ?,
                file_path = ?,
                file_size = ?,
                split_part_bytes = ?,
                total_parts = ?,
                uploaded_parts = 0,
                current_part = 0,
                failed_part = 0,
                parts_state_json = ?,
                error_code = NULL,
                error_stage = NULL,
                error_text = NULL,
                queued_at = ?
            WHERE id = ?
            """,
            (
                stored_name,
                str(file_path),
                int(file_size),
                int(split_part_bytes or 0),
                total_parts,
                parts_json,
                now,
                int(task_id),
            ),
        )
        pos, _ = _queue_position_on_conn(conn, task_id)
        return pos or 1


def claim_next_upload() -> Optional[Dict[str, Any]]:
    now = time.time()
    with _tx() as conn:
        paused = conn.execute(
            "SELECT key, value FROM settings WHERE key IN ('global_uploads_paused', 'global_bot_enabled', 'global_ul_cooldown_until')"
        ).fetchall()
        pmap = {r["key"]: r["value"] for r in paused}
        if pmap.get("global_uploads_paused") == "1" or pmap.get("global_bot_enabled") == "0":
            return None
        try:
            if float(pmap.get("global_ul_cooldown_until") or 0.0) > now:
                return None
        except Exception:
            pass

        busy = conn.execute("SELECT id FROM tasks WHERE status = 'uploading' LIMIT 1").fetchone()
        if busy is not None:
            return None

        rows = conn.execute(
            """
            SELECT * FROM tasks
            WHERE status = 'queued'
            ORDER BY queued_at ASC, id ASC
            """
        ).fetchall()
        if not rows:
            return None

        live_rows = []
        for r in rows:
            if r["cancel_requested"]:
                conn.execute(
                    "UPDATE tasks SET status = 'cancelled', zip_password = '', caption = '', file_path = NULL, finished_at = ? WHERE id = ?",
                    (now, r["id"]),
                )
            elif float(r["retry_after"] or 0.0) <= now:
                live_rows.append(r)
        if not live_rows:
            return None

        oldest_q = float(live_rows[0]["queued_at"] or live_rows[0]["created_at"] or now)
        window_rows = [
            r for r in live_rows
            if (float(r["queued_at"] or r["created_at"] or now) - oldest_q) <= 300.0
        ]
        chosen = min(
            window_rows,
            key=lambda r: (
                float(r["last_part_at"] or 0.0),
                float(r["queued_at"] or r["created_at"] or 0.0),
                int(r["id"]),
            ),
        )

        conn.execute(
            "UPDATE tasks SET status = 'uploading', ul_started_at = ? WHERE id = ?",
            (now, chosen["id"]),
        )
        updated = conn.execute("SELECT * FROM tasks WHERE id = ?", (chosen["id"],)).fetchone()
        return _row_to_dict(updated)


def has_other_queued_tasks(exclude_task_id: int) -> bool:
    with _ro() as conn:
        row = conn.execute(
            "SELECT id FROM tasks WHERE status = 'queued' AND id != ? AND cancel_requested = 0 LIMIT 1",
            (int(exclude_task_id),),
        ).fetchone()
    return row is not None


def yield_task_to_queue(
    task_id: int,
    parts_state: Dict[str, str],
    total_parts: int,
    ul_duration: float,
) -> bool:
    """Releases a multi-part task back to the queue after completing a part so other users interleave."""
    now = time.time()
    done_cnt, _, _ = count_parts_state(parts_state, total_parts)
    with _tx() as conn:
        cur = conn.execute(
            """
            UPDATE tasks
            SET status = 'queued',
                total_parts = ?,
                uploaded_parts = ?,
                current_part = 0,
                parts_state_json = ?,
                ul_duration = ?,
                last_part_at = ?,
                auto_retries = 0,
                retry_after = 0
            WHERE id = ? AND status = 'uploading' AND cancel_requested = 0 AND delete_requested = 0
            """,
            (int(total_parts), done_cnt, json.dumps(parts_state), float(ul_duration), now, int(task_id)),
        )
        return cur.rowcount > 0


def requeue_task_for_retry(
    task_id: int,
    parts_state: Dict[str, str],
    total_parts: int,
    ul_duration: float,
    auto_retries: int,
    backoff_sec: float,
    error_code: str,
    error_text: str,
) -> bool:
    """Places a failed upload back into the queue with backoff so other users continue."""
    now = time.time()
    done_cnt, _, _ = count_parts_state(parts_state, total_parts)
    with _tx() as conn:
        cur = conn.execute(
            """
            UPDATE tasks
            SET status = 'queued',
                total_parts = ?,
                uploaded_parts = ?,
                current_part = 0,
                parts_state_json = ?,
                ul_duration = ?,
                last_part_at = ?,
                auto_retries = ?,
                retry_after = ?,
                error_code = ?,
                error_text = ?
            WHERE id = ? AND status = 'uploading' AND cancel_requested = 0 AND delete_requested = 0
            """,
            (
                int(total_parts),
                done_cnt,
                json.dumps(parts_state),
                float(ul_duration),
                now,
                int(auto_retries),
                now + max(float(backoff_sec), 1.0),
                error_code,
                (error_text or "")[:1000],
                int(task_id),
            ),
        )
        return cur.rowcount > 0


def get_remaining_bytes_for_task(task: Dict[str, Any]) -> Tuple[int, int]:
    """Returns (remaining_bytes, remaining_parts) for a task."""
    total_parts = max(int(task.get("total_parts") or 1), 1)
    done_cnt = min(max(int(task.get("uploaded_parts") or 0), 0), total_parts)
    rem_parts = max(total_parts - done_cnt, 0)
    file_size = max(int(task.get("file_size") or 0), 0)
    if total_parts <= 1 or rem_parts == 0:
        return (file_size if rem_parts > 0 else 0), rem_parts
    slice_bytes = int(task.get("split_part_bytes") or 0)
    if slice_bytes <= 0:
        return int(file_size * (rem_parts / total_parts)), rem_parts
    p_state = parse_parts_state(task.get("parts_state_json"), total_parts, done_cnt)
    rem_bytes = 0
    for i in range(1, total_parts + 1):
        if p_state.get(str(i), "pending") != "done":
            start = (i - 1) * slice_bytes
            rem_bytes += min(slice_bytes, max(file_size - start, 0))
    return rem_bytes, rem_parts


def prioritize_queued_task(task_id: int) -> Tuple[bool, str, Optional[Dict[str, Any]]]:
    """Moves a queued task to the front of the FIFO upload queue."""
    with _tx() as conn:
        row = conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone()
        if row is None:
            return False, "not_found", None
        if row["status"] != "queued":
            return False, "not_queued", dict(row)
        min_row = conn.execute(
            "SELECT MIN(queued_at) AS min_q FROM tasks WHERE status = 'queued'"
        ).fetchone()
        min_q = float(min_row["min_q"]) if min_row and min_row["min_q"] is not None else time.time()
        new_q = min_q - 1.0
        conn.execute("UPDATE tasks SET queued_at = ? WHERE id = ?", (new_q, int(task_id)))
        updated = dict(conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone())
        pos, total = _queue_position_on_conn(conn, task_id)
        updated["queue_pos"] = pos
        updated["total_queued"] = total
        return True, "prioritized", updated


def update_task_parts_state(
    task_id: int,
    parts_state: Dict[str, str],
    total_parts: int,
    current_part: int,
    ul_duration: Optional[float] = None,
) -> None:
    done_cnt, _, _ = count_parts_state(parts_state, total_parts)
    parts_json = json.dumps(parts_state)
    with _tx() as conn:
        if ul_duration is not None:
            conn.execute(
                """
                UPDATE tasks
                SET total_parts = ?,
                    uploaded_parts = ?,
                    current_part = ?,
                    parts_state_json = ?,
                    ul_duration = ?
                WHERE id = ?
                """,
                (int(total_parts), done_cnt, int(current_part), parts_json, float(ul_duration), int(task_id)),
            )
        else:
            conn.execute(
                """
                UPDATE tasks
                SET total_parts = ?,
                    uploaded_parts = ?,
                    current_part = ?,
                    parts_state_json = ?
                WHERE id = ?
                """,
                (int(total_parts), done_cnt, int(current_part), parts_json, int(task_id)),
            )


def update_task_split_plan(
    task_id: int,
    split_part_bytes: int,
    total_parts: int,
    parts_state: Dict[str, str],
) -> None:
    done_cnt, _, _ = count_parts_state(parts_state, total_parts)
    with _tx() as conn:
        conn.execute(
            """
            UPDATE tasks
            SET split_part_bytes = ?,
                total_parts = ?,
                uploaded_parts = ?,
                parts_state_json = ?
            WHERE id = ?
            """,
            (int(split_part_bytes), int(total_parts), done_cnt, json.dumps(parts_state), int(task_id)),
        )


def mark_task_done(
    task_id: int,
    ul_duration: float,
    total_parts: int,
    parts_state: Dict[str, str],
) -> bool:
    now = time.time()
    parts_json = json.dumps(parts_state)
    with _tx() as conn:
        cur = conn.execute(
            """
            UPDATE tasks
            SET status = 'done',
                total_parts = ?,
                uploaded_parts = ?,
                current_part = 0,
                failed_part = 0,
                parts_state_json = ?,
                ul_duration = ?,
                finished_at = ?,
                zip_password = '',
                caption = '',
                file_path = NULL,
                error_code = NULL,
                error_stage = NULL,
                error_text = NULL
            WHERE id = ? AND status = 'uploading' AND cancel_requested = 0 AND delete_requested = 0
            """,
            (int(total_parts), int(total_parts), parts_json, float(ul_duration), now, int(task_id)),
        )
        return cur.rowcount > 0


def mark_task_failed_retryable(
    task_id: int,
    error_code: str,
    error_text: str,
    parts_state: Dict[str, str],
    total_parts: int,
    failed_part: int,
    ul_duration: float,
) -> bool:
    now = time.time()
    done_cnt, _, _ = count_parts_state(parts_state, total_parts)
    parts_json = json.dumps(parts_state)
    with _tx() as conn:
        cur = conn.execute(
            """
            UPDATE tasks
            SET status = 'failed_upload',
                error_code = ?,
                error_stage = 'upload',
                error_text = ?,
                total_parts = ?,
                uploaded_parts = ?,
                current_part = 0,
                failed_part = ?,
                parts_state_json = ?,
                ul_duration = ?,
                cancel_requested = 0,
                finished_at = ?
            WHERE id = ? AND status = 'uploading' AND delete_requested = 0
            """,
            (
                str(error_code or "unknown"),
                str(error_text or "")[:600],
                int(total_parts),
                done_cnt,
                int(failed_part),
                parts_json,
                float(ul_duration),
                now,
                int(task_id),
            ),
        )
        if cur.rowcount > 0:
            return True
        conn.execute(
            """
            UPDATE tasks
            SET status = 'cancelled',
                cancel_requested = 1,
                current_part = 0,
                finished_at = ?
            WHERE id = ? AND status = 'uploading' AND delete_requested = 1
            """,
            (now, int(task_id)),
        )
        return False


def mark_task_failed_final(
    task_id: int,
    error_code: str,
    error_text: str,
    stage: str = "download",
) -> None:
    now = time.time()
    with _tx() as conn:
        conn.execute(
            """
            UPDATE tasks
            SET status = 'failed_final',
                error_code = ?,
                error_stage = ?,
                error_text = ?,
                zip_password = '',
                caption = '',
                file_path = NULL,
                current_part = 0,
                finished_at = ?
            WHERE id = ?
            """,
            (str(error_code or "unknown"), stage, str(error_text or "")[:600], now, int(task_id)),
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
                zip_password = '',
                caption = '',
                file_path = NULL,
                current_part = 0,
                finished_at = ?
            WHERE id = ?
            """,
            (now, int(task_id)),
        )


def retry_failed_task(
    task_id: int,
    requester_id: int,
    is_admin: bool = False,
) -> Tuple[bool, str, Optional[Dict[str, Any]]]:
    now = time.time()
    with _tx() as conn:
        row = conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone()
        if row is None:
            return False, "not_found", None
        if not is_admin and int(row["user_id"]) != int(requester_id):
            return False, "forbidden", dict(row)
        if row["status"] != "failed_upload":
            return False, "not_retryable", dict(row)

        total_parts = max(int(row["total_parts"] or 1), 1)
        state = parse_parts_state(row["parts_state_json"], total_parts, int(row["uploaded_parts"] or 0))
        for k, v in state.items():
            if v == "failed":
                state[k] = "pending"
        done_cnt, _, _ = count_parts_state(state, total_parts)

        conn.execute(
            """
            UPDATE tasks
            SET status = 'queued',
                cancel_requested = 0,
                delete_requested = 0,
                failed_part = 0,
                uploaded_parts = ?,
                parts_state_json = ?,
                error_code = NULL,
                error_stage = NULL,
                error_text = NULL,
                auto_retries = 0,
                retry_after = 0,
                queued_at = ?,
                finished_at = NULL
            WHERE id = ?
            """,
            (done_cnt, json.dumps(state), now, int(task_id)),
        )
        updated = dict(conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone())
        pos, total = _queue_position_on_conn(conn, task_id)
        updated["queue_pos"] = pos
        updated["total_queued"] = total
        return True, "requeued", updated


def retry_all_failed_tasks() -> List[Dict[str, Any]]:
    """Requeues all failed_upload tasks in FIFO order."""
    now = time.time()
    requeued: List[Dict[str, Any]] = []
    with _tx() as conn:
        rows = conn.execute(
            "SELECT * FROM tasks WHERE status = 'failed_upload' ORDER BY id ASC"
        ).fetchall()
        for row in rows:
            total_parts = max(int(row["total_parts"] or 1), 1)
            state = parse_parts_state(row["parts_state_json"], total_parts, int(row["uploaded_parts"] or 0))
            for k, v in state.items():
                if v == "failed":
                    state[k] = "pending"
            done_cnt, _, _ = count_parts_state(state, total_parts)
            conn.execute(
                """
                UPDATE tasks
                SET status = 'queued',
                    cancel_requested = 0,
                    delete_requested = 0,
                    failed_part = 0,
                    uploaded_parts = ?,
                    parts_state_json = ?,
                    error_code = NULL,
                    error_stage = NULL,
                    error_text = NULL,
                    auto_retries = 0,
                    retry_after = 0,
                    queued_at = ?,
                    finished_at = NULL
                WHERE id = ?
                """,
                (done_cnt, json.dumps(state), now, int(row["id"])),
            )
            updated = dict(conn.execute("SELECT * FROM tasks WHERE id = ?", (int(row["id"]),)).fetchone())
            pos, total = _queue_position_on_conn(conn, int(row["id"]))
            updated["queue_pos"] = pos
            updated["total_queued"] = total
            requeued.append(updated)
    return requeued


def request_cancel_or_delete(
    task_id: int,
    requester_id: int,
    is_admin: bool = False,
) -> Tuple[bool, str, Optional[Dict[str, Any]]]:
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
                        error_text = 'Rubika session removed',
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


def _queue_position_on_conn(conn: sqlite3.Connection, task_id: int) -> Tuple[int, int]:
    rows = conn.execute(
        """
        SELECT id, queued_at, created_at, last_part_at
        FROM tasks
        WHERE status = 'queued' AND cancel_requested = 0
        ORDER BY queued_at ASC, id ASC
        """
    ).fetchall()
    total = len(rows)
    if total == 0:
        return 0, 0
    remaining = list(rows)
    order: List[int] = []
    while remaining:
        oldest_q = float(remaining[0]["queued_at"] or remaining[0]["created_at"] or 0.0)
        window = [
            r for r in remaining
            if (float(r["queued_at"] or r["created_at"] or 0.0) - oldest_q) <= 300.0
        ]
        chosen = min(
            window,
            key=lambda r: (
                float(r["last_part_at"] or 0.0),
                float(r["queued_at"] or r["created_at"] or 0.0),
                int(r["id"]),
            ),
        )
        order.append(int(chosen["id"]))
        remaining.remove(chosen)
    tid = int(task_id)
    if tid not in order:
        return 0, total
    return order.index(tid) + 1, total


def get_task(task_id: int) -> Optional[Dict[str, Any]]:
    with _ro() as conn:
        row = conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone()
        if row is None:
            return None
        d = dict(row)
        pos, total = _queue_position_on_conn(conn, d["id"])
        d["queue_pos"] = pos
        d["total_queued"] = total
        return d


def get_queue_position(task_id: int) -> Tuple[int, int]:
    with _ro() as conn:
        return _queue_position_on_conn(conn, task_id)


def get_queued_tasks_with_positions() -> List[Dict[str, Any]]:
    with _ro() as conn:
        rows = conn.execute(
            """
            SELECT * FROM tasks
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
        queued_sorted = sorted(
            (t for t in tasks if t["status"] == "queued"),
            key=lambda t: (t.get("queued_at") or 0.0, t["id"]),
        )
        pos_map = {t["id"]: idx for idx, t in enumerate(queued_sorted, start=1)}
        total_queued = len(pos_map)
        for t in tasks:
            t["queue_pos"] = pos_map.get(t["id"], 0)
            t["total_queued"] = total_queued
        return tasks


def get_all_kept_file_paths() -> Set[str]:
    placeholders = ",".join("?" for _ in SLOT_STATUSES)
    with _ro() as conn:
        rows = conn.execute(
            f"SELECT file_path FROM tasks WHERE status IN ({placeholders}) AND file_path IS NOT NULL",
            SLOT_STATUSES,
        ).fetchall()
    return {str(Path(r["file_path"]).resolve()) for r in rows if r["file_path"]}


def get_queue_counts() -> Dict[str, Any]:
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
        counts: Dict[str, Any] = {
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
        counts["paused"] = are_uploads_paused()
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
                total_parts = max(int(d.get("total_parts") or 1), 1)
                state = parse_parts_state(d.get("parts_state_json"), total_parts, int(d.get("uploaded_parts") or 0))
                for k, v in state.items():
                    if v == "failed":
                        state[k] = "pending"
                done_cnt, _, _ = count_parts_state(state, total_parts)
                conn.execute(
                    """
                    UPDATE tasks
                    SET status = 'queued',
                        current_part = 0,
                        uploaded_parts = ?,
                        parts_state_json = ?,
                        ul_started_at = NULL
                    WHERE id = ?
                    """,
                    (done_cnt, json.dumps(state), d["id"]),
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


def get_user_tasks_page(
    user_id: int,
    page: int = 0,
    page_size: int = 6,
) -> Tuple[List[Dict[str, Any]], int]:
    page = max(int(page), 0)
    page_size = max(int(page_size), 1)
    offset = page * page_size
    placeholders = ",".join("?" for _ in SLOT_STATUSES)
    with _ro() as conn:
        total = int(
            conn.execute("SELECT COUNT(*) FROM tasks WHERE user_id = ?", (int(user_id),)).fetchone()[0]
        )
        rows = conn.execute(
            f"""
            SELECT id, file_name, stored_name, original_size, file_size,
                   status, total_parts, uploaded_parts, ul_duration,
                   zip_enabled, created_at, finished_at
            FROM tasks
            WHERE user_id = ?
            ORDER BY
                CASE WHEN status IN ({placeholders}) THEN 0 ELSE 1 END ASC,
                id DESC
            LIMIT ? OFFSET ?
            """,
            (int(user_id), *SLOT_STATUSES, page_size, offset),
        ).fetchall()
    return [dict(r) for r in rows], total


def purge_user_sensitive_data(user_id: int) -> None:
    """Removes cached Rubika profile and user task history/metadata on session deletion."""
    with _tx() as conn:
        conn.execute(
            "UPDATE users SET rubika_name = NULL, rubika_phone = NULL WHERE user_id = ?",
            (int(user_id),),
        )
        conn.execute("DELETE FROM tasks WHERE user_id = ?", (int(user_id),))


def get_simple_stats() -> Dict[str, Any]:
    cutoff_24h = time.time() - 86400
    with _ro() as conn:
        total_users = int(conn.execute("SELECT COUNT(*) FROM users").fetchone()[0])
        banned_users = int(conn.execute("SELECT COUNT(*) FROM users WHERE is_banned = 1").fetchone()[0])
        vip_users = int(conn.execute("SELECT COUNT(*) FROM users WHERE is_vip = 1").fetchone()[0])
        active_24h = int(
            conn.execute("SELECT COUNT(*) FROM users WHERE last_seen >= ?", (cutoff_24h,)).fetchone()[0]
        )

        status_rows = conn.execute(
            "SELECT status, COUNT(*) AS cnt FROM tasks GROUP BY status"
        ).fetchall()
        done_cnt = 0
        failed_cnt = 0
        cancelled_cnt = 0
        counts: Dict[str, Any] = {
            "waiting_download": 0,
            "downloading": 0,
            "queued": 0,
            "uploading": 0,
            "failed_upload": 0,
        }
        for r in status_rows:
            st = r["status"]
            cnt = int(r["cnt"])
            if st in counts:
                counts[st] = cnt
            elif st == "done":
                done_cnt += cnt
            elif st == "cancelled":
                cancelled_cnt += cnt
            if st in ("failed_upload", "failed_final", "failed"):
                failed_cnt += cnt

        counts["active_total"] = (
            counts["waiting_download"]
            + counts["downloading"]
            + counts["queued"]
            + counts["uploading"]
        )
        paused_row = conn.execute(
            "SELECT value FROM settings WHERE key = 'global_uploads_paused'"
        ).fetchone()
        counts["paused"] = bool(paused_row and paused_row["value"] == "1")

        ul_agg = conn.execute(
            """
            SELECT
                COALESCE(SUM(file_size), 0) AS total_bytes,
                COALESCE(SUM(ul_duration), 0) AS total_seconds,
                COALESCE(SUM(total_parts), 0) AS total_parts
            FROM tasks
            WHERE status = 'done'
            """
        ).fetchone()
        agg_24h = conn.execute(
            """
            SELECT
                COUNT(*) AS done_24h,
                COALESCE(SUM(file_size), 0) AS bytes_24h
            FROM tasks
            WHERE status = 'done' AND finished_at >= ?
            """,
            (cutoff_24h,),
        ).fetchone()
        total_ul_bytes = int(ul_agg["total_bytes"]) if ul_agg else 0
        total_ul_sec = float(ul_agg["total_seconds"]) if ul_agg else 0.0
        total_parts_ul = int(ul_agg["total_parts"]) if ul_agg else 0
        avg_ul_speed = (total_ul_bytes / total_ul_sec) if total_ul_sec > 0 else 0.0
        done_24h = int(agg_24h["done_24h"]) if agg_24h else 0
        bytes_24h = int(agg_24h["bytes_24h"]) if agg_24h else 0

    return {
        "total_users": total_users,
        "banned_users": banned_users,
        "vip_users": vip_users,
        "active_24h": active_24h,
        "done": done_cnt,
        "failed": failed_cnt,
        "cancelled": cancelled_cnt,
        "done_24h": done_24h,
        "bytes_24h": bytes_24h,
        "total_ul_bytes": total_ul_bytes,
        "total_parts_ul": total_parts_ul,
        "avg_ul_speed": avg_ul_speed,
        "counts": counts,
    }