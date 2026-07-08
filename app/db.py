import os
import re
import sqlite3
import hashlib
import threading
import time
from .config import get_settings
from .utils import now_iso

try:
    import psycopg
    from psycopg.rows import dict_row
except Exception:  # psycopg is only required when DB_ENGINE=postgres
    psycopg = None
    dict_row = None


_DB_WRITE_LOCK = threading.RLock()
_DB_MAX_RETRY = 12


def _is_sqlite_lock_error(exc):
    message = str(exc).lower()
    return "database is locked" in message or "database table is locked" in message or "database schema is locked" in message


def _sleep_for_retry(attempt):
    # Short exponential backoff. This lets the UI wait for the background sender
    # instead of crashing with sqlite3.OperationalError: database is locked.
    time.sleep(min(0.15 * (attempt + 1), 2.0))


def _run_with_retry(func, write=False):
    last_exc = None
    for attempt in range(_DB_MAX_RETRY):
        try:
            if write:
                with _DB_WRITE_LOCK:
                    return func()
            return func()
        except sqlite3.OperationalError as exc:
            last_exc = exc
            if not _is_sqlite_lock_error(exc) or attempt >= _DB_MAX_RETRY - 1:
                raise
            _sleep_for_retry(attempt)
    raise last_exc


def _hash_password(password):
    password = password or ""
    salt = os.urandom(16).hex()
    digest = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), salt.encode("utf-8"), 200000
    ).hex()
    return "pbkdf2_sha256${}${}".format(salt, digest)


def db_engine():
    settings = get_settings()
    engine = (getattr(settings, "db_engine", "") or "").strip().lower()
    if engine in ("postgres", "postgresql", "pg"):
        return "postgres"
    if engine == "auto" and (getattr(settings, "database_url", "") or "").lower().startswith(("postgres://", "postgresql://")):
        return "postgres"
    return "sqlite"


def is_postgres():
    return db_engine() == "postgres"


def db_path():
    path = get_settings().database_path
    folder = os.path.dirname(path)
    if folder:
        os.makedirs(folder, exist_ok=True)
    return path


def _translate_sql_for_postgres(sql):
    sql = str(sql)
    stripped = sql.strip()
    # SQLite-specific insert helpers used throughout the existing codebase.
    is_insert_ignore = bool(re.match(r"(?is)^INSERT\s+OR\s+IGNORE\s+INTO\s+", stripped))
    is_insert_replace_summary = bool(re.match(r"(?is)^INSERT\s+OR\s+REPLACE\s+INTO\s+schedule_plan_summary\s+", stripped))
    sql = re.sub(r"(?is)^\s*INSERT\s+OR\s+IGNORE\s+INTO\s+", "INSERT INTO ", sql)
    sql = re.sub(r"(?is)^\s*INSERT\s+OR\s+REPLACE\s+INTO\s+", "INSERT INTO ", sql)
    sql = sql.replace("?", "%s")
    sql = re.sub(r"(?is)date\('now','localtime'\)", "CURRENT_DATE::text", sql)
    sql = re.sub(r"(?is)GROUP_CONCAT\(([^,]+),\s*'([^']*)'\)", r"STRING_AGG(\1::text, '\2')", sql)
    sql = sql.replace("MAX(0,", "GREATEST(0,")
    if is_insert_replace_summary and "ON CONFLICT" not in sql.upper():
        sql += """
        ON CONFLICT (tag_id, task_id, channel_id, from_email) DO UPDATE SET
            from_name=EXCLUDED.from_name,
            total_count=EXCLUDED.total_count,
            pending_count=EXCLUDED.pending_count,
            sending_count=EXCLUDED.sending_count,
            sent_count=EXCLUDED.sent_count,
            failed_count=EXCLUDED.failed_count,
            backtest_count=EXCLUDED.backtest_count,
            first_scheduled_at=EXCLUDED.first_scheduled_at,
            last_scheduled_at=EXCLUDED.last_scheduled_at,
            updated_at=EXCLUDED.updated_at
        """
    elif is_insert_ignore and "ON CONFLICT" not in sql.upper():
        sql += " ON CONFLICT DO NOTHING"
    return sql


class _PgCursor:
    def __init__(self, cursor):
        self._cursor = cursor
        self._lastrowid = None

    def execute(self, sql, params=None):
        self._lastrowid = None
        sql2 = _translate_sql_for_postgres(sql)
        if _pg_insert_can_return_id(sql2):
            sql2 = sql2.rstrip().rstrip(";") + " RETURNING id"
            self._cursor.execute(sql2, params or ())
            row = self._cursor.fetchone()
            if row:
                self._lastrowid = row.get("id") if isinstance(row, dict) else row[0]
        else:
            self._cursor.execute(sql2, params or ())
        return self

    def executemany(self, sql, rows):
        self._lastrowid = None
        sql2 = _translate_sql_for_postgres(sql)
        self._cursor.executemany(sql2, rows or [])
        return self

    def fetchone(self):
        return self._cursor.fetchone()

    def fetchall(self):
        return self._cursor.fetchall()

    @property
    def rowcount(self):
        return self._cursor.rowcount

    @property
    def lastrowid(self):
        return self._lastrowid


class _PgConnection:
    def __init__(self, conn):
        self._conn = conn

    def cursor(self):
        return _PgCursor(self._conn.cursor())

    def execute(self, sql, params=None):
        cur = self.cursor()
        cur.execute(sql, params or ())
        return cur

    def commit(self):
        return self._conn.commit()

    def rollback(self):
        return self._conn.rollback()

    def close(self):
        return self._conn.close()


def get_conn():
    settings = get_settings()
    if is_postgres():
        if psycopg is None:
            raise RuntimeError("psycopg is not installed. Run: pip install 'psycopg[binary]'")
        url = getattr(settings, "database_url", "") or os.getenv("DATABASE_URL")
        if not url:
            raise RuntimeError("DATABASE_URL is required when DB_ENGINE=postgres")
        conn = psycopg.connect(url, row_factory=dict_row, connect_timeout=15)
        return _PgConnection(conn)

    # Windows + SQLite + parallel sender threads can easily contend on writes.
    # A longer timeout plus busy_timeout prevents normal UI actions such as
    # start/pause from failing while the background sender is flushing logs.
    conn = sqlite3.connect(db_path(), timeout=120, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=120000")
    conn.execute("PRAGMA foreign_keys=ON")
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
    except sqlite3.OperationalError:
        pass
    return conn


def init_db_sqlite():
    conn = get_conn()
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS tags (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT UNIQUE NOT NULL,
            service_type TEXT NOT NULL,
            status TEXT DEFAULT 'active',
            remark TEXT,
            created_at TEXT,
            updated_at TEXT
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS proxies (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT UNIQUE NOT NULL,
            proxy_url_protected TEXT,
            status TEXT DEFAULT 'active',
            last_test_result TEXT,
            created_at TEXT,
            updated_at TEXT
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS send_channels (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            tag_id INTEGER NOT NULL,
            name TEXT NOT NULL,
            api_key_protected TEXT NOT NULL,
            from_email TEXT NOT NULL,
            from_name TEXT,
            proxy_id INTEGER,
            daily_limit INTEGER DEFAULT 500,
            status TEXT DEFAULT 'active',
            api_401_count INTEGER DEFAULT 0,
            last_401_at TEXT,
            api_dead_confirmed_at TEXT,
            api_dead_reason TEXT,
            last_validation_at TEXT,
            last_validation_result TEXT,
            created_at TEXT,
            updated_at TEXT
        )
    """)
    channel_cols = {row[1] for row in cur.execute("PRAGMA table_info(send_channels)").fetchall()}
    if "api_401_count" not in channel_cols:
        cur.execute("ALTER TABLE send_channels ADD COLUMN api_401_count INTEGER DEFAULT 0")
    if "last_401_at" not in channel_cols:
        cur.execute("ALTER TABLE send_channels ADD COLUMN last_401_at TEXT")
    if "api_dead_confirmed_at" not in channel_cols:
        cur.execute("ALTER TABLE send_channels ADD COLUMN api_dead_confirmed_at TEXT")
    if "api_dead_reason" not in channel_cols:
        cur.execute("ALTER TABLE send_channels ADD COLUMN api_dead_reason TEXT")
    if "last_validation_at" not in channel_cols:
        cur.execute("ALTER TABLE send_channels ADD COLUMN last_validation_at TEXT")
    if "last_validation_result" not in channel_cols:
        cur.execute("ALTER TABLE send_channels ADD COLUMN last_validation_result TEXT")

    cur.execute("""
        CREATE TABLE IF NOT EXISTS recipient_lists (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            tag_id INTEGER NOT NULL,
            name TEXT NOT NULL,
            list_group TEXT NOT NULL,
            status TEXT DEFAULT 'active',
            created_at TEXT,
            updated_at TEXT
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS recipients (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            list_id INTEGER NOT NULL,
            email TEXT NOT NULL,
            name TEXT,
            status TEXT DEFAULT 'active',
            created_at TEXT,
            UNIQUE(list_id, email)
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS recipient_pool (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            tag_id INTEGER NOT NULL,
            email TEXT NOT NULL,
            name TEXT,
            pool_type TEXT NOT NULL,
            status TEXT DEFAULT 'available',
            source_name TEXT,
            reserved_task_id INTEGER,
            reserved_schedule_id INTEGER,
            created_at TEXT,
            reserved_at TEXT,
            sent_at TEXT,
            updated_at TEXT,
            UNIQUE(tag_id, email, pool_type)
        )
    """)
    pool_cols = {row[1] for row in cur.execute("PRAGMA table_info(recipient_pool)").fetchall()}
    if "source_name" not in pool_cols:
        cur.execute("ALTER TABLE recipient_pool ADD COLUMN source_name TEXT")
    if "reserved_task_id" not in pool_cols:
        cur.execute("ALTER TABLE recipient_pool ADD COLUMN reserved_task_id INTEGER")
    if "reserved_schedule_id" not in pool_cols:
        cur.execute("ALTER TABLE recipient_pool ADD COLUMN reserved_schedule_id INTEGER")
    if "reserved_at" not in pool_cols:
        cur.execute("ALTER TABLE recipient_pool ADD COLUMN reserved_at TEXT")
    if "sent_at" not in pool_cols:
        cur.execute("ALTER TABLE recipient_pool ADD COLUMN sent_at TEXT")
    if "updated_at" not in pool_cols:
        cur.execute("ALTER TABLE recipient_pool ADD COLUMN updated_at TEXT")


    cur.execute("""
        CREATE TABLE IF NOT EXISTS template_groups (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            tag_id INTEGER NOT NULL,
            name TEXT NOT NULL,
            status TEXT DEFAULT 'active',
            created_at TEXT,
            updated_at TEXT
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS template_files (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            group_id INTEGER NOT NULL,
            filename TEXT NOT NULL,
            file_path TEXT NOT NULL,
            has_unsubscribe INTEGER DEFAULT 0,
            created_at TEXT
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS mail_tasks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            tag_id INTEGER NOT NULL,
            channel_id INTEGER NOT NULL,
            name TEXT NOT NULL,
            subject_template TEXT NOT NULL,
            template_group_id INTEGER NOT NULL,
            recipient_list_id INTEGER,
            batch1_list_id INTEGER NOT NULL,
            batch2_list_id INTEGER NOT NULL,
            batch1_start_days INTEGER DEFAULT 0,
            batch1_end_days INTEGER DEFAULT 3,
            batch2_start_days INTEGER DEFAULT 4,
            batch2_end_days INTEGER DEFAULT 30,
            status TEXT DEFAULT 'draft',
            created_at TEXT,
            updated_at TEXT
        )
    """)
    # Lightweight migration for builds before merged recipient lists.
    # Old SQLite files used batch1_list_id/batch2_list_id only. Keep those
    # columns for compatibility, but add recipient_list_id as the new semantic field.
    mail_task_cols = {row[1] for row in cur.execute("PRAGMA table_info(mail_tasks)").fetchall()}
    if "recipient_list_id" not in mail_task_cols:
        cur.execute("ALTER TABLE mail_tasks ADD COLUMN recipient_list_id INTEGER")
    if "task_type" not in mail_task_cols:
        cur.execute("ALTER TABLE mail_tasks ADD COLUMN task_type TEXT DEFAULT 'warmup'")
    if "regular_pool_type" not in mail_task_cols:
        cur.execute("ALTER TABLE mail_tasks ADD COLUMN regular_pool_type TEXT")
    if "regular_recipient_count" not in mail_task_cols:
        cur.execute("ALTER TABLE mail_tasks ADD COLUMN regular_recipient_count INTEGER DEFAULT 0")
    settings = get_settings()
    if "send_interval_min_ms" not in mail_task_cols:
        cur.execute("ALTER TABLE mail_tasks ADD COLUMN send_interval_min_ms INTEGER DEFAULT {}".format(int(settings.regular_send_interval_min_ms)))
    if "send_interval_max_ms" not in mail_task_cols:
        cur.execute("ALTER TABLE mail_tasks ADD COLUMN send_interval_max_ms INTEGER DEFAULT {}".format(int(settings.regular_send_interval_max_ms)))
    if "api_batch_size" not in mail_task_cols:
        cur.execute("ALTER TABLE mail_tasks ADD COLUMN api_batch_size INTEGER DEFAULT {}".format(int(settings.regular_api_batch_size)))
    if "worker_concurrency" not in mail_task_cols:
        cur.execute("ALTER TABLE mail_tasks ADD COLUMN worker_concurrency INTEGER DEFAULT {}".format(int(settings.regular_task_concurrency)))
    if "link_list_text" not in mail_task_cols:
        cur.execute("ALTER TABLE mail_tasks ADD COLUMN link_list_text TEXT")
    if "link_count" not in mail_task_cols:
        cur.execute("ALTER TABLE mail_tasks ADD COLUMN link_count INTEGER DEFAULT 0")
    if "regular_recipient_source_name" not in mail_task_cols:
        cur.execute("ALTER TABLE mail_tasks ADD COLUMN regular_recipient_source_name TEXT")
    if "subject_list_text" not in mail_task_cols:
        cur.execute("ALTER TABLE mail_tasks ADD COLUMN subject_list_text TEXT")
    if "subject_count" not in mail_task_cols:
        cur.execute("ALTER TABLE mail_tasks ADD COLUMN subject_count INTEGER DEFAULT 1")
    if "from_name_list_text" not in mail_task_cols:
        cur.execute("ALTER TABLE mail_tasks ADD COLUMN from_name_list_text TEXT")
    if "from_name_count" not in mail_task_cols:
        cur.execute("ALTER TABLE mail_tasks ADD COLUMN from_name_count INTEGER DEFAULT 0")
    if "backtest_interval_count" not in mail_task_cols:
        cur.execute("ALTER TABLE mail_tasks ADD COLUMN backtest_interval_count INTEGER DEFAULT {}".format(int(settings.regular_backtest_interval_count or 0)))
    if "backtest_email_list_text" not in mail_task_cols:
        cur.execute("ALTER TABLE mail_tasks ADD COLUMN backtest_email_list_text TEXT")
    if "backtest_email_count" not in mail_task_cols:
        cur.execute("ALTER TABLE mail_tasks ADD COLUMN backtest_email_count INTEGER DEFAULT 0")
    cur.execute("""
        UPDATE mail_tasks
        SET task_type = 'warmup'
        WHERE task_type IS NULL OR task_type = ''
    """)
    cur.execute("""
        UPDATE mail_tasks
        SET recipient_list_id = batch1_list_id
        WHERE recipient_list_id IS NULL
          AND batch1_list_id IS NOT NULL
    """)

    # One task can now select multiple merged recipient lists.
    # Existing single-list/batch tasks are migrated into this mapping table so old
    # tasks still generate plans correctly.
    cur.execute("""
        CREATE TABLE IF NOT EXISTS mail_task_recipient_lists (
            task_id INTEGER NOT NULL,
            list_id INTEGER NOT NULL,
            sort_order INTEGER DEFAULT 0,
            created_at TEXT,
            PRIMARY KEY (task_id, list_id)
        )
    """)
    cur.execute("""
        INSERT OR IGNORE INTO mail_task_recipient_lists (task_id, list_id, sort_order, created_at)
        SELECT id, recipient_list_id, 0, COALESCE(created_at, ?)
        FROM mail_tasks
        WHERE recipient_list_id IS NOT NULL
    """, (now_iso(),))
    cur.execute("""
        INSERT OR IGNORE INTO mail_task_recipient_lists (task_id, list_id, sort_order, created_at)
        SELECT id, batch1_list_id, 0, COALESCE(created_at, ?)
        FROM mail_tasks
        WHERE batch1_list_id IS NOT NULL
    """, (now_iso(),))
    cur.execute("""
        INSERT OR IGNORE INTO mail_task_recipient_lists (task_id, list_id, sort_order, created_at)
        SELECT id, batch2_list_id, 1, COALESCE(created_at, ?)
        FROM mail_tasks
        WHERE batch2_list_id IS NOT NULL
          AND batch2_list_id != batch1_list_id
    """, (now_iso(),))


    cur.execute("""
        CREATE TABLE IF NOT EXISTS scheduled_email_tasks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            task_id INTEGER NOT NULL,
            tag_id INTEGER NOT NULL,
            channel_id INTEGER NOT NULL,
            recipient_email TEXT NOT NULL,
            recipient_name TEXT,
            from_email TEXT NOT NULL,
            from_name TEXT,
            subject_template TEXT NOT NULL,
            subject_rendered TEXT NOT NULL,
            html_file TEXT NOT NULL,
            code8 TEXT NOT NULL,
            scheduled_at TEXT NOT NULL,
            status TEXT DEFAULT 'pending',
            attempts INTEGER DEFAULT 0,
            last_error TEXT,
            sender_response TEXT,
            created_at TEXT,
            sent_at TEXT
        )
    """)

    scheduled_cols = {row[1] for row in cur.execute("PRAGMA table_info(scheduled_email_tasks)").fetchall()}
    if "recipient_pool_id" not in scheduled_cols:
        cur.execute("ALTER TABLE scheduled_email_tasks ADD COLUMN recipient_pool_id INTEGER")
    if "recipient_pool_type" not in scheduled_cols:
        cur.execute("ALTER TABLE scheduled_email_tasks ADD COLUMN recipient_pool_type TEXT")
    if "link_value" not in scheduled_cols:
        cur.execute("ALTER TABLE scheduled_email_tasks ADD COLUMN link_value TEXT")
    if "recipient_source_name" not in scheduled_cols:
        cur.execute("ALTER TABLE scheduled_email_tasks ADD COLUMN recipient_source_name TEXT")
    if "claimed_at" not in scheduled_cols:
        cur.execute("ALTER TABLE scheduled_email_tasks ADD COLUMN claimed_at TEXT")
    if "is_backtest" not in scheduled_cols:
        cur.execute("ALTER TABLE scheduled_email_tasks ADD COLUMN is_backtest INTEGER DEFAULT 0")
    if "migrated_from_channel_id" not in scheduled_cols:
        cur.execute("ALTER TABLE scheduled_email_tasks ADD COLUMN migrated_from_channel_id INTEGER")
    if "migrated_at" not in scheduled_cols:
        cur.execute("ALTER TABLE scheduled_email_tasks ADD COLUMN migrated_at TEXT")
    if "migration_reason" not in scheduled_cols:
        cur.execute("ALTER TABLE scheduled_email_tasks ADD COLUMN migration_reason TEXT")


    cur.execute("""
        CREATE TABLE IF NOT EXISTS send_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            scheduled_task_id INTEGER,
            task_id INTEGER NOT NULL DEFAULT 0,
            channel_id INTEGER NOT NULL DEFAULT 0,
            proxy_id INTEGER,
            recipient_email TEXT,
            subject TEXT,
            http_status INTEGER,
            sendgrid_message_id TEXT,
            status TEXT,
            error_message TEXT,
            request_json TEXT,
            response_text TEXT,
            created_at TEXT
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS send_log_archive_daily (
            date TEXT NOT NULL,
            task_id INTEGER NOT NULL DEFAULT 0,
            channel_id INTEGER NOT NULL DEFAULT 0,
            total_count INTEGER DEFAULT 0,
            sent_count INTEGER DEFAULT 0,
            failed_count INTEGER DEFAULT 0,
            first_created_at TEXT,
            last_created_at TEXT,
            archived_at TEXT,
            PRIMARY KEY (date, task_id, channel_id)
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS queue_summary (
            scope_type TEXT NOT NULL,
            scope_id INTEGER NOT NULL DEFAULT 0,
            total_count INTEGER DEFAULT 0,
            pending_count INTEGER DEFAULT 0,
            sending_count INTEGER DEFAULT 0,
            sent_count INTEGER DEFAULT 0,
            failed_count INTEGER DEFAULT 0,
            backtest_count INTEGER DEFAULT 0,
            updated_at TEXT,
            PRIMARY KEY (scope_type, scope_id)
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS schedule_plan_summary (
            tag_id INTEGER NOT NULL,
            task_id INTEGER NOT NULL,
            channel_id INTEGER NOT NULL,
            from_email TEXT NOT NULL,
            from_name TEXT,
            total_count INTEGER DEFAULT 0,
            pending_count INTEGER DEFAULT 0,
            sending_count INTEGER DEFAULT 0,
            sent_count INTEGER DEFAULT 0,
            failed_count INTEGER DEFAULT 0,
            backtest_count INTEGER DEFAULT 0,
            first_scheduled_at TEXT,
            last_scheduled_at TEXT,
            updated_at TEXT,
            PRIMARY KEY (tag_id, task_id, channel_id, from_email)
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS channel_daily_stats (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            channel_id INTEGER NOT NULL,
            date TEXT NOT NULL,
            sent_count INTEGER DEFAULT 0,
            failed_count INTEGER DEFAULT 0,
            last_error TEXT,
            UNIQUE(channel_id, date)
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS sendgrid_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            email TEXT,
            event_type TEXT NOT NULL,
            timestamp_value TEXT,
            sg_message_id TEXT,
            smtp_id TEXT,
            reason TEXT,
            raw_json TEXT,
            created_at TEXT
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS script_runtime_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            created_at TEXT NOT NULL,
            level TEXT NOT NULL,
            category TEXT NOT NULL,
            message TEXT NOT NULL,
            detail_json TEXT
        )
    """)



    cur.execute("""
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            username TEXT UNIQUE NOT NULL,
            password_hash TEXT NOT NULL,
            display_name TEXT,
            role TEXT DEFAULT 'member',
            status TEXT DEFAULT 'active',
            last_login_at TEXT,
            created_at TEXT,
            updated_at TEXT
        )
    """)

    user_count = cur.execute("SELECT COUNT(*) AS c FROM users").fetchone()["c"]
    if user_count == 0:
        settings = get_settings()
        cur.execute("""
            INSERT INTO users (
                username, password_hash, display_name, role, status,
                created_at, updated_at
            )
            VALUES (?, ?, ?, 'admin', 'active', ?, ?)
        """, (
            settings.admin_username,
            _hash_password(settings.admin_password),
            "System Admin",
            now_iso(), now_iso()
        ))

    cur.execute("CREATE INDEX IF NOT EXISTS idx_mail_tasks_type_status ON mail_tasks(task_type, status)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_scheduled_regular_queue ON scheduled_email_tasks(task_id, status, id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_scheduled_due ON scheduled_email_tasks(status, scheduled_at)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_scheduled_pool ON scheduled_email_tasks(recipient_pool_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_scheduled_group_detail ON scheduled_email_tasks(tag_id, task_id, channel_id, from_email, scheduled_at, id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_scheduled_group_status_detail ON scheduled_email_tasks(tag_id, task_id, channel_id, from_email, status, scheduled_at, id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_scheduled_channel_due ON scheduled_email_tasks(channel_id, status, scheduled_at, id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_scheduled_channel_task_due ON scheduled_email_tasks(channel_id, task_id, status, scheduled_at, id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_channel_daily_stats_lookup ON channel_daily_stats(channel_id, date)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_send_log_group_detail ON send_log(task_id, channel_id, created_at, id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_recipient_pool_available ON recipient_pool(tag_id, status, id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_recipient_pool_source_available ON recipient_pool(tag_id, source_name, status, id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_recipient_pool_source ON recipient_pool(tag_id, source_name)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_recipient_pool_task ON recipient_pool(reserved_task_id, status)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_recipients_list ON recipients(list_id, email)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_task_recipient_lists_task ON mail_task_recipient_lists(task_id, sort_order)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_task_recipient_lists_list ON mail_task_recipient_lists(list_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_events_type ON sendgrid_events(event_type)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_send_log_channel_http ON send_log(channel_id, http_status, created_at)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_send_log_created ON send_log(created_at, id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_send_log_task_channel_created ON send_log(task_id, channel_id, created_at)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_send_log_archive_date ON send_log_archive_daily(date)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_queue_summary_scope ON queue_summary(scope_type, scope_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_schedule_plan_summary_task ON schedule_plan_summary(task_id, channel_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_schedule_plan_summary_tag ON schedule_plan_summary(tag_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_scheduled_migration ON scheduled_email_tasks(migrated_from_channel_id, migrated_at)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_send_channels_status ON send_channels(status)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_events_msg ON sendgrid_events(sg_message_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_runtime_log_created ON script_runtime_log(created_at DESC, id DESC)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_runtime_log_level_category ON script_runtime_log(level, category, created_at DESC)")
    conn.commit()
    conn.close()


def _pg_execute_ddl(cur, sql):
    cur.execute(sql)


def init_db_postgres():
    """Initialize PostgreSQL schema for the production Web + Worker split.

    Existing application SQL still uses SQLite-style placeholders. The cursor
    adapter above translates those at runtime, while this initializer creates a
    native PostgreSQL schema with BIGSERIAL ids and ON CONFLICT-compatible keys.
    """
    conn = get_conn()
    cur = conn.cursor()
    now = now_iso()
    try:
        ddl = [
            """
            CREATE TABLE IF NOT EXISTS tags (
                id BIGSERIAL PRIMARY KEY,
                name TEXT UNIQUE NOT NULL,
                service_type TEXT NOT NULL,
                status TEXT DEFAULT 'active',
                remark TEXT,
                created_at TEXT,
                updated_at TEXT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS proxies (
                id BIGSERIAL PRIMARY KEY,
                name TEXT UNIQUE NOT NULL,
                proxy_url_protected TEXT,
                status TEXT DEFAULT 'active',
                last_test_result TEXT,
                created_at TEXT,
                updated_at TEXT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS send_channels (
                id BIGSERIAL PRIMARY KEY,
                tag_id BIGINT NOT NULL,
                name TEXT NOT NULL,
                api_key_protected TEXT NOT NULL,
                from_email TEXT NOT NULL,
                from_name TEXT,
                proxy_id BIGINT,
                daily_limit INTEGER DEFAULT 500,
                status TEXT DEFAULT 'active',
                api_401_count INTEGER DEFAULT 0,
                last_401_at TEXT,
                api_dead_confirmed_at TEXT,
                api_dead_reason TEXT,
                last_validation_at TEXT,
                last_validation_result TEXT,
                created_at TEXT,
                updated_at TEXT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS recipient_lists (
                id BIGSERIAL PRIMARY KEY,
                tag_id BIGINT NOT NULL,
                name TEXT NOT NULL,
                list_group TEXT NOT NULL,
                status TEXT DEFAULT 'active',
                created_at TEXT,
                updated_at TEXT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS recipients (
                id BIGSERIAL PRIMARY KEY,
                list_id BIGINT NOT NULL,
                email TEXT NOT NULL,
                name TEXT,
                status TEXT DEFAULT 'active',
                created_at TEXT,
                UNIQUE(list_id, email)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS recipient_pool (
                id BIGSERIAL PRIMARY KEY,
                tag_id BIGINT NOT NULL,
                email TEXT NOT NULL,
                name TEXT,
                pool_type TEXT NOT NULL,
                status TEXT DEFAULT 'available',
                source_name TEXT,
                reserved_task_id BIGINT,
                reserved_schedule_id BIGINT,
                created_at TEXT,
                reserved_at TEXT,
                sent_at TEXT,
                updated_at TEXT,
                UNIQUE(tag_id, email, pool_type)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS template_groups (
                id BIGSERIAL PRIMARY KEY,
                tag_id BIGINT NOT NULL,
                name TEXT NOT NULL,
                status TEXT DEFAULT 'active',
                created_at TEXT,
                updated_at TEXT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS template_files (
                id BIGSERIAL PRIMARY KEY,
                group_id BIGINT NOT NULL,
                filename TEXT NOT NULL,
                file_path TEXT NOT NULL,
                has_unsubscribe INTEGER DEFAULT 0,
                created_at TEXT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS mail_tasks (
                id BIGSERIAL PRIMARY KEY,
                tag_id BIGINT NOT NULL,
                channel_id BIGINT NOT NULL,
                name TEXT NOT NULL,
                subject_template TEXT NOT NULL,
                template_group_id BIGINT NOT NULL,
                recipient_list_id BIGINT,
                batch1_list_id BIGINT NOT NULL DEFAULT 0,
                batch2_list_id BIGINT NOT NULL DEFAULT 0,
                batch1_start_days INTEGER DEFAULT 0,
                batch1_end_days INTEGER DEFAULT 3,
                batch2_start_days INTEGER DEFAULT 4,
                batch2_end_days INTEGER DEFAULT 30,
                status TEXT DEFAULT 'draft',
                created_at TEXT,
                updated_at TEXT,
                task_type TEXT DEFAULT 'warmup',
                regular_pool_type TEXT,
                regular_recipient_count INTEGER DEFAULT 0,
                send_interval_min_ms INTEGER DEFAULT 90,
                send_interval_max_ms INTEGER DEFAULT 140,
                api_batch_size INTEGER DEFAULT 1,
                worker_concurrency INTEGER DEFAULT 20,
                link_list_text TEXT,
                link_count INTEGER DEFAULT 0,
                regular_recipient_source_name TEXT,
                subject_list_text TEXT,
                subject_count INTEGER DEFAULT 1,
                from_name_list_text TEXT,
                from_name_count INTEGER DEFAULT 0,
                backtest_interval_count INTEGER DEFAULT 0,
                backtest_email_list_text TEXT,
                backtest_email_count INTEGER DEFAULT 0
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS mail_task_recipient_lists (
                task_id BIGINT NOT NULL,
                list_id BIGINT NOT NULL,
                sort_order INTEGER DEFAULT 0,
                created_at TEXT,
                PRIMARY KEY (task_id, list_id)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS scheduled_email_tasks (
                id BIGSERIAL PRIMARY KEY,
                task_id BIGINT NOT NULL,
                tag_id BIGINT NOT NULL,
                channel_id BIGINT NOT NULL,
                recipient_email TEXT NOT NULL,
                recipient_name TEXT,
                from_email TEXT NOT NULL,
                from_name TEXT,
                subject_template TEXT NOT NULL,
                subject_rendered TEXT NOT NULL,
                html_file TEXT NOT NULL,
                code8 TEXT NOT NULL,
                scheduled_at TEXT NOT NULL,
                status TEXT DEFAULT 'pending',
                attempts INTEGER DEFAULT 0,
                last_error TEXT,
                sender_response TEXT,
                created_at TEXT,
                sent_at TEXT,
                recipient_pool_id BIGINT,
                recipient_pool_type TEXT,
                link_value TEXT,
                recipient_source_name TEXT,
                claimed_at TEXT,
                is_backtest INTEGER DEFAULT 0,
                migrated_from_channel_id BIGINT,
                migrated_at TEXT,
                migration_reason TEXT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS send_log (
                id BIGSERIAL PRIMARY KEY,
                scheduled_task_id BIGINT,
                task_id BIGINT NOT NULL DEFAULT 0,
                channel_id BIGINT NOT NULL DEFAULT 0,
                proxy_id BIGINT,
                recipient_email TEXT,
                subject TEXT,
                http_status INTEGER,
                sendgrid_message_id TEXT,
                status TEXT,
                error_message TEXT,
                request_json TEXT,
                response_text TEXT,
                created_at TEXT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS send_log_archive_daily (
                date TEXT NOT NULL,
                task_id BIGINT NOT NULL DEFAULT 0,
                channel_id BIGINT NOT NULL DEFAULT 0,
                total_count INTEGER DEFAULT 0,
                sent_count INTEGER DEFAULT 0,
                failed_count INTEGER DEFAULT 0,
                first_created_at TEXT,
                last_created_at TEXT,
                archived_at TEXT,
                PRIMARY KEY (date, task_id, channel_id)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS queue_summary (
                scope_type TEXT NOT NULL,
                scope_id BIGINT NOT NULL DEFAULT 0,
                total_count INTEGER DEFAULT 0,
                pending_count INTEGER DEFAULT 0,
                sending_count INTEGER DEFAULT 0,
                sent_count INTEGER DEFAULT 0,
                failed_count INTEGER DEFAULT 0,
                backtest_count INTEGER DEFAULT 0,
                updated_at TEXT,
                PRIMARY KEY (scope_type, scope_id)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS schedule_plan_summary (
                tag_id BIGINT NOT NULL,
                task_id BIGINT NOT NULL,
                channel_id BIGINT NOT NULL,
                from_email TEXT NOT NULL,
                from_name TEXT,
                total_count INTEGER DEFAULT 0,
                pending_count INTEGER DEFAULT 0,
                sending_count INTEGER DEFAULT 0,
                sent_count INTEGER DEFAULT 0,
                failed_count INTEGER DEFAULT 0,
                backtest_count INTEGER DEFAULT 0,
                first_scheduled_at TEXT,
                last_scheduled_at TEXT,
                updated_at TEXT,
                PRIMARY KEY (tag_id, task_id, channel_id, from_email)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS channel_daily_stats (
                id BIGSERIAL PRIMARY KEY,
                channel_id BIGINT NOT NULL,
                date TEXT NOT NULL,
                sent_count INTEGER DEFAULT 0,
                failed_count INTEGER DEFAULT 0,
                last_error TEXT,
                UNIQUE(channel_id, date)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS sendgrid_events (
                id BIGSERIAL PRIMARY KEY,
                email TEXT,
                event_type TEXT NOT NULL,
                timestamp_value TEXT,
                sg_message_id TEXT,
                smtp_id TEXT,
                reason TEXT,
                raw_json TEXT,
                created_at TEXT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS script_runtime_log (
                id BIGSERIAL PRIMARY KEY,
                created_at TEXT NOT NULL,
                level TEXT NOT NULL,
                category TEXT NOT NULL,
                message TEXT NOT NULL,
                detail_json TEXT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS users (
                id BIGSERIAL PRIMARY KEY,
                username TEXT UNIQUE NOT NULL,
                password_hash TEXT NOT NULL,
                display_name TEXT,
                role TEXT DEFAULT 'member',
                status TEXT DEFAULT 'active',
                last_login_at TEXT,
                created_at TEXT,
                updated_at TEXT
            )
            """,
        ]
        for stmt in ddl:
            cur.execute(stmt)

        # Idempotent column migrations for older PostgreSQL deployments.
        alter_stmts = [
            "ALTER TABLE send_channels ADD COLUMN IF NOT EXISTS api_401_count INTEGER DEFAULT 0",
            "ALTER TABLE send_channels ADD COLUMN IF NOT EXISTS last_401_at TEXT",
            "ALTER TABLE send_channels ADD COLUMN IF NOT EXISTS api_dead_confirmed_at TEXT",
            "ALTER TABLE send_channels ADD COLUMN IF NOT EXISTS api_dead_reason TEXT",
            "ALTER TABLE send_channels ADD COLUMN IF NOT EXISTS last_validation_at TEXT",
            "ALTER TABLE send_channels ADD COLUMN IF NOT EXISTS last_validation_result TEXT",
            "ALTER TABLE recipient_pool ADD COLUMN IF NOT EXISTS source_name TEXT",
            "ALTER TABLE recipient_pool ADD COLUMN IF NOT EXISTS reserved_task_id BIGINT",
            "ALTER TABLE recipient_pool ADD COLUMN IF NOT EXISTS reserved_schedule_id BIGINT",
            "ALTER TABLE recipient_pool ADD COLUMN IF NOT EXISTS reserved_at TEXT",
            "ALTER TABLE recipient_pool ADD COLUMN IF NOT EXISTS sent_at TEXT",
            "ALTER TABLE recipient_pool ADD COLUMN IF NOT EXISTS updated_at TEXT",
            "ALTER TABLE mail_tasks ADD COLUMN IF NOT EXISTS recipient_list_id BIGINT",
            "ALTER TABLE mail_tasks ADD COLUMN IF NOT EXISTS task_type TEXT DEFAULT 'warmup'",
            "ALTER TABLE mail_tasks ADD COLUMN IF NOT EXISTS regular_pool_type TEXT",
            "ALTER TABLE mail_tasks ADD COLUMN IF NOT EXISTS regular_recipient_count INTEGER DEFAULT 0",
            "ALTER TABLE mail_tasks ADD COLUMN IF NOT EXISTS send_interval_min_ms INTEGER DEFAULT 90",
            "ALTER TABLE mail_tasks ADD COLUMN IF NOT EXISTS send_interval_max_ms INTEGER DEFAULT 140",
            "ALTER TABLE mail_tasks ADD COLUMN IF NOT EXISTS api_batch_size INTEGER DEFAULT 1",
            "ALTER TABLE mail_tasks ADD COLUMN IF NOT EXISTS worker_concurrency INTEGER DEFAULT 20",
            "ALTER TABLE mail_tasks ADD COLUMN IF NOT EXISTS link_list_text TEXT",
            "ALTER TABLE mail_tasks ADD COLUMN IF NOT EXISTS link_count INTEGER DEFAULT 0",
            "ALTER TABLE mail_tasks ADD COLUMN IF NOT EXISTS regular_recipient_source_name TEXT",
            "ALTER TABLE mail_tasks ADD COLUMN IF NOT EXISTS subject_list_text TEXT",
            "ALTER TABLE mail_tasks ADD COLUMN IF NOT EXISTS subject_count INTEGER DEFAULT 1",
            "ALTER TABLE mail_tasks ADD COLUMN IF NOT EXISTS from_name_list_text TEXT",
            "ALTER TABLE mail_tasks ADD COLUMN IF NOT EXISTS from_name_count INTEGER DEFAULT 0",
            "ALTER TABLE mail_tasks ADD COLUMN IF NOT EXISTS backtest_interval_count INTEGER DEFAULT 0",
            "ALTER TABLE mail_tasks ADD COLUMN IF NOT EXISTS backtest_email_list_text TEXT",
            "ALTER TABLE mail_tasks ADD COLUMN IF NOT EXISTS backtest_email_count INTEGER DEFAULT 0",
            "ALTER TABLE scheduled_email_tasks ADD COLUMN IF NOT EXISTS recipient_pool_id BIGINT",
            "ALTER TABLE scheduled_email_tasks ADD COLUMN IF NOT EXISTS recipient_pool_type TEXT",
            "ALTER TABLE scheduled_email_tasks ADD COLUMN IF NOT EXISTS link_value TEXT",
            "ALTER TABLE scheduled_email_tasks ADD COLUMN IF NOT EXISTS recipient_source_name TEXT",
            "ALTER TABLE scheduled_email_tasks ADD COLUMN IF NOT EXISTS claimed_at TEXT",
            "ALTER TABLE scheduled_email_tasks ADD COLUMN IF NOT EXISTS is_backtest INTEGER DEFAULT 0",
            "ALTER TABLE scheduled_email_tasks ADD COLUMN IF NOT EXISTS migrated_from_channel_id BIGINT",
            "ALTER TABLE scheduled_email_tasks ADD COLUMN IF NOT EXISTS migrated_at TEXT",
            "ALTER TABLE scheduled_email_tasks ADD COLUMN IF NOT EXISTS migration_reason TEXT",
        ]
        for stmt in alter_stmts:
            cur.execute(stmt)

        cur.execute("UPDATE mail_tasks SET task_type='warmup' WHERE task_type IS NULL OR task_type='' ")
        cur.execute("UPDATE mail_tasks SET recipient_list_id=batch1_list_id WHERE recipient_list_id IS NULL AND batch1_list_id IS NOT NULL")
        cur.execute("""
            INSERT INTO mail_task_recipient_lists (task_id, list_id, sort_order, created_at)
            SELECT id, recipient_list_id, 0, COALESCE(created_at, %s)
            FROM mail_tasks WHERE recipient_list_id IS NOT NULL
            ON CONFLICT DO NOTHING
        """, (now,))
        cur.execute("""
            INSERT INTO mail_task_recipient_lists (task_id, list_id, sort_order, created_at)
            SELECT id, batch1_list_id, 0, COALESCE(created_at, %s)
            FROM mail_tasks WHERE batch1_list_id IS NOT NULL
            ON CONFLICT DO NOTHING
        """, (now,))
        cur.execute("""
            INSERT INTO mail_task_recipient_lists (task_id, list_id, sort_order, created_at)
            SELECT id, batch2_list_id, 1, COALESCE(created_at, %s)
            FROM mail_tasks WHERE batch2_list_id IS NOT NULL AND batch2_list_id != batch1_list_id
            ON CONFLICT DO NOTHING
        """, (now,))

        indexes = [
            "CREATE INDEX IF NOT EXISTS idx_mail_tasks_type_status ON mail_tasks(task_type, status)",
            "CREATE INDEX IF NOT EXISTS idx_scheduled_regular_queue ON scheduled_email_tasks(task_id, status, id)",
            "CREATE INDEX IF NOT EXISTS idx_scheduled_due ON scheduled_email_tasks(status, scheduled_at)",
            "CREATE INDEX IF NOT EXISTS idx_scheduled_pool ON scheduled_email_tasks(recipient_pool_id)",
            "CREATE INDEX IF NOT EXISTS idx_scheduled_group_detail ON scheduled_email_tasks(tag_id, task_id, channel_id, from_email, scheduled_at, id)",
            "CREATE INDEX IF NOT EXISTS idx_scheduled_group_status_detail ON scheduled_email_tasks(tag_id, task_id, channel_id, from_email, status, scheduled_at, id)",
            "CREATE INDEX IF NOT EXISTS idx_scheduled_channel_due ON scheduled_email_tasks(channel_id, status, scheduled_at, id)",
            "CREATE INDEX IF NOT EXISTS idx_scheduled_channel_task_due ON scheduled_email_tasks(channel_id, task_id, status, scheduled_at, id)",
            "CREATE INDEX IF NOT EXISTS idx_channel_daily_stats_lookup ON channel_daily_stats(channel_id, date)",
            "CREATE INDEX IF NOT EXISTS idx_send_log_group_detail ON send_log(task_id, channel_id, created_at, id)",
            "CREATE INDEX IF NOT EXISTS idx_recipient_pool_available ON recipient_pool(tag_id, status, id)",
            "CREATE INDEX IF NOT EXISTS idx_recipient_pool_source_available ON recipient_pool(tag_id, source_name, status, id)",
            "CREATE INDEX IF NOT EXISTS idx_recipient_pool_source ON recipient_pool(tag_id, source_name)",
            "CREATE INDEX IF NOT EXISTS idx_recipient_pool_task ON recipient_pool(reserved_task_id, status)",
            "CREATE INDEX IF NOT EXISTS idx_recipients_list ON recipients(list_id, email)",
            "CREATE INDEX IF NOT EXISTS idx_task_recipient_lists_task ON mail_task_recipient_lists(task_id, sort_order)",
            "CREATE INDEX IF NOT EXISTS idx_task_recipient_lists_list ON mail_task_recipient_lists(list_id)",
            "CREATE INDEX IF NOT EXISTS idx_events_type ON sendgrid_events(event_type)",
            "CREATE INDEX IF NOT EXISTS idx_send_log_channel_http ON send_log(channel_id, http_status, created_at)",
            "CREATE INDEX IF NOT EXISTS idx_send_log_created ON send_log(created_at, id)",
            "CREATE INDEX IF NOT EXISTS idx_send_log_task_channel_created ON send_log(task_id, channel_id, created_at)",
            "CREATE INDEX IF NOT EXISTS idx_send_log_archive_date ON send_log_archive_daily(date)",
            "CREATE INDEX IF NOT EXISTS idx_queue_summary_scope ON queue_summary(scope_type, scope_id)",
            "CREATE INDEX IF NOT EXISTS idx_schedule_plan_summary_task ON schedule_plan_summary(task_id, channel_id)",
            "CREATE INDEX IF NOT EXISTS idx_schedule_plan_summary_tag ON schedule_plan_summary(tag_id)",
            "CREATE INDEX IF NOT EXISTS idx_scheduled_migration ON scheduled_email_tasks(migrated_from_channel_id, migrated_at)",
            "CREATE INDEX IF NOT EXISTS idx_send_channels_status ON send_channels(status)",
            "CREATE INDEX IF NOT EXISTS idx_events_msg ON sendgrid_events(sg_message_id)",
            "CREATE INDEX IF NOT EXISTS idx_runtime_log_created ON script_runtime_log(created_at DESC, id DESC)",
            "CREATE INDEX IF NOT EXISTS idx_runtime_log_level_category ON script_runtime_log(level, category, created_at DESC)",
        ]
        for stmt in indexes:
            cur.execute(stmt)

        row = cur.execute("SELECT COUNT(*) AS c FROM users").fetchone()
        if int((row or {}).get("c") or 0) == 0:
            settings = get_settings()
            cur.execute("""
                INSERT INTO users (username, password_hash, display_name, role, status, created_at, updated_at)
                VALUES (%s, %s, %s, 'admin', 'active', %s, %s)
            """, (settings.admin_username, _hash_password(settings.admin_password), "System Admin", now, now))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db():
    if is_postgres():
        return init_db_postgres()
    return init_db_sqlite()


def q_all(sql, params=()):
    def op():
        conn = get_conn()
        try:
            return [dict(r) for r in conn.execute(sql, params).fetchall()]
        finally:
            conn.close()
    return _run_with_retry(op, write=False)


def q_one(sql, params=()):
    def op():
        conn = get_conn()
        try:
            row = conn.execute(sql, params).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()
    return _run_with_retry(op, write=False)


def _pg_insert_can_return_id(sql):
    s = str(sql or "").strip().upper()
    if not s.startswith("INSERT INTO "):
        return False
    if " RETURNING " in s:
        return False
    # All single-row create helpers insert into tables with an id column.
    # Mapping / aggregate tables use execute_many or execute_transaction.
    return not any(name in s for name in (
        "MAIL_TASK_RECIPIENT_LISTS", "QUEUE_SUMMARY", "SCHEDULE_PLAN_SUMMARY",
        "SEND_LOG_ARCHIVE_DAILY",
    ))


def execute(sql, params=()):
    def op():
        conn = get_conn()
        try:
            cur = conn.cursor()
            if is_postgres():
                sql2 = _translate_sql_for_postgres(sql)
                if _pg_insert_can_return_id(sql2):
                    sql2 = sql2.rstrip().rstrip(";") + " RETURNING id"
                # Use the underlying psycopg cursor so the SQL is not translated twice.
                raw = getattr(cur, "_cursor", None)
                if raw is not None:
                    raw.execute(sql2, params or ())
                    result_id = None
                    if " RETURNING ID" in sql2.upper():
                        row = raw.fetchone()
                        if row:
                            result_id = row.get("id") if isinstance(row, dict) else row[0]
                    conn.commit()
                    return result_id
            cur.execute(sql, params)
            conn.commit()
            return cur.lastrowid
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
    return _run_with_retry(op, write=True)


def execute_rowcount(sql, params=()):
    def op():
        conn = get_conn()
        try:
            cur = conn.cursor()
            cur.execute(sql, params)
            conn.commit()
            return cur.rowcount
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
    return _run_with_retry(op, write=True)


def execute_many(sql, rows):
    def op():
        conn = get_conn()
        try:
            cur = conn.cursor()
            cur.executemany(sql, rows)
            conn.commit()
            return cur.rowcount
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
    return _run_with_retry(op, write=True)


def execute_transaction(callback):
    """Run multiple SQLite writes in one transaction.

    `callback` receives a cursor and may call cur.execute / cur.executemany.
    This is used by the high-volume regular sender so one API batch does not
    become thousands of separate SQLite commits.
    """
    def op():
        conn = get_conn()
        try:
            cur = conn.cursor()
            result = callback(cur)
            conn.commit()
            return result
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
    return _run_with_retry(op, write=True)


def today():
    return now_iso()[:10]
