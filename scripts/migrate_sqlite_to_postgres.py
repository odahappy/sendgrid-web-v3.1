#!/usr/bin/env python3
"""Migrate an existing SQLite data/web_admin_scheduler.db into PostgreSQL.

Usage:
  python scripts/migrate_sqlite_to_postgres.py \
    --sqlite data/web_admin_scheduler.db \
    --database-url postgresql://sendgrid:password@127.0.0.1:5432/sendgrid_admin

Run this only after the PostgreSQL schema has been initialized once by either
`uvicorn app.main:app` or `python -m app.worker_runner` with DB_ENGINE=postgres.
"""
import argparse
import sqlite3
from pathlib import Path

import psycopg

TABLES = [
    "tags", "proxies", "send_channels", "recipient_lists", "recipients", "recipient_pool",
    "template_groups", "template_files", "mail_tasks", "mail_task_recipient_lists",
    "scheduled_email_tasks", "send_log", "send_log_archive_daily", "queue_summary",
    "schedule_plan_summary", "channel_daily_stats", "sendgrid_events", "script_runtime_log", "users",
]


def placeholders(n):
    return ",".join(["%s"] * n)


def migrate_table(src, dst, table, chunk_size=5000):
    cols = [r[1] for r in src.execute(f"PRAGMA table_info({table})").fetchall()]
    if not cols:
        print(f"skip {table}: not found in sqlite")
        return 0
    col_sql = ",".join(cols)
    insert_sql = f"INSERT INTO {table} ({col_sql}) VALUES ({placeholders(len(cols))}) ON CONFLICT DO NOTHING"
    total = 0
    offset = 0
    while True:
        rows = src.execute(f"SELECT {col_sql} FROM {table} ORDER BY 1 LIMIT ? OFFSET ?", (chunk_size, offset)).fetchall()
        if not rows:
            break
        dst.executemany(insert_sql, [tuple(row) for row in rows])
        total += len(rows)
        offset += len(rows)
        print(f"{table}: copied {total}")
    return total


def reset_sequences(dst):
    # Keep BIGSERIAL sequences above imported ids.
    for table in TABLES:
        try:
            dst.execute(
                "SELECT setval(pg_get_serial_sequence(%s, 'id'), COALESCE((SELECT MAX(id) FROM " + table + "), 1), true)",
                (table,),
            )
        except Exception:
            dst.connection.rollback()
        else:
            dst.connection.commit()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--sqlite", default="data/web_admin_scheduler.db")
    parser.add_argument("--database-url", required=True)
    parser.add_argument("--truncate", action="store_true", help="truncate target tables before migration")
    args = parser.parse_args()

    sqlite_path = Path(args.sqlite)
    if not sqlite_path.exists():
        raise SystemExit(f"SQLite file not found: {sqlite_path}")

    src = sqlite3.connect(str(sqlite_path))
    src.row_factory = sqlite3.Row
    with psycopg.connect(args.database_url) as conn:
        with conn.cursor() as cur:
            if args.truncate:
                for table in reversed(TABLES):
                    cur.execute(f"TRUNCATE TABLE {table} RESTART IDENTITY CASCADE")
                conn.commit()
            grand_total = 0
            for table in TABLES:
                grand_total += migrate_table(src, cur, table)
                conn.commit()
            reset_sequences(cur)
    src.close()
    print(f"migration complete, rows copied: {grand_total}")


if __name__ == "__main__":
    main()
