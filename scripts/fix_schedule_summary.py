"""Rebuild schedule/queue summary tables.

Use inside container:
    docker compose exec web python scripts/fix_schedule_summary.py
"""
from app.db import init_db
from app.services import rebuild_queue_summaries

if __name__ == "__main__":
    init_db()
    total = rebuild_queue_summaries(write_log=True)
    print(f"schedule summary rebuilt, total scheduled={total}")
