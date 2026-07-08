import threading
import time
from .config import get_settings
from .services import process_due_tasks, process_regular_tasks, reset_stale_sending_tasks, log_runtime_event, run_maintenance_once
from .utils import now_iso

_worker_started = False


def scheduled_worker_loop():
    settings = get_settings()
    msg = "Scheduled worker started. interval={} max_tick={}".format(settings.worker_interval_seconds, settings.max_send_per_tick)
    print("[{}] {}".format(now_iso(), msg))
    log_runtime_event("info", "scheduled_worker", msg)
    while True:
        try:
            count = process_due_tasks(settings.max_send_per_tick)
            if count:
                msg = "Processed warm-up due tasks: {}".format(count)
                print("[{}] {}".format(now_iso(), msg))
                log_runtime_event("info", "scheduled_worker", msg, {"processed": count})
        except Exception as exc:
            print("[{}] Scheduled worker error: {}".format(now_iso(), exc))
            log_runtime_event("error", "scheduled_worker", "Scheduled worker error", {"error": str(exc)[:1000]})
        time.sleep(settings.worker_interval_seconds)


def regular_worker_loop():
    settings = get_settings()
    msg = "Regular mail worker started. interval={}-{}ms task_concurrency={} channel_workers={} api_batch_size={} stuck_reset={}min".format(
        settings.regular_send_interval_min_ms, settings.regular_send_interval_max_ms,
        settings.regular_task_concurrency, getattr(settings, "regular_channel_workers", 5), settings.regular_api_batch_size,
        settings.regular_stuck_sending_reset_minutes
    )
    print("[{}] {}".format(now_iso(), msg))
    log_runtime_event("info", "regular_worker", msg)
    while True:
        try:
            recovered = reset_stale_sending_tasks()
            if recovered:
                msg = "Recovered stuck sending regular rows: {}".format(recovered)
                print("[{}] {}".format(now_iso(), msg))
                log_runtime_event("warn", "regular_worker", msg, {"recovered": recovered})
            result = process_regular_tasks(max_runtime_seconds=settings.regular_worker_max_runtime_seconds)
            count = int(result.get("processed") or 0)
            if count:
                msg = "Processed regular mail queue: {} concurrency={} waves={}".format(
                    count, result.get("concurrency") or settings.regular_worker_concurrency, result.get("waves") or 0
                )
                print("[{}] {}".format(now_iso(), msg))
                log_runtime_event("info", "regular_worker", msg, result)
            try:
                maintenance = run_maintenance_once(force=False)
                if maintenance and not maintenance.get("skipped"):
                    print("[{}] Maintenance completed".format(now_iso()))
            except Exception as exc:
                log_runtime_event("error", "maintenance", "维护任务执行异常", {"error": str(exc)[:1000]})
            if result.get("blocked"):
                log_runtime_event("warn", "regular_worker", "Worker blocked; sleeping 60 seconds", result)
                time.sleep(60)
                continue
        except Exception as exc:
            print("[{}] Regular worker error: {}".format(now_iso(), exc))
            log_runtime_event("error", "regular_worker", "Regular worker error", {"error": str(exc)[:1000]})
        time.sleep(1)


def start_worker_once():
    global _worker_started
    if _worker_started:
        return
    t1 = threading.Thread(target=scheduled_worker_loop, daemon=True)
    t1.start()
    t2 = threading.Thread(target=regular_worker_loop, daemon=True)
    t2.start()
    _worker_started = True
