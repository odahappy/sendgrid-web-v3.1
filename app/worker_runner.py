import signal
import threading
import time

from .db import init_db, is_postgres
from .services import rebuild_queue_summaries, run_maintenance_once, log_runtime_event
from .worker import scheduled_worker_loop, regular_worker_loop
from .utils import now_iso

_STOP = threading.Event()


def _handle_signal(signum, frame):
    log_runtime_event("warn", "worker", "收到停止信号，worker 将在当前批次完成后退出", {"signal": signum})
    _STOP.set()


def run_worker_forever():
    init_db()
    try:
        rebuild_queue_summaries(write_log=False)
    except Exception as exc:
        log_runtime_event("warn", "summary", "worker 启动时 summary 重建失败", {"error": str(exc)[:1000]})
    try:
        run_maintenance_once(force=True)
    except Exception as exc:
        log_runtime_event("warn", "maintenance", "worker 启动时维护任务失败", {"error": str(exc)[:1000]})

    log_runtime_event("info", "worker", "独立 Worker 启动", {"db": "postgres" if is_postgres() else "sqlite"})
    print("[{}] Standalone worker started".format(now_iso()))

    t1 = threading.Thread(target=scheduled_worker_loop, daemon=True, name="warmup-worker")
    t2 = threading.Thread(target=regular_worker_loop, daemon=True, name="regular-worker")
    t1.start()
    t2.start()

    while not _STOP.is_set():
        time.sleep(1)
    log_runtime_event("warn", "worker", "独立 Worker 主进程退出")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)
    run_worker_forever()
