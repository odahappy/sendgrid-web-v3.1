import os
from dataclasses import dataclass
from dotenv import load_dotenv

load_dotenv()


def bool_env(name, default=False):
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in ("1", "true", "yes", "y", "on")


def int_env(name, default):
    value = os.getenv(name)
    if not value:
        return default
    try:
        return int(value)
    except ValueError:
        return default


@dataclass
class Settings:
    server_host: str
    server_port: int
    server_auto_increment_port: bool
    server_port_scan_limit: int
    database_path: str
    database_url: str
    db_engine: str
    web_embedded_worker: bool
    upload_dir: str
    template_storage_dir: str
    admin_username: str
    admin_password: str
    secret_key: str
    service_token: str
    worker_interval_seconds: int
    max_send_per_tick: int
    request_timeout_seconds: int
    require_unsubscribe_for_marketing: bool
    max_recipient_upload_bytes: int
    max_template_upload_bytes: int
    max_template_files_per_upload: int
    regular_worker_concurrency: int
    regular_worker_batch_size: int
    regular_worker_max_runtime_seconds: int
    regular_channel_workers: int
    regular_log_request_details: bool
    regular_send_log_response_max_bytes: int
    regular_send_interval_min_ms: int
    regular_send_interval_max_ms: int
    regular_api_batch_size: int
    regular_task_concurrency: int
    regular_backtest_interval_count: int
    regular_backtest_emails: str
    regular_stuck_sending_reset_minutes: int
    api_dead_401_threshold: int
    send_log_retention_days: int
    runtime_log_retention_days: int
    maintenance_interval_minutes: int
    summary_rebuild_interval_minutes: int
    auto_migrate_dead_api_pending: bool
    regular_auto_pace: bool
    regular_target_hours: int
    regular_auto_pace_min_seconds: int
    regular_auto_pace_max_seconds: int


def get_settings():
    return Settings(
        server_host=os.getenv("SERVER_HOST", "127.0.0.1"),
        server_port=int_env("SERVER_PORT", 8080),
        server_auto_increment_port=bool_env("SERVER_AUTO_INCREMENT_PORT", True),
        server_port_scan_limit=int_env("SERVER_PORT_SCAN_LIMIT", 100),
        database_path=os.getenv("DATABASE_PATH", "data/web_admin_scheduler.db"),
        database_url=os.getenv("DATABASE_URL", ""),
        db_engine=os.getenv("DB_ENGINE", "auto"),
        web_embedded_worker=bool_env("WEB_EMBEDDED_WORKER", False),
        upload_dir=os.getenv("UPLOAD_DIR", "uploads"),
        template_storage_dir=os.getenv("TEMPLATE_STORAGE_DIR", "uploads/templates"),
        admin_username=os.getenv("ADMIN_USERNAME", "admin"),
        admin_password=os.getenv("ADMIN_PASSWORD", "admin123456"),
        secret_key=os.getenv("SECRET_KEY", "change-this-secret-key"),
        service_token=os.getenv("SERVICE_TOKEN", "change-me-in-production"),
        worker_interval_seconds=int_env("WORKER_INTERVAL_SECONDS", 30),
        max_send_per_tick=int_env("MAX_SEND_PER_TICK", 5),
        request_timeout_seconds=int_env("REQUEST_TIMEOUT_SECONDS", 30),
        require_unsubscribe_for_marketing=bool_env("REQUIRE_UNSUBSCRIBE_FOR_MARKETING", False),
        max_recipient_upload_bytes=int_env("MAX_RECIPIENT_UPLOAD_BYTES", 5 * 1024 * 1024),
        max_template_upload_bytes=int_env("MAX_TEMPLATE_UPLOAD_BYTES", 1 * 1024 * 1024),
        max_template_files_per_upload=int_env("MAX_TEMPLATE_FILES_PER_UPLOAD", 20),
        regular_worker_concurrency=int_env("REGULAR_WORKER_CONCURRENCY", 20),
        regular_worker_batch_size=int_env("REGULAR_WORKER_BATCH_SIZE", 100),
        regular_worker_max_runtime_seconds=int_env("REGULAR_WORKER_MAX_RUNTIME_SECONDS", 30),
        regular_channel_workers=int_env("REGULAR_CHANNEL_WORKERS", 5),
        regular_log_request_details=bool_env("REGULAR_LOG_REQUEST_DETAILS", False),
        regular_send_log_response_max_bytes=int_env("REGULAR_SEND_LOG_RESPONSE_MAX_BYTES", 500),
        regular_send_interval_min_ms=int_env("REGULAR_SEND_INTERVAL_MIN_MS", 90),
        regular_send_interval_max_ms=int_env("REGULAR_SEND_INTERVAL_MAX_MS", 140),
        regular_api_batch_size=int_env("REGULAR_API_BATCH_SIZE", 1),
        regular_task_concurrency=int_env("REGULAR_TASK_CONCURRENCY", int_env("REGULAR_WORKER_CONCURRENCY", 20)),
        regular_backtest_interval_count=int_env("REGULAR_BACKTEST_INTERVAL_COUNT", 0),
        regular_backtest_emails=os.getenv("REGULAR_BACKTEST_EMAILS", ""),
        regular_stuck_sending_reset_minutes=int_env("REGULAR_STUCK_SENDING_RESET_MINUTES", 10),
        api_dead_401_threshold=int_env("API_DEAD_401_THRESHOLD", 5),
        send_log_retention_days=int_env("SEND_LOG_RETENTION_DAYS", 14),
        runtime_log_retention_days=int_env("RUNTIME_LOG_RETENTION_DAYS", 14),
        maintenance_interval_minutes=int_env("MAINTENANCE_INTERVAL_MINUTES", 60),
        summary_rebuild_interval_minutes=int_env("SUMMARY_REBUILD_INTERVAL_MINUTES", 60),
        auto_migrate_dead_api_pending=bool_env("AUTO_MIGRATE_DEAD_API_PENDING", True),
        regular_auto_pace=bool_env("REGULAR_AUTO_PACE", False),
        regular_target_hours=int_env("REGULAR_TARGET_HOURS", 24),
        regular_auto_pace_min_seconds=int_env("REGULAR_AUTO_PACE_MIN_SECONDS", 1),
        regular_auto_pace_max_seconds=int_env("REGULAR_AUTO_PACE_MAX_SECONDS", 3600),
    )
