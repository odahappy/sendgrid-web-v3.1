# 100w/day optimization notes

Target scenario: 5 SendGrid API channels, total 1,000,000 recipients/day.
Recommended channel configuration: set each channel daily_limit=200000.

Major changes:

1. Channel-based regular worker
   - The worker now schedules by send_channels.channel_id instead of processing one task at a time.
   - REGULAR_CHANNEL_WORKERS controls how many API channels run in parallel; default/example value is 5.
   - This lets 5 APIs advance together instead of API 1/Task 1 monopolizing the queue.

2. Per-channel daily quota enforcement
   - send_channels.daily_limit is restored in the create/edit UI.
   - Before claiming pending rows, the worker checks channel_daily_stats.sent_count for today.
   - If a channel reaches its daily_limit, that channel stops claiming new pending rows; other channels continue.
   - 0 keeps backward-compatible unlimited mode, but production should use a positive quota.

3. Bounded claiming window
   - Each channel claims at most worker_concurrency * api_batch_size rows per wave, capped at 5000.
   - This prevents huge amounts of rows staying in `sending` if the process is killed mid-wave.

4. Batch SQLite writes
   - Each SendGrid API unit now writes send_log, scheduled_email_tasks, recipient_pool, and channel_daily_stats in one transaction.
   - This removes the old per-email multi-commit bottleneck.

5. Compact send_log
   - Regular sends no longer store the full SendGrid payload or the full HTML body by default.
   - request_json stores only a compact operational summary.
   - response_text is truncated by REGULAR_SEND_LOG_RESPONSE_MAX_BYTES.
   - REGULAR_LOG_REQUEST_DETAILS=false should remain false in production.

Suggested .env for 5 API / 100w day:

REGULAR_CHANNEL_WORKERS=5
REGULAR_TASK_CONCURRENCY=1
REGULAR_API_BATCH_SIZE=1000
REGULAR_SEND_INTERVAL_MIN_MS=1000
REGULAR_SEND_INTERVAL_MAX_MS=3000
REGULAR_LOG_REQUEST_DETAILS=false
REGULAR_SEND_LOG_RESPONSE_MAX_BYTES=500

Important:
- Keep only one web/worker process when using SQLite.
- For long-term daily 100w operation, PostgreSQL is still preferred over SQLite.
- Use only permission-based/compliant recipient lists and include unsubscribe for marketing content.
