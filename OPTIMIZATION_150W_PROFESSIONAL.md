# 150w/day Professional Operation Upgrade

Target: 5 SendGrid API channels, 300,000/day per API, 1,500,000/day total.

## Added capabilities

1. Automatic raw send_log archive + cleanup
   - `SEND_LOG_RETENTION_DAYS=14` keeps recent raw send logs.
   - Older raw rows are aggregated into `send_log_archive_daily` and deleted from `send_log`.
   - Reduces long-term SQLite growth when sending 1.5M/day.

2. Dead API pending queue migration
   - When an API channel is confirmed dead by repeated 401 + /v3/scopes confirmation, pending rows on that channel are migrated to other active channels with the same tag.
   - Only pending rows are moved. Sending/sent/failed rows are not touched to avoid duplicate delivery.
   - Migration respects each target API's remaining daily quota.
   - Admins can also manually trigger migration from the API channel table.

3. Dashboard summary tables
   - Added `queue_summary` and `schedule_plan_summary`.
   - Dashboard, task list and live schedule summary read compact summary tables instead of scanning million-row queue tables on each refresh.
   - Summary tables are incrementally updated during claim/send completion and periodically rebuilt by maintenance.

4. 24-hour pacing mode
   - `REGULAR_AUTO_PACE=true` derives API-request interval from `channel.daily_limit`, `REGULAR_API_BATCH_SIZE`, and `REGULAR_TARGET_HOURS`.
   - Example: daily_limit=300000, batch=1000, target=24h => about one request per API every 288 seconds.
   - In auto-pace mode each channel sends one API batch per wave to avoid same-channel bursts.

## Recommended .env for 5 APIs / 150w/day

```env
REGULAR_CHANNEL_WORKERS=5
REGULAR_TASK_CONCURRENCY=1
REGULAR_API_BATCH_SIZE=1000
REGULAR_AUTO_PACE=true
REGULAR_TARGET_HOURS=24
REGULAR_AUTO_PACE_MIN_SECONDS=30
REGULAR_AUTO_PACE_MAX_SECONDS=600
REGULAR_LOG_REQUEST_DETAILS=false
REGULAR_SEND_LOG_RESPONSE_MAX_BYTES=500
SEND_LOG_RETENTION_DAYS=14
RUNTIME_LOG_RETENTION_DAYS=14
MAINTENANCE_INTERVAL_MINUTES=60
SUMMARY_REBUILD_INTERVAL_MINUTES=60
AUTO_MIGRATE_DEAD_API_PENDING=true
```

Set every API channel daily limit to `300000`.

## Manual maintenance endpoints

- `POST /maintenance/run`: archive old logs, migrate dead API pending queues, rebuild summaries.
- `POST /maintenance/rebuild-summary`: rebuild summary tables only.
- `POST /channels/{channel_id}/migrate-dead-pending`: manually migrate one dead API's pending rows.

## Notes

SQLite is still acceptable for single-machine MVP use, but for long-term professional use with many operators, PostgreSQL + Redis + separate worker processes remain the recommended architecture.
