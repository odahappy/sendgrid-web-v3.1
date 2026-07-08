# 修复：新建任务后发送计划不显示

本版本修复了 PostgreSQL + 独立 worker 部署下，新建常规邮件任务后，任务已创建、`scheduled_email_tasks` 已有队列，但后台“发送计划”区域不显示的问题。

## 修复点

1. 创建常规任务后，会立即尝试增量写入：
   - `schedule_plan_summary`
   - `queue_summary`
2. 如果增量 summary 未成功或当前任务在 `schedule_plan_summary` 中不可见，会自动执行一次 `rebuild_queue_summaries()`。
3. 后台读取发送计划时，会校验：
   - `scheduled_email_tasks` 总数
   - `schedule_plan_summary` 汇总总数
   如果 summary 数小于真实队列数，会自动重建后再显示。
4. 新增手动修复脚本：

```bash
cd /opt/sendgrid-web-admin
docker compose exec web python scripts/fix_schedule_summary.py
```

## 服务器更新命令

```bash
cd /opt/sendgrid-web-admin && git pull origin main && docker compose down && docker compose up -d --build
```

如果服务器还是旧仓库地址，先执行：

```bash
cd /opt/sendgrid-web-admin && git remote set-url origin https://github.com/odahappy/sendgrid-web-send_v3.git && git pull origin main && docker compose down && docker compose up -d --build
```
