# PostgreSQL + 独立 Worker 架构改造说明

## 改造目标

支撑专业团队每天使用 5 个 SendGrid API，合计发送 150w/day：

```text
API 1: daily_limit = 300000
API 2: daily_limit = 300000
API 3: daily_limit = 300000
API 4: daily_limit = 300000
API 5: daily_limit = 300000
合计: 1500000/day
```

## 核心变化

### 1. 数据库从 SQLite 升级为 PostgreSQL

新增配置：

```env
DB_ENGINE=postgres
DATABASE_URL=postgresql://sendgrid:password@postgres:5432/sendgrid_admin
```

代码仍保留 SQLite 兼容模式，便于本地临时测试：

```env
DB_ENGINE=sqlite
DATABASE_PATH=data/web_admin_scheduler.db
```

### 2. Web 和 Worker 分离

Web 不再默认启动发送线程：

```env
WEB_EMBEDDED_WORKER=false
```

独立 Worker 启动命令：

```bash
python -m app.worker_runner
```

### 3. Docker Compose 三容器部署

```text
postgres  -> 主数据库
web       -> FastAPI 后台
worker    -> 发送、归档、summary、dead API 迁移
```

启动：

```bash
docker compose up -d --build
```

或显式使用：

```bash
docker compose -f docker-compose.postgres.yml up -d --build
```

### 4. dead API 安全迁移容量计算

迁移容量已经修复为：

```text
spare_capacity = daily_limit - today_sent - today_reserved
```

`today_reserved` 包含目标 API 今日已经占用的：

```text
pending + sending
```

因此，目标 API 已经排满 30 万队列时，不会再接收死亡 API 的 pending 队列。

### 5. 保留 150w/day 维护能力

- `send_log_archive_daily`：旧日志聚合归档
- `queue_summary`：Dashboard 快速统计
- `schedule_plan_summary`：发送计划快速统计
- `REGULAR_AUTO_PACE=true`：按 24 小时平滑发送

## 推荐生产参数

```env
REGULAR_CHANNEL_WORKERS=5
REGULAR_TASK_CONCURRENCY=1
REGULAR_API_BATCH_SIZE=1000
REGULAR_AUTO_PACE=true
REGULAR_TARGET_HOURS=24
REGULAR_AUTO_PACE_MIN_SECONDS=30
REGULAR_AUTO_PACE_MAX_SECONDS=600
REGULAR_LOG_REQUEST_DETAILS=false
SEND_LOG_RETENTION_DAYS=14
AUTO_MIGRATE_DEAD_API_PENDING=true
```
