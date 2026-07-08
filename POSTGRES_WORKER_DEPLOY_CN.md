# PostgreSQL + 独立 Worker 生产部署说明

目标场景：5 个 SendGrid API，每个 API `daily_limit=300000`，合计 150w/day。

## 1. 推荐架构

- `web`：FastAPI 后台，只负责登录、配置、上传收件人、创建任务、Dashboard 查询。
- `worker`：独立发送进程，负责常规发送、warmup 发送、summary 增量更新、日志归档、dead API pending 迁移。
- `postgres`：主数据库，替代 SQLite，承载百万级队列和日志。

Web 进程默认不再启动发送线程：

```env
WEB_EMBEDDED_WORKER=false
```

## 2. 启动

复制环境变量：

```bash
cp .env.example .env
```

至少修改：

```env
POSTGRES_PASSWORD=your_strong_password
SECRET_KEY=your_random_secret
SERVICE_TOKEN=your_random_service_token
ADMIN_PASSWORD=your_admin_password
```

启动：

```bash
docker compose -f docker-compose.postgres.yml up -d --build
```

查看日志：

```bash
docker logs -f sendgrid-web-admin
docker logs -f sendgrid-worker
```

## 3. 150w/day 推荐参数

```env
DB_ENGINE=postgres
WEB_EMBEDDED_WORKER=false
REGULAR_CHANNEL_WORKERS=5
REGULAR_TASK_CONCURRENCY=1
REGULAR_API_BATCH_SIZE=1000
REGULAR_AUTO_PACE=true
REGULAR_TARGET_HOURS=24
REGULAR_AUTO_PACE_MIN_SECONDS=30
REGULAR_AUTO_PACE_MAX_SECONDS=600
AUTO_MIGRATE_DEAD_API_PENDING=true
SEND_LOG_RETENTION_DAYS=14
RUNTIME_LOG_RETENTION_DAYS=14
```

后台创建 5 个 API 通道，每个通道设置：

```text
daily_limit = 300000
```

## 4. dead API 迁移容量规则

本版已修复迁移容量计算：

```text
可迁移容量 = daily_limit - today_sent - today_reserved
```

其中 `today_reserved` 包含目标 API 今日已经排队的 `pending + sending` 队列。这样可以避免 API 1 死亡后，把未发队列强行塞给已经排满 30 万额度的 API 2～5。

## 5. 从 SQLite 迁移到 PostgreSQL

先启动一次 PostgreSQL 版，让系统自动建表：

```bash
docker compose -f docker-compose.postgres.yml up -d postgres web
```

然后执行：

```bash
python scripts/migrate_sqlite_to_postgres.py \
  --sqlite data/web_admin_scheduler.db \
  --database-url postgresql://sendgrid:your_password@127.0.0.1:5432/sendgrid_admin
```

迁移前请先备份 SQLite 文件。
