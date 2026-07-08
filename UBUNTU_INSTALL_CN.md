# Ubuntu 一键安装说明

本项目推荐使用 Docker Compose 部署 PostgreSQL + Web + Worker 三个服务。

## 最简单安装

公开仓库可以直接执行：

```bash
curl -fsSL https://raw.githubusercontent.com/odahappy/sendgrid-web-send_v3/main/install_ubuntu.sh | sudo bash
```

脚本默认使用 Ubuntu 自带的 `docker.io` 和 `docker-compose-v2`，避免部分 VPS 因 Docker 官方源 GPG key 导致安装失败。

安装完成后，脚本会输出后台地址、账号和随机生成的密码，并保存到：

```bash
/root/sendgrid_admin_install_info.txt
```

查看密码：

```bash
cat /root/sendgrid_admin_install_info.txt
```

## 访问后台

```text
http://服务器IP:8080
```

默认账号为 `admin`，密码以安装脚本最终输出为准。

## 150w/day 推荐设置

进入后台后添加 5 个 SendGrid API 通道，每个通道设置：

```text
daily_limit = 300000
```

合计：

```text
5 × 300000 = 1500000 / day
```

## 常用命令

```bash
cd /opt/sendgrid-web-admin

docker compose ps
docker compose logs -f web
docker compose logs -f worker
docker compose restart
docker compose down
```

如果服务器只支持旧版 Compose，也可以使用：

```bash
docker-compose ps
docker-compose logs -f web
docker-compose logs -f worker
```

## 重新安装 / 更新

再次执行安装命令即可，脚本会自动进入 `/opt/sendgrid-web-admin` 并 `git pull`：

```bash
curl -fsSL https://raw.githubusercontent.com/odahappy/sendgrid-web-send_v3/main/install_ubuntu.sh | sudo bash
```

已有 `.env` 会被保留，脚本只会补齐和修正必要配置。

## 可选：使用 Docker 官方源

默认不使用 Docker 官方源。如果确实要使用官方 Docker Engine，可以执行：

```bash
curl -fsSL https://raw.githubusercontent.com/odahappy/sendgrid-web-send_v3/main/install_ubuntu.sh | sudo DOCKER_METHOD=official bash
```

如果官方源失败，建议改回默认方式：

```bash
curl -fsSL https://raw.githubusercontent.com/odahappy/sendgrid-web-send_v3/main/install_ubuntu.sh | sudo DOCKER_METHOD=ubuntu bash
```

## 卸载项目容器

保留数据库数据：

```bash
cd /opt/sendgrid-web-admin
docker compose down
```

删除容器并删除 PostgreSQL 数据卷：

```bash
cd /opt/sendgrid-web-admin
docker compose down -v
```

`down -v` 会删除数据库数据，谨慎执行。
