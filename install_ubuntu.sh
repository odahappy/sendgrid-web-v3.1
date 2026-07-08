#!/usr/bin/env bash
set -Eeuo pipefail

# Ubuntu one-click installer for SendGrid Web Admin PostgreSQL + Worker.
# Default Docker install path uses Ubuntu's native docker.io packages because
# some VPS images block or break Docker's official apt key/repository setup.
# Optional: DOCKER_METHOD=official sudo bash install_ubuntu.sh

APP_DIR="${APP_DIR:-/opt/sendgrid-web-admin}"
REPO_URL="${REPO_URL:-https://github.com/odahappy/sendgrid-web-send_v3.git}"
BRANCH="${BRANCH:-main}"
DOCKER_METHOD="${DOCKER_METHOD:-ubuntu}"   # ubuntu | official | auto
COMPOSE_FILE="${COMPOSE_FILE:-}"
INSTALL_INFO_FILE="${INSTALL_INFO_FILE:-/root/sendgrid_admin_install_info.txt}"
HTTP_PORT="${HTTP_PORT:-8080}"

log() {
  echo ""
  echo "[$(date '+%F %T')] $*"
}

fail() {
  echo ""
  echo "ERROR: $*" >&2
  exit 1
}

run() {
  echo "+ $*"
  "$@"
}

need_root() {
  if [ "$(id -u)" -ne 0 ]; then
    fail "请使用 root 执行，例如：sudo bash install_ubuntu.sh"
  fi
}

compose() {
  if docker compose version >/dev/null 2>&1; then
    docker compose "$@"
  elif command -v docker-compose >/dev/null 2>&1; then
    docker-compose "$@"
  else
    fail "Docker Compose 不可用。请检查 docker compose version 或 docker-compose version。"
  fi
}

has_docker() {
  command -v docker >/dev/null 2>&1 && docker --version >/dev/null 2>&1
}

has_compose() {
  docker compose version >/dev/null 2>&1 || command -v docker-compose >/dev/null 2>&1
}

cleanup_bad_docker_sources() {
  # Bad Docker apt sources can make apt-get update fail before we even install prerequisites.
  rm -f /etc/apt/sources.list.d/docker.list
  rm -f /etc/apt/sources.list.d/docker.sources
  rm -f /etc/apt/keyrings/docker.gpg
  rm -f /etc/apt/keyrings/docker.asc
  rm -f /usr/share/keyrings/docker-archive-keyring.gpg
  apt-get clean || true
}

install_base_packages() {
  log "安装基础依赖"
  cleanup_bad_docker_sources
  run apt-get update
  run apt-get install -y ca-certificates curl gnupg git openssl unzip lsb-release apt-transport-https
}

install_docker_ubuntu() {
  log "安装 Ubuntu 自带 Docker：docker.io + compose"
  cleanup_bad_docker_sources
  run apt-get update

  # Ubuntu 24.04 commonly provides docker-compose-v2. Some images do not.
  if apt-cache show docker-compose-v2 >/dev/null 2>&1; then
    run apt-get install -y docker.io docker-compose-v2
  elif apt-cache show docker-compose-plugin >/dev/null 2>&1; then
    run apt-get install -y docker.io docker-compose-plugin
  else
    run apt-get install -y docker.io docker-compose
  fi

  systemctl enable docker || true
  systemctl start docker || true
}

install_docker_official() {
  log "安装 Docker 官方源版本：docker-ce + docker-compose-plugin"
  cleanup_bad_docker_sources
  install -m 0755 -d /etc/apt/keyrings

  # Use ASCII armored key with deb822 sources file. This is Docker's modern Ubuntu style.
  curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
  chmod a+r /etc/apt/keyrings/docker.asc

  . /etc/os-release
  local codename="${VERSION_CODENAME:-$(lsb_release -cs)}"

  cat > /etc/apt/sources.list.d/docker.sources <<EOF2
Types: deb
URIs: https://download.docker.com/linux/ubuntu
Suites: ${codename}
Components: stable
Signed-By: /etc/apt/keyrings/docker.asc
EOF2

  if ! apt-get update; then
    echo "Docker 官方源 apt update 失败，将回退到 Ubuntu 自带 docker.io。"
    install_docker_ubuntu
    return
  fi

  if ! apt-cache policy docker-ce | awk '/Candidate:/ {exit ($2 == "(none)")}' ; then
    echo "Docker 官方源没有可用 docker-ce candidate，将回退到 Ubuntu 自带 docker.io。"
    install_docker_ubuntu
    return
  fi

  run apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
  systemctl enable docker || true
  systemctl start docker || true
}

install_docker() {
  if has_docker && has_compose; then
    log "检测到 Docker 与 Compose 已安装，跳过 Docker 安装"
    docker --version
    docker compose version 2>/dev/null || docker-compose version
    systemctl start docker || true
    return
  fi

  case "${DOCKER_METHOD}" in
    ubuntu)
      install_docker_ubuntu
      ;;
    official)
      install_docker_official
      ;;
    auto)
      install_docker_official || install_docker_ubuntu
      ;;
    *)
      fail "未知 DOCKER_METHOD=${DOCKER_METHOD}，可选：ubuntu / official / auto"
      ;;
  esac

  has_docker || fail "Docker 安装失败：docker 命令不存在。"
  has_compose || fail "Docker Compose 安装失败：docker compose / docker-compose 不可用。"

  docker --version
  docker compose version 2>/dev/null || docker-compose version
}

pull_project() {
  log "拉取 / 更新项目代码"
  if [ -d "${APP_DIR}/.git" ]; then
    cd "${APP_DIR}"
    git fetch origin "${BRANCH}"
    git checkout "${BRANCH}"
    git pull origin "${BRANCH}"
  else
    rm -rf "${APP_DIR}"
    git clone -b "${BRANCH}" "${REPO_URL}" "${APP_DIR}"
    cd "${APP_DIR}"
  fi
}

select_compose_file() {
  log "选择 Docker Compose 文件"
  cd "${APP_DIR}"

  if [ -n "${COMPOSE_FILE}" ]; then
    [ -f "${COMPOSE_FILE}" ] || fail "指定的 COMPOSE_FILE 不存在：${COMPOSE_FILE}"
  elif [ -f docker-compose.yml ]; then
    COMPOSE_FILE="docker-compose.yml"
  elif [ -f docker-compose.postgres.yml ]; then
    COMPOSE_FILE="docker-compose.postgres.yml"
  else
    fail "找不到 docker-compose.yml 或 docker-compose.postgres.yml"
  fi

  echo "使用 Compose 文件：${COMPOSE_FILE}"
}

get_env_value() {
  local key="$1"
  [ -f .env ] || return 0
  grep -E "^${key}=" .env | tail -n 1 | cut -d '=' -f 2- || true
}

set_env() {
  local key="$1"
  local value="$2"
  value="${value//$'\r'/}"
  value="${value//$'\n'/}"

  if grep -qE "^${key}=" .env; then
    local escaped
    escaped="$(printf '%s' "${value}" | sed -e 's/[\/&|]/\\&/g')"
    sed -i "s|^${key}=.*|${key}=${escaped}|g" .env
  else
    echo "${key}=${value}" >> .env
  fi
}

random_hex() {
  openssl rand -hex "$1"
}

setup_env() {
  log "生成 / 更新 .env"
  cd "${APP_DIR}"
  [ -f .env.example ] || fail "缺少 .env.example，当前目录：$(pwd)"

  if [ ! -f .env ]; then
    cp .env.example .env
  fi

  local pg_db pg_user pg_pass admin_user admin_pass secret service_token
  pg_db="$(get_env_value POSTGRES_DB)"; pg_db="${pg_db:-sendgrid_admin}"
  pg_user="$(get_env_value POSTGRES_USER)"; pg_user="${pg_user:-sendgrid}"
  pg_pass="$(get_env_value POSTGRES_PASSWORD)"; pg_pass="${pg_pass:-$(random_hex 16)}"
  admin_user="$(get_env_value ADMIN_USERNAME)"; admin_user="${admin_user:-admin}"
  admin_pass="$(get_env_value ADMIN_PASSWORD)"; admin_pass="${admin_pass:-$(random_hex 12)}"
  secret="$(get_env_value SECRET_KEY)"; secret="${secret:-$(random_hex 32)}"
  service_token="$(get_env_value SERVICE_TOKEN)"; service_token="${service_token:-$(random_hex 32)}"

  # Replace unsafe defaults on fresh installs.
  [ "${pg_pass}" = "change_me_strong_password" ] && pg_pass="$(random_hex 16)"
  [ "${admin_pass}" = "change_me_admin_password" ] && admin_pass="$(random_hex 12)"
  [ "${admin_pass}" = "admin123456" ] && admin_pass="$(random_hex 12)"
  [ "${secret}" = "change_me_random_secret_key" ] && secret="$(random_hex 32)"
  [ "${secret}" = "change-this-secret-key" ] && secret="$(random_hex 32)"
  [ "${service_token}" = "change_me_random_service_token" ] && service_token="$(random_hex 32)"
  [ "${service_token}" = "change-me-in-production" ] && service_token="$(random_hex 32)"

  set_env DB_ENGINE postgres
  set_env WEB_EMBEDDED_WORKER false
  set_env SERVER_HOST 0.0.0.0
  set_env SERVER_PORT "${HTTP_PORT}"

  set_env POSTGRES_DB "${pg_db}"
  set_env POSTGRES_USER "${pg_user}"
  set_env POSTGRES_PASSWORD "${pg_pass}"
  set_env DATABASE_URL "postgresql://${pg_user}:${pg_pass}@postgres:5432/${pg_db}"

  set_env ADMIN_USERNAME "${admin_user}"
  set_env ADMIN_PASSWORD "${admin_pass}"
  set_env SECRET_KEY "${secret}"
  set_env SERVICE_TOKEN "${service_token}"

  # 5 API × 300000/day = 150w/day recommended defaults.
  set_env REGULAR_CHANNEL_WORKERS 5
  set_env REGULAR_TASK_CONCURRENCY 1
  set_env REGULAR_API_BATCH_SIZE 1000
  set_env REGULAR_AUTO_PACE true
  set_env REGULAR_TARGET_HOURS 24
  set_env REGULAR_AUTO_PACE_MIN_SECONDS 30
  set_env REGULAR_AUTO_PACE_MAX_SECONDS 600
  set_env REGULAR_LOG_REQUEST_DETAILS false
  set_env REGULAR_SEND_LOG_RESPONSE_MAX_BYTES 500
  set_env SEND_LOG_RETENTION_DAYS 14
  set_env RUNTIME_LOG_RETENTION_DAYS 14
  set_env MAINTENANCE_INTERVAL_MINUTES 60
  set_env SUMMARY_REBUILD_INTERVAL_MINUTES 60
  set_env AUTO_MIGRATE_DEAD_API_PENDING true

  mkdir -p uploads/templates logs data
  chmod 600 .env
}

start_stack() {
  log "构建并启动 PostgreSQL + Web + Worker"
  cd "${APP_DIR}"
  compose -f "${COMPOSE_FILE}" up -d --build
}

save_info() {
  log "保存安装信息"
  cd "${APP_DIR}"

  local admin_user admin_pass pg_db pg_user pg_pass server_ip
  admin_user="$(get_env_value ADMIN_USERNAME)"
  admin_pass="$(get_env_value ADMIN_PASSWORD)"
  pg_db="$(get_env_value POSTGRES_DB)"
  pg_user="$(get_env_value POSTGRES_USER)"
  pg_pass="$(get_env_value POSTGRES_PASSWORD)"
  server_ip="$(hostname -I 2>/dev/null | awk '{print $1}' || true)"

  cat > "${INSTALL_INFO_FILE}" <<EOF2
SendGrid Web Admin 安装信息
生成时间：$(date)

项目目录：${APP_DIR}
Compose 文件：${COMPOSE_FILE}
Docker 安装方式：${DOCKER_METHOD}

后台地址：
http://${server_ip:-服务器IP}:${HTTP_PORT}

后台账号：${admin_user}
后台密码：${admin_pass}

PostgreSQL DB：${pg_db}
PostgreSQL USER：${pg_user}
PostgreSQL PASSWORD：${pg_pass}

常用命令：
cd ${APP_DIR}
docker compose -f ${COMPOSE_FILE} ps
docker compose -f ${COMPOSE_FILE} logs -f web
docker compose -f ${COMPOSE_FILE} logs -f worker
docker compose -f ${COMPOSE_FILE} restart
docker compose -f ${COMPOSE_FILE} down
EOF2
  chmod 600 "${INSTALL_INFO_FILE}"

  echo ""
  echo "=================================================="
  echo "安装完成"
  echo "=================================================="
  echo "后台地址："
  if [ -n "${server_ip}" ]; then
    echo "http://${server_ip}:${HTTP_PORT}"
  fi
  echo "http://服务器IP:${HTTP_PORT}"
  echo ""
  echo "后台账号：${admin_user}"
  echo "后台密码：${admin_pass}"
  echo ""
  echo "安装信息已保存：${INSTALL_INFO_FILE}"
  echo ""
  echo "进入后台后添加 5 个 SendGrid API 通道，每个 daily_limit 建议设置 300000。"
  echo "=================================================="
}

print_status() {
  log "容器状态"
  cd "${APP_DIR}"
  compose -f "${COMPOSE_FILE}" ps || true
}

main() {
  need_root
  echo "=================================================="
  echo " SendGrid Web Admin Ubuntu Installer"
  echo "=================================================="
  echo "APP_DIR       = ${APP_DIR}"
  echo "REPO_URL      = ${REPO_URL}"
  echo "BRANCH        = ${BRANCH}"
  echo "DOCKER_METHOD = ${DOCKER_METHOD}"
  echo "HTTP_PORT     = ${HTTP_PORT}"
  echo "=================================================="

  install_base_packages
  install_docker
  pull_project
  select_compose_file
  setup_env
  start_stack
  print_status
  save_info
}

main "$@"
