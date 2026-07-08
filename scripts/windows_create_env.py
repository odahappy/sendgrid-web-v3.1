import os
import secrets
import string
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ENV_PATH = ROOT / ".env"

alphabet = string.ascii_letters + string.digits

def rand_password(n=16):
    return ''.join(secrets.choice(alphabet) for _ in range(n))

def rand_token(n=48):
    return secrets.token_urlsafe(n)

def read_env(path: Path):
    data = {}
    if not path.exists():
        return data
    for line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        if not line.strip() or line.lstrip().startswith('#') or '=' not in line:
            continue
        k, v = line.split('=', 1)
        data[k.strip()] = v.strip()
    return data

def write_env(path: Path, values: dict):
    content = f"""# Windows 10 CN local config
# Generated automatically. Do not upload this file to GitHub.

SERVER_HOST={values.get('SERVER_HOST','127.0.0.1')}
SERVER_PORT={values.get('SERVER_PORT','8080')}
SERVER_AUTO_INCREMENT_PORT=true
SERVER_PORT_SCAN_LIMIT=100

DATABASE_PATH=data/web_admin_scheduler.db
UPLOAD_DIR=uploads
TEMPLATE_STORAGE_DIR=uploads/templates

ADMIN_USERNAME={values.get('ADMIN_USERNAME','admin')}
ADMIN_PASSWORD={values['ADMIN_PASSWORD']}

SECRET_KEY={values['SECRET_KEY']}
SERVICE_TOKEN={values['SERVICE_TOKEN']}

WORKER_INTERVAL_SECONDS=30
MAX_SEND_PER_TICK=5
REQUEST_TIMEOUT_SECONDS=30

# Recipient pool upload is unlimited in code; this legacy setting is kept for compatibility.
MAX_RECIPIENT_UPLOAD_BYTES=5242880
MAX_TEMPLATE_UPLOAD_BYTES=1048576
MAX_TEMPLATE_FILES_PER_UPLOAD=20

REQUIRE_UNSUBSCRIBE_FOR_MARKETING=false

# Regular mail sender speed settings. 90-140ms is per-thread random extra interval.
REGULAR_WORKER_CONCURRENCY=20
REGULAR_TASK_CONCURRENCY=20
REGULAR_WORKER_BATCH_SIZE=100
REGULAR_WORKER_MAX_RUNTIME_SECONDS=30

# API 死亡检测：SendGrid 返回 401 超过 5 条后，会二次测试确认；确认仍 401 则停止任务并显示死亡。
API_DEAD_401_THRESHOLD=5
"""
    path.write_text(content, encoding="utf-8")

existing = read_env(ENV_PATH)
if ENV_PATH.exists():
    print(".env already exists, keeping existing ADMIN_PASSWORD.")
    print("ADMIN_USERNAME=" + existing.get('ADMIN_USERNAME', 'admin'))
    print("ADMIN_PASSWORD=" + existing.get('ADMIN_PASSWORD', '(not found)'))
else:
    values = {
        'SERVER_HOST': os.getenv('SERVER_HOST', '127.0.0.1'),
        'SERVER_PORT': os.getenv('SERVER_PORT', '8080'),
        'ADMIN_USERNAME': 'admin',
        'ADMIN_PASSWORD': rand_password(16),
        'SECRET_KEY': rand_token(48),
        'SERVICE_TOKEN': rand_token(40),
    }
    write_env(ENV_PATH, values)
    print("Created .env with random local secrets.")
    print("ADMIN_USERNAME=admin")
    print("ADMIN_PASSWORD=" + values['ADMIN_PASSWORD'])
