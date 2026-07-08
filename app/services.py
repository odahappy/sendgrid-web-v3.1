import json
import random
import os
import re
import hashlib
import shutil
from pathlib import Path
from datetime import datetime, timedelta
from urllib.parse import quote, urlsplit, urlunsplit
import time
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

from .config import get_settings
from .crypto import protect, unprotect
from .db import q_all, q_one, execute, execute_many, execute_rowcount, execute_transaction, today, get_conn
from .utils import now_iso, parse_recipient_line, is_valid_email, code8, render_vars


SENDGRID_URL = "https://api.sendgrid.com/v3/mail/send"
SENDGRID_SCOPES_URL = "https://api.sendgrid.com/v3/scopes"



_RUNTIME_LOG_LOCK = threading.RLock()
_RUNTIME_STATUS_FILE = Path(__file__).resolve().parent.parent / "script_runtime_status.txt"
_RUNTIME_LOG_FILE = Path(__file__).resolve().parent.parent / "script_runtime_log.txt"
_RUNTIME_LOG_FILE_MAX_BYTES = 5 * 1024 * 1024
_SCHEDULE_SUMMARY_CACHE = {"ts": 0.0, "data": None}
_REGULAR_ROUND_ROBIN_CURSOR = {"last_task_id": 0}
_MAINTENANCE_STATE = {"last_run_ts": 0.0, "last_summary_rebuild_ts": 0.0}


def _runtime_detail_to_json(detail):
    if detail is None:
        return None
    try:
        return json.dumps(detail, ensure_ascii=False, default=str)
    except Exception:
        return json.dumps({"detail": str(detail)}, ensure_ascii=False)


def _write_runtime_text_files(created_at, level, category, message, detail_json=None):
    line = "[{}] [{}] [{}] {}".format(created_at, level.upper(), category, message)
    if detail_json:
        line += " | " + str(detail_json)[:2000]
    line += "\n"
    try:
        with _RUNTIME_LOG_LOCK:
            try:
                if _RUNTIME_LOG_FILE.exists() and _RUNTIME_LOG_FILE.stat().st_size > _RUNTIME_LOG_FILE_MAX_BYTES:
                    backup = _RUNTIME_LOG_FILE.with_name("script_runtime_log.old.txt")
                    if backup.exists():
                        backup.unlink()
                    _RUNTIME_LOG_FILE.rename(backup)
            except Exception:
                pass
            with _RUNTIME_LOG_FILE.open("a", encoding="utf-8") as f:
                f.write(line)
            _RUNTIME_STATUS_FILE.write_text(line, encoding="utf-8")
    except Exception:
        # Never let logging break sending.
        pass


def log_runtime_event(level, category, message, detail=None, write_db=True):
    """Record script/worker state without slowing down bulk sends.

    The UI reads from script_runtime_log. The project root also keeps:
    - script_runtime_status.txt: latest status line
    - script_runtime_log.txt: append-only rolling runtime log
    """
    created_at = now_iso()
    level = (level or "info").strip().lower()[:20] or "info"
    category = (category or "system").strip().lower()[:50] or "system"
    message = str(message or "")[:2000]
    detail_json = _runtime_detail_to_json(detail)
    _write_runtime_text_files(created_at, level, category, message, detail_json)
    if not write_db:
        return
    try:
        execute("""
            INSERT INTO script_runtime_log (created_at, level, category, message, detail_json)
            VALUES (?, ?, ?, ?, ?)
        """, (created_at, level, category, message, detail_json))
    except Exception:
        # Table may not exist during first bootstrap; TXT log still records it.
        pass


def get_runtime_log_summary():
    latest = q_one("""
        SELECT created_at, level, category, message, detail_json
        FROM script_runtime_log
        ORDER BY created_at DESC, id DESC
        LIMIT 1
    """) or {}
    recent_cutoff = (datetime.now() - timedelta(minutes=10)).isoformat(timespec="seconds")
    counters = q_one("""
        SELECT
            COUNT(*) AS total_count,
            SUM(CASE WHEN level IN ('error','critical') THEN 1 ELSE 0 END) AS error_count,
            SUM(CASE WHEN level='warn' THEN 1 ELSE 0 END) AS warn_count,
            SUM(CASE WHEN created_at >= ? THEN 1 ELSE 0 END) AS recent_count
        FROM script_runtime_log
    """, (recent_cutoff,)) or {"total_count": 0, "error_count": 0, "warn_count": 0, "recent_count": 0}
    for k in ("total_count", "error_count", "warn_count", "recent_count"):
        counters[k] = int(counters.get(k) or 0)
    recent = q_all("""
        SELECT created_at, level, category, message, detail_json
        FROM script_runtime_log
        ORDER BY created_at DESC, id DESC
        LIMIT 10
    """)
    return {
        "latest": latest,
        "counters": counters,
        "recent": recent,
        "status_file": str(_RUNTIME_STATUS_FILE),
        "log_file": str(_RUNTIME_LOG_FILE),
    }


def get_runtime_log_rows(level="all", category="all", page=1, page_size=200):
    level = (level or "all").strip().lower()
    category = (category or "all").strip().lower()
    try:
        page = max(1, int(page or 1))
    except Exception:
        page = 1
    try:
        page_size = int(page_size or 200)
    except Exception:
        page_size = 200
    page_size = max(20, min(page_size, 500))
    where = ["1=1"]
    params = []
    if level != "all":
        where.append("level=?")
        params.append(level)
    if category != "all":
        where.append("category=?")
        params.append(category)
    where_sql = " AND ".join(where)
    total = int((q_one("SELECT COUNT(*) AS c FROM script_runtime_log WHERE " + where_sql, tuple(params)) or {"c": 0}).get("c") or 0)
    total_pages = max(1, (total + page_size - 1) // page_size)
    page = min(page, total_pages)
    offset = (page - 1) * page_size
    rows = q_all("""
        SELECT id, created_at, level, category, message, detail_json
        FROM script_runtime_log
        WHERE {where_sql}
        ORDER BY created_at DESC, id DESC
        LIMIT ? OFFSET ?
    """.format(where_sql=where_sql), tuple(params + [page_size, offset]))
    categories = q_all("""
        SELECT category, COUNT(*) AS total_count
        FROM script_runtime_log
        GROUP BY category
        ORDER BY total_count DESC, category ASC
        LIMIT 50
    """)
    for c in categories:
        c["total_count"] = int(c.get("total_count") or 0)
    return {
        "rows": rows,
        "total": total,
        "page": page,
        "page_size": page_size,
        "total_pages": total_pages,
        "level": level,
        "category": category,
        "categories": categories,
    }



def normalize_proxy_url(raw_proxy_url):
    """Normalize common proxy inputs into a requests-compatible proxy URL.

    Supported examples:
    - 209.166.41.146:7723:username:password -> http://username:password@209.166.41.146:7723
    - 209.166.41.146:7723 -> http://209.166.41.146:7723
    - http://user:pass@ip:port -> kept as-is
    - socks5://user:pass@ip:port -> kept as-is, requires requests[socks]
    """
    raw = (raw_proxy_url or "").strip()
    if not raw:
        return ""

    # Already a standard proxy URL accepted by requests.
    if "://" in raw:
        return raw

    parts = raw.split(":")
    if len(parts) == 4:
        host, port, username, password = [x.strip() for x in parts]
        if host and port and username:
            return "http://{}:{}@{}:{}".format(
                quote(username, safe=""),
                quote(password, safe=""),
                host,
                port,
            )

    if len(parts) == 2:
        host, port = [x.strip() for x in parts]
        if host and port:
            return "http://{}:{}".format(host, port)

    # Keep unknown format unchanged so the tester can return the real error message.
    return raw


def mask_proxy_url(proxy_url):
    url = normalize_proxy_url(proxy_url)
    if not url:
        return "-"
    try:
        parsed = urlsplit(url)
        if not parsed.scheme or not parsed.netloc:
            return url
        host = parsed.hostname or ""
        port = (":{}".format(parsed.port)) if parsed.port else ""
        if parsed.username or parsed.password:
            netloc = "***:***@{}{}".format(host, port)
        else:
            netloc = "{}{}".format(host, port)
        return urlunsplit((parsed.scheme, netloc, "", "", ""))
    except Exception:
        return url


def test_proxy_url(proxy_url, timeout=12):
    normalized = normalize_proxy_url(proxy_url)
    if not normalized:
        return {
            "ok": False,
            "normalized_url": "",
            "masked_url": "-",
            "message": "FAIL：代理地址为空。",
        }

    proxies = {"http": normalized, "https": normalized}
    test_urls = [
        "https://api.ipify.org?format=json",
        "https://httpbin.org/ip",
        "http://httpbin.org/ip",
    ]
    errors = []
    for url in test_urls:
        start = time.time()
        try:
            resp = requests.get(url, proxies=proxies, timeout=timeout)
            elapsed_ms = int((time.time() - start) * 1000)
            body = (resp.text or "")[:500].replace("\n", " ")
            exit_ip = ""
            try:
                data = resp.json()
                exit_ip = data.get("ip") or data.get("origin") or ""
            except Exception:
                pass
            if 200 <= resp.status_code < 300:
                msg = "OK：代理测试成功；出口IP：{}；耗时：{}ms；格式：{}".format(
                    exit_ip or "未知", elapsed_ms, mask_proxy_url(normalized)
                )
                return {
                    "ok": True,
                    "normalized_url": normalized,
                    "masked_url": mask_proxy_url(normalized),
                    "http_status": resp.status_code,
                    "elapsed_ms": elapsed_ms,
                    "exit_ip": exit_ip,
                    "message": msg,
                }
            errors.append("{} HTTP {} {}".format(url, resp.status_code, body[:160]))
        except Exception as exc:
            errors.append("{} {}: {}".format(url, exc.__class__.__name__, str(exc)[:220]))

    msg = "FAIL：代理测试失败；格式：{}；错误：{}".format(
        mask_proxy_url(normalized), " | ".join(errors[-2:])
    )
    return {
        "ok": False,
        "normalized_url": normalized,
        "masked_url": mask_proxy_url(normalized),
        "message": msg,
    }



def hash_password(password):
    password = password or ""
    salt = os.urandom(16).hex()
    digest = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), salt.encode("utf-8"), 200000
    ).hex()
    return "pbkdf2_sha256${}${}".format(salt, digest)


def verify_password(password, stored_hash):
    if not stored_hash or not stored_hash.startswith("pbkdf2_sha256$"):
        return False
    try:
        _, salt, digest = stored_hash.split("$", 2)
        check = hashlib.pbkdf2_hmac(
            "sha256", (password or "").encode("utf-8"), salt.encode("utf-8"), 200000
        ).hex()
        return check == digest
    except Exception:
        return False


def authenticate_user(username, password):
    user = q_one("SELECT * FROM users WHERE username=?", ((username or "").strip(),))
    if not user:
        return None
    if user.get("status") != "active":
        return None
    if not verify_password(password, user.get("password_hash")):
        return None
    execute("UPDATE users SET last_login_at=?, updated_at=? WHERE id=?", (now_iso(), now_iso(), user["id"]))
    return {
        "id": user["id"],
        "username": user["username"],
        "display_name": user.get("display_name") or user["username"],
        "role": user.get("role") or "member",
    }


def create_user(username, password, display_name, role, status):
    username = (username or "").strip()
    if not username:
        raise ValueError("username is required")
    if not password:
        raise ValueError("password is required")
    role = role if role in ("admin", "member") else "member"
    status = status if status in ("active", "disabled") else "active"
    return execute("""
        INSERT INTO users (username, password_hash, display_name, role, status, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """, (username, hash_password(password), display_name or username, role, status, now_iso(), now_iso()))


def update_user(user_id, display_name, role, status, password=None):
    role = role if role in ("admin", "member") else "member"
    status = status if status in ("active", "disabled") else "active"
    if password and password.strip():
        execute("""
            UPDATE users
            SET display_name=?, role=?, status=?, password_hash=?, updated_at=?
            WHERE id=?
        """, (display_name, role, status, hash_password(password.strip()), now_iso(), user_id))
    else:
        execute("""
            UPDATE users
            SET display_name=?, role=?, status=?, updated_at=?
            WHERE id=?
        """, (display_name, role, status, now_iso(), user_id))


def create_tag(name, service_type, remark):
    return execute("""
        INSERT INTO tags (name, service_type, remark, status, created_at, updated_at)
        VALUES (?, ?, ?, 'active', ?, ?)
    """, (name, service_type, remark, now_iso(), now_iso()))


def create_proxy(name, proxy_url):
    normalized_url = normalize_proxy_url(proxy_url)
    return execute("""
        INSERT INTO proxies (name, proxy_url_protected, status, last_test_result, created_at, updated_at)
        VALUES (?, ?, 'active', ?, ?, ?)
    """, (name, protect(normalized_url), "未测试；格式：{}".format(mask_proxy_url(normalized_url)), now_iso(), now_iso()))


def update_proxy(proxy_id, name, proxy_url, status):
    proxy = q_one("SELECT * FROM proxies WHERE id=?", (proxy_id,))
    if not proxy:
        raise ValueError("代理不存在。")

    allowed_statuses = {"active", "paused", "disabled"}
    status = (status or "active").strip()
    if status not in allowed_statuses:
        status = "active"

    old_raw = unprotect(proxy.get("proxy_url_protected") or "")
    old_normalized = normalize_proxy_url(old_raw)
    if proxy_url and proxy_url.strip():
        normalized_url = normalize_proxy_url(proxy_url)
        last_test_result = "已更新，待测试；格式：{}".format(mask_proxy_url(normalized_url))
    else:
        normalized_url = old_normalized
        last_test_result = proxy.get("last_test_result") or "未测试；格式：{}".format(mask_proxy_url(normalized_url))

    execute("""
        UPDATE proxies
        SET name=?, proxy_url_protected=?, status=?, last_test_result=?, updated_at=?
        WHERE id=?
    """, (name, protect(normalized_url), status, last_test_result, now_iso(), proxy_id))
    return proxy_id


def delete_proxy(proxy_id):
    proxy = q_one("SELECT * FROM proxies WHERE id=?", (proxy_id,))
    if not proxy:
        raise ValueError("代理不存在。")
    row = q_one("SELECT COUNT(*) AS n FROM send_channels WHERE proxy_id=?", (proxy_id,)) or {}
    bound_channels = int(row.get("n") or 0)
    if bound_channels:
        execute("""
            UPDATE send_channels
            SET proxy_id=NULL, updated_at=?
            WHERE proxy_id=?
        """, (now_iso(), proxy_id))
    execute("DELETE FROM proxies WHERE id=?", (proxy_id,))
    return {"deleted": True, "unlinked_channels": bound_channels}


def get_proxies_for_dashboard():
    rows = q_all("SELECT * FROM proxies ORDER BY id DESC")
    for row in rows:
        raw = unprotect(row.get("proxy_url_protected") or "")
        normalized = normalize_proxy_url(raw)
        row["proxy_url_preview"] = mask_proxy_url(normalized)
    return rows


def test_proxy(proxy_id):
    proxy = q_one("SELECT * FROM proxies WHERE id=?", (proxy_id,))
    if not proxy:
        raise ValueError("代理不存在。")
    raw = unprotect(proxy.get("proxy_url_protected") or "")
    result = test_proxy_url(raw)
    # If the old stored value was the compact host:port:user:pass format, save the normalized URL.
    execute("""
        UPDATE proxies
        SET proxy_url_protected=?, last_test_result=?, updated_at=?
        WHERE id=?
    """, (protect(result.get("normalized_url") or normalize_proxy_url(raw)), result.get("message") or "测试完成", now_iso(), proxy_id))
    return result


def create_channel(tag_id, name, api_key, from_email, from_name, proxy_id, daily_limit):
    return execute("""
        INSERT INTO send_channels (
            tag_id, name, api_key_protected, from_email, from_name,
            proxy_id, daily_limit, status, created_at, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, 'active', ?, ?)
    """, (
        tag_id, name, protect(api_key), from_email, from_name,
        proxy_id if proxy_id else None, daily_limit, now_iso(), now_iso()
    ))


def update_channel(channel_id, tag_id, name, api_key, from_email, from_name, proxy_id, daily_limit, status):
    if api_key and api_key.strip():
        execute("""
            UPDATE send_channels
            SET tag_id=?, name=?, api_key_protected=?, from_email=?, from_name=?,
                proxy_id=?, daily_limit=?, status=?,
                api_401_count=0, last_401_at=NULL, api_dead_confirmed_at=NULL, api_dead_reason=NULL,
                last_validation_at=?, last_validation_result=?, updated_at=?
            WHERE id=?
        """, (tag_id, name, protect(api_key.strip()), from_email, from_name, proxy_id if proxy_id else None,
              daily_limit, status, now_iso(), "API Key 已更新，401计数已清零", now_iso(), channel_id))
    else:
        execute("""
            UPDATE send_channels
            SET tag_id=?, name=?, from_email=?, from_name=?,
                proxy_id=?, daily_limit=?, status=?, updated_at=?
            WHERE id=?
        """, (tag_id, name, from_email, from_name, proxy_id if proxy_id else None,
              daily_limit, status, now_iso(), channel_id))


def create_recipient_list(tag_id, name, list_group):
    return execute("""
        INSERT INTO recipient_lists (tag_id, name, list_group, status, created_at, updated_at)
        VALUES (?, ?, ?, 'active', ?, ?)
    """, (tag_id, name, list_group, now_iso(), now_iso()))


def import_recipients(list_id, content_bytes):
    text = content_bytes.decode("utf-8", errors="ignore")
    rows = []
    seen = set()
    invalid = 0
    for line in text.splitlines():
        parsed = parse_recipient_line(line)
        if not parsed:
            if line.strip() and not line.strip().startswith("#"):
                invalid += 1
            continue
        email, name = parsed
        if email in seen:
            continue
        seen.add(email)
        rows.append((list_id, email, name, "active", now_iso()))

    if rows:
        execute_many("""
            INSERT OR IGNORE INTO recipients (list_id, email, name, status, created_at)
            VALUES (?, ?, ?, ?, ?)
        """, rows)
    return {"imported": len(rows), "invalid": invalid}


def create_template_group(tag_id, name):
    return execute("""
        INSERT INTO template_groups (tag_id, name, status, created_at, updated_at)
        VALUES (?, ?, 'active', ?, ?)
    """, (tag_id, name, now_iso(), now_iso()))


def update_template_group(group_id, tag_id, name, status):
    status = status if status in ("active", "paused", "disabled") else "active"
    return execute_rowcount("""
        UPDATE template_groups
        SET tag_id=?, name=?, status=?, updated_at=?
        WHERE id=?
    """, (tag_id, name, status, now_iso(), group_id))


def delete_template_group(group_id):
    used = q_one("SELECT COUNT(*) AS c FROM mail_tasks WHERE template_group_id=?", (group_id,))
    if used and int(used["c"]) > 0:
        raise ValueError("Template group is used by mail tasks and cannot be deleted.")

    execute("DELETE FROM template_files WHERE group_id=?", (group_id,))
    deleted = execute_rowcount("DELETE FROM template_groups WHERE id=?", (group_id,))

    settings = get_settings()
    folder = Path(settings.template_storage_dir) / str(group_id)
    if folder.exists():
        shutil.rmtree(folder)

    return deleted


def save_template_file(group_id, filename, content_bytes):
    settings = get_settings()
    safe_name = filename.replace("\\", "_").replace("/", "_")
    folder = Path(settings.template_storage_dir) / str(group_id)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / safe_name
    path.write_bytes(content_bytes)
    text = content_bytes.decode("utf-8", errors="ignore").lower()
    has_unsub = 1 if ("unsubscribe" in text or "退订" in text) else 0
    return execute("""
        INSERT INTO template_files (group_id, filename, file_path, has_unsubscribe, created_at)
        VALUES (?, ?, ?, ?, ?)
    """, (group_id, safe_name, str(path), has_unsub, now_iso()))


def _read_template_file_for_editor(file_path):
    try:
        return Path(file_path).read_text(encoding="utf-8", errors="ignore")
    except Exception as exc:
        return "<!-- 读取模板文件失败：{} -->".format(str(exc))


def get_template_groups_with_files():
    groups = q_all("""
        SELECT g.*, t.name AS tag_name,
               (SELECT COUNT(*) FROM template_files f WHERE f.group_id=g.id) AS file_count
        FROM template_groups g
        LEFT JOIN tags t ON t.id=g.tag_id
        ORDER BY g.id DESC
    """)
    for group in groups:
        files = q_all("""
            SELECT id, group_id, filename, file_path, has_unsubscribe, created_at
            FROM template_files
            WHERE group_id=?
            ORDER BY id ASC
        """, (group["id"],))
        for item in files:
            content = _read_template_file_for_editor(item.get("file_path") or "")
            item["content"] = content
            item["content_size"] = len(content.encode("utf-8", errors="ignore"))
            item["modal_id"] = "templateFileEdit{}".format(item["id"])
        group["files"] = files
    return groups


def update_template_file_content(file_id, html_content):
    row = q_one("SELECT * FROM template_files WHERE id=?", (file_id,))
    if not row:
        raise ValueError("Template file not found")

    content = html_content or ""
    content_bytes = content.encode("utf-8")
    max_bytes = get_settings().max_template_upload_bytes
    if len(content_bytes) > max_bytes:
        raise ValueError("HTML content is too large. Max allowed is {} bytes.".format(max_bytes))

    path = Path(row["file_path"])
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")

    low = content.lower()
    has_unsub = 1 if ("unsubscribe" in low or "退订" in low) else 0
    execute_rowcount("UPDATE template_files SET has_unsubscribe=? WHERE id=?", (has_unsub, file_id))
    return {"ok": True, "id": file_id, "bytes": len(content_bytes)}



POOL_MAIN = "main"
# Backward-compatible aliases for old warm-up pool names.
POOL_0_3 = POOL_MAIN
POOL_4_30 = POOL_MAIN
# 历史版本曾经有 0-3天库 / 4-30天库。当前版本已合并为一个收件人池。
# 为了兼容旧数据库和旧表单参数，旧 pool_type 会被统一归一化为 main。
POOL_TYPES = (POOL_MAIN,)
POOL_NAMES = {
    POOL_MAIN: "合并收件人池",
}

# SQLite has a hard limit on the number of bound parameters in one SQL
# statement. Large recipient pools, such as 450k emails, must therefore be
# inserted/updated in small batches instead of one huge WHERE id IN (...).
SQLITE_ID_BATCH_SIZE = 500
REGULAR_QUEUE_CHUNK_SIZE = 2000


def _chunks(items, size):
    for start in range(0, len(items), size):
        yield items[start:start + size]


def _reserve_pool_ids_in_batches(cur, task_id, pool_ids):
    if not pool_ids:
        return 0
    total = 0
    stamp = now_iso()
    for part in _chunks(list(pool_ids), SQLITE_ID_BATCH_SIZE):
        placeholders = ",".join("?" for _ in part)
        cur.execute("""
            UPDATE recipient_pool
            SET status='reserved', reserved_task_id=?, reserved_at=?, updated_at=?
            WHERE id IN ({}) AND status='available'
        """.format(placeholders), (task_id, stamp, stamp, *part))
        total += cur.rowcount if cur.rowcount is not None else 0
    return total


def _pool_name(pool_type):
    return POOL_NAMES.get(_normalize_pool_type(pool_type), "合并收件人池")


def _normalize_pool_type(pool_type):
    value = (pool_type or "").strip()
    if value in ("", "main", "merged", "all", "warmup_0_3", "warmup_4_30"):
        return POOL_MAIN
    return POOL_MAIN


def _normalize_source_name(source_name):
    return (source_name or "").strip()


def _source_where_sql(source_name):
    """Return SQL fragment and params for matching a recipient source label."""
    source_name = _normalize_source_name(source_name)
    if source_name:
        return " AND source_name=?", [source_name]
    return "", []


def _available_source_count(tag_id, source_name=""):
    source_sql, source_params = _source_where_sql(source_name)
    row = q_one(
        "SELECT COUNT(*) AS c FROM recipient_pool WHERE tag_id=? AND status='available'" + source_sql,
        (int(tag_id), *source_params),
    )
    return int(row["c"] if row else 0)


def import_recipient_pool(tag_id, pool_type, source_name, content_bytes):
    """Import recipients into one of the two reusable recipient pools.

    The upload-size limit is intentionally not enforced for recipient pools.
    Duplicate emails inside the same tag + pool are ignored by the UNIQUE index.
    """
    pool_type = _normalize_pool_type(pool_type)
    tag = q_one("SELECT id FROM tags WHERE id=?", (tag_id,))
    if not tag:
        raise ValueError("Tag not found")

    text = content_bytes.decode("utf-8", errors="ignore")
    source_name = (source_name or "").strip() or _pool_name(pool_type)
    rows = []
    seen = set()
    invalid = 0
    for line in text.splitlines():
        parsed = parse_recipient_line(line)
        if not parsed:
            if line.strip() and not line.strip().startswith("#"):
                invalid += 1
            continue
        email, name = parsed
        email_key = email.strip().lower()
        if not email_key or email_key in seen:
            continue
        seen.add(email_key)
        rows.append((
            int(tag_id), email_key, name, pool_type, "available",
            source_name, now_iso(), now_iso(),
        ))

    before = _count(
        "SELECT COUNT(*) AS c FROM recipient_pool WHERE tag_id=? AND pool_type=?",
        (tag_id, pool_type),
    )
    if rows:
        execute_many("""
            INSERT OR IGNORE INTO recipient_pool (
                tag_id, email, name, pool_type, status, source_name, created_at, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, rows)
    after = _count(
        "SELECT COUNT(*) AS c FROM recipient_pool WHERE tag_id=? AND pool_type=?",
        (tag_id, pool_type),
    )
    return {
        "parsed": len(rows),
        "imported": max(0, after - before),
        "duplicates": max(0, len(rows) - max(0, after - before)),
        "invalid": invalid,
        "pool_type": pool_type,
    }


def get_recipient_pool_stats():
    """Return merged recipient-pool summaries by project tag."""
    rows = q_all("""
        SELECT
            t.id AS tag_id,
            t.name AS tag_name,
            'main' AS pool_type,
            COUNT(p.id) AS total_count,
            SUM(CASE WHEN p.status='available' THEN 1 ELSE 0 END) AS available_count,
            SUM(CASE WHEN p.status='reserved' THEN 1 ELSE 0 END) AS reserved_count,
            SUM(CASE WHEN p.status='sent' THEN 1 ELSE 0 END) AS sent_count,
            SUM(CASE WHEN p.status='failed' THEN 1 ELSE 0 END) AS failed_count,
            MAX(p.created_at) AS last_import_at
        FROM tags t
        LEFT JOIN recipient_pool p ON p.tag_id=t.id
        GROUP BY t.id
        ORDER BY t.id DESC
    """)
    result = []
    for row in rows:
        row["pool_name"] = _pool_name(POOL_MAIN)
        for key in ("total_count", "available_count", "reserved_count", "sent_count", "failed_count"):
            row[key] = int(row.get(key) or 0)
        result.append(row)
    return result


def get_recipient_source_stats():
    """Return recipient source/tag summaries.

    Source name is the user-facing "收件人标签". It is populated by the upload
    form's source/remark field; if that field is blank during multi-file upload,
    the filename is used as the source label.
    """
    rows = q_all("""
        SELECT
            p.tag_id,
            t.name AS tag_name,
            COALESCE(NULLIF(TRIM(p.source_name), ''), '未命名收件人标签') AS source_name,
            COUNT(p.id) AS total_count,
            SUM(CASE WHEN p.status='available' THEN 1 ELSE 0 END) AS available_count,
            SUM(CASE WHEN p.status='reserved' THEN 1 ELSE 0 END) AS reserved_count,
            SUM(CASE WHEN p.status='sent' THEN 1 ELSE 0 END) AS sent_count,
            SUM(CASE WHEN p.status='failed' THEN 1 ELSE 0 END) AS failed_count,
            MIN(p.created_at) AS first_import_at,
            MAX(p.created_at) AS last_import_at
        FROM recipient_pool p
        LEFT JOIN tags t ON t.id=p.tag_id
        GROUP BY p.tag_id, t.name, COALESCE(NULLIF(TRIM(p.source_name), ''), '未命名收件人标签')
        ORDER BY MAX(p.created_at) DESC, p.tag_id DESC
    """)
    result = []
    for row in rows:
        for key in ("total_count", "available_count", "reserved_count", "sent_count", "failed_count"):
            row[key] = int(row.get(key) or 0)
        result.append(row)
    return result


def get_available_recipient_sources_for_tasks():
    rows = q_all("""
        SELECT
            p.tag_id,
            t.name AS tag_name,
            COALESCE(NULLIF(TRIM(p.source_name), ''), '未命名收件人标签') AS source_name,
            COUNT(p.id) AS available_count,
            MAX(p.created_at) AS last_import_at
        FROM recipient_pool p
        LEFT JOIN tags t ON t.id=p.tag_id
        WHERE p.status='available'
        GROUP BY p.tag_id, t.name, COALESCE(NULLIF(TRIM(p.source_name), ''), '未命名收件人标签')
        HAVING COUNT(p.id) > 0
        ORDER BY t.name ASC, MAX(p.created_at) DESC
    """)
    for row in rows:
        row["available_count"] = int(row.get("available_count") or 0)
    return rows


def update_recipient_source(tag_id, old_source_name, new_source_name):
    old_source_name = _normalize_source_name(old_source_name)
    new_source_name = _normalize_source_name(new_source_name)
    if not new_source_name:
        raise ValueError("新的收件人标签名称不能为空。")
    tag = q_one("SELECT id FROM tags WHERE id=?", (int(tag_id),))
    if not tag:
        raise ValueError("标签不存在。")
    if old_source_name:
        return execute_rowcount("""
            UPDATE recipient_pool
            SET source_name=?, updated_at=?
            WHERE tag_id=? AND source_name=?
        """, (new_source_name, now_iso(), int(tag_id), old_source_name))
    return execute_rowcount("""
        UPDATE recipient_pool
        SET source_name=?, updated_at=?
        WHERE tag_id=? AND (source_name IS NULL OR TRIM(source_name)='')
    """, (new_source_name, now_iso(), int(tag_id)))


def delete_recipient_source(tag_id, source_name):
    """Delete available recipients under one source label.

    Sent/reserved/failed rows are kept for audit and task consistency. Deleting a
    source therefore removes it from the selectable available pool, while not
    breaking existing task/log history.
    """
    source_name = _normalize_source_name(source_name)
    tag_id = int(tag_id)
    if source_name:
        total = _count("SELECT COUNT(*) AS c FROM recipient_pool WHERE tag_id=? AND source_name=?", (tag_id, source_name))
        available = _count("SELECT COUNT(*) AS c FROM recipient_pool WHERE tag_id=? AND source_name=? AND status='available'", (tag_id, source_name))
        deleted = execute_rowcount("DELETE FROM recipient_pool WHERE tag_id=? AND source_name=? AND status='available'", (tag_id, source_name))
    else:
        total = _count("SELECT COUNT(*) AS c FROM recipient_pool WHERE tag_id=? AND (source_name IS NULL OR TRIM(source_name)='')", (tag_id,))
        available = _count("SELECT COUNT(*) AS c FROM recipient_pool WHERE tag_id=? AND (source_name IS NULL OR TRIM(source_name)='') AND status='available'", (tag_id,))
        deleted = execute_rowcount("DELETE FROM recipient_pool WHERE tag_id=? AND (source_name IS NULL OR TRIM(source_name)='') AND status='available'", (tag_id,))
    return {"total": int(total), "available": int(available), "deleted": int(deleted), "kept": int(total) - int(deleted)}


def _validate_task_resources(tag_id, channel_id, template_group_id):
    """Ensure channel and template group belong to the selected tag."""
    tag_id = int(tag_id)
    tag = q_one("SELECT id FROM tags WHERE id=?", (tag_id,))
    if not tag:
        raise ValueError("Tag not found")

    channel = q_one("SELECT id, tag_id, status, api_dead_reason FROM send_channels WHERE id=?", (channel_id,))
    if not channel:
        raise ValueError("Channel not found")
    if int(channel["tag_id"]) != tag_id:
        raise ValueError("Selected channel does not belong to the task tag")
    if channel.get("status") == "dead":
        raise ValueError("当前 API 通道已显示死亡，不能创建新任务。请更换 API Key 后把通道状态改为 active。原因：{}".format(channel.get("api_dead_reason") or "HTTP 401 超过阈值并二次确认失败"))
    if channel.get("status") != "active":
        raise ValueError("当前 API 通道不是 active 状态，不能创建新任务。当前状态：{}".format(channel.get("status") or "未知"))

    group = q_one("SELECT id, tag_id FROM template_groups WHERE id=?", (template_group_id,))
    if not group:
        raise ValueError("Template group not found")
    if int(group["tag_id"]) != tag_id:
        raise ValueError("Selected template group does not belong to the task tag")


def create_mail_task(tag_id, channel_id, name, subject_template, template_group_id):
    """Create a warm-up task that consumes the two recipient pools at plan time."""
    _validate_task_resources(tag_id, channel_id, template_group_id)
    return execute("""
        INSERT INTO mail_tasks (
            tag_id, channel_id, name, subject_template, template_group_id,
            recipient_list_id, batch1_list_id, batch2_list_id,
            batch1_start_days, batch1_end_days,
            batch2_start_days, batch2_end_days,
            task_type, status, created_at, updated_at
        )
        VALUES (?, ?, ?, ?, ?, 0, 0, 0, 0, 2, 3, 29, 'warmup', 'draft', ?, ?)
    """, (
        tag_id, channel_id, name, subject_template, template_group_id,
        now_iso(), now_iso()
    ))


def _normalize_regular_interval(min_ms, max_ms):
    settings = get_settings()
    try:
        min_ms = int(min_ms)
    except Exception:
        min_ms = int(settings.regular_send_interval_min_ms)
    try:
        max_ms = int(max_ms)
    except Exception:
        max_ms = int(settings.regular_send_interval_max_ms)
    min_ms = max(1, min_ms)
    max_ms = max(1, max_ms)
    if min_ms > max_ms:
        min_ms, max_ms = max_ms, min_ms
    return min_ms, max_ms


def _normalize_regular_api_batch_size(api_batch_size):
    settings = get_settings()
    try:
        value = int(api_batch_size)
    except Exception:
        value = int(settings.regular_api_batch_size or 1)
    # SendGrid Mail Send supports many personalizations in one request, but very
    # large payloads make logs/database writes heavy. Keep an explicit hard cap.
    return max(1, min(value, 1000))


def _normalize_regular_worker_concurrency(worker_concurrency):
    settings = get_settings()
    try:
        value = int(worker_concurrency)
    except Exception:
        value = int(settings.regular_task_concurrency or settings.regular_worker_concurrency or 20)
    # Keep a hard cap to avoid exhausting local threads, proxy connections or SQLite writes.
    return max(1, min(value, 200))


def _normalize_backtest_interval_count(value):
    settings = get_settings()
    try:
        count = int(value)
    except Exception:
        count = int(settings.regular_backtest_interval_count or 0)
    # 0 means disabled. Keep a high cap so users can set large campaigns safely.
    return max(0, min(count, 1000000))


def _parse_backtest_email_list(text):
    """Parse one or more backtest/seed addresses.

    These addresses are not taken from the recipient pool and do not change pool
    status. They are inserted into the sending queue as `is_backtest=1` rows.
    """
    raw = (text or "").replace("\r", "\n")
    emails = []
    seen = set()
    for token in re.split(r"[\s,;，；]+", raw):
        email = token.strip().strip("<>").lower()
        if not email or email in seen:
            continue
        if is_valid_email(email):
            emails.append(email)
            seen.add(email)
    return emails


def reset_stale_sending_tasks(task_id=None, max_age_minutes=None):
    """Return stuck `sending` rows back to `pending`.

    A row is marked `sending` only after it is claimed by a worker. If the app is
    closed, killed, or the process crashes before SendGrid returns, the row may
    otherwise stay invisible forever. `claimed_at` is set on new claims; old
    databases may have NULL `claimed_at`, so those are also recoverable.
    """
    settings = get_settings()
    try:
        minutes = int(max_age_minutes if max_age_minutes is not None else settings.regular_stuck_sending_reset_minutes)
    except Exception:
        minutes = 10
    minutes = max(1, minutes)
    cutoff = (datetime.now() - timedelta(minutes=minutes)).isoformat(timespec="seconds")
    now_value = now_iso()

    where_parts = ["status='sending'", "(claimed_at IS NULL OR claimed_at <= ?)"]
    params = [now_value, cutoff]
    if task_id is not None:
        where_parts.append("task_id=?")
        params.append(int(task_id))

    sql = """
        UPDATE scheduled_email_tasks
        SET status='pending',
            scheduled_at=?,
            claimed_at=NULL,
            last_error='自动恢复：发送中超时或上次程序中断，已重置为待发',
            sender_response=NULL
        WHERE {where_clause}
    """.format(where_clause=" AND ".join(where_parts))
    recovered = execute_rowcount(sql, tuple(params))
    if recovered:
        try:
            rebuild_queue_summaries(write_log=False)
        except Exception as exc:
            log_runtime_event("warn", "summary", "恢复 sending 后 summary 重建失败", {"error": str(exc)[:1000]})
    return recovered


def _regular_claim_limit_for_now(now_value, fallback_limit):
    """Only claim the amount that can actually be sent in the next wave.

    If REGULAR_WORKER_BATCH_SIZE is set very large, claiming all rows at once
    makes thousands of emails show as `sending` although only a small number of
    API requests are active. The visible claim window is therefore derived from
    task concurrency × task API batch size.
    """
    rows = q_all("""
        SELECT m.id, m.worker_concurrency, m.api_batch_size
        FROM mail_tasks m
        WHERE m.status='running'
          AND COALESCE(m.task_type, 'warmup')='regular'
          AND EXISTS (
              SELECT 1
              FROM scheduled_email_tasks s
              JOIN send_channels c ON c.id=s.channel_id
              WHERE s.task_id=m.id
                AND s.status='pending'
                AND c.status='active'
                AND s.scheduled_at <= ?
          )
    """, (now_value,))
    limits = []
    for row in rows:
        c = _normalize_regular_worker_concurrency(row.get("worker_concurrency") or get_settings().regular_task_concurrency)
        b = _normalize_regular_api_batch_size(row.get("api_batch_size") or get_settings().regular_api_batch_size)
        limits.append(c * b)
    if not limits:
        return max(1, int(fallback_limit or 1))
    return max(1, min(max(limits), 2000))


def _parse_link_list(link_list_text):
    """Parse task-level link variables.

    One link per line is recommended. Commas and semicolons are also supported.
    Blank lines and duplicate links are ignored while preserving order.
    """
    text = (link_list_text or "").replace("\r", "\n")
    for sep in (",", ";"):
        text = text.replace(sep, "\n")
    links = []
    seen = set()
    for line in text.split("\n"):
        value = line.strip()
        if not value or value.startswith("#"):
            continue
        if value not in seen:
            links.append(value)
            seen.add(value)
    return links


def _parse_multiline_rotation_list(text, *, allow_inline_split=False):
    """Parse one-or-many rotation values while preserving order.

    Recommended format is one value per line. For sender names, inline comma / semicolon
    splitting is also enabled because values are usually short names. For subjects we
    keep each line as one complete subject so commas in subjects are not broken.
    """
    raw = (text or "").replace("\r", "\n")
    if allow_inline_split:
        for sep in (",", ";", "；"):
            raw = raw.replace(sep, "\n")
    values = []
    seen = set()
    for line in raw.split("\n"):
        value = line.strip()
        if not value or value.startswith("#"):
            continue
        if value not in seen:
            values.append(value)
            seen.add(value)
    return values


def _parse_subject_rotation_list(subject_text):
    subjects = _parse_multiline_rotation_list(subject_text, allow_inline_split=False)
    if not subjects:
        raise ValueError("主题不能为空。")
    return subjects


def _parse_from_name_rotation_list(from_name_text):
    return _parse_multiline_rotation_list(from_name_text, allow_inline_split=True)


def _make_scheduled_row_tuple(
    task, channel, templates, rec, scheduled_at, absolute_index,
    link_values=None, subject_values=None, from_name_values=None, is_backtest=0,
):
    link_values = link_values or []
    subject_values = subject_values or [task["subject_template"]]
    from_name_values = from_name_values or []
    tfile = random.choice(templates)
    c8 = code8()
    link_value = ""
    if link_values:
        link_value = link_values[int(absolute_index) % len(link_values)]
    subject_template_selected = subject_values[int(absolute_index) % len(subject_values)]
    from_name_selected = ""
    if from_name_values:
        from_name_selected = from_name_values[int(absolute_index) % len(from_name_values)]
    variables = {
        "from_mail": channel["from_email"],
        "from_name": from_name_selected,
        "to_email": rec["email"],
        "to_name": rec.get("name") or "",
        "code8": c8,
        "link": link_value,
    }
    subject_rendered = render_vars(subject_template_selected, variables)
    return (
        task["id"], task["tag_id"], task["channel_id"],
        rec["email"], rec.get("name") or "",
        channel["from_email"], from_name_selected,
        subject_template_selected, subject_rendered,
        tfile["file_path"], c8, link_value, scheduled_at,
        "pending", 0, now_iso(), rec.get("id"), rec.get("pool_type") or "",
        rec.get("source_name") or "", int(is_backtest or 0),
    )


def _insert_scheduled_rows_for_recipients(
    cur, task, channel, templates, recipients, scheduled_at,
    link_values=None, link_start_index=0, subject_values=None, from_name_values=None,
    backtest_email_values=None, backtest_interval_count=0, backtest_start_index=0,
):
    """Insert regular queue rows and optionally interleave backtest/seed rows.

    backtest rows are added after every N real recipients according to the
    absolute real-recipient position. They do not reserve or update recipient_pool.
    """
    rows = []
    link_values = link_values or []
    subject_values = subject_values or [task["subject_template"]]
    from_name_values = from_name_values or []
    backtest_email_values = backtest_email_values or []
    try:
        backtest_interval_count = int(backtest_interval_count or 0)
    except Exception:
        backtest_interval_count = 0
    backtest_interval_count = max(0, backtest_interval_count)

    real_created = 0
    backtest_created = 0
    for offset, rec in enumerate(recipients):
        absolute_index = int(link_start_index) + offset
        rows.append(_make_scheduled_row_tuple(
            task, channel, templates, rec, scheduled_at, absolute_index,
            link_values=link_values, subject_values=subject_values,
            from_name_values=from_name_values, is_backtest=0,
        ))
        real_created += 1

        real_position = int(link_start_index) + real_created
        if backtest_email_values and backtest_interval_count > 0 and real_position % backtest_interval_count == 0:
            backtest_index = int(backtest_start_index) + backtest_created
            backtest_email = backtest_email_values[backtest_index % len(backtest_email_values)]
            backtest_rec = {
                "id": None,
                "email": backtest_email,
                "name": "回测",
                "pool_type": "backtest",
                "source_name": "BACKTEST",
            }
            # Use the real recipient position as the rotation index, so the
            # backtest sees content close to that point in the campaign.
            rows.append(_make_scheduled_row_tuple(
                task, channel, templates, backtest_rec, scheduled_at, real_position,
                link_values=link_values, subject_values=subject_values,
                from_name_values=from_name_values, is_backtest=1,
            ))
            backtest_created += 1

    if rows:
        cur.executemany("""
            INSERT INTO scheduled_email_tasks (
                task_id, tag_id, channel_id, recipient_email, recipient_name,
                from_email, from_name, subject_template, subject_rendered,
                html_file, code8, link_value, scheduled_at, status, attempts, created_at,
                recipient_pool_id, recipient_pool_type, recipient_source_name, is_backtest
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, rows)
    return {"real_created": real_created, "backtest_created": backtest_created, "total_created": len(rows)}


def create_regular_mail_task(
    tag_id, channel_id, name, subject_template, template_group_id,
    pool_type, recipient_count, send_interval_min_ms=None, send_interval_max_ms=None,
    api_batch_size=None, worker_concurrency=None, link_list_text="", recipient_source_name="", from_name_list_text="",
    backtest_interval_count=None, backtest_email_list_text="",
):
    """Create a regular one-off queue.

    It does not create a 30-day warm-up plan. Instead it immediately reserves N
    recipients from one selected pool and creates a pending queue. When the task
    is started, the regular worker sends one by one with a random interval.
    """
    _validate_task_resources(tag_id, channel_id, template_group_id)
    pool_type = _normalize_pool_type(pool_type)
    try:
        recipient_count = int(recipient_count)
    except Exception:
        recipient_count = 0
    if recipient_count <= 0:
        raise ValueError("常规邮件发送数量必须大于 0。")
    min_ms, max_ms = _normalize_regular_interval(send_interval_min_ms, send_interval_max_ms)
    api_batch_size = _normalize_regular_api_batch_size(api_batch_size)
    worker_concurrency = _normalize_regular_worker_concurrency(worker_concurrency)
    subject_values = _parse_subject_rotation_list(subject_template)
    subject_primary = subject_values[0]
    from_name_values = _parse_from_name_rotation_list(from_name_list_text)
    link_values = _parse_link_list(link_list_text)
    backtest_interval_count = _normalize_backtest_interval_count(backtest_interval_count)
    if backtest_email_list_text is None or str(backtest_email_list_text).strip() == "":
        backtest_email_list_text = get_settings().regular_backtest_emails or ""
    backtest_email_values = _parse_backtest_email_list(backtest_email_list_text)
    if backtest_interval_count > 0 and not backtest_email_values:
        raise ValueError("已设置 N 封邮件回测一次，但没有填写有效的回测邮箱。")
    if backtest_email_values and backtest_interval_count <= 0:
        # Email list alone does not enable backtest; this prevents surprise extra sends.
        backtest_email_values = []
    recipient_source_name = _normalize_source_name(recipient_source_name)

    available = _available_source_count(tag_id, recipient_source_name)
    source_label = recipient_source_name or "全部收件人标签"
    if available < recipient_count:
        raise ValueError("收件人标签 [{}] 可用 {} 个，需要 {} 个，缺少 {} 个".format(
            source_label, available, recipient_count, recipient_count - available
        ))

    channel = q_one("SELECT * FROM send_channels WHERE id=?", (channel_id,))
    if not channel:
        raise ValueError("Channel not found")
    templates = q_all("SELECT * FROM template_files WHERE group_id=?", (template_group_id,))
    if not templates:
        raise ValueError("No template files in selected group")

    conn = get_conn()
    try:
        cur = conn.cursor()
        created = now_iso()
        cur.execute("""
            INSERT INTO mail_tasks (
                tag_id, channel_id, name, subject_template, template_group_id,
                recipient_list_id, batch1_list_id, batch2_list_id,
                batch1_start_days, batch1_end_days, batch2_start_days, batch2_end_days,
                task_type, regular_pool_type, regular_recipient_count,
                send_interval_min_ms, send_interval_max_ms, api_batch_size, worker_concurrency, link_list_text, link_count,
                regular_recipient_source_name, subject_list_text, subject_count,
                from_name_list_text, from_name_count,
                backtest_interval_count, backtest_email_list_text, backtest_email_count,
                status, created_at, updated_at
            )
            VALUES (?, ?, ?, ?, ?, 0, 0, 0, 0, 0, 0, 0,
                    'regular', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'planned', ?, ?)
        """, (
            tag_id, channel_id, name, subject_primary, template_group_id,
            pool_type, recipient_count, min_ms, max_ms, api_batch_size, worker_concurrency, link_list_text or "", len(link_values),
            recipient_source_name, subject_template or "", len(subject_values),
            from_name_list_text or "", len(from_name_values),
            backtest_interval_count, backtest_email_list_text or "", len(backtest_email_values),
            created, created
        ))
        task_id = cur.lastrowid
        task = {
            "id": task_id,
            "tag_id": int(tag_id),
            "channel_id": int(channel_id),
            "subject_template": subject_primary,
        }

        created_count = 0
        backtest_created_total = 0
        remaining = int(recipient_count)
        scheduled_at = datetime.now().isoformat(timespec="seconds")

        # Large queues can contain hundreds of thousands of recipients. Do not
        # fetch all rows or update all IDs in one SQL statement; that causes
        # sqlite3.OperationalError: too many SQL variables.
        while remaining > 0:
            batch_size = min(REGULAR_QUEUE_CHUNK_SIZE, remaining)
            source_sql, source_params = _source_where_sql(recipient_source_name)
            recipients = [dict(r) for r in cur.execute("""
                SELECT id, email, name, pool_type, source_name
                FROM recipient_pool
                WHERE tag_id=? AND status='available'{}
                ORDER BY id ASC
                LIMIT ?
            """.format(source_sql), (tag_id, *source_params, batch_size)).fetchall()]

            if not recipients:
                raise ValueError("收件人标签 [{}] 可用邮箱不足，已创建队列 {} 条，剩余 {} 条未创建。".format(
                    source_label, created_count, remaining
                ))

            insert_result = _insert_scheduled_rows_for_recipients(
                cur, task, channel, templates, recipients, scheduled_at,
                link_values=link_values, link_start_index=created_count,
                subject_values=subject_values, from_name_values=from_name_values,
                backtest_email_values=backtest_email_values,
                backtest_interval_count=backtest_interval_count,
                backtest_start_index=backtest_created_total,
            )
            created_count += int(insert_result.get("real_created") or 0)
            backtest_created_total += int(insert_result.get("backtest_created") or 0)

            reserved_count = _reserve_pool_ids_in_batches(
                cur, task_id, [rec["id"] for rec in recipients]
            )
            if reserved_count != len(recipients):
                raise ValueError("收件人池状态更新数量异常：期望 {}，实际 {}。".format(
                    len(recipients), reserved_count
                ))

            remaining -= len(recipients)

        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    # Keep the sending-plan page immediately visible after creating a task.
    # On PostgreSQL deployments, incremental summary maintenance can fail if the
    # summary table was created by an older version or if a transaction was
    # interrupted.  Do a cheap task-level verification, and fall back to a full
    # rebuild only when the new task is still missing from the compact summary.
    try:
        summary_added = add_queue_summaries_for_new_task(task_id)
        summary_visible = _count("SELECT COUNT(*) AS c FROM schedule_plan_summary WHERE task_id=?", (task_id,))
        if int(summary_added or 0) <= 0 or int(summary_visible or 0) <= 0:
            rebuild_queue_summaries(write_log=False)
            log_runtime_event("warn", "summary", "新任务 summary 未即时生成，已自动重建", {
                "task_id": task_id,
                "summary_added": int(summary_added or 0),
                "summary_visible": int(summary_visible or 0),
            })
    except Exception as exc:
        try:
            rebuild_queue_summaries(write_log=False)
            log_runtime_event("warn", "summary", "新任务 summary 增量更新失败，已自动重建", {"task_id": task_id, "error": str(exc)[:1000]})
        except Exception as rebuild_exc:
            log_runtime_event("error", "summary", "新任务 summary 增量更新和重建均失败", {
                "task_id": task_id,
                "error": str(exc)[:1000],
                "rebuild_error": str(rebuild_exc)[:1000],
            })

    log_runtime_event("info", "task_create", "常规邮件任务已创建并生成队列", {
        "task_id": task_id,
        "real_created": created_count,
        "backtest_created": backtest_created_total,
        "queue_created": created_count + backtest_created_total,
        "worker_concurrency": worker_concurrency,
        "api_batch_size": api_batch_size,
        "interval_min_ms": min_ms,
        "interval_max_ms": max_ms,
    })

    return {
        "ok": True,
        "task_id": task_id,
        "created": created_count,
        "backtest_created": backtest_created_total,
        "queue_created": created_count + backtest_created_total,
        "pool_type": pool_type,
        "interval_min_ms": min_ms,
        "interval_max_ms": max_ms,
        "api_batch_size": api_batch_size,
        "worker_concurrency": worker_concurrency,
        "link_count": len(link_values),
        "subject_count": len(subject_values),
        "from_name_count": len(from_name_values),
        "backtest_interval_count": backtest_interval_count,
        "backtest_email_count": len(backtest_email_values),
        "recipient_source_name": recipient_source_name,
    }


def _random_time(start_dt, end_dt):
    start_ts = int(start_dt.timestamp())
    end_ts = int(end_dt.timestamp())
    if end_ts <= start_ts:
        return start_dt
    return datetime.fromtimestamp(random.randint(start_ts, end_ts))


def _warmup_base_limit(day_offset):
    """Return the requested warm-up baseline for a day offset.

    day_offset=0 means the first day of the plan. The current business rule is:
    first day <= 60, second day <= 200, third day <= 700, day 4-30 <= 1000.
    """
    if int(day_offset) <= 0:
        return 60
    if int(day_offset) == 1:
        return 200
    if int(day_offset) == 2:
        return 700
    return 1000


def _warmup_daily_limit(day_offset):
    """Build a randomized daily limit while keeping the requested upper bound.

    Final ranges:
      day 1: 45-60, day 2: 185-200, day 3: 685-700, day 4+: 985-1000.
    """
    base = _warmup_base_limit(day_offset)
    delta = random.randint(5, 15)
    if random.choice((True, False)):
        return max(1, base - delta)
    return base


def _build_30_day_warmup_limits():
    return {day_offset: _warmup_daily_limit(day_offset) for day_offset in range(30)}


def _day_window(plan_start, day_offset):
    """Return the valid random-send window for one plan day."""
    day_start = plan_start.replace(hour=8, minute=0, second=0, microsecond=0) + timedelta(days=int(day_offset))
    day_end = plan_start.replace(hour=22, minute=59, second=59, microsecond=0) + timedelta(days=int(day_offset))
    if int(day_offset) == 0 and day_start < plan_start:
        day_start = plan_start + timedelta(minutes=1)
    if day_end <= day_start:
        day_end = day_start + timedelta(minutes=30)
    return day_start, day_end


def _pool_need_by_type(limit_by_day):
    # Current build uses one merged recipient pool. Keep the helper for old
    # warm-up task compatibility, but sum all days into the merged pool.
    return {POOL_MAIN: sum(int(limit_by_day.get(offset, 0)) for offset in range(30))}


def _available_pool_count(tag_id, pool_type=None):
    return _count(
        "SELECT COUNT(*) AS c FROM recipient_pool WHERE tag_id=? AND status='available'",
        (tag_id,),
    )


def _check_pool_stock_or_raise(tag_id, need_by_type):
    errors = []
    available = {}
    for pool_type, need in need_by_type.items():
        count = _available_pool_count(tag_id, pool_type)
        available[pool_type] = count
        if count < int(need):
            errors.append("{} 可用 {} 个，需要 {} 个，缺少 {} 个".format(
                _pool_name(pool_type), count, int(need), int(need) - count
            ))
    if errors:
        raise ValueError("收件人池库存不足：" + "；".join(errors))
    return available


def _release_pool_reservations_for_task(task_id):
    """Release unsent reservations before deleting/regenerating a task.

    Pending/sending emails go back to available. Sent emails stay sent. Final failed
    emails stay failed and are not returned automatically.
    """
    execute("""
        UPDATE recipient_pool
        SET status='available', reserved_task_id=NULL, reserved_schedule_id=NULL,
            reserved_at=NULL, updated_at=?
        WHERE id IN (
            SELECT recipient_pool_id FROM scheduled_email_tasks
            WHERE task_id=? AND status IN ('pending', 'sending') AND recipient_pool_id IS NOT NULL
        )
    """, (now_iso(), task_id))
    execute("""
        UPDATE recipient_pool
        SET status='failed', updated_at=?
        WHERE id IN (
            SELECT recipient_pool_id FROM scheduled_email_tasks
            WHERE task_id=? AND status='failed' AND recipient_pool_id IS NOT NULL
        )
    """, (now_iso(), task_id))
    execute("""
        UPDATE recipient_pool
        SET status='sent', sent_at=COALESCE(sent_at, ?), updated_at=?
        WHERE id IN (
            SELECT recipient_pool_id FROM scheduled_email_tasks
            WHERE task_id=? AND status='sent' AND recipient_pool_id IS NOT NULL
        )
    """, (now_iso(), now_iso(), task_id))


def generate_plan(task_id, force=False):
    task = q_one("SELECT * FROM mail_tasks WHERE id=?", (task_id,))
    if not task:
        raise ValueError("Task not found")
    if (task.get("task_type") or "warmup") == "regular":
        settings = get_settings()
        raise ValueError("常规邮件任务不生成 30 天长期计划。创建后会生成即时队列，点击启动即可按 {}-{}ms 随机间隔发送。".format(settings.regular_send_interval_min_ms, settings.regular_send_interval_max_ms))

    existing = int(q_one("SELECT COUNT(*) AS c FROM scheduled_email_tasks WHERE task_id=?", (task_id,))["c"])
    if existing and not force:
        return {"ok": False, "message": "Plan already exists. Use force to recreate.", "existing": existing}

    sent_existing = int(q_one(
        "SELECT COUNT(*) AS c FROM scheduled_email_tasks WHERE task_id=? AND status='sent'",
        (task_id,),
    )["c"])
    if force and sent_existing > 0:
        raise ValueError("该任务已经有已发送记录，不能直接重生成。请新建任务，避免重复发送。")

    channel = q_one("SELECT * FROM send_channels WHERE id=?", (task["channel_id"],))
    if not channel:
        raise ValueError("Channel not found")

    templates = q_all("SELECT * FROM template_files WHERE group_id=?", (task["template_group_id"],))
    if not templates:
        raise ValueError("No template files in selected group")

    if force:
        _release_pool_reservations_for_task(task_id)
        execute("DELETE FROM scheduled_email_tasks WHERE task_id=? AND status IN ('pending', 'sending', 'failed')", (task_id,))

    now = datetime.now()
    limit_by_day = _build_30_day_warmup_limits()
    need_by_type = _pool_need_by_type(limit_by_day)
    _check_pool_stock_or_raise(task["tag_id"], need_by_type)

    # Pull recipients from the two available pools only after all stock checks pass.
    selected = []
    selected_by_pool = {}
    for pool_type, need in need_by_type.items():
        rows = q_all("""
            SELECT id, email, name, pool_type
            FROM recipient_pool
            WHERE tag_id=? AND pool_type=? AND status='available'
            ORDER BY id ASC
            LIMIT ?
        """, (task["tag_id"], pool_type, int(need)))
        if len(rows) < int(need):
            raise ValueError("{} 可用邮箱不足。".format(_pool_name(pool_type)))
        selected_by_pool[pool_type] = rows

    for day_offset in range(30):
        pool_type = POOL_0_3 if day_offset <= 2 else POOL_4_30
        day_recipients = selected_by_pool[pool_type][:limit_by_day[day_offset]]
        selected_by_pool[pool_type] = selected_by_pool[pool_type][limit_by_day[day_offset]:]
        for rec in day_recipients:
            selected.append((day_offset, rec))

    conn = get_conn()
    try:
        cur = conn.cursor()
        rows = []
        for day_offset, rec in selected:
            day_start, day_end = _day_window(now, day_offset)
            tfile = random.choice(templates)
            c8 = code8()
            variables = {
                "from_mail": channel["from_email"],
                "to_email": rec["email"],
                "code8": c8,
            }
            subject_rendered = render_vars(task["subject_template"], variables)
            scheduled_at = _random_time(day_start, day_end).isoformat(timespec="seconds")
            row = (
                task["id"], task["tag_id"], task["channel_id"],
                rec["email"], rec.get("name") or "",
                channel["from_email"], channel.get("from_name") or "",
                task["subject_template"], subject_rendered,
                tfile["file_path"], c8, scheduled_at,
                "pending", 0, now_iso(), rec["id"], rec["pool_type"]
            )
            rows.append(row)

        cur.executemany("""
            INSERT INTO scheduled_email_tasks (
                task_id, tag_id, channel_id, recipient_email, recipient_name,
                from_email, from_name, subject_template, subject_rendered,
                html_file, code8, scheduled_at, status, attempts, created_at,
                recipient_pool_id, recipient_pool_type
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, rows)

        # Mark the selected pool records as reserved. They disappear from the available pool.
        _reserve_pool_ids_in_batches(cur, task_id, [rec["id"] for _, rec in selected])

        cur.execute("UPDATE mail_tasks SET status='planned', updated_at=? WHERE id=?", (now_iso(), task_id))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    return {
        "ok": True,
        "created": len(rows),
        "need_0_3": need_by_type[POOL_0_3],
        "need_4_30": need_by_type[POOL_4_30],
        "daily_limits": limit_by_day,
    }

def _ensure_task_channel_can_run(task_id):
    row = q_one("""
        SELECT m.id, m.channel_id, c.status AS channel_status, c.name AS channel_name,
               c.api_dead_reason, c.api_401_count
        FROM mail_tasks m
        LEFT JOIN send_channels c ON c.id=m.channel_id
        WHERE m.id=?
    """, (task_id,))
    if not row:
        raise ValueError("任务不存在")
    if row.get("channel_status") == "dead":
        raise ValueError("该任务绑定的 API 通道已显示死亡，不能启动。请更换 SendGrid API Key 后把通道状态改为 active。原因：{}".format(row.get("api_dead_reason") or "HTTP 401 超过阈值并二次确认失败"))
    if row.get("channel_status") != "active":
        raise ValueError("该任务绑定的 API 通道不是 active 状态，当前状态：{}".format(row.get("channel_status") or "未知"))


def start_task(task_id):
    _ensure_task_channel_can_run(task_id)
    execute("UPDATE mail_tasks SET status='running', updated_at=? WHERE id=?", (now_iso(), task_id))
    log_runtime_event("info", "task_control", "任务已启动", {"task_id": task_id})


def pause_task(task_id):
    execute("UPDATE mail_tasks SET status='paused', updated_at=? WHERE id=?", (now_iso(), task_id))
    sending = _count("SELECT COUNT(*) AS c FROM scheduled_email_tasks WHERE task_id=? AND status='sending'", (task_id,))
    log_runtime_event("warn", "task_control", "任务已暂停新领取，发送中请求会自然结束", {"task_id": task_id, "sending_count": sending})


def resume_task(task_id):
    _ensure_task_channel_can_run(task_id)
    execute("UPDATE mail_tasks SET status='running', updated_at=? WHERE id=?", (now_iso(), task_id))
    log_runtime_event("info", "task_control", "任务已恢复运行", {"task_id": task_id})


def delete_mail_task(task_id):
    sending = _count("SELECT COUNT(*) AS c FROM scheduled_email_tasks WHERE task_id=? AND status='sending'", (task_id,))
    if sending > 0:
        raise ValueError("该任务仍有 {} 条处于发送中。请先暂停任务并等待发送中清零，或等待超过卡住恢复阈值后再恢复/删除，避免重复发送。".format(sending))
    _release_pool_reservations_for_task(task_id)
    execute("DELETE FROM scheduled_email_tasks WHERE task_id=?", (task_id,))
    execute("DELETE FROM mail_task_recipient_lists WHERE task_id=?", (task_id,))
    deleted = execute_rowcount("DELETE FROM mail_tasks WHERE id=?", (task_id,))
    try:
        rebuild_queue_summaries(write_log=False)
    except Exception as exc:
        log_runtime_event("warn", "summary", "删除任务后 summary 重建失败", {"task_id": task_id, "error": str(exc)[:1000]})
    log_runtime_event("warn", "task_control", "任务已删除", {"task_id": task_id, "deleted": deleted})
    return deleted


def _count(sql, params=()):
    row = q_one(sql, params)
    return int(row["c"]) if row else 0




def _safe_int(value, default=0):
    try:
        return int(value or default)
    except Exception:
        return default


def _zero_summary_row():
    return {
        "total_count": 0,
        "pending_count": 0,
        "sending_count": 0,
        "sent_count": 0,
        "failed_count": 0,
        "backtest_count": 0,
    }


def _row_to_summary(row):
    data = _zero_summary_row()
    if row:
        for key in data:
            data[key] = _safe_int(row.get(key), 0)
    return data


def rebuild_queue_summaries(write_log=True):
    """Rebuild dashboard summary tables from scheduled_email_tasks.

    This is the safety net for 150w/day operation: the dashboard reads compact
    summary tables instead of scanning million-row queues on every refresh. The
    worker updates these tables incrementally, and this rebuild fixes any drift
    after crashes, manual SQL edits, migration, or version upgrades.
    """
    ts = now_iso()

    def tx(cur):
        cur.execute("DELETE FROM queue_summary")
        cur.execute("DELETE FROM schedule_plan_summary")
        cur.execute("""
            INSERT INTO queue_summary (
                scope_type, scope_id, total_count, pending_count, sending_count,
                sent_count, failed_count, backtest_count, updated_at
            )
            SELECT 'global', 0,
                   COUNT(*),
                   COALESCE(SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END),0),
                   COALESCE(SUM(CASE WHEN status='sending' THEN 1 ELSE 0 END),0),
                   COALESCE(SUM(CASE WHEN status='sent' THEN 1 ELSE 0 END),0),
                   COALESCE(SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END),0),
                   COALESCE(SUM(CASE WHEN COALESCE(is_backtest,0)=1 THEN 1 ELSE 0 END),0),
                   ?
            FROM scheduled_email_tasks
        """, (ts,))
        for scope_type, column_name in (
            ("tag", "tag_id"),
            ("task", "task_id"),
            ("channel", "channel_id"),
        ):
            cur.execute("""
                INSERT INTO queue_summary (
                    scope_type, scope_id, total_count, pending_count, sending_count,
                    sent_count, failed_count, backtest_count, updated_at
                )
                SELECT ?, {column},
                       COUNT(*),
                       COALESCE(SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END),0),
                       COALESCE(SUM(CASE WHEN status='sending' THEN 1 ELSE 0 END),0),
                       COALESCE(SUM(CASE WHEN status='sent' THEN 1 ELSE 0 END),0),
                       COALESCE(SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END),0),
                       COALESCE(SUM(CASE WHEN COALESCE(is_backtest,0)=1 THEN 1 ELSE 0 END),0),
                       ?
                FROM scheduled_email_tasks
                GROUP BY {column}
            """.format(column=column_name), (scope_type, ts))
        cur.execute("""
            INSERT INTO schedule_plan_summary (
                tag_id, task_id, channel_id, from_email, from_name,
                total_count, pending_count, sending_count, sent_count, failed_count,
                backtest_count, first_scheduled_at, last_scheduled_at, updated_at
            )
            SELECT tag_id, task_id, channel_id, from_email, COALESCE(from_name,''),
                   COUNT(*),
                   COALESCE(SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END),0),
                   COALESCE(SUM(CASE WHEN status='sending' THEN 1 ELSE 0 END),0),
                   COALESCE(SUM(CASE WHEN status='sent' THEN 1 ELSE 0 END),0),
                   COALESCE(SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END),0),
                   COALESCE(SUM(CASE WHEN COALESCE(is_backtest,0)=1 THEN 1 ELSE 0 END),0),
                   MIN(scheduled_at), MAX(scheduled_at), ?
            FROM scheduled_email_tasks
            GROUP BY tag_id, task_id, channel_id, from_email
        """, (ts,))
        row = cur.execute("SELECT COUNT(*) AS c FROM scheduled_email_tasks").fetchone()
        return int(row["c"] if row else 0)

    total = execute_transaction(tx)
    _SCHEDULE_SUMMARY_CACHE["ts"] = 0.0
    _SCHEDULE_SUMMARY_CACHE["data"] = None
    if write_log:
        log_runtime_event("info", "summary", "队列 summary 表已重建", {"total_scheduled": total})
    return total


def get_queue_summary(scope_type, scope_id=0):
    row = q_one("""
        SELECT total_count, pending_count, sending_count, sent_count, failed_count, backtest_count, updated_at
        FROM queue_summary
        WHERE scope_type=? AND scope_id=?
    """, (scope_type, int(scope_id or 0)))
    return _row_to_summary(row)


def add_queue_summaries_for_new_task(task_id):
    """Add summary rows after creating a new task without a full-table scan."""
    task_id = int(task_id)
    ts = now_iso()
    plan_rows = q_all("""
        SELECT tag_id, task_id, channel_id, from_email, COALESCE(from_name,'') AS from_name,
               COUNT(*) AS total_count,
               COALESCE(SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END),0) AS pending_count,
               COALESCE(SUM(CASE WHEN status='sending' THEN 1 ELSE 0 END),0) AS sending_count,
               COALESCE(SUM(CASE WHEN status='sent' THEN 1 ELSE 0 END),0) AS sent_count,
               COALESCE(SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END),0) AS failed_count,
               COALESCE(SUM(CASE WHEN COALESCE(is_backtest,0)=1 THEN 1 ELSE 0 END),0) AS backtest_count,
               MIN(scheduled_at) AS first_scheduled_at,
               MAX(scheduled_at) AS last_scheduled_at
        FROM scheduled_email_tasks
        WHERE task_id=?
        GROUP BY tag_id, task_id, channel_id, from_email
    """, (task_id,))
    if not plan_rows:
        return 0

    def tx(cur):
        total = 0
        for row in plan_rows:
            counts = {k: _safe_int(row.get(k), 0) for k in (
                "total_count", "pending_count", "sending_count", "sent_count", "failed_count", "backtest_count"
            )}
            total += counts["total_count"]
            cur.execute("""
                INSERT OR REPLACE INTO schedule_plan_summary (
                    tag_id, task_id, channel_id, from_email, from_name,
                    total_count, pending_count, sending_count, sent_count, failed_count,
                    backtest_count, first_scheduled_at, last_scheduled_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                row["tag_id"], row["task_id"], row["channel_id"], row["from_email"], row.get("from_name") or "",
                counts["total_count"], counts["pending_count"], counts["sending_count"], counts["sent_count"],
                counts["failed_count"], counts["backtest_count"], row.get("first_scheduled_at"), row.get("last_scheduled_at"), ts,
            ))
            for scope_type, scope_id in (
                ("global", 0),
                ("tag", int(row["tag_id"])),
                ("task", int(row["task_id"])),
                ("channel", int(row["channel_id"])),
            ):
                cur.execute("""
                    INSERT OR IGNORE INTO queue_summary (
                        scope_type, scope_id, total_count, pending_count, sending_count,
                        sent_count, failed_count, backtest_count, updated_at
                    ) VALUES (?, ?, 0, 0, 0, 0, 0, 0, ?)
                """, (scope_type, scope_id, ts))
                cur.execute("""
                    UPDATE queue_summary
                    SET total_count=total_count+?, pending_count=pending_count+?, sending_count=sending_count+?,
                        sent_count=sent_count+?, failed_count=failed_count+?, backtest_count=backtest_count+?, updated_at=?
                    WHERE scope_type=? AND scope_id=?
                """, (
                    counts["total_count"], counts["pending_count"], counts["sending_count"], counts["sent_count"],
                    counts["failed_count"], counts["backtest_count"], ts, scope_type, scope_id,
                ))
        return total

    total = execute_transaction(tx)
    _SCHEDULE_SUMMARY_CACHE["ts"] = 0.0
    _SCHEDULE_SUMMARY_CACHE["data"] = None
    return total


def _apply_queue_summary_deltas(cur, delta_items):
    """Apply status count deltas to summary tables inside an open transaction.

    Each item is (scheduled_row, d_total, d_pending, d_sending, d_sent, d_failed, d_backtest).
    """
    ts = now_iso()
    grouped_plan = {}
    grouped_scope = {}
    for item in delta_items or []:
        task, d_total, d_pending, d_sending, d_sent, d_failed, d_backtest = item
        tag_id = int(task.get("tag_id") or 0)
        task_id = int(task.get("task_id") or 0)
        channel_id = int(task.get("channel_id") or 0)
        from_email = task.get("from_email") or ""
        from_name = task.get("from_name") or ""
        plan_key = (tag_id, task_id, channel_id, from_email)
        if plan_key not in grouped_plan:
            grouped_plan[plan_key] = [from_name, task.get("scheduled_at"), 0, 0, 0, 0, 0, 0]
        else:
            if from_name and not grouped_plan[plan_key][0]:
                grouped_plan[plan_key][0] = from_name
        vals = grouped_plan[plan_key]
        vals[2] += int(d_total or 0)
        vals[3] += int(d_pending or 0)
        vals[4] += int(d_sending or 0)
        vals[5] += int(d_sent or 0)
        vals[6] += int(d_failed or 0)
        vals[7] += int(d_backtest or 0)
        for scope_key in (("global", 0), ("tag", tag_id), ("task", task_id), ("channel", channel_id)):
            if scope_key not in grouped_scope:
                grouped_scope[scope_key] = [0, 0, 0, 0, 0, 0]
            grouped_scope[scope_key][0] += int(d_total or 0)
            grouped_scope[scope_key][1] += int(d_pending or 0)
            grouped_scope[scope_key][2] += int(d_sending or 0)
            grouped_scope[scope_key][3] += int(d_sent or 0)
            grouped_scope[scope_key][4] += int(d_failed or 0)
            grouped_scope[scope_key][5] += int(d_backtest or 0)

    for (tag_id, task_id, channel_id, from_email), vals in grouped_plan.items():
        from_name, scheduled_at, d_total, d_pending, d_sending, d_sent, d_failed, d_backtest = vals
        cur.execute("""
            INSERT OR IGNORE INTO schedule_plan_summary (
                tag_id, task_id, channel_id, from_email, from_name,
                total_count, pending_count, sending_count, sent_count, failed_count,
                backtest_count, first_scheduled_at, last_scheduled_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, 0, 0, 0, 0, 0, 0, ?, ?, ?)
        """, (tag_id, task_id, channel_id, from_email, from_name or "", scheduled_at, scheduled_at, ts))
        cur.execute("""
            UPDATE schedule_plan_summary
            SET total_count=MAX(0, total_count+?),
                pending_count=MAX(0, pending_count+?),
                sending_count=MAX(0, sending_count+?),
                sent_count=MAX(0, sent_count+?),
                failed_count=MAX(0, failed_count+?),
                backtest_count=MAX(0, backtest_count+?),
                from_name=CASE WHEN ? != '' THEN ? ELSE from_name END,
                updated_at=?
            WHERE tag_id=? AND task_id=? AND channel_id=? AND from_email=?
        """, (d_total, d_pending, d_sending, d_sent, d_failed, d_backtest,
              from_name or "", from_name or "", ts, tag_id, task_id, channel_id, from_email))

    for (scope_type, scope_id), vals in grouped_scope.items():
        d_total, d_pending, d_sending, d_sent, d_failed, d_backtest = vals
        cur.execute("""
            INSERT OR IGNORE INTO queue_summary (
                scope_type, scope_id, total_count, pending_count, sending_count,
                sent_count, failed_count, backtest_count, updated_at
            ) VALUES (?, ?, 0, 0, 0, 0, 0, 0, ?)
        """, (scope_type, scope_id, ts))
        cur.execute("""
            UPDATE queue_summary
            SET total_count=MAX(0, total_count+?),
                pending_count=MAX(0, pending_count+?),
                sending_count=MAX(0, sending_count+?),
                sent_count=MAX(0, sent_count+?),
                failed_count=MAX(0, failed_count+?),
                backtest_count=MAX(0, backtest_count+?),
                updated_at=?
            WHERE scope_type=? AND scope_id=?
        """, (d_total, d_pending, d_sending, d_sent, d_failed, d_backtest, ts, scope_type, scope_id))


def _adjust_queue_summary_after_claim(rows):
    rows = list(rows or [])
    if not rows:
        return 0
    def tx(cur):
        _apply_queue_summary_deltas(cur, [(r, 0, -1, 1, 0, 0, 0) for r in rows])
        return len(rows)
    count = execute_transaction(tx)
    _SCHEDULE_SUMMARY_CACHE["ts"] = 0.0
    return count


def _make_date_groups(rows, datetime_field, id_prefix):
    """Group detail rows by date for date-tab detail modals."""
    groups = []
    group_map = {}
    for item in rows:
        raw_value = item.get(datetime_field) or ""
        date_key = raw_value[:10] if raw_value else "未知日期"
        if date_key not in group_map:
            index = len(groups) + 1
            group = {
                "date": date_key,
                "count": 0,
                "tab_id": "{}Tab{}".format(id_prefix, index),
                "pane_id": "{}Pane{}".format(id_prefix, index),
                "rows": [],
            }
            group_map[date_key] = group
            groups.append(group)
        group = group_map[date_key]
        group["rows"].append(item)
        group["count"] += 1
    return groups


def get_sendgrid_metrics():
    return {
        "sent": _count("SELECT COUNT(*) AS c FROM send_log WHERE status='sent'"),
        "delivered": _count("SELECT COUNT(*) AS c FROM sendgrid_events WHERE event_type='delivered'"),
        "opened": _count("SELECT COUNT(*) AS c FROM sendgrid_events WHERE event_type='open'"),
        "clicked": _count("SELECT COUNT(*) AS c FROM sendgrid_events WHERE event_type='click'"),
        "rejected": _count("SELECT COUNT(*) AS c FROM sendgrid_events WHERE event_type IN ('bounce','dropped','blocked')"),
        "complaints": _count("SELECT COUNT(*) AS c FROM sendgrid_events WHERE event_type='spamreport'"),
    }


def get_schedule_tag_groups():
    """Build schedule summaries from compact plan summary table."""
    plan_rows = q_all("""
        SELECT
            ps.tag_id,
            COALESCE(t.name, '未命名标签') AS tag_name,
            COALESCE(t.service_type, '') AS service_type,
            ps.task_id,
            COALESCE(m.name, '未命名任务') AS task_name,
            ps.channel_id,
            COALESCE(c.name, '未命名通道') AS channel_name,
            ps.from_email,
            COALESCE(ps.from_name, '') AS from_name,
            ps.total_count,
            ps.pending_count,
            ps.sending_count,
            ps.sent_count,
            ps.failed_count,
            ps.backtest_count,
            ps.first_scheduled_at,
            ps.last_scheduled_at
        FROM schedule_plan_summary ps
        LEFT JOIN tags t ON t.id=ps.tag_id
        LEFT JOIN mail_tasks m ON m.id=ps.task_id
        LEFT JOIN send_channels c ON c.id=ps.channel_id
        WHERE ps.total_count > 0
        ORDER BY tag_name ASC, channel_name ASC, ps.first_scheduled_at ASC
        LIMIT 500
    """)

    # If this is an upgraded DB or a recently-created task did not refresh the
    # compact summary correctly, rebuild once and then use the compact table.
    scheduled_total = _count("SELECT COUNT(*) AS c FROM scheduled_email_tasks")
    summary_total = _count("SELECT COALESCE(SUM(total_count),0) AS c FROM schedule_plan_summary")
    if scheduled_total and (not plan_rows or int(summary_total or 0) < int(scheduled_total or 0)):
        try:
            rebuild_queue_summaries(write_log=False)
            plan_rows = q_all("""
                SELECT
                    ps.tag_id,
                    COALESCE(t.name, '未命名标签') AS tag_name,
                    COALESCE(t.service_type, '') AS service_type,
                    ps.task_id,
                    COALESCE(m.name, '未命名任务') AS task_name,
                    ps.channel_id,
                    COALESCE(c.name, '未命名通道') AS channel_name,
                    ps.from_email,
                    COALESCE(ps.from_name, '') AS from_name,
                    ps.total_count,
                    ps.pending_count,
                    ps.sending_count,
                    ps.sent_count,
                    ps.failed_count,
                    ps.backtest_count,
                    ps.first_scheduled_at,
                    ps.last_scheduled_at
                FROM schedule_plan_summary ps
                LEFT JOIN tags t ON t.id=ps.tag_id
                LEFT JOIN mail_tasks m ON m.id=ps.task_id
                LEFT JOIN send_channels c ON c.id=ps.channel_id
                WHERE ps.total_count > 0
                ORDER BY tag_name ASC, channel_name ASC, ps.first_scheduled_at ASC
                LIMIT 500
            """)
        except Exception:
            plan_rows = []

    tag_map = {}
    for index, row in enumerate(plan_rows, start=1):
        for key in ("pending_count", "sending_count", "sent_count", "failed_count", "backtest_count", "total_count"):
            row[key] = int(row.get(key) or 0)
        row["detail_key"] = "schedule-{}-{}-{}".format(row["tag_id"], row["task_id"], row["channel_id"])

        tag_id = row["tag_id"]
        if tag_id not in tag_map:
            tag_map[tag_id] = {
                "tag_id": tag_id,
                "tag_name": row.get("tag_name") or "未命名标签",
                "service_type": row.get("service_type") or "",
                "total_count": 0,
                "pending_count": 0,
                "sending_count": 0,
                "sent_count": 0,
                "failed_count": 0,
                "backtest_count": 0,
                "plans": [],
            }
        tag_group = tag_map[tag_id]
        tag_group["total_count"] += row["total_count"]
        tag_group["pending_count"] += row["pending_count"]
        tag_group["sending_count"] += row["sending_count"]
        tag_group["sent_count"] += row["sent_count"]
        tag_group["failed_count"] += row["failed_count"]
        tag_group["backtest_count"] += row.get("backtest_count", 0)
        tag_group["plans"].append(row)

    return list(tag_map.values())


def get_schedule_detail_dates(tag_id, task_id, channel_id, from_email):
    rows = q_all("""
        SELECT
            substr(scheduled_at, 1, 10) AS date,
            COUNT(*) AS total_count,
            SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END) AS pending_count,
            SUM(CASE WHEN status='sending' THEN 1 ELSE 0 END) AS sending_count,
            SUM(CASE WHEN status='sent' THEN 1 ELSE 0 END) AS sent_count,
            SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END) AS failed_count,
            MIN(scheduled_at) AS first_time,
            MAX(scheduled_at) AS last_time
        FROM scheduled_email_tasks
        WHERE tag_id=? AND task_id=? AND channel_id=? AND from_email=?
        GROUP BY substr(scheduled_at, 1, 10)
        ORDER BY date ASC
    """, (tag_id, task_id, channel_id, from_email))
    for row in rows:
        row["total_count"] = int(row.get("total_count") or 0)
        row["pending_count"] = int(row.get("pending_count") or 0)
        row["sending_count"] = int(row.get("sending_count") or 0)
        row["sent_count"] = int(row.get("sent_count") or 0)
        row["failed_count"] = int(row.get("failed_count") or 0)
        row["unsent_count"] = row["pending_count"] + row["sending_count"]
    return rows


def get_schedule_detail_rows(tag_id, task_id, channel_id, from_email, date_value, status_filter="all", page=1, page_size=200):
    """Return one paged slice of schedule details.

    The schedule detail modal can contain hundreds of thousands of rows, so this
    function deliberately never returns the whole date bucket.  The UI requests
    at most 200 rows per page and can switch between all / unsent / sent / failed.
    """
    status_filter = (status_filter or "all").strip().lower()
    allowed_filters = {"all", "unsent", "pending", "sending", "sent", "failed"}
    if status_filter not in allowed_filters:
        status_filter = "all"

    try:
        page = int(page or 1)
    except Exception:
        page = 1
    page = max(1, page)

    try:
        page_size = int(page_size or 200)
    except Exception:
        page_size = 200
    # Keep each request small enough so opening details does not freeze the web UI.
    page_size = max(1, min(200, page_size))

    base_where = """
        tag_id=? AND task_id=? AND channel_id=? AND from_email=?
        AND substr(scheduled_at, 1, 10)=?
    """
    params = [tag_id, task_id, channel_id, from_email, date_value]

    if status_filter == "unsent":
        base_where += " AND status IN ('pending', 'sending')"
    elif status_filter in {"pending", "sending", "sent", "failed"}:
        base_where += " AND status=?"
        params.append(status_filter)

    counts = q_one("""
        SELECT
            COUNT(*) AS total_count,
            SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END) AS pending_count,
            SUM(CASE WHEN status='sending' THEN 1 ELSE 0 END) AS sending_count,
            SUM(CASE WHEN status='sent' THEN 1 ELSE 0 END) AS sent_count,
            SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END) AS failed_count
        FROM scheduled_email_tasks
        WHERE tag_id=? AND task_id=? AND channel_id=? AND from_email=?
          AND substr(scheduled_at, 1, 10)=?
    """, (tag_id, task_id, channel_id, from_email, date_value)) or {}
    for key in ["total_count", "pending_count", "sending_count", "sent_count", "failed_count"]:
        counts[key] = int(counts.get(key) or 0)
    counts["unsent_count"] = int(counts.get("pending_count") or 0) + int(counts.get("sending_count") or 0)

    total_row = q_one("SELECT COUNT(*) AS c FROM scheduled_email_tasks WHERE " + base_where, tuple(params)) or {"c": 0}
    total = int(total_row.get("c") or 0)
    total_pages = max(1, (total + page_size - 1) // page_size)
    page = min(page, total_pages)
    offset = (page - 1) * page_size

    rows = q_all("""
        SELECT
            id, scheduled_at, recipient_email, from_email, subject_rendered,
            code8, COALESCE(link_value, '') AS link_value, html_file, status,
            COALESCE(is_backtest, 0) AS is_backtest, COALESCE(last_error, '') AS last_error
        FROM scheduled_email_tasks
        WHERE {where}
        ORDER BY scheduled_at ASC, id ASC
        LIMIT ? OFFSET ?
    """.format(where=base_where), tuple(params + [page_size, offset]))

    return {
        "rows": rows,
        "counts": counts,
        "status_filter": status_filter,
        "page": page,
        "page_size": page_size,
        "total": total,
        "total_pages": total_pages,
        "has_prev": page > 1,
        "has_next": page < total_pages,
    }



def get_schedule_live_summary():
    """Lightweight cached data used by the browser auto-refresh.

    The endpoint can be hit by many browsers at once. A short cache keeps the UI
    near-real-time while preventing 100 users from running the same aggregate
    SQLite queries every few seconds.
    """
    now_ts = time.time()
    cached = _SCHEDULE_SUMMARY_CACHE.get("data")
    if cached and (now_ts - float(_SCHEDULE_SUMMARY_CACHE.get("ts") or 0)) < 2.0:
        return cached
    summary = get_queue_summary("global", 0)
    if not summary.get("total_count") and _count("SELECT COUNT(*) AS c FROM scheduled_email_tasks"):
        try:
            rebuild_queue_summaries(write_log=False)
            summary = get_queue_summary("global", 0)
        except Exception:
            pass
    stats = {
        "total_scheduled": int(summary.get("total_count") or 0),
        "total_pending": int(summary.get("pending_count") or 0),
        "total_sending": int(summary.get("sending_count") or 0),
        "total_sent": int(summary.get("sent_count") or 0),
        "total_failed": int(summary.get("failed_count") or 0),
    }
    data = {
        "updated_at": now_iso(),
        "cache_seconds": 2,
        "stats": stats,
        "schedule_tag_groups": get_schedule_tag_groups(),
    }
    _SCHEDULE_SUMMARY_CACHE["ts"] = now_ts
    _SCHEDULE_SUMMARY_CACHE["data"] = data
    return data


def get_log_task_groups():
    """Build send-log summaries grouped by single task and account/channel.

    Important performance rule: do NOT load every send_log row into the main
    admin page. Details are loaded on demand by /api/logs/detail/* endpoints.
    """
    group_rows = q_all("""
        SELECT
            l.task_id,
            COALESCE(m.name, '未绑定任务') AS task_name,
            COALESCE(m.tag_id, c.tag_id, 0) AS tag_id,
            COALESCE(t.name, '未命名标签') AS tag_name,
            l.channel_id,
            COALESCE(c.name, '未命名通道') AS channel_name,
            COALESCE(c.from_email, '') AS from_email,
            COUNT(*) AS total_count,
            SUM(CASE WHEN l.status='sent' THEN 1 ELSE 0 END) AS sent_count,
            SUM(CASE WHEN l.status='failed' THEN 1 ELSE 0 END) AS failed_count,
            MIN(l.created_at) AS first_created_at,
            MAX(l.created_at) AS last_created_at
        FROM send_log l
        LEFT JOIN mail_tasks m ON m.id=l.task_id
        LEFT JOIN send_channels c ON c.id=l.channel_id
        LEFT JOIN tags t ON t.id=COALESCE(m.tag_id, c.tag_id)
        GROUP BY l.task_id, m.name, COALESCE(m.tag_id, c.tag_id, 0), t.name, l.channel_id, c.name, c.from_email
        ORDER BY last_created_at DESC
        LIMIT 100
    """)

    result = []
    for index, row in enumerate(group_rows, start=1):
        row["total_count"] = int(row.get("total_count") or 0)
        row["sent_count"] = int(row.get("sent_count") or 0)
        row["failed_count"] = int(row.get("failed_count") or 0)
        row["detail_key"] = "log-{}-{}".format(row.get("task_id") or "null", row.get("channel_id") or "null")
        result.append(row)
    return result


def get_log_detail_dates(task_id, channel_id):
    rows = q_all("""
        SELECT
            substr(created_at, 1, 10) AS date,
            COUNT(*) AS total_count,
            SUM(CASE WHEN status='sent' THEN 1 ELSE 0 END) AS sent_count,
            SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END) AS failed_count,
            MIN(created_at) AS first_time,
            MAX(created_at) AS last_time
        FROM send_log
        WHERE ((? IS NULL AND task_id IS NULL) OR task_id=?)
          AND ((? IS NULL AND channel_id IS NULL) OR channel_id=?)
        GROUP BY substr(created_at, 1, 10)
        ORDER BY date DESC
    """, (task_id, task_id, channel_id, channel_id))
    for row in rows:
        row["total_count"] = int(row.get("total_count") or 0)
        row["sent_count"] = int(row.get("sent_count") or 0)
        row["failed_count"] = int(row.get("failed_count") or 0)
    return rows


def _log_status_where(status_filter):
    status_filter = (status_filter or "all").strip().lower()
    if status_filter == "sent":
        return "l.status='sent'", status_filter
    if status_filter == "failed":
        return "l.status='failed'", status_filter
    return "1=1", "all"


def get_log_detail_rows(task_id, channel_id, date_value, status_filter="all", page=1, page_size=200):
    try:
        page = max(1, int(page or 1))
    except Exception:
        page = 1
    try:
        page_size = int(page_size or 200)
    except Exception:
        page_size = 200
    page_size = max(20, min(page_size, 500))
    status_sql, status_filter = _log_status_where(status_filter)

    base_where = """
        ((? IS NULL AND l.task_id IS NULL) OR l.task_id=?)
        AND ((? IS NULL AND l.channel_id IS NULL) OR l.channel_id=?)
        AND substr(l.created_at, 1, 10)=?
        AND {status_sql}
    """.format(status_sql=status_sql)
    params = [task_id, task_id, channel_id, channel_id, date_value]

    counts = q_one("""
        SELECT
            COUNT(*) AS total_count,
            SUM(CASE WHEN l.status='sent' THEN 1 ELSE 0 END) AS sent_count,
            SUM(CASE WHEN l.status='failed' THEN 1 ELSE 0 END) AS failed_count
        FROM send_log l
        WHERE ((? IS NULL AND l.task_id IS NULL) OR l.task_id=?)
          AND ((? IS NULL AND l.channel_id IS NULL) OR l.channel_id=?)
          AND substr(l.created_at, 1, 10)=?
    """, (task_id, task_id, channel_id, channel_id, date_value)) or {}
    for k in ("total_count", "sent_count", "failed_count"):
        counts[k] = int(counts.get(k) or 0)

    total = int((q_one("SELECT COUNT(*) AS c FROM send_log l WHERE " + base_where, tuple(params)) or {"c": 0}).get("c") or 0)
    total_pages = max(1, (total + page_size - 1) // page_size)
    page = min(page, total_pages)
    offset = (page - 1) * page_size
    rows = q_all("""
        SELECT
            l.id, l.created_at, l.recipient_email, l.subject, l.http_status,
            l.sendgrid_message_id, l.status, COALESCE(l.error_message, '') AS error_message,
            COALESCE(c.name, '未命名通道') AS channel_name,
            COALESCE(p.name, '-') AS proxy_name
        FROM send_log l
        LEFT JOIN send_channels c ON c.id=l.channel_id
        LEFT JOIN proxies p ON p.id=l.proxy_id
        WHERE {base_where}
        ORDER BY l.created_at DESC, l.id DESC
        LIMIT ? OFFSET ?
    """.format(base_where=base_where), tuple(params + [page_size, offset]))
    return {
        "rows": rows,
        "counts": counts,
        "total": total,
        "page": page,
        "page_size": page_size,
        "total_pages": total_pages,
        "status_filter": status_filter,
    }



def _to_int_fields(row, fields):
    """Convert SQLite aggregate values to plain ints for JSON/UI use."""
    for field in fields:
        row[field] = int(row.get(field) or 0)
    return row


def get_tag_detail(tag_id):
    """Return one tag/project overview without loading massive row details.

    The tag detail modal should show the whole content under a tag, but it must
    remain lightweight. Therefore this function returns summaries and related
    object lists rather than every scheduled email or every send log row.
    """
    tag = q_one("SELECT * FROM tags WHERE id=?", (tag_id,))
    if not tag:
        raise ValueError("标签不存在")

    tag_id = int(tag_id)

    counters = q_one("""
        SELECT
            (SELECT COUNT(*) FROM send_channels WHERE tag_id=?) AS channels_total,
            (SELECT COUNT(*) FROM send_channels WHERE tag_id=? AND status='active') AS channels_active,
            (SELECT COUNT(*) FROM template_groups WHERE tag_id=?) AS template_groups_total,
            (SELECT COUNT(*) FROM template_files f JOIN template_groups g ON g.id=f.group_id WHERE g.tag_id=?) AS template_files_total,
            (SELECT COUNT(*) FROM mail_tasks WHERE tag_id=? AND COALESCE(task_type, 'regular')='regular') AS tasks_total,
            (SELECT COUNT(*) FROM mail_tasks WHERE tag_id=? AND COALESCE(task_type, 'regular')='regular' AND status='running') AS tasks_running,
            (SELECT COUNT(*) FROM scheduled_email_tasks WHERE tag_id=?) AS scheduled_total,
            (SELECT COUNT(*) FROM scheduled_email_tasks WHERE tag_id=? AND status='pending') AS scheduled_pending,
            (SELECT COUNT(*) FROM scheduled_email_tasks WHERE tag_id=? AND status='sending') AS scheduled_sending,
            (SELECT COUNT(*) FROM scheduled_email_tasks WHERE tag_id=? AND status='sent') AS scheduled_sent,
            (SELECT COUNT(*) FROM scheduled_email_tasks WHERE tag_id=? AND status='failed') AS scheduled_failed,
            (SELECT COUNT(*) FROM recipient_pool WHERE tag_id=?) AS pool_total,
            (SELECT COUNT(*) FROM recipient_pool WHERE tag_id=? AND status='available') AS pool_available,
            (SELECT COUNT(*) FROM recipient_pool WHERE tag_id=? AND status='reserved') AS pool_reserved,
            (SELECT COUNT(*) FROM recipient_pool WHERE tag_id=? AND status='sent') AS pool_sent,
            (SELECT COUNT(*) FROM recipient_pool WHERE tag_id=? AND status='failed') AS pool_failed,
            (SELECT COUNT(*) FROM send_log l LEFT JOIN mail_tasks m ON m.id=l.task_id LEFT JOIN send_channels c ON c.id=l.channel_id WHERE COALESCE(m.tag_id, c.tag_id)=?) AS logs_total,
            (SELECT COUNT(*) FROM send_log l LEFT JOIN mail_tasks m ON m.id=l.task_id LEFT JOIN send_channels c ON c.id=l.channel_id WHERE COALESCE(m.tag_id, c.tag_id)=? AND l.status='sent') AS logs_sent,
            (SELECT COUNT(*) FROM send_log l LEFT JOIN mail_tasks m ON m.id=l.task_id LEFT JOIN send_channels c ON c.id=l.channel_id WHERE COALESCE(m.tag_id, c.tag_id)=? AND l.status='failed') AS logs_failed
    """, (tag_id, tag_id, tag_id, tag_id, tag_id, tag_id, tag_id, tag_id, tag_id, tag_id, tag_id, tag_id, tag_id, tag_id, tag_id, tag_id, tag_id, tag_id, tag_id)) or {}
    _to_int_fields(counters, [
        "channels_total", "channels_active", "template_groups_total", "template_files_total",
        "tasks_total", "tasks_running", "scheduled_total", "scheduled_pending", "scheduled_sending",
        "scheduled_sent", "scheduled_failed", "pool_total", "pool_available", "pool_reserved",
        "pool_sent", "pool_failed", "logs_total", "logs_sent", "logs_failed"
    ])

    pool_row = q_one("""
        SELECT
            'main' AS pool_type,
            '合并收件人池' AS pool_name,
            COUNT(*) AS total_count,
            SUM(CASE WHEN status='available' THEN 1 ELSE 0 END) AS available_count,
            SUM(CASE WHEN status='reserved' THEN 1 ELSE 0 END) AS reserved_count,
            SUM(CASE WHEN status='sent' THEN 1 ELSE 0 END) AS sent_count,
            SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END) AS failed_count,
            MAX(created_at) AS last_import_at,
            MAX(updated_at) AS last_updated_at
        FROM recipient_pool
        WHERE tag_id=?
    """, (tag_id,)) or {
        "pool_type": "main",
        "pool_name": "合并收件人池",
        "total_count": 0,
        "available_count": 0,
        "reserved_count": 0,
        "sent_count": 0,
        "failed_count": 0,
        "last_import_at": None,
        "last_updated_at": None,
    }
    pool_row["pool_name"] = "合并收件人池"
    _to_int_fields(pool_row, ["total_count", "available_count", "reserved_count", "sent_count", "failed_count"])
    pools = [pool_row]

    channels = q_all("""
        SELECT
            c.id, c.name, c.from_email, COALESCE(c.from_name, '') AS from_name,
            c.daily_limit, c.status, c.created_at, c.updated_at,
            COALESCE(p.name, '无') AS proxy_name,
            COALESCE(p.status, '') AS proxy_status,
            COALESCE((SELECT sent_count FROM channel_daily_stats ds WHERE ds.channel_id=c.id AND ds.date=date('now','localtime')), 0) AS today_sent,
            (SELECT COUNT(*) FROM scheduled_email_tasks s WHERE s.channel_id=c.id) AS scheduled_count,
            (SELECT COUNT(*) FROM scheduled_email_tasks s WHERE s.channel_id=c.id AND s.status='pending') AS pending_count,
            (SELECT COUNT(*) FROM scheduled_email_tasks s WHERE s.channel_id=c.id AND s.status='sent') AS sent_count,
            (SELECT COUNT(*) FROM scheduled_email_tasks s WHERE s.channel_id=c.id AND s.status='failed') AS failed_count
        FROM send_channels c
        LEFT JOIN proxies p ON p.id=c.proxy_id
        WHERE c.tag_id=?
        ORDER BY c.id DESC
    """, (tag_id,))
    for row in channels:
        _to_int_fields(row, ["daily_limit", "today_sent", "scheduled_count", "pending_count", "sent_count", "failed_count"])

    template_groups = q_all("""
        SELECT
            g.id, g.name, g.status, g.created_at, g.updated_at,
            COUNT(f.id) AS file_count,
            GROUP_CONCAT(f.filename, ', ') AS filenames
        FROM template_groups g
        LEFT JOIN template_files f ON f.group_id=g.id
        WHERE g.tag_id=?
        GROUP BY g.id
        ORDER BY g.id DESC
    """, (tag_id,))
    for row in template_groups:
        _to_int_fields(row, ["file_count"])
        row["filenames"] = row.get("filenames") or ""

    tasks = q_all("""
        SELECT
            m.id, m.name, m.subject_template, m.status, m.created_at, m.updated_at,
            m.send_interval_min_ms, m.send_interval_max_ms, m.api_batch_size, m.worker_concurrency,
            m.subject_count, m.from_name_count, m.link_count, m.regular_recipient_count,
            COALESCE(c.name, '未命名通道') AS channel_name,
            COALESCE(c.from_email, '') AS from_email,
            COALESCE(g.name, '未命名模板组') AS template_group_name,
            COUNT(s.id) AS scheduled_count,
            SUM(CASE WHEN s.status='pending' THEN 1 ELSE 0 END) AS pending_count,
            SUM(CASE WHEN s.status='sending' THEN 1 ELSE 0 END) AS sending_count,
            SUM(CASE WHEN s.status='sent' THEN 1 ELSE 0 END) AS sent_count,
            SUM(CASE WHEN s.status='failed' THEN 1 ELSE 0 END) AS failed_count,
            SUM(CASE WHEN COALESCE(s.is_backtest, 0)=1 THEN 1 ELSE 0 END) AS backtest_count,
            MIN(s.scheduled_at) AS first_scheduled_at,
            MAX(s.scheduled_at) AS last_scheduled_at
        FROM mail_tasks m
        LEFT JOIN send_channels c ON c.id=m.channel_id
        LEFT JOIN template_groups g ON g.id=m.template_group_id
        LEFT JOIN scheduled_email_tasks s ON s.task_id=m.id
        WHERE m.tag_id=? AND COALESCE(m.task_type, 'regular')='regular'
        GROUP BY m.id, c.name, c.from_email, g.name
        ORDER BY m.id DESC
    """, (tag_id,))
    for row in tasks:
        _to_int_fields(row, ["scheduled_count", "pending_count", "sending_count", "sent_count", "failed_count", "backtest_count"])

    schedule_by_date = q_all("""
        SELECT
            substr(scheduled_at, 1, 10) AS date,
            COUNT(*) AS total_count,
            SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END) AS pending_count,
            SUM(CASE WHEN status='sending' THEN 1 ELSE 0 END) AS sending_count,
            SUM(CASE WHEN status='sent' THEN 1 ELSE 0 END) AS sent_count,
            SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END) AS failed_count
        FROM scheduled_email_tasks
        WHERE tag_id=?
        GROUP BY substr(scheduled_at, 1, 10)
        ORDER BY date ASC
        LIMIT 60
    """, (tag_id,))
    for row in schedule_by_date:
        _to_int_fields(row, ["total_count", "pending_count", "sending_count", "sent_count", "failed_count"])

    logs_by_date = q_all("""
        SELECT
            substr(l.created_at, 1, 10) AS date,
            COUNT(*) AS total_count,
            SUM(CASE WHEN l.status='sent' THEN 1 ELSE 0 END) AS sent_count,
            SUM(CASE WHEN l.status='failed' THEN 1 ELSE 0 END) AS failed_count
        FROM send_log l
        LEFT JOIN mail_tasks m ON m.id=l.task_id
        LEFT JOIN send_channels c ON c.id=l.channel_id
        WHERE COALESCE(m.tag_id, c.tag_id)=?
        GROUP BY substr(l.created_at, 1, 10)
        ORDER BY date DESC
        LIMIT 30
    """, (tag_id,))
    for row in logs_by_date:
        _to_int_fields(row, ["total_count", "sent_count", "failed_count"])

    return {
        "tag": tag,
        "counters": counters,
        "pools": pools,
        "channels": channels,
        "template_groups": template_groups,
        "tasks": tasks,
        "schedule_by_date": schedule_by_date,
        "logs_by_date": logs_by_date,
    }


def get_dashboard_data():
    return {
        "tags": q_all("SELECT * FROM tags ORDER BY id DESC"),
        "users": q_all("""
            SELECT id, username, display_name, role, status, last_login_at, created_at, updated_at
            FROM users
            ORDER BY id ASC
        """),
        "channels": q_all("""
            SELECT c.*, t.name AS tag_name, p.name AS proxy_name,
                   COALESCE((SELECT sent_count FROM channel_daily_stats ds WHERE ds.channel_id=c.id AND ds.date=date('now','localtime')), 0) AS today_sent
            FROM send_channels c
            LEFT JOIN tags t ON t.id=c.tag_id
            LEFT JOIN proxies p ON p.id=c.proxy_id
            ORDER BY c.id DESC
        """),
        "proxies": get_proxies_for_dashboard(),
        "recipient_lists": q_all("""
            SELECT l.*, t.name AS tag_name,
                   (SELECT COUNT(*) FROM recipients r WHERE r.list_id=l.id) AS recipient_count
            FROM recipient_lists l
            LEFT JOIN tags t ON t.id=l.tag_id
            ORDER BY l.id DESC
        """),
        "recipient_pool_stats": get_recipient_pool_stats(),
        "recipient_source_stats": get_recipient_source_stats(),
        "recipient_sources_for_tasks": get_available_recipient_sources_for_tasks(),
        "template_groups": get_template_groups_with_files(),
        "tasks": q_all("""
            SELECT m.*, t.name AS tag_name, c.name AS channel_name,
                   '常规邮件任务' AS task_type_label,
                   CASE
                     WHEN m.regular_recipient_source_name IS NULL OR TRIM(m.regular_recipient_source_name)=''
                     THEN '全部收件人标签'
                     ELSE m.regular_recipient_source_name
                   END AS recipient_list_name,
                   1 AS recipient_list_count,
                   (SELECT COUNT(*) FROM recipient_pool p WHERE p.tag_id=m.tag_id AND p.status='available') AS recipient_count,
                   COALESCE(qs.total_count, 0) AS scheduled_count,
                   COALESCE(qs.pending_count, 0) AS pending_count,
                   COALESCE(qs.sending_count, 0) AS sending_count,
                   COALESCE(qs.sent_count, 0) AS sent_count,
                   COALESCE(qs.failed_count, 0) AS failed_count,
                   COALESCE(qs.backtest_count, 0) AS backtest_count
            FROM mail_tasks m
            LEFT JOIN tags t ON t.id=m.tag_id
            LEFT JOIN send_channels c ON c.id=m.channel_id
            LEFT JOIN queue_summary qs ON qs.scope_type='task' AND qs.scope_id=m.id
            WHERE COALESCE(m.task_type, 'regular')='regular'
            ORDER BY m.id DESC
        """),
        "schedule": q_all("""
            SELECT s.*, c.name AS channel_name, t.name AS tag_name
            FROM scheduled_email_tasks s
            LEFT JOIN send_channels c ON c.id=s.channel_id
            LEFT JOIN tags t ON t.id=s.tag_id
            ORDER BY s.scheduled_at ASC
            LIMIT 200
        """),
        "schedule_tag_groups": get_schedule_tag_groups(),
        "logs": q_all("""
            SELECT l.*, c.name AS channel_name, p.name AS proxy_name
            FROM send_log l
            LEFT JOIN send_channels c ON c.id=l.channel_id
            LEFT JOIN proxies p ON p.id=l.proxy_id
            ORDER BY l.id DESC
            LIMIT 200
        """),
        "log_task_groups": get_log_task_groups(),
        "runtime_summary": get_runtime_log_summary(),
        "stats": {
            "total_scheduled": get_queue_summary("global", 0).get("total_count", 0),
            "total_sent": get_queue_summary("global", 0).get("sent_count", 0),
            "total_pending": get_queue_summary("global", 0).get("pending_count", 0),
            "total_sending": get_queue_summary("global", 0).get("sending_count", 0),
            "total_failed": get_queue_summary("global", 0).get("failed_count", 0),
            "active_channels": _count("SELECT COUNT(*) AS c FROM send_channels WHERE status='active'"),
            "active_users": _count("SELECT COUNT(*) AS c FROM users WHERE status='active'"),
        },
        "sg_metrics": get_sendgrid_metrics(),
    }


def channel_daily_sent(channel_id):
    row = q_one("""
        SELECT sent_count FROM channel_daily_stats
        WHERE channel_id=? AND date=?
    """, (channel_id, today()))
    return int(row["sent_count"]) if row else 0


def increment_channel_stat(channel_id, sent_ok, error=None):
    # Parallel workers may update the same channel/day at the same time.
    # INSERT OR IGNORE avoids a race on the UNIQUE(channel_id, date) index.
    day = today()
    execute("""
        INSERT OR IGNORE INTO channel_daily_stats (channel_id, date, sent_count, failed_count, last_error)
        VALUES (?, ?, 0, 0, NULL)
    """, (channel_id, day))
    if sent_ok:
        execute("""
            UPDATE channel_daily_stats
            SET sent_count = sent_count + 1
            WHERE channel_id=? AND date=?
        """, (channel_id, day))
    else:
        execute("""
            UPDATE channel_daily_stats
            SET failed_count = failed_count + 1, last_error=?
            WHERE channel_id=? AND date=?
        """, (error, channel_id, day))


def _build_proxies(channel):
    if not channel.get("proxy_id"):
        return None
    proxy = q_one("SELECT * FROM proxies WHERE id=? AND status='active'", (channel["proxy_id"],))
    if not proxy:
        return None
    proxy_url = normalize_proxy_url(unprotect(proxy["proxy_url_protected"]))
    if not proxy_url:
        return None
    return {"http": proxy_url, "https": proxy_url}


def _reset_channel_401_count(channel_id):
    execute("""
        UPDATE send_channels
        SET api_401_count=0, last_validation_result=?, updated_at=?
        WHERE id=? AND COALESCE(api_401_count, 0) > 0
    """, ("最近一次发信成功，401计数已清零", now_iso(), channel_id))


def _confirm_sendgrid_api_key(channel):
    """Confirm an API key before marking it dead.

    SendGrid /v3/scopes is a lightweight authenticated endpoint. If it also
    returns 401, the key is invalid/dead. If it returns 2xx/403/429 or a network
    error, we do not mark it dead immediately because the previous 401s may have
    been caused by a temporary proxy/network problem.
    """
    settings = get_settings()
    headers = {"Authorization": "Bearer {}".format(unprotect(channel["api_key_protected"]))}
    try:
        resp = requests.get(
            SENDGRID_SCOPES_URL,
            headers=headers,
            proxies=_build_proxies(channel),
            timeout=min(max(int(settings.request_timeout_seconds or 30), 5), 30),
        )
        body = (resp.text or "")[:500]
        return {
            "ok": 200 <= resp.status_code < 300,
            "http_status": resp.status_code,
            "message": "二次确认测试 /v3/scopes 返回 HTTP {} {}".format(resp.status_code, body),
        }
    except Exception as exc:
        return {
            "ok": False,
            "http_status": None,
            "message": "二次确认测试失败：{}".format(str(exc)[:500]),
        }




def _migration_target_channels(tag_id, excluded_channel_id):
    """Return active migration targets with *real* spare capacity.

    Capacity must reserve rows that are already assigned to the target API. For
    150w/day / 5 APIs this prevents a dead API from pushing another API above
    its 300000 daily_limit simply because those rows are still pending.
    """
    day_prefix = today() + "%"
    rows = q_all("""
        SELECT c.id, c.name, c.from_email, COALESCE(c.from_name,'') AS from_name,
               COALESCE(c.daily_limit, 0) AS daily_limit,
               COALESCE(ds.sent_count, 0) AS today_sent,
               COALESCE((
                   SELECT COUNT(*) FROM scheduled_email_tasks s
                   JOIN mail_tasks m ON m.id=s.task_id
                   WHERE s.channel_id=c.id
                     AND s.status IN ('pending','sending')
                     AND COALESCE(s.is_backtest,0)=0
                     AND COALESCE(m.task_type, 'regular')='regular'
                     AND s.scheduled_at LIKE ?
               ), 0) AS today_reserved
        FROM send_channels c
        LEFT JOIN channel_daily_stats ds ON ds.channel_id=c.id AND ds.date=?
        WHERE c.tag_id=? AND c.status='active' AND c.id != ?
        ORDER BY c.id ASC
    """, (day_prefix, today(), int(tag_id), int(excluded_channel_id)))
    out = []
    for row in rows:
        daily_limit = _safe_int(row.get("daily_limit"), 0)
        today_sent = _safe_int(row.get("today_sent"), 0)
        today_reserved = _safe_int(row.get("today_reserved"), 0)
        if daily_limit > 0:
            remaining = max(0, daily_limit - today_sent - today_reserved)
        else:
            remaining = 10 ** 12
        if remaining <= 0:
            continue
        row["today_reserved"] = today_reserved
        row["remaining_quota"] = remaining
        out.append(row)
    out.sort(key=lambda r: (-int(r.get("remaining_quota") or 0), int(r.get("id") or 0)))
    return out


def migrate_dead_api_pending(dead_channel_id, reason="API通道死亡，自动迁移未发送队列", max_rows=None):
    """Move pending queue rows from one dead API to active APIs under the same tag.

    Only `pending` rows are moved. Already `sending`, `sent` or `failed` rows are
    left untouched to avoid duplicate delivery. The target channel's from address
    is copied into the scheduled row so SendGrid uses the new API/account sender.
    """
    settings = get_settings()
    if not getattr(settings, "auto_migrate_dead_api_pending", True):
        return {"enabled": False, "migrated": 0, "left_pending": 0, "targets": []}

    dead_channel = q_one("SELECT * FROM send_channels WHERE id=?", (int(dead_channel_id),))
    if not dead_channel:
        return {"enabled": True, "migrated": 0, "left_pending": 0, "error": "dead channel not found"}

    tag_id = int(dead_channel.get("tag_id") or 0)
    targets = _migration_target_channels(tag_id, dead_channel_id)
    if not targets:
        left = _count("SELECT COUNT(*) AS c FROM scheduled_email_tasks WHERE channel_id=? AND status='pending'", (dead_channel_id,))
        execute("""
            UPDATE mail_tasks
            SET status='api_dead', updated_at=?
            WHERE channel_id=? AND status='running'
        """, (now_iso(), dead_channel_id))
        log_runtime_event("warn", "api_migration", "API死亡但没有可用迁移目标，未发队列保持暂停", {
            "dead_channel_id": dead_channel_id, "left_pending": left
        })
        return {"enabled": True, "migrated": 0, "left_pending": left, "targets": []}

    try:
        max_rows = int(max_rows) if max_rows is not None else None
    except Exception:
        max_rows = None
    batch_size = 5000
    migrated_total = 0
    target_results = []
    ts = now_iso()
    mig_reason = str(reason or "API通道死亡，自动迁移未发送队列")[:1000]

    for target in targets:
        if max_rows is not None and migrated_total >= max_rows:
            break
        target_quota = int(target.get("remaining_quota") or 0)
        target_moved = 0
        while target_quota > 0:
            if max_rows is not None:
                remaining_global = max_rows - migrated_total
                if remaining_global <= 0:
                    break
            else:
                remaining_global = batch_size
            limit = min(batch_size, target_quota, remaining_global)
            rows = q_all("""
                SELECT s.id, s.task_id
                FROM scheduled_email_tasks s
                JOIN mail_tasks m ON m.id=s.task_id
                WHERE s.channel_id=?
                  AND s.status='pending'
                  AND COALESCE(m.task_type, 'regular')='regular'
                  AND m.status IN ('running', 'api_dead')
                ORDER BY s.id ASC
                LIMIT ?
            """, (int(dead_channel_id), int(limit)))
            if not rows:
                break
            ids = [int(r["id"]) for r in rows]
            task_ids = sorted({int(r["task_id"]) for r in rows if r.get("task_id")})
            placeholders = ",".join("?" for _ in ids)
            task_placeholders = ",".join("?" for _ in task_ids) if task_ids else "NULL"

            def tx(cur):
                cur.execute("""
                    UPDATE scheduled_email_tasks
                    SET channel_id=?, from_email=?, from_name=?,
                        migrated_from_channel_id=?, migrated_at=?, migration_reason=?,
                        last_error=?
                    WHERE status='pending' AND channel_id=? AND id IN ({})
                """.format(placeholders), tuple([
                    int(target["id"]), target.get("from_email") or "", target.get("from_name") or "",
                    int(dead_channel_id), ts, mig_reason, mig_reason, int(dead_channel_id), *ids
                ]))
                moved = cur.rowcount
                if task_ids:
                    cur.execute("""
                        UPDATE mail_tasks
                        SET status='running', channel_id=?, updated_at=?
                        WHERE id IN ({})
                    """.format(task_placeholders), tuple([int(target["id"]), ts, *task_ids]))
                return moved

            moved = execute_transaction(tx)
            target_moved += int(moved or 0)
            migrated_total += int(moved or 0)
            target_quota -= int(moved or 0)
            if moved < len(ids):
                break
        if target_moved:
            target_results.append({
                "target_channel_id": int(target["id"]),
                "target_channel_name": target.get("name"),
                "migrated": target_moved,
            })

    left = _count("SELECT COUNT(*) AS c FROM scheduled_email_tasks WHERE channel_id=? AND status='pending'", (dead_channel_id,))
    if left and migrated_total <= 0:
        execute("""
            UPDATE mail_tasks
            SET status='api_dead', updated_at=?
            WHERE id IN (
                SELECT DISTINCT task_id FROM scheduled_email_tasks
                WHERE channel_id=? AND status='pending'
            )
        """, (now_iso(), dead_channel_id))
    elif migrated_total > 0:
        # Keep tasks with migrated rows runnable. Remaining rows still tied to
        # the dead channel cannot be claimed because c.status!='active'.
        execute("""
            UPDATE mail_tasks
            SET status='running', updated_at=?
            WHERE id IN (
                SELECT DISTINCT task_id FROM scheduled_email_tasks
                WHERE migrated_from_channel_id=? AND migrated_at=?
            )
        """, (now_iso(), dead_channel_id, ts))

    try:
        rebuild_queue_summaries(write_log=False)
    except Exception as exc:
        log_runtime_event("warn", "summary", "API死亡迁移后 summary 重建失败", {"error": str(exc)[:1000]})

    detail = {
        "dead_channel_id": int(dead_channel_id),
        "dead_channel_name": dead_channel.get("name"),
        "migrated": migrated_total,
        "left_pending": left,
        "targets": target_results,
    }
    log_runtime_event("warn", "api_migration", "API死亡后自动迁移 pending 队列完成", detail)
    return {"enabled": True, **detail}


def _mark_channel_dead(channel, reason):
    ts = now_iso()
    execute("""
        UPDATE send_channels
        SET status='dead', api_dead_confirmed_at=?, api_dead_reason=?,
            last_validation_at=?, last_validation_result=?, updated_at=?
        WHERE id=?
    """, (ts, reason, ts, reason, ts, channel["id"]))
    execute("""
        UPDATE mail_tasks
        SET status='api_dead', updated_at=?
        WHERE channel_id=? AND status='running'
    """, (ts, channel["id"]))
    try:
        migrate_dead_api_pending(channel["id"], reason=reason)
    except Exception as exc:
        log_runtime_event("error", "api_migration", "API死亡后自动迁移失败", {
            "channel_id": channel.get("id"), "error": str(exc)[:1000]
        })
    return reason


def _handle_channel_401_after_attempt(channel, response_text=""):
    """Count SendGrid 401 responses and confirm before displaying API death.

    Rule requested for the Windows standalone build:
    - HTTP 401 means the SendGrid API key may be dead.
    - Once a channel has more than 5 HTTP 401 rows, test the key once more.
    - Only if that confirmation test is also 401, stop running tasks and show
      the API channel as dead.
    """
    settings = get_settings()
    try:
        threshold = int(getattr(settings, "api_dead_401_threshold", 5) or 5)
    except Exception:
        threshold = 5
    threshold = max(1, threshold)

    ts = now_iso()
    execute("""
        UPDATE send_channels
        SET api_401_count=COALESCE(api_401_count, 0)+1,
            last_401_at=?,
            last_validation_result=?,
            updated_at=?
        WHERE id=?
    """, (ts, "SendGrid 发信返回 HTTP 401，已累计计数", ts, channel["id"]))

    latest = q_one("SELECT * FROM send_channels WHERE id=?", (channel["id"],)) or channel
    count = int(latest.get("api_401_count") or 0)
    if latest.get("status") == "dead":
        return True, latest.get("api_dead_reason") or "API通道已死亡"
    if count <= threshold:
        return False, "HTTP 401 count {}/{}".format(count, threshold)

    confirm = _confirm_sendgrid_api_key(latest)
    confirm_status = confirm.get("http_status")
    confirm_msg = confirm.get("message") or ""
    execute("""
        UPDATE send_channels
        SET last_validation_at=?, last_validation_result=?, updated_at=?
        WHERE id=?
    """, (now_iso(), confirm_msg, now_iso(), latest["id"]))

    if confirm_status == 401:
        reason = (
            "API死亡：SendGrid 返回 HTTP 401 已超过 {} 条；"
            "二次确认测试 /v3/scopes 仍返回 401。已自动停止该通道正在运行的任务。"
        ).format(threshold)
        _mark_channel_dead(latest, reason)
        print("[{}] Channel {} marked dead: {}".format(now_iso(), latest.get("id"), reason))
        return True, reason

    # Confirmation did not return 401, so do not display death. Reset the count
    # if the key can be authenticated. For network/429/5xx cases, keep a note
    # but leave the channel active so the user can retry later.
    if confirm_status is not None and 200 <= int(confirm_status) < 300:
        execute("""
            UPDATE send_channels
            SET api_401_count=0, last_validation_result=?, updated_at=?
            WHERE id=?
        """, ("二次确认通过，未标记死亡；401计数已清零", now_iso(), latest["id"]))
        return False, "二次确认通过，未标记死亡"

    return False, "已超过401阈值，但二次确认未返回401，暂不显示死亡：{}".format(confirm_msg[:500])


def _log_send_attempt(scheduled, channel, subject, http_status, msg_id, status, error, request_json, response_text):
    execute("""
        INSERT INTO send_log (
            scheduled_task_id, task_id, channel_id, proxy_id, recipient_email,
            subject, http_status, sendgrid_message_id, status, error_message,
            request_json, response_text, created_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        scheduled["id"], scheduled["task_id"], channel["id"] if channel else scheduled.get("channel_id"),
        channel.get("proxy_id") if channel else None, scheduled["recipient_email"],
        subject, http_status, msg_id, status, error, request_json, response_text, now_iso()
    ))


def _log_preflight_failure(tasks, channel, error, request_json=None):
    """Make every non-HTTP failure visible in the send-log page."""
    results = []
    for task in list(tasks or []):
        try:
            _log_send_attempt(
                task,
                channel,
                task.get("subject_rendered") or task.get("subject_template") or "",
                None,
                None,
                "failed",
                error,
                request_json,
                None,
            )
            if channel:
                increment_channel_stat(channel["id"], False, error)
        except Exception as exc:
            log_runtime_event("error", "send_log", "写入预检查失败日志失败", {
                "scheduled_task_id": task.get("id"),
                "error": str(exc)[:1000],
                "original_error": str(error)[:1000],
            })
        results.append((task, False, None, error, None))
    return results


def _send_via_sendgrid(scheduled):
    settings = get_settings()
    channel = q_one("SELECT * FROM send_channels WHERE id=?", (scheduled["channel_id"],))
    if not channel:
        return False, None, "Channel not found", None

    try:
        if channel["status"] != "active":
            _log_preflight_failure([scheduled], channel, "Channel is not active")
            return False, None, "Channel is not active", None

        # Per-channel daily limit has been removed from the UI and is no longer enforced here.
        html = Path(scheduled["html_file"]).read_text(encoding="utf-8", errors="ignore")
        variables = {
            "from_mail": scheduled["from_email"],
            "from_name": scheduled.get("from_name") or "",
            "to_email": scheduled["recipient_email"],
            "to_name": scheduled.get("recipient_name") or "",
            "code8": scheduled["code8"],
            "link": scheduled.get("link_value") or "",
        }
        html_rendered = render_vars(html, variables)
        subject_rendered = render_vars(scheduled["subject_template"], variables)

        tag = q_one("SELECT * FROM tags WHERE id=?", (scheduled["tag_id"],))
        if settings.require_unsubscribe_for_marketing and tag and tag["service_type"] == "marketing":
            low = html_rendered.lower()
            if "unsubscribe" not in low and "退订" not in low:
                error = "Marketing HTML does not contain unsubscribe keyword/link"
                _log_preflight_failure([scheduled], channel, error)
                return False, None, error, None

        payload = {
            "personalizations": [
                {
                    "to": [{"email": scheduled["recipient_email"]}],
                    "custom_args": {
                        "source": "web_admin_scheduler",
                        "scheduled_task_id": str(scheduled["id"]),
                        "task_id": str(scheduled["task_id"]),
                        "channel_id": str(channel["id"]),
                        "code8": scheduled["code8"],
                        "link": scheduled.get("link_value") or "",
                        "is_backtest": str(int(scheduled.get("is_backtest") or 0)),
                    }
                }
            ],
            "from": {
                "email": scheduled["from_email"],
                "name": scheduled.get("from_name") or "",
            },
            "subject": subject_rendered,
            "content": [{"type": "text/html", "value": html_rendered}],
        }

        headers = {
            "Authorization": "Bearer {}".format(unprotect(channel["api_key_protected"])),
            "Content-Type": "application/json",
        }

        resp = requests.post(
            SENDGRID_URL,
            headers=headers,
            json=payload,
            proxies=_build_proxies(channel),
            timeout=settings.request_timeout_seconds,
        )
        msg_id = resp.headers.get("X-Message-Id") or resp.headers.get("x-message-id")
        ok = resp.status_code in (200, 202)
        err = None if ok else resp.text
        if ok:
            _reset_channel_401_count(channel["id"])
        elif resp.status_code == 401:
            is_dead, reason = _handle_channel_401_after_attempt(channel, resp.text)
            if is_dead:
                err = reason
        _log_send_attempt(
            scheduled, channel, subject_rendered, resp.status_code, msg_id,
            "sent" if ok else "failed", err,
            json.dumps(payload, ensure_ascii=False), resp.text
        )
        increment_channel_stat(channel["id"], ok, err)
        return ok, msg_id, err, resp.text
    except Exception as exc:
        error = str(exc)
        _log_send_attempt(
            scheduled, channel, scheduled["subject_rendered"], None, None,
            "failed", error, None, None
        )
        increment_channel_stat(channel["id"], False, error)
        return False, None, error, None


def _sendgrid_variables_for_scheduled(scheduled, channel):
    return {
        "from_mail": scheduled["from_email"],
        "from_name": scheduled.get("from_name") or "",
        "to_email": scheduled["recipient_email"],
        "to_name": scheduled.get("recipient_name") or "",
        "code8": scheduled["code8"],
        "link": scheduled.get("link_value") or "",
    }


def _sendgrid_substitutions_for_scheduled(scheduled, channel):
    variables = _sendgrid_variables_for_scheduled(scheduled, channel)
    substitutions = {}
    for key, value in variables.items():
        substitutions["{{" + key + "}}"] = str(value)
        substitutions["{{ " + key + " }}"] = str(value)
    return substitutions


def _send_via_sendgrid_batch(tasks):
    """Send several scheduled rows in one SendGrid API request.

    SendGrid allows multiple personalizations in one /mail/send request, while
    sharing the same from/content. Therefore the caller must group rows by
    channel, from address/name and html_file. Each personalization still keeps
    its own recipient, subject, code8/link and custom_args.
    """
    tasks = list(tasks or [])
    if not tasks:
        return []
    if len(tasks) == 1:
        ok, msg_id, err, raw = _send_via_sendgrid(tasks[0])
        return [(tasks[0], ok, msg_id, err, raw)]

    settings = get_settings()
    first = tasks[0]
    channel = q_one("SELECT * FROM send_channels WHERE id=?", (first["channel_id"],))
    if not channel:
        return _log_preflight_failure(tasks, None, "Channel not found")

    try:
        if channel["status"] != "active":
            return _log_preflight_failure(tasks, channel, "Channel is not active")

        # Safety fallback: if the grouping precondition is accidentally broken,
        # send the rows one by one instead of using the wrong shared content/from.
        group_key = (
            first["channel_id"],
            first["from_email"],
            first.get("from_name") or "",
            first["html_file"],
        )
        for task in tasks:
            if (task["channel_id"], task["from_email"], task.get("from_name") or "", task["html_file"]) != group_key:
                results = []
                for single in tasks:
                    ok, msg_id, err, raw = _send_via_sendgrid(single)
                    results.append((single, ok, msg_id, err, raw))
                return results

        # Per-channel daily limit has been removed; all claimed rows in this API unit are sendable.
        sendable_tasks = tasks
        delayed_tasks = []

        html_template = Path(first["html_file"]).read_text(encoding="utf-8", errors="ignore")
        tag = q_one("SELECT * FROM tags WHERE id=?", (first["tag_id"],))
        if settings.require_unsubscribe_for_marketing and tag and tag["service_type"] == "marketing":
            low = html_template.lower()
            if "unsubscribe" not in low and "退订" not in low:
                error = "Marketing HTML does not contain unsubscribe keyword/link"
                return _log_preflight_failure(sendable_tasks, channel, error)

        personalizations = []
        for task in sendable_tasks:
            to_item = {"email": task["recipient_email"]}
            if task.get("recipient_name"):
                to_item["name"] = task.get("recipient_name")
            subject_rendered = task.get("subject_rendered") or render_vars(
                task.get("subject_template") or "",
                _sendgrid_variables_for_scheduled(task, channel),
            )
            personalizations.append({
                "to": [to_item],
                "subject": subject_rendered,
                "substitutions": _sendgrid_substitutions_for_scheduled(task, channel),
                "custom_args": {
                    "source": "web_admin_scheduler",
                    "scheduled_task_id": str(task["id"]),
                    "task_id": str(task["task_id"]),
                    "channel_id": str(channel["id"]),
                    "code8": task["code8"],
                    "link": task.get("link_value") or "",
                    "is_backtest": str(int(task.get("is_backtest") or 0)),
                },
            })

        payload = {
            "personalizations": personalizations,
            "from": {
                "email": first["from_email"],
                "name": first.get("from_name") or "",
            },
            "content": [{"type": "text/html", "value": html_template}],
        }

        headers = {
            "Authorization": "Bearer {}".format(unprotect(channel["api_key_protected"])),
            "Content-Type": "application/json",
        }
        resp = requests.post(
            SENDGRID_URL,
            headers=headers,
            json=payload,
            proxies=_build_proxies(channel),
            timeout=settings.request_timeout_seconds,
        )
        msg_id = resp.headers.get("X-Message-Id") or resp.headers.get("x-message-id")
        ok = resp.status_code in (200, 202)
        err = None if ok else resp.text
        if ok:
            _reset_channel_401_count(channel["id"])
        elif resp.status_code == 401:
            is_dead, reason = _handle_channel_401_after_attempt(channel, resp.text)
            if is_dead:
                err = reason

        request_summary = json.dumps({
            "batched": True,
            "api_batch_size": len(sendable_tasks),
            "scheduled_task_ids": [task["id"] for task in sendable_tasks],
            "from": payload["from"],
            "html_file": first["html_file"],
            "personalization_count": len(personalizations),
        }, ensure_ascii=False)
        for task in sendable_tasks:
            _log_send_attempt(
                task, channel, task.get("subject_rendered") or "", resp.status_code, msg_id,
                "sent" if ok else "failed", err, request_summary, resp.text
            )
            increment_channel_stat(channel["id"], ok, err)

        results = [(task, ok, msg_id, err, resp.text) for task in sendable_tasks]
        results.extend((task, False, None, "Channel daily limit reached", None) for task in delayed_tasks)
        return results
    except Exception as exc:
        error = str(exc)
        results = []
        for task in tasks:
            _log_send_attempt(
                task, channel, task.get("subject_rendered") or "", None, None,
                "failed", error, None, None
            )
            increment_channel_stat(channel["id"], False, error)
            results.append((task, False, None, error, None))
        return results


def process_due_tasks(limit):
    now_value = now_iso()
    due = q_all("""
        SELECT s.*
        FROM scheduled_email_tasks s
        JOIN mail_tasks m ON m.id=s.task_id
        JOIN send_channels c ON c.id=s.channel_id
        WHERE s.status='pending'
          AND m.status='running'
          AND c.status='active'
          AND COALESCE(m.task_type, 'warmup')!='regular'
          AND s.scheduled_at <= ?
        ORDER BY s.scheduled_at ASC, s.id ASC
        LIMIT ?
    """, (now_value, limit))

    processed = 0
    for task in due:
        claimed = execute_rowcount("""
            UPDATE scheduled_email_tasks
            SET status='sending'
            WHERE id=?
              AND status='pending'
              AND scheduled_at <= ?
              AND EXISTS (
                  SELECT 1
                  FROM mail_tasks m
                  JOIN send_channels c ON c.id=scheduled_email_tasks.channel_id
                  WHERE m.id=scheduled_email_tasks.task_id
                    AND m.status='running'
                    AND c.status='active'
                    AND COALESCE(m.task_type, 'warmup')!='regular'
              )
        """, (task["id"], now_value))
        if claimed != 1:
            continue
        ok, msg_id, err, raw = _send_via_sendgrid(task)
        if ok:
            sent_at = now_iso()
            execute("""
                UPDATE scheduled_email_tasks
                SET status='sent', sent_at=?, sender_response=?
                WHERE id=?
            """, (sent_at, raw or msg_id or "", task["id"]))
            if task.get("recipient_pool_id"):
                execute("""
                    UPDATE recipient_pool
                    SET status='sent', sent_at=?, updated_at=?
                    WHERE id=?
                """, (sent_at, sent_at, task["recipient_pool_id"]))
        else:
            if err == "Channel daily limit reached":
                retry_at = (datetime.now() + timedelta(days=1)).replace(hour=8, minute=5, second=0, microsecond=0).isoformat(timespec="seconds")
                execute("""
                    UPDATE scheduled_email_tasks
                    SET status='pending', scheduled_at=?, last_error=?, sender_response=?
                    WHERE id=?
                """, (retry_at, err, raw, task["id"]))
            else:
                attempts = int(task["attempts"]) + 1
                if attempts >= 3:
                    status = "failed"
                else:
                    status = "pending"
                retry_at = (datetime.now() + timedelta(minutes=10)).isoformat(timespec="seconds")
                execute("""
                    UPDATE scheduled_email_tasks
                    SET status=?, attempts=?, scheduled_at=?, last_error=?, sender_response=?
                    WHERE id=?
                """, (status, attempts, retry_at, err, raw, task["id"]))
                if status == "failed" and task.get("recipient_pool_id"):
                    execute("""
                        UPDATE recipient_pool
                        SET status='failed', updated_at=?
                        WHERE id=?
                    """, (now_iso(), task["recipient_pool_id"]))
        processed += 1
    return processed




def _finish_send_result(task, ok, err, raw):
    """Update scheduled row and recipient pool after one SendGrid attempt."""
    if ok:
        sent_at = now_iso()
        execute("""
            UPDATE scheduled_email_tasks
            SET status='sent', sent_at=?, sender_response=?, claimed_at=NULL
            WHERE id=?
        """, (sent_at, raw or "", task["id"]))
        if task.get("recipient_pool_id"):
            execute("""
                UPDATE recipient_pool
                SET status='sent', sent_at=?, updated_at=?
                WHERE id=?
            """, (sent_at, sent_at, task["recipient_pool_id"]))
        return "sent"

    if err == "Channel daily limit reached":
        retry_at = (datetime.now() + timedelta(days=1)).replace(
            hour=8, minute=5, second=0, microsecond=0
        ).isoformat(timespec="seconds")
        execute("""
            UPDATE scheduled_email_tasks
            SET status='pending', scheduled_at=?, last_error=?, sender_response=?, claimed_at=NULL
            WHERE id=?
        """, (retry_at, err, raw, task["id"]))
        return "daily_limit"

    attempts = int(task.get("attempts") or 0) + 1
    status = "failed" if attempts >= 3 else "pending"
    retry_at = (datetime.now() + timedelta(minutes=10)).isoformat(timespec="seconds")
    execute("""
        UPDATE scheduled_email_tasks
        SET status=?, attempts=?, scheduled_at=?, last_error=?, sender_response=?, claimed_at=NULL
        WHERE id=?
    """, (status, attempts, retry_at, err, raw, task["id"]))
    if status == "failed" and task.get("recipient_pool_id"):
        execute("""
            UPDATE recipient_pool
            SET status='failed', updated_at=?
            WHERE id=?
        """, (now_iso(), task["recipient_pool_id"]))
    return status


def _claim_regular_task(task, now_value):
    """Claim one pending regular queue row before sending.

    The UPDATE guard prevents duplicate sends if the web app and worker touch the
    queue at the same time. The input task was read before claiming, so only use
    it after this function returns True.
    """
    claimed = execute_rowcount("""
        UPDATE scheduled_email_tasks
        SET status='sending', claimed_at=?
        WHERE id=?
          AND status='pending'
          AND scheduled_at <= ?
          AND EXISTS (
              SELECT 1 FROM mail_tasks m
              JOIN send_channels c ON c.id=scheduled_email_tasks.channel_id
              WHERE m.id=scheduled_email_tasks.task_id
                AND m.status='running'
                AND c.status='active'
                AND COALESCE(m.task_type, 'warmup')='regular'
          )
    """, (now_value, task["id"], now_value))
    return claimed == 1


def _auto_paced_sleep_seconds(task):
    settings = get_settings()
    if not getattr(settings, "regular_auto_pace", False):
        return None
    try:
        target_hours = max(1, int(getattr(settings, "regular_target_hours", 24) or 24))
    except Exception:
        target_hours = 24
    try:
        min_seconds = max(0, int(getattr(settings, "regular_auto_pace_min_seconds", 1) or 1))
    except Exception:
        min_seconds = 1
    try:
        max_seconds = max(min_seconds, int(getattr(settings, "regular_auto_pace_max_seconds", 3600) or 3600))
    except Exception:
        max_seconds = 3600
    channel = q_one("SELECT daily_limit FROM send_channels WHERE id=?", (task.get("channel_id"),)) or {}
    daily_limit = _safe_int(channel.get("daily_limit"), 0)
    if daily_limit <= 0:
        return None
    api_batch_size = _normalize_regular_api_batch_size(
        task.get("task_api_batch_size") or get_settings().regular_api_batch_size
    )
    requests_per_target_window = max(1, (daily_limit + api_batch_size - 1) // api_batch_size)
    base_seconds = (target_hours * 3600.0) / float(requests_per_target_window)
    jittered = base_seconds * random.uniform(0.90, 1.10)
    return max(min_seconds, min(max_seconds, jittered))


def _sleep_after_regular_api_request(task):
    # The interval is respected per API request. If api_batch_size > 1, one
    # request may mark multiple scheduled emails as sent. REGULAR_AUTO_PACE can
    # derive the interval from channel.daily_limit so 150w/day is spread over
    # the target hours instead of bursting in minutes.
    auto_seconds = _auto_paced_sleep_seconds(task)
    if auto_seconds is not None:
        time.sleep(auto_seconds)
        return
    min_ms, max_ms = _normalize_regular_interval(
        task.get("task_interval_min_ms") or get_settings().regular_send_interval_min_ms,
        task.get("task_interval_max_ms") or get_settings().regular_send_interval_max_ms,
    )
    time.sleep(random.randint(min_ms, max_ms) / 1000.0)



def _truncate_for_log(value, max_chars=None):
    if value is None:
        return None
    settings = get_settings()
    try:
        limit = int(max_chars if max_chars is not None else settings.regular_send_log_response_max_bytes)
    except Exception:
        limit = 500
    limit = max(0, limit)
    text = str(value)
    if limit and len(text) > limit:
        return text[:limit] + "...(truncated)"
    if limit == 0:
        return None
    return text


def _regular_request_summary(tasks, channel, first, payload=None, error=None):
    """Compact log payload for 100w/day scale.

    The previous implementation stored complete SendGrid JSON or repeated a
    1000-id list in every send_log row. At 1,000,000/day that makes SQLite grow
    by multiple GB/day. This summary keeps operational context without storing
    HTML body, API key, or the full personalization list.
    """
    tasks = list(tasks or [])
    ids = [int(t.get("id") or 0) for t in tasks if t.get("id")]
    data = {
        "batched": len(tasks) > 1,
        "api_batch_size": len(tasks),
        "channel_id": channel.get("id") if channel else (first.get("channel_id") if first else None),
        "task_id": first.get("task_id") if first else None,
        "from": {
            "email": first.get("from_email") if first else None,
            "name": first.get("from_name") if first else None,
        },
        "html_file": first.get("html_file") if first else None,
        "scheduled_id_min": min(ids) if ids else None,
        "scheduled_id_max": max(ids) if ids else None,
    }
    if error:
        data["error"] = str(error)[:500]
    # Optional verbose mode for short debugging only. Keep it off in production.
    if getattr(get_settings(), "regular_log_request_details", False) and payload is not None:
        data["personalization_count"] = len((payload or {}).get("personalizations") or [])
        data["sample_scheduled_task_ids"] = ids[:20]
    return json.dumps(data, ensure_ascii=False)


def _regular_result(task, channel, ok, msg_id, err, raw, http_status, subject, request_summary):
    return {
        "task": task,
        "channel": channel,
        "ok": bool(ok),
        "msg_id": msg_id,
        "err": err,
        "raw": raw,
        "http_status": http_status,
        "subject": subject or task.get("subject_rendered") or "",
        "request_summary": request_summary,
    }


def _send_regular_unit_api_only(tasks):
    """Send one regular API unit and return results without DB writes.

    All SQLite writes for the unit are flushed by
    `_finish_regular_unit_results_bulk` in one transaction.
    """
    tasks = list(tasks or [])
    if not tasks:
        return []

    settings = get_settings()
    first = tasks[0]
    channel = q_one("SELECT * FROM send_channels WHERE id=?", (first["channel_id"],))
    if not channel:
        summary = _regular_request_summary(tasks, None, first, error="Channel not found")
        return [_regular_result(t, {"id": t.get("channel_id"), "proxy_id": None}, False, None, "Channel not found", None, None, t.get("subject_rendered"), summary) for t in tasks]

    try:
        if channel["status"] != "active":
            summary = _regular_request_summary(tasks, channel, first, error="Channel is not active")
            return [_regular_result(t, channel, False, None, "Channel is not active", None, None, t.get("subject_rendered"), summary) for t in tasks]

        # Safety fallback: one SendGrid API request can share only one channel,
        # from address/name, and HTML file. If this invariant is broken, split.
        group_key = (
            first["channel_id"],
            first["from_email"],
            first.get("from_name") or "",
            first["html_file"],
        )
        for task in tasks:
            if (task["channel_id"], task["from_email"], task.get("from_name") or "", task["html_file"]) != group_key:
                results = []
                for single in tasks:
                    results.extend(_send_regular_unit_api_only([single]))
                return results

        html_template = Path(first["html_file"]).read_text(encoding="utf-8", errors="ignore")
        tag = q_one("SELECT * FROM tags WHERE id=?", (first["tag_id"],))
        if settings.require_unsubscribe_for_marketing and tag and tag["service_type"] == "marketing":
            low = html_template.lower()
            if "unsubscribe" not in low and "退订" not in low:
                error = "Marketing HTML does not contain unsubscribe keyword/link"
                summary = _regular_request_summary(tasks, channel, first, error=error)
                return [_regular_result(t, channel, False, None, error, None, None, t.get("subject_rendered"), summary) for t in tasks]

        personalizations = []
        subject_by_id = {}
        for task in tasks:
            to_item = {"email": task["recipient_email"]}
            if task.get("recipient_name"):
                to_item["name"] = task.get("recipient_name")
            subject_rendered = task.get("subject_rendered") or render_vars(
                task.get("subject_template") or "",
                _sendgrid_variables_for_scheduled(task, channel),
            )
            subject_by_id[int(task["id"])] = subject_rendered
            personalizations.append({
                "to": [to_item],
                "subject": subject_rendered,
                "substitutions": _sendgrid_substitutions_for_scheduled(task, channel),
                "custom_args": {
                    "source": "web_admin_scheduler",
                    "scheduled_task_id": str(task["id"]),
                    "task_id": str(task["task_id"]),
                    "channel_id": str(channel["id"]),
                    "code8": task["code8"],
                    "link": task.get("link_value") or "",
                    "is_backtest": str(int(task.get("is_backtest") or 0)),
                },
            })

        payload = {
            "personalizations": personalizations,
            "from": {
                "email": first["from_email"],
                "name": first.get("from_name") or "",
            },
            "content": [{"type": "text/html", "value": html_template}],
        }
        request_summary = _regular_request_summary(tasks, channel, first, payload=payload)

        headers = {
            "Authorization": "Bearer {}".format(unprotect(channel["api_key_protected"])),
            "Content-Type": "application/json",
        }
        resp = requests.post(
            SENDGRID_URL,
            headers=headers,
            json=payload,
            proxies=_build_proxies(channel),
            timeout=settings.request_timeout_seconds,
        )
        msg_id = resp.headers.get("X-Message-Id") or resp.headers.get("x-message-id")
        ok = resp.status_code in (200, 202)
        err = None if ok else resp.text
        if ok:
            _reset_channel_401_count(channel["id"])
        elif resp.status_code == 401:
            is_dead, reason = _handle_channel_401_after_attempt(channel, resp.text)
            if is_dead:
                err = reason

        return [
            _regular_result(
                t, channel, ok, msg_id, err, resp.text, resp.status_code,
                subject_by_id.get(int(t["id"])) or t.get("subject_rendered") or "",
                request_summary,
            )
            for t in tasks
        ]
    except Exception as exc:
        error = str(exc)
        summary = _regular_request_summary(tasks, channel, first, error=error)
        return [_regular_result(t, channel, False, None, error, None, None, t.get("subject_rendered"), summary) for t in tasks]


def _finish_regular_unit_results_bulk(results):
    """Flush one API unit's log, schedule status and stats in one transaction."""
    results = list(results or [])
    if not results:
        return []

    created_at = now_iso()
    sent_at = created_at
    retry_10m = (datetime.now() + timedelta(minutes=10)).isoformat(timespec="seconds")
    next_day = (datetime.now() + timedelta(days=1)).replace(
        hour=8, minute=5, second=0, microsecond=0
    ).isoformat(timespec="seconds")

    log_rows = []
    sent_updates = []
    sent_pool_updates = []
    retry_updates = []
    failed_updates = []
    failed_pool_updates = []
    daily_limit_updates = []
    stats = {}
    summary_deltas = []
    output = []

    for item in results:
        task = item["task"]
        channel = item.get("channel") or {}
        channel_id = int(channel.get("id") or task.get("channel_id") or 0)
        ok = bool(item.get("ok"))
        err = item.get("err")
        raw = _truncate_for_log(item.get("raw"))
        status_for_log = "sent" if ok else "failed"

        log_rows.append((
            task["id"], task["task_id"], channel_id or None, channel.get("proxy_id"),
            task["recipient_email"], item.get("subject") or "", item.get("http_status"),
            item.get("msg_id"), status_for_log, _truncate_for_log(err, 1000),
            item.get("request_summary"), raw, created_at,
        ))

        if ok:
            sent_updates.append((sent_at, item.get("raw") or item.get("msg_id") or "", task["id"]))
            if task.get("recipient_pool_id"):
                sent_pool_updates.append((sent_at, sent_at, task["recipient_pool_id"]))
            stats.setdefault(channel_id, {"sent": 0, "failed": 0, "last_error": None})["sent"] += 1
            summary_deltas.append((task, 0, 0, -1, 1, 0, 0))
            output.append((task, "sent"))
            continue

        stats.setdefault(channel_id, {"sent": 0, "failed": 0, "last_error": None})["failed"] += 1
        stats[channel_id]["last_error"] = str(err or "")[:1000]

        if err == "Channel daily limit reached":
            daily_limit_updates.append((next_day, err, item.get("raw"), task["id"]))
            summary_deltas.append((task, 0, 1, -1, 0, 0, 0))
            output.append((task, "daily_limit"))
            continue

        attempts = int(task.get("attempts") or 0) + 1
        if attempts >= 3:
            failed_updates.append(("failed", attempts, retry_10m, err, item.get("raw"), task["id"]))
            summary_deltas.append((task, 0, 0, -1, 0, 1, 0))
            if task.get("recipient_pool_id"):
                failed_pool_updates.append((created_at, task["recipient_pool_id"]))
            output.append((task, "failed"))
        else:
            retry_updates.append(("pending", attempts, retry_10m, err, item.get("raw"), task["id"]))
            summary_deltas.append((task, 0, 1, -1, 0, 0, 0))
            output.append((task, "pending"))

    def tx(cur):
        if log_rows:
            cur.executemany("""
                INSERT INTO send_log (
                    scheduled_task_id, task_id, channel_id, proxy_id, recipient_email,
                    subject, http_status, sendgrid_message_id, status, error_message,
                    request_json, response_text, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, log_rows)
        if sent_updates:
            cur.executemany("""
                UPDATE scheduled_email_tasks
                SET status='sent', sent_at=?, sender_response=?, claimed_at=NULL
                WHERE id=?
            """, sent_updates)
        if sent_pool_updates:
            cur.executemany("""
                UPDATE recipient_pool
                SET status='sent', sent_at=?, updated_at=?
                WHERE id=?
            """, sent_pool_updates)
        if retry_updates:
            cur.executemany("""
                UPDATE scheduled_email_tasks
                SET status=?, attempts=?, scheduled_at=?, last_error=?, sender_response=?, claimed_at=NULL
                WHERE id=?
            """, retry_updates)
        if failed_updates:
            cur.executemany("""
                UPDATE scheduled_email_tasks
                SET status=?, attempts=?, scheduled_at=?, last_error=?, sender_response=?, claimed_at=NULL
                WHERE id=?
            """, failed_updates)
        if failed_pool_updates:
            cur.executemany("""
                UPDATE recipient_pool
                SET status='failed', updated_at=?
                WHERE id=?
            """, failed_pool_updates)
        if daily_limit_updates:
            cur.executemany("""
                UPDATE scheduled_email_tasks
                SET status='pending', scheduled_at=?, last_error=?, sender_response=?, claimed_at=NULL
                WHERE id=?
            """, daily_limit_updates)
        if summary_deltas:
            _apply_queue_summary_deltas(cur, summary_deltas)
        for channel_id, st in stats.items():
            if not channel_id:
                continue
            day = today()
            cur.execute("""
                INSERT OR IGNORE INTO channel_daily_stats (channel_id, date, sent_count, failed_count, last_error)
                VALUES (?, ?, 0, 0, NULL)
            """, (channel_id, day))
            cur.execute("""
                UPDATE channel_daily_stats
                SET sent_count = sent_count + ?,
                    failed_count = failed_count + ?,
                    last_error = CASE WHEN ? IS NOT NULL AND ? != '' THEN ? ELSE last_error END
                WHERE channel_id=? AND date=?
            """, (st["sent"], st["failed"], st.get("last_error"), st.get("last_error"), st.get("last_error"), channel_id, day))
        return len(results)

    execute_transaction(tx)
    if summary_deltas:
        _SCHEDULE_SUMMARY_CACHE["ts"] = 0.0
    return output


def _send_regular_unit_once(tasks):
    """Send one worker unit, then finish it with one SQLite transaction."""
    tasks = list(tasks or [])
    if not tasks:
        return []
    results = _send_regular_unit_api_only(tasks)
    unit_results = _finish_regular_unit_results_bulk(results)
    _sleep_after_regular_api_request(tasks[0])
    return unit_results


def _build_regular_send_units(claimed_tasks):
    """Group claimed rows into API-request units.

    A SendGrid batch request can only share one channel/from/content. Rows with
    different HTML templates or sender display names are split automatically.
    """
    single_units = []
    grouped = {}
    group_order = []

    for task in claimed_tasks:
        api_batch_size = _normalize_regular_api_batch_size(
            task.get("task_api_batch_size") or get_settings().regular_api_batch_size
        )
        if api_batch_size <= 1:
            single_units.append([task])
            continue
        key = (
            task["task_id"],
            task["channel_id"],
            task["from_email"],
            task.get("from_name") or "",
            task["html_file"],
            api_batch_size,
        )
        if key not in grouped:
            grouped[key] = []
            group_order.append(key)
        grouped[key].append(task)

    units = []
    for key in group_order:
        api_batch_size = int(key[-1])
        rows = grouped[key]
        for i in range(0, len(rows), api_batch_size):
            units.append(rows[i:i + api_batch_size])
    units.extend(single_units)
    return units



def _regular_due_channel_rows(now_value, fallback_concurrency):
    """Return active API channels that have due regular rows.

    For 5 API / 100w day operation, the scheduler must balance by channel, not
    by task. Each channel has an independent daily quota and worker lane.
    """
    settings = get_settings()
    rows = q_all("""
        SELECT
            s.channel_id,
            c.name AS channel_name,
            c.daily_limit,
            COALESCE(d.sent_count, 0) AS today_sent,
            COUNT(s.id) AS pending_count,
            MAX(COALESCE(m.worker_concurrency, ?)) AS worker_concurrency,
            MAX(COALESCE(m.api_batch_size, ?)) AS api_batch_size
        FROM scheduled_email_tasks s
        JOIN mail_tasks m ON m.id=s.task_id
        JOIN send_channels c ON c.id=s.channel_id
        LEFT JOIN channel_daily_stats d ON d.channel_id=c.id AND d.date=?
        WHERE m.status='running'
          AND COALESCE(m.task_type, 'warmup')='regular'
          AND s.status='pending'
          AND s.scheduled_at <= ?
          AND c.status='active'
        GROUP BY s.channel_id, c.name, c.daily_limit, d.sent_count
        ORDER BY s.channel_id ASC
    """, (int(fallback_concurrency), int(settings.regular_api_batch_size or 1), today(), now_value))

    out = []
    for row in rows:
        row["pending_count"] = int(row.get("pending_count") or 0)
        row["worker_concurrency"] = _normalize_regular_worker_concurrency(
            row.get("worker_concurrency") or fallback_concurrency
        )
        row["api_batch_size"] = _normalize_regular_api_batch_size(
            row.get("api_batch_size") or settings.regular_api_batch_size
        )
        row["today_sent"] = int(row.get("today_sent") or 0)
        try:
            daily_limit = int(row.get("daily_limit") or 0)
        except Exception:
            daily_limit = 0
        row["daily_limit"] = daily_limit
        if daily_limit > 0:
            row["remaining_quota"] = max(0, daily_limit - row["today_sent"])
        else:
            # 0 means unlimited/backward compatible. For production, set 200000
            # per API when using 5 APIs to reach 1000000/day.
            row["remaining_quota"] = 10 ** 12
        row["daily_blocked"] = daily_limit > 0 and row["remaining_quota"] <= 0
        if getattr(settings, "regular_auto_pace", False):
            # In paced 24h mode, one API request per channel per wave prevents
            # same-channel bursts from multiple concurrent units.
            base_claim = max(1, row["api_batch_size"])
        else:
            base_claim = max(1, row["worker_concurrency"] * row["api_batch_size"])
        # Keep every visible claim window bounded; this prevents many rows from
        # being stuck as `sending` if a process is killed mid-wave.
        row["claim_limit"] = int(max(0, min(base_claim, 5000, row["remaining_quota"], row["pending_count"])))
        out.append(row)
    return out


def _claim_regular_tasks_for_channel(channel_id, now_value, claim_limit):
    claim_limit = int(claim_limit or 0)
    if claim_limit <= 0:
        return []
    candidates = q_all("""
        SELECT s.*,
               m.send_interval_min_ms AS task_interval_min_ms,
               m.send_interval_max_ms AS task_interval_max_ms,
               m.api_batch_size AS task_api_batch_size,
               m.worker_concurrency AS task_worker_concurrency
        FROM scheduled_email_tasks s
        JOIN mail_tasks m ON m.id=s.task_id
        JOIN send_channels c ON c.id=s.channel_id
        WHERE s.channel_id=?
          AND s.status='pending'
          AND m.status='running'
          AND c.status='active'
          AND COALESCE(m.task_type, 'warmup')='regular'
          AND s.scheduled_at <= ?
        ORDER BY s.task_id ASC, s.id ASC
        LIMIT ?
    """, (int(channel_id), now_value, claim_limit))
    if not candidates:
        return []

    ids = [int(t["id"]) for t in candidates]
    placeholders = ",".join("?" for _ in ids)

    def tx(cur):
        cur.execute("""
            UPDATE scheduled_email_tasks
            SET status='sending', claimed_at=?
            WHERE status='pending'
              AND scheduled_at <= ?
              AND id IN ({})
        """.format(placeholders), tuple([now_value, now_value] + ids))
        return cur.rowcount

    claimed_count = execute_transaction(tx)
    if claimed_count <= 0:
        return []

    # Return the rows that were actually claimed by this wave. Filtering by
    # claimed_at keeps stale rows from a previous process out of the result.
    rows = q_all("""
        SELECT s.*,
               m.send_interval_min_ms AS task_interval_min_ms,
               m.send_interval_max_ms AS task_interval_max_ms,
               m.api_batch_size AS task_api_batch_size,
               m.worker_concurrency AS task_worker_concurrency
        FROM scheduled_email_tasks s
        JOIN mail_tasks m ON m.id=s.task_id
        WHERE s.status='sending'
          AND s.claimed_at=?
          AND s.id IN ({})
        ORDER BY s.task_id ASC, s.id ASC
    """.format(placeholders), tuple([now_value] + ids))
    try:
        _adjust_queue_summary_after_claim(rows)
    except Exception as exc:
        log_runtime_event("warn", "summary", "领取队列后 summary 增量更新失败", {
            "channel_id": channel_id, "claimed": len(rows), "error": str(exc)[:1000]
        })
    return rows


def _process_regular_channel_wave(channel_cfg, now_value, fallback_concurrency):
    channel_id = int(channel_cfg["channel_id"])
    if channel_cfg.get("daily_blocked"):
        return {
            "channel_id": channel_id,
            "channel_name": channel_cfg.get("channel_name"),
            "processed": 0,
            "claimed": 0,
            "api_units": 0,
            "blocked": True,
            "concurrency": int(channel_cfg.get("worker_concurrency") or fallback_concurrency),
            "reason": "daily_limit",
        }

    claim_limit = int(channel_cfg.get("claim_limit") or 0)
    claimed_tasks = _claim_regular_tasks_for_channel(channel_id, now_value, claim_limit)
    if not claimed_tasks:
        return {
            "channel_id": channel_id,
            "channel_name": channel_cfg.get("channel_name"),
            "processed": 0,
            "claimed": 0,
            "api_units": 0,
            "blocked": False,
            "concurrency": int(channel_cfg.get("worker_concurrency") or fallback_concurrency),
        }

    send_units = _build_regular_send_units(claimed_tasks)
    if not send_units:
        released = _release_unprocessed_claims(claimed_tasks, "未生成发送单元，已自动恢复为待发")
        log_runtime_event("warn", "regular_worker", "领取后未生成发送单元，已恢复", {
            "channel_id": channel_id,
            "released": released,
            "claimed": len(claimed_tasks),
        })
        return {
            "channel_id": channel_id,
            "processed": 0,
            "claimed": len(claimed_tasks),
            "api_units": 0,
            "blocked": False,
            "concurrency": int(channel_cfg.get("worker_concurrency") or fallback_concurrency),
        }

    channel_concurrency = _normalize_regular_worker_concurrency(
        channel_cfg.get("worker_concurrency") or fallback_concurrency
    )
    if getattr(get_settings(), "regular_auto_pace", False):
        channel_concurrency = 1
    p_count, was_blocked = _process_regular_units(send_units, channel_concurrency)
    if p_count or len(claimed_tasks) >= 100:
        log_runtime_event("info", "regular_worker", "处理常规发送通道波次", {
            "channel_id": channel_id,
            "channel_name": channel_cfg.get("channel_name"),
            "claimed": len(claimed_tasks),
            "api_units": len(send_units),
            "processed": p_count,
            "channel_concurrency": channel_concurrency,
            "api_batch_size": channel_cfg.get("api_batch_size"),
            "remaining_quota_before_claim": channel_cfg.get("remaining_quota"),
        })
    return {
        "channel_id": channel_id,
        "channel_name": channel_cfg.get("channel_name"),
        "processed": p_count,
        "claimed": len(claimed_tasks),
        "api_units": len(send_units),
        "blocked": bool(was_blocked),
        "concurrency": channel_concurrency,
    }


def _regular_due_task_rows(now_value):
    """Return due regular task configs rotated by the last processed task id."""
    rows = q_all("""
        SELECT
            m.id AS task_id,
            m.worker_concurrency,
            m.api_batch_size,
            m.send_interval_min_ms,
            m.send_interval_max_ms,
            COUNT(s.id) AS pending_count,
            MIN(s.id) AS first_pending_id
        FROM mail_tasks m
        JOIN scheduled_email_tasks s ON s.task_id=m.id
        JOIN send_channels c ON c.id=s.channel_id
        WHERE m.status='running'
          AND COALESCE(m.task_type, 'warmup')='regular'
          AND s.status='pending'
          AND s.scheduled_at <= ?
          AND c.status='active'
        GROUP BY m.id
        ORDER BY m.id ASC
    """, (now_value,))
    for row in rows:
        row["pending_count"] = int(row.get("pending_count") or 0)
        row["worker_concurrency"] = _normalize_regular_worker_concurrency(
            row.get("worker_concurrency") or get_settings().regular_task_concurrency
        )
        row["api_batch_size"] = _normalize_regular_api_batch_size(
            row.get("api_batch_size") or get_settings().regular_api_batch_size
        )
        row["claim_limit"] = max(1, min(row["worker_concurrency"] * row["api_batch_size"], 2000))
    if not rows:
        return rows

    # Round-robin fairness across many users/tasks. The previous code ordered all
    # candidates by scheduled row id, which let early-created tasks dominate when
    # 100 users ran campaigns together. This rotates task order per wave.
    last_id = int(_REGULAR_ROUND_ROBIN_CURSOR.get("last_task_id") or 0)
    after = [r for r in rows if int(r["task_id"]) > last_id]
    before = [r for r in rows if int(r["task_id"]) <= last_id]
    return after + before


def _claim_regular_tasks_for_task(task_id, now_value, claim_limit):
    candidates = q_all("""
        SELECT s.*,
               m.send_interval_min_ms AS task_interval_min_ms,
               m.send_interval_max_ms AS task_interval_max_ms,
               m.api_batch_size AS task_api_batch_size,
               m.worker_concurrency AS task_worker_concurrency
        FROM scheduled_email_tasks s
        JOIN mail_tasks m ON m.id=s.task_id
        JOIN send_channels c ON c.id=s.channel_id
        WHERE s.task_id=?
          AND s.status='pending'
          AND m.status='running'
          AND c.status='active'
          AND COALESCE(m.task_type, 'warmup')='regular'
          AND s.scheduled_at <= ?
        ORDER BY s.id ASC
        LIMIT ?
    """, (int(task_id), now_value, int(claim_limit)))
    claimed = []
    for task in candidates:
        if _claim_regular_task(task, now_value):
            claimed.append(task)
    return claimed


def _release_unprocessed_claims(tasks, reason):
    tasks = list(tasks or [])
    if not tasks:
        return 0
    ids = [int(t["id"]) for t in tasks]
    placeholders = ",".join("?" for _ in ids)
    return execute_rowcount("""
        UPDATE scheduled_email_tasks
        SET status='pending', claimed_at=NULL, last_error=?, sender_response=NULL
        WHERE status='sending' AND id IN ({})
    """.format(placeholders), tuple([str(reason)[:1000]] + ids))


def _process_regular_units(units, max_workers):
    processed = 0
    blocked = False
    if not units:
        return processed, blocked
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        future_map = {executor.submit(_send_regular_unit_once, unit): unit for unit in units}
        for future in as_completed(future_map):
            unit = future_map[future]
            try:
                unit_results = future.result()
            except Exception as exc:
                retry_at = (datetime.now() + timedelta(minutes=10)).isoformat(timespec="seconds")
                error = str(exc)[:1000]
                log_runtime_event("error", "regular_worker", "发送线程异常，已把本批次恢复为待发", {
                    "error": error,
                    "scheduled_task_ids": [u.get("id") for u in unit],
                })
                for task in unit:
                    execute("""
                        UPDATE scheduled_email_tasks
                        SET status='pending', attempts=attempts+1, scheduled_at=?, last_error=?, sender_response=?, claimed_at=NULL
                        WHERE id=?
                    """, (retry_at, error, error, task["id"]))
                try:
                    def tx(cur):
                        _apply_queue_summary_deltas(cur, [(task, 0, 1, -1, 0, 0, 0) for task in unit])
                        return len(unit)
                    execute_transaction(tx)
                except Exception as summary_exc:
                    log_runtime_event("warn", "summary", "发送线程异常恢复 pending 后 summary 更新失败", {"error": str(summary_exc)[:1000]})
                unit_results = [(task, "failed") for task in unit]

            processed += len(unit_results)
            if any(result == "daily_limit" for _task, result in unit_results):
                blocked = True
    return processed, blocked


def process_regular_tasks(max_runtime_seconds=None, concurrency=None, batch_size=None):
    """Process regular mail queues by API channel.

    Production behavior for 5 APIs / 100w day:
    - every active channel gets its own worker lane;
    - per-channel daily_limit is enforced before claiming rows;
    - each SendGrid API batch is finished with one SQLite transaction;
    - compact logs avoid multi-GB/day send_log growth.
    """
    settings = get_settings()
    if max_runtime_seconds is None:
        max_runtime_seconds = settings.regular_worker_max_runtime_seconds
    try:
        fallback_concurrency = int(concurrency or settings.regular_worker_concurrency or settings.regular_task_concurrency or 1)
    except Exception:
        fallback_concurrency = 1
    fallback_concurrency = max(1, min(fallback_concurrency, 200))
    try:
        channel_workers = int(getattr(settings, "regular_channel_workers", 5) or 5)
    except Exception:
        channel_workers = 5
    channel_workers = max(1, min(channel_workers, 50))

    start_time = time.time()
    processed = 0
    blocked = False
    max_effective_concurrency = 0
    last_claim_limit = 0
    waves = 0
    channel_results = []

    def time_left():
        if not max_runtime_seconds:
            return True
        return (time.time() - start_time) < float(max_runtime_seconds)

    while time_left():
        now_value = now_iso()
        channels = _regular_due_channel_rows(now_value, fallback_concurrency)
        if not channels:
            break

        runnable = [c for c in channels if int(c.get("claim_limit") or 0) > 0 and not c.get("daily_blocked")]
        blocked_channels = [c for c in channels if c.get("daily_blocked")]
        if blocked_channels:
            # Do not block the whole worker when only one API reaches quota;
            # the remaining APIs should continue advancing. `blocked` is only
            # returned when no channel can run.
            for c in blocked_channels:
                log_runtime_event("warn", "regular_worker", "API通道达到每日发送上限，暂停领取新队列", {
                    "channel_id": c.get("channel_id"),
                    "channel_name": c.get("channel_name"),
                    "daily_limit": c.get("daily_limit"),
                    "today_sent": c.get("today_sent"),
                    "pending_count": c.get("pending_count"),
                })
        if not runnable:
            blocked = bool(blocked_channels)
            break

        # One wave claims at most one bounded window per channel. Channels are
        # processed concurrently so 5 APIs advance together instead of one task
        # monopolizing the worker.
        max_workers = min(channel_workers, len(runnable))
        made_progress = False
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_map = {
                executor.submit(_process_regular_channel_wave, cfg, now_value, fallback_concurrency): cfg
                for cfg in runnable
            }
            for future in as_completed(future_map):
                cfg = future_map[future]
                try:
                    result = future.result()
                except Exception as exc:
                    result = {
                        "channel_id": cfg.get("channel_id"),
                        "channel_name": cfg.get("channel_name"),
                        "processed": 0,
                        "claimed": 0,
                        "api_units": 0,
                        "blocked": False,
                        "concurrency": cfg.get("worker_concurrency") or fallback_concurrency,
                        "error": str(exc)[:1000],
                    }
                    log_runtime_event("error", "regular_worker", "通道发送波次异常", result)
                channel_results.append(result)
                processed += int(result.get("processed") or 0)
                last_claim_limit = max(last_claim_limit, int(cfg.get("claim_limit") or 0))
                max_effective_concurrency = max(max_effective_concurrency, int(result.get("concurrency") or 0))
                blocked = blocked or bool(result.get("blocked"))
                if int(result.get("processed") or 0) or int(result.get("claimed") or 0):
                    made_progress = True
        waves += 1
        if not made_progress:
            break

    return {
        "processed": processed,
        "blocked": blocked,
        "concurrency": max_effective_concurrency or fallback_concurrency,
        "batch_size": last_claim_limit,
        "waves": waves,
        "channel_workers": channel_workers,
        "channels": channel_results[-20:],
    }




def archive_and_cleanup_send_logs(retention_days=None, delete_chunk_size=50000):
    """Archive old send_log rows into daily aggregates, then delete raw rows.

    The raw send_log table can receive 150w rows/day. Keeping all raw rows in
    SQLite forever will slow the UI and backups. This routine keeps recent raw
    rows for detail inspection and preserves older history as daily aggregates.
    """
    settings = get_settings()
    retention_days = _safe_int(retention_days, settings.send_log_retention_days)
    retention_days = max(1, retention_days)
    delete_chunk_size = max(1000, min(_safe_int(delete_chunk_size, 50000), 200000))
    cutoff = (datetime.now() - timedelta(days=retention_days)).isoformat(timespec="seconds")
    old_count = _count("SELECT COUNT(*) AS c FROM send_log WHERE created_at < ?", (cutoff,))
    if old_count <= 0:
        return {"retention_days": retention_days, "cutoff": cutoff, "archived_groups": 0, "deleted": 0}

    def archive_tx(cur):
        cur.execute("""
            INSERT INTO send_log_archive_daily (
                date, task_id, channel_id, total_count, sent_count, failed_count,
                first_created_at, last_created_at, archived_at
            )
            SELECT substr(created_at,1,10), COALESCE(task_id,0), COALESCE(channel_id,0),
                   COUNT(*),
                   COALESCE(SUM(CASE WHEN status='sent' THEN 1 ELSE 0 END),0),
                   COALESCE(SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END),0),
                   MIN(created_at), MAX(created_at), ?
            FROM send_log
            WHERE created_at < ?
            GROUP BY substr(created_at,1,10), COALESCE(task_id,0), COALESCE(channel_id,0)
            ON CONFLICT(date, task_id, channel_id) DO UPDATE SET
                total_count = send_log_archive_daily.total_count + excluded.total_count,
                sent_count = send_log_archive_daily.sent_count + excluded.sent_count,
                failed_count = send_log_archive_daily.failed_count + excluded.failed_count,
                first_created_at = CASE
                    WHEN send_log_archive_daily.first_created_at IS NULL THEN excluded.first_created_at
                    WHEN excluded.first_created_at < send_log_archive_daily.first_created_at THEN excluded.first_created_at
                    ELSE send_log_archive_daily.first_created_at END,
                last_created_at = CASE
                    WHEN send_log_archive_daily.last_created_at IS NULL THEN excluded.last_created_at
                    WHEN excluded.last_created_at > send_log_archive_daily.last_created_at THEN excluded.last_created_at
                    ELSE send_log_archive_daily.last_created_at END,
                archived_at = excluded.archived_at
        """, (now_iso(), cutoff))
        return cur.rowcount

    archived_groups = execute_transaction(archive_tx)
    deleted = 0
    while True:
        def delete_tx(cur):
            cur.execute("""
                DELETE FROM send_log
                WHERE id IN (
                    SELECT id FROM send_log
                    WHERE created_at < ?
                    ORDER BY id ASC
                    LIMIT ?
                )
            """, (cutoff, delete_chunk_size))
            return cur.rowcount
        n = execute_transaction(delete_tx)
        deleted += int(n or 0)
        if n < delete_chunk_size:
            break
    log_runtime_event("info", "maintenance", "发送日志已归档并清理", {
        "retention_days": retention_days,
        "cutoff": cutoff,
        "old_rows": old_count,
        "archived_groups": archived_groups,
        "deleted": deleted,
    })
    return {"retention_days": retention_days, "cutoff": cutoff, "archived_groups": archived_groups, "deleted": deleted}


def cleanup_runtime_logs(retention_days=None):
    settings = get_settings()
    retention_days = _safe_int(retention_days, settings.runtime_log_retention_days)
    retention_days = max(1, retention_days)
    cutoff = (datetime.now() - timedelta(days=retention_days)).isoformat(timespec="seconds")
    deleted = execute_rowcount("DELETE FROM script_runtime_log WHERE created_at < ?", (cutoff,))
    return {"retention_days": retention_days, "cutoff": cutoff, "deleted": int(deleted or 0)}


def migrate_all_dead_api_pending(max_rows_per_channel=None):
    rows = q_all("""
        SELECT c.id, c.name, COUNT(s.id) AS pending_count
        FROM send_channels c
        JOIN scheduled_email_tasks s ON s.channel_id=c.id AND s.status='pending'
        WHERE c.status='dead'
        GROUP BY c.id
        ORDER BY c.id ASC
    """)
    results = []
    for row in rows:
        results.append(migrate_dead_api_pending(
            row["id"],
            reason="维护任务检测到 API 已死亡，自动迁移 pending 队列",
            max_rows=max_rows_per_channel,
        ))
    return {"dead_channels": len(rows), "results": results}


def run_maintenance_once(force=False):
    """Run periodic production maintenance.

    - archive/delete old send_log raw rows;
    - clean old runtime logs;
    - auto-migrate pending rows away from dead API channels;
    - periodically rebuild dashboard summary tables.
    """
    settings = get_settings()
    now_ts = time.time()
    interval_seconds = max(60, _safe_int(settings.maintenance_interval_minutes, 60) * 60)
    if not force and now_ts - float(_MAINTENANCE_STATE.get("last_run_ts") or 0) < interval_seconds:
        return {"skipped": True, "reason": "interval"}
    _MAINTENANCE_STATE["last_run_ts"] = now_ts

    result = {"skipped": False, "started_at": now_iso()}
    try:
        result["send_log"] = archive_and_cleanup_send_logs(settings.send_log_retention_days)
    except Exception as exc:
        result["send_log_error"] = str(exc)[:1000]
        log_runtime_event("error", "maintenance", "发送日志归档清理失败", {"error": str(exc)[:1000]})
    try:
        result["runtime_log"] = cleanup_runtime_logs(settings.runtime_log_retention_days)
    except Exception as exc:
        result["runtime_log_error"] = str(exc)[:1000]
        log_runtime_event("error", "maintenance", "运行日志清理失败", {"error": str(exc)[:1000]})
    try:
        result["api_migration"] = migrate_all_dead_api_pending()
    except Exception as exc:
        result["api_migration_error"] = str(exc)[:1000]
        log_runtime_event("error", "maintenance", "死亡 API 队列迁移失败", {"error": str(exc)[:1000]})

    rebuild_interval = max(300, _safe_int(settings.summary_rebuild_interval_minutes, 60) * 60)
    if force or now_ts - float(_MAINTENANCE_STATE.get("last_summary_rebuild_ts") or 0) >= rebuild_interval:
        try:
            total = rebuild_queue_summaries(write_log=False)
            _MAINTENANCE_STATE["last_summary_rebuild_ts"] = now_ts
            result["summary_rebuilt"] = total
        except Exception as exc:
            result["summary_error"] = str(exc)[:1000]
            log_runtime_event("error", "maintenance", "summary 表重建失败", {"error": str(exc)[:1000]})

    result["finished_at"] = now_iso()
    log_runtime_event("info", "maintenance", "维护任务完成", result)
    return result


def record_sendgrid_events(payload):
    if isinstance(payload, dict):
        events = [payload]
    elif isinstance(payload, list):
        events = payload
    else:
        events = []

    rows = []
    for ev in events:
        if not isinstance(ev, dict):
            continue
        rows.append((
            ev.get("email"),
            ev.get("event") or ev.get("event_type") or "unknown",
            str(ev.get("timestamp") or ""),
            ev.get("sg_message_id") or ev.get("sg_message-id") or ev.get("sendgrid_message_id"),
            ev.get("smtp-id") or ev.get("smtp_id"),
            ev.get("reason") or ev.get("response") or ev.get("status"),
            json.dumps(ev, ensure_ascii=False),
            now_iso(),
        ))
    if rows:
        execute_many("""
            INSERT INTO sendgrid_events (
                email, event_type, timestamp_value, sg_message_id, smtp_id,
                reason, raw_json, created_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, rows)
    return len(rows)
