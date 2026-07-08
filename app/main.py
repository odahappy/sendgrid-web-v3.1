import json

import uvicorn
from fastapi import FastAPI, Request, Form, UploadFile, File, HTTPException
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from starlette.middleware.sessions import SessionMiddleware

from .config import get_settings
from .db import init_db
from .utils import find_available_port
from .worker import start_worker_once
from . import services

settings = get_settings()
app = FastAPI(title="SendGrid Web Admin Scheduler", version="3.0.0-py39")
app.add_middleware(SessionMiddleware, secret_key=settings.secret_key)
templates = Jinja2Templates(directory="app/templates")

RECIPIENT_EXTENSIONS = {".txt", ".csv"}
TEMPLATE_EXTENSIONS = {".html", ".htm"}


@app.on_event("startup")
def startup():
    init_db()
    try:
        services.rebuild_queue_summaries(write_log=False)
    except Exception as exc:
        services.log_runtime_event("warn", "summary", "启动时 summary 表重建失败", {"error": str(exc)[:1000]})
    try:
        services.run_maintenance_once(force=True)
    except Exception as exc:
        services.log_runtime_event("warn", "maintenance", "启动时维护任务失败", {"error": str(exc)[:1000]})
    services.log_runtime_event("info", "app", "Web 服务启动，数据库初始化完成")
    if getattr(settings, "web_embedded_worker", False):
        services.log_runtime_event("warn", "app", "WEB_EMBEDDED_WORKER=true：Web 进程内启动发送线程。生产环境建议使用独立 worker。")
        start_worker_once()


def require_login(request: Request):
    if not request.session.get("logged_in"):
        raise HTTPException(status_code=401, detail="Not logged in")
    return request.session.get("user") or {}


def require_admin(request: Request):
    user = require_login(request)
    if user.get("role") != "admin":
        raise HTTPException(status_code=403, detail="Admin permission required")
    return user


def _file_extension(filename):
    name = (filename or "").lower().strip()
    if "." not in name:
        return ""
    return "." + name.rsplit(".", 1)[1]




def _alert_redirect(message, target="/#tasks"):
    return HTMLResponse("""
<!doctype html><meta charset="utf-8"><script>
alert(%s);
location.href = %s;
</script>
""" % (json.dumps(str(message), ensure_ascii=False), json.dumps(target, ensure_ascii=False)))


async def _read_limited_upload(file: UploadFile, allowed_extensions, max_bytes, label):
    filename = file.filename or ""
    ext = _file_extension(filename)
    if ext not in allowed_extensions:
        raise HTTPException(
            status_code=400,
            detail="{} file type is not allowed: {}".format(label, filename or "(unnamed)")
        )

    content = await file.read(max_bytes + 1)
    if len(content) > max_bytes:
        raise HTTPException(
            status_code=413,
            detail="{} file is too large. Max allowed is {} bytes.".format(label, max_bytes)
        )
    if not content:
        raise HTTPException(
            status_code=400,
            detail="{} file is empty: {}".format(label, filename or "(unnamed)")
        )
    return content


async def _read_unlimited_upload(file: UploadFile, allowed_extensions, label):
    filename = file.filename or ""
    ext = _file_extension(filename)
    if ext not in allowed_extensions:
        raise HTTPException(
            status_code=400,
            detail="{} file type is not allowed: {}".format(label, filename or "(unnamed)")
        )
    content = await file.read()
    if not content:
        raise HTTPException(
            status_code=400,
            detail="{} file is empty: {}".format(label, filename or "(unnamed)")
        )
    return content


@app.get("/", response_class=HTMLResponse)
def index(request: Request):
    if not request.session.get("logged_in"):
        return templates.TemplateResponse("login.html", {"request": request, "error": None})
    data = services.get_dashboard_data()
    data["request"] = request
    data["current_user"] = request.session.get("user") or {}
    data["settings"] = get_settings()
    return templates.TemplateResponse("admin.html", data)


@app.post("/login")
def login(request: Request, username: str = Form(...), password: str = Form(...)):
    user = services.authenticate_user(username, password)
    if user:
        request.session["logged_in"] = True
        request.session["user"] = user
        return RedirectResponse("/", status_code=303)
    return templates.TemplateResponse("login.html", {"request": request, "error": "账号或密码错误，或账号已停用"})


@app.get("/logout")
def logout(request: Request):
    request.session.clear()
    return RedirectResponse("/", status_code=303)



@app.post("/users/create")
def create_user(
    request: Request,
    username: str = Form(...),
    password: str = Form(...),
    display_name: str = Form(""),
    role: str = Form("member"),
    status: str = Form("active"),
):
    require_admin(request)
    services.create_user(username, password, display_name, role, status)
    return RedirectResponse("/#users", status_code=303)


@app.post("/users/{user_id}/update")
def update_user(
    request: Request,
    user_id: int,
    display_name: str = Form(""),
    role: str = Form("member"),
    status: str = Form("active"),
    password: str = Form(""),
):
    current = require_admin(request)
    services.update_user(user_id, display_name, role, status, password)
    if int(current.get("id") or 0) == user_id:
        # Refresh current session if admin edited himself/herself.
        current["display_name"] = display_name or current.get("username")
        current["role"] = role
        request.session["user"] = current
    return RedirectResponse("/#users", status_code=303)


@app.post("/tags/create")
def create_tag(request: Request, name: str = Form(...), service_type: str = Form(...), remark: str = Form("")):
    require_login(request)
    services.create_tag(name, service_type, remark)
    return RedirectResponse("/#tags", status_code=303)


@app.post("/proxies/create")
def create_proxy(
    request: Request,
    name: str = Form(...),
    proxy_url: str = Form(""),
    test_now: str = Form(""),
):
    require_login(request)
    proxy_id = services.create_proxy(name, proxy_url)
    if test_now:
        result = services.test_proxy(proxy_id)
        return _alert_redirect(result.get("message") or "代理测试完成", "/#proxies")
    return RedirectResponse("/#proxies", status_code=303)


@app.post("/proxies/{proxy_id}/test")
def test_proxy(request: Request, proxy_id: int):
    require_login(request)
    try:
        result = services.test_proxy(proxy_id)
        return _alert_redirect(result.get("message") or "代理测试完成", "/#proxies")
    except Exception as exc:
        return _alert_redirect("代理测试失败：{}".format(exc), "/#proxies")


@app.post("/proxies/{proxy_id}/update")
def update_proxy(
    request: Request,
    proxy_id: int,
    name: str = Form(...),
    proxy_url: str = Form(""),
    status: str = Form("active"),
    test_now: str = Form(""),
):
    require_login(request)
    try:
        services.update_proxy(proxy_id, name, proxy_url, status)
        if test_now:
            result = services.test_proxy(proxy_id)
            return _alert_redirect(result.get("message") or "代理已更新并测试完成", "/#proxies")
        return RedirectResponse("/#proxies", status_code=303)
    except Exception as exc:
        return _alert_redirect("代理更新失败：{}".format(exc), "/#proxies")


@app.post("/proxies/{proxy_id}/delete")
def delete_proxy(request: Request, proxy_id: int):
    require_login(request)
    try:
        result = services.delete_proxy(proxy_id)
        unlinked = int(result.get("unlinked_channels") or 0)
        if unlinked:
            return _alert_redirect("代理已删除，并已从 {} 个 API 通道中解绑。".format(unlinked), "/#proxies")
        return _alert_redirect("代理已删除。", "/#proxies")
    except Exception as exc:
        return _alert_redirect("代理删除失败：{}".format(exc), "/#proxies")


@app.post("/channels/create")
def create_channel(
    request: Request,
    tag_id: int = Form(...),
    name: str = Form(...),
    api_key: str = Form(...),
    from_email: str = Form(...),
    proxy_id: str = Form(""),
    daily_limit: int = Form(200000),
):
    require_login(request)
    # 生产发送必须保留每日限额：5 个 API 日发 100w 时，建议每个 API 设置 200000。
    services.create_channel(tag_id, name, api_key, from_email, "", int(proxy_id) if proxy_id else None, int(daily_limit or 0))
    return RedirectResponse("/#channels", status_code=303)


@app.post("/channels/{channel_id}/update")
def update_channel(
    request: Request,
    channel_id: int,
    tag_id: int = Form(...),
    name: str = Form(...),
    api_key: str = Form(""),
    from_email: str = Form(...),
    proxy_id: str = Form(""),
    daily_limit: int = Form(200000),
    status: str = Form("active"),
):
    require_login(request)
    services.update_channel(channel_id, tag_id, name, api_key, from_email, "", int(proxy_id) if proxy_id else None, int(daily_limit or 0), status)
    return RedirectResponse("/#channels", status_code=303)


@app.post("/recipients/upload")
async def recipients_upload(
    request: Request,
    tag_id: int = Form(...),
    pool_type: str = Form("main"),
    name: str = Form(""),
    files: list[UploadFile] = File(...),
):
    require_login(request)
    # 收件人池/库上传不再使用 MAX_RECIPIENT_UPLOAD_BYTES 限制，并支持一次多选 TXT/CSV。
    if not files:
        return _alert_redirect("请至少选择一个 TXT/CSV 收件人文件。", "/#recipients")

    summaries = []
    total_parsed = 0
    total_imported = 0
    total_duplicates = 0
    total_invalid = 0
    failed = []

    for file in files:
        filename = file.filename or "未命名文件"
        try:
            content = await _read_unlimited_upload(file, RECIPIENT_EXTENSIONS, "recipient pool")
            source = name.strip() if name and name.strip() else filename
            result = services.import_recipient_pool(tag_id, pool_type, source, content)
            total_parsed += int(result.get("parsed") or 0)
            total_imported += int(result.get("imported") or 0)
            total_duplicates += int(result.get("duplicates") or 0)
            total_invalid += int(result.get("invalid") or 0)
            summaries.append(
                "{}：解析 {}，新增 {}，重复 {}，无效 {}".format(
                    filename,
                    result.get("parsed") or 0,
                    result.get("imported") or 0,
                    result.get("duplicates") or 0,
                    result.get("invalid") or 0,
                )
            )
        except (HTTPException, ValueError) as exc:
            detail = getattr(exc, "detail", str(exc))
            failed.append("{}：{}".format(filename, detail))

    message = "多文件导入完成。\n总解析：{}\n新增入库：{}\n重复忽略：{}\n无效行：{}".format(
        total_parsed, total_imported, total_duplicates, total_invalid
    )
    if summaries:
        message += "\n\n文件明细：\n" + "\n".join(summaries[:20])
        if len(summaries) > 20:
            message += "\n... 其余 {} 个文件已导入".format(len(summaries) - 20)
    if failed:
        message += "\n\n失败文件：\n" + "\n".join(failed[:20])
        if len(failed) > 20:
            message += "\n... 其余 {} 个文件失败".format(len(failed) - 20)
    return _alert_redirect(message, "/#recipients")


@app.post("/recipients/source/update")
def recipient_source_update(
    request: Request,
    tag_id: int = Form(...),
    source_name: str = Form(""),
    new_source_name: str = Form(...),
):
    require_login(request)
    try:
        updated = services.update_recipient_source(tag_id, source_name, new_source_name)
    except ValueError as exc:
        return _alert_redirect(str(exc), "/#recipients")
    return _alert_redirect("收件人标签已更新，影响邮箱记录 {} 条。".format(updated), "/#recipients")


@app.post("/recipients/source/delete")
def recipient_source_delete(
    request: Request,
    tag_id: int = Form(...),
    source_name: str = Form(""),
):
    require_login(request)
    try:
        result = services.delete_recipient_source(tag_id, source_name)
    except ValueError as exc:
        return _alert_redirect(str(exc), "/#recipients")
    return _alert_redirect(
        "收件人标签删除完成。已删除可用邮箱 {} 条；保留历史/已占用记录 {} 条。".format(
            result.get("deleted", 0), result.get("kept", 0)
        ),
        "/#recipients",
    )


@app.post("/templates/upload")
async def templates_upload(
    request: Request,
    tag_id: int = Form(...),
    name: str = Form(...),
    files: list[UploadFile] = File(...),
):
    require_login(request)
    s = get_settings()
    if not files:
        raise HTTPException(status_code=400, detail="At least one template file is required.")
    if len(files) > s.max_template_files_per_upload:
        raise HTTPException(
            status_code=413,
            detail="Too many template files. Max allowed is {}.".format(s.max_template_files_per_upload)
        )

    validated_files = []
    for f in files:
        content = await _read_limited_upload(
            f, TEMPLATE_EXTENSIONS, s.max_template_upload_bytes, "template"
        )
        validated_files.append((f.filename, content))

    group_id = services.create_template_group(tag_id, name)
    for filename, content in validated_files:
        services.save_template_file(group_id, filename, content)
    return RedirectResponse("/#templates", status_code=303)


@app.post("/templates/{group_id}/update")
def template_group_update(
    request: Request,
    group_id: int,
    tag_id: int = Form(...),
    name: str = Form(...),
    status: str = Form("active"),
):
    require_login(request)
    services.update_template_group(group_id, tag_id, name, status)
    return RedirectResponse("/#templates", status_code=303)


@app.post("/templates/{group_id}/delete")
def template_group_delete(request: Request, group_id: int):
    require_login(request)
    try:
        services.delete_template_group(group_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    return RedirectResponse("/#templates", status_code=303)


@app.post("/templates/files/{file_id}/update")
def template_file_update(
    request: Request,
    file_id: int,
    html_content: str = Form(""),
):
    require_login(request)
    try:
        services.update_template_file_content(file_id, html_content)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    return RedirectResponse("/#templates", status_code=303)


@app.post("/tasks/create")
def tasks_create(
    request: Request,
    tag_id: int = Form(...),
    channel_id: int = Form(...),
    name: str = Form(...),
    subject_template: str = Form(...),
    template_group_id: int = Form(...),
):
    require_login(request)
    return _alert_redirect("预热计划功能已删除，请使用常规邮件任务。", "/#tasks")


@app.post("/tasks/create-regular")
def tasks_create_regular(
    request: Request,
    tag_id: int = Form(...),
    channel_id: int = Form(...),
    name: str = Form(...),
    subject_template: str = Form(...),
    template_group_id: int = Form(...),
    pool_type: str = Form("main"),
    recipient_count: int = Form(...),
    send_interval_min_ms: int = Form(settings.regular_send_interval_min_ms),
    send_interval_max_ms: int = Form(settings.regular_send_interval_max_ms),
    api_batch_size: int = Form(settings.regular_api_batch_size),
    worker_concurrency: int = Form(settings.regular_task_concurrency),
    backtest_interval_count: int = Form(settings.regular_backtest_interval_count),
    backtest_email_list_text: str = Form(settings.regular_backtest_emails),
    link_list_text: str = Form(""),
    recipient_source_name: str = Form(""),
    from_name_list_text: str = Form(""),
):
    require_login(request)
    try:
        result = services.create_regular_mail_task(
            tag_id, channel_id, name, subject_template, template_group_id,
            pool_type, recipient_count, send_interval_min_ms, send_interval_max_ms,
            api_batch_size, worker_concurrency, link_list_text,
            recipient_source_name,
            from_name_list_text,
            backtest_interval_count,
            backtest_email_list_text,
        )
    except ValueError as exc:
        return _alert_redirect(str(exc), "/#tasks")
    return _alert_redirect(
        "常规邮件任务已创建，正式收件人 {} 条，回测 {} 条，队列共 {} 条。点击启动后按 {}-{}ms 随机间隔、并发数 {}、每次 API 请求最多 {} 封发送。".format(
            result.get("created"), result.get("backtest_created"), result.get("queue_created"),
            result.get("interval_min_ms"), result.get("interval_max_ms"), result.get("worker_concurrency"), result.get("api_batch_size")
        ),
        "/#tasks",
    )


@app.post("/tasks/{task_id}/generate")
def generate_task(request: Request, task_id: int):
    require_login(request)
    try:
        services.generate_plan(task_id, force=False)
    except ValueError as exc:
        return _alert_redirect(str(exc), "/#tasks")
    return RedirectResponse("/#schedule", status_code=303)


@app.post("/tasks/{task_id}/regenerate")
def regenerate_task(request: Request, task_id: int):
    require_login(request)
    try:
        services.generate_plan(task_id, force=True)
    except ValueError as exc:
        return _alert_redirect(str(exc), "/#tasks")
    return RedirectResponse("/#schedule", status_code=303)


@app.post("/tasks/{task_id}/start")
def start_task(request: Request, task_id: int):
    require_login(request)
    try:
        services.start_task(task_id)
    except ValueError as exc:
        return _alert_redirect(str(exc), "/#tasks")
    return RedirectResponse("/#tasks", status_code=303)


@app.post("/tasks/{task_id}/pause")
def pause_task(request: Request, task_id: int):
    require_login(request)
    services.pause_task(task_id)
    return RedirectResponse("/#tasks", status_code=303)


@app.post("/tasks/{task_id}/resume")
def resume_task(request: Request, task_id: int):
    require_login(request)
    try:
        services.resume_task(task_id)
    except ValueError as exc:
        return _alert_redirect(str(exc), "/#tasks")
    return RedirectResponse("/#tasks", status_code=303)


@app.post("/tasks/{task_id}/reset-stuck-sending")
def reset_task_stuck_sending(request: Request, task_id: int):
    require_login(request)
    recovered = services.reset_stale_sending_tasks(task_id=task_id)
    services.log_runtime_event("warn", "manual_recovery", "管理员手动恢复卡住 sending 邮件", {"task_id": task_id, "recovered": recovered})
    return _alert_redirect("已恢复超时卡住的发送中邮件 {} 条。默认只恢复超过配置阈值的 sending，降低重复发送风险。请仍确认没有旧进程正在发送。".format(recovered), "/#tasks")


@app.post("/tasks/{task_id}/delete")
def delete_task(request: Request, task_id: int):
    require_login(request)
    try:
        services.delete_mail_task(task_id)
    except ValueError as exc:
        return _alert_redirect(str(exc), "/#tasks")
    return RedirectResponse("/#tasks", status_code=303)



def _optional_int(value):
    if value in (None, "", "null", "None", "undefined"):
        return None
    return int(value)



@app.get("/api/tags/{tag_id}/detail")
def api_tag_detail(request: Request, tag_id: int):
    require_login(request)
    try:
        detail = services.get_tag_detail(tag_id)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    return {"success": True, "detail": detail}

@app.get("/api/schedule/summary")
def api_schedule_summary(request: Request):
    require_login(request)
    return {"success": True, "summary": services.get_schedule_live_summary()}


@app.get("/api/schedule/detail/dates")
def api_schedule_detail_dates(
    request: Request,
    tag_id: int,
    task_id: int,
    channel_id: int,
    from_email: str,
):
    require_login(request)
    return {
        "success": True,
        "dates": services.get_schedule_detail_dates(tag_id, task_id, channel_id, from_email),
    }


@app.get("/api/schedule/detail/rows")
def api_schedule_detail_rows(
    request: Request,
    tag_id: int,
    task_id: int,
    channel_id: int,
    from_email: str,
    date: str,
    status: str = "all",
    page: int = 1,
    page_size: int = 200,
):
    require_login(request)
    result = services.get_schedule_detail_rows(
        tag_id,
        task_id,
        channel_id,
        from_email,
        date,
        status_filter=status,
        page=page,
        page_size=page_size,
    )
    return {"success": True, **result}


@app.get("/api/logs/detail/dates")
def api_log_detail_dates(request: Request, task_id: str = "", channel_id: str = ""):
    require_login(request)
    task_id_int = _optional_int(task_id)
    channel_id_int = _optional_int(channel_id)
    return {
        "success": True,
        "dates": services.get_log_detail_dates(task_id_int, channel_id_int),
    }


@app.get("/api/logs/detail/rows")
def api_log_detail_rows(
    request: Request,
    task_id: str = "",
    channel_id: str = "",
    date: str = "",
    status: str = "all",
    page: int = 1,
    page_size: int = 200,
):
    require_login(request)
    task_id_int = _optional_int(task_id)
    channel_id_int = _optional_int(channel_id)
    result = services.get_log_detail_rows(
        task_id_int,
        channel_id_int,
        date,
        status_filter=status,
        page=page,
        page_size=page_size,
    )
    return {"success": True, **result}


@app.get("/api/runtime/logs")
def api_runtime_logs(
    request: Request,
    level: str = "all",
    category: str = "all",
    page: int = 1,
    page_size: int = 200,
):
    require_login(request)
    result = services.get_runtime_log_rows(level=level, category=category, page=page, page_size=page_size)
    return {"success": True, **result}


@app.get("/api/runtime/status")
def api_runtime_status(request: Request):
    require_login(request)
    return {"success": True, "summary": services.get_runtime_log_summary()}

@app.post("/maintenance/run")
def maintenance_run(request: Request):
    require_admin(request)
    result = services.run_maintenance_once(force=True)
    return _alert_redirect("维护任务完成：{}".format(json.dumps(result, ensure_ascii=False)[:1000]), "/#runtime")


@app.post("/maintenance/rebuild-summary")
def maintenance_rebuild_summary(request: Request):
    require_admin(request)
    total = services.rebuild_queue_summaries(write_log=True)
    return _alert_redirect("summary 表已重建，总队列 {} 条。".format(total), "/#schedule")


@app.post("/channels/{channel_id}/migrate-dead-pending")
def migrate_channel_dead_pending(request: Request, channel_id: int):
    require_admin(request)
    result = services.migrate_dead_api_pending(channel_id, reason="管理员手动迁移死亡 API pending 队列")
    return _alert_redirect("迁移完成：{}".format(json.dumps(result, ensure_ascii=False)[:1000]), "/#channels")


@app.get("/api/health")
def health():
    return {"success": True, "service": "sendgrid-web-admin-scheduler", "version": "3.0.0"}


@app.post("/api/sendgrid/events")
async def sendgrid_events(request: Request):
    s = get_settings()
    token = request.query_params.get("token") or request.headers.get("X-INTERNAL-TOKEN")
    if token != s.service_token:
        raise HTTPException(status_code=401, detail="Invalid token")
    payload = await request.json()
    count = services.record_sendgrid_events(payload)
    return {"success": True, "count": count}


def run():
    s = get_settings()
    port = find_available_port(s.server_host, s.server_port, s.server_port_scan_limit, s.server_auto_increment_port)
    print("")
    print("==========================================")
    print("SendGrid Web Admin Scheduler v3")
    print("==========================================")
    print("URL: http://{}:{}".format(s.server_host, port))
    print("Login: {} / [your ADMIN_PASSWORD]".format(s.admin_username))
    print("==========================================")
    print("")
    uvicorn.run("app.main:app", host=s.server_host, port=port, reload=False, log_level="info")


if __name__ == "__main__":
    run()
