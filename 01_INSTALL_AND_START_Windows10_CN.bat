@echo off
chcp 65001 >nul
setlocal EnableExtensions
cd /d "%~dp0"
set "LOG=%CD%\install_windows10_cn.log"
set "APP_URL=http://127.0.0.1:8080"

echo ============================================================
echo SendGrid Web Admin - Windows 10 中文版一键安装并启动
echo ============================================================
echo 当前目录：%CD%
echo 日志文件：%LOG%
echo.

echo [%DATE% %TIME%] Install started > "%LOG%"

set "PY_CMD="
where python >nul 2>nul
if not errorlevel 1 set "PY_CMD=python"
if not defined PY_CMD (
    where py >nul 2>nul
    if not errorlevel 1 set "PY_CMD=py -3"
)

if not defined PY_CMD (
    echo ERROR: 未检测到 Python。
    echo 请先安装 Python 3.10 或以上版本，并勾选 Add Python to PATH。
    echo 下载地址：https://www.python.org/downloads/windows/
    echo.
    pause
    exit /b 1
)

echo [1/6] 检查 Python...
%PY_CMD% --version
%PY_CMD% --version >> "%LOG%" 2>&1

if not exist "data" mkdir "data"
if not exist "logs" mkdir "logs"
if not exist "uploads" mkdir "uploads"
if not exist "uploads\templates" mkdir "uploads\templates"

echo [2/6] 创建或读取 .env 配置...
%PY_CMD% scripts\windows_create_env.py >> "%LOG%" 2>&1
if errorlevel 1 goto FAIL
%PY_CMD% scripts\windows_create_env.py

echo [3/6] 创建 Python 虚拟环境...
if not exist ".venv\Scripts\python.exe" (
    %PY_CMD% -m venv .venv >> "%LOG%" 2>&1
    if errorlevel 1 goto FAIL
) else (
    echo 虚拟环境已存在，跳过创建。
)

echo [4/6] 安装依赖包，优先使用国内镜像...
.venv\Scripts\python.exe -m pip install --upgrade pip -i https://pypi.tuna.tsinghua.edu.cn/simple --trusted-host pypi.tuna.tsinghua.edu.cn >> "%LOG%" 2>&1
if errorlevel 1 (
    echo pip 升级失败，继续尝试安装依赖...
)

.venv\Scripts\pip.exe install -r requirements.txt -i https://pypi.tuna.tsinghua.edu.cn/simple --trusted-host pypi.tuna.tsinghua.edu.cn >> "%LOG%" 2>&1
if errorlevel 1 (
    echo 清华镜像失败，尝试阿里云镜像...
    .venv\Scripts\pip.exe install -r requirements.txt -i https://mirrors.aliyun.com/pypi/simple --trusted-host mirrors.aliyun.com >> "%LOG%" 2>&1
    if errorlevel 1 (
        echo 阿里云镜像失败，尝试官方源...
        .venv\Scripts\pip.exe install -r requirements.txt >> "%LOG%" 2>&1
        if errorlevel 1 goto FAIL
    )
)

echo [5/6] 初始化数据库...
.venv\Scripts\python.exe -c "from app.db import init_db; init_db(); print('Database initialized')" >> "%LOG%" 2>&1
if errorlevel 1 goto FAIL

echo [6/6] 启动后台...
echo.
echo ============================================================
echo 安装成功。
echo 访问地址：%APP_URL%
echo 登录账号：admin
echo 登录密码如下：
findstr /B "ADMIN_PASSWORD=" .env
echo ============================================================
echo.
echo 浏览器即将打开后台页面。关闭本窗口会停止程序。
echo.
start "" "%APP_URL%"
.venv\Scripts\python.exe -m app.main

echo.
echo 程序已停止。
pause
exit /b 0

:FAIL
echo.
echo ============================================================
echo 安装失败，请查看日志：%LOG%
echo ============================================================
type "%LOG%"
pause
exit /b 1
