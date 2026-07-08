@echo off
chcp 65001 >nul
setlocal EnableExtensions
cd /d "%~dp0"

if not exist ".venv\Scripts\python.exe" (
    echo ERROR: 未找到虚拟环境，请先运行：01_一键安装并启动_Windows10_CN.bat
    pause
    exit /b 1
)

if not exist ".env" (
    echo ERROR: 未找到 .env，请先运行：01_一键安装并启动_Windows10_CN.bat
    pause
    exit /b 1
)

echo ============================================================
echo SendGrid Web Admin 正在启动...
echo 访问地址通常是：http://127.0.0.1:8080
echo 登录账号：admin
echo 登录密码：
findstr /B "ADMIN_PASSWORD=" .env
echo ============================================================
echo.
start "" "http://127.0.0.1:8080"
.venv\Scripts\python.exe -m app.main

echo.
echo 程序已停止。
pause
