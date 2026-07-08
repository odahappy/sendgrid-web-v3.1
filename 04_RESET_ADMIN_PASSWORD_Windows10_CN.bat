@echo off
chcp 65001 >nul
setlocal EnableExtensions
cd /d "%~dp0"

set "PY_CMD="
where python >nul 2>nul
if not errorlevel 1 set "PY_CMD=python"
if not defined PY_CMD (
    where py >nul 2>nul
    if not errorlevel 1 set "PY_CMD=py -3"
)
if not defined PY_CMD (
    echo ERROR: 未检测到 Python。
    pause
    exit /b 1
)

set /p NEWPASS=请输入新的后台密码，至少6位：
if "%NEWPASS%"=="" (
    echo 密码不能为空。
    pause
    exit /b 1
)

%PY_CMD% scripts\windows_reset_password.py "%NEWPASS%"
if errorlevel 1 (
    echo 重置失败。
    pause
    exit /b 1
)

echo.
echo 密码已修改。如果后台正在运行，请关闭启动窗口后重新运行 02_启动后台_Windows10_CN.bat。
pause
