@echo off
chcp 65001 >nul
cd /d "%~dp0"
echo ============================================================
echo Windows 10 运行环境检查
echo ============================================================
echo.
echo [Python]
where python
python --version
if errorlevel 1 (
    where py
    py -3 --version
)
echo.
echo [项目目录]
echo %CD%
echo.
echo [.env]
if exist ".env" (
    findstr /B "SERVER_HOST=" .env
    findstr /B "SERVER_PORT=" .env
    findstr /B "ADMIN_USERNAME=" .env
    findstr /B "ADMIN_PASSWORD=" .env
) else (
    echo .env 不存在
)
echo.
echo [端口 8080 占用情况]
netstat -ano | findstr ":8080"
echo.
echo 检查完成。
pause
