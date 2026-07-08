@echo off
chcp 65001 >nul
setlocal EnableExtensions
cd /d "%~dp0"
set "LOG=%CD%\reinstall_deps.log"

if not exist ".venv\Scripts\python.exe" (
    echo ERROR: 未找到虚拟环境，请先运行一键安装脚本。
    pause
    exit /b 1
)

echo 正在重新安装依赖，日志：%LOG%
.venv\Scripts\python.exe -m pip install --upgrade pip -i https://pypi.tuna.tsinghua.edu.cn/simple --trusted-host pypi.tuna.tsinghua.edu.cn > "%LOG%" 2>&1
.venv\Scripts\pip.exe install -r requirements.txt -i https://pypi.tuna.tsinghua.edu.cn/simple --trusted-host pypi.tuna.tsinghua.edu.cn >> "%LOG%" 2>&1
if errorlevel 1 (
    echo 依赖安装失败，请查看日志：%LOG%
    type "%LOG%"
    pause
    exit /b 1
)
echo 依赖安装完成。
pause
