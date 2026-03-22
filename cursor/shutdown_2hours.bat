@echo off
chcp 65001 >nul
echo ========================================
echo 定时关机脚本
echo ========================================
echo.
echo 系统将在 2 小时后自动关机
echo 关机时间: 
powershell -Command "Write-Host (Get-Date).AddHours(2).ToString('yyyy-MM-dd HH:mm:ss')"
echo.
echo 正在设置定时关机任务...
echo.

REM 设置2小时后关机 (7200秒 = 2小时)
shutdown /s /t 7200 /f

if %errorlevel% equ 0 (
    echo 定时关机已设置成功！
    echo.
    echo 如需取消关机，请运行: shutdown /a
    echo 或者双击运行 cancel_shutdown.bat
    echo.
) else (
    echo 设置失败，请以管理员权限运行此脚本！
    echo.
)

pause




